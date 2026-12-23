package fake

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"time"

	"github.com/anbturki/durarun/domain"
)

const (
	defaultEventLimit         = 100
	maxEventLimit             = 1000
	defaultControlActionLimit = 100
	maxControlActionLimit     = 1000
)

// eventRow keeps the trigger outcomes JSON-encoded, as the triggered column does.
type eventRow struct {
	record    domain.EventRecord
	triggered json.RawMessage
}

func (e *eventRow) read() (domain.EventRecord, error) {
	out := e.record
	out.Data = cloneJSON(e.record.Data)
	out.Triggered = nil
	if err := json.Unmarshal(e.triggered, &out.Triggered); err != nil {
		return domain.EventRecord{}, wrap("scan event triggered", err)
	}
	return out, nil
}

func sortEventsNewestFirst(rows []*eventRow) {
	slices.SortFunc(rows, func(a, b *eventRow) int {
		if c := b.record.ReceivedAt.Compare(a.record.ReceivedAt); c != 0 {
			return c
		}
		return strings.Compare(b.record.ID, a.record.ID)
	})
}

func (s *StateStore) PersistEvent(_ context.Context, e domain.EventRecord) error {
	if err := requireNamespace(e.NamespaceID); err != nil {
		return err
	}
	outcomes := e.Triggered
	if outcomes == nil {
		outcomes = []domain.TriggerOutcome{}
	}
	triggered, err := json.Marshal(outcomes)
	if err != nil {
		return wrap("persist event", err)
	}
	data, err := jsonColumn(e.Data)
	if err != nil {
		return wrap("persist event", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, taken := s.events[e.ID]; taken {
		return wrap("persist event", errDuplicateKey)
	}
	e.Data, e.Triggered, e.ReceivedAt = data, nil, pgTime(e.ReceivedAt)
	s.events[e.ID] = &eventRow{record: e, triggered: triggered}
	return nil
}

func (s *StateStore) ListEvents(_ context.Context, opts domain.ListEventsOptions) ([]domain.EventRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var rows []*eventRow
	for _, e := range s.events {
		if eventListed(e.record, opts) {
			rows = append(rows, e)
		}
	}
	sortEventsNewestFirst(rows)
	rows = limitRows(rows, clampLimit(opts.Limit, defaultEventLimit, maxEventLimit))
	out := make([]domain.EventRecord, len(rows))
	for i, e := range rows {
		rec, err := e.read()
		if err != nil {
			return nil, err
		}
		out[i] = rec
	}
	return out, nil
}

func (s *StateStore) GetEvent(_ context.Context, id string) (domain.EventRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.events[id]
	if !ok {
		return domain.EventRecord{}, domain.ErrEventNotFound
	}
	return e.read()
}

func (s *StateStore) RecordControlAction(_ context.Context, a domain.ControlAction) error {
	if err := requireNamespace(a.NamespaceID); err != nil {
		return err
	}
	detail, err := jsonColumn(a.Detail)
	if err != nil {
		return wrap("record control action", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, taken := s.controlActions[a.ID]; taken {
		return wrap("record control action", errDuplicateKey)
	}
	a.Detail, a.CreatedAt = detail, pgTime(a.CreatedAt)
	s.controlActions[a.ID] = a
	return nil
}

func (s *StateStore) ListControlActions(_ context.Context, opts domain.ListControlActionsOptions) ([]domain.ControlAction, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []domain.ControlAction
	for _, a := range s.controlActions {
		inScope := a.NamespaceID == opts.NamespaceID
		actionOK := opts.Action == "" || a.Action == opts.Action
		runOK := opts.RunID == "" || a.RunID == opts.RunID || a.NewRunID == opts.RunID
		if inScope && actionOK && runOK {
			a.Detail = cloneJSON(a.Detail)
			out = append(out, a)
		}
	}
	slices.SortFunc(out, func(a, b domain.ControlAction) int {
		if c := b.CreatedAt.Compare(a.CreatedAt); c != 0 {
			return c
		}
		return strings.Compare(b.ID, a.ID)
	})
	return limitRows(out, clampLimit(opts.Limit, defaultControlActionLimit, maxControlActionLimit)), nil
}

type debounceKey struct{ namespaceID, workflow, key string }

func (s *StateStore) UpsertDebounce(_ context.Context, p domain.DebouncePending) error {
	if err := requireNamespace(p.NamespaceID); err != nil {
		return err
	}
	input, err := jsonColumn(p.Input)
	if err != nil {
		return wrap("upsert debounce", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	p.Input, p.FireAt = input, pgTime(p.FireAt)
	s.debounces[debounceKey{p.NamespaceID, p.Workflow, p.Key}] = p
	return nil
}

func (s *StateStore) DueDebounces(_ context.Context, asOf time.Time) ([]domain.DebouncePending, error) {
	asOf = pgTime(asOf)
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []domain.DebouncePending
	for _, p := range s.debounces {
		if !p.FireAt.After(asOf) {
			p.Input = cloneJSON(p.Input)
			out = append(out, p)
		}
	}
	slices.SortFunc(out, func(a, b domain.DebouncePending) int {
		if c := a.FireAt.Compare(b.FireAt); c != 0 {
			return c
		}
		return strings.Compare(a.NamespaceID+"\x00"+a.Workflow+"\x00"+a.Key, b.NamespaceID+"\x00"+b.Workflow+"\x00"+b.Key)
	})
	return out, nil
}

func (s *StateStore) DebounceBacklogs(_ context.Context, namespaceID string) ([]domain.DebounceBacklog, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	groups := map[[2]string]*domain.DebounceBacklog{}
	for _, p := range s.debounces {
		if p.NamespaceID != namespaceID {
			continue
		}
		g, ok := groups[[2]string{p.Workflow, p.App}]
		if !ok {
			g = &domain.DebounceBacklog{Workflow: p.Workflow, App: p.App, NextFireAt: p.FireAt}
			groups[[2]string{p.Workflow, p.App}] = g
		}
		g.Pending++
		if p.FireAt.Before(g.NextFireAt) {
			g.NextFireAt = p.FireAt
		}
	}
	out := make([]domain.DebounceBacklog, 0, len(groups))
	for _, key := range sortedKeys(groups, compareKeyPair) {
		out = append(out, *groups[key])
	}
	return out, nil
}

func compareKeyPair(a, b [2]string) int {
	if c := strings.Compare(a[0], b[0]); c != 0 {
		return c
	}
	return strings.Compare(a[1], b[1])
}

func (s *StateStore) ClaimDebounce(_ context.Context, namespaceID, workflow, key string, asOf time.Time) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	k := debounceKey{namespaceID, workflow, key}
	p, ok := s.debounces[k]
	if !ok || p.FireAt.After(pgTime(asOf)) {
		return false, nil
	}
	delete(s.debounces, k)
	return true, nil
}

type batchRow struct {
	item      domain.BatchItem
	createdAt time.Time
}

func (s *StateStore) AppendBatch(_ context.Context, item domain.BatchItem) error {
	if err := requireNamespace(item.NamespaceID); err != nil {
		return err
	}
	input, err := jsonColumn(item.Input)
	if err != nil {
		return wrap("append batch", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if slices.ContainsFunc(s.batches, func(b batchRow) bool { return b.item.ID == item.ID }) {
		return wrap("append batch", errDuplicateKey)
	}
	item.Input = input
	s.batches = append(s.batches, batchRow{item: item, createdAt: s.now()})
	return nil
}

func (s *StateStore) BatchGroups(context.Context) ([]domain.BatchGroup, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	type scope struct{ workflow, key, namespaceID, app, runner string }
	groups := map[scope]*domain.BatchGroup{}
	var order []scope
	for _, b := range s.batches {
		k := scope{b.item.Workflow, b.item.Key, b.item.NamespaceID, b.item.App, b.item.Runner}
		g, ok := groups[k]
		if !ok {
			g = &domain.BatchGroup{Workflow: k.workflow, Key: k.key, NamespaceID: k.namespaceID, App: k.app, Runner: k.runner, OldestAt: b.createdAt}
			groups[k] = g
			order = append(order, k)
		}
		g.Count++
		if b.createdAt.Before(g.OldestAt) {
			g.OldestAt = b.createdAt
		}
	}
	out := make([]domain.BatchGroup, len(order))
	for i, k := range order {
		out[i] = *groups[k]
	}
	return out, nil
}

func (s *StateStore) BatchBacklogs(_ context.Context, namespaceID string) ([]domain.BatchBacklog, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	groups := map[[2]string]*domain.BatchBacklog{}
	for _, b := range s.batches {
		if b.item.NamespaceID != namespaceID {
			continue
		}
		k := [2]string{b.item.Workflow, b.item.App}
		g, ok := groups[k]
		if !ok {
			g = &domain.BatchBacklog{Workflow: b.item.Workflow, App: b.item.App, OldestAt: b.createdAt}
			groups[k] = g
		}
		g.Buffered++
		if b.createdAt.Before(g.OldestAt) {
			g.OldestAt = b.createdAt
		}
	}
	out := make([]domain.BatchBacklog, 0, len(groups))
	for _, key := range sortedKeys(groups, compareKeyPair) {
		out = append(out, *groups[key])
	}
	return out, nil
}

func (s *StateStore) ClaimBatch(_ context.Context, namespaceID, workflow, key string) ([]json.RawMessage, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []json.RawMessage
	kept := s.batches[:0]
	for _, b := range s.batches {
		if b.item.NamespaceID == namespaceID && b.item.Workflow == workflow && b.item.Key == key {
			out = append(out, b.item.Input)
			continue
		}
		kept = append(kept, b)
	}
	s.batches = kept
	return out, nil
}

type dedupeKey struct{ scope, key string }

func (s *StateStore) ClaimDedupe(_ context.Context, scope, key string, expiresAt, now time.Time) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	k := dedupeKey{scope, key}
	if live, ok := s.dedupes[k]; ok && live.After(pgTime(now)) {
		return false, nil
	}
	s.dedupes[k] = pgTime(expiresAt)
	return true, nil
}

func (s *StateStore) ReleaseDedupe(_ context.Context, scope, key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.dedupes, dedupeKey{scope, key})
	return nil
}

func (s *StateStore) DeleteExpiredDedupe(_ context.Context, asOf time.Time) (int64, error) {
	asOf = pgTime(asOf)
	s.mu.Lock()
	defer s.mu.Unlock()
	var n int64
	for k, expires := range s.dedupes {
		if !expires.After(asOf) {
			delete(s.dedupes, k)
			n++
		}
	}
	return n, nil
}

func eventListed(e domain.EventRecord, opts domain.ListEventsOptions) bool {
	inScope := e.NamespaceID == opts.NamespaceID
	appOK := opts.App == "" || e.App == opts.App
	nameOK := opts.Name == "" || e.Name == opts.Name
	sourceOK := opts.Source == "" || e.Source == opts.Source
	sinceOK := opts.Since.IsZero() || !e.ReceivedAt.Before(pgTime(opts.Since))
	untilOK := opts.Until.IsZero() || e.ReceivedAt.Before(pgTime(opts.Until))
	return inScope && appOK && nameOK && sourceOK && sinceOK && untilOK && beforeCursor(e, opts.After)
}

func beforeCursor(e domain.EventRecord, after *domain.EventCursor) bool {
	if after == nil {
		return true
	}
	if c := e.ReceivedAt.Compare(pgTime(after.ReceivedAt)); c != 0 {
		return c < 0
	}
	return e.ID < after.ID
}
