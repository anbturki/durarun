package fake

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/anbturki/durarun/domain"
)

type workflowKey struct{ namespaceID, app, name string }

// workflowRow keeps the flow control and manifests JSON-encoded, as stored, so a read
// decodes a fresh copy the way sqlstore's scan does.
type workflowRow struct {
	def    domain.WorkflowDefinition
	flow   json.RawMessage
	steps  json.RawMessage
	tools  json.RawMessage
	agents json.RawMessage
}

type triggerRow struct {
	id          string
	key         workflowKey
	kind        domain.TriggerKind
	pattern     string
	celIf       string
	cronExpr    string
	nextFireAt  *time.Time
	lastFiredAt *time.Time
}

func (t *triggerRow) wildcard() bool {
	return (domain.Trigger{Kind: t.kind, EventPattern: t.pattern}).IsWildcard()
}

func encodeManifest[T any](items []T) (json.RawMessage, error) {
	if len(items) == 0 {
		return nil, nil
	}
	return json.Marshal(items)
}

func decodeManifest[T any](raw json.RawMessage) ([]T, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	var out []T
	err := json.Unmarshal(raw, &out)
	return out, err
}

func newWorkflowRow(def domain.WorkflowDefinition) (*workflowRow, error) {
	row := &workflowRow{def: domain.WorkflowDefinition{
		Name: def.Name, NamespaceID: def.NamespaceID, App: def.App, OnFailure: def.OnFailure,
		Retry: domain.RetryPolicy{MaxAttempts: def.Retry.MaxAttempts, Backoff: def.Retry.Backoff},
	}}
	var err error
	if row.flow, err = json.Marshal(def.Flow); err != nil {
		return nil, wrap("register workflow", err)
	}
	if row.steps, err = encodeManifest(def.Steps); err != nil {
		return nil, wrap("register workflow steps", err)
	}
	if row.tools, err = encodeManifest(def.Tools); err != nil {
		return nil, wrap("register workflow tools", err)
	}
	if row.agents, err = encodeManifest(def.Agents); err != nil {
		return nil, wrap("register workflow agents", err)
	}
	return row, nil
}

func (w *workflowRow) read() (domain.WorkflowDefinition, error) {
	def := w.def
	if err := json.Unmarshal(w.flow, &def.Flow); err != nil {
		return domain.WorkflowDefinition{}, wrap("scan flow_control", err)
	}
	var err error
	if def.Steps, err = decodeManifest[domain.StepManifest](w.steps); err != nil {
		return domain.WorkflowDefinition{}, wrap("scan steps", err)
	}
	if def.Tools, err = decodeManifest[domain.ToolManifest](w.tools); err != nil {
		return domain.WorkflowDefinition{}, wrap("scan tools", err)
	}
	if def.Agents, err = decodeManifest[domain.AgentManifest](w.agents); err != nil {
		return domain.WorkflowDefinition{}, wrap("scan agents", err)
	}
	return def, nil
}

func (s *StateStore) RegisterWorkflow(_ context.Context, def domain.WorkflowDefinition) error {
	if err := requireNamespace(def.NamespaceID); err != nil {
		return err
	}
	row, err := newWorkflowRow(def)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	key := workflowKey{def.NamespaceID, def.App, def.Name}
	row.def.RegisteredAt, row.def.UpdatedAt = now, now
	if existing, ok := s.workflows[key]; ok {
		row.def.RegisteredAt = existing.def.RegisteredAt
	}
	s.workflows[key] = row
	s.replaceTriggers(key, def)
	return nil
}

// replaceTriggers swaps the workflow's trigger rows, keeping the cursor of a cron
// expression that is unchanged across the re-registration; a new expression inherits the
// workflow's latest last fire, as the sql store does.
func (s *StateStore) replaceTriggers(key workflowKey, def domain.WorkflowDefinition) {
	preserved := map[string]*triggerRow{}
	var latestFired *time.Time
	for id, t := range s.triggers {
		if t.key != key {
			continue
		}
		if t.kind == domain.TriggerCron && t.nextFireAt != nil {
			preserved[t.cronExpr] = t
			if t.lastFiredAt != nil && (latestFired == nil || t.lastFiredAt.After(*latestFired)) {
				latestFired = t.lastFiredAt
			}
		}
		delete(s.triggers, id)
	}
	triggers := def.Triggers
	if len(triggers) == 0 {
		triggers = []domain.Trigger{{Kind: domain.TriggerEvent, EventPattern: def.Name}}
	}
	for i, t := range triggers {
		row := &triggerRow{
			id: fmt.Sprintf("%s/%s/%s#%d", key.namespaceID, key.app, key.name, i), key: key,
			kind: t.Kind, pattern: t.EventPattern, celIf: t.If, cronExpr: t.CronExpr,
		}
		if t.Kind == domain.TriggerCron {
			next := pgTime(t.NextFireAt)
			row.nextFireAt, row.lastFiredAt = &next, cloneTime(latestFired)
			if prev, ok := preserved[t.CronExpr]; ok {
				row.nextFireAt, row.lastFiredAt = cloneTime(prev.nextFireAt), cloneTime(prev.lastFiredAt)
			}
		}
		s.triggers[row.id] = row
	}
}

func (s *StateStore) GetWorkflow(_ context.Context, namespaceID, app, name string) (domain.WorkflowDefinition, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.workflow(workflowKey{namespaceID, app, name})
}

func (s *StateStore) workflow(key workflowKey) (domain.WorkflowDefinition, error) {
	w, ok := s.workflows[key]
	if !ok {
		return domain.WorkflowDefinition{}, domain.ErrUnknownWorkflow
	}
	return w.read()
}

func (s *StateStore) LookupWorkflow(_ context.Context, namespaceID, preferApp, name string) (domain.WorkflowDefinition, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var apps []string
	for key := range s.workflows {
		if key.namespaceID == namespaceID && key.name == name && (key.app == preferApp || !domain.AppReserved(s.reserved, key.app)) {
			apps = append(apps, key.app)
		}
	}
	if len(apps) == 0 {
		return domain.WorkflowDefinition{}, domain.ErrUnknownWorkflow
	}
	app := slices.Min(apps)
	if slices.Contains(apps, preferApp) {
		app = preferApp
	}
	return s.workflow(workflowKey{namespaceID, app, name})
}

func (s *StateStore) ListWorkflows(_ context.Context, namespaceID string) ([]domain.WorkflowDefinition, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	keys := sortedKeys(s.workflows, func(a, b workflowKey) int {
		if c := strings.Compare(a.app, b.app); c != 0 {
			return c
		}
		return strings.Compare(a.name, b.name)
	})
	now := s.now()
	var out []domain.WorkflowDefinition
	for _, key := range keys {
		if key.namespaceID != namespaceID {
			continue
		}
		def, err := s.workflows[key].read()
		if err != nil {
			return nil, err
		}
		def.Triggers = s.workflowTriggers(key)
		if def.Schedules, err = s.schedules(def.Triggers, def.RegisteredAt, now); err != nil {
			return nil, fmt.Errorf("list workflows schedule health %s/%s: %w", def.App, def.Name, err)
		}
		out = append(out, def)
	}
	return out, nil
}

func (s *StateStore) workflowTriggers(key workflowKey) []domain.Trigger {
	rows := s.triggersWhere(func(t *triggerRow) bool { return t.key == key })
	var out []domain.Trigger
	for _, t := range rows {
		trigger := domain.Trigger{Kind: t.kind, EventPattern: t.pattern, If: t.celIf, CronExpr: t.cronExpr, LastFiredAt: cloneTime(t.lastFiredAt)}
		if t.nextFireAt != nil {
			trigger.NextFireAt = *t.nextFireAt
		}
		out = append(out, trigger)
	}
	return out
}

// triggersWhere returns matching triggers in id order, the order sqlstore lists them.
func (s *StateStore) triggersWhere(keep func(*triggerRow) bool) []*triggerRow {
	var out []*triggerRow
	for _, id := range sortedKeys(s.triggers, strings.Compare) {
		if t := s.triggers[id]; keep(t) {
			out = append(out, t)
		}
	}
	return out
}

func (s *StateStore) schedules(ts []domain.Trigger, registeredAt, now time.Time) ([]domain.Schedule, error) {
	var out []domain.Schedule
	for _, t := range ts {
		if t.Kind != domain.TriggerCron {
			continue
		}
		baseline := registeredAt
		if t.LastFiredAt != nil {
			baseline = *t.LastFiredAt
		}
		stale, err := domain.IsScheduleStale(s.cron, t.CronExpr, baseline, now)
		if err != nil {
			return nil, fmt.Errorf("schedule health %q: %w", t.CronExpr, err)
		}
		out = append(out, domain.Schedule{Cron: t.CronExpr, NextFireAt: t.NextFireAt, LastFiredAt: cloneTime(t.LastFiredAt), IsStale: stale})
	}
	return out, nil
}

// eventCandidates is sqlstore's index read: event triggers whose pattern is the name or a
// wildcard; the caller then applies the exact prefix match.
func (s *StateStore) eventCandidates(namespaceID, eventName string) []*triggerRow {
	return s.triggersWhere(func(t *triggerRow) bool {
		candidate := t.pattern == eventName || t.wildcard()
		return t.key.namespaceID == namespaceID && t.kind == domain.TriggerEvent && candidate
	})
}

func (s *StateStore) HasEventSubscribers(_ context.Context, namespaceID, eventName string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, t := range s.eventCandidates(namespaceID, eventName) {
		if (domain.Trigger{Kind: domain.TriggerEvent, EventPattern: t.pattern}).MatchesEvent(eventName) {
			return true, nil
		}
	}
	return false, nil
}

func (s *StateStore) MatchEventTriggers(_ context.Context, namespaceID, eventName string) ([]domain.EventTriggerMatch, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var matches []domain.EventTriggerMatch
	for _, t := range s.eventCandidates(namespaceID, eventName) {
		if !(domain.Trigger{Kind: domain.TriggerEvent, EventPattern: t.pattern}).MatchesEvent(eventName) {
			continue
		}
		def, err := s.workflow(t.key)
		if err != nil {
			return nil, fmt.Errorf("match event triggers load %q/%q: %w", t.key.app, t.key.name, err)
		}
		matches = append(matches, domain.EventTriggerMatch{Workflow: def, If: t.celIf})
	}
	return matches, nil
}

func (s *StateStore) DueCronTriggers(_ context.Context, asOf time.Time) ([]domain.DueCronTrigger, error) {
	asOf = pgTime(asOf)
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []domain.DueCronTrigger
	for _, t := range s.triggersWhere(func(t *triggerRow) bool {
		return t.kind == domain.TriggerCron && t.nextFireAt != nil && !t.nextFireAt.After(asOf)
	}) {
		out = append(out, domain.DueCronTrigger{ID: t.id, WorkflowName: t.key.name, NamespaceID: t.key.namespaceID, App: t.key.app, CronExpr: t.cronExpr, NextFireAt: *t.nextFireAt, LastFiredAt: cloneTime(t.lastFiredAt)})
	}
	return out, nil
}

func (s *StateStore) ClaimCronTick(_ context.Context, triggerID string, firedAt, next, stamp time.Time) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, ok := s.triggers[triggerID]
	if !ok || t.nextFireAt == nil || !t.nextFireAt.Equal(pgTime(firedAt)) {
		return false, nil
	}
	t.nextFireAt, t.lastFiredAt = pgTimePtr(&next), pgTimePtr(&stamp)
	return true, nil
}
