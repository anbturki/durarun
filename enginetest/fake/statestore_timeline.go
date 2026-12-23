package fake

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/protocol"
)

type logPayload struct {
	Level   string          `json:"level"`
	Message string          `json:"message"`
	Fields  json.RawMessage `json:"fields,omitempty"`
	Scope   string          `json:"scope"`
	Attempt int             `json:"attempt"`
}

func (s *StateStore) AppendRunLogs(_ context.Context, runID string, runAttempt int, attemptByScope map[string]int, logs []protocol.LogLine) error {
	if len(logs) == 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.runs[runID]
	if !ok {
		return nil
	}
	type pending struct {
		payload  logPayload
		dedupeID string
	}
	lines := make([]pending, 0, len(logs))
	for _, line := range logs {
		attempt := runAttempt
		if a, ok := attemptByScope[line.Scope]; ok {
			attempt = a
		}
		p := logPayload{Level: line.Level, Message: line.Message, Fields: s.redactor.Apply(line.Fields), Scope: line.Scope, Attempt: attempt}
		if _, err := json.Marshal(p); err != nil {
			return wrap("append run logs", err)
		}
		lines = append(lines, pending{p, fmt.Sprintf("log\x00%d\x00%s\x00%d", attempt, line.Scope, line.Index)})
	}
	for _, l := range lines {
		if err := s.appendFrame(r, domain.TimelineKindLog, l.payload, l.dedupeID); err != nil {
			return wrap("append run logs", err)
		}
	}
	return nil
}

func (s *StateStore) ListRunLogs(_ context.Context, opts domain.ListRunLogsOptions) ([]domain.RunLogRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []domain.RunLogRecord
	for _, f := range s.framesAfter(opts.RunID, opts.From) {
		if f.kind != domain.TimelineKindLog {
			continue
		}
		var p logPayload
		if err := json.Unmarshal(f.payload, &p); err != nil {
			return nil, wrap("scan run log", err)
		}
		out = append(out, domain.RunLogRecord{Seq: f.seq, Ts: f.ts, Level: p.Level, Message: p.Message, Fields: p.Fields, Scope: p.Scope, Attempt: p.Attempt})
	}
	return limitRows(out, clampLimit(opts.Limit, defaultRunLogLimit, maxRunLogLimit)), nil
}

func (s *StateStore) ListRunLogsNewestFirst(_ context.Context, opts domain.ListRunLogsBeforeOptions) ([]domain.RunLogRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []domain.RunLogRecord
	for _, f := range slices.Backward(s.framesAfter(opts.RunID, 0)) {
		pastBound := opts.Before > 0 && f.seq >= opts.Before
		if f.kind != domain.TimelineKindLog || pastBound {
			continue
		}
		var p logPayload
		if err := json.Unmarshal(f.payload, &p); err != nil {
			return nil, wrap("scan run log", err)
		}
		out = append(out, domain.RunLogRecord{Seq: f.seq, Ts: f.ts, Level: p.Level, Message: p.Message, Fields: p.Fields, Scope: p.Scope, Attempt: p.Attempt})
	}
	return limitRows(out, clampLimit(opts.Limit, defaultRunLogLimit, maxRunLogLimit)), nil
}

func (s *StateStore) framesAfter(runID string, from int64) []timelineRow {
	r, ok := s.runs[runID]
	if !ok {
		return nil
	}
	var out []timelineRow
	for _, f := range r.timeline {
		if f.seq > from {
			out = append(out, f)
		}
	}
	slices.SortFunc(out, func(a, b timelineRow) int { return int(a.seq - b.seq) })
	return out
}

func (s *StateStore) ListRunTimeline(_ context.Context, opts domain.ListRunTimelineOptions) ([]domain.TimelineFrame, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	frames := limitRows(s.framesAfter(opts.RunID, opts.From), clampLimit(opts.Limit, defaultTimelineLimit, maxTimelineLimit))
	out := make([]domain.TimelineFrame, len(frames))
	for i, f := range frames {
		out[i] = domain.TimelineFrame{Seq: f.seq, Ts: f.ts, Kind: f.kind, Payload: cloneJSON(f.payload)}
	}
	return out, nil
}

func (s *StateStore) ListRunTransitionsNewestFirst(_ context.Context, opts domain.ListRunTransitionsBeforeOptions) ([]domain.TimelineFrame, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []domain.TimelineFrame
	for _, f := range slices.Backward(s.framesAfter(opts.RunID, 0)) {
		isTransition := slices.Contains(domain.TransitionTimelineKinds, f.kind)
		pastBound := opts.Before > 0 && f.seq >= opts.Before
		if !isTransition || pastBound {
			continue
		}
		out = append(out, domain.TimelineFrame{Seq: f.seq, Ts: f.ts, Kind: f.kind, Payload: cloneJSON(f.payload)})
	}
	return limitRows(out, clampLimit(opts.Limit, defaultTimelineLimit, maxTimelineLimit)), nil
}

func (s *StateStore) ListNamespaceTimeline(_ context.Context, opts domain.ListNamespaceTimelineOptions) ([]domain.NamespaceTimelineFrame, error) {
	kinds := opts.Kinds
	if len(kinds) == 0 {
		kinds = []domain.TimelineKind{domain.TimelineKindRunStatus}
	}
	since := pgTime(opts.Since)
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []domain.NamespaceTimelineFrame
	for _, r := range s.runs {
		if r.run.NamespaceID != opts.NamespaceID {
			continue
		}
		for _, f := range r.timeline {
			if slices.Contains(kinds, f.kind) && !f.ts.Before(since) {
				out = append(out, domain.NamespaceTimelineFrame{RunID: r.run.ID, Seq: f.seq, Ts: f.ts, Kind: f.kind, Payload: cloneJSON(f.payload)})
			}
		}
	}
	slices.SortFunc(out, func(a, b domain.NamespaceTimelineFrame) int {
		if c := a.Ts.Compare(b.Ts); c != 0 {
			return c
		}
		if c := strings.Compare(a.RunID, b.RunID); c != 0 {
			return c
		}
		return int(a.Seq - b.Seq)
	})
	return limitRows(out, clampLimit(opts.Limit, defaultNamespaceTimelineLimit, maxNamespaceTimelineLimit)), nil
}
