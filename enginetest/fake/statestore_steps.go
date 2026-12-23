package fake

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/protocol"
)

const (
	defaultTimelineLimit          = 500
	maxTimelineLimit              = 1000
	defaultNamespaceTimelineLimit = 500
	maxNamespaceTimelineLimit     = 2000
	defaultRunLogLimit            = 100
	maxRunLogLimit                = 1000
	retainedScanLimit             = 50
)

type stepRow struct {
	step    domain.Step
	errJSON json.RawMessage
	eventIf string
	usage   stepUsage
}

// stepUsage is a step's metering columns; nil is an unreported axis.
type stepUsage struct {
	model                                          *string
	tokensIn, tokensOut, cacheRead, cacheWrite, ms *int64
	cost                                           *float64
	cacheHit                                       *bool
}

func usageColumns(u *protocol.Usage) stepUsage {
	if u == nil {
		return stepUsage{}
	}
	var model *string
	if u.Model != "" {
		model = &u.Model
	}
	return stepUsage{
		model: model, tokensIn: cloneInt(u.TokensIn), tokensOut: cloneInt(u.TokensOut), cacheRead: cloneInt(u.CacheReadTokens),
		cacheWrite: cloneInt(u.CacheWriteTokens), ms: cloneInt(u.LatencyMs), cost: cloneFloat(u.Cost), cacheHit: cloneBool(u.CacheHit),
	}
}

// reportsTokens is the run rollup's filter: any of the four token axes was reported.
func (u stepUsage) reportsTokens() bool {
	return u.tokensIn != nil || u.tokensOut != nil || u.cacheRead != nil || u.cacheWrite != nil
}

// reportsInOut is the session rollup's narrower filter: input or output was reported.
func (u stepUsage) reportsInOut() bool { return u.tokensIn != nil || u.tokensOut != nil }

func (u stepUsage) tokenSum() int64 {
	var sum int64
	for _, axis := range []*int64{u.tokensIn, u.tokensOut, u.cacheRead, u.cacheWrite} {
		if axis != nil {
			sum += *axis
		}
	}
	return sum
}

func cloneFloat(p *float64) *float64 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func cloneBool(p *bool) *bool {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func (st *stepRow) read() domain.Step {
	out := st.step
	out.Input, out.Output, out.AI = cloneJSON(st.step.Input), cloneJSON(st.step.Output), cloneJSON(st.step.AI)
	out.Error = parseStepError(st.errJSON)
	out.RunAfter, out.StartedAt, out.EndedAt = cloneTime(st.step.RunAfter), cloneTime(st.step.StartedAt), cloneTime(st.step.EndedAt)
	out.DurationMs = cloneInt(st.step.DurationMs)
	return out
}

// settle stamps a step's terminal write: status, ended_at and the duration from its start.
func (st *stepRow) settle(status domain.StepStatus, now time.Time) {
	st.step.Status = status
	st.step.EndedAt = &now
	st.step.DurationMs = elapsedMs(st.step.StartedAt, now)
}

// stepAt is the step row for (run, name, attempt). taken reports a different row that
// already holds the id the triple formats to, which Postgres refuses as a key clash.
func (s *StateStore) stepAt(runID, name string, attempt int) (row *stepRow, taken bool) {
	st, ok := s.steps[stepID(runID, name, attempt)]
	if !ok {
		return nil, false
	}
	if st.step.RunID == runID && st.step.Name == name && st.step.Attempt == attempt {
		return st, false
	}
	return nil, true
}

type timelineRow struct {
	seq      int64
	ts       time.Time
	kind     domain.TimelineKind
	payload  json.RawMessage
	dedupeID string
}

// allocSeq spends the run's next timeline number. Like sqlstore, a write that then
// changes nothing keeps the number spent; only a refusal (no write at all) gives it back.
func (r *runRow) allocSeq() int64 {
	r.timelineSeq++
	return r.timelineSeq
}

func (s *StateStore) insertFrame(r *runRow, seq int64, kind domain.TimelineKind, payload any, dedupeID string) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return wrap("append timeline", err)
	}
	if dedupeID != "" && slices.ContainsFunc(r.timeline, func(f timelineRow) bool { return f.dedupeID == dedupeID }) {
		return nil
	}
	r.timeline = append(r.timeline, timelineRow{seq: seq, ts: s.now(), kind: kind, payload: body, dedupeID: dedupeID})
	return nil
}

func (s *StateStore) appendFrame(r *runRow, kind domain.TimelineKind, payload any, dedupeID string) error {
	return s.insertFrame(r, r.allocSeq(), kind, payload, dedupeID)
}

func (s *StateStore) appendRunStatus(r *runRow, p domain.RunStatusPayload) error {
	return s.appendFrame(r, domain.TimelineKindRunStatus, p, "")
}

func (s *StateStore) StartStep(_ context.Context, in domain.StartStepInput) error {
	input, err := jsonColumn(in.Input)
	if err != nil {
		return wrap("start step", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.runs[in.RunID]
	if !ok {
		return wrap("start step", errMissingParent)
	}
	existing, taken := s.stepAt(in.RunID, in.Name, in.Attempt)
	if taken {
		return wrap("start step", errDuplicateKey)
	}
	seq := r.allocSeq()
	now := s.now()
	if existing == nil {
		existing = &stepRow{step: domain.Step{ID: stepID(in.RunID, in.Name, in.Attempt), RunID: in.RunID, Name: in.Name, Index: in.Index, Attempt: in.Attempt, StartedAt: &now}}
		s.steps[existing.step.ID] = existing
	}
	existing.step.Status, existing.step.Kind, existing.step.Input, existing.step.RunAfter = in.Status, in.Kind, input, pgTimePtr(in.RunAfter)
	existing.step.EventName, existing.eventIf, existing.step.ChildRunID = in.EventName, in.EventIf, in.ChildRunID
	existing.step.BuildID = r.run.BuildID
	if !r.terminal() {
		name := in.Name
		r.currentStep = &name
	}
	index := in.Index
	return s.insertFrame(r, seq, domain.TimelineKindStepStatus, domain.StepStatusPayload{Name: in.Name, Status: string(in.Status), Attempt: in.Attempt, Index: &index}, "")
}

func (s *StateStore) CompleteStep(_ context.Context, in domain.CompleteStepInput) error {
	output, err := jsonColumn(in.Output)
	if err != nil {
		return wrap("complete step", err)
	}
	ai, err := jsonColumn(in.AI)
	if err != nil {
		return wrap("complete step", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	st, _ := s.stepAt(in.RunID, in.Name, in.Attempt)
	r := s.runs[in.RunID]
	if st == nil || r == nil {
		return domain.ErrRunNotFound
	}
	seq := r.allocSeq()
	st.settle(domain.StepSucceeded, s.now())
	st.step.Output, st.step.AI, st.usage = output, ai, usageColumns(in.Usage)
	return s.insertFrame(r, seq, domain.TimelineKindStepStatus, domain.StepStatusPayload{Name: in.Name, Status: string(domain.StepSucceeded), Attempt: in.Attempt}, "")
}

func (s *StateStore) FailStep(_ context.Context, in domain.FailStepInput) error {
	errJSON, err := json.Marshal(in.Error)
	if err != nil {
		return wrap("fail step", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	st, _ := s.stepAt(in.RunID, in.Name, in.Attempt)
	r := s.runs[in.RunID]
	if st == nil || r == nil {
		return domain.ErrRunNotFound
	}
	seq := r.allocSeq()
	st.settle(domain.StepFailed, s.now())
	st.errJSON, st.step.RunAfter = errJSON, pgTimePtr(in.RunAfter)
	stepErr := in.Error
	return s.insertFrame(r, seq, domain.TimelineKindStepStatus, domain.StepStatusPayload{
		Name: in.Name, Status: string(domain.StepFailed), Attempt: in.Attempt, Error: &stepErr,
		WillRetry: in.RunAfter != nil, NextAttemptAt: in.RunAfter,
	}, "")
}

func (s *StateStore) SkipStep(_ context.Context, in domain.SkipStepInput) error {
	reason, err := jsonColumn(in.Reason)
	if err != nil {
		return wrap("skip step", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.runs[in.RunID]
	if !ok {
		return wrap("skip step", errMissingParent)
	}
	existing, taken := s.stepAt(in.RunID, in.Name, in.Attempt)
	if taken {
		return wrap("skip step", errDuplicateKey)
	}
	seq := r.allocSeq()
	now := s.now()
	if existing == nil {
		existing = &stepRow{step: domain.Step{ID: stepID(in.RunID, in.Name, in.Attempt), RunID: in.RunID, Name: in.Name, Index: in.Index, Attempt: in.Attempt, StartedAt: &now}}
		s.steps[existing.step.ID] = existing
	}
	zero := int64(0)
	existing.step.Status, existing.step.Output, existing.step.EndedAt, existing.step.DurationMs = domain.StepSkipped, reason, &now, &zero
	existing.step.Kind = domain.StepKindRun
	existing.step.BuildID = r.run.BuildID
	index := in.Index
	return s.insertFrame(r, seq, domain.TimelineKindStepStatus, domain.StepStatusPayload{Name: in.Name, Status: string(domain.StepSkipped), Attempt: in.Attempt, Index: &index}, "")
}

func (s *StateStore) CompleteWaitingStep(_ context.Context, runID, name string, attempt int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.runs[runID]
	if !ok {
		return nil
	}
	seq := r.allocSeq()
	st, _ := s.stepAt(runID, name, attempt)
	if st == nil || st.step.Status != domain.StepWaiting {
		return nil
	}
	st.settle(domain.StepSucceeded, s.now())
	st.step.Output = nil
	return s.insertFrame(r, seq, domain.TimelineKindStepStatus, domain.StepStatusPayload{Name: name, Status: string(domain.StepSucceeded), Attempt: attempt}, "")
}

func (s *StateStore) ListSteps(_ context.Context, runID string) ([]domain.Step, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []domain.Step
	for _, st := range s.steps {
		if st.step.RunID == runID {
			out = append(out, st.read())
		}
	}
	slices.SortFunc(out, func(a, b domain.Step) int {
		if a.Index != b.Index {
			return a.Index - b.Index
		}
		if a.Attempt != b.Attempt {
			return a.Attempt - b.Attempt
		}
		return strings.Compare(a.ID, b.ID)
	})
	return out, nil
}

type waitCandidate struct {
	stepID string
	runID  string
	ifExpr string
}

// WakeEventWaiters reads its candidates, releases the lock while match runs (the
// callback evaluates CEL and must be free to take its time), then completes the chosen
// steps still guarded on waiting, as sqlstore's UPDATE is.
func (s *StateStore) WakeEventWaiters(_ context.Context, namespaceID, eventName string, data []byte, match domain.EventMatchFunc) ([]string, error) {
	output, err := jsonColumn(data)
	if err != nil {
		return nil, wrap("wake waiters", err)
	}
	candidates := s.waitCandidates(namespaceID, eventName)
	var stepIDs, runIDs []string
	for _, c := range candidates {
		if c.ifExpr != "" {
			pass, err := match(c.ifExpr)
			if err != nil {
				return nil, wrap("wake waiters match", err)
			}
			if !pass {
				continue
			}
		}
		stepIDs = append(stepIDs, c.stepID)
		if !slices.Contains(runIDs, c.runID) {
			runIDs = append(runIDs, c.runID)
		}
	}
	if len(stepIDs) == 0 {
		return nil, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	for _, id := range stepIDs {
		if st, ok := s.steps[id]; ok && st.step.Status == domain.StepWaiting {
			st.settle(domain.StepSucceeded, now)
			st.step.Output = cloneJSON(output)
		}
	}
	return runIDs, nil
}

func (s *StateStore) waitCandidates(namespaceID, eventName string) []waitCandidate {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []waitCandidate
	for _, st := range s.steps {
		r, ok := s.runs[st.step.RunID]
		waiting := st.step.Status == domain.StepWaiting && st.step.EventName == eventName
		if ok && waiting && r.run.NamespaceID == namespaceID {
			out = append(out, waitCandidate{stepID: st.step.ID, runID: st.step.RunID, ifExpr: st.eventIf})
		}
	}
	slices.SortFunc(out, func(a, b waitCandidate) int { return strings.Compare(a.stepID, b.stepID) })
	return out
}

func (s *StateStore) CompleteWaitFromRetained(_ context.Context, pw domain.ParkedWait, since time.Time, match domain.RetainedEventMatchFunc) (bool, error) {
	for _, data := range s.retainedEventData(pw, pgTime(since)) {
		ok, err := match(data)
		if err != nil {
			return false, wrap("retained wait match", err)
		}
		if ok {
			return s.completeRetainedWait(pw, data), nil
		}
	}
	return false, nil
}

func (s *StateStore) retainedEventData(pw domain.ParkedWait, since time.Time) []json.RawMessage {
	s.mu.Lock()
	defer s.mu.Unlock()
	var rows []*eventRow
	for _, e := range s.events {
		inScope := e.record.NamespaceID == pw.NamespaceID && e.record.Name == pw.EventName
		if inScope && !e.record.ReceivedAt.Before(since) {
			rows = append(rows, e)
		}
	}
	sortEventsNewestFirst(rows)
	rows = limitRows(rows, retainedScanLimit)
	out := make([]json.RawMessage, len(rows))
	for i, e := range rows {
		out[i] = cloneJSON(e.record.Data)
	}
	return out
}

func (s *StateStore) completeRetainedWait(pw domain.ParkedWait, data json.RawMessage) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	st, _ := s.stepAt(pw.RunID, pw.StepName, pw.Attempt)
	if st == nil || st.step.Status != domain.StepWaiting {
		return false
	}
	st.settle(domain.StepSucceeded, s.now())
	st.step.Output = cloneJSON(data)
	return true
}
