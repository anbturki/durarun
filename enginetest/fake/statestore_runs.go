package fake

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/tracing"
	"github.com/anbturki/durarun/protocol"
)

// runRow is one workflow_run row. JSON columns stay encoded, as stored, and are decoded
// on every read, the way sqlstore scans them.
type runRow struct {
	run         domain.Run
	leased      bool
	currentStep *string
	errJSON     json.RawMessage
	pausedBy    json.RawMessage
	pausedFrom  domain.RunStatus
	fork        json.RawMessage
	timelineSeq int64
	timeline    []timelineRow
	tags        map[string]string
}

func (r *runRow) terminal() bool  { return r.run.Status.IsTerminal() }
func (r *runRow) suspended() bool { return r.run.Status.IsSuspended() }
func (r *runRow) active() bool    { return !r.terminal() && !r.suspended() }

func (r *runRow) inFlight() bool { return slices.Contains(domain.InFlightStatuses, r.run.Status) }

func (r *runRow) holdsLiveLease(now time.Time) bool {
	live := r.run.LeaseExpiresAt != nil && r.run.LeaseExpiresAt.After(now)
	return r.leased && live && !r.terminal()
}

func (r *runRow) end(status domain.RunStatus, now time.Time) {
	r.run.Status = status
	r.run.EndedAt = &now
	r.run.DurationMs = elapsedMs(&r.run.StartedAt, now)
}

func runDefaults(in domain.CreateRunInput) domain.CreateRunInput {
	if in.TriggerKind == "" {
		in.TriggerKind = domain.TriggerEvent
	}
	if in.TraceID == "" {
		in.TraceID = tracing.NewTraceID()
	}
	if in.RootSpanID == "" {
		in.RootSpanID = tracing.NewSpanID()
	}
	if in.Session == "" {
		in.Session = in.ID
	}
	return in
}

func (s *StateStore) newRunRow(in domain.CreateRunInput, now time.Time) (*runRow, error) {
	input, err := jsonColumn(in.Input)
	if err != nil {
		return nil, wrap("create run", err)
	}
	var fork json.RawMessage
	if in.Fork != nil {
		if fork, err = json.Marshal(in.Fork); err != nil {
			return nil, wrap("create run", err)
		}
	}
	return &runRow{
		run: domain.Run{
			ID: in.ID, WorkflowName: in.WorkflowName, EventName: in.EventName, TriggerKind: in.TriggerKind,
			NamespaceID: in.NamespaceID, App: in.App, Status: domain.RunQueued, Input: input, Attempt: 1,
			StartedAt: now, ParentRunID: in.ParentRunID, ParentStep: in.ParentStep, ParentAttempt: in.ParentAttempt,
			Depth: in.Depth, Runner: in.Runner, ConcurrencyKey: in.ConcurrencyKey, ConcurrencyLimit: in.ConcurrencyLimit,
			SingletonKey: in.SingletonKey, OnFailure: in.OnFailure, SourceRunID: in.SourceRunID, ReplayOf: in.ReplayOf,
			SourceEventID: in.SourceEventID, Session: in.Session, TraceID: in.TraceID, RootSpanID: in.RootSpanID,
			LinkTraceparent: in.LinkTraceparent, RunAfter: pgTimePtr(in.RunAfter),
		},
		fork: fork,
		tags: maps.Clone(in.Tags),
	}, nil
}

func (s *StateStore) CreateRun(ctx context.Context, in domain.CreateRunInput) (domain.Run, error) {
	return s.CreateRunWithSteps(ctx, in, nil)
}

func (s *StateStore) CreateRunWithSteps(_ context.Context, in domain.CreateRunInput, seeded []domain.SeededStep) (domain.Run, error) {
	if err := requireNamespace(in.NamespaceID); err != nil {
		return domain.Run{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, taken := s.runs[in.ID]; taken {
		return domain.Run{}, wrap("create run", errDuplicateKey)
	}
	row, err := s.newRunRow(runDefaults(in), s.now())
	if err != nil {
		return domain.Run{}, err
	}
	seededRows := make([]*stepRow, 0, len(seeded))
	for _, st := range seeded {
		step, err := seededStepRow(in.ID, st)
		if err != nil {
			return domain.Run{}, err
		}
		duplicate := slices.ContainsFunc(seededRows, func(o *stepRow) bool { return o.step.ID == step.step.ID })
		if _, taken := s.steps[step.step.ID]; taken || duplicate {
			return domain.Run{}, wrap("seed step", errDuplicateKey)
		}
		seededRows = append(seededRows, step)
	}
	s.runs[in.ID] = row
	for _, step := range seededRows {
		s.steps[step.step.ID] = step
	}
	return s.leanRun(row), nil
}

// seededStepRow measures a seeded step with Sub().Milliseconds(), as sqlstore's seedStepTx
// does, not with the SQL duration expression.
func seededStepRow(runID string, st domain.SeededStep) (*stepRow, error) {
	input, err := jsonColumn(st.Input)
	if err != nil {
		return nil, wrap("seed step", err)
	}
	output, err := jsonColumn(st.Output)
	if err != nil {
		return nil, wrap("seed step", err)
	}
	var dur *int64
	if st.StartedAt != nil && st.EndedAt != nil {
		ms := pgTime(*st.EndedAt).Sub(pgTime(*st.StartedAt)).Milliseconds()
		dur = &ms
	}
	return &stepRow{step: domain.Step{
		ID: stepID(runID, st.Name, 1), RunID: runID, Name: st.Name, Index: st.Index, Attempt: 1, Status: st.Status, Kind: st.Kind,
		Input: input, Output: output, StartedAt: pgTimePtr(st.StartedAt), EndedAt: pgTimePtr(st.EndedAt), DurationMs: dur,
	}}, nil
}

func (s *StateStore) UpdateRunStatus(_ context.Context, runID string, status domain.RunStatus) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.runs[runID]
	if ok && r.run.Status == domain.RunPaused {
		r.pausedFrom = status
	}
	if !ok || !r.active() {
		return nil
	}
	r.run.Status = status
	payload := domain.RunStatusPayload{Status: string(status), Attempt: r.run.Attempt}
	if r.currentStep != nil {
		payload.CurrentStepName = *r.currentStep
	}
	return s.appendRunStatus(r, payload)
}

func (s *StateStore) SetRunExecutedBy(_ context.Context, runID, runnerID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r, ok := s.runs[runID]; ok {
		r.run.ExecutedBy = runnerID
	}
	return nil
}

func (s *StateStore) SetRunBuild(_ context.Context, runID, buildID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r, ok := s.runs[runID]; ok {
		r.run.BuildID = buildID
		if r.run.StartedBuildID == "" {
			r.run.StartedBuildID = buildID
		}
	}
	return nil
}

func (s *StateStore) MarkAwaitingRunner(_ context.Context, runID string, now time.Time) (time.Time, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.runs[runID]
	if !ok {
		return time.Time{}, wrap("read awaiting runner", errNoRowsReturned)
	}
	if r.run.AwaitingRunnerSince == nil {
		r.run.AwaitingRunnerSince = pgTimePtr(&now)
	}
	return *r.run.AwaitingRunnerSince, nil
}

func (s *StateStore) ClearAwaitingRunner(_ context.Context, runID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r, ok := s.runs[runID]; ok {
		r.run.AwaitingRunnerSince = nil
	}
	return nil
}

func (s *StateStore) CompleteRun(_ context.Context, runID string, result []byte) (bool, error) {
	stored, err := jsonColumn(result)
	if err != nil {
		return false, wrap("complete run", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.runs[runID]
	if !ok {
		return false, domain.ErrRunNotFound
	}
	if r.terminal() {
		return false, nil
	}
	r.end(domain.RunSucceeded, s.now())
	r.run.Result = stored
	return true, s.appendRunStatus(r, domain.RunStatusPayload{Status: string(domain.RunSucceeded)})
}

func (s *StateStore) FailRunCascade(_ context.Context, runID string, e protocol.StepError) (bool, error) {
	errJSON, err := json.Marshal(e)
	if err != nil {
		return false, wrap("fail run cascade", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.runs[runID]
	if !ok || r.terminal() {
		return false, nil
	}
	s.failRun(r, errJSON, s.now())
	s.cancelOpenApprovals(runID)
	return true, s.appendRunStatus(r, domain.RunStatusPayload{Status: string(domain.RunFailed)})
}

func (s *StateStore) failRun(r *runRow, errJSON json.RawMessage, now time.Time) {
	r.end(domain.RunFailed, now)
	r.errJSON = errJSON
	r.run.ErrorCount++
	s.cancelInFlightSteps(r.run.ID, now)
}

func (s *StateStore) CancelRun(_ context.Context, runID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.runs[runID]
	if !ok {
		return domain.ErrRunNotFound
	}
	if r.terminal() {
		return domain.ErrRunTerminal
	}
	now := s.now()
	r.end(domain.RunCancelled, now)
	s.cancelInFlightSteps(runID, now)
	s.cancelOpenApprovals(runID)
	return s.appendRunStatus(r, domain.RunStatusPayload{Status: string(domain.RunCancelled)})
}

func (s *StateStore) cancelInFlightSteps(runID string, now time.Time) {
	for _, st := range s.steps {
		inFlight := st.step.Status == domain.StepRunning || st.step.Status == domain.StepWaiting
		if st.step.RunID == runID && inFlight {
			st.step.Status = domain.StepCancelled
			st.step.EndedAt = &now
		}
	}
}

func (s *StateStore) cancelOpenApprovals(runID string) {
	for _, a := range s.approvals {
		if a.approval.RunID == runID && a.approval.Status.IsOpen() {
			a.approval.Status = domain.ApprovalCancelled
		}
	}
}

func (s *StateStore) PauseRun(_ context.Context, runID string, by domain.PausedBy) error {
	raw, err := json.Marshal(by)
	if err != nil {
		return wrap("pause run: marshal provenance", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.runs[runID]
	switch {
	case !ok:
		return domain.ErrRunNotFound
	case r.inFlight():
		r.pausedFrom = r.run.Status
		r.run.Status = domain.RunPaused
		r.pausedBy = raw
		return s.appendRunStatus(r, domain.RunStatusPayload{Status: string(domain.RunPaused), Reason: string(by.Reason)})
	case r.run.Status == domain.RunPaused:
		r.pausedBy = raw
		return nil
	case r.run.Status == domain.RunNeedsAttention:
		return domain.ErrRunNotPausable
	}
	return domain.ErrRunTerminal
}

func (s *StateStore) ResumeRun(_ context.Context, runID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.runs[runID]
	if !ok {
		return domain.ErrRunNotFound
	}
	if r.run.Status != domain.RunPaused {
		return domain.ErrRunNotPaused
	}
	r.run.Status = domain.ResumedStatus(r.pausedFrom)
	r.pausedBy = nil
	r.pausedFrom = ""
	return s.appendRunStatus(r, domain.RunStatusPayload{Status: string(r.run.Status)})
}

func (s *StateStore) RecordFailedPass(_ context.Context, runID string, retryAt time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.runs[runID]
	if !ok {
		return domain.ErrRunNotFound
	}
	if !r.terminal() {
		r.run.Attempt++
		r.run.FailedPasses++
		r.run.RunAfter = pgTimePtr(&retryAt)
	}
	return nil
}

func (s *StateStore) ClearFailedPasses(_ context.Context, runID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r, ok := s.runs[runID]; ok {
		r.run.FailedPasses = 0
	}
	return nil
}

func (s *StateStore) GetRun(_ context.Context, runID string) (domain.Run, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.runs[runID]
	if !ok {
		return domain.Run{}, domain.ErrRunNotFound
	}
	return s.fullRun(r, true), nil
}

func (s *StateStore) GetRunLean(_ context.Context, runID string) (domain.Run, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.runs[runID]
	if !ok {
		return domain.Run{}, domain.ErrRunNotFound
	}
	return s.leanRun(r), nil
}

// leanRun is the stored row with no rollups (sqlstore's runColumnsBase).
func (s *StateStore) leanRun(r *runRow) domain.Run {
	out := r.run
	out.Input = cloneJSON(r.run.Input)
	out.Result = cloneJSON(r.run.Result)
	out.Error = parseStepError(r.errJSON)
	out.PausedBy = parsePausedBy(r.pausedBy)
	out.Fork = parseForkSpec(r.fork)
	out.CurrentStepName = ""
	if r.currentStep != nil {
		out.CurrentStepName = *r.currentStep
	}
	out.LeasedBy = ""
	if r.leased {
		out.LeasedBy = r.run.LeasedBy
	}
	out.EndedAt = cloneTime(r.run.EndedAt)
	out.DurationMs = cloneInt(r.run.DurationMs)
	out.LeaseExpiresAt = cloneTime(r.run.LeaseExpiresAt)
	out.AwaitingRunnerSince = cloneTime(r.run.AwaitingRunnerSince)
	out.RunAfter = cloneTime(r.run.RunAfter)
	out.CurrentStepIndex = -1
	out.Tags = nil
	return out
}

// fullRun adds the step and model-usage rollups (sqlstore's runColumns) and, when
// withTags, the run's tags.
func (s *StateStore) fullRun(r *runRow, withTags bool) domain.Run {
	out := s.leanRun(r)
	indexes := map[int]struct{}{}
	var tokens *int64
	var cost *float64
	currentAttempt := 0
	for _, st := range s.steps {
		if st.step.RunID != r.run.ID {
			continue
		}
		indexes[st.step.Index] = struct{}{}
		isCurrent := r.currentStep != nil && st.step.Name == *r.currentStep
		if isCurrent && (currentAttempt == 0 || st.step.Attempt < currentAttempt) {
			out.CurrentStepIndex, currentAttempt = st.step.Index, st.step.Attempt
		}
		if st.usage.reportsTokens() {
			tokens = addInt(tokens, st.usage.tokenSum())
		}
		if st.usage.cost != nil {
			cost = addFloat(cost, *st.usage.cost)
		}
	}
	out.StepCount = len(indexes)
	out.AITokens, out.AICost = tokens, cost
	if withTags && len(r.tags) > 0 {
		out.Tags = maps.Clone(r.tags)
	}
	return out
}

func (s *StateStore) ListIncompleteRuns(context.Context) ([]domain.Run, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var rows []*runRow
	for _, r := range s.runs {
		if r.inFlight() {
			rows = append(rows, r)
		}
	}
	sortByStarted(rows)
	out := make([]domain.Run, len(rows))
	for i, r := range rows {
		out[i] = s.fullRun(r, false)
	}
	return out, nil
}

func sortByStarted(rows []*runRow) {
	slices.SortFunc(rows, func(a, b *runRow) int {
		if c := a.run.StartedAt.Compare(b.run.StartedAt); c != 0 {
			return c
		}
		return strings.Compare(a.run.ID, b.run.ID)
	})
}

func (s *StateStore) ActiveSingletonRuns(_ context.Context, namespaceID, workflow, key string) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var rows []*runRow
	for _, r := range s.runs {
		holder := r.run.NamespaceID == namespaceID && r.run.WorkflowName == workflow && r.run.SingletonKey == key
		if holder && !r.terminal() {
			rows = append(rows, r)
		}
	}
	sortByStarted(rows)
	var ids []string
	for _, r := range rows {
		ids = append(ids, r.run.ID)
	}
	return ids, nil
}

func stepID(runID, name string, attempt int) string {
	return fmt.Sprintf("%s:%s:%d", runID, name, attempt)
}
