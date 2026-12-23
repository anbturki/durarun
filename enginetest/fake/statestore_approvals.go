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
	defaultApprovalLimit = 100
	maxApprovalLimit     = 1000
	initialParkAttempt   = 1
)

type approvalRow struct {
	approval domain.Approval
}

func newApprovalRow(in domain.CreateApprovalInput) (*approvalRow, error) {
	args, err := jsonColumn(in.Args)
	if err != nil {
		return nil, wrap("create approval", err)
	}
	onTimeout := in.OnTimeout
	if onTimeout == "" {
		onTimeout = domain.OnTimeoutEscalate
	}
	return &approvalRow{approval: domain.Approval{
		ID: in.ID, NamespaceID: in.NamespaceID, RunID: in.RunID, StepName: in.StepName, Tool: in.Tool, Args: args,
		Risk: in.Risk.OrDefault(), Policy: in.Policy, Summary: in.Summary, Context: in.Context, EscalatesTo: in.EscalatesTo,
		Allow: slices.Clone(in.Allow), Status: domain.ApprovalPending, RequestedAt: pgTime(in.RequestedAt),
		ExpiresAt: pgTimePtr(in.ExpiresAt), OnTimeout: onTimeout, DecidedVia: domain.DecidedViaUnrecorded, RaisedBy: in.RaisedBy,
	}}, nil
}

func (s *StateStore) readApproval(a *approvalRow) domain.Approval {
	out := a.approval
	out.Args, out.Response, out.EditedArgs = cloneJSON(a.approval.Args), cloneJSON(a.approval.Response), cloneJSON(a.approval.EditedArgs)
	out.Allow = nil
	if len(a.approval.Allow) > 0 {
		out.Allow = slices.Clone(a.approval.Allow)
	}
	out.ExpiresAt, out.DecidedAt = cloneTime(a.approval.ExpiresAt), cloneTime(a.approval.DecidedAt)
	out.Workflow, out.App = "", ""
	if r, ok := s.runs[a.approval.RunID]; ok {
		out.Workflow, out.App = r.run.WorkflowName, r.run.App
	}
	return out
}

func (s *StateStore) ParkRunForApproval(_ context.Context, in domain.ParkApprovalInput) error {
	if err := requireNamespace(in.Approval.NamespaceID); err != nil {
		return err
	}
	row, err := newApprovalRow(in.Approval)
	if err != nil {
		return err
	}
	input, err := jsonColumn(in.Step.Input)
	if err != nil {
		return wrap("park for approval step", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.runs[in.Step.RunID]
	if !ok {
		return wrap("park for approval step", errMissingParent)
	}
	existing, taken := s.stepAt(in.Step.RunID, in.Step.Name, in.Step.Attempt)
	if taken {
		return wrap("park for approval step", errDuplicateKey)
	}
	seq := r.allocSeq()
	if _, exists := s.approvals[row.approval.ID]; !exists {
		s.approvals[row.approval.ID] = row
	}
	if existing == nil {
		now := s.now()
		existing = &stepRow{step: domain.Step{ID: stepID(in.Step.RunID, in.Step.Name, in.Step.Attempt), RunID: in.Step.RunID, Name: in.Step.Name, Index: in.Step.Index, Attempt: in.Step.Attempt, StartedAt: &now}}
		s.steps[existing.step.ID] = existing
	}
	existing.step.Status, existing.step.Input = in.Step.Status, input
	suspends := !r.terminal()
	if suspends {
		name := in.Step.Name
		r.run.Status, r.currentStep = domain.RunNeedsAttention, &name
	}
	index := in.Step.Index
	frame := domain.StepStatusPayload{Name: in.Step.Name, Status: string(in.Step.Status), Attempt: in.Step.Attempt, Index: &index}
	if err := s.insertFrame(r, seq, domain.TimelineKindStepStatus, frame, ""); err != nil {
		return err
	}
	if suspends {
		return s.appendRunStatus(r, domain.RunStatusPayload{Status: string(domain.RunNeedsAttention)})
	}
	return nil
}

func (s *StateStore) openApproval(id, namespaceID string) (*approvalRow, error) {
	a, ok := s.approvals[id]
	if !ok || a.approval.NamespaceID != namespaceID {
		return nil, domain.ErrApprovalNotFound
	}
	if !a.approval.Status.IsOpen() {
		return nil, domain.ErrApprovalNotOpen
	}
	return a, nil
}

func (s *StateStore) DecideApproval(_ context.Context, in domain.DecideApprovalInput) (domain.Approval, error) {
	edited, err := jsonColumn(in.EditedArgs)
	if err != nil {
		return domain.Approval{}, wrap("decide approval stamp", err)
	}
	response, err := jsonColumn(in.Response)
	if err != nil {
		return domain.Approval{}, wrap("decide approval stamp", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	a, err := s.openApproval(in.ID, in.NamespaceID)
	if err != nil {
		return domain.Approval{}, err
	}
	if !domain.AllowsDecision(a.approval.Allow, in.Decision) {
		return domain.Approval{}, domain.ErrApprovalDecisionNotAllowed
	}
	effectiveArgs := in.EditedArgs
	if effectiveArgs == nil {
		effectiveArgs = a.approval.Args
	}
	payload, err := json.Marshal(domain.ApprovalDecision{
		Status: in.Status, Decision: in.Decision, Args: effectiveArgs, DecidedBy: in.DecidedBy,
		DecidedVia: in.DecidedVia, Reason: in.Reason, Response: in.Response,
	})
	if err != nil {
		return domain.Approval{}, wrap("decide approval payload", err)
	}
	r, ok := s.runs[a.approval.RunID]
	if !ok || r.run.Status != domain.RunNeedsAttention {
		return domain.Approval{}, domain.ErrRunNotAwaitingAttention
	}

	decidedAt := pgTime(in.DecidedAt)
	a.approval.Status, a.approval.Decision, a.approval.DecidedBy, a.approval.DecidedVia = in.Status, in.Decision, in.DecidedBy, in.DecidedVia
	a.approval.EditedArgs, a.approval.Reason, a.approval.Response, a.approval.DecidedAt = edited, in.Reason, response, &decidedAt
	s.settleParkedStep(r, a.approval.StepName, func(st *stepRow, now time.Time) domain.StepStatusPayload {
		st.settle(domain.StepSucceeded, now)
		st.step.Output = cloneJSON(payload)
		return domain.StepStatusPayload{Name: a.approval.StepName, Status: string(domain.StepSucceeded), Attempt: initialParkAttempt}
	})
	r.run.Status = domain.RunQueued
	if err := s.appendRunStatus(r, domain.RunStatusPayload{Status: string(domain.RunQueued)}); err != nil {
		return domain.Approval{}, err
	}
	return s.readApproval(a), nil
}

// settleParkedStep spends a timeline number, applies settle to every waiting step of the
// gate's name and records one frame when any changed, as sqlstore's guarded UPDATE does.
func (s *StateStore) settleParkedStep(r *runRow, name string, settle func(*stepRow, time.Time) domain.StepStatusPayload) {
	seq := r.allocSeq()
	now := s.now()
	var frame *domain.StepStatusPayload
	for _, st := range s.steps {
		if st.step.RunID == r.run.ID && st.step.Name == name && st.step.Status == domain.StepWaiting {
			p := settle(st, now)
			frame = &p
		}
	}
	if frame != nil {
		_ = s.insertFrame(r, seq, domain.TimelineKindStepStatus, *frame, "")
	}
}

func (s *StateStore) GetApproval(_ context.Context, id string) (domain.Approval, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	a, ok := s.approvals[id]
	if !ok {
		return domain.Approval{}, domain.ErrApprovalNotFound
	}
	return s.readApproval(a), nil
}

func (s *StateStore) ListApprovals(_ context.Context, opts domain.ListApprovalsOptions) ([]domain.Approval, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var rows []*approvalRow
	for _, a := range s.approvals {
		inScope := a.approval.NamespaceID == opts.NamespaceID
		statusOK := opts.Status == "" || a.approval.Status == opts.Status
		runOK := opts.RunID == "" || a.approval.RunID == opts.RunID
		if inScope && statusOK && runOK {
			rows = append(rows, a)
		}
	}
	slices.SortFunc(rows, func(a, b *approvalRow) int {
		if c := b.approval.RequestedAt.Compare(a.approval.RequestedAt); c != 0 {
			return c
		}
		return strings.Compare(b.approval.ID, a.approval.ID)
	})
	return s.readApprovals(limitRows(rows, clampLimit(opts.Limit, defaultApprovalLimit, maxApprovalLimit))), nil
}

func (s *StateStore) readApprovals(rows []*approvalRow) []domain.Approval {
	out := make([]domain.Approval, len(rows))
	for i, a := range rows {
		out[i] = s.readApproval(a)
	}
	return out
}

func expired(a *approvalRow, now time.Time) bool {
	return a.approval.ExpiresAt != nil && !a.approval.ExpiresAt.After(now)
}

func (s *StateStore) EscalateExpiredApprovals(_ context.Context, now time.Time) ([]domain.Approval, error) {
	now = pgTime(now)
	s.mu.Lock()
	defer s.mu.Unlock()
	var rows []*approvalRow
	for _, a := range s.approvals {
		escalates := a.approval.Status == domain.ApprovalPending && a.approval.OnTimeout == domain.OnTimeoutEscalate
		if escalates && expired(a, now) {
			a.approval.Status = domain.ApprovalEscalated
			rows = append(rows, a)
		}
	}
	slices.SortFunc(rows, func(a, b *approvalRow) int { return strings.Compare(a.approval.ID, b.approval.ID) })
	return s.readApprovals(rows), nil
}

func (s *StateStore) ListExpiredApprovals(_ context.Context, now time.Time) ([]domain.Approval, error) {
	now = pgTime(now)
	s.mu.Lock()
	defer s.mu.Unlock()
	var rows []*approvalRow
	for _, a := range s.approvals {
		decides := a.approval.Status.IsOpen() && a.approval.OnTimeout != domain.OnTimeoutEscalate
		if decides && expired(a, now) {
			rows = append(rows, a)
		}
	}
	slices.SortFunc(rows, func(a, b *approvalRow) int {
		if c := a.approval.ExpiresAt.Compare(*b.approval.ExpiresAt); c != 0 {
			return c
		}
		return strings.Compare(a.approval.ID, b.approval.ID)
	})
	return s.readApprovals(limitRows(rows, maxApprovalLimit)), nil
}

func (s *StateStore) CloseApprovalForTimeout(_ context.Context, in domain.CloseApprovalInput) (bool, error) {
	errJSON, err := json.Marshal(in.Error)
	if err != nil {
		return false, wrap("close approval", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	a, err := s.openApproval(in.ID, in.NamespaceID)
	if err != nil {
		return false, err
	}
	now := s.now()
	a.approval.Status, a.approval.DecidedBy, a.approval.DecidedVia, a.approval.DecidedAt = domain.ApprovalCancelled, domain.SystemTimeoutActor, domain.DecidedViaTimeout, &now
	r, ok := s.runs[a.approval.RunID]
	if !ok {
		return false, nil
	}
	stepErr := in.Error
	s.settleParkedStep(r, a.approval.StepName, func(st *stepRow, now time.Time) domain.StepStatusPayload {
		st.settle(domain.StepFailed, now)
		st.errJSON = cloneJSON(errJSON)
		return domain.StepStatusPayload{Name: a.approval.StepName, Status: string(domain.StepFailed), Attempt: initialParkAttempt, Error: &stepErr}
	})
	if r.terminal() {
		return false, nil
	}
	s.failRun(r, errJSON, now)
	return true, s.appendRunStatus(r, domain.RunStatusPayload{Status: string(domain.RunFailed)})
}
