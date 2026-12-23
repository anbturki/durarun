package sqlstore_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
	"github.com/anbturki/durarun/internal/jsontest"
	"github.com/anbturki/durarun/protocol"
)

func apprStore(t *testing.T) *sqlstore.Store {
	t.Helper()
	store := openPG(t, fake.NewClock(time.Now()))
	return store
}

func TestCreateAndGetApproval(t *testing.T) {
	ctx := context.Background()
	s := apprStore(t)
	if _, err := s.CreateRun(ctx, domain.CreateRunInput{NamespaceID: domain.DefaultNamespaceID, ID: "run-1", WorkflowName: "support-triage", App: "assistant"}); err != nil {
		t.Fatalf("create run: %v", err)
	}
	exp := time.Now().Add(30 * time.Minute)
	created, err := s.CreateApproval(ctx, domain.CreateApprovalInput{
		NamespaceID: domain.DefaultNamespaceID,
		ID:          "apr-1", RunID: "run-1", StepName: "agent-loop", Tool: "issue-refund",
		Args:        json.RawMessage(`{"orderId":"ord_8842","amount":4900}`),
		Risk:        domain.RiskHigh,
		Policy:      "require approval >= $10",
		Summary:     "Refund $49",
		Context:     "verified duplicate charge",
		EscalatesTo: "#support-leads",
		RequestedAt: time.Now(),
		ExpiresAt:   &exp,
	})
	if err != nil {
		t.Fatalf("create approval: %v", err)
	}
	if created.Status != domain.ApprovalPending {
		t.Fatalf("status = %q, want pending", created.Status)
	}
	if created.Workflow != "support-triage" || created.App != "assistant" {
		t.Fatalf("joined run fields = %q/%q, want support-triage/assistant", created.Workflow, created.App)
	}
	if created.Risk != domain.RiskHigh || created.Tool != "issue-refund" {
		t.Fatalf("risk/tool = %q/%q", created.Risk, created.Tool)
	}
	if created.ExpiresAt == nil {
		t.Fatal("expires_at not persisted")
	}
	if created.DecidedAt != nil {
		t.Fatalf("decided_at = %v, want nil on a pending approval", created.DecidedAt)
	}
	var args map[string]any
	if err := json.Unmarshal(created.Args, &args); err != nil || args["orderId"] != "ord_8842" {
		t.Fatalf("args round-trip: %v (%s)", err, created.Args)
	}
}

func TestCreateApprovalDefaultsRisk(t *testing.T) {
	ctx := context.Background()
	s := apprStore(t)
	created, err := s.CreateApproval(ctx, domain.CreateApprovalInput{NamespaceID: domain.DefaultNamespaceID, ID: "apr-1", RunID: "run-x", Tool: "t", RequestedAt: time.Now()})
	if err != nil {
		t.Fatalf("create approval: %v", err)
	}
	if created.Risk != domain.RiskMedium {
		t.Fatalf("risk = %q, want medium (default)", created.Risk)
	}
	if created.ExpiresAt != nil {
		t.Fatalf("expires_at = %v, want nil (no timeout)", created.ExpiresAt)
	}
}

func TestGetApprovalMissing(t *testing.T) {
	ctx := context.Background()
	s := apprStore(t)
	if _, err := s.GetApproval(ctx, "ghost"); !errors.Is(err, domain.ErrApprovalNotFound) {
		t.Fatalf("get missing = %v, want ErrApprovalNotFound", err)
	}
}

func TestParkRunForApproval(t *testing.T) {
	ctx := context.Background()
	s := apprStore(t)
	if _, err := s.CreateRun(ctx, domain.CreateRunInput{NamespaceID: domain.DefaultNamespaceID, ID: "run-1", WorkflowName: "wf", App: "app"}); err != nil {
		t.Fatalf("create run: %v", err)
	}
	if err := s.UpdateRunStatus(ctx, "run-1", domain.RunRunning); err != nil {
		t.Fatalf("run running: %v", err)
	}
	in := domain.ParkApprovalInput{
		Approval: domain.CreateApprovalInput{
			NamespaceID: domain.DefaultNamespaceID,
			ID:          "apr-1", RunID: "run-1", StepName: "gate", Tool: "issue-refund",
			Args: json.RawMessage(`{"amount":4900}`), Risk: domain.RiskHigh, RequestedAt: time.Now(),
		},
		Step: domain.StartStepInput{
			RunID: "run-1", Name: "gate", Index: 0, Attempt: 1,
			Status: domain.StepWaiting, Input: json.RawMessage(`{"tool":"issue-refund"}`),
		},
	}
	if err := s.ParkRunForApproval(ctx, in); err != nil {
		t.Fatalf("park: %v", err)
	}

	run, err := s.GetRun(ctx, "run-1")
	if err != nil {
		t.Fatalf("get run: %v", err)
	}
	if run.Status != domain.RunNeedsAttention {
		t.Fatalf("run status = %q, want needs_attention", run.Status)
	}
	appr, err := s.GetApproval(ctx, "apr-1")
	if err != nil {
		t.Fatalf("get approval: %v", err)
	}
	if appr.Status != domain.ApprovalPending || appr.Risk != domain.RiskHigh {
		t.Fatalf("approval status/risk = %q/%q", appr.Status, appr.Risk)
	}
	steps, err := s.ListSteps(ctx, "run-1")
	if err != nil {
		t.Fatalf("list steps: %v", err)
	}
	if len(steps) != 1 || steps[0].Status != domain.StepWaiting {
		t.Fatalf("steps = %+v, want one waiting", steps)
	}
}

func TestDecideApproval(t *testing.T) {
	ctx := context.Background()
	s := apprStore(t)
	if _, err := s.CreateRun(ctx, domain.CreateRunInput{NamespaceID: domain.DefaultNamespaceID, ID: "run-1", WorkflowName: "wf", App: "app"}); err != nil {
		t.Fatalf("create run: %v", err)
	}
	if err := s.UpdateRunStatus(ctx, "run-1", domain.RunRunning); err != nil {
		t.Fatalf("run running: %v", err)
	}
	park := domain.ParkApprovalInput{
		Approval: domain.CreateApprovalInput{
			NamespaceID: domain.DefaultNamespaceID,
			ID:          "apr-1", RunID: "run-1", StepName: "gate", Tool: "issue-refund",
			Args: json.RawMessage(`{"amount":4900}`), Risk: domain.RiskHigh, RequestedAt: time.Now(),
		},
		Step: domain.StartStepInput{RunID: "run-1", Name: "gate", Attempt: 1, Status: domain.StepWaiting},
	}
	if err := s.ParkRunForApproval(ctx, park); err != nil {
		t.Fatalf("park: %v", err)
	}

	decided, err := s.DecideApproval(ctx, domain.DecideApprovalInput{
		NamespaceID: domain.DefaultNamespaceID,
		ID:          "apr-1", Status: domain.ApprovalApproved, DecidedBy: "user@example.com",
		EditedArgs: json.RawMessage(`{"amount":2500}`), DecidedAt: time.Now(),
	})
	if err != nil {
		t.Fatalf("decide: %v", err)
	}
	if decided.Status != domain.ApprovalApproved || decided.DecidedBy != "user@example.com" || decided.DecidedAt == nil {
		t.Fatalf("decided approval = %+v, want approved by ali with a decidedAt", decided)
	}

	run, err := s.GetRun(ctx, "run-1")
	if err != nil {
		t.Fatalf("get run: %v", err)
	}
	if run.Status != domain.RunQueued {
		t.Fatalf("run status = %q, want queued (resumed)", run.Status)
	}
	steps, err := s.ListSteps(ctx, "run-1")
	if err != nil || len(steps) != 1 {
		t.Fatalf("list steps = (%v, %v), want one", steps, err)
	}
	if steps[0].Status != domain.StepSucceeded {
		t.Fatalf("gate step = %q, want succeeded", steps[0].Status)
	}
	var payload domain.ApprovalDecision
	if err := json.Unmarshal(steps[0].Output, &payload); err != nil {
		t.Fatalf("decode step output: %v (%s)", err, steps[0].Output)
	}
	if payload.Status != domain.ApprovalApproved || payload.DecidedBy != "user@example.com" {
		t.Fatalf("decision payload = %+v", payload)
	}
	if !jsontest.SameJSON(t, payload.Args, `{"amount":2500}`) {
		t.Fatalf("decision args = %s, want the edited args", payload.Args)
	}
}

func TestDecideApprovalErrors(t *testing.T) {
	ctx := context.Background()
	s := apprStore(t)
	if _, err := s.CreateRun(ctx, domain.CreateRunInput{NamespaceID: domain.DefaultNamespaceID, ID: "run-1", WorkflowName: "wf", App: "app"}); err != nil {
		t.Fatalf("create run: %v", err)
	}
	if _, err := s.DecideApproval(ctx, domain.DecideApprovalInput{NamespaceID: domain.DefaultNamespaceID, ID: "ghost", Status: domain.ApprovalApproved, DecidedAt: time.Now()}); !errors.Is(err, domain.ErrApprovalNotFound) {
		t.Fatalf("decide missing = %v, want ErrApprovalNotFound", err)
	}

	park := domain.ParkApprovalInput{
		Approval: domain.CreateApprovalInput{NamespaceID: domain.DefaultNamespaceID, ID: "apr-1", RunID: "run-1", StepName: "gate", Tool: "t", RequestedAt: time.Now()},
		Step:     domain.StartStepInput{RunID: "run-1", Name: "gate", Attempt: 1, Status: domain.StepWaiting},
	}
	if err := s.ParkRunForApproval(ctx, park); err != nil {
		t.Fatalf("park: %v", err)
	}
	if _, err := s.DecideApproval(ctx, domain.DecideApprovalInput{NamespaceID: domain.DefaultNamespaceID, ID: "apr-1", Status: domain.ApprovalApproved, DecidedAt: time.Now()}); err != nil {
		t.Fatalf("first decide: %v", err)
	}
	if _, err := s.DecideApproval(ctx, domain.DecideApprovalInput{NamespaceID: domain.DefaultNamespaceID, ID: "apr-1", Status: domain.ApprovalDenied, DecidedAt: time.Now()}); !errors.Is(err, domain.ErrApprovalNotOpen) {
		t.Fatalf("second decide = %v, want ErrApprovalNotOpen", err)
	}
}

func TestDecideApprovalWrongNamespaceIsNotFound(t *testing.T) {
	ctx := context.Background()
	s := apprStore(t)
	if _, err := s.CreateRun(ctx, domain.CreateRunInput{ID: "run-1", WorkflowName: "wf", App: "app", NamespaceID: "tenant-a"}); err != nil {
		t.Fatalf("create run: %v", err)
	}
	park := domain.ParkApprovalInput{
		Approval: domain.CreateApprovalInput{ID: "apr-1", NamespaceID: "tenant-a", RunID: "run-1", StepName: "gate", Tool: "t", RequestedAt: time.Now()},
		Step:     domain.StartStepInput{RunID: "run-1", Name: "gate", Attempt: 1, Status: domain.StepWaiting},
	}
	if err := s.ParkRunForApproval(ctx, park); err != nil {
		t.Fatalf("park: %v", err)
	}
	// A decide carrying a different namespace must not mutate the row, and must be
	// indistinguishable from a missing approval (no cross-tenant existence leak).
	if _, err := s.DecideApproval(ctx, domain.DecideApprovalInput{
		ID: "apr-1", NamespaceID: "tenant-b", Status: domain.ApprovalApproved, DecidedAt: time.Now(),
	}); !errors.Is(err, domain.ErrApprovalNotFound) {
		t.Fatalf("cross-namespace decide = %v, want ErrApprovalNotFound", err)
	}
	appr, err := s.GetApproval(ctx, "apr-1")
	if err != nil {
		t.Fatalf("get approval: %v", err)
	}
	if appr.Status != domain.ApprovalPending {
		t.Fatalf("approval status = %q, want still pending (untouched)", appr.Status)
	}
}

func TestEscalateExpiredApprovals(t *testing.T) {
	ctx := context.Background()
	s := apprStore(t)
	if _, err := s.CreateRun(ctx, domain.CreateRunInput{NamespaceID: domain.DefaultNamespaceID, ID: "run-1", WorkflowName: "wf", App: "app"}); err != nil {
		t.Fatalf("create run: %v", err)
	}
	if err := s.UpdateRunStatus(ctx, "run-1", domain.RunNeedsAttention); err != nil {
		t.Fatalf("suspend run: %v", err)
	}
	now := time.Now()
	past := now.Add(-time.Minute)
	future := now.Add(time.Hour)
	mk := func(id string, exp *time.Time) {
		if _, err := s.CreateApproval(ctx, domain.CreateApprovalInput{
			NamespaceID: domain.DefaultNamespaceID,
			ID:          id, RunID: "run-1", Tool: "t", RequestedAt: now.Add(-time.Hour), ExpiresAt: exp,
		}); err != nil {
			t.Fatalf("create approval %s: %v", id, err)
		}
	}
	mk("expired", &past)
	mk("future", &future)
	mk("no-timeout", nil)

	escalated, err := s.EscalateExpiredApprovals(ctx, now)
	if err != nil {
		t.Fatalf("escalate: %v", err)
	}
	if len(escalated) != 1 || escalated[0].ID != "expired" {
		t.Fatalf("escalated = %+v, want just [expired]", escalated)
	}
	if escalated[0].Status != domain.ApprovalEscalated {
		t.Fatalf("escalated status = %q, want escalated", escalated[0].Status)
	}
	// The run stays suspended - escalation never resumes it.
	if run, _ := s.GetRun(ctx, "run-1"); run.Status != domain.RunNeedsAttention {
		t.Fatalf("run status = %q, want needs_attention (unchanged)", run.Status)
	}
	// Idempotent: a second sweep re-escalates nothing (guarded on pending).
	again, err := s.EscalateExpiredApprovals(ctx, now)
	if err != nil || len(again) != 0 {
		t.Fatalf("second sweep = (%v, %v), want none", again, err)
	}
	if a, _ := s.GetApproval(ctx, "future"); a.Status != domain.ApprovalPending {
		t.Fatalf("future approval = %q, want still pending", a.Status)
	}
	if a, _ := s.GetApproval(ctx, "no-timeout"); a.Status != domain.ApprovalPending {
		t.Fatalf("no-timeout approval = %q, want still pending", a.Status)
	}
}

func TestParkRunForApprovalIsIdempotent(t *testing.T) {
	ctx := context.Background()
	s := apprStore(t)
	if _, err := s.CreateRun(ctx, domain.CreateRunInput{NamespaceID: domain.DefaultNamespaceID, ID: "run-1", WorkflowName: "wf", App: "app"}); err != nil {
		t.Fatalf("create run: %v", err)
	}
	in := domain.ParkApprovalInput{
		Approval: domain.CreateApprovalInput{NamespaceID: domain.DefaultNamespaceID, ID: "apr-1", RunID: "run-1", StepName: "gate", Tool: "t", RequestedAt: time.Now()},
		Step:     domain.StartStepInput{RunID: "run-1", Name: "gate", Attempt: 1, Status: domain.StepWaiting},
	}
	if err := s.ParkRunForApproval(ctx, in); err != nil {
		t.Fatalf("park 1: %v", err)
	}
	if err := s.ParkRunForApproval(ctx, in); err != nil {
		t.Fatalf("park 2 (replay): %v", err)
	}
	all, err := s.ListApprovals(ctx, domain.ListApprovalsOptions{NamespaceID: domain.DefaultNamespaceID, RunID: "run-1"})
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(all) != 1 {
		t.Fatalf("approvals = %d, want 1 (no duplicate on replay)", len(all))
	}
	steps, err := s.ListSteps(ctx, "run-1")
	if err != nil {
		t.Fatalf("list steps: %v", err)
	}
	if len(steps) != 1 {
		t.Fatalf("steps = %d, want 1 (upsert not duplicate)", len(steps))
	}
}

func TestListApprovals(t *testing.T) {
	ctx := context.Background()
	s := apprStore(t)
	for _, id := range []string{"run-1", "run-2"} {
		if _, err := s.CreateRun(ctx, domain.CreateRunInput{NamespaceID: domain.DefaultNamespaceID, ID: id, WorkflowName: "wf", App: "app"}); err != nil {
			t.Fatalf("create run: %v", err)
		}
	}
	mk := func(id, runID string) {
		if _, err := s.CreateApproval(ctx, domain.CreateApprovalInput{NamespaceID: domain.DefaultNamespaceID, ID: id, RunID: runID, Tool: "t", RequestedAt: time.Now()}); err != nil {
			t.Fatalf("create approval %s: %v", id, err)
		}
	}
	mk("apr-1", "run-1")
	mk("apr-2", "run-1")
	mk("apr-3", "run-2")

	all, err := s.ListApprovals(ctx, domain.ListApprovalsOptions{NamespaceID: domain.DefaultNamespaceID})
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(all) != 3 {
		t.Fatalf("list all = %d, want 3", len(all))
	}
	byRun, err := s.ListApprovals(ctx, domain.ListApprovalsOptions{NamespaceID: domain.DefaultNamespaceID, RunID: "run-1"})
	if err != nil {
		t.Fatalf("list by run: %v", err)
	}
	if len(byRun) != 2 {
		t.Fatalf("list run-1 = %d, want 2", len(byRun))
	}
	byStatus, err := s.ListApprovals(ctx, domain.ListApprovalsOptions{NamespaceID: domain.DefaultNamespaceID, Status: domain.ApprovalApproved})
	if err != nil {
		t.Fatalf("list by status: %v", err)
	}
	if len(byStatus) != 0 {
		t.Fatalf("list approved = %d, want 0 (all pending)", len(byStatus))
	}
}

// A run that goes terminal while parked on an approval must close that approval.
// The inbox lists by approval status while the decide path requires the run to still
// be awaiting a decision, so an approval left open on a cancelled/failed run is a
// ghost: listed as actionable, but every decision on it is refused. Both terminal
// paths (cancel and cascade-fail) sweep it, and a stale decide then reports the
// honest ErrApprovalNotOpen rather than "run is not awaiting a decision".
func TestTerminalRunClosesOpenApprovals(t *testing.T) {
	goTerminal := map[string]func(*sqlstore.Store, context.Context) error{
		"CancelRun": func(s *sqlstore.Store, ctx context.Context) error {
			return s.CancelRun(ctx, "run-1")
		},
		"FailRunCascade": func(s *sqlstore.Store, ctx context.Context) error {
			_, err := s.FailRunCascade(ctx, "run-1", protocol.StepError{Message: "boom"})
			return err
		},
	}
	for name, terminal := range goTerminal {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			s := apprStore(t)
			if _, err := s.CreateRun(ctx, domain.CreateRunInput{NamespaceID: domain.DefaultNamespaceID, ID: "run-1", WorkflowName: "wf", App: "app"}); err != nil {
				t.Fatalf("create run: %v", err)
			}
			if err := s.UpdateRunStatus(ctx, "run-1", domain.RunRunning); err != nil {
				t.Fatalf("run running: %v", err)
			}
			if err := s.ParkRunForApproval(ctx, domain.ParkApprovalInput{
				Approval: domain.CreateApprovalInput{
					NamespaceID: domain.DefaultNamespaceID,
					ID:          "apr-1", RunID: "run-1", StepName: "gate", Tool: "issue-refund", RequestedAt: time.Now(),
				},
				Step: domain.StartStepInput{RunID: "run-1", Name: "gate", Attempt: 1, Status: domain.StepWaiting},
			}); err != nil {
				t.Fatalf("park: %v", err)
			}

			if err := terminal(s, ctx); err != nil {
				t.Fatalf("%s: %v", name, err)
			}

			appr, err := s.GetApproval(ctx, "apr-1")
			if err != nil {
				t.Fatalf("get approval: %v", err)
			}
			if appr.Status != domain.ApprovalCancelled {
				t.Fatalf("approval status = %q, want cancelled", appr.Status)
			}
			if appr.Status.IsOpen() || appr.Status.IsDecision() {
				t.Fatalf("cancelled approval reports open=%v decision=%v, want both false",
					appr.Status.IsOpen(), appr.Status.IsDecision())
			}

			// The inbox lists the open statuses; a cancelled approval must not appear.
			for _, open := range domain.OpenApprovalStatuses {
				listed, err := s.ListApprovals(ctx, domain.ListApprovalsOptions{NamespaceID: domain.DefaultNamespaceID, Status: open})
				if err != nil {
					t.Fatalf("list %s: %v", open, err)
				}
				if len(listed) != 0 {
					t.Fatalf("inbox lists %d %s approval(s) on a terminal run, want none", len(listed), open)
				}
			}

			if _, err := s.DecideApproval(ctx, domain.DecideApprovalInput{
				NamespaceID: domain.DefaultNamespaceID,
				ID:          "apr-1", Status: domain.ApprovalApproved, DecidedAt: time.Now(),
			}); !errors.Is(err, domain.ErrApprovalNotOpen) {
				t.Fatalf("stale decide = %v, want ErrApprovalNotOpen", err)
			}
		})
	}
}

// Pausing a run parked at an approval gate must be refused, not silently applied. A pause
// moves the run out of needs_attention, which the decide path requires - so the approval
// would stay open and listed in the inbox while every decision on it failed.
func TestPauseNeverStrandsAnOpenApproval(t *testing.T) {
	byWhom := map[string]domain.PausedBy{
		"manual": {Reason: domain.PauseManual, Since: time.Now()},
	}
	for name, by := range byWhom {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			s := apprStore(t)
			if _, err := s.CreateRun(ctx, domain.CreateRunInput{NamespaceID: domain.DefaultNamespaceID, ID: "run-1", WorkflowName: "wf", App: "app"}); err != nil {
				t.Fatalf("create run: %v", err)
			}
			if err := s.UpdateRunStatus(ctx, "run-1", domain.RunRunning); err != nil {
				t.Fatalf("run running: %v", err)
			}
			if err := s.ParkRunForApproval(ctx, domain.ParkApprovalInput{
				Approval: domain.CreateApprovalInput{
					NamespaceID: domain.DefaultNamespaceID,
					ID:          "apr-1", RunID: "run-1", StepName: "gate", Tool: "issue-refund", RequestedAt: time.Now(),
				},
				Step: domain.StartStepInput{RunID: "run-1", Name: "gate", Attempt: 1, Status: domain.StepWaiting},
			}); err != nil {
				t.Fatalf("park: %v", err)
			}

			if err := s.PauseRun(ctx, "run-1", by); !errors.Is(err, domain.ErrRunNotPausable) {
				t.Fatalf("pause parked run = %v, want ErrRunNotPausable", err)
			}

			run, err := s.GetRun(ctx, "run-1")
			if err != nil {
				t.Fatalf("get run: %v", err)
			}
			if run.Status != domain.RunNeedsAttention {
				t.Fatalf("run status = %q, want needs_attention (the gate must survive the pause)", run.Status)
			}

			// The gate is still decidable: the inbox lists it and the decision goes through.
			listed, err := s.ListApprovals(ctx, domain.ListApprovalsOptions{NamespaceID: domain.DefaultNamespaceID, Status: domain.ApprovalPending})
			if err != nil {
				t.Fatalf("list approvals: %v", err)
			}
			if len(listed) != 1 {
				t.Fatalf("inbox lists %d pending approval(s), want 1", len(listed))
			}
			if _, err := s.DecideApproval(ctx, domain.DecideApprovalInput{
				NamespaceID: domain.DefaultNamespaceID,
				ID:          "apr-1", Status: domain.ApprovalApproved, DecidedBy: "admin", DecidedAt: time.Now(),
			}); err != nil {
				t.Fatalf("decide after a refused pause: %v, want the decision to succeed", err)
			}
		})
	}
}

// A decided approval must survive its run going terminal: the sweep closes only the
// still-open ones, so the record of who approved what is never overwritten.
func TestTerminalRunKeepsDecidedApprovals(t *testing.T) {
	ctx := context.Background()
	s := apprStore(t)
	if _, err := s.CreateRun(ctx, domain.CreateRunInput{NamespaceID: domain.DefaultNamespaceID, ID: "run-1", WorkflowName: "wf", App: "app"}); err != nil {
		t.Fatalf("create run: %v", err)
	}
	if err := s.ParkRunForApproval(ctx, domain.ParkApprovalInput{
		Approval: domain.CreateApprovalInput{NamespaceID: domain.DefaultNamespaceID, ID: "apr-1", RunID: "run-1", StepName: "gate", Tool: "t", RequestedAt: time.Now()},
		Step:     domain.StartStepInput{RunID: "run-1", Name: "gate", Attempt: 1, Status: domain.StepWaiting},
	}); err != nil {
		t.Fatalf("park: %v", err)
	}
	if _, err := s.DecideApproval(ctx, domain.DecideApprovalInput{
		NamespaceID: domain.DefaultNamespaceID,
		ID:          "apr-1", Status: domain.ApprovalApproved, DecidedBy: "ali", DecidedAt: time.Now(),
	}); err != nil {
		t.Fatalf("decide: %v", err)
	}

	if err := s.CancelRun(ctx, "run-1"); err != nil {
		t.Fatalf("cancel: %v", err)
	}

	appr, err := s.GetApproval(ctx, "apr-1")
	if err != nil {
		t.Fatalf("get approval: %v", err)
	}
	if appr.Status != domain.ApprovalApproved || appr.DecidedBy != "ali" {
		t.Fatalf("approval = %q by %q, want the approved decision intact", appr.Status, appr.DecidedBy)
	}
}
