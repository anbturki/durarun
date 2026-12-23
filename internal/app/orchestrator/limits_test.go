package orchestrator_test

import (
	"context"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/internal/app/orchestrator"
)

// A run older than its namespace's longest run fails with
// run_duration_exceeded instead of invoking the runner again.
func TestARunPastItsLongestLifeFails(t *testing.T) {
	ctx := context.Background()
	store := openSeeded(t, ctx)
	limits := domain.NamespaceLimits{MaxRunDuration: time.Hour}
	if _, err := store.EnsureNamespace(ctx, domain.NamespaceSpec{ID: domain.DefaultNamespaceID, Limits: limits, LimitsVersion: 1}); err != nil {
		t.Fatalf("ensure namespace: %v", err)
	}
	orch := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Registry: store, Namespaces: store, Clock: fake.NewClock(time.Now().Add(2 * time.Hour)), Log: quietLog(),
		Runner: erroringRunner{err: classifiedErr{msg: "must not be invoked", retriable: false}},
	})
	if _, err := orch.RunOnce(ctx, "run-1"); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	run := mustGetRun(t, ctx, store, "run-1")
	if run.Status != domain.RunFailed || run.Error == nil || run.Error.Code != string(domain.RunFailureRunDurationExceeded) {
		t.Fatalf("run = %s %+v, want failed run_duration_exceeded", run.Status, run.Error)
	}
}

// Approvals leave the engine; a run that asks for one
// fails its step non-retriably with step_kind_unavailable instead of parking.
func TestAnApprovalStepFailsTheRun(t *testing.T) {
	ctx := context.Background()
	store := openSeeded(t, ctx)
	runner := fake.NewRunner([]fake.ScriptStep{
		{Name: "gate", ApproveTool: "issue-refund", ApproveRisk: "high", ApproveArgs: `{"amount":4900}`, ApproveTimeoutMs: 1_800_000},
		{Name: "finish", Data: "done"},
	}, "complete")
	orch := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Registry: store, Runner: runner, Clock: fake.NewClock(time.Now()), Log: quietLog(),
	})
	if out := drive(t, ctx, orch, "run-1"); out.Kind != orchestrator.Done {
		t.Fatalf("outcome = %v, want Done", out.Kind)
	}
	run := mustGetRun(t, ctx, store, "run-1")
	if run.Status != domain.RunFailed || run.Error == nil || run.Error.Code != string(domain.RunFailureStepKindUnavailable) {
		t.Fatalf("run = %s %+v, want failed step_kind_unavailable", run.Status, run.Error)
	}
	if runner.Executions("finish") != 0 {
		t.Fatalf("finish executed %d times, want 0", runner.Executions("finish"))
	}
	apprs, err := store.ListApprovals(ctx, domain.ListApprovalsOptions{NamespaceID: domain.DefaultNamespaceID, RunID: "run-1"})
	if err != nil || len(apprs) != 0 {
		t.Fatalf("ListApprovals = (%v, %v), want none raised", apprs, err)
	}
}
