package orchestrator_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/enginetest/testpg"
	"github.com/anbturki/durarun/internal/app/orchestrator"
	"github.com/anbturki/durarun/protocol"
)

// sleeperRunner emits one long sleep, re-emitting it while the memo is pending (a
// faithful SDK re-parks a pending sleep rather than running past it). It counts
// invokes so a test can prove a parked run is never re-invoked.
type sleeperRunner struct {
	step    string
	ms      int64
	invokes int
}

func (r *sleeperRunner) Invoke(_ context.Context, _, _ string, _ protocol.InvokeRequest) (protocol.InvokeResult, error) {
	r.invokes++
	return protocol.InvokeResult{Opcodes: []protocol.Opcode{
		{Op: protocol.OpSleep, ID: protocol.HashStepID(r.step), Name: r.step, SleepMs: r.ms},
	}}, nil
}

// TestRunAwaitingRunnerStaysQueuedThenParksOnce is the reproduction of the reported
// "parked run flaps to running" (issue #129), traced against the deployed engine: the
// run that was observed flipping had NO steps at all. Its first dispatch found no live
// runner, and the no-runner wait wrote status=waiting - the parked status - so the run
// read as parked before it had ever started, then flipped to running the moment a runner
// appeared. A run pending its first dispatch must stay `queued`; `waiting` must mean
// parked on a durable timer, and once genuinely parked the run must stay parked and be
// re-parked (not re-invoked) by any spurious dispatch before its wake.
func TestRunAwaitingRunnerStaysQueuedThenParksOnce(t *testing.T) {
	ctx := context.Background()
	clk := fake.NewClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	store := testpg.Open(t, clk)

	// The workflow is registered (its definition outlives any runner), but no runner is:
	// exactly the state a run fired before its runner attaches is dispatched into.
	if err := store.RegisterWorkflow(ctx, domain.WorkflowDefinition{
		NamespaceID: domain.DefaultNamespaceID,
		Name:        "order.created", App: "order-app", Retry: domain.DefaultRetryPolicy(),
	}); err != nil {
		t.Fatalf("register workflow: %v", err)
	}
	if _, err := store.CreateRun(ctx, domain.CreateRunInput{
		NamespaceID: domain.DefaultNamespaceID,
		ID:          "run-1", WorkflowName: "order.created", App: "order-app", Input: json.RawMessage(`{}`),
	}); err != nil {
		t.Fatalf("create run: %v", err)
	}

	runner := &sleeperRunner{step: "park", ms: 300_000}
	orch := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Registry: store, Runner: runner, Clock: clk, Log: quietLog(),
	})

	out, err := orch.RunOnce(ctx, "run-1")
	if err != nil {
		t.Fatalf("no-runner pass: %v", err)
	}
	if out.Kind != orchestrator.Parked {
		t.Fatalf("no-runner outcome = %v, want Parked (retry after the no-runner delay)", out.Kind)
	}
	if run := mustGetRun(t, ctx, store, "run-1"); run.Status != domain.RunQueued {
		t.Fatalf("status while awaiting a runner = %s, want %s: the run has not started (no steps), "+
			"so reporting it as parked corrupts the waiting filter and makes it flip to running "+
			"the moment a runner appears", run.Status, domain.RunQueued)
	}
	if steps, _ := store.ListSteps(ctx, "run-1"); len(steps) != 0 {
		t.Fatalf("steps while awaiting a runner = %d, want 0", len(steps))
	}
	if runner.invokes != 0 {
		t.Fatalf("runner invoked %d times with no runner registered, want 0", runner.invokes)
	}

	// A runner attaches; the run's next dispatch executes it for real and parks on its sleep.
	if err := store.Register(ctx, domain.RunnerRegistration{
		NamespaceID: domain.DefaultNamespaceID, App: "order-app", URL: "http://runner.invalid/invoke",
		Workflows: seededWorkflows,
	}); err != nil {
		t.Fatalf("register runner: %v", err)
	}
	clk.Advance(out.RunAfter.Sub(clk.Now()) + time.Millisecond)
	wake := clk.Now().Add(300 * time.Second)

	if out = drive(t, ctx, orch, "run-1"); out.Kind != orchestrator.Parked {
		t.Fatalf("outcome after the runner attached = %v, want Parked on the sleep", out.Kind)
	}
	if !out.RunAfter.Equal(wake) {
		t.Fatalf("parked at %s, want the sleep wake %s", out.RunAfter, wake)
	}
	if run := mustGetRun(t, ctx, store, "run-1"); run.Status != domain.RunWaiting {
		t.Fatalf("status while parked on the sleep = %s, want %s", run.Status, domain.RunWaiting)
	}
	assertStep(t, ctx, store, "park", domain.StepWaiting)
	invokesAtPark := runner.invokes

	// Spurious dispatches before the wake (a reaper sweep, a recovery re-enqueue, a
	// duplicate ready signal): the run must re-park at the same deadline, never re-invoke
	// its handler, and never leave `waiting`.
	for i := range 3 {
		clk.Advance(10 * time.Second)
		out, err := orch.RunOnce(ctx, "run-1")
		if err != nil {
			t.Fatalf("re-drive %d: %v", i, err)
		}
		if out.Kind != orchestrator.Parked || !out.RunAfter.Equal(wake) {
			t.Fatalf("re-drive %d = %v at %s, want Parked at the unchanged wake %s", i, out.Kind, out.RunAfter, wake)
		}
		if run := mustGetRun(t, ctx, store, "run-1"); run.Status != domain.RunWaiting {
			t.Fatalf("re-drive %d flipped a parked run to %s before its timer was due", i, run.Status)
		}
		if runner.invokes != invokesAtPark {
			t.Fatalf("re-drive %d re-invoked the handler of a parked run (%d -> %d)", i, invokesAtPark, runner.invokes)
		}
	}
}
