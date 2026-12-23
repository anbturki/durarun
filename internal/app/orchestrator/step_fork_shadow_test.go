package orchestrator_test

import (
	"context"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/internal/app/orchestrator"
	"github.com/anbturki/durarun/protocol"
)

func createForkRun(t *testing.T, ctx context.Context, store interface {
	CreateRun(context.Context, domain.CreateRunInput) (domain.Run, error)
}, id string) {
	t.Helper()
	if _, err := store.CreateRun(ctx, domain.CreateRunInput{
		NamespaceID: domain.DefaultNamespaceID,
		ID:          id, WorkflowName: "order.created", App: "order-app",
		Fork: &domain.ForkSpec{Step: "draft", Model: "model-b"},
	}); err != nil {
		t.Fatalf("create fork run: %v", err)
	}
}

func stepByName(t *testing.T, ctx context.Context, store interface {
	ListSteps(context.Context, string) ([]domain.Step, error)
}, runID, name string) domain.Step {
	t.Helper()
	steps, err := store.ListSteps(ctx, runID)
	if err != nil {
		t.Fatalf("list steps: %v", err)
	}
	for _, s := range steps {
		if s.Name == name {
			return s
		}
	}
	t.Fatalf("step %q not found in %v", name, steps)
	return domain.Step{}
}

// TestShadowForkSuppressesEmit: a shadow fork (run.Fork set) renders an emit as a completed
// step but does not publish it, so re-running a finished run to compare a change never fans
// out real downstream runs.
func TestShadowForkSuppressesEmit(t *testing.T) {
	ctx := context.Background()
	store := openSeeded(t, ctx)
	createForkRun(t, ctx, store, "fork-1")

	dispatcher := &captureDispatcher{}
	orch := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Registry: store, Clock: fake.NewClock(time.Now()),
		Dispatcher: dispatcher, Log: quietLog(),
		Runner: fake.NewRunner([]fake.ScriptStep{
			{Name: "announce", EmitEvent: "order.shipped", EmitData: "o-1"},
			{Name: "after", Data: "done"},
		}, "complete"),
	})
	if out := drive(t, ctx, orch, "fork-1"); out.Kind != orchestrator.Done {
		t.Fatalf("outcome = %v, want Done", out.Kind)
	}

	if len(dispatcher.events) != 0 {
		t.Fatalf("shadow fork emitted %d events, want 0 (suppressed)", len(dispatcher.events))
	}
	if s := stepByName(t, ctx, store, "fork-1", "announce"); s.Status != domain.StepSucceeded {
		t.Fatalf("announce step = %q, want succeeded (rendered, not delivered)", s.Status)
	}
	if run := mustGetRun(t, ctx, store, "fork-1"); run.Status != domain.RunSucceeded {
		t.Fatalf("fork run status = %q, want succeeded", run.Status)
	}
}

// TestShadowForkResolvesRunWorkflowNull: a shadow fork does not spawn child runs; the
// runWorkflow step renders and resolves to null (no child), so the run does not park on a
// child and there is nothing to enqueue.
func TestShadowForkResolvesRunWorkflowNull(t *testing.T) {
	ctx := context.Background()
	store := openSeeded(t, ctx)
	createForkRun(t, ctx, store, "fork-1")

	orch := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Registry: store, Clock: fake.NewClock(time.Now()),
		Dispatcher: &captureDispatcher{}, Log: quietLog(),
		Runner: newBatchRunner("done", []protocol.Opcode{childOp("call", "child.wf")}),
	})
	if out := drive(t, ctx, orch, "fork-1"); out.Kind != orchestrator.Done {
		t.Fatalf("outcome = %v, want Done (not parked on a child)", out.Kind)
	}

	call := stepByName(t, ctx, store, "fork-1", "call")
	if call.Status != domain.StepSucceeded {
		t.Fatalf("call step = %q, want succeeded (resolved null, no child)", call.Status)
	}
	if len(call.Output) != 0 && string(call.Output) != "null" {
		t.Fatalf("call output = %s, want null (no child result)", call.Output)
	}
	if run := mustGetRun(t, ctx, store, "fork-1"); run.Status != domain.RunSucceeded {
		t.Fatalf("fork run status = %q, want succeeded", run.Status)
	}
}
