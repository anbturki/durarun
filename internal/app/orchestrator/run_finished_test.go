package orchestrator_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/internal/app/orchestrator"
)

func finishedSubscriber(t *testing.T, ctx context.Context, s interface {
	RegisterWorkflow(context.Context, domain.WorkflowDefinition) error
}) {
	t.Helper()
	if err := s.RegisterWorkflow(ctx, domain.WorkflowDefinition{
		NamespaceID: domain.DefaultNamespaceID,
		Name:        "grade", App: "order-app", Retry: domain.DefaultRetryPolicy(),
		Triggers: []domain.Trigger{{Kind: domain.TriggerEvent, EventPattern: domain.RunFinishedEvent}},
	}); err != nil {
		t.Fatalf("register subscriber: %v", err)
	}
}

// TestRunFinishedEmitsToSubscribers: a run reaching success publishes workflows/run.finished
// (its identity and outcome, never its output, at depth+1) when a workflow subscribes.
func TestRunFinishedEmitsToSubscribers(t *testing.T) {
	ctx := context.Background()
	store := openSeeded(t, ctx)
	finishedSubscriber(t, ctx, store)

	dispatcher := &captureDispatcher{}
	orch := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Registry: store, Clock: fake.NewClock(time.Now()),
		Dispatcher: dispatcher, Log: quietLog(), Runner: newBatchRunner("done"),
	})
	if out := drive(t, ctx, orch, "run-1"); out.Kind != orchestrator.Done {
		t.Fatalf("outcome = %v, want Done", out.Kind)
	}

	if len(dispatcher.events) != 1 {
		t.Fatalf("emitted %d events, want 1 run-finished", len(dispatcher.events))
	}
	ev := dispatcher.events[0]
	if ev.Name != domain.RunFinishedEvent || ev.App != "order-app" {
		t.Fatalf("event = %+v, want %s / order-app", ev, domain.RunFinishedEvent)
	}
	var payload domain.RunEventData
	if err := json.Unmarshal(ev.Data, &payload); err != nil {
		t.Fatalf("payload: %v", err)
	}
	if payload != (domain.RunEventData{RunID: "run-1", Workflow: "order.created", App: "order-app", Status: string(domain.RunSucceeded)}) {
		t.Fatalf("payload = %+v, want run-1 / order.created / order-app / succeeded", payload)
	}
	if dispatcher.depths[0] != 1 {
		t.Fatalf("depth = %d, want 1 (finished run depth 0 + 1)", dispatcher.depths[0])
	}
}

// TestRunFinishedFiresOnFailure: a terminally failed run also emits run-finished, with
// status failed and its failure code.
func TestRunFinishedFiresOnFailure(t *testing.T) {
	ctx := context.Background()
	store := openSeeded(t, ctx)
	finishedSubscriber(t, ctx, store)

	dispatcher := &captureDispatcher{}
	orch := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Registry: store, Clock: fake.NewClock(time.Now()),
		Dispatcher: dispatcher, Log: quietLog(),
		Runner: fake.NewRunner([]fake.ScriptStep{{Name: "boom", FailFirst: 1, NonRetriable: true}}, "complete"),
	})
	if out := drive(t, ctx, orch, "run-1"); out.Kind != orchestrator.Done {
		t.Fatalf("outcome = %v, want Done (run failed terminally)", out.Kind)
	}

	if len(dispatcher.events) != 1 {
		t.Fatalf("emitted %d events, want 1 run-finished", len(dispatcher.events))
	}
	var payload domain.RunEventData
	if err := json.Unmarshal(dispatcher.events[0].Data, &payload); err != nil {
		t.Fatalf("payload: %v", err)
	}
	if payload.Status != string(domain.RunFailed) || payload.FailureCode != string(domain.RunFailureStepNonRetriable) {
		t.Fatalf("payload = %+v, want failed with step_non_retriable", payload)
	}
}

// TestRunFinishedSkippedWithoutSubscribers: with no workflow subscribed, a run finishing
// emits nothing - the feature is free when unused (no event row, no fan-out).
func TestRunFinishedSkippedWithoutSubscribers(t *testing.T) {
	ctx := context.Background()
	store := openSeeded(t, ctx)

	dispatcher := &captureDispatcher{}
	orch := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Registry: store, Clock: fake.NewClock(time.Now()),
		Dispatcher: dispatcher, Log: quietLog(), Runner: newBatchRunner("done"),
	})
	if out := drive(t, ctx, orch, "run-1"); out.Kind != orchestrator.Done {
		t.Fatalf("outcome = %v, want Done", out.Kind)
	}
	if len(dispatcher.events) != 0 {
		t.Fatalf("emitted %d events, want 0 (no subscriber)", len(dispatcher.events))
	}
}
