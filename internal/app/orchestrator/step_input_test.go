package orchestrator_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/internal/app/orchestrator"
	"github.com/anbturki/durarun/internal/jsontest"
)

// A driven run records each step's input: a step.run carries the input the runner
// supplied verbatim, a sleep carries the synthesized {sleepMs}. Proves the
// orchestrator threads stepInput through into the persisted step row.
func TestRunRecordsStepInput(t *testing.T) {
	ctx := context.Background()
	store := openSeeded(t, ctx)
	orch := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Registry: store, Clock: fake.NewClock(time.Now()),
		Dispatcher: &captureDispatcher{}, Log: quietLog(),
		Runner: fake.NewRunner([]fake.ScriptStep{
			{Name: "charge", Input: "order-A1", Data: "charged"},
			{Name: "wait", SleepMs: 10_000},
		}, "complete"),
	})

	if out := drive(t, ctx, orch, "run-1"); out.Kind != orchestrator.Parked {
		t.Fatalf("outcome = %v, want Parked at the sleep", out.Kind)
	}

	got := stepInputs(t, ctx, store)
	if string(got["charge"]) != `"order-A1"` {
		t.Fatalf("charge input = %s, want the runner-supplied %q", got["charge"], "order-A1")
	}
	if !jsontest.SameJSON(t, got["wait"], `{"sleepMs":10000}`) {
		t.Fatalf("wait input = %s, want the synthesized {sleepMs:10000}", got["wait"])
	}
}

// A bare step.run (no input) records SQL NULL, so the dashboard shows no Input tab.
func TestBareStepRunRecordsNoInput(t *testing.T) {
	ctx := context.Background()
	store := openSeeded(t, ctx)
	orch := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Registry: store, Clock: fake.NewClock(time.Now()),
		Dispatcher: &captureDispatcher{}, Log: quietLog(),
		Runner: fake.NewRunner([]fake.ScriptStep{{Name: "ship", Data: "shipped"}}, "complete"),
	})

	if out := drive(t, ctx, orch, "run-1"); out.Kind != orchestrator.Done {
		t.Fatalf("outcome = %v, want Done", out.Kind)
	}
	if got := stepInputs(t, ctx, store)["ship"]; len(got) != 0 {
		t.Fatalf("ship input = %s, want empty (a bare step.run captures no input)", got)
	}
}

// A retried step.run records its input on every attempt, not just the last, so the
// failed attempt rows are as inspectable as the succeeded one.
func TestRetryRecordsInputOnEveryAttempt(t *testing.T) {
	ctx := context.Background()
	clk := fake.NewClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	store := openSeededPolicy(t, ctx, domain.RetryPolicy{MaxAttempts: 3, Backoff: domain.BackoffFixed})
	orch := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Registry: store, Clock: clk, Log: quietLog(),
		Runner: fake.NewRunner([]fake.ScriptStep{
			{Name: "charge", Input: "card-A1", Data: "charged", FailFirst: 2},
		}, "complete"),
	})

	if out := driveThroughBackoffs(t, ctx, orch, clk, "run-1"); out.Kind != orchestrator.Done {
		t.Fatalf("outcome = %v, want Done", out.Kind)
	}
	charges := stepsNamed(t, ctx, store, "charge")
	if len(charges) != 3 {
		t.Fatalf("charge attempts = %d, want 3", len(charges))
	}
	for i, s := range charges {
		if string(s.Input) != `"card-A1"` {
			t.Fatalf("attempt %d input = %s, want input recorded on every attempt", i+1, s.Input)
		}
	}
}

// An emit step records its synthesized input (event + payload + target app).
func TestEmitStepRecordsSynthesizedInput(t *testing.T) {
	ctx := context.Background()
	store := openSeeded(t, ctx)
	orch := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Registry: store, Clock: fake.NewClock(time.Now()),
		Dispatcher: &captureDispatcher{}, Log: quietLog(),
		Runner: fake.NewRunner([]fake.ScriptStep{
			{Name: "announce", EmitEvent: "order.shipped", EmitApp: "ops", EmitData: "o-1"},
		}, "complete"),
	})

	if out := drive(t, ctx, orch, "run-1"); out.Kind != orchestrator.Done {
		t.Fatalf("outcome = %v, want Done", out.Kind)
	}
	var got map[string]any
	if err := json.Unmarshal(stepInputs(t, ctx, store)["announce"], &got); err != nil {
		t.Fatalf("emit input not json: %v", err)
	}
	if got["event"] != "order.shipped" || got["app"] != "ops" {
		t.Fatalf("emit input = %v, want event=order.shipped app=ops", got)
	}
}

// A runWorkflow that fails before it spawns (unknown child) still records its input,
// so the dashboard's Input tab shows which child it tried to call.
func TestFailedRunWorkflowRecordsItsInput(t *testing.T) {
	ctx := context.Background()
	store := openSeeded(t, ctx)
	orch := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Registry: store, Clock: fake.NewClock(time.Now()),
		Dispatcher: &captureDispatcher{}, Log: quietLog(),
		Runner: fake.NewRunner([]fake.ScriptStep{
			{Name: "fraud", ChildName: "does.not.exist", ChildData: "o-1"},
		}, "complete"),
	})

	if out := drive(t, ctx, orch, "run-1"); out.Kind != orchestrator.Done {
		t.Fatalf("outcome = %v, want Done (run failed)", out.Kind)
	}
	fraud := stepsNamed(t, ctx, store, "fraud")
	if len(fraud) != 1 || fraud[0].Status != domain.StepFailed {
		t.Fatalf("fraud step = %+v, want one failed row", fraud)
	}
	var got map[string]any
	if err := json.Unmarshal(fraud[0].Input, &got); err != nil {
		t.Fatalf("failed runWorkflow input not json: %s (%v)", fraud[0].Input, err)
	}
	if got["name"] != "does.not.exist" {
		t.Fatalf("failed runWorkflow input = %v, want child name does.not.exist", got)
	}
}

// stepInputs returns run-1's step inputs keyed by step name.
func stepInputs(t *testing.T, ctx context.Context, store interface {
	ListSteps(context.Context, string) ([]domain.Step, error)
}) map[string]json.RawMessage {
	t.Helper()
	steps, err := store.ListSteps(ctx, "run-1")
	if err != nil {
		t.Fatalf("list steps: %v", err)
	}
	out := make(map[string]json.RawMessage, len(steps))
	for _, s := range steps {
		out[s.Name] = s.Input
	}
	return out
}
