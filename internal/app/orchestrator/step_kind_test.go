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

// Every step records the kind of the opcode that created it,
// on the success and the refusal paths alike.
func TestEveryStepRecordsTheKindOfItsOpcode(t *testing.T) {
	ctx := context.Background()
	store := openSeeded(t, ctx)
	clk := fake.NewClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	ops := []protocol.Opcode{
		{Op: protocol.OpStepRun, ID: "a", Name: "a"},
		{Op: protocol.OpSkip, ID: "b", Name: "b"},
		{Op: protocol.OpSleep, ID: "c", Name: "c", SleepMs: 1000},
		{Op: protocol.OpSleepUntil, ID: "d", Name: "d", SleepUntilMs: clk.Now().Add(time.Hour).UnixMilli()},
		{Op: protocol.OpWaitForEvent, ID: "e", Name: "e", EventName: "order.paid", TimeoutMs: 1000},
		{Op: protocol.OpRunWorkflow, ID: "f", Name: "f", ChildName: "order.created"},
		{Op: protocol.OpRunWorkflow, ID: "g", Name: "g", ChildName: "missing"},
		{Op: protocol.OpEmit, ID: "h", Name: "h", EventName: "order.shipped"},
		{Op: protocol.OpWebhook, ID: "i", Name: "i", WebhookURL: "https://example.com/hook"},
		{Op: protocol.OpApproval, ID: "j", Name: "j"},
		{Op: "Teleport", ID: "k", Name: "k"},
	}
	orch := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Registry: store, Runner: runnerSending(ops...), Clock: clk,
		Dispatcher: &captureDispatcher{}, Log: quietLog(),
	})
	if _, err := orch.RunOnce(ctx, "run-1"); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}

	want := map[string]domain.StepKind{
		"a": domain.StepKindRun, "b": domain.StepKindRun, "c": domain.StepKindSleep, "d": domain.StepKindSleep,
		"e": domain.StepKindWait, "f": domain.StepKindInvoke, "g": domain.StepKindInvoke, "h": domain.StepKindEmit,
		"i": domain.StepKindWebhook, "j": domain.StepKindApproval, "k": "",
	}
	steps, err := store.ListSteps(ctx, "run-1")
	if err != nil {
		t.Fatalf("list steps: %v", err)
	}
	if len(steps) != len(want) {
		t.Fatalf("recorded %d steps, want %d: %+v", len(steps), len(want), steps)
	}
	for _, s := range steps {
		if s.Kind != want[s.Name] {
			t.Errorf("step %s kind = %q, want %q", s.Name, s.Kind, want[s.Name])
		}
	}
}
