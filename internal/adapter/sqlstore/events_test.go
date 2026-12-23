package sqlstore_test

import (
	"context"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
	"github.com/anbturki/durarun/internal/jsontest"
)

// matchAll accepts every waiter; used where a test parks waiters without a CEL filter.
func matchAll(string) (bool, error) { return true, nil }

func waitStep(t *testing.T, ctx context.Context, s *sqlstore.Store, runID, event string) {
	t.Helper()
	waitStepIf(t, ctx, s, runID, event, "")
}

func waitStepIf(t *testing.T, ctx context.Context, s *sqlstore.Store, runID, event, ifExpr string) {
	t.Helper()
	deadline := time.Now().Add(time.Hour)
	if err := s.StartStep(ctx, domain.StartStepInput{
		RunID: runID, Name: "await", Index: 0, Attempt: 1,
		Status: domain.StepWaiting, RunAfter: &deadline, EventName: event, EventIf: ifExpr,
	}); err != nil {
		t.Fatalf("start wait step: %v", err)
	}
}

func TestWakeEventWaitersBroadcasts(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	for _, id := range []string{"run-1", "run-2"} {
		if _, err := store.CreateRun(ctx, domain.CreateRunInput{NamespaceID: domain.DefaultNamespaceID, ID: id, WorkflowName: "w", App: "a"}); err != nil {
			t.Fatalf("create %s: %v", id, err)
		}
		waitStep(t, ctx, store, id, "pay")
	}

	woke, err := store.WakeEventWaiters(ctx, domain.DefaultNamespaceID, "pay", []byte(`{"ok":true}`), matchAll)
	if err != nil {
		t.Fatalf("wake: %v", err)
	}
	if len(woke) != 2 {
		t.Fatalf("woke %d runs, want 2 (broadcast)", len(woke))
	}
	for _, id := range []string{"run-1", "run-2"} {
		steps, _ := store.ListSteps(ctx, id)
		if steps[0].Status != domain.StepSucceeded {
			t.Fatalf("%s step status = %s, want succeeded", id, steps[0].Status)
		}
		if !jsontest.SameJSON(t, steps[0].Output, `{"ok":true}`) {
			t.Fatalf("%s step output = %s, want the event payload", id, steps[0].Output)
		}
	}
}

func TestWakeEventWaitersIsolatesByNamespace(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	for namespace, id := range map[string]string{"namespace-a": "run-a", "namespace-b": "run-b"} {
		if _, err := store.CreateRun(ctx, domain.CreateRunInput{ID: id, NamespaceID: namespace, WorkflowName: "w", App: "a"}); err != nil {
			t.Fatalf("create %s: %v", id, err)
		}
		waitStep(t, ctx, store, id, "pay")
	}

	woke, err := store.WakeEventWaiters(ctx, "namespace-a", "pay", []byte(`{"ok":true}`), matchAll)
	if err != nil {
		t.Fatalf("wake: %v", err)
	}
	if len(woke) != 1 || woke[0] != "run-a" {
		t.Fatalf("woke = %v, want only run-a (namespace-b must not be woken cross-namespace)", woke)
	}
	if steps, _ := store.ListSteps(ctx, "run-b"); steps[0].Status != domain.StepWaiting {
		t.Fatalf("run-b step = %s, want still waiting (no cross-namespace wake or data injection)", steps[0].Status)
	}
}

func TestWakeEventWaitersIgnoresNonWaiting(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	if _, err := store.CreateRun(ctx, domain.CreateRunInput{NamespaceID: domain.DefaultNamespaceID, ID: "run-1", WorkflowName: "w", App: "a"}); err != nil {
		t.Fatalf("create run: %v", err)
	}
	waitStep(t, ctx, store, "run-1", "pay")
	if _, err := store.WakeEventWaiters(ctx, domain.DefaultNamespaceID, "pay", []byte(`1`), matchAll); err != nil {
		t.Fatalf("first wake: %v", err)
	}

	// A second event for the same name finds nothing still waiting (race-safe:
	// the already-completed step is not re-touched).
	woke, err := store.WakeEventWaiters(ctx, domain.DefaultNamespaceID, "pay", []byte(`2`), matchAll)
	if err != nil {
		t.Fatalf("second wake: %v", err)
	}
	if len(woke) != 0 {
		t.Fatalf("second wake woke %d, want 0", len(woke))
	}
	steps, _ := store.ListSteps(ctx, "run-1")
	if string(steps[0].Output) != `1` {
		t.Fatalf("step output = %s, want 1 (first event wins)", steps[0].Output)
	}
}

// A timeout maturation must never clobber a payload an event already delivered:
// once the step left 'waiting', CompleteWaitingStep is a no-op (the event won).
func TestCompleteWaitingStepDoesNotOverwriteDeliveredEvent(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	if _, err := store.CreateRun(ctx, domain.CreateRunInput{NamespaceID: domain.DefaultNamespaceID, ID: "run-1", WorkflowName: "w", App: "a"}); err != nil {
		t.Fatalf("create run: %v", err)
	}
	waitStep(t, ctx, store, "run-1", "pay")

	if _, err := store.WakeEventWaiters(ctx, domain.DefaultNamespaceID, "pay", []byte(`{"paid":true}`), matchAll); err != nil {
		t.Fatalf("wake: %v", err)
	}
	if err := store.CompleteWaitingStep(ctx, "run-1", "await", 1); err != nil {
		t.Fatalf("complete waiting step: %v", err)
	}

	steps, _ := store.ListSteps(ctx, "run-1")
	if got := steps[0].Output; !jsontest.SameJSON(t, got, `{"paid":true}`) {
		t.Fatalf("step output = %s, want the event payload (timeout must not overwrite it)", got)
	}
}

// A waiter's CEL predicate gates the wake: only the run whose stored filter accepts
// the event payload resumes; the non-matching waiter stays parked. An empty predicate
// (run-any) always wakes.
func TestWakeEventWaitersAppliesFilter(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	for _, id := range []string{"run-match", "run-miss", "run-any"} {
		if _, err := store.CreateRun(ctx, domain.CreateRunInput{NamespaceID: domain.DefaultNamespaceID, ID: id, WorkflowName: "w", App: "a"}); err != nil {
			t.Fatalf("create %s: %v", id, err)
		}
	}
	waitStepIf(t, ctx, store, "run-match", "pay", `event.data.orderId == "A1"`)
	waitStepIf(t, ctx, store, "run-miss", "pay", `event.data.orderId == "Z9"`)
	waitStepIf(t, ctx, store, "run-any", "pay", "")

	// match reports whether the candidate's predicate accepts this payload; here only
	// run-match's predicate does. run-any is never evaluated (empty predicate).
	match := func(ifExpr string) (bool, error) { return ifExpr == `event.data.orderId == "A1"`, nil }
	woke, err := store.WakeEventWaiters(ctx, domain.DefaultNamespaceID, "pay", []byte(`{"orderId":"A1"}`), match)
	if err != nil {
		t.Fatalf("wake: %v", err)
	}
	if len(woke) != 2 {
		t.Fatalf("woke %v, want run-match + run-any (2)", woke)
	}
	if steps, _ := store.ListSteps(ctx, "run-match"); steps[0].Status != domain.StepSucceeded {
		t.Fatalf("run-match step = %s, want succeeded (predicate accepted)", steps[0].Status)
	}
	if steps, _ := store.ListSteps(ctx, "run-any"); steps[0].Status != domain.StepSucceeded {
		t.Fatalf("run-any step = %s, want succeeded (empty predicate wakes)", steps[0].Status)
	}
	if steps, _ := store.ListSteps(ctx, "run-miss"); steps[0].Status != domain.StepWaiting {
		t.Fatalf("run-miss step = %s, want still waiting (predicate rejected the payload)", steps[0].Status)
	}
}

func TestWakeEventWaitersUnknownEvent(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	woke, err := store.WakeEventWaiters(ctx, domain.DefaultNamespaceID, "nobody-waits", []byte(`{}`), matchAll)
	if err != nil {
		t.Fatalf("wake: %v", err)
	}
	if len(woke) != 0 {
		t.Fatalf("woke %d, want 0", len(woke))
	}
}
