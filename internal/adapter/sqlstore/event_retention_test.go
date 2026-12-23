package sqlstore_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
	"github.com/anbturki/durarun/internal/jsontest"
)

// matchAnyData accepts every retained event (name+window only), the empty-predicate case.
func matchAnyData(json.RawMessage) (bool, error) { return true, nil }

func persistPayEvent(t *testing.T, ctx context.Context, s *sqlstore.Store, id string, receivedAt time.Time, data string) {
	t.Helper()
	if err := s.PersistEvent(ctx, domain.EventRecord{
		ID: id, Name: "pay", NamespaceID: domain.DefaultNamespaceID,
		Source: domain.EventSourceAPI, ReceivedAt: receivedAt, Data: json.RawMessage(data),
	}); err != nil {
		t.Fatalf("persist event %s: %v", id, err)
	}
}

func parkedPayWait(runID string, since time.Time) domain.ParkedWait {
	return domain.ParkedWait{
		RunID: runID, StepName: "await", Attempt: 1,
		NamespaceID: domain.DefaultNamespaceID, EventName: "pay", RunStartedAt: since,
	}
}

func newWaitingRun(t *testing.T, ctx context.Context, s *sqlstore.Store, id string) {
	t.Helper()
	if _, err := s.CreateRun(ctx, domain.CreateRunInput{NamespaceID: domain.DefaultNamespaceID, ID: id, WorkflowName: "w", App: "a"}); err != nil {
		t.Fatalf("create %s: %v", id, err)
	}
	waitStep(t, ctx, s, id, "pay")
}

// A matching event that arrived before the waiter parked (the dispatch-then-park
// race) completes the parked step now, with the event payload.
func TestCompleteWaitFromRetainedResumesOnPriorEvent(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	newWaitingRun(t, ctx, store, "run-1")
	now := time.Now()
	persistPayEvent(t, ctx, store, "e1", now, `{"paid":true}`)

	woke, err := store.CompleteWaitFromRetained(ctx, parkedPayWait("run-1", now.Add(-time.Minute)), now.Add(-time.Minute), matchAnyData)
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if !woke {
		t.Fatal("woke = false, want true (a prior matching event resumes the parked waiter)")
	}
	steps, _ := store.ListSteps(ctx, "run-1")
	if steps[0].Status != domain.StepSucceeded {
		t.Fatalf("step status = %s, want succeeded", steps[0].Status)
	}
	if !jsontest.SameJSON(t, steps[0].Output, `{"paid":true}`) {
		t.Fatalf("step output = %s, want the event payload", steps[0].Output)
	}
}

// An event received before the since bound (older than the window, or before the
// run started) does not wake the waiter: it stays parked to its timeout.
func TestCompleteWaitFromRetainedIgnoresBeforeWindow(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	newWaitingRun(t, ctx, store, "run-1")
	now := time.Now()
	// Event arrived an hour ago; the lookback floor is one minute ago.
	persistPayEvent(t, ctx, store, "e-old", now.Add(-time.Hour), `{"paid":true}`)

	woke, err := store.CompleteWaitFromRetained(ctx, parkedPayWait("run-1", now.Add(-time.Minute)), now.Add(-time.Minute), matchAnyData)
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if woke {
		t.Fatal("woke = true, want false (an out-of-window event must not wake the run)")
	}
	if steps, _ := store.ListSteps(ctx, "run-1"); steps[0].Status != domain.StepWaiting {
		t.Fatalf("step status = %s, want still waiting", steps[0].Status)
	}
}

// The waiter's CEL predicate correlates: a same-name event whose payload fails the
// predicate does not wake the run; one that passes does.
func TestCompleteWaitFromRetainedAppliesPredicate(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	newWaitingRun(t, ctx, store, "run-1")
	now := time.Now()
	persistPayEvent(t, ctx, store, "e-miss", now, `{"orderId":"Z9"}`)

	// jsonb re-serializes with its own spacing, so the predicate compares by value.
	matchA1 := func(data json.RawMessage) (bool, error) { return jsontest.SameJSON(t, data, `{"orderId":"A1"}`), nil }
	woke, err := store.CompleteWaitFromRetained(ctx, parkedPayWait("run-1", now.Add(-time.Minute)), now.Add(-time.Minute), matchA1)
	if err != nil {
		t.Fatalf("resolve miss: %v", err)
	}
	if woke {
		t.Fatal("woke = true, want false (predicate rejected the only prior event)")
	}
	if steps, _ := store.ListSteps(ctx, "run-1"); steps[0].Status != domain.StepWaiting {
		t.Fatalf("step status = %s, want still waiting after a predicate miss", steps[0].Status)
	}

	persistPayEvent(t, ctx, store, "e-match", now, `{"orderId":"A1"}`)
	woke, err = store.CompleteWaitFromRetained(ctx, parkedPayWait("run-1", now.Add(-time.Minute)), now.Add(-time.Minute), matchA1)
	if err != nil {
		t.Fatalf("resolve match: %v", err)
	}
	if !woke {
		t.Fatal("woke = false, want true (a prior event the predicate accepts resumes the run)")
	}
	if got := stepsNamedOutput(t, ctx, store, "run-1"); !jsontest.SameJSON(t, got, `{"orderId":"A1"}`) {
		t.Fatalf("step output = %s, want the matching event payload", got)
	}
}

// Multiple prior matching events: the most-recent one wins (ORDER BY received_at DESC).
func TestCompleteWaitFromRetainedPicksMostRecent(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	newWaitingRun(t, ctx, store, "run-1")
	now := time.Now()
	persistPayEvent(t, ctx, store, "e-older", now.Add(-30*time.Second), `{"seq":1}`)
	persistPayEvent(t, ctx, store, "e-newer", now.Add(-5*time.Second), `{"seq":2}`)

	woke, err := store.CompleteWaitFromRetained(ctx, parkedPayWait("run-1", now.Add(-time.Minute)), now.Add(-time.Minute), matchAnyData)
	if err != nil || !woke {
		t.Fatalf("resolve = (%v, %v), want woke", woke, err)
	}
	if got := stepsNamedOutput(t, ctx, store, "run-1"); !jsontest.SameJSON(t, got, `{"seq":2}`) {
		t.Fatalf("step output = %s, want the most-recent event payload {\"seq\":2}", got)
	}
}

// At-most-once: once a retained match completes the step, a concurrent live wake for
// the same event finds nothing waiting and cannot double-complete it.
func TestCompleteWaitFromRetainedAtMostOnce(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	newWaitingRun(t, ctx, store, "run-1")
	now := time.Now()
	persistPayEvent(t, ctx, store, "e1", now, `{"paid":true}`)

	woke, err := store.CompleteWaitFromRetained(ctx, parkedPayWait("run-1", now.Add(-time.Minute)), now.Add(-time.Minute), matchAnyData)
	if err != nil || !woke {
		t.Fatalf("first resolve = (%v, %v), want woke", woke, err)
	}

	// A later live event for the same name must not re-complete the (now succeeded) step.
	live, err := store.WakeEventWaiters(ctx, domain.DefaultNamespaceID, "pay", []byte(`{"paid":"again"}`), matchAll)
	if err != nil {
		t.Fatalf("live wake: %v", err)
	}
	if len(live) != 0 {
		t.Fatalf("live wake woke %d runs, want 0 (step already resolved)", len(live))
	}
	// A second retained resolve is likewise a no-op (status guard).
	woke, err = store.CompleteWaitFromRetained(ctx, parkedPayWait("run-1", now.Add(-time.Minute)), now.Add(-time.Minute), matchAnyData)
	if err != nil {
		t.Fatalf("second resolve: %v", err)
	}
	if woke {
		t.Fatal("second resolve woke = true, want false (at-most-once guard)")
	}
	if got := stepsNamedOutput(t, ctx, store, "run-1"); !jsontest.SameJSON(t, got, `{"paid":true}`) {
		t.Fatalf("step output = %s, want the first payload (no double-wake)", got)
	}
}

// The retained-event store is the event log, so the existing retention sweep bounds
// its growth: an event purged by DeleteEventsReceivedBefore is no longer a lookback
// candidate.
func TestCompleteWaitFromRetainedBoundedByCleanup(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	newWaitingRun(t, ctx, store, "run-1")
	old := time.Now().Add(-48 * time.Hour)
	persistPayEvent(t, ctx, store, "e-old", old, `{"paid":true}`)

	if _, err := store.DeleteEventsReceivedBefore(ctx, old.Add(time.Hour)); err != nil {
		t.Fatalf("cleanup: %v", err)
	}
	woke, err := store.CompleteWaitFromRetained(ctx, parkedPayWait("run-1", old.Add(-time.Hour)), old.Add(-time.Hour), matchAnyData)
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if woke {
		t.Fatal("woke = true, want false (the purged event must not be a lookback candidate)")
	}
}

func stepsNamedOutput(t *testing.T, ctx context.Context, s *sqlstore.Store, runID string) json.RawMessage {
	t.Helper()
	steps, err := s.ListSteps(ctx, runID)
	if err != nil {
		t.Fatalf("list steps: %v", err)
	}
	return steps[0].Output
}
