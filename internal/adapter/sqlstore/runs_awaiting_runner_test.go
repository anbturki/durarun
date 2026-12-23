package sqlstore_test

import (
	"context"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
)

func TestMarkAwaitingRunnerKeepsTheFirstStampAcrossPasses(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 6, 14, 10, 0, 0, 0, time.UTC)
	store := openPG(t, fake.NewClock(t0))
	if _, err := store.CreateRun(ctx, domain.CreateRunInput{NamespaceID: domain.DefaultNamespaceID, ID: "run-1", WorkflowName: "w", App: "a"}); err != nil {
		t.Fatalf("create run: %v", err)
	}

	since, err := store.MarkAwaitingRunner(ctx, "run-1", t0)
	if err != nil || !since.Equal(t0) {
		t.Fatalf("first mark = (%s, %v), want %s", since, err, t0)
	}

	// The orchestrator fails the run once now-since reaches its max wait, so a later
	// pass must read the instant the wait began. Re-stamping here would restart the
	// bound on every retry and on every engine restart, and the run would never fail.
	later := t0.Add(10 * time.Minute)
	again, err := store.MarkAwaitingRunner(ctx, "run-1", later)
	if err != nil || !again.Equal(t0) {
		t.Fatalf("second mark = (%s, %v), want the original %s", again, err, t0)
	}

	run, err := store.GetRun(ctx, "run-1")
	if err != nil {
		t.Fatalf("get run: %v", err)
	}
	if run.AwaitingRunnerSince == nil || !run.AwaitingRunnerSince.Equal(t0) {
		t.Fatalf("awaiting_runner_since = %v, want %s", run.AwaitingRunnerSince, t0)
	}
}

func TestClearAwaitingRunnerLetsAFreshWaitBeginFromNow(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 6, 14, 10, 0, 0, 0, time.UTC)
	store := openPG(t, fake.NewClock(t0))
	if _, err := store.CreateRun(ctx, domain.CreateRunInput{NamespaceID: domain.DefaultNamespaceID, ID: "run-1", WorkflowName: "w", App: "a"}); err != nil {
		t.Fatalf("create run: %v", err)
	}
	if _, err := store.MarkAwaitingRunner(ctx, "run-1", t0); err != nil {
		t.Fatalf("mark: %v", err)
	}
	if err := store.ClearAwaitingRunner(ctx, "run-1"); err != nil {
		t.Fatalf("clear: %v", err)
	}

	run, err := store.GetRun(ctx, "run-1")
	if err != nil {
		t.Fatalf("get run: %v", err)
	}
	if run.AwaitingRunnerSince != nil {
		t.Fatalf("awaiting_runner_since = %v, want nil after a dispatch", run.AwaitingRunnerSince)
	}

	// A run that dispatched and later lost its runner is waiting again, not still
	// waiting: the clock it is bounded by has to start over.
	later := t0.Add(time.Hour)
	since, err := store.MarkAwaitingRunner(ctx, "run-1", later)
	if err != nil || !since.Equal(later) {
		t.Fatalf("mark after clear = (%s, %v), want %s", since, err, later)
	}
}

// A run deleted between the orchestrator reading it and stamping it must not come back
// as a wait. The scheduler logs an error and drops the run; a stamp would make it park
// and re-queue a row that no longer exists on every retry delay.
func TestMarkAwaitingRunnerRefusesAVanishedRun(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 6, 14, 10, 0, 0, 0, time.UTC)
	store := openPG(t, fake.NewClock(t0))

	if _, err := store.MarkAwaitingRunner(ctx, "run-gone", t0); err == nil {
		t.Fatal("marking a run that does not exist returned no error")
	}
}
