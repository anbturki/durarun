package sqlstore_test

import (
	"context"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
)

// ListIncompleteRuns is what makes runs survive an engine restart: scheduler.Recover
// re-enqueues everything it returns. A status wrongly included re-enqueues a finished run;
// one wrongly excluded strands a live run with no worker, no lease and so no reaper - the
// exact state the crash-recovery path exists to prevent. Nothing tested it in either
// package before (checklist 4.3.7.6.1).
func TestListIncompleteRunsReturnsEveryUnfinishedStatusInStartOrder(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 6, 14, 10, 0, 0, 0, time.UTC)
	clk := fake.NewClock(t0)
	store := openPG(t, clk)

	// Each run starts a minute after the last, so started_at actually orders them and the
	// ORDER BY is doing work rather than returning insertion order by luck.
	create := func(id string, status domain.RunStatus) {
		t.Helper()
		clk.Advance(time.Minute)
		if _, err := store.CreateRun(ctx, domain.CreateRunInput{
			NamespaceID: domain.DefaultNamespaceID,
			ID:          id, WorkflowName: "wf", App: "app",
		}); err != nil {
			t.Fatalf("create %s: %v", id, err)
		}
		if status == domain.RunQueued {
			return
		}
		if err := store.UpdateRunStatus(ctx, id, status); err != nil {
			t.Fatalf("%s -> %s: %v", id, status, err)
		}
	}

	create("running", domain.RunRunning)
	create("succeeded", domain.RunSucceeded)
	create("queued", domain.RunQueued)
	create("failed", domain.RunFailed)
	create("waiting", domain.RunWaiting)
	create("cancelled", domain.RunCancelled)

	got, err := store.ListIncompleteRuns(ctx)
	if err != nil {
		t.Fatalf("list incomplete: %v", err)
	}

	ids := make([]string, 0, len(got))
	for _, r := range got {
		ids = append(ids, r.ID)
	}
	if len(ids) != 3 {
		t.Fatalf("incomplete = %v, want exactly the three unfinished statuses", ids)
	}
	for i, want := range []string{"running", "queued", "waiting"} {
		if ids[i] != want {
			t.Fatalf("incomplete = %v, want [running queued waiting] in started_at order", ids)
		}
	}
}

// A run that finished must never come back: Recover enqueues whatever this returns, so a
// terminal run here is re-executed on every engine restart, forever.
func TestListIncompleteRunsExcludesEveryTerminalRun(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 6, 14, 10, 0, 0, 0, time.UTC)
	store := openPG(t, fake.NewClock(t0))

	for i, status := range []domain.RunStatus{
		domain.RunSucceeded, domain.RunFailed, domain.RunCancelled,
	} {
		id := "r" + string(rune('0'+i))
		if _, err := store.CreateRun(ctx, domain.CreateRunInput{
			NamespaceID: domain.DefaultNamespaceID,
			ID:          id, WorkflowName: "wf", App: "app",
		}); err != nil {
			t.Fatalf("create %s: %v", id, err)
		}
		if err := store.UpdateRunStatus(ctx, id, status); err != nil {
			t.Fatalf("%s -> %s: %v", id, status, err)
		}
	}

	got, err := store.ListIncompleteRuns(ctx)
	if err != nil {
		t.Fatalf("list incomplete: %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("incomplete = %+v, want none: every run is terminal", got)
	}
}
