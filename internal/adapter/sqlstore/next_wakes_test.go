package sqlstore_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/enginetest/testpg"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
)

func TestAnEmptyStoreHasNoTimedWorkDue(t *testing.T) {
	store, ctx := openProject(t)

	next, err := store.NextWakes(ctx, journalAt)

	if err != nil || len(next) != 0 {
		t.Fatalf("next %v, %v", next, err)
	}
}

func TestNextWakesNamesTheEarliestDueOfEachKind(t *testing.T) {
	store, ctx := openProject(t)
	fireAt := journalAt.Add(time.Minute)
	if err := store.UpsertDebounce(ctx, domain.DebouncePending{
		NamespaceID: domain.DefaultNamespaceID, Workflow: "wf", Key: "k", App: "app",
		Input: json.RawMessage(`{}`), FireAt: fireAt,
	}); err != nil {
		t.Fatal(err)
	}
	expires := journalAt.Add(time.Hour)
	if _, err := store.ClaimDedupe(ctx, "scope", "id-1", expires, journalAt); err != nil {
		t.Fatal(err)
	}

	next, err := store.NextWakes(ctx, journalAt)
	if err != nil {
		t.Fatal(err)
	}

	if !next[sqlstore.TimedDebounce].Equal(fireAt) || !next[sqlstore.TimedDedupe].Equal(expires) {
		t.Fatalf("next %v", next)
	}
	if _, due := next[sqlstore.TimedSchedule]; due {
		t.Fatalf("a schedule is due in a store with none: %v", next)
	}
}

func TestARunningRunWithNoLeaseIsDueForTheReaperNow(t *testing.T) {
	store, ctx := openProject(t)
	mustCreateRun(t, store, "r1")
	if err := store.UpdateRunStatus(ctx, "r1", domain.RunRunning); err != nil {
		t.Fatal(err)
	}

	next, err := store.NextWakes(ctx, journalAt)

	if err != nil || !next[sqlstore.TimedLeaseExpiry].Equal(journalAt) {
		t.Fatalf("next %v, %v", next, err)
	}
}

func TestAQueuedRunIsRunWorkDueNow(t *testing.T) {
	store, ctx := openProject(t)
	mustCreateRun(t, store, "r1")

	next, err := store.NextWakes(ctx, journalAt)

	if err != nil || !next[sqlstore.TimedRun].Equal(journalAt) {
		t.Fatalf("next %v, %v", next, err)
	}
}

func TestASleepingRunIsRunWorkDueWhenItWakes(t *testing.T) {
	store, ctx := openProject(t)
	mustCreateRun(t, store, "r1")
	wakesAt := journalAt.Add(30 * 24 * time.Hour)
	parkStep(t, store, "r1", "nap", &wakesAt)
	mustCreateRun(t, store, "r2")
	parkStep(t, store, "r2", "wait-for-event", nil)

	next, err := store.NextWakes(ctx, journalAt)

	if err != nil || !next[sqlstore.TimedRun].Equal(wakesAt) {
		t.Fatalf("next %v, %v", next, err)
	}
}

func TestARunWaitingWithNoTimerHasNoRunWorkDue(t *testing.T) {
	store, ctx := openProject(t)
	mustCreateRun(t, store, "r1")
	parkStep(t, store, "r1", "wait-for-event", nil)

	next, err := store.NextWakes(ctx, journalAt)

	if _, due := next[sqlstore.TimedRun]; err != nil || due {
		t.Fatalf("next %v, %v", next, err)
	}
}

// parkStep parks the run on a waiting step, as the orchestrator does for a sleep or a wait.
func parkStep(t *testing.T, store *sqlstore.Store, runID, name string, runAfter *time.Time) {
	t.Helper()
	ctx := t.Context()
	err := store.StartStep(ctx, domain.StartStepInput{RunID: runID, Name: name, Attempt: 1, Status: domain.StepWaiting, RunAfter: runAfter})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.UpdateRunStatus(ctx, runID, domain.RunWaiting); err != nil {
		t.Fatal(err)
	}
}

var journalAt = time.Date(2026, 11, 4, 9, 0, 0, 0, time.UTC)

func openProject(t *testing.T) (*sqlstore.Store, context.Context) {
	t.Helper()
	return testpg.Open(t, fake.NewClock(journalAt)), context.Background()
}
