package sqlstore_test

import (
	"context"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
)

const otherNamespace = "prj_other"

func createRunIn(t *testing.T, store *sqlstore.Store, namespaceID, id string) {
	t.Helper()
	if _, err := store.CreateRun(context.Background(), domain.CreateRunInput{
		NamespaceID: namespaceID, ID: id, WorkflowName: "wf", App: "demo", Input: []byte(`{}`),
	}); err != nil {
		t.Fatalf("create run %s: %v", id, err)
	}
}

func putScheduleIn(t *testing.T, store *sqlstore.Store, namespaceID, id string) {
	t.Helper()
	sch := domain.WorkflowSchedule{
		ID: id, NamespaceID: namespaceID, App: "demo", Workflow: "wf", Cron: "0 9 * * *", Timezone: "UTC",
		Overlap: domain.ScheduleOverlapAllowAll, MissedFire: domain.MissedFireOnce, CatchUpWindow: time.Hour,
	}
	if _, _, err := store.PutSchedule(context.Background(), sch, nil, 0); err != nil {
		t.Fatalf("put schedule %s: %v", id, err)
	}
}

// The counts are what each limit measures: queued runs for maxQueuedRuns, runs holding a
// live lease for maxConcurrentRuns (lease.go's own count), schedules for maxSchedules; a
// claimed run still queued counts once, as concurrent.
func TestNamespaceCountsMeasureWhatTheLimitsCap(t *testing.T) {
	withStoreClk(t, func(t *testing.T, store *sqlstore.Store, clk *fake.Clock) {
		ctx := context.Background()
		ns := domain.DefaultNamespaceID
		if _, err := store.EnsureNamespace(ctx, domain.NamespaceSpec{ID: otherNamespace, LimitsVersion: 1}); err != nil {
			t.Fatalf("ensure namespace: %v", err)
		}
		for _, id := range []string{"queued-1", "queued-2", "leased", "expired-lease", "cancelled"} {
			createRunIn(t, store, ns, id)
		}
		createRunIn(t, store, otherNamespace, "elsewhere")
		for _, id := range []string{"leased", "expired-lease", "elsewhere"} {
			if res, err := store.ClaimRun(ctx, id, "engine-1", 60_000); err != nil || !res.Claimed {
				t.Fatalf("claim %s = %+v, %v", id, res, err)
			}
		}
		if err := store.UpdateRunStatus(ctx, "leased", domain.RunRunning); err != nil {
			t.Fatalf("mark running: %v", err)
		}
		if err := store.CancelRun(ctx, "cancelled"); err != nil {
			t.Fatalf("cancel: %v", err)
		}
		putScheduleIn(t, store, ns, "sch-1")
		putScheduleIn(t, store, ns, "sch-2")
		putScheduleIn(t, store, otherNamespace, "sch-elsewhere")

		got, err := store.NamespaceCounts(ctx, ns, clk.Now())
		if err != nil {
			t.Fatalf("counts: %v", err)
		}
		want := domain.NamespaceCounts{QueuedRuns: 2, ConcurrentRuns: 2, Schedules: 2}
		if got != want {
			t.Fatalf("counts = %+v, want %+v", got, want)
		}

		later, err := store.NamespaceCounts(ctx, ns, clk.Now().Add(2*time.Minute))
		if err != nil {
			t.Fatalf("counts later: %v", err)
		}
		if later.ConcurrentRuns != 0 || later.QueuedRuns != 3 {
			t.Fatalf("counts past every lease = %+v, want no concurrent run and the claimed queued run queued again", later)
		}
		empty, err := store.NamespaceCounts(ctx, "prj_unseen", clk.Now())
		if err != nil || empty != (domain.NamespaceCounts{}) {
			t.Fatalf("counts of an empty namespace = %+v, %v, want zeros", empty, err)
		}
	})
}
