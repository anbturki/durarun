package sqlstore_test

import (
	"context"
	"testing"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
)

// A status filter matches its lifecycle status exactly: running returns running
// alone and never folds in waiting (a parked/retrying run is not running). The
// "active" alias is the only grouping filter, selecting the in-flight set.
func TestRunListStatusFilterExactWithActiveAlias(t *testing.T) {
	withStore(t, func(t *testing.T, store *sqlstore.Store) {
		ctx := context.Background()
		mustCreateWorkflowRun(t, store, "q1", "wf") // stays queued
		mustCreateWorkflowRun(t, store, "r1", "wf")
		mustCreateWorkflowRun(t, store, "w1", "wf")
		mustCreateWorkflowRun(t, store, "d1", "wf")
		if err := store.UpdateRunStatus(ctx, "r1", domain.RunRunning); err != nil {
			t.Fatalf("set running: %v", err)
		}
		if err := store.UpdateRunStatus(ctx, "w1", domain.RunWaiting); err != nil {
			t.Fatalf("set waiting: %v", err)
		}
		if err := store.UpdateRunStatus(ctx, "d1", domain.RunSucceeded); err != nil {
			t.Fatalf("set succeeded: %v", err)
		}

		assertStatus := func(filter domain.RunStatus, wantIDs ...string) {
			t.Helper()
			runs, err := store.ListRuns(ctx, domain.ListRunsOptions{NamespaceID: domain.DefaultNamespaceID, Status: filter, Limit: 100})
			if err != nil {
				t.Fatalf("list status=%s: %v", filter, err)
			}
			got := make(map[string]bool, len(runs))
			for _, r := range runs {
				got[r.ID] = true
			}
			if len(got) != len(wantIDs) {
				t.Fatalf("status=%s returned %d runs, want %d: %+v", filter, len(got), len(wantIDs), runs)
			}
			for _, id := range wantIDs {
				if !got[id] {
					t.Fatalf("status=%s missing %s", filter, id)
				}
			}
		}

		assertStatus(domain.RunRunning, "r1") // running only: waiting no longer folds in
		assertStatus(domain.RunWaiting, "w1")
		assertStatus(domain.RunQueued, "q1")
		assertStatus(domain.RunSucceeded, "d1")
		assertStatus(domain.RunStatusActiveFilter, "q1", "r1", "w1") // in-flight set, excludes terminal
	})
}

// The "all" filter alias means "no status filter", identical to omitting the param:
// both span every lifecycle state, while a real status (succeeded) still filters. This
// guards bug #102 - "all" was being treated as a literal status matching nothing.
func TestRunListStatusAllAndEmptyMeanNoFilter(t *testing.T) {
	withStore(t, func(t *testing.T, store *sqlstore.Store) {
		ctx := context.Background()
		mustCreateWorkflowRun(t, store, "q1", "wf") // stays queued
		mustCreateWorkflowRun(t, store, "d1", "wf")
		if err := store.UpdateRunStatus(ctx, "d1", domain.RunSucceeded); err != nil {
			t.Fatalf("set succeeded: %v", err)
		}

		ids := func(filter domain.RunStatus) map[string]bool {
			t.Helper()
			runs, err := store.ListRuns(ctx, domain.ListRunsOptions{NamespaceID: domain.DefaultNamespaceID, Status: filter, Limit: 100})
			if err != nil {
				t.Fatalf("list status=%q: %v", filter, err)
			}
			got := make(map[string]bool, len(runs))
			for _, r := range runs {
				got[r.ID] = true
			}
			return got
		}

		none := ids("")
		all := ids(domain.RunStatusAllFilter)
		if len(none) != 2 || len(all) != 2 || !all["q1"] || !all["d1"] {
			t.Fatalf(`status="all" and empty must both span every status: empty=%v all=%v`, none, all)
		}
		if succ := ids(domain.RunSucceeded); len(succ) != 1 || !succ["d1"] {
			t.Fatalf("status=succeeded must still filter to the succeeded run: %v", succ)
		}
	})
}
