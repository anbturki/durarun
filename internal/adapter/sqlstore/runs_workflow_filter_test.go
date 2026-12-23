package sqlstore_test

import (
	"context"
	"testing"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
)

func mustCreateWorkflowRun(t *testing.T, store *sqlstore.Store, id, workflow string) {
	t.Helper()
	if _, err := store.CreateRun(context.Background(), domain.CreateRunInput{
		NamespaceID: domain.DefaultNamespaceID,
		ID:          id, WorkflowName: workflow, App: "demo", Input: []byte(`{}`),
	}); err != nil {
		t.Fatalf("create run %s: %v", id, err)
	}
}

// The workflow filter is exact-match (not the fuzzy Search LIKE): a "send" scope
// must not bleed in "send-bulk". The same filter feeds ListRuns, RunStatusCounts,
// and RunTimeSeries since all three build their WHERE from runListConds.
func TestRunReadsScopeToWorkflowExactly(t *testing.T) {
	withStore(t, func(t *testing.T, store *sqlstore.Store) {
		ctx := context.Background()
		mustCreateWorkflowRun(t, store, "s1", "send")
		mustCreateWorkflowRun(t, store, "s2", "send")
		mustCreateWorkflowRun(t, store, "b1", "send-bulk")
		mustCreateWorkflowRun(t, store, "n1", "nightly")

		runs, err := store.ListRuns(ctx, domain.ListRunsOptions{NamespaceID: domain.DefaultNamespaceID, WorkflowName: "send", Limit: 100})
		if err != nil {
			t.Fatalf("list runs: %v", err)
		}
		if len(runs) != 2 {
			t.Fatalf("workflow=send returned %d runs, want 2 (no substring bleed from send-bulk): %+v", len(runs), runs)
		}
		for _, r := range runs {
			if r.WorkflowName != "send" {
				t.Fatalf("workflow=send returned a %q run", r.WorkflowName)
			}
		}

		counts, err := store.RunStatusCounts(ctx, domain.ListRunsOptions{NamespaceID: domain.DefaultNamespaceID, WorkflowName: "send"})
		if err != nil {
			t.Fatalf("status counts: %v", err)
		}
		if total := counts[domain.RunQueued]; total != 2 {
			t.Fatalf("workflow=send queued count = %d, want 2", total)
		}

		points, err := store.RunTimeSeries(ctx, domain.ListRunsOptions{NamespaceID: domain.DefaultNamespaceID, WorkflowName: "send"}, 3600)
		if err != nil {
			t.Fatalf("time series: %v", err)
		}
		seriesTotal := 0
		for _, p := range points {
			seriesTotal += p.Count
		}
		if seriesTotal != 2 {
			t.Fatalf("workflow=send series total = %d, want 2", seriesTotal)
		}
	})
}

// Omitting the workflow filter is the namespace-wide path: a regression guard that the
// new condition is purely additive.
func TestRunReadsWithoutWorkflowSpanAllWorkflows(t *testing.T) {
	withStore(t, func(t *testing.T, store *sqlstore.Store) {
		ctx := context.Background()
		mustCreateWorkflowRun(t, store, "s1", "send")
		mustCreateWorkflowRun(t, store, "b1", "send-bulk")
		mustCreateWorkflowRun(t, store, "n1", "nightly")

		runs, err := store.ListRuns(ctx, domain.ListRunsOptions{NamespaceID: domain.DefaultNamespaceID, Limit: 100})
		if err != nil {
			t.Fatalf("list runs: %v", err)
		}
		if len(runs) != 3 {
			t.Fatalf("unfiltered listing returned %d runs, want 3", len(runs))
		}
	})
}
