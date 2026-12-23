package sqlstore_test

import (
	"context"
	"testing"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
)

func TestSourceEventIDRoundTripsAndFilters(t *testing.T) {
	withStore(t, func(t *testing.T, store *sqlstore.Store) {
		ctx := context.Background()

		create := func(id, eventID string) {
			t.Helper()
			if _, err := store.CreateRun(ctx, domain.CreateRunInput{
				NamespaceID: domain.DefaultNamespaceID,
				ID:          id, WorkflowName: "wf", App: "a", SourceEventID: eventID,
			}); err != nil {
				t.Fatalf("create run %s: %v", id, err)
			}
		}
		create("r-evt-1", "evt-1")
		create("r-evt-1b", "evt-1")
		create("r-evt-2", "evt-2")
		create("r-cron", "")

		stamped, err := store.GetRun(ctx, "r-evt-1")
		if err != nil {
			t.Fatalf("get stamped: %v", err)
		}
		if stamped.SourceEventID != "evt-1" {
			t.Fatalf("SourceEventID = %q, want evt-1", stamped.SourceEventID)
		}
		cron, err := store.GetRun(ctx, "r-cron")
		if err != nil {
			t.Fatalf("get cron: %v", err)
		}
		if cron.SourceEventID != "" {
			t.Fatalf("cron SourceEventID = %q, want empty", cron.SourceEventID)
		}

		got, err := store.ListRuns(ctx, domain.ListRunsOptions{NamespaceID: domain.DefaultNamespaceID, EventID: "evt-1"})
		if err != nil {
			t.Fatalf("list by event: %v", err)
		}
		ids := map[string]bool{}
		for _, r := range got {
			ids[r.ID] = true
		}
		if len(got) != 2 || !ids["r-evt-1"] || !ids["r-evt-1b"] {
			t.Fatalf("EventID filter returned %v, want exactly r-evt-1 and r-evt-1b", ids)
		}
	})
}

func TestParentRunIDRoundTripsAndFilters(t *testing.T) {
	withStore(t, func(t *testing.T, store *sqlstore.Store) {
		ctx := context.Background()

		child := func(id, step string) {
			t.Helper()
			if _, err := store.CreateRun(ctx, domain.CreateRunInput{
				NamespaceID: domain.DefaultNamespaceID,
				ID:          id, WorkflowName: "researcher", App: "a",
				ParentRunID: "run-parent", ParentStep: step, ParentAttempt: 1, Depth: 1,
			}); err != nil {
				t.Fatalf("create child %s: %v", id, err)
			}
		}
		if _, err := store.CreateRun(ctx, domain.CreateRunInput{
			NamespaceID: domain.DefaultNamespaceID,
			ID:          "run-parent", WorkflowName: "supervisor", App: "a",
		}); err != nil {
			t.Fatalf("create parent: %v", err)
		}
		child("run-child-1", "supervisor:iter:0:tool:research-1")
		child("run-child-2", "supervisor:iter:1:tool:research-2")
		if _, err := store.CreateRun(ctx, domain.CreateRunInput{
			NamespaceID: domain.DefaultNamespaceID,
			ID:          "run-other-child", WorkflowName: "researcher", App: "a", ParentRunID: "run-elsewhere", Depth: 1,
		}); err != nil {
			t.Fatalf("create other child: %v", err)
		}

		spawned, err := store.GetRun(ctx, "run-child-1")
		if err != nil {
			t.Fatalf("get child: %v", err)
		}
		if spawned.ParentRunID != "run-parent" || spawned.ParentStep != "supervisor:iter:0:tool:research-1" {
			t.Fatalf("child lineage = %+v, want the parent and its spawning step", spawned)
		}
		if spawned.ParentAttempt != 1 || spawned.Depth != 1 {
			t.Fatalf("child ParentAttempt/Depth = %d/%d, want 1/1", spawned.ParentAttempt, spawned.Depth)
		}
		parent, err := store.GetRun(ctx, "run-parent")
		if err != nil {
			t.Fatalf("get parent: %v", err)
		}
		if parent.ParentRunID != "" || parent.Depth != 0 {
			t.Fatalf("top-level run carries lineage: %+v", parent)
		}

		got, err := store.ListRuns(ctx, domain.ListRunsOptions{NamespaceID: domain.DefaultNamespaceID, ParentRunID: "run-parent"})
		if err != nil {
			t.Fatalf("list by parentRunId: %v", err)
		}
		ids := map[string]bool{}
		for _, r := range got {
			ids[r.ID] = true
		}
		if len(got) != 2 || !ids["run-child-1"] || !ids["run-child-2"] {
			t.Fatalf("ParentRunID filter returned %v, want exactly run-child-1 and run-child-2", ids)
		}
	})
}

func TestTriggerOutcomeAppSurvivesEventBlob(t *testing.T) {
	withStore(t, func(t *testing.T, store *sqlstore.Store) {
		ctx := context.Background()
		ev := domain.EventRecord{
			ID:          "evt-app",
			Name:        "order.placed",
			NamespaceID: domain.DefaultNamespaceID,
			App:         "gateway",
			Source:      domain.EventSourceAPI,
			Triggered: []domain.TriggerOutcome{
				{Workflow: "charge", App: "billing", RunID: "r1"},
			},
		}
		if err := store.PersistEvent(ctx, ev); err != nil {
			t.Fatalf("persist event: %v", err)
		}
		got, err := store.GetEvent(ctx, "evt-app")
		if err != nil {
			t.Fatalf("get event: %v", err)
		}
		if len(got.Triggered) != 1 || got.Triggered[0].App != "billing" {
			t.Fatalf("triggered = %+v, want one outcome with app billing", got.Triggered)
		}
	})
}
