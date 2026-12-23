package sqlstore_test

import (
	"context"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
)

func createKindRun(t *testing.T, store *sqlstore.Store, id string, kind domain.TriggerKind) {
	t.Helper()
	if _, err := store.CreateRun(context.Background(), domain.CreateRunInput{
		NamespaceID: domain.DefaultNamespaceID,
		ID:          id, WorkflowName: "wf", App: "demo", Input: []byte(`{}`), TriggerKind: kind,
	}); err != nil {
		t.Fatalf("create run %s: %v", id, err)
	}
}

func runIDs(runs []domain.Run) []string {
	out := make([]string, len(runs))
	for i, r := range runs {
		out[i] = r.ID
	}
	return out
}

// TestRunTriggerKind checks a run records how it was started: the cron sweep path
// sets cron, every other path defaults to event, and the list filters on it.
func TestRunTriggerKind(t *testing.T) {
	withStore(t, func(t *testing.T, store *sqlstore.Store) {
		ctx := context.Background()
		mustCreateRun(t, store, "ev") // unset kind must persist as event
		createKindRun(t, store, "cr", domain.TriggerCron)

		ev, err := store.GetRun(ctx, "ev")
		if err != nil {
			t.Fatalf("get ev: %v", err)
		}
		if ev.TriggerKind != domain.TriggerEvent {
			t.Fatalf("default kind = %q, want event", ev.TriggerKind)
		}
		cr, err := store.GetRun(ctx, "cr")
		if err != nil {
			t.Fatalf("get cr: %v", err)
		}
		if cr.TriggerKind != domain.TriggerCron {
			t.Fatalf("kind = %q, want cron", cr.TriggerKind)
		}

		cron, err := store.ListRuns(ctx, domain.ListRunsOptions{NamespaceID: domain.DefaultNamespaceID, TriggerKind: domain.TriggerCron})
		if err != nil {
			t.Fatalf("list cron: %v", err)
		}
		if len(cron) != 1 || cron[0].ID != "cr" {
			t.Fatalf("cron filter = %v, want only cr", runIDs(cron))
		}
		event, err := store.ListRuns(ctx, domain.ListRunsOptions{NamespaceID: domain.DefaultNamespaceID, TriggerKind: domain.TriggerEvent})
		if err != nil {
			t.Fatalf("list event: %v", err)
		}
		if len(event) != 1 || event[0].ID != "ev" {
			t.Fatalf("event filter = %v, want only ev", runIDs(event))
		}
	})
}

// TestListWorkflowsExposesCronSchedules checks the workflow listing carries each
// cron trigger's expression and next fire time, and nothing for event workflows.
func TestListWorkflowsExposesCronSchedules(t *testing.T) {
	withStore(t, func(t *testing.T, store *sqlstore.Store) {
		ctx := context.Background()
		next := time.Date(2030, 1, 1, 9, 0, 0, 0, time.UTC)
		if err := store.RegisterWorkflow(ctx, cronDef("daily", "0 9 * * *", next)); err != nil {
			t.Fatalf("register cron: %v", err)
		}
		if err := store.RegisterWorkflow(ctx, domain.WorkflowDefinition{
			NamespaceID: domain.DefaultNamespaceID,
			Name:        "on.event", App: "a",
			Triggers: []domain.Trigger{{Kind: domain.TriggerEvent, EventPattern: "on.event"}},
		}); err != nil {
			t.Fatalf("register event: %v", err)
		}

		wfs, err := store.ListWorkflows(ctx, domain.DefaultNamespaceID)
		if err != nil {
			t.Fatalf("list workflows: %v", err)
		}
		byName := map[string]domain.WorkflowDefinition{}
		for _, w := range wfs {
			byName[w.Name] = w
		}

		daily := byName["daily"]
		if len(daily.Schedules) != 1 {
			t.Fatalf("daily schedules = %d, want 1", len(daily.Schedules))
		}
		if daily.Schedules[0].Cron != "0 9 * * *" {
			t.Fatalf("cron = %q, want 0 9 * * *", daily.Schedules[0].Cron)
		}
		if !daily.Schedules[0].NextFireAt.Equal(next) {
			t.Fatalf("next fire = %v, want %v", daily.Schedules[0].NextFireAt, next)
		}
		if got := len(byName["on.event"].Schedules); got != 0 {
			t.Fatalf("event workflow has %d schedules, want 0", got)
		}
	})
}

// TestListWorkflowsMarksStaleSchedule checks the ListWorkflows wiring end to end:
// with no claim yet, IsStale is derived from the workflow's registration time, stays
// false for one missed tick (grace), and flips true once a second tick has fully
// passed - domain.IsScheduleStale's own boundary is unit-tested directly; this proves
// the store feeds it the right baseline and clock.
func TestListWorkflowsMarksStaleSchedule(t *testing.T) {
	withStoreClk(t, func(t *testing.T, store *sqlstore.Store, clk *fake.Clock) {
		ctx := context.Background()
		start := clk.Now()
		if err := store.RegisterWorkflow(ctx, cronDef("sweep", "@every 1m", start.Add(time.Minute))); err != nil {
			t.Fatalf("register: %v", err)
		}

		clk.Advance(2 * time.Minute)
		wfs, err := store.ListWorkflows(ctx, domain.DefaultNamespaceID)
		if err != nil {
			t.Fatalf("list workflows: %v", err)
		}
		if sched := scheduleFor(t, wfs, "sweep"); sched.IsStale {
			t.Fatalf("stale at exactly one missed tick, want healthy (one tick of grace)")
		}

		clk.Advance(time.Nanosecond)
		if wfs, err = store.ListWorkflows(ctx, domain.DefaultNamespaceID); err != nil {
			t.Fatalf("list workflows: %v", err)
		}
		if sched := scheduleFor(t, wfs, "sweep"); !sched.IsStale {
			t.Fatalf("healthy past two missed ticks, want stale")
		}
	})
}
