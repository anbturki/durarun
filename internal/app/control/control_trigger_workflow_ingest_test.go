package control_test

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/enginetest/testpg"
	"github.com/anbturki/durarun/internal/adapter/celfilter"
	"github.com/anbturki/durarun/internal/adapter/eventbus"
	"github.com/anbturki/durarun/internal/adapter/idgen"
	"github.com/anbturki/durarun/internal/adapter/inproclimiter"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
	"github.com/anbturki/durarun/internal/app/control"
	"github.com/anbturki/durarun/internal/app/ingest"
)

// newRealTriggerController wires TriggerWorkflow against a real ingest.Ingestor (not
// the fakeDispatcher used elsewhere in this package), so these tests exercise the
// actual flow-control gate chain and cron-cursor code paths rather than a stand-in.
func newRealTriggerController(t *testing.T) (*control.Controller, *sqlstore.Store, *fake.Clock) {
	t.Helper()
	clk := fake.NewClock(time.Now())
	store := testpg.Open(t, clk)
	filter, err := celfilter.New()
	if err != nil {
		t.Fatalf("cel filter: %v", err)
	}
	ing := ingest.New(ingest.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Queue: &fakeQueue{}, Limiter: inproclimiter.New(clk), Filter: filter,
		Publisher: eventbus.New(), IDGen: idgen.New(), Clock: clk,
		Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	c := control.New(control.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Queue: &fakeQueue{}, IDGen: idgen.New(), Clock: clk,
		Dispatcher: ing, Runners: store,
	})
	return c, store, clk
}

func scheduleFor(t *testing.T, store *sqlstore.Store, ctx context.Context, workflow string) domain.Schedule {
	t.Helper()
	wfs, err := store.ListWorkflows(ctx, domain.DefaultNamespaceID)
	if err != nil {
		t.Fatalf("list workflows: %v", err)
	}
	for _, w := range wfs {
		if w.Name == workflow && len(w.Schedules) > 0 {
			return w.Schedules[0]
		}
	}
	t.Fatalf("no schedule for workflow %q", workflow)
	return domain.Schedule{}
}

// TestTriggerWorkflowDoesNotAdvanceCronCursor is the §5.4 regression: a manual trigger
// must never write workflow_trigger.next_fire_at, so a cron-only workflow's scheduled
// tick still fires at exactly the instant it was due before the manual call.
func TestTriggerWorkflowDoesNotAdvanceCronCursor(t *testing.T) {
	ctx := authedCtx()
	c, store, clk := newRealTriggerController(t)
	// Postgres keeps microseconds: a nanosecond tick would read back a different instant.
	next := clk.Now().Add(time.Hour).Truncate(time.Microsecond)
	def := domain.WorkflowDefinition{
		NamespaceID: domain.DefaultNamespaceID,
		Name:        "report", App: "a",
		Triggers: []domain.Trigger{{Kind: domain.TriggerCron, CronExpr: "0 9 * * *", NextFireAt: next}},
	}
	registerWorkflowWithRunner(t, ctx, store, def)

	before := scheduleFor(t, store, ctx, "report")

	out, err := c.TriggerWorkflow(ctx, domain.TriggerWorkflowInput{
		NamespaceID: domain.DefaultNamespaceID, App: "a", Workflow: "report",
	})
	if err != nil {
		t.Fatalf("trigger: %v", err)
	}
	if out.RunID == "" {
		t.Fatalf("want a run created")
	}

	after := scheduleFor(t, store, ctx, "report")
	if !before.NextFireAt.Equal(after.NextFireAt) {
		t.Fatalf("next_fire_at changed: before %v after %v (manual trigger must not touch the cursor)", before.NextFireAt, after.NextFireAt)
	}

	due, err := store.DueCronTriggers(ctx, next.Add(time.Minute))
	if err != nil {
		t.Fatalf("due cron triggers: %v", err)
	}
	if len(due) != 1 || !due[0].NextFireAt.Equal(next) {
		t.Fatalf("due = %+v, want the cron tick still due at its original time %v", due, next)
	}
}

// TestTriggerWorkflowWorksForEveryTriggerSet is the §5.5 acceptance case: the manual
// endpoint starts a run for a workflow regardless of what it declares - event-only,
// cron-only (the case with no other workaround), both, or none - and it never consults
// or perturbs the declared trigger set (no fan-out, no second run).
func TestTriggerWorkflowWorksForEveryTriggerSet(t *testing.T) {
	future := time.Now().Add(time.Hour)
	cases := []struct {
		name     string
		triggers []domain.Trigger
	}{
		{"event only", []domain.Trigger{{Kind: domain.TriggerEvent, EventPattern: "order.created"}}},
		{"cron only", []domain.Trigger{{Kind: domain.TriggerCron, CronExpr: "0 9 * * *", NextFireAt: future}}},
		{"both", []domain.Trigger{
			{Kind: domain.TriggerEvent, EventPattern: "order.created"},
			{Kind: domain.TriggerCron, CronExpr: "0 9 * * *", NextFireAt: future},
		}},
		{"none", nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := authedCtx()
			c, store, _ := newRealTriggerController(t)
			registerWorkflowWithRunner(t, ctx, store, domain.WorkflowDefinition{NamespaceID: domain.DefaultNamespaceID, Name: "report", App: "a", Triggers: tc.triggers})

			out, err := c.TriggerWorkflow(ctx, domain.TriggerWorkflowInput{
				NamespaceID: domain.DefaultNamespaceID, App: "a", Workflow: "report",
			})
			if err != nil {
				t.Fatalf("trigger: %v", err)
			}
			if out.RunID == "" {
				t.Fatalf("want a run created for trigger set %q", tc.name)
			}

			run, err := store.GetRun(ctx, out.RunID)
			if err != nil {
				t.Fatalf("get run: %v", err)
			}
			if run.TriggerKind != domain.TriggerManual {
				t.Fatalf("triggerKind = %q, want manual", run.TriggerKind)
			}
			if run.EventName != "report" {
				t.Fatalf("eventName = %q, want the workflow name as default", run.EventName)
			}

			runs, err := store.ListRuns(ctx, domain.ListRunsOptions{NamespaceID: domain.DefaultNamespaceID, Limit: 10})
			if err != nil {
				t.Fatalf("list runs: %v", err)
			}
			if len(runs) != 1 {
				t.Fatalf("runs = %d, want exactly 1 (no fan-out, no side-channel run)", len(runs))
			}
		})
	}
}

// TestTriggerWorkflowThreadsSession: a manual trigger's session lands on the run, so a
// conversation's runs list together under ListRunsOptions.Session (GET /runs?session=),
// and an omitted session keeps the run's own id as its session.
func TestTriggerWorkflowThreadsSession(t *testing.T) {
	ctx := authedCtx()
	c, store, _ := newRealTriggerController(t)
	registerWorkflowWithRunner(t, ctx, store, domain.WorkflowDefinition{NamespaceID: domain.DefaultNamespaceID, Name: "reply", App: "a"})

	trigger := func(session string) string {
		t.Helper()
		out, err := c.TriggerWorkflow(ctx, domain.TriggerWorkflowInput{
			NamespaceID: domain.DefaultNamespaceID, App: "a", Workflow: "reply", Session: session,
		})
		if err != nil {
			t.Fatalf("trigger: %v", err)
		}
		if out.RunID == "" {
			t.Fatalf("want a run created")
		}
		return out.RunID
	}
	first, second := trigger("conv-1"), trigger("conv-1")
	loose := trigger("")

	for _, id := range []string{first, second} {
		run, err := store.GetRun(ctx, id)
		if err != nil {
			t.Fatalf("get run: %v", err)
		}
		if run.Session != "conv-1" {
			t.Fatalf("run %s session = %q, want conv-1", id, run.Session)
		}
	}
	run, err := store.GetRun(ctx, loose)
	if err != nil {
		t.Fatalf("get run: %v", err)
	}
	if run.Session != loose {
		t.Fatalf("session = %q, want the run's own id %q when omitted", run.Session, loose)
	}

	runs, err := store.ListRuns(ctx, domain.ListRunsOptions{NamespaceID: domain.DefaultNamespaceID, Session: "conv-1", Limit: 10})
	if err != nil {
		t.Fatalf("list runs: %v", err)
	}
	if len(runs) != 2 {
		t.Fatalf("runs in conv-1 = %d, want 2", len(runs))
	}
}
