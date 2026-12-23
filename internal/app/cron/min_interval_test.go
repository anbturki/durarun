package cron_test

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/enginetest/testpg"
	"github.com/anbturki/durarun/internal/adapter/cronparse"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
	"github.com/anbturki/durarun/internal/app/cron"
	"github.com/anbturki/durarun/internal/app/registry"
	"github.com/anbturki/durarun/protocol"
)

type oneTrigger struct {
	trigger domain.DueCronTrigger
	stamped *time.Time
}

func (s *oneTrigger) DueCronTriggers(context.Context, time.Time) ([]domain.DueCronTrigger, error) {
	return []domain.DueCronTrigger{s.trigger}, nil
}

func (s *oneTrigger) ClaimCronTick(_ context.Context, _ string, _, _, now time.Time) (bool, error) {
	s.stamped = &now
	return true, nil
}

func (s *oneTrigger) GetWorkflow(context.Context, string, string, string) (domain.WorkflowDefinition, error) {
	return domain.WorkflowDefinition{Name: s.trigger.WorkflowName}, nil
}

type capableRunners struct{ domain.RunnerRegistry }

func (capableRunners) HasCapableRunner(context.Context, string, string, string) (bool, error) {
	return true, nil
}

type countingDispatcher struct{ runs int }

func (d *countingDispatcher) Trigger(context.Context, string, domain.WorkflowDefinition, protocol.EventRequest) error {
	d.runs++
	return nil
}

// A cron trigger registered before the minimum interval existed (every second) is claimed
// on each tick but runs only once the minimum has passed since its last fired tick, and a
// skipped tick leaves the last fired tick where it was.
func TestSweepSkipsATickSoonerThanTheMinimumInterval(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	cases := []struct {
		name      string
		lastFired time.Duration
		wantRuns  int
	}{
		{"two seconds after the last fired tick", -2 * time.Second, 0},
		{"a minute after the last fired tick", -time.Minute - time.Second, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			lastFired := now.Add(tc.lastFired)
			store := &oneTrigger{trigger: domain.DueCronTrigger{
				ID: "trg_1", WorkflowName: "report", NamespaceID: "prj_legacy", App: "app",
				CronExpr: "@every 1s", NextFireAt: now.Add(-time.Second), LastFiredAt: &lastFired,
			}}
			dispatcher := &countingDispatcher{}
			sweeper := cron.New(cron.Deps{
				Store: store, Runners: capableRunners{}, Cron: cronparse.New(), Dispatcher: dispatcher,
				Clock: fake.NewClock(now), Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
			})
			sweeper.Sweep(context.Background())

			if dispatcher.runs != tc.wantRuns {
				t.Fatalf("runs = %d, want %d", dispatcher.runs, tc.wantRuns)
			}
			wantStamp := lastFired
			if tc.wantRuns == 1 {
				wantStamp = store.trigger.NextFireAt
			}
			if store.stamped == nil || !store.stamped.Equal(wantStamp) {
				t.Fatalf("last fired tick stamped %v, want %s", store.stamped, wantStamp)
			}
		})
	}
}

type fixedMinimum time.Duration

func (m fixedMinimum) Namespace(context.Context, string) (domain.Namespace, error) {
	return domain.Namespace{Limits: domain.NamespaceLimits{MinScheduleInterval: time.Duration(m)}}, nil
}

// A daily trigger in a zone that springs forward has a 23h30m gap that one put-time scan
// cannot see weeks ahead; the fire-time guard drops that tick against a 24h minimum.
func TestSweepSkipsADaylightSavingTickUnderADailyMinimum(t *testing.T) {
	const expr = "TZ=America/New_York 30 2 * * *"
	lastFired := time.Date(2026, 3, 7, 7, 30, 0, 0, time.UTC)
	nextTick, err := cronparse.New().Next(expr, lastFired)
	if err != nil {
		t.Fatalf("next: %v", err)
	}
	store := &oneTrigger{trigger: domain.DueCronTrigger{
		ID: "trg_1", WorkflowName: "report", NamespaceID: "prj_daily", App: "app",
		CronExpr: expr, NextFireAt: nextTick, LastFiredAt: &lastFired,
	}}
	dispatcher := &countingDispatcher{}
	sweeper := cron.New(cron.Deps{
		Store: store, Runners: capableRunners{}, Cron: cronparse.New(), Namespaces: fixedMinimum(24 * time.Hour),
		Dispatcher: dispatcher, Clock: fake.NewClock(nextTick), Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	sweeper.Sweep(context.Background())

	if dispatcher.runs != 0 {
		t.Fatalf("runs = %d, want 0 for a %s gap under 24h", dispatcher.runs, nextTick.Sub(lastFired))
	}
}

func sweeperOn(store *sqlstore.Store, clk domain.Clock, dispatcher cron.Dispatcher) *cron.Sweeper {
	return cron.New(cron.Deps{
		Store: store, Runners: capableRunners{}, Cron: cronparse.New(), Namespaces: store, Dispatcher: dispatcher,
		Clock: clk, Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
}

func registerCron(t *testing.T, store *sqlstore.Store, clk domain.Clock, namespace, expr string) {
	t.Helper()
	registrar := registry.New(registry.Deps{Reserved: domain.NoReservedApps{}, ModelRefs: domain.AnyModelRef{}, Store: store, Runners: store, Cron: cronparse.New(), Namespaces: store, Clock: clk})
	err := registrar.Register(context.Background(), namespace, protocol.RegisterRequest{
		App: "app", Runner: "r1", URL: domain.RunnerConnScheme + "r1",
		Workflows: []protocol.RegisterWorkflow{{Name: "report", Triggers: []protocol.Trigger{{Cron: expr, RunOnStart: true}}}},
	})
	if err != nil {
		t.Fatalf("register %q: %v", expr, err)
	}
}

// A sweep that runs late for a tick still lets the next tick fire when the two ticks sit
// exactly the minimum apart: the guard compares scheduled times, never the sweep's clock.
func TestALateSweepAtExactlyTheMinimumStillFiresTheNextTick(t *testing.T) {
	ctx := context.Background()
	start := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	clk := fake.NewClock(start)
	store := testpg.Open(t, clk)
	if _, err := store.EnsureNamespace(ctx, domain.NamespaceSpec{ID: "prj_late"}); err != nil {
		t.Fatalf("ensure: %v", err)
	}
	registerCron(t, store, clk, "prj_late", "* * * * *")
	dispatcher := &countingDispatcher{}
	sweeper := sweeperOn(store, clk, dispatcher)

	clk.Advance(6 * time.Second)
	sweeper.Sweep(ctx)
	clk.Advance(54 * time.Second)
	sweeper.Sweep(ctx)

	if dispatcher.runs != 2 {
		t.Fatalf("runs = %d, want 2: a late sweep cost the next tick", dispatcher.runs)
	}
}

// A worker that re-registers with an equivalent expression (and runOnStart) on every
// reconnect keeps the workflow's last fired tick, so the reconnect does not fire early.
func TestReRegisteringAnEquivalentCronDoesNotFireEarly(t *testing.T) {
	ctx := context.Background()
	start := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	clk := fake.NewClock(start)
	store := testpg.Open(t, clk)
	if _, err := store.EnsureNamespace(ctx, domain.NamespaceSpec{ID: "prj_alt"}); err != nil {
		t.Fatalf("ensure: %v", err)
	}
	dispatcher := &countingDispatcher{}
	sweeper := sweeperOn(store, clk, dispatcher)

	registerCron(t, store, clk, "prj_alt", "* * * * *")
	sweeper.Sweep(ctx)
	clk.Advance(2 * time.Second)
	registerCron(t, store, clk, "prj_alt", "*/1 * * * *")
	sweeper.Sweep(ctx)

	if dispatcher.runs != 1 {
		t.Fatalf("runs = %d, want 1: an equivalent expression reset the guard", dispatcher.runs)
	}
}
