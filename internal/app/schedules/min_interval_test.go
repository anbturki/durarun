package schedules_test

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
	"github.com/anbturki/durarun/internal/app/schedules"
)

// A schedule made before the minimum interval existed (every second) is claimed on each
// tick but fires only once the namespace's minimum has passed since its last fire.
func TestSweepSkipsAFireSoonerThanTheNamespaceMinimum(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	cases := []struct {
		name      string
		lastFired time.Duration
		wantRuns  int
	}{
		{"two seconds after the last fire", -2 * time.Second, 0},
		{"a minute after the last fire", -time.Minute, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clk := fake.NewClock(now)
			store := testpg.Open(t, clk)
			if _, err := store.EnsureNamespace(ctx, domain.NamespaceSpec{ID: "prj_legacy"}); err != nil {
				t.Fatalf("ensure: %v", err)
			}
			put(t, store, domain.WorkflowSchedule{ID: "wfs_legacy", NamespaceID: "prj_legacy", Cron: "@every 1s", NextFireAt: now.Add(-time.Second)})
			lastFired := now.Add(tc.lastFired)
			legacy, err := store.GetSchedule(ctx, "prj_legacy", "wfs_legacy")
			if err != nil {
				t.Fatalf("get: %v", err)
			}
			if _, err := store.AdvanceSchedule(ctx, legacy, legacy.NextFireAt, &lastFired); err != nil {
				t.Fatalf("advance: %v", err)
			}

			starter := &recordingStarter{}
			service := schedules.New(schedules.Deps{Reserved: domain.NoReservedApps{},
				Store: store, Starter: starter, Cron: cronparse.New(), Namespaces: store, Clock: clk,
				Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
			})
			service.Sweep(ctx)

			if got := len(starter.started); got != tc.wantRuns {
				t.Fatalf("runs started = %d, want %d", got, tc.wantRuns)
			}
			after, err := store.GetSchedule(ctx, "prj_legacy", "wfs_legacy")
			if err != nil {
				t.Fatalf("get after: %v", err)
			}
			if !after.NextFireAt.After(now) {
				t.Fatalf("next fire %s was not advanced past %s", after.NextFireAt, now)
			}
			wantLast := lastFired
			if tc.wantRuns == 1 {
				wantLast = now
			}
			if after.LastFiredAt == nil || !after.LastFiredAt.Equal(wantLast) {
				t.Fatalf("last fired = %v, want %s", after.LastFiredAt, wantLast)
			}
		})
	}
}
