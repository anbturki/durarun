// Package reaper runs the stuck-run reaper: it re-enqueues non-terminal runs whose
// lease has expired (or a running run left with no lease), which is how a run orphaned
// by a hard engine crash recovers. On a clean restart the scheduler's Recover re-enqueues
// every incomplete run; the reaper is the standing safety net for the case a run's lease
// holder died without releasing it - the run can then only be re-claimed after the lease
// lapses, and nothing else re-enqueues it. A live engine renews its lease well before
// expiry, so its in-flight runs are never reaped; re-enqueue is idempotent (ClaimRun
// still gates, and a replay resends the full step memo), so a spurious reap is harmless.
package reaper

import (
	"context"
	"log/slog"
	"time"

	"github.com/anbturki/durarun/domain"
)

const (
	defaultInterval = 30 * time.Second
	// defaultGrace is how long past its expiry a lease must stay un-renewed before its
	// run is treated as orphaned - a full extra lease duration on top of expiry, so a
	// live holder that merely renewed late (a GC pause, a slow store write) is never
	// mistaken for dead. A healthy long-running job renews every LeaseMs/3, so its lease
	// never expires at all; the grace only guards the transient-hiccup edge.
	defaultGrace = 60 * time.Second
	// reapCap bounds how many stuck runs one sweep re-enqueues, so a large backlog
	// after a long outage drains over several ticks instead of stalling one.
	reapCap = 500
)

// Store is the persistence the reaper reads through. The sql store satisfies it.
type Store interface {
	ListStuckRuns(ctx context.Context, leaseExpiredBefore time.Time, limit int) ([]domain.RunRef, error)
}

type Deps struct {
	Store    Store
	Queue    domain.Queue
	Clock    domain.Clock
	Log      *slog.Logger
	Interval time.Duration
	// Grace is the extra time past lease expiry before a run is reaped; it should be at
	// least one lease duration so a late renewal can never trip it. Defaults to 60s.
	Grace time.Duration
}

type Reaper struct{ deps Deps }

func New(d Deps) *Reaper {
	if d.Interval <= 0 {
		d.Interval = defaultInterval
	}
	if d.Grace <= 0 {
		d.Grace = defaultGrace
	}
	return &Reaper{deps: d}
}

// Run sweeps on each tick until ctx is cancelled.
func (r *Reaper) Run(ctx context.Context) {
	ticker := time.NewTicker(r.deps.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.Sweep(ctx)
		}
	}
}

func (r *Reaper) Sweep(ctx context.Context) {
	now := r.deps.Clock.Now()
	// A lease must be expired for at least Grace before its run is reaped, so a live
	// holder that renewed a touch late is never swept out from under a running job.
	stuck, err := r.deps.Store.ListStuckRuns(ctx, now.Add(-r.deps.Grace), reapCap)
	if err != nil {
		r.deps.Log.Error("reaper sweep: list stuck runs", "err", err)
		return
	}
	for _, run := range stuck {
		r.deps.Queue.Enqueue(run.NamespaceID, run.ID, now)
	}
	if len(stuck) > 0 {
		r.deps.Log.Info("reaped stuck runs", "count", len(stuck))
	}
}
