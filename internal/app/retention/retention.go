// Package retention purges terminal runs, event-log rows, and terminal webhook
// deliveries past a max age, bounding state growth: each namespace's own retention,
// and the install-wide max age when one is configured. Every sweep also purges usage
// counters the embedder's ledger could no longer accept (domain.UsageMaxAge).
package retention

import (
	"context"
	"log/slog"
	"time"

	"github.com/anbturki/durarun/domain"
)

const defaultInterval = time.Hour

// Store is the persistence the retention sweeper prunes through. The sql store satisfies it.
type Store interface {
	DeleteRunsEndedBefore(ctx context.Context, cutoff time.Time) (int64, error)
	DeleteEventsReceivedBefore(ctx context.Context, cutoff time.Time) (int64, error)
	DeleteDeliveriesCreatedBefore(ctx context.Context, cutoff time.Time) (int64, error)
	DeleteSourceDeliveriesCreatedBefore(ctx context.Context, cutoff time.Time) (int64, error)
}

// NamespaceStore purges one namespace's finished data past its own retention.
type NamespaceStore interface {
	ListNamespaces(ctx context.Context) ([]domain.Namespace, error)
	PurgeNamespaceData(ctx context.Context, namespaceID string, endedBefore time.Time, tags map[string]string) (domain.NamespacePurgeCounts, error)
}

// UsageStore purges usage counters in bounded batches.
type UsageStore interface {
	DeleteUsageBefore(ctx context.Context, cutoff time.Time, limit int) (int64, error)
}

// usagePurgeBatch bounds one usage delete, so a backlog (a first sweep after an upgrade)
// is taken in short statements instead of one long one.
const usagePurgeBatch = 5000

type Deps struct {
	Store Store
	// Namespaces applies each namespace's retention; MaxAge, when
	// set, also caps it. Nil keeps the install-wide sweep only.
	Namespaces NamespaceStore
	// Usage purges counters older than domain.UsageMaxAge; nil keeps them.
	Usage    UsageStore
	Clock    domain.Clock
	Log      *slog.Logger
	MaxAge   time.Duration
	Interval time.Duration
}

type Sweeper struct{ deps Deps }

func New(d Deps) *Sweeper {
	if d.Interval <= 0 {
		d.Interval = defaultInterval
	}
	return &Sweeper{deps: d}
}

// Run sweeps on each tick until ctx is cancelled. Deletion is idempotent, so an
// interrupted tick simply re-purges on the next startup.
func (s *Sweeper) Run(ctx context.Context) {
	ticker := time.NewTicker(s.deps.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.Sweep(ctx)
		}
	}
}

func (s *Sweeper) Sweep(ctx context.Context) {
	s.sweepNamespaces(ctx)
	s.purgeUsage(ctx)
	if s.deps.MaxAge <= 0 {
		return
	}
	cutoff := s.deps.Clock.Now().Add(-s.deps.MaxAge)
	runs, err := s.deps.Store.DeleteRunsEndedBefore(ctx, cutoff)
	if err != nil {
		s.deps.Log.Error("retention sweep runs", "err", err)
	}
	events, err := s.deps.Store.DeleteEventsReceivedBefore(ctx, cutoff)
	if err != nil {
		s.deps.Log.Error("retention sweep events", "err", err)
	}
	deliveries, err := s.deps.Store.DeleteDeliveriesCreatedBefore(ctx, cutoff)
	if err != nil {
		s.deps.Log.Error("retention sweep deliveries", "err", err)
	}
	sourceDeliveries, err := s.deps.Store.DeleteSourceDeliveriesCreatedBefore(ctx, cutoff)
	if err != nil {
		s.deps.Log.Error("retention sweep source deliveries", "err", err)
	}
	if runs > 0 || events > 0 || deliveries > 0 || sourceDeliveries > 0 {
		s.deps.Log.Info("retention sweep", "runs", runs, "events", events,
			"deliveries", deliveries, "sourceDeliveries", sourceDeliveries)
	}
}

// sweepNamespaces purges each namespace past its own retention, never longer than the
// install's MaxAge; a namespace with no retention set keeps everything.
func (s *Sweeper) sweepNamespaces(ctx context.Context) {
	if s.deps.Namespaces == nil {
		return
	}
	namespaces, err := s.deps.Namespaces.ListNamespaces(ctx)
	if err != nil {
		s.deps.Log.Error("retention sweep namespaces", "err", err)
		return
	}
	now := s.deps.Clock.Now()
	for _, ns := range namespaces {
		keep := ns.Limits.Retention
		if keep <= 0 {
			continue
		}
		if s.deps.MaxAge > 0 {
			keep = min(keep, s.deps.MaxAge)
		}
		if _, err := s.deps.Namespaces.PurgeNamespaceData(ctx, ns.ID, now.Add(-keep), nil); err != nil {
			s.deps.Log.Error("retention sweep namespace", "namespace", ns.ID, "err", err)
		}
	}
}

// purgeUsage deletes, batch by batch, the counters whose hour the usage ledger would
// refuse; an error ends this sweep's purge and the next sweep resumes it.
func (s *Sweeper) purgeUsage(ctx context.Context) {
	if s.deps.Usage == nil {
		return
	}
	cutoff := s.deps.Clock.Now().Add(-domain.UsageMaxAge)
	var total int64
	for ctx.Err() == nil {
		n, err := s.deps.Usage.DeleteUsageBefore(ctx, cutoff, usagePurgeBatch)
		if err != nil {
			s.deps.Log.Error("retention sweep usage", "err", err)
			break
		}
		total += n
		if n < usagePurgeBatch {
			break
		}
	}
	if total > 0 {
		s.deps.Log.Info("retention sweep usage", "counters", total)
	}
}
