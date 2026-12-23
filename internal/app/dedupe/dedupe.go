// Package dedupe purges expired dedupe entries. Correctness never depends on the
// purge - an expired entry is reclaimed in place on the next claim - so it only
// bounds table growth.
package dedupe

import (
	"context"
	"log/slog"
	"time"

	"github.com/anbturki/durarun/domain"
)

const DefaultInterval = 5 * time.Minute

// Store is the persistence the sweeper prunes through. The sql store satisfies it.
type Store interface {
	DeleteExpiredDedupe(ctx context.Context, asOf time.Time) (int64, error)
}

type Deps struct {
	Store    Store
	Clock    domain.Clock
	Log      *slog.Logger
	Interval time.Duration
}

type Sweeper struct{ deps Deps }

func New(d Deps) *Sweeper {
	if d.Interval <= 0 {
		d.Interval = DefaultInterval
	}
	return &Sweeper{deps: d}
}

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

// Sweep deletes the claims past their window.
func (s *Sweeper) Sweep(ctx context.Context) {
	if _, err := s.deps.Store.DeleteExpiredDedupe(ctx, s.deps.Clock.Now()); err != nil {
		s.deps.Log.Error("dedupe purge", "err", err)
	}
}
