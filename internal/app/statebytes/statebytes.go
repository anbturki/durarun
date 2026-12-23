// Package statebytes samples each namespace's journal bytes for the
// workflows.state_byte_hours meter.
package statebytes

import (
	"context"
	"log/slog"
	"time"

	"github.com/anbturki/durarun/domain"
)

type Store interface {
	SampleStateBytes(ctx context.Context, at time.Time) error
}

type Deps struct {
	Store    Store
	Clock    domain.Clock
	Log      *slog.Logger
	Interval time.Duration
}

// defaultInterval samples four times an hour, so a delayed tick or a restart never leaves
// an hour unsampled; the store keeps each hour's peak.
const defaultInterval = 15 * time.Minute

type Sampler struct{ deps Deps }

func New(d Deps) *Sampler {
	if d.Interval <= 0 {
		d.Interval = defaultInterval
	}
	return &Sampler{deps: d}
}

// Run samples at start and on each tick until ctx is cancelled.
func (s *Sampler) Run(ctx context.Context) {
	ticker := time.NewTicker(s.deps.Interval)
	defer ticker.Stop()
	for {
		s.Sample(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (s *Sampler) Sample(ctx context.Context) {
	if err := s.deps.Store.SampleStateBytes(ctx, s.deps.Clock.Now()); err != nil {
		s.deps.Log.Error("state bytes sample", "err", err)
	}
}
