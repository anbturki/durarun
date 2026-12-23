// Package inproclimiter is a per-process domain.Limiter backed by an in-memory
// map, so rate limits are scoped to a single engine process.
package inproclimiter

import (
	"context"
	"sync"
	"time"

	"github.com/anbturki/durarun/domain"
)

// evictInterval bounds how often drained keys are swept out of the map.
const evictInterval = time.Minute

type Limiter struct {
	clock     domain.Clock
	mu        sync.Mutex
	tat       map[string]time.Time
	lastEvict time.Time
}

var _ domain.LimiterAdapter = (*Limiter)(nil)

func New(clock domain.Clock) *Limiter {
	return &Limiter{clock: clock, tat: make(map[string]time.Time)}
}

// evict drops keys whose bucket has fully drained (tat <= now). Such a key is
// indistinguishable from an absent one, so removing it changes no behaviour; it
// bounds map growth against high-cardinality keys derived from untrusted event
// data. Caller holds l.mu.
func (l *Limiter) evict(now time.Time) {
	if now.Sub(l.lastEvict) < evictInterval {
		return
	}
	l.lastEvict = now
	for k, tat := range l.tat {
		if !tat.After(now) {
			delete(l.tat, k)
		}
	}
}

func (l *Limiter) Capabilities() []domain.LimiterCapability { return nil }

func (l *Limiter) Health(context.Context) error { return nil }

func (l *Limiter) Close() error { return nil }

func (l *Limiter) Reserve(_ context.Context, key string, limit, cost int, per time.Duration) (time.Duration, error) {
	if limit <= 0 {
		return 0, nil
	}
	if cost < 0 {
		cost = 0
	}
	emission := per / time.Duration(limit)
	now := l.clock.Now()
	l.mu.Lock()
	defer l.mu.Unlock()
	l.evict(now)
	start := l.tat[key]
	if start.Before(now) {
		start = now
	}
	// cost=0 peeks the current spread without charging the bucket.
	if cost > 0 {
		l.tat[key] = start.Add(time.Duration(cost) * emission)
	}
	return start.Sub(now), nil
}

func (l *Limiter) Allow(_ context.Context, key string, limit int, per time.Duration) (bool, error) {
	if limit <= 0 {
		return true, nil
	}
	emission := per / time.Duration(limit)
	// GCRA tolerance for "limit per period" is (limit-1) emission intervals, so a
	// burst of exactly limit conforms and the limit+1th is refused. Using the full
	// period here would let real-clock drift between calls admit one extra.
	tolerance := per - emission
	now := l.clock.Now()
	l.mu.Lock()
	defer l.mu.Unlock()
	l.evict(now)
	tat := l.tat[key]
	if now.Before(tat.Add(-tolerance)) {
		return false, nil
	}
	if tat.Before(now) {
		tat = now
	}
	l.tat[key] = tat.Add(emission)
	return true, nil
}
