package httpserver

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"
)

// PublicReadinessTTL is how long one probe run answers a readiness path the internet can
// reach: every caller inside it gets the same answer, so no caller can drive the probes.
const PublicReadinessTTL = 5 * time.Second

const (
	cacheKey              = "readiness"
	probeFailedMessage    = "readiness probe failed"
	probeRecoveredMessage = "readiness probe recovered"
)

// Cached runs fetch at most once per ttl. Concurrent callers share the run in flight,
// which no single caller's cancellation can end.
type Cached[T any] struct {
	fetch func(context.Context) T
	ttl   time.Duration
	now   func() time.Time
	group singleflight.Group
	mu    sync.Mutex
	value T
	at    time.Time
	held  bool
}

// NewCached caches fetch's answer for ttl on the clock now.
func NewCached[T any](ttl time.Duration, now func() time.Time, fetch func(context.Context) T) *Cached[T] {
	return &Cached[T]{fetch: fetch, ttl: ttl, now: now}
}

// Get answers the cached value, or runs fetch once for every caller waiting on it.
func (c *Cached[T]) Get(ctx context.Context) T {
	if value, ok := c.fresh(); ok {
		return value
	}
	shared, _, _ := c.group.Do(cacheKey, func() (any, error) {
		value := c.fetch(context.WithoutCancel(ctx))
		c.keep(value)
		return value, nil
	})
	return shared.(T)
}

func (c *Cached[T]) fresh() (T, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.value, c.held && c.now().Sub(c.at) < c.ttl
}

func (c *Cached[T]) keep(value T) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.value, c.at, c.held = value, c.now(), true
}

// ProbeLog writes a probe's line only when its state changes: the failure with its
// error (server-side only), then its recovery.
type ProbeLog struct {
	log     *slog.Logger
	mu      sync.Mutex
	failing map[string]bool
}

// NewProbeLog logs to log.
func NewProbeLog(log *slog.Logger) *ProbeLog {
	return &ProbeLog{log: log, failing: map[string]bool{}}
}

// Note records one probe's result.
func (p *ProbeLog) Note(name string, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	failing := err != nil
	if failing == p.failing[name] {
		return
	}
	p.failing[name] = failing
	if failing {
		p.log.Warn(probeFailedMessage, "probe", name, "err", err)
		return
	}
	p.log.Info(probeRecoveredMessage, "probe", name)
}

// ProbeReadiness runs probes at most once per ttl and logs each only when it changes.
func ProbeReadiness(probes []Probe, log *slog.Logger, ttl time.Duration, now func() time.Time) func(context.Context) bool {
	states := NewProbeLog(log)
	cached := NewCached(ttl, now, func(ctx context.Context) bool {
		_, ready := runProbes(ctx, probes, states.Note)
		return ready
	})
	return cached.Get
}
