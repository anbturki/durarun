// Package redislimiter is a Redis-backed domain.Limiter. GCRA state (one
// theoretical-arrival-time per key) is updated atomically via Lua scripts.
package redislimiter

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/redact"

	"github.com/redis/go-redis/v9"
)

const (
	keyPrefix      = "duraton:limit:"
	connectTimeout = 5 * time.Second
	// keyTTLPaddingMs prevents premature key expiry under clock skew between
	// the engine and Redis, so a key outlives its last scheduled arrival time.
	keyTTLPaddingMs = 1000
)

// reserveScript spaces starts one emission interval apart, returning the delay
// (ms) until the reserved slot is live: each event starts at max(now, tat) and
// tat advances by cost emission intervals, smoothing overflow into the future. A
// cost of 0 peeks the current spread without advancing tat (no SET).
var reserveScript = redis.NewScript(`
local tat = tonumber(redis.call('GET', KEYS[1]) or 0)
local now = tonumber(ARGV[1])
local emission = tonumber(ARGV[2])
local cost = tonumber(ARGV[3])
local start = tat
if start < now then start = now end
if cost > 0 then
  local advance = cost * emission
  local newtat = start + advance
  local ttl = newtat - now
  if ttl < advance then ttl = advance end
  redis.call('SET', KEYS[1], newtat, 'PX', math.ceil(ttl) + tonumber(ARGV[4]))
end
return math.floor(start - now)
`)

// allowScript admits up to limit per period as a burst then drops the rest
// (GCRA: conform iff now > tat - tolerance); a refused call leaves tat untouched.
var allowScript = redis.NewScript(`
local tat = tonumber(redis.call('GET', KEYS[1]) or 0)
local now = tonumber(ARGV[1])
local emission = tonumber(ARGV[2])
local tol = tonumber(ARGV[3])
if now < tat - tol then return 0 end
local base = tat
if base < now then base = now end
local newtat = base + emission
local ttl = newtat - now
if ttl < tol then ttl = tol end
redis.call('SET', KEYS[1], newtat, 'PX', math.ceil(ttl) + tonumber(ARGV[4]))
return 1
`)

type Limiter struct {
	rdb   *redis.Client
	clock domain.Clock

	closeOnce sync.Once
	closeErr  error
}

var _ domain.LimiterAdapter = (*Limiter)(nil)

func New(url string, clock domain.Clock) (*Limiter, error) {
	opts, err := redis.ParseURL(url)
	if err != nil {
		return nil, fmt.Errorf("parse redis url: %w", redact.Err(url, err))
	}
	rdb := redis.NewClient(opts)
	ctx, cancel := context.WithTimeout(context.Background(), connectTimeout)
	defer cancel()
	if err := rdb.Ping(ctx).Err(); err != nil {
		_ = rdb.Close()
		return nil, fmt.Errorf("ping redis: %w", redact.Err(url, err))
	}
	return &Limiter{rdb: rdb, clock: clock}, nil
}

func (l *Limiter) Close() error {
	l.closeOnce.Do(func() { l.closeErr = l.rdb.Close() })
	return l.closeErr
}

func (l *Limiter) Capabilities() []domain.LimiterCapability {
	return []domain.LimiterCapability{domain.LimiterCapabilityCrossEngine}
}

func (l *Limiter) Health(ctx context.Context) error { return l.rdb.Ping(ctx).Err() }

func (l *Limiter) Reserve(ctx context.Context, key string, limit, cost int, per time.Duration) (time.Duration, error) {
	if limit <= 0 {
		return 0, nil
	}
	if cost < 0 {
		cost = 0
	}
	now, emission, _ := l.args(limit, per)
	ms, err := reserveScript.Run(ctx, l.rdb, []string{keyPrefix + key}, now, emission, cost, keyTTLPaddingMs).Int64()
	if err != nil {
		return 0, fmt.Errorf("limiter reserve: %w", err)
	}
	return time.Duration(ms) * time.Millisecond, nil
}

func (l *Limiter) Allow(ctx context.Context, key string, limit int, per time.Duration) (bool, error) {
	if limit <= 0 {
		return true, nil
	}
	now, emission, tolerance := l.args(limit, per)
	ok, err := allowScript.Run(ctx, l.rdb, []string{keyPrefix + key}, now, emission, tolerance, keyTTLPaddingMs).Int64()
	if err != nil {
		return false, fmt.Errorf("limiter allow: %w", err)
	}
	return ok == 1, nil
}

// args renders the GCRA inputs as float milliseconds. tolerance is (limit-1)
// emission intervals (= per - emission), the "limit per period" burst allowance.
func (l *Limiter) args(limit int, per time.Duration) (now, emission, tolerance float64) {
	now = float64(l.clock.Now().UnixNano()) / 1e6
	emission = float64(per.Nanoseconds()) / float64(limit) / 1e6
	tolerance = float64(per.Nanoseconds())/1e6 - emission
	return now, emission, tolerance
}
