package config

import (
	"errors"
	"fmt"
	"slices"

	"github.com/anbturki/durarun/domain"
)

// Each engine full port picks its adapter by kind. Unset, a kind follows EnvRedisURL:
// redis when it is set, in-process otherwise, so a deployment that only sets the URL
// keeps the adapters it had.
const (
	EnvRedisURL      = Prefix + "REDIS_URL"
	EnvQueueKind     = Prefix + "QUEUE_KIND"
	EnvLimiterKind   = Prefix + "LIMITER_KIND"
	EnvTelemetryKind = Prefix + "TELEMETRY_KIND"
)

func kindFromEnv[K ~string](src source, name, redisURL string, redis, inProcess K) K {
	if v := src.getenv(name); v != "" {
		return K(v)
	}
	if redisURL != "" {
		return redis
	}
	return inProcess
}

// Validate refuses a configuration the engine cannot start with.
func (c Config) Validate() error {
	src := c.env
	return errors.Join(
		validateKind(src, EnvQueueKind, c.QueueKind, domain.QueueKinds, domain.QueueKindRedis, c.RedisURL),
		validateKind(src, EnvLimiterKind, c.LimiterKind, domain.LimiterKinds, domain.LimiterKindRedis, c.RedisURL),
		validateKind(src, EnvTelemetryKind, c.TelemetryKind, domain.TelemetryKinds, domain.TelemetryKindRedis, c.RedisURL),
	)
}

func validateKind[K ~string](src source, name string, kind K, kinds []K, redis K, redisURL string) error {
	if !slices.Contains(kinds, kind) {
		return fmt.Errorf("%s=%q: want one of %v", src.name(name), kind, kinds)
	}
	if kind == redis && redisURL == "" {
		return fmt.Errorf("%s=%s needs %s", src.name(name), kind, src.name(EnvRedisURL))
	}
	return nil
}
