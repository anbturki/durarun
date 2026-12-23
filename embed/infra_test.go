package embed

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"slices"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/enginetest/porttest/redistest"
	"github.com/anbturki/durarun/internal/adapter/httpserver"
	"github.com/anbturki/durarun/internal/config"
)

// malformedRedisURL makes a redis kind fail inside its adapter, never on selection.
const malformedRedisURL = "not-a-redis-url"

const redisReadinessDB = 12

func discardLog() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func TestEveryQueueKindHasAnAdapter(t *testing.T) {
	for _, kind := range domain.QueueKinds {
		cfg := config.Config{QueueKind: kind, RedisURL: malformedRedisURL}
		q, _, err := openQueue(cfg, fake.NewClock(time.Now()), discardLog())
		if errors.Is(err, errUnknownKind) {
			t.Fatalf("queue kind %q has no adapter", kind)
		}
		if err == nil {
			q.Stop()
		}
	}
}

func TestEveryLimiterKindHasAnAdapter(t *testing.T) {
	for _, kind := range domain.LimiterKinds {
		cfg := config.Config{LimiterKind: kind, RedisURL: malformedRedisURL}
		l, _, err := openLimiter(cfg, fake.NewClock(time.Now()))
		if errors.Is(err, errUnknownKind) {
			t.Fatalf("limiter kind %q has no adapter", kind)
		}
		if err == nil {
			_ = l.Close()
		}
	}
}

func TestEveryTelemetryKindHasAnAdapter(t *testing.T) {
	for _, kind := range domain.TelemetryKinds {
		cfg := config.Config{TelemetryKind: kind, RedisURL: malformedRedisURL}
		b, err := openTelemetry(cfg, discardLog())
		if errors.Is(err, errUnknownKind) {
			t.Fatalf("telemetry kind %q has no adapter", kind)
		}
		if err == nil {
			_ = b.Close()
		}
	}
}

func TestAnUnknownKindIsRefused(t *testing.T) {
	if _, _, err := openQueue(config.Config{QueueKind: "kafka"}, fake.NewClock(time.Now()), discardLog()); !errors.Is(err, errUnknownKind) {
		t.Fatalf("queue: err %v, want errUnknownKind", err)
	}
	if _, _, err := openLimiter(config.Config{LimiterKind: "kafka"}, fake.NewClock(time.Now())); !errors.Is(err, errUnknownKind) {
		t.Fatalf("limiter: err %v, want errUnknownKind", err)
	}
	if _, err := openTelemetry(config.Config{TelemetryKind: "kafka"}, discardLog()); !errors.Is(err, errUnknownKind) {
		t.Fatalf("telemetry: err %v, want errUnknownKind", err)
	}
}

func TestInProcessAdaptersAddNoReadinessProbe(t *testing.T) {
	cfg := config.Config{QueueKind: domain.QueueKindInProcess, LimiterKind: domain.LimiterKindInProcess, TelemetryKind: domain.TelemetryKindInProcess}
	q, queueProbes, err := openQueue(cfg, fake.NewClock(time.Now()), discardLog())
	if err != nil {
		t.Fatal(err)
	}
	defer q.Stop()
	_, limiterProbes, err := openLimiter(cfg, fake.NewClock(time.Now()))
	if err != nil {
		t.Fatal(err)
	}
	if got := readinessProbes(queueProbes, limiterProbes); len(got) != 0 {
		t.Fatalf("in-process adapters added readiness probes %v, want none", got)
	}
}

// The queue and limiter share DURARUN_REDIS_URL, so readiness checks Redis once whichever
// of them chose it. The telemetry bus is best-effort and never a readiness dependency.
func TestRedisIsOneReadinessProbeWhicheverPortsUseIt(t *testing.T) {
	url := redistest.FreshRedis(t, redisReadinessDB)
	for _, c := range []struct {
		cfg   config.Config
		probe bool
	}{
		{config.Config{QueueKind: domain.QueueKindRedis, LimiterKind: domain.LimiterKindRedis, TelemetryKind: domain.TelemetryKindRedis}, true},
		{config.Config{QueueKind: domain.QueueKindRedis, LimiterKind: domain.LimiterKindInProcess, TelemetryKind: domain.TelemetryKindInProcess}, true},
		{config.Config{QueueKind: domain.QueueKindInProcess, LimiterKind: domain.LimiterKindRedis, TelemetryKind: domain.TelemetryKindInProcess}, true},
		{config.Config{QueueKind: domain.QueueKindInProcess, LimiterKind: domain.LimiterKindInProcess, TelemetryKind: domain.TelemetryKindRedis}, false},
	} {
		c.cfg.RedisURL = url
		probes := openReadiness(t, c.cfg)
		if !c.probe {
			if len(probes) != 0 {
				t.Fatalf("telemetry alone on redis added probes %v", probeNames(probes))
			}
			continue
		}
		if len(probes) != 1 || probes[0].Name != redisProbeName {
			t.Fatalf("kinds %s/%s: probes = %v, want one %q", c.cfg.QueueKind, c.cfg.LimiterKind, probeNames(probes), redisProbeName)
		}
		if err := probes[0].Check(context.Background()); err != nil {
			t.Fatalf("redis probe: %v", err)
		}
	}
}

func openReadiness(t *testing.T, cfg config.Config) []httpserver.Probe {
	t.Helper()
	q, queueProbes, err := openQueue(cfg, fake.NewClock(time.Now()), discardLog())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(q.Stop)
	l, limiterProbes, err := openLimiter(cfg, fake.NewClock(time.Now()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	b, err := openTelemetry(cfg, discardLog())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })
	return readinessProbes(queueProbes, limiterProbes)
}

func probeNames(probes []httpserver.Probe) []string {
	names := make([]string, len(probes))
	for i, p := range probes {
		names[i] = p.Name
	}
	return names
}

func TestReadinessKeepsTheFirstProbePerResource(t *testing.T) {
	store := []httpserver.Probe{{Name: storeProbeName}}
	redis := []httpserver.Probe{{Name: redisProbeName}}
	if got := probeNames(readinessProbes(store, redis, redis, nil)); !slices.Equal(got, []string{storeProbeName, redisProbeName}) {
		t.Fatalf("probes = %v", got)
	}
}
