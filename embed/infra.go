package embed

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/adapter/httpserver"
	"github.com/anbturki/durarun/internal/adapter/inproclimiter"
	"github.com/anbturki/durarun/internal/adapter/inprocqueue"
	"github.com/anbturki/durarun/internal/adapter/redislimiter"
	"github.com/anbturki/durarun/internal/adapter/redisqueue"
	"github.com/anbturki/durarun/internal/adapter/redistelemetry"
	"github.com/anbturki/durarun/internal/adapter/runschema"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
	"github.com/anbturki/durarun/internal/adapter/telemetrybus"
	"github.com/anbturki/durarun/internal/config"
)

var (
	errUnknownKind = errors.New("unknown adapter kind")
)

// One readiness probe per backing resource. Every redis kind shares DURARUN_REDIS_URL,
// so Redis is one resource however many ports chose it.
const (
	storeProbeName = "store"
	redisProbeName = "redis"
)

func openStore(ctx context.Context, o Options, clk domain.Clock, opts ...sqlstore.Option) (*sqlstore.Store, error) {
	if o.Settings.DatabaseURL == "" {
		return nil, fmt.Errorf("%s is required: the engine runs on Postgres only", o.Settings.EnvName(config.EnvDatabaseURL))
	}
	if o.Stores != nil {
		return sqlstore.OpenPostgres(o.Settings.DatabaseURL, clk, storeOptions(o, opts...)...)
	}
	return openRunStore(ctx, o, clk, opts...)
}

// openRunStore installs the run schema in the one database and binds the store to it.
func openRunStore(ctx context.Context, o Options, clk domain.Clock, opts ...sqlstore.Option) (*sqlstore.Store, error) {
	db, err := sqlstore.OpenPool(o.Settings.DatabaseURL)
	if err != nil {
		return nil, err
	}
	if _, err := db.ExecContext(ctx, "CREATE SCHEMA IF NOT EXISTS "+runschema.Schema); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("create %s: %w", runschema.Schema, err)
	}
	if _, err := runschema.Install(ctx, db, schemaSettings(o.Schema)); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("install %s: %w", runschema.Schema, err)
	}
	store, err := sqlstore.OpenRunStore(db, clk, storeOptions(o, opts...)...)
	if err != nil {
		_ = db.Close()
	}
	return store, err
}

func schemaSettings(s SchemaSettings) SchemaSettings {
	if s == (SchemaSettings{}) {
		return runschema.DefaultSettings
	}
	return s
}

// storeOptions are every store's, the engine's own and each the embedder opens alike.
func storeOptions(o Options, opts ...sqlstore.Option) []sqlstore.Option {
	return append([]sqlstore.Option{
		sqlstore.WithRedactKeys(o.Settings.RedactKeys),
		sqlstore.WithRunnerStaleTTL(o.Settings.RunnerStaleTTL),
		sqlstore.WithReservedApps(o.Reserved),
		sqlstore.WithResidentRunners(o.Residents),
		sqlstore.WithOwnTables(o.OwnTables...),
	}, opts...)
}

// openTelemetry adds no readiness probe: the bus is best-effort, and a stream falls
// back to the DB-tail poll when it is down.
func openTelemetry(cfg config.Config, log *slog.Logger) (domain.TelemetryAdapter, error) {
	switch cfg.TelemetryKind {
	case domain.TelemetryKindInProcess:
		return telemetrybus.New(), nil
	case domain.TelemetryKindRedis:
		bus, err := redistelemetry.New(cfg.RedisURL, log)
		if err != nil {
			return nil, err
		}
		return bus, nil
	}
	return nil, fmt.Errorf("%w: telemetry %q", errUnknownKind, cfg.TelemetryKind)
}

func redisProbe(check func(context.Context) error) []httpserver.Probe {
	return []httpserver.Probe{{Name: redisProbeName, Check: check}}
}

// readinessProbes keeps one probe per backing resource: the first probe of each name.
func readinessProbes(groups ...[]httpserver.Probe) []httpserver.Probe {
	var out []httpserver.Probe
	for _, p := range slices.Concat(groups...) {
		taken := slices.ContainsFunc(out, func(o httpserver.Probe) bool { return o.Name == p.Name })
		if !taken {
			out = append(out, p)
		}
	}
	return out
}

func openQueue(cfg config.Config, clk domain.Clock, log *slog.Logger) (domain.QueueAdapter, []httpserver.Probe, error) {
	switch cfg.QueueKind {
	case domain.QueueKindInProcess:
		return inprocqueue.New(), nil, nil
	case domain.QueueKindRedis:
		block := time.Duration(cfg.RedisBlockMs) * time.Millisecond
		queue, err := redisqueue.New(cfg.RedisURL, clk, log, block)
		if err != nil {
			return nil, nil, err
		}
		return queue, redisProbe(queue.Health), nil
	}
	return nil, nil, fmt.Errorf("%w: queue %q", errUnknownKind, cfg.QueueKind)
}

func openLimiter(cfg config.Config, clk domain.Clock) (domain.LimiterAdapter, []httpserver.Probe, error) {
	switch cfg.LimiterKind {
	case domain.LimiterKindInProcess:
		return inproclimiter.New(clk), nil, nil
	case domain.LimiterKindRedis:
		limiter, err := redislimiter.New(cfg.RedisURL, clk)
		if err != nil {
			return nil, nil, err
		}
		return limiter, redisProbe(limiter.Health), nil
	}
	return nil, nil, fmt.Errorf("%w: limiter %q", errUnknownKind, cfg.LimiterKind)
}
