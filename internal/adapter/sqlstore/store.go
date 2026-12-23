// Package sqlstore implements domain.StateStore and domain.RunnerRegistry on
// Postgres (pgx).
package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"regexp"
	"sync"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/adapter/cronparse"
	"github.com/anbturki/durarun/internal/redact"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
)

const (
	pgMaxOpenConns    = 25
	pgMaxIdleConns    = 5
	pgConnMaxLifetime = time.Hour
)

type Store struct {
	db       *sql.DB
	clock    domain.Clock
	d        dialect
	redactor *redact.Fields
	// bus broadcasts committed timeline frames for the live-stream fast path; nil
	// disables it. Frames buffer in pending during a tx and publish only after commit,
	// so a woken subscriber always finds the row durable.
	bus     domain.TelemetryPublisher
	mu      sync.Mutex
	pending map[*sql.Tx][]domain.TelemetryFrame
	// runnerStaleTTL is how long an HTTP runner endpoint stays trusted
	// after its last heartbeat; defaults to defaultRunnerStaleTTL, overridable via
	// WithRunnerStaleTTL.
	runnerStaleTTL time.Duration
	// cronParser computes a cron schedule's IsStale field at read time (ListWorkflows).
	// Stateless, so a store-owned instance needs no constructor plumbing beyond the
	// default set in open().
	cronParser domain.CronParser
	// schema qualifies every statement: the engine's own (DefaultSchema unless WithSchema)
	// or a run database's RunSchema.
	schema string
	// reserved names the apps a name lookup, a listing and the implicit trigger leave out.
	reserved domain.ReservedApps
	resident domain.ResidentRunners
	// ownTables are an embedder's tables in the engine's own schema (WithOwnTables).
	ownTables map[string]bool
}

var (
	_ domain.StateStore     = (*Store)(nil)
	_ domain.RunnerRegistry = (*Store)(nil)
)

// Option configures a Store at open time. It is the seam for construction config
// that lives in the engine config rather than the dialect (currently just the log
// redaction denylist).
type Option func(*Store)

// WithRedactKeys extends the log-field redaction denylist with extra comma-
// separated key names (the DURARUN_REDACT_KEYS value).
func WithRedactKeys(csv string) Option {
	return func(s *Store) { s.redactor = redact.NewFields(csv) }
}

// WithTelemetry wires the low-latency telemetry bus the store publishes committed
// timeline frames to. Omitted (the CLI tools), the store streams via DB-tail only.
func WithTelemetry(bus domain.TelemetryPublisher) Option {
	return func(s *Store) { s.bus = bus }
}

// WithRunnerStaleTTL overrides how long an HTTP runner endpoint is
// trusted after its last heartbeat before it ages out of anycast and shows as not
// live. Zero keeps the default. Wired from DURARUN_RUNNER_STALE_TTL_MS.
func WithRunnerStaleTTL(d time.Duration) Option {
	return func(s *Store) {
		if d > 0 {
			s.runnerStaleTTL = d
		}
	}
}

// WithSchema keeps the engine's own tables, and their migration ledger, in schema instead
// of DefaultSchema. OpenRunStore ignores it.
func WithSchema(schema string) Option {
	return func(s *Store) { s.schema = schema }
}

// WithReservedApps names the reserved apps. Required: a store opened without it refuses.
func WithReservedApps(reserved domain.ReservedApps) Option {
	return func(s *Store) { s.reserved = reserved }
}

var errNoReservedApps = errors.New("sqlstore: WithReservedApps is required")

// WithResidentRunners names the runners that stay live with no heartbeat. Required: a
// store opened without it refuses.
func WithResidentRunners(resident domain.ResidentRunners) Option {
	return func(s *Store) { s.resident = resident }
}

var errNoResidentRunners = errors.New("sqlstore: WithResidentRunners is required")

// requiredDeps refuses a store missing a dependency that decides what it lets through.
func (s *Store) requiredDeps() error {
	switch {
	case s.reserved == nil:
		return errNoReservedApps
	case s.resident == nil:
		return errNoResidentRunners
	}
	return nil
}

// reservedNames binds the reserved apps as a text array; never NULL, which would match nothing.
func (s *Store) reservedNames() []string {
	return append([]string{}, s.reserved.Names()...)
}

// pinnedSearchPath is the search_path of every store connection: nothing another role
// could create is ever on it, so a statement must name its table's schema, the
// legacy store's included.
const pinnedSearchPath = "pg_catalog, pg_temp"

// OpenPostgres opens a store on an embedder's own schema in the database at dsn, which
// the embedder lays out and migrates itself; the engine's run state is reached through
// OpenRunStore.
func OpenPostgres(dsn string, clock domain.Clock, opts ...Option) (*Store, error) {
	s := newStore(nil, clock, DefaultSchema, opts...)
	if err := s.requiredDeps(); err != nil {
		return nil, err
	}
	if !schemaName.MatchString(s.schema) || s.schema == RunSchema {
		return nil, fmt.Errorf("open postgres: schema %q: want lower-case letters, digits and underscores, not %q", s.schema, RunSchema)
	}
	db, err := OpenPool(dsn)
	if err != nil {
		return nil, err
	}
	s.db = db
	return s, nil
}

// OpenPool opens a pool on dsn with the search_path pinned, sized as every store's.
func OpenPool(dsn string) (*sql.DB, error) {
	config, err := pgx.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("open postgres: %w", redact.Err(dsn, err))
	}
	config.RuntimeParams["search_path"] = pinnedSearchPath
	db := stdlib.OpenDB(*config)
	db.SetMaxOpenConns(pgMaxOpenConns)
	db.SetMaxIdleConns(pgMaxIdleConns)
	db.SetConnMaxLifetime(pgConnMaxLifetime)
	return db, nil
}

// DefaultSchema holds an embedder's own tables (OpenPostgres); RunSchema the engine's run
// state, which the runschema package installs.
const (
	DefaultSchema = "engine"
	RunSchema     = "workflows"
)

// schemaName is an identifier that needs no quoting, so qualify and search_path take it
// as written.
var schemaName = regexp.MustCompile(`^[a-z_][a-z0-9_]{0,62}$`)

// OpenRunStore binds a store to the `workflows` schema over db; Close closes db. It
// migrates nothing: the schema is installed apart (runschema.Install).
func OpenRunStore(db *sql.DB, clock domain.Clock, opts ...Option) (*Store, error) {
	s := newStore(db, clock, RunSchema, opts...)
	if err := s.requiredDeps(); err != nil {
		return nil, err
	}
	s.schema = RunSchema
	s.d.rebind = rebindIn(schemas{run: RunSchema, engine: DefaultSchema, own: s.ownTables})
	return s, nil
}

// newStore qualifies every statement with schema, or the one an option names. The
// redactor defaults to the built-in denylist, so AppendRunLogs, the chokepoint for log
// payloads, never has a nil one.
func newStore(db *sql.DB, clock domain.Clock, schema string, opts ...Option) *Store {
	s := &Store{
		db: db, clock: clock, d: postgresDialect, redactor: redact.NewFields(""),
		runnerStaleTTL: defaultRunnerStaleTTL, cronParser: cronparse.New(),
		pending: make(map[*sql.Tx][]domain.TelemetryFrame), schema: schema,
	}
	for _, opt := range opts {
		opt(s)
	}
	s.d.rebind = rebindIn(schemas{run: s.schema, engine: s.schema, own: s.ownTables})
	return s
}

func rebindIn(in schemas) func(string) string {
	return func(query string) string { return rebindDollar(qualify(query, in)) }
}

func (s *Store) Close() error { return s.db.Close() }

// Schema is the schema the store's tables are in.
func (s *Store) Schema() string { return s.schema }

func (s *Store) Ping(ctx context.Context) error { return s.db.PingContext(ctx) }

func (s *Store) exec(ctx context.Context, query string, args ...any) (sql.Result, error) {
	return s.db.ExecContext(ctx, s.d.rebind(query), args...)
}

func (s *Store) query(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	return s.db.QueryContext(ctx, s.d.rebind(query), args...)
}

func (s *Store) queryRow(ctx context.Context, query string, args ...any) *sql.Row {
	return s.db.QueryRowContext(ctx, s.d.rebind(query), args...)
}

// withTx runs fn in a transaction, committing on nil and rolling back otherwise. Any
// telemetry frames fn buffered (timeline rows it wrote) publish only after a successful
// commit, and are discarded on rollback - a subscriber is never woken for a row that
// did not land.
func (s *Store) withTx(ctx context.Context, fn func(tx *sql.Tx) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	committed := false
	defer func() {
		_ = tx.Rollback()
		if !committed {
			s.dropFrames(tx)
		}
	}()
	if err := fn(tx); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	committed = true
	s.publishFrames(tx)
	return nil
}

// recordFrame buffers a frame written in tx for post-commit publish. Keyed by *sql.Tx,
// it is safe under the connection pool (each tx is a distinct key).
func (s *Store) recordFrame(tx *sql.Tx, f domain.TelemetryFrame) {
	if s.bus == nil {
		return
	}
	s.mu.Lock()
	s.pending[tx] = append(s.pending[tx], f)
	s.mu.Unlock()
}

func (s *Store) publishFrames(tx *sql.Tx) {
	if s.bus == nil {
		return
	}
	s.mu.Lock()
	frames := s.pending[tx]
	delete(s.pending, tx)
	s.mu.Unlock()
	for _, f := range frames {
		s.bus.PublishTimeline(f)
	}
}

func (s *Store) dropFrames(tx *sql.Tx) {
	if s.bus == nil {
		return
	}
	s.mu.Lock()
	delete(s.pending, tx)
	s.mu.Unlock()
}
