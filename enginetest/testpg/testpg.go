// Package testpg gives tests in any engine package a store on the scratch Postgres
// database named by DURARUN_TEST_PG_DSN. Every package resets the same database, so
// `go test` must run with -p 1.
package testpg

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/adapter/runschema"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
)

// DSN returns the scratch database's DSN with the run schema first on search_path and
// the engine's after it, so a test's own unqualified SQL reads a namespace's tables and the
// engine's index, and public last for a database with neither; it fails the test when the variable is unset or names a
// database the embedder also uses.
func DSN(t testing.TB) string {
	t.Helper()
	dsn := strings.TrimSpace(os.Getenv("DURARUN_TEST_PG_DSN"))
	if dsn == "" {
		t.Fatal("DURARUN_TEST_PG_DSN is not set. The engine is Postgres-only, so skipping here " +
			"would mean running none of these tests at all:\n" +
			"  docker run -d --rm --name durarun-test-pg -e POSTGRES_PASSWORD=test -p 127.0.0.1:5432:5432 postgres:18-alpine@sha256:10a5c69a83035ab5239f5620d708520e8b28f5aa1f2b20143e6024532edadfb5\n" +
			"  docker exec durarun-test-pg createdb -U postgres durarun_test\n" +
			"  export DURARUN_TEST_PG_DSN='postgres://postgres:test@127.0.0.1:5432/durarun_test?sslmode=disable'\n" +
			"It must name a scratch database, never a database in use - these tests DROP SCHEMA " + Schema + " CASCADE.")
	}
	refuseSharedDatabase(t, dsn)
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatalf("parse DURARUN_TEST_PG_DSN: %v", err)
	}
	query := u.Query()
	query.Set(searchPathParam, runSchema+", "+Schema+", public")
	u.RawQuery = query.Encode()
	return u.String()
}

// ServiceLogin makes a login that holds what a service login on a shared database holds: CONNECT,
// schema (made afresh) as its owner, no CREATE on the database and no USAGE on public, which PUBLIC loses for the
// test. It returns the login's DSN; the login, its schema and the revoke are undone when
// the test ends.
func ServiceLogin(t testing.TB, schema string) string {
	t.Helper()
	dsn := DSN(t)
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatalf("open for login: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	suffix := make([]byte, 6)
	password := make([]byte, 16)
	_, _ = rand.Read(suffix)
	_, _ = rand.Read(password)
	login := "test_login_" + hex.EncodeToString(suffix)
	secret := hex.EncodeToString(password)
	var database string
	if err := db.QueryRow("SELECT current_database()").Scan(&database); err != nil {
		t.Fatalf("current database: %v", err)
	}
	quotedLogin := pgx.Identifier{login}.Sanitize()
	quotedSchema := pgx.Identifier{schema}.Sanitize()
	statements := []string{
		"CREATE ROLE " + quotedLogin + " LOGIN PASSWORD '" + secret + "'",
		"REVOKE CONNECT, TEMPORARY ON DATABASE " + pgx.Identifier{database}.Sanitize() + " FROM PUBLIC",
		"GRANT CONNECT ON DATABASE " + pgx.Identifier{database}.Sanitize() + " TO " + quotedLogin,
		"REVOKE ALL ON SCHEMA public FROM PUBLIC",
		"DROP SCHEMA IF EXISTS " + quotedSchema + " CASCADE",
		"CREATE SCHEMA " + quotedSchema + " AUTHORIZATION " + quotedLogin,
	}
	t.Cleanup(func() {
		for _, statement := range []string{
			"DROP SCHEMA IF EXISTS " + quotedSchema + " CASCADE",
			"DROP OWNED BY " + quotedLogin,
			"DROP ROLE IF EXISTS " + quotedLogin,
			"GRANT USAGE ON SCHEMA public TO PUBLIC",
			"GRANT CONNECT, TEMPORARY ON DATABASE " + pgx.Identifier{database}.Sanitize() + " TO PUBLIC",
		} {
			if _, err := db.Exec(statement); err != nil {
				t.Errorf("%s: %v", statement, err)
			}
		}
	})
	for _, statement := range statements {
		if _, err := db.Exec(statement); err != nil {
			t.Fatalf("login setup: %v", err)
		}
	}
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatalf("parse DURARUN_TEST_PG_DSN: %v", err)
	}
	u.User = url.UserPassword(login, secret)
	return u.String()
}

// Schema is the engine's own schema in the scratch database, the engine's index, the one
// OpenEngineStore and Drop work in.
const Schema = sqlstore.DefaultSchema

const searchPathParam = "search_path"

// Open resets the scratch database and opens a store on its run schema, installed as
// the engine installs a run database's, that reads the engine's index in the engine's
// schema, closed when the test ends.
func Open(t testing.TB, clk domain.Clock, opts ...sqlstore.Option) *sqlstore.Store {
	t.Helper()
	Reset(t, DSN(t))
	return OpenAgain(t, clk, opts...)
}

// OpenAgain opens another store on the scratch database's run schema without a reset,
// as a second engine on the same run database would.
func OpenAgain(t testing.TB, clk domain.Clock, opts ...sqlstore.Option) *sqlstore.Store {
	t.Helper()
	config, err := pgx.ParseConfig(DSN(t))
	if err != nil {
		t.Fatalf("parse %s: %v", "DURARUN_TEST_PG_DSN", err)
	}
	config.RuntimeParams[searchPathParam] = "pg_catalog, pg_temp"
	db := stdlib.OpenDB(*config)
	t.Cleanup(func() { _ = db.Close() })
	store, err := sqlstore.OpenRunStore(db, clk, standalone(opts)...)
	if err != nil {
		t.Fatalf("open run store: %v", err)
	}
	return store
}

// standalone opens a test's store with no reserved app and no resident runner, unless
// opts name their own.
func standalone(opts []sqlstore.Option) []sqlstore.Option {
	return append([]sqlstore.Option{sqlstore.WithReservedApps(domain.NoReservedApps{}), sqlstore.WithResidentRunners(domain.NoResidentRunners{})}, opts...)
}

// OpenEngineStore resets the scratch database and opens a store on the engine's own schema, the
// engine's index of its namespaces, closed when the test ends.
func OpenEngineStore(t testing.TB, clk domain.Clock, opts ...sqlstore.Option) *sqlstore.Store {
	t.Helper()
	dsn := DSN(t)
	Reset(t, dsn)
	store, err := sqlstore.OpenPostgres(dsn, clk, standalone(opts)...)
	if err != nil {
		t.Fatalf("open postgres: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

// applicationTables are an auth library's tables. Their presence means the DSN points at
// a database an application shares rather than a scratch one.
var applicationTables = []string{"user", "session", "organization", "verification"}

// refuseSharedDatabase is a guard rather than a note because a DSN aimed at a shared
// database destroys its other tables while the suite still passes: the engine's migrations
// re-create the engine tables, so only the application notices.
func refuseSharedDatabase(t testing.TB, dsn string) {
	t.Helper()
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatalf("open for shared-database check: %v", err)
	}
	defer func() { _ = db.Close() }()
	var found string
	err = db.QueryRow(
		`SELECT table_name FROM information_schema.tables
		 WHERE table_schema = 'public' AND table_name = ANY($1) LIMIT 1`,
		applicationTables,
	).Scan(&found)
	if errors.Is(err, sql.ErrNoRows) {
		return
	}
	if err != nil {
		t.Fatalf("shared-database check: %v", err)
	}
	t.Fatalf(
		"DURARUN_TEST_PG_DSN points at a database shared with an application (found table %q). "+
			"These tests DROP SCHEMA "+Schema+" CASCADE. Point it at a scratch database instead, e.g. "+
			"CREATE DATABASE durarun_test.",
		found,
	)
}

// Reset installs the run schema and migrates the engine's when either is missing or
// behind, then empties every table of both, derived from the catalog so a new migration's
// table can never leak between tests. schema_migrations is kept because the store reads it
// to decide what to run. The `default` namespace every test may reference is seeded again.
func Reset(t testing.TB, dsn string) {
	t.Helper()
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatalf("open for truncate: %v", err)
	}
	defer func() { _ = db.Close() }()
	installRunSchema(t, db)

	rows, err := db.Query(`SELECT schemaname, tablename FROM pg_tables
		 WHERE schemaname = ANY($1) AND tablename <> 'schema_migrations'`, []string{Schema, runSchema})
	if err != nil {
		t.Fatalf("list tables: %v", err)
	}
	var tables []string
	for rows.Next() {
		var schema, name string
		if err := rows.Scan(&schema, &name); err != nil {
			t.Fatalf("scan table name: %v", err)
		}
		tables = append(tables, pgx.Identifier{schema, name}.Sanitize())
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("list tables: %v", err)
	}
	_ = rows.Close()

	if len(tables) > 0 {
		if _, err := db.Exec("TRUNCATE TABLE " + strings.Join(tables, ", ") + " RESTART IDENTITY CASCADE"); err != nil {
			t.Fatalf("truncate: %v", err)
		}
	}
	if _, err := db.Exec(`INSERT INTO workflows.namespace (id, slug, created_at, updated_at) VALUES ($1, $1, now(), now())`,
		domain.DefaultNamespaceID); err != nil {
		t.Fatalf("seed the default namespace: %v", err)
	}
}

// installRunSchema lays the scratch database's run schema out as the engine
// installs a run database's.
func installRunSchema(t testing.TB, db *sql.DB) {
	t.Helper()
	if _, err := db.Exec("CREATE SCHEMA IF NOT EXISTS " + runSchema); err != nil {
		t.Fatalf("create %s: %v", runSchema, err)
	}
	if _, err := runschema.Install(context.Background(), db, runschema.DefaultSettings); err != nil {
		t.Fatalf("install %s: %v", runSchema, err)
	}
}

// SeedNamespaces leaves the default namespace plus one row per id (slug = id, created
// and updated at), so a case sees exactly the namespaces it asked for.
func SeedNamespaces(t testing.TB, dsn string, at time.Time, ids ...string) {
	t.Helper()
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatalf("open for namespaces: %v", err)
	}
	defer func() { _ = db.Close() }()
	if _, err := db.Exec(`DELETE FROM namespace WHERE id <> $1`, domain.DefaultNamespaceID); err != nil {
		t.Fatalf("clear namespaces: %v", err)
	}
	for _, id := range ids {
		if _, err := db.Exec(`INSERT INTO namespace (id, slug, created_at, updated_at) VALUES ($1, $1, $2, $2)`, id, at.UTC()); err != nil {
			t.Fatalf("seed namespace %q: %v", id, err)
		}
	}
}

// Drop empties the engine's schema by dropping and recreating it, and drops the run
// schema, so a test starts before any migration has run and its unqualified SQL cannot
// land in a run ledger another package left; public is never touched.
func Drop(t testing.TB, dsn string) {
	t.Helper()
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatalf("open for drop: %v", err)
	}
	defer func() { _ = db.Close() }()
	if _, err := db.Exec("DROP SCHEMA IF EXISTS " + runSchema + " CASCADE; DROP SCHEMA IF EXISTS " + Schema + " CASCADE; CREATE SCHEMA " + Schema); err != nil {
		t.Fatalf("reset schema: %v", err)
	}
}
