package sqlstore

import (
	"context"
	"database/sql"
	"net/url"
	"os"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/adapter/runschema"
)

// openPGInternal is openPG for the tests inside this package, which cannot import testpg
// (it imports this package): a store on the scratch database's run schema, installed
// as the engine installs a run database's and emptied per store.
func openPGInternal(t *testing.T, clk domain.Clock) *Store {
	t.Helper()
	dsn := internalDSN(t)
	admin, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = admin.Close() }()
	ctx := context.Background()
	if _, err := admin.ExecContext(ctx, "CREATE SCHEMA IF NOT EXISTS "+RunSchema); err != nil {
		t.Fatalf("create %s: %v", RunSchema, err)
	}
	if _, err := runschema.Install(ctx, admin, runschema.DefaultSettings); err != nil {
		t.Fatalf("install %s: %v", RunSchema, err)
	}
	truncateInternal(t, admin)
	config, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatalf("parse DURARUN_TEST_PG_DSN: %v", err)
	}
	config.RuntimeParams["search_path"] = pinnedSearchPath
	db := stdlib.OpenDB(*config)
	t.Cleanup(func() { _ = db.Close() })
	store, err := OpenRunStore(db, clk, WithReservedApps(domain.NoReservedApps{}), WithResidentRunners(domain.NoResidentRunners{}))
	if err != nil {
		t.Fatal(err)
	}
	return store
}

func truncateInternal(t *testing.T, db *sql.DB) {
	t.Helper()
	rows, err := db.Query(`SELECT tablename FROM pg_tables
		 WHERE schemaname = $1 AND tablename <> 'schema_migrations'`, RunSchema)
	if err != nil {
		t.Fatalf("list tables: %v", err)
	}
	var tables []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatalf("scan table name: %v", err)
		}
		tables = append(tables, pgx.Identifier{RunSchema, name}.Sanitize())
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("list tables: %v", err)
	}
	_ = rows.Close()

	if _, err := db.Exec("TRUNCATE TABLE " + strings.Join(tables, ", ") + " RESTART IDENTITY CASCADE"); err != nil {
		t.Fatalf("truncate: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO workflows.namespace (id, slug, created_at, updated_at) VALUES ($1, $1, now(), now())`,
		domain.DefaultNamespaceID); err != nil {
		t.Fatalf("seed the default namespace: %v", err)
	}
}

// internalDSN is DURARUN_TEST_PG_DSN with the run schema first on search_path, as
// testpg.DSN gives the tests outside the package.
func internalDSN(t *testing.T) string {
	t.Helper()
	dsn := strings.TrimSpace(os.Getenv("DURARUN_TEST_PG_DSN"))
	if dsn == "" {
		t.Fatal("DURARUN_TEST_PG_DSN is required")
	}
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatalf("parse DURARUN_TEST_PG_DSN: %v", err)
	}
	query := u.Query()
	query.Set("search_path", RunSchema+", "+DefaultSchema+", public")
	u.RawQuery = query.Encode()
	return u.String()
}
