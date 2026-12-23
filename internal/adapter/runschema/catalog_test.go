package runschema_test

import (
	"context"
	"database/sql"
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/anbturki/durarun/enginetest/testpg"
	"github.com/anbturki/durarun/internal/adapter/runschema"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
)

func quoteIdent(name string) string { return pgx.Identifier{name}.Sanitize() }

func installedTables(t *testing.T, db *sql.DB) []string {
	t.Helper()
	var tables string
	if err := db.QueryRow(`SELECT string_agg(tablename, ',' ORDER BY tablename) FROM pg_tables
		WHERE schemaname = $1 AND tablename <> 'schema_migrations'`, runschema.Schema).Scan(&tables); err != nil {
		t.Fatalf("catalog: %v", err)
	}
	return strings.Split(tables, ",")
}

func TestTheStoreNamesEveryTableTheBaselineMakes(t *testing.T) {
	p := testpg.NewRunDatabase(t)
	if _, err := runschema.Install(context.Background(), openLogin(t, p.DSN), runschema.DefaultSettings); err != nil {
		t.Fatalf("install: %v", err)
	}

	got := installedTables(t, openLogin(t, p.AdminDSN))

	if want := slices.Sorted(slices.Values(sqlstore.RunTables)); !slices.Equal(got, want) {
		t.Fatalf("baseline tables %v, store names %v", got, want)
	}
}
