package runschema_test

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"
	"testing/fstest"

	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/anbturki/durarun/enginetest/testpg"
	"github.com/anbturki/durarun/internal/adapter/runschema"
)

func openLogin(t *testing.T, dsn string) *sql.DB {
	t.Helper()
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func TestInstallAppliesTheBaselineOnceAndAnswersTheHead(t *testing.T) {
	p := testpg.NewRunDatabase(t)
	db := openLogin(t, p.DSN)
	ctx := context.Background()

	first, err := runschema.Install(ctx, db, runschema.DefaultSettings)
	if err != nil {
		t.Fatalf("install: %v", err)
	}
	again, err := runschema.Install(ctx, db, runschema.DefaultSettings)
	if err != nil {
		t.Fatalf("install again: %v", err)
	}

	if first != runschema.KnownVersion() || again != first {
		t.Fatalf("versions %d then %d, want %d twice", first, again, runschema.KnownVersion())
	}
	var rows int
	var checksum string
	if err := db.QueryRow(`SELECT count(*), max(checksum) FROM workflows.schema_migrations`).Scan(&rows, &checksum); err != nil {
		t.Fatalf("ledger: %v", err)
	}
	if rows != runschema.KnownVersion() || len(checksum) != runschema.SHA256HexLen {
		t.Fatalf("ledger holds %d rows, checksum %q", rows, checksum)
	}
}

func TestInstallIsRefusedBusyWhileAnotherInstallHoldsTheSchemasKey(t *testing.T) {
	p := testpg.NewRunDatabase(t)
	ctx := context.Background()
	holder := openLogin(t, p.AdminDSN)
	tx, err := holder.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.Exec(`SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, runschema.DefaultLockName); err != nil {
		t.Fatalf("hold: %v", err)
	}

	_, err = runschema.Install(ctx, openLogin(t, p.DSN), runschema.DefaultSettings)

	if !errors.Is(err, runschema.ErrBusy) {
		t.Fatalf("got %v, want runschema.ErrBusy", err)
	}
}

func TestInstallRefusesASchemaAnotherRoleOwns(t *testing.T) {
	planted := map[string][]string{
		"the schema":      {"SET ROLE $owner", "CREATE SCHEMA workflows"},
		"one table in it": {"CREATE SCHEMA workflows AUTHORIZATION $login", "GRANT ALL ON SCHEMA workflows TO $owner", "SET ROLE $owner", "CREATE TABLE workflows.dedupe_entry (id text)"},
	}
	for name, statements := range planted {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			p := testpg.NewRunDatabase(t)
			admin, err := openLogin(t, p.AdminDSN).Conn(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = admin.Close() }()
			roles := strings.NewReplacer("$login", p.Login, "$owner", p.Owner, "$database", p.Name)
			setup := append([]string{"DROP SCHEMA workflows CASCADE", "GRANT CREATE ON DATABASE $database TO $owner"}, statements...)
			for _, statement := range setup {
				if _, err := admin.ExecContext(ctx, roles.Replace(statement)); err != nil {
					t.Fatalf("%s: %v", statement, err)
				}
			}

			_, err = runschema.Install(ctx, openLogin(t, p.DSN), runschema.DefaultSettings)

			if !errors.Is(err, runschema.ErrForeignOwner) {
				t.Fatalf("got %v, want runschema.ErrForeignOwner", err)
			}
		})
	}
}

func TestInstallRefusesALedgerAheadOfThisEngine(t *testing.T) {
	p := testpg.NewRunDatabase(t)
	db := openLogin(t, p.DSN)
	ctx := context.Background()
	if _, err := runschema.Install(ctx, db, runschema.DefaultSettings); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO workflows.schema_migrations (version, name, checksum) VALUES ($1, 'later', 'x')`, runschema.KnownVersion()+1); err != nil {
		t.Fatal(err)
	}

	_, err := runschema.Install(ctx, db, runschema.DefaultSettings)

	if !errors.Is(err, runschema.ErrUpgrading) {
		t.Fatalf("got %v, want runschema.ErrUpgrading", err)
	}
	head, err := runschema.Head(ctx, db)
	if err != nil || head != runschema.KnownVersion()+1 {
		t.Fatalf("head %d, %v", head, err)
	}
}

func TestInstallRefusesAnAppliedMigrationWhoseFileChanged(t *testing.T) {
	p := testpg.NewRunDatabase(t)
	db := openLogin(t, p.DSN)
	ctx := context.Background()
	original := fstest.MapFS{"0001_a.sql": {Data: []byte(`CREATE TABLE workflows.a (id int)`)}}
	changed := fstest.MapFS{"0001_a.sql": {Data: []byte(`CREATE TABLE workflows.a (id bigint)`)}}
	if _, err := runschema.InstallFrom(ctx, db, original, runschema.DefaultSettings); err != nil {
		t.Fatal(err)
	}

	_, err := runschema.InstallFrom(ctx, db, changed, runschema.DefaultSettings)

	if !errors.Is(err, runschema.ErrChecksum) {
		t.Fatalf("got %v, want runschema.ErrChecksum", err)
	}
}

func TestAFailedMigrationLeavesNoLedgerRow(t *testing.T) {
	p := testpg.NewRunDatabase(t)
	db := openLogin(t, p.DSN)
	ctx := context.Background()
	broken := fstest.MapFS{
		"0001_a.sql": {Data: []byte(`CREATE TABLE workflows.a (id int)`)},
		"0002_b.sql": {Data: []byte(`CREATE TABLE workflows.b (id nosuchtype)`)},
	}

	_, err := runschema.InstallFrom(ctx, db, broken, runschema.DefaultSettings)

	if err == nil {
		t.Fatal("a broken migration installed")
	}
	head, err := runschema.Head(ctx, db)
	if err != nil || head != 1 {
		t.Fatalf("head %d, %v; want 1", head, err)
	}
}

func TestTheOwnerReadsEveryTableAndWritesNone(t *testing.T) {
	p := testpg.NewRunDatabase(t)
	ctx := context.Background()
	if _, err := runschema.Install(ctx, openLogin(t, p.DSN), runschema.DefaultSettings); err != nil {
		t.Fatal(err)
	}
	admin := openLogin(t, p.AdminDSN)
	conn, err := admin.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	if _, err := conn.ExecContext(ctx, `SET ROLE `+quoteIdent(p.Owner)); err != nil {
		t.Fatal(err)
	}

	for _, table := range installedTables(t, admin) {
		if _, err := conn.ExecContext(ctx, `SELECT 1 FROM workflows.`+quoteIdent(table)+` LIMIT 1`); err != nil {
			t.Errorf("owner reads %s: %v", table, err)
		}
	}
	if _, err := conn.ExecContext(ctx, `DELETE FROM workflows.namespace`); err == nil {
		t.Error("the owner deleted from workflows.namespace")
	}
}
