package sqlstore_test

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/enginetest/storetest"
	"github.com/anbturki/durarun/enginetest/testpg"
	"github.com/anbturki/durarun/internal/adapter/runschema"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
)

// TestRunDatabaseStateStoreContract runs the whole contract on a store bound to a run
// database's `workflows` schema, as the database's workflows login, whose search_path is
// pinned to pg_catalog, pg_temp: one statement naming a table unqualified fails it.
func TestRunDatabaseStateStoreContract(t *testing.T) {
	runProjectContract(t, 0)
}

// A pool of one session fails, by never answering, any store method that holds a session
// while it asks for another (workflows.pool_size 1).
func TestRunDatabaseStateStoreContractOnOneSession(t *testing.T) {
	runProjectContract(t, 1)
}

// concurrentWriterCase is the contract case that writes from inside another call's
// transaction, as a concurrent engine would.
const concurrentWriterCase = "another_writer_completed_meanwhile"

func runProjectContract(t *testing.T, sessions int) {
	runDB := testpg.NewRunDatabase(t)
	login := openDB(t, runDB.DSN)
	login.SetMaxOpenConns(sessions)
	if _, err := runschema.Install(context.Background(), login, runschema.DefaultSettings); err != nil {
		t.Fatalf("install: %v", err)
	}
	admin := openDB(t, runDB.AdminDSN)

	storetest.RunStateStoreContract(t, func(t *testing.T, clk domain.Clock, opts storetest.Options) storetest.Store {
		if sessions == 1 && strings.Contains(t.Name(), concurrentWriterCase) {
			t.Skip("its second writer runs inside the wake's own transaction, so it needs a second session")
		}
		resetProject(t, admin, clk.Now(), opts.Namespaces)
		store, err := sqlstore.OpenRunStore(login, clk, sqlstore.WithRedactKeys(opts.RedactKeys), sqlstore.WithReservedApps(domain.NoReservedApps{}), sqlstore.WithResidentRunners(domain.NoResidentRunners{}))
		if err != nil {
			t.Fatal(err)
		}
		return store
	})
}

// The owner can put a table of the same name where its own search_path finds it first;
// the engine's qualified names and pinned path never read it.
func TestAShadowTableInPublicIsNeverRead(t *testing.T) {
	runDB := testpg.NewRunDatabase(t)
	login := openDB(t, runDB.DSN)
	if _, err := runschema.Install(context.Background(), login, runschema.DefaultSettings); err != nil {
		t.Fatal(err)
	}
	admin := openDB(t, runDB.AdminDSN)
	for _, statement := range []string{
		`CREATE TABLE public.workflow_run (LIKE workflows.workflow_run INCLUDING DEFAULTS)`,
		`INSERT INTO public.workflow_run (id, namespace_id, workflow_name, app, status, started_at) VALUES ('shadow', 'ns', 'wf', 'app', 'running', now())`,
		`ALTER DATABASE "` + runDB.Name + `" SET search_path = public, workflows`,
	} {
		if _, err := admin.Exec(statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	store, err := sqlstore.OpenRunStore(openDB(t, runDB.DSN), fake.NewClock(time.Now()), sqlstore.WithReservedApps(domain.NoReservedApps{}), sqlstore.WithResidentRunners(domain.NoResidentRunners{}))
	if err != nil {
		t.Fatal(err)
	}

	_, err = store.GetRun(context.Background(), "shadow")

	if !errors.Is(err, domain.ErrRunNotFound) {
		t.Fatalf("the engine read the shadow table: %v", err)
	}
}

func TestTheRunLoginsSearchPathIsPinned(t *testing.T) {
	runDB := testpg.NewRunDatabase(t)
	var path string
	if err := openDB(t, runDB.DSN).QueryRow(`SHOW search_path`).Scan(&path); err != nil {
		t.Fatal(err)
	}
	if path != "pg_catalog, pg_temp" {
		t.Fatalf("search_path %q", path)
	}
}

func openDB(t *testing.T, dsn string) *sql.DB {
	t.Helper()
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// resetProject empties every workflows table and leaves the default namespace plus ids.
func resetProject(t *testing.T, admin *sql.DB, at time.Time, ids []string) {
	t.Helper()
	tables := make([]string, len(sqlstore.RunTables))
	for i, name := range sqlstore.RunTables {
		tables[i] = pgx.Identifier{sqlstore.RunSchema, name}.Sanitize()
	}
	if _, err := admin.Exec("TRUNCATE " + strings.Join(tables, ", ") + " CASCADE"); err != nil {
		t.Fatalf("truncate: %v", err)
	}
	for _, id := range append([]string{domain.DefaultNamespaceID}, ids...) {
		if _, err := admin.Exec(`INSERT INTO workflows.namespace (id, slug, created_at, updated_at) VALUES ($1, $1, $2, $2)`, id, at.UTC()); err != nil {
			t.Fatalf("seed namespace %q: %v", id, err)
		}
	}
}
