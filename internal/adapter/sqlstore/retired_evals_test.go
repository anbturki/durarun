package sqlstore_test

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/enginetest/testpg"
)

// rawTestDB reaches the schema directly, for what no store method reads or writes.
func rawTestDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("pgx", testpg.DSN(t))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// Evals were removed and their storage dropped by migration 0073: a migrated
// database carries none of the eval tables or the eval columns on workflow_run.
func TestEvalStorageIsDropped(t *testing.T) {
	ctx := context.Background()
	openPG(t, fake.NewClock(time.Now()))
	db := rawTestDB(t)

	var tables int
	if err := db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM information_schema.tables
		 WHERE table_schema = $1 AND table_name IN ('score', 'dataset', 'dataset_item', 'eval_set')`, testpg.Schema,
	).Scan(&tables); err != nil {
		t.Fatalf("count eval tables: %v", err)
	}
	if tables != 0 {
		t.Fatalf("eval tables present = %d, want 0", tables)
	}

	var columns int
	if err := db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM information_schema.columns
		 WHERE table_schema = $1 AND table_name = 'workflow_run' AND column_name IN ('eval_set', 'eval_item')`, testpg.Schema,
	).Scan(&columns); err != nil {
		t.Fatalf("count eval columns: %v", err)
	}
	if columns != 0 {
		t.Fatalf("workflow_run eval columns present = %d, want 0", columns)
	}
}
