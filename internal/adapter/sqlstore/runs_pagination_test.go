package sqlstore_test

import (
	"context"
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
)

// cursorValueOf mirrors the handler's runCursorValue for every sort the listing offers.
func cursorValueOf(sort domain.RunSortKey, run domain.Run) string {
	switch sort {
	case domain.RunSortStatus:
		return string(run.Status)
	case domain.RunSortApp:
		return run.App
	case domain.RunSortWorkflow:
		return run.WorkflowName
	case domain.RunSortDuration:
		if run.DurationMs == nil {
			return "-1"
		}
		return strconv.FormatInt(*run.DurationMs, 10)
	default:
		return run.StartedAt.UTC().Format(time.RFC3339Nano)
	}
}

// walkPages pages the whole listing, feeding each page's last row back as the cursor and
// returning every id served. betweenPages runs after each page, standing in for the ingest
// that keeps arriving while a caller reads through the history.
func walkPages(
	t *testing.T,
	store *sqlstore.Store,
	sort domain.RunSortKey,
	pageSize int,
	snapshot time.Time,
	betweenPages func(),
) []string {
	t.Helper()
	ctx := context.Background()
	var seen []string
	var cursor domain.ListRunsOptions

	for page := 0; page < 20; page++ {
		runs, err := store.ListRuns(ctx, domain.ListRunsOptions{
			NamespaceID:   domain.DefaultNamespaceID,
			Sort:          sort,
			Desc:          true,
			Limit:         pageSize + 1,
			CursorValue:   cursor.CursorValue,
			CursorStarted: cursor.CursorStarted,
			CursorID:      cursor.CursorID,
			Snapshot:      snapshot,
		})
		if err != nil {
			t.Fatalf("page %d: %v", page, err)
		}
		more := len(runs) > pageSize
		if more {
			runs = runs[:pageSize]
		}
		for _, run := range runs {
			seen = append(seen, run.ID)
		}
		if !more {
			return seen
		}
		last := runs[len(runs)-1]
		cursor.CursorValue = cursorValueOf(sort, last)
		cursor.CursorStarted = last.StartedAt
		cursor.CursorID = last.ID
		betweenPages()
	}
	t.Fatal("pagination did not terminate")
	return nil
}

// createPageRun seeds a run whose app and workflow vary with i, so that the app and
// workflow sorts have real ties to break rather than one row per key.
func createPageRun(t *testing.T, store *sqlstore.Store, id string, i int) {
	t.Helper()
	if _, err := store.CreateRun(context.Background(), domain.CreateRunInput{
		ID:           id,
		NamespaceID:  domain.DefaultNamespaceID,
		WorkflowName: fmt.Sprintf("page.wf-%d", i%2),
		App:          fmt.Sprintf("app-%d", i%3),
	}); err != nil {
		t.Fatalf("create run %s: %v", id, err)
	}
}

// A run whose started_at reads AHEAD of a serving node's wall clock (cross-node clock
// skew) must still appear on the DESC first page. RunListSnapshot draws the freeze bound
// from the rows themselves, so it can never sit behind a committed row - unlike the old
// process-clock read, which silently dropped such a row from page one.
func TestRunListSnapshotCoversClockSkewedFirstPage(t *testing.T) {
	withStoreClk(t, func(t *testing.T, store *sqlstore.Store, clk *fake.Clock) {
		ctx := context.Background()

		clk.Advance(time.Minute)
		createPageRun(t, store, "base", 0)
		servingNow := clk.Now() // what a serving node's wall clock would read for the snapshot

		// A row committed with started_at an hour ahead of servingNow, standing in for a
		// run ingested by a node whose clock runs faster than the serving node's.
		clk.Advance(time.Hour)
		createPageRun(t, store, "skewed", 1)

		opts := domain.ListRunsOptions{
			NamespaceID: domain.DefaultNamespaceID,
			Sort:        domain.RunSortStarted,
			Desc:        true,
			Limit:       100,
		}
		idsWithBound := func(bound time.Time) map[string]bool {
			t.Helper()
			o := opts
			o.Snapshot = bound
			runs, err := store.ListRuns(ctx, o)
			if err != nil {
				t.Fatalf("list runs: %v", err)
			}
			got := make(map[string]bool, len(runs))
			for _, r := range runs {
				got[r.ID] = true
			}
			return got
		}

		// Precondition: a process-clock snapshot behind the skewed row drops it (the bug).
		if naive := idsWithBound(servingNow); naive["skewed"] || !naive["base"] {
			t.Fatalf("precondition: a serving-clock snapshot should drop only the skewed row: %v", naive)
		}

		snapshot, err := store.RunListSnapshot(ctx, opts)
		if err != nil {
			t.Fatalf("run list snapshot: %v", err)
		}
		if !snapshot.After(servingNow) {
			t.Fatalf("snapshot %s must cover the skewed row (> servingNow %s)", snapshot, servingNow)
		}
		if got := idsWithBound(snapshot); !got["base"] || !got["skewed"] {
			t.Fatalf("first page must return both runs including the clock-skewed one: %v", got)
		}
	})
}

// A caller paging through history must see every run exactly once even though the engine
// keeps ingesting. Without the snapshot bound only a started_at sort is safe: under any
// other sort a run created mid-walk can sort *before* the cursor - a fresh "queued" run
// lands in the middle of a status ordering - pushing rows across the page boundary so they
// are served twice or skipped entirely.
func TestPaginationIsStableUnderConcurrentIngest(t *testing.T) {
	for _, sort := range domain.RunSortKeys {
		t.Run("sort="+string(sort), func(t *testing.T) {
			withStoreClk(t, func(t *testing.T, store *sqlstore.Store, clk *fake.Clock) {
				ctx := context.Background()
				const originals = 6

				// Six finished runs, each a minute apart so started_at is distinct.
				existing := map[string]bool{}
				for i := range originals {
					id := fmt.Sprintf("orig-%d", i)
					clk.Advance(time.Minute)
					createPageRun(t, store, id, i)
					if _, err := store.CompleteRun(ctx, id, []byte(`{"ok":true}`)); err != nil {
						t.Fatalf("complete %s: %v", id, err)
					}
					existing[id] = true
				}

				clk.Advance(time.Minute)
				snapshot := clk.Now()

				// After every page, ingest a fresh run. It stays queued, and "queued" sorts
				// after "succeeded" descending - so under a status sort it lands squarely in
				// the middle of the ordering, the shape that corrupts an unbounded walk. It
				// also leaves duration NULL, which the duration sort coalesces to -1.
				intruders := 0
				seen := walkPages(t, store, sort, 2, snapshot, func() {
					intruders++
					clk.Advance(time.Minute)
					createPageRun(t, store, fmt.Sprintf("new-%d", intruders), intruders)
				})

				if intruders == 0 {
					t.Fatal("test seeded no concurrent ingest; it would prove nothing")
				}

				counts := map[string]int{}
				for _, id := range seen {
					counts[id]++
				}
				for id, n := range counts {
					if n > 1 {
						t.Errorf("run %s served %d times across pages (duplicate)", id, n)
					}
					if !existing[id] {
						t.Errorf("run %s was created after the walk began but leaked into it", id)
					}
				}
				if len(counts) != originals {
					t.Errorf("walked %d distinct runs, want all %d - rows were skipped; saw %v",
						len(counts), originals, seen)
				}
			})
		})
	}
}
