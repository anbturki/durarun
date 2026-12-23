package sqlstore_test

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/anbturki/durarun/domain"
)

// Keyset paging must walk every row exactly once, in the same order as the
// unpaginated listing, even when the sort column ties (here all runs share a
// started_at, so paging falls entirely to the id tiebreak).
func TestListRunsKeysetCoversAllRowsOnce(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)

	const n = 25
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("run-%02d", i)
		if _, err := store.CreateRun(ctx, domain.CreateRunInput{NamespaceID: domain.DefaultNamespaceID, ID: id, WorkflowName: "wf", App: "a"}); err != nil {
			t.Fatalf("create %s: %v", id, err)
		}
	}

	var paged []string
	opts := domain.ListRunsOptions{NamespaceID: domain.DefaultNamespaceID, Sort: domain.RunSortStarted, Desc: true, Limit: 10}
	for {
		page, err := store.ListRuns(ctx, opts)
		if err != nil {
			t.Fatalf("list runs: %v", err)
		}
		if len(page) == 0 {
			break
		}
		for _, r := range page {
			paged = append(paged, r.ID)
		}
		last := page[len(page)-1]
		opts.CursorStarted = last.StartedAt
		opts.CursorID = last.ID
	}

	full, err := store.ListRuns(ctx, domain.ListRunsOptions{NamespaceID: domain.DefaultNamespaceID, Sort: domain.RunSortStarted, Desc: true, Limit: 1000})
	if err != nil {
		t.Fatalf("list full: %v", err)
	}
	want := make([]string, len(full))
	for i, r := range full {
		want[i] = r.ID
	}

	if len(paged) != n {
		t.Fatalf("keyset paging yielded %d rows, want %d", len(paged), n)
	}
	if !slices.Equal(paged, want) {
		t.Fatalf("keyset order != unpaginated order\n got: %v\nwant: %v", paged, want)
	}
}
