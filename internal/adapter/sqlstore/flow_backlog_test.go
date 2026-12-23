package sqlstore_test

import (
	"context"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
)

func TestDebounceBacklogsGroupPerWorkflow(t *testing.T) {
	withStoreClk(t, func(t *testing.T, store *sqlstore.Store, _ *fake.Clock) {
		ctx := context.Background()
		base := time.Date(2026, 6, 15, 10, 0, 0, 0, time.UTC)
		upsert := func(namespace, wf, key string, fireAt time.Time) {
			p := domain.DebouncePending{Workflow: wf, Key: key, NamespaceID: namespace, App: "app", FireAt: fireAt}
			if err := store.UpsertDebounce(ctx, p); err != nil {
				t.Fatalf("upsert %s/%s/%s: %v", namespace, wf, key, err)
			}
		}
		upsert(domain.DefaultNamespaceID, "report", "doc-2", base.Add(2*time.Second))
		upsert(domain.DefaultNamespaceID, "report", "doc-1", base.Add(1*time.Second))
		upsert(domain.DefaultNamespaceID, "sync", "x", base.Add(5*time.Second))
		upsert("namespace-other", "report", "doc-9", base)

		got, err := store.DebounceBacklogs(ctx, domain.DefaultNamespaceID)
		if err != nil {
			t.Fatalf("backlogs: %v", err)
		}
		byWf := map[string]domain.DebounceBacklog{}
		for _, b := range got {
			byWf[b.Workflow] = b
		}
		if len(byWf) != 2 {
			t.Fatalf("got %d workflows, want 2 (no cross-namespace leak): %+v", len(byWf), got)
		}
		if r := byWf["report"]; r.Pending != 2 || !r.NextFireAt.Equal(base.Add(1*time.Second)) {
			t.Fatalf("report = %+v, want Pending 2 nextFireAt %v", r, base.Add(1*time.Second))
		}
		if s := byWf["sync"]; s.Pending != 1 {
			t.Fatalf("sync = %+v, want Pending 1", s)
		}
	})
}

func TestBatchBacklogsGroupPerWorkflow(t *testing.T) {
	withStoreClk(t, func(t *testing.T, store *sqlstore.Store, _ *fake.Clock) {
		ctx := context.Background()
		buffer := func(id, namespace, wf, key string) {
			it := domain.BatchItem{ID: id, Workflow: wf, Key: key, NamespaceID: namespace, App: "app"}
			if err := store.AppendBatch(ctx, it); err != nil {
				t.Fatalf("append %s: %v", id, err)
			}
		}
		buffer("b1", domain.DefaultNamespaceID, "rollup", "metric-a")
		buffer("b2", domain.DefaultNamespaceID, "rollup", "metric-a")
		buffer("b3", domain.DefaultNamespaceID, "rollup", "metric-b")
		buffer("b4", domain.DefaultNamespaceID, "digest", "x")
		buffer("b5", "namespace-other", "rollup", "metric-z")

		got, err := store.BatchBacklogs(ctx, domain.DefaultNamespaceID)
		if err != nil {
			t.Fatalf("backlogs: %v", err)
		}
		byWf := map[string]domain.BatchBacklog{}
		for _, b := range got {
			byWf[b.Workflow] = b
		}
		if len(byWf) != 2 {
			t.Fatalf("got %d workflows, want 2 (no cross-namespace leak): %+v", len(byWf), got)
		}
		if r := byWf["rollup"]; r.Buffered != 3 {
			t.Fatalf("rollup = %+v, want Buffered 3", r)
		}
		if d := byWf["digest"]; d.Buffered != 1 {
			t.Fatalf("digest = %+v, want Buffered 1", d)
		}
	})
}

func TestFlowBacklogsEmpty(t *testing.T) {
	withStoreClk(t, func(t *testing.T, store *sqlstore.Store, _ *fake.Clock) {
		ctx := context.Background()
		deb, err := store.DebounceBacklogs(ctx, domain.DefaultNamespaceID)
		if err != nil || len(deb) != 0 {
			t.Fatalf("debounce backlogs = %+v, err %v, want empty", deb, err)
		}
		bat, err := store.BatchBacklogs(ctx, domain.DefaultNamespaceID)
		if err != nil || len(bat) != 0 {
			t.Fatalf("batch backlogs = %+v, err %v, want empty", bat, err)
		}
	})
}
