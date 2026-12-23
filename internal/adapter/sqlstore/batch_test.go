package sqlstore_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
)

func groupsByScope(groups []domain.BatchGroup) map[string]domain.BatchGroup {
	out := make(map[string]domain.BatchGroup, len(groups))
	for _, g := range groups {
		out[g.NamespaceID+"/"+g.Key] = g
	}
	return out
}

func TestBatchGroupsCountsAScopeAndDatesItFromItsOldestItem(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 6, 14, 10, 0, 0, 0, time.UTC)
	clk := fake.NewClock(t0)
	store := openPG(t, clk)

	buffer := func(id, workflow, key string) {
		t.Helper()
		if err := store.AppendBatch(ctx, domain.BatchItem{
			NamespaceID: domain.DefaultNamespaceID,
			ID:          id, Workflow: workflow, Key: key, App: "app", Runner: "r1",
			Input: json.RawMessage(`{"id":"` + id + `"}`),
		}); err != nil {
			t.Fatalf("append %s: %v", id, err)
		}
	}

	buffer("b1", "rollup", "metric-a")
	clk.Advance(5 * time.Minute)
	buffer("b2", "rollup", "metric-a")
	clk.Advance(5 * time.Minute)
	buffer("b3", "rollup", "metric-b")

	groups, err := store.BatchGroups(ctx)
	if err != nil {
		t.Fatalf("batch groups: %v", err)
	}
	byScope := groupsByScope(groups)
	if len(byScope) != 2 {
		t.Fatalf("got %d groups, want 2 (one per scope key): %+v", len(byScope), groups)
	}

	a := byScope[domain.DefaultNamespaceID+"/metric-a"]
	if a.Count != 2 {
		t.Fatalf("metric-a count = %d, want 2", a.Count)
	}
	// The sweeper fires a scope once now is past OldestAt+batch.timeout, so the group
	// must be dated from the first item buffered. Dating it from the newest would let
	// a scope that keeps receiving work postpone its own deadline indefinitely.
	if !a.OldestAt.Equal(t0) {
		t.Fatalf("metric-a oldest = %s, want %s (the first item, not the last)", a.OldestAt, t0)
	}
	if a.Workflow != "rollup" || a.App != "app" || a.Runner != "r1" {
		t.Fatalf("metric-a identity = %+v, want rollup/app/r1", a)
	}

	b := byScope[domain.DefaultNamespaceID+"/metric-b"]
	if b.Count != 1 || !b.OldestAt.Equal(t0.Add(10*time.Minute)) {
		t.Fatalf("metric-b = %+v, want count 1 dated %s", b, t0.Add(10*time.Minute))
	}
}

// BatchBacklogs is the per-namespace read an admin view makes; BatchGroups is the sweep, and it
// must be the opposite - unfiltered. A namespace predicate here would leave every other
// tenant's buffer to sit unflushed forever.
func TestBatchGroupsSpanEveryNamespace(t *testing.T) {
	ctx := context.Background()
	clk := fake.NewClock(time.Date(2026, 6, 14, 10, 0, 0, 0, time.UTC))
	store := openPG(t, clk)

	for _, ns := range []string{domain.DefaultNamespaceID, "namespace-other"} {
		if err := store.AppendBatch(ctx, domain.BatchItem{
			ID: "b-" + ns, Workflow: "rollup", Key: "metric-a", NamespaceID: ns, App: "app",
			Input: json.RawMessage(`{}`),
		}); err != nil {
			t.Fatalf("append %s: %v", ns, err)
		}
	}

	groups, err := store.BatchGroups(ctx)
	if err != nil {
		t.Fatalf("batch groups: %v", err)
	}
	byScope := groupsByScope(groups)
	if len(byScope) != 2 {
		t.Fatalf("got %d groups, want 2 (the same scope in two namespaces): %+v", len(byScope), groups)
	}
	for _, ns := range []string{domain.DefaultNamespaceID, "namespace-other"} {
		if g := byScope[ns+"/metric-a"]; g.Count != 1 {
			t.Fatalf("%s group = %+v, want count 1", ns, g)
		}
	}
}

func TestClaimBatchTakesItsOwnScopeOnceAndLeavesTheRest(t *testing.T) {
	ctx := context.Background()
	clk := fake.NewClock(time.Date(2026, 6, 14, 10, 0, 0, 0, time.UTC))
	store := openPG(t, clk)

	buffer := func(id, namespace, key string) {
		t.Helper()
		if err := store.AppendBatch(ctx, domain.BatchItem{
			ID: id, Workflow: "rollup", Key: key, NamespaceID: namespace, App: "app",
			Input: json.RawMessage(`{"id":"` + id + `"}`),
		}); err != nil {
			t.Fatalf("append %s: %v", id, err)
		}
	}
	buffer("b1", domain.DefaultNamespaceID, "metric-a")
	buffer("b2", domain.DefaultNamespaceID, "metric-a")
	buffer("b3", domain.DefaultNamespaceID, "metric-b")
	buffer("b4", "namespace-other", "metric-a")

	claimed, err := store.ClaimBatch(ctx, domain.DefaultNamespaceID, "rollup", "metric-a")
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	if len(claimed) != 2 {
		t.Fatalf("claimed %d inputs, want 2: %s", len(claimed), claimed)
	}
	got := map[string]bool{}
	for _, in := range claimed {
		var item struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal(in, &item); err != nil {
			t.Fatalf("unmarshal claimed input %q: %v", in, err)
		}
		got[item.ID] = true
	}
	if !got["b1"] || !got["b2"] {
		t.Fatalf("claimed ids = %v, want b1 and b2", got)
	}

	// The delete and the read are one statement, so the scope cannot be claimed twice.
	// Two engines sweeping the same tick is the normal case, and the loser must get
	// nothing rather than a second copy of the same batch.
	again, err := store.ClaimBatch(ctx, domain.DefaultNamespaceID, "rollup", "metric-a")
	if err != nil {
		t.Fatalf("second claim: %v", err)
	}
	if len(again) != 0 {
		t.Fatalf("second claim returned %d inputs, want none", len(again))
	}

	remaining, err := store.BatchGroups(ctx)
	if err != nil {
		t.Fatalf("batch groups after claim: %v", err)
	}
	byScope := groupsByScope(remaining)
	if len(byScope) != 2 {
		t.Fatalf("remaining groups = %+v, want metric-b and the other namespace's metric-a", byScope)
	}
	if g := byScope["namespace-other/metric-a"]; g.Count != 1 {
		t.Fatalf("other namespace's identical scope = %+v, want it untouched", g)
	}
	if g := byScope[domain.DefaultNamespaceID+"/metric-b"]; g.Count != 1 {
		t.Fatalf("sibling scope metric-b = %+v, want it untouched", g)
	}
}
