package storetest

import (
	"encoding/json"
	"slices"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
)

func runFlowCases(t *testing.T, newStore NewStore) {
	t.Run("debounce slides one buffer per scope and is claimed once due", func(t *testing.T) {
		h := open(t, newStore)
		fire := h.now().Add(time.Minute)
		upsert := func(p domain.DebouncePending) {
			t.Helper()
			expectNoErr(t, "upsert debounce", h.store.UpsertDebounce(h.ctx, p))
		}
		upsert(domain.DebouncePending{Workflow: "sync", Key: "u1", NamespaceID: nsA, App: appName, Input: json.RawMessage(`{"v":1}`), FireAt: fire})
		upsert(domain.DebouncePending{Workflow: "sync", Key: "u1", NamespaceID: nsA, App: appName, Runner: "r1", Input: json.RawMessage(`{"v":2}`), FireAt: fire.Add(time.Minute)})
		upsert(domain.DebouncePending{Workflow: "sync", Key: "u2", NamespaceID: nsA, App: appName, FireAt: fire})
		upsert(domain.DebouncePending{Workflow: "alpha", Key: "u1", NamespaceID: nsA, App: appName, FireAt: fire.Add(time.Hour)})
		upsert(domain.DebouncePending{Workflow: "sync", Key: "u1", NamespaceID: nsB, App: appName, FireAt: fire})
		expectErr(t, "empty namespace", h.store.UpsertDebounce(h.ctx, domain.DebouncePending{Workflow: "sync", Key: "x", FireAt: fire}), domain.ErrNamespaceRequired)

		due, err := h.store.DueDebounces(h.ctx, fire.Add(time.Minute))
		expectNoErr(t, "due", err)
		if len(due) != 3 || due[2].Key != "u1" || due[2].NamespaceID != nsA || due[2].Runner != "r1" || !due[2].FireAt.Equal(fire.Add(time.Minute)) {
			t.Fatalf("due = %+v", due)
		}
		expectJSON(t, "latest input", due[2].Input, `{"v":2}`)

		backlogs, err := h.store.DebounceBacklogs(h.ctx, nsA)
		expectNoErr(t, "backlogs", err)
		want := []domain.DebounceBacklog{{Workflow: "alpha", App: appName, Pending: 1, NextFireAt: fire.Add(time.Hour)}, {Workflow: "sync", App: appName, Pending: 2, NextFireAt: fire}}
		if !sameBacklogs(backlogs, want) {
			t.Fatalf("backlogs = %+v, want %+v", backlogs, want)
		}

		if ok, _ := h.store.ClaimDebounce(h.ctx, nsA, "sync", "u1", fire); ok {
			t.Fatal("claimed a buffer pushed past asOf")
		}
		if ok, err := h.store.ClaimDebounce(h.ctx, nsA, "sync", "u1", fire.Add(time.Minute)); err != nil || !ok {
			t.Fatalf("claim = %v, %v", ok, err)
		}
		if ok, _ := h.store.ClaimDebounce(h.ctx, nsA, "sync", "u1", fire.Add(time.Minute)); ok {
			t.Fatal("a buffer was claimed twice")
		}
		if ok, _ := h.store.ClaimDebounce(h.ctx, nsB, "sync", "u1", fire); !ok {
			t.Fatal("claiming one namespace's buffer took another's")
		}
	})

	t.Run("batch buffers group per scope and drain once", func(t *testing.T) {
		h := open(t, newStore)
		oldest := h.now()
		for i, it := range []domain.BatchItem{
			{ID: "b1", Workflow: "ship", Key: "k", NamespaceID: nsA, App: appName, Input: json.RawMessage(`{"n":1}`)},
			{ID: "b2", Workflow: "ship", Key: "k", NamespaceID: nsA, App: appName, Input: json.RawMessage(`{"n":2}`)},
			{ID: "b3", Workflow: "ship", Key: "j", NamespaceID: nsA, App: appName},
			{ID: "b4", Workflow: "ship", Key: "k", NamespaceID: nsB, App: appName},
		} {
			expectNoErr(t, "append", h.store.AppendBatch(h.ctx, it))
			if i == 0 {
				h.advance(tick)
			}
		}
		expectErr(t, "empty namespace", h.store.AppendBatch(h.ctx, domain.BatchItem{ID: "b9", Workflow: "ship"}), domain.ErrNamespaceRequired)
		if err := h.store.AppendBatch(h.ctx, domain.BatchItem{ID: "b1", Workflow: "ship", Key: "k", NamespaceID: nsA}); err == nil {
			t.Fatal("a duplicate batch item id was stored")
		}

		groups, err := h.store.BatchGroups(h.ctx)
		expectNoErr(t, "groups", err)
		byScope := map[string]domain.BatchGroup{}
		for _, g := range groups {
			byScope[g.NamespaceID+"/"+g.Key] = g
		}
		if len(groups) != 3 || byScope[nsA+"/k"].Count != 2 || !byScope[nsA+"/k"].OldestAt.Equal(oldest) || byScope[nsB+"/k"].Count != 1 {
			t.Fatalf("groups = %+v", groups)
		}
		backlogs, err := h.store.BatchBacklogs(h.ctx, nsA)
		expectNoErr(t, "backlogs", err)
		if len(backlogs) != 1 || backlogs[0].Buffered != 3 || backlogs[0].Workflow != "ship" || !backlogs[0].OldestAt.Equal(oldest) {
			t.Fatalf("backlogs = %+v", backlogs)
		}

		inputs, err := h.store.ClaimBatch(h.ctx, nsA, "ship", "k")
		expectNoErr(t, "claim", err)
		var got []string
		for _, in := range inputs {
			got = append(got, string(compactJSON(t, in)))
		}
		slices.Sort(got)
		if !slices.Equal(got, []string{`{"n":1}`, `{"n":2}`}) {
			t.Fatalf("claimed = %v", got)
		}
		if again, _ := h.store.ClaimBatch(h.ctx, nsA, "ship", "k"); len(again) != 0 {
			t.Fatalf("a drained batch returned %d items", len(again))
		}
		if other, _ := h.store.ClaimBatch(h.ctx, nsB, "ship", "k"); len(other) != 1 {
			t.Fatal("draining one namespace's batch took another's")
		}
	})

	t.Run("dedupe claims once per window and can be given back", func(t *testing.T) {
		h := open(t, newStore)
		window := h.now().Add(time.Minute)
		claim := func(key string, expires, now time.Time) bool {
			t.Helper()
			ok, err := h.store.ClaimDedupe(h.ctx, "scope", key, expires, now)
			expectNoErr(t, "claim dedupe", err)
			return ok
		}
		if !claim("k", window, h.now()) || claim("k", window, h.now()) {
			t.Fatal("dedupe did not claim exactly once")
		}
		if !claim("j", window, h.now()) {
			t.Fatal("another key shared the claim")
		}
		if ok, _ := h.store.ClaimDedupe(h.ctx, "other-scope", "k", window, h.now()); !ok {
			t.Fatal("another scope shared the claim")
		}
		if !claim("k", window.Add(time.Minute), window) {
			t.Fatal("an expired claim was not reclaimed")
		}
		expectNoErr(t, "release", h.store.ReleaseDedupe(h.ctx, "scope", "k"))
		if !claim("k", window.Add(time.Hour), window) {
			t.Fatal("a released claim was not free")
		}
		n, err := h.store.DeleteExpiredDedupe(h.ctx, window)
		if err != nil || n != 2 {
			t.Fatalf("deleted = %d, %v; want the two claims that expired at the window", n, err)
		}
		if claim("k", window.Add(2*time.Hour), window) {
			t.Fatal("the purge removed a live claim")
		}
	})

	t.Run("active singleton runs lists the live holders of a key", func(t *testing.T) {
		h := open(t, newStore)
		h.createRun(domain.CreateRunInput{ID: "first", SingletonKey: "u1"})
		h.advance(tick)
		h.createRun(domain.CreateRunInput{ID: "second", SingletonKey: "u1"})
		h.createRun(domain.CreateRunInput{ID: "done", SingletonKey: "u1"})
		if _, err := h.store.CompleteRun(h.ctx, "done", nil); err != nil {
			t.Fatal(err)
		}
		h.createRun(domain.CreateRunInput{ID: "other-key", SingletonKey: "u2"})
		h.createRun(domain.CreateRunInput{ID: "other-ns", NamespaceID: nsB, SingletonKey: "u1"})
		h.createRun(domain.CreateRunInput{ID: "other-wf", WorkflowName: "other", SingletonKey: "u1"})
		ids, err := h.store.ActiveSingletonRuns(h.ctx, nsA, workflowName, "u1")
		if err != nil || !slices.Equal(ids, []string{"first", "second"}) {
			t.Fatalf("singletons = %v, %v", ids, err)
		}
	})
}

func sameBacklogs(got, want []domain.DebounceBacklog) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		same := got[i].Workflow == want[i].Workflow && got[i].App == want[i].App && got[i].Pending == want[i].Pending
		if !same || !got[i].NextFireAt.Equal(want[i].NextFireAt) {
			return false
		}
	}
	return true
}
