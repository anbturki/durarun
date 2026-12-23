package sqlstore_test

import (
	"context"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
)

// Two namespaces debouncing the same (workflow, key) keep independent buffers: claiming
// one namespace's buffer must not remove the other's (the 0008 PK now includes namespace_id).
func TestDebounceIsolatesByNamespace(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	fireAt := time.Unix(1000, 0).UTC()
	if err := store.UpsertDebounce(ctx, domain.DebouncePending{Workflow: "wf", Key: "k", NamespaceID: "default", App: "a", FireAt: fireAt}); err != nil {
		t.Fatalf("upsert default: %v", err)
	}
	// A second namespace buffering the same (wf, k) must not clobber the first's row.
	if err := store.UpsertDebounce(ctx, domain.DebouncePending{Workflow: "wf", Key: "k", NamespaceID: "other", App: "a", FireAt: fireAt}); err != nil {
		t.Fatalf("upsert other: %v", err)
	}
	asOf := time.Unix(2000, 0).UTC()
	if claimed, err := store.ClaimDebounce(ctx, "default", "wf", "k", asOf); err != nil || !claimed {
		t.Fatalf("claim default = (%v, %v), want claimed", claimed, err)
	}
	if claimed, err := store.ClaimDebounce(ctx, "other", "wf", "k", asOf); err != nil || !claimed {
		t.Fatalf("claim other = (%v, %v), want still claimable (not clobbered cross-namespace)", claimed, err)
	}
}

// Two namespaces registering the same (app, runner_id) resolve to their own URL, not a
// cross-namespace overwrite (the 0008 runner_endpoint key now includes namespace_id).
func TestRunnerEndpointIsolatesByNamespace(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	if err := store.Register(ctx, domain.RunnerRegistration{NamespaceID: "default", App: "app", RunnerID: "r1", URL: "http://default/invoke", Workflows: []string{testWorkflow}}); err != nil {
		t.Fatalf("register default: %v", err)
	}
	if err := store.Register(ctx, domain.RunnerRegistration{NamespaceID: "other", App: "app", RunnerID: "r1", URL: "http://other/invoke", Workflows: []string{testWorkflow}}); err != nil {
		t.Fatalf("register other: %v", err)
	}
	if url, err := store.ResolveRunnerURL(ctx, "default", "app", testWorkflow, "r1"); err != nil || url != "http://default/invoke" {
		t.Fatalf("resolve default = (%q, %v), want http://default/invoke", url, err)
	}
	if url, err := store.ResolveRunnerURL(ctx, "other", "app", testWorkflow, "r1"); err != nil || url != "http://other/invoke" {
		t.Fatalf("resolve other = (%q, %v), want http://other/invoke (no cross-namespace overwrite)", url, err)
	}
}
