package sqlstore_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
)

// pastTTL is comfortably beyond the store's serve-endpoint staleness window.
const pastTTL = 91 * time.Second

// testWorkflow is the workflow every runner in these tests registers. Resolution is
// capability-scoped, so a runner is only a candidate for a workflow it registered.
const testWorkflow = "wf"

// An HTTP runner endpoint that stops re-registering ages out of resolution; a
// heartbeat (re-register) makes it fresh again.
func TestResolveRunnerURLSkipsStaleHTTPEndpoint(t *testing.T) {
	withStoreClk(t, func(t *testing.T, store *sqlstore.Store, clk *fake.Clock) {
		ctx := context.Background()
		if err := store.Register(ctx, domain.RunnerRegistration{NamespaceID: domain.DefaultNamespaceID, App: "app", RunnerID: "r1", URL: "http://r1/invoke", Workflows: []string{testWorkflow}}); err != nil {
			t.Fatalf("register: %v", err)
		}
		if url, err := store.ResolveRunnerURL(ctx, domain.DefaultNamespaceID, "app", testWorkflow, ""); err != nil || url != "http://r1/invoke" {
			t.Fatalf("fresh resolve = (%q, %v), want http://r1/invoke", url, err)
		}

		clk.Advance(pastTTL)
		if _, err := store.ResolveRunnerURL(ctx, domain.DefaultNamespaceID, "app", testWorkflow, ""); !errors.Is(err, domain.ErrRunnerNotFound) {
			t.Fatalf("stale anycast err = %v, want ErrRunnerNotFound", err)
		}
		if _, err := store.ResolveRunnerURL(ctx, domain.DefaultNamespaceID, "app", testWorkflow, "r1"); !errors.Is(err, domain.ErrRunnerNotFound) {
			t.Fatalf("stale pinned err = %v, want ErrRunnerNotFound", err)
		}

		if err := store.Register(ctx, domain.RunnerRegistration{NamespaceID: domain.DefaultNamespaceID, App: "app", RunnerID: "r1", URL: "http://r1/invoke", Workflows: []string{testWorkflow}}); err != nil {
			t.Fatalf("heartbeat re-register: %v", err)
		}
		if url, err := store.ResolveRunnerURL(ctx, domain.DefaultNamespaceID, "app", testWorkflow, ""); err != nil || url != "http://r1/invoke" {
			t.Fatalf("refreshed resolve = (%q, %v), want http://r1/invoke", url, err)
		}
	})
}

// A connected endpoint was once exempt from the stale TTL, on the reasoning that the
// gateway deletes it on disconnect. That only holds while exactly one gateway exists and
// always shuts down cleanly. It now expires like any other endpoint, and its gateway keeps
// it alive by touching it.
func TestConnEndpointExpiresLikeAnyOtherWithoutATouch(t *testing.T) {
	withStoreClk(t, func(t *testing.T, store *sqlstore.Store, clk *fake.Clock) {
		ctx := context.Background()
		connURL := domain.RunnerConnScheme + "abc123"
		if err := store.Register(ctx, domain.RunnerRegistration{NamespaceID: domain.DefaultNamespaceID, App: "app", RunnerID: "agent-1", URL: connURL, Workflows: []string{testWorkflow}}); err != nil {
			t.Fatalf("register conn: %v", err)
		}

		clk.Advance(10 * time.Minute)
		if _, err := store.ResolveRunnerURL(ctx, domain.DefaultNamespaceID, "app", testWorkflow, ""); !errors.Is(err, domain.ErrRunnerNotFound) {
			t.Fatalf("anycast resolve past TTL = %v, want ErrRunnerNotFound", err)
		}
		if _, err := store.ResolveRunnerURL(ctx, domain.DefaultNamespaceID, "app", testWorkflow, "agent-1"); !errors.Is(err, domain.ErrRunnerNotFound) {
			t.Fatalf("pinned resolve past TTL = %v, want ErrRunnerNotFound", err)
		}

		if err := store.TouchRunner(ctx, connURL); err != nil {
			t.Fatalf("touch: %v", err)
		}
		if url, err := store.ResolveRunnerURL(ctx, domain.DefaultNamespaceID, "app", testWorkflow, ""); err != nil || url != connURL {
			t.Fatalf("resolve after touch = (%q, %v), want %q", url, err, connURL)
		}
	})
}

// A live runner's heartbeat evicts stale HTTP siblings in the same (namespace, app) - so
// a ghost from an earlier run (a now-dead URL) is cleaned up - while leaving the
// conn:// endpoint to the gateway.
func TestRegisterPrunesStaleHTTPSiblings(t *testing.T) {
	withStoreClk(t, func(t *testing.T, store *sqlstore.Store, clk *fake.Clock) {
		ctx := context.Background()
		const ghost = "http://localhost:6773/invoke"
		const live = "http://demo-runner:6773/invoke"
		connURL := domain.RunnerConnScheme + "live-socket"

		if err := store.Register(ctx, domain.RunnerRegistration{NamespaceID: domain.DefaultNamespaceID, App: "demo", RunnerID: "ghost", URL: ghost, Workflows: []string{testWorkflow}}); err != nil {
			t.Fatalf("register ghost: %v", err)
		}
		if err := store.Register(ctx, domain.RunnerRegistration{NamespaceID: domain.DefaultNamespaceID, App: "demo", RunnerID: "agent", URL: connURL, Workflows: []string{testWorkflow}}); err != nil {
			t.Fatalf("register conn: %v", err)
		}

		clk.Advance(pastTTL)
		if err := store.Register(ctx, domain.RunnerRegistration{NamespaceID: domain.DefaultNamespaceID, App: "demo", RunnerID: "real", URL: live, Workflows: []string{testWorkflow}}); err != nil {
			t.Fatalf("register real: %v", err)
		}

		// The ghost is pruned and never resolves; only the live HTTP endpoint and the
		// conn:// endpoint remain in the pool.
		for i := 0; i < 30; i++ {
			url, err := store.ResolveRunnerURL(ctx, domain.DefaultNamespaceID, "demo", testWorkflow, "")
			if err != nil {
				t.Fatalf("resolve: %v", err)
			}
			if url == ghost {
				t.Fatalf("ghost endpoint resolved after prune")
			}
			if url != live && url != connURL {
				t.Fatalf("unexpected endpoint %q in pool", url)
			}
		}
	})
}
