package sqlstore_test

import (
	"context"
	"testing"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
)

// findRunner returns the listed endpoint with the given runner id, or fails.
func findRunner(t *testing.T, rs []domain.RunnerEndpoint, id string) domain.RunnerEndpoint {
	t.Helper()
	for _, r := range rs {
		if r.RunnerID == id {
			return r
		}
	}
	t.Fatalf("runner %q not in list %+v", id, rs)
	return domain.RunnerEndpoint{}
}

// Register persists the handshake metadata; ListRunners reads it back and marks a
// fresh HTTP endpoint Live.
func TestListRunnersReturnsMetadata(t *testing.T) {
	withStoreClk(t, func(t *testing.T, store *sqlstore.Store, _ *fake.Clock) {
		ctx := context.Background()
		if err := store.Register(ctx, domain.RunnerRegistration{
			NamespaceID: domain.DefaultNamespaceID, App: "app", RunnerID: "r1", URL: "http://r1/invoke",
			Workflows: []string{testWorkflow},
			Runtime:   "bun", Language: "typescript", SDKName: "durarun", Version: "1.2.3",
			Framework: "hono", Region: "us-east-1",
		}); err != nil {
			t.Fatalf("register: %v", err)
		}
		runners, err := store.ListRunners(ctx, domain.DefaultNamespaceID, "app")
		if err != nil {
			t.Fatalf("list runners: %v", err)
		}
		r := findRunner(t, runners, "r1")
		if r.URL != "http://r1/invoke" || r.Runtime != "bun" || r.Language != "typescript" || r.Version != "1.2.3" {
			t.Fatalf("metadata = %+v, want bun/typescript/1.2.3", r)
		}
		if r.SDKName != "durarun" || r.Framework != "hono" || r.Region != "us-east-1" {
			t.Fatalf("metadata = %+v, want sdk/hono/us-east-1", r)
		}
		if !r.Live {
			t.Fatalf("fresh HTTP endpoint should be Live")
		}
		if r.UpdatedAt.IsZero() {
			t.Fatalf("UpdatedAt should be set")
		}
	})
}

// A stale HTTP endpoint is listed with Live=false (not hidden); a conn:// endpoint
// stays Live regardless of age.
func TestListRunnersLiveness(t *testing.T) {
	withStoreClk(t, func(t *testing.T, store *sqlstore.Store, clk *fake.Clock) {
		ctx := context.Background()
		connURL := domain.RunnerConnScheme + "sock"
		if err := store.Register(ctx, domain.RunnerRegistration{NamespaceID: domain.DefaultNamespaceID, App: "app", RunnerID: "http", URL: "http://h/invoke", Workflows: []string{testWorkflow}}); err != nil {
			t.Fatalf("register http: %v", err)
		}
		if err := store.Register(ctx, domain.RunnerRegistration{NamespaceID: domain.DefaultNamespaceID, App: "app", RunnerID: "conn", URL: connURL, Workflows: []string{testWorkflow}}); err != nil {
			t.Fatalf("register conn: %v", err)
		}

		clk.Advance(pastTTL)
		runners, err := store.ListRunners(ctx, domain.DefaultNamespaceID, "app")
		if err != nil {
			t.Fatalf("list runners: %v", err)
		}
		if got := findRunner(t, runners, "http"); got.Live {
			t.Fatalf("stale HTTP endpoint should be Live=false")
		}
		// Both are stale for the same reason: nothing has heartbeated. A connected
		// endpoint reporting Live from its scheme alone would show a fleet of runners
		// belonging to a gateway that is no longer running.
		if got := findRunner(t, runners, "conn"); got.Live {
			t.Fatalf("untouched conn:// endpoint should be Live=false past TTL")
		}
		if err := store.TouchRunner(ctx, connURL); err != nil {
			t.Fatalf("touch: %v", err)
		}
		refreshed, err := store.ListRunners(ctx, domain.DefaultNamespaceID, "app")
		if err != nil {
			t.Fatalf("list runners after touch: %v", err)
		}
		if got := findRunner(t, refreshed, "conn"); !got.Live {
			t.Fatalf("touched conn:// endpoint should be Live=true")
		}
	})
}

// ListRunners filters to one app when asked and lists every app when not; it is
// scoped to the namespace so one tenant never sees another's runners.
func TestListRunnersScoping(t *testing.T) {
	withStoreClk(t, func(t *testing.T, store *sqlstore.Store, _ *fake.Clock) {
		ctx := context.Background()
		seed := func(namespace, app, id string) {
			if err := store.Register(ctx, domain.RunnerRegistration{NamespaceID: namespace, App: app, RunnerID: id, URL: "http://" + id + "/invoke", Workflows: []string{testWorkflow}}); err != nil {
				t.Fatalf("register %s/%s/%s: %v", namespace, app, id, err)
			}
		}
		seed("namespaceA", "billing", "b1")
		seed("namespaceA", "orders", "o1")
		seed("namespaceB", "billing", "x1")

		all, err := store.ListRunners(ctx, "namespaceA", "")
		if err != nil {
			t.Fatalf("list all: %v", err)
		}
		if len(all) != 2 {
			t.Fatalf("namespaceA all runners = %d, want 2 (%+v)", len(all), all)
		}

		billing, err := store.ListRunners(ctx, "namespaceA", "billing")
		if err != nil {
			t.Fatalf("list billing: %v", err)
		}
		if len(billing) != 1 || billing[0].RunnerID != "b1" {
			t.Fatalf("namespaceA billing = %+v, want only b1", billing)
		}
	})
}

// ResolveRunner returns the chosen endpoint's id alongside its URL, so the caller
// can record which runner served the pass.
func TestResolveRunnerReturnsID(t *testing.T) {
	withStoreClk(t, func(t *testing.T, store *sqlstore.Store, _ *fake.Clock) {
		ctx := context.Background()
		if err := store.Register(ctx, domain.RunnerRegistration{NamespaceID: domain.DefaultNamespaceID, App: "app", RunnerID: "r1", URL: "http://r1/invoke", Workflows: []string{testWorkflow}}); err != nil {
			t.Fatalf("register: %v", err)
		}
		got, err := store.ResolveRunner(ctx, domain.DefaultNamespaceID, "app", testWorkflow, "r1")
		if err != nil {
			t.Fatalf("resolve: %v", err)
		}
		if got.ID != "r1" || got.URL != "http://r1/invoke" {
			t.Fatalf("resolved = %+v, want {r1 http://r1/invoke}", got)
		}
	})
}

// SetRunExecutedBy persists the executing runner id onto the run and it round-trips
// through GetRun.
func TestRunExecutedByRoundTrip(t *testing.T) {
	withStoreClk(t, func(t *testing.T, store *sqlstore.Store, _ *fake.Clock) {
		ctx := context.Background()
		if _, err := store.CreateRun(ctx, domain.CreateRunInput{NamespaceID: domain.DefaultNamespaceID, ID: "run-1", WorkflowName: "w", App: "a"}); err != nil {
			t.Fatalf("create run: %v", err)
		}
		before, err := store.GetRun(ctx, "run-1")
		if err != nil {
			t.Fatalf("get run: %v", err)
		}
		if before.ExecutedBy != "" {
			t.Fatalf("new run ExecutedBy = %q, want empty", before.ExecutedBy)
		}

		if err := store.SetRunExecutedBy(ctx, "run-1", "runner-7"); err != nil {
			t.Fatalf("set executed_by: %v", err)
		}
		after, err := store.GetRun(ctx, "run-1")
		if err != nil {
			t.Fatalf("get run: %v", err)
		}
		if after.ExecutedBy != "runner-7" {
			t.Fatalf("ExecutedBy = %q, want runner-7", after.ExecutedBy)
		}
	})
}
