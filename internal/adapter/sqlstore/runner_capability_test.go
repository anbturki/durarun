package sqlstore_test

import (
	"context"
	"errors"
	"testing"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
)

func registerRunner(t *testing.T, ctx context.Context, store *sqlstore.Store, runnerID, url string, workflows ...string) {
	t.Helper()
	if err := store.Register(ctx, domain.RunnerRegistration{
		NamespaceID: domain.DefaultNamespaceID, App: "app", RunnerID: runnerID, URL: url, Workflows: workflows,
	}); err != nil {
		t.Fatalf("register %s: %v", runnerID, err)
	}
}

// Resolution is capability-scoped: a live runner of the app that never registered the
// workflow is not a dispatch candidate. Anycast never picks it, and a pin to it does
// not resolve - dispatching to it would fail the run on the runner's "unknown workflow".
func TestResolveRunnerOnlyPicksCapableRunners(t *testing.T) {
	withStoreClk(t, func(t *testing.T, store *sqlstore.Store, _ *fake.Clock) {
		ctx := context.Background()
		registerRunner(t, ctx, store, "capable", "http://capable/invoke", testWorkflow)
		registerRunner(t, ctx, store, "incapable", "http://incapable/invoke", "other.wf")

		// RANDOM() anycast over the capable set: the incapable runner must never surface.
		for i := 0; i < 20; i++ {
			url, err := store.ResolveRunnerURL(ctx, domain.DefaultNamespaceID, "app", testWorkflow, "")
			if err != nil || url != "http://capable/invoke" {
				t.Fatalf("anycast = (%q, %v), want only the capable runner", url, err)
			}
		}
		if _, err := store.ResolveRunnerURL(ctx, domain.DefaultNamespaceID, "app", testWorkflow, "incapable"); !errors.Is(err, domain.ErrRunnerNotFound) {
			t.Fatalf("pin to an incapable runner = %v, want ErrRunnerNotFound", err)
		}
		if _, err := store.ResolveRunnerURL(ctx, domain.DefaultNamespaceID, "app", "nobody.serves.this", ""); !errors.Is(err, domain.ErrRunnerNotFound) {
			t.Fatalf("resolve for an unserved workflow = %v, want ErrRunnerNotFound", err)
		}
	})
}

// A registration replaces the runner's workflow set rather than merging into it, so a
// workflow deleted from the runner's code stops routing to it on its next heartbeat.
func TestRegisterReplacesRunnerWorkflowSet(t *testing.T) {
	withStoreClk(t, func(t *testing.T, store *sqlstore.Store, _ *fake.Clock) {
		ctx := context.Background()
		registerRunner(t, ctx, store, "r1", "http://r1/invoke", testWorkflow, "dropped.wf")
		if _, err := store.ResolveRunnerURL(ctx, domain.DefaultNamespaceID, "app", "dropped.wf", ""); err != nil {
			t.Fatalf("resolve before drop: %v", err)
		}

		registerRunner(t, ctx, store, "r1", "http://r1/invoke", testWorkflow)
		if _, err := store.ResolveRunnerURL(ctx, domain.DefaultNamespaceID, "app", "dropped.wf", ""); !errors.Is(err, domain.ErrRunnerNotFound) {
			t.Fatalf("dropped workflow resolve = %v, want ErrRunnerNotFound", err)
		}
		if _, err := store.ResolveRunnerURL(ctx, domain.DefaultNamespaceID, "app", testWorkflow, ""); err != nil {
			t.Fatalf("kept workflow should still resolve: %v", err)
		}
	})
}

// HasCapableRunner is the existence form of the resolve predicate (it gates cron
// firing), so it agrees with it on capability and on liveness.
func TestHasCapableRunner(t *testing.T) {
	withStoreClk(t, func(t *testing.T, store *sqlstore.Store, clk *fake.Clock) {
		ctx := context.Background()
		assert := func(workflow string, want bool) {
			t.Helper()
			got, err := store.HasCapableRunner(ctx, domain.DefaultNamespaceID, "app", workflow)
			if err != nil {
				t.Fatalf("has capable runner: %v", err)
			}
			if got != want {
				t.Fatalf("HasCapableRunner(%q) = %v, want %v", workflow, got, want)
			}
		}

		assert(testWorkflow, false)

		registerRunner(t, ctx, store, "r1", "http://r1/invoke", testWorkflow)
		assert(testWorkflow, true)
		assert("other.wf", false)

		// A runner that stopped heartbeating is not live, so its workflow is orphaned.
		clk.Advance(pastTTL)
		assert(testWorkflow, false)

		// It comes back: the schedule it gates resumes.
		registerRunner(t, ctx, store, "r1", "http://r1/invoke", testWorkflow)
		assert(testWorkflow, true)
	})
}

// Deleting a runner (the gateway does this on disconnect) takes its capability rows
// with it, so a dead conn:// runner cannot keep a workflow looking served.
func TestDeleteRunnerDropsCapability(t *testing.T) {
	withStoreClk(t, func(t *testing.T, store *sqlstore.Store, _ *fake.Clock) {
		ctx := context.Background()
		connURL := domain.RunnerConnScheme + "sock1"
		registerRunner(t, ctx, store, "agent", connURL, testWorkflow)

		got, err := store.HasCapableRunner(ctx, domain.DefaultNamespaceID, "app", testWorkflow)
		if err != nil || !got {
			t.Fatalf("HasCapableRunner before delete = (%v, %v), want true", got, err)
		}
		if err := store.DeleteRunner(ctx, connURL); err != nil {
			t.Fatalf("delete runner: %v", err)
		}
		got, err = store.HasCapableRunner(ctx, domain.DefaultNamespaceID, "app", testWorkflow)
		if err != nil || got {
			t.Fatalf("HasCapableRunner after delete = (%v, %v), want false", got, err)
		}
	})
}

// HasLiveRunner is the capability predicate without the workflow: a live, undrained
// runner of the app, whatever it registered.
func TestHasLiveRunner(t *testing.T) {
	withStoreClk(t, func(t *testing.T, store *sqlstore.Store, clk *fake.Clock) {
		ctx := context.Background()
		assert := func(app string, want bool) {
			t.Helper()
			got, err := store.HasLiveRunner(ctx, domain.DefaultNamespaceID, app)
			if err != nil {
				t.Fatalf("has live runner: %v", err)
			}
			if got != want {
				t.Fatalf("HasLiveRunner(%q) = %v, want %v", app, got, want)
			}
		}

		assert("app", false)

		registerRunner(t, ctx, store, "r1", "http://r1/invoke", "other.wf")
		assert("app", true)
		assert("another-app", false)
		if got, err := store.HasLiveRunner(ctx, "another-namespace", "app"); err != nil || got {
			t.Fatalf("HasLiveRunner in another namespace = (%v, %v), want false", got, err)
		}

		if err := store.DrainRunner(ctx, "http://r1/invoke", clk.Now()); err != nil {
			t.Fatalf("drain: %v", err)
		}
		assert("app", false)

		registerRunner(t, ctx, store, "r1", "http://r1/invoke", "other.wf")
		assert("app", true)
		clk.Advance(pastTTL)
		assert("app", false)
	})
}
