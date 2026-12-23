package sqlstore_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
)

func nsConcStore(t *testing.T) (*sqlstore.Store, string) {
	t.Helper()
	return openPGShared(t, fake.NewClock(time.Now()))
}

// seedNamespaceRow inserts a namespace row directly, the way an external provisioner
// (an embedder) does - the engine has no namespace-create endpoint.
func seedNamespaceRow(t *testing.T, dsn, id string) {
	t.Helper()
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatalf("open raw db: %v", err)
	}
	defer func() { _ = db.Close() }()
	if _, err := db.Exec(
		`INSERT INTO namespace (id, slug, created_at, updated_at) VALUES ($1, $2, $3, $4)
		 ON CONFLICT (id) DO NOTHING`,
		id, id, "2030-01-01T00:00:00Z", "2030-01-01T00:00:00Z",
	); err != nil {
		t.Fatalf("seed namespace %s: %v", id, err)
	}
}

func nsRun(t *testing.T, s *sqlstore.Store, id, ns, key string, limit int) {
	t.Helper()
	if _, err := s.CreateRun(context.Background(), domain.CreateRunInput{
		ID: id, WorkflowName: "wf", App: "app", NamespaceID: ns,
		ConcurrencyKey: key, ConcurrencyLimit: limit,
	}); err != nil {
		t.Fatalf("create %s: %v", id, err)
	}
}

// The distinguishing property of the namespace cap: it counts live leases across the
// whole namespace, even runs in different (workflow, key) scopes that the per-workflow
// cap treats as independent.
func TestNamespaceCapHoldsAcrossWorkflows(t *testing.T) {
	ctx := context.Background()
	s, _ := nsConcStore(t)
	if err := s.SetNamespaceConcurrencyLimit(ctx, domain.DefaultNamespaceID, 1); err != nil {
		t.Fatalf("set namespace limit: %v", err)
	}
	nsRun(t, s, "r1", domain.DefaultNamespaceID, "key-a", 0)
	nsRun(t, s, "r2", domain.DefaultNamespaceID, "key-b", 0)

	if c, err := s.ClaimRun(ctx, "r1", "e1", 60_000); err != nil || !c.Claimed {
		t.Fatalf("claim r1 = %+v err=%v, want claimed", c, err)
	}
	c2, err := s.ClaimRun(ctx, "r2", "e2", 60_000)
	if err != nil {
		t.Fatalf("claim r2: %v", err)
	}
	if c2.Claimed || !c2.Requeue {
		t.Fatalf("claim r2 = %+v, want a requeue: capped by namespace limit 1 (different key, still counts)", c2)
	}

	if err := s.ReleaseRun(ctx, "r1", "e1"); err != nil {
		t.Fatalf("release r1: %v", err)
	}
	if c, err := s.ClaimRun(ctx, "r2", "e2", 60_000); err != nil || !c.Claimed {
		t.Fatalf("claim r2 after release = %+v err=%v, want claimed", c, err)
	}
}

func TestNamespaceCapZeroIsUnlimited(t *testing.T) {
	ctx := context.Background()
	s, _ := nsConcStore(t)
	// The default namespace starts at concurrency_limit 0 (unlimited).
	for i, id := range []string{"r1", "r2", "r3"} {
		nsRun(t, s, id, domain.DefaultNamespaceID, fmt.Sprintf("key-%d", i), 0)
		if c, err := s.ClaimRun(ctx, id, "e1", 60_000); err != nil || !c.Claimed {
			t.Fatalf("claim %s = %+v err=%v, want claimed (namespace limit 0 = unlimited)", id, c, err)
		}
	}
}

// The namespace ceiling and the per-workflow cap are independent gates: a claim must
// clear both. Whichever is tighter for the target run blocks it.
func TestNamespaceCapComposesWithWorkflowCap(t *testing.T) {
	ctx := context.Background()

	t.Run("workflow cap tighter", func(t *testing.T) {
		s, _ := nsConcStore(t)
		if err := s.SetNamespaceConcurrencyLimit(ctx, domain.DefaultNamespaceID, 5); err != nil {
			t.Fatalf("set namespace limit: %v", err)
		}
		nsRun(t, s, "r1", domain.DefaultNamespaceID, "same", 1)
		nsRun(t, s, "r2", domain.DefaultNamespaceID, "same", 1)
		if c, err := s.ClaimRun(ctx, "r1", "e1", 60_000); err != nil || !c.Claimed {
			t.Fatalf("claim r1 = %+v err=%v", c, err)
		}
		c2, err := s.ClaimRun(ctx, "r2", "e2", 60_000)
		if err != nil || c2.Claimed || !c2.Requeue {
			t.Fatalf("claim r2 = %+v err=%v, want a requeue: capped by workflow limit 1", c2, err)
		}
	})

	t.Run("namespace cap tighter", func(t *testing.T) {
		s, _ := nsConcStore(t)
		if err := s.SetNamespaceConcurrencyLimit(ctx, domain.DefaultNamespaceID, 1); err != nil {
			t.Fatalf("set namespace limit: %v", err)
		}
		nsRun(t, s, "r1", domain.DefaultNamespaceID, "key-a", 5)
		nsRun(t, s, "r2", domain.DefaultNamespaceID, "key-b", 5)
		if c, err := s.ClaimRun(ctx, "r1", "e1", 60_000); err != nil || !c.Claimed {
			t.Fatalf("claim r1 = %+v err=%v", c, err)
		}
		c2, err := s.ClaimRun(ctx, "r2", "e2", 60_000)
		if err != nil || c2.Claimed || !c2.Requeue {
			t.Fatalf("claim r2 = %+v err=%v, want a requeue: capped by namespace limit 1", c2, err)
		}
	})
}

func TestNamespaceCapIsolatedByNamespace(t *testing.T) {
	ctx := context.Background()
	s, dsn := nsConcStore(t)
	seedNamespaceRow(t, dsn, "other")
	if err := s.SetNamespaceConcurrencyLimit(ctx, domain.DefaultNamespaceID, 1); err != nil {
		t.Fatalf("set default limit: %v", err)
	}
	if err := s.SetNamespaceConcurrencyLimit(ctx, "other", 1); err != nil {
		t.Fatalf("set other limit: %v", err)
	}
	nsRun(t, s, "d1", domain.DefaultNamespaceID, "k", 0)
	nsRun(t, s, "o1", "other", "k", 0)

	if c, err := s.ClaimRun(ctx, "d1", "e1", 60_000); err != nil || !c.Claimed {
		t.Fatalf("claim d1 = %+v err=%v, want claimed", c, err)
	}
	// The default namespace is now full, but "other" has its own independent slot.
	if c, err := s.ClaimRun(ctx, "o1", "e1", 60_000); err != nil || !c.Claimed {
		t.Fatalf("claim o1 = %+v err=%v, want claimed (other namespace, own slot)", c, err)
	}
}

func TestSetNamespaceConcurrencyLimitErrors(t *testing.T) {
	ctx := context.Background()
	s, _ := nsConcStore(t)

	if err := s.SetNamespaceConcurrencyLimit(ctx, "no-such-namespace", 5); !errors.Is(err, domain.ErrNamespaceNotFound) {
		t.Fatalf("unknown namespace = %v, want ErrNamespaceNotFound", err)
	}
	if err := s.SetNamespaceConcurrencyLimit(ctx, domain.DefaultNamespaceID, -1); !errors.Is(err, domain.ErrInvalidConcurrencyLimit) {
		t.Fatalf("negative limit = %v, want ErrInvalidConcurrencyLimit", err)
	}
}

func TestNamespaceConcurrencyReaderReportsLimitAndDraw(t *testing.T) {
	ctx := context.Background()
	s, _ := nsConcStore(t)
	if err := s.SetNamespaceConcurrencyLimit(ctx, domain.DefaultNamespaceID, 10); err != nil {
		t.Fatalf("set namespace limit: %v", err)
	}
	nsRun(t, s, "r1", domain.DefaultNamespaceID, "k1", 0)
	nsRun(t, s, "r2", domain.DefaultNamespaceID, "k2", 0)
	if c, err := s.ClaimRun(ctx, "r1", "e1", 60_000); err != nil || !c.Claimed {
		t.Fatalf("claim r1 = %+v err=%v", c, err)
	}

	got, err := s.NamespaceConcurrency(ctx, domain.DefaultNamespaceID)
	if err != nil {
		t.Fatalf("read concurrency: %v", err)
	}
	if got.Limit != 10 || got.InUse != 1 {
		t.Fatalf("NamespaceConcurrency = %+v, want {Limit:10 InUse:1}", got)
	}

	if err := s.ReleaseRun(ctx, "r1", "e1"); err != nil {
		t.Fatalf("release r1: %v", err)
	}
	got, err = s.NamespaceConcurrency(ctx, domain.DefaultNamespaceID)
	if err != nil {
		t.Fatalf("read concurrency after release: %v", err)
	}
	if got.InUse != 0 {
		t.Fatalf("InUse after release = %d, want 0 (freed lease)", got.InUse)
	}
}

func TestNamespaceConcurrencyLimitRoundTrips(t *testing.T) {
	ctx := context.Background()
	s, _ := nsConcStore(t)
	if err := s.SetNamespaceConcurrencyLimit(ctx, domain.DefaultNamespaceID, 42); err != nil {
		t.Fatalf("set namespace limit: %v", err)
	}
	namespaces, err := s.ListNamespaces(ctx)
	if err != nil {
		t.Fatalf("list namespaces: %v", err)
	}
	got := -1
	for _, ns := range namespaces {
		if ns.ID == domain.DefaultNamespaceID {
			got = ns.ConcurrencyLimit
		}
	}
	if got != 42 {
		t.Fatalf("default namespace ConcurrencyLimit = %d, want 42", got)
	}
}
