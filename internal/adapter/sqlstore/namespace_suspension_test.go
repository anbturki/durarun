package sqlstore_test

import (
	"context"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
)

func TestNamespaceSuspension(t *testing.T) {
	withStore(t, func(t *testing.T, store *sqlstore.Store) {
		ctx := context.Background()

		// The default namespace is bootstrapped by migration 0007 and starts active.
		suspended, err := store.NamespaceSuspended(ctx, domain.DefaultNamespaceID)
		if err != nil {
			t.Fatalf("NamespaceSuspended: %v", err)
		}
		if suspended {
			t.Fatal("default namespace should start active")
		}

		at := time.Date(2026, 6, 23, 10, 30, 0, 0, time.UTC)
		if _, _, err := store.SetNamespaceSuspended(ctx, domain.DefaultNamespaceID, &at); err != nil {
			t.Fatalf("suspend: %v", err)
		}

		suspended, err = store.NamespaceSuspended(ctx, domain.DefaultNamespaceID)
		if err != nil {
			t.Fatalf("NamespaceSuspended after suspend: %v", err)
		}
		if !suspended {
			t.Fatal("namespace should be suspended")
		}

		namespace := findNamespace(t, store, domain.DefaultNamespaceID)
		if !namespace.Suspended() {
			t.Fatal("namespace should report suspended")
		}
		if namespace.SuspendedAt == nil || !namespace.SuspendedAt.Equal(at) {
			t.Fatalf("SuspendedAt = %v, want %v", namespace.SuspendedAt, at)
		}

		// Resume.
		if _, _, err := store.SetNamespaceSuspended(ctx, domain.DefaultNamespaceID, nil); err != nil {
			t.Fatalf("resume: %v", err)
		}
		suspended, err = store.NamespaceSuspended(ctx, domain.DefaultNamespaceID)
		if err != nil {
			t.Fatalf("NamespaceSuspended after resume: %v", err)
		}
		if suspended {
			t.Fatal("namespace should be active after resume")
		}
	})
}

func TestNamespaceSuspendedUnknownNamespaceFailsOpen(t *testing.T) {
	withStore(t, func(t *testing.T, store *sqlstore.Store) {
		// A missing namespace row must read as not-suspended so a misconfigured deploy
		// never wedges ingestion.
		suspended, err := store.NamespaceSuspended(context.Background(), "no-such-namespace")
		if err != nil {
			t.Fatalf("NamespaceSuspended: %v", err)
		}
		if suspended {
			t.Fatal("unknown namespace should read as active (fail-open)")
		}
	})
}

func TestSetNamespaceSuspendedUnknownNamespaceNotFound(t *testing.T) {
	withStore(t, func(t *testing.T, store *sqlstore.Store) {
		now := time.Now().UTC()
		_, _, err := store.SetNamespaceSuspended(context.Background(), "no-such-namespace", &now)
		if err != domain.ErrNamespaceNotFound {
			t.Fatalf("SetNamespaceSuspended unknown namespace = %v, want ErrNamespaceNotFound", err)
		}
	})
}

func findNamespace(t *testing.T, store *sqlstore.Store, id string) domain.Namespace {
	t.Helper()
	namespaces, err := store.ListNamespaces(context.Background())
	if err != nil {
		t.Fatalf("ListNamespaces: %v", err)
	}
	for _, o := range namespaces {
		if o.ID == id {
			return o
		}
	}
	t.Fatalf("namespace %s not found", id)
	return domain.Namespace{}
}

func TestListNamespacesIncludesDefault(t *testing.T) {
	withStore(t, func(t *testing.T, store *sqlstore.Store) {
		namespaces, err := store.ListNamespaces(context.Background())
		if err != nil {
			t.Fatalf("ListNamespaces: %v", err)
		}
		var found bool
		for _, o := range namespaces {
			if o.ID == domain.DefaultNamespaceID {
				found = true
			}
		}
		if !found {
			t.Fatalf("ListNamespaces missing default namespace; got %d namespaces", len(namespaces))
		}
	})
}

func TestSetNamespaceSuspendedIsCompareAndSet(t *testing.T) {
	withStore(t, func(t *testing.T, store *sqlstore.Store) {
		ctx := context.Background()
		first := time.Date(2026, 6, 23, 10, 30, 0, 0, time.UTC)
		second := first.Add(time.Hour)

		ns, changed, err := store.SetNamespaceSuspended(ctx, domain.DefaultNamespaceID, &first)
		if err != nil || !changed {
			t.Fatalf("first suspend: changed=%v err=%v, want changed", changed, err)
		}
		if ns.SuspendedAt == nil || !ns.SuspendedAt.Equal(first) {
			t.Fatalf("first suspend SuspendedAt = %v, want %v", ns.SuspendedAt, first)
		}

		ns, changed, err = store.SetNamespaceSuspended(ctx, domain.DefaultNamespaceID, &second)
		if err != nil || changed {
			t.Fatalf("second suspend: changed=%v err=%v, want no change", changed, err)
		}
		if ns.SuspendedAt == nil || !ns.SuspendedAt.Equal(first) {
			t.Fatalf("second suspend moved SuspendedAt to %v, want it kept at %v", ns.SuspendedAt, first)
		}

		ns, changed, err = store.SetNamespaceSuspended(ctx, domain.DefaultNamespaceID, nil)
		if err != nil || !changed || ns.Suspended() {
			t.Fatalf("resume: changed=%v suspended=%v err=%v, want changed and active", changed, ns.Suspended(), err)
		}

		_, changed, err = store.SetNamespaceSuspended(ctx, domain.DefaultNamespaceID, nil)
		if err != nil || changed {
			t.Fatalf("second resume: changed=%v err=%v, want no change", changed, err)
		}
	})
}
