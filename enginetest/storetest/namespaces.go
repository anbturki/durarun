package storetest

import (
	"slices"
	"testing"

	"github.com/anbturki/durarun/domain"
)

func runNamespaceCases(t *testing.T, newStore NewStore) {
	t.Run("apps are upserted per namespace", func(t *testing.T) {
		h := open(t, newStore)
		created := h.now()
		for _, name := range []string{"web", "api"} {
			expectNoErr(t, "upsert "+name, h.store.UpsertApp(h.ctx, domain.App{NamespaceID: nsA, Name: name}))
		}
		expectNoErr(t, "upsert in b", h.store.UpsertApp(h.ctx, domain.App{NamespaceID: nsB, Name: "web"}))
		h.advance(tick)
		expectNoErr(t, "re-upsert", h.store.UpsertApp(h.ctx, domain.App{NamespaceID: nsA, Name: "web"}))

		apps, err := h.store.ListApps(h.ctx, nsA)
		expectNoErr(t, "list apps", err)
		if len(apps) != 2 || apps[0].Name != "api" || apps[1].Name != "web" {
			t.Fatalf("apps = %+v", apps)
		}
		web := apps[1]
		if !web.CreatedAt.Equal(created) || !web.UpdatedAt.Equal(h.now()) || web.NamespaceID != nsA {
			t.Fatalf("re-upserted app = %+v", web)
		}
		expectErr(t, "empty namespace", h.store.UpsertApp(h.ctx, domain.App{Name: "x"}), domain.ErrNamespaceRequired)
		if err := h.store.UpsertApp(h.ctx, domain.App{NamespaceID: "ghost", Name: "x"}); err == nil {
			t.Fatal("an app was recorded in a namespace that does not exist")
		}
	})

	t.Run("namespaces list in id order", func(t *testing.T) {
		h := open(t, newStore)
		list, err := h.store.ListNamespaces(h.ctx)
		expectNoErr(t, "list namespaces", err)
		ids := make([]string, len(list))
		for i, ns := range list {
			ids[i] = ns.ID
		}
		if !slices.Equal(ids, []string{domain.DefaultNamespaceID, nsA, nsB}) {
			t.Fatalf("namespaces = %v", ids)
		}
		a := list[1]
		if a.Slug != nsA || a.SuspendedAt != nil || a.ConcurrencyLimit != 0 || !a.CreatedAt.Equal(epoch) {
			t.Fatalf("namespace = %+v", a)
		}
	})

	t.Run("suspension is compare and set", func(t *testing.T) {
		h := open(t, newStore)
		if s, err := h.store.NamespaceSuspended(h.ctx, nsA); err != nil || s {
			t.Fatalf("suspended = %v, %v", s, err)
		}
		at := h.advance(tick)
		ns, changed, err := h.store.SetNamespaceSuspended(h.ctx, nsA, &at)
		if err != nil || !changed || ns.ID != nsA || !ns.UpdatedAt.Equal(at) {
			t.Fatalf("suspend = %+v, %v, %v", ns, changed, err)
		}
		expectTime(t, "suspended at", ns.SuspendedAt, at)
		if s, _ := h.store.NamespaceSuspended(h.ctx, nsA); !s {
			t.Fatal("namespace is not suspended")
		}
		later := h.advance(tick)
		ns, changed, err = h.store.SetNamespaceSuspended(h.ctx, nsA, &later)
		if err != nil || changed {
			t.Fatalf("second suspend changed = %v, %v", changed, err)
		}
		expectTime(t, "suspended at kept", ns.SuspendedAt, at)
		ns, changed, err = h.store.SetNamespaceSuspended(h.ctx, nsA, nil)
		if err != nil || !changed || ns.SuspendedAt != nil {
			t.Fatalf("resume = %+v, %v, %v", ns, changed, err)
		}
		if s, _ := h.store.NamespaceSuspended(h.ctx, nsB); s {
			t.Fatal("suspension leaked into another namespace")
		}
		if s, err := h.store.NamespaceSuspended(h.ctx, "ghost"); err != nil || s {
			t.Fatalf("missing namespace suspended = %v, %v; want fail-open", s, err)
		}
		_, _, err = h.store.SetNamespaceSuspended(h.ctx, "ghost", &at)
		expectErr(t, "suspend missing", err, domain.ErrNamespaceNotFound)
	})

	t.Run("concurrency limits are set per namespace", func(t *testing.T) {
		h := open(t, newStore)
		h.advance(tick)
		expectNoErr(t, "set limit", h.store.SetNamespaceConcurrencyLimit(h.ctx, nsA, 5))
		list, err := h.store.ListNamespaces(h.ctx)
		expectNoErr(t, "list", err)
		if list[1].ConcurrencyLimit != 5 || !list[1].UpdatedAt.Equal(h.now()) || list[2].ConcurrencyLimit != 0 {
			t.Fatalf("namespaces = %+v", list)
		}
		expectErr(t, "negative", h.store.SetNamespaceConcurrencyLimit(h.ctx, nsA, -1), domain.ErrInvalidConcurrencyLimit)
		expectErr(t, "missing", h.store.SetNamespaceConcurrencyLimit(h.ctx, "ghost", 1), domain.ErrNamespaceNotFound)
		got, err := h.store.NamespaceConcurrency(h.ctx, "ghost")
		if err != nil || got != (domain.NamespaceConcurrency{}) {
			t.Fatalf("missing namespace concurrency = %+v, %v", got, err)
		}
	})
}
