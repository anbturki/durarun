package sqlstore_test

import (
	"context"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
)

func TestUpsertAppKeepsTheOriginalCreatedAt(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 6, 14, 10, 0, 0, 0, time.UTC)
	clk := fake.NewClock(t0)
	store := openPG(t, clk)

	if err := store.UpsertApp(ctx, domain.App{NamespaceID: domain.DefaultNamespaceID, Name: "orders"}); err != nil {
		t.Fatalf("first upsert: %v", err)
	}
	clk.Advance(time.Hour)
	if err := store.UpsertApp(ctx, domain.App{NamespaceID: domain.DefaultNamespaceID, Name: "orders"}); err != nil {
		t.Fatalf("second upsert: %v", err)
	}

	apps, err := store.ListApps(ctx, domain.DefaultNamespaceID)
	if err != nil {
		t.Fatalf("list apps: %v", err)
	}
	if len(apps) != 1 {
		t.Fatalf("got %d apps, want 1 (the second register is an update, not a row)", len(apps))
	}
	// Every runner registration upserts its app, so created_at is written on the first
	// register and re-written on none: it is how long the app has existed, and letting
	// the conflict path touch it would reset that on every process start.
	if !apps[0].CreatedAt.Equal(t0) {
		t.Fatalf("created_at = %s, want the first register at %s", apps[0].CreatedAt, t0)
	}
	if !apps[0].UpdatedAt.Equal(t0.Add(time.Hour)) {
		t.Fatalf("updated_at = %s, want the latest register at %s", apps[0].UpdatedAt, t0.Add(time.Hour))
	}
}

func TestListAppsOrdersByNameWithinItsNamespace(t *testing.T) {
	ctx := context.Background()
	store := openPG(t, fake.NewClock(time.Date(2026, 6, 14, 10, 0, 0, 0, time.UTC)))

	for _, name := range []string{"zulu", "alpha", "mike"} {
		if err := store.UpsertApp(ctx, domain.App{NamespaceID: domain.DefaultNamespaceID, Name: name}); err != nil {
			t.Fatalf("upsert %s: %v", name, err)
		}
	}
	apps, err := store.ListApps(ctx, domain.DefaultNamespaceID)
	if err != nil {
		t.Fatalf("list apps: %v", err)
	}
	want := []string{"alpha", "mike", "zulu"}
	if len(apps) != len(want) {
		t.Fatalf("got %d apps, want %d", len(apps), len(want))
	}
	for i := range want {
		if apps[i].Name != want[i] {
			t.Fatalf("apps = %+v, want them alphabetical: %v", apps, want)
		}
	}
}

// A runner registers with whatever namespace its key resolved to. The foreign key is
// what stops a namespace that does not exist from being brought into being by a
// registration, so an unknown namespace fails loudly instead of creating tenant rows.
func TestUpsertAppRefusesAnUnknownNamespace(t *testing.T) {
	ctx := context.Background()
	store := openPG(t, fake.NewClock(time.Date(2026, 6, 14, 10, 0, 0, 0, time.UTC)))

	if err := store.UpsertApp(ctx, domain.App{NamespaceID: "no-such-namespace", Name: "orders"}); err == nil {
		t.Fatal("upserting an app into an unknown namespace succeeded")
	}
}
