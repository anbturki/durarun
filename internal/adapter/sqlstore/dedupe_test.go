package sqlstore_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/anbturki/durarun/enginetest/fake"
)

func TestClaimDedupeFirstWinsThenDuplicate(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	now := time.Date(2026, 6, 14, 10, 0, 0, 0, time.UTC)
	exp := now.Add(24 * time.Hour)

	first, err := store.ClaimDedupe(ctx, "evt:shop", "k1", exp, now)
	if err != nil || !first {
		t.Fatalf("first claim = (%v, %v), want true", first, err)
	}
	dup, err := store.ClaimDedupe(ctx, "evt:shop", "k1", exp, now)
	if err != nil || dup {
		t.Fatalf("duplicate claim = (%v, %v), want false", dup, err)
	}
}

func TestClaimDedupeReclaimsAfterExpiry(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	now := time.Date(2026, 6, 14, 10, 0, 0, 0, time.UTC)

	if ok, err := store.ClaimDedupe(ctx, "evt:shop", "k1", now.Add(time.Hour), now); err != nil || !ok {
		t.Fatalf("first claim = (%v, %v), want true", ok, err)
	}
	later := now.Add(2 * time.Hour)
	ok, err := store.ClaimDedupe(ctx, "evt:shop", "k1", later.Add(time.Hour), later)
	if err != nil || !ok {
		t.Fatalf("post-expiry claim = (%v, %v), want true (reclaimed)", ok, err)
	}
}

func TestClaimDedupeScopesAreIndependent(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	now := time.Date(2026, 6, 14, 10, 0, 0, 0, time.UTC)
	exp := now.Add(24 * time.Hour)

	if ok, _ := store.ClaimDedupe(ctx, "evt:shopA", "k1", exp, now); !ok {
		t.Fatal("shopA first claim should win")
	}
	if ok, _ := store.ClaimDedupe(ctx, "evt:shopB", "k1", exp, now); !ok {
		t.Fatal("same key in a different scope must claim independently")
	}
}

func TestClaimDedupeConcurrentSingleWinner(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	now := time.Date(2026, 6, 14, 10, 0, 0, 0, time.UTC)
	exp := now.Add(24 * time.Hour)

	const racers = 16
	var wg sync.WaitGroup
	wins := make([]bool, racers)
	for i := 0; i < racers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			ok, err := store.ClaimDedupe(ctx, "evt:shop", "race", exp, now)
			if err != nil {
				t.Errorf("claim %d: %v", i, err)
			}
			wins[i] = ok
		}(i)
	}
	wg.Wait()
	won := 0
	for _, w := range wins {
		if w {
			won++
		}
	}
	if won != 1 {
		t.Fatalf("concurrent claims won = %d, want exactly 1", won)
	}
}

func TestDeleteExpiredDedupe(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	now := time.Date(2026, 6, 14, 10, 0, 0, 0, time.UTC)

	if _, err := store.ClaimDedupe(ctx, "evt:shop", "live", now.Add(2*time.Hour), now); err != nil {
		t.Fatalf("claim live: %v", err)
	}
	if _, err := store.ClaimDedupe(ctx, "evt:shop", "stale", now.Add(time.Minute), now); err != nil {
		t.Fatalf("claim stale: %v", err)
	}
	n, err := store.DeleteExpiredDedupe(ctx, now.Add(time.Hour))
	if err != nil {
		t.Fatalf("delete expired: %v", err)
	}
	if n != 1 {
		t.Fatalf("deleted = %d, want 1 (only the stale entry)", n)
	}
}

func TestPostgresClaimDedupe(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 6, 14, 10, 0, 0, 0, time.UTC)
	store := openPG(t, fake.NewClock(now))
	exp := now.Add(24 * time.Hour)

	if ok, err := store.ClaimDedupe(ctx, "evt:shop", "k1", exp, now); err != nil || !ok {
		t.Fatalf("first claim = (%v, %v), want true", ok, err)
	}
	if ok, err := store.ClaimDedupe(ctx, "evt:shop", "k1", exp, now); err != nil || ok {
		t.Fatalf("duplicate claim = (%v, %v), want false", ok, err)
	}
	later := now.Add(48 * time.Hour)
	if ok, err := store.ClaimDedupe(ctx, "evt:shop", "k1", later.Add(time.Hour), later); err != nil || !ok {
		t.Fatalf("post-expiry claim = (%v, %v), want true", ok, err)
	}
}

// A claim is taken before the work it protects, so a caller that fails must be able to
// give it back: without this the retry of an identical request is told it was already
// handled, and the work is never done at all.
func TestPostgresReleaseDedupeFreesTheKeyForARetry(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 6, 14, 10, 0, 0, 0, time.UTC)
	store := openPG(t, fake.NewClock(now))
	exp := now.Add(24 * time.Hour)

	if ok, err := store.ClaimDedupe(ctx, "evt:shop", "k1", exp, now); err != nil || !ok {
		t.Fatalf("first claim = (%v, %v), want true", ok, err)
	}
	if ok, _ := store.ClaimDedupe(ctx, "evt:shop", "k1", exp, now); ok {
		t.Fatal("the claim must be held before it is released")
	}
	if err := store.ReleaseDedupe(ctx, "evt:shop", "k1"); err != nil {
		t.Fatalf("release: %v", err)
	}
	if ok, err := store.ClaimDedupe(ctx, "evt:shop", "k1", exp, now); err != nil || !ok {
		t.Fatalf("claim after release = (%v, %v), want true", ok, err)
	}
}

func TestPostgresReleaseDedupeFreesOnlyItsOwnScope(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 6, 14, 10, 0, 0, 0, time.UTC)
	store := openPG(t, fake.NewClock(now))
	exp := now.Add(24 * time.Hour)

	for _, scope := range []string{"evt:shopA", "evt:shopB"} {
		if ok, err := store.ClaimDedupe(ctx, scope, "k1", exp, now); err != nil || !ok {
			t.Fatalf("%s claim = (%v, %v), want true", scope, ok, err)
		}
	}
	if err := store.ReleaseDedupe(ctx, "evt:shopA", "k1"); err != nil {
		t.Fatalf("release: %v", err)
	}
	if ok, _ := store.ClaimDedupe(ctx, "evt:shopB", "k1", exp, now); ok {
		t.Fatal("releasing one scope must leave the same key held in every other scope")
	}
	if ok, err := store.ClaimDedupe(ctx, "evt:shopA", "k1", exp, now); err != nil || !ok {
		t.Fatalf("released scope reclaim = (%v, %v), want true", ok, err)
	}
}
