package porttest

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
)

// LimiterBackend opens one engine's limiter on a shared backend, reading time from clk.
// Every call is another engine on the same backend.
type LimiterBackend func(t *testing.T, clk domain.Clock) domain.LimiterAdapter

// NewLimiterBackend returns a fresh, empty backend for one test case.
type NewLimiterBackend func(t *testing.T) LimiterBackend

// RunLimiterContract runs every limiter case against the adapter newBackend opens.
func RunLimiterContract(t *testing.T, newBackend NewLimiterBackend) {
	ctx := context.Background()
	open := func(t *testing.T) (domain.LimiterAdapter, *fake.Clock) {
		clk := fake.NewClock(time.Unix(0, 0))
		return newBackend(t)(t, clk), clk
	}

	t.Run("declares capabilities from the closed set", func(t *testing.T) {
		l, _ := open(t)
		for _, c := range l.Capabilities() {
			if !slices.Contains(domain.LimiterCapabilities, c) {
				t.Fatalf("capability %q is not in domain.LimiterCapabilities", c)
			}
		}
	})

	t.Run("is healthy against a live backend", func(t *testing.T) {
		l, _ := open(t)
		if err := l.Health(ctx); err != nil {
			t.Fatalf("health = %v, want nil", err)
		}
	})

	t.Run("allow admits a burst of limit then drops", func(t *testing.T) {
		l, _ := open(t)
		for i := range 3 {
			expectAllow(t, l, "k", 3, time.Minute, true, i)
		}
		expectAllow(t, l, "k", 3, time.Minute, false, 3)
	})

	t.Run("allow keeps keys apart", func(t *testing.T) {
		l, _ := open(t)
		expectAllow(t, l, "a", 1, time.Minute, true, 0)
		expectAllow(t, l, "b", 1, time.Minute, true, 0)
		expectAllow(t, l, "a", 1, time.Minute, false, 1)
	})

	t.Run("allow still drops just inside the window", func(t *testing.T) {
		l, clk := open(t)
		expectAllow(t, l, "k", 1, time.Minute, true, 0)
		clk.Advance(time.Millisecond)
		expectAllow(t, l, "k", 1, time.Minute, false, 1)
	})

	t.Run("allow admits again once the window passes", func(t *testing.T) {
		l, clk := open(t)
		expectAllow(t, l, "k", 1, time.Minute, true, 0)
		expectAllow(t, l, "k", 1, time.Minute, false, 1)
		clk.Advance(time.Minute)
		expectAllow(t, l, "k", 1, time.Minute, true, 2)
	})

	t.Run("a refused allow consumes no slot", func(t *testing.T) {
		l, clk := open(t)
		expectAllow(t, l, "k", 2, time.Minute, true, 0)
		expectAllow(t, l, "k", 2, time.Minute, true, 1)
		expectAllow(t, l, "k", 2, time.Minute, false, 2)
		clk.Advance(30 * time.Second)
		expectAllow(t, l, "k", 2, time.Minute, true, 3)
	})

	t.Run("reserve spaces starts one emission apart", func(t *testing.T) {
		l, _ := open(t)
		emission := time.Minute / 4
		for i := range 5 {
			expectReserve(t, l, "k", 4, 1, time.Duration(i)*emission)
		}
	})

	t.Run("reserve weights by cost and a zero cost peeks", func(t *testing.T) {
		l, _ := open(t)
		emission := time.Minute / 1000
		expectReserve(t, l, "k", 1000, 0, 0)
		expectReserve(t, l, "k", 1000, 600, 0)
		expectReserve(t, l, "k", 1000, 0, 600*emission)
		expectReserve(t, l, "k", 1000, 0, 600*emission)
	})

	t.Run("reserve treats a negative cost as a peek", func(t *testing.T) {
		l, _ := open(t)
		expectReserve(t, l, "k", 4, 1, 0)
		expectReserve(t, l, "k", 4, -3, time.Minute/4)
		expectReserve(t, l, "k", 4, 0, time.Minute/4)
	})

	t.Run("a non-positive limit never limits", func(t *testing.T) {
		l, _ := open(t)
		for i := range 3 {
			expectAllow(t, l, "k", 0, time.Minute, true, i)
			expectReserve(t, l, "k", 0, 1, 0)
		}
	})

	t.Run("close succeeds and is idempotent", func(t *testing.T) {
		l, _ := open(t)
		for i := range 2 {
			if err := l.Close(); err != nil {
				t.Fatalf("close #%d = %v", i, err)
			}
		}
	})

	t.Run("engines on one backend draw from one budget", func(t *testing.T) {
		openEngine := newBackend(t)
		clk := fake.NewClock(time.Unix(0, 0))
		first := openEngine(t, clk)
		if !domain.Supports(first, domain.LimiterCapabilityCrossEngine) {
			t.Skip("adapter does not declare cross-engine")
		}
		second := openEngine(t, clk)
		expectAllow(t, first, "k", 1, time.Minute, true, 0)
		expectAllow(t, second, "k", 1, time.Minute, false, 1)
		expectReserve(t, first, "r", 2, 1, 0)
		expectReserve(t, second, "r", 2, 1, 30*time.Second)
	})
}

func expectAllow(t *testing.T, l domain.Limiter, key string, limit int, per time.Duration, want bool, call int) {
	t.Helper()
	got, err := l.Allow(context.Background(), key, limit, per)
	if err != nil {
		t.Fatalf("allow #%d on %q: %v", call, key, err)
	}
	if got != want {
		t.Fatalf("allow #%d on %q = %v, want %v", call, key, got, want)
	}
}

func expectReserve(t *testing.T, l domain.Limiter, key string, limit, cost int, want time.Duration) {
	t.Helper()
	got, err := l.Reserve(context.Background(), key, limit, cost, time.Minute)
	if err != nil {
		t.Fatalf("reserve cost %d on %q: %v", cost, key, err)
	}
	if got != want {
		t.Fatalf("reserve cost %d on %q = %v, want %v", cost, key, got, want)
	}
}
