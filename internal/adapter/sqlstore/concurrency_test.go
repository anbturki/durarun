package sqlstore_test

import (
	"context"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
)

func concStore(t *testing.T) *sqlstore.Store {
	t.Helper()
	s := openPG(t, fake.NewClock(time.Now()))
	return s
}

func concRun(t *testing.T, s *sqlstore.Store, id, key string, limit int) {
	t.Helper()
	if _, err := s.CreateRun(context.Background(), domain.CreateRunInput{
		NamespaceID: domain.DefaultNamespaceID,
		ID:          id, WorkflowName: "wf", App: "app", ConcurrencyKey: key, ConcurrencyLimit: limit,
	}); err != nil {
		t.Fatalf("create %s: %v", id, err)
	}
}

func TestClaimRespectsConcurrencyLimit(t *testing.T) {
	ctx := context.Background()
	s := concStore(t)
	concRun(t, s, "r1", "k", 1)
	concRun(t, s, "r2", "k", 1)

	c1, err := s.ClaimRun(ctx, "r1", "e1", 60_000)
	if err != nil || !c1.Claimed {
		t.Fatalf("claim r1 = %+v err=%v, want claimed", c1, err)
	}
	c2, err := s.ClaimRun(ctx, "r2", "e2", 60_000)
	if err != nil {
		t.Fatalf("claim r2: %v", err)
	}
	if c2.Claimed || !c2.Requeue {
		t.Fatalf("claim r2 = %+v, want a requeue (limit 1, one slot held)", c2)
	}

	// Freeing the slot lets the capped run in.
	if err := s.ReleaseRun(ctx, "r1", "e1"); err != nil {
		t.Fatalf("release r1: %v", err)
	}
	c2b, err := s.ClaimRun(ctx, "r2", "e2", 60_000)
	if err != nil || !c2b.Claimed {
		t.Fatalf("claim r2 after release = %+v err=%v, want claimed", c2b, err)
	}
}

// A refused claim must always tell the scheduler to re-enqueue while the run is still
// this engine's to take. The trap: the claim and its follow-up check are separate
// reads, so the slot the claim lost can be free again by the time the follow-up runs.
// Answering "not capped" there strands the run - the scheduler drops it, and a queued
// run holding no lease is not swept by the stuck-run reaper, so it never runs again.
func TestRefusedClaimRequeuesWhenTheSlotFreesMidClaim(t *testing.T) {
	ctx := context.Background()
	s := concStore(t)
	concRun(t, s, "r1", "k", 1)
	concRun(t, s, "r2", "k", 1)

	if c, err := s.ClaimRun(ctx, "r1", "e1", 60_000); err != nil || !c.Claimed {
		t.Fatalf("claim r1 = %+v err=%v", c, err)
	}

	// r2 loses the slot and r1 releases it, over and over: every refusal must still ask
	// for a requeue, whichever side of r1's release the follow-up check lands on.
	for i := 0; i < 200; i++ {
		done := make(chan struct{})
		go func() {
			defer close(done)
			_ = s.ReleaseRun(ctx, "r1", "e1")
		}()
		c2, err := s.ClaimRun(ctx, "r2", "e2", 60_000)
		<-done
		if err != nil {
			t.Fatalf("claim r2: %v", err)
		}
		if !c2.Claimed && !c2.Requeue {
			t.Fatalf("claim r2 = %+v: refused with no requeue, the run is stranded in queued", c2)
		}
		if c2.Claimed {
			if err := s.ReleaseRun(ctx, "r2", "e2"); err != nil {
				t.Fatalf("release r2: %v", err)
			}
		}
		if c, err := s.ClaimRun(ctx, "r1", "e1", 60_000); err != nil || !c.Claimed {
			t.Fatalf("re-claim r1 = %+v err=%v", c, err)
		}
	}
}

// A run a peer holds under a live lease is that peer's to drive: no requeue, or both
// engines would spin on it.
func TestRefusedClaimDoesNotRequeueAPeersLiveLease(t *testing.T) {
	ctx := context.Background()
	s := concStore(t)
	concRun(t, s, "r1", "", 0)

	if c, err := s.ClaimRun(ctx, "r1", "peer", 60_000); err != nil || !c.Claimed {
		t.Fatalf("peer claim = %+v err=%v", c, err)
	}
	c, err := s.ClaimRun(ctx, "r1", "e1", 60_000)
	if err != nil {
		t.Fatalf("claim r1: %v", err)
	}
	if c.Claimed || c.Requeue {
		t.Fatalf("claim r1 = %+v, want refused with no requeue (a peer holds a live lease)", c)
	}
}

// A run holding its own lease must not count against its own admission, or a
// re-claim (e.g. lease renewal, or a duplicate enqueue at limit 1) self-blocks.
func TestReclaimNotBlockedBySelf(t *testing.T) {
	ctx := context.Background()
	s := concStore(t)
	concRun(t, s, "r1", "k", 1)

	if c, err := s.ClaimRun(ctx, "r1", "e1", 60_000); err != nil || !c.Claimed {
		t.Fatalf("first claim = %+v err=%v", c, err)
	}
	c, err := s.ClaimRun(ctx, "r1", "e1", 60_000)
	if err != nil || !c.Claimed {
		t.Fatalf("re-claim by holder = %+v err=%v, want claimed (self not counted)", c, err)
	}
}

func TestConcurrencyIsolatedByKey(t *testing.T) {
	ctx := context.Background()
	s := concStore(t)
	concRun(t, s, "a", "tenant-a", 1)
	concRun(t, s, "b", "tenant-b", 1)

	if c, err := s.ClaimRun(ctx, "a", "e1", 60_000); err != nil || !c.Claimed {
		t.Fatalf("claim a = %+v err=%v", c, err)
	}
	// Different key -> independent limit, claims through.
	if c, err := s.ClaimRun(ctx, "b", "e1", 60_000); err != nil || !c.Claimed {
		t.Fatalf("claim b (other key) = %+v err=%v, want claimed", c, err)
	}
}

func TestZeroLimitIsUnlimited(t *testing.T) {
	ctx := context.Background()
	s := concStore(t)
	for _, id := range []string{"r1", "r2", "r3"} {
		concRun(t, s, id, "", 0)
		if c, err := s.ClaimRun(ctx, id, "e1", 60_000); err != nil || !c.Claimed {
			t.Fatalf("claim %s = %+v err=%v, want claimed (limit 0 = unlimited)", id, c, err)
		}
	}
}
