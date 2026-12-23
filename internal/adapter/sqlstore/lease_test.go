package sqlstore_test

import (
	"context"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
)

func leaseStore(t *testing.T) (*sqlstore.Store, *fake.Clock) {
	t.Helper()
	clk := fake.NewClock(time.Now())
	s := openPG(t, clk)
	if _, err := s.CreateRun(context.Background(), domain.CreateRunInput{NamespaceID: domain.DefaultNamespaceID, ID: "r1", WorkflowName: "wf", App: "app"}); err != nil {
		t.Fatalf("create run: %v", err)
	}
	return s, clk
}

func TestListStuckRuns(t *testing.T) {
	ctx := context.Background()
	clk := fake.NewClock(time.Now())
	s := openPG(t, clk)

	mk := func(id string) {
		if _, err := s.CreateRun(ctx, domain.CreateRunInput{NamespaceID: domain.DefaultNamespaceID, ID: id, WorkflowName: "wf", App: "app"}); err != nil {
			t.Fatalf("create %s: %v", id, err)
		}
	}
	for _, id := range []string{"expired", "live", "run-nolease", "sleep", "queued", "paused", "done"} {
		mk(id)
	}
	setStatus := func(id string, st domain.RunStatus) {
		if err := s.UpdateRunStatus(ctx, id, st); err != nil {
			t.Fatalf("status %s: %v", id, err)
		}
	}
	claim := func(id string, leaseMs int64) {
		if c, err := s.ClaimRun(ctx, id, "e1", leaseMs); err != nil || !c.Claimed {
			t.Fatalf("claim %s = %+v err=%v", id, c, err)
		}
	}

	// Leased-then-abandoned runs: claim a short lease, then let it lapse.
	claim("expired", 1_000)
	setStatus("expired", domain.RunRunning)
	claim("paused", 1_000)
	setStatus("paused", domain.RunPaused)
	claim("done", 1_000)
	setStatus("done", domain.RunSucceeded)
	clk.Advance(2 * time.Second) // the three leases above are now expired

	// A live holder that renewed its lease past the cutoff.
	claim("live", 60_000)
	setStatus("live", domain.RunRunning)
	// A running run left with no lease (a released-but-not-re-enqueued orphan).
	setStatus("run-nolease", domain.RunRunning)
	// A sleeping run (waiting, no lease) must not be swept out of its sleep.
	setStatus("sleep", domain.RunWaiting)
	// "queued" stays queued with a null lease (a fresh run already in the queue).

	got, err := s.ListStuckRuns(ctx, clk.Now(), 100)
	if err != nil {
		t.Fatalf("list stuck runs: %v", err)
	}
	stuck := map[string]bool{}
	for _, run := range got {
		stuck[run.ID] = true
	}
	want := map[string]bool{"expired": true, "run-nolease": true}
	if len(stuck) != len(want) {
		t.Fatalf("stuck = %v, want %v", got, want)
	}
	for id := range want {
		if !stuck[id] {
			t.Fatalf("stuck = %v, missing %s", got, id)
		}
	}
	for _, id := range []string{"live", "sleep", "queued", "paused", "done"} {
		if stuck[id] {
			t.Fatalf("stuck = %v, must not include %s", got, id)
		}
	}
}

func TestRenewRunHoldsLeasePastOriginalExpiry(t *testing.T) {
	ctx := context.Background()
	s, clk := leaseStore(t)
	if c, err := s.ClaimRun(ctx, "r1", "e1", 10_000); err != nil || !c.Claimed {
		t.Fatalf("claim = %+v err=%v", c, err)
	}

	clk.Advance(8 * time.Second)
	if ok, err := s.RenewRun(ctx, "r1", "e1", 10_000); err != nil || !ok {
		t.Fatalf("renew by holder = (%v, %v), want true", ok, err)
	}

	// Past the original 10s lease but inside the renewed one (renewed at t=8s -> t=18s):
	// a peer must not be able to claim it.
	clk.Advance(4 * time.Second) // t=12s
	if c, err := s.ClaimRun(ctx, "r1", "e2", 10_000); err != nil || c.Claimed {
		t.Fatalf("peer claim after renewal = %+v err=%v, want NOT claimed", c, err)
	}
}

func TestRenewRunByNonHolderFails(t *testing.T) {
	ctx := context.Background()
	s, _ := leaseStore(t)
	if c, err := s.ClaimRun(ctx, "r1", "e1", 10_000); err != nil || !c.Claimed {
		t.Fatalf("claim = %+v err=%v", c, err)
	}
	if ok, err := s.RenewRun(ctx, "r1", "intruder", 10_000); err != nil || ok {
		t.Fatalf("renew by non-holder = (%v, %v), want false", ok, err)
	}
}

func TestRenewRunAfterExpiryFails(t *testing.T) {
	ctx := context.Background()
	s, clk := leaseStore(t)
	if c, err := s.ClaimRun(ctx, "r1", "e1", 10_000); err != nil || !c.Claimed {
		t.Fatalf("claim = %+v err=%v", c, err)
	}
	clk.Advance(11 * time.Second) // lease expired
	if ok, err := s.RenewRun(ctx, "r1", "e1", 10_000); err != nil || ok {
		t.Fatalf("renew after expiry = (%v, %v), want false (lease lost)", ok, err)
	}
}
