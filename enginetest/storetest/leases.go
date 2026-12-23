package storetest

import (
	"slices"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
)

func (h *harness) claim(runID, engine string) domain.ClaimResult {
	h.t.Helper()
	res, err := h.store.ClaimRun(h.ctx, runID, engine, leaseMs)
	if err != nil {
		h.t.Fatalf("claim %q by %q: %v", runID, engine, err)
	}
	return res
}

func expectClaim(t *testing.T, what string, got domain.ClaimResult, claimed, requeue bool) {
	t.Helper()
	if got.Claimed != claimed || got.Requeue != requeue {
		t.Fatalf("%s = claimed %v requeue %v, want claimed %v requeue %v", what, got.Claimed, got.Requeue, claimed, requeue)
	}
}

func runLeaseCases(t *testing.T, newStore NewStore) {
	lease := time.Duration(leaseMs) * time.Millisecond

	t.Run("claim leases a free run and lets its holder re-claim", func(t *testing.T) {
		h := open(t, newStore)
		h.run("run-a")
		got := h.claim("run-a", engineA)
		expectClaim(t, "claim", got, true, false)
		if !got.LeaseExpiresAt.Equal(h.now().Add(lease)) {
			t.Fatalf("lease expires = %v", got.LeaseExpiresAt)
		}
		run := h.getRun("run-a")
		if run.LeasedBy != engineA {
			t.Fatalf("leased by = %q", run.LeasedBy)
		}
		expectTime(t, "lease expires", run.LeaseExpiresAt, h.now().Add(lease))
		expectClaim(t, "peer claim", h.claim("run-a", engineB), false, false)
		expectClaim(t, "holder re-claim", h.claim("run-a", engineA), true, false)
		h.advance(lease + tick)
		expectClaim(t, "peer claim after expiry", h.claim("run-a", engineB), true, false)
	})

	t.Run("claim leaves finished, suspended and missing runs alone", func(t *testing.T) {
		h := open(t, newStore)
		h.run("done")
		if _, err := h.store.CompleteRun(h.ctx, "done", nil); err != nil {
			t.Fatal(err)
		}
		h.run("paused")
		expectNoErr(t, "pause", h.store.PauseRun(h.ctx, "paused", domain.PausedBy{Reason: domain.PauseManual, Since: h.now()}))
		h.run("parked")
		h.park("parked", "appr-1", "gate", 0)
		for _, id := range []string{"done", "paused", "parked", "nope"} {
			expectClaim(t, "claim "+id, h.claim(id, engineA), false, false)
		}
	})

	t.Run("renew extends only the holder's live lease", func(t *testing.T) {
		h := open(t, newStore)
		h.run("run-a")
		h.claim("run-a", engineA)
		h.advance(tick)
		ok, err := h.store.RenewRun(h.ctx, "run-a", engineA, leaseMs)
		if err != nil || !ok {
			t.Fatalf("renew = %v, %v", ok, err)
		}
		expectTime(t, "renewed lease", h.getRun("run-a").LeaseExpiresAt, h.now().Add(lease))
		if ok, _ := h.store.RenewRun(h.ctx, "run-a", engineB, leaseMs); ok {
			t.Fatal("a peer renewed the lease")
		}
		h.advance(lease + tick)
		if ok, _ := h.store.RenewRun(h.ctx, "run-a", engineA, leaseMs); ok {
			t.Fatal("an expired lease was renewed")
		}
	})

	t.Run("release clears only the holder's lease", func(t *testing.T) {
		h := open(t, newStore)
		h.run("run-a")
		h.claim("run-a", engineA)
		expectNoErr(t, "peer release", h.store.ReleaseRun(h.ctx, "run-a", engineB))
		if h.getRun("run-a").LeasedBy != engineA {
			t.Fatal("a peer released the lease")
		}
		expectNoErr(t, "release", h.store.ReleaseRun(h.ctx, "run-a", engineA))
		run := h.getRun("run-a")
		if run.LeasedBy != "" || run.LeaseExpiresAt != nil {
			t.Fatalf("released run = %+v", run)
		}
	})

	t.Run("a concurrency limit caps live leases in one scope", func(t *testing.T) {
		h := open(t, newStore)
		for _, id := range []string{"cap-a", "cap-b", "cap-c"} {
			h.createRun(domain.CreateRunInput{ID: id, ConcurrencyKey: "k", ConcurrencyLimit: 2})
		}
		h.createRun(domain.CreateRunInput{ID: "other-key", ConcurrencyKey: "j", ConcurrencyLimit: 2})
		h.createRun(domain.CreateRunInput{ID: "other-ns", NamespaceID: nsB, ConcurrencyKey: "k", ConcurrencyLimit: 2})
		expectClaim(t, "first", h.claim("cap-a", engineA), true, false)
		expectClaim(t, "second", h.claim("cap-b", engineB), true, false)
		expectClaim(t, "third", h.claim("cap-c", engineA), false, true)
		expectClaim(t, "another key", h.claim("other-key", engineA), true, false)
		expectClaim(t, "another namespace", h.claim("other-ns", engineA), true, false)

		if _, err := h.store.CompleteRun(h.ctx, "cap-a", nil); err != nil {
			t.Fatal(err)
		}
		expectClaim(t, "after a holder finished", h.claim("cap-c", engineA), true, false)
	})

	t.Run("an expired lease frees its concurrency slot", func(t *testing.T) {
		h := open(t, newStore)
		h.createRun(domain.CreateRunInput{ID: "cap-a", ConcurrencyKey: "k", ConcurrencyLimit: 1})
		h.createRun(domain.CreateRunInput{ID: "cap-b", ConcurrencyKey: "k", ConcurrencyLimit: 1})
		h.claim("cap-a", engineA)
		expectClaim(t, "while held", h.claim("cap-b", engineB), false, true)
		h.advance(lease + tick)
		expectClaim(t, "after expiry", h.claim("cap-b", engineB), true, false)
	})

	t.Run("a waiting run holds no concurrency slot", func(t *testing.T) {
		h := open(t, newStore)
		expectNoErr(t, "namespace limit", h.store.SetNamespaceConcurrencyLimit(h.ctx, nsA, 1))
		h.createRun(domain.CreateRunInput{ID: "sleeper", ConcurrencyKey: "k", ConcurrencyLimit: 1})
		h.createRun(domain.CreateRunInput{ID: "next", ConcurrencyKey: "k", ConcurrencyLimit: 1})
		h.claim("sleeper", engineA)
		expectClaim(t, "while the sleeper runs", h.claim("next", engineB), false, true)

		expectNoErr(t, "release", h.store.ReleaseRun(h.ctx, "sleeper", engineA))
		expectNoErr(t, "park", h.store.UpdateRunStatus(h.ctx, "sleeper", domain.RunWaiting))
		expectClaim(t, "while the sleeper waits", h.claim("next", engineB), true, false)
		got, err := h.store.NamespaceConcurrency(h.ctx, nsA)
		if err != nil || got.InUse != 1 {
			t.Fatalf("namespace concurrency = %+v, %v; want 1 in use (the waiting run holds none)", got, err)
		}
	})

	t.Run("a namespace limit caps live leases across its workflows", func(t *testing.T) {
		h := open(t, newStore)
		expectNoErr(t, "limit", h.store.SetNamespaceConcurrencyLimit(h.ctx, nsA, 1))
		h.createRun(domain.CreateRunInput{ID: "a", WorkflowName: "one"})
		h.createRun(domain.CreateRunInput{ID: "b", WorkflowName: "two"})
		h.createRun(domain.CreateRunInput{ID: "c", NamespaceID: nsB})
		expectClaim(t, "first", h.claim("a", engineA), true, false)
		expectClaim(t, "second", h.claim("b", engineA), false, true)
		expectClaim(t, "other namespace", h.claim("c", engineA), true, false)
		got, err := h.store.NamespaceConcurrency(h.ctx, nsA)
		if err != nil || got.Limit != 1 || got.InUse != 1 {
			t.Fatalf("concurrency = %+v, %v", got, err)
		}
	})

	t.Run("list stuck runs finds crashed leases and lease-less running runs", func(t *testing.T) {
		h := open(t, newStore)
		h.createRun(domain.CreateRunInput{ID: "expired", NamespaceID: nsB})
		h.advance(tick)
		h.claim("expired", engineA)
		h.run("running-unleased")
		expectNoErr(t, "running", h.store.UpdateRunStatus(h.ctx, "running-unleased", domain.RunRunning))
		h.run("waiting-unleased")
		expectNoErr(t, "waiting", h.store.UpdateRunStatus(h.ctx, "waiting-unleased", domain.RunWaiting))
		h.run("paused")
		h.claim("paused", engineA)
		expectNoErr(t, "pause", h.store.PauseRun(h.ctx, "paused", domain.PausedBy{Reason: domain.PauseManual, Since: h.now()}))
		h.advance(lease + tick)
		h.run("live")
		h.claim("live", engineA)

		stuck, err := h.store.ListStuckRuns(h.ctx, h.now(), 10)
		expectNoErr(t, "list stuck", err)
		expired := domain.RunRef{ID: "expired", NamespaceID: nsB}
		if want := []domain.RunRef{expired, {ID: "running-unleased", NamespaceID: nsA}}; !slices.Equal(stuck, want) {
			t.Fatalf("stuck = %v, want %v", stuck, want)
		}
		if stuck, _ := h.store.ListStuckRuns(h.ctx, h.now(), 1); !slices.Equal(stuck, []domain.RunRef{expired}) {
			t.Fatalf("limited stuck = %v", stuck)
		}
	})

	t.Run("list incomplete runs reads in-flight runs of every namespace", func(t *testing.T) {
		h := open(t, newStore)
		h.run("queued")
		h.createRun(domain.CreateRunInput{ID: "elsewhere", NamespaceID: nsB})
		h.advance(tick)
		h.run("waiting")
		expectNoErr(t, "waiting", h.store.UpdateRunStatus(h.ctx, "waiting", domain.RunWaiting))
		h.run("done")
		if _, err := h.store.CompleteRun(h.ctx, "done", nil); err != nil {
			t.Fatal(err)
		}
		h.run("paused")
		expectNoErr(t, "pause", h.store.PauseRun(h.ctx, "paused", domain.PausedBy{Reason: domain.PauseManual, Since: h.now()}))
		runs, err := h.store.ListIncompleteRuns(h.ctx)
		expectNoErr(t, "list incomplete", err)
		if got := runIDs(runs); !slices.Equal(got, []string{"queued", "elsewhere", "waiting"}) {
			t.Fatalf("incomplete = %v", got)
		}
	})
}
