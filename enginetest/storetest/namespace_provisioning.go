package storetest

import (
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
)

const provisionedNamespace = "proj-provisioned"

var provisionedLimits = domain.NamespaceLimits{
	MaxStepsPerRun: 1000, MaxConcurrentRuns: 3, MaxQueuedRuns: 10_000, MaxSchedules: 100, MaxConnections: 20,
	MaxStepOutputBytes: 262_144, MaxRunStateBytes: 1_048_576, MaxEventPayloadBytes: 262_144, MaxEventsPerSend: 100,
	MaxRunDuration: 365 * 24 * time.Hour, MaxSleep: 365 * 24 * time.Hour, Retention: 7 * 24 * time.Hour,
}

func (h *harness) ensure(spec domain.NamespaceSpec) domain.Namespace {
	h.t.Helper()
	ns, err := h.store.EnsureNamespace(h.ctx, spec)
	if err != nil {
		h.t.Fatalf("ensure namespace %q at version %d: %v", spec.ID, spec.LimitsVersion, err)
	}
	return ns
}

func (h *harness) expectQueueFull(namespaceID string, want bool) {
	h.t.Helper()
	full, err := h.store.QueuedRunsFull(h.ctx, namespaceID, h.now())
	if err != nil || full != want {
		h.t.Fatalf("queued runs full in %q = %v, %v; want %v", namespaceID, full, err, want)
	}
}

// runNamespaceProvisioningCases pin one namespace per embedder tenant, created
// and kept in step by the embedder's PUT, suspended with a reason.
func runNamespaceProvisioningCases(t *testing.T, newStore NewStore) {
	t.Run("ensure creates a namespace with its limits", func(t *testing.T) {
		h := open(t, newStore)
		ns := h.ensure(domain.NamespaceSpec{ID: provisionedNamespace, Limits: provisionedLimits, LimitsVersion: 1})
		if ns.ID != provisionedNamespace || ns.Limits != provisionedLimits || ns.LimitsVersion != 1 {
			t.Fatalf("namespace = %+v", ns)
		}
		if ns.ConcurrencyLimit != provisionedLimits.MaxConcurrentRuns || ns.Suspended() || !ns.CreatedAt.Equal(h.now()) {
			t.Fatalf("namespace = %+v, want concurrency limit %d, live, created now", ns, provisionedLimits.MaxConcurrentRuns)
		}
		list, err := h.store.ListNamespaces(h.ctx)
		expectNoErr(t, "list", err)
		found := false
		for _, listed := range list {
			found = found || listed.ID == provisionedNamespace
		}
		if !found {
			t.Fatalf("namespaces = %+v, want %q listed", list, provisionedNamespace)
		}
	})

	t.Run("ensure applies only a newer limits version", func(t *testing.T) {
		h := open(t, newStore)
		h.ensure(domain.NamespaceSpec{ID: provisionedNamespace, Limits: provisionedLimits, LimitsVersion: 2})
		appliedAt := h.now()
		h.advance(tick)

		older := provisionedLimits
		older.MaxConcurrentRuns = 99
		ns := h.ensure(domain.NamespaceSpec{ID: provisionedNamespace, Limits: older, LimitsVersion: 1})
		if ns.Limits != provisionedLimits || ns.LimitsVersion != 2 || !ns.UpdatedAt.Equal(appliedAt) {
			t.Fatalf("after an older version = %+v, want version 2 kept unchanged", ns)
		}
		ns = h.ensure(domain.NamespaceSpec{ID: provisionedNamespace, Limits: provisionedLimits, LimitsVersion: 2})
		if !ns.UpdatedAt.Equal(appliedAt) {
			t.Fatalf("a replay of version 2 touched the row: %+v", ns)
		}

		newer := provisionedLimits
		newer.MaxConcurrentRuns = 7
		ns = h.ensure(domain.NamespaceSpec{ID: provisionedNamespace, Limits: newer, LimitsVersion: 3})
		if ns.Limits != newer || ns.LimitsVersion != 3 || ns.ConcurrencyLimit != 7 || !ns.UpdatedAt.Equal(h.now()) {
			t.Fatalf("after version 3 = %+v", ns)
		}
	})

	t.Run("max concurrent runs caps live leases in the namespace", func(t *testing.T) {
		h := open(t, newStore)
		limits := provisionedLimits
		limits.MaxConcurrentRuns = 1
		h.ensure(domain.NamespaceSpec{ID: nsA, Limits: limits, LimitsVersion: 1})
		h.createRun(domain.CreateRunInput{ID: "a", WorkflowName: "one"})
		h.createRun(domain.CreateRunInput{ID: "b", WorkflowName: "two"})
		expectClaim(t, "first", h.claim("a", engineA), true, false)
		expectClaim(t, "second", h.claim("b", engineA), false, true)
	})

	t.Run("max queued runs counts queued runs holding no live lease", func(t *testing.T) {
		h := open(t, newStore)
		limits := provisionedLimits
		limits.MaxQueuedRuns = 2
		h.ensure(domain.NamespaceSpec{ID: nsA, Limits: limits, LimitsVersion: 1})
		h.createRun(domain.CreateRunInput{ID: "a", WorkflowName: "one"})
		h.expectQueueFull(nsA, false)
		h.createRun(domain.CreateRunInput{ID: "b", WorkflowName: "two"})
		h.expectQueueFull(nsA, true)
		h.expectQueueFull(nsB, false)

		expectClaim(t, "claim a", h.claim("a", engineA), true, false)
		h.expectQueueFull(nsA, false)
		h.advance(time.Duration(leaseMs)*time.Millisecond + tick)
		h.expectQueueFull(nsA, true)

		expectNoErr(t, "cancel b", h.store.CancelRun(h.ctx, "b"))
		h.expectQueueFull(nsA, false)
	})

	t.Run("a run resumed while waiting does not count against max queued runs", func(t *testing.T) {
		h := open(t, newStore)
		limits := provisionedLimits
		limits.MaxQueuedRuns = 1
		h.ensure(domain.NamespaceSpec{ID: nsA, Limits: limits, LimitsVersion: 1})
		h.createRun(domain.CreateRunInput{ID: "a", WorkflowName: "one"})
		expectNoErr(t, "park", h.store.UpdateRunStatus(h.ctx, "a", domain.RunWaiting))
		h.expectQueueFull(nsA, false)
		expectNoErr(t, "pause", h.store.PauseRun(h.ctx, "a", domain.PausedBy{Reason: domain.PauseManual, Since: h.now()}))
		expectNoErr(t, "resume", h.store.ResumeRun(h.ctx, "a"))
		h.expectQueueFull(nsA, false)
	})

	t.Run("max queued runs of zero, or no namespace row, is never full", func(t *testing.T) {
		h := open(t, newStore)
		limits := provisionedLimits
		limits.MaxQueuedRuns = 0
		h.ensure(domain.NamespaceSpec{ID: nsA, Limits: limits, LimitsVersion: 1})
		h.createRun(domain.CreateRunInput{ID: "a", WorkflowName: "one"})
		h.expectQueueFull(nsA, false)
		h.expectQueueFull("ghost", false)
	})

	t.Run("suspension carries its reason and resume clears it", func(t *testing.T) {
		h := open(t, newStore)
		h.ensure(domain.NamespaceSpec{ID: provisionedNamespace, Limits: provisionedLimits, LimitsVersion: 1})
		at := h.advance(tick)
		ns, changed, err := h.store.SuspendNamespaceFor(h.ctx, provisionedNamespace, domain.SuspendReasonDeleted, at)
		if err != nil || !changed || ns.SuspendReason != domain.SuspendReasonDeleted {
			t.Fatalf("suspend = %+v, %v, %v", ns, changed, err)
		}
		expectTime(t, "suspended at", ns.SuspendedAt, at)
		if s, _ := h.store.NamespaceSuspended(h.ctx, provisionedNamespace); !s {
			t.Fatal("namespace is not suspended")
		}

		ns = h.ensure(domain.NamespaceSpec{ID: provisionedNamespace, Limits: provisionedLimits, LimitsVersion: 2})
		if !ns.Suspended() || ns.SuspendReason != domain.SuspendReasonDeleted {
			t.Fatalf("ensure resumed a suspended namespace: %+v", ns)
		}

		ns, changed, err = h.store.SetNamespaceSuspended(h.ctx, provisionedNamespace, nil)
		if err != nil || !changed || ns.Suspended() || ns.SuspendReason != "" {
			t.Fatalf("resume = %+v, %v, %v; want live with no reason", ns, changed, err)
		}
	})

	t.Run("suspension refuses an unknown reason and a missing namespace", func(t *testing.T) {
		h := open(t, newStore)
		at := h.now()
		if _, _, err := h.store.SuspendNamespaceFor(h.ctx, nsA, domain.SuspendReason("bogus"), at); err == nil {
			t.Fatal("an unknown suspend reason was accepted")
		}
		_, _, err := h.store.SuspendNamespaceFor(h.ctx, "ghost", domain.SuspendReasonDisabled, at)
		expectErr(t, "suspend missing", err, domain.ErrNamespaceNotFound)
	})
}
