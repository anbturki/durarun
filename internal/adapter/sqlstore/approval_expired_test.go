package sqlstore_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
)

func expiredApprovalStore(t *testing.T, at time.Time) *sqlstore.Store {
	t.Helper()
	store := openPG(t, fake.NewClock(at))
	if _, err := store.CreateRun(context.Background(), domain.CreateRunInput{
		NamespaceID: domain.DefaultNamespaceID,
		ID:          "run-1", WorkflowName: "support-triage", App: "assistant",
	}); err != nil {
		t.Fatalf("create run: %v", err)
	}
	return store
}

func gate(t *testing.T, store *sqlstore.Store, id string, onTimeout domain.OnTimeout, expiresAt *time.Time, at time.Time) {
	t.Helper()
	if _, err := store.CreateApproval(context.Background(), domain.CreateApprovalInput{
		NamespaceID: domain.DefaultNamespaceID,
		ID:          id, RunID: "run-1", StepName: id, Tool: "issue-refund",
		OnTimeout: onTimeout, RequestedAt: at, ExpiresAt: expiresAt,
	}); err != nil {
		t.Fatalf("create approval %s: %v", id, err)
	}
}

func expiredIDs(t *testing.T, store *sqlstore.Store, now time.Time) []string {
	t.Helper()
	got, err := store.ListExpiredApprovals(context.Background(), now)
	if err != nil {
		t.Fatalf("list expired approvals: %v", err)
	}
	ids := make([]string, len(got))
	for i, a := range got {
		ids[i] = a.ID
	}
	return ids
}

func TestListExpiredApprovalsReturnsDecidingActionsOldestDeadlineFirst(t *testing.T) {
	t0 := time.Date(2026, 6, 14, 10, 0, 0, 0, time.UTC)
	now := t0.Add(5 * time.Minute)
	store := expiredApprovalStore(t, t0)

	middle, earliest, boundary := t0.Add(time.Minute), t0, now
	gate(t, store, "reject-middle", domain.OnTimeoutReject, &middle, t0)
	gate(t, store, "fail-earliest", domain.OnTimeoutFail, &earliest, t0)
	// A deadline that equals the sweep instant has passed: the approval waited its
	// whole window and nobody decided it.
	gate(t, store, "reject-boundary", domain.OnTimeoutReject, &boundary, t0)

	want := []string{"fail-earliest", "reject-middle", "reject-boundary"}
	got := expiredIDs(t, store, now)
	if len(got) != len(want) {
		t.Fatalf("expired = %v, want %v", got, want)
	}
	// Oldest first, so a sweep truncated by the limit resolves the longest-overdue
	// approvals rather than an arbitrary slice of them.
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("expired = %v, want %v (oldest deadline first)", got, want)
		}
	}
}

func TestListExpiredApprovalsSkipsEscalationsAndLiveDeadlines(t *testing.T) {
	t0 := time.Date(2026, 6, 14, 10, 0, 0, 0, time.UTC)
	now := t0.Add(5 * time.Minute)
	store := expiredApprovalStore(t, t0)

	due, future := t0.Add(time.Minute), t0.Add(10*time.Minute)
	gate(t, store, "reject-due", domain.OnTimeoutReject, &due, t0)
	// Escalation is the other sweep's row (EscalateExpiredApprovals). Returning it here
	// too would resolve an approval that is supposed to stay open and be handed to a human.
	gate(t, store, "escalate-due", domain.OnTimeoutEscalate, &due, t0)
	// No deadline means no timeout: it waits for a person however long that takes.
	gate(t, store, "reject-open-ended", domain.OnTimeoutReject, nil, t0)
	gate(t, store, "reject-future", domain.OnTimeoutReject, &future, t0)

	if got := expiredIDs(t, store, now); len(got) != 1 || got[0] != "reject-due" {
		t.Fatalf("expired = %v, want only [reject-due]", got)
	}
}

func TestListExpiredApprovalsSkipsAnApprovalAlreadyDecided(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 6, 14, 10, 0, 0, 0, time.UTC)
	now := t0.Add(5 * time.Minute)
	store := expiredApprovalStore(t, t0)
	if err := store.UpdateRunStatus(ctx, "run-1", domain.RunRunning); err != nil {
		t.Fatalf("run running: %v", err)
	}

	due := t0.Add(time.Minute)
	if err := store.ParkRunForApproval(ctx, domain.ParkApprovalInput{
		Approval: domain.CreateApprovalInput{
			NamespaceID: domain.DefaultNamespaceID,
			ID:          "apr-decided", RunID: "run-1", StepName: "gate", Tool: "issue-refund",
			OnTimeout: domain.OnTimeoutReject, RequestedAt: t0, ExpiresAt: &due,
		},
		Step: domain.StartStepInput{RunID: "run-1", Name: "gate", Attempt: 1, Status: domain.StepWaiting},
	}); err != nil {
		t.Fatalf("park: %v", err)
	}
	if got := expiredIDs(t, store, now); len(got) != 1 || got[0] != "apr-decided" {
		t.Fatalf("expired while open = %v, want [apr-decided]", got)
	}

	if _, err := store.DecideApproval(ctx, domain.DecideApprovalInput{
		NamespaceID: domain.DefaultNamespaceID,
		ID:          "apr-decided", Status: domain.ApprovalApproved, DecidedBy: "admin",
		Response: json.RawMessage(`{}`), DecidedAt: t0.Add(2 * time.Minute),
	}); err != nil {
		t.Fatalf("decide: %v", err)
	}

	// A person decided inside the window. The deadline is still in the past, so only
	// the open-status predicate keeps the sweeper from overriding that decision.
	if got := expiredIDs(t, store, now); len(got) != 0 {
		t.Fatalf("expired after a decision = %v, want none", got)
	}
}

// An approval created with no on_timeout must not be stored as "": the two sweeps
// partition on that column alone: EscalateExpiredApprovals matches `on_timeout =
// 'escalate'` exactly while ListExpiredApprovals matches `<> 'escalate'`. So a row persisted as "" would be
// handed to the resolver and never escalated - the opposite of the documented default.
// The normalisation that prevents it is in the adapter (approval.go:33), not the app, so
// it is proved here.
func TestAnApprovalWithNoTimeoutActionIsPersistedAsEscalate(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 6, 14, 10, 0, 0, 0, time.UTC)
	store := openPG(t, fake.NewClock(t0))

	due := t0.Add(-time.Minute)
	gate(t, store, "legacy", "", &due, t0)

	stored, err := store.GetApproval(ctx, "legacy")
	if err != nil {
		t.Fatalf("get approval: %v", err)
	}
	if stored.OnTimeout != domain.OnTimeoutEscalate {
		t.Errorf("on_timeout = %q, want it defaulted to %q", stored.OnTimeout, domain.OnTimeoutEscalate)
	}

	listed, err := store.ListExpiredApprovals(ctx, t0)
	if err != nil {
		t.Fatalf("list expired: %v", err)
	}
	for _, a := range listed {
		if a.ID == "legacy" {
			t.Fatal("an approval with no timeout action was listed for resolution, not escalated")
		}
	}

	escalated, err := store.EscalateExpiredApprovals(ctx, t0)
	if err != nil {
		t.Fatalf("escalate expired: %v", err)
	}
	if len(escalated) != 1 || escalated[0].ID != "legacy" {
		t.Fatalf("escalated = %+v, want the legacy row", escalated)
	}
}
