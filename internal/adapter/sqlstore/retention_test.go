package sqlstore_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
)

func TestDeleteRunsEndedBeforeCascadesSteps(t *testing.T) {
	ctx := context.Background()
	clk := fake.NewClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	store := openPG(t, clk)

	// A terminal run that ended on day 1, with a step, so cascade can be observed.
	if _, err := store.CreateRun(ctx, domain.CreateRunInput{NamespaceID: domain.DefaultNamespaceID, ID: "old-done", WorkflowName: "w", App: "a"}); err != nil {
		t.Fatalf("create old-done: %v", err)
	}
	if err := store.StartStep(ctx, domain.StartStepInput{RunID: "old-done", Name: "s", Index: 0, Attempt: 1, Status: domain.StepRunning}); err != nil {
		t.Fatalf("start step: %v", err)
	}
	if err := store.CompleteStep(ctx, domain.CompleteStepInput{RunID: "old-done", Name: "s", Attempt: 1}); err != nil {
		t.Fatalf("complete step: %v", err)
	}
	if _, err := store.CompleteRun(ctx, "old-done", []byte(`"ok"`)); err != nil {
		t.Fatalf("complete old-done: %v", err)
	}
	if steps, _ := store.ListSteps(ctx, "old-done"); len(steps) != 1 {
		t.Fatalf("old-done steps before sweep = %d, want 1", len(steps))
	}

	// Two days later: a recently-ended terminal run, and an active (non-terminal) run.
	clk.Advance(48 * time.Hour)
	if _, err := store.CreateRun(ctx, domain.CreateRunInput{NamespaceID: domain.DefaultNamespaceID, ID: "recent-done", WorkflowName: "w", App: "a"}); err != nil {
		t.Fatalf("create recent-done: %v", err)
	}
	if _, err := store.CompleteRun(ctx, "recent-done", []byte(`"ok"`)); err != nil {
		t.Fatalf("complete recent-done: %v", err)
	}
	if _, err := store.CreateRun(ctx, domain.CreateRunInput{NamespaceID: domain.DefaultNamespaceID, ID: "active", WorkflowName: "w", App: "a"}); err != nil {
		t.Fatalf("create active: %v", err)
	}

	cutoff := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC) // between day 1 and day 3
	n, err := store.DeleteRunsEndedBefore(ctx, cutoff)
	if err != nil {
		t.Fatalf("delete: %v", err)
	}
	if n != 1 {
		t.Fatalf("deleted = %d, want 1 (only old-done)", n)
	}

	if _, err := store.GetRun(ctx, "old-done"); err == nil {
		t.Fatal("old-done should be deleted")
	}
	if steps, _ := store.ListSteps(ctx, "old-done"); len(steps) != 0 {
		t.Fatalf("old-done steps after sweep = %d, want 0 (cascade)", len(steps))
	}
	if _, err := store.GetRun(ctx, "recent-done"); err != nil {
		t.Fatalf("recent-done should survive: %v", err)
	}
	if _, err := store.GetRun(ctx, "active"); err != nil {
		t.Fatalf("active run should survive (never terminal): %v", err)
	}
}

// Approval rows carry no run FK, so the sweep must purge them explicitly with their run;
// a surviving run keeps its approval.
func TestDeleteRunsEndedBeforePurgesApprovals(t *testing.T) {
	ctx := context.Background()
	clk := fake.NewClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	store := openPG(t, clk)

	seedRun := func(id, approvalID string) {
		t.Helper()
		if _, err := store.CreateRun(ctx, domain.CreateRunInput{NamespaceID: domain.DefaultNamespaceID, ID: id, WorkflowName: "w", App: "a"}); err != nil {
			t.Fatalf("create %s: %v", id, err)
		}
		if _, err := store.CreateApproval(ctx, domain.CreateApprovalInput{NamespaceID: domain.DefaultNamespaceID, ID: approvalID, RunID: id, Tool: "t", RequestedAt: clk.Now()}); err != nil {
			t.Fatalf("approval %s: %v", id, err)
		}
		if _, err := store.CompleteRun(ctx, id, []byte(`"ok"`)); err != nil {
			t.Fatalf("complete %s: %v", id, err)
		}
	}
	seedRun("old-done", "apr-old")
	clk.Advance(48 * time.Hour)
	seedRun("recent-done", "apr-new")

	cutoff := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	if n, err := store.DeleteRunsEndedBefore(ctx, cutoff); err != nil || n != 1 {
		t.Fatalf("delete = (%d, %v), want 1", n, err)
	}

	if _, err := store.GetApproval(ctx, "apr-old"); !errors.Is(err, domain.ErrApprovalNotFound) {
		t.Fatalf("old approval err = %v, want ErrApprovalNotFound (purged with the run)", err)
	}
	if _, err := store.GetApproval(ctx, "apr-new"); err != nil {
		t.Fatalf("recent approval should survive: %v", err)
	}
}

func TestDeleteRunsEndedBeforeSkipsNonTerminal(t *testing.T) {
	ctx := context.Background()
	clk := fake.NewClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	store := openPG(t, clk)

	// An old run that never reached a terminal state has no ended_at and must not
	// be swept, however far past the cutoff it was created.
	if _, err := store.CreateRun(ctx, domain.CreateRunInput{NamespaceID: domain.DefaultNamespaceID, ID: "stuck", WorkflowName: "w", App: "a"}); err != nil {
		t.Fatalf("create stuck: %v", err)
	}
	clk.Advance(72 * time.Hour)

	n, err := store.DeleteRunsEndedBefore(ctx, clk.Now())
	if err != nil {
		t.Fatalf("delete: %v", err)
	}
	if n != 0 {
		t.Fatalf("deleted = %d, want 0 (non-terminal runs are never swept)", n)
	}
	if _, err := store.GetRun(ctx, "stuck"); err != nil {
		t.Fatalf("stuck run should survive: %v", err)
	}
}

func TestDeleteEventsReceivedBefore(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	old := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	recent := old.Add(48 * time.Hour)

	for _, e := range []domain.EventRecord{
		{ID: "e-old", NamespaceID: domain.DefaultNamespaceID, Name: "evt", Source: domain.EventSourceAPI, ReceivedAt: old},
		{ID: "e-new", NamespaceID: domain.DefaultNamespaceID, Name: "evt", Source: domain.EventSourceAPI, ReceivedAt: recent},
	} {
		if err := store.PersistEvent(ctx, e); err != nil {
			t.Fatalf("persist %s: %v", e.ID, err)
		}
	}

	n, err := store.DeleteEventsReceivedBefore(ctx, old.Add(24*time.Hour))
	if err != nil {
		t.Fatalf("delete events: %v", err)
	}
	if n != 1 {
		t.Fatalf("deleted = %d, want 1 (only e-old)", n)
	}
	events, err := store.ListEvents(ctx, domain.ListEventsOptions{NamespaceID: domain.DefaultNamespaceID})
	if err != nil {
		t.Fatalf("list events: %v", err)
	}
	if len(events) != 1 || events[0].ID != "e-new" {
		t.Fatalf("remaining events = %+v, want only e-new", events)
	}
}

// A terminal delivery aged past the cutoff is purged and its attempt rows cascade;
// a fresh delivery and a live (non-terminal) old delivery both survive.
func TestDeleteDeliveriesCreatedBefore(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	old := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	recent := old.Add(48 * time.Hour)

	seedDelivery := func(id string, status domain.DeliveryStatus, createdAt time.Time) {
		t.Helper()
		if _, err := store.EnqueueWebhookDelivery(ctx, domain.WebhookDelivery{
			ID: id, NamespaceID: "ns", URL: "https://x.test", EventType: domain.RunFinishedEvent,
			Payload: []byte(`{"k":"v"}`), Status: status, MaxAttempts: 3,
			CreatedAt: createdAt, UpdatedAt: createdAt,
		}); err != nil {
			t.Fatalf("enqueue %s: %v", id, err)
		}
	}
	seedDelivery("d-old", domain.DeliverySucceeded, old)
	seedDelivery("d-old-live", domain.DeliveryPending, old)
	seedDelivery("d-new", domain.DeliverySucceeded, recent)
	if err := store.RecordWebhookAttempt(ctx, domain.WebhookDeliveryAttempt{
		ID: "a-old", DeliveryID: "d-old", NamespaceID: "ns", Attempt: 1,
		Outcome: domain.AttemptSucceeded, CreatedAt: old,
	}); err != nil {
		t.Fatalf("record attempt: %v", err)
	}

	n, err := store.DeleteDeliveriesCreatedBefore(ctx, old.Add(24*time.Hour))
	if err != nil {
		t.Fatalf("delete deliveries: %v", err)
	}
	if n != 1 {
		t.Fatalf("deleted = %d, want 1 (only d-old)", n)
	}

	if _, _, err := store.GetWebhookDelivery(ctx, "d-old"); !errors.Is(err, domain.ErrWebhookDeliveryNotFound) {
		t.Fatalf("d-old err = %v, want ErrWebhookDeliveryNotFound", err)
	}
	_, attempts, err := store.GetWebhookDelivery(ctx, "d-new")
	if err != nil {
		t.Fatalf("d-new should survive: %v", err)
	}
	if len(attempts) != 0 {
		t.Fatalf("d-new attempts = %d, want 0", len(attempts))
	}
	if _, _, err := store.GetWebhookDelivery(ctx, "d-old-live"); err != nil {
		t.Fatalf("live old delivery should survive (non-terminal): %v", err)
	}
}
