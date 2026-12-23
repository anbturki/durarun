package orchestrator_test

import (
	"context"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
	"github.com/anbturki/durarun/internal/app/orchestrator"
	"github.com/anbturki/durarun/protocol"
)

// cancelRacingStore simulates a cancel landing in the window between the
// orchestrator's terminal re-read and its terminal write: the wrapped
// CompleteRun/FailRunCascade durably cancels the run first, then delegates, so
// the store-level guard reports the terminal write as not applied.
type cancelRacingStore struct {
	domain.StateStore
}

func (s *cancelRacingStore) CompleteRun(ctx context.Context, runID string, result []byte) (bool, error) {
	if err := s.CancelRun(ctx, runID); err != nil {
		return false, err
	}
	return s.StateStore.CompleteRun(ctx, runID, result)
}

func (s *cancelRacingStore) FailRunCascade(ctx context.Context, runID string, e protocol.StepError) (bool, error) {
	if err := s.CancelRun(ctx, runID); err != nil {
		return false, err
	}
	return s.StateStore.FailRunCascade(ctx, runID, e)
}

func racingOrch(store *sqlstore.Store, runner domain.RunnerClient, n *captureNotifier, d *captureDispatcher) *orchestrator.Orchestrator {
	return orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
		Store: &cancelRacingStore{StateStore: store}, Registry: store, Runner: runner,
		Clock: fake.NewClock(time.Now()), Dispatcher: d, Webhooks: n, Log: quietLog(),
	})
}

// TestCancelRacingCompleteRunSkipsSuccessSideEffects: when a cancel wins the race
// against the success write, the run stays cancelled and none of the success side
// effects fire - no run.succeeded webhook and no run-finished event (which would
// otherwise fan out to a subscribed workflow).
func TestCancelRacingCompleteRunSkipsSuccessSideEffects(t *testing.T) {
	ctx := context.Background()
	store := openSeeded(t, ctx)
	finishedSubscriber(t, ctx, store)
	n := &captureNotifier{}
	dispatcher := &captureDispatcher{}
	orch := racingOrch(store, newBatchRunner("done"), n, dispatcher)

	if out := drive(t, ctx, orch, "run-1"); out.Kind != orchestrator.Done {
		t.Fatalf("outcome = %v, want Done", out.Kind)
	}
	if run := mustGetRun(t, ctx, store, "run-1"); run.Status != domain.RunCancelled {
		t.Fatalf("run status = %s, want cancelled (the cancel must win)", run.Status)
	}
	if len(n.terminals) != 0 {
		t.Fatalf("terminal webhooks = %+v, want none for a cancelled run", n.terminals)
	}
	if len(dispatcher.events) != 0 {
		t.Fatalf("emitted %d events, want 0 (no run-finished for a cancelled run)", len(dispatcher.events))
	}
}

// TestCancelRacingFailRunCascadeSkipsFailureSideEffects: when a cancel wins the
// race against the failure cascade, no run.failed webhook fires, no run-finished
// event is emitted, and no onFailure handler run is spawned.
func TestCancelRacingFailRunCascadeSkipsFailureSideEffects(t *testing.T) {
	ctx := context.Background()
	store := openSeeded(t, ctx)
	if err := store.RegisterWorkflow(ctx, domain.WorkflowDefinition{
		NamespaceID: domain.DefaultNamespaceID,
		Name:        "order.created", App: "order-app", Retry: domain.DefaultRetryPolicy(), OnFailure: true,
	}); err != nil {
		t.Fatalf("register: %v", err)
	}
	finishedSubscriber(t, ctx, store)
	n := &captureNotifier{}
	dispatcher := &captureDispatcher{}
	runner := fake.NewRunner([]fake.ScriptStep{{Name: "boom", FailFirst: 1, NonRetriable: true}}, "complete")
	orch := racingOrch(store, runner, n, dispatcher)

	out := drive(t, ctx, orch, "run-1")
	if out.Kind != orchestrator.Done {
		t.Fatalf("outcome = %v, want Done", out.Kind)
	}
	if len(out.EnqueueRunIDs) != 0 {
		t.Fatalf("enqueued %v, want none (no onFailure run for a cancelled run)", out.EnqueueRunIDs)
	}
	if run := mustGetRun(t, ctx, store, "run-1"); run.Status != domain.RunCancelled {
		t.Fatalf("run status = %s, want cancelled (the cancel must win)", run.Status)
	}
	for _, tn := range n.terminals {
		if tn.kind == domain.EventRunFailed {
			t.Fatalf("terminals = %+v, want no run.failed for a cancelled run", n.terminals)
		}
	}
	if len(dispatcher.events) != 0 {
		t.Fatalf("emitted %d events, want 0 (no run-finished for a cancelled run)", len(dispatcher.events))
	}
	runs, err := store.ListRuns(ctx, domain.ListRunsOptions{NamespaceID: domain.DefaultNamespaceID})
	if err != nil {
		t.Fatalf("list runs: %v", err)
	}
	if len(runs) != 1 {
		t.Fatalf("runs = %d, want only run-1 (no onFailure handler run created)", len(runs))
	}
}
