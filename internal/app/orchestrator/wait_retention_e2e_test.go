package orchestrator_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/enginetest/testpg"
	"github.com/anbturki/durarun/internal/adapter/celfilter"
	"github.com/anbturki/durarun/internal/adapter/eventbus"
	"github.com/anbturki/durarun/internal/adapter/idgen"
	"github.com/anbturki/durarun/internal/adapter/inproclimiter"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
	"github.com/anbturki/durarun/internal/app/ingest"
	"github.com/anbturki/durarun/internal/app/orchestrator"
	"github.com/anbturki/durarun/internal/jsontest"
	"github.com/anbturki/durarun/protocol"
)

type noopQueue struct{}

func (noopQueue) Enqueue(string, string, time.Time) {}
func (noopQueue) Ready() <-chan domain.ReadyRun     { return nil }
func (noopQueue) Stop()                             {}

// seedWaitEnv builds a store on a shared clock with a workflow, a capable runner,
// and one queued run, so ingest, the orchestrator, and the store all agree on time
// (the lookback window is time-relative).
func seedWaitEnv(t *testing.T, ctx context.Context, clk *fake.Clock) *sqlstore.Store {
	t.Helper()
	store := testpg.Open(t, clk)
	if err := store.RegisterWorkflow(ctx, domain.WorkflowDefinition{
		NamespaceID: domain.DefaultNamespaceID,
		Name:        "order.created", App: "order-app", Retry: domain.DefaultRetryPolicy(),
	}); err != nil {
		t.Fatalf("register workflow: %v", err)
	}
	if err := store.Register(ctx, domain.RunnerRegistration{
		NamespaceID: domain.DefaultNamespaceID, App: "order-app", RunnerID: "",
		URL: "http://runner.invalid/invoke", Workflows: []string{"order.created"},
	}); err != nil {
		t.Fatalf("register runner: %v", err)
	}
	if _, err := store.CreateRun(ctx, domain.CreateRunInput{
		NamespaceID: domain.DefaultNamespaceID,
		ID:          "run-1", WorkflowName: "order.created", App: "order-app", Input: json.RawMessage(`{"orderId":"A1"}`),
	}); err != nil {
		t.Fatalf("create run: %v", err)
	}
	return store
}

func waitRetentionIngestor(t *testing.T, store *sqlstore.Store, clk *fake.Clock) *ingest.Ingestor {
	t.Helper()
	filter, err := celfilter.New()
	if err != nil {
		t.Fatalf("cel filter: %v", err)
	}
	return ingest.New(ingest.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Queue: noopQueue{}, Limiter: inproclimiter.New(clk), Filter: filter,
		Publisher: eventbus.New(), IDGen: idgen.New(), Clock: clk, Log: quietLog(),
	})
}

// TestWaitForEventResumesFromEventBeforePark is the gap-8 race reproduction: a fast
// callee's event is ingested BEFORE the caller run reaches its waitForEvent park.
// The live wake finds no waiter, but the park-time lookback finds the retained event
// and resumes the run now, to Done - instead of waiting out its (1h) timeout.
func TestWaitForEventResumesFromEventBeforePark(t *testing.T) {
	ctx := context.Background()
	clk := fake.NewClock(time.Now())
	store := seedWaitEnv(t, ctx, clk)
	ingestor := waitRetentionIngestor(t, store, clk)
	runner := fake.NewRunner(waitScript(), "complete")
	orch := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Registry: store, Runner: runner, Clock: clk, Dispatcher: ingestor, Log: quietLog(),
	})

	// The event arrives before the run parks on it (dispatch-then-park). Live wake is a
	// no-op here (no waiting step yet), but the event is retained in the log.
	if _, err := ingestor.Ingest(ctx, domain.DefaultNamespaceID, protocol.EventRequest{
		Name: "pay", Data: json.RawMessage(`{"paid":true}`),
	}); err != nil {
		t.Fatalf("ingest: %v", err)
	}

	if out := drive(t, ctx, orch, "run-1"); out.Kind != orchestrator.Done {
		t.Fatalf("outcome = %v, want Done (resumed from the event that arrived before the park; "+
			"without retention this parks and waits out the 1h timeout)", out.Kind)
	}
	if run := mustGetRun(t, ctx, store, "run-1"); run.Status != domain.RunSucceeded {
		t.Fatalf("run status = %s, want succeeded", run.Status)
	}
	if got := stepsNamed(t, ctx, store, "await")[0].Output; !jsontest.SameJSON(t, got, `{"paid":true}`) {
		t.Fatalf("await output = %s, want the retained event payload", got)
	}
	if runner.Executions("finish") != 1 {
		t.Fatalf("finish executed %d times, want 1", runner.Executions("finish"))
	}
}
