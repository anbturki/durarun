package orchestrator_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/enginetest/testpg"
	"github.com/anbturki/durarun/internal/adapter/runnerclient"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
	"github.com/anbturki/durarun/internal/app/orchestrator"
	"github.com/anbturki/durarun/protocol"
)

// flakyRunner answers with a caller-supplied error until it is told to succeed, so a test
// can hold a runner "unreachable" for a while and then bring it back.
type flakyRunner struct {
	err     error
	invokes int
}

func (r *flakyRunner) Invoke(_ context.Context, _, _ string, _ protocol.InvokeRequest) (protocol.InvokeResult, error) {
	r.invokes++
	if r.err != nil {
		return protocol.InvokeResult{}, r.err
	}
	return protocol.InvokeResult{Done: true, Data: json.RawMessage(`{"ok":true}`)}, nil
}

// unreachable is what connectgw's notConnected produces: the endpoint row resolved fine,
// but the socket lives in another process. Built here the same way so the test breaks if
// that wrapping is ever dropped.
func unreachable() error {
	return fmt.Errorf("%w: %w", domain.ErrRunnerUnreachable,
		&runnerclient.RunnerError{Status: http.StatusServiceUnavailable, Body: "runner not connected"})
}

func seedRunWithRunner(t *testing.T, ctx context.Context, store *sqlstore.Store, runID string) {
	t.Helper()
	if err := store.RegisterWorkflow(ctx, domain.WorkflowDefinition{
		NamespaceID: domain.DefaultNamespaceID,
		Name:        "order.created", App: "order-app", Retry: domain.DefaultRetryPolicy(),
	}); err != nil {
		t.Fatalf("register workflow: %v", err)
	}
	if err := store.Register(ctx, domain.RunnerRegistration{
		NamespaceID: domain.DefaultNamespaceID, App: "order-app", URL: "http://runner.invalid/invoke",
		Workflows: seededWorkflows,
	}); err != nil {
		t.Fatalf("register runner: %v", err)
	}
	if _, err := store.CreateRun(ctx, domain.CreateRunInput{
		NamespaceID: domain.DefaultNamespaceID,
		ID:          runID, WorkflowName: "order.created", App: "order-app", Input: json.RawMessage(`{}`),
	}); err != nil {
		t.Fatalf("create run: %v", err)
	}
}

func openStore(t *testing.T, clk *fake.Clock) *sqlstore.Store {
	t.Helper()
	store := testpg.Open(t, clk)
	return store
}

// A rolling engine deploy leaves every runner's endpoint row valid while its socket lives
// in the outgoing process, so the invoke fails even though resolve succeeded. Reconnection
// took ~24s in the incident this test was written from; the transient budget
// is three attempts at ~1s, so the run must not be spending it here.
func TestUnreachableRunnerParksAndResumes(t *testing.T) {
	ctx := context.Background()
	clk := fake.NewClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	store := openStore(t, clk)
	seedRunWithRunner(t, ctx, store, "run-1")

	runner := &flakyRunner{err: unreachable()}
	startAttempt := mustGetRun(t, ctx, store, "run-1").Attempt
	orch := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Registry: store, Runner: runner, Clock: clk, Log: quietLog(),
		NoRunnerRetryDelay: time.Second, NoRunnerMaxWait: 5 * time.Minute,
	})

	// Far more passes than transientRetryAttempts: if the unreachable error went down the
	// transient path the run would be terminally failed well before this loop ends.
	for i := range 24 {
		out, err := orch.RunOnce(ctx, "run-1")
		if err != nil {
			t.Fatalf("pass %d: %v", i, err)
		}
		if out.Kind != orchestrator.Parked {
			t.Fatalf("pass %d outcome = %v, want Parked while the runner is unreachable", i, out.Kind)
		}
		run := mustGetRun(t, ctx, store, "run-1")
		if run.Status == domain.RunFailed {
			t.Fatalf("run failed on pass %d after %s of unreachability, want it still waiting",
				i, time.Duration(i)*time.Second)
		}
		if run.Attempt != startAttempt {
			t.Fatalf("pass %d consumed the retry budget: Attempt = %d, want %d - waiting for a "+
				"socket is not a failed attempt", i, run.Attempt, startAttempt)
		}
		clk.Advance(time.Second)
	}

	runner.err = nil
	if out := drive(t, ctx, orch, "run-1"); out.Kind != orchestrator.Done {
		t.Fatalf("outcome once the runner is reachable = %v, want Done", out.Kind)
	}
	if run := mustGetRun(t, ctx, store, "run-1"); run.Status != domain.RunSucceeded {
		t.Fatalf("status once the runner is reachable = %s, want %s", run.Status, domain.RunSucceeded)
	}
}

// The wait is bounded: a runner that never comes back must still reach a terminal state
// with the no-capable-runner reason rather than parking forever.
func TestUnreachableRunnerFailsPastMaxWait(t *testing.T) {
	ctx := context.Background()
	clk := fake.NewClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	store := openStore(t, clk)
	seedRunWithRunner(t, ctx, store, "run-1")

	orch := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Registry: store, Runner: &flakyRunner{err: unreachable()}, Clock: clk, Log: quietLog(),
		NoRunnerRetryDelay: time.Second, NoRunnerMaxWait: time.Minute,
	})

	if _, err := orch.RunOnce(ctx, "run-1"); err != nil {
		t.Fatalf("first pass: %v", err)
	}
	clk.Advance(time.Minute + time.Second)
	if _, err := orch.RunOnce(ctx, "run-1"); err != nil {
		t.Fatalf("pass past the max wait: %v", err)
	}

	run := mustGetRun(t, ctx, store, "run-1")
	if run.Status != domain.RunFailed {
		t.Fatalf("status past the max wait = %s, want %s", run.Status, domain.RunFailed)
	}
	if run.Error == nil || run.Error.Message == "" {
		t.Fatal("failed run past the max wait carries no error message")
	}
}

// The discrimination that keeps this fix honest: a runner that answers 503 itself said
// something, and must keep spending the transient budget rather than parking for minutes.
func TestRunnerOwn503StillExhaustsTransientBudget(t *testing.T) {
	ctx := context.Background()
	clk := fake.NewClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	store := openStore(t, clk)
	seedRunWithRunner(t, ctx, store, "run-1")

	orch := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Registry: store, Clock: clk, Log: quietLog(),
		Runner:             &flakyRunner{err: &runnerclient.RunnerError{Status: http.StatusServiceUnavailable, Body: "overloaded"}},
		NoRunnerRetryDelay: time.Second, NoRunnerMaxWait: 5 * time.Minute,
	})

	out := driveThroughBackoffs(t, ctx, orch, clk, "run-1")
	if out.Kind != orchestrator.Done {
		t.Fatalf("outcome for a runner's own 503 = %v, want Done (terminal) after the transient "+
			"budget - parking here would hide a genuinely broken runner for minutes", out.Kind)
	}
	run := mustGetRun(t, ctx, store, "run-1")
	if run.Status != domain.RunFailed {
		t.Fatalf("status for a runner's own 503 = %s, want %s", run.Status, domain.RunFailed)
	}
	if run.Attempt <= 1 {
		t.Fatalf("a runner's own 503 did not consume the retry budget: Attempt = %d", run.Attempt)
	}
}
