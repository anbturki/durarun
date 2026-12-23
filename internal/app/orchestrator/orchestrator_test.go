package orchestrator_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/enginetest/testpg"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
	"github.com/anbturki/durarun/internal/app/orchestrator"
	"github.com/anbturki/durarun/internal/jsontest"
	"github.com/anbturki/durarun/protocol"
)

type erroringRunner struct{ err error }

func (e erroringRunner) Invoke(context.Context, string, string, protocol.InvokeRequest) (protocol.InvokeResult, error) {
	return protocol.InvokeResult{}, e.err
}

type classifiedErr struct {
	msg       string
	retriable bool
}

func (e classifiedErr) Error() string   { return e.msg }
func (e classifiedErr) Retriable() bool { return e.retriable }

// flakyTransport fails the first failCount invocations with a retriable error,
// then delegates - simulating a transport that recovers.
type flakyTransport struct {
	failCount int
	calls     int
	delegate  *fake.Runner
}

func (f *flakyTransport) Invoke(ctx context.Context, namespaceID, url string, req protocol.InvokeRequest) (protocol.InvokeResult, error) {
	f.calls++
	if f.calls <= f.failCount {
		return protocol.InvokeResult{}, classifiedErr{msg: "transport blip", retriable: true}
	}
	return f.delegate.Invoke(ctx, namespaceID, url, req)
}

// The demo workflow: run "charge" -> sleep 10s -> run "ship".
func orderScript() []fake.ScriptStep {
	return []fake.ScriptStep{
		{Name: "charge", Data: "charged"},
		{Name: "wait", SleepMs: 10_000},
		{Name: "ship", Data: "shipped"},
	}
}

func quietLog() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// drive steps a run forward exactly as the scheduler would, stopping at the
// first non-Continue outcome.
func drive(t *testing.T, ctx context.Context, o *orchestrator.Orchestrator, runID string) orchestrator.Outcome {
	t.Helper()
	for {
		out, err := o.RunOnce(ctx, runID)
		if err != nil {
			t.Fatalf("RunOnce: %v", err)
		}
		if out.Kind != orchestrator.Continue {
			return out
		}
	}
}

// driveThroughBackoffs drives a run, advancing the clock past each Parked wake
// time, until a terminal (Done) outcome. Used by retry tests where a Parked
// outcome means "waiting for the backoff to elapse".
// firstChild returns the single child id a discovery pass enqueued.
func firstChild(t *testing.T, out orchestrator.Outcome) string {
	t.Helper()
	if len(out.EnqueueRunIDs) != 1 {
		t.Fatalf("EnqueueRunIDs = %v, want exactly one child", out.EnqueueRunIDs)
	}
	return out.EnqueueRunIDs[0]
}

func driveThroughBackoffs(t *testing.T, ctx context.Context, o *orchestrator.Orchestrator, clk *fake.Clock, runID string) orchestrator.Outcome {
	t.Helper()
	out := drive(t, ctx, o, runID)
	for i := 0; out.Kind == orchestrator.Parked; i++ {
		if i > 20 {
			t.Fatal("too many backoff cycles; retry loop did not converge")
		}
		clk.Advance(out.RunAfter.Sub(clk.Now()) + time.Millisecond)
		out = drive(t, ctx, o, runID)
	}
	return out
}

func stepsNamed(t *testing.T, ctx context.Context, s *sqlstore.Store, name string) []domain.Step {
	t.Helper()
	all, err := s.ListSteps(ctx, "run-1")
	if err != nil {
		t.Fatalf("list steps: %v", err)
	}
	var out []domain.Step
	for _, st := range all {
		if st.Name == name {
			out = append(out, st)
		}
	}
	return out
}

// TestRestartSurvival is the definition-of-done: a run that is mid-sleep when the
// engine "crashes" resumes from the database on restart and never re-executes its
// already-completed "charge" step.
func TestRestartSurvival(t *testing.T) {
	ctx := context.Background()
	dsn := testpg.DSN(t)
	testpg.Reset(t, dsn)
	clk := fake.NewClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	runner := fake.NewRunner(orderScript(), "complete")

	store1 := testpg.OpenAgain(t, clk)
	seed(t, ctx, store1)
	orch1 := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
		Store: store1, Registry: store1, Runner: runner, Clock: clk, Log: quietLog(),
	})

	out := drive(t, ctx, orch1, "run-1")
	if out.Kind != orchestrator.Parked {
		t.Fatalf("expected Parked after charge+sleep, got %v", out.Kind)
	}
	assertStep(t, ctx, store1, "charge", domain.StepSucceeded)
	assertStep(t, ctx, store1, "wait", domain.StepWaiting)
	if runner.Executions("charge") != 1 {
		t.Fatalf("charge executed %d times before restart, want 1", runner.Executions("charge"))
	}

	// simulated crash: drop the engine, keep the database

	store2 := testpg.OpenAgain(t, clk)
	orch2 := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
		Store: store2, Registry: store2, Runner: runner, Clock: clk, Log: quietLog(),
	})

	// Still sleeping: a cycle before the wake time must re-park, not re-invoke.
	if out := drive(t, ctx, orch2, "run-1"); out.Kind != orchestrator.Parked {
		t.Fatalf("expected Parked while still sleeping, got %v", out.Kind)
	}

	// Wake time arrives.
	clk.Advance(11 * time.Second)
	if out := drive(t, ctx, orch2, "run-1"); out.Kind != orchestrator.Done {
		t.Fatalf("expected Done after wake, got %v", out.Kind)
	}

	run := mustGetRun(t, ctx, store2, "run-1")
	if run.Status != domain.RunSucceeded {
		t.Fatalf("run status = %s, want succeeded", run.Status)
	}
	if string(run.Result) != `"complete"` {
		t.Fatalf("run result = %s, want \"complete\"", run.Result)
	}
	if runner.Executions("charge") != 1 {
		t.Fatalf("charge executed %d times total, want 1 (it must not re-run after restart)", runner.Executions("charge"))
	}
	if runner.Executions("ship") != 1 {
		t.Fatalf("ship executed %d times, want 1", runner.Executions("ship"))
	}
}

// TestSleepUntilParksAtAbsoluteDeadline: a SleepUntil opcode parks the run at
// the exact wire instant, independent of the engine clock (the distinguishing
// property versus a relative Sleep, which is now+duration). The run resumes once
// the clock passes that instant and never re-runs the already-completed step.
func TestSleepUntilParksAtAbsoluteDeadline(t *testing.T) {
	ctx := context.Background()
	clk := fake.NewClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	target := clk.Now().Add(time.Hour)
	store := openSeeded(t, ctx)
	runner := fake.NewRunner([]fake.ScriptStep{
		{Name: "charge", Data: "charged"},
		{Name: "wake", SleepUntilMs: target.UnixMilli()},
		{Name: "ship", Data: "shipped"},
	}, "complete")
	orch := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Registry: store, Runner: runner, Clock: clk, Log: quietLog(),
	})

	out := drive(t, ctx, orch, "run-1")
	if out.Kind != orchestrator.Parked {
		t.Fatalf("expected Parked after charge+sleepUntil, got %v", out.Kind)
	}
	if !out.RunAfter.Equal(target) {
		t.Fatalf("parked at %s, want the absolute target %s", out.RunAfter, target)
	}
	assertStep(t, ctx, store, "wake", domain.StepWaiting)

	clk.Advance(time.Hour + time.Millisecond)
	if out := drive(t, ctx, orch, "run-1"); out.Kind != orchestrator.Done {
		t.Fatalf("expected Done after the instant arrives, got %v", out.Kind)
	}
	if run := mustGetRun(t, ctx, store, "run-1"); run.Status != domain.RunSucceeded {
		t.Fatalf("run status = %s, want succeeded", run.Status)
	}
	if runner.Executions("charge") != 1 {
		t.Fatalf("charge executed %d times, want 1", runner.Executions("charge"))
	}
}

// TestSleepUntilPastDeadlineWakesImmediately: a SleepUntil whose instant has
// already passed matures on the next cycle without any clock advance.
func TestSleepUntilPastDeadlineWakesImmediately(t *testing.T) {
	ctx := context.Background()
	clk := fake.NewClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	store := openSeeded(t, ctx)
	runner := fake.NewRunner([]fake.ScriptStep{
		{Name: "charge", Data: "charged"},
		{Name: "wake", SleepUntilMs: clk.Now().Add(-time.Hour).UnixMilli()},
		{Name: "ship", Data: "shipped"},
	}, "complete")
	orch := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Registry: store, Runner: runner, Clock: clk, Log: quietLog(),
	})

	if out := drive(t, ctx, orch, "run-1"); out.Kind != orchestrator.Done {
		t.Fatalf("a past sleepUntil should wake immediately to Done, got %v", out.Kind)
	}
	if run := mustGetRun(t, ctx, store, "run-1"); run.Status != domain.RunSucceeded {
		t.Fatalf("run status = %s, want succeeded", run.Status)
	}
}

// TestOnFailureSpawnsAndRunsHandler: when a run exhausts retries on a workflow
// that declares onFailure, the source run fails (the failure record) and a
// separate, flagged follow-on run executes the onFailure handler with the error.
func TestOnFailureSpawnsAndRunsHandler(t *testing.T) {
	ctx := context.Background()
	store := openSeeded(t, ctx)
	if err := store.RegisterWorkflow(ctx, domain.WorkflowDefinition{
		NamespaceID: domain.DefaultNamespaceID,
		Name:        "order.created", App: "order-app", Retry: domain.DefaultRetryPolicy(), OnFailure: true,
	}); err != nil {
		t.Fatalf("register: %v", err)
	}
	runner := fake.NewRunner(
		[]fake.ScriptStep{{Name: "charge", FailFirst: 5}},
		"complete",
	).WithOnFailure([]fake.ScriptStep{{Name: "compensate", Data: "refunded"}}, "compensated")
	orch := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Registry: store, Runner: runner, Clock: fake.NewClock(time.Now()), Log: quietLog(),
	})

	out := drive(t, ctx, orch, "run-1")
	if out.Kind != orchestrator.Done {
		t.Fatalf("source outcome = %v, want Done", out.Kind)
	}
	if run := mustGetRun(t, ctx, store, "run-1"); run.Status != domain.RunFailed {
		t.Fatalf("source run status = %s, want failed", run.Status)
	}

	handlerID := firstChild(t, out)
	if out := drive(t, ctx, orch, handlerID); out.Kind != orchestrator.Done {
		t.Fatalf("onFailure outcome = %v, want Done", out.Kind)
	}
	h := mustGetRun(t, ctx, store, handlerID)
	if h.Status != domain.RunSucceeded {
		t.Fatalf("onFailure run status = %s, want succeeded", h.Status)
	}
	if !h.OnFailure || h.SourceRunID != "run-1" {
		t.Fatalf("onFailure run linkage = {OnFailure:%v Source:%q}, want {true run-1}", h.OnFailure, h.SourceRunID)
	}
	if runner.OnFailureError() == nil {
		t.Fatal("onFailure handler did not receive the terminal error")
	}
	if runner.Executions("compensate") != 1 {
		t.Fatalf("compensate executed %d times, want 1", runner.Executions("compensate"))
	}
	ids := runner.InvokeSourceRunIDs()
	if len(ids) < 2 {
		t.Fatalf("invokes = %v, want the source run's and the onFailure run's", ids)
	}
	if ids[0] != "" {
		t.Fatalf("the failed run's invoke carries ctx.sourceRunId = %q, want none", ids[0])
	}
	for i, id := range ids[1:] {
		if id != "run-1" {
			t.Fatalf("onFailure invoke %d ctx.sourceRunId = %q, want run-1", i, id)
		}
	}
}

// TestOnFailureNotSpawnedWithoutHandler: a workflow without onFailure just fails;
// no follow-on run is spawned.
func TestOnFailureNotSpawnedWithoutHandler(t *testing.T) {
	ctx := context.Background()
	store := openSeeded(t, ctx)
	runner := fake.NewRunner([]fake.ScriptStep{{Name: "charge", FailFirst: 5}}, "complete")
	orch := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Registry: store, Runner: runner, Clock: fake.NewClock(time.Now()), Log: quietLog(),
	})

	out := drive(t, ctx, orch, "run-1")
	if out.Kind != orchestrator.Done {
		t.Fatalf("outcome = %v, want Done", out.Kind)
	}
	if len(out.EnqueueRunIDs) != 0 {
		t.Fatalf("EnqueueRunIDs = %v, want none (no onFailure handler)", out.EnqueueRunIDs)
	}
	if run := mustGetRun(t, ctx, store, "run-1"); run.Status != domain.RunFailed {
		t.Fatalf("run status = %s, want failed", run.Status)
	}
}

// TestOnFailureHandlerFailureDoesNotRecurse: an onFailure run that itself fails
// does not spawn another onFailure run.
func TestOnFailureHandlerFailureDoesNotRecurse(t *testing.T) {
	ctx := context.Background()
	store := openSeeded(t, ctx)
	if err := store.RegisterWorkflow(ctx, domain.WorkflowDefinition{
		NamespaceID: domain.DefaultNamespaceID,
		Name:        "order.created", App: "order-app", Retry: domain.DefaultRetryPolicy(), OnFailure: true,
	}); err != nil {
		t.Fatalf("register: %v", err)
	}
	runner := fake.NewRunner(
		[]fake.ScriptStep{{Name: "charge", FailFirst: 5}},
		"complete",
	).WithOnFailure([]fake.ScriptStep{{Name: "compensate", FailFirst: 5}}, "compensated")
	orch := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Registry: store, Runner: runner, Clock: fake.NewClock(time.Now()), Log: quietLog(),
	})

	handlerID := firstChild(t, drive(t, ctx, orch, "run-1"))
	hout := drive(t, ctx, orch, handlerID)
	if hout.Kind != orchestrator.Done {
		t.Fatalf("onFailure outcome = %v, want Done", hout.Kind)
	}
	if len(hout.EnqueueRunIDs) != 0 {
		t.Fatalf("a failing onFailure run spawned another: %v", hout.EnqueueRunIDs)
	}
	if h := mustGetRun(t, ctx, store, handlerID); h.Status != domain.RunFailed {
		t.Fatalf("onFailure run status = %s, want failed", h.Status)
	}
}

// TestPermanentRunnerErrorFailsRun: a non-retriable runner error (e.g. the
// runner returns 400 for a workflow it does not know) must fail the run so
// recovery does not re-enqueue it forever.
func TestPermanentRunnerErrorFailsRun(t *testing.T) {
	ctx := context.Background()
	store := openSeeded(t, ctx)
	orch := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Registry: store, Clock: fake.NewClock(time.Now()), Log: quietLog(),
		Runner: erroringRunner{err: classifiedErr{msg: "runner returned 400", retriable: false}},
	})

	out, err := orch.RunOnce(ctx, "run-1")
	if err != nil {
		t.Fatalf("RunOnce surfaced a permanent runner error instead of failing the run: %v", err)
	}
	if out.Kind != orchestrator.Done {
		t.Fatalf("outcome = %v, want Done", out.Kind)
	}
	if run := mustGetRun(t, ctx, store, "run-1"); run.Status != domain.RunFailed {
		t.Fatalf("run status = %s, want failed", run.Status)
	}
}

// TestTransientRunnerErrorRetriesThenFails: a persistently retriable transport
// error retries up to transientRetryAttempts with backoff, then fails the run.
func TestTransientRunnerErrorRetriesThenFails(t *testing.T) {
	ctx := context.Background()
	clk := fake.NewClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	store := openSeeded(t, ctx)
	orch := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Registry: store, Clock: clk, Log: quietLog(),
		Runner: erroringRunner{err: classifiedErr{msg: "runner returned 503", retriable: true}},
	})

	out := driveThroughBackoffs(t, ctx, orch, clk, "run-1")
	if out.Kind != orchestrator.Done {
		t.Fatalf("outcome = %v, want Done", out.Kind)
	}
	run := mustGetRun(t, ctx, store, "run-1")
	if run.Status != domain.RunFailed {
		t.Fatalf("run status = %s, want failed", run.Status)
	}
	if run.Attempt != 3 {
		t.Fatalf("run attempt = %d, want 3 (transientRetryAttempts)", run.Attempt)
	}
}

// TestTransientRunnerErrorRecovers: a transport error that clears before the
// budget is exhausted lets the run complete.
func TestTransientRunnerErrorRecovers(t *testing.T) {
	ctx := context.Background()
	clk := fake.NewClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	store := openSeeded(t, ctx)
	delegate := fake.NewRunner([]fake.ScriptStep{{Name: "charge", Data: "charged"}, {Name: "ship", Data: "shipped"}}, "complete")
	orch := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Registry: store, Clock: clk, Log: quietLog(),
		Runner: &flakyTransport{failCount: 1, delegate: delegate},
	})

	out := driveThroughBackoffs(t, ctx, orch, clk, "run-1")
	if out.Kind != orchestrator.Done {
		t.Fatalf("outcome = %v, want Done", out.Kind)
	}
	if run := mustGetRun(t, ctx, store, "run-1"); run.Status != domain.RunSucceeded {
		t.Fatalf("run status = %s, want succeeded", run.Status)
	}
	if delegate.Executions("charge") != 1 {
		t.Fatalf("charge executed %d times, want 1 (transport failure must not double-run it)", delegate.Executions("charge"))
	}
}

// TestStepRetriesThenSucceeds: a step that fails twice under a 3-attempt policy
// is retried with backoff and ultimately succeeds; earlier steps are not re-run.
func TestStepRetriesThenSucceeds(t *testing.T) {
	ctx := context.Background()
	clk := fake.NewClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	store := openSeededPolicy(t, ctx, domain.RetryPolicy{MaxAttempts: 3, Backoff: domain.BackoffFixed})
	runner := fake.NewRunner([]fake.ScriptStep{
		{Name: "charge", Data: "charged", FailFirst: 2},
		{Name: "ship", Data: "shipped"},
	}, "complete")
	orch := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Registry: store, Runner: runner, Clock: clk, Log: quietLog(),
	})

	out := driveThroughBackoffs(t, ctx, orch, clk, "run-1")
	if out.Kind != orchestrator.Done {
		t.Fatalf("outcome = %v, want Done", out.Kind)
	}
	run := mustGetRun(t, ctx, store, "run-1")
	if run.Status != domain.RunSucceeded {
		t.Fatalf("run status = %s, want succeeded", run.Status)
	}
	if runner.Executions("charge") != 3 {
		t.Fatalf("charge executed %d times, want 3 (2 failures + 1 success)", runner.Executions("charge"))
	}
	if runner.Executions("ship") != 1 {
		t.Fatalf("ship executed %d times, want 1", runner.Executions("ship"))
	}
	charges := stepsNamed(t, ctx, store, "charge")
	if len(charges) != 3 {
		t.Fatalf("charge rows = %d, want 3 (one per attempt)", len(charges))
	}
	if charges[0].Status != domain.StepFailed || charges[1].Status != domain.StepFailed {
		t.Fatalf("first two charge attempts should be failed, got %s/%s", charges[0].Status, charges[1].Status)
	}
	if charges[2].Status != domain.StepSucceeded || charges[2].Attempt != 3 {
		t.Fatalf("final charge attempt should be succeeded at attempt 3, got %s/%d", charges[2].Status, charges[2].Attempt)
	}
}

// TestRetryBackoffSurvivesRestart: a run that crashes mid step-retry backoff must
// honor the remaining backoff on restart, not re-run the step immediately. The
// failed step's run_after is persisted; recovery must re-park until it elapses.
func TestRetryBackoffSurvivesRestart(t *testing.T) {
	ctx := context.Background()
	dsn := testpg.DSN(t)
	testpg.Reset(t, dsn)
	clk := fake.NewClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	runner := fake.NewRunner([]fake.ScriptStep{
		{Name: "charge", Data: "charged", FailFirst: 1},
		{Name: "ship", Data: "shipped"},
	}, "complete")

	store1 := testpg.OpenAgain(t, clk)
	seedPolicy(t, ctx, store1, domain.RetryPolicy{MaxAttempts: 3, Backoff: domain.BackoffFixed})
	orch1 := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
		Store: store1, Registry: store1, Runner: runner, Clock: clk, Log: quietLog(),
	})

	if out := drive(t, ctx, orch1, "run-1"); out.Kind != orchestrator.Parked {
		t.Fatalf("expected Parked after first charge failure, got %v", out.Kind)
	}
	if runner.Executions("charge") != 1 {
		t.Fatalf("charge executed %d times before restart, want 1", runner.Executions("charge"))
	}

	store2 := testpg.OpenAgain(t, clk)
	orch2 := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
		Store: store2, Registry: store2, Runner: runner, Clock: clk, Log: quietLog(),
	})

	// Clock has NOT advanced: the backoff has not elapsed, so a cycle must re-park
	// rather than re-run charge early.
	if out := drive(t, ctx, orch2, "run-1"); out.Kind != orchestrator.Parked {
		t.Fatalf("expected Parked while still within backoff after restart, got %v", out.Kind)
	}
	if runner.Executions("charge") != 1 {
		t.Fatalf("charge executed %d times after restart within backoff, want 1 (backoff not honored)", runner.Executions("charge"))
	}

	clk.Advance(2 * time.Second)
	if out := driveThroughBackoffs(t, ctx, orch2, clk, "run-1"); out.Kind != orchestrator.Done {
		t.Fatalf("expected Done after backoff elapsed, got %v", out.Kind)
	}
	if run := mustGetRun(t, ctx, store2, "run-1"); run.Status != domain.RunSucceeded {
		t.Fatalf("run status = %s, want succeeded", run.Status)
	}
	if runner.Executions("charge") != 2 {
		t.Fatalf("charge executed %d times total, want 2 (1 fail + 1 success)", runner.Executions("charge"))
	}
}

// TestStepExhaustsRetriesAndFails: a step that always fails under a 2-attempt
// policy fails the run after exactly 2 attempts and never reaches later steps.
func TestStepExhaustsRetriesAndFails(t *testing.T) {
	ctx := context.Background()
	clk := fake.NewClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	store := openSeededPolicy(t, ctx, domain.RetryPolicy{MaxAttempts: 2, Backoff: domain.BackoffFixed})
	runner := fake.NewRunner([]fake.ScriptStep{
		{Name: "charge", Data: "charged", FailFirst: 5},
		{Name: "ship", Data: "shipped"},
	}, "complete")
	orch := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Registry: store, Runner: runner, Clock: clk, Log: quietLog(),
	})

	out := driveThroughBackoffs(t, ctx, orch, clk, "run-1")
	if out.Kind != orchestrator.Done {
		t.Fatalf("outcome = %v, want Done", out.Kind)
	}
	if run := mustGetRun(t, ctx, store, "run-1"); run.Status != domain.RunFailed {
		t.Fatalf("run status = %s, want failed", run.Status)
	}
	if runner.Executions("charge") != 2 {
		t.Fatalf("charge executed %d times, want 2 (maxAttempts)", runner.Executions("charge"))
	}
	if runner.Executions("ship") != 0 {
		t.Fatalf("ship executed %d times, want 0 (run failed before reaching it)", runner.Executions("ship"))
	}
}

// TestNoRetryByDefault: the default policy (maxAttempts=1) fails a failing step
// immediately, preserving pre-retry behavior.
func TestNoRetryByDefault(t *testing.T) {
	ctx := context.Background()
	clk := fake.NewClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	store := openSeeded(t, ctx)
	runner := fake.NewRunner([]fake.ScriptStep{
		{Name: "charge", Data: "charged", FailFirst: 1},
		{Name: "ship", Data: "shipped"},
	}, "complete")
	orch := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Registry: store, Runner: runner, Clock: clk, Log: quietLog(),
	})

	if out, err := orch.RunOnce(ctx, "run-1"); err != nil || out.Kind != orchestrator.Done {
		t.Fatalf("RunOnce = (%v, %v), want (Done, nil)", out.Kind, err)
	}
	if run := mustGetRun(t, ctx, store, "run-1"); run.Status != domain.RunFailed {
		t.Fatalf("run status = %s, want failed", run.Status)
	}
	if runner.Executions("charge") != 1 {
		t.Fatalf("charge executed %d times, want 1 (no retry by default)", runner.Executions("charge"))
	}
}

// TestNonRetriableErrorFailsImmediately: a step that throws NonRetriableError
// fails the run on the first attempt even though the policy allows more.
func TestNonRetriableErrorFailsImmediately(t *testing.T) {
	ctx := context.Background()
	clk := fake.NewClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	store := openSeededPolicy(t, ctx, domain.RetryPolicy{MaxAttempts: 3, Backoff: domain.BackoffFixed})
	runner := fake.NewRunner([]fake.ScriptStep{
		{Name: "charge", Data: "charged", FailFirst: 5, NonRetriable: true},
		{Name: "ship", Data: "shipped"},
	}, "complete")
	orch := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Registry: store, Runner: runner, Clock: clk, Log: quietLog(),
	})

	out := driveThroughBackoffs(t, ctx, orch, clk, "run-1")
	if out.Kind != orchestrator.Done {
		t.Fatalf("outcome = %v, want Done", out.Kind)
	}
	if run := mustGetRun(t, ctx, store, "run-1"); run.Status != domain.RunFailed {
		t.Fatalf("run status = %s, want failed", run.Status)
	}
	if runner.Executions("charge") != 1 {
		t.Fatalf("charge executed %d times, want 1 (non-retriable skips remaining attempts)", runner.Executions("charge"))
	}
	if runner.Executions("ship") != 0 {
		t.Fatalf("ship executed %d times, want 0 (run failed before reaching it)", runner.Executions("ship"))
	}
}

// TestRetryAfterOverridesBackoff: a RetryAfterError parks the retry at the
// requested delay rather than the policy's computed backoff, then succeeds.
func TestRetryAfterOverridesBackoff(t *testing.T) {
	ctx := context.Background()
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	clk := fake.NewClock(start)
	store := openSeededPolicy(t, ctx, domain.RetryPolicy{MaxAttempts: 3, Backoff: domain.BackoffFixed, InitialDelayMs: 60_000})
	runner := fake.NewRunner([]fake.ScriptStep{
		{Name: "charge", Data: "charged", FailFirst: 1, RetryAfterMs: 500},
		{Name: "ship", Data: "shipped"},
	}, "complete")
	orch := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Registry: store, Runner: runner, Clock: clk, Log: quietLog(),
	})

	out := drive(t, ctx, orch, "run-1")
	if out.Kind != orchestrator.Parked {
		t.Fatalf("outcome = %v, want Parked after first failure", out.Kind)
	}
	if got := out.RunAfter.Sub(start); got != 500*time.Millisecond {
		t.Fatalf("retry delay = %v, want 500ms (retry-after override, not 60s backoff)", got)
	}

	out = driveThroughBackoffs(t, ctx, orch, clk, "run-1")
	if out.Kind != orchestrator.Done {
		t.Fatalf("outcome = %v, want Done", out.Kind)
	}
	if run := mustGetRun(t, ctx, store, "run-1"); run.Status != domain.RunSucceeded {
		t.Fatalf("run status = %s, want succeeded", run.Status)
	}
	if runner.Executions("charge") != 2 {
		t.Fatalf("charge executed %d times, want 2 (1 fail + 1 success)", runner.Executions("charge"))
	}
}

// cancellingRunner cancels run-1 the first time it is invoked, then delegates -
// simulating a cancel that lands while the runner is executing a step.
type cancellingRunner struct {
	store    *sqlstore.Store
	delegate *fake.Runner
	fired    bool
}

func (c *cancellingRunner) Invoke(ctx context.Context, namespaceID, url string, req protocol.InvokeRequest) (protocol.InvokeResult, error) {
	res, err := c.delegate.Invoke(ctx, namespaceID, url, req)
	if !c.fired {
		c.fired = true
		_ = c.store.CancelRun(ctx, "run-1")
	}
	return res, err
}

// TestCancelledRunIsDone: a run cancelled between cycles makes the next RunOnce a
// no-op that returns Done without re-invoking the runner.
func TestCancelledRunIsDone(t *testing.T) {
	ctx := context.Background()
	store := openSeeded(t, ctx)
	runner := fake.NewRunner(orderScript(), "complete")
	orch := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Registry: store, Runner: runner, Clock: fake.NewClock(time.Now()), Log: quietLog(),
	})

	if err := store.CancelRun(ctx, "run-1"); err != nil {
		t.Fatalf("cancel run: %v", err)
	}
	out, err := orch.RunOnce(ctx, "run-1")
	if err != nil || out.Kind != orchestrator.Done {
		t.Fatalf("RunOnce = (%v, %v), want (Done, nil)", out.Kind, err)
	}
	if run := mustGetRun(t, ctx, store, "run-1"); run.Status != domain.RunCancelled {
		t.Fatalf("run status = %s, want cancelled", run.Status)
	}
	if runner.Executions("charge") != 0 {
		t.Fatalf("charge executed %d times on a cancelled run, want 0", runner.Executions("charge"))
	}
}

// TestCancelMidInvokeIsNotResurrected: a cancel that lands during Invoke must not
// be overwritten by the result the runner returns from that same pass.
func TestCancelMidInvokeIsNotResurrected(t *testing.T) {
	ctx := context.Background()
	store := openSeeded(t, ctx)
	runner := &cancellingRunner{store: store, delegate: fake.NewRunner(orderScript(), "complete")}
	orch := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Registry: store, Runner: runner, Clock: fake.NewClock(time.Now()), Log: quietLog(),
	})

	out, err := orch.RunOnce(ctx, "run-1")
	if err != nil || out.Kind != orchestrator.Done {
		t.Fatalf("RunOnce = (%v, %v), want (Done, nil)", out.Kind, err)
	}
	if run := mustGetRun(t, ctx, store, "run-1"); run.Status != domain.RunCancelled {
		t.Fatalf("run status = %s, want cancelled (not resurrected by the in-flight result)", run.Status)
	}
}

func waitScript() []fake.ScriptStep {
	return []fake.ScriptStep{
		{Name: "await", WaitEvent: "pay", TimeoutMs: 3_600_000},
		{Name: "finish", Data: "done"},
	}
}

// TestWaitForEventResumesOnEvent: a run parks on waitForEvent, then an event
// completes the waiting step with its payload and the run replays to completion.
func TestWaitForEventResumesOnEvent(t *testing.T) {
	ctx := context.Background()
	store := openSeeded(t, ctx)
	runner := fake.NewRunner(waitScript(), "complete")
	orch := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Registry: store, Runner: runner, Clock: fake.NewClock(time.Now()), Log: quietLog(),
	})

	if out := drive(t, ctx, orch, "run-1"); out.Kind != orchestrator.Parked {
		t.Fatalf("outcome = %v, want Parked (waiting on event)", out.Kind)
	}
	await := stepsNamed(t, ctx, store, "await")
	if len(await) != 1 || await[0].Status != domain.StepWaiting || await[0].EventName != "pay" {
		t.Fatalf("await step = %+v, want one waiting step on event \"pay\"", await)
	}

	woke, err := store.WakeEventWaiters(ctx, domain.DefaultNamespaceID, "pay", []byte(`{"paid":true}`), func(string) (bool, error) { return true, nil })
	if err != nil || len(woke) != 1 {
		t.Fatalf("WakeEventWaiters = (%v, %v), want (1 run, nil)", woke, err)
	}

	if out := drive(t, ctx, orch, "run-1"); out.Kind != orchestrator.Done {
		t.Fatalf("outcome after event = %v, want Done", out.Kind)
	}
	if run := mustGetRun(t, ctx, store, "run-1"); run.Status != domain.RunSucceeded {
		t.Fatalf("run status = %s, want succeeded", run.Status)
	}
	if got := stepsNamed(t, ctx, store, "await")[0].Output; !jsontest.SameJSON(t, got, `{"paid":true}`) {
		t.Fatalf("await output = %s, want the event payload", got)
	}
	if runner.Executions("finish") != 1 {
		t.Fatalf("finish executed %d times, want 1", runner.Executions("finish"))
	}
}

// TestWaitForEventTimesOut: with no event, the timeout deadline matures the
// waiting step (null result) and the run continues past the wait.
func TestWaitForEventTimesOut(t *testing.T) {
	ctx := context.Background()
	clk := fake.NewClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	store := openSeeded(t, ctx)
	runner := fake.NewRunner([]fake.ScriptStep{
		{Name: "await", WaitEvent: "pay", TimeoutMs: 10_000},
		{Name: "finish", Data: "done"},
	}, "complete")
	orch := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Registry: store, Runner: runner, Clock: clk, Log: quietLog(),
	})

	if out := driveThroughBackoffs(t, ctx, orch, clk, "run-1"); out.Kind != orchestrator.Done {
		t.Fatalf("outcome = %v, want Done (timed out then continued)", out.Kind)
	}
	if run := mustGetRun(t, ctx, store, "run-1"); run.Status != domain.RunSucceeded {
		t.Fatalf("run status = %s, want succeeded", run.Status)
	}
	if got := stepsNamed(t, ctx, store, "await")[0].Output; len(got) != 0 {
		t.Fatalf("await output = %s, want empty (timeout = null result)", got)
	}
	if runner.Executions("finish") != 1 {
		t.Fatalf("finish executed %d times, want 1", runner.Executions("finish"))
	}
}

func newOrch(store *sqlstore.Store, runner domain.RunnerClient) *orchestrator.Orchestrator {
	return orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Registry: store, Runner: runner, Clock: fake.NewClock(time.Now()),
		Dispatcher: &captureDispatcher{}, Log: quietLog(),
	})
}

type captureDispatcher struct {
	events []protocol.EventRequest
	depths []int
}

func (c *captureDispatcher) Emit(_ context.Context, _ string, req protocol.EventRequest, depth int) error {
	c.events = append(c.events, req)
	c.depths = append(c.depths, depth)
	return nil
}

// TestEmitDispatchesAndContinues: a step's emit publishes the event onto the bus
// (in the run's app) and the run proceeds past it.
func TestEmitDispatchesAndContinues(t *testing.T) {
	ctx := context.Background()
	store := openSeeded(t, ctx)
	dispatcher := &captureDispatcher{}
	orch := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Registry: store, Clock: fake.NewClock(time.Now()),
		Dispatcher: dispatcher, Log: quietLog(),
		Runner: fake.NewRunner([]fake.ScriptStep{
			{Name: "announce", EmitEvent: "order.shipped", EmitData: "o-1"},
			{Name: "after", Data: "done"},
		}, "complete"),
	})

	if out := drive(t, ctx, orch, "run-1"); out.Kind != orchestrator.Done {
		t.Fatalf("outcome = %v, want Done", out.Kind)
	}
	if run := mustGetRun(t, ctx, store, "run-1"); run.Status != domain.RunSucceeded {
		t.Fatalf("run status = %s, want succeeded", run.Status)
	}
	if len(dispatcher.events) != 1 {
		t.Fatalf("dispatched %d events, want 1", len(dispatcher.events))
	}
	got := dispatcher.events[0]
	if got.Name != "order.shipped" || got.App != "order-app" || string(got.Data) != `"o-1"` {
		t.Fatalf("dispatched event = %+v, want order.shipped / order-app / \"o-1\"", got)
	}
	if dispatcher.depths[0] != 1 {
		t.Fatalf("dispatched depth = %d, want 1 (emitting run depth 0 + 1)", dispatcher.depths[0])
	}
}

// TestEmitDepthGuard: a run already at the invoke-depth cap fails fast on emit
// instead of dispatching another event, bounding emit cycles like runWorkflow.
func TestEmitDepthGuard(t *testing.T) {
	ctx := context.Background()
	store := openSeeded(t, ctx)
	if _, err := store.CreateRun(ctx, domain.CreateRunInput{
		NamespaceID: domain.DefaultNamespaceID,
		ID:          "deep", WorkflowName: "order.created", App: "order-app", Depth: 1000,
	}); err != nil {
		t.Fatalf("create deep run: %v", err)
	}
	dispatcher := &captureDispatcher{}
	orch := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Registry: store, Clock: fake.NewClock(time.Now()),
		Dispatcher: dispatcher, Log: quietLog(),
		Runner: fake.NewRunner([]fake.ScriptStep{
			{Name: "announce", EmitEvent: "order.shipped", EmitData: "o-1"},
		}, "complete"),
	})

	out, err := orch.RunOnce(ctx, "deep")
	if err != nil || out.Kind != orchestrator.Done {
		t.Fatalf("RunOnce = (%v, %v), want (Done, nil)", out.Kind, err)
	}
	if len(dispatcher.events) != 0 {
		t.Fatalf("no event should dispatch past the depth cap, got %v", dispatcher.events)
	}
	if run := mustGetRun(t, ctx, store, "deep"); run.Status != domain.RunFailed {
		t.Fatalf("run status = %s, want failed", run.Status)
	}
}

// TestRunWorkflowInvokesChildAndResumes: the parent blocks on a child run, the
// child runs to success, then the parent resumes with the child's result.
func TestRunWorkflowInvokesChildAndResumes(t *testing.T) {
	ctx := context.Background()
	store := openSeeded(t, ctx)
	if err := store.RegisterWorkflow(ctx, domain.WorkflowDefinition{NamespaceID: domain.DefaultNamespaceID, Name: "child.wf", App: "order-app"}); err != nil {
		t.Fatalf("register child: %v", err)
	}
	parent := fake.NewRunner([]fake.ScriptStep{
		{Name: "invoke", ChildName: "child.wf", ChildData: "in"},
		{Name: "after", Data: "parent-done"},
	}, "complete")
	orch := newOrch(store, parent)

	out, err := orch.RunOnce(ctx, "run-1")
	if err != nil || out.Kind != orchestrator.Continue {
		t.Fatalf("RunOnce = (%v, %v), want (Continue, nil)", out.Kind, err)
	}
	childID := firstChild(t, out)
	child, err := store.GetRun(ctx, childID)
	if err != nil {
		t.Fatalf("get child: %v", err)
	}
	if child.ParentRunID != "run-1" || child.ParentStep != "invoke" || child.Depth != 1 {
		t.Fatalf("child linkage = %+v, want parent run-1/invoke depth 1", child)
	}
	if parent := mustGetRun(t, ctx, store, "run-1"); child.Session != parent.Session {
		t.Fatalf("child session = %q, want the parent's %q (workflow-as-tool threads one conversation)", child.Session, parent.Session)
	}

	// Drive the child to completion with its own runner.
	childRunner := fake.NewRunner([]fake.ScriptStep{{Name: "work", Data: "child-result"}}, "child-final")
	childOrch := newOrch(store, childRunner)
	if out := drive(t, ctx, childOrch, childID); out.Kind != orchestrator.Done {
		t.Fatalf("child outcome = %v, want Done", out.Kind)
	}
	if c := mustGetRun(t, ctx, store, childID); c.Status != domain.RunSucceeded {
		t.Fatalf("child status = %s, want succeeded", c.Status)
	}

	// Parent wakes, resolves the child, and finishes.
	if out := drive(t, ctx, orch, "run-1"); out.Kind != orchestrator.Done {
		t.Fatalf("parent outcome after child = %v, want Done", out.Kind)
	}
	if run := mustGetRun(t, ctx, store, "run-1"); run.Status != domain.RunSucceeded {
		t.Fatalf("parent status = %s, want succeeded", run.Status)
	}
	if parent.Executions("after") != 1 {
		t.Fatalf("parent 'after' executed %d times, want 1", parent.Executions("after"))
	}
}

// TestRunWorkflowChildFailureCascades: a failed child fails the parent run.
func TestRunWorkflowChildFailureCascades(t *testing.T) {
	ctx := context.Background()
	store := openSeeded(t, ctx)
	if err := store.RegisterWorkflow(ctx, domain.WorkflowDefinition{NamespaceID: domain.DefaultNamespaceID, Name: "child.wf", App: "order-app"}); err != nil {
		t.Fatalf("register child: %v", err)
	}
	orch := newOrch(store, fake.NewRunner([]fake.ScriptStep{{Name: "invoke", ChildName: "child.wf"}}, "x"))

	out, _ := orch.RunOnce(ctx, "run-1")
	childID := firstChild(t, out)

	// Child fails permanently (no retries).
	childRunner := fake.NewRunner([]fake.ScriptStep{{Name: "boom", FailFirst: 1}}, "x")
	if out := drive(t, ctx, newOrch(store, childRunner), childID); out.Kind != orchestrator.Done {
		t.Fatalf("child outcome = %v, want Done", out.Kind)
	}
	if c := mustGetRun(t, ctx, store, childID); c.Status != domain.RunFailed {
		t.Fatalf("child status = %s, want failed", c.Status)
	}

	if out := drive(t, ctx, orch, "run-1"); out.Kind != orchestrator.Done {
		t.Fatalf("parent outcome = %v, want Done", out.Kind)
	}
	if run := mustGetRun(t, ctx, store, "run-1"); run.Status != domain.RunFailed {
		t.Fatalf("parent status = %s, want failed (cascade)", run.Status)
	}
	invoke := stepsNamed(t, ctx, store, "invoke")
	if len(invoke) != 1 || invoke[0].Error == nil {
		t.Fatalf("want one failed invoke step carrying an error, got %+v", invoke)
	}
	if msg := invoke[0].Error.Message; !strings.Contains(msg, "child workflow failed") || !strings.Contains(msg, "boom failed") {
		t.Fatalf("parent step error = %q, want it to surface the child's own failure message", msg)
	}
}

// TestRunWorkflowUnknownChildFailsParent: invoking an unregistered workflow fails
// the parent run immediately, with no child created.
func TestRunWorkflowUnknownChildFailsParent(t *testing.T) {
	ctx := context.Background()
	store := openSeeded(t, ctx)
	orch := newOrch(store, fake.NewRunner([]fake.ScriptStep{{Name: "invoke", ChildName: "nope.wf"}}, "x"))

	out, err := orch.RunOnce(ctx, "run-1")
	if err != nil || out.Kind != orchestrator.Done {
		t.Fatalf("RunOnce = (%v, %v), want (Done, nil)", out.Kind, err)
	}
	if len(out.EnqueueRunIDs) != 0 {
		t.Fatalf("no child should be created for an unknown workflow, got %v", out.EnqueueRunIDs)
	}
	if run := mustGetRun(t, ctx, store, "run-1"); run.Status != domain.RunFailed {
		t.Fatalf("parent status = %s, want failed", run.Status)
	}
}

// TestRunWorkflowDepthGuard: a run already at the invoke-depth cap fails fast
// instead of spawning another child (runaway-recursion safety valve).
func TestRunWorkflowDepthGuard(t *testing.T) {
	ctx := context.Background()
	store := openSeeded(t, ctx)
	if err := store.RegisterWorkflow(ctx, domain.WorkflowDefinition{NamespaceID: domain.DefaultNamespaceID, Name: "child.wf", App: "order-app"}); err != nil {
		t.Fatalf("register child: %v", err)
	}
	if _, err := store.CreateRun(ctx, domain.CreateRunInput{
		NamespaceID: domain.DefaultNamespaceID,
		ID:          "deep", WorkflowName: "order.created", App: "order-app", Depth: 1000,
	}); err != nil {
		t.Fatalf("create deep run: %v", err)
	}
	orch := newOrch(store, fake.NewRunner([]fake.ScriptStep{{Name: "invoke", ChildName: "child.wf"}}, "x"))

	out, err := orch.RunOnce(ctx, "deep")
	if err != nil || out.Kind != orchestrator.Done {
		t.Fatalf("RunOnce = (%v, %v), want (Done, nil)", out.Kind, err)
	}
	if len(out.EnqueueRunIDs) != 0 {
		t.Fatalf("no child should spawn past the depth cap, got %v", out.EnqueueRunIDs)
	}
	if run := mustGetRun(t, ctx, store, "deep"); run.Status != domain.RunFailed {
		t.Fatalf("run status = %s, want failed", run.Status)
	}
}

// TestRunWorkflowChildCancelledCascades: a cancelled child fails the parent run,
// the same as an outright failure - cancellation is a terminal non-success.
func TestRunWorkflowChildCancelledCascades(t *testing.T) {
	ctx := context.Background()
	store := openSeeded(t, ctx)
	if err := store.RegisterWorkflow(ctx, domain.WorkflowDefinition{NamespaceID: domain.DefaultNamespaceID, Name: "child.wf", App: "order-app"}); err != nil {
		t.Fatalf("register child: %v", err)
	}
	orch := newOrch(store, fake.NewRunner([]fake.ScriptStep{{Name: "invoke", ChildName: "child.wf"}}, "x"))

	out, _ := orch.RunOnce(ctx, "run-1")
	childID := firstChild(t, out)
	if err := store.CancelRun(ctx, childID); err != nil {
		t.Fatalf("cancel child: %v", err)
	}

	if out := drive(t, ctx, orch, "run-1"); out.Kind != orchestrator.Done {
		t.Fatalf("parent outcome = %v, want Done", out.Kind)
	}
	if run := mustGetRun(t, ctx, store, "run-1"); run.Status != domain.RunFailed {
		t.Fatalf("parent status = %s, want failed (cascade on cancel)", run.Status)
	}
}

// TestRunWorkflowStaysBlockedWhileChildRunning: re-driving the parent before the
// child is terminal returns Blocked, spawns no second child, and never re-invokes
// the runner - the wait re-derives from the child's persisted state (crash-safe).
func TestRunWorkflowStaysBlockedWhileChildRunning(t *testing.T) {
	ctx := context.Background()
	store := openSeeded(t, ctx)
	if err := store.RegisterWorkflow(ctx, domain.WorkflowDefinition{NamespaceID: domain.DefaultNamespaceID, Name: "child.wf", App: "order-app"}); err != nil {
		t.Fatalf("register child: %v", err)
	}
	parent := fake.NewRunner([]fake.ScriptStep{
		{Name: "invoke", ChildName: "child.wf"},
		{Name: "after", Data: "done"},
	}, "complete")
	orch := newOrch(store, parent)

	out, _ := orch.RunOnce(ctx, "run-1")
	if out.Kind != orchestrator.Continue {
		t.Fatalf("first RunOnce = %v, want Continue (spawns the child)", out.Kind)
	}
	childID := firstChild(t, out)

	// Child is still queued (never driven). Re-running the parent must stay Blocked
	// without spawning a second child or advancing past the wait.
	for i := 0; i < 2; i++ {
		again, err := orch.RunOnce(ctx, "run-1")
		if err != nil {
			t.Fatalf("re-run parent: %v", err)
		}
		if again.Kind != orchestrator.Blocked {
			t.Fatalf("RunOnce while child running = %v, want Blocked", again.Kind)
		}
		if len(again.EnqueueRunIDs) != 0 {
			t.Fatalf("re-run spawned a second child %v, want none", again.EnqueueRunIDs)
		}
	}
	if parent.Executions("after") != 0 {
		t.Fatalf("parent advanced past the wait (after ran %d times)", parent.Executions("after"))
	}
	if steps := stepsNamed(t, ctx, store, "invoke"); len(steps) != 1 || steps[0].ChildRunID != childID {
		t.Fatalf("invoke steps = %+v, want exactly one waiting on %s", steps, childID)
	}
}

type fixedOpcodeRunner struct{ ops []protocol.Opcode }

func (r fixedOpcodeRunner) Invoke(context.Context, string, string, protocol.InvokeRequest) (protocol.InvokeResult, error) {
	return protocol.InvokeResult{Opcodes: r.ops}, nil
}

// TestUnknownOpcodeFailsRun: an opcode the engine doesn't recognize (a runner
// newer than the engine) fails the run instead of being re-invoked forever.
func TestUnknownOpcodeFailsRun(t *testing.T) {
	ctx := context.Background()
	store := openSeeded(t, ctx)
	orch := newOrch(store, fixedOpcodeRunner{ops: []protocol.Opcode{
		{Op: "Teleport", ID: "x", Name: "teleport"},
	}})

	out, err := orch.RunOnce(ctx, "run-1")
	if err != nil || out.Kind != orchestrator.Done {
		t.Fatalf("RunOnce = (%v, %v), want (Done, nil)", out.Kind, err)
	}
	if run := mustGetRun(t, ctx, store, "run-1"); run.Status != domain.RunFailed {
		t.Fatalf("run status = %s, want failed on unknown opcode", run.Status)
	}
}

type urlRecordingRunner struct {
	url string
	ns  string
}

func (r *urlRecordingRunner) Invoke(_ context.Context, namespaceID, url string, _ protocol.InvokeRequest) (protocol.InvokeResult, error) {
	r.url = url
	r.ns = namespaceID
	return protocol.InvokeResult{Done: true}, nil
}

// TestPinnedRunRoutesToPinnedRunner: a run pinned to runner "r1" is invoked at r1's
// URL, not the app's other (anycast) runner.
func TestPinnedRunRoutesToPinnedRunner(t *testing.T) {
	ctx := context.Background()
	store := openSeeded(t, ctx)
	if err := store.Register(ctx, domain.RunnerRegistration{NamespaceID: domain.DefaultNamespaceID, App: "order-app", RunnerID: "r1", URL: "http://r1.invalid/invoke", Workflows: seededWorkflows}); err != nil {
		t.Fatalf("register r1: %v", err)
	}
	if _, err := store.CreateRun(ctx, domain.CreateRunInput{
		NamespaceID: domain.DefaultNamespaceID,
		ID:          "pinned-1", WorkflowName: "order.created", App: "order-app", Runner: "r1",
	}); err != nil {
		t.Fatalf("create pinned run: %v", err)
	}
	rec := &urlRecordingRunner{}
	if out := drive(t, ctx, newOrch(store, rec), "pinned-1"); out.Kind != orchestrator.Done {
		t.Fatalf("outcome = %v, want Done", out.Kind)
	}
	if rec.url != "http://r1.invalid/invoke" {
		t.Fatalf("invoked url = %q, want the pinned runner's url", rec.url)
	}
}

// TestRunRecordsExecutingRunner: a run records the id of the runner that executed
// it, so the inspector can show who ran it.
func TestRunRecordsExecutingRunner(t *testing.T) {
	ctx := context.Background()
	store := openSeeded(t, ctx)
	if err := store.Register(ctx, domain.RunnerRegistration{NamespaceID: domain.DefaultNamespaceID, App: "order-app", RunnerID: "r1", URL: "http://r1.invalid/invoke", Workflows: seededWorkflows}); err != nil {
		t.Fatalf("register r1: %v", err)
	}
	if _, err := store.CreateRun(ctx, domain.CreateRunInput{
		NamespaceID: domain.DefaultNamespaceID,
		ID:          "exec-1", WorkflowName: "order.created", App: "order-app", Runner: "r1",
	}); err != nil {
		t.Fatalf("create run: %v", err)
	}
	if out := drive(t, ctx, newOrch(store, &urlRecordingRunner{}), "exec-1"); out.Kind != orchestrator.Done {
		t.Fatalf("outcome = %v, want Done", out.Kind)
	}
	if run := mustGetRun(t, ctx, store, "exec-1"); run.ExecutedBy != "r1" {
		t.Fatalf("ExecutedBy = %q, want r1", run.ExecutedBy)
	}
}

// TestIncapableRunnerIsNeverDispatchedTo: the app has a live runner, but it never
// registered this workflow. Handing the run to it would kill the run with the runner's
// own "unknown workflow", so it is not a candidate at all: the run parks until a
// capable runner attaches, then dispatches on the very next pass with no extra delay.
func TestIncapableRunnerIsNeverDispatchedTo(t *testing.T) {
	ctx := context.Background()
	clk := fake.NewClock(time.Now())
	store := testpg.Open(t, clk)
	if err := store.RegisterWorkflow(ctx, domain.WorkflowDefinition{
		NamespaceID: domain.DefaultNamespaceID,
		Name:        "order.created", App: "order-app", Retry: domain.DefaultRetryPolicy(),
	}); err != nil {
		t.Fatalf("register workflow: %v", err)
	}
	// Live, heartbeating, in the right app - but serves a different workflow entirely.
	if err := store.Register(ctx, domain.RunnerRegistration{
		NamespaceID: domain.DefaultNamespaceID, App: "order-app", RunnerID: "incapable",
		URL: "http://incapable.invalid/invoke", Workflows: []string{"unrelated.wf"},
	}); err != nil {
		t.Fatalf("register incapable runner: %v", err)
	}
	if _, err := store.CreateRun(ctx, domain.CreateRunInput{
		NamespaceID: domain.DefaultNamespaceID,
		ID:          "run-1", WorkflowName: "order.created", App: "order-app",
	}); err != nil {
		t.Fatalf("create run: %v", err)
	}

	rec := &urlRecordingRunner{}
	orch := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Registry: store, Runner: rec, Clock: clk,
		Dispatcher: &captureDispatcher{}, Log: quietLog(),
		NoRunnerRetryDelay: time.Second, NoRunnerMaxWait: time.Hour,
	})

	out, err := orch.RunOnce(ctx, "run-1")
	if err != nil || out.Kind != orchestrator.Parked {
		t.Fatalf("RunOnce = (%v, %v), want (Parked, nil) with no capable runner", out.Kind, err)
	}
	if rec.url != "" {
		t.Fatalf("dispatched to %q; a runner that never registered the workflow must not be invoked", rec.url)
	}
	if run := mustGetRun(t, ctx, store, "run-1"); run.Status.IsTerminal() {
		t.Fatalf("status = %s, want non-terminal (parked, not failed on unknown workflow)", run.Status)
	}

	if err := store.Register(ctx, domain.RunnerRegistration{
		NamespaceID: domain.DefaultNamespaceID, App: "order-app", RunnerID: "capable",
		URL: "http://capable.invalid/invoke", Workflows: []string{"order.created"},
	}); err != nil {
		t.Fatalf("register capable runner: %v", err)
	}
	if out, err = orch.RunOnce(ctx, "run-1"); err != nil || out.Kind != orchestrator.Done {
		t.Fatalf("RunOnce once a capable runner attached = (%v, %v), want (Done, nil)", out.Kind, err)
	}
	if rec.url != "http://capable.invalid/invoke" {
		t.Fatalf("invoked %q, want the capable runner's url", rec.url)
	}
	run := mustGetRun(t, ctx, store, "run-1")
	if run.Status != domain.RunSucceeded {
		t.Fatalf("status = %s, want succeeded", run.Status)
	}
	// The wait clock is dropped on dispatch, so a later outage starts a fresh wait.
	if run.AwaitingRunnerSince != nil {
		t.Fatalf("AwaitingRunnerSince = %v, want cleared after a successful dispatch", run.AwaitingRunnerSince)
	}
}

// TestPinnedRunWithMissingRunnerParksThenFails: pinning to a runner that isn't
// registered no longer fails fast - it parks, so a pinned runner's rolling restart
// does not kill its in-flight runs - and fails only once the bounded wait elapses,
// with a message naming the workflow rather than a raw "unknown workflow".
func TestPinnedRunWithMissingRunnerParksThenFails(t *testing.T) {
	ctx := context.Background()
	store := openSeeded(t, ctx)
	if _, err := store.CreateRun(ctx, domain.CreateRunInput{
		NamespaceID: domain.DefaultNamespaceID,
		ID:          "pinned-x", WorkflowName: "order.created", App: "order-app", Runner: "ghost",
	}); err != nil {
		t.Fatalf("create run: %v", err)
	}
	clk := fake.NewClock(time.Now())
	rec := &urlRecordingRunner{}
	orch := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Registry: store, Runner: rec, Clock: clk,
		Dispatcher: &captureDispatcher{}, Log: quietLog(),
		NoRunnerRetryDelay: time.Second, NoRunnerMaxWait: time.Minute,
	})

	out, err := orch.RunOnce(ctx, "pinned-x")
	if err != nil || out.Kind != orchestrator.Parked {
		t.Fatalf("RunOnce = (%v, %v), want (Parked, nil) while the runner is missing", out.Kind, err)
	}
	if run := mustGetRun(t, ctx, store, "pinned-x"); run.Status.IsTerminal() {
		t.Fatalf("status = %s, want non-terminal while parked", run.Status)
	}

	clk.Advance(2 * time.Minute)
	if out, err = orch.RunOnce(ctx, "pinned-x"); err != nil || out.Kind != orchestrator.Done {
		t.Fatalf("RunOnce past the max wait = (%v, %v), want (Done, nil)", out.Kind, err)
	}
	run := mustGetRun(t, ctx, store, "pinned-x")
	if run.Status != domain.RunFailed {
		t.Fatalf("status = %s, want failed once the bounded wait elapsed", run.Status)
	}
	if run.Error == nil || !strings.Contains(run.Error.Message, `no runner registered for workflow "order.created"`) {
		t.Fatalf("error = %+v, want a clear no-runner-for-workflow message", run.Error)
	}
	if rec.url != "" {
		t.Fatalf("invoked %q; an incapable/missing runner must never be dispatched to", rec.url)
	}
}

// TestAnycastRunWithNoRunnerParks: an anycast run created before any runner has
// registered must park and retry, not fail (the event-before-register race).
func TestAnycastRunWithNoRunnerParks(t *testing.T) {
	ctx := context.Background()
	store := testpg.Open(t, fake.NewClock(time.Now()))
	if err := store.RegisterWorkflow(ctx, domain.WorkflowDefinition{NamespaceID: domain.DefaultNamespaceID, Name: "order.created", App: "order-app", Retry: domain.DefaultRetryPolicy()}); err != nil {
		t.Fatalf("register workflow: %v", err)
	}
	if _, err := store.CreateRun(ctx, domain.CreateRunInput{NamespaceID: domain.DefaultNamespaceID, ID: "any-1", WorkflowName: "order.created", App: "order-app"}); err != nil {
		t.Fatalf("create run: %v", err)
	}

	out, err := newOrch(store, &urlRecordingRunner{}).RunOnce(ctx, "any-1")
	if err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if out.Kind != orchestrator.Parked {
		t.Fatalf("outcome = %v, want Parked (no runner yet)", out.Kind)
	}
	if run := mustGetRun(t, ctx, store, "any-1"); run.Status.IsTerminal() {
		t.Fatalf("anycast no-runner run is %s, want non-terminal", run.Status)
	}
}

// A paused run stops before invoking the runner; resume re-drives it.
func TestPausedRunIsNotInvoked(t *testing.T) {
	ctx := context.Background()
	store := testpg.Open(t, fake.NewClock(time.Now()))
	if err := store.RegisterWorkflow(ctx, domain.WorkflowDefinition{NamespaceID: domain.DefaultNamespaceID, Name: "order.created", App: "order-app", Retry: domain.DefaultRetryPolicy()}); err != nil {
		t.Fatalf("register workflow: %v", err)
	}
	if _, err := store.CreateRun(ctx, domain.CreateRunInput{NamespaceID: domain.DefaultNamespaceID, ID: "run-1", WorkflowName: "order.created", App: "order-app"}); err != nil {
		t.Fatalf("create run: %v", err)
	}
	if err := store.PauseRun(ctx, "run-1", domain.PausedBy{Reason: domain.PauseManual}); err != nil {
		t.Fatalf("pause: %v", err)
	}

	runner := &urlRecordingRunner{}
	out, err := newOrch(store, runner).RunOnce(ctx, "run-1")
	if err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if out.Kind != orchestrator.Blocked {
		t.Fatalf("outcome = %v, want Blocked (paused)", out.Kind)
	}
	if runner.url != "" {
		t.Fatalf("runner was invoked (url=%q); a paused run must not invoke", runner.url)
	}
	if got := mustGetRun(t, ctx, store, "run-1"); got.Status != domain.RunPaused {
		t.Fatalf("status = %q, want paused (unchanged)", got.Status)
	}
}

func TestNeedsAttentionRunIsNotInvoked(t *testing.T) {
	ctx := context.Background()
	store := testpg.Open(t, fake.NewClock(time.Now()))
	if err := store.RegisterWorkflow(ctx, domain.WorkflowDefinition{NamespaceID: domain.DefaultNamespaceID, Name: "order.created", App: "order-app", Retry: domain.DefaultRetryPolicy()}); err != nil {
		t.Fatalf("register workflow: %v", err)
	}
	if _, err := store.CreateRun(ctx, domain.CreateRunInput{NamespaceID: domain.DefaultNamespaceID, ID: "run-1", WorkflowName: "order.created", App: "order-app"}); err != nil {
		t.Fatalf("create run: %v", err)
	}
	if err := store.SuspendForAttention(ctx, "run-1"); err != nil {
		t.Fatalf("suspend for attention: %v", err)
	}

	runner := &urlRecordingRunner{}
	out, err := newOrch(store, runner).RunOnce(ctx, "run-1")
	if err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if out.Kind != orchestrator.Blocked {
		t.Fatalf("outcome = %v, want Blocked (needs_attention)", out.Kind)
	}
	if runner.url != "" {
		t.Fatalf("runner was invoked (url=%q); a needs_attention run must not invoke", runner.url)
	}
	if got := mustGetRun(t, ctx, store, "run-1"); got.Status != domain.RunNeedsAttention {
		t.Fatalf("status = %q, want needs_attention (unchanged)", got.Status)
	}
}

// TestAnycastRunSelfHealsWhenRunnerRegisters: an anycast run created before any
// runner exists parks, then completes once a runner registers - the whole reason
// the no-runner path parks instead of failing.
func TestAnycastRunSelfHealsWhenRunnerRegisters(t *testing.T) {
	ctx := context.Background()
	store := testpg.Open(t, fake.NewClock(time.Now()))
	if err := store.RegisterWorkflow(ctx, domain.WorkflowDefinition{NamespaceID: domain.DefaultNamespaceID, Name: "order.created", App: "order-app", Retry: domain.DefaultRetryPolicy()}); err != nil {
		t.Fatalf("register workflow: %v", err)
	}
	if _, err := store.CreateRun(ctx, domain.CreateRunInput{NamespaceID: domain.DefaultNamespaceID, ID: "any-1", WorkflowName: "order.created", App: "order-app"}); err != nil {
		t.Fatalf("create run: %v", err)
	}
	orch := newOrch(store, &urlRecordingRunner{})

	// No runner yet: parks, stays non-terminal.
	if out, _ := orch.RunOnce(ctx, "any-1"); out.Kind != orchestrator.Parked {
		t.Fatalf("first RunOnce = %v, want Parked", out.Kind)
	}

	// A runner registers; the same run now drives to completion.
	if err := store.Register(ctx, domain.RunnerRegistration{NamespaceID: domain.DefaultNamespaceID, App: "order-app", RunnerID: "", URL: "http://r.invalid/invoke", Workflows: seededWorkflows}); err != nil {
		t.Fatalf("register runner: %v", err)
	}
	if out := drive(t, ctx, orch, "any-1"); out.Kind != orchestrator.Done {
		t.Fatalf("post-register RunOnce = %v, want Done", out.Kind)
	}
	if run := mustGetRun(t, ctx, store, "any-1"); run.Status != domain.RunSucceeded {
		t.Fatalf("status = %s, want succeeded (self-healed)", run.Status)
	}
}

// TestRunWorkflowChildPinInheritance: a child run inherits the parent's pin when it
// is in the same app, and anycasts when it is in a different app.
func TestRunWorkflowChildPinInheritance(t *testing.T) {
	ctx := context.Background()
	store := openSeeded(t, ctx)
	for _, app := range []string{"order-app", "other-app"} {
		if err := store.RegisterWorkflow(ctx, domain.WorkflowDefinition{NamespaceID: domain.DefaultNamespaceID, Name: "child." + app, App: app}); err != nil {
			t.Fatalf("register child for %s: %v", app, err)
		}
	}
	if err := store.Register(ctx, domain.RunnerRegistration{NamespaceID: domain.DefaultNamespaceID, App: "order-app", RunnerID: "r1", URL: "http://r1.invalid/invoke", Workflows: seededWorkflows}); err != nil {
		t.Fatalf("register r1: %v", err)
	}

	check := func(parentID, childWF, wantRunner string) {
		if _, err := store.CreateRun(ctx, domain.CreateRunInput{
			NamespaceID: domain.DefaultNamespaceID,
			ID:          parentID, WorkflowName: "order.created", App: "order-app", Runner: "r1",
		}); err != nil {
			t.Fatalf("create parent: %v", err)
		}
		parent := fake.NewRunner([]fake.ScriptStep{{Name: "invoke", ChildName: childWF}}, "x")
		out, err := newOrch(store, parent).RunOnce(ctx, parentID)
		if err != nil || len(out.EnqueueRunIDs) != 1 {
			t.Fatalf("RunOnce(%s) = (%+v, %v), want a spawned child", parentID, out, err)
		}
		child := mustGetRun(t, ctx, store, out.EnqueueRunIDs[0])
		if child.Runner != wantRunner {
			t.Fatalf("child(%s).Runner = %q, want %q", childWF, child.Runner, wantRunner)
		}
	}

	check("parent-same", "child.order-app", "r1") // same app -> inherit pin
	check("parent-cross", "child.other-app", "")  // different app -> anycast
}

// TestRunWorkflowAddressedToApp: an explicit ChildApp targets that app's workflow
// even when the parent's own app defines the same name, honors an explicit child
// runner pin, and fails the step (no silent fallback) when the {app,name} is absent.
func TestRunWorkflowAddressedToApp(t *testing.T) {
	ctx := context.Background()
	store := openSeeded(t, ctx)
	for _, app := range []string{"order-app", "billing-app"} {
		if err := store.RegisterWorkflow(ctx, domain.WorkflowDefinition{NamespaceID: domain.DefaultNamespaceID, Name: "charge", App: app}); err != nil {
			t.Fatalf("register charge for %s: %v", app, err)
		}
	}

	spawnChild := func(parentID string, step fake.ScriptStep) (domain.Run, error) {
		if _, err := store.CreateRun(ctx, domain.CreateRunInput{
			NamespaceID: domain.DefaultNamespaceID,
			ID:          parentID, WorkflowName: "order.created", App: "order-app",
		}); err != nil {
			t.Fatalf("create parent: %v", err)
		}
		out, err := newOrch(store, fake.NewRunner([]fake.ScriptStep{step}, "x")).RunOnce(ctx, parentID)
		if err != nil {
			t.Fatalf("RunOnce(%s): %v", parentID, err)
		}
		if len(out.EnqueueRunIDs) != 1 {
			return domain.Run{}, fmt.Errorf("spawned %d children, want 1", len(out.EnqueueRunIDs))
		}
		return mustGetRun(t, ctx, store, out.EnqueueRunIDs[0]), nil
	}

	// Addressed to billing-app reaches billing's "charge" even though the parent's
	// own app (order-app) also defines "charge".
	if child, err := spawnChild("p-addr", fake.ScriptStep{Name: "invoke", ChildName: "charge", ChildApp: "billing-app"}); err != nil || child.App != "billing-app" {
		t.Fatalf("addressed child app = (%q, %v), want billing-app", child.App, err)
	}

	// An explicit runner pins the child within the target app (no inheritance needed).
	if child, err := spawnChild("p-pin", fake.ScriptStep{Name: "invoke", ChildName: "charge", ChildApp: "billing-app", ChildRunner: "b1"}); err != nil || child.Runner != "b1" {
		t.Fatalf("addressed child runner = (%q, %v), want b1", child.Runner, err)
	}

	// Addressing a missing {app,name} fails the step and spawns no child.
	if _, err := store.CreateRun(ctx, domain.CreateRunInput{NamespaceID: domain.DefaultNamespaceID, ID: "p-miss", WorkflowName: "order.created", App: "order-app"}); err != nil {
		t.Fatalf("create parent: %v", err)
	}
	out, err := newOrch(store, fake.NewRunner([]fake.ScriptStep{{Name: "invoke", ChildName: "charge", ChildApp: "ghost-app"}}, "x")).RunOnce(ctx, "p-miss")
	if err != nil {
		t.Fatalf("RunOnce(miss): %v", err)
	}
	if len(out.EnqueueRunIDs) != 0 {
		t.Fatalf("addressed miss spawned %d children, want 0", len(out.EnqueueRunIDs))
	}
	if r := mustGetRun(t, ctx, store, "p-miss"); r.Status != domain.RunFailed {
		t.Fatalf("addressed-miss parent status = %s, want failed", r.Status)
	}
}

func openSeeded(t *testing.T, ctx context.Context) *sqlstore.Store {
	return openSeededPolicy(t, ctx, domain.DefaultRetryPolicy())
}

func openSeededPolicy(t *testing.T, ctx context.Context, policy domain.RetryPolicy) *sqlstore.Store {
	t.Helper()
	store := testpg.Open(t, fake.NewClock(time.Now()))
	seedPolicy(t, ctx, store, policy)
	return store
}

func seed(t *testing.T, ctx context.Context, s *sqlstore.Store) {
	t.Helper()
	seedPolicy(t, ctx, s, domain.DefaultRetryPolicy())
}

func seedPolicy(t *testing.T, ctx context.Context, s *sqlstore.Store, policy domain.RetryPolicy) {
	t.Helper()
	if err := s.RegisterWorkflow(ctx, domain.WorkflowDefinition{
		NamespaceID: domain.DefaultNamespaceID,
		Name:        "order.created", App: "order-app", Retry: policy,
	}); err != nil {
		t.Fatalf("register workflow: %v", err)
	}
	// The runner declares every workflow these tests dispatch: resolution is
	// capability-scoped, so a runner that registered none is never a candidate.
	if err := s.Register(ctx, domain.RunnerRegistration{
		NamespaceID: domain.DefaultNamespaceID, App: "order-app", RunnerID: "", URL: "http://runner.invalid/invoke",
		Workflows: seededWorkflows,
	}); err != nil {
		t.Fatalf("register runner: %v", err)
	}
	if _, err := s.CreateRun(ctx, domain.CreateRunInput{
		NamespaceID: domain.DefaultNamespaceID,
		ID:          "run-1", WorkflowName: "order.created", App: "order-app",
		Input: json.RawMessage(`{"orderId":"A1"}`),
	}); err != nil {
		t.Fatalf("create run: %v", err)
	}
}

// seededWorkflows are every workflow name the order-app runner serves across these
// tests: the root workflow plus every child a test spawns. Dispatch is capability-
// scoped, so a workflow missing here parks instead of running - add new ones here.
var seededWorkflows = []string{"order.created", "charge", "child.wf", "child.a", "child.b", "child.order-app", "grade"}

func assertStep(t *testing.T, ctx context.Context, s *sqlstore.Store, name string, want domain.StepStatus) {
	t.Helper()
	steps, err := s.ListSteps(ctx, "run-1")
	if err != nil {
		t.Fatalf("list steps: %v", err)
	}
	for _, st := range steps {
		if st.Name == name {
			if st.Status != want {
				t.Fatalf("step %q status = %s, want %s", name, st.Status, want)
			}
			return
		}
	}
	t.Fatalf("step %q not found", name)
}

func mustGetRun(t *testing.T, ctx context.Context, s *sqlstore.Store, id string) domain.Run {
	t.Helper()
	run, err := s.GetRun(ctx, id)
	if err != nil {
		t.Fatalf("get run: %v", err)
	}
	return run
}
