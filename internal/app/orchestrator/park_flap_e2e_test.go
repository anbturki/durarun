package orchestrator_test

import (
	"context"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/internal/app/orchestrator"
	"github.com/anbturki/durarun/protocol"
)

// reparkRunner models a faithful SDK: a step whose memo is Pending is re-parked
// (the same sleep opcode is re-emitted), never re-executed and never skipped.
// The default fake.Runner instead treats any step present in the memo as done,
// so it runs past a pending sleep - which hides this bug. This double keeps the
// pending sleep alive across re-invokes, exactly like a real runner.
type reparkRunner struct {
	sleepStep  string
	sleepMs    int64
	priorStep  string
	failFirst  int
	priorCalls int
	invokes    int
}

func (r *reparkRunner) Invoke(_ context.Context, _, _ string, req protocol.InvokeRequest) (protocol.InvokeResult, error) {
	r.invokes++
	sleepID := protocol.HashStepID(r.sleepStep)
	priorID := protocol.HashStepID(r.priorStep)

	priorMemo, priorSeen := req.Steps[priorID]
	if !priorSeen || priorMemo.Error != nil {
		r.priorCalls++
		if r.priorCalls <= r.failFirst {
			return protocol.InvokeResult{Opcodes: []protocol.Opcode{
				{Op: protocol.OpStepRun, ID: priorID, Name: r.priorStep, Error: &protocol.StepError{Message: "boom"}},
			}}, nil
		}
		return protocol.InvokeResult{Opcodes: []protocol.Opcode{
			{Op: protocol.OpStepRun, ID: priorID, Name: r.priorStep, Data: []byte(`"ok"`)},
		}}, nil
	}

	// Prior step done: emit / re-emit the sleep. A pending sleep re-parks (the SDK
	// blocks on it); a fresh one parks for the first time.
	return protocol.InvokeResult{Opcodes: []protocol.Opcode{
		{Op: protocol.OpSleep, ID: sleepID, Name: r.sleepStep, SleepMs: r.sleepMs},
	}}, nil
}

// TestParkedRunFlapsToRunningAfterRecoveredRetry is the end-to-end reproduction:
// a step retries once and recovers, then the run parks on a 5-minute sleep. A
// later dispatch (as a spurious early enqueue would cause) must find the run
// still parked and leave it `waiting`. Because the recovered step's failed
// attempt kept a now-past retry run_after, RunOnce instead re-invokes and writes
// status=running - the user-visible status corruption.
func TestParkedRunFlapsToRunningAfterRecoveredRetry(t *testing.T) {
	ctx := context.Background()
	store := openSeededPolicy(t, ctx, domain.RetryPolicy{MaxAttempts: 3, Backoff: domain.BackoffFixed})
	clk := fake.NewClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	runner := &reparkRunner{sleepStep: "park", sleepMs: 300_000, priorStep: "charge", failFirst: 1}
	orch := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Registry: store, Runner: runner, Clock: clk, Log: quietLog(),
	})

	// pass 1: charge fails -> retry backoff.
	if _, err := orch.RunOnce(ctx, "run-1"); err != nil {
		t.Fatalf("pass1: %v", err)
	}

	// Advance past the retry backoff and drive the run forward. Once charge
	// recovers and the 5-minute sleep is emitted, the run should reach a Parked
	// outcome and stay put (the runner is not re-invoked while the sleep is
	// pending). We drive a bounded number of cycles: a correct engine parks
	// within one or two; the bug makes joinOutcome return invoke-now every cycle,
	// so the run never parks - it re-invokes and re-writes status=running forever.
	clk.Advance(2 * time.Second)
	const maxCycles = 8
	var parked bool
	invokesAtRecovery := 0
	for i := 0; i < maxCycles; i++ {
		out, err := orch.RunOnce(ctx, "run-1")
		if err != nil {
			t.Fatalf("cycle %d: %v", i, err)
		}
		// Record the invoke count the moment the sleep first exists (park step present).
		if invokesAtRecovery == 0 {
			if steps, _ := store.ListSteps(ctx, "run-1"); hasWaitingSleep(steps) {
				invokesAtRecovery = runner.invokes
			}
		}
		if out.Kind == orchestrator.Parked {
			parked = true
			break
		}
		clk.Advance(time.Second) // time marches on between dispatches; sleep still far off
	}

	if !parked {
		t.Errorf("BUG: run never reached a Parked outcome over %d cycles - the stale recovered "+
			"retry makes joinOutcome return invoke-now, so the parked run is re-driven every "+
			"dispatch (runner invoked %d times; the 5m sleep never settles)", maxCycles, runner.invokes)
	}
	if invokesAtRecovery > 0 && runner.invokes > invokesAtRecovery {
		t.Errorf("BUG: runner re-invoked while the 5m sleep was pending (%d -> %d); a parked run "+
			"must not be re-invoked - this is the wasted dispatch work + status=running flap",
			invokesAtRecovery, runner.invokes)
	}
}

func hasWaitingSleep(steps []domain.Step) bool {
	for _, s := range steps {
		if s.Name == "park" && s.Status == domain.StepWaiting {
			return true
		}
	}
	return false
}
