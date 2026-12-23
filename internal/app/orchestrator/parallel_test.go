package orchestrator_test

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
	"github.com/anbturki/durarun/internal/app/orchestrator"
	"github.com/anbturki/durarun/protocol"
)

// batchRunner is a memo-aware replay double that emits whole opcode batches at
// once - a real SDK reporting a Promise.all. For the first round not yet fully
// recorded it emits every step that is neither complete nor pending in the memo,
// applying failFirst[name] error rounds to exercise retries. When every round is
// complete it finishes.
type batchRunner struct {
	rounds    [][]protocol.Opcode
	failFirst map[string]int
	final     string

	mu    sync.Mutex
	execs map[string]int
}

func newBatchRunner(final string, rounds ...[]protocol.Opcode) *batchRunner {
	return &batchRunner{rounds: rounds, failFirst: map[string]int{}, final: final, execs: map[string]int{}}
}

func (r *batchRunner) Invoke(_ context.Context, _, _ string, req protocol.InvokeRequest) (protocol.InvokeResult, error) {
	for _, round := range r.rounds {
		var emit []protocol.Opcode
		complete := true
		for _, op := range round {
			memo, ok := req.Steps[op.ID]
			if ok && !memo.Pending {
				continue
			}
			complete = false
			if ok && memo.Pending {
				continue
			}
			emit = append(emit, r.shape(op))
		}
		if complete {
			continue
		}
		return protocol.InvokeResult{Opcodes: emit}, nil
	}
	return protocol.InvokeResult{Done: true, Data: raw(r.final)}, nil
}

func (r *batchRunner) shape(op protocol.Opcode) protocol.Opcode {
	if op.Op != protocol.OpStepRun {
		return op
	}
	r.mu.Lock()
	r.execs[op.Name]++
	n, fail := r.execs[op.Name], r.failFirst[op.Name]
	r.mu.Unlock()
	if n <= fail {
		op.Data = nil
		op.Error = &protocol.StepError{Message: op.Name + " failed"}
	}
	return op
}

func raw(s string) json.RawMessage {
	b, _ := json.Marshal(s)
	return b
}

func runOp(name, data string) protocol.Opcode {
	return protocol.Opcode{Op: protocol.OpStepRun, ID: protocol.HashStepID(name), Name: name, Data: raw(data)}
}

func sleepOp(name string, ms int64) protocol.Opcode {
	return protocol.Opcode{Op: protocol.OpSleep, ID: protocol.HashStepID(name), Name: name, SleepMs: ms}
}

func childOp(name, child string) protocol.Opcode {
	return protocol.Opcode{Op: protocol.OpRunWorkflow, ID: protocol.HashStepID(name), Name: name, ChildName: child}
}

func orchWithClock(store *sqlstore.Store, runner domain.RunnerClient, clk *fake.Clock) *orchestrator.Orchestrator {
	return orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Registry: store, Runner: runner, Clock: clk,
		Dispatcher: &captureDispatcher{}, Log: quietLog(),
	})
}

// TestParallelBatchCompletesInOnePass: a Promise.all of two run steps is
// discovered as one batch, both recorded, and the run succeeds.
func TestParallelBatchCompletesInOnePass(t *testing.T) {
	ctx := context.Background()
	store := openSeeded(t, ctx)
	orch := newOrch(store, newBatchRunner("done", []protocol.Opcode{runOp("a", "1"), runOp("b", "2")}))

	if out := drive(t, ctx, orch, "run-1"); out.Kind != orchestrator.Done {
		t.Fatalf("outcome = %v, want Done", out.Kind)
	}
	if run := mustGetRun(t, ctx, store, "run-1"); run.Status != domain.RunSucceeded {
		t.Fatalf("status = %s, want succeeded", run.Status)
	}
	if len(stepsNamed(t, ctx, store, "a")) != 1 || len(stepsNamed(t, ctx, store, "b")) != 1 {
		t.Fatal("each parallel step should be recorded exactly once")
	}
}

// TestParallelMixedBatchParksAtEarliest: a batch mixing a run with two sleeps of
// different lengths parks at the earliest deadline, then the next, then joins -
// the fast branch is not held until the slow one.
func TestParallelMixedBatchParksAtEarliest(t *testing.T) {
	ctx := context.Background()
	store := openSeeded(t, ctx)
	clk := fake.NewClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	start := clk.Now()
	orch := orchWithClock(store, newBatchRunner("done",
		[]protocol.Opcode{runOp("a", "1"), sleepOp("s5", 5_000), sleepOp("s10", 10_000)}), clk)

	out := drive(t, ctx, orch, "run-1")
	if out.Kind != orchestrator.Parked || !out.RunAfter.Equal(start.Add(5*time.Second)) {
		t.Fatalf("first park = (%v, %v), want Parked at +5s", out.Kind, out.RunAfter)
	}
	if len(stepsNamed(t, ctx, store, "a")) != 1 || waitingStep(t, ctx, store, "s5") == nil || waitingStep(t, ctx, store, "s10") == nil {
		t.Fatal("all three branches should be persisted after the first batch")
	}

	clk.Advance(5*time.Second + time.Millisecond)
	out = drive(t, ctx, orch, "run-1")
	if out.Kind != orchestrator.Parked || !out.RunAfter.Equal(start.Add(10*time.Second)) {
		t.Fatalf("second park = (%v, %v), want Parked at +10s", out.Kind, out.RunAfter)
	}

	clk.Advance(5 * time.Second)
	if out := drive(t, ctx, orch, "run-1"); out.Kind != orchestrator.Done {
		t.Fatalf("final outcome = %v, want Done", out.Kind)
	}
	if run := mustGetRun(t, ctx, store, "run-1"); run.Status != domain.RunSucceeded {
		t.Fatalf("status = %s, want succeeded", run.Status)
	}
}

// TestParallelTerminalFailureCancelsSiblings: when one branch fails terminally,
// the run fails and its still-parked sibling is cancelled (no orphaned waiter).
func TestParallelTerminalFailureCancelsSiblings(t *testing.T) {
	ctx := context.Background()
	store := openSeededPolicy(t, ctx, domain.RetryPolicy{MaxAttempts: 1, Backoff: domain.BackoffFixed})
	runner := newBatchRunner("done", []protocol.Opcode{runOp("boom", ""), sleepOp("s", 10_000)})
	runner.failFirst["boom"] = 5
	orch := newOrch(store, runner)

	if out := drive(t, ctx, orch, "run-1"); out.Kind != orchestrator.Done {
		t.Fatalf("outcome = %v, want Done", out.Kind)
	}
	if run := mustGetRun(t, ctx, store, "run-1"); run.Status != domain.RunFailed {
		t.Fatalf("status = %s, want failed", run.Status)
	}
	boom := stepsNamed(t, ctx, store, "boom")
	if len(boom) != 1 || boom[0].Status != domain.StepFailed {
		t.Fatalf("boom step = %+v, want one failed", boom)
	}
	sleep := stepsNamed(t, ctx, store, "s")
	if len(sleep) != 1 || sleep[0].Status != domain.StepCancelled {
		t.Fatalf("sibling sleep = %+v, want one cancelled (no orphan waiter)", sleep)
	}
}

// TestParallelRunWorkflowSpawnsAllChildren: a batch of two runWorkflow steps
// spawns both children, blocks until both are terminal, then resumes.
func TestParallelRunWorkflowSpawnsAllChildren(t *testing.T) {
	ctx := context.Background()
	store := openSeeded(t, ctx)
	for _, name := range []string{"child.a", "child.b"} {
		if err := store.RegisterWorkflow(ctx, domain.WorkflowDefinition{NamespaceID: domain.DefaultNamespaceID, Name: name, App: "order-app"}); err != nil {
			t.Fatalf("register %s: %v", name, err)
		}
	}
	orch := newOrch(store, newBatchRunner("done",
		[]protocol.Opcode{childOp("ia", "child.a"), childOp("ib", "child.b")}))

	out, err := orch.RunOnce(ctx, "run-1")
	if err != nil || out.Kind != orchestrator.Continue || len(out.EnqueueRunIDs) != 2 {
		t.Fatalf("RunOnce = (%v, %v, %v), want Continue with two children", out.Kind, out.EnqueueRunIDs, err)
	}
	if again := drive(t, ctx, orch, "run-1"); again.Kind != orchestrator.Blocked {
		t.Fatalf("with children still running, want Blocked, got %v", again.Kind)
	}

	for _, childID := range out.EnqueueRunIDs {
		childOrch := newOrch(store, newBatchRunner("child-done", []protocol.Opcode{runOp("work", "ok")}))
		if c := drive(t, ctx, childOrch, childID); c.Kind != orchestrator.Done {
			t.Fatalf("child %s outcome = %v, want Done", childID, c.Kind)
		}
	}

	if out := drive(t, ctx, orch, "run-1"); out.Kind != orchestrator.Done {
		t.Fatalf("parent outcome after children = %v, want Done", out.Kind)
	}
	if run := mustGetRun(t, ctx, store, "run-1"); run.Status != domain.RunSucceeded {
		t.Fatalf("parent status = %s, want succeeded", run.Status)
	}
}

// TestParallelReinvokeKeepsParkStable: re-running a parked parallel batch without
// advancing the clock stays parked at the same deadline and never duplicates the
// already-persisted steps (pending memo + upsert keep the batch idempotent).
func TestParallelReinvokeKeepsParkStable(t *testing.T) {
	ctx := context.Background()
	store := openSeeded(t, ctx)
	clk := fake.NewClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	orch := orchWithClock(store, newBatchRunner("done",
		[]protocol.Opcode{runOp("a", "1"), sleepOp("s", 10_000)}), clk)

	first := drive(t, ctx, orch, "run-1")
	if first.Kind != orchestrator.Parked {
		t.Fatalf("first outcome = %v, want Parked", first.Kind)
	}
	again := drive(t, ctx, orch, "run-1")
	if again.Kind != orchestrator.Parked || !again.RunAfter.Equal(first.RunAfter) {
		t.Fatalf("re-run = (%v, %v), want Parked at the same %v", again.Kind, again.RunAfter, first.RunAfter)
	}
	if len(stepsNamed(t, ctx, store, "a")) != 1 || len(stepsNamed(t, ctx, store, "s")) != 1 {
		t.Fatal("re-invoke must not duplicate persisted steps")
	}
}

func waitingStep(t *testing.T, ctx context.Context, store *sqlstore.Store, name string) *domain.Step {
	t.Helper()
	for _, s := range stepsNamed(t, ctx, store, name) {
		if s.Status == domain.StepWaiting {
			return &s
		}
	}
	return nil
}
