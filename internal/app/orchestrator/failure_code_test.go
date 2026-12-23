package orchestrator_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
	"github.com/anbturki/durarun/internal/app/orchestrator"
	"github.com/anbturki/durarun/protocol"
)

// Every failed run carries a RUN_FAILURE_CODES code on
// Run.error.code, set by the engine whatever the runner sent.

func TestAStepFailureSetsTheRunFailureCode(t *testing.T) {
	cases := []struct {
		name string
		step fake.ScriptStep
		want domain.RunFailureCode
	}{
		{"non-retriable", fake.ScriptStep{Name: "charge", FailFirst: 5, NonRetriable: true}, domain.RunFailureStepNonRetriable},
		{"retries exhausted", fake.ScriptStep{Name: "charge", FailFirst: 5}, domain.RunFailureStepFailed},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			clk := fake.NewClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
			store := openSeededPolicy(t, ctx, domain.RetryPolicy{MaxAttempts: 2, Backoff: domain.BackoffFixed})
			runner := fake.NewRunner([]fake.ScriptStep{tc.step}, "complete")
			orch := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{}, Store: store, Registry: store, Runner: runner, Clock: clk, Log: quietLog()})

			if out := driveThroughBackoffs(t, ctx, orch, clk, "run-1"); out.Kind != orchestrator.Done {
				t.Fatalf("outcome = %v, want Done", out.Kind)
			}
			assertFailedWith(t, ctx, store, tc.want)
		})
	}
}

func TestAnInvokeFailureSetsTheRunFailureCode(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want domain.RunFailureCode
	}{
		{"runner refused the invoke", classifiedErr{msg: "runner returned 400", retriable: false}, domain.RunFailureProtocolViolation},
		{"handler kept throwing", classifiedErr{msg: "runner returned 500", retriable: true}, domain.RunFailureStepFailed},
		{"invoke deadline passed", fmt.Errorf("invoke: %w", context.DeadlineExceeded), domain.RunFailureStepTimeout},
		{"transport kept failing", errors.New("decode 200 body: unexpected end of JSON input"), domain.RunFailureInternal},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			clk := fake.NewClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
			store := openSeeded(t, ctx)
			orch := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
				Store: store, Registry: store, Runner: erroringRunner{err: tc.err}, Clock: clk, Log: quietLog(),
			})

			if out := driveThroughBackoffs(t, ctx, orch, clk, "run-1"); out.Kind != orchestrator.Done {
				t.Fatalf("outcome = %v, want Done", out.Kind)
			}
			assertFailedWith(t, ctx, store, tc.want)
		})
	}
}

func TestNoRunnerPastTheMaxWaitIsNoWorker(t *testing.T) {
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
	assertFailedWith(t, ctx, store, domain.RunFailureNoWorker)
}

func TestARunnerSentCodeNeverReachesTheRun(t *testing.T) {
	ctx := context.Background()
	clk := fake.NewClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	store := openSeeded(t, ctx)
	retriable := false
	runner := runnerSending(protocol.Opcode{
		Op: protocol.OpStepRun, ID: "charge", Name: "charge",
		Error: &protocol.StepError{Message: "declined", Code: string(domain.RunFailureInternal)}, Retriable: &retriable,
	})
	orch := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{}, Store: store, Registry: store, Runner: runner, Clock: clk, Log: quietLog()})

	if out := drive(t, ctx, orch, "run-1"); out.Kind != orchestrator.Done {
		t.Fatalf("outcome = %v, want Done", out.Kind)
	}
	assertFailedWith(t, ctx, store, domain.RunFailureStepNonRetriable)
}

func TestAnOpcodeTheEngineRefusesSetsTheRunFailureCode(t *testing.T) {
	cases := []struct {
		name string
		op   protocol.Opcode
		want domain.RunFailureCode
	}{
		{"unknown opcode", protocol.Opcode{Op: "Teleport", ID: "jump", Name: "jump"}, domain.RunFailureProtocolViolation},
		{"unknown child workflow", protocol.Opcode{Op: protocol.OpRunWorkflow, ID: "child", Name: "child", ChildName: "missing"}, domain.RunFailureStepFailed},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			clk := fake.NewClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
			store := openSeeded(t, ctx)
			orch := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{}, Store: store, Registry: store, Runner: runnerSending(tc.op), Clock: clk, Log: quietLog()})

			if out := drive(t, ctx, orch, "run-1"); out.Kind != orchestrator.Done {
				t.Fatalf("outcome = %v, want Done", out.Kind)
			}
			assertFailedWith(t, ctx, store, tc.want)
		})
	}
}

type opcodeRunner struct{ ops []protocol.Opcode }

func (r opcodeRunner) Invoke(context.Context, string, string, protocol.InvokeRequest) (protocol.InvokeResult, error) {
	return protocol.InvokeResult{Opcodes: r.ops}, nil
}

func runnerSending(ops ...protocol.Opcode) opcodeRunner { return opcodeRunner{ops: ops} }

func assertFailedWith(t *testing.T, ctx context.Context, store interface {
	GetRun(context.Context, string) (domain.Run, error)
}, want domain.RunFailureCode) {
	t.Helper()
	run, err := store.GetRun(ctx, "run-1")
	if err != nil {
		t.Fatalf("get run: %v", err)
	}
	if run.Status != domain.RunFailed || run.Error == nil || run.Error.Code != string(want) {
		t.Fatalf("run = %s %+v, want failed with code %s", run.Status, run.Error, want)
	}
}

// A workflow missing from every live runner of its app fails
// workflow_not_registered; with no live runner of the app at all it stays no_worker.
func TestNoCapableRunnerPastTheMaxWaitNamesWhy(t *testing.T) {
	cases := []struct {
		name    string
		runners []domain.RunnerRegistration
		want    domain.RunFailureCode
	}{
		{
			name: "a live runner of the app without the workflow",
			runners: []domain.RunnerRegistration{
				{NamespaceID: domain.DefaultNamespaceID, App: "order-app", RunnerID: "r1", URL: "http://r1.invalid/invoke", Workflows: []string{"other.wf"}},
			},
			want: domain.RunFailureWorkflowNotRegistered,
		},
		{
			name: "only another app's runner has the workflow",
			runners: []domain.RunnerRegistration{
				{NamespaceID: domain.DefaultNamespaceID, App: "billing-app", RunnerID: "r1", URL: "http://r1.invalid/invoke", Workflows: []string{"order.created"}},
			},
			want: domain.RunFailureNoWorker,
		},
		{
			name: "no runner at all",
			want: domain.RunFailureNoWorker,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			clk := fake.NewClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
			store := openStore(t, clk)
			seedRunWithoutRunner(t, ctx, store, "run-1")
			for _, reg := range tc.runners {
				if err := store.Register(ctx, reg); err != nil {
					t.Fatalf("register runner: %v", err)
				}
			}
			runner := &flakyRunner{}
			orch := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
				Store: store, Registry: store, Runner: runner, Clock: clk, Log: quietLog(),
				NoRunnerRetryDelay: time.Second, NoRunnerMaxWait: time.Minute,
			})

			if _, err := orch.RunOnce(ctx, "run-1"); err != nil {
				t.Fatalf("first pass: %v", err)
			}
			clk.Advance(time.Minute + time.Second)
			if _, err := orch.RunOnce(ctx, "run-1"); err != nil {
				t.Fatalf("pass past the max wait: %v", err)
			}
			assertFailedWith(t, ctx, store, tc.want)
			if runner.invokes != 0 {
				t.Fatalf("runner invoked %d times, want 0: no runner was capable", runner.invokes)
			}
		})
	}
}

func seedRunWithoutRunner(t *testing.T, ctx context.Context, store *sqlstore.Store, runID string) {
	t.Helper()
	if err := store.RegisterWorkflow(ctx, domain.WorkflowDefinition{
		NamespaceID: domain.DefaultNamespaceID,
		Name:        "order.created", App: "order-app", Retry: domain.DefaultRetryPolicy(),
	}); err != nil {
		t.Fatalf("register workflow: %v", err)
	}
	if _, err := store.CreateRun(ctx, domain.CreateRunInput{
		NamespaceID: domain.DefaultNamespaceID,
		ID:          runID, WorkflowName: "order.created", App: "order-app", Input: json.RawMessage(`{}`),
	}); err != nil {
		t.Fatalf("create run: %v", err)
	}
}
