package porttest

import (
	"context"
	"encoding/json"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anbturki/durarun/protocol"
)

// functionRetryAfter is the wait a busy function asks for in the call cases.
const functionRetryAfter = 2 * time.Second

// runFunctionCallCases hold a function-call transport to one durable step per run: the call
// is the run's invoke step, its answer decides the step, and a recorded step is never
// called again.
func runFunctionCallCases(t *testing.T, newHarness NewRunnerTransport) {
	t.Run("a 2xx answer records the call's step with its status, never the body", func(t *testing.T) {
		h := newHarness(t)
		peer := h.StartRunner(t, RunnerPeerOptions{Reply: fixedReply(http.StatusAccepted, `{"secret":"never kept"}`)})
		op := onlyStep(t, h, peer, "run-ok")
		if op.Error != nil || string(op.Data) != `{"status":202}` {
			t.Fatalf("step = %+v, want completed with its status alone", op)
		}
	})

	t.Run("a 503 with Retry-After is a retried step that waits it", func(t *testing.T) {
		h := newHarness(t)
		peer := h.StartRunner(t, RunnerPeerOptions{Reply: func(context.Context, protocol.InvokeRequest) RunnerReply {
			return RunnerReply{Status: http.StatusServiceUnavailable, RetryAfter: functionRetryAfter}
		}})
		op := onlyStep(t, h, peer, "run-busy")
		isRetriedAfter := op.Error != nil && op.Retriable == nil && op.RetryAfterMs != nil && *op.RetryAfterMs == functionRetryAfter.Milliseconds()
		if !isRetriedAfter {
			t.Fatalf("step = %+v, want a retried error waiting %s", op, functionRetryAfter)
		}
	})

	t.Run("a refusal fails the step for good", func(t *testing.T) {
		h := newHarness(t)
		peer := h.StartRunner(t, RunnerPeerOptions{Reply: fixedReply(http.StatusConflict, "")})
		op := onlyStep(t, h, peer, "run-refused")
		if op.Error == nil || op.Retriable == nil || *op.Retriable {
			t.Fatalf("step = %+v, want a non-retriable error", op)
		}
	})

	t.Run("a call that got no answer is a retried step", func(t *testing.T) {
		h := newHarness(t)
		peer := h.StartRunner(t, RunnerPeerOptions{Reply: func(context.Context, protocol.InvokeRequest) RunnerReply {
			return RunnerReply{Drop: true}
		}})
		op := onlyStep(t, h, peer, "run-dropped")
		if op.Error == nil || op.Retriable != nil {
			t.Fatalf("step = %+v, want a retried error", op)
		}
	})

	t.Run("a recorded call finishes the run without calling again", func(t *testing.T) {
		h := newHarness(t)
		var calls atomic.Int32
		peer := h.StartRunner(t, RunnerPeerOptions{Reply: func(context.Context, protocol.InvokeRequest) RunnerReply {
			calls.Add(1)
			return RunnerReply{Status: http.StatusOK}
		}})
		req := invokeRequest("run-recorded")
		req.Steps = map[string]protocol.StepMemo{
			protocol.HashStepID(h.CallStep): {Data: json.RawMessage(`{"status":200}`)},
		}
		ctx, cancel := context.WithTimeout(context.Background(), invokeWait)
		defer cancel()
		res, err := h.Transport.Invoke(ctx, transportNamespace, peer.Target(), req)
		if err != nil || !res.Done || calls.Load() != 0 {
			t.Fatalf("result = %+v, err = %v, calls = %d; want done with no call", res, err, calls.Load())
		}
	})
}

// onlyStep invokes once and answers the one step opcode the pass must hold: the call's.
func onlyStep(t *testing.T, h RunnerTransportHarness, peer RunnerPeer, runID string) protocol.Opcode {
	t.Helper()
	res, err := invoke(t, h, peer, runID)
	if err != nil {
		t.Fatalf("invoke: %v", err)
	}
	if res.Done || len(res.Opcodes) != 1 {
		t.Fatalf("result = %+v, want one step opcode", res)
	}
	op := res.Opcodes[0]
	if op.Op != protocol.OpStepRun || op.Name != h.CallStep {
		t.Fatalf("opcode = %+v, want the %s step", op, h.CallStep)
	}
	return op
}
