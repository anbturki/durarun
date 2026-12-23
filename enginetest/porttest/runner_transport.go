package porttest

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/protocol"
)

// RunnerReply is how a test runner answers one invoke: a status and body in the wire's
// own terms (200 done, 206 opcodes, 500 failed), or Drop to cut the connection instead.
// A function call answers its status alone, with RetryAfter as its Retry-After.
type RunnerReply struct {
	Status     int
	Body       json.RawMessage
	Drop       bool
	RetryAfter time.Duration
}

// RunnerPeerOptions shape one test runner. Reply runs once per invoke, concurrently, and
// may block; it is released when the test ends.
type RunnerPeerOptions struct {
	MaxConcurrency int
	Reply          func(ctx context.Context, req protocol.InvokeRequest) RunnerReply
}

// RunnerPeer is a live test runner reachable through the transport under test.
type RunnerPeer interface {
	Target() domain.ResolvedRunner
	// Drain asks the transport to stop routing new invokes to this runner (runner.drain).
	Drain(t *testing.T)
}

// RunnerTransportHarness is one adapter and a way to start runners it reaches. Expected
// lists the capabilities its kind must declare; their cases run
// even before the adapter declares them, so a missing one is red, never skipped.
type RunnerTransportHarness struct {
	Transport   domain.RunnerTransport
	Expected    []domain.RunnerTransportCapability
	StartRunner func(t *testing.T, opts RunnerPeerOptions) RunnerPeer
	// Kinds is the closed set the adapter's kind is from: domain.RunnerTransportKinds,
	// unless the adapter is an embedder's own kind.
	Kinds []domain.RunnerTransportKind
	// CallStep, set on a transport whose runner is a function called once per run, is the
	// step each call is recorded as: the call's cases run in place of the SDK wire's.
	CallStep string
}

// NewRunnerTransport returns a fresh harness for one test case.
type NewRunnerTransport func(t *testing.T) RunnerTransportHarness

const (
	transportNamespace = "ns-transport"
	invokeWait         = 5 * time.Second
	shortDeadline      = 300 * time.Millisecond
	heldInvokeFor      = 200 * time.Millisecond
	concurrentInvokes  = 3
	// inFlightSettle lets an invoke reach its runner before the next one is sent.
	inFlightSettle = 100 * time.Millisecond
)

// RunRunnerTransportContract runs every RunnerTransport case against the adapter
// newHarness opens.
func RunRunnerTransportContract(t *testing.T, newHarness NewRunnerTransport) {
	t.Run("declares its kind and capabilities from the closed sets", func(t *testing.T) {
		h := newHarness(t)
		kinds := domain.RunnerTransportKinds
		if h.Kinds != nil {
			kinds = h.Kinds
		}
		if !slices.Contains(kinds, h.Transport.Kind()) {
			t.Fatalf("kind %q is not in %v", h.Transport.Kind(), kinds)
		}
		for _, c := range h.Transport.Capabilities() {
			if !slices.Contains(domain.RunnerTransportCapabilities, c) {
				t.Fatalf("capability %q is not in domain.RunnerTransportCapabilities", c)
			}
		}
		for _, c := range h.Expected {
			if !domain.Supports(h.Transport, c) {
				t.Errorf("a %s transport must declare %q", h.Transport.Kind(), c)
			}
		}
	})

	t.Run("is healthy", func(t *testing.T) {
		h := newHarness(t)
		if err := h.Transport.Health(context.Background()); err != nil {
			t.Fatalf("health = %v, want nil", err)
		}
	})

	t.Run("a runner that never answers ends at the caller's deadline", func(t *testing.T) {
		h := newHarness(t)
		peer := h.StartRunner(t, RunnerPeerOptions{Reply: hangingReply})
		ctx, cancel := context.WithTimeout(context.Background(), shortDeadline)
		defer cancel()
		started := time.Now()
		_, err := h.Transport.Invoke(ctx, transportNamespace, peer.Target(), invokeRequest("run-hang"))
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("err = %v, want context.DeadlineExceeded", err)
		}
		if waited := time.Since(started); waited > invokeWait {
			t.Fatalf("invoke returned after %s, want near the %s deadline", waited, shortDeadline)
		}
	})

	if newHarness(t).CallStep != "" {
		runFunctionCallCases(t, newHarness)
		return
	}
	runWireCases(t, newHarness)
}

// runWireCases are the SDK wire's own: a runner answering 200, 206 and 500 with its body.
func runWireCases(t *testing.T, newHarness NewRunnerTransport) {
	t.Run("a 200 reply is a finished pass with its data", func(t *testing.T) {
		h := newHarness(t)
		var seenRun atomic.Value
		peer := h.StartRunner(t, RunnerPeerOptions{Reply: func(_ context.Context, req protocol.InvokeRequest) RunnerReply {
			seenRun.Store(req.Ctx.RunID)
			return RunnerReply{Status: http.StatusOK, Body: json.RawMessage(`{"data":"ok"}`)}
		}})
		res, err := invoke(t, h, peer, "run-done")
		if err != nil {
			t.Fatalf("invoke: %v", err)
		}
		if !res.Done || string(res.Data) != `"ok"` {
			t.Fatalf("result = %+v, want done with data \"ok\"", res)
		}
		if got, _ := seenRun.Load().(string); got != "run-done" {
			t.Fatalf("runner saw run %q, want run-done", got)
		}
	})

	t.Run("a 206 reply parks the pass with its opcodes", func(t *testing.T) {
		h := newHarness(t)
		opcodes := `{"opcodes":[{"op":"Sleep","id":"s1","name":"nap","sleepMs":1000}]}`
		peer := h.StartRunner(t, RunnerPeerOptions{Reply: fixedReply(http.StatusPartialContent, opcodes)})
		res, err := invoke(t, h, peer, "run-park")
		if err != nil {
			t.Fatalf("invoke: %v", err)
		}
		if res.Done || len(res.Opcodes) != 1 || res.Opcodes[0].Op != protocol.OpSleep {
			t.Fatalf("result = %+v, want one Sleep opcode", res)
		}
	})

	t.Run("a 500 reply fails the pass as retriable", func(t *testing.T) {
		h := newHarness(t)
		peer := h.StartRunner(t, RunnerPeerOptions{Reply: fixedReply(http.StatusInternalServerError, `{"logs":[]}`)})
		_, err := invoke(t, h, peer, "run-500")
		var retriable interface{ Retriable() bool }
		if !errors.As(err, &retriable) || !retriable.Retriable() {
			t.Fatalf("err = %v, want a retriable runner error", err)
		}
	})

	t.Run("a reply above the frame cap fails the pass as output_too_large", func(t *testing.T) {
		h := newHarness(t)
		peer := h.StartRunner(t, RunnerPeerOptions{Reply: fixedReply(http.StatusOK, `{"data":`+oversizeJSONString()+`}`)})
		_, err := invoke(t, h, peer, "run-big")
		var tooLarge *domain.OutputTooLargeError
		if !errors.As(err, &tooLarge) || tooLarge.Step != "" {
			t.Fatalf("err = %v, want an output too large error naming no step", err)
		}
	})

	t.Run("a step output above the frame cap names its step and spares the other passes", func(t *testing.T) {
		h := newHarness(t)
		release := make(chan struct{})
		big := `{"opcodes":[{"op":"step.run","id":"` + protocol.HashStepID("big") + `","name":"big","data":` + oversizeJSONString() + `}]}`
		peer := h.StartRunner(t, RunnerPeerOptions{Reply: func(ctx context.Context, req protocol.InvokeRequest) RunnerReply {
			if req.Ctx.RunID == "run-big" {
				return RunnerReply{Status: http.StatusPartialContent, Body: json.RawMessage(big)}
			}
			select {
			case <-release:
			case <-ctx.Done():
			}
			return RunnerReply{Status: http.StatusOK, Body: json.RawMessage(`{"data":null}`)}
		}})
		other := make(chan error, 1)
		go func() {
			_, err := invoke(t, h, peer, "run-other")
			other <- err
		}()
		time.Sleep(inFlightSettle)
		_, err := invoke(t, h, peer, "run-big")
		close(release)
		var tooLarge *domain.OutputTooLargeError
		if !errors.As(err, &tooLarge) || tooLarge.Step != "big" {
			t.Fatalf("err = %v, want an output too large error naming step big", err)
		}
		otherErr := <-other
		if errors.As(otherErr, &tooLarge) || (otherErr != nil && !errors.Is(otherErr, domain.ErrRunnerUnreachable)) {
			t.Fatalf("the other pass = %v, want it answered or failed as an unreachable runner", otherErr)
		}
	})

	t.Run("a connection dropped mid-invoke fails the pass", func(t *testing.T) {
		h := newHarness(t)
		peer := h.StartRunner(t, RunnerPeerOptions{Reply: func(context.Context, protocol.InvokeRequest) RunnerReply {
			return RunnerReply{Drop: true}
		}})
		if _, err := invoke(t, h, peer, "run-drop"); err == nil {
			t.Fatal("invoke returned no error after the runner dropped its connection")
		}
	})

	t.Run("a draining runner finishes in-flight invokes and takes no new one", func(t *testing.T) {
		h := newHarness(t)
		requireCase(t, h, domain.RunnerTransportCapabilityDrain)
		release := make(chan struct{})
		peer := h.StartRunner(t, RunnerPeerOptions{Reply: func(ctx context.Context, _ protocol.InvokeRequest) RunnerReply {
			select {
			case <-release:
			case <-ctx.Done():
			}
			return RunnerReply{Status: http.StatusOK, Body: json.RawMessage(`{"data":"finished"}`)}
		}})
		inFlight := make(chan error, 1)
		go func() {
			_, err := invoke(t, h, peer, "run-in-flight")
			inFlight <- err
		}()
		time.Sleep(heldInvokeFor)
		peer.Drain(t)
		time.Sleep(heldInvokeFor)

		_, err := invoke(t, h, peer, "run-after-drain")
		if !errors.Is(err, domain.ErrRunnerUnreachable) {
			t.Errorf("invoke after drain: err = %v, want domain.ErrRunnerUnreachable", err)
		}
		close(release)
		select {
		case err := <-inFlight:
			if err != nil {
				t.Fatalf("in-flight invoke failed across the drain: %v", err)
			}
		case <-time.After(invokeWait):
			t.Fatal("in-flight invoke never finished after the drain")
		}
	})

	t.Run("maxConcurrency bounds the invokes in flight on one runner", func(t *testing.T) {
		h := newHarness(t)
		requireCase(t, h, domain.RunnerTransportCapabilityWorkerConcurrency)
		var mu sync.Mutex
		current, peak := 0, 0
		peer := h.StartRunner(t, RunnerPeerOptions{MaxConcurrency: 1, Reply: func(context.Context, protocol.InvokeRequest) RunnerReply {
			mu.Lock()
			current++
			peak = max(peak, current)
			mu.Unlock()
			time.Sleep(heldInvokeFor)
			mu.Lock()
			current--
			mu.Unlock()
			return RunnerReply{Status: http.StatusOK, Body: json.RawMessage(`{"data":null}`)}
		}})
		var wg sync.WaitGroup
		errs := make(chan error, concurrentInvokes)
		for range concurrentInvokes {
			wg.Go(func() {
				_, err := invoke(t, h, peer, "run-bounded")
				errs <- err
			})
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			if err != nil {
				t.Fatalf("bounded invoke failed: %v", err)
			}
		}
		mu.Lock()
		defer mu.Unlock()
		if peak != 1 {
			t.Fatalf("peak invokes in flight = %d, want 1 (the runner's maxConcurrency)", peak)
		}
	})
}

// requireCase skips a capability case only when the adapter neither declares it nor is
// expected to, so an expected capability is tested before it is declared.
func requireCase(t *testing.T, h RunnerTransportHarness, c domain.RunnerTransportCapability) {
	t.Helper()
	if !domain.Supports(h.Transport, c) && !slices.Contains(h.Expected, c) {
		t.Skipf("a %s transport does not offer %q", h.Transport.Kind(), c)
	}
}

func invoke(t *testing.T, h RunnerTransportHarness, peer RunnerPeer, runID string) (protocol.InvokeResult, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), invokeWait)
	defer cancel()
	return h.Transport.Invoke(ctx, transportNamespace, peer.Target(), invokeRequest(runID))
}

func invokeRequest(runID string) protocol.InvokeRequest {
	var req protocol.InvokeRequest
	req.Ctx.RunID = runID
	return req
}

// oversizeJSONString is a JSON string whose bytes alone pass protocol.MaxMessageBytes.
func oversizeJSONString() string {
	data, _ := json.Marshal(strings.Repeat("x", protocol.MaxMessageBytes))
	return string(data)
}

func fixedReply(status int, body string) func(context.Context, protocol.InvokeRequest) RunnerReply {
	return func(context.Context, protocol.InvokeRequest) RunnerReply {
		return RunnerReply{Status: status, Body: json.RawMessage(body)}
	}
}

func hangingReply(ctx context.Context, _ protocol.InvokeRequest) RunnerReply {
	<-ctx.Done()
	return RunnerReply{Drop: true}
}
