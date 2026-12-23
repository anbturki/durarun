package standalone_test

import (
	"encoding/json"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/anbturki/durarun/protocol"
)

// A step whose output is above the connection's message cap fails non-retriably with
// output_too_large instead of the pass retrying as a dropped
// socket forever.

type stepView struct {
	Name    string `json:"name"`
	Status  string `json:"status"`
	Kind    string `json:"kind"`
	BuildID string `json:"buildId"`
}

func (e *engineUnderTest) steps(namespace, runID string) []stepView {
	e.t.Helper()
	got := e.call(http.MethodGet, nsPath(namespace, "/runs/"+runID+"/steps"), namespace, nil)
	if got.status != http.StatusOK {
		e.t.Fatalf("GET steps = %d %s", got.status, got.body)
	}
	var page struct {
		Data []stepView `json:"data"`
	}
	got.decode(e.t, &page)
	return page.Data
}

func TestAStepOutputAboveTheMessageCapFailsTheStep(t *testing.T) {
	e := newEngineUnderTest(t)
	e.ensureNamespace(namespaceA)
	var passes atomic.Int32
	huge, _ := json.Marshal(strings.Repeat("x", 2*protocol.MaxMessageBytes))
	e.connectWorker(namespaceA, "key-1", registration{App: appName, Runner: "w", Workflows: []protocol.RegisterWorkflow{onEvent("big", "big/go")}},
		func(protocol.InvokeRequest) protocol.InvokeResult {
			passes.Add(1)
			return protocol.InvokeResult{Opcodes: []protocol.Opcode{stepRun("big-output", string(huge))}}
		})
	e.waitWorkflow(namespaceA, "big")
	e.send(namespaceA, eventIn{Name: "big/go", Data: []byte(`{}`)})

	if code := e.failureCode(namespaceA, "big"); code != "output_too_large" {
		t.Fatalf("failure code = %q, want output_too_large", code)
	}
	run := e.runs(namespaceA, "big")[0]
	got := e.steps(namespaceA, run.ID)
	if len(got) != 1 || got[0].Name != "big-output" || got[0].Status != "failed" {
		t.Fatalf("steps = %+v, want big-output failed", got)
	}
	if n := passes.Load(); n != 1 {
		t.Fatalf("the step ran %d times, want once: output_too_large is not retried", n)
	}
}

// An oversize result is read to its end and dropped, never cutting the socket: the step it
// answers fails output_too_large, and another invoke in flight on the same socket still
// completes.
func TestAnOversizeResultLeavesTheSocketAndItsOtherInvokes(t *testing.T) {
	e := newEngineUnderTest(t)
	e.ensureNamespace(namespaceA)
	huge, _ := json.Marshal(strings.Repeat("x", 2*protocol.MaxMessageBytes))
	release := make(chan struct{})
	var smallPasses atomic.Int32
	w := e.connectWorker(namespaceA, "key-1", registration{App: appName, Runner: "w", Workflows: []protocol.RegisterWorkflow{
		onEvent("big", "big/go"), onEvent("small", "small/go"),
	}}, func(req protocol.InvokeRequest) protocol.InvokeResult {
		if req.Event.Name == "big/go" {
			return protocol.InvokeResult{Opcodes: []protocol.Opcode{stepRun("big-output", string(huge))}}
		}
		smallPasses.Add(1)
		<-release
		return done(`"small"`)
	})
	e.waitWorkflow(namespaceA, "big")
	e.waitWorkflow(namespaceA, "small")
	e.send(namespaceA, eventIn{Name: "small/go", Data: []byte(`{}`)})
	e.waitRuns(namespaceA, "small", "the small run in flight", func(r []runView) bool { return countStatus(r, "running") == 1 })
	e.send(namespaceA, eventIn{Name: "big/go", Data: []byte(`{}`)})

	if code := e.failureCode(namespaceA, "big"); code != "output_too_large" {
		t.Fatalf("failure code = %q, want output_too_large", code)
	}
	close(release)
	e.waitRuns(namespaceA, "small", "the small run done on the same socket", func(r []runView) bool { return countStatus(r, "succeeded") == 1 })
	if n := smallPasses.Load(); n != 1 {
		t.Fatalf("the small run took %d passes, want one: its invoke was not cut", n)
	}
	select {
	case err := <-w.ended:
		t.Fatalf("the worker's socket closed: %v", err)
	default:
	}
	if n := e.counts(namespaceA).Connections; n != 1 {
		t.Fatalf("connections = %d, want the one socket still up", n)
	}
}
