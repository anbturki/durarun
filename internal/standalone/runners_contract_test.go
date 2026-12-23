package standalone_test

import (
	"net/http"
	"testing"
	"time"

	"github.com/anbturki/durarun/protocol"
)

// GET /runners shows each socket's passes in flight and when it connected.

type runnerView struct {
	RunnerID    string `json:"runnerId"`
	InFlight    int    `json:"inFlight"`
	ConnectedAt string `json:"connectedAt"`
	LastSeenAt  string `json:"lastSeenAt"`
}

func (e *engineUnderTest) runner(namespace, runnerID string) runnerView {
	e.t.Helper()
	got := e.call(http.MethodGet, nsPath(namespace, "/runners"), namespace, nil)
	var page struct {
		Data []runnerView `json:"data"`
	}
	got.decode(e.t, &page)
	for _, rn := range page.Data {
		if rn.RunnerID == runnerID {
			return rn
		}
	}
	e.t.Fatalf("runner %s not listed: %s", runnerID, got.body)
	return runnerView{}
}

func TestRunnersShowThePassesInFlight(t *testing.T) {
	e := newEngineUnderTest(t)
	e.ensureNamespace(namespaceA)
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	e.connectWorker(namespaceA, "key-1", registration{App: appName, Runner: "busy", Workflows: []protocol.RegisterWorkflow{onEvent("held", "held/go")}},
		func(protocol.InvokeRequest) protocol.InvokeResult {
			<-release
			return done(`null`)
		})
	e.waitWorkflow(namespaceA, "held")
	idle := e.runner(namespaceA, "busy")
	if idle.InFlight != 0 || idle.ConnectedAt == "" {
		t.Fatalf("idle runner = %+v, want nothing in flight and a connectedAt", idle)
	}
	e.send(namespaceA, eventIn{Name: "held/go", Data: []byte(`{}`)})
	deadline := time.Now().Add(settleWait)
	for e.runner(namespaceA, "busy").InFlight != 1 {
		if time.Now().After(deadline) {
			t.Fatalf("runner = %+v, want one pass in flight", e.runner(namespaceA, "busy"))
		}
		time.Sleep(pollEvery)
	}
	if busy := e.runner(namespaceA, "busy"); busy.ConnectedAt != idle.ConnectedAt {
		t.Fatalf("connectedAt moved from %s to %s on the same socket", idle.ConnectedAt, busy.ConnectedAt)
	}
}
