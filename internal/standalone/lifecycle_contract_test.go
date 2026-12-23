package standalone_test

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/anbturki/durarun/protocol"
)

// Namespace deletion, the limits' current counts and the run events, through the internal contract.

const (
	runSucceededEvent = "workflows/run.succeeded"
	runFailedEvent    = "workflows/run.failed"
	runCancelledEvent = "workflows/run.cancelled"
	runFinishedEvent  = "workflows/run.finished"
	namespaceDeleted  = "namespace_deleted"
	maxReasonLength   = 1000
)

func (e *engineUnderTest) startDelayed(namespace, workflow string) runView {
	e.t.Helper()
	got := e.call(http.MethodPost, nsPath(namespace, "/workflows/"+appName+"/"+workflow+"/runs"), namespace,
		map[string]any{"startAfter": time.Now().Add(time.Hour).UTC().Format(time.RFC3339Nano)})
	var run runView
	got.decode(e.t, &run)
	if got.status != http.StatusCreated {
		e.t.Fatalf("start %s = %d %s", workflow, got.status, got.body)
	}
	return run
}

func (e *engineUnderTest) runStatus(namespace, runID string) string {
	e.t.Helper()
	var run runView
	e.call(http.MethodGet, nsPath(namespace, "/runs/"+runID), namespace, nil).decode(e.t, &run)
	return run.Status
}

func TestBulkCancelStopsRunsOfASuspendedNamespace(t *testing.T) {
	e := newEngineUnderTest(t)
	e.startWorker(namespaceA, protocol.RegisterWorkflow{Name: "later"}, func(protocol.InvokeRequest) protocol.InvokeResult { return done(`null`) })
	run := e.startDelayed(namespaceA, "later")
	if got := e.call(http.MethodPost, nsPath(namespaceA, "/suspend"), namespaceA, map[string]string{"reason": "deleted"}); got.status != http.StatusOK {
		t.Fatalf("suspend = %d %s", got.status, got.body)
	}
	bulk := nsPath(namespaceA, "/runs/bulk_cancel")

	e.expectProblem(e.call(http.MethodPost, bulk, namespaceA, map[string]string{"status": "queued", "reason": strings.Repeat("r", maxReasonLength+1)}),
		http.StatusBadRequest, "bad_request")
	got := e.call(http.MethodPost, bulk, namespaceA, map[string]string{"status": "queued", "reason": namespaceDeleted})
	var outcome struct {
		Matched   int `json:"matched"`
		Cancelled int `json:"cancelled"`
	}
	got.decode(t, &outcome)
	if got.status != http.StatusOK || outcome.Matched != 1 || outcome.Cancelled != 1 {
		t.Fatalf("bulk cancel while suspended = %d %s, want 200 cancelling the one queued run", got.status, got.body)
	}
	if status := e.runStatus(namespaceA, run.ID); status != "cancelled" {
		t.Fatalf("run status = %s, want cancelled", status)
	}
}

func expectEndedWith(t *testing.T, w *worker, reason string) {
	t.Helper()
	select {
	case err := <-w.ended:
		var closed websocket.CloseError
		if !errors.As(err, &closed) || closed.Code != websocket.StatusPolicyViolation || closed.Reason != reason {
			t.Fatalf("socket ended with %v, want 1008 %s", err, reason)
		}
	case <-time.After(settleWait):
		t.Fatalf("socket still open, want it closed with %s", reason)
	}
}

func TestCloseConnectionsWithoutAKeyClosesTheWholeNamespace(t *testing.T) {
	e := newEngineUnderTest(t)
	e.ensureNamespace(namespaceA)
	e.ensureNamespace(namespaceB)
	reg := registration{App: appName, Workflows: []protocol.RegisterWorkflow{{Name: "wf"}}}
	answer := func(protocol.InvokeRequest) protocol.InvokeResult { return done(`null`) }
	reg.Runner = "first"
	first := e.connectWorker(namespaceA, "key-1", reg, answer)
	reg.Runner = "second"
	second := e.connectWorker(namespaceA, "key-2", reg, answer)
	reg.Runner = "elsewhere"
	elsewhere := e.connectWorker(namespaceB, "key-1", reg, answer)
	e.waitWorkflow(namespaceA, "wf")
	e.waitWorkflow(namespaceB, "wf")

	got := e.call(http.MethodPost, nsPath(namespaceA, "/connections/close"), namespaceA, map[string]any{})
	var closed struct {
		Closed int `json:"closed"`
	}
	got.decode(t, &closed)
	if got.status != http.StatusOK || closed.Closed != 2 {
		t.Fatalf("close every connection = %d %s, want 200 closed 2", got.status, got.body)
	}
	expectEndedWith(t, first, "workflows_not_enabled")
	expectEndedWith(t, second, "workflows_not_enabled")
	select {
	case err := <-elsewhere.ended:
		t.Fatalf("another namespace's socket closed: %v", err)
	default:
	}
	if again := e.call(http.MethodPost, nsPath(namespaceA, "/connections/close"), namespaceA, nil); again.status != http.StatusOK {
		t.Fatalf("close with no body = %d %s, want 200", again.status, again.body)
	}
}

type countsView struct {
	QueuedRuns     int `json:"queuedRuns"`
	ConcurrentRuns int `json:"concurrentRuns"`
	Schedules      int `json:"schedules"`
	Connections    int `json:"connections"`
}

func (e *engineUnderTest) counts(namespace string) countsView {
	e.t.Helper()
	got := e.call(http.MethodGet, nsPath(namespace, "/counts"), namespace, nil)
	var view countsView
	got.decode(e.t, &view)
	if got.status != http.StatusOK {
		e.t.Fatalf("counts = %d %s", got.status, got.body)
	}
	return view
}

func TestCountsAreWhatEachLimitMeasures(t *testing.T) {
	e := newEngineUnderTest(t)
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	e.startWorker(namespaceA, protocol.RegisterWorkflow{Name: "hold"}, func(protocol.InvokeRequest) protocol.InvokeResult {
		<-release
		return done(`null`)
	})
	e.ensureNamespace(namespaceB)
	e.startDelayed(namespaceA, "hold")
	if got := e.call(http.MethodPost, nsPath(namespaceA, "/workflows/"+appName+"/hold/runs"), namespaceA, map[string]any{}); got.status != http.StatusCreated {
		t.Fatalf("start = %d %s", got.status, got.body)
	}
	if got := e.call(http.MethodPut, nsPath(namespaceA, "/schedules/"+scheduleID), namespaceA, scheduleBody("hold", "0 9 * * 1-5")); got.status != http.StatusCreated {
		t.Fatalf("schedule = %d %s", got.status, got.body)
	}

	want := countsView{QueuedRuns: 1, ConcurrentRuns: 1, Schedules: 1, Connections: 1}
	deadline := time.Now().Add(settleWait)
	for got := e.counts(namespaceA); got != want; got = e.counts(namespaceA) {
		if time.Now().After(deadline) {
			t.Fatalf("counts = %+v, want %+v", got, want)
		}
		time.Sleep(pollEvery)
	}
	if other := e.counts(namespaceB); other != (countsView{}) {
		t.Fatalf("another namespace's counts = %+v, want zeros", other)
	}
	e.expectProblem(e.call(http.MethodGet, nsPath("ns_missing", "/counts"), "ns_missing", nil), http.StatusNotFound, "not_found")
}

var runEventWatchers = map[string]string{
	"on-succeeded": runSucceededEvent, "on-failed": runFailedEvent, "on-cancelled": runCancelledEvent, "on-finished": runFinishedEvent,
}

type runEventSeen struct {
	name string
	data map[string]any
}

// watchRunEvents registers one watcher per run event and records what each was started by.
func (e *engineUnderTest) watchRunEvents(ns string) func() []runEventSeen {
	e.t.Helper()
	var mu sync.Mutex
	var seen []runEventSeen
	retriable := false
	workflows := []protocol.RegisterWorkflow{onEvent("job", "job/go"), onEvent("fragile", "job/fail"), {Name: "later"}}
	for watcher, event := range runEventWatchers {
		workflows = append(workflows, onEvent(watcher, event))
	}
	e.ensureNamespace(ns)
	e.connectWorker(ns, "key-1", registration{App: appName, Runner: "w", Workflows: workflows}, func(req protocol.InvokeRequest) protocol.InvokeResult {
		switch {
		case runEventWatchers[req.Ctx.Workflow] != "":
			var data map[string]any
			_ = json.Unmarshal(req.Event.Data, &data)
			mu.Lock()
			seen = append(seen, runEventSeen{name: req.Event.Name, data: data})
			mu.Unlock()
		case req.Ctx.Workflow == "fragile":
			return protocol.InvokeResult{Opcodes: []protocol.Opcode{{
				Op: protocol.OpStepRun, ID: protocol.HashStepID("charge"), Name: "charge",
				Error: &protocol.StepError{Message: "card declined"}, Retriable: &retriable,
			}}}
		}
		return done(`"secret output"`)
	})
	for watcher := range runEventWatchers {
		e.waitWorkflow(ns, watcher)
	}
	return func() []runEventSeen {
		mu.Lock()
		defer mu.Unlock()
		return append([]runEventSeen(nil), seen...)
	}
}

func waitSeen(t *testing.T, seen func() []runEventSeen, n int) []runEventSeen {
	t.Helper()
	deadline := time.Now().Add(settleWait)
	for {
		got := seen()
		if len(got) >= n {
			return got
		}
		if time.Now().After(deadline) {
			t.Fatalf("run events seen = %+v, want %d", got, n)
		}
		time.Sleep(pollEvery)
	}
}

func expectRunEvent(t *testing.T, seen []runEventSeen, name, runID, workflow, status, failureCode string) {
	t.Helper()
	for _, s := range seen {
		if s.name != name || s.data["runId"] != runID {
			continue
		}
		want := map[string]any{"runId": runID, "workflow": workflow, "app": appName, "status": status}
		if failureCode != "" {
			want["failureCode"] = failureCode
		}
		if len(s.data) != len(want) {
			t.Fatalf("%s data = %v, want exactly %v (no input or output)", name, s.data, want)
		}
		for k, v := range want {
			if s.data[k] != v {
				t.Fatalf("%s data = %v, want %v", name, s.data, want)
			}
		}
		return
	}
	t.Fatalf("no %s for run %s in %+v", name, runID, seen)
}

func TestEveryTerminalTransitionSendsItsRunEventAndRunFinished(t *testing.T) {
	e := newEngineUnderTest(t)
	seen := e.watchRunEvents(namespaceA)

	succeeded := e.send(namespaceA, eventIn{Name: "job/go", Data: []byte(`{}`)})[0].RunID
	failed := e.send(namespaceA, eventIn{Name: "job/fail", Data: []byte(`{}`)})[0].RunID
	cancelled := e.startDelayed(namespaceA, "later").ID
	if got := e.call(http.MethodPost, nsPath(namespaceA, "/runs/"+cancelled+"/cancel"), namespaceA, nil); got.status != http.StatusOK {
		t.Fatalf("cancel = %d %s", got.status, got.body)
	}

	got := waitSeen(t, seen, 6)
	expectRunEvent(t, got, runSucceededEvent, succeeded, "job", "succeeded", "")
	expectRunEvent(t, got, runFinishedEvent, succeeded, "job", "succeeded", "")
	expectRunEvent(t, got, runFailedEvent, failed, "fragile", "failed", "step_non_retriable")
	expectRunEvent(t, got, runFinishedEvent, failed, "fragile", "failed", "step_non_retriable")
	expectRunEvent(t, got, runCancelledEvent, cancelled, "later", "cancelled", "")
	expectRunEvent(t, got, runFinishedEvent, cancelled, "later", "cancelled", "")
	time.Sleep(heldPass)
	if all := seen(); len(all) != 6 {
		t.Fatalf("run events seen = %+v, want 6: a watcher's own finish starts nothing (the loop guard)", all)
	}
}

func TestABulkCancelSendsRunCancelledForEachRun(t *testing.T) {
	e := newEngineUnderTest(t)
	seen := e.watchRunEvents(namespaceA)
	first, second := e.startDelayed(namespaceA, "later").ID, e.startDelayed(namespaceA, "later").ID
	if got := e.call(http.MethodPost, nsPath(namespaceA, "/runs/bulk_cancel"), namespaceA, map[string]string{"workflow": "later", "reason": namespaceDeleted}); got.status != http.StatusOK {
		t.Fatalf("bulk cancel = %d %s", got.status, got.body)
	}
	got := waitSeen(t, seen, 4)
	expectRunEvent(t, got, runCancelledEvent, first, "later", "cancelled", "")
	expectRunEvent(t, got, runCancelledEvent, second, "later", "cancelled", "")
}

func TestARunExpiredBeforeItsStartSendsRunCancelled(t *testing.T) {
	e := newEngineUnderTest(t)
	seen := e.watchRunEvents(namespaceA)
	got := e.call(http.MethodPost, nsPath(namespaceA, "/workflows/"+appName+"/later/runs"), namespaceA, map[string]any{
		"startAfter": time.Now().Add(time.Second).UTC().Format(time.RFC3339Nano), "ttlSeconds": 1,
	})
	var run runView
	got.decode(t, &run)
	if got.status != http.StatusCreated {
		t.Fatalf("start = %d %s", got.status, got.body)
	}
	expectRunEvent(t, waitSeen(t, seen, 2), runCancelledEvent, run.ID, "later", "cancelled", "")
}
