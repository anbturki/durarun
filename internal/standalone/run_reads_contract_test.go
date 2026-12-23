package standalone_test

import (
	"net/http"
	"net/url"
	"testing"
	"time"

	"github.com/anbturki/durarun/protocol"
)

// Pause and resume a run, its logs, the event log and each step's kind, through the
// internal contract.

const (
	pauseStep   = "hold"
	pausedRun   = "paused"
	queuedRun   = "queued"
	waitingRun  = "waiting"
	pausedEvent = "pause/start"
)

func (e *engineUnderTest) control(namespace, runID, action string) response {
	e.t.Helper()
	return e.call(http.MethodPost, nsPath(namespace, "/runs/"+runID+"/"+action), namespace, nil)
}

func (e *engineUnderTest) expectRunStatus(got response, want string) {
	e.t.Helper()
	var run runView
	got.decode(e.t, &run)
	if got.status != http.StatusOK || run.Status != want {
		e.t.Fatalf("answer = %d %s, want 200 with a %s run", got.status, got.body, want)
	}
}

func TestAPausedRunHoldsUntilItIsResumed(t *testing.T) {
	e := newEngineUnderTest(t)
	e.startWorker(namespaceA, onEvent("holder", pausedEvent), sleepThenDone(pauseStep, longSleepMs))
	e.ensureNamespace(namespaceB)
	runID := e.send(namespaceA, eventIn{Name: pausedEvent, Data: []byte(`{}`)})[0].RunID
	e.waitStep(namespaceA, runID, pauseStep, "waiting")

	e.expectRunStatus(e.control(namespaceA, runID, "pause"), pausedRun)
	e.expectRunStatus(e.control(namespaceA, runID, "pause"), pausedRun)
	for _, action := range []string{"pause", "resume"} {
		e.expectProblem(e.control(namespaceB, runID, action), http.StatusNotFound, "workflow_run_not_found")
	}

	suspend := e.call(http.MethodPost, nsPath(namespaceA, "/suspend"), namespaceA, map[string]string{"reason": "disabled"})
	if suspend.status != http.StatusOK {
		t.Fatalf("suspend = %d %s", suspend.status, suspend.body)
	}
	e.expectProblem(e.control(namespaceA, runID, "resume"), http.StatusConflict, "workflows_suspended")
	if got := e.call(http.MethodPost, nsPath(namespaceA, "/resume"), namespaceA, nil); got.status != http.StatusOK {
		t.Fatalf("resume namespace = %d %s", got.status, got.body)
	}

	e.expectRunStatus(e.control(namespaceA, runID, "resume"), waitingRun)
	e.expectProblem(e.control(namespaceA, runID, "resume"), http.StatusConflict, "workflow_run_not_paused")
	e.waitStep(namespaceA, runID, pauseStep, "waiting")
	if got := e.control(namespaceA, runID, "cancel"); got.status != http.StatusOK {
		t.Fatalf("cancel = %d %s", got.status, got.body)
	}
	e.expectProblem(e.control(namespaceA, runID, "pause"), http.StatusConflict, "workflow_run_finished")
}

func TestARunPausedWhileWaitingResumesToWaitingAndTheEventWakesIt(t *testing.T) {
	e := newEngineUnderTest(t)
	e.startWorker(namespaceA, onEvent("approver", "approve/start"), func(req protocol.InvokeRequest) protocol.InvokeResult {
		if memoized(req, "approved") {
			return done(`"approved"`)
		}
		return protocol.InvokeResult{Opcodes: []protocol.Opcode{{
			Op: protocol.OpWaitForEvent, ID: protocol.HashStepID("approved"), Name: "approved",
			EventName: "approve/given", TimeoutMs: longSleepMs,
		}}}
	})
	runID := e.send(namespaceA, eventIn{Name: "approve/start", Data: []byte(`{}`)})[0].RunID
	e.waitRuns(namespaceA, "approver", "the run waiting", func(r []runView) bool { return countStatus(r, waitingRun) == 1 })

	e.expectRunStatus(e.control(namespaceA, runID, "pause"), pausedRun)
	e.expectRunStatus(e.control(namespaceA, runID, "resume"), waitingRun)
	time.Sleep(heldPass)
	if got := e.runStatus(namespaceA, runID); got != waitingRun {
		t.Fatalf("resumed run = %q, want waiting", got)
	}
	if got := e.counts(namespaceA).QueuedRuns; got != 0 {
		t.Fatalf("queued runs = %d, want 0: a waiting run is not queued", got)
	}
	e.waitStep(namespaceA, runID, "approved", "waiting")

	e.send(namespaceA, eventIn{Name: "approve/given", Data: []byte(`{}`)})
	e.waitRuns(namespaceA, "approver", "the event woke the run", func(r []runView) bool { return countStatus(r, "succeeded") == 1 })
}

func TestEachStepCarriesTheKindOfItsOpcode(t *testing.T) {
	e := newEngineUnderTest(t)
	handle := func(req protocol.InvokeRequest) protocol.InvokeResult {
		switch {
		case !memoized(req, "charge"):
			return protocol.InvokeResult{Opcodes: []protocol.Opcode{stepRun("charge", `1`)}}
		case !memoized(req, "nap"):
			return protocol.InvokeResult{Opcodes: []protocol.Opcode{{Op: protocol.OpSleep, ID: protocol.HashStepID("nap"), Name: "nap", SleepMs: shortSleepMs}}}
		case !memoized(req, "notify"):
			return protocol.InvokeResult{Opcodes: []protocol.Opcode{{Op: protocol.OpEmit, ID: protocol.HashStepID("notify"), Name: "notify", EventName: "kinds/notified"}}}
		}
		return done(`null`)
	}
	e.startWorker(namespaceA, onEvent("kinds", "kinds/start"), handle)
	runID := e.send(namespaceA, eventIn{Name: "kinds/start", Data: []byte(`{}`)})[0].RunID
	e.waitRuns(namespaceA, "kinds", "the run finished", func(r []runView) bool { return countStatus(r, "succeeded") == 1 })

	want := map[string]string{"charge": "run", "nap": "sleep", "notify": "emit"}
	steps := e.steps(namespaceA, runID)
	if len(steps) != len(want) {
		t.Fatalf("steps = %+v", steps)
	}
	for _, st := range steps {
		if st.Kind != want[st.Name] {
			t.Errorf("step %s kind = %q, want %q", st.Name, st.Kind, want[st.Name])
		}
	}
}

type logView struct {
	Seq     int64  `json:"seq"`
	Level   string `json:"level"`
	Message string `json:"message"`
	Scope   string `json:"scope"`
}

type page[T any] struct {
	Data       []T     `json:"data"`
	NextCursor *string `json:"nextCursor"`
}

func readPage[T any](e *engineUnderTest, namespace, path string) page[T] {
	e.t.Helper()
	got := e.call(http.MethodGet, nsPath(namespace, path), namespace, nil)
	if got.status != http.StatusOK {
		e.t.Fatalf("GET %s = %d %s", path, got.status, got.body)
	}
	var p page[T]
	got.decode(e.t, &p)
	return p
}

func TestARunsLogsReadNewestFirstAPageAtATime(t *testing.T) {
	e := newEngineUnderTest(t)
	logged := func(protocol.InvokeRequest) protocol.InvokeResult {
		res := done(`"ok"`)
		res.Logs = []protocol.LogLine{
			{Level: "info", Message: "first", Scope: "@root", Index: 0},
			{Level: "warn", Message: "second", Scope: "@root", Index: 1},
			{Level: "error", Message: "third", Scope: "@root", Index: 2},
		}
		return res
	}
	e.startWorker(namespaceA, onEvent("logger", "logs/start"), logged)
	e.ensureNamespace(namespaceB)
	runID := e.send(namespaceA, eventIn{Name: "logs/start", Data: []byte(`{}`)})[0].RunID
	e.waitRuns(namespaceA, "logger", "the run finished", func(r []runView) bool { return countStatus(r, "succeeded") == 1 })

	first := readPage[logView](e, namespaceA, "/runs/"+runID+"/logs?limit=2")
	if len(first.Data) != 2 || first.Data[0].Message != "third" || first.Data[1].Message != "second" || first.NextCursor == nil {
		t.Fatalf("first page = %+v", first)
	}
	rest := readPage[logView](e, namespaceA, "/runs/"+runID+"/logs?limit=2&cursor="+url.QueryEscape(*first.NextCursor))
	if len(rest.Data) != 1 || rest.Data[0].Message != "first" || rest.Data[0].Level != "info" || rest.NextCursor != nil {
		t.Fatalf("last page = %+v", rest)
	}
	e.expectProblem(e.call(http.MethodGet, nsPath(namespaceB, "/runs/"+runID+"/logs"), namespaceB, nil), http.StatusNotFound, "workflow_run_not_found")
	e.expectProblem(e.call(http.MethodGet, nsPath(namespaceA, "/runs/"+runID+"/logs?cursor=x"), namespaceA, nil), http.StatusBadRequest, "cursor_invalid")
}

type eventLogView struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	Source    string `json:"source"`
	Triggered []struct {
		Workflow string `json:"workflow"`
		RunID    string `json:"runId"`
	} `json:"triggered"`
}

func TestTheEventLogListsEventsWithTheRunsTheyStarted(t *testing.T) {
	e := newEngineUnderTest(t)
	e.startWorker(namespaceA, onEvent("fulfil", "order/paid"), func(protocol.InvokeRequest) protocol.InvokeResult { return done(`null`) })
	e.ensureNamespace(namespaceB)
	sent := e.send(namespaceA,
		eventIn{Name: "order/paid", Data: []byte(`{"n":1}`)},
		eventIn{Name: "order/viewed", Data: []byte(`{"n":2}`)},
		eventIn{Name: "order/paid", Data: []byte(`{"n":3}`)},
	)
	e.send(namespaceB, eventIn{Name: "order/paid", Data: []byte(`{}`)})

	all := readPage[eventLogView](e, namespaceA, "/events")
	if len(all.Data) != 3 || all.NextCursor != nil {
		t.Fatalf("events = %+v", all)
	}
	paid := readPage[eventLogView](e, namespaceA, "/events?name=order/paid&source=api&limit=1")
	if len(paid.Data) != 1 || paid.NextCursor == nil || paid.Data[0].Source != "api" {
		t.Fatalf("first paid page = %+v", paid)
	}
	older := readPage[eventLogView](e, namespaceA, "/events?name=order/paid&source=api&limit=1&cursor="+url.QueryEscape(*paid.NextCursor))
	if len(older.Data) != 1 || older.NextCursor != nil || older.Data[0].ID == paid.Data[0].ID {
		t.Fatalf("second paid page = %+v", older)
	}
	if none := readPage[eventLogView](e, namespaceA, "/events?source=webhook"); len(none.Data) != 0 {
		t.Fatalf("webhook events = %+v", none)
	}

	got := e.call(http.MethodGet, nsPath(namespaceA, "/events/"+sent[0].EventID), namespaceA, nil)
	var event eventLogView
	got.decode(t, &event)
	if got.status != http.StatusOK || event.Name != "order/paid" || len(event.Triggered) != 1 || event.Triggered[0].RunID != sent[0].RunID {
		t.Fatalf("event = %d %s, want the run %s it started", got.status, got.body, sent[0].RunID)
	}
	e.expectProblem(e.call(http.MethodGet, nsPath(namespaceB, "/events/"+sent[0].EventID), namespaceB, nil), http.StatusNotFound, "not_found")
	e.expectProblem(e.call(http.MethodGet, nsPath(namespaceA, "/events?until=tomorrow"), namespaceA, nil), http.StatusBadRequest, "bad_request")
}
