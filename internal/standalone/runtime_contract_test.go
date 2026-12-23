package standalone_test

import (
	"encoding/json"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/anbturki/durarun/protocol"
)

// The runtime behaviours, reached only through the internal contract and the connect
// listener.

const (
	longSleepMs  = 60_000
	shortSleepMs = 300
	heldPass     = 300 * time.Millisecond
)

func sleepThenDone(step string, sleepMs int64) invokeHandler {
	return func(req protocol.InvokeRequest) protocol.InvokeResult {
		if memoized(req, step) {
			return done(`"woke"`)
		}
		return protocol.InvokeResult{Opcodes: []protocol.Opcode{
			{Op: protocol.OpSleep, ID: protocol.HashStepID(step), Name: step, SleepMs: sleepMs},
		}}
	}
}

func (e *engineUnderTest) startWorker(ns string, wf protocol.RegisterWorkflow, handle invokeHandler) {
	e.t.Helper()
	e.ensureNamespace(ns)
	e.connectWorker(ns, "key-1", registration{App: appName, Runner: "w-" + wf.Name, Workflows: []protocol.RegisterWorkflow{wf}}, handle)
	e.waitWorkflow(ns, wf.Name)
}

func onEvent(name, event string) protocol.RegisterWorkflow {
	return protocol.RegisterWorkflow{Name: name, Triggers: []protocol.Trigger{{Event: event}}}
}

func TestSleepResumesTheRun(t *testing.T) {
	e := newEngineUnderTest(t)
	e.startWorker(namespaceA, onEvent("napper", "nap/start"), sleepThenDone("nap", shortSleepMs))
	e.send(namespaceA, eventIn{Name: "nap/start", Data: []byte(`{}`)})
	e.waitRuns(namespaceA, "napper", "the run woke and finished", func(r []runView) bool { return countStatus(r, "succeeded") == 1 })
}

func TestStartRunThroughTheInternalContract(t *testing.T) {
	e := newEngineUnderTest(t)
	e.startWorker(namespaceA, protocol.RegisterWorkflow{Name: "manual"}, func(protocol.InvokeRequest) protocol.InvokeResult { return done(`"ran"`) })
	got := e.call(http.MethodPost, nsPath(namespaceA, "/workflows/"+appName+"/manual/runs"), namespaceA, map[string]any{"input": map[string]any{"a": 1}})
	var run runView
	got.decode(t, &run)
	if (got.status != http.StatusCreated && got.status != http.StatusAccepted) || run.ID == "" {
		t.Fatalf("start = %d %s, want a run", got.status, got.body)
	}
	runs := e.waitRuns(namespaceA, "manual", "the started run finished", func(r []runView) bool { return countStatus(r, "succeeded") == 1 })
	if runs[0].TriggerKind != "manual" {
		t.Fatalf("trigger kind = %q, want manual", runs[0].TriggerKind)
	}
}

func TestEventDedupeIDStartsOneRun(t *testing.T) {
	e := newEngineUnderTest(t)
	e.startWorker(namespaceA, onEvent("on-order", "order/created"), func(protocol.InvokeRequest) protocol.InvokeResult { return done(`null`) })
	first := e.send(namespaceA,
		eventIn{Name: "order/created", DedupeID: "evt-1", Data: []byte(`{"n":1}`)},
		eventIn{Name: "order/created", DedupeID: "evt-1", Data: []byte(`{"n":2}`)},
	)
	again := e.send(namespaceA, eventIn{Name: "order/created", DedupeID: "evt-1", Data: []byte(`{"n":3}`)})
	if !first[1].Deduped || !again[0].Deduped {
		t.Fatalf("outcomes = %+v then %+v, want the repeats deduped", first, again)
	}
	e.waitRuns(namespaceA, "on-order", "one run", func(r []runView) bool { return len(r) == 1 && countStatus(r, "succeeded") == 1 })
}

func TestEmitWithDedupeStartsOneDownstreamRun(t *testing.T) {
	e := newEngineUnderTest(t)
	e.ensureNamespace(namespaceA)
	emitter := func(req protocol.InvokeRequest) protocol.InvokeResult {
		if memoized(req, "ship") {
			return done(`null`)
		}
		return protocol.InvokeResult{Opcodes: []protocol.Opcode{{
			Op: protocol.OpEmit, ID: protocol.HashStepID("ship"), Name: "ship",
			EventName: "order/ship", DedupeID: "ship-1", Data: json.RawMessage(`{"orderId":"A1"}`),
		}}}
	}
	reg := registration{App: appName, Runner: "w", Workflows: []protocol.RegisterWorkflow{onEvent("emitter", "order/created"), onEvent("shipper", "order/ship")}}
	e.connectWorker(namespaceA, "key-1", reg, func(req protocol.InvokeRequest) protocol.InvokeResult {
		if req.Ctx.Workflow == "emitter" {
			return emitter(req)
		}
		return done(`"shipped"`)
	})
	e.waitWorkflow(namespaceA, "shipper")
	e.send(namespaceA, eventIn{Name: "order/created", Data: []byte(`{}`)}, eventIn{Name: "order/created", Data: []byte(`{}`)})
	e.waitRuns(namespaceA, "emitter", "both emitters finished", func(r []runView) bool { return countStatus(r, "succeeded") == 2 })
	time.Sleep(heldPass)
	e.waitRuns(namespaceA, "shipper", "one shipper run", func(r []runView) bool { return len(r) == 1 })
}

func TestWorkflowIdempotencyKeyStartsOneRun(t *testing.T) {
	e := newEngineUnderTest(t)
	wf := onEvent("idempotent", "order/paid")
	wf.Idempotency = &protocol.IdempotencyConfig{Key: "orderId"}
	e.startWorker(namespaceA, wf, func(protocol.InvokeRequest) protocol.InvokeResult { return done(`null`) })
	e.send(namespaceA, eventIn{Name: "order/paid", Data: []byte(`{"orderId":"A1"}`)})
	e.send(namespaceA, eventIn{Name: "order/paid", Data: []byte(`{"orderId":"A1"}`)})
	e.send(namespaceA, eventIn{Name: "order/paid", Data: []byte(`{"orderId":"B2"}`)})
	e.waitRuns(namespaceA, "idempotent", "one run per order", func(r []runView) bool { return len(r) == 2 && countStatus(r, "succeeded") == 2 })
}

func TestSingletonSkipDropsTheSecondRun(t *testing.T) {
	e := newEngineUnderTest(t)
	wf := onEvent("single", "job/start")
	wf.Singleton = &protocol.SingletonConfig{Mode: "skip"}
	e.startWorker(namespaceA, wf, sleepThenDone("nap", longSleepMs))
	e.send(namespaceA, eventIn{Name: "job/start", Data: []byte(`{}`)})
	e.waitRuns(namespaceA, "single", "the first run sleeping", func(r []runView) bool { return countStatus(r, "waiting") == 1 })
	second := e.send(namespaceA, eventIn{Name: "job/start", Data: []byte(`{}`)})
	if !second[0].Skipped {
		t.Fatalf("second outcome = %+v, want skipped", second[0])
	}
	if runs := e.runs(namespaceA, "single"); len(runs) != 1 {
		t.Fatalf("runs = %+v, want only the first", runs)
	}
}

func TestSingletonCancelReplacesTheRunningRun(t *testing.T) {
	e := newEngineUnderTest(t)
	wf := onEvent("latest", "job/start")
	wf.Singleton = &protocol.SingletonConfig{Mode: "cancel"}
	e.startWorker(namespaceA, wf, sleepThenDone("nap", longSleepMs))
	e.send(namespaceA, eventIn{Name: "job/start", Data: []byte(`{}`)})
	e.waitRuns(namespaceA, "latest", "the first run sleeping", func(r []runView) bool { return countStatus(r, "waiting") == 1 })
	e.send(namespaceA, eventIn{Name: "job/start", Data: []byte(`{}`)})
	e.waitRuns(namespaceA, "latest", "the first cancelled, the second running", func(r []runView) bool {
		return len(r) == 2 && countStatus(r, "cancelled") == 1
	})
}

func TestConcurrencyKeyBoundsRunsPerKey(t *testing.T) {
	e := newEngineUnderTest(t)
	wf := onEvent("per-user", "user/job")
	wf.Concurrency = &protocol.ConcurrencyConfig{Limit: 1, Key: "user"}
	var mu sync.Mutex
	inFlight, peak := map[string]int{}, map[string]int{}
	peakAll := 0
	u2Started := make(chan struct{})
	e.startWorker(namespaceA, wf, func(req protocol.InvokeRequest) protocol.InvokeResult {
		var data struct {
			User string `json:"user"`
		}
		_ = json.Unmarshal(req.Event.Data, &data)
		mu.Lock()
		inFlight[data.User]++
		peak[data.User] = max(peak[data.User], inFlight[data.User])
		peakAll = max(peakAll, inFlight["u1"]+inFlight["u2"])
		mu.Unlock()
		if data.User == "u2" {
			close(u2Started)
		}
		select {
		case <-u2Started:
		case <-time.After(settleWait / 2):
		}
		time.Sleep(heldPass)
		mu.Lock()
		inFlight[data.User]--
		mu.Unlock()
		return done(`null`)
	})
	e.send(namespaceA,
		eventIn{Name: "user/job", Data: []byte(`{"user":"u1"}`)},
		eventIn{Name: "user/job", Data: []byte(`{"user":"u1"}`)},
		eventIn{Name: "user/job", Data: []byte(`{"user":"u1"}`)},
		eventIn{Name: "user/job", Data: []byte(`{"user":"u2"}`)},
	)
	e.waitRuns(namespaceA, "per-user", "every run finished", func(r []runView) bool { return countStatus(r, "succeeded") == 4 })
	mu.Lock()
	defer mu.Unlock()
	if peak["u1"] != 1 {
		t.Fatalf("peak runs in flight for u1 = %d, want 1 (the key's limit)", peak["u1"])
	}
	if peakAll != 2 {
		t.Fatalf("peak runs in flight across keys = %d, want 2: the limit is per key, so u2 runs beside u1", peakAll)
	}
}

func TestWaitForEventResumesOnlyOnAMatchingEvent(t *testing.T) {
	e := newEngineUnderTest(t)
	e.startWorker(namespaceA, onEvent("checkout", "checkout/started"), func(req protocol.InvokeRequest) protocol.InvokeResult {
		if memoized(req, "paid") {
			return done(`"paid"`)
		}
		return protocol.InvokeResult{Opcodes: []protocol.Opcode{{
			Op: protocol.OpWaitForEvent, ID: protocol.HashStepID("paid"), Name: "paid",
			EventName: "order/paid", EventIf: `event.data.orderId == "A1"`, TimeoutMs: longSleepMs,
		}}}
	})
	e.send(namespaceA, eventIn{Name: "checkout/started", Data: []byte(`{}`)})
	e.waitRuns(namespaceA, "checkout", "the run waiting", func(r []runView) bool { return countStatus(r, "waiting") == 1 })
	e.send(namespaceA, eventIn{Name: "order/paid", Data: []byte(`{"orderId":"B2"}`)})
	time.Sleep(heldPass)
	if runs := e.runs(namespaceA, "checkout"); countStatus(runs, "waiting") != 1 {
		t.Fatalf("a non-matching event resumed the run: %+v", runs)
	}
	e.send(namespaceA, eventIn{Name: "order/paid", Data: []byte(`{"orderId":"A1"}`)})
	e.waitRuns(namespaceA, "checkout", "the run resumed", func(r []runView) bool { return countStatus(r, "succeeded") == 1 })
}

func TestCronRunOnStartFiresOnRegistration(t *testing.T) {
	e := newEngineUnderTest(t)
	wf := protocol.RegisterWorkflow{Name: "weekday-report", Triggers: []protocol.Trigger{{Cron: "TZ=Asia/Riyadh 0 9 * * 1-5", RunOnStart: true}}}
	e.startWorker(namespaceA, wf, func(protocol.InvokeRequest) protocol.InvokeResult { return done(`null`) })
	runs := e.waitRuns(namespaceA, "weekday-report", "one catch-up run", func(r []runView) bool { return countStatus(r, "succeeded") == 1 })
	if runs[0].TriggerKind != "cron" {
		t.Fatalf("trigger kind = %q, want cron", runs[0].TriggerKind)
	}
}

func TestCronPreviewHonoursTheTimeZone(t *testing.T) {
	e := newEngineUnderTest(t)
	e.ensureNamespace(namespaceA)
	got := e.call(http.MethodPost, nsPath(namespaceA, "/cron_previews"), namespaceA, map[string]any{
		"cron": "0 9 * * 1-5", "timezone": "Asia/Riyadh", "count": 3,
	})
	var answer struct {
		Data []time.Time `json:"data"`
	}
	got.decode(t, &answer)
	if got.status != http.StatusOK || len(answer.Data) != 3 {
		t.Fatalf("cron preview = %d %s, want 3 fire times", got.status, got.body)
	}
	for _, at := range answer.Data {
		utc := at.UTC()
		weekend := utc.Weekday() == time.Saturday || utc.Weekday() == time.Sunday
		if utc.Hour() != 6 || utc.Minute() != 0 || weekend {
			t.Fatalf("fire time %s, want 09:00 Asia/Riyadh (06:00Z) on a weekday", at)
		}
	}
	bad := e.call(http.MethodPost, nsPath(namespaceA, "/cron_previews"), namespaceA, map[string]any{
		"cron": "0 9 * * 1-5", "timezone": "Mars/Olympus", "count": 1,
	})
	if bad.status != http.StatusUnprocessableEntity {
		t.Fatalf("preview in an unknown time zone = %d %s, want 422", bad.status, bad.body)
	}
	e.expectProblem(e.call(http.MethodPost, nsPath(namespaceA, "/cron_previews"), namespaceA, map[string]any{
		"cron": "0 0 30 2 *", "timezone": "UTC", "count": 1,
	}), http.StatusUnprocessableEntity, "cron_expression_invalid")
}

func TestOnFailureRunsAfterANonRetriableFailure(t *testing.T) {
	e := newEngineUnderTest(t)
	wf := onEvent("fragile", "job/fragile")
	wf.OnFailure = true
	var mu sync.Mutex
	var failureSeen *protocol.StepError
	retriable := false
	e.startWorker(namespaceA, wf, func(req protocol.InvokeRequest) protocol.InvokeResult {
		if req.Ctx.OnFailure {
			mu.Lock()
			failureSeen = req.Ctx.Error
			mu.Unlock()
			return done(`"cleaned up"`)
		}
		return protocol.InvokeResult{Opcodes: []protocol.Opcode{{
			Op: protocol.OpStepRun, ID: protocol.HashStepID("charge"), Name: "charge",
			Error: &protocol.StepError{Message: "card declined"}, Retriable: &retriable,
		}}}
	})
	e.send(namespaceA, eventIn{Name: "job/fragile", Data: []byte(`{}`)})
	e.waitRuns(namespaceA, "fragile", "the run failed", func(r []runView) bool { return countStatus(r, "failed") == 1 })
	deadline := time.Now().Add(settleWait)
	for {
		mu.Lock()
		seen := failureSeen
		mu.Unlock()
		if seen != nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("the onFailure handler was never invoked with the run's error")
		}
		time.Sleep(pollEvery)
	}
}
