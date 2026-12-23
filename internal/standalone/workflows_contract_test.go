package standalone_test

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/anbturki/durarun/protocol"
)

// Schedules, wait tokens, delayed starts and the namespace limits, through the internal
// contract.

const (
	problemCode = "code"
	scheduleID  = "wfs_contract"
	everySecond = "@every 1s"
	tokenEvent  = "workflows/token.completed"
)

type problemView struct {
	Code string `json:"code"`
}

func (e *engineUnderTest) expectProblem(got response, status int, code string) {
	e.t.Helper()
	var p problemView
	_ = json.Unmarshal(got.body, &p)
	if got.status != status || p.Code != code || !strings.HasPrefix(got.contentType, problemContentType) {
		e.t.Fatalf("answer = %d %q %s, want a %d %s problem", got.status, got.contentType, got.body, status, code)
	}
}

func (e *engineUnderTest) ensureNamespaceWith(namespace string, version int64, limits map[string]int) {
	e.t.Helper()
	got := e.call(http.MethodPut, nsPath(namespace, ""), namespace, namespaceBody{LimitsVersion: version, Limits: limits})
	if got.status != http.StatusOK {
		e.t.Fatalf("PUT namespace %s = %d %s", namespace, got.status, got.body)
	}
}

func limitsWith(overrides map[string]int) map[string]int {
	limits := map[string]int{}
	for name, value := range defaultLimits {
		limits[name] = value
	}
	for name, value := range overrides {
		limits[name] = value
	}
	return limits
}

type scheduleView struct {
	ID       string `json:"id"`
	Workflow struct {
		App  string `json:"app"`
		Name string `json:"name"`
	} `json:"workflow"`
	Cron                 string          `json:"cron"`
	Timezone             string          `json:"timezone"`
	Overlap              string          `json:"overlap"`
	MissedFire           string          `json:"missedFire"`
	CatchUpWindowSeconds int             `json:"catchUpWindowSeconds"`
	ExternalID           string          `json:"externalId"`
	Input                json.RawMessage `json:"input"`
	Paused               bool            `json:"paused"`
	NextFireAt           time.Time       `json:"nextFireAt"`
	LastFiredAt          *time.Time      `json:"lastFiredAt"`
}

func scheduleBody(workflow, cron string) map[string]any {
	return map[string]any{
		"workflow": map[string]string{"app": appName, "name": workflow},
		"cron":     cron, "timezone": "Asia/Riyadh", "overlap": "skip", "missedFire": "fire_once",
		"input": map[string]any{"report": "daily"},
	}
}

func TestScheduleLifecycle(t *testing.T) {
	e := newEngineUnderTest(t)
	e.startWorker(namespaceA, protocol.RegisterWorkflow{Name: "report"}, func(protocol.InvokeRequest) protocol.InvokeResult { return done(`null`) })
	path := nsPath(namespaceA, "/schedules/"+scheduleID)

	created := e.call(http.MethodPut, path, namespaceA, scheduleBody("report", "0 9 * * 1-5"))
	var view scheduleView
	created.decode(t, &view)
	if created.status != http.StatusCreated || view.ID != scheduleID || view.Workflow.Name != "report" || view.Timezone != "Asia/Riyadh" {
		t.Fatalf("create = %d %s", created.status, created.body)
	}
	if view.NextFireAt.UTC().Hour() != 6 || view.LastFiredAt != nil || view.Paused || view.CatchUpWindowSeconds != 3600 {
		t.Fatalf("created schedule = %+v, want 06:00Z next, never fired, live, the default catch-up window", view)
	}

	updated := e.call(http.MethodPut, path, namespaceA, scheduleBody("report", "30 10 * * *"))
	updated.decode(t, &view)
	if updated.status != http.StatusOK || view.Cron != "30 10 * * *" || view.NextFireAt.UTC().Minute() != 30 {
		t.Fatalf("update = %d %s", updated.status, updated.body)
	}
	paused := e.call(http.MethodPost, path+"/pause", namespaceA, nil)
	paused.decode(t, &view)
	if paused.status != http.StatusOK || !view.Paused {
		t.Fatalf("pause = %d %s", paused.status, paused.body)
	}
	if got := e.call(http.MethodGet, path, namespaceA, nil); got.status != http.StatusOK {
		t.Fatalf("get = %d %s", got.status, got.body)
	}
	list := e.call(http.MethodGet, nsPath(namespaceA, "/schedules"), namespaceA, nil)
	var page struct {
		Data       []scheduleView `json:"data"`
		NextCursor *string        `json:"nextCursor"`
	}
	list.decode(t, &page)
	if list.status != http.StatusOK || len(page.Data) != 1 || page.NextCursor != nil {
		t.Fatalf("list = %d %s", list.status, list.body)
	}

	triggered := e.call(http.MethodPost, path+"/trigger", namespaceA, nil)
	var run runView
	triggered.decode(t, &run)
	if triggered.status != http.StatusCreated || run.ID == "" {
		t.Fatalf("trigger now = %d %s", triggered.status, triggered.body)
	}
	runs := e.waitRuns(namespaceA, "report", "the triggered run finished", func(r []runView) bool { return countStatus(r, "succeeded") == 1 })
	if runs[0].TriggerKind != "cron" {
		t.Fatalf("trigger kind = %q, want cron", runs[0].TriggerKind)
	}

	if got := e.call(http.MethodDelete, path, namespaceA, nil); got.status != http.StatusNoContent {
		t.Fatalf("delete = %d %s", got.status, got.body)
	}
	e.expectProblem(e.call(http.MethodGet, path, namespaceA, nil), http.StatusNotFound, "schedule_not_found")
}

// paused on create sets the pause; on a replace an absent paused keeps it, a sent one
// sets it.
func TestSchedulePausedOnPut(t *testing.T) {
	e := newEngineUnderTest(t)
	e.startWorker(namespaceA, protocol.RegisterWorkflow{Name: "report"}, func(protocol.InvokeRequest) protocol.InvokeResult { return done(`null`) })
	path := nsPath(namespaceA, "/schedules/"+scheduleID)
	put := func(paused any) (int, scheduleView) {
		t.Helper()
		body := scheduleBody("report", "0 9 * * *")
		if paused != nil {
			body["paused"] = paused
		}
		got := e.call(http.MethodPut, path, namespaceA, body)
		var view scheduleView
		got.decode(t, &view)
		return got.status, view
	}
	steps := []struct {
		name   string
		paused any
		status int
		want   bool
	}{
		{"create paused", true, http.StatusCreated, true},
		{"replace without paused", nil, http.StatusOK, true},
		{"replace with paused false", false, http.StatusOK, false},
		{"replace without paused again", nil, http.StatusOK, false},
		{"replace with paused true", true, http.StatusOK, true},
	}
	for _, step := range steps {
		if status, view := put(step.paused); status != step.status || view.Paused != step.want {
			t.Fatalf("%s = %d paused %v, want %d paused %v", step.name, status, view.Paused, step.status, step.want)
		}
	}
	e.expectProblem(e.call(http.MethodPut, path, namespaceA, map[string]any{
		"workflow": map[string]string{"app": appName, "name": "report"}, "cron": "0 9 * * *",
		"overlap": "skip", "missedFire": "fire_once", "paused": "yes",
	}), http.StatusBadRequest, "bad_request")
}

func TestScheduleRefusals(t *testing.T) {
	e := newEngineUnderTest(t)
	e.ensureNamespaceWith(namespaceA, 1, limitsWith(map[string]int{"maxSchedules": 2}))
	path := nsPath(namespaceA, "/schedules/")
	cases := map[string]struct {
		change func(map[string]any)
		code   string
	}{
		"an unknown time zone":         {func(b map[string]any) { b["timezone"] = "Mars/Olympus" }, "timezone_invalid"},
		"a cron that does not parse":   {func(b map[string]any) { b["cron"] = "every day" }, "cron_expression_invalid"},
		"a zone inside the expression": {func(b map[string]any) { b["cron"] = "TZ=UTC 0 9 * * *" }, "cron_expression_invalid"},
		"a cron that never fires":      {func(b map[string]any) { b["cron"] = "0 0 30 2 *" }, "cron_expression_invalid"},
		"an unknown overlap policy":    {func(b map[string]any) { b["overlap"] = "queue" }, "unprocessable"},
		"an unknown missed-fire rule":  {func(b map[string]any) { b["missedFire"] = "always" }, "unprocessable"},
		"a catch-up window over a day": {func(b map[string]any) { b["catchUpWindowSeconds"] = 86_401 }, "unprocessable"},
		"input that is not an object":  {func(b map[string]any) { b["input"] = []int{1} }, "unprocessable"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			body := scheduleBody("report", "0 9 * * *")
			tc.change(body)
			e.expectProblem(e.call(http.MethodPut, path+"wfs_bad", namespaceA, body), http.StatusUnprocessableEntity, tc.code)
		})
	}

	first := scheduleBody("report", "0 9 * * *")
	first["externalId"] = "nightly"
	if got := e.call(http.MethodPut, path+"wfs_1", namespaceA, first); got.status != http.StatusCreated {
		t.Fatalf("create = %d %s", got.status, got.body)
	}
	e.expectProblem(e.call(http.MethodPut, path+"wfs_2", namespaceA, first), http.StatusConflict, "schedule_external_id_taken")
	if got := e.call(http.MethodPut, path+"wfs_2", namespaceA, scheduleBody("report", "0 9 * * *")); got.status != http.StatusCreated {
		t.Fatalf("second schedule = %d %s", got.status, got.body)
	}
	e.expectProblem(e.call(http.MethodPut, path+"wfs_3", namespaceA, scheduleBody("report", "0 9 * * *")), http.StatusTooManyRequests, "quota_exceeded")
	e.expectProblem(e.call(http.MethodPost, path+"wfs_ghost/pause", namespaceA, nil), http.StatusNotFound, "schedule_not_found")
}

// overlap skip keeps one run of the schedule at a time: ticks while it sleeps start none.
func TestScheduleFiresAndSkipsWhileItsRunIsActive(t *testing.T) {
	e := newEngineUnderTest(t)
	e.startWorker(namespaceA, protocol.RegisterWorkflow{Name: "ticker"}, sleepThenDone("nap", longSleepMs))
	body := scheduleBody("ticker", everySecond)
	body["timezone"] = "UTC"
	if got := e.call(http.MethodPut, nsPath(namespaceA, "/schedules/"+scheduleID), namespaceA, body); got.status != http.StatusCreated {
		t.Fatalf("create = %d %s", got.status, got.body)
	}
	e.waitRuns(namespaceA, "ticker", "the first tick's run sleeping", func(r []runView) bool { return countStatus(r, "waiting") == 1 })
	time.Sleep(3 * time.Second)
	if runs := e.runs(namespaceA, "ticker"); len(runs) != 1 {
		t.Fatalf("runs = %+v, want one: overlap skip drops ticks while the run is active", runs)
	}
}

type tokenView struct {
	ID          string          `json:"id"`
	Status      string          `json:"status"`
	ExpiresAt   time.Time       `json:"expiresAt"`
	RunID       *string         `json:"runId"`
	CompletedAt *time.Time      `json:"completedAt"`
	Data        json.RawMessage `json:"data"`
	Secret      string          `json:"secret"`
}

func (e *engineUnderTest) createToken(namespace string, timeoutSeconds int) tokenView {
	e.t.Helper()
	got := e.call(http.MethodPost, nsPath(namespace, "/tokens"), namespace, map[string]any{"timeoutSeconds": timeoutSeconds})
	var token tokenView
	got.decode(e.t, &token)
	if got.status != http.StatusCreated || token.ID == "" || len(token.Secret) < 43 || token.Status != "waiting" {
		e.t.Fatalf("create token = %d %s", got.status, got.body)
	}
	return token
}

func (e *engineUnderTest) sleepingRun(namespace, workflow string) string {
	e.t.Helper()
	e.startWorker(namespace, onEvent(workflow, workflow+"/asked"), sleepThenDone("nap", longSleepMs))
	e.send(namespace, eventIn{Name: workflow + "/asked", Data: []byte(`{}`)})
	runs := e.waitRuns(namespace, workflow, "the run sleeping", func(r []runView) bool { return countStatus(r, "waiting") == 1 })
	return runs[0].ID
}

func TestTokenCarriesTheRunItWasCreatedFor(t *testing.T) {
	e := newEngineUnderTest(t)
	runID := e.sleepingRun(namespaceA, "approval")
	otherRunID := e.sleepingRun(namespaceB, "approval")

	created := e.call(http.MethodPost, nsPath(namespaceA, "/tokens"), namespaceA, map[string]any{"timeoutSeconds": 3600, "runId": runID})
	var token tokenView
	created.decode(t, &token)
	if created.status != http.StatusCreated || token.RunID == nil || *token.RunID != runID {
		t.Fatalf("create with runId = %d %s, want the run %s", created.status, created.body, runID)
	}
	got := e.call(http.MethodGet, nsPath(namespaceA, "/tokens/"+token.ID), namespaceA, nil)
	var view tokenView
	got.decode(t, &view)
	if got.status != http.StatusOK || view.RunID == nil || *view.RunID != runID {
		t.Fatalf("get = %d %s, want the run %s", got.status, got.body, runID)
	}
	unlinked := e.createToken(namespaceA, 3600)
	if unlinked.RunID != nil {
		t.Fatalf("token created without runId has runId %q", *unlinked.RunID)
	}
	list := e.call(http.MethodGet, nsPath(namespaceA, "/tokens"), namespaceA, nil)
	var page struct {
		Data []tokenView `json:"data"`
	}
	list.decode(t, &page)
	if list.status != http.StatusOK || len(page.Data) != 2 || page.Data[1].RunID == nil || *page.Data[1].RunID != runID || page.Data[0].RunID != nil {
		t.Fatalf("list = %d %s, want the linked token with its run and the other with none", list.status, list.body)
	}

	for name, body := range map[string]map[string]any{
		"an unknown run":          {"timeoutSeconds": 3600, "runId": "run_missing"},
		"another namespace's run": {"timeoutSeconds": 3600, "runId": otherRunID},
		"an empty run id":         {"timeoutSeconds": 3600, "runId": ""},
		"a run id with a NUL":     {"timeoutSeconds": 3600, "runId": "run\x00"},
		"a long unknown run id":   {"timeoutSeconds": 3600, "runId": strings.Repeat("r", 300)},
	} {
		got := e.call(http.MethodPost, nsPath(namespaceA, "/tokens"), namespaceA, body)
		var p problemView
		_ = json.Unmarshal(got.body, &p)
		if got.status != http.StatusUnprocessableEntity || p.Code != "unprocessable" {
			t.Errorf("create with %s = %d %s, want a 422 unprocessable problem", name, got.status, got.body)
		}
	}
}

// The loop guard: a run started by a run-finished event emits none.
func TestARunStartedByRunFinishedDoesNotRetrigger(t *testing.T) {
	e := newEngineUnderTest(t)
	e.ensureNamespace(namespaceA)
	reg := registration{App: appName, Runner: "w", Workflows: []protocol.RegisterWorkflow{onEvent("job", "job/go"), onEvent("watcher", runFinishedEvent)}}
	e.connectWorker(namespaceA, "key-1", reg, func(protocol.InvokeRequest) protocol.InvokeResult { return done(`null`) })
	e.waitWorkflow(namespaceA, "watcher")
	e.send(namespaceA, eventIn{Name: "job/go", Data: []byte(`{}`)})
	e.waitRuns(namespaceA, "watcher", "the watcher ran", func(r []runView) bool { return countStatus(r, "succeeded") >= 1 })
	time.Sleep(time.Second)
	if runs := e.runs(namespaceA, "watcher"); len(runs) != 1 {
		t.Fatalf("watcher runs = %d, want 1: a run-finished run does not start another", len(runs))
	}
}

func TestStartAfterDelaysTheRunAndTTLExpiresIt(t *testing.T) {
	e := newEngineUnderTest(t)
	invoked := make(chan string, 4)
	e.startWorker(namespaceA, protocol.RegisterWorkflow{Name: "later"}, func(req protocol.InvokeRequest) protocol.InvokeResult {
		invoked <- req.Ctx.RunID
		return done(`null`)
	})
	start := func(body map[string]any) runView {
		got := e.call(http.MethodPost, nsPath(namespaceA, "/workflows/"+appName+"/later/runs"), namespaceA, body)
		var run runView
		got.decode(t, &run)
		if got.status != http.StatusCreated {
			t.Fatalf("start = %d %s", got.status, got.body)
		}
		return run
	}
	delayed := start(map[string]any{"startAfter": time.Now().Add(1500 * time.Millisecond).UTC().Format(time.RFC3339Nano)})
	select {
	case id := <-invoked:
		t.Fatalf("run %s invoked before its startAfter", id)
	case <-time.After(time.Second):
	}
	e.waitRuns(namespaceA, "later", "the delayed run finished", func(r []runView) bool { return countStatus(r, "succeeded") == 1 })
	<-invoked

	expired := start(map[string]any{"startAfter": time.Now().Add(2 * time.Second).UTC().Format(time.RFC3339Nano), "ttlSeconds": 1})
	e.waitRuns(namespaceA, "later", "the expired run cancelled", func(r []runView) bool { return countStatus(r, "cancelled") == 1 })
	select {
	case id := <-invoked:
		t.Fatalf("expired run invoked (%s)", id)
	case <-time.After(heldPass):
	}
	e.expectProblem(e.call(http.MethodPost, nsPath(namespaceA, "/workflows/"+appName+"/later/runs"), namespaceA, map[string]any{"ttlSeconds": -1}), http.StatusUnprocessableEntity, "unprocessable")
	if delayed.ID == expired.ID {
		t.Fatal("two starts answered one run")
	}
}

func (e *engineUnderTest) failureCode(namespace, workflow string) string {
	e.t.Helper()
	runs := e.waitRuns(namespace, workflow, "the run failed", func(r []runView) bool { return countStatus(r, "failed") == 1 })
	var code struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	got := e.call(http.MethodGet, nsPath(namespace, "/runs/"+runs[0].ID), namespace, nil)
	got.decode(e.t, &code)
	return code.Error.Code
}

func stepRun(name, output string) protocol.Opcode {
	return protocol.Opcode{Op: protocol.OpStepRun, ID: protocol.HashStepID(name), Name: name, Data: json.RawMessage(output)}
}

// steps answers each pass with the next step of names until all are memoized.
func steps(output string, names ...string) invokeHandler {
	return func(req protocol.InvokeRequest) protocol.InvokeResult {
		for _, name := range names {
			if !memoized(req, name) {
				return protocol.InvokeResult{Opcodes: []protocol.Opcode{stepRun(name, output)}}
			}
		}
		return done(`null`)
	}
}

func TestNamespaceLimitsFailRunsWithStableCodes(t *testing.T) {
	cases := map[string]struct {
		limits  map[string]int
		handler invokeHandler
		code    string
	}{
		"steps per run":    {map[string]int{"maxStepsPerRun": 2}, steps(`1`, "a", "b", "c"), "step_limit_exceeded"},
		"step output size": {map[string]int{"maxStepOutputBytes": 16}, steps(`"`+strings.Repeat("x", 64)+`"`, "a"), "output_too_large"},
		"run state size":   {map[string]int{"maxRunStateBytes": 100}, steps(`"`+strings.Repeat("x", 40)+`"`, "a", "b", "c"), "state_too_large"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			e := newEngineUnderTest(t)
			e.ensureNamespaceWith(namespaceA, 1, limitsWith(tc.limits))
			e.connectWorker(namespaceA, "key-1", registration{App: appName, Runner: "w", Workflows: []protocol.RegisterWorkflow{onEvent("limited", "limited/go")}}, tc.handler)
			e.waitWorkflow(namespaceA, "limited")
			e.send(namespaceA, eventIn{Name: "limited/go", Data: []byte(`{}`)})
			if code := e.failureCode(namespaceA, "limited"); code != tc.code {
				t.Fatalf("failure code = %q, want %s", code, tc.code)
			}
		})
	}
}

func TestEventPayloadLimit(t *testing.T) {
	e := newEngineUnderTest(t)
	e.ensureNamespaceWith(namespaceA, 1, limitsWith(map[string]int{"maxEventPayloadBytes": 32}))
	big := []byte(`{"note":"` + strings.Repeat("x", 64) + `"}`)
	e.expectProblem(e.call(http.MethodPost, nsPath(namespaceA, "/events"), namespaceA, map[string]any{"events": []eventIn{{Name: "big/one", Data: big}}}),
		http.StatusRequestEntityTooLarge, "event_payload_too_large")
	e.expectProblem(e.call(http.MethodPost, nsPath(namespaceA, "/workflows/"+appName+"/any/runs"), namespaceA, map[string]any{"input": json.RawMessage(big)}),
		http.StatusRequestEntityTooLarge, "event_payload_too_large")
	e.send(namespaceA, eventIn{Name: "small/one", Data: []byte(`{}`)})
}

// A replay starts a new run, so it is held to the same rules as a start: the namespace's
// payload limit on its input, and no new run while the namespace is suspended.
func TestReplayIsHeldToTheNamespaceRules(t *testing.T) {
	e := newEngineUnderTest(t)
	e.ensureNamespaceWith(namespaceA, 1, limitsWith(map[string]int{"maxEventPayloadBytes": 32}))
	e.startWorker(namespaceA, protocol.RegisterWorkflow{Name: "echo"}, func(protocol.InvokeRequest) protocol.InvokeResult { return done(`null`) })
	started := e.call(http.MethodPost, nsPath(namespaceA, "/workflows/"+appName+"/echo/runs"), namespaceA, map[string]any{"input": map[string]any{}})
	var run runView
	started.decode(t, &run)
	if started.status != http.StatusCreated {
		t.Fatalf("start = %d %s", started.status, started.body)
	}
	e.waitRuns(namespaceA, "echo", "the run finished", func(r []runView) bool { return countStatus(r, "succeeded") == 1 })
	replay := nsPath(namespaceA, "/runs/"+run.ID+"/replay")

	big := json.RawMessage(`{"note":"` + strings.Repeat("x", 64) + `"}`)
	e.expectProblem(e.call(http.MethodPost, replay, namespaceA, map[string]any{"input": big}), http.StatusRequestEntityTooLarge, "event_payload_too_large")

	if got := e.call(http.MethodPost, nsPath(namespaceA, "/suspend"), namespaceA, map[string]string{"reason": "disabled"}); got.status != http.StatusOK {
		t.Fatalf("suspend = %d %s", got.status, got.body)
	}
	e.expectProblem(e.call(http.MethodPost, replay, namespaceA, map[string]any{"input": map[string]any{}}), http.StatusConflict, "workflows_suspended")
	e.expectProblem(e.call(http.MethodPost, replay, namespaceA, nil), http.StatusConflict, "workflows_suspended")
	e.expectProblem(e.call(http.MethodPost, nsPath(namespaceA, "/runs/bulk_replay"), namespaceA, map[string]any{"workflow": "echo"}), http.StatusConflict, "workflows_suspended")
	if runs := e.runs(namespaceA, "echo"); len(runs) != 1 {
		t.Fatalf("runs = %d, want only the first: a refused replay starts none", len(runs))
	}
}

// ttlSeconds and startAfter are bounded by the namespace's longest run: a TTL past it
// would overflow into a deadline already gone and cancel the run at once.
func TestStartDelaysAreBoundedByTheLongestRun(t *testing.T) {
	e := newEngineUnderTest(t)
	e.ensureNamespaceWith(namespaceA, 1, limitsWith(map[string]int{"maxRunDurationDays": 2}))
	e.startWorker(namespaceA, protocol.RegisterWorkflow{Name: "later"}, func(protocol.InvokeRequest) protocol.InvokeResult { return done(`null`) })
	start := nsPath(namespaceA, "/workflows/"+appName+"/later/runs")
	twoDays := 2 * 24 * 60 * 60
	cases := map[string]map[string]any{
		"a ttl that overflows a duration": {"ttlSeconds": int64(9e15)},
		"a ttl past the longest run":      {"ttlSeconds": twoDays + 1},
		"a start past the longest run":    {"startAfter": time.Now().Add(49 * time.Hour).UTC().Format(time.RFC3339Nano)},
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			e.expectProblem(e.call(http.MethodPost, start, namespaceA, body), http.StatusUnprocessableEntity, "unprocessable")
		})
	}
	within := map[string]any{"ttlSeconds": twoDays, "startAfter": time.Now().Add(47 * time.Hour).UTC().Format(time.RFC3339Nano)}
	if got := e.call(http.MethodPost, start, namespaceA, within); got.status != http.StatusCreated && got.status != http.StatusAccepted {
		t.Fatalf("a start within the bound = %d %s", got.status, got.body)
	}
}
