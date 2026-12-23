package standalone_test

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/anbturki/durarun/protocol"
)

// A dedupeId makes a write a resend can repeat safely: within the dedupe window the same
// id answers 202 {"deduped":true} and writes nothing, as a start does; another id writes
// again. A caller derives it from its own idempotency key, so a retry after a lost
// answer never forks a run or issues a token twice.

type dedupedView struct {
	Deduped bool `json:"deduped"`
}

func (e *engineUnderTest) expectDeduped(got response) {
	e.t.Helper()
	var view dedupedView
	_ = json.Unmarshal(got.body, &view)
	if got.status != http.StatusAccepted || !view.Deduped {
		e.t.Fatalf("answer = %d %s, want 202 deduped", got.status, got.body)
	}
}

func (e *engineUnderTest) finishedEchoRun(namespace string) runView {
	e.t.Helper()
	e.startWorker(namespace, protocol.RegisterWorkflow{Name: "echo"}, func(protocol.InvokeRequest) protocol.InvokeResult { return done(`null`) })
	started := e.call(http.MethodPost, nsPath(namespace, "/workflows/"+appName+"/echo/runs"), namespace, map[string]any{"input": map[string]any{}})
	var run runView
	started.decode(e.t, &run)
	if started.status != http.StatusCreated {
		e.t.Fatalf("start = %d %s", started.status, started.body)
	}
	e.waitRuns(namespace, "echo", "the run finished", func(r []runView) bool { return countStatus(r, "succeeded") == 1 })
	return run
}

func TestStartDedupeIDStartsOnce(t *testing.T) {
	e := newEngineUnderTest(t)
	e.finishedEchoRun(namespaceA)
	start := nsPath(namespaceA, "/workflows/"+appName+"/echo/runs")
	if got := e.call(http.MethodPost, start, namespaceA, map[string]any{"dedupeId": "s1"}); got.status != http.StatusCreated {
		t.Fatalf("start = %d %s", got.status, got.body)
	}
	e.expectDeduped(e.call(http.MethodPost, start, namespaceA, map[string]any{"dedupeId": "s1"}))
	if got := e.call(http.MethodPost, start, namespaceA, map[string]any{"dedupeId": "s2"}); got.status != http.StatusCreated {
		t.Fatalf("start with another id = %d %s", got.status, got.body)
	}
	if runs := e.runs(namespaceA, "echo"); len(runs) != 3 {
		t.Fatalf("runs = %d, want 3: the first, one per dedupe id", len(runs))
	}
}

func TestReplayDedupeIDForksOnce(t *testing.T) {
	e := newEngineUnderTest(t)
	run := e.finishedEchoRun(namespaceA)
	replay := nsPath(namespaceA, "/runs/"+run.ID+"/replay")

	first := e.call(http.MethodPost, replay, namespaceA, map[string]any{"dedupeId": "r1"})
	var fork runView
	first.decode(t, &fork)
	if first.status != http.StatusCreated || fork.ID == "" || fork.ID == run.ID {
		t.Fatalf("replay = %d %s, want a new run", first.status, first.body)
	}
	e.expectDeduped(e.call(http.MethodPost, replay, namespaceA, map[string]any{"dedupeId": "r1"}))
	e.expectDeduped(e.call(http.MethodPost, replay, namespaceA, map[string]any{"dedupeId": "r1", "input": map[string]any{"edited": true}}))
	if runs := e.runs(namespaceA, "echo"); len(runs) != 2 {
		t.Fatalf("runs = %d, want 2: a resent replay forks nothing", len(runs))
	}

	if got := e.call(http.MethodPost, replay, namespaceA, map[string]any{"dedupeId": "r2"}); got.status != http.StatusCreated {
		t.Fatalf("replay with another id = %d %s", got.status, got.body)
	}
	if runs := e.runs(namespaceA, "echo"); len(runs) != 3 {
		t.Fatalf("runs = %d, want 3: another id forks again", len(runs))
	}
}

// A refused replay holds no claim: the same id, sent again once the refusal no longer
// applies, forks.
func TestARefusedReplayLeavesItsDedupeIDFree(t *testing.T) {
	e := newEngineUnderTest(t)
	run := e.finishedEchoRun(namespaceA)
	replay := nsPath(namespaceA, "/runs/"+run.ID+"/replay")

	e.expectProblem(e.call(http.MethodPost, replay, namespaceA, map[string]any{"dedupeId": "r1", "fromStep": "no-such-step"}), http.StatusNotFound, "workflow_step_not_found")
	if got := e.call(http.MethodPost, replay, namespaceA, map[string]any{"dedupeId": "r1"}); got.status != http.StatusCreated {
		t.Fatalf("replay after a refusal = %d %s, want 201", got.status, got.body)
	}
}

func TestBulkReplayDedupeIDReplaysOnce(t *testing.T) {
	e := newEngineUnderTest(t)
	e.finishedEchoRun(namespaceA)
	bulk := nsPath(namespaceA, "/runs/bulk_replay")

	first := e.call(http.MethodPost, bulk, namespaceA, map[string]any{"workflow": "echo", "dedupeId": "b1"})
	var counts struct {
		Replayed int `json:"replayed"`
	}
	first.decode(t, &counts)
	if first.status != http.StatusOK || counts.Replayed != 1 {
		t.Fatalf("bulk replay = %d %s, want one replayed", first.status, first.body)
	}
	e.expectDeduped(e.call(http.MethodPost, bulk, namespaceA, map[string]any{"workflow": "echo", "dedupeId": "b1"}))
	if runs := e.runs(namespaceA, "echo"); len(runs) != 2 {
		t.Fatalf("runs = %d, want 2: a resent bulk replay forks nothing", len(runs))
	}

	if got := e.call(http.MethodPost, bulk, namespaceA, map[string]any{"workflow": "echo", "status": "succeeded", "dedupeId": "b2"}); got.status != http.StatusOK {
		t.Fatalf("bulk replay with another id = %d %s", got.status, got.body)
	}
	e.waitRuns(namespaceA, "echo", "another id replays again", func(r []runView) bool { return len(r) >= 3 })
}

func TestTokenCreateDedupeIDIssuesOnce(t *testing.T) {
	e := newEngineUnderTest(t)
	e.ensureNamespace(namespaceA)
	tokens := nsPath(namespaceA, "/tokens")

	first := e.call(http.MethodPost, tokens, namespaceA, map[string]any{"timeoutSeconds": 3600, "dedupeId": "t1"})
	var token tokenView
	first.decode(t, &token)
	if first.status != http.StatusCreated || token.ID == "" || token.Secret == "" {
		t.Fatalf("create token = %d %s", first.status, first.body)
	}
	again := e.call(http.MethodPost, tokens, namespaceA, map[string]any{"timeoutSeconds": 3600, "dedupeId": "t1"})
	e.expectDeduped(again)
	if strings.Contains(string(again.body), "secret") {
		t.Fatalf("deduped answer %s carries a secret", again.body)
	}
	if got := e.call(http.MethodPost, tokens, namespaceA, map[string]any{"timeoutSeconds": 3600, "dedupeId": "t2"}); got.status != http.StatusCreated {
		t.Fatalf("create with another id = %d %s", got.status, got.body)
	}
	list := e.call(http.MethodGet, tokens, namespaceA, nil)
	var page struct {
		Data []tokenView `json:"data"`
	}
	list.decode(t, &page)
	if len(page.Data) != 2 {
		t.Fatalf("tokens = %d, want 2: one per dedupe id", len(page.Data))
	}

	e.expectProblem(e.call(http.MethodPost, tokens, namespaceA, map[string]any{"timeoutSeconds": 0, "dedupeId": "t3"}), http.StatusUnprocessableEntity, "unprocessable")
	if got := e.call(http.MethodPost, tokens, namespaceA, map[string]any{"timeoutSeconds": 60, "dedupeId": "t3"}); got.status != http.StatusCreated {
		t.Fatalf("create after a refusal = %d %s, want 201", got.status, got.body)
	}
}

// Every route held to a dedupeId refuses one past protocol.MaxDedupeIDLen or carrying a
// NUL the way a start does: 400 bad_request, before anything is written.
func TestDedupeIDBoundsAreTheStartsOnEveryRoute(t *testing.T) {
	e := newEngineUnderTest(t)
	run := e.finishedEchoRun(namespaceA)
	routes := map[string]struct {
		path string
		body map[string]any
	}{
		"start":       {"/workflows/" + appName + "/echo/runs", map[string]any{}},
		"replay":      {"/runs/" + run.ID + "/replay", map[string]any{}},
		"bulk replay": {"/runs/bulk_replay", map[string]any{"workflow": "echo"}},
		"token":       {"/tokens", map[string]any{"timeoutSeconds": 60}},
	}
	bad := map[string]string{
		"too long": strings.Repeat("a", protocol.MaxDedupeIDLen+1),
		"a NUL":    "d\x001",
	}
	for name, route := range routes {
		for what, id := range bad {
			t.Run(name+" "+what, func(t *testing.T) {
				body := map[string]any{"dedupeId": id}
				for k, v := range route.body {
					body[k] = v
				}
				e.expectProblem(e.call(http.MethodPost, nsPath(namespaceA, route.path), namespaceA, body), http.StatusBadRequest, "bad_request")
			})
		}
	}
	if runs := e.runs(namespaceA, "echo"); len(runs) != 1 {
		t.Fatalf("runs = %d, want only the first: a refused id writes nothing", len(runs))
	}
}
