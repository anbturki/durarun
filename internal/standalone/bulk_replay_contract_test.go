package standalone_test

import (
	"net/http"
	"slices"
	"sync"
	"testing"

	"github.com/anbturki/durarun/protocol"
)

// A bulk replay's fromStep reruns every matched run from that step, as a single replay's
// does: the steps before it are carried, so they never run again. A run without that step
// is refused the way a single replay is, and counted in failed; the rest still replay.

type bulkReplayCounts struct {
	Matched  int `json:"matched"`
	Replayed int `json:"replayed"`
	Skipped  int `json:"skipped"`
	Failed   int `json:"failed"`
}

// stepLog records which steps each run executed rather than replayed from its memo.
type stepLog struct {
	mu  sync.Mutex
	ran map[string][]string
}

func (l *stepLog) handler(names ...string) invokeHandler {
	next := steps(`1`, names...)
	return func(req protocol.InvokeRequest) protocol.InvokeResult {
		res := next(req)
		for _, op := range res.Opcodes {
			l.mu.Lock()
			l.ran[req.Ctx.RunID] = append(l.ran[req.Ctx.RunID], op.Name)
			l.mu.Unlock()
		}
		return res
	}
}

func (l *stepLog) of(runID string) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.ran[runID])
}

func (e *engineUnderTest) bulkReplay(namespace string, body map[string]any) bulkReplayCounts {
	e.t.Helper()
	got := e.call(http.MethodPost, nsPath(namespace, "/runs/bulk_replay"), namespace, body)
	var counts bulkReplayCounts
	got.decode(e.t, &counts)
	if got.status != http.StatusOK {
		e.t.Fatalf("bulk replay %v = %d %s, want 200", body, got.status, got.body)
	}
	return counts
}

func TestBulkReplayFromStepCarriesTheStepsBeforeIt(t *testing.T) {
	e := newEngineUnderTest(t)
	log := &stepLog{ran: map[string][]string{}}
	e.startWorker(namespaceA, protocol.RegisterWorkflow{Name: "stepper"}, log.handler("a", "b"))
	start := nsPath(namespaceA, "/workflows/"+appName+"/stepper/runs")
	for range 2 {
		if got := e.call(http.MethodPost, start, namespaceA, map[string]any{}); got.status != http.StatusCreated {
			t.Fatalf("start = %d %s", got.status, got.body)
		}
	}
	originals := e.waitRuns(namespaceA, "stepper", "both runs finished", func(r []runView) bool { return countStatus(r, "succeeded") == 2 })

	counts := e.bulkReplay(namespaceA, map[string]any{"workflow": "stepper", "fromStep": "b", "dedupeId": "from-b"})
	if counts.Matched != 2 || counts.Replayed != 2 || counts.Failed != 0 {
		t.Fatalf("bulk replay from b = %+v, want both replayed", counts)
	}
	runs := e.waitRuns(namespaceA, "stepper", "both forks finished", func(r []runView) bool { return countStatus(r, "succeeded") == 4 })
	for _, r := range runs {
		want := []string{"b"}
		if slices.ContainsFunc(originals, func(o runView) bool { return o.ID == r.ID }) {
			want = []string{"a", "b"}
		}
		if got := log.of(r.ID); !slices.Equal(got, want) {
			t.Errorf("run %s ran %v, want %v", r.ID, got, want)
		}
	}
	e.expectDeduped(e.call(http.MethodPost, nsPath(namespaceA, "/runs/bulk_replay"), namespaceA, map[string]any{"workflow": "stepper", "fromStep": "b", "dedupeId": "from-b"}))
}

func TestBulkReplayFromAStepARunLacksCountsItFailed(t *testing.T) {
	e := newEngineUnderTest(t)
	e.startWorker(namespaceA, protocol.RegisterWorkflow{Name: "stepper"}, steps(`1`, "a"))
	if got := e.call(http.MethodPost, nsPath(namespaceA, "/workflows/"+appName+"/stepper/runs"), namespaceA, map[string]any{}); got.status != http.StatusCreated {
		t.Fatalf("start = %d %s", got.status, got.body)
	}
	e.waitRuns(namespaceA, "stepper", "the run finished", func(r []runView) bool { return countStatus(r, "succeeded") == 1 })

	counts := e.bulkReplay(namespaceA, map[string]any{"workflow": "stepper", "fromStep": "no-such-step"})
	if counts.Matched != 1 || counts.Replayed != 0 || counts.Failed != 1 {
		t.Fatalf("bulk replay from a missing step = %+v, want the run counted failed", counts)
	}
	if runs := e.runs(namespaceA, "stepper"); len(runs) != 1 {
		t.Fatalf("runs = %d, want only the first: a refused fork starts none", len(runs))
	}
}

// input replaces one run's payload; on a bulk replay it would overwrite every matched
// run's, so the route does not take it.
func TestBulkReplayRefusesInput(t *testing.T) {
	e := newEngineUnderTest(t)
	e.finishedEchoRun(namespaceA)
	e.expectProblem(e.call(http.MethodPost, nsPath(namespaceA, "/runs/bulk_replay"), namespaceA, map[string]any{"workflow": "echo", "input": map[string]any{}}), http.StatusBadRequest, "bad_request")
	if runs := e.runs(namespaceA, "echo"); len(runs) != 1 {
		t.Fatalf("runs = %d, want only the first", len(runs))
	}
}
