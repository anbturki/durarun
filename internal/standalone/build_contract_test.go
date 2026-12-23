package standalone_test

import (
	"net/http"
	"testing"
	"time"

	"github.com/anbturki/durarun/protocol"
)

// A run records the build of its first pass and of its latest, and each step attempt the
// build of the pass that recorded it, so a redeploy shows
// which runs still run on an old build.

const napMs = 300

func acrossARedeploy(req protocol.InvokeRequest) protocol.InvokeResult {
	switch {
	case !memoized(req, "before"):
		return protocol.InvokeResult{Opcodes: []protocol.Opcode{stepRun("before", `1`)}}
	case !memoized(req, "nap"):
		return protocol.InvokeResult{Opcodes: []protocol.Opcode{{Op: protocol.OpSleep, ID: protocol.HashStepID("nap"), Name: "nap", SleepMs: napMs}}}
	case !memoized(req, "after"):
		return protocol.InvokeResult{Opcodes: []protocol.Opcode{stepRun("after", `2`)}}
	}
	return done(`null`)
}

func (e *engineUnderTest) waitStep(namespace, runID, name, status string) {
	e.t.Helper()
	deadline := time.Now().Add(settleWait)
	for {
		for _, st := range e.steps(namespace, runID) {
			if st.Name == name && st.Status == status {
				return
			}
		}
		if time.Now().After(deadline) {
			e.t.Fatalf("step %s never %s: %+v", name, status, e.steps(namespace, runID))
		}
		time.Sleep(pollEvery)
	}
}

func (e *engineUnderTest) runsOn(namespace, build string) []runView {
	e.t.Helper()
	got := e.call(http.MethodGet, nsPath(namespace, "/runs?buildId="+build), namespace, nil)
	var page struct {
		Data []runView `json:"data"`
	}
	got.decode(e.t, &page)
	return page.Data
}

func TestARunRecordsTheBuildsThatRanIt(t *testing.T) {
	e := newEngineUnderTest(t)
	e.ensureNamespace(namespaceA)
	wf := onEvent("redeployed", "redeployed/go")
	old := e.connectWorker(namespaceA, "key-1", registration{App: appName, Runner: "w1", BuildID: "build-1", Workflows: []protocol.RegisterWorkflow{wf}}, acrossARedeploy)
	e.waitWorkflow(namespaceA, wf.Name)
	runID := e.send(namespaceA, eventIn{Name: "redeployed/go", Data: []byte(`{}`)})[0].RunID
	e.waitStep(namespaceA, runID, "nap", "waiting")
	_ = old.ws.Close(1001, "redeploy")
	e.connectWorker(namespaceA, "key-1", registration{App: appName, Runner: "w2", BuildID: "build-2", Workflows: []protocol.RegisterWorkflow{wf}}, acrossARedeploy)

	e.waitRuns(namespaceA, wf.Name, "the run finished on the new build", func(r []runView) bool { return countStatus(r, "succeeded") == 1 })
	var run runView
	e.call(http.MethodGet, nsPath(namespaceA, "/runs/"+runID), namespaceA, nil).decode(t, &run)
	if run.StartedBuildID != "build-1" || run.BuildID != "build-2" {
		t.Fatalf("run builds = started %q, latest %q, want build-1 then build-2", run.StartedBuildID, run.BuildID)
	}
	for build, count := range map[string]int{"build-2": 1, "build-1": 0} {
		if got := e.runsOn(namespaceA, build); len(got) != count {
			t.Fatalf("runs listed for %s = %+v, want %d: the filter is the latest build", build, got, count)
		}
	}
	want := map[string]string{"before": "build-1", "nap": "build-1", "after": "build-2"}
	for _, st := range e.steps(namespaceA, runID) {
		if st.BuildID != want[st.Name] {
			t.Fatalf("step %s build = %q, want %q", st.Name, st.BuildID, want[st.Name])
		}
	}
}
