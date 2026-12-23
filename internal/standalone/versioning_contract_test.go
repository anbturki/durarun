package standalone_test

import (
	"testing"

	"github.com/anbturki/durarun/protocol"
)

// The build rule for runs in flight: stable
// step ids, no pinning. A run sleeping across a deploy continues on the new build; a step
// it completed never runs again, a step the new code dropped is ignored, a new one runs.

const (
	stepBefore = "before"
	stepNap    = "nap"
	stepLegacy = "legacy"
	stepAdded  = "added"
)

// buildOf answers each pass with the first of steps not yet memoized, a sleep for
// stepNap, counting each step's side effect.
func buildOf(effects *sideEffects, steps ...string) invokeHandler {
	return func(req protocol.InvokeRequest) protocol.InvokeResult {
		for _, step := range steps {
			if memoized(req, step) {
				continue
			}
			if step == stepNap {
				return protocol.InvokeResult{Opcodes: []protocol.Opcode{{Op: protocol.OpSleep, ID: protocol.HashStepID(step), Name: step, SleepMs: napMs}}}
			}
			effects.do(step)
			return protocol.InvokeResult{Opcodes: []protocol.Opcode{stepRun(step, `"ok"`)}}
		}
		return done(`null`)
	}
}

func TestADeployThatChangesStepsKeepsCompletedOnesAndRunsNewOnes(t *testing.T) {
	e := newEngineUnderTest(t)
	e.ensureNamespace(namespaceA)
	wf := onEvent("reshaped", "reshaped/go")
	effects := newSideEffects()
	old := e.connectWorker(namespaceA, "key-1", registration{App: appName, Runner: "w1", BuildID: "build-1", Workflows: []protocol.RegisterWorkflow{wf}},
		buildOf(effects, stepBefore, stepNap, stepLegacy))
	e.waitWorkflow(namespaceA, wf.Name)
	runID := e.send(namespaceA, eventIn{Name: "reshaped/go", Data: []byte(`{}`)})[0].RunID
	e.waitStep(namespaceA, runID, stepNap, "waiting")
	_ = old.ws.Close(1001, "redeploy")
	e.connectWorker(namespaceA, "key-1", registration{App: appName, Runner: "w2", BuildID: "build-2", Workflows: []protocol.RegisterWorkflow{wf}},
		buildOf(effects, stepBefore, stepNap, stepAdded))

	e.waitRuns(namespaceA, wf.Name, "the run finished on the new build", func(r []runView) bool { return countStatus(r, "succeeded") == 1 })
	effects.once(t, stepBefore, stepAdded)
	builds := map[string]string{}
	for _, st := range e.steps(namespaceA, runID) {
		builds[st.Name] = st.BuildID
	}
	want := map[string]string{stepBefore: "build-1", stepNap: "build-1", stepAdded: "build-2"}
	if len(builds) != len(want) {
		t.Fatalf("steps = %v, want %v: the dropped step never runs", builds, want)
	}
	for name, build := range want {
		if builds[name] != build {
			t.Fatalf("steps = %v, want %v", builds, want)
		}
	}
}
