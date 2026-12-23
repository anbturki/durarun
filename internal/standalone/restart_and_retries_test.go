package standalone_test

import (
	"context"
	"database/sql"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/embed"
	"github.com/anbturki/durarun/enginetest/porttest/redistest"
	"github.com/anbturki/durarun/internal/standalone"
	"github.com/anbturki/durarun/protocol"
)

const (
	redisDatabase    = 7
	throttlePerMs    = 3_600_000
	shortPassTimeout = 300 * time.Millisecond
	retryDelayMs     = 20
	longRetryDelayMs = 1_500
	// 1, 2 and 4 s: the exponential default without a maxDelayMs.
	uncappedRetries = 7 * time.Second
	longerThanAPass = time.Second
)

type invocations struct {
	mu    sync.Mutex
	order []string
}

func (i *invocations) add(name string) int {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.order = append(i.order, name)
	return countOf(i.order, name)
}

func (i *invocations) count(name string) int {
	i.mu.Lock()
	defer i.mu.Unlock()
	return countOf(i.order, name)
}

func countOf(names []string, name string) int {
	n := 0
	for _, got := range names {
		if got == name {
			n++
		}
	}
	return n
}

func (e *engineUnderTest) startRun(workflow string, body map[string]any) runView {
	e.t.Helper()
	got := e.call(http.MethodPost, nsPath(namespaceA, "/workflows/"+appName+"/"+workflow+"/runs"), namespaceA, body)
	var run runView
	got.decode(e.t, &run)
	if got.status != http.StatusCreated {
		e.t.Fatalf("start %s = %d %s", workflow, got.status, got.body)
	}
	return run
}

func TestARestartKeepsHeldRunsHeld(t *testing.T) {
	queues := map[string]func(*testing.T) string{
		"in memory": func(*testing.T) string { return "" },
		"on redis":  func(t *testing.T) string { return redistest.FreshRedis(t, redisDatabase) },
	}
	for name, redisURL := range queues {
		t.Run(name, func(t *testing.T) { restartKeepsHeldRunsHeld(t, redisURL(t)) })
	}
}

func restartKeepsHeldRunsHeld(t *testing.T, redisURL string) {
	t.Setenv("DURARUN_REDIS_URL", redisURL)
	var invoked invocations
	registered := registration{App: appName, Runner: "w", Workflows: []protocol.RegisterWorkflow{
		{Name: "soon"}, {Name: "later"}, {Name: "resumed"},
		{Name: "throttled", Throttle: &protocol.RateConfig{Limit: 1, PerMs: throttlePerMs}},
	}}
	answer := func(req protocol.InvokeRequest) protocol.InvokeResult {
		invoked.add(req.Ctx.Workflow)
		return done(`null`)
	}
	e, dsn := newHarness(t)
	first := e.start(dsn, nil)
	e.ensureNamespace(namespaceA)
	e.connectWorker(namespaceA, "key-1", registered, answer)
	e.waitWorkflow(namespaceA, "throttled")

	soonAt := time.Now().Add(5 * time.Second)
	e.startRun("soon", map[string]any{"startAfter": soonAt.UTC().Format(time.RFC3339Nano)})
	e.startDelayed(namespaceA, "later")
	resumed := e.startDelayed(namespaceA, "resumed")
	for range 3 {
		e.startRun("throttled", map[string]any{})
	}
	e.waitRuns(namespaceA, "throttled", "the first throttled run finished", func(r []runView) bool { return countStatus(r, "succeeded") == 1 })

	first.Close()
	e.start(dsn, nil)
	e.connectWorker(namespaceA, "key-1", registered, answer)
	for _, action := range []string{"pause", "resume"} {
		if got := e.control(namespaceA, resumed.ID, action); got.status != http.StatusOK {
			t.Fatalf("%s = %d %s", action, got.status, got.body)
		}
	}

	time.Sleep(time.Until(soonAt.Add(-500 * time.Millisecond)))
	if n := invoked.count("soon"); n != 0 {
		t.Errorf("the run due at %s was invoked %d times before it", soonAt, n)
	}
	e.waitRuns(namespaceA, "soon", "the held run started at its time", func(r []runView) bool { return countStatus(r, "succeeded") == 1 })
	for workflow, want := range map[string]int{"later": 0, "resumed": 0, "throttled": 1} {
		if n := invoked.count(workflow); n != want {
			t.Errorf("%s was invoked %d times after the restart, want %d", workflow, n, want)
		}
	}
}

func TestEachStepHasItsOwnTries(t *testing.T) {
	names := []string{"a", "b", "c", "d"}
	var tries invocations
	retryDelay := int64(retryDelayMs)
	retry := &protocol.RetryConfig{MaxAttempts: 1, InitialDelayMs: &retryDelay}
	e, dsn := newHarness(t)
	e.start(dsn, func(c *embed.Config) { c.InvokeTimeout = shortPassTimeout })
	e.ensureNamespace(namespaceA)
	e.connectWorker(namespaceA, "key-1", registration{App: appName, Runner: "w", Workflows: []protocol.RegisterWorkflow{
		{Name: "slow-once", Retry: retry}, {Name: "always-slow", Retry: retry},
	}}, func(req protocol.InvokeRequest) protocol.InvokeResult {
		next := slices.IndexFunc(names, func(name string) bool { return !memoized(req, name) })
		if next < 0 {
			return done(`null`)
		}
		try := tries.add(req.Ctx.Workflow + "/" + names[next])
		stuck := req.Ctx.Workflow == "always-slow" && names[next] == "b"
		if try == 1 || stuck {
			time.Sleep(2 * shortPassTimeout)
		}
		return protocol.InvokeResult{Opcodes: []protocol.Opcode{stepRun(names[next], `1`)}}
	})
	e.waitWorkflow(namespaceA, "always-slow")

	e.startRun("slow-once", map[string]any{})
	e.startRun("always-slow", map[string]any{})

	e.waitRuns(namespaceA, "slow-once", "a run whose steps each time out once finished", func(r []runView) bool { return countStatus(r, "succeeded") == 1 })
	if code := e.failureCode(namespaceA, "always-slow"); code != "step_timeout" {
		t.Fatalf("a step that never answers in time failed the run with %q, want step_timeout", code)
	}
	if n := tries.count("always-slow/b"); n != 3 {
		t.Fatalf("a step that never answers in time was tried %d times, want 3", n)
	}
}

func TestAWorkflowsRetryDelaysAreKept(t *testing.T) {
	var mu sync.Mutex
	triedAt := map[string][]time.Time{}
	shortest, longest := int64(retryDelayMs), int64(longRetryDelayMs)
	exponential := string(domain.BackoffExponential)
	e := newEngineUnderTest(t)
	e.ensureNamespace(namespaceA)
	e.connectWorker(namespaceA, "key-1", registration{App: appName, Runner: "w", Workflows: []protocol.RegisterWorkflow{
		{Name: "starts-long", Retry: &protocol.RetryConfig{MaxAttempts: 2, InitialDelayMs: &longest}},
		{Name: "capped-short", Retry: &protocol.RetryConfig{MaxAttempts: 4, Backoff: exponential, MaxDelayMs: &shortest}},
	}}, func(req protocol.InvokeRequest) protocol.InvokeResult {
		if memoized(req, "flaky") {
			return done(`null`)
		}
		mu.Lock()
		defer mu.Unlock()
		name := req.Ctx.Workflow
		triedAt[name] = append(triedAt[name], time.Now())
		op := stepRun("flaky", `1`)
		if name == "starts-long" {
			time.Sleep(longRetryDelayMs * time.Millisecond)
			triedAt[name][len(triedAt[name])-1] = time.Now()
		}
		if name == "capped-short" && len(triedAt[name]) < 4 || len(triedAt[name]) < 2 {
			op.Data, op.Error = nil, &protocol.StepError{Message: "not yet"}
		}
		return protocol.InvokeResult{Opcodes: []protocol.Opcode{op}}
	})
	e.waitWorkflow(namespaceA, "capped-short")

	for _, workflow := range []string{"starts-long", "capped-short"} {
		e.startRun(workflow, map[string]any{})
		e.waitRuns(namespaceA, workflow, "the retried run finished", func(r []runView) bool { return countStatus(r, "succeeded") == 1 })
	}

	mu.Lock()
	defer mu.Unlock()
	if long := triedAt["starts-long"]; long[1].Sub(long[0]) < 2*longRetryDelayMs*time.Millisecond {
		t.Errorf("a step that takes %[1]d ms and waits %[1]d ms before a retry ended twice within %[2]s", longRetryDelayMs, long[1].Sub(long[0]))
	}
	if short := triedAt["capped-short"]; short[3].Sub(short[0]) > uncappedRetries-2*time.Second {
		t.Errorf("three retries capped at %d ms took %s", retryDelayMs, short[3].Sub(short[0]))
	}
}

func TestAStepCutOffWhileItWasRecordedRunsAgain(t *testing.T) {
	stillReported, noLongerReported := true, false
	t.Run("same worker", func(t *testing.T) { restartAfterACutOffStep(t, stillReported) })
	t.Run("a worker without the step", func(t *testing.T) { restartAfterACutOffStep(t, noLongerReported) })
}

func restartAfterACutOffStep(t *testing.T, reportedAfterRestart bool) {
	var invoked invocations
	var stepRemoved atomic.Bool
	registered := registration{App: appName, Runner: "w", Workflows: []protocol.RegisterWorkflow{{Name: "cut-off"}}}
	answer := func(req protocol.InvokeRequest) protocol.InvokeResult {
		var found []protocol.Opcode
		invoked.add("pass")
		if !memoized(req, "a") && !stepRemoved.Load() {
			invoked.add("a")
			found = append(found, stepRun("a", `1`))
		}
		if !memoized(req, "nap") {
			found = append(found, protocol.Opcode{Op: protocol.OpSleep, ID: protocol.HashStepID("nap"), Name: "nap", SleepMs: longSleepMs})
		}
		return protocol.InvokeResult{Opcodes: found}
	}
	e, dsn := newHarness(t)
	first := e.start(dsn, nil)
	e.ensureNamespace(namespaceA)
	e.connectWorker(namespaceA, "key-1", registered, answer)
	e.waitWorkflow(namespaceA, "cut-off")
	run := e.startRun("cut-off", map[string]any{})
	e.waitStep(namespaceA, run.ID, "nap", "waiting")
	first.Close()

	leaveStepHalfRecorded(t, dsn, run.ID, "a")
	stepRemoved.Store(!reportedAfterRestart)
	passesBefore := invoked.count("pass")
	e.start(dsn, nil)
	e.connectWorker(namespaceA, "key-1", registered, answer)

	if !reportedAfterRestart {
		for deadline := time.Now().Add(settleWait); invoked.count("pass") == passesBefore && time.Now().Before(deadline); {
			time.Sleep(pollEvery)
		}
		time.Sleep(longerThanAPass)
		if passes := invoked.count("pass") - passesBefore; passes != 1 {
			t.Fatalf("the worker was asked %d times for a step it no longer has, want 1", passes)
		}
		return
	}
	e.waitStep(namespaceA, run.ID, "a", "succeeded")
	if n := invoked.count("a"); n != 2 {
		t.Fatalf("the step was run %d times, want 2", n)
	}
	if steps := e.steps(namespaceA, run.ID); len(steps) != 2 {
		t.Fatalf("steps = %+v, want one a and one nap", steps)
	}
}

// leaveStepHalfRecorded puts a step in the state an engine killed between recording its
// start and its result leaves behind.
func leaveStepHalfRecorded(t *testing.T, dsn, runID, step string) {
	t.Helper()
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	res, err := db.Exec(`UPDATE workflows.workflow_step SET status = 'running', output = NULL, ended_at = NULL WHERE run_id = $1 AND name = $2`, runID, step)
	if err != nil {
		t.Fatal(err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("%d steps changed, want 1", n)
	}
}

func TestStartRefusesTheSettingsTheBinaryRefuses(t *testing.T) {
	cases := map[string]string{
		"DURARUN_SCHEDULER_NAMESPACE_SHARE": "5",
		"DURARUN_WEBHOOK_TIMEOUT_MS":        "abc",
		"DURARUN_QUEUE_KIND":                "kafka",
	}
	e, dsn := newHarness(t)
	for variable, value := range cases {
		t.Run(variable, func(t *testing.T) {
			t.Setenv(variable, value)
			settings := embed.ConfigFromEnv()
			settings.DatabaseURL = dsn
			engine, err := standalone.Start(context.Background(), standalone.Options{
				Settings: settings, Keys: e.keys, Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
			})
			if err == nil {
				engine.Close()
				t.Fatalf("the engine started with %s=%s", variable, value)
			}
			if !strings.Contains(err.Error(), variable) {
				t.Fatalf("refusal %q does not name %s", err, variable)
			}
		})
	}
}
