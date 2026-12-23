package standalone_test

import (
	"net/http"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/embed"
	"github.com/anbturki/durarun/enginetest/porttest/redistest"
	"github.com/anbturki/durarun/enginetest/testfault"
	"github.com/anbturki/durarun/protocol"
)

// Fault injection: the engine loses its database mid-run or its queue, or is replaced
// mid-run; every run ends correct and no step's side effect runs twice.

const (
	faultSettle    = 30 * time.Second
	faultCut       = 2 * time.Second
	faultLeaseMs   = 3000
	faultInvokeMs  = 2000
	faultReaperMs  = 250
	faultSleepMs   = 1500
	faultWorkflow  = "charge-and-ship"
	faultEventName = "order/placed"
	stepCharge     = "charge"
	stepShip       = "ship"
	stepPause      = "pause"
	faultRedisDB   = 10
)

// sideEffects counts each step's side effect, as a worker that charges a card would.
type sideEffects struct {
	mu     sync.Mutex
	counts map[string]int
}

func newSideEffects() *sideEffects { return &sideEffects{counts: map[string]int{}} }

func (s *sideEffects) do(step string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.counts[step]++
}

func (s *sideEffects) once(t *testing.T, steps ...string) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, step := range steps {
		if s.counts[step] != 1 {
			t.Fatalf("side effects = %v, want each of %v exactly once", s.counts, steps)
		}
	}
}

// chargePauseShip charges, sleeps, then ships, each step's side effect counted when the
// worker runs it.
func chargePauseShip(effects *sideEffects, sleepMs int64) invokeHandler {
	return func(req protocol.InvokeRequest) protocol.InvokeResult {
		switch {
		case !memoized(req, stepCharge):
			effects.do(stepCharge)
			return protocol.InvokeResult{Opcodes: []protocol.Opcode{stepRun(stepCharge, `"charged"`)}}
		case !memoized(req, stepPause):
			return protocol.InvokeResult{Opcodes: []protocol.Opcode{{Op: protocol.OpSleep, ID: protocol.HashStepID(stepPause), Name: stepPause, SleepMs: sleepMs}}}
		case !memoized(req, stepShip):
			effects.do(stepShip)
			return protocol.InvokeResult{Opcodes: []protocol.Opcode{stepRun(stepShip, `"shipped"`)}}
		}
		return done(`"ok"`)
	}
}

func faultRegistration(runner string) registration {
	return registration{App: appName, Runner: runner, Workflows: []protocol.RegisterWorkflow{onEvent(faultWorkflow, faultEventName)}}
}

func dsnBehind(t *testing.T, dsn string) (string, *testfault.Proxy) {
	t.Helper()
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	proxy := testfault.Start(t, u.Host)
	u.Host = proxy.Addr()
	return u.String(), proxy
}

func (e *engineUnderTest) waitFaultRun(runID string) runView {
	e.t.Helper()
	deadline := time.Now().Add(faultSettle)
	for {
		var run runView
		got := e.call(http.MethodGet, nsPath(namespaceA, "/runs/"+runID), namespaceA, nil)
		if got.status == http.StatusOK {
			got.decode(e.t, &run)
			if run.Status == "succeeded" {
				return run
			}
		}
		if time.Now().After(deadline) {
			e.t.Fatalf("run %s never succeeded: %d %s", runID, got.status, got.body)
		}
		time.Sleep(pollEvery)
	}
}

func (e *engineUnderTest) readyStatus() int {
	e.t.Helper()
	resp, err := http.Get(e.internal.URL + "/readyz")
	if err != nil {
		e.t.Fatalf("readyz: %v", err)
	}
	_ = resp.Body.Close()
	return resp.StatusCode
}

func TestARunSurvivesTheEngineLosingItsDatabaseMidRun(t *testing.T) {
	e, dsn := newHarness(t)
	proxied, proxy := dsnBehind(t, dsn)
	e.start(proxied, nil)
	e.ensureNamespace(namespaceA)
	effects := newSideEffects()
	e.connectWorker(namespaceA, "key-1", faultRegistration("w"), chargePauseShip(effects, faultSleepMs))
	e.waitWorkflow(namespaceA, faultWorkflow)
	runID := e.send(namespaceA, eventIn{Name: faultEventName, Data: []byte(`{}`)})[0].RunID
	e.waitStep(namespaceA, runID, stepPause, "waiting")

	proxy.Cut()
	time.Sleep(faultCut)
	if status := e.readyStatus(); status != http.StatusServiceUnavailable {
		t.Fatalf("readyz with the database cut = %d, want 503", status)
	}
	proxy.Restore()

	e.waitFaultRun(runID)
	effects.once(t, stepCharge, stepShip)
	if status := e.readyStatus(); status != http.StatusOK {
		t.Fatalf("readyz after the database returned = %d, want 200", status)
	}
}

func TestARunResumesOnAReplacementEngine(t *testing.T) {
	e, dsn := newHarness(t)
	first := e.start(dsn, nil)
	e.ensureNamespace(namespaceA)
	effects := newSideEffects()
	old := e.connectWorker(namespaceA, "key-1", faultRegistration("w1"), chargePauseShip(effects, faultSleepMs))
	e.waitWorkflow(namespaceA, faultWorkflow)
	runID := e.send(namespaceA, eventIn{Name: faultEventName, Data: []byte(`{}`)})[0].RunID
	e.waitStep(namespaceA, runID, stepPause, "waiting")

	_ = old.ws.CloseNow()
	first.Close()
	e.start(dsn, nil)
	e.connectWorker(namespaceA, "key-1", faultRegistration("w2"), chargePauseShip(effects, faultSleepMs))

	e.waitFaultRun(runID)
	effects.once(t, stepCharge, stepShip)
}

// With the Redis queue, an event accepted while Redis is unreachable is in Postgres but
// not on the queue; readiness fails meanwhile, and once Redis answers the queue resyncs
// from the store, so the run is driven without an engine restart.
func TestARunAcceptedWhileRedisIsDownIsDrivenOnceItReturns(t *testing.T) {
	e, dsn := newHarness(t)
	redisURL, proxy := dsnBehind(t, redistest.FreshRedis(t, faultRedisDB))
	e.start(dsn, func(c *embed.Config) {
		c.RedisURL = redisURL
		c.QueueKind = domain.QueueKindRedis
		c.LimiterKind = domain.LimiterKindInProcess
		c.TelemetryKind = domain.TelemetryKindInProcess
		c.RedisBlockMs = 50
	})
	e.ensureNamespace(namespaceA)
	effects := newSideEffects()
	e.connectWorker(namespaceA, "key-1", faultRegistration("w"), chargePauseShip(effects, 1))
	e.waitWorkflow(namespaceA, faultWorkflow)

	proxy.Cut()
	runID := e.send(namespaceA, eventIn{Name: faultEventName, Data: []byte(`{}`)})[0].RunID
	if status := e.readyStatus(); status != http.StatusServiceUnavailable {
		t.Fatalf("readyz with Redis cut = %d, want 503", status)
	}
	time.Sleep(faultCut)
	proxy.Restore()

	e.waitFaultRun(runID)
	effects.once(t, stepCharge, stepShip)
}
