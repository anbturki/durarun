package connectgw

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/enginetest/testpg"
	"github.com/anbturki/durarun/internal/adapter/celfilter"
	"github.com/anbturki/durarun/internal/adapter/cronparse"
	"github.com/anbturki/durarun/internal/adapter/idgen"
	"github.com/anbturki/durarun/internal/adapter/runnerclient"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
	appregistry "github.com/anbturki/durarun/internal/app/registry"
	"github.com/anbturki/durarun/protocol"
)

func newTestHub(t *testing.T) (*Hub, *sqlstore.Store, string) {
	return newTestHubWith(t, Deps{Heartbeat: time.Hour})
}

func newTestHubWith(t *testing.T, d Deps) (*Hub, *sqlstore.Store, string) {
	t.Helper()
	store := testpg.Open(t, fake.NewClock(time.Now()))

	if d.Registrar == nil {
		d.Registrar = newRegistrar(t, store)
	}
	d.Store = store
	d.Chunks = store
	d.IDGen = idgen.New()
	d.Log = slog.New(slog.NewTextHandler(io.Discard, nil))
	if d.Heartbeat == 0 {
		d.Heartbeat = time.Hour
	}
	if d.RevokedKeyTTL == 0 {
		d.RevokedKeyTTL = time.Hour
	}
	gw := New(d)

	mux := http.NewServeMux()
	mux.Handle("GET /connect", authenticatedAs(domain.DefaultNamespaceID, gw.Handler()))
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/connect"
	return gw, store, wsURL
}

// authenticatedAs stands in for the engine's auth middleware, which resolves the runner's key
// to a namespace before the upgrade reaches the gateway.
func authenticatedAs(namespace string, next http.HandlerFunc) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		next(w, r.WithContext(domain.ContextWithNamespace(r.Context(), namespace)))
	})
}

func newRegistrar(t *testing.T, store *sqlstore.Store) Registrar {
	t.Helper()
	filter, err := celfilter.New()
	if err != nil {
		t.Fatalf("cel filter: %v", err)
	}
	return appregistry.New(appregistry.Deps{Reserved: domain.NoReservedApps{}, ModelRefs: domain.AnyModelRef{},
		Store: store, Runners: store, Filter: filter, Cron: cronparse.New(), Clock: fake.NewClock(time.Now()),
	})
}

// fakeRunner dials the gateway, completes the handshake, registers, and replies to
// invokes via reply(req) until the context ends. Returns the open socket so the
// test can close it to simulate a disconnect.
func fakeRunner(t *testing.T, ctx context.Context, wsURL string, reg registerPayload, reply func(protocol.InvokeRequest) resultPayload) *websocket.Conn {
	t.Helper()
	ws, _, err := websocket.Dial(ctx, wsURL, &websocket.DialOptions{Subprotocols: []string{Subprotocol}})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}

	var hello Envelope
	if err := wsjson.Read(ctx, ws, &hello); err != nil {
		t.Fatalf("read hello: %v", err)
	}
	if hello.Type != msgHello {
		t.Fatalf("first frame = %q, want hello", hello.Type)
	}

	payload, _ := json.Marshal(reg)
	if err := wsjson.Write(ctx, ws, Envelope{Type: msgRegister, Payload: payload}); err != nil {
		t.Fatalf("send register: %v", err)
	}

	if reply != nil {
		go func() {
			for {
				var env Envelope
				if err := wsjson.Read(ctx, ws, &env); err != nil {
					return
				}
				if env.Type != msgInvoke {
					continue
				}
				var req protocol.InvokeRequest
				_ = json.Unmarshal(env.Payload, &req)
				res := reply(req)
				body, _ := json.Marshal(res)
				_ = wsjson.Write(ctx, ws, Envelope{Type: msgResult, ID: env.ID, Payload: body})
			}
		}()
	}
	return ws
}

func waitResolve(t *testing.T, store *sqlstore.Store, app, runner string) string {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		url, err := store.ResolveRunnerURL(context.Background(), domain.DefaultNamespaceID, app, "wf", runner)
		if err == nil {
			return url
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("runner %q/%q never registered", app, runner)
	return ""
}

func TestConnectInvokeDone(t *testing.T) {
	gw, store, wsURL := newTestHub(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	fakeRunner(t, ctx, wsURL, registerPayload{App: "demo", Runner: "r1", Workflows: []protocol.RegisterWorkflow{{Name: "wf"}}},
		func(protocol.InvokeRequest) resultPayload {
			return resultPayload{Status: http.StatusOK, Body: json.RawMessage(`{"data":{"ok":true}}`)}
		})

	url := waitResolve(t, store, "demo", "r1")
	res, err := gw.Client().Invoke(ctx, "", url, protocol.InvokeRequest{Event: protocol.Event{Name: "wf"}})
	if err != nil {
		t.Fatalf("invoke: %v", err)
	}
	if !res.Done || string(res.Data) != `{"ok":true}` {
		t.Fatalf("got done=%v data=%s", res.Done, res.Data)
	}
}

func TestConnectInvokeOpcodes(t *testing.T) {
	gw, store, wsURL := newTestHub(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	fakeRunner(t, ctx, wsURL, registerPayload{App: "demo", Runner: "r1", Workflows: []protocol.RegisterWorkflow{{Name: "wf"}}},
		func(protocol.InvokeRequest) resultPayload {
			return resultPayload{Status: http.StatusPartialContent, Body: json.RawMessage(`{"opcodes":[{"op":"Sleep","id":"h","name":"nap","sleepMs":1000}],"logs":[]}`)}
		})

	url := waitResolve(t, store, "demo", "r1")
	res, err := gw.Client().Invoke(ctx, "", url, protocol.InvokeRequest{Event: protocol.Event{Name: "wf"}})
	if err != nil {
		t.Fatalf("invoke: %v", err)
	}
	if res.Done || len(res.Opcodes) != 1 || res.Opcodes[0].Op != protocol.OpSleep {
		t.Fatalf("got done=%v opcodes=%+v", res.Done, res.Opcodes)
	}
}

func TestConnectInvokeErrorIsRetriable(t *testing.T) {
	gw, store, wsURL := newTestHub(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	fakeRunner(t, ctx, wsURL, registerPayload{App: "demo", Runner: "r1", Workflows: []protocol.RegisterWorkflow{{Name: "wf"}}},
		func(protocol.InvokeRequest) resultPayload {
			return resultPayload{Status: http.StatusInternalServerError, Body: json.RawMessage(`{"error":"boom"}`)}
		})

	url := waitResolve(t, store, "demo", "r1")
	_, err := gw.Client().Invoke(ctx, "", url, protocol.InvokeRequest{Event: protocol.Event{Name: "wf"}})
	var re *runnerclient.RunnerError
	if !errors.As(err, &re) || !re.Retriable() {
		t.Fatalf("want retriable RunnerError, got %v", err)
	}
}

func TestConnectConcurrentInvokesCorrelate(t *testing.T) {
	gw, store, wsURL := newTestHub(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Echo the run id back so each caller can verify it got its own reply.
	fakeRunner(t, ctx, wsURL, registerPayload{App: "demo", Runner: "r1", Workflows: []protocol.RegisterWorkflow{{Name: "wf"}}},
		func(req protocol.InvokeRequest) resultPayload {
			body, _ := json.Marshal(struct {
				Data string `json:"data"`
			}{Data: req.Ctx.RunID})
			return resultPayload{Status: http.StatusOK, Body: body}
		})

	url := waitResolve(t, store, "demo", "r1")
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		runID := "run-" + string(rune('a'+i))
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := gw.Client().Invoke(ctx, "", url, protocol.InvokeRequest{Ctx: protocol.RunCtx{RunID: runID}})
			if err != nil {
				t.Errorf("invoke %s: %v", runID, err)
				return
			}
			if string(res.Data) != `"`+runID+`"` {
				t.Errorf("invoke %s got data %s", runID, res.Data)
			}
		}()
	}
	wg.Wait()
}

// registerHook exposes the instant a runner's endpoint row lands, which is the earliest
// moment any caller elsewhere in the engine can resolve that URL.
type registerHook struct {
	inner Registrar
	after func(url string)
}

func (h *registerHook) Register(ctx context.Context, namespace string, req protocol.RegisterRequest) error {
	if err := h.inner.Register(ctx, namespace, req); err != nil {
		return err
	}
	h.after(req.URL)
	return nil
}

// Registration is what makes a runner resolvable, so the socket has to be routable by the
// time it happens. It was not: the gateway registered first and joined the routing table
// afterwards, and a dispatch landing in between was answered with a retriable 503 for a
// runner that was already connected, spending the run's transient budget for nothing.
//
// The assertion reads the routing table rather than issuing an invoke because it runs on
// the gateway's own goroutine, which has not reached its read loop yet: a real invoke
// would have no one to read its reply and would block until the test's deadline.
func TestASocketIsRoutableBeforeItsEndpointIsPublished(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	hook := &registerHook{}
	gw, store, wsURL := newTestHubWith(t, Deps{Heartbeat: time.Hour, Registrar: hook})
	hook.inner = newRegistrar(t, store)

	routable := make(chan bool, 1)
	hook.after = func(url string) {
		routable <- gw.reg.get(strings.TrimPrefix(url, domain.RunnerConnScheme)) != nil
	}

	fakeRunner(t, ctx, wsURL, registerPayload{App: "demo", Runner: "r1", Workflows: []protocol.RegisterWorkflow{{Name: "wf"}}}, nil)

	select {
	case ok := <-routable:
		if !ok {
			t.Fatal("the endpoint row was published before the socket could be routed to")
		}
	case <-ctx.Done():
		t.Fatal("the runner never registered")
	}
}

// waitForChunk polls a run's timeline for an ai_chunk row carrying delta, returning
// it once it lands (the append is async to the test's write) or failing on timeout.
func waitForChunk(t *testing.T, store *sqlstore.Store, runID, delta string) domain.AIChunkPayload {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		frames, err := store.ListRunTimeline(context.Background(), domain.ListRunTimelineOptions{RunID: runID, From: 0, Limit: 100})
		if err != nil {
			t.Fatalf("list timeline: %v", err)
		}
		for _, f := range frames {
			if f.Kind != domain.TimelineKindAIChunk {
				continue
			}
			var p domain.AIChunkPayload
			if err := json.Unmarshal(f.Payload, &p); err != nil {
				t.Fatalf("decode chunk: %v", err)
			}
			if p.Delta == delta {
				return p
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("chunk %q never appeared on run %q timeline", delta, runID)
	return domain.AIChunkPayload{}
}

func TestStreamChunkAppendsToRunTimeline(t *testing.T) {
	_, store, wsURL := newTestHub(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if _, err := store.CreateRun(ctx, domain.CreateRunInput{ID: "run-1", WorkflowName: "wf", App: "demo", NamespaceID: domain.DefaultNamespaceID}); err != nil {
		t.Fatalf("create run: %v", err)
	}

	ws := fakeRunner(t, ctx, wsURL, registerPayload{App: "demo", Runner: "r1", Workflows: []protocol.RegisterWorkflow{{Name: "wf"}}}, nil)
	waitResolve(t, store, "demo", "r1")

	ttft := 238
	chunk, _ := json.Marshal(streamChunkPayload{RunID: "run-1", Step: "gen", Attempt: 1, Index: 0, Delta: "Hello ", TTFTMs: &ttft})
	if err := wsjson.Write(ctx, ws, Envelope{Type: msgStreamChunk, Payload: chunk}); err != nil {
		t.Fatalf("send chunk: %v", err)
	}

	got := waitForChunk(t, store, "run-1", "Hello ")
	if got.Step != "gen" || got.Index != 0 || got.TTFTMs == nil || *got.TTFTMs != 238 {
		t.Fatalf("chunk = %+v, want step=gen index=0 ttft=238", got)
	}
}

func TestStreamChunkCrossNamespaceIsDropped(t *testing.T) {
	_, store, wsURL := newTestHub(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// The run lives in another tenant; the connection is authenticated to the default
	// namespace, so its chunk must not reach this run.
	if _, err := store.CreateRun(ctx, domain.CreateRunInput{ID: "run-other", WorkflowName: "wf", App: "demo", NamespaceID: "tenant-b"}); err != nil {
		t.Fatalf("create run: %v", err)
	}

	ws := fakeRunner(t, ctx, wsURL, registerPayload{App: "demo", Runner: "r1", Workflows: []protocol.RegisterWorkflow{{Name: "wf"}}}, nil)
	waitResolve(t, store, "demo", "r1")

	chunk, _ := json.Marshal(streamChunkPayload{RunID: "run-other", Step: "gen", Attempt: 1, Index: 0, Delta: "leak"})
	if err := wsjson.Write(ctx, ws, Envelope{Type: msgStreamChunk, Payload: chunk}); err != nil {
		t.Fatalf("send chunk: %v", err)
	}

	// Give the append a chance to (not) happen, then assert the timeline stayed empty
	// of chunks. A cross-namespace chunk is silently dropped, never appended.
	time.Sleep(200 * time.Millisecond)
	frames, err := store.ListRunTimeline(ctx, domain.ListRunTimelineOptions{RunID: "run-other", From: 0, Limit: 100})
	if err != nil {
		t.Fatalf("list timeline: %v", err)
	}
	for _, f := range frames {
		if f.Kind == domain.TimelineKindAIChunk {
			t.Fatalf("cross-namespace chunk was appended: %s", f.Payload)
		}
	}
}

func TestDisconnectEvictsEndpoint(t *testing.T) {
	_, store, wsURL := newTestHub(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	ws := fakeRunner(t, ctx, wsURL, registerPayload{App: "demo", Runner: "r1", Workflows: []protocol.RegisterWorkflow{{Name: "wf"}}}, nil)
	waitResolve(t, store, "demo", "r1")

	_ = ws.Close(websocket.StatusNormalClosure, "bye")

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := store.ResolveRunnerURL(context.Background(), domain.DefaultNamespaceID, "demo", "wf", "r1"); errors.Is(err, domain.ErrRunnerNotFound) {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("endpoint row was not evicted after disconnect")
}

func TestInvokeUnknownConnIsRetriable(t *testing.T) {
	gw, _, _ := newTestHub(t)
	_, err := gw.Client().Invoke(context.Background(), "", domain.RunnerConnScheme+"missing", protocol.InvokeRequest{})
	var re *runnerclient.RunnerError
	if !errors.As(err, &re) || !re.Retriable() {
		t.Fatalf("want retriable RunnerError for missing conn, got %v", err)
	}
}

func TestHandshakeTimeoutDropsSilentClient(t *testing.T) {
	_, store, wsURL := newTestHubWith(t, Deps{RegisterTimeout: 200 * time.Millisecond})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	ws, _, err := websocket.Dial(ctx, wsURL, &websocket.DialOptions{Subprotocols: []string{Subprotocol}})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = ws.CloseNow() }()

	var hello Envelope
	if err := wsjson.Read(ctx, ws, &hello); err != nil {
		t.Fatalf("read hello: %v", err)
	}

	// Never send runner.register; the server must drop us once RegisterTimeout elapses.
	if _, _, err := ws.Read(ctx); err == nil {
		t.Fatal("expected the server to close the connection after the register timeout")
	}
	if _, err := store.ResolveRunnerURL(context.Background(), domain.DefaultNamespaceID, "demo", "wf", ""); !errors.Is(err, domain.ErrRunnerNotFound) {
		t.Fatalf("a silent client must not register a runner, got %v", err)
	}
}

func TestInvokeTimesOutOnStalledRunner(t *testing.T) {
	gw, store, wsURL := newTestHubWith(t, Deps{InvokeTimeout: 200 * time.Millisecond})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Register but never reply to invokes (reply == nil): a live-but-stalled runner.
	fakeRunner(t, ctx, wsURL, registerPayload{App: "demo", Runner: "r1", Workflows: []protocol.RegisterWorkflow{{Name: "wf"}}}, nil)
	url := waitResolve(t, store, "demo", "r1")

	start := time.Now()
	_, err := gw.Client().Invoke(ctx, "", url, protocol.InvokeRequest{Event: protocol.Event{Name: "wf"}})
	if err == nil {
		t.Fatal("expected a timeout error from a stalled runner")
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("invoke should have timed out near 200ms, took %s", elapsed)
	}
}

// A connected runner's endpoint used to be immortal: it was live until something deleted
// it, and startup deleted every one of them at once. It now ages out on the same terms as
// an HTTP runner endpoint, which is what lets a gateway's rows outlive it by a bounded window
// instead of being cleared by whichever process happens to start next.
func TestConnRowGoesStaleWithoutATouch(t *testing.T) {
	ctx := context.Background()
	clock, store := storeWithClock(t)
	url := domain.RunnerConnScheme + "abandoned"
	registerConnRunner(t, store, "r1", url)

	if _, err := store.ResolveRunnerURL(ctx, domain.DefaultNamespaceID, "demo", "wf", "r1"); err != nil {
		t.Fatalf("a freshly registered connection should resolve: %v", err)
	}

	clock.Advance(pastTheStaleTTL)

	if _, err := store.ResolveRunnerURL(ctx, domain.DefaultNamespaceID, "demo", "wf", "r1"); !errors.Is(err, domain.ErrRunnerNotFound) {
		t.Fatalf("an untouched connection should have aged out, got %v", err)
	}
}

func TestTouchKeepsAConnRowLive(t *testing.T) {
	ctx := context.Background()
	clock, store := storeWithClock(t)
	url := domain.RunnerConnScheme + "held"
	registerConnRunner(t, store, "r1", url)

	// Two windows with a heartbeat in the middle: the row survives a span it would not
	// have survived unattended, which is what distinguishes a touch from a fresh register.
	for range 2 {
		clock.Advance(pastTheStaleTTL)
		if err := store.TouchRunner(ctx, url); err != nil {
			t.Fatalf("touch: %v", err)
		}
	}

	if _, err := store.ResolveRunnerURL(ctx, domain.DefaultNamespaceID, "demo", "wf", "r1"); err != nil {
		t.Fatalf("a touched connection should still resolve: %v", err)
	}
}

// pastTheStaleTTL clears the store's default runner TTL with room to spare, so the test
// does not sit exactly on the boundary it is asserting about.
const pastTheStaleTTL = 2 * time.Minute

func storeWithClock(t *testing.T) (*fake.Clock, *sqlstore.Store) {
	t.Helper()
	clock := fake.NewClock(time.Now())
	store := testpg.Open(t, clock)
	return clock, store
}

func registerConnRunner(t *testing.T, store *sqlstore.Store, runnerID, url string) {
	t.Helper()
	err := store.Register(context.Background(), domain.RunnerRegistration{
		NamespaceID: domain.DefaultNamespaceID, App: "demo",
		RunnerID: runnerID, URL: url, Workflows: []string{"wf"},
	})
	if err != nil {
		t.Fatalf("register %s: %v", runnerID, err)
	}
}

func TestHandshakeAdvertisesVersionAndRejectsMismatch(t *testing.T) {
	_, store, wsURL := newTestHub(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	ws, _, err := websocket.Dial(ctx, wsURL, &websocket.DialOptions{Subprotocols: []string{Subprotocol}})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = ws.CloseNow() }()

	var hello Envelope
	if err := wsjson.Read(ctx, ws, &hello); err != nil {
		t.Fatalf("read hello: %v", err)
	}
	var hp helloPayload
	if err := json.Unmarshal(hello.Payload, &hp); err != nil {
		t.Fatalf("hello payload: %v", err)
	}
	if hp.ProtocolVersion != protocol.Version {
		t.Fatalf("hello version = %d, want %d", hp.ProtocolVersion, protocol.Version)
	}

	bad := protocol.Version + 99
	payload, _ := json.Marshal(registerPayload{App: "demo", Runner: "r1", ProtocolVersion: &bad, Workflows: []protocol.RegisterWorkflow{{Name: "wf"}}})
	if err := wsjson.Write(ctx, ws, Envelope{Type: msgRegister, Payload: payload}); err != nil {
		t.Fatalf("send register: %v", err)
	}

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if _, err := store.ResolveRunnerURL(context.Background(), domain.DefaultNamespaceID, "demo", "wf", "r1"); err == nil {
			t.Fatal("incompatible runner should not have registered")
		}
		time.Sleep(5 * time.Millisecond)
	}
}
