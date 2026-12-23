package connectgw

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/enginetest/testpg"
	"github.com/anbturki/durarun/internal/adapter/idgen"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
	"github.com/anbturki/durarun/protocol"
)

// The connect front. Close reasons are CONNECT_CLOSE_REASONS.
const (
	testKeyHeader          = "X-Test-Key-Id"
	reasonKeyRevoked       = "api_key_revoked"
	reasonNotEnabled       = "workflows_not_enabled"
	reasonConnectionLimit  = "connection_limit_reached"
	reasonFlowInvalid      = "flow_control_invalid"
	maxBuildIDLength       = 128
	maxWorkerConcurrency   = 1000
	frontWait              = 2 * time.Second
	manifestBuildIDPattern = `^m:[0-9a-f]{64}$`
)

var manifestBuildID = regexp.MustCompile(manifestBuildIDPattern)

type frontGateway struct {
	gw    *Hub
	store *sqlstore.Store
	wsURL string
}

// newFrontGateway stands in for the connect listener's token check: the namespace is the
// default one and the key id comes from a test header.
func newFrontGateway(t *testing.T) frontGateway {
	t.Helper()
	store := testpg.Open(t, fake.NewClock(time.Now()))
	gw := New(Deps{
		Registrar: newRegistrar(t, store), Store: store, Chunks: store, IDGen: idgen.New(),
		Log: slog.New(slog.NewTextHandler(io.Discard, nil)), Heartbeat: time.Hour, RevokedKeyTTL: time.Hour,
	})
	mux := http.NewServeMux()
	mux.Handle("GET /connect", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := domain.ContextWithNamespace(r.Context(), domain.DefaultNamespaceID)
		ctx = ContextWithKeyID(ctx, r.Header.Get(testKeyHeader))
		gw.Handler()(w, r.WithContext(ctx))
	}))
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return frontGateway{gw: gw, store: store, wsURL: "ws" + strings.TrimPrefix(srv.URL, "http") + "/connect"}
}

type frontRunner struct {
	ws  *websocket.Conn
	ctx context.Context
}

func (f frontGateway) dial(t *testing.T, keyID string, reg registerPayload) frontRunner {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	header := http.Header{}
	header.Set(testKeyHeader, keyID)
	ws, _, err := websocket.Dial(ctx, f.wsURL, &websocket.DialOptions{Subprotocols: []string{Subprotocol}, HTTPHeader: header})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = ws.CloseNow() })
	var hello Envelope
	if err := wsjson.Read(ctx, ws, &hello); err != nil || hello.Type != msgHello {
		t.Fatalf("hello = %+v, %v", hello, err)
	}
	payload, _ := json.Marshal(reg)
	if err := wsjson.Write(ctx, ws, Envelope{Type: msgRegister, Payload: payload}); err != nil {
		t.Fatalf("send register: %v", err)
	}
	return frontRunner{ws: ws, ctx: ctx}
}

// answerInvokes replies "done" to every invoke until the socket closes, and reports the
// close status it ended with.
func (r frontRunner) answerInvokes() <-chan error {
	ended := make(chan error, 1)
	go func() {
		for {
			var env Envelope
			if err := wsjson.Read(r.ctx, r.ws, &env); err != nil {
				ended <- err
				return
			}
			if env.Type != msgInvoke {
				continue
			}
			body, _ := json.Marshal(resultPayload{Status: http.StatusOK, Body: json.RawMessage(`{"data":"ok"}`)})
			_ = wsjson.Write(r.ctx, r.ws, Envelope{Type: msgResult, ID: env.ID, Payload: body})
		}
	}()
	return ended
}

func expectClosedWith(t *testing.T, ended <-chan error, code websocket.StatusCode, reason string) {
	t.Helper()
	select {
	case err := <-ended:
		var closed websocket.CloseError
		if !errors.As(err, &closed) || closed.Code != code || !strings.HasPrefix(closed.Reason, reason) {
			t.Fatalf("socket ended with %v, want close %d %q", err, code, reason)
		}
	case <-time.After(frontWait):
		t.Fatalf("socket still open, want close %d %q", code, reason)
	}
}

func expectOpen(t *testing.T, ended <-chan error) {
	t.Helper()
	select {
	case err := <-ended:
		t.Fatalf("socket closed (%v), want it open", err)
	case <-time.After(frontWait / 4):
	}
}

func wfManifest(names ...string) []protocol.RegisterWorkflow {
	out := make([]protocol.RegisterWorkflow, 0, len(names))
	for _, name := range names {
		out = append(out, protocol.RegisterWorkflow{Name: name})
	}
	return out
}

func (f frontGateway) endpoint(t *testing.T, runner string) domain.RunnerEndpoint {
	t.Helper()
	waitResolve(t, f.store, "app", runner)
	return f.listed(t, runner)
}

// listed reads the runner from the runner list, which keeps a draining runner that
// dispatch no longer resolves.
func (f frontGateway) listed(t *testing.T, runner string) domain.RunnerEndpoint {
	t.Helper()
	runners, err := f.store.ListRunners(context.Background(), domain.DefaultNamespaceID, "app")
	if err != nil {
		t.Fatalf("list runners: %v", err)
	}
	for _, r := range runners {
		if r.RunnerID == runner {
			return r
		}
	}
	t.Fatalf("runner %q not listed in %+v", runner, runners)
	return domain.RunnerEndpoint{}
}

func TestRegisterRecordsBuildIDAndMaxConcurrency(t *testing.T) {
	f := newFrontGateway(t)
	r := f.dial(t, "key-1", registerPayload{App: "app", Runner: "r1", BuildID: "build-7", MaxConcurrency: 4, Workflows: wfManifest("wf")})
	r.answerInvokes()
	got := f.endpoint(t, "r1")
	if got.BuildID != "build-7" || got.MaxConcurrency != 4 || got.KeyID != "key-1" {
		t.Fatalf("endpoint = %+v, want build-7, maxConcurrency 4, key-1", got)
	}
}

func TestRegisterWithoutBuildIDRecordsTheManifestHash(t *testing.T) {
	f := newFrontGateway(t)
	f.dial(t, "key-1", registerPayload{App: "app", Runner: "same-a", Workflows: wfManifest("wf", "other")}).answerInvokes()
	f.dial(t, "key-1", registerPayload{App: "app", Runner: "same-b", Workflows: wfManifest("wf", "other")}).answerInvokes()
	f.dial(t, "key-1", registerPayload{App: "app", Runner: "changed", Workflows: wfManifest("wf")}).answerInvokes()
	a, b, changed := f.endpoint(t, "same-a").BuildID, f.endpoint(t, "same-b").BuildID, f.endpoint(t, "changed").BuildID
	if !manifestBuildID.MatchString(a) {
		t.Fatalf("build id = %q, want %s", a, manifestBuildIDPattern)
	}
	if a != b || a == changed {
		t.Fatalf("build ids = %q, %q, %q; want equal for one manifest and different for another", a, b, changed)
	}
}

func TestRegisterRefusesOutOfBoundsFields(t *testing.T) {
	cases := map[string]registerPayload{
		"a build id over 128 characters": {BuildID: strings.Repeat("b", maxBuildIDLength+1)},
		"maxConcurrency above 1,000":     {MaxConcurrency: maxWorkerConcurrency + 1},
		"a negative maxConcurrency":      {MaxConcurrency: -1},
	}
	for name, reg := range cases {
		t.Run(name, func(t *testing.T) {
			f := newFrontGateway(t)
			reg.App, reg.Runner, reg.Workflows = "app", "bad", wfManifest("wf")
			expectClosedWith(t, f.dial(t, "key-1", reg).answerInvokes(), websocket.StatusPolicyViolation, "")
		})
	}
}

func TestDrainMarksTheRunnerDraining(t *testing.T) {
	f := newFrontGateway(t)
	r := f.dial(t, "key-1", registerPayload{App: "app", Runner: "drainer", Workflows: wfManifest("wf")})
	r.answerInvokes()
	f.endpoint(t, "drainer")
	if err := wsjson.Write(r.ctx, r.ws, Envelope{Type: msgDrain}); err != nil {
		t.Fatalf("send drain: %v", err)
	}
	deadline := time.Now().Add(frontWait)
	for f.listed(t, "drainer").DrainingSince == nil {
		if time.Now().After(deadline) {
			t.Fatal("runner list never showed the runner draining")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if _, err := f.store.ResolveRunnerURL(context.Background(), domain.DefaultNamespaceID, "app", "wf", "drainer"); !errors.Is(err, domain.ErrRunnerNotFound) {
		t.Fatalf("resolve a draining runner: err = %v, want domain.ErrRunnerNotFound (dispatch passes it by)", err)
	}
}

func TestUnknownMessageTypesAreIgnored(t *testing.T) {
	f := newFrontGateway(t)
	r := f.dial(t, "key-1", registerPayload{App: "app", Runner: "future", Workflows: wfManifest("wf")})
	if err := wsjson.Write(r.ctx, r.ws, Envelope{Type: "runner.from_the_future", Payload: json.RawMessage(`{"x":1}`)}); err != nil {
		t.Fatalf("send unknown frame: %v", err)
	}
	ended := r.answerInvokes()
	url := f.endpoint(t, "future").URL
	res, err := f.gw.Client().Invoke(r.ctx, domain.DefaultNamespaceID, url, protocol.InvokeRequest{})
	if err != nil || !res.Done {
		t.Fatalf("invoke after an unknown frame = %+v, %v", res, err)
	}
	expectOpen(t, ended)
}

func TestCloseByKeyClosesOnlyThatKeysSockets(t *testing.T) {
	f := newFrontGateway(t)
	revoked := f.dial(t, "key-revoked", registerPayload{App: "app", Runner: "r-revoked", Workflows: wfManifest("wf")})
	kept := f.dial(t, "key-kept", registerPayload{App: "app", Runner: "r-kept", Workflows: wfManifest("wf")})
	revokedEnded, keptEnded := revoked.answerInvokes(), kept.answerInvokes()
	f.endpoint(t, "r-revoked")
	f.endpoint(t, "r-kept")

	if n := f.gw.CloseByKey("another-namespace", "key-revoked"); n != 0 {
		t.Fatalf("CloseByKey in another namespace closed %d sockets, want 0", n)
	}
	if n := f.gw.CloseByKey(domain.DefaultNamespaceID, "key-revoked"); n != 1 {
		t.Fatalf("CloseByKey closed %d sockets, want 1", n)
	}
	expectClosedWith(t, revokedEnded, websocket.StatusPolicyViolation, reasonKeyRevoked)
	expectOpen(t, keptEnded)
}

func TestCloseAllClosesEverySocketOfTheNamespace(t *testing.T) {
	f := newFrontGateway(t)
	first := f.dial(t, "key-1", registerPayload{App: "app", Runner: "r1", Workflows: wfManifest("wf")})
	second := f.dial(t, "key-2", registerPayload{App: "app", Runner: "r2", Workflows: wfManifest("wf")})
	firstEnded, secondEnded := first.answerInvokes(), second.answerInvokes()
	f.endpoint(t, "r1")
	f.endpoint(t, "r2")

	if n := f.gw.ConnectionCount(domain.DefaultNamespaceID); n != 2 {
		t.Fatalf("ConnectionCount = %d, want 2", n)
	}
	if n := f.gw.ConnectionCount("another-namespace"); n != 0 {
		t.Fatalf("ConnectionCount of another namespace = %d, want 0", n)
	}
	if n := f.gw.CloseAll("another-namespace"); n != 0 {
		t.Fatalf("CloseAll in another namespace closed %d sockets, want 0", n)
	}
	expectOpen(t, firstEnded)
	if n := f.gw.CloseAll(domain.DefaultNamespaceID); n != 2 {
		t.Fatalf("CloseAll closed %d sockets, want 2", n)
	}
	expectClosedWith(t, firstEnded, websocket.StatusPolicyViolation, reasonNotEnabled)
	expectClosedWith(t, secondEnded, websocket.StatusPolicyViolation, reasonNotEnabled)
}

func TestSuspendedNamespaceIsRefusedAfterHello(t *testing.T) {
	f := newFrontGateway(t)
	at := time.Now()
	if _, _, err := f.store.SetNamespaceSuspended(context.Background(), domain.DefaultNamespaceID, &at); err != nil {
		t.Fatalf("suspend: %v", err)
	}
	r := f.dial(t, "key-1", registerPayload{App: "app", Runner: "r1", Workflows: wfManifest("wf")})
	expectClosedWith(t, r.answerInvokes(), websocket.StatusPolicyViolation, reasonNotEnabled)
}

func TestConnectionCapPerNamespace(t *testing.T) {
	f := newFrontGateway(t)
	limits := domain.NamespaceLimits{MaxConnections: 1, MaxConcurrentRuns: 10}
	if _, err := f.store.EnsureNamespace(context.Background(), domain.NamespaceSpec{ID: domain.DefaultNamespaceID, Limits: limits, LimitsVersion: 1}); err != nil {
		t.Fatalf("ensure namespace: %v", err)
	}
	first := f.dial(t, "key-1", registerPayload{App: "app", Runner: "r1", Workflows: wfManifest("wf")})
	firstEnded := first.answerInvokes()
	f.endpoint(t, "r1")
	second := f.dial(t, "key-1", registerPayload{App: "app", Runner: "r2", Workflows: wfManifest("wf")})
	expectClosedWith(t, second.answerInvokes(), websocket.StatusTryAgainLater, reasonConnectionLimit)
	expectOpen(t, firstEnded)
}

func TestInvalidFlowControlCombinationClosesTheSocket(t *testing.T) {
	f := newFrontGateway(t)
	wf := protocol.RegisterWorkflow{
		Name:      "wf",
		Batch:     &protocol.BatchConfig{MaxSize: 10, TimeoutMs: 1000},
		RateLimit: &protocol.RateConfig{Limit: 1, PerMs: 1000},
	}
	r := f.dial(t, "key-1", registerPayload{App: "app", Runner: "r1", Workflows: []protocol.RegisterWorkflow{wf}})
	expectClosedWith(t, r.answerInvokes(), websocket.StatusPolicyViolation, reasonFlowInvalid)
}

// headerAdmission admits a dial whose header names a key, into the default namespace.
type headerAdmission struct{}

func (headerAdmission) Admit(r *http.Request) (string, string, bool) {
	keyID := r.Header.Get(testKeyHeader)
	return domain.DefaultNamespaceID, keyID, keyID != ""
}

func newListener(t *testing.T) (*httptest.Server, *sqlstore.Store) {
	t.Helper()
	store := testpg.Open(t, fake.NewClock(time.Now()))
	gw := New(Deps{
		Registrar: newRegistrar(t, store), Store: store, Chunks: store, IDGen: idgen.New(),
		Log: slog.New(slog.NewTextHandler(io.Discard, nil)), Heartbeat: time.Hour, RevokedKeyTTL: time.Hour,
	})
	srv := httptest.NewServer(gw.Listener(headerAdmission{}, http.NotFoundHandler()))
	t.Cleanup(srv.Close)
	return srv, store
}

func TestListenerServesOnlyConnectAndReadiness(t *testing.T) {
	srv, _ := newListener(t)
	for _, path := range []string{"/events", "/runs", "/mcp", "/internal/workflows/v1/namespaces/default"} {
		resp, err := http.Get(srv.URL + path)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound {
			t.Errorf("GET %s = %d, want 404 on the connect listener", path, resp.StatusCode)
		}
	}
}

func TestListenerRefusesADialItsAdmissionRefuses(t *testing.T) {
	srv, _ := newListener(t)
	resp, err := http.Get(srv.URL + "/connect")
	if err != nil {
		t.Fatalf("GET /connect: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable || !strings.Contains(string(body), `"unavailable"`) {
		t.Fatalf("GET /connect = %d %s, want 503 problem unavailable", resp.StatusCode, body)
	}
}

func TestListenerAdmitsADialIntoTheNamespaceItsAdmissionNames(t *testing.T) {
	srv, store := newListener(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	header := http.Header{}
	header.Set(testKeyHeader, "key-worker")
	ws, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(srv.URL, "http")+"/connect",
		&websocket.DialOptions{Subprotocols: []string{Subprotocol}, HTTPHeader: header})
	if err != nil {
		t.Fatalf("dial an admitted key: %v", err)
	}
	defer func() { _ = ws.CloseNow() }()
	var hello Envelope
	if err := wsjson.Read(ctx, ws, &hello); err != nil || hello.Type != msgHello {
		t.Fatalf("hello = %+v, %v", hello, err)
	}
	payload, _ := json.Marshal(registerPayload{App: "app", Runner: "worker-1", Workflows: wfManifest("wf")})
	if err := wsjson.Write(ctx, ws, Envelope{Type: msgRegister, Payload: payload}); err != nil {
		t.Fatalf("register: %v", err)
	}
	waitResolve(t, store, "app", "worker-1")
}
