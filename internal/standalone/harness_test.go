package standalone_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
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

	"github.com/anbturki/durarun/embed"
	"github.com/anbturki/durarun/enginetest/testpg"
	"github.com/anbturki/durarun/internal/apikeys"
	"github.com/anbturki/durarun/internal/standalone"
	"github.com/anbturki/durarun/protocol"
)

// The internal contract and the connect listener, driven from outside: every request a
// caller or a worker would send.
const (
	internalBase       = "/internal/workflows/v1"
	connectPath        = "/connect"
	connectSubprotocol = "duraton.connect.v0"
	callerKey          = "caller"
	problemContentType = "application/problem+json"
	namespaceA         = "ns_a"
	namespaceB         = "ns_b"
	appName            = "shop"
	settleWait         = 10 * time.Second
	pollEvery          = 25 * time.Millisecond
)

type engineUnderTest struct {
	t        *testing.T
	internal *httptest.Server
	connect  *httptest.Server
	keys     *apikeys.Keyring
	// keyOf holds each namespace's key, by namespace and then by the label a test names it.
	keyOf map[string]map[string]string
}

func newEngineUnderTest(t *testing.T) *engineUnderTest {
	t.Helper()
	e, dsn := newHarness(t)
	e.start(dsn, nil)
	return e
}

// newHarness is a harness on the scratch database, its engine not started yet.
func newHarness(t *testing.T) (*engineUnderTest, string) {
	t.Helper()
	dsn := testpg.DSN(t)
	testpg.Reset(t, dsn)
	e := &engineUnderTest{t: t, keys: &apikeys.Keyring{}, keyOf: map[string]map[string]string{}}
	e.key(namespaceA, callerKey)
	return e, dsn
}

// start runs an engine on dsn and points the listeners at it; tune adjusts its settings.
// The answer's Close stops it, as an engine replaced by another on the same database.
func (e *engineUnderTest) start(dsn string, tune func(*embed.Config)) *embed.Engine {
	e.t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	e.t.Cleanup(cancel)
	settings := embed.ConfigFromEnv()
	settings.DatabaseURL = dsn
	settings.ScheduleStartGrace = 0
	if tune != nil {
		tune(&settings)
	}
	engine, err := standalone.Start(ctx, standalone.Options{
		Settings: settings, Keys: e.keys, Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		e.t.Fatalf("start engine: %v", err)
	}
	engine.Close = sync.OnceFunc(engine.Close)
	e.t.Cleanup(engine.Close)
	e.internal = httptest.NewServer(engine.Internal)
	e.connect = httptest.NewServer(engine.Connect)
	e.t.Cleanup(e.internal.Close)
	e.t.Cleanup(e.connect.Close)
	return engine
}

// key is namespace's key under label, added to the engine's keyring on first use.
func (e *engineUnderTest) key(namespace, label string) string {
	e.t.Helper()
	if key, ok := e.keyOf[namespace][label]; ok {
		return key
	}
	key := apikeys.Prefix + rand.Text() + rand.Text()
	if _, err := e.keys.Add(namespace, key); err != nil {
		e.t.Fatalf("add key: %v", err)
	}
	if e.keyOf[namespace] == nil {
		e.keyOf[namespace] = map[string]string{}
	}
	e.keyOf[namespace][label] = key
	return key
}

type response struct {
	status      int
	contentType string
	body        []byte
}

func (r response) decode(t *testing.T, into any) {
	t.Helper()
	if err := json.Unmarshal(r.body, into); err != nil {
		t.Fatalf("decode %s: %v", r.body, err)
	}
}

// call sends one internal-contract request with the key of the namespace in the path.
func (e *engineUnderTest) call(method, path, namespace string, body any) response {
	e.t.Helper()
	return e.callWith(method, path, "Bearer "+e.key(namespace, callerKey), body)
}

func (e *engineUnderTest) callWith(method, path, authorization string, body any) response {
	e.t.Helper()
	var reader io.Reader
	if body != nil {
		encoded, _ := json.Marshal(body)
		reader = bytes.NewReader(encoded)
	}
	req, err := http.NewRequest(method, e.internal.URL+path, reader)
	if err != nil {
		e.t.Fatalf("request: %v", err)
	}
	if authorization != "" {
		req.Header.Set("Authorization", authorization)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		e.t.Fatalf("%s %s: %v", method, path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	got, _ := io.ReadAll(resp.Body)
	return response{status: resp.StatusCode, contentType: resp.Header.Get("Content-Type"), body: got}
}

func nsPath(namespace, rest string) string {
	return internalBase + "/namespaces/" + namespace + rest
}

type namespaceBody struct {
	LimitsVersion int64          `json:"limitsVersion"`
	Limits        map[string]int `json:"limits"`
}

// defaultLimits lets a test namespace schedule every second: the cases that fire schedules
// would otherwise wait the real minimum interval. A namespace pushed with no
// minScheduleIntervalSeconds, as an older caller does, holds the default 60.
var defaultLimits = map[string]int{"maxConcurrentRuns": 50, "maxConnections": 20, "maxQueuedRuns": 10_000, "minScheduleIntervalSeconds": 1}

func (e *engineUnderTest) ensureNamespace(namespace string) {
	e.t.Helper()
	got := e.call(http.MethodPut, nsPath(namespace, ""), namespace, namespaceBody{LimitsVersion: 1, Limits: defaultLimits})
	if got.status != http.StatusOK && got.status != http.StatusCreated {
		e.t.Fatalf("PUT namespace %s = %d %s", namespace, got.status, got.body)
	}
}

type eventIn struct {
	Name     string          `json:"name"`
	DedupeID string          `json:"dedupeId,omitempty"`
	Data     json.RawMessage `json:"data"`
}

type sendOutcome struct {
	EventID string `json:"eventId"`
	RunID   string `json:"runId"`
	Skipped bool   `json:"skipped"`
	Deduped bool   `json:"deduped"`
}

func (e *engineUnderTest) send(namespace string, events ...eventIn) []sendOutcome {
	e.t.Helper()
	got := e.call(http.MethodPost, nsPath(namespace, "/events"), namespace, map[string]any{"events": events})
	if got.status != http.StatusOK && got.status != http.StatusAccepted {
		e.t.Fatalf("POST events = %d %s", got.status, got.body)
	}
	var answer struct {
		Data []sendOutcome `json:"data"`
	}
	got.decode(e.t, &answer)
	if len(answer.Data) != len(events) {
		e.t.Fatalf("POST events answered %d outcomes for %d events: %s", len(answer.Data), len(events), got.body)
	}
	return answer.Data
}

type runView struct {
	ID             string              `json:"id"`
	WorkflowName   string              `json:"workflowName"`
	Status         string              `json:"status"`
	TriggerKind    string              `json:"triggerKind"`
	Error          *protocol.StepError `json:"error"`
	BuildID        string              `json:"buildId"`
	StartedBuildID string              `json:"startedBuildId"`
}

func (e *engineUnderTest) runs(namespace, workflow string) []runView {
	e.t.Helper()
	got := e.call(http.MethodGet, nsPath(namespace, "/runs?workflow="+workflow), namespace, nil)
	if got.status != http.StatusOK {
		e.t.Fatalf("GET runs = %d %s", got.status, got.body)
	}
	var page struct {
		Data       []runView `json:"data"`
		NextCursor *string   `json:"nextCursor"`
	}
	got.decode(e.t, &page)
	if !strings.Contains(string(got.body), `"nextCursor"`) {
		e.t.Fatalf("GET runs body %s has no nextCursor: lists answer { data, nextCursor }", got.body)
	}
	return page.Data
}

// waitRuns polls until done(runs) holds, failing with the last list after settleWait.
func (e *engineUnderTest) waitRuns(namespace, workflow, what string, done func([]runView) bool) []runView {
	e.t.Helper()
	deadline := time.Now().Add(settleWait)
	for {
		runs := e.runs(namespace, workflow)
		if done(runs) {
			return runs
		}
		if time.Now().After(deadline) {
			e.t.Fatalf("%s: runs of %s = %+v", what, workflow, runs)
		}
		time.Sleep(pollEvery)
	}
}

func countStatus(runs []runView, status string) int {
	n := 0
	for _, r := range runs {
		if r.Status == status {
			n++
		}
	}
	return n
}

// invokeHandler answers one replay pass the way an SDK would.
type invokeHandler func(req protocol.InvokeRequest) protocol.InvokeResult

type registration struct {
	App            string                      `json:"app"`
	Runner         string                      `json:"runner,omitempty"`
	BuildID        string                      `json:"buildId,omitempty"`
	MaxConcurrency int                         `json:"maxConcurrency,omitempty"`
	Workflows      []protocol.RegisterWorkflow `json:"workflows"`
}

type envelope struct {
	Type    string          `json:"type"`
	ID      string          `json:"id,omitempty"`
	Payload json.RawMessage `json:"payload,omitempty"`
}

type worker struct {
	ws    *websocket.Conn
	ctx   context.Context
	ended chan error
}

// connectWorker dials the connect listener as a worker holding keyID's key, registers,
// and answers every invoke with handle on its own goroutine.
func (e *engineUnderTest) connectWorker(ns, keyID string, reg registration, handle invokeHandler) *worker {
	e.t.Helper()
	header := http.Header{}
	header.Set("Authorization", "Bearer "+e.key(ns, keyID))
	return e.dialWorker(e.connect.URL+connectPath, header, reg, handle)
}

// dialWorker dials url as a worker sending header, registers, and answers every invoke
// with handle on its own goroutine.
func (e *engineUnderTest) dialWorker(url string, header http.Header, reg registration, handle invokeHandler) *worker {
	e.t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	e.t.Cleanup(cancel)
	ws, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(url, "http"),
		&websocket.DialOptions{Subprotocols: []string{connectSubprotocol}, HTTPHeader: header})
	if err != nil {
		e.t.Fatalf("dial connect listener: %v", err)
	}
	ws.SetReadLimit(-1)
	e.t.Cleanup(func() { _ = ws.CloseNow() })
	var hello envelope
	if err := wsjson.Read(ctx, ws, &hello); err != nil || hello.Type != "hello" {
		e.t.Fatalf("hello = %+v, %v", hello, err)
	}
	payload, _ := json.Marshal(reg)
	if err := wsjson.Write(ctx, ws, envelope{Type: "runner.register", Payload: payload}); err != nil {
		e.t.Fatalf("register: %v", err)
	}
	w := &worker{ws: ws, ctx: ctx, ended: make(chan error, 1)}
	go w.serve(handle)
	return w
}

func (w *worker) serve(handle invokeHandler) {
	for {
		var env envelope
		if err := wsjson.Read(w.ctx, w.ws, &env); err != nil {
			w.ended <- err
			return
		}
		if env.Type != "invoke" {
			continue
		}
		go func() {
			var req protocol.InvokeRequest
			_ = json.Unmarshal(env.Payload, &req)
			status, body := encodeResult(handle(req))
			result, _ := json.Marshal(map[string]any{"status": status, "body": body})
			_ = wsjson.Write(w.ctx, w.ws, envelope{Type: "invoke.result", ID: env.ID, Payload: result})
		}()
	}
}

func encodeResult(res protocol.InvokeResult) (int, json.RawMessage) {
	if res.Done {
		body, _ := json.Marshal(map[string]any{"data": res.Data, "logs": res.Logs})
		return http.StatusOK, body
	}
	body, _ := json.Marshal(map[string]any{"opcodes": res.Opcodes, "logs": res.Logs})
	return http.StatusPartialContent, body
}

// waitWorkflow polls GET /workflows until the worker's manifest is registered.
func (e *engineUnderTest) waitWorkflow(namespace, name string) {
	e.t.Helper()
	deadline := time.Now().Add(settleWait)
	for {
		got := e.call(http.MethodGet, nsPath(namespace, "/workflows/"+appName+"/"+name), namespace, nil)
		if got.status == http.StatusOK {
			return
		}
		if time.Now().After(deadline) {
			e.t.Fatalf("workflow %s never registered: %d %s", name, got.status, got.body)
		}
		time.Sleep(pollEvery)
	}
}

func done(data string) protocol.InvokeResult {
	return protocol.InvokeResult{Done: true, Data: json.RawMessage(data)}
}

func memoized(req protocol.InvokeRequest, step string) bool {
	_, ok := req.Steps[protocol.HashStepID(step)]
	return ok
}
