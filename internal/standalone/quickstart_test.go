package standalone_test

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/testpg"
	"github.com/anbturki/durarun/internal/apikeys"
	"github.com/anbturki/durarun/internal/standalone"
	"github.com/anbturki/durarun/protocol"
)

type publicAPI struct {
	t   *testing.T
	url string
	key string
}

func (p publicAPI) call(method, path, key string, body []byte) response {
	p.t.Helper()
	req, err := http.NewRequest(method, p.url+standalone.PublicBase+path, bytes.NewReader(body))
	if err != nil {
		p.t.Fatalf("request: %v", err)
	}
	if key != "" {
		req.Header.Set(apikeys.APIKeyHeader, key)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		p.t.Fatalf("%s %s: %v", method, path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	got, _ := io.ReadAll(resp.Body)
	return response{status: resp.StatusCode, contentType: resp.Header.Get("Content-Type"), body: got}
}

func (p publicAPI) waitStatus(workflow, status string) {
	p.t.Helper()
	deadline := time.Now().Add(settleWait)
	for {
		got := p.call(http.MethodGet, "/runs?workflow="+workflow, p.key, nil)
		var page struct {
			Data []runView `json:"data"`
		}
		got.decode(p.t, &page)
		if countStatus(page.Data, status) == 1 {
			return
		}
		if time.Now().After(deadline) {
			p.t.Fatalf("runs of %s = %s, want one %s", workflow, got.body, status)
		}
		time.Sleep(pollEvery)
	}
}

// The quickstart: an engine started from one configured key creates its namespace, runs a
// workflow a worker registers over the public path, takes one event as a client sends it,
// and refuses a call that holds no key, every internal path and the namespace's own
// lifecycle; readiness answers its status alone.
func TestTheQuickstartRunsAWorkflowAndRefusesACallWithoutAKey(t *testing.T) {
	dsn := testpg.DSN(t)
	testpg.Reset(t, dsn)
	secret := make([]byte, 32)
	_, _ = rand.Read(secret)
	key := apikeys.Prefix + hex.EncodeToString(secret)
	keys, err := apikeys.Parse(domain.DefaultNamespaceID + "=" + key)
	if err != nil {
		t.Fatalf("parse keys: %v", err)
	}
	e := &engineUnderTest{t: t, keys: keys, keyOf: map[string]map[string]string{domain.DefaultNamespaceID: {callerKey: key}}}
	engine := e.start(dsn, nil)
	front := httptest.NewServer(standalone.NewFront(keys, engine.Internal, engine.Connect))
	t.Cleanup(front.Close)
	api := publicAPI{t: t, url: front.URL, key: key}

	header := http.Header{}
	header.Set(apikeys.APIKeyHeader, key)
	e.dialWorker(front.URL+standalone.PublicBase+"/connect", header, registration{App: appName, Runner: "w", Workflows: []protocol.RegisterWorkflow{onEvent("greet", "greeting/asked")}},
		func(protocol.InvokeRequest) protocol.InvokeResult { return done(`"hello"`) })
	e.waitWorkflow(domain.DefaultNamespaceID, "greet")

	sent := api.call(http.MethodPost, "/events", key, []byte(`{"name":"greeting/asked","data":{}}`))
	var outcome map[string]json.RawMessage
	sent.decode(t, &outcome)
	if sent.status != http.StatusAccepted || outcome["woke"] == nil {
		t.Fatalf("POST one event = %d %s, want 202 and its own outcome", sent.status, sent.body)
	}
	api.waitStatus("greet", "succeeded")

	if got := api.call(http.MethodGet, "/runs", "", nil); got.status != http.StatusUnauthorized {
		t.Fatalf("a call without a key = %d %s, want 401", got.status, got.body)
	}
	internal := front.URL + nsPath(domain.DefaultNamespaceID, "/runs")
	req, _ := http.NewRequest(http.MethodGet, internal, nil)
	req.Header.Set("Authorization", "Bearer "+key)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET internal path: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("an internal path = %d, want 404", resp.StatusCode)
	}
	for _, lifecycle := range []struct{ method, path string }{
		{http.MethodDelete, "/data"}, {http.MethodPost, "/suspend"}, {http.MethodPost, "/resume"}, {http.MethodGet, "/counts"},
	} {
		if got := api.call(lifecycle.method, lifecycle.path, key, nil); got.status != http.StatusNotFound {
			t.Fatalf("%s %s with a key = %d %s, want 404", lifecycle.method, lifecycle.path, got.status, got.body)
		}
	}
	ready, err := http.Get(front.URL + "/readyz")
	if err != nil {
		t.Fatalf("GET /readyz: %v", err)
	}
	readyBody, _ := io.ReadAll(ready.Body)
	_ = ready.Body.Close()
	if ready.StatusCode != http.StatusOK || string(bytes.TrimSpace(readyBody)) != `{"status":"ready"}` {
		t.Fatalf("GET /readyz = %d %s, want 200 and the status alone", ready.StatusCode, readyBody)
	}
}
