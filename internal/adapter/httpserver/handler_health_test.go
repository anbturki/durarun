package httpserver

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/anbturki/durarun/domain"
)

func doReq(t *testing.T, d Deps, path string) (int, map[string]any) {
	t.Helper()
	d.Callers = fakeTokens{}
	rec := httptest.NewRecorder()
	Handler(d).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
	var body map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode %s body %q: %v", path, rec.Body.String(), err)
	}
	return rec.Code, body
}

func okProbe(name string) Probe {
	return Probe{Name: name, Check: func(context.Context) error { return nil }}
}

func TestHealthzAlwaysOK(t *testing.T) {
	code, body := doReq(t, Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{}}, "/healthz")
	if code != http.StatusOK || body["status"] != "ok" {
		t.Fatalf("got %d %v, want 200 ok", code, body)
	}
}

func TestReadyzAllProbesPass(t *testing.T) {
	code, body := doReq(t, Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{}, Probes: []Probe{okProbe("store")}}, "/readyz")
	if code != http.StatusOK || body["status"] != "ready" {
		t.Fatalf("got %d %v, want 200 ready", code, body)
	}
	checks, _ := body["checks"].(map[string]any)
	if checks["store"] != "ok" {
		t.Fatalf("checks = %v, want store ok", checks)
	}
}

func TestReadyzFailingProbe(t *testing.T) {
	probes := []Probe{
		okProbe("store"),
		{Name: "redis", Check: func(context.Context) error { return errors.New("dial tcp 10.0.0.5:6379: refused") }},
	}
	code, body := doReq(t, Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{}, Probes: probes}, "/readyz")
	if code != http.StatusServiceUnavailable || body["status"] != "not_ready" {
		t.Fatalf("got %d %v, want 503 not_ready", code, body)
	}
	checks, _ := body["checks"].(map[string]any)
	if checks["redis"] != "unavailable" {
		t.Fatalf("checks = %v, want redis=unavailable", checks)
	}
	// The raw probe error (topology) must not leak into the public response body.
	if strings.Contains(rawBody(t, body), "10.0.0.5") {
		t.Fatalf("probe error topology leaked into body: %v", body)
	}
}

func rawBody(t *testing.T, body map[string]any) string {
	t.Helper()
	b, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("marshal body: %v", err)
	}
	return string(b)
}

func TestReadyzDrainingReturns503(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	probed := false
	probes := []Probe{{Name: "store", Check: func(context.Context) error { probed = true; return nil }}}
	code, body := doReq(t, Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{}, BaseCtx: ctx, Probes: probes}, "/readyz")
	if code != http.StatusServiceUnavailable || body["draining"] != true {
		t.Fatalf("got %d %v, want 503 draining", code, body)
	}
	if probed {
		t.Fatal("probes must not run while draining")
	}
}
