package httpserver

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func publicReady(t *testing.T, base context.Context, probes []Probe) (int, string) {
	t.Helper()
	rec := httptest.NewRecorder()
	ready := ProbeReadiness(probes, slog.New(slog.NewTextHandler(io.Discard, nil)), PublicReadinessTTL, time.Now)
	PublicReadiness(base, ready).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, ReadinessPath, nil))
	return rec.Code, rec.Body.String()
}

func TestPublicReadinessAnswersReadyAndNamesNoProbe(t *testing.T) {
	code, body := publicReady(t, context.Background(), []Probe{okProbe("store"), okProbe("redis")})
	if code != http.StatusOK || strings.TrimSpace(body) != `{"status":"ready"}` {
		t.Fatalf("got %d %s, want 200 {\"status\":\"ready\"}", code, body)
	}
}

func TestPublicReadinessIsNotReadyWhenAProbeFails(t *testing.T) {
	failing := Probe{Name: "store", Check: func(context.Context) error { return errors.New("dial tcp 10.0.0.5:5432: refused") }}
	code, body := publicReady(t, context.Background(), []Probe{okProbe("redis"), failing})
	if code != http.StatusServiceUnavailable || strings.TrimSpace(body) != `{"status":"not_ready"}` {
		t.Fatalf("got %d %s, want 503 {\"status\":\"not_ready\"}", code, body)
	}
}

func TestPublicReadinessIsNotReadyWhileDraining(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	probed := false
	probes := []Probe{{Name: "store", Check: func(context.Context) error { probed = true; return nil }}}
	code, body := publicReady(t, ctx, probes)
	if code != http.StatusServiceUnavailable || strings.TrimSpace(body) != `{"status":"not_ready"}` {
		t.Fatalf("got %d %s, want 503 not_ready", code, body)
	}
	if probed {
		t.Fatal("probes must not run while draining")
	}
}
