package httpserver

import (
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/anbturki/durarun/domain"
)

// fakeTokens accepts each raw token it holds as those claims.
type fakeTokens map[string]Caller

func (f fakeTokens) Verify(raw string, _ time.Time) (Caller, error) {
	if claims, ok := f[raw]; ok {
		return claims, nil
	}
	return Caller{}, errors.New("refused")
}

const systemToken = "system-token"

func metricsTokens() fakeTokens {
	return fakeTokens{systemToken: {Subject: "sweep", RequestID: "r"}}
}

func TestMetricsRouteServedOnlyWhenGathererSet(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))

	off := Handler(Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{}, Callers: metricsTokens(), Log: log})
	if rec := getMetrics(off, systemToken); strings.Contains(rec.Body.String(), "# HELP") || rec.Code == http.StatusOK {
		t.Fatalf("metrics served while disabled: %d", rec.Code)
	}

	on := Handler(Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{}, Callers: metricsTokens(), Log: log, MetricsGatherer: prometheus.NewRegistry()})
	if rec := getMetrics(on, systemToken); rec.Code != http.StatusOK {
		t.Fatalf("/metrics with a caller key status = %d, want 200", rec.Code)
	}
}

// The metric labels name every tenant's workflows and apps, so a scrape without a
// caller key is refused.
func TestMetricsRequiresAServiceToken(t *testing.T) {
	on := Handler(Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{}, Callers: metricsTokens(), Log: slog.New(slog.NewTextHandler(io.Discard, nil)), MetricsGatherer: prometheus.NewRegistry()})
	for name, token := range map[string]string{"no token": "", "an unknown token": "forged"} {
		if rec := getMetrics(on, token); rec.Code != http.StatusUnauthorized {
			t.Errorf("%s: /metrics status = %d, want 401", name, rec.Code)
		}
	}
}

func getMetrics(h http.Handler, token string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, metricsPath, nil)
	if token != "" {
		req.Header.Set("Authorization", bearerPrefix+token)
	}
	h.ServeHTTP(rec, req)
	return rec
}
