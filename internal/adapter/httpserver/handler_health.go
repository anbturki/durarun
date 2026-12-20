package httpserver

import (
	"context"
	"log/slog"
	"net/http"
	"time"
)

const probeTimeout = 2 * time.Second

// ReadinessPath is where the engine's listeners and the Data API front answer readiness.
const ReadinessPath = "/readyz"

// The readiness answer's status words, on every listener that serves one.
const (
	ReadyStatus    = "ready"
	NotReadyStatus = "not_ready"
)

// Probe is a named readiness check against a networked dependency.
type Probe struct {
	Name  string
	Check func(ctx context.Context) error
}

func handleLive() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		WriteJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	}
}

func handleReady(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if draining(d.BaseCtx) {
			WriteJSON(w, http.StatusServiceUnavailable, map[string]any{"status": NotReadyStatus, "draining": true})
			return
		}
		checks, ready := runProbes(r.Context(), d.Probes, logEveryFailure(d.Log))
		if !ready {
			WriteJSON(w, http.StatusServiceUnavailable, map[string]any{"status": NotReadyStatus, "checks": checks})
			return
		}
		WriteJSON(w, http.StatusOK, map[string]any{"status": ReadyStatus, "checks": checks})
	}
}

// PublicReadiness answers ready on a listener the internet reaches: the status alone,
// never a probe's name or result. ready is ProbeReadiness, so callers share its runs.
func PublicReadiness(base context.Context, ready func(context.Context) bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if draining(base) || !ready(r.Context()) {
			WriteJSON(w, http.StatusServiceUnavailable, map[string]string{"status": NotReadyStatus})
			return
		}
		WriteJSON(w, http.StatusOK, map[string]string{"status": ReadyStatus})
	}
}

func draining(base context.Context) bool {
	return base != nil && base.Err() != nil
}

// logEveryFailure logs each failed probe of each run: the internal listener, which only
// the embedder reaches.
func logEveryFailure(log *slog.Logger) func(name string, err error) {
	return func(name string, err error) {
		if err != nil && log != nil {
			log.Warn(probeFailedMessage, "probe", name, "err", err)
		}
	}
}

// runProbes reports each probe's result to note; a probe's error carries connection
// topology (host, db, user), so it goes to the server log only, never into checks.
func runProbes(parent context.Context, probes []Probe, note func(name string, err error)) (map[string]string, bool) {
	ctx, cancel := context.WithTimeout(parent, probeTimeout)
	defer cancel()
	checks := make(map[string]string, len(probes))
	ready := true
	for _, p := range probes {
		err := p.Check(ctx)
		note(p.Name, err)
		if err != nil {
			checks[p.Name] = "unavailable"
			ready = false
			continue
		}
		checks[p.Name] = "ok"
	}
	return checks, ready
}
