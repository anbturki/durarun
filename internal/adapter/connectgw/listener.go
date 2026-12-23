package connectgw

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strings"

	"github.com/coder/websocket"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/adapter/httpserver"
	appregistry "github.com/anbturki/durarun/internal/app/registry"
	"github.com/anbturki/durarun/internal/problem"
	"github.com/anbturki/durarun/protocol"
)

// ConnectPath is the route a runner dials.
const ConnectPath = "/connect"

// CloseReason is CONNECT_CLOSE_REASONS: why the engine closed a
// worker's socket.
type CloseReason string

const (
	CloseFlowControlInvalid     CloseReason = "flow_control_invalid"
	CloseConnectionLimitReached CloseReason = "connection_limit_reached"
	CloseWorkflowsNotEnabled    CloseReason = "workflows_not_enabled"
	CloseAPIKeyRevoked          CloseReason = "api_key_revoked"
	CloseRegisterInvalid        CloseReason = "register_invalid"
)

var CloseReasons = []CloseReason{
	CloseFlowControlInvalid, CloseConnectionLimitReached, CloseWorkflowsNotEnabled, CloseAPIKeyRevoked, CloseRegisterInvalid,
}

// The runner.register bounds.
const (
	MaxBuildIDLength     = 128
	MaxWorkerConcurrency = 1000
)

// manifestBuildIDPrefix marks a build id the engine derived from the manifest.
const manifestBuildIDPrefix = "m:"

const unavailableCode = "unavailable"

// scheduleIntervalTooShortCode is the problem code (gateway-problem-codes.json) a cron
// trigger refused for firing under the namespace's minimum interval closes the socket with.
const scheduleIntervalTooShortCode = "schedule_interval_too_short"

// quotaExceededCode is the problem code a registration holding more cron triggers than the
// namespace's schedule cap closes with; cronInvalidDetail names a cron trigger that cannot fire
// and manifestInvalidDetail any other manifest that fails validation.
const (
	quotaExceededCode     = "quota_exceeded"
	cronInvalidDetail     = "cron"
	manifestInvalidDetail = "manifest"
)

// Admission decides who may dial the connect listener.
type Admission interface {
	// Admit answers the namespace and key a dial is admitted as, or ok false to refuse it.
	Admit(r *http.Request) (namespaceID, keyID string, ok bool)
}

// Listener is the engine's connect handler: GET /connect for a
// dial admission admits only, its namespace and key kept on the socket. Any refusal is
// 503 unavailable. GET /readyz is admitted always: ready is the engine's own readiness,
// so an uptime check can reach it. A nil admission is refused at construction.
func (g *Hub) Listener(admission Admission, ready http.Handler) http.Handler {
	if admission == nil {
		panic("connectgw: Listener needs an Admission")
	}
	mux := http.NewServeMux()
	mux.Handle("GET "+httpserver.ReadinessPath, ready)
	mux.HandleFunc("GET "+ConnectPath, func(w http.ResponseWriter, r *http.Request) {
		namespaceID, keyID, ok := admission.Admit(r)
		if !ok || namespaceID == "" || keyID == "" {
			writeUnavailable(w)
			return
		}
		ctx := domain.ContextWithNamespace(r.Context(), namespaceID)
		ctx = ContextWithKeyID(ctx, keyID)
		g.Handler()(w, r.WithContext(ctx))
	})
	return mux
}

func writeUnavailable(w http.ResponseWriter) {
	known, _ := problem.Lookup(unavailableCode)
	w.Header().Set("Content-Type", problem.ContentType)
	w.WriteHeader(known.Status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"type": problem.TypeOf(unavailableCode), "title": unavailableCode, "status": known.Status,
		"detail": known.Detail, "code": unavailableCode,
	})
}

type keyIDKey struct{}

// ContextWithKeyID records the API key a connecting runner was admitted with.
func ContextWithKeyID(ctx context.Context, keyID string) context.Context {
	return context.WithValue(ctx, keyIDKey{}, keyID)
}

func keyIDFrom(ctx context.Context) string {
	keyID, _ := ctx.Value(keyIDKey{}).(string)
	return keyID
}

// CloseByKey closes every socket of namespaceID admitted with keyID (api_key_revoked),
// refuses the key's new sockets for RevokedKeyTTL, and answers how many it closed
// (POST /namespaces/:ns/connections/close).
func (g *Hub) CloseByKey(namespaceID, keyID string) int {
	g.revoked.add(namespaceID, keyID)
	return closeWith(g.reg.admittedWith(namespaceID, keyID), CloseAPIKeyRevoked)
}

// CloseAll closes every socket of namespaceID (workflows_not_enabled: the namespace is
// deleted or its workflows turned off) and answers how many it closed.
func (g *Hub) CloseAll(namespaceID string) int {
	return closeWith(g.reg.inNamespace(namespaceID), CloseWorkflowsNotEnabled)
}

// Socket is the live socket behind url, when this engine holds it.
func (g *Hub) Socket(url string) (domain.RunnerSocket, bool) {
	connID, isConn := strings.CutPrefix(url, domain.RunnerConnScheme)
	c := g.reg.get(connID)
	if !isConn || c == nil {
		return domain.RunnerSocket{}, false
	}
	return domain.RunnerSocket{ConnectedAt: c.connectedAt, InFlight: c.inFlight()}, true
}

// ConnectionCount is how many sockets namespaceID holds, the measure of its maxConnections.
func (g *Hub) ConnectionCount(namespaceID string) int { return g.reg.count(namespaceID) }

func closeWith(conns []*conn, reason CloseReason) int {
	for _, c := range conns {
		go func() { _ = c.ws.Close(websocket.StatusPolicyViolation, string(reason)) }()
	}
	return len(conns)
}

// refusal is a registration the engine closes the socket on.
type refusal struct {
	status websocket.StatusCode
	reason string
}

func refuse(status websocket.StatusCode, reason CloseReason, detail string) *refusal {
	text := string(reason)
	if detail != "" {
		text += ": " + detail
	}
	return &refusal{status: status, reason: text}
}

// checkRegistration refuses fields out of bounds and flow-control pairs ValidateFlowControl forbids.
func checkRegistration(reg registerPayload) *refusal {
	switch {
	case len(reg.BuildID) > MaxBuildIDLength:
		return refuse(websocket.StatusPolicyViolation, CloseRegisterInvalid, "buildId")
	case reg.MaxConcurrency < 0 || reg.MaxConcurrency > MaxWorkerConcurrency:
		return refuse(websocket.StatusPolicyViolation, CloseRegisterInvalid, "maxConcurrency")
	}
	for _, wf := range reg.Workflows {
		var conflict *appregistry.FlowControlConflict
		if err := appregistry.ValidateFlowControl(wf); errors.As(err, &conflict) {
			return &refusal{status: websocket.StatusPolicyViolation, reason: conflict.Error()}
		}
	}
	return nil
}

// admitNamespace refuses a namespace that is missing or suspended, and answers its
// connection cap.
func (g *Hub) admitNamespace(ctx context.Context, namespaceID string) (int, *refusal) {
	ns, err := g.store.Namespace(ctx, namespaceID)
	if err != nil || ns.Suspended() {
		return 0, refuse(websocket.StatusPolicyViolation, CloseWorkflowsNotEnabled, "")
	}
	return ns.Limits.MaxConnections, nil
}

// buildIDOf is the runner's own build id, else "m:" + the SHA-256 of its manifest with
// the workflows in name order.
func buildIDOf(reg registerPayload) string {
	if reg.BuildID != "" {
		return reg.BuildID
	}
	workflows := slices.Clone(reg.Workflows)
	slices.SortFunc(workflows, func(a, b protocol.RegisterWorkflow) int { return strings.Compare(a.Name, b.Name) })
	canonical, _ := json.Marshal(workflows)
	sum := sha256.Sum256(canonical)
	return manifestBuildIDPrefix + hex.EncodeToString(sum[:])
}
