package httpserver

import (
	"net/http"
	"time"
)

// internalBase is where the trusted contract is served.
const internalBase = "/internal/workflows/v1"

// Route is a route an embedder adds to the contract: a method, a path below where it is
// added, and its handler.
type Route struct {
	Method  string
	Path    string
	Handler http.Handler
}

const (
	namespacePathValue = "ns"
	namespaceBase      = internalBase + "/namespaces/{" + namespacePathValue + "}"
	metricsPath        = "/metrics"
)

// lifecycleRoute manages a namespace itself, so only the embedder that owns namespaces
// calls it; path is the rest after the namespace's own.
type lifecycleRoute struct {
	method  string
	path    string
	handler func(Deps) http.HandlerFunc
}

var lifecycleRoutes = []lifecycleRoute{
	{method: http.MethodPut, path: "", handler: handleEnsureNamespace},
	{method: http.MethodPost, path: "/suspend", handler: handleSuspendNamespace},
	{method: http.MethodPost, path: "/resume", handler: handleResumeNamespace},
	{method: http.MethodDelete, path: "/data", handler: handleEraseNamespaceData},
	{method: http.MethodPost, path: "/connections/close", handler: handleCloseConnections},
	{method: http.MethodGet, path: "/counts", handler: handleNamespaceCounts},
}

// IsLifecyclePath reports a path below a namespace's own that manages the namespace.
func IsLifecyclePath(rest string) bool {
	for _, route := range lifecycleRoutes {
		if route.path == rest {
			return true
		}
	}
	return false
}

// contractRoutes is the trusted contract. Namespace lifecycle routes sit on the namespace
// itself; everything a namespace holds is served by namespaceRoutes below its path.
func contractRoutes(d Deps) http.Handler {
	mux := http.NewServeMux()
	for _, route := range lifecycleRoutes {
		mux.Handle(route.method+" "+namespaceBase+route.path, inNamespace(route.handler(d)))
	}
	mux.Handle(namespaceBase+"/", inNamespace(stripNamespace(namespaceRoutes(d))))
	for _, route := range d.UnscopedRoutes {
		mux.Handle(route.Method+" "+internalBase+route.Path, unscoped(route.Handler))
	}
	return mux
}

// stripNamespace hands the namespace's own routes a path relative to it.
func stripNamespace(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		prefix := internalBase + "/namespaces/" + r.PathValue(namespacePathValue)
		http.StripPrefix(prefix, next).ServeHTTP(w, r)
	})
}

// namespaceRoutes are the routes inside one namespace, which the context already names.
func namespaceRoutes(d Deps) http.Handler {
	if d.Now == nil {
		d.Now = time.Now
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /events", handleEvents(d))
	mux.HandleFunc("GET /events", handleListEvents(d))
	mux.HandleFunc("GET /events/{id}", handleGetEvent(d))
	mux.HandleFunc("GET /workflows", handleListWorkflows(d))
	mux.HandleFunc("GET /workflows/{app}/{name}", handleGetWorkflow(d))
	mux.HandleFunc("POST /workflows/{app}/{name}/runs", handleStartRun(d))
	mux.HandleFunc("GET /runs", handleListRuns(d))
	mux.HandleFunc("POST /runs/bulk_cancel", handleBulkCancel(d))
	mux.HandleFunc("POST /runs/bulk_replay", handleBulkReplay(d))
	mux.HandleFunc("GET /runs/{id}", handleGetRun(d))
	mux.HandleFunc("GET /runs/{id}/steps", handleListSteps(d))
	mux.HandleFunc("GET /runs/{id}/logs", handleListRunLogs(d))
	mux.HandleFunc("GET /runs/{id}/stream", handleRunStream(d))
	mux.HandleFunc("GET /runs/{id}/transitions", handleListRunTransitions(d))
	mux.HandleFunc("POST /runs/{id}/cancel", handleCancelRun(d))
	mux.HandleFunc("POST /runs/{id}/pause", handlePauseRun(d))
	mux.HandleFunc("POST /runs/{id}/resume", handleResumeRun(d))
	mux.HandleFunc("POST /runs/{id}/replay", handleReplayRun(d))
	mux.HandleFunc("GET /transitions", handleRunStreamAll(d))
	mux.HandleFunc("GET /runners", handleListRunners(d))
	mux.HandleFunc("POST /cron_previews", handleCronPreview(d))
	mux.HandleFunc("GET /schedules", handleListSchedules(d))
	mux.HandleFunc("PUT /schedules/{id}", handlePutSchedule(d))
	mux.HandleFunc("GET /schedules/{id}", handleGetSchedule(d))
	mux.HandleFunc("DELETE /schedules/{id}", handleDeleteSchedule(d))
	mux.HandleFunc("POST /schedules/{id}/pause", handlePauseSchedule(d, true))
	mux.HandleFunc("POST /schedules/{id}/resume", handlePauseSchedule(d, false))
	mux.HandleFunc("POST /schedules/{id}/trigger", handleTriggerSchedule(d))
	mux.HandleFunc("POST /tokens", handleCreateToken(d))
	mux.HandleFunc("GET /tokens", handleListTokens(d))
	mux.HandleFunc("GET /tokens/{id}", handleGetToken(d))
	mux.HandleFunc("POST /tokens/{id}/complete", handleCompleteToken(d))
	mux.HandleFunc("GET /webhook_endpoints", handleListWebhookEndpoints(d))
	mux.HandleFunc("GET /webhook_endpoints/stats", handleWebhookEndpointStats(d))
	mux.HandleFunc("GET /webhook_endpoints/{id}", handleGetWebhookEndpoint(d))
	mux.HandleFunc("GET /webhook_deliveries", handleListWebhookDeliveries(d))
	mux.HandleFunc("GET /webhook_deliveries/{id}", handleGetWebhookDelivery(d))
	if d.WebhookConfig != nil {
		mux.HandleFunc("POST /webhook_endpoints", handleCreateWebhookEndpoint(d))
		mux.HandleFunc("PATCH /webhook_endpoints/{id}", handleUpdateWebhookEndpoint(d))
		mux.HandleFunc("DELETE /webhook_endpoints/{id}", handleDeleteWebhookEndpoint(d))
		mux.HandleFunc("POST /webhook_deliveries/{id}/redeliver", handleRedeliverWebhookDelivery(d))
		mux.HandleFunc("POST /webhook_endpoints/{id}/test", handleTestWebhookEndpoint(d))
	}
	for _, route := range d.NamespaceRoutes {
		mux.Handle(route.Method+" "+route.Path, route.Handler)
	}
	return mux
}

// NamespacePath is where the contract serves what namespaceID holds.
func NamespacePath(namespaceID string) string {
	return internalBase + "/namespaces/" + namespaceID
}
