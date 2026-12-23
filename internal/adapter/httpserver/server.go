// Package httpserver is the engine's internal listener: the trusted contract under
// /internal/workflows/v1 behind a verified caller, and the probes.
package httpserver

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/app/ingest"
	"github.com/anbturki/durarun/internal/app/waittokens"
	"github.com/anbturki/durarun/internal/app/webhookcfg"
	"github.com/anbturki/durarun/protocol"
)

type Ingestor interface {
	Ingest(ctx context.Context, namespaceID string, req protocol.EventRequest) (ingest.Result, error)
}

type Controller interface {
	Cancel(ctx context.Context, runID string) error
	Pause(ctx context.Context, runID string) error
	Resume(ctx context.Context, runID string) error
	ReplayRun(ctx context.Context, in domain.ReplayRequest) (domain.ReplayOutcome, error)
	TriggerWorkflow(ctx context.Context, in domain.TriggerWorkflowInput) (domain.TriggerOutcome, error)
	BulkReplay(ctx context.Context, f domain.BulkReplayFilter) (domain.BulkReplayResult, error)
	BulkCancel(ctx context.Context, f domain.BulkCancelFilter) (domain.BulkCancelResult, error)
	EraseNamespaceData(ctx context.Context) (domain.NamespaceEraseCounts, error)
}

type Reader interface {
	GetRun(ctx context.Context, runID string) (domain.Run, error)
	ListRuns(ctx context.Context, opts domain.ListRunsOptions) ([]domain.Run, error)
	// RunListSnapshot returns the first-page freeze bound for a paginated run listing,
	// drawn from the database so it shares a clock domain with started_at.
	RunListSnapshot(ctx context.Context, opts domain.ListRunsOptions) (time.Time, error)
	ListSteps(ctx context.Context, runID string) ([]domain.Step, error)
	ListRunLogsNewestFirst(ctx context.Context, opts domain.ListRunLogsBeforeOptions) ([]domain.RunLogRecord, error)
	ListRunTransitionsNewestFirst(ctx context.Context, opts domain.ListRunTransitionsBeforeOptions) ([]domain.TimelineFrame, error)
	ListEvents(ctx context.Context, opts domain.ListEventsOptions) ([]domain.EventRecord, error)
	GetEvent(ctx context.Context, id string) (domain.EventRecord, error)
	ListRunTimeline(ctx context.Context, opts domain.ListRunTimelineOptions) ([]domain.TimelineFrame, error)
	ListNamespaceTimeline(ctx context.Context, opts domain.ListNamespaceTimelineOptions) ([]domain.NamespaceTimelineFrame, error)
	ListWorkflows(ctx context.Context, namespaceID string) ([]domain.WorkflowDefinition, error)
	ListRunners(ctx context.Context, namespaceID, app string) ([]domain.RunnerEndpoint, error)
	ListWebhookDeliveries(ctx context.Context, opts domain.ListWebhookDeliveriesOptions) ([]domain.WebhookDelivery, error)
	GetWebhookDelivery(ctx context.Context, id string) (domain.WebhookDelivery, []domain.WebhookDeliveryAttempt, error)
	ListWebhookEndpoints(ctx context.Context, namespaceID string) ([]domain.WebhookEndpoint, error)
	GetWebhookEndpoint(ctx context.Context, id string) (domain.WebhookEndpoint, error)
	WebhookEndpointStats(ctx context.Context, namespaceID string, since time.Time) ([]domain.WebhookEndpointStats, error)
}

// Namespaces provisions and suspends namespaces. Satisfied by the
// sql store.
type Namespaces interface {
	Namespace(ctx context.Context, namespaceID string) (domain.Namespace, error)
	EnsureNamespace(ctx context.Context, spec domain.NamespaceSpec) (domain.Namespace, error)
	SuspendNamespaceFor(ctx context.Context, namespaceID string, reason domain.SuspendReason, at time.Time) (domain.Namespace, bool, error)
	SetNamespaceSuspended(ctx context.Context, namespaceID string, at *time.Time) (domain.Namespace, bool, error)
	NamespaceSuspended(ctx context.Context, namespaceID string) (bool, error)
}

// Schedules runs a namespace's API schedules. Satisfied by
// *schedules.Service.
type Schedules interface {
	Put(ctx context.Context, sch domain.WorkflowSchedule, paused *bool, limits domain.NamespaceLimits) (domain.WorkflowSchedule, bool, error)
	FireNow(ctx context.Context, namespaceID, id string) (domain.TriggerOutcome, error)
}

// ScheduleStore reads and edits schedules. Satisfied by the sql store.
type ScheduleStore interface {
	GetSchedule(ctx context.Context, namespaceID, id string) (domain.WorkflowSchedule, error)
	ListSchedules(ctx context.Context, namespaceID string, after *domain.WorkflowSchedule, limit int) ([]domain.WorkflowSchedule, error)
	SetSchedulePaused(ctx context.Context, namespaceID, id string, paused bool) (domain.WorkflowSchedule, error)
	DeleteSchedule(ctx context.Context, namespaceID, id string) error
}

// WaitTokens keeps wait tokens. Satisfied by the sql store.
type WaitTokens interface {
	GetWaitToken(ctx context.Context, namespaceID, id string) (domain.WaitToken, error)
	ListWaitTokens(ctx context.Context, namespaceID string, status domain.TokenStatus, after *domain.WaitToken, limit int) ([]domain.WaitToken, error)
}

// TokenIssuer issues a token, once per dedupe id. Satisfied by *waittokens.Service.
type TokenIssuer interface {
	Create(ctx context.Context, token domain.WaitToken, dedupeID string) (domain.WaitToken, bool, error)
}

// TokenCompleter completes a token and wakes its run. Satisfied by *waittokens.Service.
type TokenCompleter interface {
	Complete(ctx context.Context, ref waittokens.Ref, data json.RawMessage) (domain.WaitToken, error)
}

// Connections closes and counts a namespace's worker sockets. Satisfied by
// *connectgw.Hub.
type Connections interface {
	CloseByKey(namespaceID, keyID string) int
	CloseAll(namespaceID string) int
	ConnectionCount(namespaceID string) int
	// Socket is the live socket behind a conn:// runner url, when this process holds it.
	Socket(url string) (domain.RunnerSocket, bool)
}

// NamespaceCounts reads what a namespace's run and schedule limits measure now. Satisfied
// by the sql store.
type NamespaceCounts interface {
	NamespaceCounts(ctx context.Context, namespaceID string, now time.Time) (domain.NamespaceCounts, error)
}

// WebhookConfigurer is the outbound webhook write surface, wired only when
// DURARUN_SECRET_KEY is set (config writes seal secrets); nil leaves those routes off.
type WebhookConfigurer interface {
	CreateEndpoint(ctx context.Context, namespaceID string, in webhookcfg.EndpointInput) (domain.WebhookEndpoint, string, error)
	UpdateEndpoint(ctx context.Context, namespaceID, id string, p webhookcfg.EndpointPatch) (domain.WebhookEndpoint, string, error)
	DeleteEndpoint(ctx context.Context, namespaceID, id string) error
	RedeliverDelivery(ctx context.Context, namespaceID, id, dedupeID string) error
	SendTest(ctx context.Context, namespaceID, id, dedupeID string) (domain.WebhookDelivery, error)
}

// WebhookEvents sends a catalogue event to the endpoints subscribed to it:
// *webhookdelivery.Notifier. Nil sends none.
type WebhookEvents interface {
	Notify(ctx context.Context, ev domain.WebhookEvent) error
}

type Deps struct {
	Ingestor    Ingestor
	Controller  Controller
	Reader      Reader
	Namespaces  Namespaces
	Connections Connections
	Counts      NamespaceCounts
	Cron        domain.CronParser
	// Schedules, ScheduleStore, WaitTokens, TokenIssuer and TokenCompleter back the routes
	// of the same names; IDs names new wait tokens.
	Schedules      Schedules
	ScheduleStore  ScheduleStore
	WaitTokens     WaitTokens
	TokenIssuer    TokenIssuer
	TokenCompleter TokenCompleter
	IDs            domain.IDGen
	// Callers verifies each contract request's bearer credential. Required.
	Callers Callers
	// Reserved names the apps no caller's route registers, schedules or starts. Required.
	Reserved domain.ReservedApps
	// RunnerKinds names the transport kind each listed runner is reached through. Required.
	RunnerKinds domain.RunnerKinds
	// Now is the clock tokens are verified at; nil is time.Now.
	Now           func() time.Time
	WebhookConfig WebhookConfigurer
	WebhookEvents WebhookEvents
	// NamespaceRoutes are added inside a namespace, their paths relative to it; their
	// caller is admitted for that namespace alone.
	NamespaceRoutes []Route
	// UnscopedRoutes are added below the contract base for a caller naming no namespace.
	UnscopedRoutes []Route
	Log            *slog.Logger
	// BaseCtx is the engine root context: once it ends, readiness answers draining.
	BaseCtx context.Context
	// StreamPoll is the DB-tail cadence for the run stream; 0 uses the handler default.
	StreamPoll time.Duration
	// TransitionMaxLookback bounds how far back ?since may resume the transition stream;
	// 0 uses domain.DefaultTransitionMaxLookback.
	TransitionMaxLookback time.Duration
	// Telemetry, when non-nil, wakes a stream's DB drain the moment a row commits; the
	// safety poll still catches a dropped frame.
	Telemetry domain.TelemetrySubscriber
	Probes    []Probe
	// MetricsGatherer, when non-nil, is served at GET /metrics.
	MetricsGatherer prometheus.Gatherer
}

// Handler is the internal listener: probes unauthenticated, /metrics and the contract
// behind a verified caller (metric labels name every tenant's workflows and apps).
func Handler(d Deps) http.Handler {
	if d.Callers == nil {
		panic("httpserver: Deps.Callers is required")
	}
	if d.Reserved == nil {
		panic("httpserver: Deps.Reserved is required")
	}
	if d.RunnerKinds == nil {
		panic("httpserver: Deps.RunnerKinds is required")
	}
	if d.Now == nil {
		d.Now = time.Now
	}
	authenticated := callerAuth(d.Callers, d.Now)
	contract := withLogging(d.Log, authenticated(contractRoutes(d)))
	root := http.NewServeMux()
	root.HandleFunc("GET /healthz", handleLive())
	root.HandleFunc("GET "+ReadinessPath, handleReady(d))
	if d.MetricsGatherer != nil {
		root.Handle("GET "+metricsPath, authenticated(promhttp.HandlerFor(d.MetricsGatherer, promhttp.HandlerOpts{})))
	}
	root.Handle(internalBase+"/", otelhttp.NewHandler(contract, "duraton.http"))
	return root
}
