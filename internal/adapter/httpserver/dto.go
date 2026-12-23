package httpserver

import (
	"encoding/json"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/protocol"
)

type runDTO struct {
	ID              string              `json:"id"`
	WorkflowName    string              `json:"workflowName"`
	App             string              `json:"app"`
	Status          string              `json:"status"`
	Input           json.RawMessage     `json:"input,omitempty"`
	Result          json.RawMessage     `json:"result,omitempty"`
	Error           *protocol.StepError `json:"error,omitempty"`
	ErrorCount      int                 `json:"errorCount"`
	Attempt         int                 `json:"attempt"`
	CurrentStepName string              `json:"currentStepName,omitempty"`
	// PausedBy is the provenance of a paused run (why + when); omitted unless paused.
	PausedBy    *pausedByDTO `json:"pausedBy,omitempty"`
	TriggerKind string       `json:"triggerKind"`
	EventName   string       `json:"eventName,omitempty"`
	EventID     string       `json:"eventId,omitempty"`
	ReplayOf    string       `json:"replayOf,omitempty"`
	// ParentRunID, ParentStep and ParentAttempt are the call edge a child run was spawned
	// on - the parent's runWorkflow step (a workflow-backed agent tool included) and the
	// attempt of it that spawned this run. All three are omitted on a top-level run.
	// Depth is 0 there and counts the nesting from it.
	ParentRunID   string `json:"parentRunId,omitempty"`
	ParentStep    string `json:"parentStep,omitempty"`
	ParentAttempt int    `json:"parentAttempt,omitempty"`
	Depth         int    `json:"depth,omitempty"`
	// Fork is the declared change a fork-compare run applies (and the marker that this run
	// is a shadow fork - its side effects rendered, not delivered); omitted on ordinary runs.
	Fork *forkDTO `json:"fork,omitempty"`
	// Session is the conversation this run belongs to (its own id when it started
	// none), for grouping AI runs into sessions.
	Session    string `json:"session,omitempty"`
	ExecutedBy string `json:"executedBy,omitempty"`
	// StartedBuildID is the build of the run's first pass, BuildID of its latest; both
	// omitted until a pass reaches a runner that reported one.
	StartedBuildID string `json:"startedBuildId,omitempty"`
	BuildID        string `json:"buildId,omitempty"`
	// TraceID and RootSpanID are the run's durable OTel trace anchor (W3C hex): every
	// per-pass invoke span and runner step span nests under this one trace, stable
	// across passes, retries, restarts, and engine instances. Always present.
	TraceID    string `json:"traceId,omitempty"`
	RootSpanID string `json:"rootSpanId,omitempty"`
	// StepCount is the run's distinct step count; CurrentStepIndex is the 0-based index
	// of the current step (-1 when none), for "ix/total" progress on the runs table.
	StepCount        int    `json:"stepCount"`
	CurrentStepIndex int    `json:"currentStepIndex"`
	StartedAt        string `json:"startedAt"`
	EndedAt          string `json:"endedAt,omitempty"`
	DurationMs       *int64 `json:"durationMs,omitempty"`
	// AITokens and AICost are the run's rolled-up metering axes (in+out tokens, and a
	// cost only when a step supplied one), for the runs-table AI column. Both omitted
	// on runs that made no model call; AICost omitted until a cost is supplied.
	AITokens *int64   `json:"aiTokens,omitempty"`
	AICost   *float64 `json:"aiCost,omitempty"`
	// Tags is the run's customer-defined key/value metadata; omitted on a run with none.
	Tags map[string]string `json:"tags,omitempty"`
}

// pausedByDTO is the wire shape of a paused run's provenance: the reason, an optional
// note, and when it was paused.
type pausedByDTO struct {
	Reason string `json:"reason"`
	Detail string `json:"detail,omitempty"`
	Since  string `json:"since,omitempty"`
}

// forkDTO is the wire shape of a fork-compare run's declared change: the step it overrides
// and the new model / params. Present only on a shadow fork.
//
// An overridden prompt is reported as a flag, never as text. The stored spec keeps the text
// because the runner rebuilds the override from it on every pass, but serving it here would
// hand the agent's instructions to anyone who can read the run - which keeping prompts out of
// stored and served text exists to prevent. Readers only test for presence, so a flag loses nothing.
type forkDTO struct {
	Step          string          `json:"step"`
	Model         string          `json:"model,omitempty"`
	PromptChanged bool            `json:"promptChanged,omitempty"`
	Params        json.RawMessage `json:"params,omitempty"`
}

func toForkDTO(f *domain.ForkSpec) *forkDTO {
	if f == nil {
		return nil
	}
	return &forkDTO{Step: f.Step, Model: f.Model, PromptChanged: f.Prompt != "", Params: f.Params}
}

type stepDTO struct {
	Name          string              `json:"name"`
	Index         int                 `json:"index"`
	Attempt       int                 `json:"attempt"`
	Status        string              `json:"status"`
	Kind          string              `json:"kind,omitempty"`
	Input         json.RawMessage     `json:"input,omitempty"`
	Output        json.RawMessage     `json:"output,omitempty"`
	Error         *protocol.StepError `json:"error,omitempty"`
	AI            json.RawMessage     `json:"ai,omitempty"`
	RunAfter      string              `json:"runAfter,omitempty"`
	WillRetry     bool                `json:"willRetry,omitempty"`
	NextAttemptAt string              `json:"nextAttemptAt,omitempty"`
	EventName     string              `json:"eventName,omitempty"`
	// ChildRunID is the run this step spawned, on a runWorkflow step (a workflow-backed
	// agent tool included); omitted on every other step. It is the direct edge from a
	// tool call to what it ran, so a reader needs no second query to follow it.
	ChildRunID string `json:"childRunId,omitempty"`
	StartedAt  string `json:"startedAt,omitempty"`
	EndedAt    string `json:"endedAt,omitempty"`
	DurationMs *int64 `json:"durationMs,omitempty"`
	BuildID    string `json:"buildId,omitempty"`
}

// scheduleDTO's LastFiredAt/IsStale are the schedule-health observability fields:
// LastFiredAt is when the sweep last claimed a tick (omitted if never), and IsStale
// reports whether the cadence implies the sweep has stopped claiming this trigger's
// ticks (domain.IsScheduleStale) - not whether a tick fired and found nothing to do,
// which stays silent by design (skip-and-forward).
type scheduleDTO struct {
	Cron        string `json:"cron"`
	NextFireAt  string `json:"nextFireAt"`
	LastFiredAt string `json:"lastFiredAt,omitempty"`
	IsStale     bool   `json:"isStale"`
}

// triggerDTO mirrors protocol.Trigger: exactly one of Event/Cron is set, and the
// kind is inferred from which one. It lets the dashboard know which event fires a
// workflow (so it can offer a contextual "run" affordance), which the schedule
// view alone does not convey.
type triggerDTO struct {
	Event string `json:"event,omitempty"`
	If    string `json:"if,omitempty"`
	Cron  string `json:"cron,omitempty"`
}

type workflowDTO struct {
	Name         string             `json:"name"`
	App          string             `json:"app"`
	MaxAttempts  int                `json:"maxAttempts"`
	Backoff      string             `json:"backoff"`
	Triggers     []triggerDTO       `json:"triggers,omitempty"`
	Scheduled    bool               `json:"scheduled"`
	Schedules    []scheduleDTO      `json:"schedules,omitempty"`
	FlowControl  *flowControlDTO    `json:"flowControl,omitempty"`
	Steps        []stepManifestDTO  `json:"steps,omitempty"`
	Tools        []toolManifestDTO  `json:"tools,omitempty"`
	Agents       []agentManifestDTO `json:"agents,omitempty"`
	RegisteredAt string             `json:"registeredAt"`
	UpdatedAt    string             `json:"updatedAt"`
}

// stepManifestDTO re-emits one declared step manifest entry. hidden lets a consumer split
// the customer-facing progress view from an admin/debug view; the manifest is advisory,
// so the run view diffs these declared names against the run's executed steps.
type stepManifestDTO struct {
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
	Hidden      bool   `json:"hidden,omitempty"`
}

// toolManifestDTO re-emits one declared tool manifest entry verbatim. Schema/annotations/
// approval are opaque JSON the engine never parses, same as domain.ToolManifest.
type toolManifestDTO struct {
	Name             string          `json:"name"`
	Description      string          `json:"description,omitempty"`
	InputSchema      json.RawMessage `json:"inputSchema,omitempty"`
	OutputSchema     json.RawMessage `json:"outputSchema,omitempty"`
	Annotations      json.RawMessage `json:"annotations,omitempty"`
	RequiresApproval bool            `json:"requiresApproval,omitempty"`
	Approval         json.RawMessage `json:"approval,omitempty"`
	Integration      string          `json:"integration,omitempty"`
	AgentID          string          `json:"agentId,omitempty"`
	Source           string          `json:"source"`
}

// agentManifestDTO re-emits one declared agent manifest entry verbatim: what bounds the
// agent, never what it says. approval/output/context/stopWhen are opaque JSON the engine
// never parses, same as domain.AgentManifest.
type agentManifestDTO struct {
	ID            string          `json:"id"`
	Model         string          `json:"model,omitempty"`
	Provider      string          `json:"provider,omitempty"`
	KeySource     string          `json:"keySource,omitempty"`
	Credential    string          `json:"credential,omitempty"`
	Strategy      string          `json:"strategy,omitempty"`
	MaxIterations int             `json:"maxIterations,omitempty"`
	MaxApprovals  *int            `json:"maxApprovals,omitempty"`
	MaxTokens     *int            `json:"maxTokens,omitempty"`
	Temperature   *float64        `json:"temperature,omitempty"`
	Approval      json.RawMessage `json:"approval,omitempty"`
	Output        json.RawMessage `json:"output,omitempty"`
	Context       json.RawMessage `json:"context,omitempty"`
	StopWhen      json.RawMessage `json:"stopWhen,omitempty"`
	Tools         []string        `json:"tools,omitempty"`
	McpServers    []string        `json:"mcpServers,omitempty"`
	Guardrails    []string        `json:"guardrails,omitempty"`
}

// flowControlDTO mirrors the inbound RegisterWorkflow flow-control shape so the
// configured policies round-trip in the same ms-based form they were registered.
type flowControlDTO struct {
	Concurrency *protocol.ConcurrencyConfig `json:"concurrency,omitempty"`
	Throttle    *protocol.RateConfig        `json:"throttle,omitempty"`
	RateLimit   *protocol.RateConfig        `json:"rateLimit,omitempty"`
	Debounce    *protocol.DebounceConfig    `json:"debounce,omitempty"`
	Batch       *protocol.BatchConfig       `json:"batch,omitempty"`
	Priority    *protocol.PriorityConfig    `json:"priority,omitempty"`
	Singleton   *protocol.SingletonConfig   `json:"singleton,omitempty"`
	Idempotency *protocol.IdempotencyConfig `json:"idempotency,omitempty"`
}

func toWorkflowDTO(d domain.WorkflowDefinition) workflowDTO {
	schedules := make([]scheduleDTO, 0, len(d.Schedules))
	for _, sc := range d.Schedules {
		schedules = append(schedules, scheduleDTO{
			Cron: sc.Cron, NextFireAt: isoOrEmpty(&sc.NextFireAt),
			LastFiredAt: isoOrEmpty(sc.LastFiredAt), IsStale: sc.IsStale,
		})
	}
	triggers := make([]triggerDTO, 0, len(d.Triggers))
	for _, t := range d.Triggers {
		triggers = append(triggers, toTriggerDTO(t))
	}
	return workflowDTO{
		Name:         d.Name,
		App:          d.App,
		MaxAttempts:  d.Retry.MaxAttempts,
		Backoff:      string(d.Retry.Backoff),
		Triggers:     nilIfEmptyTriggers(triggers),
		Scheduled:    len(d.Schedules) > 0,
		Schedules:    nilIfEmpty(schedules),
		FlowControl:  toFlowControlDTO(d.Flow),
		Steps:        toStepManifestDTOs(d.Steps),
		Tools:        toToolManifestDTOs(d.Tools),
		Agents:       toAgentManifestDTOs(d.Agents),
		RegisteredAt: isoOrEmpty(&d.RegisteredAt),
		UpdatedAt:    isoOrEmpty(&d.UpdatedAt),
	}
}

// toStepManifestDTOs re-emits the advisory step manifest in declaration order, or nil
// when the workflow declared none (the field is then omitted from the payload).
func toStepManifestDTOs(steps []domain.StepManifest) []stepManifestDTO {
	if len(steps) == 0 {
		return nil
	}
	out := make([]stepManifestDTO, 0, len(steps))
	for _, s := range steps {
		out = append(out, stepManifestDTO{Name: s.Name, Description: s.Description, Hidden: s.Hidden})
	}
	return out
}

// toToolManifestDTOs re-emits the advisory tool manifest in declaration order, or nil
// when the workflow declared none (the field is then omitted from the payload).
func toToolManifestDTOs(tools []domain.ToolManifest) []toolManifestDTO {
	if len(tools) == 0 {
		return nil
	}
	out := make([]toolManifestDTO, 0, len(tools))
	for _, t := range tools {
		out = append(out, toolManifestDTO{
			Name:             t.Name,
			Description:      t.Description,
			InputSchema:      t.InputSchema,
			OutputSchema:     t.OutputSchema,
			Annotations:      t.Annotations,
			RequiresApproval: t.RequiresApproval,
			Approval:         t.Approval,
			Integration:      t.Integration,
			AgentID:          t.AgentID,
			Source:           t.Source,
		})
	}
	return out
}

// toAgentManifestDTOs re-emits the advisory agent manifest in declaration order, or nil
// when the workflow declared none (the field is then omitted from the payload).
func toAgentManifestDTOs(agents []domain.AgentManifest) []agentManifestDTO {
	if len(agents) == 0 {
		return nil
	}
	out := make([]agentManifestDTO, 0, len(agents))
	for _, a := range agents {
		out = append(out, agentManifestDTO{
			ID:            a.ID,
			Model:         a.Model,
			Provider:      a.Provider,
			KeySource:     a.KeySource,
			Credential:    a.Credential,
			Strategy:      a.Strategy,
			MaxIterations: a.MaxIterations,
			MaxApprovals:  a.MaxApprovals,
			MaxTokens:     a.MaxTokens,
			Temperature:   a.Temperature,
			Approval:      a.Approval,
			Output:        a.Output,
			Context:       a.Context,
			StopWhen:      a.StopWhen,
			Tools:         a.Tools,
			McpServers:    a.McpServers,
			Guardrails:    a.Guardrails,
		})
	}
	return out
}

// toTriggerDTO is the inverse of triggersFromWire: it collapses a domain.Trigger's
// explicit Kind back into the wire's set-one-field form. EventPattern is emitted
// verbatim, including any trailing "*" wildcard.
func toTriggerDTO(t domain.Trigger) triggerDTO {
	if t.Kind == domain.TriggerCron {
		return triggerDTO{Cron: t.CronExpr}
	}
	return triggerDTO{Event: t.EventPattern, If: t.If}
}

// toFlowControlDTO is the inverse of flowFromWire: it re-emits a workflow's
// configured adapters in the ms-based wire shape. Returns nil when nothing is set
// so the workflow payload omits the field entirely.
func toFlowControlDTO(fc domain.FlowControl) *flowControlDTO {
	out := flowControlDTO{}
	set := false
	if c := fc.Concurrency; c != nil {
		out.Concurrency = &protocol.ConcurrencyConfig{Limit: c.Limit, Key: c.Key}
		set = true
	}
	if t := fc.Throttle; t != nil {
		out.Throttle = &protocol.RateConfig{Limit: t.Limit, PerMs: durToMs(t.Per), Key: t.Key}
		set = true
	}
	if r := fc.RateLimit; r != nil {
		out.RateLimit = &protocol.RateConfig{Limit: r.Limit, PerMs: durToMs(r.Per), Key: r.Key}
		set = true
	}
	if d := fc.Debounce; d != nil {
		out.Debounce = &protocol.DebounceConfig{PeriodMs: durToMs(d.Period), Key: d.Key}
		set = true
	}
	if b := fc.Batch; b != nil {
		out.Batch = &protocol.BatchConfig{MaxSize: b.MaxSize, TimeoutMs: durToMs(b.Timeout), Key: b.Key}
		set = true
	}
	if p := fc.Priority; p != nil {
		out.Priority = &protocol.PriorityConfig{ShiftMs: durToMs(p.Shift)}
		set = true
	}
	if s := fc.Singleton; s != nil {
		out.Singleton = &protocol.SingletonConfig{Key: s.Key, Mode: s.Mode}
		set = true
	}
	if i := fc.Idempotency; i != nil {
		out.Idempotency = &protocol.IdempotencyConfig{Key: i.Key, PeriodMs: durToMs(i.Period)}
		set = true
	}
	if !set {
		return nil
	}
	return &out
}

func durToMs(d time.Duration) int64 { return d.Milliseconds() }

func nilIfEmpty(s []scheduleDTO) []scheduleDTO {
	if len(s) == 0 {
		return nil
	}
	return s
}

func nilIfEmptyTriggers(s []triggerDTO) []triggerDTO {
	if len(s) == 0 {
		return nil
	}
	return s
}

func toPausedByDTO(p *domain.PausedBy) *pausedByDTO {
	if p == nil {
		return nil
	}
	return &pausedByDTO{Reason: string(p.Reason), Detail: p.Detail, Since: isoOrEmpty(&p.Since)}
}

func toRunDTO(r domain.Run) runDTO {
	return runDTO{
		ID:               r.ID,
		WorkflowName:     r.WorkflowName,
		App:              r.App,
		Status:           string(r.Status),
		Input:            r.Input,
		Result:           r.Result,
		Error:            r.Error,
		ErrorCount:       r.ErrorCount,
		Attempt:          r.Attempt,
		CurrentStepName:  r.CurrentStepName,
		PausedBy:         toPausedByDTO(r.PausedBy),
		TriggerKind:      string(r.TriggerKind),
		EventName:        r.EventName,
		EventID:          r.SourceEventID,
		ReplayOf:         r.ReplayOf,
		ParentRunID:      r.ParentRunID,
		ParentStep:       r.ParentStep,
		ParentAttempt:    r.ParentAttempt,
		Depth:            r.Depth,
		Fork:             toForkDTO(r.Fork),
		Session:          r.Session,
		ExecutedBy:       r.ExecutedBy,
		StartedBuildID:   r.StartedBuildID,
		BuildID:          r.BuildID,
		TraceID:          r.TraceID,
		RootSpanID:       r.RootSpanID,
		StepCount:        r.StepCount,
		CurrentStepIndex: r.CurrentStepIndex,
		StartedAt:        isoOrEmpty(&r.StartedAt),
		EndedAt:          isoOrEmpty(r.EndedAt),
		DurationMs:       r.DurationMs,
		AITokens:         r.AITokens,
		AICost:           r.AICost,
		Tags:             r.Tags,
	}
}

func toStepDTO(s domain.Step) stepDTO {
	// A failed step carries a run_after only when a retry is scheduled; a terminal
	// failure carries none. That presence is the exact will-retry signal, so a
	// transient retry is not mistaken for a hard failure.
	willRetry := s.Status == domain.StepFailed && s.RunAfter != nil
	nextAttemptAt := ""
	if willRetry {
		nextAttemptAt = isoOrEmpty(s.RunAfter)
	}
	return stepDTO{
		Name:          s.Name,
		Index:         s.Index,
		Attempt:       s.Attempt,
		Status:        string(s.Status),
		Kind:          string(s.Kind),
		Input:         s.Input,
		Output:        s.Output,
		Error:         s.Error,
		AI:            s.AI,
		RunAfter:      isoOrEmpty(s.RunAfter),
		WillRetry:     willRetry,
		NextAttemptAt: nextAttemptAt,
		EventName:     s.EventName,
		ChildRunID:    s.ChildRunID,
		StartedAt:     isoOrEmpty(s.StartedAt),
		EndedAt:       isoOrEmpty(s.EndedAt),
		DurationMs:    s.DurationMs,
		BuildID:       s.BuildID,
	}
}

type triggeredDTO struct {
	Workflow  string `json:"workflow"`
	App       string `json:"app,omitempty"`
	RunID     string `json:"runId,omitempty"`
	Skipped   bool   `json:"skipped,omitempty"`
	Dropped   bool   `json:"dropped,omitempty"`
	Debounced bool   `json:"debounced,omitempty"`
	Batched   bool   `json:"batched,omitempty"`
	Deduped   bool   `json:"deduped,omitempty"`
}

// manualTriggerDTO is field-compatible with triggeredDTO plus eventName; kept as its
// own type (rather than reused) because the two shapes will diverge - this one is a
// single outcome, not an element of a fan-out array.
type manualTriggerDTO struct {
	Workflow  string `json:"workflow"`
	App       string `json:"app,omitempty"`
	RunID     string `json:"runId,omitempty"`
	EventName string `json:"eventName,omitempty"`
	Skipped   bool   `json:"skipped,omitempty"`
	Dropped   bool   `json:"dropped,omitempty"`
	Debounced bool   `json:"debounced,omitempty"`
	Batched   bool   `json:"batched,omitempty"`
	Deduped   bool   `json:"deduped,omitempty"`
}

func toManualTriggerDTO(workflow, app, eventName string, out domain.TriggerOutcome) manualTriggerDTO {
	return manualTriggerDTO{
		Workflow: workflow, App: app, RunID: out.RunID, EventName: eventName,
		Skipped: out.Skipped, Dropped: out.Dropped, Debounced: out.Debounced,
		Batched: out.Batched, Deduped: out.Deduped,
	}
}

func toTriggeredDTOs(ts []domain.TriggerOutcome) []triggeredDTO {
	out := make([]triggeredDTO, 0, len(ts))
	for _, t := range ts {
		out = append(out, triggeredDTO{
			Workflow: t.Workflow, App: t.App, RunID: t.RunID,
			Skipped: t.Skipped, Dropped: t.Dropped, Debounced: t.Debounced,
			Batched: t.Batched, Deduped: t.Deduped,
		})
	}
	return out
}

type runnerDTO struct {
	RunnerID   string `json:"runnerId"`
	App        string `json:"app"`
	URL        string `json:"url"`
	Runtime    string `json:"runtime,omitempty"`
	Language   string `json:"language,omitempty"`
	SDKName    string `json:"sdkName,omitempty"`
	Version    string `json:"version,omitempty"`
	Framework  string `json:"framework,omitempty"`
	Region     string `json:"region,omitempty"`
	LastSeenAt string `json:"lastSeenAt,omitempty"`
	Live       bool   `json:"live"`
	// Kind is the RunnerTransport kind reaching the runner (WORKFLOW_RUNNER_KINDS).
	Kind           string `json:"kind"`
	BuildID        string `json:"buildId,omitempty"`
	MaxConcurrency int    `json:"maxConcurrency,omitempty"`
	Draining       bool   `json:"draining"`
	DrainingSince  string `json:"drainingSince,omitempty"`
	KeyID          string `json:"keyId,omitempty"`
	// ConnectedAt and InFlight describe the socket, when this engine holds it; LastSeenAt
	// is its last heartbeat.
	ConnectedAt string `json:"connectedAt,omitempty"`
	InFlight    int    `json:"inFlight"`
}

func toRunnerDTO(e domain.RunnerEndpoint, kind domain.RunnerTransportKind) runnerDTO {
	return runnerDTO{
		RunnerID:       e.RunnerID,
		App:            e.App,
		URL:            e.URL,
		Runtime:        e.Runtime,
		Language:       e.Language,
		SDKName:        e.SDKName,
		Version:        e.Version,
		Framework:      e.Framework,
		Region:         e.Region,
		LastSeenAt:     isoOrEmpty(&e.UpdatedAt),
		Live:           e.Live,
		Kind:           string(kind),
		BuildID:        e.BuildID,
		MaxConcurrency: e.MaxConcurrency,
		Draining:       e.DrainingSince != nil,
		DrainingSince:  isoOrEmpty(e.DrainingSince),
		KeyID:          e.KeyID,
	}
}

func isoOrEmpty(t *time.Time) string {
	if t == nil || t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339Nano)
}

// webhookDeliveryDTO is the wire shape of one outbound delivery. It never carries a
// secret: the delivery row holds none, and the endpoint/source DTOs below drop
// their sealed SecretEnc entirely.
type webhookDeliveryDTO struct {
	ID            string          `json:"id"`
	App           string          `json:"app"`
	EndpointID    string          `json:"endpointId,omitempty"`
	URL           string          `json:"url"`
	EventType     string          `json:"eventType"`
	SourceRunID   string          `json:"sourceRunId,omitempty"`
	Payload       json.RawMessage `json:"payload,omitempty"`
	Status        string          `json:"status"`
	AttemptCount  int             `json:"attemptCount"`
	MaxAttempts   int             `json:"maxAttempts"`
	NextAttemptAt string          `json:"nextAttemptAt,omitempty"`
	CreatedAt     string          `json:"createdAt"`
	UpdatedAt     string          `json:"updatedAt"`
	// LastStatusCode is the latest attempt's HTTP code, set only on the list read so a
	// row shows its last response. 0 (no recorded code yet) is omitted.
	LastStatusCode int `json:"lastStatusCode,omitempty"`
}

type webhookDeliveryAttemptDTO struct {
	ID              string            `json:"id"`
	Attempt         int               `json:"attempt"`
	Outcome         string            `json:"outcome"`
	StatusCode      int               `json:"statusCode,omitempty"`
	ResponseSnippet string            `json:"responseSnippet,omitempty"`
	Error           string            `json:"error,omitempty"`
	DurationMs      int               `json:"durationMs"`
	RequestHeaders  map[string]string `json:"requestHeaders,omitempty"`
	ResponseHeaders map[string]string `json:"responseHeaders,omitempty"`
	CreatedAt       string            `json:"createdAt"`
}

// webhookDeliveryDetailDTO is one delivery plus its append-only attempt log; the
// embedded delivery fields render inline alongside attempts.
type webhookDeliveryDetailDTO struct {
	webhookDeliveryDTO
	Attempts []webhookDeliveryAttemptDTO `json:"attempts"`
}

// webhookEndpointDTO: DisabledReason is why it is off, FailingSince when its failing
// streak began, PreviousSecretExpiresAt when the secret a rotation replaced stops signing.
type webhookEndpointDTO struct {
	ID                      string   `json:"id"`
	Name                    string   `json:"name,omitempty"`
	App                     string   `json:"app,omitempty"`
	URL                     string   `json:"url"`
	Scheme                  string   `json:"scheme"`
	EventTypes              []string `json:"eventTypes"`
	Enabled                 bool     `json:"enabled"`
	DisabledReason          string   `json:"disabledReason,omitempty"`
	FailingSince            string   `json:"failingSince,omitempty"`
	PreviousSecretExpiresAt string   `json:"previousSecretExpiresAt,omitempty"`
	ThrottleDelayMs         int64    `json:"throttleDelayMs,omitempty"`
	ThrottledUntil          string   `json:"throttledUntil,omitempty"`
	CreatedAt               string   `json:"createdAt"`
	UpdatedAt               string   `json:"updatedAt"`
}

// webhookEndpointStatsDTO is the rolled-up delivery health for one endpoint over the
// requested window, keyed by endpoint id so the dashboard can join it onto the list.
type webhookEndpointStatsDTO struct {
	EndpointID   string `json:"endpointId"`
	Delivered    int    `json:"delivered"`
	Succeeded    int    `json:"succeeded"`
	Failed       int    `json:"failed"`
	LastDelivery string `json:"lastDelivery,omitempty"`
}

func toWebhookDeliveryDTO(d domain.WebhookDelivery) webhookDeliveryDTO {
	return webhookDeliveryDTO{
		ID:             d.ID,
		App:            d.App,
		EndpointID:     d.EndpointID,
		URL:            d.URL,
		EventType:      string(d.EventType),
		SourceRunID:    d.SourceRunID,
		Payload:        d.Payload,
		Status:         string(d.Status),
		AttemptCount:   d.Attempts,
		MaxAttempts:    d.MaxAttempts,
		NextAttemptAt:  isoOrEmpty(d.NextAttemptAt),
		CreatedAt:      isoOrEmpty(&d.CreatedAt),
		UpdatedAt:      isoOrEmpty(&d.UpdatedAt),
		LastStatusCode: d.LastStatusCode,
	}
}

func toWebhookDeliveryAttemptDTO(a domain.WebhookDeliveryAttempt) webhookDeliveryAttemptDTO {
	return webhookDeliveryAttemptDTO{
		ID:              a.ID,
		Attempt:         a.Attempt,
		Outcome:         string(a.Outcome),
		StatusCode:      a.StatusCode,
		ResponseSnippet: a.ResponseSnippet,
		Error:           a.Error,
		DurationMs:      a.DurationMs,
		RequestHeaders:  a.RequestHeaders,
		ResponseHeaders: a.ResponseHeaders,
		CreatedAt:       isoOrEmpty(&a.CreatedAt),
	}
}

func toWebhookDeliveryDetailDTO(d domain.WebhookDelivery, attempts []domain.WebhookDeliveryAttempt) webhookDeliveryDetailDTO {
	out := webhookDeliveryDetailDTO{webhookDeliveryDTO: toWebhookDeliveryDTO(d), Attempts: make([]webhookDeliveryAttemptDTO, 0, len(attempts))}
	for _, a := range attempts {
		out.Attempts = append(out.Attempts, toWebhookDeliveryAttemptDTO(a))
	}
	return out
}

func toWebhookEndpointDTO(e domain.WebhookEndpoint) webhookEndpointDTO {
	types := make([]string, 0, len(e.EventTypes))
	for _, t := range e.EventTypes {
		types = append(types, string(t))
	}
	return webhookEndpointDTO{
		ID:                      e.ID,
		Name:                    e.Name,
		App:                     e.App,
		URL:                     e.URL,
		Scheme:                  string(e.Scheme),
		EventTypes:              types,
		Enabled:                 e.Enabled,
		DisabledReason:          string(e.DisabledReason),
		FailingSince:            isoOrEmpty(e.FailingSince),
		PreviousSecretExpiresAt: isoOrEmpty(e.PreviousSecretExpiresAt),
		ThrottleDelayMs:         e.Throttle.Delay.Milliseconds(),
		ThrottledUntil:          isoOrEmpty(e.Throttle.Until),
		CreatedAt:               isoOrEmpty(&e.CreatedAt),
		UpdatedAt:               isoOrEmpty(&e.UpdatedAt),
	}
}

func toWebhookEndpointStatsDTO(s domain.WebhookEndpointStats) webhookEndpointStatsDTO {
	return webhookEndpointStatsDTO{
		EndpointID:   s.EndpointID,
		Delivered:    s.Delivered,
		Succeeded:    s.Succeeded,
		Failed:       s.Failed,
		LastDelivery: isoOrEmpty(s.LastDelivery),
	}
}
