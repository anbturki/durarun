// Package protocol is the engine<->runner wire contract. These types mirror
// sdk/src/protocol/wire.ts field-for-field; the JSON tags are the canonical
// wire names.
package protocol

import "encoding/json"

const (
	OpStepRun = "StepRun"
	// OpSkip records a step the workflow deliberately bypassed (ctx.step.skip): the
	// runner makes no call and carries an optional reason in Data. The engine records
	// a terminal skipped step, so a bypassed stage shows as skipped rather than vanishing.
	OpSkip         = "Skip"
	OpSleep        = "Sleep"
	OpSleepUntil   = "SleepUntil"
	OpWaitForEvent = "WaitForEvent"
	OpRunWorkflow  = "RunWorkflow"
	OpEmit         = "Emit"
	OpWebhook      = "Webhook"
	OpApproval     = "Approval"
)

// MaxMessageBytes caps a single engine<->runner wire message so a runaway or
// hostile runner can't exhaust engine memory with an unbounded invoke result.
// Both transports enforce it: the HTTP client limits the response body, the
// connect gateway sets it as the socket read limit. Large step state is
// offloaded by API, not carried inline, so 1 MiB is ample.
const MaxMessageBytes = 1 << 20

// MaxNameLen bounds event names and routing identifiers (app, runner, targetApp).
// These values are indexed and persisted on every event, so an unbounded value is
// a cheap storage/log amplification vector.
const MaxNameLen = 256

// MaxDedupeIDLen bounds the caller-supplied dedupe id. It becomes part of the
// dedupe_entry primary key, so an unbounded id would let one request persist a
// multi-megabyte index row for the full dedupe window.
const MaxDedupeIDLen = 256

// Version is the wire-contract version both sides advertise. v1 wraps the invoke
// response in an object on every status so logs can ride alongside the result
// (see InvokeResult / LogLine); v0 returned a bare {data} on 200 and a bare opcode
// array on 206. Checking is lenient on absence (a peer that omits it predates
// versioning and is assumed compatible) and strict on a present mismatch.
const Version = 1

// MinVersion and MaxVersion bound the closed set of body versions this engine can
// speak; both peers advertise their own [min,max] and agree on the highest common
// version (Negotiate). While MinVersion == MaxVersion == Version, every peer
// negotiates exactly that version, so nothing observable changes.
const (
	MinVersion = 1
	MaxVersion = 1
)

// LegacyVersion is the version an absent peer is assumed to speak: a pre-versioning
// peer that advertises no range and no scalar predates versioning and is taken to
// speak exactly v1.
const LegacyVersion = 1

// VersionHeader carries Version on the HTTP invoke POST (engine -> runner serve).
const VersionHeader = "X-Duraton-Protocol"

// CompatibleVersion reports whether a peer-advertised version is compatible with
// ours. A nil pointer means the peer advertised none (older peer): compatible.
func CompatibleVersion(v *int) bool {
	return v == nil || *v == Version
}

// PeerRange resolves a peer's advertised [lo,hi] from its handshake fields: the
// explicit range when maxProtocolVersion is present, else the legacy scalar as a
// point range, else LegacyVersion (an absent peer is assumed to speak exactly v1).
func PeerRange(peerMin, peerMax, peerScalar *int) (lo, hi int) {
	switch {
	case peerMax != nil:
		hi = *peerMax
		lo = hi
		if peerMin != nil {
			lo = *peerMin
		}
		return lo, hi
	case peerScalar != nil:
		return *peerScalar, *peerScalar
	default:
		return LegacyVersion, LegacyVersion
	}
}

// Negotiate agrees the highest protocol version common to our [selfMin,selfMax] and
// the peer's advertised range (resolved by PeerRange). It returns (version, true) on
// overlap or (0, false) for NO_OVERLAP - a typed no-overlap outcome, never a silent
// drop.
func Negotiate(selfMin, selfMax int, peerMin, peerMax, peerScalar *int) (int, bool) {
	peerLo, peerHi := PeerRange(peerMin, peerMax, peerScalar)
	lo := max(selfMin, peerLo)
	hi := min(selfMax, peerHi)
	if hi >= lo {
		return hi, true
	}
	return 0, false
}

// Event is the trigger payload carried into every invoke.
type Event struct {
	Name string          `json:"name"`
	Data json.RawMessage `json:"data"`
}

// StepError is a serialized failure from a step or workflow.
type StepError struct {
	Message string `json:"message"`
	Stack   string `json:"stack,omitempty"`
	// Code is set by the engine on a run it failed itself (RUN_FAILURE_CODES); a
	// runner never sends one.
	Code string `json:"code,omitempty"`
}

// StepMemo replays a step's state to the runner. A completed step carries its
// Data (or Error); Pending marks a step the engine has already started but not
// finished (a parked sleep/waitForEvent/runWorkflow), so the runner neither
// re-executes nor re-emits it - which is what keeps a parallel branch's timer
// alive across re-invokes driven by a sibling.
type StepMemo struct {
	Data    json.RawMessage `json:"data,omitempty"`
	Error   *StepError      `json:"error,omitempty"`
	Pending bool            `json:"pending,omitempty"`
}

// RunCtx is the per-invoke run context. Workflow is the dispatch key (the
// registered workflow name) - distinct from Event.Name now that a trigger may
// start a workflow whose name differs from the triggering event. OnFailure
// routes the invoke to the workflow's onFailure handler, with Error carrying
// the terminal failure.
type RunCtx struct {
	RunID     string     `json:"runId"`
	Workflow  string     `json:"workflow,omitempty"`
	Attempt   int        `json:"attempt"`
	App       string     `json:"app"`
	Runner    string     `json:"runner,omitempty"`
	OnFailure bool       `json:"onFailure,omitempty"`
	Error     *StepError `json:"error,omitempty"`
	// SourceRunID is the failed run an onFailure run handles; set on that run only.
	SourceRunID string `json:"sourceRunId,omitempty"`
	// Depth is the run's causal nesting as the engine counts it (runWorkflow children,
	// emit-triggered runs, runs started by a run event), 0 for a run nothing started
	// and omitted then. The runner reads it to bound nesting a caller cannot reset.
	Depth int `json:"depth,omitempty"`
	// Spent is the run's accumulated AI spend across its already-committed steps,
	// summed by the engine (which journals every step.ai call's tokens and any
	// supplied cost). The runner adds this pass's new calls to it to enforce a
	// per-run cap before the exceeding call - the memo carries only step outputs,
	// so this is the runner's only view of prior-pass spend. Nil when the run has
	// made no model call.
	Spent *RunSpend `json:"spent,omitempty"`
	// Traceparent is the W3C trace context of this invoke pass's engine span. The
	// runner extracts it to nest its pass and step spans in the run's trace. Carried
	// in the body (not a header) so HTTP and WebSocket transports propagate alike.
	Traceparent string `json:"traceparent,omitempty"`
	// Fork is the one declared change a fork-compare run applies (set only on a shadow
	// fork). The SDK reads it and, on the matching step's re-execution, overrides the
	// model/prompt and merges the params before the model call - the change is applied
	// runner-side because the engine never persists the prompt to change it itself.
	Fork *ForkOverride `json:"fork,omitempty"`
	// InvokeID is fresh on every HTTP invoke and sits inside the signed body, so a
	// retried pass is a new signature while a replayed one is the same.
	InvokeID string `json:"invokeId,omitempty"`
}

// ForkOverride is the wire form of a fork-compare declared change, mirroring
// domain.ForkSpec and sdk ForkSpec. Params is a {temperature, maxTokens, ...} object the
// SDK merges into the generate opts.
type ForkOverride struct {
	Step   string          `json:"step"`
	Model  string          `json:"model,omitempty"`
	Prompt string          `json:"prompt,omitempty"`
	Params json.RawMessage `json:"params,omitempty"`
}

// RunSpend is a run's rolled-up AI spend on the generic metering axes. Cost is nil
// until a call supplied one (the engine never prices); Tokens is nil when no model
// call reported usage.
type RunSpend struct {
	Cost   *float64 `json:"cost,omitempty"`
	Tokens *int64   `json:"tokens,omitempty"`
}

// InvokeRequest is engine -> runner: replay one pass.
type InvokeRequest struct {
	Event Event               `json:"event"`
	Steps map[string]StepMemo `json:"steps"`
	Ctx   RunCtx              `json:"ctx"`
}

// Opcode is a single directive the runner emits for a newly-discovered step.
type Opcode struct {
	Op   string          `json:"op"`
	ID   string          `json:"id"`
	Name string          `json:"name"`
	Data json.RawMessage `json:"data,omitempty"`
	// AI is the journal block a step.ai.* call reports alongside its output. The
	// engine journals it opaquely - it stores what the runner supplies, never
	// parses or computes it.
	AI json.RawMessage `json:"ai,omitempty"`
	// Input is the runner-supplied input of a StepRun (the opt-in step.run(id,
	// input, fn) form). The structural opcodes carry their input in their own
	// fields below; the engine normalizes all of them onto the step row.
	Input json.RawMessage `json:"input,omitempty"`
	Error *StepError      `json:"error,omitempty"`
	// Retriable/RetryAfterMs are retry control on a failed StepRun. Retriable
	// false (NonRetriableError) fails the run now, skipping remaining attempts;
	// RetryAfterMs (RetryAfterError) overrides the policy backoff for this retry.
	Retriable    *bool  `json:"retriable,omitempty"`
	RetryAfterMs *int64 `json:"retryAfterMs,omitempty"`
	// Retry is a per-step retry policy declared via step.run's retry option. When set
	// it governs this step's attempt budget and backoff instead of the workflow
	// default, so a polling step retries independently of the rest of the run.
	Retry        *RetryConfig `json:"retry,omitempty"`
	SleepMs      int64        `json:"sleepMs,omitempty"`
	SleepUntilMs int64        `json:"sleepUntilMs,omitempty"`
	EventName    string       `json:"eventName,omitempty"`
	TimeoutMs    int64        `json:"timeoutMs,omitempty"`
	// EventIf is an optional CEL predicate on a WaitForEvent: the run resumes only on
	// an event whose name matches AND whose payload satisfies EventIf, using the same
	// CEL dialect as workflow event triggers. Empty means name-match only.
	EventIf   string          `json:"eventIf,omitempty"`
	ChildName string          `json:"childName,omitempty"`
	ChildData json.RawMessage `json:"childData,omitempty"`
	// ChildApp/ChildRunner address a runWorkflow at a specific app (and runner within
	// it). Empty ChildApp falls back to a same-app-preferred lookup by name.
	ChildApp    string `json:"childApp,omitempty"`
	ChildRunner string `json:"childRunner,omitempty"`
	// ChildTags is customer-defined key/value metadata for the child run. The child
	// inherits its parent's tags and these merge on top (child key wins). Bounded
	// (see domain.ValidateTags); omitted when the call sets none.
	ChildTags map[string]string `json:"childTags,omitempty"`
	// TargetApp narrows an emit to one app's triggers; empty broadcasts namespace-wide.
	TargetApp string `json:"targetApp,omitempty"`
	// DedupeID drops a repeat of the same emitted event (per app) within the dedupe
	// window - the same idempotency key POST /events accepts.
	DedupeID string `json:"dedupeId,omitempty"`
	// WebhookEndpointID names the registered endpoint a Webhook opcode (ctx.webhook.send)
	// sends to: the engine enqueues a durable delivery of a Standard Webhooks envelope of
	// type WebhookType carrying Data, signed with the endpoint's secret. WebhookURL is the
	// older form: Data posted as the body to that URL, unsigned. An opcode names exactly one.
	WebhookEndpointID string `json:"webhookEndpointId,omitempty"`
	WebhookType       string `json:"webhookType,omitempty"`
	WebhookURL        string `json:"webhookUrl,omitempty"`
	// Approval fields (step.approval): a run parks on a human decision for Tool with
	// the proposed Args in Data, at Risk, gated by Policy, with a Summary/Context for
	// the decider and EscalatesTo naming the escalation target. TimeoutMs (reused from
	// waitForEvent) is the deadline and OnTimeout what reaching it does; an empty
	// OnTimeout escalates, which is what a deadline always used to mean.
	Tool        string   `json:"tool,omitempty"`
	Risk        string   `json:"risk,omitempty"`
	Policy      string   `json:"policy,omitempty"`
	Summary     string   `json:"summary,omitempty"`
	Context     string   `json:"context,omitempty"`
	EscalatesTo string   `json:"escalatesTo,omitempty"`
	Allow       []string `json:"allow,omitempty"`
	OnTimeout   string   `json:"onTimeout,omitempty"`
	// ApprovalIf and ApprovalMinRisk are the declarative rule deciding whether the gate
	// is raised at all: a CEL condition over tool/args/risk/iteration, and a floor on
	// Risk. Both empty gates every call, and a rule carrying both gates only when both
	// hold. Iteration is the agent loop's turn the call was made on, absent (0) outside
	// a loop.
	ApprovalIf      string `json:"if,omitempty"`
	ApprovalMinRisk string `json:"minRisk,omitempty"`
	Iteration       int64  `json:"iteration,omitempty"`
	// Usage is the explicit metering axes a step.ai.* call reports. The engine meters
	// these directly (never parsing the opaque AI journal): a runner reports usage on
	// the wire, not by shape of a journal the engine promises not to read.
	Usage *Usage `json:"usage,omitempty"`
}

// Usage is the abstract metering axes a step reports for a model call: the model
// that answered and its token counts, always; a cost only when the runner supplies
// one (the engine holds no price list and never derives it - spec 8.1). Pointers
// distinguish "not reported" (nil -> NULL, excluded from sums) from a real zero.
// The four token axes are mutually exclusive: TokensIn is the UNCACHED input only,
// so TokensIn + CacheReadTokens + CacheWriteTokens is the total input. That matches
// what Anthropic and Bedrock report natively; an adapter for a vendor that reports an
// inclusive prompt total (OpenAI, Gemini) subtracts before filling these in. Keeping
// the buckets disjoint is what lets any consumer sum them without knowing which
// provider answered - overlapping buckets double-count every rollup built on them.
type Usage struct {
	Model     string   `json:"model,omitempty"`
	TokensIn  *int64   `json:"tokensIn,omitempty"`
	TokensOut *int64   `json:"tokensOut,omitempty"`
	Cost      *float64 `json:"cost,omitempty"`
	// CacheReadTokens is input served from a prompt cache; CacheWriteTokens is input
	// written into one. Priced very differently from base input (roughly 0.1x for a
	// read, 1.25x-2x for a write), and treated differently by provider rate limits,
	// which is why they are separate axes rather than folded into TokensIn.
	CacheReadTokens  *int64 `json:"cacheReadTokens,omitempty"`
	CacheWriteTokens *int64 `json:"cacheWriteTokens,omitempty"`
	// LatencyMs is the model call's wall-clock latency; CacheHit reports whether an
	// inference-cache hit served the call (nil when the call did not use the cache).
	// Both are abstract metering scalars (never prompt/completion content), rolled up
	// into avg latency + cache-hit rate.
	LatencyMs *int64 `json:"latencyMs,omitempty"`
	CacheHit  *bool  `json:"cacheHit,omitempty"`
}

// LogLine is one structured log entry a runner emitted during an invoke pass. The
// runner reports Scope (the enclosing step name, or "@root" for handler-level logs)
// and Index (a per-scope counter); the engine derives a deterministic dedupe id
// from (runID, attempt, scope, index) so a top-level log re-emitted on every replay
// pass persists exactly once. TsMs is the runner's wall clock, advisory only.
type LogLine struct {
	Level   string          `json:"level"`
	Message string          `json:"message"`
	Fields  json.RawMessage `json:"fields,omitempty"`
	Scope   string          `json:"scope"`
	Index   int             `json:"index"`
	TsMs    int64           `json:"tsMs,omitempty"`
}

// InvokeResult is the decoded runner response. Done (HTTP 200, with Data) or
// Opcodes (HTTP 206) is set per pass; Logs may accompany either, and also rides a
// 500 (logs up to the throw still ship).
type InvokeResult struct {
	Done    bool
	Data    json.RawMessage
	Opcodes []Opcode
	Logs    []LogLine
}

// RegisterWorkflow is one workflow entry in a RegisterRequest. Flow-control
// fields are flat and optional; durations are milliseconds on the wire.
type RegisterWorkflow struct {
	Name        string             `json:"name"`
	Triggers    []Trigger          `json:"triggers,omitempty"`
	Retry       *RetryConfig       `json:"retry,omitempty"`
	Concurrency *ConcurrencyConfig `json:"concurrency,omitempty"`
	Throttle    *RateConfig        `json:"throttle,omitempty"`
	RateLimit   *RateConfig        `json:"rateLimit,omitempty"`
	Debounce    *DebounceConfig    `json:"debounce,omitempty"`
	Batch       *BatchConfig       `json:"batch,omitempty"`
	Priority    *PriorityConfig    `json:"priority,omitempty"`
	Singleton   *SingletonConfig   `json:"singleton,omitempty"`
	Idempotency *IdempotencyConfig `json:"idempotency,omitempty"`
	OnFailure   bool               `json:"onFailure,omitempty"`
	// Steps is an optional, advisory manifest of the workflow's steps in declaration
	// order (name, optional description, optional hidden). It is rendering metadata only:
	// it never gates execution, never fails a run for drift, and never matches emitted
	// opcodes. A workflow that omits it behaves exactly as before. The run view diffs it
	// against the actually-executed steps (discovery wins on any mismatch).
	Steps []StepManifestEntry `json:"steps,omitempty"`
	// Tools is the same kind of advisory manifest as Steps, for the tools an agent in this
	// workflow declares. It never gates execution: a tool the agent offers that is absent
	// here still runs, and an entry here the agent no longer offers never blocks a run. An
	// MCP server's own tools are never enumerated here - discovery is a durable step at run
	// time, so only the server itself appears, as a Source: "mcpServer" entry with no
	// schema. A workflow that omits it behaves exactly as before.
	Tools []ToolManifestEntry `json:"tools,omitempty"`
	// Agents is the same kind of advisory manifest again, for the agent loops this
	// workflow runs: what bounds each one, not what it says. A workflow that omits it
	// behaves exactly as before.
	Agents []AgentManifestEntry `json:"agents,omitempty"`
}

// StepManifestEntry is one entry in a workflow's advisory step manifest. Name is the
// step id a declared step is matched to an executed step by; Description is an optional
// human label; Hidden excludes the step from the customer-facing progress view (present
// for admin/debug). Order is the array order.
type StepManifestEntry struct {
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
	Hidden      bool   `json:"hidden,omitempty"`
}

// ToolManifestEntry is one entry in a workflow's advisory tool manifest. Source is
// "declared" (a hand-authored ToolDef, carrying the full projection) or "mcpServer" (an
// attached MCP server, carrying only Name - its tools are discovered at run time, never
// at registration, so they cannot be listed here). InputSchema, OutputSchema, Annotations
// and Approval are opaque to the engine - stored and re-emitted verbatim, same stance as
// the AI journal (never parsed engine-side).
type ToolManifestEntry struct {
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

// AgentManifestEntry is one entry in a workflow's advisory agent manifest: the
// configuration bounding one agent() call, projected from the same options the loop
// runs. ID is the loop's step id, which is what ties it to that agent's steps on a run.
//
// It deliberately carries no prompt and no instructions. The durable record never holds
// prompt text (that is what makes a trace safe to hand an admin who does not own the
// agent's code), and a definition row an admin can read is the same audience. Output,
// Approval, Context and StopWhen are opaque to the engine - stored and re-emitted
// verbatim, the same stance as the tool manifest's schemas.
type AgentManifestEntry struct {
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
	// Names only. The tools' full declarations already ride the tool manifest, keyed to
	// this entry's ID, so repeating them here would be a second copy that can disagree.
	Tools      []string `json:"tools,omitempty"`
	McpServers []string `json:"mcpServers,omitempty"`
	Guardrails []string `json:"guardrails,omitempty"`
}

// Trigger is one entry in a workflow's trigger array. It is an event trigger
// (Event set, with an optional CEL If filter) or a cron trigger (Cron set, an
// optional "TZ=Area/City" prefix). Exactly one of Event/Cron is non-empty; the
// kind is inferred from which is set. A workflow with no triggers is implicitly
// triggered by an event matching its name.
type Trigger struct {
	Event string `json:"event,omitempty"`
	If    string `json:"if,omitempty"`
	Cron  string `json:"cron,omitempty"`
	// RunOnStart makes a cron trigger also fire once immediately on registration
	// (each runner startup/deploy) for a catch-up run; ignored on event triggers.
	RunOnStart bool `json:"runOnStart,omitempty"`
}

// RetryConfig is the wire form of a retry policy. MaxAttempts is the total attempt
// budget; Backoff shapes the inter-attempt delay ("fixed"|"linear"|"exponential",
// default fixed) and InitialDelayMs/MaxDelayMs bound it (nil -> engine defaults).
// Carried both workflow-wide (RegisterWorkflow.Retry) and per-step (Opcode.Retry).
type RetryConfig struct {
	MaxAttempts    int    `json:"maxAttempts"`
	Backoff        string `json:"backoff,omitempty"`
	InitialDelayMs *int64 `json:"initialDelayMs,omitempty"`
	MaxDelayMs     *int64 `json:"maxDelayMs,omitempty"`
}

type ConcurrencyConfig struct {
	Limit int    `json:"limit"`
	Key   string `json:"key,omitempty"`
}

type RateConfig struct {
	Limit int    `json:"limit"`
	PerMs int64  `json:"perMs"`
	Key   string `json:"key,omitempty"`
}

type DebounceConfig struct {
	PeriodMs int64  `json:"periodMs"`
	Key      string `json:"key,omitempty"`
}

type BatchConfig struct {
	MaxSize   int    `json:"maxSize"`
	TimeoutMs int64  `json:"timeoutMs"`
	Key       string `json:"key,omitempty"`
}

type PriorityConfig struct {
	ShiftMs int64 `json:"shiftMs"`
}

type SingletonConfig struct {
	Key  string `json:"key,omitempty"`
	Mode string `json:"mode,omitempty"`
}

type IdempotencyConfig struct {
	Key      string `json:"key,omitempty"`
	PeriodMs int64  `json:"periodMs,omitempty"`
}

// RegisterRequest is runner -> engine on startup. Runner is the optional stable
// instance id; when empty the engine keys the endpoint by its URL. Runtime,
// Language, SDKName, Version, Framework, and Region are optional handshake metadata
// describing the runner, surfaced in the dashboard's fleet view.
type RegisterRequest struct {
	App             string `json:"app"`
	Runner          string `json:"runner,omitempty"`
	URL             string `json:"url"`
	Runtime         string `json:"runtime,omitempty"`
	Language        string `json:"language,omitempty"`
	SDKName         string `json:"sdkName,omitempty"`
	Version         string `json:"version,omitempty"`
	Framework       string `json:"framework,omitempty"`
	Region          string `json:"region,omitempty"`
	ProtocolVersion *int   `json:"protocolVersion,omitempty"`
	// MinProtocolVersion/MaxProtocolVersion advertise the runner's supported body-version
	// range; the engine negotiates the highest common version. Additive alongside the
	// retained ProtocolVersion scalar, which a range-unaware engine still reads.
	MinProtocolVersion *int `json:"minProtocolVersion,omitempty"`
	MaxProtocolVersion *int `json:"maxProtocolVersion,omitempty"`
	// BuildID and MaxConcurrency are optional: the runner's build and
	// the most invokes it takes at once, 0 unbounded.
	BuildID        string             `json:"buildId,omitempty"`
	MaxConcurrency int                `json:"maxConcurrency,omitempty"`
	Workflows      []RegisterWorkflow `json:"workflows"`
	// KeyID is the API key the engine admitted a connect runner with; never on the wire.
	KeyID string `json:"-"`
}

// EventRequest is caller -> engine to trigger a run. Runner, when set, pins the
// triggered run to that runner id (anycast to any runner of the app when empty).
// DedupeID, when set, drops a repeat of the same id (per app) within the window.
// App is provenance (which app sent it, recorded on the event and used for dedupe
// scope); TargetApp is routing - when set, only that app's triggers match, else the
// event fans out to every matching trigger in the namespace.
type EventRequest struct {
	Name      string `json:"name"`
	App       string `json:"app"`
	Runner    string `json:"runner,omitempty"`
	DedupeID  string `json:"dedupeId,omitempty"`
	TargetApp string `json:"targetApp,omitempty"`
	// Session threads the runs this event starts into one conversation
	// (gen_ai.conversation.id); omitted, each run falls back to its own id.
	Session string `json:"session,omitempty"`
	// Tags is customer-defined key/value metadata attached to every run this event
	// triggers, for filtering runs by the tenant's own dimensions. Bounded (see
	// domain.ValidateTags); omitted when the event carries none.
	Tags map[string]string `json:"tags,omitempty"`
	Data json.RawMessage   `json:"data"`
}
