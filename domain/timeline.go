package domain

import (
	"encoding/json"
	"time"

	"github.com/anbturki/durarun/protocol"
)

// TimelineKind tags a workflow_run_timeline row: a log line, or a run/step status
// transition. The store appends one row per log and one per status change, so a
// single per-run cursor (seq) tails the whole activity stream.
type TimelineKind string

const (
	TimelineKindLog        TimelineKind = "log"
	TimelineKindRunStatus  TimelineKind = "run_status"
	TimelineKindStepStatus TimelineKind = "step_status"
	TimelineKindAIChunk    TimelineKind = "ai_chunk"
	TimelineKindAgentEvent TimelineKind = "agent_event"
)

// TransitionTimelineKinds is the kind set the namespace-wide transition stream carries:
// run- and step-status changes, the durable equivalent of an in-process onStepTransition
// hook. Logs, ai_chunk and agent_event are excluded to keep the firehose bounded (they
// stay on the per-run watch). This is the closed set a namespace stream may request via
// ?kinds=.
var TransitionTimelineKinds = []TimelineKind{TimelineKindRunStatus, TimelineKindStepStatus}

// DefaultTransitionMaxLookback bounds how far back a namespace-wide transition stream
// (?since=) resumes when DURARUN_TRANSITION_MAX_LOOKBACK_MS is unset. This stream is a
// live ops signal a caller resumes on every reconnect, not an archive, so a same-day
// bound is enough to absorb a normal outage/redeploy while still capping the worst case
// (an old or wrong cursor replaying weeks of history as if it just happened - see the
// incident that motivated this bound: an 18-hour backlog replayed twice within one
// two-minute window). A caller that needs deeper history reads it explicitly via
// ListRunTimeline/ListNamespaceTimeline paging, not the live stream.
const DefaultTransitionMaxLookback = 24 * time.Hour

// RunLogRecord is one persisted log line read back from a run's timeline.
type RunLogRecord struct {
	Seq     int64
	Ts      time.Time
	Level   string
	Message string
	Fields  json.RawMessage
	Scope   string
	Attempt int
}

// ListRunLogsOptions paginates a run's log history by ascending seq. From is an
// exclusive lower bound (0 starts at the beginning); Limit is capped by the store.
type ListRunLogsOptions struct {
	RunID string
	From  int64
	Limit int
}

// ListRunLogsBeforeOptions pages a run's log history newest first. Before is an
// exclusive upper seq bound (0 starts at the newest); Limit is capped by the store.
type ListRunLogsBeforeOptions struct {
	RunID  string
	Before int64
	Limit  int
}

// ListRunTransitionsBeforeOptions pages a run's status transitions (run_status and
// step_status rows) newest first. Before is an exclusive upper seq bound (0 starts at
// the newest); Limit is capped by the store.
type ListRunTransitionsBeforeOptions struct {
	RunID  string
	Before int64
	Limit  int
}

// TimelineFrame is one raw timeline row read for streaming: any kind, with its
// payload left opaque so the transport flattens it without the store knowing each
// kind's shape. Seq is the per-run cursor a consumer resumes from.
type TimelineFrame struct {
	Seq     int64
	Ts      time.Time
	Kind    TimelineKind
	Payload json.RawMessage
}

// ListRunTimelineOptions tails a run's full timeline (all kinds) by ascending seq.
// From is an exclusive lower bound; Limit is capped by the store.
type ListRunTimelineOptions struct {
	RunID string
	From  int64
	Limit int
}

// NamespaceTimelineFrame is one namespace-wide timeline row, carrying its run id since the namespace
// firehose spans many runs. The per-run seq is not a global cursor here; the namespace
// stream tails by ts instead (see ListNamespaceTimelineOptions).
type NamespaceTimelineFrame struct {
	RunID   string
	Seq     int64
	Ts      time.Time
	Kind    TimelineKind
	Payload json.RawMessage
}

// ListNamespaceTimelineOptions tails a namespace's timeline by ascending ts. There is no
// global seq across runs, so Since is an inclusive ts lower bound: the namespace stream
// re-queries a small overlap each poll and dedupes by (run_id, seq), because timestamps
// can commit out of order and a strict cursor would drop a late straggler. Delivery is
// therefore at-least-once; (RunID, Seq) is the idempotency key a resumable consumer
// dedupes on. Kinds restricts the rows returned; empty defaults to run_status only, which
// preserves the original runs-list firehose. The transition stream passes
// TransitionTimelineKinds to also carry step-level frames. Limit is capped by the store.
type ListNamespaceTimelineOptions struct {
	NamespaceID string
	Kinds       []TimelineKind
	Since       time.Time
	Limit       int
}

// TelemetryFrame is a committed timeline row broadcast over the optional low-latency
// bus so a live stream surfaces it without waiting for the next DB-tail poll. It
// carries namespace and run ids so a per-run or namespace-wide subscriber filters without a read.
// The bus is best-effort: the durable timeline (the DB-tail backfill) stays the source
// of truth, so a dropped or out-of-order frame costs latency, never correctness.
type TelemetryFrame struct {
	NamespaceID string          `json:"namespaceId"`
	RunID       string          `json:"runId"`
	Seq         int64           `json:"seq"`
	Ts          time.Time       `json:"ts"`
	Kind        TimelineKind    `json:"kind"`
	Payload     json.RawMessage `json:"payload,omitempty"`
}

// TelemetryPublisher broadcasts a committed timeline frame to live subscribers. It
// never blocks the caller (the store's post-commit path): a slow or full subscriber
// drops frames, because the durable timeline read by the DB-tail backfill is complete.
type TelemetryPublisher interface {
	PublishTimeline(f TelemetryFrame)
}

// TelemetrySubscriber registers a live tap on broadcast timeline frames, returning the
// channel and an idempotent cancel. The SSE handlers use it to wake a DB drain on a new
// row instead of waiting for the poll tick.
type TelemetrySubscriber interface {
	SubscribeTimeline() (<-chan TelemetryFrame, func())
}

// TelemetryBus is both ends of the optional telemetry fan-out.
type TelemetryBus interface {
	TelemetryPublisher
	TelemetrySubscriber
}

// RunStatusPayload is the JSON body of a kind='run_status' timeline row. Reason is
// carried only by a transition that has one (a pause records why it paused).
type RunStatusPayload struct {
	Status          string `json:"status"`
	CurrentStepName string `json:"currentStepName,omitempty"`
	Attempt         int    `json:"attempt,omitempty"`
	Reason          string `json:"reason,omitempty"`
}

// StepStatusPayload is the JSON body of a kind='step_status' timeline row. Index
// and Error are carried only by the transitions that know them (index at start,
// error at failure); a consumer correlates the rest by name + attempt. WillRetry
// and NextAttemptAt are set only on a failure that is scheduled to retry, so a
// consumer renders a transient retry distinctly from a terminal failure.
type StepStatusPayload struct {
	Name          string              `json:"name"`
	Status        string              `json:"status"`
	Attempt       int                 `json:"attempt"`
	Index         *int                `json:"index,omitempty"`
	Error         *protocol.StepError `json:"error,omitempty"`
	WillRetry     bool                `json:"willRetry,omitempty"`
	NextAttemptAt *time.Time          `json:"nextAttemptAt,omitempty"`
}

// AIChunkPayload is the JSON body of a kind='ai_chunk' timeline row: one token
// delta streamed from a model during a step.ai generate. Index is the 0-based
// delta position within (Step, Attempt) so a consumer orders and de-duplicates a
// replayed stream; TTFTMs is set only on the first delta (time to first token).
// The step's durable result remains the complete text - these rows are the live,
// refresh-resumable view, not the memoized value.
type AIChunkPayload struct {
	Step    string `json:"step"`
	Attempt int    `json:"attempt"`
	Index   int    `json:"index"`
	Delta   string `json:"delta"`
	TTFTMs  *int   `json:"ttftMs,omitempty"`
}

// AgentEventKinds is the closed set of events a durable agent loop reports. Held as a
// set literal rather than a typed constant because the wire layer stays a plain string
// (Go has no exhaustiveness-checked string enum) - the same treatment the tool manifest's
// source field gets. An event outside it is dropped rather than stored, so a consumer
// switching over these never meets a value this build has not heard of.
var AgentEventKinds = map[string]struct{}{
	"turn.started":      {},
	"turn.finished":     {},
	"tool.started":      {},
	"tool.finished":     {},
	"guardrail.verdict": {},
	"approval.raised":   {},
	"approval.decided":  {},
	"agent.finished":    {},
}

// AgentEventPayload is the JSON body of a kind='agent_event' timeline row: one semantic
// event from a durable agent loop - a turn opening or closing, a tool call, a guardrail
// verdict, a human decision, the loop ending. The loop's durable steps remain the record
// of what happened; these rows are what make that record readable as turns, live and
// without re-deriving structure from step names.
//
// It carries no free text by construction. Prompt and completion text, tool arguments,
// tool results and a guardrail's reason (which quotes the value it refused) are all
// absent, so a trace stays safe to hand an admin who does not own the agent's code -
// the same invariant AIStepMeta holds for the journal.
//
// One shape for every event, with fields read per event, mirroring AIStepMeta. The
// metering axes are pointers so a turn served from the inference cache records a real
// zero rather than reading as unmetered.
type AgentEventPayload struct {
	Event     string `json:"event"`
	Step      string `json:"step"`
	Attempt   int    `json:"attempt"`
	Agent     string `json:"agent"`
	Iteration *int   `json:"iteration,omitempty"`
	// The tool the event concerns, and the model's own id for that call.
	Tool   string `json:"tool,omitempty"`
	CallID string `json:"callId,omitempty"`
	// What answered this turn, and what it spent.
	Model     string   `json:"model,omitempty"`
	TokensIn  *int     `json:"tokensIn,omitempty"`
	TokensOut *int     `json:"tokensOut,omitempty"`
	Cost      *float64 `json:"cost,omitempty"`
	LatencyMs int      `json:"latencyMs,omitempty"`
	// Why the loop ended, and - when a named stop condition ended it - which one.
	StopReason string `json:"stopReason,omitempty"`
	StoppedBy  string `json:"stoppedBy,omitempty"`
	// The guardrail that judged, and the action it returned.
	Guardrail string `json:"guardrail,omitempty"`
	Action    string `json:"action,omitempty"`
	// The human decision on a gated call, and who made it.
	Decision  string `json:"decision,omitempty"`
	DecidedBy string `json:"decidedBy,omitempty"`
}
