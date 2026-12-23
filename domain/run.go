// Package domain holds the engine's entities and the port interfaces the
// application layer depends on. It performs no IO and imports no adapter code.
package domain

import (
	"encoding/json"
	"time"

	"github.com/anbturki/durarun/protocol"
)

// RunStatus is the lifecycle state of a workflow run.
type RunStatus string

const (
	RunQueued  RunStatus = "queued"
	RunRunning RunStatus = "running"
	RunWaiting RunStatus = "waiting"
	RunPaused  RunStatus = "paused"
	// A durable suspension awaiting a human decision (approval): checkpoint kept,
	// no worker held. Non-terminal and not "active".
	RunNeedsAttention RunStatus = "needs_attention"
	RunSucceeded      RunStatus = "succeeded"
	RunFailed         RunStatus = "failed"
	RunCancelled      RunStatus = "cancelled"
)

// RunStatuses is the closed set of run lifecycle states, in lifecycle order. The
// single source for status breakdowns and any exhaustive status iteration.
var RunStatuses = []RunStatus{
	RunQueued, RunRunning, RunWaiting, RunPaused, RunNeedsAttention, RunSucceeded, RunFailed, RunCancelled,
}

// IsTerminal reports whether the run has reached an end state.
func (s RunStatus) IsTerminal() bool {
	switch s {
	case RunSucceeded, RunFailed, RunCancelled:
		return true
	default:
		return false
	}
}

// SuspendedStatuses is the closed set of durable-suspension states: non-terminal
// runs that hold no worker and keep their checkpoint until re-enqueued - paused by
// a manual control (resume) and needs_attention by a decision. They are excluded
// from claiming (no worker) and from in-flight progress writes (checkpoint kept).
var SuspendedStatuses = []RunStatus{RunPaused, RunNeedsAttention}

// InFlightStatuses are the non-terminal, non-suspended run states: a run holding or
// awaiting a worker. Only these can be paused.
var InFlightStatuses = []RunStatus{RunQueued, RunRunning, RunWaiting}

// RunStatusActiveFilter is a run-LIST filter alias, not a lifecycle status: it selects
// the in-flight set (InFlightStatuses). It is deliberately absent from RunStatuses
// so exhaustive status iteration stays over real lifecycle states, and so "running"
// filters to running alone (never folding in waiting).
const RunStatusActiveFilter RunStatus = "active"

// RunStatusAllFilter is a run-LIST filter alias meaning "no status filter": the listing
// spans every lifecycle state, identical to omitting the status param. Absent from
// RunStatuses (it is not a lifecycle state); a client may send "all" or drop the param
// interchangeably, so the engine never treats "all" as a literal status matching nothing.
const RunStatusAllFilter RunStatus = "all"

// IsSuspended reports whether the run is durably suspended (see SuspendedStatuses).
func (s RunStatus) IsSuspended() bool {
	for _, x := range SuspendedStatuses {
		if s == x {
			return true
		}
	}
	return false
}

// PauseReason is why a run is paused. A manual pause is a user/agent control and is
// lifted only by an explicit resume.
type PauseReason string

const (
	PauseManual PauseReason = "manual"
)

// PauseReasons is the closed set of pause provenances.
var PauseReasons = []PauseReason{PauseManual}

// Valid reports whether r is a known pause reason.
func (r PauseReason) Valid() bool {
	for _, x := range PauseReasons {
		if r == x {
			return true
		}
	}
	return false
}

// PausedBy is the provenance of a paused run: why it was paused, an optional
// reason-specific note, and when.
// Set only while the run is paused and cleared on resume.
type PausedBy struct {
	Reason PauseReason `json:"reason"`
	Detail string      `json:"detail,omitempty"`
	Since  time.Time   `json:"since"`
}

// ResumedStatus is the status a paused run returns to from the in-flight status it held
// under the pause. A parked run stays waiting, so it is not counted as queued while its
// sleep, event or child is still pending; anything else is dispatched again.
func ResumedStatus(held RunStatus) RunStatus {
	if held == RunWaiting {
		return RunWaiting
	}
	return RunQueued
}

// RunRef names a run and its namespace: what a producer needs to enqueue it.
type RunRef struct {
	ID          string
	NamespaceID string
}

// Run is a single execution of a workflow.
type Run struct {
	ID           string
	WorkflowName string
	// EventName is the name of the event that triggered the run (the cron trigger
	// id for a scheduled run). It feeds ctx.event.name; the handler dispatches on
	// WorkflowName, not this. Empty when none is recorded.
	EventName   string
	TriggerKind TriggerKind
	NamespaceID string
	App         string
	Status      RunStatus
	Input       json.RawMessage
	Result      json.RawMessage
	// Error is the terminal failure of a failed run (the StepError that ended it).
	// Result is for a succeeded run's output; the two are never both set.
	Error           *protocol.StepError
	ErrorCount      int
	Attempt         int
	CurrentStepName string
	// PausedBy is the provenance of a paused run - why and when.
	// Set only while Status is paused; cleared on resume. Nil otherwise.
	PausedBy *PausedBy
	// StepCount is the run's distinct step count; CurrentStepIndex is the 0-based
	// step_index of CurrentStepName (-1 when there is none). The list/get queries
	// populate them for step-progress display; other construction paths leave them 0.
	StepCount        int
	CurrentStepIndex int
	StartedAt        time.Time
	EndedAt          *time.Time
	DurationMs       *int64
	LeasedBy         string
	LeaseExpiresAt   *time.Time
	ParentRunID      string
	ParentStep       string
	ParentAttempt    int
	Depth            int
	// Runner is the routing pin: empty = anycast to any runner of the app, set =
	// route only to the runner with that id.
	Runner string
	// ExecutedBy is the id of the runner that last executed a pass of this run
	// (recorded after each resolve). Empty until first dispatch.
	ExecutedBy string
	// StartedBuildID is the build of the runner that took the run's first pass, BuildID
	// that of its latest pass. Empty until first dispatch.
	StartedBuildID string
	BuildID        string
	// AwaitingRunnerSince is when this run first found no capable live runner, and
	// is what the bounded park-then-fail wait is measured from. Nil whenever a runner
	// is available, so reading it non-nil is also how a dispatch knows to clear it.
	AwaitingRunnerSince *time.Time
	// RunAfter is the earliest the run's next pass may start: startAfter, a throttle or
	// priority at creation, then the backoff after a failed pass. Nil sets none.
	RunAfter *time.Time
	// FailedPasses counts the passes that failed since a runner last answered one; Attempt
	// counts every failed pass of the run's life.
	FailedPasses int
	// ConcurrencyKey + ConcurrencyLimit snapshot the run's admission policy at
	// creation; the claim gate counts active leases in (WorkflowName, ConcurrencyKey)
	// against ConcurrencyLimit (0 = unlimited).
	ConcurrencyKey   string
	ConcurrencyLimit int
	// SingletonKey snapshots the run's singleton scope at creation; ingest admits
	// at most one non-terminal run per (WorkflowName, SingletonKey).
	SingletonKey string
	// OnFailure marks this run as the onFailure handler invocation for SourceRunID
	// (the run that failed); the engine routes its invokes to the onFailure handler.
	OnFailure   bool
	SourceRunID string
	// ReplayOf is the run this run was replayed or retried from. Empty on original
	// runs; set only on a fork made by replay / retry-from-step / bulk replay.
	ReplayOf string
	// Fork is the declared change a fork-compare run applies (the override that rides
	// the invoke ctx) and the marker that this run is a shadow fork (side effects render
	// but do not deliver). Nil on every non-fork-compare run.
	Fork *ForkSpec
	// SourceEventID is empty for cron, child (runWorkflow) and on-failure runs.
	SourceEventID string
	// Session threads a run into one conversation (the gen_ai.conversation.id): a
	// caller-supplied id passes through verbatim, a runWorkflow child inherits its
	// parent's session, and a top-level run with neither falls back to its own id -
	// so every run belongs to exactly one session and related runs share it.
	Session string
	// TraceID and RootSpanID are the run's durable trace anchor: a stable W3C trace
	// id and a virtual root span id, generated at creation so every execution pass
	// (across restarts and engine instances) nests under one trace. LinkTraceparent
	// is the triggering event's span, correlated by link; empty on cron/child/on-failure.
	TraceID         string
	RootSpanID      string
	LinkTraceparent string
	// AITokens and AICost are the run's rolled-up metering axes, summed across its
	// AI steps: AITokens (in+out) is nil when the run made no model call; AICost is
	// nil until a step supplies a cost (the engine never prices). Populated by the
	// list/get read paths for the runs-table AI column, left nil on other paths.
	AITokens *int64
	AICost   *float64
	// Tags is the run's customer-defined key/value metadata (one value per key).
	// Populated by the list/get read paths; nil on internal/lean read paths and on a
	// run with no tags. Set at creation from the triggering event or a runWorkflow call.
	Tags map[string]string
}

// CreateRunInput is the data needed to create a run from an event or a parent's
// runWorkflow step. The Parent* fields + Depth are set only for a child run.
type CreateRunInput struct {
	ID            string
	WorkflowName  string
	EventName     string
	SourceEventID string
	TriggerKind   TriggerKind
	NamespaceID   string
	App           string
	Input         json.RawMessage
	// Session is the caller-supplied conversation id (empty falls back to the run's
	// own id at creation; a child threads its parent's session in from the call site).
	Session          string
	ParentRunID      string
	ParentStep       string
	ParentAttempt    int
	Depth            int
	Runner           string
	ConcurrencyKey   string
	ConcurrencyLimit int
	SingletonKey     string
	OnFailure        bool
	SourceRunID      string
	ReplayOf         string
	Fork             *ForkSpec
	TraceID          string
	RootSpanID       string
	LinkTraceparent  string
	// Tags is the run's customer-defined key/value metadata, already validated and
	// merged (a child's own tags over its parent's) by the caller. Empty for a run
	// with no tags.
	Tags map[string]string
	// ExpiresAt is the latest the run may start (ttlSeconds); nil for no deadline.
	ExpiresAt *time.Time
	// RunAfter is the earliest the run may start; nil starts it now.
	RunAfter *time.Time
}

// Shadowed reports whether a run's engine-mediated side effects (emit, webhook, child
// spawn) should render as steps but not deliver. True for a fork-compare fork, which
// re-executes a workflow to observe it and so must not fire its real notifications.
func (r Run) Shadowed() bool { return r.Fork != nil }

// ClaimResult reports the outcome of a lease acquisition. Requeue is true when the
// claim was refused but the run is still this engine's to take - a full concurrency
// scope, or a slot/lease race it lost - so the caller must re-enqueue it. It is false
// only when the run is terminal, suspended, or held by a peer's live lease: cases
// where some other party owns the run and re-enqueuing would spin.
type ClaimResult struct {
	Claimed        bool
	Requeue        bool
	LeaseExpiresAt time.Time
}

// RunSortKey is a column the run listing can be ordered by.
type RunSortKey string

const (
	// RunSortStarted is the default: newest-first by creation time. The empty key
	// means the same, so an unset Sort needs no special-casing at the call sites.
	RunSortStarted  RunSortKey = "started"
	RunSortWorkflow RunSortKey = "workflow"
	RunSortStatus   RunSortKey = "status"
	RunSortApp      RunSortKey = "app"
	RunSortDuration RunSortKey = "duration"
)

// RunSortKeys is the closed set, for validation and for showing the choices to callers.
var RunSortKeys = []RunSortKey{
	RunSortStarted, RunSortWorkflow, RunSortStatus, RunSortApp, RunSortDuration,
}

// IsDefault reports whether the key selects the started_at ordering, which every
// other sort falls back to as its tiebreak.
func (k RunSortKey) IsDefault() bool { return k == "" || k == RunSortStarted }

// ParseRunSortKey maps a caller-supplied key to a known column, falling back to the
// default ordering for anything unrecognised (a bad sort orders the list, it does
// not error it).
func ParseRunSortKey(s string) RunSortKey {
	for _, k := range RunSortKeys {
		if RunSortKey(s) == k {
			return k
		}
	}
	return RunSortStarted
}

// ListRunsOptions filters the read-side run listing. NamespaceID is mandatory (the
// tenant scope); App is an optional sub-filter within the namespace.
type ListRunsOptions struct {
	NamespaceID  string
	App          string
	WorkflowName string
	Status       RunStatus
	TriggerKind  TriggerKind
	EventID      string
	// ExcludeReservedApps leaves out the runs of the reserved apps (ReservedApps).
	ExcludeReservedApps bool
	// Session scopes the listing to one conversation (Run.Session): the runs a
	// sessions view drills into.
	Session string
	// ReplayOf scopes the listing to runs forked from this source run id (the
	// reverse of Run.ReplayOf): the "replayed into" set.
	ReplayOf string
	// ParentRunID scopes the listing to the runs this run spawned (the reverse of
	// Run.ParentRunID): its direct children, one nesting level only.
	ParentRunID string
	// BuildID scopes the listing to runs whose latest pass ran on that build.
	BuildID string
	Search  string
	// SearchPayload widens Search to also match the run's input/result/error JSON
	// content (a substring scan), not just id/workflow/app. Ignored when Search is empty.
	SearchPayload bool
	// Tags filters to runs carrying every one of these key/value pairs (AND across
	// keys), each matched by an EXISTS on run_tag and served by the run_tag_lookup
	// index. Empty applies no tag filter.
	Tags  map[string]string
	Since time.Time
	Sort  RunSortKey
	Desc  bool
	Limit int
	// Keyset cursor: when CursorID != "", the listing returns rows strictly after the
	// last row of the previous page in the active sort order. That row is identified by
	// the full order key - (sort column, started_at, id) - so CursorValue carries the
	// sort column's value as text (decimal for duration), CursorStarted its started_at,
	// and CursorID its id. On the default started_at sort the sort column *is*
	// started_at, so CursorValue is unused.
	CursorValue   string
	CursorStarted time.Time
	CursorID      string
	// Snapshot freezes a paginated walk to the runs that existed when it began, by
	// excluding anything created after that instant. Without it, only a started_at sort
	// is safe under concurrent ingest: for any other sort a run created mid-walk can land
	// *before* the cursor (a new queued run sorts into the middle of a status ordering),
	// shifting later rows across the boundary so they are served twice or skipped
	// entirely. started_at is the run's creation time and never changes, which is what
	// makes it usable as the boundary. Zero means no bound (the first page).
	Snapshot time.Time
}

// BulkReplayFilter selects the finished runs to redrive: the same axes as the run
// listing (namespace-scoped), narrowed by status and an optional started-at range.
type BulkReplayFilter struct {
	NamespaceID  string
	App          string
	WorkflowName string
	Status       RunStatus
	TriggerKind  TriggerKind
	Since        time.Time
	// FromStep reruns each matched run from that step, the steps before it carried, as
	// ReplayRequest.FromStep does; a run without it is counted Failed.
	FromStep string
	// DedupeID makes a resend within DefaultDedupeWindow replay nothing.
	DedupeID string
}

// BulkReplayResult reports the outcome of a bulk replay. Matched is the filtered
// set considered, Replayed the runs forked, Skipped the matches that were not
// terminal (so not replayable), Failed the forks that errored. Capped is true
// when the match set hit the per-call ceiling and only the newest were replayed.
type BulkReplayResult struct {
	Matched  int
	Replayed int
	Skipped  int
	Failed   int
	Capped   bool
	// Deduped: the call's DedupeID was already used, so nothing was replayed.
	Deduped bool
}

// ReplayRequest forks a finished run: from FromStep with the steps before it carried, or
// whole with Input replacing its input when Input is non-nil. DedupeID makes a resend
// within DefaultDedupeWindow fork nothing.
type ReplayRequest struct {
	NamespaceID string
	RunID       string
	Input       json.RawMessage
	FromStep    string
	DedupeID    string
}

// ReplayOutcome is the forked run, or Deduped with no run when the DedupeID was used.
type ReplayOutcome struct {
	RunID   string
	Deduped bool
}

// BulkCancelFilter selects the runs a bulk-cancel targets: the same axes as
// BulkReplayFilter plus Tags (an AND match on customer tags). At least one axis
// must be set - the handler refuses an unscoped call so a broad cancel can never
// sweep a whole namespace.
type BulkCancelFilter struct {
	NamespaceID  string
	App          string
	WorkflowName string
	Status       RunStatus
	TriggerKind  TriggerKind
	Tags         map[string]string
	Since        time.Time
	// Reason is recorded on the bulk_cancel audit entry; it selects nothing.
	Reason string
}

// MaxReasonLength is the longest cancel reason, in characters.
const MaxReasonLength = 1000

// BulkCancelResult reports the outcome. Matched is how many runs the filter hit;
// Cancelled the non-terminal ones this call transitioned; Skipped the ones already
// terminal (or raced to terminal); Failed a per-run cancel error; Capped whether the
// match set was truncated to the per-call limit.
type BulkCancelResult struct {
	Matched   int
	Cancelled int
	Skipped   int
	Failed    int
	Capped    bool
}

// RunSeriesPoint is one (time bucket, status) slot of the run time-series:
// BucketUnix is the bucket start in epoch seconds, Count the runs in that bucket
// with that status. SumMs/MaxMs aggregate duration over the slot (0 for
// non-terminal statuses, which have no recorded duration), letting the caller
// derive a per-bucket latency without a second query.
//
// P50Ms/P95Ms are the bucket-wide latency percentiles (over every terminal run in
// the bucket, not just this slot's status). Percentiles cannot be folded from
// per-status aggregates, so the store computes them per bucket and stamps the same
// pair onto every slot of the bucket; the fold reads them once. Nil when the bucket
// has no terminal run.
type RunSeriesPoint struct {
	BucketUnix int64
	Status     RunStatus
	Count      int
	SumMs      int64
	MaxMs      int64
	P50Ms      *int64
	P95Ms      *int64
}

// SessionSummary aggregates one conversation's runs for the sessions view: the
// session id, its run count and per-status breakdown (the status dots), the AI
// token/cost rollup summed across those runs (AITokens nil when none reported,
// AICost nil until a run supplied a cost - the engine never prices), and the
// first/last run start (the session's active span).
type SessionSummary struct {
	Session        string
	RunCount       int
	StatusCounts   map[RunStatus]int
	AITokens       *int64
	AICost         *float64
	FirstStartedAt time.Time
	LastStartedAt  time.Time
}
