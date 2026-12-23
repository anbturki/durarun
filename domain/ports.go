package domain

import (
	"context"
	"encoding/json"
	"time"

	"github.com/anbturki/durarun/protocol"
)

// EventMatchFunc reports whether an incoming event satisfies a waiter's stored CEL
// predicate. WakeEventWaiters calls it once per candidate waiter that carries a
// non-empty predicate; the CEL engine itself is an app-layer port, so the store
// stays free of CEL knowledge and receives the decision through this callback.
type EventMatchFunc func(ifExpr string) (bool, error)

// StateStore is the persistence port (Repository pattern).
type StateStore interface {
	CreateRun(ctx context.Context, in CreateRunInput) (Run, error)
	// CreateRunWithSteps creates a run and seeds its already-completed steps in
	// one transaction, so a forked run (retry-from-step) is never enqueued
	// half-seeded. The seeded steps populate the new run's memo, letting durable
	// replay skip them and resume at the first step that has none.
	CreateRunWithSteps(ctx context.Context, in CreateRunInput, seeded []SeededStep) (Run, error)
	UpdateRunStatus(ctx context.Context, runID string, status RunStatus) error
	// SetRunExecutedBy records the id of the runner that last executed a pass of
	// the run, so a run read shows which runner ran it.
	SetRunExecutedBy(ctx context.Context, runID, runnerID string) error
	// SetRunBuild records the build of the runner taking the run's pass: the run's latest
	// build, and its started build when it has none; each step attempt the pass records
	// takes it too.
	SetRunBuild(ctx context.Context, runID, buildID string) error
	// MarkAwaitingRunner stamps when a run first found no capable live runner and
	// returns that instant, which is `now` on the first call and the stored value on
	// every later one. Persisting it is what bounds the park-then-fail wait across an
	// engine restart. ClearAwaitingRunner drops the stamp once the run dispatches
	// again, so a later runner outage starts a fresh wait rather than inheriting an
	// expired one.
	MarkAwaitingRunner(ctx context.Context, runID string, now time.Time) (time.Time, error)
	ClearAwaitingRunner(ctx context.Context, runID string) error
	// CompleteRun marks a run succeeded. applied is false when a concurrent terminal
	// transition (e.g. a cancel) won; callers gate every post-commit side effect
	// (webhooks, events, handler spawns, metrics) on it so a durably cancelled run
	// never emits success effects.
	CompleteRun(ctx context.Context, runID string, result []byte) (applied bool, err error)
	// FailRunCascade fails a run and cancels its still-in-flight steps atomically,
	// so a terminal failure (a step exhausting retries, a parallel branch dying, an
	// unreachable runner) never leaves sibling waiters parked on a dead run.
	// applied is false when a concurrent terminal transition won (see CompleteRun).
	FailRunCascade(ctx context.Context, runID string, e protocol.StepError) (applied bool, err error)
	CancelRun(ctx context.Context, runID string) error
	// PauseRun suspends a run at its checkpoint and records its pause provenance
	// (by); ResumeRun re-enqueues it and clears the provenance.
	PauseRun(ctx context.Context, runID string, by PausedBy) error
	ResumeRun(ctx context.Context, runID string) error

	// ParkRunForApproval atomically records the approval, its waiting step, and the
	// run's transition to needs_attention (one transaction). Idempotent under replay
	// via the deterministic approval id.
	ParkRunForApproval(ctx context.Context, in ParkApprovalInput) error
	// DecideApproval atomically applies a decision to an open approval: it stamps the
	// decision, completes the parked step with the decision payload, and resumes the
	// run from needs_attention (one transaction). ErrApprovalNotFound / ErrApprovalNotOpen
	// guard a missing or already-decided approval.
	DecideApproval(ctx context.Context, in DecideApprovalInput) (Approval, error)
	GetApproval(ctx context.Context, id string) (Approval, error)
	ListApprovals(ctx context.Context, opts ListApprovalsOptions) ([]Approval, error)
	// EscalateExpiredApprovals flips open approvals past their deadline whose action is
	// escalate to escalated, and returns those it just escalated. It never resumes the run.
	EscalateExpiredApprovals(ctx context.Context, now time.Time) ([]Approval, error)
	// ListExpiredApprovals reads the open approvals past their deadline whose action
	// decides instead. It only reads; each resolution re-asserts the open status on its
	// own write, so two engines sweeping together cannot both decide one row.
	ListExpiredApprovals(ctx context.Context, now time.Time) ([]Approval, error)
	// CloseApprovalForTimeout resolves an approval whose action is fail: it closes the
	// approval, fails its parked step, and fails the run, all in one transaction, so a
	// crash can never leave a closed approval on a run still parked for it. applied is
	// false when a concurrent terminal transition won (see CompleteRun).
	CloseApprovalForTimeout(ctx context.Context, in CloseApprovalInput) (applied bool, err error)
	// RecordFailedPass counts a pass no runner answered and holds the next one until retryAt.
	RecordFailedPass(ctx context.Context, runID string, retryAt time.Time) error
	// ClearFailedPasses starts the count of failed passes again, once a runner answered.
	ClearFailedPasses(ctx context.Context, runID string) error

	StartStep(ctx context.Context, in StartStepInput) error
	CompleteStep(ctx context.Context, in CompleteStepInput) error
	FailStep(ctx context.Context, in FailStepInput) error
	// SkipStep records a deliberately bypassed step as terminal "skipped" in one
	// shot (no running phase), so a conditionally-omitted stage is visible.
	SkipStep(ctx context.Context, in SkipStepInput) error
	// CompleteWaitingStep matures a waiting step (sleep wake or waitForEvent
	// timeout) to succeeded with a null result. Guarded on status='waiting' so it
	// is a no-op if an event already completed the step with a payload - the
	// concurrent WakeEventWaiters wins, this never overwrites it.
	CompleteWaitingStep(ctx context.Context, runID, name string, attempt int) error
	// WakeEventWaiters completes every waiting step in namespaceID parked on eventName
	// whose stored CEL predicate accepts the event, with data as its output, and returns
	// the distinct run ids it woke (broadcast). A waiter with an empty predicate wakes
	// unconditionally; one with a predicate wakes only when match reports true. Scoped to
	// one namespace so an event never resumes or injects data into another namespace's
	// parked runs.
	WakeEventWaiters(ctx context.Context, namespaceID, eventName string, data []byte, match EventMatchFunc) ([]string, error)

	ClaimRun(ctx context.Context, runID, engineID string, leaseMs int64) (ClaimResult, error)
	// RenewRun extends the holder's lease; false means the lease was lost and the
	// caller must stop processing the run.
	RenewRun(ctx context.Context, runID, engineID string, leaseMs int64) (bool, error)
	ReleaseRun(ctx context.Context, runID, engineID string) error
	ListIncompleteRuns(ctx context.Context) ([]Run, error)
	// ListStuckRuns returns non-terminal runs orphaned by a crash: a run whose
	// lease expired before leaseExpiredBefore (the holder died without renewing or
	// releasing), or a running run left with no lease. Suspended runs (paused,
	// needs_attention) are excluded - they wait for an external decision, not a worker.
	ListStuckRuns(ctx context.Context, leaseExpiredBefore time.Time, limit int) ([]RunRef, error)

	// UpsertApp records an (namespace, app) pair on first sight; apps are created
	// implicitly when a runner registers or a workflow is defined under them.
	UpsertApp(ctx context.Context, app App) error
	// ListApps returns the apps belonging to one namespace.
	ListApps(ctx context.Context, namespaceID string) ([]App, error)

	// NamespaceSuspended reads as not-suspended when the namespace row is missing (fail-open)
	// so a missing row never blocks ingestion.
	NamespaceSuspended(ctx context.Context, namespaceID string) (bool, error)
	ListNamespaces(ctx context.Context) ([]Namespace, error)
	// SetNamespaceSuspended: non-nil time suspends, nil resumes. Compare-and-set: changed
	// is false when the namespace was already in that state.
	SetNamespaceSuspended(ctx context.Context, namespaceID string, at *time.Time) (ns Namespace, changed bool, err error)
	// SetNamespaceConcurrencyLimit sets the namespace's live concurrency ceiling (0 = unlimited).
	SetNamespaceConcurrencyLimit(ctx context.Context, namespaceID string, limit int) error
	// EnsureNamespace creates the namespace when missing and applies spec's limits when
	// spec.LimitsVersion is newer than the stored one; MaxConcurrentRuns becomes the
	// concurrency limit. An equal or older version changes nothing. A suspension is kept.
	EnsureNamespace(ctx context.Context, spec NamespaceSpec) (Namespace, error)
	// SuspendNamespaceFor suspends with a reason; compare-and-set like SetNamespaceSuspended,
	// which resumes and clears the reason.
	SuspendNamespaceFor(ctx context.Context, namespaceID string, reason SuspendReason, at time.Time) (ns Namespace, changed bool, err error)
	// QueuedRunsFull reports whether the namespace holds at least its maxQueuedRuns runs in
	// status queued with no live lease at now; 0, or no namespace row, is never full.
	QueuedRunsFull(ctx context.Context, namespaceID string, now time.Time) (bool, error)

	RegisterWorkflow(ctx context.Context, def WorkflowDefinition) error
	// ListWorkflows returns every workflow definition in one namespace, across its apps.
	ListWorkflows(ctx context.Context, namespaceID string) ([]WorkflowDefinition, error)
	GetWorkflow(ctx context.Context, namespaceID, app, name string) (WorkflowDefinition, error)
	// LookupWorkflow resolves a workflow by name within a namespace when the caller has
	// no app to scope by - a runWorkflow opcode names a bare child. A match in
	// preferApp wins, so a same-app invoke is unambiguous and the bare name still
	// reaches a workflow in another app (cross-app invoke) when only that app has it.
	// A reserved app's workflow is found only when it is preferApp.
	LookupWorkflow(ctx context.Context, namespaceID, preferApp, name string) (WorkflowDefinition, error)

	// MatchEventTriggers returns every workflow in namespaceID with an event trigger
	// matching eventName (exact or trailing-"*" prefix), across the namespace's apps.
	// The match covers the name only; the caller evaluates each match's CEL If
	// filter as a separate gate. Scoped to one namespace - events never cross namespaces.
	MatchEventTriggers(ctx context.Context, namespaceID, eventName string) ([]EventTriggerMatch, error)
	// HasEventSubscribers reports whether any workflow in namespaceID has an event trigger
	// matching eventName (exact or trailing-"*" prefix). It is the cheap gate the terminal
	// seam checks before emitting the run-finished system event, so a namespace with no
	// subscriber pays nothing (no event row, no fan-out) - the feature is free unused.
	HasEventSubscribers(ctx context.Context, namespaceID, eventName string) (bool, error)
	// DueCronTriggers returns cron triggers whose next_fire_at has passed.
	DueCronTriggers(ctx context.Context, asOf time.Time) ([]DueCronTrigger, error)
	// ClaimCronTick advances a cron trigger's next_fire_at from firedAt to next and
	// stamps last_fired_at with stamp (the scheduled tick the caller fires, or the
	// previous stamp when it skips one), returning true to exactly one caller. The
	// firedAt guard makes overlapping sweeps and multiple engine instances fire a
	// tick once (like ClaimDebounce).
	ClaimCronTick(ctx context.Context, triggerID string, firedAt, next, stamp time.Time) (bool, error)

	GetRun(ctx context.Context, runID string) (Run, error)
	// GetRunLean returns the run without the step/AI rollups, for internal callers
	// that read only stored fields; it skips GetRun's correlated subqueries.
	GetRunLean(ctx context.Context, runID string) (Run, error)
	ListRuns(ctx context.Context, opts ListRunsOptions) ([]Run, error)
	RunStatusCounts(ctx context.Context, opts ListRunsOptions) (map[RunStatus]int, error)
	RunTimeSeries(ctx context.Context, opts ListRunsOptions, bucketSecs int) ([]RunSeriesPoint, error)
	// ListSessions groups runs by their session id into per-conversation summaries
	// (run count, status breakdown, AI token/cost rollup, active span), most-recent
	// first, capped at limit. Shares the run listing's namespace/app/since filter.
	ListSessions(ctx context.Context, opts ListRunsOptions, limit int) ([]SessionSummary, error)
	ListSteps(ctx context.Context, runID string) ([]Step, error)

	// AppendRunLogs persists a pass's captured logs onto the run timeline. A line's
	// dedupe attempt is its step's attempt when its scope names a step in
	// attemptByScope, else runAttempt (for top-level "@root" logs); the dedupe id is
	// derived from (runID, that attempt, scope, index). So a top-level log re-emitted
	// on every replay pass lands once, while a retried step's logs stay distinct per
	// attempt. Message and fields are redacted before storage. Best-effort: a failure
	// here must not wedge the run, so the caller logs and continues.
	AppendRunLogs(ctx context.Context, runID string, runAttempt int, attemptByScope map[string]int, logs []protocol.LogLine) error
	// ListRunLogs reads a run's log history in ascending seq order.
	ListRunLogs(ctx context.Context, opts ListRunLogsOptions) ([]RunLogRecord, error)
	// ListRunLogsNewestFirst reads a run's log history in descending seq order.
	ListRunLogsNewestFirst(ctx context.Context, opts ListRunLogsBeforeOptions) ([]RunLogRecord, error)
	// ListRunTransitionsNewestFirst reads a run's run_status and step_status rows in
	// descending seq order: the timeline a person reads as a list, not a stream.
	ListRunTransitionsNewestFirst(ctx context.Context, opts ListRunTransitionsBeforeOptions) ([]TimelineFrame, error)
	// ListRunTimeline reads a run's full timeline (log + status rows) in ascending
	// seq order, the tail the per-run live stream polls.
	ListRunTimeline(ctx context.Context, opts ListRunTimelineOptions) ([]TimelineFrame, error)
	// ListNamespaceTimeline reads a namespace's timeline rows of the requested kinds at or after
	// a ts, the tail the namespace-wide live stream polls. Empty Kinds defaults to run_status
	// (the runs-list firehose); the transition stream requests {run_status, step_status}.
	ListNamespaceTimeline(ctx context.Context, opts ListNamespaceTimelineOptions) ([]NamespaceTimelineFrame, error)

	// PersistEvent appends an ingested event to the durable event log.
	PersistEvent(ctx context.Context, e EventRecord) error
	// CompleteWaitFromRetained resolves a just-parked waitForEvent against the event
	// log: it scans the most-recent events in pw.NamespaceID named pw.EventName
	// received at or after since, and completes the waiting step with the first whose
	// payload match accepts, guarded on status='waiting' so a concurrent live wake
	// never double-completes it. woke reports whether it completed the step. This
	// closes the dispatch-then-park race where an event arrives before its waiter parks.
	CompleteWaitFromRetained(ctx context.Context, pw ParkedWait, since time.Time, match RetainedEventMatchFunc) (woke bool, err error)
	ListEvents(ctx context.Context, opts ListEventsOptions) ([]EventRecord, error)
	GetEvent(ctx context.Context, id string) (EventRecord, error)

	// RecordControlAction appends one run-control action to the audit log.
	RecordControlAction(ctx context.Context, a ControlAction) error
	// ListControlActions reads the audit log newest-first within one namespace.
	ListControlActions(ctx context.Context, opts ListControlActionsOptions) ([]ControlAction, error)

	// CreateWebhookSource records an inbound source. The token is globally unique.
	CreateWebhookSource(ctx context.Context, r WebhookSource) error
	// ListWebhookSources returns one namespace's sources, newest-first.
	ListWebhookSources(ctx context.Context, namespaceID string) ([]WebhookSource, error)
	// GetWebhookSourceByToken resolves a source by its globally-unique token,
	// returning the owning namespace; ErrWebhookSourceNotFound when absent or disabled.
	GetWebhookSourceByToken(ctx context.Context, token string) (WebhookSource, error)
	// CreateWebhookEndpoint records an outbound subscription.
	CreateWebhookEndpoint(ctx context.Context, e WebhookEndpoint) error
	// ListWebhookEndpoints returns one namespace's endpoints, newest-first.
	ListWebhookEndpoints(ctx context.Context, namespaceID string) ([]WebhookEndpoint, error)
	// ListEndpointsForEvent returns the enabled endpoints in namespaceID subscribed to kind
	// for a run in app (an endpoint with no app subscribes to every app's runs).
	ListEndpointsForEvent(ctx context.Context, namespaceID, app string, eventType WebhookEventType) ([]WebhookEndpoint, error)
	// GetWebhookEndpoint resolves one endpoint by id so the sweeper can open its
	// secret to sign a delivery; ErrWebhookEndpointNotFound when absent.
	GetWebhookEndpoint(ctx context.Context, id string) (WebhookEndpoint, error)

	// EnqueueWebhookDelivery inserts a delivery, returning false (no error) when a row
	// with the same deterministic id already exists, so a replayed lifecycle/opcode
	// enqueue is idempotent rather than a duplicate.
	EnqueueWebhookDelivery(ctx context.Context, d WebhookDelivery) (created bool, err error)
	// ClaimDueWebhookDeliveries leases due deliveries (pending or failed past their
	// next_attempt_at, or delivering past an expired lease), moving them to delivering.
	// Each is answered to exactly one caller, so overlapping sweeps and engine instances
	// deliver each attempt once.
	ClaimDueWebhookDeliveries(ctx context.Context, in ClaimWebhookDeliveriesInput) ([]WebhookDelivery, error)
	// RecordWebhookEndpointOutcome clears an endpoint's failing_since on a success and sets
	// it, when unset, on a failure, answering it.
	RecordWebhookEndpointOutcome(ctx context.Context, id string, succeeded bool, at time.Time) (failingSince *time.Time, err error)
	// ThrottleWebhookEndpoint moves an endpoint's throttle by policy after one answer, read
	// and written at once so concurrent answers each count.
	ThrottleWebhookEndpoint(ctx context.Context, id string, policy WebhookThrottlePolicy, answer WebhookThrottleAnswer) (WebhookThrottle, error)
	// DisableWebhookEndpoint turns an endpoint off with reason.
	DisableWebhookEndpoint(ctx context.Context, id string, reason WebhookDisabledReason, at time.Time) error
	// SettleWebhookDelivery records an attempt's terminal-or-retry outcome on the
	// delivery: status, the new attempt count, and the next_attempt_at backoff (nil for
	// a terminal status). It clears the lease. Only owner, while it still holds the lease
	// it claimed, settles: a worker whose lease lapsed and was claimed again gets
	// ErrWebhookDeliveryLeaseLost and writes nothing.
	SettleWebhookDelivery(ctx context.Context, id, owner string, status DeliveryStatus, attempts int, nextAttemptAt *time.Time) error
	// RecordWebhookAttempt appends one attempt to the append-only delivery log.
	RecordWebhookAttempt(ctx context.Context, a WebhookDeliveryAttempt) error
	// ListWebhookDeliveries reads the delivery log newest-first within one namespace.
	ListWebhookDeliveries(ctx context.Context, opts ListWebhookDeliveriesOptions) ([]WebhookDelivery, error)
	// GetWebhookDelivery returns one delivery and its attempts (oldest-first);
	// ErrWebhookDeliveryNotFound when absent.
	GetWebhookDelivery(ctx context.Context, id string) (WebhookDelivery, []WebhookDeliveryAttempt, error)

	ActiveSingletonRuns(ctx context.Context, namespaceID, workflow, key string) ([]string, error)

	// UpsertDebounce slides the (Workflow, Key) coalescing buffer's deadline and
	// replaces its payload with the latest event.
	UpsertDebounce(ctx context.Context, p DebouncePending) error
	// DueDebounces returns the coalescing buffers whose deadline has passed.
	DueDebounces(ctx context.Context, asOf time.Time) ([]DebouncePending, error)
	// DebounceBacklogs summarises a namespace's pending debounce buffers per workflow,
	// for flow-control visibility (read-only; the sweeper uses DueDebounces).
	DebounceBacklogs(ctx context.Context, namespaceID string) ([]DebounceBacklog, error)
	// ClaimDebounce atomically removes a due buffer, returning true to exactly one
	// caller; a buffer pushed forward since (fire_at > asOf) is not claimed.
	ClaimDebounce(ctx context.Context, namespaceID, workflow, key string, asOf time.Time) (bool, error)

	// AppendBatch buffers one event in the (Workflow, Key) batch scope.
	AppendBatch(ctx context.Context, item BatchItem) error
	// BatchGroups summarises every non-empty batch scope (count + oldest event).
	BatchGroups(ctx context.Context) ([]BatchGroup, error)
	// BatchBacklogs summarises a namespace's pending batch buffers per workflow, for
	// flow-control visibility (read-only; the sweeper uses BatchGroups).
	BatchBacklogs(ctx context.Context, namespaceID string) ([]BatchBacklog, error)
	// NamespaceConcurrency reports a namespace's concurrency ceiling and current draw,
	// for flow-control visibility (read-only; the claim gate enforces the cap).
	NamespaceConcurrency(ctx context.Context, namespaceID string) (NamespaceConcurrency, error)
	// ClaimBatch atomically removes and returns every buffered event in a namespace's
	// scope; it returns to exactly one caller (others get an empty slice). Scoped
	// by namespace so flushing one namespace's batch never drains another namespace's buffer.
	ClaimBatch(ctx context.Context, namespaceID, workflow, key string) ([]json.RawMessage, error)

	// ClaimDedupe records (scope, key) with the given expiry, returning true to
	// the first caller within the window and false while a live entry exists. An
	// expired entry is reclaimed atomically, so exactly one concurrent caller
	// wins. now is compared against the stored expiry to decide reclamation.
	ClaimDedupe(ctx context.Context, scope, key string, expiresAt, now time.Time) (bool, error)
	// ReleaseDedupe gives a claim back, for a caller that took one and then could not
	// finish the work it protects. Without it the claim outlives the attempt, and the
	// retry is told the request was already handled when nothing was.
	ReleaseDedupe(ctx context.Context, scope, key string) error
	// DeleteExpiredDedupe purges entries whose window has closed; correctness does
	// not depend on it (an expired entry is reclaimable), it only bounds growth.
	DeleteExpiredDedupe(ctx context.Context, asOf time.Time) (int64, error)
	// DeleteRunsEndedBefore removes terminal runs whose ended_at precedes cutoff
	// (their steps cascade), returning the number deleted. Drives the retention
	// sweep; only runs when a max age is configured.
	DeleteRunsEndedBefore(ctx context.Context, cutoff time.Time) (int64, error)
	// DeleteEventsReceivedBefore removes event-log rows received before cutoff,
	// returning the number deleted. The event log has no run FK, so it is swept
	// independently of runs.
	DeleteEventsReceivedBefore(ctx context.Context, cutoff time.Time) (int64, error)
	// DeleteDeliveriesCreatedBefore removes terminal webhook deliveries created
	// before cutoff (their attempts cascade), returning the number deleted.
	// Deliveries carry no run FK, so they are swept independently of runs; live
	// (non-terminal) deliveries are left for the delivery sweeper.
	DeleteDeliveriesCreatedBefore(ctx context.Context, cutoff time.Time) (int64, error)
	// DeleteSourceDeliveriesCreatedBefore removes inbound webhook-source deliveries
	// received before cutoff (their attempts cascade), returning the number deleted.
	// It bounds how long stored inbound payloads live at rest.
	DeleteSourceDeliveriesCreatedBefore(ctx context.Context, cutoff time.Time) (int64, error)
	// PurgeNamespaceData deletes one namespace's run/event/delivery customer data,
	// cascade-correct. Steps, timeline, and run tags cascade from workflow_run;
	// delivery attempts cascade from webhook_delivery; approvals carry no run FK and are
	// deleted explicitly. control_action (control audit) is retained -
	// use EraseNamespaceData for a full erasure. A zero endedBefore purges every
	// run/event/delivery in the namespace; a non-zero value is a retention cutoff
	// (terminal runs ended before it, events received before it, deliveries created
	// before it), mirroring the global sweep. When tags is non-empty the purge narrows to
	// runs matching ALL tags (and their cascaded children), leaving events and deliveries
	// intact (they are input-scoped, not run-tagged). Runs in one transaction; idempotent.
	PurgeNamespaceData(ctx context.Context, namespaceID string, endedBefore time.Time, tags map[string]string) (NamespacePurgeCounts, error)
	// EraseNamespaceData removes ALL of one namespace's rows for a GDPR erasure:
	// everything PurgeNamespaceData removes plus control_action and the namespace's
	// workflow/webhook/runner config and buffered events. The
	// namespace row is left to the provisioning seam. Runs in
	// one transaction; idempotent.
	EraseNamespaceData(ctx context.Context, namespaceID string) (NamespaceEraseCounts, error)
}

// RunnerRegistry resolves which runner URL hosts a given app's workflows. An app
// may have many runners, and they need not all serve the same workflows, so both
// routes below are capability-scoped: only a runner that registered the workflow
// is a candidate. Dispatching to a live-but-incapable runner would fail the run
// terminally on "unknown workflow", so it is never done.
type RunnerRegistry interface {
	Register(ctx context.Context, reg RunnerRegistration) error
	// ResolveRunner returns a live runner in (namespace, app) that registered
	// workflow. runner == "" anycasts among the capable runners; otherwise it routes
	// to that exact runner id, and only if that runner is itself capable and live.
	// Returns ErrRunnerNotFound when no such runner exists.
	ResolveRunner(ctx context.Context, namespaceID, app, workflow, runner string) (ResolvedRunner, error)
	// HasCapableRunner reports whether at least one live runner in (namespace, app)
	// registered workflow. It is the existence form of ResolveRunner's predicate, and
	// gates the cron sweeper so an orphaned schedule fires no runs.
	HasCapableRunner(ctx context.Context, namespaceID, app, workflow string) (bool, error)
	// HasLiveRunner reports whether at least one live, undrained runner in (namespace,
	// app) exists, whatever it registered: with HasCapableRunner false it tells a
	// workflow no runner registered from an app with no runner at all.
	HasLiveRunner(ctx context.Context, namespaceID, app string) (bool, error)
}

// RunnerConnScheme prefixes the pseudo-URL of a runner reachable only over a
// persistent connection (e.g. WebSocket). A runner with no inbound address is
// registered as "conn://<connID>"; the composite RunnerClient routes that scheme
// to the connection gateway instead of dialing an HTTP URL. Keeping it here lets
// the registry stay transport-agnostic and avoids a runnerclient<->connectgw cycle.
const RunnerConnScheme = "conn://"

// RunnerClient is the outbound port that drives one replay pass against a runner,
// addressed by the URL the registry resolved. Implementations dial HTTP or route
// over a persistent connection depending on the URL scheme.
type RunnerClient interface {
	Invoke(ctx context.Context, namespaceID, runnerURL string, req protocol.InvokeRequest) (protocol.InvokeResult, error)
}

// RunnerTransport is how the engine reaches a runner: one
// adapter per RunnerTransportKinds entry, each held to porttest.RunRunnerTransportContract.
type RunnerTransport interface {
	Adapter[RunnerTransportCapability]
	Kind() RunnerTransportKind
	Invoke(ctx context.Context, namespaceID string, target ResolvedRunner, req protocol.InvokeRequest) (protocol.InvokeResult, error)
}

// Queue schedules runs for (possibly delayed) execution. Enqueue names the run's
// namespace, the turn the fair dequeue rotates over.
// Every adapter hands due runs out round robin across namespaces, so one namespace's
// backlog cannot starve another's: required, not a capability.
type Queue interface {
	Enqueue(namespaceID, runID string, runAfter time.Time)
	// Ready delivers the runs that are due, each with the namespace it was enqueued in.
	// Closed on Stop.
	Ready() <-chan ReadyRun
	Stop()
}

// QueueResyncer is a queue that can lose entries while the engine runs (a backend outside
// the process going down, restarting empty or failing over); the engine hands it the
// store's re-enqueue of every incomplete run to call once the backend answers again.
type QueueResyncer interface {
	SetResync(resync func(ctx context.Context) error)
}

// ReadyRun is a due run and its namespace.
type ReadyRun struct {
	NamespaceID string
	RunID       string
}

type Clock interface {
	Now() time.Time
}

// Limiter bounds event rate per key using GCRA. It backs both throttle (delay
// the overflow) and rateLimit (drop the overflow).
type Limiter interface {
	// Reserve charges cost units against the (key, limit, per) rate and returns how
	// long to wait before the reserved slot is live (0 = now). It always reserves,
	// spreading overflow into the future; backs throttle. cost=1 is one event (the
	// run-start throttle); cost>1 debits a weighted amount (a token debit); cost=0
	// peeks the current spread without charging (the token-throttle start gate).
	Reserve(ctx context.Context, key string, limit, cost int, per time.Duration) (time.Duration, error)
	// Allow registers one event only if a slot is free now and reports whether it
	// was admitted; a refused event consumes no slot. Backs rateLimit.
	Allow(ctx context.Context, key string, limit int, per time.Duration) (bool, error)
}

// InvokeKeys are the raw HMAC keys that sign one outbound invoke. Current always signs.
// Previous is non-empty only during a rotation window, where a second signature under it
// lets a runner still holding the old key verify until the window closes.
type InvokeKeys struct {
	Current  []byte
	Previous []byte
	// Versioned selects the "v1." signed preimage; false keeps the legacy unversioned one.
	Versioned bool
}

// InvokeKeyResolver returns the signing keys for a runner invoke in a given namespace.
type InvokeKeyResolver interface {
	InvokeKeys(ctx context.Context, namespaceID, runnerID string) (InvokeKeys, error)
}

// Signer attaches a request-integrity signature to an outbound runner invoke, using the
// keys resolved for that invoke's namespace.
type Signer interface {
	// Sign returns the signature header name and value for body under keys, or empty
	// strings when no key is set (dev mode / unsigned).
	Sign(keys InvokeKeys, body []byte) (name, value string)
}

type IDGen interface {
	NewID() string
}

// EventFilter compiles and evaluates a workflow event trigger's CEL filter. The
// adapter caches compiled programs by expression and bounds evaluation cost.
type EventFilter interface {
	// Valid compiles expr to surface a syntax/type error at registration without
	// evaluating it. An empty expr is valid (always-pass).
	Valid(expr string) error
	// Eval reports whether expr is true for the event payload. An empty expr is
	// always true. eventData is the raw JSON of the event's data field.
	Eval(expr string, eventName string, eventData []byte) (bool, error)
}

// ApprovalCondition compiles and evaluates the CEL condition on a declarative approval
// rule - whether a tool call raises a gate at all. The environment is closed to the
// names on ApprovalRuleInput, so a rule naming anything else fails Valid rather than
// evaluating to false.
type ApprovalCondition interface {
	// Valid compiles expr to surface a syntax/type error without evaluating it. An
	// empty expr is valid (always gate).
	Valid(expr string) error
	// Eval reports whether expr is true for this tool call. An empty expr is true.
	Eval(expr string, in ApprovalRuleInput) (bool, error)
}

// CronParser parses cron expressions and computes the next scheduled instant.
// An expression may carry a leading "TZ="/"CRON_TZ=" timezone prefix.
type CronParser interface {
	// Valid surfaces a parse error at registration.
	Valid(expr string) error
	// Next returns the first scheduled time strictly after `after`.
	Next(expr string, after time.Time) (time.Time, error)
	// MinGap is the smallest gap between two consecutive fires of expr after `after`,
	// over a short bounded scan, or the first gap found below stopBelow. It is a cheap
	// put-time check: a gap beyond its bounds is the fire-time guard's to catch.
	MinGap(expr string, after time.Time, stopBelow time.Duration) (time.Duration, error)
}

// EventTriggerMatch is one workflow whose event trigger matched an event name.
// Workflow carries the flow-control/retry policy needed to start a run; If is
// the trigger's CEL filter ("" = always pass), evaluated by the caller.
type EventTriggerMatch struct {
	Workflow WorkflowDefinition
	If       string
}

// DueCronTrigger is a cron trigger whose scheduled fire time has passed.
type DueCronTrigger struct {
	ID           string
	WorkflowName string
	NamespaceID  string
	App          string
	CronExpr     string
	NextFireAt   time.Time
	// LastFiredAt is when a tick was last claimed for the trigger; nil if never.
	LastFiredAt *time.Time
}
