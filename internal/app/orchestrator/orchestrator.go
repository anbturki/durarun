// Package orchestrator runs one invoke/replay cycle for a run - the heart of the
// engine. It is pure use-case logic over ports; no HTTP or SQL appears here.
package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/app/runevents"
	"github.com/anbturki/durarun/internal/metrics"
	"github.com/anbturki/durarun/protocol"
)

// OutcomeKind tells the scheduler what to do after a cycle.
type OutcomeKind int

const (
	// Done: the run reached a terminal state; stop.
	Done OutcomeKind = iota
	// Continue: a step completed; re-invoke immediately.
	Continue
	// Parked: the run is sleeping; re-invoke at RunAfter.
	Parked
	// Blocked: the run is waiting on a child run with no timer; it is woken only
	// when the child reaches a terminal state (the scheduler re-enqueues it).
	Blocked
)

// Outcome is the result of one RunOnce cycle. EnqueueRunIDs are other runs the
// scheduler should also enqueue now (children spawned by runWorkflow; a parallel
// batch may spawn several).
type Outcome struct {
	Kind          OutcomeKind
	RunAfter      time.Time
	EnqueueRunIDs []string
}

// EventDispatcher publishes an event onto the bus (wake waiters + trigger
// workflows). Implemented by the ingest use-case; the seam keeps this package
// free of an ingest import. depth is the emitting run's causal depth + 1, carried
// onto runs the event triggers so an emit cycle is bounded by the invoke-depth cap.
type EventDispatcher interface {
	Emit(ctx context.Context, namespaceID string, req protocol.EventRequest, depth int) error
}

// Deps are the orchestrator's collaborators (constructor injection).
// Journal is the persistence the orchestrator commits a pass through, and it is deliberately ONE role. Every
// step write here also mutates the run row and appends the run timeline in the same
// transaction, so splitting steps from runs would need a transaction primitive on the
// port - which the engine forbids. Optimistic concurrency is in the return, not a lock:
// CompleteRun and FailRunCascade report `applied` false when a concurrent terminal
// transition won. The sql store satisfies it.
type Journal interface {
	StartStep(ctx context.Context, in domain.StartStepInput) error
	CompleteStep(ctx context.Context, in domain.CompleteStepInput) error
	FailStep(ctx context.Context, in domain.FailStepInput) error
	SkipStep(ctx context.Context, in domain.SkipStepInput) error
	CompleteWaitingStep(ctx context.Context, runID, name string, attempt int) error
	CompleteRun(ctx context.Context, runID string, result []byte) (applied bool, err error)
	FailRunCascade(ctx context.Context, runID string, e protocol.StepError) (applied bool, err error)
	UpdateRunStatus(ctx context.Context, runID string, status domain.RunStatus) error
	RecordFailedPass(ctx context.Context, runID string, retryAt time.Time) error
	ClearFailedPasses(ctx context.Context, runID string) error
	CancelRun(ctx context.Context, runID string) error
}

// RunStore is the persistence runs are created, read and routed to a runner through. The sql store satisfies it.
type RunStore interface {
	CreateRun(ctx context.Context, in domain.CreateRunInput) (domain.Run, error)
	GetRun(ctx context.Context, runID string) (domain.Run, error)
	GetRunLean(ctx context.Context, runID string) (domain.Run, error)
	ListSteps(ctx context.Context, runID string) ([]domain.Step, error)
	SetRunExecutedBy(ctx context.Context, runID, runnerID string) error
	SetRunBuild(ctx context.Context, runID, buildID string) error
	MarkAwaitingRunner(ctx context.Context, runID string, now time.Time) (time.Time, error)
	ClearAwaitingRunner(ctx context.Context, runID string) error
}

// WorkflowStore is the persistence the orchestrator resolves what to invoke through. The sql store satisfies it.
type WorkflowStore interface {
	GetWorkflow(ctx context.Context, namespaceID, app, name string) (domain.WorkflowDefinition, error)
	LookupWorkflow(ctx context.Context, namespaceID, preferApp, name string) (domain.WorkflowDefinition, error)
	HasEventSubscribers(ctx context.Context, namespaceID, eventName string) (bool, error)
}

// Recorder is the persistence the by-products of a pass are written through: the logs a handler emitted. The sql store satisfies it.
type Recorder interface {
	AppendRunLogs(ctx context.Context, runID string, runAttempt int, attemptByScope map[string]int, logs []protocol.LogLine) error
}

// Store is every role the orchestrator needs, composed for the single adapter that
// implements them all.
type Store interface {
	Journal
	RunStore
	WorkflowStore
	Recorder
}

type Deps struct {
	Store      Store
	Registry   domain.RunnerRegistry
	Runner     domain.RunnerClient
	Clock      domain.Clock
	Dispatcher EventDispatcher
	Webhooks   WebhookNotifier
	Log        *slog.Logger
	Metrics    *metrics.Recorder
	// Limiter debits a completed AI step's tokens into the workflow's token-throttle
	// bucket (the start gate lives in ingest). Nil when no token throttle is used.
	Limiter domain.Limiter
	// SampleRatio mirrors the head sampler so the run's virtual trace anchor carries
	// a consistent sampled flag across passes (0 disables, >=1 always samples).
	SampleRatio float64
	// Namespaces reads a namespace's limits; nil enforces none.
	Namespaces NamespaceLimits
	// Expiries reads a run's start deadline (ttlSeconds); nil keeps none.
	Expiries RunExpiries
	// NoRunnerRetryDelay is how long a run parks between re-checks while no live
	// runner is registered for its workflow; NoRunnerMaxWait bounds that wait before
	// the run fails with a clear terminal error. Non-positive takes the default.
	NoRunnerRetryDelay time.Duration
	NoRunnerMaxWait    time.Duration
	// Reserved names the apps whose workflows are children only of their own app's runs.
	// Required.
	Reserved domain.ReservedApps
}

// Orchestrator drives replay cycles.
type Orchestrator struct {
	deps      Deps
	runEvents *runevents.Publisher
}

// NamespaceLimits reads the limits the embedder pushed for a namespace.
type NamespaceLimits interface {
	Namespace(ctx context.Context, namespaceID string) (domain.Namespace, error)
}

// RunExpiries reads the latest instant a run may start.
type RunExpiries interface {
	RunExpiresAt(ctx context.Context, runID string) (*time.Time, error)
}

func New(d Deps) *Orchestrator {
	if d.Reserved == nil {
		panic("orchestrator: Deps.Reserved is required")
	}
	o := &Orchestrator{deps: d}
	if d.Dispatcher != nil {
		o.runEvents = runevents.New(d.Store, d.Dispatcher, d.Log)
	}
	return o
}

// transientRetryAttempts bounds the passes in a row that may fail on a transport/runner
// error (5xx, timeout), so each step has its own tries. It is independent of a
// workflow's per-step RetryPolicy so an infra blip does not instantly fail a run whose
// policy opts out of step retries.
const transientRetryAttempts = 3

// defaultNoRunnerRetryDelay is how long a run waits before re-checking for a live
// runner registered for its workflow, when none is. defaultNoRunnerMaxWait bounds the
// total wait: long enough to ride out a runner's heartbeat interval, a rolling deploy,
// or a scale-from-zero, short enough that a genuinely orphaned run still terminates.
// Both are overridden from config (DURARUN_NO_RUNNER_RETRY_MS / _MAX_WAIT_MS).
const (
	defaultNoRunnerRetryDelay = time.Second
	defaultNoRunnerMaxWait    = 5 * time.Minute
)

// runDurationMs is a run's end-to-end latency for the duration histogram: from
// creation (started_at) to this terminal pass. Floored at 0 against clock skew.
func runDurationMs(run domain.Run, now time.Time) int64 {
	if d := now.Sub(run.StartedAt).Milliseconds(); d > 0 {
		return d
	}
	return 0
}

// RunOnce performs a single invoke cycle: mature due sleeps, build the memo map,
// invoke the runner, and persist whatever it returns (final result or new steps).
func (o *Orchestrator) RunOnce(ctx context.Context, runID string) (Outcome, error) {
	run, err := o.deps.Store.GetRun(ctx, runID)
	if err != nil {
		return Outcome{}, err
	}
	if run.Status.IsTerminal() {
		return Outcome{Kind: Done}, nil
	}
	if run.Status.IsSuspended() {
		// A suspended run (paused, or awaiting a decision) holds no worker and keeps
		// its checkpoint; a resume/decision re-enqueues it. Stop before re-marking running.
		return Outcome{Kind: Blocked}, nil
	}

	def, err := o.deps.Store.GetWorkflow(ctx, run.NamespaceID, run.App, run.WorkflowName)
	if err != nil {
		return Outcome{}, err
	}
	now := o.deps.Clock.Now()
	expired, err := o.expiredBeforeStart(ctx, run, now)
	if err != nil || expired {
		return Outcome{Kind: Done}, err
	}
	limits, err := o.namespaceLimits(ctx, run.NamespaceID)
	if err != nil {
		return Outcome{}, err
	}
	if outlived(run, limits, now) {
		return o.terminalFailure(ctx, run, def, limitFailure(domain.RunFailureRunDurationExceeded, "the run outlived its namespace's longest run"))
	}
	if run.RunAfter != nil && now.Before(*run.RunAfter) {
		return Outcome{Kind: Parked, RunAfter: *run.RunAfter}, nil
	}

	steps, err := o.deps.Store.ListSteps(ctx, runID)
	if err != nil {
		return Outcome{}, err
	}

	steps, earliestWaitDeadline, err := o.matureWaits(ctx, runID, steps, now)
	if err != nil {
		return Outcome{}, err
	}

	blocked, cascadeErr, steps, err := o.resolveChildWaits(ctx, runID, steps)
	if err != nil {
		return Outcome{}, err
	}
	if cascadeErr != nil {
		return o.terminalFailure(ctx, run, def, *cascadeErr)
	}

	if out := joinOutcome(earliestWaitDeadline, blocked, steps, now); out != nil {
		return *out, nil
	}

	// Resolved fresh each cycle: an anycast run may land on a different replica per
	// pass, which is safe only because runners are stateless and buildInvokeRequest
	// resends the full step memo every invoke. A pinned run always resolves to its runner.
	// The resolve is capability-scoped, so it only ever returns a runner that registered
	// this workflow - dispatching to one that did not would fail the run on "unknown
	// workflow" instead of waiting for a runner that can actually execute it.
	resolved, err := o.deps.Registry.ResolveRunner(ctx, run.NamespaceID, run.App, run.WorkflowName, run.Runner)
	if err != nil {
		return o.handleResolveError(ctx, run, def, now, err)
	}
	// Record which runner ran this pass, only when it changes - so a run read
	// shows the executor without a write on every pass of a stable/pinned run.
	if resolved.ID != "" && resolved.ID != run.ExecutedBy {
		if err := o.deps.Store.SetRunExecutedBy(ctx, runID, resolved.ID); err != nil {
			return Outcome{}, err
		}
		run.ExecutedBy = resolved.ID
	}
	if resolved.BuildID != "" && resolved.BuildID != run.BuildID {
		if err := o.deps.Store.SetRunBuild(ctx, runID, resolved.BuildID); err != nil {
			return Outcome{}, err
		}
		run.BuildID = resolved.BuildID
	}

	if run.Status != domain.RunRunning {
		// Count a run as started only on its first dispatch out of the queue; a wake
		// from a sleep also transitions waiting->running and must not re-count it.
		if run.Status == domain.RunQueued {
			o.deps.Metrics.RunStarted(ctx, run.WorkflowName, run.App)
			o.deps.Metrics.QueueWait(ctx, run.WorkflowName, run.App, elapsedMs(run.StartedAt, now))
		}
		if err := o.deps.Store.UpdateRunStatus(ctx, runID, domain.RunRunning); err != nil {
			return Outcome{}, err
		}
	}

	var failErr *protocol.StepError
	if run.OnFailure && run.SourceRunID != "" {
		src, gerr := o.deps.Store.GetRunLean(ctx, run.SourceRunID)
		if gerr != nil {
			return Outcome{}, gerr
		}
		failErr = src.Error
	}

	result, err := o.invokeWithSpan(ctx, resolved.URL, run, steps, failErr)
	// A cancel may have landed while the runner was executing; re-read before
	// persisting so the returned result does not resurrect a cancelled run.
	if latest, gerr := o.deps.Store.GetRunLean(ctx, runID); gerr != nil {
		return Outcome{}, gerr
	} else if latest.Status.IsTerminal() {
		return Outcome{Kind: Done}, nil
	}
	// Persist this pass's logs before deciding the outcome: they ride a 200, 206, or
	// 500, so capturing here covers the success, blocked, and handler-threw paths.
	o.persistLogs(ctx, run, steps, result)
	var tooLarge *domain.OutputTooLargeError
	if errors.As(err, &tooLarge) {
		return o.failForLimit(ctx, run, def, steps, oversizePass(tooLarge))
	}
	if err != nil {
		return o.handleInvokeError(ctx, run, def, now, err)
	}
	// Only a completed invoke proves a runner is actually reachable, so the bounded
	// no-runner wait resets here rather than after the resolve. A resolve says a row
	// exists, and a row outlives the process holding its socket: resetting there would let a
	// run whose runner is permanently unreachable re-stamp every pass and wait forever.
	if run.AwaitingRunnerSince != nil {
		if cerr := o.deps.Store.ClearAwaitingRunner(ctx, runID); cerr != nil {
			return Outcome{}, cerr
		}
		run.AwaitingRunnerSince = nil
	}
	if run.FailedPasses > 0 {
		if err := o.deps.Store.ClearFailedPasses(ctx, runID); err != nil {
			return Outcome{}, err
		}
	}
	if result.Done {
		applied, err := o.deps.Store.CompleteRun(ctx, runID, result.Data)
		if err != nil {
			return Outcome{}, err
		}
		// A cancel that lands between the terminal re-read above and this write wins:
		// the run is durably cancelled, so none of the success side effects may fire.
		if applied {
			// A shadow run's terminal metric would misrepresent production run-count and
			// duration dashboards with dry-run replay data, so it is excluded like the
			// webhook and run event side effects below.
			if !run.Shadowed() {
				o.deps.Metrics.RunFinished(ctx, run.WorkflowName, run.App, string(domain.RunSucceeded), runDurationMs(run, now))
			}
			o.notifyRunTerminal(ctx, run, domain.EventRunSucceeded, "", nil, result.Data)
			o.runEvents.Finished(ctx, run, domain.RunSucceeded, "")
		}
		return Outcome{Kind: Done}, nil
	}
	if len(result.Opcodes) == 0 {
		// The worker no longer reports the step this pass was due for, so asking again
		// at once would spin: wait for whatever else the run is parked on.
		if out := parkOutcome(earliestWaitDeadline, blocked, steps, now); out != nil {
			if err := o.deps.Store.UpdateRunStatus(ctx, runID, domain.RunWaiting); err != nil {
				return Outcome{}, err
			}
			settled, err := o.waitSettledSince(ctx, runID, steps)
			if err != nil {
				return Outcome{}, err
			}
			if settled {
				return Outcome{Kind: Continue}, nil
			}
			return *out, nil
		}
	}
	return o.applyOpcodes(ctx, run, steps, result.Opcodes, def, limits, now)
}

// waitSettledSince reports whether an event or a child settled one of the waiting steps
// after they were read: another engine drops that wake while this one holds the lease.
func (o *Orchestrator) waitSettledSince(ctx context.Context, runID string, steps []domain.Step) (bool, error) {
	fresh, err := o.deps.Store.ListSteps(ctx, runID)
	if err != nil {
		return false, err
	}
	stillWaiting := make(map[string]bool, len(fresh))
	for _, s := range fresh {
		stillWaiting[s.ID] = s.Status == domain.StepWaiting
	}
	for _, s := range steps {
		if s.Status != domain.StepWaiting {
			continue
		}
		if !stillWaiting[s.ID] {
			return true, nil
		}
		if s.ChildRunID == "" {
			continue
		}
		child, err := o.deps.Store.GetRunLean(ctx, s.ChildRunID)
		if err != nil {
			return false, err
		}
		if child.Status.IsTerminal() {
			return true, nil
		}
	}
	return false, nil
}

// persistLogs records a pass's captured logs on the run timeline. It is
// best-effort - telemetry must never wedge a run, so a store failure is logged and
// swallowed. Each in-step log's dedupe is keyed on its step's attempt (so a retried
// step's logs stay distinct), top-level logs on run.Attempt (so a replayed handler
// log persists once). The scope->attempt map is read off this pass's opcodes, the
// same source applyOpcodes uses to attempt-number each step.
func (o *Orchestrator) persistLogs(ctx context.Context, run domain.Run, steps []domain.Step, result protocol.InvokeResult) {
	if len(result.Logs) == 0 {
		return
	}
	attemptByScope := make(map[string]int, len(result.Opcodes))
	for _, op := range result.Opcodes {
		attemptByScope[op.Name] = stepAttempt(steps, op.Name)
	}
	if err := o.deps.Store.AppendRunLogs(ctx, run.ID, run.Attempt, attemptByScope, result.Logs); err != nil {
		o.deps.Log.Warn("append run logs", "runId", run.ID, "err", err)
	}
}

// matureWaits completes every waiting step (sleep or waitForEvent) whose deadline
// has arrived so it replays as a memo hit, and returns the earliest deadline
// still in the future (zero if none). Completing all passed waiters and reporting
// the earliest remaining is what lets a fast parallel branch wake on its own
// deadline instead of being held until a slower sibling's. A matured sleep wakes;
// a matured waitForEvent times out (nil output, read as null). An event arriving
// before the deadline completes a waitForEvent step out-of-band via WakeEventWaiters.
func (o *Orchestrator) matureWaits(ctx context.Context, runID string, steps []domain.Step, now time.Time) ([]domain.Step, time.Time, error) {
	matured := false
	for _, s := range steps {
		if s.Status != domain.StepWaiting || s.RunAfter == nil {
			continue
		}
		if s.RunAfter.After(now) {
			continue
		}
		if err := o.deps.Store.CompleteWaitingStep(ctx, s.RunID, s.Name, s.Attempt); err != nil {
			return nil, time.Time{}, err
		}
		matured = true
	}
	// Re-read so the memo reflects committed truth: CompleteWaitingStep is a no-op
	// if a concurrent event already completed the step with a payload, and the
	// fresh slice then carries that payload rather than this pass's stale snapshot.
	if matured {
		fresh, err := o.deps.Store.ListSteps(ctx, runID)
		if err != nil {
			return nil, time.Time{}, err
		}
		return fresh, earliestFutureWait(fresh, now), nil
	}
	return steps, earliestFutureWait(steps, now), nil
}

// earliestFutureWait is the soonest deadline among still-waiting timed steps.
func earliestFutureWait(steps []domain.Step, now time.Time) time.Time {
	var earliest time.Time
	for _, s := range steps {
		if s.Status != domain.StepWaiting || s.RunAfter == nil || !s.RunAfter.After(now) {
			continue
		}
		if earliest.IsZero() || s.RunAfter.Before(earliest) {
			earliest = *s.RunAfter
		}
	}
	return earliest
}

// resolveChildWaits advances steps blocked on a child run (runWorkflow). For each
// waiting step with a child: not terminal -> blocked (caller stays parked, no
// re-invoke); child succeeded -> complete the parent step with the child's result;
// child failed/cancelled -> fail the parent step and cascade-fail the run. It
// scans all children (a parallel batch can block on several), reporting blocked if
// any is still running. A non-nil cascade outcome means RunOnce should return it;
// otherwise it returns the refreshed steps. It re-derives from each child's
// persisted state, so it is crash-safe and never re-invokes a child that exists.
func (o *Orchestrator) resolveChildWaits(ctx context.Context, runID string, steps []domain.Step) (blocked bool, cascadeErr *protocol.StepError, out []domain.Step, err error) {
	resolved := false
	for _, s := range steps {
		if s.Status != domain.StepWaiting || s.ChildRunID == "" {
			continue
		}
		child, gerr := o.deps.Store.GetRunLean(ctx, s.ChildRunID)
		if gerr != nil {
			return false, nil, nil, gerr
		}
		if !child.Status.IsTerminal() {
			blocked = true
			continue
		}
		if child.Status == domain.RunSucceeded {
			if cerr := o.deps.Store.CompleteStep(ctx, domain.CompleteStepInput{
				RunID: runID, Name: s.Name, Attempt: s.Attempt, Output: child.Result,
			}); cerr != nil {
				return false, nil, nil, cerr
			}
			resolved = true
			continue
		}
		childErr := childFailureError(child)
		if ferr := o.deps.Store.FailStep(ctx, domain.FailStepInput{
			RunID: runID, Name: s.Name, Attempt: s.Attempt, Error: childErr,
		}); ferr != nil {
			return false, nil, nil, ferr
		}
		runErr := childErr
		runErr.Code = string(domain.RunFailureStepFailed)
		return false, &runErr, nil, nil
	}
	if resolved {
		fresh, lerr := o.deps.Store.ListSteps(ctx, runID)
		if lerr != nil {
			return false, nil, nil, lerr
		}
		return blocked, nil, fresh, nil
	}
	return blocked, nil, steps, nil
}

// childFailureError builds the parent step's error from a failed/cancelled child,
// surfacing the child's own message when the failure carried one.
func childFailureError(child domain.Run) protocol.StepError {
	if child.Status == domain.RunFailed && child.Error != nil && child.Error.Message != "" {
		return protocol.StepError{Message: "child workflow failed: " + child.Error.Message}
	}
	return protocol.StepError{Message: fmt.Sprintf("child workflow %q %s", child.WorkflowName, child.Status)}
}

// joinOutcome decides a run's next move over its whole step set so parallel
// branches join correctly, or nil to invoke now. A due retry re-invokes now (to
// re-run its step) even past a still-future sibling waiter; otherwise the run
// parks at the earliest future wake (waiter or retry), and only Blocks on a
// pending child when no timer exists.
func joinOutcome(earliestWaitDeadline time.Time, blocked bool, steps []domain.Step, now time.Time) *Outcome {
	if _, _, hasDueRetry := retryState(steps, now); hasDueRetry {
		return nil
	}
	return parkOutcome(earliestWaitDeadline, blocked, steps, now)
}

// parkOutcome is where a run with nothing due waits, or nil when it waits on nothing.
func parkOutcome(earliestWaitDeadline time.Time, blocked bool, steps []domain.Step, now time.Time) *Outcome {
	retryAt, hasFutureRetry, _ := retryState(steps, now)
	park := earliestWaitDeadline
	if hasFutureRetry && (park.IsZero() || retryAt.Before(park)) {
		park = retryAt
	}
	if !park.IsZero() {
		return &Outcome{Kind: Parked, RunAfter: park}
	}
	if blocked {
		return &Outcome{Kind: Blocked}
	}
	return nil
}

// retryState inspects each step name's latest attempt for a retry deadline
// (run_after). It reports the earliest still-future retry (hasFuture) and
// whether any retry is already due (hasDue). Honoring the persisted time keeps
// a step-retry backoff durable across a crash (the in-process queue is lost on
// restart and recovery re-enqueues immediately, as matureWaits does for
// sleeps). A due retry must re-invoke now even when a sibling waiter is still
// parked in the future, so a parallel branch's failure isn't starved; an
// exhausted failure has a nil run_after and is skipped. Only the latest
// attempt per name is considered: FailStep never clears a superseded attempt's
// run_after, so once a step recovers on a later attempt that stale failed row
// would otherwise read as a due retry forever, re-driving an already-parked run.
// A step still running between passes was cut off as it was recorded: it is due now.
func retryState(steps []domain.Step, now time.Time) (earliest time.Time, hasFuture, hasDue bool) {
	latest := make(map[string]domain.Step, len(steps))
	for _, s := range steps {
		if cur, ok := latest[s.Name]; !ok || s.Attempt > cur.Attempt {
			latest[s.Name] = s
		}
	}
	for _, s := range latest {
		if s.Status == domain.StepRunning {
			hasDue = true
			continue
		}
		if s.Status != domain.StepFailed || s.RunAfter == nil {
			continue
		}
		if s.RunAfter.After(now) {
			if !hasFuture || s.RunAfter.Before(earliest) {
				earliest = *s.RunAfter
				hasFuture = true
			}
			continue
		}
		hasDue = true
	}
	return earliest, hasFuture, hasDue
}
