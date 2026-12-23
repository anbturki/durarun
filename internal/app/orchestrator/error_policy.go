package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/protocol"
)

// handleInvokeError decides what a failed Invoke means for the run. An unreachable
// runner waits (see below). A permanent (non-retriable) error fails the run immediately
// so it is not re-enqueued forever by recovery. Any other error - a retriable runner
// response or a bare transport error - retries with backoff until transientRetryAttempts
// is reached, then fails the run. The retriable signal is read off the error via a
// behavioral interface to keep this layer free of any adapter import.
func (o *Orchestrator) handleInvokeError(ctx context.Context, run domain.Run, def domain.WorkflowDefinition, now time.Time, invokeErr error) (Outcome, error) {
	// A socket this engine cannot reach is the same situation as no runner at all, so it
	// takes the same bounded wait. Spending the transient budget here fails a run in
	// seconds over a reconnect that takes tens of them - which is what an engine's own
	// rolling deploy does to every run in flight.
	if errors.Is(invokeErr, domain.ErrRunnerUnreachable) {
		return o.awaitRunner(ctx, run, def, now)
	}

	var retriableErr interface{ Retriable() bool }
	permanent := errors.As(invokeErr, &retriableErr) && !retriableErr.Retriable()

	if !permanent && run.Attempt < transientRetryAttempts {
		o.deps.Log.Warn("transient runner error; retrying", "runId", run.ID, "attempt", run.Attempt, "err", invokeErr)
		o.deps.Metrics.RunRetried(ctx, run.WorkflowName, run.App)
		if err := o.deps.Store.IncrementRunAttempt(ctx, run.ID); err != nil {
			return Outcome{}, err
		}
		if err := o.deps.Store.UpdateRunStatus(ctx, run.ID, domain.RunWaiting); err != nil {
			return Outcome{}, err
		}
		return Outcome{Kind: Parked, RunAfter: now.Add(def.Retry.ComputeBackoffDelay(run.Attempt))}, nil
	}

	o.deps.Log.Warn("runner error; failing run", "runId", run.ID, "permanent", permanent, "err", invokeErr)
	return o.terminalFailure(ctx, run, def, protocol.StepError{Message: invokeErr.Error(), Code: string(invokeFailureCode(invokeErr, permanent))})
}

// invokeFailureCode names why a pass the runner did not complete failed the run. A
// refused invoke (4xx) is a protocol violation: the engine only dispatches to a runner
// that registered the workflow, so the runner contradicts its own registration or the
// wire. A runner reply that stays a 5xx is the workflow itself failing.
func invokeFailureCode(invokeErr error, permanent bool) domain.RunFailureCode {
	var retriableErr interface{ Retriable() bool }
	switch {
	case errors.Is(invokeErr, context.DeadlineExceeded):
		return domain.RunFailureStepTimeout
	case permanent:
		return domain.RunFailureProtocolViolation
	case errors.As(invokeErr, &retriableErr):
		return domain.RunFailureStepFailed
	default:
		return domain.RunFailureInternal
	}
}

// handleResolveError decides what "no capable live runner" means for a run.
//
// CONTRACT: a run whose workflow has no live runner registered for it parks and
// retries, and fails only after NoRunnerMaxWait has elapsed since the wait began.
// It is never dispatched to a live-but-incapable runner. This replaces two older
// behaviours: an incapable runner used to be dispatched to anyway and killed the run
// with a per-invoke "unknown workflow" crash, and a pinned run used to fail fast on
// the first miss (so a pinned runner's rolling restart failed its in-flight runs).
// Both now wait for a capable runner to (re)appear, bounded so an orphaned run - one
// whose app is scaled to zero, or whose workflow no runner serves any more - still
// reaches a terminal state with a clear reason rather than parking forever.
//
// The wait is measured from a durable stamp, not from this pass, so an engine restart
// cannot reset the clock. Any error other than a resolve miss propagates.
func (o *Orchestrator) handleResolveError(ctx context.Context, run domain.Run, def domain.WorkflowDefinition, now time.Time, resolveErr error) (Outcome, error) {
	if !errors.Is(resolveErr, domain.ErrRunnerNotFound) {
		return Outcome{}, resolveErr
	}
	return o.awaitRunner(ctx, run, def, now)
}

// awaitRunner parks the run until a runner it can reach appears, bounded by
// noRunnerMaxWait. It never touches run.Attempt: waiting for a runner is not a failed
// attempt, and consuming the budget here is what let a reconnect outlive the run.
func (o *Orchestrator) awaitRunner(ctx context.Context, run domain.Run, def domain.WorkflowDefinition, now time.Time) (Outcome, error) {
	since, err := o.deps.Store.MarkAwaitingRunner(ctx, run.ID, now)
	if err != nil {
		return Outcome{}, err
	}
	if waited := now.Sub(since); waited >= o.noRunnerMaxWait() {
		code, err := o.noCapableRunnerCode(ctx, run)
		if err != nil {
			return Outcome{}, err
		}
		o.deps.Log.Warn("no capable runner within the max wait; failing run",
			"runId", run.ID, "workflow", run.WorkflowName, "app", run.App, "runner", run.Runner, "waited", waited, "code", code)
		return o.terminalFailure(ctx, run, def, protocol.StepError{Message: noCapableRunnerMessage(run, waited), Code: string(code)})
	}
	// A run still awaiting its first dispatch stays queued. `waiting` is the parked
	// status - a run stopped mid-flight on a durable timer, event or child - so writing
	// it here reports a run that never started as parked, and it then flips to running
	// the moment a runner appears (the status flap monitoring and the status filter see).
	// It also loses the run-started metric, which only fires on a queued -> running pass.
	if run.Status != domain.RunQueued {
		if err := o.deps.Store.UpdateRunStatus(ctx, run.ID, domain.RunWaiting); err != nil {
			return Outcome{}, err
		}
	}
	return Outcome{Kind: Parked, RunAfter: now.Add(o.noRunnerRetryDelay())}, nil
}

// noCapableRunnerCode is workflow_not_registered when the app has a live runner and none
// of its live runners registered the workflow, else no_worker: no
// live runner at all, or a capable one this run could not reach or was not pinned to.
func (o *Orchestrator) noCapableRunnerCode(ctx context.Context, run domain.Run) (domain.RunFailureCode, error) {
	capable, err := o.deps.Registry.HasCapableRunner(ctx, run.NamespaceID, run.App, run.WorkflowName)
	if err != nil {
		return "", err
	}
	if capable {
		return domain.RunFailureNoWorker, nil
	}
	live, err := o.deps.Registry.HasLiveRunner(ctx, run.NamespaceID, run.App)
	if err != nil {
		return "", err
	}
	if live {
		return domain.RunFailureWorkflowNotRegistered, nil
	}
	return domain.RunFailureNoWorker, nil
}

// noCapableRunnerMessage names why the run could not be dispatched. It is deliberately
// distinct from the runner's own "unknown workflow" error: that one means a runner was
// asked to execute a workflow it does not have, while this means no runner offered to
// execute it at all.
func noCapableRunnerMessage(run domain.Run, waited time.Duration) string {
	if run.Runner != "" {
		return fmt.Sprintf("no runner registered for workflow %q: runner %q of app %q did not register it, or is not live (waited %s)",
			run.WorkflowName, run.Runner, run.App, waited.Round(time.Second))
	}
	return fmt.Sprintf("no runner registered for workflow %q in app %q (waited %s)",
		run.WorkflowName, run.App, waited.Round(time.Second))
}

func (o *Orchestrator) noRunnerRetryDelay() time.Duration {
	if o.deps.NoRunnerRetryDelay > 0 {
		return o.deps.NoRunnerRetryDelay
	}
	return defaultNoRunnerRetryDelay
}

func (o *Orchestrator) noRunnerMaxWait() time.Duration {
	if o.deps.NoRunnerMaxWait > 0 {
		return o.deps.NoRunnerMaxWait
	}
	return defaultNoRunnerMaxWait
}
