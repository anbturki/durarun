package orchestrator

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/protocol"
)

// stepOutcome reports how a single StepRun opcode resolved: retryAt set (retry
// after a backoff), failed (retries exhausted), or neither (succeeded). durMs is
// the settled step's engine-side duration, set on the terminal (failed/succeeded)
// paths for the step-duration histogram.
type stepOutcome struct {
	retryAt *time.Time
	failed  bool
	durMs   int64
}

// applyOpcodes persists every opcode a pass discovered - a whole Promise.all
// batch may arrive at once. Each StepRun is recorded (or retried), each Sleep/
// WaitForEvent/RunWorkflow parks its own step, each Emit publishes. A terminal
// step failure (or a bad opcode) cascades: the run fails and its sibling waiters
// are cancelled. Otherwise it returns Continue with any spawned children to
// enqueue, and RunOnce's next entry pass computes the join (earliest park, or
// Blocked on a pending child) over the full step set.
func (o *Orchestrator) applyOpcodes(ctx context.Context, run domain.Run, steps []domain.Step, ops []protocol.Opcode, def domain.WorkflowDefinition, limits domain.NamespaceLimits, now time.Time) (Outcome, error) {
	runID := run.ID
	var enqueue []string
	var failure *protocol.StepError
	var suspended bool

	if exceeded := limitExceeded(run, steps, ops, limits, now); exceeded != nil {
		return o.failForLimit(ctx, run, def, steps, *exceeded)
	}

	nextIndex := newStepIndexer(steps)
	for _, op := range ops {
		index := nextIndex(op.Name)
		attempt := stepAttempt(steps, op.Name)
		switch op.Op {
		case protocol.OpStepRun:
			res, err := o.applyStepRun(ctx, runID, op, index, attempt, effectiveRetryPolicy(def, op), now)
			if err != nil {
				return Outcome{}, err
			}
			switch {
			case res.failed:
				o.deps.Metrics.StepFinished(ctx, run.WorkflowName, run.App, string(domain.StepFailed), res.durMs)
				o.notifyRunTerminal(ctx, run, domain.EventStepFailed, op.Name, op.Error, nil)
				failure = stepRunFailure(op)
			case res.retryAt == nil:
				o.deps.Metrics.StepFinished(ctx, run.WorkflowName, run.App, string(domain.StepSucceeded), res.durMs)
				o.notifyRunTerminal(ctx, run, domain.EventStepSucceeded, op.Name, nil, nil)
			}
		case protocol.OpSkip:
			if err := o.deps.Store.SkipStep(ctx, domain.SkipStepInput{
				RunID: runID, Name: op.Name, Index: index, Attempt: attempt, Reason: op.Data,
			}); err != nil {
				return Outcome{}, err
			}
			o.deps.Metrics.StepFinished(ctx, run.WorkflowName, run.App, string(domain.StepSkipped), 0)
			o.notifyRunTerminal(ctx, run, domain.EventStepSkipped, op.Name, nil, nil)
		case protocol.OpSleep:
			if err := o.applySleep(ctx, runID, op, index, now); err != nil {
				return Outcome{}, err
			}
		case protocol.OpSleepUntil:
			if err := o.applySleepUntil(ctx, runID, op, index); err != nil {
				return Outcome{}, err
			}
		case protocol.OpWaitForEvent:
			if err := o.applyWaitForEvent(ctx, run, op, index, now); err != nil {
				return Outcome{}, err
			}
		case protocol.OpRunWorkflow:
			childID, fail, err := o.applyRunWorkflow(ctx, run, op, index, attempt)
			if err != nil {
				return Outcome{}, err
			}
			if fail != nil {
				failure = fail
			} else if childID != "" {
				// A shadow fork resolves runWorkflow to null without spawning a child, so
				// there is nothing to enqueue.
				enqueue = append(enqueue, childID)
			}
		case protocol.OpEmit:
			fail, err := o.applyEmit(ctx, run, op, index, attempt)
			if err != nil {
				return Outcome{}, err
			}
			if fail != nil {
				failure = fail
			}
		case protocol.OpWebhook:
			fail, err := o.applyWebhook(ctx, run, op, index, attempt)
			if err != nil {
				return Outcome{}, err
			}
			if fail != nil {
				failure = fail
			}
		case protocol.OpApproval:
			// Approval steps are not served: a run that still asks for
			// one fails rather than parking forever.
			fail, err := o.recordFailedStep(ctx, runID, op, index, attempt, "approval steps are not available")
			if err != nil {
				return Outcome{}, err
			}
			fail.Code = string(domain.RunFailureStepKindUnavailable)
			failure = fail
		default:
			// An unrecognized opcode means a protocol mismatch (runner newer than
			// engine). Fail the run rather than re-invoking the same opcode forever.
			fail, err := o.recordFailedStep(ctx, runID, op, index, attempt, fmt.Sprintf("unknown opcode %q", op.Op))
			if err != nil {
				return Outcome{}, err
			}
			fail.Code = string(domain.RunFailureProtocolViolation)
			failure = fail
		}
	}

	if failure != nil {
		return o.terminalFailure(ctx, run, def, *failure)
	}
	if suspended {
		// An approval parked the run in needs_attention (checkpoint kept, no worker).
		// Block: the scheduler does not re-enqueue until the decision resumes it.
		// Children a sibling runWorkflow spawned still enqueue.
		return Outcome{Kind: Blocked, EnqueueRunIDs: enqueue}, nil
	}
	return Outcome{Kind: Continue, EnqueueRunIDs: enqueue}, nil
}

// terminalFailure fails a run and, if its workflow declares an onFailure handler
// (and this run is neither one itself nor a shadow), spawns a durable follow-on run
// to execute it.
// The failed run is the immutable failure record - the onFailure run never
// un-fails it. The handler run id is deterministic and GetRun-guarded, so a crash
// between the fail and the spawn re-resolves to the same run rather than a duplicate.
// EmitRunFailureEffects fires what an observer sees when a run fails: the terminal
// metric, the run.failed webhook and the run events. Exported because a run can
// now fail outside a replay cycle - an approval whose deadline passed under
// onTimeout: "fail" - and a failure nobody is told about is the one thing that action
// exists to prevent. One definition, so the two paths cannot drift apart.
//
// A shadow (fork-compare) run is excluded throughout: dry-run replay data must
// not reach production dashboards, webhooks or the event log.
func (o *Orchestrator) EmitRunFailureEffects(ctx context.Context, run domain.Run, e protocol.StepError) {
	if !run.Shadowed() {
		o.deps.Metrics.RunFinished(ctx, run.WorkflowName, run.App, string(domain.RunFailed), runDurationMs(run, o.deps.Clock.Now()))
		o.deps.Log.InfoContext(ctx, RunFailedLogMessage, "runId", run.ID, "namespace", run.NamespaceID, "failureCode", e.Code)
	}
	o.notifyRunTerminal(ctx, run, domain.EventRunFailed, "", &e, nil)
	o.runEvents.Finished(ctx, run, domain.RunFailed, e.Code)
}

func (o *Orchestrator) terminalFailure(ctx context.Context, run domain.Run, def domain.WorkflowDefinition, e protocol.StepError) (Outcome, error) {
	applied, err := o.deps.Store.FailRunCascade(ctx, run.ID, e)
	if err != nil {
		return Outcome{}, err
	}
	if !applied {
		// A concurrent terminal transition (e.g. a cancel) won: the run is durably
		// cancelled, so no failure webhook, no run-finished event, no onFailure run.
		return Outcome{Kind: Done}, nil
	}
	o.EmitRunFailureEffects(ctx, run, e)
	// A shadow (fork-compare) run spawns no onFailure handler, the same rule
	// applyRunWorkflow applies to child runs: the handler is a compensation body outside the
	// workflow being observed, and its run would be a real, non-shadow run - free to fire real
	// webhooks, emits and children - so a dry run must not reach production through it.
	if !def.OnFailure || run.OnFailure || run.Shadowed() {
		return Outcome{Kind: Done}, nil
	}

	handlerID := onFailureRunID(run.ID)
	switch _, err := o.deps.Store.GetRunLean(ctx, handlerID); {
	case err == nil:
		return Outcome{Kind: Done}, nil
	case !errors.Is(err, domain.ErrRunNotFound):
		return Outcome{}, err
	}
	if _, err := o.deps.Store.CreateRun(ctx, domain.CreateRunInput{
		ID: handlerID, WorkflowName: run.WorkflowName, NamespaceID: run.NamespaceID, App: run.App, Input: run.Input,
		Runner: run.Runner, OnFailure: true, SourceRunID: run.ID,
		// The failure handler belongs to the same conversation as the run it handles.
		Session: run.Session,
	}); err != nil {
		return Outcome{}, err
	}
	return Outcome{Kind: Done, EnqueueRunIDs: []string{handlerID}}, nil
}

func onFailureRunID(sourceRunID string) string {
	sum := sha256.Sum256(fmt.Appendf(nil, "%s\x00onFailure", sourceRunID))
	return hex.EncodeToString(sum[:16])
}

// effectiveRetryPolicy picks the retry policy for a StepRun: the step's own policy
// (declared via step.run's retry option) when present, otherwise the workflow default.
func effectiveRetryPolicy(def domain.WorkflowDefinition, op protocol.Opcode) domain.RetryPolicy {
	if op.Retry == nil {
		return def.Retry
	}
	return domain.NewRetryPolicy(op.Retry.MaxAttempts, op.Retry.Backoff, op.Retry.InitialDelayMs, op.Retry.MaxDelayMs)
}

// applyStepRun records a completed step. On a step error it retries with backoff
// while attempts remain; once exhausted it records the final failure and reports
// failed so applyOpcodes can cascade the run failure after the rest of the batch.
// A NonRetriableError (Retriable false) skips remaining attempts and fails now; a
// RetryAfterError (RetryAfterMs set) overrides the backoff for this retry.
func (o *Orchestrator) applyStepRun(ctx context.Context, runID string, op protocol.Opcode, index, attempt int, policy domain.RetryPolicy, now time.Time) (stepOutcome, error) {
	start := o.deps.Clock.Now()
	if err := o.deps.Store.StartStep(ctx, domain.StartStepInput{
		RunID: runID, Name: op.Name, Index: index, Attempt: attempt, Status: domain.StepRunning, Kind: stepKind(op), Input: stepInput(op),
	}); err != nil {
		return stepOutcome{}, err
	}

	if op.Error == nil {
		if err := o.deps.Store.CompleteStep(ctx, domain.CompleteStepInput{
			RunID: runID, Name: op.Name, Attempt: attempt, Output: op.Data, AI: op.AI, Usage: op.Usage,
		}); err != nil {
			return stepOutcome{}, err
		}
		return stepOutcome{durMs: elapsedMs(start, o.deps.Clock.Now())}, nil
	}

	stepErr := *op.Error
	stepErr.Code = ""
	if !nonRetriable(op) && attempt < policy.MaxAttempts {
		runAfter := now.Add(policy.ComputeBackoffDelay(attempt))
		if op.RetryAfterMs != nil && *op.RetryAfterMs >= 0 {
			// RFC 9110 section 10.2.3: delay-seconds count from the answer, which came after
			// this pass's now, so the wait starts at the clock as the answer is applied.
			runAfter = o.deps.Clock.Now().Add(time.Duration(*op.RetryAfterMs) * time.Millisecond)
		}
		if err := o.deps.Store.FailStep(ctx, domain.FailStepInput{
			RunID: runID, Name: op.Name, Attempt: attempt, Error: stepErr, RunAfter: &runAfter,
		}); err != nil {
			return stepOutcome{}, err
		}
		if err := o.deps.Store.UpdateRunStatus(ctx, runID, domain.RunWaiting); err != nil {
			return stepOutcome{}, err
		}
		return stepOutcome{retryAt: &runAfter}, nil
	}

	if err := o.deps.Store.FailStep(ctx, domain.FailStepInput{
		RunID: runID, Name: op.Name, Attempt: attempt, Error: stepErr,
	}); err != nil {
		return stepOutcome{}, err
	}
	return stepOutcome{failed: true, durMs: elapsedMs(start, o.deps.Clock.Now())}, nil
}

func nonRetriable(op protocol.Opcode) bool {
	return op.Retriable != nil && !*op.Retriable
}

// stepRunFailure is the run's error for a step that failed for good; the code is the
// engine's own (RUN_FAILURE_CODES), whatever the runner put in its error.
func stepRunFailure(op protocol.Opcode) *protocol.StepError {
	failure := *op.Error
	failure.Code = string(domain.RunFailureStepFailed)
	if nonRetriable(op) {
		failure.Code = string(domain.RunFailureStepNonRetriable)
	}
	return &failure
}

// elapsedMs is a settled step's engine-side duration in milliseconds, floored at 0
// against clock skew (mirrors runDurationMs for a run).
func elapsedMs(start, end time.Time) int64 {
	if d := end.Sub(start).Milliseconds(); d > 0 {
		return d
	}
	return 0
}

// applySleep records a waiting step that wakes after op.SleepMs.
func (o *Orchestrator) applySleep(ctx context.Context, runID string, op protocol.Opcode, index int, now time.Time) error {
	runAfter := now.Add(time.Duration(op.SleepMs) * time.Millisecond)
	return o.park(ctx, runID, op, index, &runAfter, "", "")
}

// applySleepUntil records a waiting step that wakes at the absolute instant
// op.SleepUntilMs (epoch ms). Unlike applySleep it does not add to now: the
// runner supplied the wake time, the engine parks against its own clock until
// then. A target already in the past matures on the next cycle.
func (o *Orchestrator) applySleepUntil(ctx context.Context, runID string, op protocol.Opcode, index int) error {
	runAfter := time.UnixMilli(op.SleepUntilMs)
	return o.park(ctx, runID, op, index, &runAfter, "", "")
}

// parkedWaitResolver, implemented by the event bus (ingest), wakes a run whose
// waitForEvent just parked if a matching event already arrived before the park (the
// dispatch-then-park race). Optional: a Dispatcher that does not implement it (a
// test double) simply parks, matching the pre-retention behavior.
type parkedWaitResolver interface {
	ResolveParkedWait(ctx context.Context, pw domain.ParkedWait) (bool, error)
}

// applyWaitForEvent records a step waiting on op.EventName until its timeout, then
// checks the event log for a matching event that arrived before the park (within a
// bounded lookback, not older than the run): if found it completes the step now so
// the run resumes on the next cycle instead of waiting out the timeout. The live
// wake (WakeEventWaiters) and timeout maturation (matureWaits, null output) paths
// are unchanged; all three share the status='waiting' completion guard, so at most
// one wakes the step.
func (o *Orchestrator) applyWaitForEvent(ctx context.Context, run domain.Run, op protocol.Opcode, index int, now time.Time) error {
	timeoutAt := now.Add(time.Duration(op.TimeoutMs) * time.Millisecond)
	if err := o.park(ctx, run.ID, op, index, &timeoutAt, op.EventName, op.EventIf); err != nil {
		return err
	}
	resolver, ok := o.deps.Dispatcher.(parkedWaitResolver)
	if !ok {
		return nil
	}
	_, err := resolver.ResolveParkedWait(ctx, domain.ParkedWait{
		RunID: run.ID, StepName: op.Name, Attempt: initialAttempt,
		NamespaceID: run.NamespaceID, EventName: op.EventName, EventIf: op.EventIf,
		RunStartedAt: run.StartedAt,
	})
	return err
}

// A parked step (sleep/waitForEvent/approval) is never retried, so it always lives
// at attempt 1.
const initialAttempt = 1

// park records a waiting step (sleep or waitForEvent) and marks the run waiting.
// eventName/eventIf are set only for a waitForEvent step (empty for a sleep).
func (o *Orchestrator) park(ctx context.Context, runID string, op protocol.Opcode, index int, runAfter *time.Time, eventName, eventIf string) error {
	if err := o.deps.Store.StartStep(ctx, domain.StartStepInput{
		RunID: runID, Name: op.Name, Index: index, Attempt: initialAttempt, Status: domain.StepWaiting, Kind: stepKind(op),
		Input: stepInput(op), RunAfter: runAfter, EventName: eventName, EventIf: eventIf,
	}); err != nil {
		return err
	}
	return o.deps.Store.UpdateRunStatus(ctx, runID, domain.RunWaiting)
}

const maxInvokeDepth = domain.MaxInvokeDepth

// childRunID derives a stable id for the child a runWorkflow step spawns, from the
// parent run + step + attempt that uniquely identify the call. Being deterministic
// across replays is what makes the spawn idempotent (see applyRunWorkflow). The
// NUL separators keep names like "invoke:1" from colliding across the boundary.
func childRunID(parentRunID, step string, attempt int) string {
	sum := sha256.Sum256(fmt.Appendf(nil, "%s\x00%s\x00%d", parentRunID, step, attempt))
	return hex.EncodeToString(sum[:16])
}

// childPin resolves a child run's runner: an explicit runner addressed by the
// opcode wins, else the parent's pin carries over only within the same app (a pin
// is a runner id within one app, meaningless against another app's pool), else the
// cross-app child anycasts.
func childPin(parent domain.Run, childApp, explicit string) string {
	if explicit != "" {
		return explicit
	}
	if childApp == parent.App {
		return parent.Runner
	}
	return ""
}

// resolveChild finds the child workflow for a runWorkflow opcode. An explicit
// ChildApp resolves exactly within that app (a miss is an error, no fallback);
// a bare name resolves same-app-preferred with a cross-app fallback.
func (o *Orchestrator) resolveChild(ctx context.Context, run domain.Run, op protocol.Opcode) (domain.WorkflowDefinition, error) {
	if op.ChildApp != "" {
		return o.deps.Store.GetWorkflow(ctx, run.NamespaceID, op.ChildApp, op.ChildName)
	}
	return o.deps.Store.LookupWorkflow(ctx, run.NamespaceID, run.App, op.ChildName)
}

func childTarget(op protocol.Opcode) string {
	if op.ChildApp != "" {
		return op.ChildApp + "/" + op.ChildName
	}
	return op.ChildName
}

// applyRunWorkflow spawns op.ChildName as a child run linked to this run and parks
// the parent step (no timer) until the child is terminal; resolveChildWaits then
// resumes the parent with the child's result. It returns the child id to enqueue.
// An unknown child or a depth-cap breach returns a non-nil failure (the step is
// recorded failed) so applyOpcodes cascades the run failure.
func (o *Orchestrator) applyRunWorkflow(ctx context.Context, run domain.Run, op protocol.Opcode, index, attempt int) (string, *protocol.StepError, error) {
	// A shadow (fork-compare) run does not spawn child runs: the step renders and resolves
	// to null (its child-workflow result is unavailable in a dry run), so re-running a
	// finished run to compare a change never launches real children.
	if run.Shadowed() {
		if err := o.deps.Store.StartStep(ctx, domain.StartStepInput{
			RunID: run.ID, Name: op.Name, Index: index, Attempt: attempt, Status: domain.StepRunning, Kind: stepKind(op), Input: stepInput(op),
		}); err != nil {
			return "", nil, err
		}
		return "", nil, o.deps.Store.CompleteStep(ctx, domain.CompleteStepInput{RunID: run.ID, Name: op.Name, Attempt: attempt})
	}
	childDef, err := o.resolveChild(ctx, run, op)
	if err != nil {
		if errors.Is(err, domain.ErrUnknownWorkflow) {
			fail, ferr := o.recordFailedStep(ctx, run.ID, op, index, attempt,
				fmt.Sprintf("runWorkflow: unknown child workflow %q", childTarget(op)))
			return "", fail, ferr
		}
		return "", nil, err
	}
	if refusal := o.childRefusal(run, childDef); refusal != "" {
		fail, ferr := o.recordFailedStep(ctx, run.ID, op, index, attempt, refusal)
		return "", fail, ferr
	}
	if run.Depth >= maxInvokeDepth {
		fail, ferr := o.recordFailedStep(ctx, run.ID, op, index, attempt,
			fmt.Sprintf("runWorkflow: max invoke depth %d exceeded", maxInvokeDepth))
		return "", fail, ferr
	}
	if err := domain.ValidateTags(op.ChildTags); err != nil {
		fail, ferr := o.recordFailedStep(ctx, run.ID, op, index, attempt,
			fmt.Sprintf("runWorkflow: %s", err))
		return "", fail, ferr
	}
	// The child inherits its parent's tags and merges its own on top (child key wins),
	// mirroring how session threads through: "all runs for customer X" then spans child
	// runs too.
	childTags := domain.MergeTags(run.Tags, op.ChildTags)

	// The child id is derived from the call that spawns it, not random, so a
	// replay after a crash between this create and the StartStep below resolves to
	// the same id and reuses the existing child instead of spawning a duplicate
	// (Temporal's "use existing" idempotency, keyed by a deterministic id).
	childID := childRunID(run.ID, op.Name, attempt)
	switch _, err := o.deps.Store.GetRunLean(ctx, childID); {
	case errors.Is(err, domain.ErrRunNotFound):
		if _, cerr := o.deps.Store.CreateRun(ctx, domain.CreateRunInput{
			ID: childID, WorkflowName: op.ChildName, NamespaceID: run.NamespaceID, App: childDef.App, Input: op.ChildData,
			ParentRunID: run.ID, ParentStep: op.Name, ParentAttempt: attempt, Depth: run.Depth + 1,
			Runner: childPin(run, childDef.App, op.ChildRunner),
			// A child shares its parent's conversation so a workflow-as-tool call
			// threads into the same session.
			Session: run.Session,
			Tags:    childTags,
		}); cerr != nil {
			return "", nil, cerr
		}
	case err != nil:
		return "", nil, err
	}
	if err := o.deps.Store.StartStep(ctx, domain.StartStepInput{
		RunID: run.ID, Name: op.Name, Index: index, Attempt: attempt,
		Status: domain.StepWaiting, Kind: stepKind(op), Input: stepInput(op), ChildRunID: childID,
	}); err != nil {
		return "", nil, err
	}
	if err := o.deps.Store.UpdateRunStatus(ctx, run.ID, domain.RunWaiting); err != nil {
		return "", nil, err
	}
	return childID, nil, nil
}

// applyEmit publishes op.EventName onto the bus and records the step done so replay
// never re-emits. The emitting run's app is the event's provenance; op.TargetApp,
// when set, narrows fan-out to that app. Dispatch happens before the step is
// recorded, so a crash in between re-emits on replay (at-least-once).
func (o *Orchestrator) applyEmit(ctx context.Context, run domain.Run, op protocol.Opcode, index, attempt int) (*protocol.StepError, error) {
	if run.Depth >= maxInvokeDepth {
		return o.recordFailedStep(ctx, run.ID, op, index, attempt,
			fmt.Sprintf("emit: max invoke depth %d exceeded", maxInvokeDepth))
	}
	if refusal := emitRefusal(op); refusal != "" {
		return o.recordFailedStep(ctx, run.ID, op, index, attempt, refusal)
	}
	// A shadow (fork-compare) run renders the emit as a step but does not publish it, so
	// re-running a finished run to compare a change never fans out real downstream runs.
	if !run.Shadowed() {
		if err := o.deps.Dispatcher.Emit(ctx, run.NamespaceID, protocol.EventRequest{
			Name: op.EventName, App: run.App, TargetApp: op.TargetApp, DedupeID: op.DedupeID, Data: op.Data,
		}, run.Depth+1); err != nil {
			return nil, err
		}
	}
	if err := o.deps.Store.StartStep(ctx, domain.StartStepInput{
		RunID: run.ID, Name: op.Name, Index: index, Attempt: attempt, Status: domain.StepRunning, Kind: stepKind(op), Input: stepInput(op),
	}); err != nil {
		return nil, err
	}
	return nil, o.deps.Store.CompleteStep(ctx, domain.CompleteStepInput{RunID: run.ID, Name: op.Name, Attempt: attempt})
}

// recordFailedStep records a step as failed (with its input, so a failed
// runWorkflow/emit still shows what it tried) and returns the run's error, coded
// step_failed, so the caller can cascade the run failure once the rest of the batch
// is persisted.
func (o *Orchestrator) recordFailedStep(ctx context.Context, runID string, op protocol.Opcode, index, attempt int, msg string) (*protocol.StepError, error) {
	stepErr := protocol.StepError{Message: msg}
	if err := o.deps.Store.StartStep(ctx, domain.StartStepInput{
		RunID: runID, Name: op.Name, Index: index, Attempt: attempt, Status: domain.StepRunning, Kind: stepKind(op), Input: stepInput(op),
	}); err != nil {
		return nil, err
	}
	if err := o.deps.Store.FailStep(ctx, domain.FailStepInput{RunID: runID, Name: op.Name, Attempt: attempt, Error: stepErr}); err != nil {
		return nil, err
	}
	stepErr.Code = string(domain.RunFailureStepFailed)
	return &stepErr, nil
}

// stepKind is the kind an opcode's step records; an unknown opcode records none.
func stepKind(op protocol.Opcode) domain.StepKind {
	kind, _ := domain.StepKindOf(op.Op)
	return kind
}

// stepInput is the per-step input persisted onto the step row for the dashboard's
// Input tab. A StepRun carries the runner-supplied input verbatim (nil for the bare
// step.run(id, fn) form); the structural opcodes synthesize a normalized object from
// the fields already on the opcode, so the row is self-contained for display.
func stepInput(op protocol.Opcode) json.RawMessage {
	switch op.Op {
	case protocol.OpStepRun:
		return op.Input
	case protocol.OpSleep:
		return marshalStepInput(struct {
			SleepMs int64 `json:"sleepMs"`
		}{op.SleepMs})
	case protocol.OpSleepUntil:
		return marshalStepInput(struct {
			SleepUntilMs int64 `json:"sleepUntilMs"`
		}{op.SleepUntilMs})
	case protocol.OpWaitForEvent:
		return marshalStepInput(struct {
			Event     string `json:"event"`
			TimeoutMs int64  `json:"timeoutMs"`
		}{op.EventName, op.TimeoutMs})
	case protocol.OpRunWorkflow:
		return marshalStepInput(struct {
			Name   string          `json:"name"`
			Data   json.RawMessage `json:"data,omitempty"`
			App    string          `json:"app,omitempty"`
			Runner string          `json:"runner,omitempty"`
		}{op.ChildName, op.ChildData, op.ChildApp, op.ChildRunner})
	case protocol.OpEmit:
		return marshalStepInput(struct {
			Event    string          `json:"event"`
			Data     json.RawMessage `json:"data,omitempty"`
			App      string          `json:"app,omitempty"`
			DedupeID string          `json:"dedupeId,omitempty"`
		}{op.EventName, op.Data, op.TargetApp, op.DedupeID})
	case protocol.OpWebhook:
		return marshalStepInput(struct {
			EndpointID string          `json:"endpointId,omitempty"`
			Type       string          `json:"type,omitempty"`
			URL        string          `json:"url,omitempty"`
			Data       json.RawMessage `json:"data,omitempty"`
		}{op.WebhookEndpointID, op.WebhookType, op.WebhookURL, op.Data})
	case protocol.OpApproval:
		return marshalStepInput(struct {
			Tool    string          `json:"tool,omitempty"`
			Args    json.RawMessage `json:"args,omitempty"`
			Risk    string          `json:"risk,omitempty"`
			If      string          `json:"if,omitempty"`
			MinRisk string          `json:"minRisk,omitempty"`
		}{op.Tool, op.Data, op.Risk, op.ApprovalIf, op.ApprovalMinRisk})
	}
	return nil
}

// marshalStepInput encodes a synthesized step-input struct. The shapes here are
// fixed (int64/string/RawMessage, all from an already-decoded opcode), so Marshal
// cannot fail in practice; if it ever did, input is display-only, so degrade to no
// input rather than failing the run over it.
// marshalStepInput renders a step's input wrapper. The wrappers hold only
// int64/string/json.RawMessage, so Marshal fails only if a runner sent malformed
// bytes in op.Data/op.ChildData; that step then records no input (NULL) rather than
// failing the run - a display gap, never a correctness loss.
func marshalStepInput(v any) json.RawMessage {
	b, err := json.Marshal(v)
	if err != nil {
		return nil
	}
	return b
}

// newStepIndexer returns a per-batch allocator of dense, stable step indices. A
// name already recorded keeps its index (so a retry stays put); a newly discovered
// name takes the next free slot. The allocator carries state across the batch
// because parallel steps arrive together in one pass - the recorded `steps`
// snapshot does not change between opcodes, so each new name must extend the
// counter here, or they would all collide on the same pre-batch index.
func newStepIndexer(steps []domain.Step) func(name string) int {
	indexByName := make(map[string]int, len(steps))
	next := 0
	for _, s := range steps {
		if _, ok := indexByName[s.Name]; !ok {
			indexByName[s.Name] = s.Index
		}
		if s.Index+1 > next {
			next = s.Index + 1
		}
	}
	return func(name string) int {
		if i, ok := indexByName[name]; ok {
			return i
		}
		i := next
		indexByName[name] = i
		next++
		return i
	}
}

// stepAttempt is the 1-indexed attempt for the next occurrence of name: one past
// the rows already recorded for it (a first occurrence is attempt 1).
func stepAttempt(steps []domain.Step, name string) int {
	n := 0
	for _, s := range steps {
		if s.Name == name {
			n++
		}
	}
	return n + 1
}
