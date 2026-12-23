// Package control is the run-control surface: cancel, pause, resume, and replay
// a run. Resume and replay re-enqueue work, so it owns the queue alongside the
// store.
package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/app/dedupe"
	"github.com/anbturki/durarun/protocol"
)

// WebhookNotifier fans a run's terminal lifecycle event out to subscribed webhook
// endpoints. Best-effort by contract; a nil notifier (webhooks off) is skipped.
type WebhookNotifier interface {
	NotifyRunTerminal(ctx context.Context, run domain.Run, kind domain.DeliveryEventKind, step string, failure *protocol.StepError, result json.RawMessage)
}

// Dispatcher starts a run of def from a synthesized request, gated identically to a
// cron or event trigger. *ingest.Ingestor satisfies this structurally - control never
// imports ingest, so wiring it here creates no import cycle.
type Dispatcher interface {
	TriggerAs(ctx context.Context, namespaceID string, def domain.WorkflowDefinition,
		req protocol.EventRequest, kind domain.TriggerKind, start domain.RunStart) (domain.TriggerOutcome, error)
}

// Deps are the controller's collaborators.
// RunControl is the persistence the embedder drives a run's lifecycle through: create it, read it back, and move it between paused, resumed and cancelled. The sql store satisfies it.
type RunControl interface {
	CreateRun(ctx context.Context, in domain.CreateRunInput) (domain.Run, error)
	CreateRunWithSteps(ctx context.Context, in domain.CreateRunInput, seeded []domain.SeededStep) (domain.Run, error)
	GetRun(ctx context.Context, runID string) (domain.Run, error)
	ListRuns(ctx context.Context, opts domain.ListRunsOptions) ([]domain.Run, error)
	ListSteps(ctx context.Context, runID string) ([]domain.Step, error)
	CancelRun(ctx context.Context, runID string) error
	PauseRun(ctx context.Context, runID string, by domain.PausedBy) error
	ResumeRun(ctx context.Context, runID string) error
}

// WorkflowStore is the persistence workflow definitions are resolved through. The sql store satisfies it.
type WorkflowStore interface {
	GetWorkflow(ctx context.Context, namespaceID, app, name string) (domain.WorkflowDefinition, error)
	LookupWorkflow(ctx context.Context, namespaceID, preferApp, name string) (domain.WorkflowDefinition, error)
}

// AdminStore is the persistence namespace-wide retention and erasure run through. Both span every table a namespace owns, so they belong to no single role. The sql store satisfies it.
type AdminStore interface {
	PurgeNamespaceData(ctx context.Context, namespaceID string, endedBefore time.Time, tags map[string]string) (domain.NamespacePurgeCounts, error)
	EraseNamespaceData(ctx context.Context, namespaceID string) (domain.NamespaceEraseCounts, error)
}

// Gate is the persistence admission is checked through before a run is created. The sql store satisfies it.
type Gate interface {
	ClaimDedupe(ctx context.Context, scope, key string, expiresAt, now time.Time) (bool, error)
	ReleaseDedupe(ctx context.Context, scope, key string) error
	NamespaceSuspended(ctx context.Context, namespaceID string) (bool, error)
}

// NamespaceSuspension is the persistence a namespace is suspended and resumed through. The sql store satisfies it.
type NamespaceSuspension interface {
	SetNamespaceSuspended(ctx context.Context, namespaceID string, at *time.Time) (domain.Namespace, bool, error)
}

// Auditor is the persistence every control action is recorded through, so an admin action is attributable after the fact. The sql store satisfies it.
type Auditor interface {
	RecordControlAction(ctx context.Context, a domain.ControlAction) error
}

// Store is every role the embedder needs, composed for the single adapter that
// implements them all. Callers inside this package depend on the role they use, not on
// this composite.
type Store interface {
	RunControl
	WorkflowStore
	AdminStore
	Gate
	NamespaceSuspension
	Auditor
}

type Deps struct {
	Store    Store
	Queue    domain.Queue
	IDGen    domain.IDGen
	Clock    domain.Clock
	Webhooks WebhookNotifier
	// Log records a failed audit write; nil disables that diagnostic. An audit
	// write never fails the action it describes - the action already happened.
	Log *slog.Logger
	// Dispatcher and Runners back TriggerWorkflow: Dispatcher runs the workflow's normal
	// flow-control gate chain, Runners is the same live-capable-runner pre-flight check
	// the cron sweeper uses before it fires a tick.
	Dispatcher Dispatcher
	Runners    domain.RunnerRegistry
	// RunEvents sends workflows/run.cancelled and run.finished for each cancelled run;
	// nil sends none.
	RunEvents RunEvents
	// Reserved names the apps no fork or caller start may run. Required.
	Reserved domain.ReservedApps
}

// RunEvents sends a run's terminal events: *runevents.Publisher.
type RunEvents interface {
	Finished(ctx context.Context, run domain.Run, status domain.RunStatus, failureCode string)
}

// Controller drives runs through their non-execution lifecycle transitions.
type Controller struct{ deps Deps }

func New(d Deps) *Controller {
	if d.Reserved == nil {
		panic("control: Deps.Reserved is required")
	}
	return &Controller{deps: d}
}

func (c *Controller) Cancel(ctx context.Context, runID string) error {
	if err := c.deps.Store.CancelRun(ctx, runID); err != nil {
		return err
	}
	c.record(ctx, domain.ControlAction{Action: domain.ControlCancel, RunID: runID})
	c.notifyCancelled(ctx, runID)
	return nil
}

// notifyCancelled fans the run.cancelled webhook and the run events out best-effort. It
// re-reads the run for its app/workflow (the routing key); a read failure skips both -
// cancellation already committed.
func (c *Controller) notifyCancelled(ctx context.Context, runID string) {
	if c.deps.Webhooks == nil && c.deps.RunEvents == nil {
		return
	}
	run, err := c.deps.Store.GetRun(ctx, runID)
	if err != nil {
		if c.deps.Log != nil {
			c.deps.Log.Warn("cancel notify: load run failed", "run", runID, "err", err)
		}
		return
	}
	if c.deps.Webhooks != nil {
		c.deps.Webhooks.NotifyRunTerminal(ctx, run, domain.EventRunCancelled, "", run.Error, nil)
	}
	if c.deps.RunEvents != nil {
		c.deps.RunEvents.Finished(ctx, run, domain.RunCancelled, "")
	}
}

// Pause suspends a run at its checkpoint by manual control - a user or agent action,
// lifted only by an explicit Resume.
func (c *Controller) Pause(ctx context.Context, runID string) error {
	by := domain.PausedBy{Reason: domain.PauseManual, Since: c.deps.Clock.Now()}
	if err := c.deps.Store.PauseRun(ctx, runID, by); err != nil {
		return err
	}
	c.record(ctx, domain.ControlAction{Action: domain.ControlPause, RunID: runID})
	return nil
}

func (c *Controller) Resume(ctx context.Context, runID string) error {
	run, err := c.deps.Store.GetRun(ctx, runID)
	if err != nil {
		return err
	}
	if err := c.deps.Store.ResumeRun(ctx, runID); err != nil {
		return err
	}
	c.enqueueNow(run.NamespaceID, runID)
	c.record(ctx, domain.ControlAction{Action: domain.ControlResume, RunID: runID})
	return nil
}

// Replay starts a fresh run from a finished run's trigger (workflow, app, input,
// runner). The original is left intact as history; the new run gets its own id.
// A non-nil inputOverride replaces the original's input on the forked run, letting
// a caller replay with an edited payload; nil replays the input verbatim.
func (c *Controller) Replay(ctx context.Context, runID string, inputOverride json.RawMessage) (string, error) {
	orig, err := c.deps.Store.GetRun(ctx, runID)
	if err != nil {
		return "", err
	}
	if !orig.Status.IsTerminal() {
		return "", domain.ErrRunNotTerminal
	}
	if err := c.refuseIfSuspended(ctx, orig.NamespaceID); err != nil {
		return "", err
	}
	newID, err := c.fork(ctx, orig, nil, inputOverride, nil)
	if err != nil {
		return "", err
	}
	action := domain.ControlAction{Action: domain.ControlReplay, RunID: runID, NewRunID: newID}
	if inputOverride != nil {
		action.Detail = actionDetail(replayDetail{InputEdited: true})
	}
	c.record(ctx, action)
	return newID, nil
}

// fork starts a fresh run from orig's trigger (workflow, app, input, runner),
// optionally seeding carried steps so durable replay resumes past them. A non-nil
// inputOverride replaces orig's input. The original is left intact; the new run
// gets its own id and is enqueued.
func (c *Controller) fork(ctx context.Context, orig domain.Run, seeded []domain.SeededStep, inputOverride json.RawMessage, spec *domain.ForkSpec) (string, error) {
	if domain.AppReserved(c.deps.Reserved, orig.App) {
		return "", domain.ErrReservedApp
	}
	input := orig.Input
	if inputOverride != nil {
		input = inputOverride
	}
	in := domain.CreateRunInput{
		ID:           c.deps.IDGen.NewID(),
		WorkflowName: orig.WorkflowName,
		EventName:    orig.EventName,
		TriggerKind:  orig.TriggerKind,
		NamespaceID:  orig.NamespaceID,
		App:          orig.App,
		Input:        input,
		Runner:       orig.Runner,
		ReplayOf:     orig.ID,
		// A fork-compare fork carries the declared change (and, by its presence, marks the
		// run a shadow fork); nil on a plain replay / retry / bulk-replay fork.
		Fork: spec,
		// A replay re-executes the same logical run, so it stays in the original's
		// conversation rather than fragmenting off a new session.
		Session: orig.Session,
	}
	var (
		run domain.Run
		err error
	)
	if len(seeded) == 0 {
		run, err = c.deps.Store.CreateRun(ctx, in)
	} else {
		run, err = c.deps.Store.CreateRunWithSteps(ctx, in, seeded)
	}
	if err != nil {
		return "", err
	}
	c.enqueueNow(run.NamespaceID, run.ID)
	return run.ID, nil
}

func (c *Controller) refuseIfSuspended(ctx context.Context, namespaceID string) error {
	suspended, err := c.deps.Store.NamespaceSuspended(ctx, namespaceID)
	if err != nil {
		return err
	}
	if suspended {
		return domain.ErrNamespaceSuspended
	}
	return nil
}

// Each caller-supplied dedupeId is claimed in its own scope, so the same id sent to two
// routes, two workflows or two runs never collides, nor with a workflow's declared
// idempotency key or an event's dedupeId (ingest's scopes).
func manualTriggerDedupeScope(namespaceID, app, workflow string) string {
	return "manual:" + namespaceID + ":" + app + ":" + workflow
}

func replayDedupeScope(namespaceID, runID string) string {
	return "replay:" + namespaceID + ":" + runID
}

func bulkReplayDedupeScope(namespaceID string) string { return "bulk_replay:" + namespaceID }

func (c *Controller) once(ctx context.Context, claim dedupe.Claim, do func() error) (bool, error) {
	return dedupe.Once(ctx, c.deps.Store, c.deps.Clock, c.deps.Log, claim, do)
}

// TriggerWorkflow starts one off-schedule run of a registered workflow, gated by its
// declared flow control exactly like a cron or event firing (Dispatcher.TriggerAs runs
// the same trigger path those use). It must never call Store.ClaimCronTick,
// Store.DueCronTriggers, Cron.Next, Store.MatchEventTriggers, or the CEL if-filter:
// those are the schedule's and the event bus's own concerns, and a manual firing
// addresses one workflow by identity, participating in neither. It never touches
// workflow_trigger.next_fire_at, so a cron schedule's next tick is unaffected.
func (c *Controller) TriggerWorkflow(ctx context.Context, in domain.TriggerWorkflowInput) (domain.TriggerOutcome, error) {
	if domain.AppReserved(c.deps.Reserved, in.App) && !in.Reserved {
		return domain.TriggerOutcome{}, domain.ErrReservedApp
	}
	def, err := c.deps.Store.GetWorkflow(ctx, in.NamespaceID, in.App, in.Workflow)
	if err != nil {
		if errors.Is(err, domain.ErrUnknownWorkflow) {
			return domain.TriggerOutcome{}, fmt.Errorf("%w: %w", domain.ErrWorkflowNotFound, err)
		}
		return domain.TriggerOutcome{}, err
	}
	// A pre-flight capability check, not a reservation: a runner can still disconnect
	// between here and dispatch, in which case the run parks like any other. It only
	// narrows the common "pressed Run, nothing can execute it" mistake.
	if _, err := c.deps.Runners.ResolveRunner(ctx, in.NamespaceID, in.App, in.Workflow, in.Runner); err != nil {
		return domain.TriggerOutcome{}, err
	}

	req, kind := manualTriggerRequest(in)
	var out domain.TriggerOutcome
	claim := dedupe.Claim{Scope: manualTriggerDedupeScope(in.NamespaceID, in.App, in.Workflow), ID: in.DedupeID}
	deduped, err := c.once(ctx, claim, func() error {
		var dispatchErr error
		out, dispatchErr = c.deps.Dispatcher.TriggerAs(ctx, in.NamespaceID, def, req, kind, in.Start)
		return dispatchErr
	})
	if err != nil {
		return domain.TriggerOutcome{}, err
	}
	if deduped {
		return domain.TriggerOutcome{Workflow: in.Workflow, App: in.App, Deduped: true}, nil
	}
	// Recorded even when a gate short-circuited (out.RunID == ""): "an admin pressed
	// Run and nothing started" is precisely what an audit log is for.
	c.record(ctx, domain.ControlAction{
		Action:      domain.ControlTriggerWorkflow,
		NamespaceID: in.NamespaceID,
		NewRunID:    out.RunID,
		Detail:      actionDetail(triggerWorkflowDetail{App: in.App, Workflow: in.Workflow, Outcome: out.Kind()}),
	})
	return out, nil
}

func manualTriggerRequest(in domain.TriggerWorkflowInput) (protocol.EventRequest, domain.TriggerKind) {
	input := in.Input
	if input == nil {
		input = json.RawMessage("{}")
	}
	req := protocol.EventRequest{
		Name:    domain.ResolveManualEventName(in.Workflow, in.EventName),
		App:     in.App,
		Data:    input,
		Runner:  in.Runner,
		Session: in.Session,
		Tags:    in.Tags,
	}
	kind := in.Kind
	if kind == "" {
		kind = domain.TriggerManual
	}
	return req, kind
}

// ReplayRun forks a finished run as Replay or RetryFromStep does, once per DedupeID.
func (c *Controller) ReplayRun(ctx context.Context, in domain.ReplayRequest) (domain.ReplayOutcome, error) {
	var newID string
	claim := dedupe.Claim{Scope: replayDedupeScope(in.NamespaceID, in.RunID), ID: in.DedupeID}
	deduped, err := c.once(ctx, claim, func() error {
		var forkErr error
		if in.FromStep != "" {
			newID, forkErr = c.RetryFromStep(ctx, in.RunID, in.FromStep)
		} else {
			newID, forkErr = c.Replay(ctx, in.RunID, in.Input)
		}
		return forkErr
	})
	if err != nil {
		return domain.ReplayOutcome{}, err
	}
	return domain.ReplayOutcome{RunID: newID, Deduped: deduped}, nil
}

// RetryFromStep forks a fresh run from a finished run, carrying the completed
// steps before stepName so they replay from the memo and execution resumes at
// stepName. Like Replay, the original run is left intact as history.
func (c *Controller) RetryFromStep(ctx context.Context, runID, stepName string) (string, error) {
	orig, err := c.deps.Store.GetRun(ctx, runID)
	if err != nil {
		return "", err
	}
	if !orig.Status.IsTerminal() {
		return "", domain.ErrRunNotTerminal
	}
	if err := c.refuseIfSuspended(ctx, orig.NamespaceID); err != nil {
		return "", err
	}
	steps, err := c.deps.Store.ListSteps(ctx, runID)
	if err != nil {
		return "", err
	}
	carried, ok := carriedSteps(steps, stepName)
	if !ok {
		return "", domain.ErrStepNotFound
	}
	newID, err := c.fork(ctx, orig, carried, nil, nil)
	if err != nil {
		return "", err
	}
	c.record(ctx, domain.ControlAction{
		Action:   domain.ControlRetryFromStep,
		RunID:    runID,
		NewRunID: newID,
		Detail:   actionDetail(retryFromStepDetail{Step: stepName}),
	})
	return newID, nil
}

// ForkCompare forks a finished run with one declared change (a different model / prompt /
// params on spec.Step), carrying the completed steps before spec.Step so they replay from
// the memo and execution resumes at the changed step. The fork is a SHADOW run: its side
// effects (emit / webhook / child spawn) render as steps but do not deliver, so comparing a
// change against a finished run is safe. The original is left intact as history; the fork
// gets its own id, links back via ReplayOf, and carries the override in run.Fork (which the
// SDK applies when the changed step re-executes). Tenant scope is enforced at the endpoint.
func (c *Controller) ForkCompare(ctx context.Context, runID string, spec domain.ForkSpec) (string, error) {
	if spec.Step == "" {
		return "", domain.ErrStepNotFound
	}
	orig, err := c.deps.Store.GetRun(ctx, runID)
	if err != nil {
		return "", err
	}
	if !orig.Status.IsTerminal() {
		return "", domain.ErrRunNotTerminal
	}
	if err := c.refuseIfSuspended(ctx, orig.NamespaceID); err != nil {
		return "", err
	}
	steps, err := c.deps.Store.ListSteps(ctx, runID)
	if err != nil {
		return "", err
	}
	carried, ok := carriedSteps(steps, spec.Step)
	if !ok {
		return "", domain.ErrStepNotFound
	}
	newID, err := c.fork(ctx, orig, carried, nil, &spec)
	if err != nil {
		return "", err
	}
	c.record(ctx, domain.ControlAction{
		Action:   domain.ControlForkCompare,
		RunID:    runID,
		NewRunID: newID,
		Detail:   actionDetail(forkCompareDetail{Step: spec.Step, Model: spec.Model}),
	})
	return newID, nil
}

// maxBulkReplay bounds one bulk-replay call so a broad filter cannot fork an
// unbounded number of runs; the newest matches up to this many are replayed and
// the result is flagged Capped.
const maxBulkReplay = 500

// BulkReplay forks every finished run matching the filter (namespace-scoped), newest
// first, up to maxBulkReplay, each from f.FromStep when set. Non-terminal matches are
// skipped (counted, not failed); a per-run fork error, a run without f.FromStep
// included, is counted in Failed and does not abort the rest. A suspended namespace
// refuses the whole call.
func (c *Controller) BulkReplay(ctx context.Context, f domain.BulkReplayFilter) (domain.BulkReplayResult, error) {
	if err := c.refuseIfSuspended(ctx, f.NamespaceID); err != nil {
		return domain.BulkReplayResult{}, err
	}
	var res domain.BulkReplayResult
	claim := dedupe.Claim{Scope: bulkReplayDedupeScope(f.NamespaceID), ID: f.DedupeID}
	deduped, err := c.once(ctx, claim, func() error {
		var replayErr error
		res, replayErr = c.bulkReplay(ctx, f)
		return replayErr
	})
	if err != nil {
		return domain.BulkReplayResult{}, err
	}
	if deduped {
		return domain.BulkReplayResult{Deduped: true}, nil
	}
	return res, nil
}

func (c *Controller) bulkReplay(ctx context.Context, f domain.BulkReplayFilter) (domain.BulkReplayResult, error) {
	runs, err := c.deps.Store.ListRuns(ctx, domain.ListRunsOptions{
		NamespaceID:  f.NamespaceID,
		App:          f.App,
		WorkflowName: f.WorkflowName,
		Status:       f.Status,
		TriggerKind:  f.TriggerKind,
		Since:        f.Since,
		Desc:         true,
		Limit:        maxBulkReplay + 1,

		ExcludeReservedApps: true,
	})
	if err != nil {
		return domain.BulkReplayResult{}, err
	}
	var res domain.BulkReplayResult
	if len(runs) > maxBulkReplay {
		runs = runs[:maxBulkReplay]
		res.Capped = true
	}
	res.Matched = len(runs)
	for _, r := range runs {
		if !r.Status.IsTerminal() {
			res.Skipped++
			continue
		}
		if err := c.bulkFork(ctx, r, f.FromStep); err != nil {
			res.Failed++
			continue
		}
		res.Replayed++
	}
	c.record(ctx, domain.ControlAction{
		Action:      domain.ControlBulkReplay,
		NamespaceID: f.NamespaceID,
		Detail: actionDetail(bulkReplayDetail{
			App: f.App, Workflow: f.WorkflowName, Status: f.Status, RunType: f.TriggerKind, FromStep: f.FromStep,
			Matched: res.Matched, Replayed: res.Replayed,
			Skipped: res.Skipped, Failed: res.Failed, Capped: res.Capped,
		}),
	})
	return res, nil
}

// bulkFork forks one matched run whole, or from fromStep with the steps before it
// carried, refusing a run without that step as RetryFromStep does.
func (c *Controller) bulkFork(ctx context.Context, r domain.Run, fromStep string) error {
	if fromStep == "" {
		_, err := c.fork(ctx, r, nil, nil, nil)
		return err
	}
	steps, err := c.deps.Store.ListSteps(ctx, r.ID)
	if err != nil {
		return err
	}
	carried, ok := carriedSteps(steps, fromStep)
	if !ok {
		return domain.ErrStepNotFound
	}
	_, err = c.fork(ctx, r, carried, nil, nil)
	return err
}

// maxBulkCancel bounds one bulk-cancel call so a broad filter cannot transition an
// unbounded number of runs in a single request; the newest matches up to this many
// are cancelled and the result is flagged Capped.
const maxBulkCancel = 500

// BulkCancel cancels every non-terminal run matching the filter (namespace-scoped),
// newest first, up to maxBulkCancel. Already-terminal matches are skipped (counted,
// not failed), and a run that raced to terminal between the list and the cancel is
// skipped too - so the call is idempotent. A per-run cancel error is counted in Failed
// and does not abort the rest. A suspended namespace is cancelled in too: suspension
// stops new work, never the stopping of it (a deleted namespace's runs).
// One bulk_cancel audit entry is recorded with the caller's reason; each cancelled run
// still fires its own run.cancelled webhook and events so subscribers learn of every transition.
func (c *Controller) BulkCancel(ctx context.Context, f domain.BulkCancelFilter) (domain.BulkCancelResult, error) {
	runs, err := c.deps.Store.ListRuns(ctx, domain.ListRunsOptions{
		NamespaceID:  f.NamespaceID,
		App:          f.App,
		WorkflowName: f.WorkflowName,
		Status:       f.Status,
		TriggerKind:  f.TriggerKind,
		Tags:         f.Tags,
		Since:        f.Since,
		Desc:         true,
		Limit:        maxBulkCancel + 1,
	})
	if err != nil {
		return domain.BulkCancelResult{}, err
	}
	var res domain.BulkCancelResult
	if len(runs) > maxBulkCancel {
		runs = runs[:maxBulkCancel]
		res.Capped = true
	}
	res.Matched = len(runs)
	res.Cancelled, res.Skipped, res.Failed = c.cancelRuns(ctx, runs)
	c.record(ctx, domain.ControlAction{
		Action:      domain.ControlBulkCancel,
		NamespaceID: f.NamespaceID,
		Detail: actionDetail(bulkCancelDetail{
			App: f.App, Workflow: f.WorkflowName, Status: f.Status, RunType: f.TriggerKind, Tags: f.Tags, Reason: f.Reason,
			Matched: res.Matched, Cancelled: res.Cancelled, Skipped: res.Skipped, Failed: res.Failed, Capped: res.Capped,
		}),
	})
	return res, nil
}

// cancelRuns cancels every non-terminal run in runs and tallies the outcome: already-
// terminal runs (and ones that raced to terminal, or were deleted, between the caller's
// list snapshot and this call) are skipped rather than failed, so a caller built on this
// helper stays idempotent.
func (c *Controller) cancelRuns(ctx context.Context, runs []domain.Run) (cancelled, skipped, failed int) {
	for _, r := range runs {
		if r.Status.IsTerminal() {
			skipped++
			continue
		}
		switch err := c.deps.Store.CancelRun(ctx, r.ID); {
		case err == nil:
			c.notifyCancelled(ctx, r.ID)
			cancelled++
		case errors.Is(err, domain.ErrRunTerminal), errors.Is(err, domain.ErrRunNotFound):
			skipped++
		default:
			failed++
		}
	}
	return cancelled, skipped, failed
}

// PurgeNamespaceData deletes the caller's namespace run/event/delivery data. A zero
// endedBefore purges everything; a non-zero cutoff purges only data past that age (the
// retention path). A non-empty tags narrows the purge to runs matching all tags (events
// and deliveries are left intact). The control audit log is kept, and the purge is
// recorded in it. Secret-key scope and namespace ownership are enforced at the endpoint.
func (c *Controller) PurgeNamespaceData(ctx context.Context, endedBefore time.Time, tags map[string]string) (domain.NamespacePurgeCounts, error) {
	namespaceID := domain.NamespaceFromContext(ctx)
	counts, err := c.deps.Store.PurgeNamespaceData(ctx, namespaceID, endedBefore, tags)
	if err != nil {
		return domain.NamespacePurgeCounts{}, err
	}
	detail := purgeDataDetail{
		Runs: counts.Runs, Events: counts.Events, Deliveries: counts.Deliveries,
		Approvals: counts.Approvals, Tags: tags,
	}
	if !endedBefore.IsZero() {
		detail.EndedBefore = endedBefore.UTC().Format(time.RFC3339)
	}
	c.record(ctx, domain.ControlAction{
		Action:      domain.ControlPurgeData,
		NamespaceID: namespaceID,
		Detail:      actionDetail(detail),
	})
	return counts, nil
}

// EraseNamespaceData removes ALL of the caller's namespace data for a GDPR erasure,
// including the control audit log. Because the audit log is erased too, the erase is
// deliberately not recorded in it - the embedder audits the request.
// Secret-key scope and namespace ownership are enforced at the endpoint.
func (c *Controller) EraseNamespaceData(ctx context.Context) (domain.NamespaceEraseCounts, error) {
	return c.deps.Store.EraseNamespaceData(ctx, domain.NamespaceFromContext(ctx))
}

// SuspendNamespace refuses new top-level runs for the named namespace. It is idempotent:
// an already-suspended namespace keeps its original time and records no second action.
// Admin-key scope is enforced at the endpoint.
func (c *Controller) SuspendNamespace(ctx context.Context, namespaceID string) (domain.Namespace, error) {
	now := c.deps.Clock.Now()
	return c.setNamespaceSuspended(ctx, namespaceID, &now, domain.ControlNamespaceSuspend)
}

// ResumeNamespace lifts a suspension. Idempotent the same way SuspendNamespace is.
func (c *Controller) ResumeNamespace(ctx context.Context, namespaceID string) (domain.Namespace, error) {
	return c.setNamespaceSuspended(ctx, namespaceID, nil, domain.ControlNamespaceResume)
}

func (c *Controller) setNamespaceSuspended(ctx context.Context, namespaceID string, at *time.Time, action domain.ControlActionKind) (domain.Namespace, error) {
	ns, changed, err := c.deps.Store.SetNamespaceSuspended(ctx, namespaceID, at)
	if err != nil {
		return domain.Namespace{}, err
	}
	if changed {
		c.record(ctx, domain.ControlAction{Action: action, NamespaceID: ns.ID})
	}
	return ns, nil
}

type purgeDataDetail struct {
	Runs        int64             `json:"runs"`
	Events      int64             `json:"events"`
	Deliveries  int64             `json:"deliveries"`
	Approvals   int64             `json:"approvals"`
	EndedBefore string            `json:"endedBefore,omitempty"`
	Tags        map[string]string `json:"tags,omitempty"`
}

type retryFromStepDetail struct {
	Step string `json:"step"`
}

type forkCompareDetail struct {
	Step  string `json:"step"`
	Model string `json:"model,omitempty"`
}

type replayDetail struct {
	InputEdited bool `json:"inputEdited"`
}

type triggerWorkflowDetail struct {
	App      string `json:"app,omitempty"`
	Workflow string `json:"workflow"`
	Outcome  string `json:"outcome"`
}

type bulkReplayDetail struct {
	App      string             `json:"app,omitempty"`
	Workflow string             `json:"workflow,omitempty"`
	Status   domain.RunStatus   `json:"status,omitempty"`
	RunType  domain.TriggerKind `json:"runType,omitempty"`
	FromStep string             `json:"fromStep,omitempty"`
	Matched  int                `json:"matched"`
	Replayed int                `json:"replayed"`
	Skipped  int                `json:"skipped"`
	Failed   int                `json:"failed"`
	Capped   bool               `json:"capped"`
}

type bulkCancelDetail struct {
	App       string             `json:"app,omitempty"`
	Workflow  string             `json:"workflow,omitempty"`
	Status    domain.RunStatus   `json:"status,omitempty"`
	RunType   domain.TriggerKind `json:"runType,omitempty"`
	Tags      map[string]string  `json:"tags,omitempty"`
	Reason    string             `json:"reason,omitempty"`
	Matched   int                `json:"matched"`
	Cancelled int                `json:"cancelled"`
	Skipped   int                `json:"skipped"`
	Failed    int                `json:"failed"`
	Capped    bool               `json:"capped"`
}

func actionDetail(v any) json.RawMessage {
	b, err := json.Marshal(v)
	if err != nil {
		return nil
	}
	return b
}

// record appends a control action to the audit log. It stamps id/namespace/actor/time
// and swallows a write failure (logging it) so the audit log can never fail the
// action it is recording - the action has already committed.
func (c *Controller) record(ctx context.Context, a domain.ControlAction) {
	a.ID = c.deps.IDGen.NewID()
	if a.NamespaceID == "" {
		a.NamespaceID = domain.NamespaceFromContext(ctx)
	}
	// A caller-set actor wins: the timeout sweep has no request context to read one
	// from, and an empty actor would read as an unattributed person.
	if a.Actor == "" {
		a.Actor = domain.ActorFromContext(ctx)
	}
	a.CreatedAt = c.deps.Clock.Now()
	if err := c.deps.Store.RecordControlAction(ctx, a); err != nil && c.deps.Log != nil {
		c.deps.Log.Warn("control audit record failed", "action", a.Action, "run", a.RunID, "err", err)
	}
}

// carriedSteps selects the steps to seed into a fork that resumes at boundary:
// every complete step whose index is below the boundary step's. ok is false when
// boundary is not a step of the run. steps is ordered (index, attempt), so the
// last complete row per name wins (a step that failed then succeeded carries its
// success); a name with no complete row is dropped and re-executes.
func carriedSteps(steps []domain.Step, boundary string) ([]domain.SeededStep, bool) {
	boundaryIdx, found := 0, false
	for _, s := range steps {
		if s.Name == boundary {
			boundaryIdx, found = s.Index, true
			break
		}
	}
	if !found {
		return nil, false
	}
	byName := make(map[string]domain.SeededStep)
	var order []string
	for _, s := range steps {
		if s.Index >= boundaryIdx || !s.Status.IsComplete() {
			continue
		}
		if _, seen := byName[s.Name]; !seen {
			order = append(order, s.Name)
		}
		byName[s.Name] = domain.SeededStep{
			Name: s.Name, Index: s.Index, Status: s.Status, Kind: s.Kind,
			Input: s.Input, Output: s.Output,
			StartedAt: s.StartedAt, EndedAt: s.EndedAt,
		}
	}
	out := make([]domain.SeededStep, 0, len(order))
	for _, n := range order {
		out = append(out, byName[n])
	}
	return out, true
}

func (c *Controller) enqueueNow(namespaceID, runID string) {
	c.deps.Queue.Enqueue(namespaceID, runID, c.deps.Clock.Now().Add(-time.Millisecond))
}
