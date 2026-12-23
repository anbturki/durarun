// Package ingest is the event bus: it routes an inbound event to the runs
// waiting on it and fans it out to every workflow whose triggers match.
package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/app/runevents"
	"github.com/anbturki/durarun/internal/metrics"
	"github.com/anbturki/durarun/internal/tracing"
	"github.com/anbturki/durarun/protocol"
)

// immediateOffset is subtracted from now to produce a past-due timestamp,
// causing the queue to deliver the run on the next poll cycle.
const immediateOffset = time.Millisecond

// Store is the persistence the ingest path writes an event through: it records the
// event, wakes any waiters, matches triggers, and applies the flow-control gates
// (dedupe, debounce, batch, singleton) before a run is created. The sql store
// satisfies it.
type Store interface {
	PersistEvent(ctx context.Context, e domain.EventRecord) error
	WakeEventWaiters(ctx context.Context, namespaceID, eventName string, data []byte, match domain.EventMatchFunc) ([]string, error)
	CompleteWaitFromRetained(ctx context.Context, pw domain.ParkedWait, since time.Time, match domain.RetainedEventMatchFunc) (woke bool, err error)
	MatchEventTriggers(ctx context.Context, namespaceID, eventName string) ([]domain.EventTriggerMatch, error)
	NamespaceSuspended(ctx context.Context, namespaceID string) (bool, error)
	QueuedRunsFull(ctx context.Context, namespaceID string, now time.Time) (bool, error)
	CreateRun(ctx context.Context, in domain.CreateRunInput) (domain.Run, error)
	CancelRun(ctx context.Context, runID string) error
	GetRun(ctx context.Context, runID string) (domain.Run, error)
	HasEventSubscribers(ctx context.Context, namespaceID, eventName string) (bool, error)
	ClaimDedupe(ctx context.Context, scope, key string, expiresAt, now time.Time) (bool, error)
	ReleaseDedupe(ctx context.Context, scope, key string) error
	UpsertDebounce(ctx context.Context, p domain.DebouncePending) error
	AppendBatch(ctx context.Context, item domain.BatchItem) error
	ActiveSingletonRuns(ctx context.Context, namespaceID, workflow, key string) ([]string, error)
}

type Deps struct {
	Store     Store
	Queue     domain.Queue
	Limiter   domain.Limiter
	Filter    domain.EventFilter
	Publisher domain.EventPublisher
	IDGen     domain.IDGen
	Clock     domain.Clock
	Log       *slog.Logger
	Metrics   *metrics.Recorder
	// EventLookback bounds how far before a waitForEvent park ResolveParkedWait
	// looks back for an already-arrived matching event. Non-positive takes
	// domain.DefaultEventLookbackWindow.
	EventLookback time.Duration
	// Reserved names the apps whose workflows start only on reserved events, but where
	// it says a caller's event may start one. Required.
	Reserved domain.ReservedApps
}

type Ingestor struct {
	deps      Deps
	unmatched unmatchedTally
	runEvents *runevents.Publisher
}

func New(d Deps) *Ingestor {
	if d.Reserved == nil {
		panic("ingest: Deps.Reserved is required")
	}
	i := &Ingestor{deps: d}
	i.runEvents = runevents.New(d.Store, i, d.Log)
	return i
}

// Result reports what an event did: Woke is the number of waiting runs it
// resumed (waitForEvent broadcast); Triggered is the per-workflow fan-out. The
// top-level outcome flags mirror the first triggered workflow (sorted by name)
// so a single-match event reads as one outcome.
type Result struct {
	RunID string
	// EventID is the id of the event this ingest emitted, empty when the request was
	// deduped (no event was created). It lets a caller pivot from an ingest to the event
	// it became, and from there to the runs it woke.
	EventID   string
	Woke      int
	Skipped   bool
	Dropped   bool
	Debounced bool
	Batched   bool
	Deduped   bool
	// Suspended: in-flight waiters were still woken, but no new run was fanned out.
	Suspended bool
	Triggered []domain.TriggerOutcome
}

// withFirstMatchMirrored copies the first fanned-out workflow's outcome onto the
// top-level fields so a single-match event reads as one outcome.
func (r Result) withFirstMatchMirrored() Result {
	if len(r.Triggered) == 0 {
		return r
	}
	first := r.Triggered[0]
	r.RunID = first.RunID
	r.Skipped = first.Skipped
	r.Dropped = first.Dropped
	r.Debounced = first.Debounced
	r.Batched = first.Batched
	r.Deduped = first.Deduped
	return r
}

// Ingest is the event bus: an event first resumes every run waiting on its name
// (broadcast), then fans out to every workflow with a matching event trigger
// whose CEL filter passes - one run per workflow even if several of its triggers
// match. An event matching neither a waiter nor a trigger is a fire-and-forget
// no-op (an awaited event name need not be a workflow).
func (i *Ingestor) Ingest(ctx context.Context, namespaceID string, req protocol.EventRequest) (Result, error) {
	return i.ingest(domain.ContextWithNamespace(ctx, namespaceID), namespaceID, req, domain.EventSourceAPI, 0)
}

// IngestFrom is Ingest for an event the engine pulled in itself, so what is recorded as
// its provenance is the transport it actually arrived on rather than the API it never
// touched. It is additive: Ingest keeps stamping EventSourceAPI for every caller that
// reaches the engine over one.
func (i *Ingestor) IngestFrom(ctx context.Context, namespaceID string, req protocol.EventRequest, source domain.EventSource) (Result, error) {
	return i.ingest(domain.ContextWithNamespace(ctx, namespaceID), namespaceID, req, source, 0)
}

// ingest is the shared body for API and emitted events; source records which.
// depth is the causal depth carried onto triggered runs (0 for API/cron origins,
// the emitting run's depth + 1 for emit) so the orchestrator bounds emit cycles.
func (i *Ingestor) ingest(ctx context.Context, namespaceID string, req protocol.EventRequest, source domain.EventSource, depth int) (Result, error) {
	// Reject before any store write: a field that fails here would otherwise be bound
	// by ClaimDedupe, WakeEventWaiters, MatchEventTriggers, CreateRun or PersistEvent
	// and fail deep in the store with an unmapped 500.
	if err := validateEventRequest(req); err != nil {
		return Result{}, err
	}
	i.deps.Metrics.EventReceived(ctx)

	// A claim is taken before the work it protects, so every path that gives up after
	// taking one has to give it back. Left held, it reserves the id for work nobody did:
	// the next attempt at the identical request is told it was already handled, and a
	// transport that retries on its own - a webhook sender re-posting the same delivery -
	// reads that answer as success and moves past it. The record is then lost with a
	// success-shaped audit trail, which is worse than the fault that caused it.
	claimed := false
	if req.DedupeID != "" {
		now := i.deps.Clock.Now()
		fresh, err := i.deps.Store.ClaimDedupe(ctx, eventDedupeScope(namespaceID, req.App), req.DedupeID, now.Add(domain.DefaultDedupeWindow), now)
		if err != nil {
			return Result{}, err
		}
		if !fresh {
			return Result{Deduped: true}, nil
		}
		claimed = true
	}
	abandon := func() {
		if !claimed {
			return
		}
		if err := i.deps.Store.ReleaseDedupe(ctx, eventDedupeScope(namespaceID, req.App), req.DedupeID); err != nil {
			i.deps.Log.Error("releasing an unused dedupe claim failed, so a retry of this"+
				" event will be reported as already handled",
				"event", req.Name, "app", req.App, "dedupeId", req.DedupeID, "err", err)
		}
	}

	// Allocated before fan-out so every triggered run can stamp the same event id.
	eventID := i.deps.IDGen.NewID()

	woken, err := i.deps.Store.WakeEventWaiters(ctx, namespaceID, req.Name, req.Data, i.eventMatcher(req))
	if err != nil {
		abandon()
		return Result{}, err
	}
	for _, runID := range woken {
		i.enqueueNow(namespaceID, runID)
	}

	// A suspended namespace still resumes its in-flight waiters (above) but starts no
	// new run, so the gate sits between the wake and the fan-out.
	suspended, err := i.deps.Store.NamespaceSuspended(ctx, namespaceID)
	if err != nil {
		abandon()
		return Result{}, err
	}
	if suspended {
		res := Result{Woke: len(woken), Suspended: true, EventID: eventID}
		i.record(ctx, namespaceID, eventID, req, source, res)
		return res, nil
	}

	triggered, err := i.fanOut(ctx, namespaceID, eventID, req, depth)
	if err != nil {
		abandon()
		return Result{}, err
	}
	if len(triggered) == 0 && len(woken) == 0 {
		i.unmatched.report(i.deps.Log, i.deps.Clock.Now(), req)
	}
	res := Result{Woke: len(woken), Triggered: triggered}.withFirstMatchMirrored()
	res.EventID = eventID
	i.record(ctx, namespaceID, eventID, req, source, res)
	return res, nil
}

// record persists the event and publishes it to live subscribers. A log-write
// failure must not fail event delivery: the runs are already committed, so the
// error is logged rather than returned.
func (i *Ingestor) record(ctx context.Context, namespaceID, eventID string, req protocol.EventRequest, source domain.EventSource, res Result) {
	ev := domain.EventRecord{
		ID:          eventID,
		Name:        req.Name,
		NamespaceID: namespaceID,
		App:         req.App,
		Runner:      req.Runner,
		Source:      source,
		Data:        req.Data,
		ReceivedAt:  i.deps.Clock.Now(),
		Woke:        res.Woke,
		Triggered:   res.Triggered,
	}
	if err := i.deps.Store.PersistEvent(ctx, ev); err != nil {
		i.deps.Log.Error("persist event to log", "event", req.Name, "app", req.App, "err", err)
	}
	i.deps.Publisher.Publish(ev)
}

// eventMatcher builds the wake predicate WakeEventWaiters applies to a waiter's
// stored CEL filter, evaluated against this event with the same Filter port the
// trigger fan-out uses (one CEL dialect, no second one).
func (i *Ingestor) eventMatcher(req protocol.EventRequest) domain.EventMatchFunc {
	return func(ifExpr string) (bool, error) {
		return i.evalWaiterFilter(req.Name, ifExpr, req.Data), nil
	}
}

// evalWaiterFilter reports whether a waiter's stored CEL predicate accepts an
// event payload. A bad predicate is logged and treated as no-match so it neither
// blocks other waiters nor fails delivery - the same skip-on-error stance as the
// trigger fan-out; the waiter matures at its timeout instead.
func (i *Ingestor) evalWaiterFilter(eventName, ifExpr string, data []byte) bool {
	pass, err := i.deps.Filter.Eval(ifExpr, eventName, data)
	if err != nil {
		i.deps.Log.Warn("waitForEvent filter eval failed; not waking waiter",
			"event", eventName, "err", err)
		return false
	}
	return pass
}

// ResolveParkedWait closes the dispatch-then-park race: called right after a run
// parks on waitForEvent, it wakes the run immediately if a matching event already
// arrived within the lookback window and not before the run itself started. It
// reuses the same CEL correlation and status='waiting' completion guard as the live
// wake path, so a park-time match and a concurrent live event can never both wake
// the run. Returns whether the step was completed.
func (i *Ingestor) ResolveParkedWait(ctx context.Context, pw domain.ParkedWait) (bool, error) {
	since := laterOf(pw.RunStartedAt, i.deps.Clock.Now().Add(-i.eventLookback()))
	return i.deps.Store.CompleteWaitFromRetained(ctx, pw, since, func(data json.RawMessage) (bool, error) {
		return i.evalWaiterFilter(pw.EventName, pw.EventIf, data), nil
	})
}

func (i *Ingestor) eventLookback() time.Duration {
	if i.deps.EventLookback > 0 {
		return i.deps.EventLookback
	}
	return domain.DefaultEventLookbackWindow
}

func laterOf(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

// fanOut runs every workflow whose event trigger matches req and whose CEL
// filter passes - at most one run per workflow even if several of its triggers
// match - returning the outcomes sorted by workflow name.
func (i *Ingestor) fanOut(ctx context.Context, namespaceID, eventID string, req protocol.EventRequest, depth int) ([]domain.TriggerOutcome, error) {
	matches, err := i.deps.Store.MatchEventTriggers(ctx, namespaceID, req.Name)
	if err != nil {
		return nil, err
	}
	var triggered []domain.TriggerOutcome
	fired := map[string]bool{}
	for _, m := range matches {
		// An addressed event (TargetApp set) fans out only to that app; an
		// unaddressed event broadcasts to every matching app in the namespace.
		if req.TargetApp != "" && m.Workflow.App != req.TargetApp {
			continue
		}
		if i.reservedFrom(m.Workflow, req.Name) {
			continue
		}
		key := m.Workflow.App + "\x00" + m.Workflow.Name
		if fired[key] {
			continue
		}
		pass, err := i.deps.Filter.Eval(m.If, req.Name, req.Data)
		if err != nil {
			i.deps.Log.Warn("event filter eval failed; skipping match",
				"workflow", m.Workflow.Name, "event", req.Name, "err", err)
			continue
		}
		if !pass {
			continue
		}
		fired[key] = true
		t, err := i.triggerUnlessFull(ctx, namespaceID, eventID, m.Workflow, req, depth)
		if err != nil {
			return nil, err
		}
		i.deps.Metrics.TriggerOutcome(ctx, t.Workflow, t.App, t.Kind())
		triggered = append(triggered, t)
	}
	sort.Slice(triggered, func(a, b int) bool { return triggered[a].Workflow < triggered[b].Workflow })
	return triggered, nil
}

// triggerUnlessFull drops the workflow's run while the namespace holds its maxQueuedRuns,
// before any flow-control gate takes a claim or a token.
func (i *Ingestor) triggerUnlessFull(ctx context.Context, namespaceID, eventID string, def domain.WorkflowDefinition, req protocol.EventRequest, depth int) (domain.TriggerOutcome, error) {
	full, err := i.deps.Store.QueuedRunsFull(ctx, namespaceID, i.deps.Clock.Now())
	if err != nil {
		return domain.TriggerOutcome{}, err
	}
	if full {
		return domain.TriggerOutcome{Workflow: def.Name, App: def.App, Dropped: true}, nil
	}
	return i.trigger(ctx, namespaceID, eventID, def, req, domain.TriggerEvent, depth, domain.RunStart{})
}

// TriggerAs starts a run of def from req with the given origin kind, routing through
// the workflow's flow-control gates. It is the shared entry the cron sweeper and a
// manual trigger both use so a run is gated identically regardless of what started it.
// start delays the run and sets the latest it may begin; zero starts it now.
func (i *Ingestor) TriggerAs(ctx context.Context, namespaceID string, def domain.WorkflowDefinition, req protocol.EventRequest, kind domain.TriggerKind, start domain.RunStart) (domain.TriggerOutcome, error) {
	ctx = domain.ContextWithNamespace(ctx, namespaceID)
	suspended, err := i.deps.Store.NamespaceSuspended(ctx, namespaceID)
	if err != nil {
		return domain.TriggerOutcome{}, err
	}
	if suspended {
		return domain.TriggerOutcome{}, i.suspendedReason(ctx, namespaceID)
	}
	full, err := i.deps.Store.QueuedRunsFull(ctx, namespaceID, i.deps.Clock.Now())
	if err != nil {
		return domain.TriggerOutcome{}, err
	}
	if full {
		return domain.TriggerOutcome{}, domain.ErrQueuedRunLimitReached
	}
	// A cron or manual firing is not a logged event, so the run carries no source event id.
	t, err := i.trigger(ctx, namespaceID, "", def, req, kind, 0, start)
	if err != nil {
		return domain.TriggerOutcome{}, err
	}
	i.deps.Metrics.TriggerOutcome(ctx, t.Workflow, t.App, t.Kind())
	return t, nil
}

// Trigger is TriggerAs fixed to domain.TriggerCron, preserving cron.Dispatcher's
// existing call shape (the sweeper only needs the error; it never reads the outcome).
func (i *Ingestor) Trigger(ctx context.Context, namespaceID string, def domain.WorkflowDefinition, req protocol.EventRequest) error {
	_, err := i.TriggerAs(ctx, namespaceID, def, req, domain.TriggerCron, domain.RunStart{})
	return err
}

// trigger applies the per-workflow gates (idempotency, debounce, batch, rateLimit),
// then hands off to startRun. Gates are scoped by the workflow name; the run records
// req.Name as its triggering event name. Any gate may short-circuit.
func (i *Ingestor) trigger(ctx context.Context, namespaceID, eventID string, def domain.WorkflowDefinition, req protocol.EventRequest, kind domain.TriggerKind, depth int, start domain.RunStart) (domain.TriggerOutcome, error) {
	res := domain.TriggerOutcome{Workflow: def.Name, App: def.App}
	if id := def.Flow.Idempotency; id != nil {
		now := i.deps.Clock.Now()
		fresh, err := i.deps.Store.ClaimDedupe(ctx, workflowDedupeScope(namespaceID, def.App, def.Name),
			domain.DeriveKey(req.Data, id.Key), now.Add(id.Period), now)
		if err != nil {
			return domain.TriggerOutcome{}, err
		}
		if !fresh {
			res.Deduped = true
			return res, nil
		}
	}

	if db := def.Flow.Debounce; db != nil {
		err := i.deps.Store.UpsertDebounce(ctx, domain.DebouncePending{
			Workflow:    def.Name,
			Key:         domain.DeriveKey(req.Data, db.Key),
			NamespaceID: namespaceID,
			App:         def.App,
			Runner:      req.Runner,
			Input:       req.Data,
			FireAt:      i.deps.Clock.Now().Add(db.Period),
		})
		if err != nil {
			return domain.TriggerOutcome{}, err
		}
		res.Debounced = true
		return res, nil
	}

	if b := def.Flow.Batch; b != nil {
		err := i.deps.Store.AppendBatch(ctx, domain.BatchItem{
			ID:          i.deps.IDGen.NewID(),
			Workflow:    def.Name,
			Key:         domain.DeriveKey(req.Data, b.Key),
			NamespaceID: namespaceID,
			App:         def.App,
			Runner:      req.Runner,
			Input:       req.Data,
		})
		if err != nil {
			return domain.TriggerOutcome{}, err
		}
		res.Batched = true
		return res, nil
	}

	if rl := def.Flow.RateLimit; rl != nil {
		admitted, err := i.deps.Limiter.Allow(ctx, domain.LimitKey(domain.RateLimitControl, def.Name, domain.DeriveKey(req.Data, rl.Key)), rl.Limit, rl.Per)
		if err != nil {
			return domain.TriggerOutcome{}, err
		}
		if !admitted {
			res.Dropped = true
			return res, nil
		}
	}

	return i.startRun(ctx, namespaceID, eventID, def, req, kind, depth, start)
}

// startRun snapshots the concurrency policy, applies the singleton admission
// gate, then creates and enqueues the run (throttle/priority shape its due time).
// depth is the run's causal depth, carried so the orchestrator can bound emit cycles.
func (i *Ingestor) startRun(ctx context.Context, namespaceID, eventID string, def domain.WorkflowDefinition, req protocol.EventRequest, kind domain.TriggerKind, depth int, start domain.RunStart) (domain.TriggerOutcome, error) {
	res := domain.TriggerOutcome{Workflow: def.Name, App: def.App}
	in := domain.CreateRunInput{
		ID:            i.deps.IDGen.NewID(),
		WorkflowName:  def.Name,
		EventName:     req.Name,
		SourceEventID: eventID,
		TriggerKind:   kind,
		NamespaceID:   namespaceID,
		App:           def.App,
		Input:         req.Data,
		Runner:        req.Runner,
		Depth:         depth,
		// A caller-supplied conversation id passes through verbatim; absent, the run
		// falls back to its own id at creation (runDefaults).
		Session: req.Session,
		// The event's tags attach to every run it triggers (already validated at the
		// ingest edge). A run this event fans out to slices by the tenant's dimensions.
		Tags: req.Tags,
		// The run trace links back to the triggering event's span (cross-ingest, so
		// correlated by link not parent). Empty for cron (no active span in ctx).
		LinkTraceparent: tracing.Traceparent(ctx),
		ExpiresAt:       start.ExpiresAt,
	}
	if c := def.Flow.Concurrency; c != nil {
		in.ConcurrencyKey = domain.DeriveKey(req.Data, c.Key)
		in.ConcurrencyLimit = c.Limit
	}
	if sg := def.Flow.Singleton; sg != nil {
		in.SingletonKey = domain.DeriveKey(req.Data, sg.Key)
		admitted, err := i.admitSingleton(ctx, namespaceID, def.Name, in.SingletonKey, sg.Mode)
		if err != nil {
			return domain.TriggerOutcome{}, err
		}
		if !admitted {
			res.Skipped = true
			return res, nil
		}
	}
	runAfter, err := i.startAt(ctx, def, req)
	if err != nil {
		return domain.TriggerOutcome{}, err
	}
	if start.After.After(runAfter) {
		runAfter = start.After
	}
	if start.ExpiresAt != nil && start.ExpiresAt.Before(runAfter) {
		runAfter = *start.ExpiresAt
	}
	in.RunAfter = &runAfter
	run, err := i.deps.Store.CreateRun(ctx, in)
	if err != nil {
		return domain.TriggerOutcome{}, err
	}
	i.deps.Queue.Enqueue(run.NamespaceID, run.ID, runAfter)
	res.RunID = run.ID
	return res, nil
}

// startAt is the run's due time: immediate, unless a throttle policy spreads it
// into the future, less any priority shift that pulls it earlier in the queue.
func (i *Ingestor) startAt(ctx context.Context, def domain.WorkflowDefinition, req protocol.EventRequest) (time.Time, error) {
	now := i.deps.Clock.Now()
	due := now.Add(-immediateOffset)
	var spread time.Duration
	if th := def.Flow.Throttle; th != nil {
		delay, err := i.deps.Limiter.Reserve(ctx, domain.LimitKey(domain.ThrottleControl, def.Name, domain.DeriveKey(req.Data, th.Key)), th.Limit, 1, th.Per)
		if err != nil {
			return time.Time{}, err
		}
		if delay > spread {
			spread = delay
		}
	}
	if spread > 0 {
		due = now.Add(spread)
	}
	if p := def.Flow.Priority; p != nil {
		due = due.Add(-p.Shift)
	}
	return due, nil
}

func (i *Ingestor) admitSingleton(ctx context.Context, namespaceID, workflow, key, mode string) (bool, error) {
	active, err := i.deps.Store.ActiveSingletonRuns(ctx, namespaceID, workflow, key)
	if err != nil {
		return false, err
	}
	if len(active) == 0 {
		return true, nil
	}
	switch mode {
	case domain.SingletonSkip:
		return false, nil
	case domain.SingletonCancel, "":
		for _, id := range active {
			if err := i.cancelDisplaced(ctx, id); err != nil {
				return false, err
			}
		}
		return true, nil
	default:
		return false, fmt.Errorf("unknown singleton mode %q", mode)
	}
}

func (i *Ingestor) cancelDisplaced(ctx context.Context, runID string) error {
	err := i.deps.Store.CancelRun(ctx, runID)
	// A run that raced to a terminal state between the check and cancel is fine.
	if errors.Is(err, domain.ErrRunTerminal) || errors.Is(err, domain.ErrRunNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	run, err := i.deps.Store.GetRun(ctx, runID)
	if err != nil {
		if i.deps.Log != nil {
			i.deps.Log.Warn("run events: load cancelled run failed", "run", runID, "err", err)
		}
		return nil
	}
	i.runEvents.Finished(ctx, run, domain.RunCancelled, "")
	return nil
}

func (i *Ingestor) enqueueNow(namespaceID, runID string) {
	i.deps.Queue.Enqueue(namespaceID, runID, i.deps.Clock.Now().Add(-immediateOffset))
}

func (i *Ingestor) Emit(ctx context.Context, namespaceID string, req protocol.EventRequest, depth int) error {
	_, err := i.ingest(domain.ContextWithNamespace(ctx, namespaceID), namespaceID, req, domain.EventSourceEmit, depth)
	return err
}

// reservedFrom reports whether event may not start workflow: a reserved app's workflow
// starts on a reserved event, or on a caller's where the reserved apps allow it.
func (i *Ingestor) reservedFrom(workflow domain.WorkflowDefinition, event string) bool {
	reserved := i.deps.Reserved
	if !domain.AppReserved(reserved, workflow.App) || domain.EventNameReserved(event) {
		return false
	}
	return !reserved.CallerEventStarts(workflow.App, workflow.Name)
}
