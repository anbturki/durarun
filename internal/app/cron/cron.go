// Package cron turns due cron triggers into runs. A sweep claims each due
// trigger once (advancing its next fire time), then starts a run through the
// shared trigger path so a scheduled run is flow-controlled like any other.
// A tick whose workflow has no live capable runner is skipped, not fired: an
// orphaned schedule must not accumulate runs nothing can execute.
package cron

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/protocol"
)

const DefaultInterval = time.Second

// Dispatcher starts a run of def from a synthesized event request.
type Dispatcher interface {
	Trigger(ctx context.Context, namespaceID string, def domain.WorkflowDefinition, req protocol.EventRequest) error
}

// Store is the persistence the cron sweeper claims ticks through. The sql store satisfies it.
type Store interface {
	DueCronTriggers(ctx context.Context, asOf time.Time) ([]domain.DueCronTrigger, error)
	ClaimCronTick(ctx context.Context, triggerID string, firedAt, next, now time.Time) (bool, error)
	GetWorkflow(ctx context.Context, namespaceID, app, name string) (domain.WorkflowDefinition, error)
}

type Deps struct {
	Store Store
	// Runners answers whether any live runner registered the workflow a due trigger
	// fires. It is the same predicate dispatch resolves against, so a schedule cannot
	// create a run that dispatch would then have to park.
	Runners domain.RunnerRegistry
	Cron    domain.CronParser
	// Namespaces reads each namespace's minimum schedule interval at fire time; nil
	// enforces the default.
	Namespaces domain.NamespaceReader
	Dispatcher Dispatcher
	Clock      domain.Clock
	Log        *slog.Logger
	Interval   time.Duration
}

type Sweeper struct{ deps Deps }

func New(d Deps) *Sweeper {
	if d.Interval <= 0 {
		d.Interval = DefaultInterval
	}
	return &Sweeper{deps: d}
}

func (s *Sweeper) Run(ctx context.Context) {
	ticker := time.NewTicker(s.deps.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.Sweep(ctx)
		}
	}
}

func (s *Sweeper) Sweep(ctx context.Context) {
	now := s.deps.Clock.Now()
	due, err := s.deps.Store.DueCronTriggers(ctx, now)
	if err != nil {
		s.deps.Log.Error("cron due poll", "err", err)
		return
	}
	minimums := domain.NewSweepMinimums(s.deps.Namespaces)
	for _, t := range due {
		minimum, err := minimums.Of(ctx, t.NamespaceID)
		if err != nil {
			s.deps.Log.Warn("cron skipped: minimum schedule interval unread", "namespace", t.NamespaceID, "err", err)
			continue
		}
		s.fire(ctx, t, now, minimum)
	}
}

// firesTooSoon reports a tick scheduled closer than minimum to the trigger's last fired
// tick. Both are scheduled times, so a late sweep never shortens the gap.
func firesTooSoon(t domain.DueCronTrigger, minimum time.Duration) bool {
	return t.LastFiredAt != nil && t.NextFireAt.Sub(*t.LastFiredAt) < minimum
}

// fire claims one tick and starts its run. The claim advances next_fire_at to
// the next tick after now (skip-and-forward: a downtime that missed several
// ticks collapses to one run), guarded on the fire time this sweep saw so only
// one caller wins. The same claim stamps last_fired_at with the tick's scheduled time,
// so a sweep that stops claiming ticks (not a tick that fires and finds nothing to do -
// that stays silent by design) shows up as a stale schedule on the read side. Claim and
// run share a detached context so an interrupted shutdown still yields the run for a
// claimed tick.
//
// A tick under the minimum is claimed but not fired, and the claim keeps the trigger's
// last fire as it was, so the tick a full interval on fires.
func (s *Sweeper) fire(ctx context.Context, t domain.DueCronTrigger, asOf time.Time, minimum time.Duration) {
	workCtx := context.WithoutCancel(ctx)
	claimed, tooSoon := s.claim(workCtx, t, asOf, minimum)
	if !claimed {
		return
	}
	if tooSoon {
		s.deps.Log.Info("cron skipped: sooner than the namespace's minimum schedule interval",
			"workflow", t.WorkflowName, "app", t.App, "namespace", t.NamespaceID, "cron", t.CronExpr)
		return
	}
	s.start(workCtx, t)
}

// claim advances the trigger past this tick: claimed is false when the advance failed or
// another caller won it, tooSoon when the tick must not fire.
func (s *Sweeper) claim(ctx context.Context, t domain.DueCronTrigger, asOf time.Time, minimum time.Duration) (claimed, tooSoon bool) {
	next, err := s.deps.Cron.Next(t.CronExpr, asOf)
	if err != nil {
		s.deps.Log.Error("cron next", "workflow", t.WorkflowName, "cron", t.CronExpr, "err", err)
		return false, false
	}
	tooSoon = firesTooSoon(t, minimum)
	stamp := t.NextFireAt
	if tooSoon {
		stamp = *t.LastFiredAt
	}
	claimed, err = s.deps.Store.ClaimCronTick(ctx, t.ID, t.NextFireAt, next, stamp)
	if err != nil {
		s.deps.Log.Error("cron claim", "workflow", t.WorkflowName, "err", err)
		return false, false
	}
	return claimed, tooSoon
}

// start runs a claimed tick's workflow.
func (s *Sweeper) start(workCtx context.Context, t domain.DueCronTrigger) {
	// An orphaned schedule (its runner is gone, or no longer serves the workflow) would
	// otherwise fire runs forever that nothing can execute. The tick has already
	// skip-and-forwarded, so the schedule stays intact and resumes on its next tick once
	// a capable runner returns - no backlog, no orphan run.
	capable, err := s.deps.Runners.HasCapableRunner(workCtx, t.NamespaceID, t.App, t.WorkflowName)
	if err != nil {
		s.deps.Log.Error("cron capability check", "workflow", t.WorkflowName, "err", err)
		return
	}
	if !capable {
		s.deps.Log.Info("cron skipped: no live runner registered for the workflow",
			"workflow", t.WorkflowName, "app", t.App, "namespace", t.NamespaceID, "cron", t.CronExpr)
		return
	}
	def, err := s.deps.Store.GetWorkflow(workCtx, t.NamespaceID, t.App, t.WorkflowName)
	if err != nil {
		s.deps.Log.Error("cron load workflow", "workflow", t.WorkflowName, "err", err)
		return
	}
	req := protocol.EventRequest{Name: t.CronExpr, App: t.App, Data: schedulePayload(t.CronExpr, t.NextFireAt)}
	switch err := s.deps.Dispatcher.Trigger(workCtx, t.NamespaceID, def, req); {
	case errors.Is(err, domain.ErrNamespaceSuspended), errors.Is(err, domain.ErrDatabaseReadOnly):
		// Expected, not a fault: the tick already skip-and-forwarded, so a
		// suspended namespace's cron resumes on the next tick once it is unsuspended.
		s.deps.Log.Info("cron skipped: namespace suspended", "workflow", t.WorkflowName, "namespace", t.NamespaceID)
	case errors.Is(err, domain.ErrQueuedRunLimitReached):
		s.deps.Log.Info("cron skipped: queued runs at the namespace's limit", "workflow", t.WorkflowName, "namespace", t.NamespaceID)
	case err != nil:
		s.deps.Log.Error("cron trigger", "workflow", t.WorkflowName, "err", err)
	}
}

// schedulePayload is the cron run's deterministic input: the schedule and the
// instant it fired for. Persisted at run creation so replay never recomputes it.
func schedulePayload(expr string, scheduledFor time.Time) json.RawMessage {
	b, _ := json.Marshal(map[string]string{"cron": expr, "scheduledFor": scheduledFor.UTC().Format(time.RFC3339)})
	return b
}
