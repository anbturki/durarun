// Package schedules runs the schedules a namespace creates through the API: it computes each fire time, applies the overlap and missed-fire rules, and
// starts the schedule's runs as cron runs through the controller.
package schedules

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"time"

	"github.com/anbturki/durarun/domain"
)

// Store is the persistence schedules live in. The sql store satisfies it.
type Store interface {
	PutSchedule(ctx context.Context, sch domain.WorkflowSchedule, paused *bool, maxSchedules int) (domain.WorkflowSchedule, bool, error)
	GetSchedule(ctx context.Context, namespaceID, id string) (domain.WorkflowSchedule, error)
	DueSchedules(ctx context.Context, now time.Time, limit int) ([]domain.WorkflowSchedule, error)
	AdvanceSchedule(ctx context.Context, sch domain.WorkflowSchedule, next time.Time, fired *time.Time) (bool, error)
	ListRuns(ctx context.Context, opts domain.ListRunsOptions) ([]domain.Run, error)
}

// Starter starts and cancels runs. *control.Controller satisfies it.
type Starter interface {
	TriggerWorkflow(ctx context.Context, in domain.TriggerWorkflowInput) (domain.TriggerOutcome, error)
	Cancel(ctx context.Context, runID string) error
}

type Deps struct {
	Store   Store
	Starter Starter
	Cron    domain.CronParser
	// Namespaces reads each namespace's minimum schedule interval at fire time; nil
	// enforces the default.
	Namespaces domain.NamespaceReader
	Clock      domain.Clock
	Log        *slog.Logger
	Interval   time.Duration
	// StartGrace holds the first sweep after the engine starts, so workers have dialled
	// back in before the ticks missed while it was down are planned.
	StartGrace time.Duration
	// Reserved names the apps whose schedules only the embedder made: no caller fires
	// one, and a tick starts it on the embedder's path. Required.
	Reserved domain.ReservedApps
}

type Service struct{ deps Deps }

func New(d Deps) *Service {
	if d.Interval <= 0 {
		d.Interval = DefaultInterval
	}
	if d.Reserved == nil {
		panic("schedules: Deps.Reserved is required")
	}
	return &Service{deps: d}
}

const (
	DefaultInterval = time.Second
	dueBatch        = 100
	// activeRunsChecked bounds the overlap read: a schedule with more active runs than
	// this is already far past any overlap rule's intent.
	activeRunsChecked = 100
	// missedTickScan bounds the walk from an overdue fire time to now, so an expression
	// firing every second after a long outage cannot spin the sweep.
	missedTickScan = 10_000
	// skipTolerance is how late a tick under missedFire skip may still fire: the sweep's
	// own delay, not an outage.
	skipTolerance  = time.Minute
	timezonePrefix = "TZ="
	scheduledFor   = "scheduledFor"
)

// NeverFires is the next fire time of a schedule whose expression has none (robfigcron
// answers the zero time past its five-year horizon): far enough that it is never due,
// where the zero time would be due forever and first in every sweep.
var NeverFires = time.Date(9999, time.December, 31, 0, 0, 0, 0, time.UTC)

var (
	// ErrCron is an expression the parser refuses, one carrying its own zone, or one that
	// never fires.
	ErrCron = errors.New("schedules: cron expression invalid")
	// ErrTimezone is a zone that is not an IANA name.
	ErrTimezone = errors.New("schedules: time zone invalid")
)

// Expression is the parser's form of cron in timezone.
func Expression(cron, timezone string) string { return timezonePrefix + timezone + " " + cron }

// CheckExpression refuses a zone the engine cannot load, an expression it cannot parse,
// and one with no fire time after now.
func CheckExpression(parser domain.CronParser, cron, timezone string, now time.Time) error {
	_, err := NextFire(parser, cron, timezone, now)
	return err
}

// NextFire is the expression's first fire time after now, in timezone.
func NextFire(parser domain.CronParser, cron, timezone string, now time.Time) (time.Time, error) {
	if _, err := time.LoadLocation(timezone); err != nil {
		return time.Time{}, ErrTimezone
	}
	expr := Expression(cron, timezone)
	if strings.Contains(cron, timezonePrefix) || parser.Valid(expr) != nil {
		return time.Time{}, ErrCron
	}
	next, err := parser.Next(expr, now)
	if err != nil || next.IsZero() {
		return time.Time{}, ErrCron
	}
	return next, nil
}

// Check refuses a schedule Put would refuse for its expression, zone or interval, and
// writes nothing: a caller that changes other state first (a function trigger's runner and
// workflow) checks here, so a refusal leaves the engine as it was. It returns the first fire.
func (s *Service) Check(sch domain.WorkflowSchedule, limits domain.NamespaceLimits) (time.Time, error) {
	now := s.deps.Clock.Now()
	next, err := NextFire(s.deps.Cron, sch.Cron, sch.Timezone, now)
	if err != nil {
		return time.Time{}, err
	}
	err = domain.CheckScheduleInterval(s.deps.Cron, Expression(sch.Cron, sch.Timezone), limits.MinScheduleGap(), now)
	return next, err
}

// Put creates or replaces a schedule, its next fire computed from now; paused, when
// given, sets its pause (Store.PutSchedule). limits are the namespace's: its schedule
// cap, and the shortest gap the expression may fire at (domain.ScheduleIntervalError).
func (s *Service) Put(ctx context.Context, sch domain.WorkflowSchedule, paused *bool, limits domain.NamespaceLimits) (domain.WorkflowSchedule, bool, error) {
	next, err := s.Check(sch, limits)
	if err != nil {
		return domain.WorkflowSchedule{}, false, err
	}
	sch.NextFireAt = next
	return s.deps.Store.PutSchedule(ctx, sch, paused, limits.MaxSchedules)
}

// FireNow starts one run of the schedule now, whatever its next fire or pause, under its
// overlap rule; the answer is the run, or no run id when the rule skipped it.
func (s *Service) FireNow(ctx context.Context, namespaceID, id string) (domain.TriggerOutcome, error) {
	sch, err := s.deps.Store.GetSchedule(ctx, namespaceID, id)
	if err != nil {
		return domain.TriggerOutcome{}, err
	}
	if domain.AppReserved(s.deps.Reserved, sch.App) {
		return domain.TriggerOutcome{}, domain.ErrReservedApp
	}
	return s.fire(ctx, sch, s.deps.Clock.Now())
}

// Run sweeps due schedules until ctx ends, the first sweep after StartGrace. A tick claims
// its fire before starting the run, so a sweep before the workers reconnect would spend
// a catch-up tick on a start refused for want of a runner.
func (s *Service) Run(ctx context.Context) {
	select {
	case <-ctx.Done():
		return
	case <-time.After(s.deps.StartGrace):
	}
	ticker := time.NewTicker(s.deps.Interval)
	defer ticker.Stop()
	for {
		s.Sweep(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (s *Service) Sweep(ctx context.Context) {
	now := s.deps.Clock.Now()
	due, err := s.deps.Store.DueSchedules(ctx, now, dueBatch)
	if err != nil {
		s.deps.Log.Error("due schedules", "err", err)
		return
	}
	minimums := domain.NewSweepMinimums(s.deps.Namespaces)
	for _, sch := range due {
		minimum, err := minimums.Of(ctx, sch.NamespaceID)
		if err != nil {
			s.deps.Log.Warn("schedule skipped: minimum interval unread", "namespace", sch.NamespaceID, "err", err)
			continue
		}
		s.tick(ctx, sch, now, minimum)
	}
}

// tick claims the schedule's due fire and, unless paused or missed past its rule, fires it.
// The claim (AdvanceSchedule) commits before the run starts, so a tick fires at most
// once: a crash or a refused start between the two loses that tick, never doubles it.
// A tick that comes sooner than minimum after the schedule's last fire is claimed, not
// fired: a schedule made before the minimum existed stops costing runs, and its last fire
// stays put, so the next tick a full interval on fires.
func (s *Service) tick(ctx context.Context, sch domain.WorkflowSchedule, now time.Time, minimum time.Duration) {
	plan, err := PlanTick(s.deps.Cron, sch, now)
	if err != nil {
		s.deps.Log.Error("schedule plan", "schedule", sch.ID, "err", err)
		return
	}
	var fired *time.Time
	if plan.Fire && !sch.Paused && !firesTooSoon(sch, plan.ScheduledFor, minimum) {
		fired = &plan.ScheduledFor
	}
	claimed, err := s.deps.Store.AdvanceSchedule(ctx, sch, plan.Next, fired)
	if err != nil || !claimed || fired == nil {
		return
	}
	if _, err := s.fire(ctx, sch, plan.ScheduledFor); err != nil {
		s.deps.Log.Warn("schedule tick did not start a run", "schedule", sch.ID, "namespace", sch.NamespaceID, "err", err)
	}
}

// firesTooSoon reports a tick closer than minimum to the schedule's last fire. Both are
// scheduled times, so the sweep's own delay never shortens the gap.
func firesTooSoon(sch domain.WorkflowSchedule, scheduledFor time.Time, minimum time.Duration) bool {
	return sch.LastFiredAt != nil && scheduledFor.Sub(*sch.LastFiredAt) < minimum
}

// TickPlan is what a due schedule does now: fire for the tick ScheduledFor or not, and
// move to Next.
type TickPlan struct {
	Fire         bool
	ScheduledFor time.Time
	Next         time.Time
}

// PlanTick walks from the schedule's due fire time to the newest tick at or before now.
// One run fires at most, for that newest tick: under fire_once if it is within the
// catch-up window, under skip only if it is not late beyond the sweep's own delay. An
// expression with no tick ahead moves to NeverFires without firing.
func PlanTick(parser domain.CronParser, sch domain.WorkflowSchedule, now time.Time) (TickPlan, error) {
	if sch.NextFireAt.IsZero() {
		return TickPlan{Next: NeverFires}, nil
	}
	expr := Expression(sch.Cron, sch.Timezone)
	newest := sch.NextFireAt
	next, err := parser.Next(expr, newest)
	if err != nil {
		return TickPlan{}, err
	}
	for range missedTickScan {
		if next.IsZero() || next.After(now) {
			break
		}
		newest = next
		if next, err = parser.Next(expr, newest); err != nil {
			return TickPlan{}, err
		}
	}
	if next.IsZero() {
		next = NeverFires
	}
	window := sch.CatchUpWindow
	if sch.MissedFire == domain.MissedFireSkip {
		window = skipTolerance
	}
	return TickPlan{Fire: now.Sub(newest) <= window, ScheduledFor: newest, Next: next}, nil
}

func (s *Service) fire(ctx context.Context, sch domain.WorkflowSchedule, at time.Time) (domain.TriggerOutcome, error) {
	admitted, err := s.admitOverlap(ctx, sch)
	if err != nil || !admitted {
		return domain.TriggerOutcome{Workflow: sch.Workflow, App: sch.App, Skipped: true}, err
	}
	input, err := inputAt(sch.Input, at)
	if err != nil {
		return domain.TriggerOutcome{}, err
	}
	return s.deps.Starter.TriggerWorkflow(ctx, domain.TriggerWorkflowInput{
		NamespaceID: sch.NamespaceID, App: sch.App, Workflow: sch.Workflow, Input: input,
		Tags: map[string]string{domain.ScheduleTagKey: sch.ID}, Kind: domain.TriggerCron,
		Reserved: domain.AppReserved(s.deps.Reserved, sch.App),
	})
}

// admitOverlap applies the overlap rule against the schedule's runs still active.
func (s *Service) admitOverlap(ctx context.Context, sch domain.WorkflowSchedule) (bool, error) {
	if sch.Overlap == domain.ScheduleOverlapAllowAll {
		return true, nil
	}
	runs, err := s.deps.Store.ListRuns(ctx, domain.ListRunsOptions{
		NamespaceID: sch.NamespaceID, Tags: map[string]string{domain.ScheduleTagKey: sch.ID},
		Desc: true, Limit: activeRunsChecked,
	})
	if err != nil {
		return false, err
	}
	for _, run := range runs {
		if run.Status.IsTerminal() {
			continue
		}
		if sch.Overlap == domain.ScheduleOverlapSkip {
			return false, nil
		}
		if err := s.deps.Starter.Cancel(ctx, run.ID); err != nil && !errors.Is(err, domain.ErrRunTerminal) {
			return false, err
		}
	}
	return true, nil
}

// inputAt is the schedule's input object with the tick it fires for as scheduledFor.
func inputAt(input json.RawMessage, at time.Time) (json.RawMessage, error) {
	fields := map[string]json.RawMessage{}
	if len(input) > 0 {
		if err := json.Unmarshal(input, &fields); err != nil {
			return nil, err
		}
	}
	stamp, err := json.Marshal(at.UTC().Format(time.RFC3339))
	if err != nil {
		return nil, err
	}
	fields[scheduledFor] = stamp
	return json.Marshal(fields)
}
