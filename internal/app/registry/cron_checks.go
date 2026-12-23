package registry

import (
	"fmt"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/protocol"
)

// cronChecks holds what one Register call's cron triggers share: the namespace's minimum
// schedule interval and schedule cap, and the expressions already checked, so a request
// that repeats an expression pays for its interval check once.
type cronChecks struct {
	now          time.Time
	minimum      time.Duration
	maxSchedules int
	count        int
	checked      map[string]struct{}
}

func newCronChecks(limits domain.NamespaceLimits, now time.Time) *cronChecks {
	return &cronChecks{now: now, minimum: limits.MinScheduleGap(), maxSchedules: limits.MaxSchedules, checked: make(map[string]struct{})}
}

// admit counts a cron trigger against the schedule cap (0 is no cap, as for a schedule)
// and refuses one that fires sooner than the minimum.
func (c *cronChecks) admit(parser domain.CronParser, expr string) error {
	c.count++
	if c.maxSchedules > 0 && c.count > c.maxSchedules {
		return domain.ErrScheduleLimitReached
	}
	if _, done := c.checked[expr]; done {
		return nil
	}
	if err := domain.CheckScheduleInterval(parser, expr, c.minimum, c.now); err != nil {
		return err
	}
	c.checked[expr] = struct{}{}
	return nil
}

// cronTrigger validates and maps one cron trigger of workflow.
func (r *Registrar) cronTrigger(workflow string, t protocol.Trigger, crons *cronChecks) (domain.Trigger, error) {
	if err := r.deps.Cron.Valid(t.Cron); err != nil {
		return domain.Trigger{}, fmt.Errorf("%w: workflow %q cron %q: %w", ErrCronInvalid, workflow, t.Cron, err)
	}
	next, err := r.deps.Cron.Next(t.Cron, crons.now)
	if err != nil || next.IsZero() {
		return domain.Trigger{}, fmt.Errorf("%w: workflow %q cron %q never fires", ErrCronInvalid, workflow, t.Cron)
	}
	if err := crons.admit(r.deps.Cron, t.Cron); err != nil {
		return domain.Trigger{}, err
	}
	// runOnStart fires once immediately on registration: seed next_fire_at at
	// now so the cron sweeper claims it on the next tick, then advances to the
	// real schedule. The claim is atomic (ClaimCronTick), so a fleet registering
	// concurrently still fires exactly once.
	if t.RunOnStart {
		next = crons.now
	}
	return domain.Trigger{Kind: domain.TriggerCron, CronExpr: t.Cron, NextFireAt: next}, nil
}
