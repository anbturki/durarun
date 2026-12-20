package domain

import "time"

// StaleAfterMissedTicks is how many consecutive scheduled ticks a cron trigger may
// pass without a claim before IsScheduleStale reports it stale. 1 would flag on
// ordinary sweep-interval/DB-write jitter; 2 tolerates one and still catches a sweep
// that has actually stopped.
//
// This is a derived threshold, not a stored missed-tick counter: a counter needs its
// own increment-on-miss logic (another place to drift from the truth), where a
// comparison against the existing cron cadence needs nothing new to maintain.
const StaleAfterMissedTicks = 2

// IsScheduleStale reports whether cronExpr implies StaleAfterMissedTicks ticks have
// already fully passed since baseline (a schedule's LastFiredAt, or its workflow's
// RegisteredAt when it has never fired) without one being claimed.
//
// A tick counts as missed only once now is strictly past it - the tick due exactly
// at now may still fire this instant, so it is not yet evidence of anything.
func IsScheduleStale(parser CronParser, cronExpr string, baseline, now time.Time) (bool, error) {
	t := baseline
	for i := 0; i < StaleAfterMissedTicks; i++ {
		next, err := parser.Next(cronExpr, t)
		if err != nil {
			return false, err
		}
		if !next.Before(now) {
			return false, nil
		}
		t = next
	}
	return true, nil
}
