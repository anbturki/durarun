package cronparse

import (
	"math"
	"time"

	"github.com/anbturki/durarun/internal/adapter/cronparse/robfigcron"
)

const (
	// GapHorizon is how far past `after` a gap scan reads fire times.
	GapHorizon = 8 * 24 * time.Hour
	// GapMaxFires bounds the scan: an every-minute expression holds 11,520 fires in the
	// horizon, so only an expression that fires about that often reaches the cap.
	GapMaxFires = 12_000
	// NoGap is the answer for an expression with fewer than two fires to compare.
	NoGap = time.Duration(math.MaxInt64)
	// wholeMinute is the least gap of a five-field expression: it has no seconds field,
	// so every fire lands on a whole minute of a zone whose offset is whole minutes, and
	// two distinct fires are at least a minute apart.
	wholeMinute = time.Minute
)

// MinGap is the smallest gap between consecutive fires of expr after `after`.
//
// An "@every d" is d after the parser's own rounding (to whole seconds, at least one).
// For a five-field expression a stopBelow of a minute or less answers a minute without a
// scan, since no gap is below a minute. Above that, a short bounded scan reads at most
// GapMaxFires fires within GapHorizon, stopping at the first gap below stopBelow. This
// is a put-time check that must stay cheap, so a scan that ends at the cap or the horizon
// answers the smallest gap it saw and a longer-range gap (a daylight-saving change weeks
// away) is left to the fire-time guard, which compares scheduled times.
func (Parser) MinGap(expr string, after time.Time, stopBelow time.Duration) (time.Duration, error) {
	sched, err := robfigcron.ParseStandard(expr)
	if err != nil {
		return 0, err
	}
	if every, isEvery := sched.(robfigcron.ConstantDelaySchedule); isEvery {
		return every.Delay, nil
	}
	if stopBelow <= wholeMinute {
		return wholeMinute, nil
	}
	return scanGap(sched, after, stopBelow), nil
}

func scanGap(sched robfigcron.Schedule, after time.Time, stopBelow time.Duration) time.Duration {
	end := after.Add(GapHorizon)
	previous := sched.Next(after)
	smallest := NoGap
	for range GapMaxFires {
		if previous.IsZero() {
			return smallest
		}
		next := sched.Next(previous)
		if next.IsZero() {
			return smallest
		}
		gap := next.Sub(previous)
		smallest = min(smallest, gap)
		if gap < stopBelow || next.After(end) {
			return smallest
		}
		previous = next
	}
	return smallest
}
