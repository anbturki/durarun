package domain

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// DefaultMinScheduleInterval is the minimum a namespace without its own limit gets
// (workflows.min_schedule_interval_seconds, 60).
const DefaultMinScheduleInterval = time.Minute

// ScheduleIntervalError refuses a schedule or cron trigger that fires, or may fire, sooner
// than Minimum after its previous fire.
type ScheduleIntervalError struct{ Minimum time.Duration }

func (e *ScheduleIntervalError) Error() string {
	return fmt.Sprintf("schedule fires more often than every %s", e.Minimum)
}

// MinScheduleGap is the namespace's minimum schedule interval, the default when unset.
func (l NamespaceLimits) MinScheduleGap() time.Duration {
	if l.MinScheduleInterval <= 0 {
		return DefaultMinScheduleInterval
	}
	return l.MinScheduleInterval
}

// NamespaceReader reads a namespace and its limits. The sql store satisfies it.
type NamespaceReader interface {
	Namespace(ctx context.Context, namespaceID string) (Namespace, error)
}

// NamespaceLimitsOf is the namespace's limits, zero (no schedule cap, the default minimum
// interval) for a reader that is absent or a namespace not made yet. Any other read failure
// is the caller's, which refuses or skips the work (fail closed).
func NamespaceLimitsOf(ctx context.Context, reader NamespaceReader, namespaceID string) (NamespaceLimits, error) {
	if reader == nil {
		return NamespaceLimits{}, nil
	}
	ns, err := reader.Namespace(ctx, namespaceID)
	switch {
	case errors.Is(err, ErrNamespaceNotFound):
		return NamespaceLimits{}, nil
	case err != nil:
		return NamespaceLimits{}, err
	}
	return ns.Limits, nil
}

// SweepMinimums reads each namespace's minimum schedule interval once a sweep, failures
// included, so a sweep over many due rows of one namespace reads it once.
type SweepMinimums struct {
	reader NamespaceReader
	known  map[string]minimumRead
}

type minimumRead struct {
	minimum time.Duration
	err     error
}

func NewSweepMinimums(reader NamespaceReader) *SweepMinimums {
	return &SweepMinimums{reader: reader, known: make(map[string]minimumRead)}
}

// Of is the namespace's minimum interval, or the read's error: the caller skips that
// namespace's rows this sweep and claims none of them.
func (m *SweepMinimums) Of(ctx context.Context, namespaceID string) (time.Duration, error) {
	if read, ok := m.known[namespaceID]; ok {
		return read.minimum, read.err
	}
	limits, err := NamespaceLimitsOf(ctx, m.reader, namespaceID)
	read := minimumRead{minimum: limits.MinScheduleGap(), err: err}
	m.known[namespaceID] = read
	return read.minimum, read.err
}

// CheckScheduleInterval refuses expr when two of its fires come closer than minimum. An
// expression the parser cannot read is that error, not an interval refusal.
func CheckScheduleInterval(parser CronParser, expr string, minimum time.Duration, now time.Time) error {
	gap, err := parser.MinGap(expr, now, minimum)
	if err != nil {
		return err
	}
	if gap < minimum {
		return &ScheduleIntervalError{Minimum: minimum}
	}
	return nil
}
