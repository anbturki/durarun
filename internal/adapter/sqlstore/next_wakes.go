package sqlstore

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/anbturki/durarun/domain"
)

// nextWakesSQL reads, in one round trip, when each kind of timed work the store holds
// next falls due; each subquery reads what that kind's sweep reads.
var nextWakesSQL = fmt.Sprintf(`SELECT
	(SELECT min(fire_at) FROM debounce_pending),
	(SELECT min(created_at) FROM batch_pending),
	(SELECT min(next_fire_at) FROM workflow_trigger WHERE kind = ? AND next_fire_at IS NOT NULL),
	(SELECT min(next_fire_at) FROM workflow_schedule),
	(SELECT min(due) FROM (
		SELECT COALESCE(next_attempt_at, created_at) AS due FROM webhook_delivery WHERE status IN (%[1]s)
		UNION ALL SELECT lease_expires_at FROM webhook_delivery WHERE status = %[2]s) d),
	(SELECT min(expires_at) FROM dedupe_entry),
	(SELECT min(COALESCE(lease_expires_at, ?)) FROM workflow_run
	  WHERE status IN (?, ?, ?) AND (lease_expires_at IS NOT NULL OR status = ?)),
	(SELECT min(due) FROM (
		SELECT COALESCE(run_after, ?) AS due FROM workflow_run WHERE status = ?
		UNION ALL SELECT run_after FROM workflow_run WHERE status = ? AND failed_passes > 0
		UNION ALL SELECT s.run_after FROM workflow_step s JOIN workflow_run r ON r.id = s.run_id
		  WHERE r.status IN (?, ?, ?) AND s.run_after IS NOT NULL
		    AND (s.status = ? OR (s.status = ? AND s.run_after > ?))) w)`,
	quoteLiterals(domain.DeliveryPending, domain.DeliveryFailed), quoteLiterals(domain.DeliveryDelivering))

// TimedWork is a kind of timed work the store holds; the constants are in nextWakesSQL's
// column order.
type TimedWork int

const (
	TimedDebounce TimedWork = iota
	TimedBatch
	TimedCron
	TimedSchedule
	TimedWebhookDelivery
	TimedDedupe
	TimedLeaseExpiry
	TimedRun
	timedWorkKinds
)

// NextWakes answers, per kind of timed work, when the store next has some due; a kind
// with none is absent. A running run holding no lease is due for the reaper at now; a
// queued run is run work due at its RunAfter, or now when it has none, and a parked one
// when its waiting step or its next retry falls due. A run waiting with no timer (an event, a child) has none.
func (s *Store) NextWakes(ctx context.Context, now time.Time) (map[TimedWork]time.Time, error) {
	times := make([]sql.NullTime, timedWorkKinds)
	dest := make([]any, len(times))
	for i := range times {
		dest[i] = &times[i]
	}
	at := s.d.timeArg(now)
	queued, running, waiting := string(domain.RunQueued), string(domain.RunRunning), string(domain.RunWaiting)
	err := s.queryRow(ctx, nextWakesSQL, string(domain.TriggerCron), at,
		queued, running, waiting, running,
		at, queued, waiting, queued, running, waiting, string(domain.StepWaiting), string(domain.StepFailed), at).Scan(dest...)
	if err != nil {
		return nil, fmt.Errorf("next wakes: %w", err)
	}
	next := map[TimedWork]time.Time{}
	for i, t := range times {
		if t.Valid {
			next[TimedWork(i)] = t.Time.UTC()
		}
	}
	return next, nil
}
