package sqlstore

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/anbturki/durarun/domain"
)

// retainedScanLimit bounds how many recent same-name events the park-time lookback
// tests against the waiter's predicate: enough to skip a burst of unrelated
// same-name events, small enough that the (namespace_id, name, received_at) index
// range stays cheap.
const retainedScanLimit = 50

func (s *Store) CompleteWaitFromRetained(ctx context.Context, pw domain.ParkedWait, since time.Time, match domain.RetainedEventMatchFunc) (bool, error) {
	rows, err := s.query(ctx,
		`SELECT data FROM workflow_event
		 WHERE namespace_id = ? AND name = ? AND received_at >= ?
		 ORDER BY received_at DESC LIMIT ?`,
		pw.NamespaceID, pw.EventName, s.d.timeArg(since), retainedScanLimit,
	)
	if err != nil {
		return false, fmt.Errorf("retained wait select: %w", err)
	}
	candidates, err := collectRows(rows, scanEventData)
	if err != nil {
		return false, fmt.Errorf("retained wait scan: %w", err)
	}
	for _, data := range candidates {
		ok, err := match(data)
		if err != nil {
			return false, fmt.Errorf("retained wait match: %w", err)
		}
		if !ok {
			continue
		}
		return s.completeRetainedWait(ctx, pw, data)
	}
	return false, nil
}

func scanEventData(sc rowScanner) (json.RawMessage, error) {
	var data dbJSON
	if err := sc.Scan(&data); err != nil {
		return nil, err
	}
	return data.Raw, nil
}

// completeRetainedWait completes the parked step with the matched event's payload,
// guarded on status='waiting' so a live WakeEventWaiters that fires the same instant
// leaves this a no-op (at-most-once) - the same completion guard the live wake and
// the timeout maturation use.
func (s *Store) completeRetainedWait(ctx context.Context, pw domain.ParkedWait, data json.RawMessage) (bool, error) {
	now := s.d.timeArg(s.clock.Now())
	res, err := s.exec(ctx,
		`UPDATE workflow_step
		 SET status = ?, output = ?, ended_at = ?, duration_ms = `+s.d.durationMs+`
		 WHERE run_id = ? AND name = ? AND attempt = ? AND status = ?`,
		string(domain.StepSucceeded), s.d.jsonArg(data), now, now,
		pw.RunID, pw.StepName, pw.Attempt, string(domain.StepWaiting),
	)
	if err != nil {
		return false, fmt.Errorf("retained wait complete: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("retained wait complete rows: %w", err)
	}
	return n > 0, nil
}
