package sqlstore

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"github.com/anbturki/durarun/domain"
)

// waitCandidate is one waiting step parked on the event name being delivered: its
// step id (the update key), its run, and its optional CEL wake predicate.
type waitCandidate struct {
	stepID string
	runID  string
	ifExpr string
}

func (s *Store) WakeEventWaiters(ctx context.Context, namespaceID, eventName string, data []byte, match domain.EventMatchFunc) ([]string, error) {
	namespace := namespaceID
	now := s.d.timeArg(s.clock.Now())
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("wake waiters: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	// workflow_step has no namespace_id; it derives its namespace from its run, so the
	// select gates on the parent run's namespace_id.
	rows, err := tx.QueryContext(ctx, s.d.rebind(
		`SELECT s.id, s.run_id, s.event_if FROM workflow_step s
		 JOIN workflow_run r ON r.id = s.run_id
		 WHERE r.namespace_id = ? AND s.event_name = ? AND s.status = ?`),
		namespace, eventName, string(domain.StepWaiting),
	)
	if err != nil {
		return nil, fmt.Errorf("wake waiters select: %w", err)
	}
	candidates, err := collectRows(rows, scanWaitCandidate)
	if err != nil {
		return nil, fmt.Errorf("wake waiters scan: %w", err)
	}
	if len(candidates) == 0 {
		return nil, nil
	}

	woken, err := selectWakeable(candidates, match)
	if err != nil {
		return nil, fmt.Errorf("wake waiters match: %w", err)
	}
	if len(woken.stepIDs) == 0 {
		return nil, nil
	}

	// Update by the matched step ids, still guarded on status='waiting' so a step a
	// concurrent wake already completed is left untouched.
	args := []any{string(domain.StepSucceeded), s.d.jsonArg(data), now, now}
	for _, id := range woken.stepIDs {
		args = append(args, id)
	}
	args = append(args, string(domain.StepWaiting))
	if _, err := tx.ExecContext(ctx, s.d.rebind(
		`UPDATE workflow_step
		 SET status = ?, output = ?, ended_at = ?,
		     duration_ms = `+s.d.durationMs+`
		 WHERE id IN (`+placeholders(len(woken.stepIDs))+`) AND status = ?`),
		args...,
	); err != nil {
		return nil, fmt.Errorf("wake waiters update: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("wake waiters commit: %w", err)
	}
	return woken.runIDs, nil
}

func scanWaitCandidate(sc rowScanner) (waitCandidate, error) {
	var c waitCandidate
	var ifExpr sql.NullString
	if err := sc.Scan(&c.stepID, &c.runID, &ifExpr); err != nil {
		return c, err
	}
	c.ifExpr = ifExpr.String
	return c, nil
}

// wakeSelection is the set of steps to complete and the distinct runs they belong
// to, in stable candidate order.
type wakeSelection struct {
	stepIDs []string
	runIDs  []string
}

// selectWakeable keeps the candidates whose predicate accepts the event: an empty
// predicate wakes unconditionally, a non-empty one only when match reports true.
func selectWakeable(candidates []waitCandidate, match domain.EventMatchFunc) (wakeSelection, error) {
	var sel wakeSelection
	seenRun := map[string]struct{}{}
	for _, c := range candidates {
		if c.ifExpr != "" {
			pass, err := match(c.ifExpr)
			if err != nil {
				return wakeSelection{}, err
			}
			if !pass {
				continue
			}
		}
		sel.stepIDs = append(sel.stepIDs, c.stepID)
		if _, seen := seenRun[c.runID]; !seen {
			seenRun[c.runID] = struct{}{}
			sel.runIDs = append(sel.runIDs, c.runID)
		}
	}
	return sel, nil
}

// placeholders returns "?, ?, ..." for an IN clause of n bound values.
func placeholders(n int) string {
	return strings.TrimSuffix(strings.Repeat("?, ", n), ", ")
}
