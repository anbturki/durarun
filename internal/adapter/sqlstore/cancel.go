package sqlstore

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/protocol"
)

func (s *Store) CancelRun(ctx context.Context, runID string) error {
	now := s.d.timeArg(s.clock.Now())
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("cancel run: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	res, err := tx.ExecContext(ctx, s.d.rebind(
		`UPDATE workflow_run
		 SET status = ?, ended_at = ?, duration_ms = `+s.d.durationMs+`
		 WHERE id = ? AND `+sqlRunNotTerminal),
		string(domain.RunCancelled), now, now, runID,
	)
	if err != nil {
		return fmt.Errorf("cancel run: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("cancel run rows: %w", err)
	}
	if n == 0 {
		return notFoundOrTerminal(ctx, tx, s.d.rebind, runID)
	}

	if err := s.cancelInFlightStepsTx(ctx, tx, runID, now); err != nil {
		return fmt.Errorf("cancel run steps: %w", err)
	}
	if err := s.cancelOpenApprovalsTx(ctx, tx, runID); err != nil {
		return fmt.Errorf("cancel run approvals: %w", err)
	}
	if err := s.appendRunStatusTx(ctx, tx, runID, domain.RunStatusPayload{Status: string(domain.RunCancelled)}); err != nil {
		return fmt.Errorf("cancel run timeline: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("cancel run commit: %w", err)
	}
	return nil
}

// FailRunCascade fails a run and cancels its still-in-flight steps in one tx, so
// a terminal step failure can't leave sibling waiters parked on a run that will
// never run again. The step that failed is already recorded as failed (not
// in-flight) and stays as the record of why the run failed. A no-op reporting
// false if the run is already terminal (a concurrent transition won), so the
// caller skips the failure side effects.
func (s *Store) FailRunCascade(ctx context.Context, runID string, e protocol.StepError) (bool, error) {
	errJSON, err := stepErrorJSON(e)
	if err != nil {
		return false, fmt.Errorf("fail run cascade: %w", err)
	}
	now := s.d.timeArg(s.clock.Now())
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("fail run cascade: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	res, err := tx.ExecContext(ctx, s.d.rebind(
		`UPDATE workflow_run
		 SET status = ?, error = ?, error_count = error_count + 1, ended_at = ?, duration_ms = `+s.d.durationMs+`
		 WHERE id = ? AND `+sqlRunNotTerminal),
		string(domain.RunFailed), s.d.jsonArg(errJSON), now, now, runID,
	)
	if err != nil {
		return false, fmt.Errorf("fail run cascade: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("fail run cascade rows: %w", err)
	}
	if n == 0 {
		return false, nil
	}

	if err := s.cancelInFlightStepsTx(ctx, tx, runID, now); err != nil {
		return false, fmt.Errorf("fail run cascade steps: %w", err)
	}
	if err := s.cancelOpenApprovalsTx(ctx, tx, runID); err != nil {
		return false, fmt.Errorf("fail run cascade approvals: %w", err)
	}
	if err := s.appendRunStatusTx(ctx, tx, runID, domain.RunStatusPayload{Status: string(domain.RunFailed)}); err != nil {
		return false, fmt.Errorf("fail run cascade timeline: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("fail run cascade commit: %w", err)
	}
	return true, nil
}

// sqlInFlightStatuses is the SQL list literal of step statuses that a run cancel
// or cascade-fail sweeps to cancelled.
var sqlInFlightStatuses = `('` + string(domain.StepRunning) + `','` + string(domain.StepWaiting) + `')`

func (s *Store) cancelInFlightStepsTx(ctx context.Context, tx *sql.Tx, runID string, now any) error {
	_, err := tx.ExecContext(ctx, s.d.rebind(
		`UPDATE workflow_step SET status = ?, ended_at = ?
		 WHERE run_id = ? AND status IN `+sqlInFlightStatuses),
		string(domain.StepCancelled), now, runID,
	)
	return err
}

// sqlOpenApprovalStatuses renders domain.OpenApprovalStatuses as a SQL IN-list, so this
// sweep and the Go IsOpen guard share one source for the open set.
var sqlOpenApprovalStatuses = sqlStatusList(domain.OpenApprovalStatuses)

// cancelOpenApprovalsTx closes the approvals a terminal run left open. The inbox lists
// by approval status while the decide path requires the run to still be awaiting a
// decision, so an open approval on a cancelled/failed run is a ghost: listed, but every
// decision on it 409s. Sweeping it terminal drops it from the inbox and makes a stale
// decide report the honest ErrApprovalNotOpen.
func (s *Store) cancelOpenApprovalsTx(ctx context.Context, tx *sql.Tx, runID string) error {
	_, err := tx.ExecContext(ctx, s.d.rebind(
		`UPDATE approval SET status = ? WHERE run_id = ? AND status IN `+sqlOpenApprovalStatuses),
		string(domain.ApprovalCancelled), runID,
	)
	return err
}

func notFoundOrTerminal(ctx context.Context, tx *sql.Tx, rebind func(string) string, runID string) error {
	exists, err := runExists(ctx, tx, rebind, runID)
	if err != nil {
		return fmt.Errorf("cancel run lookup: %w", err)
	}
	if !exists {
		return domain.ErrRunNotFound
	}
	return domain.ErrRunTerminal
}
