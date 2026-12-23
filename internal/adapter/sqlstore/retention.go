package sqlstore

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/anbturki/durarun/domain"
)

// DeleteRunsEndedBefore removes terminal runs that ended before cutoff. Their
// steps and timeline cascade via foreign keys; approval rows carry no run FK, so
// they are purged explicitly in the same transaction. control_action
// is deliberately kept - it is the control audit log and outlives the run.
func (s *Store) DeleteRunsEndedBefore(ctx context.Context, cutoff time.Time) (int64, error) {
	purgedRuns := `SELECT id FROM workflow_run WHERE ended_at < ? AND status IN ` + sqlTerminalStatuses
	var n int64
	err := s.withTx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, s.d.rebind(
			`DELETE FROM approval WHERE run_id IN (`+purgedRuns+`)`),
			s.d.timeArg(cutoff),
		); err != nil {
			return fmt.Errorf("delete approval for purged runs: %w", err)
		}
		res, err := tx.ExecContext(ctx, s.d.rebind(
			`DELETE FROM workflow_run WHERE ended_at < ? AND status IN `+sqlTerminalStatuses),
			s.d.timeArg(cutoff),
		)
		if err != nil {
			return fmt.Errorf("delete runs ended before: %w", err)
		}
		n, err = res.RowsAffected()
		if err != nil {
			return fmt.Errorf("delete runs ended before rows: %w", err)
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return n, nil
}

// DeleteEventsReceivedBefore removes event-log rows received before cutoff.
func (s *Store) DeleteEventsReceivedBefore(ctx context.Context, cutoff time.Time) (int64, error) {
	res, err := s.exec(ctx,
		`DELETE FROM workflow_event WHERE received_at < ?`, s.d.timeArg(cutoff),
	)
	if err != nil {
		return 0, fmt.Errorf("delete events received before: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("delete events received before rows: %w", err)
	}
	return n, nil
}

// sqlTerminalDeliveryStatuses renders domain.TerminalDeliveryStatuses as a SQL
// IN-list, so the delivery purge and the Go set share one source.
var sqlTerminalDeliveryStatuses = sqlStatusList(domain.TerminalDeliveryStatuses)

// DeleteDeliveriesCreatedBefore removes terminal webhook deliveries created before
// cutoff; their attempt rows cascade via the delivery_id foreign key. Non-terminal
// deliveries are left for the delivery sweeper, matching how the run purge skips
// non-terminal runs.
func (s *Store) DeleteDeliveriesCreatedBefore(ctx context.Context, cutoff time.Time) (int64, error) {
	res, err := s.exec(ctx,
		`DELETE FROM webhook_delivery WHERE created_at < ? AND status IN `+sqlTerminalDeliveryStatuses,
		s.d.timeArg(cutoff),
	)
	if err != nil {
		return 0, fmt.Errorf("delete deliveries created before: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("delete deliveries created before rows: %w", err)
	}
	return n, nil
}
