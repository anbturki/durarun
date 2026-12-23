package sqlstore

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/anbturki/durarun/domain"
)

const usageAddSQL = `INSERT INTO usage_counter (namespace_id, hour, meter, count) VALUES (?, ?, ?, ?)
	ON CONFLICT (hour, namespace_id, meter) DO UPDATE SET count = usage_counter.count + EXCLUDED.count`

// countUsageTx adds one to the meter's counter for the hour holding at, in the
// transaction that records the fact.
func (s *Store) countUsageTx(ctx context.Context, tx *sql.Tx, namespaceID string, meter domain.UsageMeter, at time.Time) error {
	return s.addUsageTx(ctx, tx, namespaceID, meter, 1, at)
}

// addUsageTx adds n to the meter's counter for the hour holding at.
func (s *Store) addUsageTx(ctx context.Context, tx *sql.Tx, namespaceID string, meter domain.UsageMeter, n int64, at time.Time) error {
	if _, err := tx.ExecContext(ctx, s.d.rebind(usageAddSQL), namespaceID, s.d.timeArg(at.UTC().Truncate(time.Hour)), string(meter), n); err != nil {
		return fmt.Errorf("count usage: %w", err)
	}
	return nil
}

// stateBytesSampleSQL sums each namespace's journal rows (pg_column_size of the stored
// row, after compression) and keeps the hour's peak, so a second sample in an hour never
// counts the same bytes twice.
const stateBytesSampleSQL = `WITH journal (namespace_id, bytes) AS (
		SELECT namespace_id, pg_column_size(r.*) FROM workflow_run r
		UNION ALL SELECT r.namespace_id, pg_column_size(s.*) FROM workflow_step s JOIN workflow_run r ON r.id = s.run_id
		UNION ALL SELECT namespace_id, pg_column_size(e.*) FROM workflow_event e
		UNION ALL SELECT namespace_id, pg_column_size(t.*) FROM workflow_run_timeline t
	)
	INSERT INTO usage_counter (namespace_id, hour, meter, count)
	SELECT namespace_id, ?, ?, SUM(bytes) FROM journal GROUP BY namespace_id HAVING SUM(bytes) > 0
	ON CONFLICT (hour, namespace_id, meter) DO UPDATE SET count = GREATEST(usage_counter.count, EXCLUDED.count)`

// StateBytesSampleLockKey is the advisory lock one sampling replica holds for its sample.
const StateBytesSampleLockKey int64 = 0x6475726273616d70 // "durbsamp"

// stateBytesStatementTimeout bounds one sample's scan of every journal, so a slow sample
// gives up instead of holding its connection.
const stateBytesStatementTimeout = 5 * time.Minute

// SampleStateBytes records each namespace's journal bytes as the byte-hours of the hour
// holding at. One replica samples at a time: a sample that finds
// another holding the lock records nothing, since the hour keeps its peak anyway.
func (s *Store) SampleStateBytes(ctx context.Context, at time.Time) error {
	err := s.withTx(ctx, func(tx *sql.Tx) error {
		var locked bool
		if err := tx.QueryRowContext(ctx, `SELECT pg_try_advisory_xact_lock($1)`, StateBytesSampleLockKey).Scan(&locked); err != nil {
			return err
		}
		if !locked {
			return nil
		}
		timeout := fmt.Sprintf(`SET LOCAL statement_timeout = %d`, stateBytesStatementTimeout.Milliseconds())
		if _, err := tx.ExecContext(ctx, timeout); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, s.d.rebind(stateBytesSampleSQL), s.d.timeArg(at.UTC().Truncate(time.Hour)), string(domain.UsageMeterStateByteHours))
		return err
	})
	if err != nil {
		return fmt.Errorf("sample state bytes: %w", err)
	}
	return nil
}

// UsageSince lists closed hours' counts (hours before closedBefore) after the key, in
// key order.
func (s *Store) UsageSince(ctx context.Context, after *domain.UsageKey, closedBefore time.Time, limit int) ([]domain.UsageCount, error) {
	query := `SELECT namespace_id, hour, meter, count FROM usage_counter WHERE hour < ?`
	args := []any{s.d.timeArg(closedBefore)}
	if after != nil {
		query += ` AND (hour, namespace_id, meter) > (?, ?, ?)`
		args = append(args, s.d.timeArg(after.Hour), after.NamespaceID, string(after.Meter))
	}
	query += ` ORDER BY hour, namespace_id, meter LIMIT ?`
	args = append(args, limit)
	rows, err := s.query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("usage since: %w", err)
	}
	return collectRows(rows, scanUsageCount)
}

// DeleteUsageBefore removes at most limit counters whose hour starts before cutoff,
// oldest first, so each call holds its locks briefly; the caller repeats until a call
// removes fewer than limit.
func (s *Store) DeleteUsageBefore(ctx context.Context, cutoff time.Time, limit int) (int64, error) {
	res, err := s.exec(ctx, `DELETE FROM usage_counter WHERE (hour, namespace_id, meter) IN (
		SELECT hour, namespace_id, meter FROM usage_counter WHERE hour < ? ORDER BY hour LIMIT ?)`,
		s.d.timeArg(cutoff), limit)
	if err != nil {
		return 0, fmt.Errorf("delete usage before: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("delete usage before rows: %w", err)
	}
	return n, nil
}

func scanUsageCount(sc rowScanner) (domain.UsageCount, error) {
	var (
		c     domain.UsageCount
		hour  dbTime
		meter string
	)
	if err := sc.Scan(&c.NamespaceID, &hour, &meter, &c.Count); err != nil {
		return domain.UsageCount{}, err
	}
	c.Hour = hour.Time
	c.Meter = domain.UsageMeter(meter)
	return c, nil
}
