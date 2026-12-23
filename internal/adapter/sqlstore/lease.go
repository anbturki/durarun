package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/anbturki/durarun/domain"
)

var claimRunUpdateSQL = `UPDATE workflow_run
	 SET leased_by = ?, lease_expires_at = ?
	 WHERE id = ?
	   AND ` + sqlRunActive + `
	   AND (leased_by IS NULL OR leased_by = ? OR lease_expires_at IS NULL OR lease_expires_at < ?)
	   AND (concurrency_limit = 0 OR ` + activeLeaseCountInScope + ` < concurrency_limit)
	   AND (` + namespaceConcurrencyLimit + ` = 0 OR ` + activeLeaseCountInNamespace + ` < ` + namespaceConcurrencyLimit + `)`

func (s *Store) ClaimRun(ctx context.Context, runID, engineID string, leaseMs int64) (domain.ClaimResult, error) {
	now := s.clock.Now()
	expires := now.Add(time.Duration(leaseMs) * time.Millisecond)
	claimed, err := s.claimRunSerialized(ctx, runID, engineID, now, expires)
	if err != nil {
		return domain.ClaimResult{}, err
	}
	if claimed {
		return domain.ClaimResult{Claimed: true, LeaseExpiresAt: expires}, nil
	}
	requeue, err := s.runClaimableLater(ctx, runID, engineID, now)
	if err != nil {
		return domain.ClaimResult{}, err
	}
	return domain.ClaimResult{Requeue: requeue}, nil
}

// claimRunSerialized wraps the claim in a transaction and, when the run or its
// namespace carries a concurrency limit, takes a per-scope advisory lock
// first - so concurrent claims in one scope count active leases one at a time and
// can never overshoot the cap. The namespace lock is always acquired before the
// workflow-scope lock (a fixed order, so two claims can never deadlock on the pair).
// An unlimited run in an unlimited namespace skips both locks (no count to protect).
func (s *Store) claimRunSerialized(ctx context.Context, runID, engineID string, now, expires time.Time) (bool, error) {
	var claimed bool
	err := s.withTx(ctx, func(tx *sql.Tx) error {
		var ns, wf, key string
		var limit, nsLimit int
		err := tx.QueryRowContext(ctx, s.d.rebind(
			`SELECT r.namespace_id, r.workflow_name, r.concurrency_key, r.concurrency_limit,
			        COALESCE(n.concurrency_limit, 0)
			   FROM workflow_run r
			   LEFT JOIN namespace n ON n.id = r.namespace_id
			  WHERE r.id = ?`),
			runID).Scan(&ns, &wf, &key, &limit, &nsLimit)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("claim run scope: %w", err)
		}
		if nsLimit > 0 {
			if err := pgClaimScopeLock(ctx, tx, "ns|"+ns); err != nil {
				return fmt.Errorf("claim run namespace lock: %w", err)
			}
		}
		if limit > 0 {
			if err := pgClaimScopeLock(ctx, tx, ns+"|"+wf+"|"+key); err != nil {
				return fmt.Errorf("claim run scope lock: %w", err)
			}
		}
		res, err := tx.ExecContext(ctx, s.d.rebind(claimRunUpdateSQL),
			engineID, s.d.timeArg(expires), runID, engineID, s.d.timeArg(now), s.d.timeArg(now), s.d.timeArg(now),
		)
		if err != nil {
			return fmt.Errorf("claim run: %w", err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			return fmt.Errorf("claim run rows: %w", err)
		}
		claimed = n > 0
		return nil
	})
	if err != nil {
		return false, err
	}
	return claimed, nil
}

// runClaimableLater re-reads a run whose claim was refused and reports whether this
// engine must re-enqueue it. It deliberately omits the concurrency clauses that the
// claim itself applies: a slot freed between the claim and this check would otherwise
// read back as "not capped", and the caller would drop a run that nothing else ever
// wakes (it sits queued with no lease, which the stuck-run reaper does not sweep).
// Asking only "is this run still ours to take?" makes both outcomes safe - a run that
// is capped, or that lost a race it could now win, is re-enqueued; one that is
// terminal, suspended, or held by a peer's live lease is left to its owner.
func (s *Store) runClaimableLater(ctx context.Context, runID, engineID string, now time.Time) (bool, error) {
	var ok bool
	row := s.queryRow(ctx,
		`SELECT EXISTS(
		   SELECT 1 FROM workflow_run
		   WHERE id = ?
		     AND `+sqlRunActive+`
		     AND (leased_by IS NULL OR leased_by = ? OR lease_expires_at IS NULL OR lease_expires_at < ?))`,
		runID, engineID, s.d.timeArg(now),
	)
	if err := row.Scan(&ok); err != nil {
		return false, fmt.Errorf("claim run requeue check: %w", err)
	}
	return ok, nil
}

// RenewRun extends this engine's lease on a run it still holds. It reports false
// when the lease is no longer ours (a peer re-claimed it after expiry, or it was
// released), so the caller can stop processing before duplicating work.
func (s *Store) RenewRun(ctx context.Context, runID, engineID string, leaseMs int64) (bool, error) {
	now := s.clock.Now()
	expires := now.Add(time.Duration(leaseMs) * time.Millisecond)
	res, err := s.exec(ctx,
		`UPDATE workflow_run SET lease_expires_at = ?
		 WHERE id = ? AND leased_by = ? AND lease_expires_at > ?`,
		s.d.timeArg(expires), runID, engineID, s.d.timeArg(now),
	)
	if err != nil {
		return false, fmt.Errorf("renew run: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("renew run rows: %w", err)
	}
	return n > 0, nil
}

// ListStuckRuns returns non-terminal, non-suspended runs orphaned by a crash:
// a run whose lease expired before leaseExpiredBefore (the holder died without renewing
// or releasing it), or a running run that was left with no lease at all. A live engine
// renews its lease well before expiry, so its in-flight runs never match; a sleeping run
// (waiting with a null lease) is not "running" and so is not swept out of its sleep.
func (s *Store) ListStuckRuns(ctx context.Context, leaseExpiredBefore time.Time, limit int) ([]domain.RunRef, error) {
	// The positive status list (matching ListIncompleteRuns) is a clean range scan on
	// workflow_run_status_idx (status, started_at), which also covers the ORDER BY; it
	// is the same set as sqlRunActive (excludes terminal + suspended) but index-friendly.
	rows, err := s.query(ctx,
		`SELECT id, namespace_id FROM workflow_run
		 WHERE status IN (?, ?, ?)
		   AND ((lease_expires_at IS NOT NULL AND lease_expires_at < ?)
		        OR (status = ? AND lease_expires_at IS NULL))
		 ORDER BY started_at ASC
		 LIMIT ?`,
		string(domain.RunQueued), string(domain.RunRunning), string(domain.RunWaiting),
		s.d.timeArg(leaseExpiredBefore), string(domain.RunRunning), limit,
	)
	if err != nil {
		return nil, fmt.Errorf("list stuck runs: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var stuck []domain.RunRef
	for rows.Next() {
		var run domain.RunRef
		if err := rows.Scan(&run.ID, &run.NamespaceID); err != nil {
			return nil, fmt.Errorf("list stuck runs scan: %w", err)
		}
		stuck = append(stuck, run)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list stuck runs rows: %w", err)
	}
	return stuck, nil
}

func (s *Store) ReleaseRun(ctx context.Context, runID, engineID string) error {
	_, err := s.exec(ctx,
		`UPDATE workflow_run SET leased_by = NULL, lease_expires_at = NULL
		 WHERE id = ? AND leased_by = ?`,
		runID, engineID,
	)
	if err != nil {
		return fmt.Errorf("release run: %w", err)
	}
	return nil
}
