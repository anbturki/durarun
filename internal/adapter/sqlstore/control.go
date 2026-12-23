package sqlstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/anbturki/durarun/domain"
)

// sqlRunPausable is the precondition for the pause transition: the run is in flight. It is
// the positive in-flight set rather than "not terminal, not paused" for two reasons. An
// already-paused run satisfies "not terminal", so guarding on that alone lets two engines
// racing to pause one run each write the row and each append a pause frame. And a run parked
// in needs_attention also satisfies it - pausing that run strands its open approval, which
// stays in the inbox but can never be decided (the decide path requires needs_attention).
var sqlRunPausable = `status IN ` + sqlInFlightRunStatuses

// PauseRun suspends a run, recording why. The transition and the provenance re-stamp are
// separate conditional updates (the ClaimRun idiom: the WHERE carries the precondition and
// rows-affected decides) because they have different preconditions. Only the transition
// into paused emits a status frame, so concurrent pauses of one run leave exactly one
// pause frame; the loser of that race still re-stamps paused_by, so the run reports the
// latest pause.
func (s *Store) PauseRun(ctx context.Context, runID string, by domain.PausedBy) error {
	raw, err := json.Marshal(by)
	if err != nil {
		return fmt.Errorf("pause run: marshal provenance: %w", err)
	}
	return s.withTx(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, s.d.rebind(
			`UPDATE workflow_run SET status = ?, paused_by = ?, paused_from = status WHERE id = ? AND `+sqlRunPausable),
			string(domain.RunPaused), string(raw), runID,
		)
		if err != nil {
			return fmt.Errorf("pause run: %w", err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			return fmt.Errorf("pause run rows: %w", err)
		}
		if n > 0 {
			return s.appendRunStatusTx(ctx, tx, runID, domain.RunStatusPayload{
				Status: string(domain.RunPaused), Reason: string(by.Reason),
			})
		}
		return s.restampPauseTx(ctx, tx, runID, string(raw))
	})
}

// restampPauseTx handles a pause that did not transition the run: an already-paused run
// takes the new provenance (idempotent, no second frame). Anything else is gone, parked
// awaiting a decision, or terminal - each reported as itself, so a caller is never told a
// parked run is terminal.
func (s *Store) restampPauseTx(ctx context.Context, tx *sql.Tx, runID, provenance string) error {
	res, err := tx.ExecContext(ctx, s.d.rebind(
		`UPDATE workflow_run SET paused_by = ? WHERE id = ? AND status = ?`),
		provenance, runID, string(domain.RunPaused),
	)
	if err != nil {
		return fmt.Errorf("pause run restamp: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("pause run restamp rows: %w", err)
	}
	if n > 0 {
		return nil
	}
	var status string
	err = tx.QueryRowContext(ctx, s.d.rebind(`SELECT status FROM workflow_run WHERE id = ?`), runID).Scan(&status)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.ErrRunNotFound
	}
	if err != nil {
		return fmt.Errorf("pause run lookup: %w", err)
	}
	if domain.RunStatus(status) == domain.RunNeedsAttention {
		return domain.ErrRunNotPausable
	}
	return domain.ErrRunTerminal
}

// ResumeRun returns a paused run to domain.ResumedStatus of the status it held under the
// pause. The row lock keeps a park recorded under the pause from landing between the read
// and the write.
func (s *Store) ResumeRun(ctx context.Context, runID string) error {
	return s.withTx(ctx, func(tx *sql.Tx) error {
		var held sql.NullString
		err := tx.QueryRowContext(ctx, s.d.rebind(
			`SELECT paused_from FROM workflow_run WHERE id = ? AND status = ? FOR UPDATE`),
			runID, string(domain.RunPaused),
		).Scan(&held)
		if errors.Is(err, sql.ErrNoRows) {
			return s.notPausedReason(ctx, tx, runID)
		}
		if err != nil {
			return fmt.Errorf("resume run lookup: %w", err)
		}
		resumed := domain.ResumedStatus(domain.RunStatus(held.String))
		res, err := tx.ExecContext(ctx, s.d.rebind(
			`UPDATE workflow_run SET status = ?, paused_by = NULL, paused_from = NULL WHERE id = ? AND status = ?`),
			string(resumed), runID, string(domain.RunPaused),
		)
		if err != nil {
			return fmt.Errorf("resume run: %w", err)
		}
		return s.controlFrameOrReason(ctx, tx, res, runID, resumed, domain.ErrRunNotPaused, "resume run")
	})
}

func (s *Store) notPausedReason(ctx context.Context, tx *sql.Tx, runID string) error {
	exists, err := runExists(ctx, tx, s.d.rebind, runID)
	if err != nil {
		return fmt.Errorf("resume run lookup: %w", err)
	}
	if !exists {
		return domain.ErrRunNotFound
	}
	return domain.ErrRunNotPaused
}

// SuspendForAttention parks a run in needs_attention: a durable suspension awaiting
// a human decision. Like PauseRun it keeps the checkpoint and holds no worker
// (needs_attention is excluded from sqlRunActive); only ResumeFromAttention
// re-enqueues it. A terminal run cannot be suspended (ErrRunTerminal).
func (s *Store) SuspendForAttention(ctx context.Context, runID string) error {
	return s.withTx(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, s.d.rebind(
			`UPDATE workflow_run SET status = ? WHERE id = ? AND `+sqlRunNotTerminal),
			string(domain.RunNeedsAttention), runID,
		)
		if err != nil {
			return fmt.Errorf("suspend run for attention: %w", err)
		}
		return s.controlFrameOrReason(ctx, tx, res, runID, domain.RunNeedsAttention, domain.ErrRunTerminal, "suspend run for attention")
	})
}

// ResumeFromAttention re-enqueues a run parked in needs_attention (the decision was
// reached), resuming it from checkpoint. The inverse of SuspendForAttention; a run
// not awaiting a decision reads back as ErrRunNotAwaitingAttention.
func (s *Store) ResumeFromAttention(ctx context.Context, runID string) error {
	return s.withTx(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, s.d.rebind(
			`UPDATE workflow_run SET status = ? WHERE id = ? AND status = ?`),
			string(domain.RunQueued), runID, string(domain.RunNeedsAttention),
		)
		if err != nil {
			return fmt.Errorf("resume run from attention: %w", err)
		}
		return s.controlFrameOrReason(ctx, tx, res, runID, domain.RunQueued, domain.ErrRunNotAwaitingAttention, "resume run from attention")
	})
}

// controlFrameOrReason appends a status-only run_status frame when a control update
// applied, else maps the no-op (see controlFrame).
func (s *Store) controlFrameOrReason(ctx context.Context, tx *sql.Tx, res sql.Result, runID string, status domain.RunStatus, whyNotApplied error, op string) error {
	return s.controlFrame(ctx, tx, res, runID, whyNotApplied, op, domain.RunStatusPayload{Status: string(status)})
}

// controlFrame appends the given run_status frame when a control update applied,
// else maps the no-op: a missing run is ErrRunNotFound, an existing one is
// whyNotApplied (terminal / not paused). The existence probe runs on tx so it
// shares the transaction's connection.
func (s *Store) controlFrame(ctx context.Context, tx *sql.Tx, res sql.Result, runID string, whyNotApplied error, op string, frame domain.RunStatusPayload) error {
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("%s rows: %w", op, err)
	}
	if n == 0 {
		exists, err := runExists(ctx, tx, s.d.rebind, runID)
		if err != nil {
			return fmt.Errorf("%s lookup: %w", op, err)
		}
		if !exists {
			return domain.ErrRunNotFound
		}
		return whyNotApplied
	}
	return s.appendRunStatusTx(ctx, tx, runID, frame)
}
