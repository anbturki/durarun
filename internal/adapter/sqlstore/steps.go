package sqlstore

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/anbturki/durarun/domain"
)

// stepBuildOfRun stamps a new step attempt with the build of the pass recording it, which
// SetRunBuild wrote on the run before the pass was sent. Arg: the run id.
const stepBuildOfRun = `(SELECT build_id FROM workflow_run WHERE id = ?)`

func (s *Store) StartStep(ctx context.Context, in domain.StartStepInput) error {
	now := s.clock.Now()
	id := fmt.Sprintf("%s:%s:%d", in.RunID, in.Name, in.Attempt)
	return s.withTx(ctx, func(tx *sql.Tx) error {
		// Lock the run row first (seq alloc) so the lock order is run-then-step,
		// matching CancelRun/FailRunCascade and avoiding a deadlock cycle.
		seq, namespaceID, found, err := s.allocTimelineSeqTx(ctx, tx, in.RunID)
		if err != nil {
			return fmt.Errorf("start step: %w", err)
		}
		if _, err := tx.ExecContext(ctx, s.d.rebind(
			`INSERT INTO workflow_step (id, run_id, name, step_index, attempt, status, kind, input, run_after, event_name, event_if, child_run_id, started_at, build_id)
			 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, `+stepBuildOfRun+`)
			 ON CONFLICT(run_id, name, attempt) DO UPDATE SET
			   status = excluded.status, kind = excluded.kind, input = excluded.input, run_after = excluded.run_after,
			   event_name = excluded.event_name, event_if = excluded.event_if, child_run_id = excluded.child_run_id,
			   build_id = excluded.build_id`),
			id, in.RunID, in.Name, in.Index, in.Attempt, string(in.Status), nullString(string(in.Kind)),
			s.d.jsonArg(in.Input), s.d.timePtrArg(in.RunAfter), nullString(in.EventName), nullString(in.EventIf), nullString(in.ChildRunID), s.d.timeArg(now),
			in.RunID,
		); err != nil {
			return fmt.Errorf("start step: %w", err)
		}
		if _, err := tx.ExecContext(ctx, s.d.rebind(
			`UPDATE workflow_run SET current_step_name = ? WHERE id = ? AND `+sqlRunNotTerminal),
			in.Name, in.RunID); err != nil {
			return fmt.Errorf("set current step: %w", err)
		}
		if !found {
			return nil
		}
		return s.insertTimelineRowTx(ctx, tx, in.RunID, namespaceID, seq, domain.TimelineKindStepStatus,
			domain.StepStatusPayload{Name: in.Name, Status: string(in.Status), Attempt: in.Attempt, Index: &in.Index}, nil)
	})
}

func (s *Store) CompleteStep(ctx context.Context, in domain.CompleteStepInput) error {
	now := s.clock.Now()
	return s.withTx(ctx, func(tx *sql.Tx) error {
		seq, namespaceID, _, err := s.allocTimelineSeqTx(ctx, tx, in.RunID)
		if err != nil {
			return err
		}
		model, tokensIn, tokensOut, cost, latencyMs, cacheHit, cacheRead, cacheWrite := usageArgs(in.Usage)
		res, err := tx.ExecContext(ctx, s.d.rebind(
			`UPDATE workflow_step
			 SET status = ?, output = ?, ai = ?,
			     ai_model = ?, ai_tokens_in = ?, ai_tokens_out = ?, ai_cost = ?,
			     ai_latency_ms = ?, ai_cache_hit = ?,
			     ai_cache_read_tokens = ?, ai_cache_write_tokens = ?,
			     ended_at = ?, duration_ms = `+s.d.durationMs+`
			 WHERE run_id = ? AND name = ? AND attempt = ?`),
			string(domain.StepSucceeded), s.d.jsonArg(in.Output), s.d.jsonArg(in.AI),
			model, tokensIn, tokensOut, cost, latencyMs, cacheHit, cacheRead, cacheWrite,
			s.d.timeArg(now), s.d.timeArg(now),
			in.RunID, in.Name, in.Attempt,
		)
		// A missing step rolls the tx back, undoing the seq bump above.
		if err := affectedOrNotFound(res, err, "complete step"); err != nil {
			return err
		}
		if err := s.countUsageTx(ctx, tx, namespaceID, domain.UsageMeterSteps, now); err != nil {
			return err
		}
		return s.insertTimelineRowTx(ctx, tx, in.RunID, namespaceID, seq, domain.TimelineKindStepStatus,
			domain.StepStatusPayload{Name: in.Name, Status: string(domain.StepSucceeded), Attempt: in.Attempt}, nil)
	})
}

// SkipStep records a deliberately bypassed step as terminal "skipped" in one shot
// (no running phase), storing the optional reason as the step output, and emits a
// single skipped timeline frame. Replay-safe: the step id and its terminal status
// let the memo resolve without re-executing.
func (s *Store) SkipStep(ctx context.Context, in domain.SkipStepInput) error {
	now := s.clock.Now()
	id := fmt.Sprintf("%s:%s:%d", in.RunID, in.Name, in.Attempt)
	return s.withTx(ctx, func(tx *sql.Tx) error {
		seq, namespaceID, _, err := s.allocTimelineSeqTx(ctx, tx, in.RunID)
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, s.d.rebind(
			`INSERT INTO workflow_step (id, run_id, name, step_index, attempt, status, kind, output, started_at, ended_at, duration_ms, build_id)
			 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, `+stepBuildOfRun+`)
			 ON CONFLICT(run_id, name, attempt) DO UPDATE SET
			   status = excluded.status, kind = excluded.kind, output = excluded.output,
			   ended_at = excluded.ended_at, duration_ms = 0, build_id = excluded.build_id`),
			id, in.RunID, in.Name, in.Index, in.Attempt, string(domain.StepSkipped), string(domain.StepKindRun),
			s.d.jsonArg(in.Reason), s.d.timeArg(now), s.d.timeArg(now), in.RunID,
		); err != nil {
			return fmt.Errorf("skip step: %w", err)
		}
		return s.insertTimelineRowTx(ctx, tx, in.RunID, namespaceID, seq, domain.TimelineKindStepStatus,
			domain.StepStatusPayload{Name: in.Name, Status: string(domain.StepSkipped), Attempt: in.Attempt, Index: &in.Index}, nil)
	})
}

func (s *Store) CompleteWaitingStep(ctx context.Context, runID, name string, attempt int) error {
	now := s.clock.Now()
	return s.withTx(ctx, func(tx *sql.Tx) error {
		seq, namespaceID, _, err := s.allocTimelineSeqTx(ctx, tx, runID)
		if err != nil {
			return err
		}
		res, err := tx.ExecContext(ctx, s.d.rebind(
			`UPDATE workflow_step
			 SET status = ?, output = NULL, ended_at = ?,
			     duration_ms = `+s.d.durationMs+`
			 WHERE run_id = ? AND name = ? AND attempt = ? AND status = ?`),
			string(domain.StepSucceeded), s.d.timeArg(now), s.d.timeArg(now),
			runID, name, attempt, string(domain.StepWaiting),
		)
		if err != nil {
			return fmt.Errorf("complete waiting step: %w", err)
		}
		// Guarded on status='waiting': a no-op means a concurrent event already
		// completed the step with a payload and emitted its own frame.
		n, err := res.RowsAffected()
		if err != nil {
			return fmt.Errorf("complete waiting step rows: %w", err)
		}
		if n == 0 {
			return nil
		}
		return s.insertTimelineRowTx(ctx, tx, runID, namespaceID, seq, domain.TimelineKindStepStatus,
			domain.StepStatusPayload{Name: name, Status: string(domain.StepSucceeded), Attempt: attempt}, nil)
	})
}

func (s *Store) FailStep(ctx context.Context, in domain.FailStepInput) error {
	errJSON, err := stepErrorJSON(in.Error)
	if err != nil {
		return fmt.Errorf("fail step: %w", err)
	}
	now := s.clock.Now()
	return s.withTx(ctx, func(tx *sql.Tx) error {
		seq, namespaceID, _, err := s.allocTimelineSeqTx(ctx, tx, in.RunID)
		if err != nil {
			return err
		}
		res, execErr := tx.ExecContext(ctx, s.d.rebind(
			`UPDATE workflow_step
			 SET status = ?, error = ?, run_after = ?, ended_at = ?,
			     duration_ms = `+s.d.durationMs+`
			 WHERE run_id = ? AND name = ? AND attempt = ?`),
			string(domain.StepFailed), s.d.jsonArg(errJSON), s.d.timePtrArg(in.RunAfter),
			s.d.timeArg(now), s.d.timeArg(now), in.RunID, in.Name, in.Attempt,
		)
		if err := affectedOrNotFound(res, execErr, "fail step"); err != nil {
			return err
		}
		if err := s.countUsageTx(ctx, tx, namespaceID, domain.UsageMeterSteps, now); err != nil {
			return err
		}
		stepErr := in.Error
		return s.insertTimelineRowTx(ctx, tx, in.RunID, namespaceID, seq, domain.TimelineKindStepStatus,
			domain.StepStatusPayload{
				Name:          in.Name,
				Status:        string(domain.StepFailed),
				Attempt:       in.Attempt,
				Error:         &stepErr,
				WillRetry:     in.RunAfter != nil,
				NextAttemptAt: in.RunAfter,
			}, nil)
	})
}

func (s *Store) ListSteps(ctx context.Context, runID string) ([]domain.Step, error) {
	rows, err := s.query(ctx,
		`SELECT `+stepColumns+` FROM workflow_step WHERE run_id = ? ORDER BY step_index ASC, attempt ASC`,
		runID,
	)
	if err != nil {
		return nil, fmt.Errorf("list steps: %w", err)
	}
	out, err := collectRows(rows, scanStep)
	if err != nil {
		return nil, fmt.Errorf("list steps: %w", err)
	}
	return out, nil
}
