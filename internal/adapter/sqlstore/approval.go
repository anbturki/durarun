package sqlstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/protocol"
)

const (
	defaultApprovalLimit = 100
	maxApprovalLimit     = 1000
	// initialParkAttempt is the attempt of a parked approval step. Like sleep and
	// waitForEvent, an approval step is never retried, so it always lives at attempt 1
	// (mirrors the orchestrator's initialAttempt).
	initialParkAttempt = 1
)

const approvalInsertSQL = `INSERT INTO approval
	(id, namespace_id, run_id, step_name, tool, args, risk, policy, summary, context, escalates_to, allow, status, requested_at, expires_at, on_timeout, raised_by)
	VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`

// Defaults flow through the same domain helpers the creation guard uses, so a row is
// never judged at one risk and persisted at another.
func (s *Store) approvalInsertArgs(in domain.CreateApprovalInput) []any {
	onTimeout := in.OnTimeout
	if onTimeout == "" {
		onTimeout = domain.OnTimeoutEscalate
	}
	return []any{
		in.ID, in.NamespaceID, in.RunID, in.StepName, in.Tool,
		s.d.jsonArg(in.Args), string(in.Risk.OrDefault()), in.Policy, in.Summary, in.Context, in.EscalatesTo,
		s.d.jsonArg(encodeAllow(in.Allow)),
		string(domain.ApprovalPending), s.d.timeArg(in.RequestedAt), s.d.timePtrArg(in.ExpiresAt),
		string(onTimeout),
		// NULL rather than a default: a caller that says nothing leaves the origin
		// unknown, which is not the same fact as "this gate always fires".
		nullString(string(in.RaisedBy)),
	}
}

// encodeAllow stores the verb list, or nothing when the request narrowed nothing. A
// marshal failure cannot happen for a slice of strings, so it is folded into "no
// narrowing" rather than given an error path no test could reach.
func encodeAllow(allow []domain.HitlDecision) json.RawMessage {
	if len(allow) == 0 {
		return nil
	}
	raw, err := json.Marshal(allow)
	if err != nil {
		return nil
	}
	return raw
}

func (s *Store) CreateApproval(ctx context.Context, in domain.CreateApprovalInput) (domain.Approval, error) {
	if err := requireNamespace(in.NamespaceID); err != nil {
		return domain.Approval{}, err
	}
	if _, err := s.exec(ctx, approvalInsertSQL, s.approvalInsertArgs(in)...); err != nil {
		return domain.Approval{}, fmt.Errorf("create approval: %w", err)
	}
	return s.GetApproval(ctx, in.ID)
}

// ParkRunForApproval records the approval, its waiting step, and the run's
// transition to needs_attention in one transaction, so a crash mid-park rolls back
// cleanly (re-derived on the next invoke) rather than stranding the run running with
// a pending gate. The approval insert is ON CONFLICT DO NOTHING and the step upsert
// is idempotent, so a replay after a crash reuses the deterministic-id row. The
// run-status update is guarded on not-terminal; a cancel that landed first leaves it
// terminal and the approval simply never gates.
func (s *Store) ParkRunForApproval(ctx context.Context, in domain.ParkApprovalInput) error {
	if err := requireNamespace(in.Approval.NamespaceID); err != nil {
		return err
	}
	now := s.clock.Now()
	stepID := fmt.Sprintf("%s:%s:%d", in.Step.RunID, in.Step.Name, in.Step.Attempt)
	return s.withTx(ctx, func(tx *sql.Tx) error {
		seq, namespaceID, found, err := s.allocTimelineSeqTx(ctx, tx, in.Step.RunID)
		if err != nil {
			return fmt.Errorf("park for approval: %w", err)
		}
		if _, err := tx.ExecContext(ctx, s.d.rebind(approvalInsertSQL+` ON CONFLICT (id) DO NOTHING`),
			s.approvalInsertArgs(in.Approval)...); err != nil {
			return fmt.Errorf("park for approval insert: %w", err)
		}
		if _, err := tx.ExecContext(ctx, s.d.rebind(
			`INSERT INTO workflow_step (id, run_id, name, step_index, attempt, status, input, started_at)
			 VALUES (?, ?, ?, ?, ?, ?, ?, ?)
			 ON CONFLICT(run_id, name, attempt) DO UPDATE SET status = excluded.status, input = excluded.input`),
			stepID, in.Step.RunID, in.Step.Name, in.Step.Index, in.Step.Attempt,
			string(in.Step.Status), s.d.jsonArg(in.Step.Input), s.d.timeArg(now),
		); err != nil {
			return fmt.Errorf("park for approval step: %w", err)
		}
		res, err := tx.ExecContext(ctx, s.d.rebind(
			`UPDATE workflow_run SET status = ?, current_step_name = ? WHERE id = ? AND `+sqlRunNotTerminal),
			string(domain.RunNeedsAttention), in.Step.Name, in.Step.RunID)
		if err != nil {
			return fmt.Errorf("park for approval status: %w", err)
		}
		if !found {
			return nil
		}
		if err := s.insertTimelineRowTx(ctx, tx, in.Step.RunID, namespaceID, seq, domain.TimelineKindStepStatus,
			domain.StepStatusPayload{Name: in.Step.Name, Status: string(in.Step.Status), Attempt: in.Step.Attempt, Index: &in.Step.Index}, nil); err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err == nil && n > 0 {
			return s.appendRunStatusTx(ctx, tx, in.Step.RunID, domain.RunStatusPayload{Status: string(domain.RunNeedsAttention)})
		}
		return nil
	})
}

// DecideApproval applies a decision to an open approval in one transaction: it stamps
// the decision on the approval row, completes the parked step with the decision
// payload (so replay resumes past the gate with the decision), and moves the run from
// needs_attention back to queued. The approval-status guard makes a double-decide a
// clean ErrApprovalNotOpen; a run no longer awaiting the decision (e.g. cancelled)
// rolls the whole decision back as ErrRunNotAwaitingAttention.
func (s *Store) DecideApproval(ctx context.Context, in domain.DecideApprovalInput) (domain.Approval, error) {
	now := s.clock.Now()
	namespaceID := in.NamespaceID
	err := s.withTx(ctx, func(tx *sql.Tx) error {
		var runID, stepName, status string
		var args, allow dbJSON
		err := tx.QueryRowContext(ctx, s.d.rebind(
			`SELECT run_id, step_name, args, allow, status FROM approval WHERE id = ? AND namespace_id = ?`), in.ID, namespaceID).
			Scan(&runID, &stepName, &args, &allow, &status)
		if errors.Is(err, sql.ErrNoRows) {
			return domain.ErrApprovalNotFound
		}
		if err != nil {
			return fmt.Errorf("decide approval load: %w", err)
		}
		if !domain.ApprovalStatus(status).IsOpen() {
			return domain.ErrApprovalNotOpen
		}
		// Read inside the tx, so a decision cannot be validated against a list the row
		// no longer carries.
		allowed, err := decodeAllow(allow.Raw)
		if err != nil {
			return err
		}
		if !domain.AllowsDecision(allowed, in.Decision) {
			return domain.ErrApprovalDecisionNotAllowed
		}
		// The status predicate is on the UPDATE, not only on the read above. Under READ
		// COMMITTED the read can see 'pending' while a concurrent transaction commits a
		// decision, and an UPDATE keyed on id alone would re-evaluate after the row lock
		// releases and overwrite it - recording a person as having approved a call the
		// clock had already refused.
		res, err := tx.ExecContext(ctx, s.d.rebind(
			`UPDATE approval SET status = ?, decision = ?, decided_by = ?, decided_via = ?, edited_args = ?, reason = ?, response = ?, decided_at = ?
			 WHERE id = ? AND namespace_id = ? AND status IN `+sqlOpenApprovalStatuses),
			string(in.Status), string(in.Decision), in.DecidedBy, string(in.DecidedVia),
			s.d.jsonArg(in.EditedArgs), in.Reason, s.d.jsonArg(in.Response), s.d.timeArg(in.DecidedAt),
			in.ID, namespaceID)
		if err != nil {
			return fmt.Errorf("decide approval stamp: %w", err)
		}
		if n, err := res.RowsAffected(); err == nil && n == 0 {
			return domain.ErrApprovalNotOpen
		}
		effectiveArgs := in.EditedArgs
		if effectiveArgs == nil {
			effectiveArgs = args.Raw
		}
		payload, err := json.Marshal(domain.ApprovalDecision{
			Status:     in.Status,
			Decision:   in.Decision,
			Args:       effectiveArgs,
			DecidedBy:  in.DecidedBy,
			DecidedVia: in.DecidedVia,
			Reason:     in.Reason,
			Response:   in.Response,
		})
		if err != nil {
			return fmt.Errorf("decide approval payload: %w", err)
		}
		if err := s.completeApprovalStepTx(ctx, tx, runID, stepName, payload, now); err != nil {
			return err
		}
		return s.resumeFromAttentionTx(ctx, tx, runID)
	})
	if err != nil {
		return domain.Approval{}, err
	}
	return s.GetApproval(ctx, in.ID)
}

// completeApprovalStepTx completes the run's parked approval step with the decision
// payload. Guarded on status='waiting' so it targets exactly the parked step; a
// no-op (no waiting step) skips the frame rather than erroring.
func (s *Store) completeApprovalStepTx(ctx context.Context, tx *sql.Tx, runID, name string, output json.RawMessage, now time.Time) error {
	seq, namespaceID, found, err := s.allocTimelineSeqTx(ctx, tx, runID)
	if err != nil {
		return fmt.Errorf("decide approval step: %w", err)
	}
	res, err := tx.ExecContext(ctx, s.d.rebind(
		`UPDATE workflow_step SET status = ?, output = ?, ended_at = ?, duration_ms = `+s.d.durationMs+`
		 WHERE run_id = ? AND name = ? AND status = ?`),
		string(domain.StepSucceeded), s.d.jsonArg(output), s.d.timeArg(now), s.d.timeArg(now),
		runID, name, string(domain.StepWaiting),
	)
	if err != nil {
		return fmt.Errorf("decide approval step: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("decide approval step rows: %w", err)
	}
	if !found || n == 0 {
		return nil
	}
	return s.insertTimelineRowTx(ctx, tx, runID, namespaceID, seq, domain.TimelineKindStepStatus,
		domain.StepStatusPayload{Name: name, Status: string(domain.StepSucceeded), Attempt: initialParkAttempt}, nil)
}

// failApprovalStepTx fails the run's parked approval step with the deadline's error,
// mirroring completeApprovalStepTx: approve and reject emit a step transition, so a
// gate the clock killed must emit one too rather than sitting at waiting on the live
// timeline for ever. Guarded on status='waiting' so it targets exactly the parked
// step; a no-op (no waiting step) skips the frame rather than erroring.
func (s *Store) failApprovalStepTx(ctx context.Context, tx *sql.Tx, runID, name string, stepErr protocol.StepError, errJSON json.RawMessage, now time.Time) error {
	seq, namespaceID, found, err := s.allocTimelineSeqTx(ctx, tx, runID)
	if err != nil {
		return fmt.Errorf("close approval step: %w", err)
	}
	res, err := tx.ExecContext(ctx, s.d.rebind(
		`UPDATE workflow_step SET status = ?, error = ?, ended_at = ?, duration_ms = `+s.d.durationMs+`
		 WHERE run_id = ? AND name = ? AND status = ?`),
		string(domain.StepFailed), s.d.jsonArg(errJSON), s.d.timeArg(now), s.d.timeArg(now),
		runID, name, string(domain.StepWaiting),
	)
	if err != nil {
		return fmt.Errorf("close approval step: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("close approval step rows: %w", err)
	}
	if !found || n == 0 {
		return nil
	}
	return s.insertTimelineRowTx(ctx, tx, runID, namespaceID, seq, domain.TimelineKindStepStatus,
		domain.StepStatusPayload{
			Name: name, Status: string(domain.StepFailed), Attempt: initialParkAttempt, Error: &stepErr,
		}, nil)
}

// resumeFromAttentionTx moves a run from needs_attention back to queued within an
// existing tx (the decide path), emitting the run-status frame. A run not awaiting
// the decision (already resumed, cancelled) rolls the decision back.
func (s *Store) resumeFromAttentionTx(ctx context.Context, tx *sql.Tx, runID string) error {
	res, err := tx.ExecContext(ctx, s.d.rebind(
		`UPDATE workflow_run SET status = ? WHERE id = ? AND status = ?`),
		string(domain.RunQueued), runID, string(domain.RunNeedsAttention))
	if err != nil {
		return fmt.Errorf("decide approval resume: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("decide approval resume rows: %w", err)
	}
	if n == 0 {
		return domain.ErrRunNotAwaitingAttention
	}
	return s.appendRunStatusTx(ctx, tx, runID, domain.RunStatusPayload{Status: string(domain.RunQueued)})
}

const approvalSelect = `SELECT ` + approvalColumns + ` FROM approval a LEFT JOIN workflow_run r ON r.id = a.run_id`

func (s *Store) GetApproval(ctx context.Context, id string) (domain.Approval, error) {
	row := s.queryRow(ctx, approvalSelect+` WHERE a.id = ?`, id)
	a, err := scanApproval(row)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Approval{}, domain.ErrApprovalNotFound
	}
	if err != nil {
		return domain.Approval{}, fmt.Errorf("get approval: %w", err)
	}
	return a, nil
}

// escalateExpiredSQL is named so the on_timeout filter can be asserted: without it
// every deciding action would escalate instead of resolving, which looks exactly like
// the old behaviour and would pass every other test.
const escalateExpiredSQL = `UPDATE approval SET status = ? WHERE status = ? AND on_timeout = ? AND expires_at IS NOT NULL AND expires_at <= ? RETURNING id`

// EscalateExpiredApprovals never touches the run: an escalated approval is still open,
// so its run stays suspended, now awaiting the escalation target. The status='pending'
// guard makes it idempotent, so a re-run never re-notifies. Rows with a deciding action
// are left for ListExpiredApprovals.
func (s *Store) EscalateExpiredApprovals(ctx context.Context, now time.Time) ([]domain.Approval, error) {
	rows, err := s.query(ctx, escalateExpiredSQL,
		string(domain.ApprovalEscalated), string(domain.ApprovalPending), string(domain.OnTimeoutEscalate), s.d.timeArg(now))
	if err != nil {
		return nil, fmt.Errorf("escalate expired approvals: %w", err)
	}
	ids, err := collectRows(rows, func(sc rowScanner) (string, error) {
		var id string
		return id, sc.Scan(&id)
	})
	if err != nil {
		return nil, fmt.Errorf("escalate expired approvals: %w", err)
	}
	out := make([]domain.Approval, 0, len(ids))
	for _, id := range ids {
		appr, err := s.GetApproval(ctx, id)
		if err != nil {
			return nil, fmt.Errorf("escalate expired approvals load %s: %w", id, err)
		}
		out = append(out, appr)
	}
	return out, nil
}

// CloseApprovalForTimeout resolves an approval whose action is fail, in ONE
// transaction: it stamps the row cancelled (terminal without a decision, which is
// exactly what happened), fails the parked step, and fails the run with it.
//
// One transaction because two would not be atomic in the way that matters: if the run
// failed to fail after the approval was already closed, the approval would be gone from
// the inbox and the run would sit in needs_attention with nothing left to release it -
// no worker, no lease, so no reaper, and never listed again. A crash between two
// statements is ordinary during a rolling deploy.
//
// The status predicate is on the UPDATE, so it is a compare-and-swap rather than a
// check-then-act, and the loser of a race with a human decision gets ErrApprovalNotOpen
// having changed nothing. applied is false when a concurrent terminal transition won.
func (s *Store) CloseApprovalForTimeout(ctx context.Context, in domain.CloseApprovalInput) (bool, error) {
	errJSON, err := stepErrorJSON(in.Error)
	if err != nil {
		return false, fmt.Errorf("close approval: %w", err)
	}
	now := s.clock.Now()
	namespaceID := in.NamespaceID
	var applied bool
	err = s.withTx(ctx, func(tx *sql.Tx) error {
		var runID, stepName, status string
		err := tx.QueryRowContext(ctx, s.d.rebind(
			`SELECT run_id, step_name, status FROM approval WHERE id = ? AND namespace_id = ?`), in.ID, namespaceID).
			Scan(&runID, &stepName, &status)
		if errors.Is(err, sql.ErrNoRows) {
			return domain.ErrApprovalNotFound
		}
		if err != nil {
			return fmt.Errorf("close approval load: %w", err)
		}
		if !domain.ApprovalStatus(status).IsOpen() {
			return domain.ErrApprovalNotOpen
		}
		res, err := tx.ExecContext(ctx, s.d.rebind(
			`UPDATE approval SET status = ?, decided_by = ?, decided_via = ?, decided_at = ?
			 WHERE id = ? AND namespace_id = ? AND status IN `+sqlOpenApprovalStatuses),
			string(domain.ApprovalCancelled), domain.SystemTimeoutActor, string(domain.DecidedViaTimeout),
			s.d.timeArg(now), in.ID, namespaceID)
		if err != nil {
			return fmt.Errorf("close approval stamp: %w", err)
		}
		if n, err := res.RowsAffected(); err == nil && n == 0 {
			return domain.ErrApprovalNotOpen
		}
		if err := s.failApprovalStepTx(ctx, tx, runID, stepName, in.Error, errJSON, now); err != nil {
			return err
		}
		runRes, err := tx.ExecContext(ctx, s.d.rebind(
			`UPDATE workflow_run
			 SET status = ?, error = ?, error_count = error_count + 1, ended_at = ?, duration_ms = `+s.d.durationMs+`
			 WHERE id = ? AND `+sqlRunNotTerminal),
			string(domain.RunFailed), s.d.jsonArg(errJSON), s.d.timeArg(now), s.d.timeArg(now), runID)
		if err != nil {
			return fmt.Errorf("close approval run: %w", err)
		}
		n, err := runRes.RowsAffected()
		if err != nil {
			return fmt.Errorf("close approval run rows: %w", err)
		}
		if n == 0 {
			// A concurrent terminal transition won. The approval and step are still
			// correctly closed; the caller skips the failure side effects.
			applied = false
			return nil
		}
		applied = true
		if err := s.cancelInFlightStepsTx(ctx, tx, runID, s.d.timeArg(now)); err != nil {
			return fmt.Errorf("close approval siblings: %w", err)
		}
		return s.appendRunStatusTx(ctx, tx, runID, domain.RunStatusPayload{Status: string(domain.RunFailed)})
	})
	return applied, err
}

// ListExpiredApprovals returns the still-open approvals past their deadline whose
// action decides rather than escalates. It reads rather than claims: each resolution
// re-asserts the open status on its own UPDATE, so the loser of a race gets
// ErrApprovalNotOpen. That predicate is what makes a lease unnecessary - without it the
// read here would be a plain check-then-act.
func (s *Store) ListExpiredApprovals(ctx context.Context, now time.Time) ([]domain.Approval, error) {
	rows, err := s.query(ctx,
		approvalSelect+` WHERE a.status IN `+sqlOpenApprovalStatuses+` AND a.on_timeout <> ?
		 AND a.expires_at IS NOT NULL AND a.expires_at <= ? ORDER BY a.expires_at ASC LIMIT ?`,
		string(domain.OnTimeoutEscalate), s.d.timeArg(now), maxApprovalLimit)
	if err != nil {
		return nil, fmt.Errorf("list expired approvals: %w", err)
	}
	out, err := collectRows(rows, scanApproval)
	if err != nil {
		return nil, fmt.Errorf("list expired approvals: %w", err)
	}
	return out, nil
}

func (s *Store) ListApprovals(ctx context.Context, opts domain.ListApprovalsOptions) ([]domain.Approval, error) {
	conds := []string{"a.namespace_id = ?"}
	args := []any{opts.NamespaceID}
	if opts.Status != "" {
		conds = append(conds, "a.status = ?")
		args = append(args, string(opts.Status))
	}
	if opts.RunID != "" {
		conds = append(conds, "a.run_id = ?")
		args = append(args, opts.RunID)
	}
	query := approvalSelect + whereClause(conds) + " ORDER BY a.requested_at DESC, a.id DESC LIMIT ?"
	args = append(args, clampLimit(opts.Limit, defaultApprovalLimit, maxApprovalLimit))

	rows, err := s.query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list approvals: %w", err)
	}
	out, err := collectRows(rows, scanApproval)
	if err != nil {
		return nil, fmt.Errorf("list approvals: %w", err)
	}
	return out, nil
}
