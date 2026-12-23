package sqlstore

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/anbturki/durarun/domain"
)

const (
	defaultTimelineLimit = 500
	maxTimelineLimit     = 1000

	defaultNamespaceTimelineLimit = 500
	maxNamespaceTimelineLimit     = 2000
)

// allocTimelineSeqTx advances the run's timeline counter and returns the next seq
// plus the run's namespace (read off the same row, so callers that lack it - the status
// transitions - need not thread it). found is false when the run does not exist (no
// row updated), letting a step writer fall through to its own not-found handling.
//
// Step writers call this FIRST in their tx, so the run row is locked before the step
// row. That matches the run-then-step lock order of CancelRun/FailRunCascade, so an
// external cancel and the orchestrator's step write can't deadlock on Postgres by
// acquiring the same two rows in opposite orders. A seq consumed by a write that
// then no-ops leaves a gap; only per-run ordering matters, not gap-freeness.
func (s *Store) allocTimelineSeqTx(ctx context.Context, tx *sql.Tx, runID string) (seq int64, namespaceID string, found bool, err error) {
	err = tx.QueryRowContext(ctx, s.d.rebind(
		`UPDATE workflow_run SET timeline_seq = timeline_seq + 1 WHERE id = ? RETURNING timeline_seq, namespace_id`),
		runID).Scan(&seq, &namespaceID)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, "", false, nil
	}
	if err != nil {
		return 0, "", false, fmt.Errorf("alloc timeline seq: %w", err)
	}
	return seq, namespaceID, true, nil
}

// insertTimelineRowTx writes one row with a pre-allocated seq. dedupeID is set only
// for log rows (a non-nil string); the ON CONFLICT no-op makes a log re-emitted on
// replay idempotent, while status rows (nil dedupeID) always insert.
func (s *Store) insertTimelineRowTx(ctx context.Context, tx *sql.Tx, runID, namespaceID string, seq int64, kind domain.TimelineKind, payload, dedupeID any) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("append timeline: %w", err)
	}
	now := s.clock.Now()
	res, err := tx.ExecContext(ctx, s.d.rebind(
		`INSERT INTO workflow_run_timeline (run_id, namespace_id, seq, ts, kind, payload, dedupe_id)
		 VALUES (?, ?, ?, ?, ?, ?, ?)
		 ON CONFLICT (run_id, dedupe_id) WHERE dedupe_id IS NOT NULL DO NOTHING`),
		runID, namespaceID, seq, s.d.timeArg(now), string(kind), s.d.jsonArg(body), dedupeID,
	)
	if err != nil {
		return fmt.Errorf("append timeline insert: %w", err)
	}
	// Skip the broadcast when ON CONFLICT no-oped (a log re-emitted on replay): the
	// row already existed, so a live subscriber has already seen it.
	if n, err := res.RowsAffected(); err == nil && n > 0 {
		s.recordFrame(tx, domain.TelemetryFrame{
			NamespaceID: namespaceID, RunID: runID, Seq: seq, Ts: now, Kind: kind,
			Payload: append(json.RawMessage(nil), body...),
		})
	}
	return nil
}

// appendTimelineTx allocates a seq and inserts one row. Used where the run-row lock
// is already held in the right order: the run-status writers (which update the run
// row before any step row) and the log append. A vanished run is a silent no-op.
func (s *Store) appendTimelineTx(ctx context.Context, tx *sql.Tx, runID string, kind domain.TimelineKind, payload, dedupeID any) error {
	seq, namespaceID, found, err := s.allocTimelineSeqTx(ctx, tx, runID)
	if err != nil || !found {
		return err
	}
	return s.insertTimelineRowTx(ctx, tx, runID, namespaceID, seq, kind, payload, dedupeID)
}

// appendRunStatusTx records a run status transition; called inside the same tx as
// the status write so the timeline never disagrees with workflow_run.
func (s *Store) appendRunStatusTx(ctx context.Context, tx *sql.Tx, runID string, p domain.RunStatusPayload) error {
	return s.appendTimelineTx(ctx, tx, runID, domain.TimelineKindRunStatus, p, nil)
}

// AppendAIChunk records one streamed token delta as an ai_chunk timeline row, but
// only when runID belongs to namespaceID: a connected runner is scoped to its tenant,
// so a chunk naming a run outside it is dropped (ErrRunNotFound, no existence leak)
// and the tx rolls back, consuming no seq. Ordered per run by the allocated seq; the
// live SSE broadcast rides insertTimelineRowTx's recordFrame.
func (s *Store) AppendAIChunk(ctx context.Context, namespaceID, runID string, p domain.AIChunkPayload) error {
	return s.withTx(ctx, func(tx *sql.Tx) error {
		seq, ns, found, err := s.allocTimelineSeqTx(ctx, tx, runID)
		if err != nil {
			return err
		}
		if !found || ns != namespaceID {
			return domain.ErrRunNotFound
		}
		return s.insertTimelineRowTx(ctx, tx, runID, ns, seq, domain.TimelineKindAIChunk, p, nil)
	})
}

// AppendAgentEvent records one agent-loop event as an agent_event timeline row, under
// the same tenant scoping as AppendAIChunk: a frame naming a run outside the connected
// runner's namespace is dropped (ErrRunNotFound, no existence leak) and the tx rolls
// back, consuming no seq.
//
// Unlike a chunk it is deduped, the way a log line is, and that is what makes the whole
// emission design safe. A run makes many passes over the same loop - parking on a human,
// resuming after a crash - and the loop re-walks its committed turns on every one of
// them. Deduping here means the loop may report an event wherever it happens, instead of
// only from inside a step body, and a re-reported event is a no-op rather than a
// duplicate row.
func (s *Store) AppendAgentEvent(ctx context.Context, namespaceID, runID string, p domain.AgentEventPayload) error {
	return s.withTx(ctx, func(tx *sql.Tx) error {
		seq, ns, found, err := s.allocTimelineSeqTx(ctx, tx, runID)
		if err != nil {
			return err
		}
		if !found || ns != namespaceID {
			return domain.ErrRunNotFound
		}
		dedupe := agentEventDedupeID(runID, p.Attempt, p.Step, p.Event)
		return s.insertTimelineRowTx(ctx, tx, runID, ns, seq, domain.TimelineKindAgentEvent, p, dedupe)
	})
}

// agentEventDedupeID derives the replay-stable dedupe key for one agent event, mirroring
// logDedupeID. (step, event) is unique within a pass - a turn raises turn.started and
// turn.finished from one step id, a gated call raises its approval events from another -
// and attempt is part of the key because a retry is a genuinely new execution whose
// events belong on the timeline beside the previous attempt's.
func agentEventDedupeID(runID string, attempt int, step, event string) string {
	sum := sha256.Sum256(fmt.Appendf(nil, "%s\x00%d\x00%s\x00%s", runID, attempt, step, event))
	return hex.EncodeToString(sum[:16])
}

func (s *Store) ListRunTimeline(ctx context.Context, opts domain.ListRunTimelineOptions) ([]domain.TimelineFrame, error) {
	rows, err := s.query(ctx,
		`SELECT seq, ts, kind, payload FROM workflow_run_timeline
		 WHERE run_id = ? AND seq > ?
		 ORDER BY seq ASC LIMIT ?`,
		opts.RunID, opts.From, clampLimit(opts.Limit, defaultTimelineLimit, maxTimelineLimit),
	)
	if err != nil {
		return nil, fmt.Errorf("list run timeline: %w", err)
	}
	out, err := collectRows(rows, scanTimelineFrame)
	if err != nil {
		return nil, fmt.Errorf("list run timeline: %w", err)
	}
	return out, nil
}

// ListRunTransitionsNewestFirst pages a run's run_status and step_status rows by
// descending seq, below opts.Before when it is set.
func (s *Store) ListRunTransitionsNewestFirst(ctx context.Context, opts domain.ListRunTransitionsBeforeOptions) ([]domain.TimelineFrame, error) {
	kinds := domain.TransitionTimelineKinds
	placeholders := strings.TrimSuffix(strings.Repeat("?,", len(kinds)), ",")
	query := `SELECT seq, ts, kind, payload FROM workflow_run_timeline WHERE run_id = ? AND kind IN (` + placeholders + `)`
	args := []any{opts.RunID}
	for _, k := range kinds {
		args = append(args, string(k))
	}
	if opts.Before > 0 {
		query += ` AND seq < ?`
		args = append(args, opts.Before)
	}
	query += ` ORDER BY seq DESC LIMIT ?`
	args = append(args, clampLimit(opts.Limit, defaultTimelineLimit, maxTimelineLimit))
	rows, err := s.query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list run transitions newest first: %w", err)
	}
	out, err := collectRows(rows, scanTimelineFrame)
	if err != nil {
		return nil, fmt.Errorf("list run transitions newest first: %w", err)
	}
	return out, nil
}

// ListNamespaceTimeline reads a namespace's rows of the requested kinds at or after opts.Since,
// ascending by ts. The namespace stream has no global seq cursor, so it tails by ts with a
// lookback overlap and dedupes by (run_id, seq) on the consumer side - this query just returns
// the window. opts.Kinds defaults to run_status only (the runs-list firehose); the transition
// stream passes {run_status, step_status} to also carry step-level frames. Ordered by ts so the
// resumable ?since cursor seeks it (backed by the (namespace_id, ts, run_id, seq) index).
func (s *Store) ListNamespaceTimeline(ctx context.Context, opts domain.ListNamespaceTimelineOptions) ([]domain.NamespaceTimelineFrame, error) {
	kinds := opts.Kinds
	if len(kinds) == 0 {
		kinds = []domain.TimelineKind{domain.TimelineKindRunStatus}
	}
	args := make([]any, 0, len(kinds)+3)
	args = append(args, opts.NamespaceID)
	placeholders := make([]string, len(kinds))
	for i, k := range kinds {
		placeholders[i] = "?"
		args = append(args, string(k))
	}
	args = append(args, s.d.timeArg(opts.Since),
		clampLimit(opts.Limit, defaultNamespaceTimelineLimit, maxNamespaceTimelineLimit))
	rows, err := s.query(ctx, fmt.Sprintf(
		`SELECT run_id, seq, ts, kind, payload FROM workflow_run_timeline
		 WHERE namespace_id = ? AND kind IN (%s) AND ts >= ?
		 ORDER BY ts ASC, run_id ASC, seq ASC LIMIT ?`, strings.Join(placeholders, ",")),
		args...,
	)
	if err != nil {
		return nil, fmt.Errorf("list namespace timeline: %w", err)
	}
	out, err := collectRows(rows, scanNamespaceTimelineFrame)
	if err != nil {
		return nil, fmt.Errorf("list namespace timeline: %w", err)
	}
	return out, nil
}

func scanNamespaceTimelineFrame(sc rowScanner) (domain.NamespaceTimelineFrame, error) {
	var (
		f       domain.NamespaceTimelineFrame
		ts      dbTime
		kind    string
		payload dbJSON
	)
	if err := sc.Scan(&f.RunID, &f.Seq, &ts, &kind, &payload); err != nil {
		return domain.NamespaceTimelineFrame{}, err
	}
	f.Ts = ts.Time
	f.Kind = domain.TimelineKind(kind)
	f.Payload = payload.Raw
	return f, nil
}

func scanTimelineFrame(sc rowScanner) (domain.TimelineFrame, error) {
	var (
		f       domain.TimelineFrame
		ts      dbTime
		kind    string
		payload dbJSON
	)
	if err := sc.Scan(&f.Seq, &ts, &kind, &payload); err != nil {
		return domain.TimelineFrame{}, err
	}
	f.Ts = ts.Time
	f.Kind = domain.TimelineKind(kind)
	f.Payload = payload.Raw
	return f, nil
}
