package sqlstore

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/protocol"
)

const (
	defaultRunLogLimit = 100
	maxRunLogLimit     = 1000
)

// logPayload is the JSON stored in a kind='log' timeline row.
type logPayload struct {
	Level   string          `json:"level"`
	Message string          `json:"message"`
	Fields  json.RawMessage `json:"fields,omitempty"`
	Scope   string          `json:"scope"`
	Attempt int             `json:"attempt"`
}

func (s *Store) AppendRunLogs(ctx context.Context, runID string, runAttempt int, attemptByScope map[string]int, logs []protocol.LogLine) error {
	if len(logs) == 0 {
		return nil
	}
	return s.withTx(ctx, func(tx *sql.Tx) error {
		for _, line := range logs {
			attempt := runAttempt
			if a, ok := attemptByScope[line.Scope]; ok {
				attempt = a
			}
			payload := logPayload{
				Level:   line.Level,
				Message: line.Message,
				Fields:  s.redactor.Apply(line.Fields),
				Scope:   line.Scope,
				Attempt: attempt,
			}
			if err := s.appendTimelineTx(ctx, tx, runID, domain.TimelineKindLog, payload,
				logDedupeID(runID, attempt, line.Scope, line.Index)); err != nil {
				return fmt.Errorf("append run logs: %w", err)
			}
		}
		return nil
	})
}

func (s *Store) ListRunLogs(ctx context.Context, opts domain.ListRunLogsOptions) ([]domain.RunLogRecord, error) {
	rows, err := s.query(ctx,
		`SELECT seq, ts, payload FROM workflow_run_timeline
		 WHERE run_id = ? AND kind = ? AND seq > ?
		 ORDER BY seq ASC LIMIT ?`,
		opts.RunID, string(domain.TimelineKindLog), opts.From, clampLimit(opts.Limit, defaultRunLogLimit, maxRunLogLimit),
	)
	if err != nil {
		return nil, fmt.Errorf("list run logs: %w", err)
	}
	out, err := collectRows(rows, scanRunLog)
	if err != nil {
		return nil, fmt.Errorf("list run logs: %w", err)
	}
	return out, nil
}

func (s *Store) ListRunLogsNewestFirst(ctx context.Context, opts domain.ListRunLogsBeforeOptions) ([]domain.RunLogRecord, error) {
	query := `SELECT seq, ts, payload FROM workflow_run_timeline WHERE run_id = ? AND kind = ?`
	args := []any{opts.RunID, string(domain.TimelineKindLog)}
	if opts.Before > 0 {
		query += ` AND seq < ?`
		args = append(args, opts.Before)
	}
	query += ` ORDER BY seq DESC LIMIT ?`
	args = append(args, clampLimit(opts.Limit, defaultRunLogLimit, maxRunLogLimit))
	rows, err := s.query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list run logs newest first: %w", err)
	}
	out, err := collectRows(rows, scanRunLog)
	if err != nil {
		return nil, fmt.Errorf("list run logs newest first: %w", err)
	}
	return out, nil
}

func scanRunLog(sc rowScanner) (domain.RunLogRecord, error) {
	var (
		rec     domain.RunLogRecord
		ts      dbTime
		payload dbJSON
	)
	if err := sc.Scan(&rec.Seq, &ts, &payload); err != nil {
		return domain.RunLogRecord{}, err
	}
	var p logPayload
	if len(payload.Raw) > 0 {
		if err := json.Unmarshal(payload.Raw, &p); err != nil {
			return domain.RunLogRecord{}, fmt.Errorf("scan run log: %w", err)
		}
	}
	rec.Ts = ts.Time
	rec.Level, rec.Message, rec.Fields = p.Level, p.Message, p.Fields
	rec.Scope, rec.Attempt = p.Scope, p.Attempt
	return rec, nil
}

// logDedupeID derives the replay-stable dedupe key for a log line from the call
// that produced it, mirroring childRunID's deterministic hashing. NUL separators
// keep scopes like "charge" from colliding across the attempt/index boundary.
func logDedupeID(runID string, attempt int, scope string, index int) string {
	sum := sha256.Sum256(fmt.Appendf(nil, "%s\x00%d\x00%s\x00%d", runID, attempt, scope, index))
	return hex.EncodeToString(sum[:16])
}
