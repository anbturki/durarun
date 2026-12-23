package sqlstore

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"github.com/anbturki/durarun/domain"
)

const (
	defaultSessionLimit = 100
	maxSessionLimit     = 500
)

// ListSessions groups a namespace's runs by session id into per-conversation
// summaries. Per-status counts come from conditional sums built off the closed
// RunStatuses set (one bind each, so no status literal is hard-coded); the AI
// token/cost rollup joins a per-run step aggregate that yields NULL for a run that
// reported nothing, so an outer SUM stays NULL when no run in the session did -
// preserving the unreported-vs-zero distinction at the session level.
func (s *Store) ListSessions(ctx context.Context, opts domain.ListRunsOptions, limit int) ([]domain.SessionSummary, error) {
	if limit < 1 {
		limit = defaultSessionLimit
	}
	if limit > maxSessionLimit {
		limit = maxSessionLimit
	}
	opts.Status = "" // the per-status breakdown spans every status regardless of filter
	conds, condArgs := s.runListConds(opts)

	statusCols := make([]string, len(domain.RunStatuses))
	statusArgs := make([]any, len(domain.RunStatuses))
	for i, st := range domain.RunStatuses {
		statusCols[i] = "SUM(CASE WHEN status = ? THEN 1 ELSE 0 END)"
		statusArgs[i] = string(st)
	}

	// The status-count binds sit in the SELECT, ahead of the WHERE binds; the row cap
	// binds last (the trailing LIMIT ?).
	args := append(statusArgs, condArgs...)
	args = append(args, limit)

	query := `SELECT r.session, COUNT(*), MIN(r.started_at), MAX(r.started_at),
		CAST(SUM(su.tok) AS BIGINT), SUM(su.cost), ` + strings.Join(statusCols, ", ") + `
		FROM workflow_run r
		LEFT JOIN (
			SELECT run_id,
				CASE WHEN COUNT(ai_tokens_in) + COUNT(ai_tokens_out) > 0
					THEN SUM(` + tokenAddends("") + `) END AS tok,
				SUM(ai_cost) AS cost
			FROM workflow_step GROUP BY run_id
		) su ON su.run_id = r.id` +
		whereClause(conds) +
		` GROUP BY r.session ORDER BY MAX(r.started_at) DESC, r.session DESC LIMIT ?`

	rows, err := s.query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list sessions: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []domain.SessionSummary
	for rows.Next() {
		var (
			session      string
			runCount     int
			firstStarted dbTime
			lastStarted  dbTime
			tokens       sql.NullInt64
			cost         sql.NullFloat64
		)
		statusCounts := make([]sql.NullInt64, len(domain.RunStatuses))
		dest := []any{&session, &runCount, &firstStarted, &lastStarted, &tokens, &cost}
		for i := range statusCounts {
			dest = append(dest, &statusCounts[i])
		}
		if err := rows.Scan(dest...); err != nil {
			return nil, fmt.Errorf("list sessions: %w", err)
		}
		counts := make(map[domain.RunStatus]int)
		for i, st := range domain.RunStatuses {
			if statusCounts[i].Valid && statusCounts[i].Int64 > 0 {
				counts[st] = int(statusCounts[i].Int64)
			}
		}
		out = append(out, domain.SessionSummary{
			Session:        session,
			RunCount:       runCount,
			StatusCounts:   counts,
			AITokens:       intPtr(tokens),
			AICost:         floatPtr(cost),
			FirstStartedAt: firstStarted.Time,
			LastStartedAt:  lastStarted.Time,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list sessions: %w", err)
	}
	return out, nil
}
