package sqlstore

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/anbturki/durarun/domain"
)

// cronCursor is a cron trigger's carried-forward state: the next-fire cursor plus
// the scheduled time of its last fire (see replaceTriggers).
type cronCursor struct {
	nextFireAt  time.Time
	lastFiredAt *time.Time
}

// replaceTriggers swaps a workflow's trigger rows for the given set inside the
// registration transaction. A cron trigger whose expression is unchanged keeps
// its existing next_fire_at and last_fired_at cursor; a new expression takes the def's
// next_fire_at but inherits the workflow's latest last_fired_at, so a worker that
// alternates equivalent expressions cannot reset the minimum-interval guard.
func (s *Store) replaceTriggers(ctx context.Context, tx *sql.Tx, def domain.WorkflowDefinition) error {
	namespace := def.NamespaceID
	preserved, err := s.cronCursors(ctx, tx, namespace, def.App, def.Name)
	if err != nil {
		return err
	}
	latestFired := latestLastFired(preserved)
	if _, err := tx.ExecContext(ctx, s.d.rebind(
		`DELETE FROM workflow_trigger WHERE namespace_id = ? AND app = ? AND workflow_name = ?`),
		namespace, def.App, def.Name); err != nil {
		return fmt.Errorf("replace triggers delete: %w", err)
	}
	triggers := def.Triggers
	if len(triggers) == 0 && !domain.AppReserved(s.reserved, def.App) {
		// A workflow that declares no triggers is matchable by its own name; a reserved
		// app's workflow is reached by its own path alone.
		triggers = []domain.Trigger{{Kind: domain.TriggerEvent, EventPattern: def.Name}}
	}
	for i, t := range triggers {
		var nextArg, lastFiredArg any
		if t.Kind == domain.TriggerCron {
			next := t.NextFireAt
			lastFired := latestFired
			if prev, ok := preserved[t.CronExpr]; ok {
				next, lastFired = prev.nextFireAt, prev.lastFiredAt
			}
			nextArg = s.d.timeArg(next)
			lastFiredArg = s.d.timePtrArg(lastFired)
		}
		if _, err := tx.ExecContext(ctx, s.d.rebind(
			`INSERT INTO workflow_trigger
			   (id, workflow_name, namespace_id, app, kind, event_pattern, is_wildcard, cel_if, cron_expr, next_fire_at, last_fired_at)
			 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`),
			fmt.Sprintf("%s/%s/%s#%d", namespace, def.App, def.Name, i), def.Name, namespace, def.App, string(t.Kind),
			t.EventPattern, t.IsWildcard(), t.If, t.CronExpr, nextArg, lastFiredArg,
		); err != nil {
			return fmt.Errorf("replace triggers insert: %w", err)
		}
	}
	return nil
}

// latestLastFired is the most recent last-fire among a workflow's cron cursors, nil when
// none has fired.
func latestLastFired(cursors map[string]cronCursor) *time.Time {
	var latest *time.Time
	for _, c := range cursors {
		if c.lastFiredAt != nil && (latest == nil || c.lastFiredAt.After(*latest)) {
			latest = c.lastFiredAt
		}
	}
	return latest
}

func (s *Store) cronCursors(ctx context.Context, tx *sql.Tx, namespace, app, workflow string) (map[string]cronCursor, error) {
	rows, err := tx.QueryContext(ctx, s.d.rebind(
		`SELECT cron_expr, next_fire_at, last_fired_at FROM workflow_trigger
		 WHERE namespace_id = ? AND app = ? AND workflow_name = ? AND kind = ? AND next_fire_at IS NOT NULL`),
		namespace, app, workflow, string(domain.TriggerCron))
	if err != nil {
		return nil, fmt.Errorf("read cron cursors: %w", err)
	}
	defer func() { _ = rows.Close() }()
	cursors := map[string]cronCursor{}
	for rows.Next() {
		var (
			expr string
			next dbTime
			last dbTime
		)
		if err := rows.Scan(&expr, &next, &last); err != nil {
			return nil, fmt.Errorf("scan cron cursor: %w", err)
		}
		if next.Valid {
			cursors[expr] = cronCursor{nextFireAt: next.Time, lastFiredAt: last.ptr()}
		}
	}
	return cursors, rows.Err()
}

// HasEventSubscribers reports whether any event trigger in the namespace matches
// eventName. It reads only the candidate trigger rows (never loads a workflow def, unlike
// MatchEventTriggers) and returns on the first prefix-accurate match, so the run-finished
// terminal seam can skip emission cheaply when no workflow subscribes.
func (s *Store) HasEventSubscribers(ctx context.Context, namespaceID, eventName string) (bool, error) {
	namespace := namespaceID
	rows, err := s.query(ctx,
		`SELECT event_pattern FROM workflow_trigger
		 WHERE namespace_id = ? AND kind = ? AND (event_pattern = ? OR is_wildcard = ?)`,
		namespace, string(domain.TriggerEvent), eventName, true)
	if err != nil {
		return false, fmt.Errorf("has event subscribers: %w", err)
	}
	patterns, err := collectRows(rows, func(sc rowScanner) (string, error) {
		var p string
		return p, sc.Scan(&p)
	})
	if err != nil {
		return false, fmt.Errorf("has event subscribers scan: %w", err)
	}
	for _, p := range patterns {
		if (domain.Trigger{Kind: domain.TriggerEvent, EventPattern: p}).MatchesEvent(eventName) {
			return true, nil
		}
	}
	return false, nil
}

func (s *Store) MatchEventTriggers(ctx context.Context, namespaceID, eventName string) ([]domain.EventTriggerMatch, error) {
	namespace := namespaceID
	rows, err := s.query(ctx,
		`SELECT workflow_name, app, event_pattern, is_wildcard, cel_if FROM workflow_trigger
		 WHERE namespace_id = ? AND kind = ? AND (event_pattern = ? OR is_wildcard = ?)`,
		namespace, string(domain.TriggerEvent), eventName, true)
	if err != nil {
		return nil, fmt.Errorf("match event triggers: %w", err)
	}
	type row struct {
		workflow string
		app      string
		pattern  string
		wildcard bool
		celIf    string
	}
	candidates, err := collectRows(rows, func(sc rowScanner) (row, error) {
		var r row
		return r, sc.Scan(&r.workflow, &r.app, &r.pattern, &r.wildcard, &r.celIf)
	})
	if err != nil {
		return nil, fmt.Errorf("match event triggers scan: %w", err)
	}

	defs := map[string]domain.WorkflowDefinition{}
	var matches []domain.EventTriggerMatch
	for _, c := range candidates {
		t := domain.Trigger{Kind: domain.TriggerEvent, EventPattern: c.pattern}
		if !t.MatchesEvent(eventName) {
			continue
		}
		key := c.app + "\x00" + c.workflow
		def, ok := defs[key]
		if !ok {
			if def, err = s.GetWorkflow(ctx, namespace, c.app, c.workflow); err != nil {
				return nil, fmt.Errorf("match event triggers load %q/%q: %w", c.app, c.workflow, err)
			}
			defs[key] = def
		}
		matches = append(matches, domain.EventTriggerMatch{Workflow: def, If: c.celIf})
	}
	return matches, nil
}

func (s *Store) DueCronTriggers(ctx context.Context, asOf time.Time) ([]domain.DueCronTrigger, error) {
	rows, err := s.query(ctx,
		`SELECT id, workflow_name, namespace_id, app, cron_expr, next_fire_at, last_fired_at FROM workflow_trigger
		 WHERE kind = ? AND next_fire_at IS NOT NULL AND next_fire_at <= ?`,
		string(domain.TriggerCron), s.d.timeArg(asOf))
	if err != nil {
		return nil, fmt.Errorf("due cron triggers: %w", err)
	}
	return collectRows(rows, func(sc rowScanner) (domain.DueCronTrigger, error) {
		var (
			t         domain.DueCronTrigger
			next      dbTime
			lastFired dbTime
		)
		if err := sc.Scan(&t.ID, &t.WorkflowName, &t.NamespaceID, &t.App, &t.CronExpr, &next, &lastFired); err != nil {
			return domain.DueCronTrigger{}, err
		}
		t.NextFireAt, t.LastFiredAt = next.Time, lastFired.ptr()
		return t, nil
	})
}

// ClaimCronTick advances next_fire_at, guarded on the fire time the caller saw, so
// overlapping sweeps and multiple engine instances fire each tick once. It stamps
// last_fired_at with stamp in the same statement as the guarded advance, so the two
// can never drift apart the way a separate best-effort write could.
func (s *Store) ClaimCronTick(ctx context.Context, triggerID string, firedAt, next, stamp time.Time) (bool, error) {
	res, err := s.exec(ctx,
		`UPDATE workflow_trigger SET next_fire_at = ?, last_fired_at = ? WHERE id = ? AND next_fire_at = ?`,
		s.d.timeArg(next), s.d.timeArg(stamp), triggerID, s.d.timeArg(firedAt))
	if err != nil {
		return false, fmt.Errorf("claim cron tick: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("claim cron tick rows: %w", err)
	}
	return n == 1, nil
}
