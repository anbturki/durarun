package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/anbturki/durarun/domain"
)

const scheduleColumns = `id, namespace_id, app, workflow_name, external_id, cron_expr, timezone, overlap, missed_fire,
	catch_up_window_seconds, input, paused, next_fire_at, last_fired_at, created_at, updated_at`

func scanSchedule(sc rowScanner) (domain.WorkflowSchedule, error) {
	var (
		s          domain.WorkflowSchedule
		externalID sql.NullString
		overlap    string
		missedFire string
		windowSecs int64
		input      []byte
		next       dbTime
		lastFired  dbTime
		created    dbTime
		updated    dbTime
	)
	if err := sc.Scan(&s.ID, &s.NamespaceID, &s.App, &s.Workflow, &externalID, &s.Cron, &s.Timezone, &overlap, &missedFire,
		&windowSecs, &input, &s.Paused, &next, &lastFired, &created, &updated); err != nil {
		return domain.WorkflowSchedule{}, err
	}
	s.ExternalID = externalID.String
	s.Overlap = domain.ScheduleOverlap(overlap)
	s.MissedFire = domain.MissedFire(missedFire)
	s.CatchUpWindow = time.Duration(windowSecs) * time.Second
	s.Input = input
	s.NextFireAt = next.Time
	s.LastFiredAt = lastFired.ptr()
	s.CreatedAt = created.Time
	s.UpdatedAt = updated.Time
	return s, nil
}

// PutSchedule creates the schedule or replaces its definition, keeping its last fire.
// paused sets the pause when given; nil creates it live and a replace keeps the stored
// pause. created reports a new schedule. A new one past maxSchedules (0 is no cap)
// is ErrScheduleLimitReached; the count and insert run under the namespace's row lock.
func (s *Store) PutSchedule(ctx context.Context, sch domain.WorkflowSchedule, paused *bool, maxSchedules int) (out domain.WorkflowSchedule, created bool, err error) {
	if err := requireNamespace(sch.NamespaceID); err != nil {
		return domain.WorkflowSchedule{}, false, err
	}
	now := s.d.timeArg(s.clock.Now())
	err = s.withTx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, s.d.rebind(`SELECT 1 FROM namespace WHERE id = ? FOR UPDATE`), sch.NamespaceID); err != nil {
			return fmt.Errorf("lock namespace: %w", err)
		}
		var exists bool
		if err := tx.QueryRowContext(ctx, s.d.rebind(`SELECT EXISTS (SELECT 1 FROM workflow_schedule WHERE namespace_id = ? AND id = ?)`),
			sch.NamespaceID, sch.ID).Scan(&exists); err != nil {
			return fmt.Errorf("find schedule: %w", err)
		}
		if !exists && maxSchedules > 0 {
			var count int
			if err := tx.QueryRowContext(ctx, s.d.rebind(`SELECT COUNT(*) FROM workflow_schedule WHERE namespace_id = ?`), sch.NamespaceID).Scan(&count); err != nil {
				return fmt.Errorf("count schedules: %w", err)
			}
			if count >= maxSchedules {
				return domain.ErrScheduleLimitReached
			}
		}
		created = !exists
		row := tx.QueryRowContext(ctx, s.d.rebind(
			`INSERT INTO workflow_schedule (id, namespace_id, app, workflow_name, external_id, cron_expr, timezone, overlap, missed_fire,
			   catch_up_window_seconds, input, paused, next_fire_at, created_at, updated_at)
			 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, COALESCE(?, FALSE), ?, ?, ?)
			 ON CONFLICT (namespace_id, id) DO UPDATE SET app = excluded.app, workflow_name = excluded.workflow_name,
			   external_id = excluded.external_id, cron_expr = excluded.cron_expr, timezone = excluded.timezone,
			   overlap = excluded.overlap, missed_fire = excluded.missed_fire,
			   catch_up_window_seconds = excluded.catch_up_window_seconds, input = excluded.input,
			   paused = CASE WHEN ? THEN excluded.paused ELSE workflow_schedule.paused END,
			   next_fire_at = excluded.next_fire_at, updated_at = excluded.updated_at
			 RETURNING `+scheduleColumns),
			sch.ID, sch.NamespaceID, sch.App, sch.Workflow, nullString(sch.ExternalID), sch.Cron, sch.Timezone,
			string(sch.Overlap), string(sch.MissedFire), int64(sch.CatchUpWindow/time.Second), s.d.jsonArg(sch.Input),
			paused, s.d.timeArg(sch.NextFireAt), now, now, paused != nil)
		out, err = scanSchedule(row)
		if pgIsUniqueViolation(err) {
			return domain.ErrScheduleExternalIDTaken
		}
		return err
	})
	if err != nil {
		return domain.WorkflowSchedule{}, false, err
	}
	return out, created, nil
}

func (s *Store) GetSchedule(ctx context.Context, namespaceID, id string) (domain.WorkflowSchedule, error) {
	sch, err := scanSchedule(s.queryRow(ctx, `SELECT `+scheduleColumns+` FROM workflow_schedule WHERE namespace_id = ? AND id = ?`, namespaceID, id))
	if errors.Is(err, sql.ErrNoRows) {
		return domain.WorkflowSchedule{}, domain.ErrScheduleNotFound
	}
	if err != nil {
		return domain.WorkflowSchedule{}, fmt.Errorf("get schedule: %w", err)
	}
	return sch, nil
}

// ListSchedules is newest first, keyset on (created_at, id) after the cursor's row.
func (s *Store) ListSchedules(ctx context.Context, namespaceID string, after *domain.WorkflowSchedule, limit int) ([]domain.WorkflowSchedule, error) {
	query := `SELECT ` + scheduleColumns + ` FROM workflow_schedule WHERE namespace_id = ?`
	args := []any{namespaceID}
	if after != nil {
		query += ` AND (created_at, id) < (?, ?)`
		args = append(args, s.d.timeArg(after.CreatedAt), after.ID)
	}
	query += ` ORDER BY created_at DESC, id DESC LIMIT ?`
	args = append(args, limit)
	rows, err := s.query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list schedules: %w", err)
	}
	return collectRows(rows, scanSchedule)
}

func (s *Store) SetSchedulePaused(ctx context.Context, namespaceID, id string, paused bool) (domain.WorkflowSchedule, error) {
	sch, err := scanSchedule(s.queryRow(ctx,
		`UPDATE workflow_schedule SET paused = ?, updated_at = ? WHERE namespace_id = ? AND id = ? RETURNING `+scheduleColumns,
		paused, s.d.timeArg(s.clock.Now()), namespaceID, id))
	if errors.Is(err, sql.ErrNoRows) {
		return domain.WorkflowSchedule{}, domain.ErrScheduleNotFound
	}
	if err != nil {
		return domain.WorkflowSchedule{}, fmt.Errorf("pause schedule: %w", err)
	}
	return sch, nil
}

func (s *Store) DeleteSchedule(ctx context.Context, namespaceID, id string) error {
	res, err := s.exec(ctx, `DELETE FROM workflow_schedule WHERE namespace_id = ? AND id = ?`, namespaceID, id)
	if err != nil {
		return fmt.Errorf("delete schedule: %w", err)
	}
	if n, err := res.RowsAffected(); err != nil || n == 0 {
		return domain.ErrScheduleNotFound
	}
	return nil
}

// DueSchedules lists schedules whose next fire is at or before now, oldest first.
func (s *Store) DueSchedules(ctx context.Context, now time.Time, limit int) ([]domain.WorkflowSchedule, error) {
	rows, err := s.query(ctx,
		`SELECT `+scheduleColumns+` FROM workflow_schedule WHERE next_fire_at <= ? ORDER BY next_fire_at LIMIT ?`,
		s.d.timeArg(now), limit)
	if err != nil {
		return nil, fmt.Errorf("due schedules: %w", err)
	}
	return collectRows(rows, scanSchedule)
}

// AdvanceSchedule moves the schedule from the fire time it was read at to next, and
// records fired when it fires. It is compare-and-set on the old fire time, so of two
// sweepers only one claims a tick.
func (s *Store) AdvanceSchedule(ctx context.Context, sch domain.WorkflowSchedule, next time.Time, fired *time.Time) (bool, error) {
	res, err := s.exec(ctx,
		`UPDATE workflow_schedule SET next_fire_at = ?, last_fired_at = COALESCE(?, last_fired_at)
		 WHERE namespace_id = ? AND id = ? AND next_fire_at = ?`,
		s.d.timeArg(next), s.d.timePtrArg(fired), sch.NamespaceID, sch.ID, s.d.timeArg(sch.NextFireAt))
	if err != nil {
		return false, fmt.Errorf("advance schedule: %w", err)
	}
	n, err := res.RowsAffected()
	return n == 1, err
}
