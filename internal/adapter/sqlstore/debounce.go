package sqlstore

import (
	"context"
	"fmt"
	"time"

	"github.com/anbturki/durarun/domain"
)

func (s *Store) UpsertDebounce(ctx context.Context, p domain.DebouncePending) error {
	if err := requireNamespace(p.NamespaceID); err != nil {
		return err
	}
	_, err := s.exec(ctx,
		`INSERT INTO debounce_pending (workflow_name, scope_key, namespace_id, app, runner, input, fire_at)
		 VALUES (?, ?, ?, ?, ?, ?, ?)
		 ON CONFLICT (namespace_id, workflow_name, scope_key)
		 DO UPDATE SET app = excluded.app, runner = excluded.runner,
		               input = excluded.input, fire_at = excluded.fire_at`,
		p.Workflow, p.Key, p.NamespaceID, p.App, p.Runner, s.d.jsonArg(p.Input), s.d.timeArg(p.FireAt),
	)
	if err != nil {
		return fmt.Errorf("upsert debounce: %w", err)
	}
	return nil
}

func (s *Store) DueDebounces(ctx context.Context, asOf time.Time) ([]domain.DebouncePending, error) {
	rows, err := s.query(ctx,
		`SELECT workflow_name, scope_key, namespace_id, app, runner, input, fire_at
		 FROM debounce_pending WHERE fire_at <= ? ORDER BY fire_at ASC`,
		s.d.timeArg(asOf),
	)
	if err != nil {
		return nil, fmt.Errorf("due debounces: %w", err)
	}
	out, err := collectRows(rows, scanDebounce)
	if err != nil {
		return nil, fmt.Errorf("due debounces: %w", err)
	}
	return out, nil
}

func (s *Store) DebounceBacklogs(ctx context.Context, namespaceID string) ([]domain.DebounceBacklog, error) {
	rows, err := s.query(ctx,
		`SELECT workflow_name, app, COUNT(*), MIN(fire_at)
		 FROM debounce_pending WHERE namespace_id = ?
		 GROUP BY workflow_name, app ORDER BY workflow_name`,
		namespaceID,
	)
	if err != nil {
		return nil, fmt.Errorf("debounce backlogs: %w", err)
	}
	out, err := collectRows(rows, func(sc rowScanner) (domain.DebounceBacklog, error) {
		var (
			b      domain.DebounceBacklog
			fireAt dbTime
		)
		if err := sc.Scan(&b.Workflow, &b.App, &b.Pending, &fireAt); err != nil {
			return domain.DebounceBacklog{}, err
		}
		b.NextFireAt = fireAt.Time
		return b, nil
	})
	if err != nil {
		return nil, fmt.Errorf("debounce backlogs: %w", err)
	}
	return out, nil
}

func (s *Store) ClaimDebounce(ctx context.Context, namespaceID, workflow, key string, asOf time.Time) (bool, error) {
	res, err := s.exec(ctx,
		`DELETE FROM debounce_pending
		 WHERE namespace_id = ? AND workflow_name = ? AND scope_key = ? AND fire_at <= ?`,
		namespaceID, workflow, key, s.d.timeArg(asOf),
	)
	if err != nil {
		return false, fmt.Errorf("claim debounce: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("claim debounce rows: %w", err)
	}
	return n == 1, nil
}

func scanDebounce(sc rowScanner) (domain.DebouncePending, error) {
	var (
		p      domain.DebouncePending
		input  dbJSON
		fireAt dbTime
	)
	if err := sc.Scan(&p.Workflow, &p.Key, &p.NamespaceID, &p.App, &p.Runner, &input, &fireAt); err != nil {
		return domain.DebouncePending{}, err
	}
	p.Input = input.Raw
	p.FireAt = fireAt.Time
	return p, nil
}
