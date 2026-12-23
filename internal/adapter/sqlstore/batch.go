package sqlstore

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/anbturki/durarun/domain"
)

func (s *Store) AppendBatch(ctx context.Context, item domain.BatchItem) error {
	if err := requireNamespace(item.NamespaceID); err != nil {
		return err
	}
	_, err := s.exec(ctx,
		`INSERT INTO batch_pending (id, workflow_name, scope_key, namespace_id, app, runner, input, created_at)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		item.ID, item.Workflow, item.Key, item.NamespaceID, item.App, item.Runner,
		s.d.jsonArg(item.Input), s.d.timeArg(s.clock.Now()),
	)
	if err != nil {
		return fmt.Errorf("append batch: %w", err)
	}
	return nil
}

func (s *Store) BatchGroups(ctx context.Context) ([]domain.BatchGroup, error) {
	rows, err := s.query(ctx,
		`SELECT workflow_name, scope_key, namespace_id, app, runner, COUNT(*), MIN(created_at)
		 FROM batch_pending GROUP BY workflow_name, scope_key, namespace_id, app, runner`,
	)
	if err != nil {
		return nil, fmt.Errorf("batch groups: %w", err)
	}
	out, err := collectRows(rows, func(sc rowScanner) (domain.BatchGroup, error) {
		var (
			g        domain.BatchGroup
			oldestAt dbTime
		)
		if err := sc.Scan(&g.Workflow, &g.Key, &g.NamespaceID, &g.App, &g.Runner, &g.Count, &oldestAt); err != nil {
			return domain.BatchGroup{}, err
		}
		g.OldestAt = oldestAt.Time
		return g, nil
	})
	if err != nil {
		return nil, fmt.Errorf("batch groups: %w", err)
	}
	return out, nil
}

func (s *Store) BatchBacklogs(ctx context.Context, namespaceID string) ([]domain.BatchBacklog, error) {
	rows, err := s.query(ctx,
		`SELECT workflow_name, app, COUNT(*), MIN(created_at)
		 FROM batch_pending WHERE namespace_id = ?
		 GROUP BY workflow_name, app ORDER BY workflow_name`,
		namespaceID,
	)
	if err != nil {
		return nil, fmt.Errorf("batch backlogs: %w", err)
	}
	out, err := collectRows(rows, func(sc rowScanner) (domain.BatchBacklog, error) {
		var (
			b        domain.BatchBacklog
			oldestAt dbTime
		)
		if err := sc.Scan(&b.Workflow, &b.App, &b.Buffered, &oldestAt); err != nil {
			return domain.BatchBacklog{}, err
		}
		b.OldestAt = oldestAt.Time
		return b, nil
	})
	if err != nil {
		return nil, fmt.Errorf("batch backlogs: %w", err)
	}
	return out, nil
}

func (s *Store) ClaimBatch(ctx context.Context, namespaceID, workflow, key string) ([]json.RawMessage, error) {
	rows, err := s.query(ctx,
		`DELETE FROM batch_pending WHERE namespace_id = ? AND workflow_name = ? AND scope_key = ? RETURNING input`,
		namespaceID, workflow, key,
	)
	if err != nil {
		return nil, fmt.Errorf("claim batch: %w", err)
	}
	out, err := collectRows(rows, func(sc rowScanner) (json.RawMessage, error) {
		var input dbJSON
		if err := sc.Scan(&input); err != nil {
			return nil, err
		}
		return input.Raw, nil
	})
	if err != nil {
		return nil, fmt.Errorf("claim batch: %w", err)
	}
	return out, nil
}
