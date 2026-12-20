package sqlstore

import (
	"context"
	"fmt"
)

func (s *Store) ActiveSingletonRuns(ctx context.Context, namespaceID, workflow, key string) ([]string, error) {
	rows, err := s.query(ctx,
		`SELECT id FROM workflow_run
		 WHERE namespace_id = ? AND workflow_name = ? AND singleton_key = ? AND `+sqlRunNotTerminal+`
		 ORDER BY started_at ASC`,
		namespaceID, workflow, key,
	)
	if err != nil {
		return nil, fmt.Errorf("active singleton runs: %w", err)
	}
	ids, err := collectRows(rows, func(sc rowScanner) (string, error) {
		var id string
		return id, sc.Scan(&id)
	})
	if err != nil {
		return nil, fmt.Errorf("active singleton runs: %w", err)
	}
	return ids, nil
}
