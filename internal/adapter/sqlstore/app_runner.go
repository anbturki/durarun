package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"

	"github.com/anbturki/durarun/domain"
)

// ChangeAppRunner writes one change of an app one runner serves alone and the runner's
// workflow set in one transaction. A per-app lock orders concurrent changes, and the set
// is read from the workflow rows inside it, so no change can overwrite another's.
func (s *Store) ChangeAppRunner(ctx context.Context, change domain.AppRunnerChange) error {
	app := change.App
	return s.withTx(ctx, func(tx *sql.Tx) error {
		if err := pgClaimScopeLock(ctx, tx, change.NamespaceID+"/"+app); err != nil {
			return fmt.Errorf("lock app runner: %w", err)
		}
		if change.Workflow != nil {
			if err := s.registerWorkflowIn(ctx, tx, *change.Workflow); err != nil {
				return err
			}
		}
		if change.DeleteWorkflow != "" {
			if err := s.deleteWorkflowIn(ctx, tx, change.NamespaceID, app, change.DeleteWorkflow); err != nil {
				return err
			}
		}
		names, err := s.workflowNamesIn(ctx, tx, change.NamespaceID, app)
		if err != nil {
			return err
		}
		runner := change.Runner
		if len(names) == 0 {
			return s.deleteRunnerIn(ctx, tx, runner.URL)
		}
		if runner.BuildID == "" {
			runner.BuildID, err = s.runnerBuildIDIn(ctx, tx, change.NamespaceID, app, runner.RunnerID)
			if err != nil {
				return err
			}
		}
		runner.Workflows = names
		return s.registerRunnerIn(ctx, tx, runner)
	})
}

func (s *Store) workflowNamesIn(ctx context.Context, tx *sql.Tx, namespaceID, app string) ([]string, error) {
	rows, err := tx.QueryContext(ctx, s.d.rebind(`SELECT name FROM workflow_definition WHERE namespace_id = ? AND app = ?`), namespaceID, app)
	if err != nil {
		return nil, fmt.Errorf("list app workflows: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var names []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		names = append(names, name)
	}
	slices.Sort(names)
	return names, rows.Err()
}

func (s *Store) runnerBuildIDIn(ctx context.Context, tx *sql.Tx, namespaceID, app, runnerID string) (string, error) {
	var buildID sql.NullString
	err := tx.QueryRowContext(ctx, s.d.rebind(
		`SELECT build_id FROM runner_endpoint WHERE namespace_id = ? AND app = ? AND runner_id = ?`), namespaceID, app, runnerID).Scan(&buildID)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return "", fmt.Errorf("read app runner build: %w", err)
	}
	return buildID.String, nil
}
