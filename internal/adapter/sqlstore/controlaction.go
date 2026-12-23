package sqlstore

import (
	"context"
	"fmt"

	"github.com/anbturki/durarun/domain"
)

const (
	defaultControlActionLimit = 100
	maxControlActionLimit     = 1000
)

func (s *Store) RecordControlAction(ctx context.Context, a domain.ControlAction) error {
	if err := requireNamespace(a.NamespaceID); err != nil {
		return err
	}
	_, err := s.exec(ctx,
		`INSERT INTO control_action (id, namespace_id, action, run_id, new_run_id, actor, detail, created_at)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		a.ID, a.NamespaceID, string(a.Action), a.RunID, a.NewRunID, a.Actor,
		s.d.jsonArg(a.Detail), s.d.timeArg(a.CreatedAt),
	)
	if err != nil {
		return fmt.Errorf("record control action: %w", err)
	}
	return nil
}

func (s *Store) ListControlActions(ctx context.Context, opts domain.ListControlActionsOptions) ([]domain.ControlAction, error) {
	query := `SELECT ` + controlActionColumns + ` FROM control_action`
	conds := []string{"namespace_id = ?"}
	args := []any{opts.NamespaceID}
	if opts.Action != "" {
		conds = append(conds, "action = ?")
		args = append(args, string(opts.Action))
	}
	if opts.RunID != "" {
		conds = append(conds, "(run_id = ? OR new_run_id = ?)")
		args = append(args, opts.RunID, opts.RunID)
	}
	query += whereClause(conds) + " ORDER BY created_at DESC, id DESC LIMIT ?"
	args = append(args, clampLimit(opts.Limit, defaultControlActionLimit, maxControlActionLimit))

	rows, err := s.query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list control actions: %w", err)
	}
	out, err := collectRows(rows, scanControlAction)
	if err != nil {
		return nil, fmt.Errorf("list control actions: %w", err)
	}
	return out, nil
}
