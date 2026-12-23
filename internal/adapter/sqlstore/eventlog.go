package sqlstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/anbturki/durarun/domain"
)

const (
	defaultEventLimit = 100
	maxEventLimit     = 1000
)

func (s *Store) PersistEvent(ctx context.Context, e domain.EventRecord) error {
	if err := requireNamespace(e.NamespaceID); err != nil {
		return err
	}
	outcomes := e.Triggered
	if outcomes == nil {
		outcomes = []domain.TriggerOutcome{}
	}
	triggered, err := json.Marshal(outcomes)
	if err != nil {
		return fmt.Errorf("persist event: %w", err)
	}
	return s.withTx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, s.d.rebind(
			`INSERT INTO workflow_event (id, name, namespace_id, app, runner, source, data, received_at, woke, triggered)
			 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`),
			e.ID, e.Name, e.NamespaceID, e.App, e.Runner, string(e.Source), s.d.jsonArg(e.Data),
			s.d.timeArg(e.ReceivedAt), e.Woke, s.d.jsonArg(triggered),
		); err != nil {
			return fmt.Errorf("persist event: %w", err)
		}
		return s.countUsageTx(ctx, tx, e.NamespaceID, domain.UsageMeterEvents, e.ReceivedAt)
	})
}

func (s *Store) ListEvents(ctx context.Context, opts domain.ListEventsOptions) ([]domain.EventRecord, error) {
	query := `SELECT ` + eventColumns + ` FROM workflow_event`
	conds := []string{"namespace_id = ?"}
	args := []any{opts.NamespaceID}
	if opts.App != "" {
		conds = append(conds, "app = ?")
		args = append(args, opts.App)
	}
	if opts.Name != "" {
		conds = append(conds, "name = ?")
		args = append(args, opts.Name)
	}
	if opts.Source != "" {
		conds = append(conds, "source = ?")
		args = append(args, string(opts.Source))
	}
	if !opts.Since.IsZero() {
		conds = append(conds, "received_at >= ?")
		args = append(args, s.d.timeArg(opts.Since))
	}
	if !opts.Until.IsZero() {
		conds = append(conds, "received_at < ?")
		args = append(args, s.d.timeArg(opts.Until))
	}
	if opts.After != nil {
		conds = append(conds, "(received_at, id) < (?, ?)")
		args = append(args, s.d.timeArg(opts.After.ReceivedAt), opts.After.ID)
	}
	query += whereClause(conds) + " ORDER BY received_at DESC, id DESC LIMIT ?"
	args = append(args, clampLimit(opts.Limit, defaultEventLimit, maxEventLimit))

	rows, err := s.query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list events: %w", err)
	}
	out, err := collectRows(rows, scanEvent)
	if err != nil {
		return nil, fmt.Errorf("list events: %w", err)
	}
	return out, nil
}

func (s *Store) GetEvent(ctx context.Context, id string) (domain.EventRecord, error) {
	row := s.queryRow(ctx, `SELECT `+eventColumns+` FROM workflow_event WHERE id = ?`, id)
	e, err := scanEvent(row)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.EventRecord{}, domain.ErrEventNotFound
	}
	if err != nil {
		return domain.EventRecord{}, fmt.Errorf("get event: %w", err)
	}
	return e, nil
}
