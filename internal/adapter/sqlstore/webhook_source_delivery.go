package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/anbturki/durarun/domain"
)

const (
	defaultSourceDeliveryLimit = 30
	maxSourceDeliveryLimit     = 200
)

// bodyOrEmpty keeps a NOT NULL request_body column valid when no body is stored (a
// rejected delivery persists no payload), returning a non-nil empty slice rather than the
// nil that would scan as SQL NULL.
func bodyOrEmpty(b []byte) []byte {
	if b == nil {
		return []byte{}
	}
	return b
}

// RecordWebhookSourceDelivery writes a received inbound POST and its first dispatch attempt
// in one transaction, so a delivery never appears in the log without its attempt 1.
func (s *Store) RecordWebhookSourceDelivery(ctx context.Context, d domain.WebhookSourceDelivery, first domain.WebhookSourceDeliveryAttempt) error {
	if err := requireNamespace(d.NamespaceID); err != nil {
		return err
	}
	return s.withTx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, s.d.rebind(
			`INSERT INTO webhook_source_delivery (`+webhookSourceDeliveryColumns+`)
			 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			 ON CONFLICT (id) DO NOTHING`),
			d.ID, d.NamespaceID, d.SourceID, d.App, d.EventName, string(d.Status),
			string(d.FailureReason), d.RunID, d.EventID, bodyOrEmpty(d.RequestBody), s.d.jsonArg(headersJSON(d.RequestHeaders)),
			d.BodySize, d.Attempts, s.d.timeArg(d.CreatedAt), s.d.timeArg(d.UpdatedAt),
		); err != nil {
			return fmt.Errorf("record webhook source delivery: %w", err)
		}
		return s.insertSourceDeliveryAttempt(ctx, tx, first)
	})
}

// AppendWebhookSourceDeliveryAttempt appends a replay attempt and advances only the
// delivery's attempt count and updated_at, in one transaction. The headline status,
// failure_reason, run_id and event_id stay frozen at the first admission: a replay is a new
// dispatch whose outcome lives in its own attempt row, so investigating a delivery (a
// replay is a diagnostic action) never rewrites the outcome you later filter on.
func (s *Store) AppendWebhookSourceDeliveryAttempt(ctx context.Context, a domain.WebhookSourceDeliveryAttempt) error {
	if err := requireNamespace(a.NamespaceID); err != nil {
		return err
	}
	return s.withTx(ctx, func(tx *sql.Tx) error {
		if err := s.insertSourceDeliveryAttempt(ctx, tx, a); err != nil {
			return err
		}
		res, err := tx.ExecContext(ctx, s.d.rebind(
			`UPDATE webhook_source_delivery
			 SET attempts = ?, updated_at = ?
			 WHERE id = ? AND namespace_id = ?`),
			a.Attempt, s.d.timeArg(a.CreatedAt),
			a.DeliveryID, a.NamespaceID)
		if err != nil {
			return fmt.Errorf("append webhook source delivery attempt update: %w", err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			return fmt.Errorf("append webhook source delivery attempt rows: %w", err)
		}
		if n == 0 {
			return domain.ErrWebhookSourceDeliveryNotFound
		}
		return nil
	})
}

func (s *Store) insertSourceDeliveryAttempt(ctx context.Context, tx *sql.Tx, a domain.WebhookSourceDeliveryAttempt) error {
	if _, err := tx.ExecContext(ctx, s.d.rebind(
		`INSERT INTO webhook_source_delivery_attempt (`+webhookSourceDeliveryAttemptColumns+`)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`),
		a.ID, a.DeliveryID, a.NamespaceID, a.Attempt, string(a.Trigger), a.Actor,
		string(a.Status), string(a.FailureReason), a.RunID, a.EventID, s.d.timeArg(a.CreatedAt),
	); err != nil {
		return fmt.Errorf("insert webhook source delivery attempt: %w", err)
	}
	return nil
}

func (s *Store) ListWebhookSourceDeliveries(ctx context.Context, opts domain.ListWebhookSourceDeliveriesOptions) ([]domain.WebhookSourceDelivery, error) {
	conds := []string{"namespace_id = ?"}
	args := []any{opts.NamespaceID}
	if opts.SourceID != "" {
		conds = append(conds, "source_id = ?")
		args = append(args, opts.SourceID)
	}
	if opts.Status != "" {
		conds = append(conds, "status = ?")
		args = append(args, string(opts.Status))
	}
	// Keyset seek past the prior page's last row in the (created_at, id) DESC order.
	if opts.CursorID != "" && !opts.CursorCreatedAt.IsZero() {
		conds = append(conds, "(created_at < ? OR (created_at = ? AND id < ?))")
		ca := s.d.timeArg(opts.CursorCreatedAt)
		args = append(args, ca, ca, opts.CursorID)
	}
	query := `SELECT ` + webhookSourceDeliveryListColumns + ` FROM webhook_source_delivery` +
		whereClause(conds) + ` ORDER BY created_at DESC, id DESC LIMIT ?`
	args = append(args, clampLimit(opts.Limit, defaultSourceDeliveryLimit, maxSourceDeliveryLimit))

	rows, err := s.query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list webhook source deliveries: %w", err)
	}
	out, err := collectRows(rows, scanWebhookSourceDeliveryListRow)
	if err != nil {
		return nil, fmt.Errorf("list webhook source deliveries: %w", err)
	}
	return out, nil
}

func (s *Store) GetWebhookSourceDelivery(ctx context.Context, id string) (domain.WebhookSourceDelivery, []domain.WebhookSourceDeliveryAttempt, error) {
	row := s.queryRow(ctx, `SELECT `+webhookSourceDeliveryColumns+` FROM webhook_source_delivery WHERE id = ?`, id)
	d, err := scanWebhookSourceDelivery(row)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.WebhookSourceDelivery{}, nil, domain.ErrWebhookSourceDeliveryNotFound
	}
	if err != nil {
		return domain.WebhookSourceDelivery{}, nil, fmt.Errorf("get webhook source delivery: %w", err)
	}
	rows, err := s.query(ctx,
		`SELECT `+webhookSourceDeliveryAttemptColumns+` FROM webhook_source_delivery_attempt
		 WHERE delivery_id = ? ORDER BY attempt ASC`, id)
	if err != nil {
		return domain.WebhookSourceDelivery{}, nil, fmt.Errorf("get webhook source delivery attempts: %w", err)
	}
	attempts, err := collectRows(rows, scanWebhookSourceDeliveryAttempt)
	if err != nil {
		return domain.WebhookSourceDelivery{}, nil, fmt.Errorf("get webhook source delivery attempts: %w", err)
	}
	return d, attempts, nil
}

// DeleteSourceDeliveriesCreatedBefore deletes inbound deliveries received before cutoff;
// their attempt rows go with them via ON DELETE CASCADE. It bounds how long stored inbound
// payloads live at rest, and is driven by the retention sweep.
func (s *Store) DeleteSourceDeliveriesCreatedBefore(ctx context.Context, cutoff time.Time) (int64, error) {
	res, err := s.exec(ctx,
		`DELETE FROM webhook_source_delivery WHERE created_at < ?`, s.d.timeArg(cutoff))
	if err != nil {
		return 0, fmt.Errorf("delete source deliveries: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("delete source deliveries rows: %w", err)
	}
	return n, nil
}
