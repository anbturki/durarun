package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/anbturki/durarun/domain"
)

// requireNamespace refuses a write that names no namespace. An empty namespace never falls
// back to the default: a row written there would be invisible to its caller and visible to
// whoever holds the default namespace.
func requireNamespace(namespaceID string) error {
	if namespaceID == "" {
		return domain.ErrNamespaceRequired
	}
	return nil
}

func (s *Store) UpsertApp(ctx context.Context, app domain.App) error {
	if err := requireNamespace(app.NamespaceID); err != nil {
		return err
	}
	now := s.d.timeArg(s.clock.Now())
	_, err := s.exec(ctx,
		`INSERT INTO app (namespace_id, name, created_at, updated_at) VALUES (?, ?, ?, ?)
		 ON CONFLICT (namespace_id, name) DO UPDATE SET updated_at = excluded.updated_at`,
		app.NamespaceID, app.Name, now, now,
	)
	if err != nil {
		return fmt.Errorf("upsert app: %w", err)
	}
	return nil
}

func (s *Store) ListApps(ctx context.Context, namespaceID string) ([]domain.App, error) {
	rows, err := s.query(ctx,
		`SELECT `+appColumns+` FROM app WHERE namespace_id = ? ORDER BY name`, namespaceID)
	if err != nil {
		return nil, fmt.Errorf("list apps: %w", err)
	}
	out, err := collectRows(rows, scanApp)
	if err != nil {
		return nil, fmt.Errorf("list apps: %w", err)
	}
	return out, nil
}

func (s *Store) NamespaceSuspended(ctx context.Context, namespaceID string) (bool, error) {
	var suspendedAt dbTime
	err := s.queryRow(ctx,
		`SELECT suspended_at FROM namespace WHERE id = ?`, namespaceID).Scan(&suspendedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("namespace suspended: %w", err)
	}
	return suspendedAt.Valid, nil
}

// NamespaceConcurrency reads the namespace's live concurrency ceiling and its current
// draw (runs holding a live lease now). Limit reads 0 (unlimited) for a missing row, so
// a misconfigured deploy never wedges observability. The in-use count matches the claim
// gate's activeLeaseCountInNamespace: a held lease is an occupied slot.
func (s *Store) NamespaceConcurrency(ctx context.Context, namespaceID string) (domain.NamespaceConcurrency, error) {
	var c domain.NamespaceConcurrency
	err := s.queryRow(ctx,
		`SELECT
		   COALESCE((SELECT concurrency_limit FROM namespace WHERE id = ?), 0),
		   (SELECT COUNT(*) FROM workflow_run
		     WHERE namespace_id = ?
		       AND leased_by IS NOT NULL AND lease_expires_at > ?
		       AND status NOT IN `+sqlTerminalStatuses+`)`,
		namespaceID, namespaceID, s.d.timeArg(s.clock.Now()),
	).Scan(&c.Limit, &c.InUse)
	if err != nil {
		return domain.NamespaceConcurrency{}, fmt.Errorf("namespace concurrency: %w", err)
	}
	return c, nil
}

func (s *Store) ListNamespaces(ctx context.Context) ([]domain.Namespace, error) {
	rows, err := s.query(ctx, `SELECT `+namespaceColumns+` FROM namespace ORDER BY id`)
	if err != nil {
		return nil, fmt.Errorf("list namespaces: %w", err)
	}
	out, err := collectRows(rows, scanNamespace)
	if err != nil {
		return nil, fmt.Errorf("list namespaces: %w", err)
	}
	return out, nil
}

// SetNamespaceSuspended is compare-and-set: a non-nil at suspends only an active
// namespace, nil resumes only a suspended one. changed is false when the namespace was
// already in the requested state, and the returned row is its state either way.
func (s *Store) SetNamespaceSuspended(ctx context.Context, namespaceID string, at *time.Time) (domain.Namespace, bool, error) {
	guard := `suspended_at IS NOT NULL`
	if at != nil {
		guard = `suspended_at IS NULL`
	}
	ns, err := scanNamespace(s.queryRow(ctx,
		`UPDATE namespace SET suspended_at = ?, suspend_reason = NULL, updated_at = ? WHERE id = ? AND `+guard+` RETURNING `+namespaceColumns,
		s.d.timePtrArg(at), s.d.timeArg(s.clock.Now()), namespaceID))
	if err == nil {
		return ns, true, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return domain.Namespace{}, false, fmt.Errorf("set namespace suspended: %w", err)
	}
	ns, err = scanNamespace(s.queryRow(ctx, `SELECT `+namespaceColumns+` FROM namespace WHERE id = ?`, namespaceID))
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Namespace{}, false, domain.ErrNamespaceNotFound
	}
	if err != nil {
		return domain.Namespace{}, false, fmt.Errorf("set namespace suspended: %w", err)
	}
	return ns, false, nil
}

// SetNamespaceConcurrencyLimit sets the namespace's live concurrency ceiling
// (0 = unlimited). An embedder writes this from its own limits; the
// engine's own management surface uses the same seam.
func (s *Store) SetNamespaceConcurrencyLimit(ctx context.Context, namespaceID string, limit int) error {
	if limit < 0 {
		return domain.ErrInvalidConcurrencyLimit
	}
	res, err := s.exec(ctx,
		`UPDATE namespace SET concurrency_limit = ?, updated_at = ? WHERE id = ?`,
		limit, s.d.timeArg(s.clock.Now()), namespaceID)
	if err != nil {
		return fmt.Errorf("set namespace concurrency limit: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("set namespace concurrency limit: %w", err)
	}
	if n == 0 {
		return domain.ErrNamespaceNotFound
	}
	return nil
}
