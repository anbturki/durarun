package sqlstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/anbturki/durarun/domain"
)

const waitTokenColumns = `id, namespace_id, run_id, status, secret_hash, expires_at, completed_at, data, created_at`

func scanWaitToken(sc rowScanner) (domain.WaitToken, error) {
	var (
		t         domain.WaitToken
		runID     sql.NullString
		status    string
		hash      []byte
		expires   dbTime
		completed dbTime
		data      []byte
		created   dbTime
	)
	if err := sc.Scan(&t.ID, &t.NamespaceID, &runID, &status, &hash, &expires, &completed, &data, &created); err != nil {
		return domain.WaitToken{}, err
	}
	if runID.Valid {
		t.RunID = &runID.String
	}
	t.Status = domain.TokenStatus(status)
	copy(t.SecretHash[:], hash)
	t.ExpiresAt = expires.Time
	t.CompletedAt = completed.ptr()
	t.Data = data
	t.CreatedAt = created.Time
	return t, nil
}

func (s *Store) CreateWaitToken(ctx context.Context, t domain.WaitToken) (domain.WaitToken, error) {
	if err := requireNamespace(t.NamespaceID); err != nil {
		return domain.WaitToken{}, err
	}
	created, err := scanWaitToken(s.queryRow(ctx,
		`INSERT INTO wait_token (id, namespace_id, run_id, status, secret_hash, expires_at, data, created_at)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?) RETURNING `+waitTokenColumns,
		t.ID, t.NamespaceID, t.RunID, string(domain.TokenWaiting), t.SecretHash[:], s.d.timeArg(t.ExpiresAt),
		s.d.jsonArg(t.Data), s.d.timeArg(s.clock.Now())))
	if err != nil {
		return domain.WaitToken{}, fmt.Errorf("create token: %w", err)
	}
	return created, nil
}

// expireWaitTokens marks every waiting token past its deadline timed out, so a read never
// answers a waiting token that can no longer complete.
func (s *Store) expireWaitTokens(ctx context.Context, where string, args ...any) error {
	_, err := s.exec(ctx,
		`UPDATE wait_token SET status = ? WHERE status = ? AND expires_at <= ? AND `+where,
		append([]any{string(domain.TokenTimedOut), string(domain.TokenWaiting), s.d.timeArg(s.clock.Now())}, args...)...)
	if err != nil {
		return fmt.Errorf("expire tokens: %w", err)
	}
	return nil
}

func (s *Store) GetWaitToken(ctx context.Context, namespaceID, id string) (domain.WaitToken, error) {
	if err := s.expireWaitTokens(ctx, `id = ?`, id); err != nil {
		return domain.WaitToken{}, err
	}
	t, err := scanWaitToken(s.queryRow(ctx, `SELECT `+waitTokenColumns+` FROM wait_token WHERE namespace_id = ? AND id = ?`, namespaceID, id))
	if errors.Is(err, sql.ErrNoRows) {
		return domain.WaitToken{}, domain.ErrTokenNotFound
	}
	if err != nil {
		return domain.WaitToken{}, fmt.Errorf("get token: %w", err)
	}
	return t, nil
}

// WaitTokenBySecret finds a token by its secret's hash, in any namespace.
func (s *Store) WaitTokenBySecret(ctx context.Context, secretHash [32]byte) (domain.WaitToken, error) {
	t, err := scanWaitToken(s.queryRow(ctx, `SELECT `+waitTokenColumns+` FROM wait_token WHERE secret_hash = ?`, secretHash[:]))
	if errors.Is(err, sql.ErrNoRows) {
		return domain.WaitToken{}, domain.ErrTokenNotFound
	}
	if err != nil {
		return domain.WaitToken{}, fmt.Errorf("token by secret: %w", err)
	}
	return t, nil
}

// ListWaitTokens is newest first, keyset on (created_at, id); status "" lists every one.
func (s *Store) ListWaitTokens(ctx context.Context, namespaceID string, status domain.TokenStatus, after *domain.WaitToken, limit int) ([]domain.WaitToken, error) {
	if err := s.expireWaitTokens(ctx, `namespace_id = ?`, namespaceID); err != nil {
		return nil, err
	}
	query := `SELECT ` + waitTokenColumns + ` FROM wait_token WHERE namespace_id = ?`
	args := []any{namespaceID}
	if status != "" {
		query += ` AND status = ?`
		args = append(args, string(status))
	}
	if after != nil {
		query += ` AND (created_at, id) < (?, ?)`
		args = append(args, s.d.timeArg(after.CreatedAt), after.ID)
	}
	query += ` ORDER BY created_at DESC, id DESC LIMIT ?`
	args = append(args, limit)
	rows, err := s.query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list tokens: %w", err)
	}
	return collectRows(rows, scanWaitToken)
}

// CompleteWaitToken completes a waiting, unexpired token found by namespace and id, or
// by secret hash when namespaceID is empty. It is single use: a second completion, or one
// after the deadline, is ErrTokenNotWaiting.
func (s *Store) CompleteWaitToken(ctx context.Context, namespaceID, id string, secretHash *[32]byte, data json.RawMessage) (domain.WaitToken, error) {
	where, args := `namespace_id = ? AND id = ?`, []any{namespaceID, id}
	if secretHash != nil {
		where, args = `secret_hash = ?`, []any{secretHash[:]}
	}
	if err := s.expireWaitTokens(ctx, where, args...); err != nil {
		return domain.WaitToken{}, err
	}
	now := s.d.timeArg(s.clock.Now())
	t, err := scanWaitToken(s.queryRow(ctx,
		`UPDATE wait_token SET status = ?, completed_at = ?, data = ? WHERE status = ? AND expires_at > ? AND `+where+` RETURNING `+waitTokenColumns,
		append([]any{string(domain.TokenCompleted), now, s.d.jsonArg(data), string(domain.TokenWaiting), now}, args...)...))
	if err == nil {
		return t, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return domain.WaitToken{}, fmt.Errorf("complete token: %w", err)
	}
	var exists bool
	if err := s.queryRow(ctx, `SELECT EXISTS (SELECT 1 FROM wait_token WHERE `+where+`)`, args...).Scan(&exists); err != nil {
		return domain.WaitToken{}, fmt.Errorf("complete token: %w", err)
	}
	if exists {
		return domain.WaitToken{}, domain.ErrTokenNotWaiting
	}
	return domain.WaitToken{}, domain.ErrTokenNotFound
}

// LiveWaitToken is a token not expired, by its secret's hash. Settled is a token timed
// out or cancelled, or completed longer ago than the dedupe window: within it, a completion
// whose wake failed may be retried. Waiting is a token still waiting.
type LiveWaitToken struct {
	SecretHash []byte
	ExpiresAt  time.Time
	Settled    bool
	Waiting    bool
}

// LiveWaitTokens answers every token of the namespace not expired by now.
func (s *Store) LiveWaitTokens(ctx context.Context, namespaceID string, now time.Time) ([]LiveWaitToken, error) {
	settledBefore := s.d.timeArg(now.Add(-domain.DefaultDedupeWindow))
	rows, err := s.query(ctx, `SELECT secret_hash, expires_at,
		COALESCE(status IN (?, ?) OR (status = ? AND completed_at < ?), false), status = ?
		FROM wait_token WHERE namespace_id = ? AND expires_at >= ?`,
		string(domain.TokenTimedOut), string(domain.TokenCancelled), string(domain.TokenCompleted), settledBefore,
		string(domain.TokenWaiting), namespaceID, s.d.timeArg(now))
	if err != nil {
		return nil, fmt.Errorf("live wait tokens: %w", err)
	}
	return collectRows(rows, func(sc rowScanner) (LiveWaitToken, error) {
		var (
			r       LiveWaitToken
			expires dbTime
		)
		err := sc.Scan(&r.SecretHash, &expires, &r.Settled, &r.Waiting)
		r.ExpiresAt = expires.Time
		return r, err
	})
}
