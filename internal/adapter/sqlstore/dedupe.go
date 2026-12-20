package sqlstore

import (
	"context"
	"fmt"
	"time"
)

// ClaimDedupe returns true to the first caller of (scope, key) in the window. A
// live row leaves the conflict update's WHERE false (0 rows affected); a fresh or
// expired-and-reclaimed claim affects 1 - that count is how a duplicate is told
// apart, atomically, with no read-then-write race.
func (s *Store) ClaimDedupe(ctx context.Context, scope, key string, expiresAt, now time.Time) (bool, error) {
	res, err := s.exec(ctx,
		`INSERT INTO dedupe_entry (scope, dedupe_id, expires_at)
		 VALUES (?, ?, ?)
		 ON CONFLICT (scope, dedupe_id)
		 DO UPDATE SET expires_at = excluded.expires_at
		 WHERE dedupe_entry.expires_at <= ?`,
		scope, key, s.d.timeArg(expiresAt), s.d.timeArg(now),
	)
	if err != nil {
		return false, fmt.Errorf("claim dedupe: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("claim dedupe rows: %w", err)
	}
	return n == 1, nil
}

// ReleaseDedupe gives a claim back. A claim is taken before the work it protects, so a
// caller that then fails has reserved an id for work nobody did: the next attempt at the
// identical request would be told it was already handled, and a transport that retries on
// its own would treat that answer as success and move past the record. Releasing is what
// keeps a claim meaning "this was handled" rather than "someone once started to".
func (s *Store) ReleaseDedupe(ctx context.Context, scope, key string) error {
	if _, err := s.exec(ctx,
		`DELETE FROM dedupe_entry WHERE scope = ? AND dedupe_id = ?`, scope, key,
	); err != nil {
		return fmt.Errorf("release dedupe: %w", err)
	}
	return nil
}

func (s *Store) DeleteExpiredDedupe(ctx context.Context, asOf time.Time) (int64, error) {
	res, err := s.exec(ctx,
		`DELETE FROM dedupe_entry WHERE expires_at <= ?`, s.d.timeArg(asOf),
	)
	if err != nil {
		return 0, fmt.Errorf("delete expired dedupe: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("delete expired dedupe rows: %w", err)
	}
	return n, nil
}
