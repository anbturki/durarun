package sqlstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/anbturki/durarun/domain"
)

const (
	defaultWebhookDeliveryLimit = 100
	maxWebhookDeliveryLimit     = 1000
)

// sourceUniqueErr maps a webhook_source UNIQUE violation to its domain conflict. Token
// is the only unambiguous column (the other unique column is name), so anything that is not
// a token collision is a name collision. Race-free: the DB index is the single arbiter.
func (s *Store) sourceUniqueErr(err error) error {
	if strings.Contains(s.d.uniqueConstraintHint(err), "token") {
		return domain.ErrWebhookTokenTaken
	}
	return domain.ErrWebhookSourceNameTaken
}

// endpointUniqueErr maps a webhook_endpoint UNIQUE violation. The (namespace_id, app, url)
// index is keyed by url; the only other unique column is name.
func (s *Store) endpointUniqueErr(err error) error {
	if strings.Contains(s.d.uniqueConstraintHint(err), "url") {
		return domain.ErrWebhookEndpointURLTaken
	}
	return domain.ErrWebhookEndpointNameTaken
}

func (s *Store) CreateWebhookSource(ctx context.Context, r domain.WebhookSource) error {
	if err := requireNamespace(r.NamespaceID); err != nil {
		return err
	}
	_, err := s.exec(ctx,
		`INSERT INTO webhook_source (`+webhookSourceColumns+`)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		r.ID, r.NamespaceID, nullString(r.Name), r.App, r.Token, r.EventName, r.TargetApp,
		string(r.Scheme), r.SecretEnc, r.Enabled, r.DedupeKey, r.DedupePeriod.Milliseconds(),
		s.d.timeArg(r.CreatedAt), s.d.timeArg(r.UpdatedAt),
	)
	if err != nil {
		// A token or name collision is a client conflict, not a server fault. The token is
		// the global inbound-routing key (no namespace in /webhooks/{token}); the name is
		// unique per namespace.
		if s.d.isUniqueViolation(err) {
			return s.sourceUniqueErr(err)
		}
		return fmt.Errorf("create webhook source: %w", err)
	}
	return nil
}

func (s *Store) GetWebhookSource(ctx context.Context, id string) (domain.WebhookSource, error) {
	row := s.queryRow(ctx, `SELECT `+webhookSourceColumns+` FROM webhook_source WHERE id = ? AND deleted_at IS NULL`, id)
	r, err := scanWebhookSource(row)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.WebhookSource{}, domain.ErrWebhookSourceNotFound
	}
	if err != nil {
		return domain.WebhookSource{}, fmt.Errorf("get webhook source: %w", err)
	}
	return r, nil
}

// UpdateWebhookSource rewrites the mutable config of one source, scoped to its
// namespace so a wrong-namespace id touches nothing. The token is immutable (it is the
// public capability URL); ErrWebhookSourceNotFound when no row matched.
func (s *Store) UpdateWebhookSource(ctx context.Context, r domain.WebhookSource) error {
	res, err := s.exec(ctx,
		`UPDATE webhook_source
		 SET name = ?, app = ?, event_name = ?, target_app = ?, signing_scheme = ?, secret_enc = ?,
		     enabled = ?, dedupe_key = ?, dedupe_period_ms = ?, updated_at = ?
		 WHERE id = ? AND namespace_id = ? AND deleted_at IS NULL`,
		nullString(r.Name), r.App, r.EventName, r.TargetApp, string(r.Scheme), r.SecretEnc,
		r.Enabled, r.DedupeKey, r.DedupePeriod.Milliseconds(), s.d.timeArg(r.UpdatedAt), r.ID, r.NamespaceID,
	)
	if err != nil {
		if s.d.isUniqueViolation(err) {
			return s.sourceUniqueErr(err)
		}
		return fmt.Errorf("update webhook source: %w", err)
	}
	return rowsAffectedOrNotFound(res, domain.ErrWebhookSourceNotFound)
}

func (s *Store) DeleteWebhookSource(ctx context.Context, namespaceID, id string) error {
	res, err := s.exec(ctx,
		`UPDATE webhook_source SET deleted_at = ?, secret_enc = '' WHERE id = ? AND namespace_id = ? AND deleted_at IS NULL`,
		s.d.timeArg(s.clock.Now()), id, namespaceID)
	if err != nil {
		return fmt.Errorf("delete webhook source: %w", err)
	}
	return rowsAffectedOrNotFound(res, domain.ErrWebhookSourceNotFound)
}

func (s *Store) ListWebhookSources(ctx context.Context, namespaceID string) ([]domain.WebhookSource, error) {
	rows, err := s.query(ctx,
		`SELECT `+webhookSourceColumns+` FROM webhook_source
		 WHERE namespace_id = ? AND deleted_at IS NULL ORDER BY created_at DESC, id DESC`, namespaceID)
	if err != nil {
		return nil, fmt.Errorf("list webhook sources: %w", err)
	}
	out, err := collectRows(rows, scanWebhookSource)
	if err != nil {
		return nil, fmt.Errorf("list webhook sources: %w", err)
	}
	return out, nil
}

func (s *Store) GetWebhookSourceByToken(ctx context.Context, token string) (domain.WebhookSource, error) {
	row := s.queryRow(ctx,
		`SELECT `+webhookSourceColumns+` FROM webhook_source WHERE token = ? AND enabled = ? AND deleted_at IS NULL`, token, true)
	r, err := scanWebhookSource(row)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.WebhookSource{}, domain.ErrWebhookSourceNotFound
	}
	if err != nil {
		return domain.WebhookSource{}, fmt.Errorf("get webhook source: %w", err)
	}
	return r, nil
}

func (s *Store) CreateWebhookEndpoint(ctx context.Context, e domain.WebhookEndpoint) error {
	if err := requireNamespace(e.NamespaceID); err != nil {
		return err
	}
	_, err := s.exec(ctx,
		`INSERT INTO webhook_endpoint (`+webhookEndpointColumns+`)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		e.ID, e.NamespaceID, nullString(e.Name), e.App, e.URL, string(e.Scheme), e.SecretEnc,
		s.d.jsonArg(eventTypesJSON(e.EventTypes)), e.Enabled, s.d.timeArg(e.CreatedAt), s.d.timeArg(e.UpdatedAt),
		e.PreviousSecretEnc, s.d.timePtrArg(e.PreviousSecretExpiresAt), string(e.DisabledReason), s.d.timePtrArg(e.FailingSince),
		e.Throttle.Delay.Milliseconds(), s.d.timePtrArg(e.Throttle.Until), s.d.timePtrArg(e.Throttle.ChangedAt),
	)
	if err != nil {
		if s.d.isUniqueViolation(err) {
			return s.endpointUniqueErr(err)
		}
		return fmt.Errorf("create webhook endpoint: %w", err)
	}
	return nil
}

// PatchWebhookEndpoint locks one live endpoint of the namespace, hands patch the row as
// stored and writes back its mutable config in the same transaction, so a disable, a failing
// streak or a rotation another writer committed is never overwritten from a stale read. A
// missing or wrong-namespace id is ErrWebhookEndpointNotFound; patch's own error is returned
// as it is, and nothing is written.
func (s *Store) PatchWebhookEndpoint(ctx context.Context, namespaceID, id string, patch func(*domain.WebhookEndpoint) error) (domain.WebhookEndpoint, error) {
	var (
		e        domain.WebhookEndpoint
		patchErr error
	)
	err := s.withTx(ctx, func(tx *sql.Tx) error {
		row := tx.QueryRowContext(ctx, s.d.rebind(
			`SELECT `+webhookEndpointColumns+` FROM webhook_endpoint
			 WHERE id = ? AND namespace_id = ? AND deleted_at IS NULL FOR UPDATE`), id, namespaceID)
		var err error
		if e, err = scanWebhookEndpoint(row); err != nil {
			return err
		}
		if patchErr = patch(&e); patchErr != nil {
			return patchErr
		}
		_, err = tx.ExecContext(ctx, s.d.rebind(
			`UPDATE webhook_endpoint
			 SET name = ?, app = ?, url = ?, signing_scheme = ?, secret_enc = ?, event_kinds = ?,
			     enabled = ?, updated_at = ?, previous_secret_enc = ?, previous_secret_expires_at = ?,
			     disabled_reason = ?, failing_since = ?
			 WHERE id = ?`),
			nullString(e.Name), e.App, e.URL, string(e.Scheme), e.SecretEnc,
			s.d.jsonArg(eventTypesJSON(e.EventTypes)), e.Enabled, s.d.timeArg(e.UpdatedAt),
			e.PreviousSecretEnc, s.d.timePtrArg(e.PreviousSecretExpiresAt), string(e.DisabledReason), s.d.timePtrArg(e.FailingSince),
			id,
		)
		return err
	})
	switch {
	case err == nil:
		return e, nil
	case patchErr != nil:
		return domain.WebhookEndpoint{}, patchErr
	case errors.Is(err, sql.ErrNoRows):
		return domain.WebhookEndpoint{}, domain.ErrWebhookEndpointNotFound
	case s.d.isUniqueViolation(err):
		return domain.WebhookEndpoint{}, s.endpointUniqueErr(err)
	default:
		return domain.WebhookEndpoint{}, fmt.Errorf("patch webhook endpoint: %w", err)
	}
}

func (s *Store) DeleteWebhookEndpoint(ctx context.Context, namespaceID, id string) error {
	res, err := s.exec(ctx,
		`UPDATE webhook_endpoint SET deleted_at = ?, secret_enc = '', previous_secret_enc = NULL, previous_secret_expires_at = NULL
		 WHERE id = ? AND namespace_id = ? AND deleted_at IS NULL`,
		s.d.timeArg(s.clock.Now()), id, namespaceID)
	if err != nil {
		return fmt.Errorf("delete webhook endpoint: %w", err)
	}
	return rowsAffectedOrNotFound(res, domain.ErrWebhookEndpointNotFound)
}

// WebhookEndpointStats rolls up the outbound delivery log per endpoint within one
// namespace since `since`, so the dashboard can show delivery health (volume, success
// rate, last delivery, derived failing state) without a stored health field.
func (s *Store) WebhookEndpointStats(ctx context.Context, namespaceID string, since time.Time) ([]domain.WebhookEndpointStats, error) {
	rows, err := s.query(ctx,
		`SELECT endpoint_id,
		        COUNT(*),
		        SUM(CASE WHEN status = ? THEN 1 ELSE 0 END),
		        SUM(CASE WHEN status IN (?, ?) THEN 1 ELSE 0 END),
		        MAX(created_at)
		 FROM webhook_delivery
		 WHERE namespace_id = ? AND endpoint_id <> '' AND created_at >= ?
		 GROUP BY endpoint_id`,
		string(domain.DeliverySucceeded), string(domain.DeliveryExhausted), string(domain.DeliveryDead),
		namespaceID, s.d.timeArg(since))
	if err != nil {
		return nil, fmt.Errorf("webhook endpoint stats: %w", err)
	}
	return collectRows(rows, func(sc rowScanner) (domain.WebhookEndpointStats, error) {
		var (
			st     domain.WebhookEndpointStats
			lastAt dbTime
		)
		if err := sc.Scan(&st.EndpointID, &st.Delivered, &st.Succeeded, &st.Failed, &lastAt); err != nil {
			return domain.WebhookEndpointStats{}, err
		}
		st.LastDelivery = lastAt.ptr()
		return st, nil
	})
}

func (s *Store) ListWebhookEndpoints(ctx context.Context, namespaceID string) ([]domain.WebhookEndpoint, error) {
	rows, err := s.query(ctx,
		`SELECT `+webhookEndpointColumns+` FROM webhook_endpoint
		 WHERE namespace_id = ? AND deleted_at IS NULL ORDER BY created_at DESC, id DESC`, namespaceID)
	if err != nil {
		return nil, fmt.Errorf("list webhook endpoints: %w", err)
	}
	out, err := collectRows(rows, scanWebhookEndpoint)
	if err != nil {
		return nil, fmt.Errorf("list webhook endpoints: %w", err)
	}
	return out, nil
}

func (s *Store) ListEndpointsForEvent(ctx context.Context, namespaceID, app string, eventType domain.WebhookEventType) ([]domain.WebhookEndpoint, error) {
	all, err := s.ListWebhookEndpoints(ctx, namespaceID)
	if err != nil {
		return nil, err
	}
	var out []domain.WebhookEndpoint
	for _, e := range all {
		if e.Subscribes(app, eventType) {
			out = append(out, e)
		}
	}
	return out, nil
}

func (s *Store) GetWebhookEndpoint(ctx context.Context, id string) (domain.WebhookEndpoint, error) {
	row := s.queryRow(ctx, `SELECT `+webhookEndpointColumns+` FROM webhook_endpoint WHERE id = ? AND deleted_at IS NULL`, id)
	e, err := scanWebhookEndpoint(row)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.WebhookEndpoint{}, domain.ErrWebhookEndpointNotFound
	}
	if err != nil {
		return domain.WebhookEndpoint{}, fmt.Errorf("get webhook endpoint: %w", err)
	}
	return e, nil
}

func (s *Store) EnqueueWebhookDelivery(ctx context.Context, d domain.WebhookDelivery) (bool, error) {
	if err := requireNamespace(d.NamespaceID); err != nil {
		return false, err
	}
	res, err := s.exec(ctx,
		`INSERT INTO webhook_delivery (`+webhookDeliveryColumns+`)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		 ON CONFLICT (id) DO NOTHING`,
		d.ID, d.NamespaceID, d.App, d.EndpointID, d.URL, string(d.EventType), d.SourceRunID,
		s.d.jsonArg(payloadOrEmpty(d.Payload)), string(d.Status), d.Attempts, d.MaxAttempts,
		s.d.timePtrArg(d.NextAttemptAt), d.LeaseOwner, s.d.timePtrArg(d.LeaseExpiresAt),
		s.d.timeArg(d.CreatedAt), s.d.timeArg(d.UpdatedAt), d.EventID,
	)
	if err != nil {
		return false, fmt.Errorf("enqueue webhook delivery: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("enqueue webhook delivery rows: %w", err)
	}
	return n == 1, nil
}

// claimDueWebhookDeliveriesSQL reads only what a claim can take, never every due row: it
// walks the (endpoint, namespace) scopes holding waiting deliveries down the
// webhook_delivery_scope_waiting_idx index (a loose index scan,
// https://wiki.postgresql.org/wiki/Loose_indexscan), adds the scopes of lapsed leases, gives
// each scope its room (the endpoint's cap less its live leases, one while it is throttled,
// none before its pause ends; a send with no endpoint takes up to the limit per namespace)
// and reads at most that many of its rows in due order. It then takes the first claimable
// row of every namespace before the second of any, locks with SKIP LOCKED and re-checks
// claimability in the UPDATE so a row another sweeper took or settled in between is left
// alone. The waiting statuses are literals so the partial index matches under a generic plan.
var claimDueWebhookDeliveriesSQL = fmt.Sprintf(`
WITH RECURSIVE waiting_scopes AS (
  (SELECT endpoint_id, namespace_id FROM webhook_delivery
   WHERE status IN (%[1]s) ORDER BY endpoint_id, namespace_id LIMIT 1)
  UNION ALL
  SELECT next.endpoint_id, next.namespace_id FROM waiting_scopes s CROSS JOIN LATERAL (
    SELECT endpoint_id, namespace_id FROM webhook_delivery
    WHERE status IN (%[1]s) AND (endpoint_id, namespace_id) > (s.endpoint_id, s.namespace_id)
    ORDER BY endpoint_id, namespace_id LIMIT 1
  ) next
), scopes AS (
  SELECT endpoint_id, namespace_id FROM waiting_scopes
  UNION
  SELECT endpoint_id, namespace_id FROM webhook_delivery WHERE status = %[2]s AND lease_expires_at <= $1::timestamptz
), in_flight AS (
  SELECT endpoint_id, COUNT(*) AS n FROM webhook_delivery
  WHERE status = %[2]s AND endpoint_id <> '' AND lease_expires_at > $1::timestamptz
  GROUP BY endpoint_id
), room AS (
  SELECT s.endpoint_id, s.namespace_id,
    CASE
      WHEN s.endpoint_id = '' THEN $2::bigint
      WHEN e.throttled_until > $1::timestamptz THEN 0
      WHEN COALESCE(e.throttle_delay_ms, 0) > 0 THEN 1 - COALESCE(f.n, 0)
      ELSE $3::bigint - COALESCE(f.n, 0)
    END AS n
  FROM scopes s
  LEFT JOIN webhook_endpoint e ON e.id = s.endpoint_id
  LEFT JOIN in_flight f ON f.endpoint_id = s.endpoint_id
), candidates AS (
  SELECT c.id, c.namespace_id, c.endpoint_id, c.due_at, c.created_at, r.n AS room
  FROM room r CROSS JOIN LATERAL (
    (SELECT d.id, d.namespace_id, d.endpoint_id, d.next_attempt_at AS due_at, d.created_at FROM webhook_delivery d
     WHERE d.status IN (%[1]s) AND d.endpoint_id = r.endpoint_id AND d.namespace_id = r.namespace_id
       AND d.next_attempt_at <= $1::timestamptz
     ORDER BY d.next_attempt_at, d.created_at, d.id LIMIT GREATEST(r.n, 0))
    UNION ALL
    (SELECT d.id, d.namespace_id, d.endpoint_id, d.created_at, d.created_at FROM webhook_delivery d
     WHERE d.status IN (%[1]s) AND d.endpoint_id = r.endpoint_id AND d.namespace_id = r.namespace_id
       AND d.next_attempt_at IS NULL
     ORDER BY d.created_at, d.id LIMIT GREATEST(r.n, 0))
    UNION ALL
    (SELECT d.id, d.namespace_id, d.endpoint_id, COALESCE(d.next_attempt_at, d.created_at), d.created_at FROM webhook_delivery d
     WHERE d.status = %[2]s AND d.endpoint_id = r.endpoint_id AND d.namespace_id = r.namespace_id
       AND d.lease_expires_at <= $1::timestamptz
     ORDER BY 4, 5, 1 LIMIT GREATEST(r.n, 0))
  ) c
  WHERE r.n > 0
), within_room AS (
  SELECT id, namespace_id, due_at, created_at, room,
    ROW_NUMBER() OVER (PARTITION BY endpoint_id, namespace_id ORDER BY due_at, created_at, id) AS scope_rank
  FROM candidates
), picked AS (
  SELECT id, due_at, created_at,
    ROW_NUMBER() OVER (PARTITION BY namespace_id ORDER BY due_at, created_at, id) AS namespace_rank
  FROM within_room WHERE scope_rank <= room
  ORDER BY namespace_rank, due_at, created_at, id
  LIMIT $2::bigint
), locked AS (
  SELECT d.id FROM webhook_delivery d JOIN picked ON picked.id = d.id
  FOR UPDATE OF d SKIP LOCKED
)
UPDATE webhook_delivery w
SET status = %[2]s, lease_owner = $4::text, lease_expires_at = $5::timestamptz, updated_at = $1::timestamptz
FROM locked
WHERE w.id = locked.id
  AND ((w.status IN (%[1]s) AND (w.next_attempt_at IS NULL OR w.next_attempt_at <= $1::timestamptz))
    OR (w.status = %[2]s AND w.lease_expires_at IS NOT NULL AND w.lease_expires_at <= $1::timestamptz))
RETURNING `+returningWebhookDeliveryColumns,
	quoteLiterals(domain.DeliveryPending, domain.DeliveryFailed), quoteLiterals(domain.DeliveryDelivering))

var returningWebhookDeliveryColumns = "w." + strings.ReplaceAll(webhookDeliveryColumns, ", ", ", w.")

func (s *Store) ClaimDueWebhookDeliveries(ctx context.Context, in domain.ClaimWebhookDeliveriesInput) ([]domain.WebhookDelivery, error) {
	if in.Limit < 1 {
		return nil, nil
	}
	rows, err := s.query(ctx, claimDueWebhookDeliveriesSQL,
		s.d.timeArg(in.Now), in.Limit, in.EndpointConcurrency, in.Owner, s.d.timeArg(in.Now.Add(in.Lease)))
	if err != nil {
		return nil, fmt.Errorf("claim due webhook deliveries: %w", err)
	}
	out, err := collectRows(rows, scanWebhookDelivery)
	if err != nil {
		return nil, fmt.Errorf("claim due webhook deliveries: %w", err)
	}
	return out, nil
}

// quoteLiterals renders engine-owned constants as SQL string literals, never user input.
func quoteLiterals(values ...domain.DeliveryStatus) string {
	quoted := make([]string, len(values))
	for i, v := range values {
		quoted[i] = "'" + strings.ReplaceAll(string(v), "'", "''") + "'"
	}
	return strings.Join(quoted, ", ")
}

func (s *Store) RecordWebhookEndpointOutcome(ctx context.Context, id string, succeeded bool, at time.Time) (*time.Time, error) {
	var since dbTime
	row := s.queryRow(ctx,
		`UPDATE webhook_endpoint
		 SET failing_since = CASE WHEN ? THEN NULL ELSE COALESCE(failing_since, ?) END
		 WHERE id = ? AND deleted_at IS NULL
		 RETURNING failing_since`,
		succeeded, s.d.timeArg(at), id)
	if err := row.Scan(&since); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, domain.ErrWebhookEndpointNotFound
		}
		return nil, fmt.Errorf("record webhook endpoint outcome: %w", err)
	}
	return since.ptr(), nil
}

// ThrottleWebhookEndpoint locks the endpoint row, moves its throttle by policy and writes it
// back in one transaction, so answers arriving together each see the other's change.
func (s *Store) ThrottleWebhookEndpoint(ctx context.Context, id string, policy domain.WebhookThrottlePolicy, answer domain.WebhookThrottleAnswer) (domain.WebhookThrottle, error) {
	var next domain.WebhookThrottle
	err := s.withTx(ctx, func(tx *sql.Tx) error {
		var (
			delayMs int64
			until   dbTime
			changed dbTime
		)
		row := tx.QueryRowContext(ctx, s.d.rebind(
			`SELECT throttle_delay_ms, throttled_until, throttle_changed_at FROM webhook_endpoint
			 WHERE id = ? AND deleted_at IS NULL FOR UPDATE`), id)
		if err := row.Scan(&delayMs, &until, &changed); err != nil {
			return err
		}
		cur := domain.WebhookThrottle{Delay: time.Duration(delayMs) * time.Millisecond, Until: until.ptr(), ChangedAt: changed.ptr()}
		next = policy.Next(cur, answer)
		_, err := tx.ExecContext(ctx, s.d.rebind(
			`UPDATE webhook_endpoint SET throttle_delay_ms = ?, throttled_until = ?, throttle_changed_at = ? WHERE id = ?`),
			next.Delay.Milliseconds(), s.d.timePtrArg(next.Until), s.d.timePtrArg(next.ChangedAt), id)
		return err
	})
	if errors.Is(err, sql.ErrNoRows) {
		return domain.WebhookThrottle{}, domain.ErrWebhookEndpointNotFound
	}
	if err != nil {
		return domain.WebhookThrottle{}, fmt.Errorf("throttle webhook endpoint: %w", err)
	}
	return next, nil
}

func (s *Store) DisableWebhookEndpoint(ctx context.Context, id string, reason domain.WebhookDisabledReason, at time.Time) error {
	res, err := s.exec(ctx,
		`UPDATE webhook_endpoint SET enabled = ?, disabled_reason = ?, updated_at = ?
		 WHERE id = ? AND deleted_at IS NULL`,
		false, string(reason), s.d.timeArg(at), id)
	if err != nil {
		return fmt.Errorf("disable webhook endpoint: %w", err)
	}
	return rowsAffectedOrNotFound(res, domain.ErrWebhookEndpointNotFound)
}

func (s *Store) SettleWebhookDelivery(ctx context.Context, id, owner string, status domain.DeliveryStatus, attempts int, nextAttemptAt *time.Time) error {
	res, err := s.exec(ctx,
		`UPDATE webhook_delivery
		 SET status = ?, attempts = ?, next_attempt_at = ?, lease_owner = ?, lease_expires_at = ?, updated_at = ?
		 WHERE id = ? AND status = ? AND lease_owner = ?`,
		string(status), attempts, s.d.timePtrArg(nextAttemptAt), "", s.d.timePtrArg(nil),
		s.d.timeArg(s.clock.Now()), id, string(domain.DeliveryDelivering), owner)
	if err != nil {
		return fmt.Errorf("settle webhook delivery: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("settle webhook delivery rows: %w", err)
	}
	if n == 1 {
		return nil
	}
	var exists bool
	if err := s.queryRow(ctx, `SELECT EXISTS (SELECT 1 FROM webhook_delivery WHERE id = ?)`, id).Scan(&exists); err != nil {
		return fmt.Errorf("settle webhook delivery: %w", err)
	}
	if exists {
		return domain.ErrWebhookDeliveryLeaseLost
	}
	return domain.ErrWebhookDeliveryNotFound
}

// RedeliverWebhookDelivery re-enqueues a delivery for an immediate fresh attempt cycle.
// It keeps `attempts` (so the append-only attempt log keeps unique numbers) and grants a
// full retry budget on top of it, sets the row due now, and clears any lease. It is
// refused while the delivery is in flight: the `status <> delivering` guard on the UPDATE
// closes the race against the sweeper claiming the row between the load and the write.
func (s *Store) RedeliverWebhookDelivery(ctx context.Context, namespaceID, id string, now time.Time) error {
	var (
		status   string
		attempts int
		maxAtt   int
	)
	row := s.queryRow(ctx,
		`SELECT status, attempts, max_attempts FROM webhook_delivery WHERE id = ? AND namespace_id = ?`,
		id, namespaceID)
	if err := row.Scan(&status, &attempts, &maxAtt); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return domain.ErrWebhookDeliveryNotFound
		}
		return fmt.Errorf("redeliver webhook delivery load: %w", err)
	}
	if domain.DeliveryStatus(status) == domain.DeliveryDelivering {
		return domain.ErrWebhookDeliveryActive
	}
	budget := maxAtt
	if budget < 1 {
		budget = 1
	}
	res, err := s.exec(ctx,
		`UPDATE webhook_delivery
		 SET status = ?, next_attempt_at = ?, max_attempts = ?, lease_owner = ?, lease_expires_at = ?, updated_at = ?
		 WHERE id = ? AND namespace_id = ? AND status <> ?`,
		string(domain.DeliveryPending), s.d.timeArg(now), attempts+budget, "", s.d.timePtrArg(nil),
		s.d.timeArg(now), id, namespaceID, string(domain.DeliveryDelivering))
	if err != nil {
		return fmt.Errorf("redeliver webhook delivery: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("redeliver webhook delivery rows: %w", err)
	}
	if n == 0 {
		// The row existed at load but matched nothing now: the sweeper claimed it in the race.
		return domain.ErrWebhookDeliveryActive
	}
	return nil
}

func (s *Store) RecordWebhookAttempt(ctx context.Context, a domain.WebhookDeliveryAttempt) error {
	if err := requireNamespace(a.NamespaceID); err != nil {
		return err
	}
	err := s.withTx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, s.d.rebind(`INSERT INTO webhook_delivery_attempt (`+webhookAttemptColumns+`)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`),
			a.ID, a.DeliveryID, a.NamespaceID, a.Attempt, string(a.Outcome),
			a.StatusCode, a.ResponseSnippet, a.Error, a.DurationMs,
			headersJSON(a.RequestHeaders), headersJSON(a.ResponseHeaders), s.d.timeArg(a.CreatedAt),
		); err != nil {
			return err
		}
		if a.RequestBytes <= 0 {
			return nil
		}
		if err := s.countUsageTx(ctx, tx, a.NamespaceID, domain.UsageMeterWebhookDeliveries, a.CreatedAt); err != nil {
			return err
		}
		return s.addUsageTx(ctx, tx, a.NamespaceID, domain.UsageMeterWebhookEgressBytes, int64(a.RequestBytes), a.CreatedAt)
	})
	if err != nil {
		return fmt.Errorf("record webhook attempt: %w", err)
	}
	return nil
}

func (s *Store) ListWebhookDeliveries(ctx context.Context, opts domain.ListWebhookDeliveriesOptions) ([]domain.WebhookDelivery, error) {
	// The trailing correlated subquery carries the latest attempt's HTTP code so a list
	// row can show its last response without a per-row attempt fetch.
	query := `SELECT ` + webhookDeliveryColumns + `,
		(SELECT status_code FROM webhook_delivery_attempt
		 WHERE delivery_id = webhook_delivery.id ORDER BY attempt DESC LIMIT 1)
		 FROM webhook_delivery`
	conds := []string{"namespace_id = ?"}
	args := []any{opts.NamespaceID}
	if opts.Status != "" {
		conds = append(conds, "status = ?")
		args = append(args, string(opts.Status))
	}
	if opts.App != "" {
		conds = append(conds, "app = ?")
		args = append(args, opts.App)
	}
	if opts.EndpointID != "" {
		conds = append(conds, "endpoint_id = ?")
		args = append(args, opts.EndpointID)
	}
	if opts.EventType != "" {
		conds = append(conds, "event_kind = ?")
		args = append(args, string(opts.EventType))
	}
	// Keyset seek past the prior page's last row in the (created_at, id) DESC order.
	if opts.CursorID != "" && !opts.CursorCreatedAt.IsZero() {
		conds = append(conds, "(created_at < ? OR (created_at = ? AND id < ?))")
		ca := s.d.timeArg(opts.CursorCreatedAt)
		args = append(args, ca, ca, opts.CursorID)
	}
	query += whereClause(conds) + " ORDER BY created_at DESC, id DESC LIMIT ?"
	args = append(args, clampLimit(opts.Limit, defaultWebhookDeliveryLimit, maxWebhookDeliveryLimit))

	rows, err := s.query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list webhook deliveries: %w", err)
	}
	out, err := collectRows(rows, scanWebhookDeliveryListRow)
	if err != nil {
		return nil, fmt.Errorf("list webhook deliveries: %w", err)
	}
	return out, nil
}

func (s *Store) GetWebhookDelivery(ctx context.Context, id string) (domain.WebhookDelivery, []domain.WebhookDeliveryAttempt, error) {
	row := s.queryRow(ctx, `SELECT `+webhookDeliveryColumns+` FROM webhook_delivery WHERE id = ?`, id)
	d, err := scanWebhookDelivery(row)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.WebhookDelivery{}, nil, domain.ErrWebhookDeliveryNotFound
	}
	if err != nil {
		return domain.WebhookDelivery{}, nil, fmt.Errorf("get webhook delivery: %w", err)
	}
	rows, err := s.query(ctx,
		`SELECT `+webhookAttemptColumns+` FROM webhook_delivery_attempt
		 WHERE delivery_id = ? ORDER BY attempt ASC`, id)
	if err != nil {
		return domain.WebhookDelivery{}, nil, fmt.Errorf("get webhook delivery attempts: %w", err)
	}
	attempts, err := collectRows(rows, scanWebhookAttempt)
	if err != nil {
		return domain.WebhookDelivery{}, nil, fmt.Errorf("get webhook delivery attempts: %w", err)
	}
	return d, attempts, nil
}

// rowsAffectedOrNotFound maps a write that touched no rows to notFound, so an update or
// delete of a missing (or wrong-namespace) id is a clean 404 rather than a silent no-op.
func rowsAffectedOrNotFound(res sql.Result, notFound error) error {
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("rows affected: %w", err)
	}
	if n == 0 {
		return notFound
	}
	return nil
}

// eventTypesJSON marshals the subscription set, rendering a nil/empty set as "[]"
// rather than JSON null so the NOT NULL column holds a valid array.
func eventTypesJSON(types []domain.WebhookEventType) json.RawMessage {
	if len(types) == 0 {
		return json.RawMessage("[]")
	}
	b, _ := json.Marshal(types)
	return b
}

// payloadOrEmpty keeps the NOT NULL payload column valid for a delivery created
// without a body.
func payloadOrEmpty(p json.RawMessage) json.RawMessage {
	if len(p) == 0 {
		return json.RawMessage("{}")
	}
	return p
}

// headersJSON marshals an attempt's header set, rendering a nil/empty map as "{}"
// so the NOT NULL header columns always hold a valid object.
func headersJSON(h map[string]string) json.RawMessage {
	if len(h) == 0 {
		return json.RawMessage("{}")
	}
	b, _ := json.Marshal(h)
	return b
}
