package sqlstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"strconv"
	"strings"
	"time"
)

// dialect holds the Postgres SQL fragments and argument encoders the store's
// queries are built from.
type dialect struct {
	rebind     func(string) string
	durationMs string
	// bucketEpoch floors started_at into a fixed-width time bucket and returns the
	// bucket's start as epoch seconds. The two ? bind the bucket width (seconds).
	bucketEpoch string
	timeArg     func(time.Time) any
	timePtrArg  func(*time.Time) any
	jsonArg     func(json.RawMessage) any
	// payloadMatch builds the case-insensitive substring-match SQL for a JSONB payload
	// column (`col <op> ?`).
	payloadMatch func(col string) string
	// jsonText extracts a top-level JSON object field from col as text. key is
	// engine-controlled, never user input.
	jsonText          func(col, key string) string
	isUniqueViolation func(error) bool
	// uniqueConstraintHint returns the lowercased name of the unique index a violation
	// hit, so a table with more than one unique index can map each to a distinct
	// domain error.
	uniqueConstraintHint func(error) string
}

var postgresDialect = dialect{
	rebind:      rebindDollar,
	durationMs:  `CAST(EXTRACT(EPOCH FROM (? - started_at)) * 1000 AS BIGINT)`,
	bucketEpoch: `CAST(FLOOR(EXTRACT(EPOCH FROM started_at) / ?) * ? AS BIGINT)`,
	timeArg:     func(t time.Time) any { return t.UTC() },
	timePtrArg: func(t *time.Time) any {
		if t == nil {
			return nil
		}
		return t.UTC()
	},
	jsonArg: func(b json.RawMessage) any {
		if len(b) == 0 {
			return nil
		}
		return []byte(b)
	},
	// JSONB has no text LIKE; cast to text and ILIKE for case-insensitivity.
	payloadMatch:         func(col string) string { return col + "::text ILIKE ?" },
	jsonText:             func(col, key string) string { return col + "->>'" + key + "'" },
	isUniqueViolation:    pgIsUniqueViolation,
	uniqueConstraintHint: pgUniqueConstraintHint,
}

// pgClaimScopeLock takes a transaction-scoped advisory lock on the concurrency
// scope, released automatically at commit/rollback. hashtext folds the scope
// string to the lock keyspace; a cross-scope hash collision only serializes two
// unrelated claims, never mis-counts one.
func pgClaimScopeLock(ctx context.Context, tx *sql.Tx, scope string) error {
	_, err := tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock(hashtext($1))", scope)
	return err
}

// Safe because the engine's SQL has no ? inside string literals.
func rebindDollar(q string) string {
	n := strings.Count(q, "?")
	if n == 0 {
		return q
	}
	var b strings.Builder
	b.Grow(len(q) + n)
	arg := 0
	for i := 0; i < len(q); i++ {
		if q[i] == '?' {
			arg++
			b.WriteByte('$')
			b.WriteString(strconv.Itoa(arg))
			continue
		}
		b.WriteByte(q[i])
	}
	return b.String()
}
