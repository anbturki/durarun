package sqlstore

import (
	"errors"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
)

func pgIsUniqueViolation(err error) bool {
	var pe *pgconn.PgError
	return errors.As(err, &pe) && pe.Code == "23505"
}

// pgUniqueConstraintHint returns the violated index name ("webhook_endpoint_url_idx"),
// lowercased, which carries the discriminating token.
func pgUniqueConstraintHint(err error) string {
	var pe *pgconn.PgError
	if !errors.As(err, &pe) {
		return ""
	}
	return strings.ToLower(pe.ConstraintName)
}
