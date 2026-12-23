package runschema

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"

	"github.com/jackc/pgx/v5/pgconn"
)

const sha256HexLen = 64

const ledgerDDL = `CREATE TABLE IF NOT EXISTS workflows.schema_migrations (
  version    pg_catalog.int4 PRIMARY KEY,
  name       pg_catalog.text NOT NULL,
  checksum   pg_catalog.text NOT NULL,
  applied_at pg_catalog.timestamptz NOT NULL DEFAULT pg_catalog.now()
)`

const ledgerExists = `SELECT pg_catalog.to_regclass('workflows.schema_migrations') IS NOT NULL`

// An owner that may act as this login already has its rights, as a superuser has.
const foreignOwner = `SELECT owned.name, pg_catalog.pg_get_userbyid(owned.owner), CURRENT_USER
FROM (
  SELECT 'schema workflows' AS name, nspowner AS owner FROM pg_catalog.pg_namespace WHERE nspname = 'workflows'
  UNION ALL
  SELECT 'workflows.' || c.relname, c.relowner
  FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
  WHERE n.nspname = 'workflows'
) owned
WHERE NOT pg_catalog.pg_has_role(owned.owner, CURRENT_USER, 'MEMBER')
LIMIT 1`

func refuseForeignOwner(ctx context.Context, db *sql.DB) error {
	var object, owner, login string
	err := db.QueryRowContext(ctx, foreignOwner).Scan(&object, &owner, &login)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	return fmt.Errorf("%w: %s belongs to %q and the engine connects as %q; have an administrator check the schema, then give it and everything in it to the engine's login",
		ErrForeignOwner, object, owner, login)
}

// The SQLSTATEs of a lock the owner holds past lock_timeout, or a statement it kept past
// statement_timeout (PostgreSQL 18 docs, Appendix A).
var busyStates = map[string]bool{"55P03": true, "57014": true}

// Head answers the highest version the database's ledger holds; 0 before any install.
func Head(ctx context.Context, db *sql.DB) (int, error) {
	if err := refuseForeignOwner(ctx, db); err != nil {
		return 0, err
	}
	var exists bool
	if err := db.QueryRowContext(ctx, ledgerExists).Scan(&exists); err != nil || !exists {
		return 0, err
	}
	var head sql.NullInt64
	err := db.QueryRowContext(ctx, `SELECT pg_catalog.max(version) FROM workflows.schema_migrations`).Scan(&head)
	return int(head.Int64), err
}

func appliedChecksums(ctx context.Context, db *sql.DB) (map[int]string, error) {
	applied := map[int]string{}
	var exists bool
	if err := db.QueryRowContext(ctx, ledgerExists).Scan(&exists); err != nil || !exists {
		return applied, err
	}
	rows, err := db.QueryContext(ctx, `SELECT version, checksum FROM workflows.schema_migrations`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var version int
		var checksum string
		if err := rows.Scan(&version, &checksum); err != nil {
			return nil, err
		}
		applied[version] = checksum
	}
	return applied, rows.Err()
}

// apply runs one migration in its own transaction: bounded, under the schema's key, its
// ledger row first so a second install that got past the key sees it and skips.
func apply(ctx context.Context, db *sql.DB, m migration, settings Settings) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if err := lockFor(ctx, tx, settings); err != nil {
		return busyOr(err)
	}
	if _, err := tx.ExecContext(ctx, ledgerDDL); err != nil {
		return busyOr(err)
	}
	var claimed int
	err = tx.QueryRowContext(ctx, `INSERT INTO workflows.schema_migrations (version, name, checksum)
		VALUES ($1, $2, $3) ON CONFLICT (version) DO NOTHING RETURNING version`, m.version, m.name, m.checksum).Scan(&claimed)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return busyOr(err)
	}
	if _, err := tx.ExecContext(ctx, m.body); err != nil {
		return busyOr(err)
	}
	return tx.Commit()
}

func lockFor(ctx context.Context, tx *sql.Tx, settings Settings) error {
	bounds := []string{
		"SET LOCAL lock_timeout = " + strconv.FormatInt(settings.LockTimeout.Milliseconds(), 10),
		"SET LOCAL statement_timeout = " + strconv.FormatInt(settings.StatementTimeout.Milliseconds(), 10),
	}
	for _, bound := range bounds {
		if _, err := tx.ExecContext(ctx, bound); err != nil {
			return err
		}
	}
	var locked bool
	err := tx.QueryRowContext(ctx,
		`SELECT pg_catalog.pg_try_advisory_xact_lock(pg_catalog.hashtextextended($1, 0))`, settings.LockName).Scan(&locked)
	if err != nil {
		return err
	}
	if !locked {
		return ErrBusy
	}
	return nil
}

func busyOr(err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && busyStates[pgErr.Code] {
		return errors.Join(ErrBusy, err)
	}
	return err
}
