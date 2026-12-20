package sqlstore

import (
	"context"
	"database/sql"
	"fmt"
)

// WithOwnTables names tables an embedder keeps in the engine's own schema, so the
// store's statements qualify them with that schema as they qualify its own.
func WithOwnTables(names ...string) Option {
	return func(s *Store) {
		s.ownTables = map[string]bool{}
		for _, name := range names {
			s.ownTables[name] = true
		}
	}
}

type execer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// Statements runs an embedder's own statements on the store's pool: `?` placeholders,
// and every table a statement names schema-qualified, so its session never reads a table
// another role put on the search_path.
type Statements struct {
	s  *Store
	on execer
}

func (s *Store) Statements() Statements { return Statements{s: s, on: s.db} }

func (st Statements) Exec(ctx context.Context, query string, args ...any) (sql.Result, error) {
	return st.on.ExecContext(ctx, st.s.d.rebind(query), args...)
}

func (st Statements) Query(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	return st.on.QueryContext(ctx, st.s.d.rebind(query), args...)
}

func (st Statements) QueryRow(ctx context.Context, query string, args ...any) *sql.Row {
	return st.on.QueryRowContext(ctx, st.s.d.rebind(query), args...)
}

// InTx runs fn's statements in one transaction, committed when fn answers nil.
func (st Statements) InTx(ctx context.Context, fn func(Statements) error) error {
	tx, err := st.s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin: %w", err)
	}
	if err := fn(Statements{s: st.s, on: tx}); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}
