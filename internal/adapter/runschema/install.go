// Package runschema installs the engine's `workflows` schema: numbered migrations
// embedded in the binary, each in its own bounded transaction under the schema's advisory
// key, its ledger row written first and checked against the file's checksum on every
// later install.
package runschema

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"embed"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"strconv"
	"strings"
	"time"
)

// Schema is the schema the engine's run state lives in.
const Schema = "workflows"

// Settings bound each migration's transaction: the owner can hold a lock on a table or
// on the schema's key, and an install must give up rather than wait behind it. LockName
// is the advisory key every installer of the schema takes.
type Settings struct {
	LockName         string
	LockTimeout      time.Duration
	StatementTimeout time.Duration
}

var (
	// ErrBusy: another install holds the schema's key, or the owner holds a lock the
	// migration needs; the next install retries.
	ErrBusy = errors.New("runschema: another install holds the schema")
	// ErrUpgrading: the ledger is ahead of this engine (a newer engine installed it).
	ErrUpgrading = errors.New("runschema: the schema is newer than this engine")
	// ErrChecksum: an applied migration's file differs from the one recorded.
	ErrChecksum = errors.New("runschema: an applied migration changed")
	// ErrForeignOwner: a role that is not the engine's login owns the schema or something
	// in it, so a trigger it put there would run with the login's rights.
	ErrForeignOwner = errors.New("runschema: another role owns the schema")
)

//go:embed migrations/*.sql
var embedded embed.FS

func migrationsFS() fs.FS {
	sub, err := fs.Sub(embedded, "migrations")
	if err != nil {
		panic(err)
	}
	return sub
}

type migration struct {
	version  int
	name     string
	body     string
	checksum string
}

var known = mustLoad(migrationsFS())

// KnownVersion is the highest migration this engine carries.
func KnownVersion() int { return known[len(known)-1].version }

// Install applies every embedded migration the database lacks and answers the ledger head.
func Install(ctx context.Context, db *sql.DB, settings Settings) (int, error) {
	return installAll(ctx, db, known, settings)
}

func install(ctx context.Context, db *sql.DB, fsys fs.FS, settings Settings) (int, error) {
	migrations, err := load(fsys)
	if err != nil {
		return 0, err
	}
	return installAll(ctx, db, migrations, settings)
}

func installAll(ctx context.Context, db *sql.DB, migrations []migration, settings Settings) (int, error) {
	if err := settings.valid(); err != nil {
		return 0, err
	}
	if err := refuseForeignOwner(ctx, db); err != nil {
		return 0, err
	}
	applied, err := appliedChecksums(ctx, db)
	if err != nil {
		return 0, err
	}
	if err := judgeLedger(applied, migrations); err != nil {
		return 0, err
	}
	for _, m := range migrations {
		if _, done := applied[m.version]; done {
			continue
		}
		if err := apply(ctx, db, m, settings); err != nil {
			return 0, fmt.Errorf("migration %04d_%s: %w", m.version, m.name, err)
		}
	}
	return Head(ctx, db)
}

// judgeLedger refuses a ledger this engine cannot serve: a version it does not carry,
// or an applied version whose file is not the one recorded.
func judgeLedger(applied map[int]string, migrations []migration) error {
	carried := make(map[int]string, len(migrations))
	for _, m := range migrations {
		carried[m.version] = m.checksum
	}
	for version, checksum := range applied {
		want, ok := carried[version]
		if !ok {
			return ErrUpgrading
		}
		if want != checksum {
			return fmt.Errorf("%w: version %d", ErrChecksum, version)
		}
	}
	return nil
}

func load(fsys fs.FS) ([]migration, error) {
	names, err := fs.Glob(fsys, "*.sql")
	if err != nil {
		return nil, err
	}
	migrations := make([]migration, 0, len(names))
	for i, name := range names {
		prefix, label, _ := strings.Cut(strings.TrimSuffix(name, ".sql"), "_")
		version, err := strconv.Atoi(prefix)
		if err != nil || version != i+1 {
			return nil, fmt.Errorf("migration %q: versions run 0001, 0002, ... with no gap", name)
		}
		body, err := fs.ReadFile(fsys, name)
		if err != nil {
			return nil, err
		}
		sum := sha256.Sum256(body)
		migrations = append(migrations, migration{version: version, name: label, body: string(body), checksum: hex.EncodeToString(sum[:])})
	}
	if len(migrations) == 0 {
		return nil, errors.New("runschema: no migrations")
	}
	return migrations, nil
}

func mustLoad(fsys fs.FS) []migration {
	migrations, err := load(fsys)
	if err != nil {
		panic(err)
	}
	return migrations
}
