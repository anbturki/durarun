package testpg

import (
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"net/url"
	"testing"

	"github.com/jackc/pgx/v5"
	_ "github.com/jackc/pgx/v5/stdlib"
)

// RunDatabase is a throwaway run database laid out as the embedder leaves it
// : an empty `workflows` schema owned by the database's
// workflows login, whose search_path is pinned to pg_catalog, pg_temp in that database,
// and an owner login that reads every table the workflows login creates there.
type RunDatabase struct {
	Name     string
	Login    string
	Password string
	Owner    string
	// DSN reaches the database as the workflows login; AdminDSN as the scratch superuser.
	DSN      string
	AdminDSN string
}

const runSchema = "workflows"

// NewRunDatabase makes a RunDatabase on the scratch server and drops it, with
// its logins, when the test ends.
func NewRunDatabase(t testing.TB) RunDatabase {
	t.Helper()
	base := DSN(t)
	hexID := randomHex(t)
	p := RunDatabase{
		Name: "p_" + hexID, Login: "p_" + hexID + "_workflows", Owner: "p_" + hexID + "_owner",
		Password: randomHex(t),
	}
	admin := openAdmin(t, base)
	defer func() { _ = admin.Close() }()
	db, login, owner := ident(p.Name), ident(p.Login), ident(p.Owner)
	mustExec(t, admin,
		"CREATE ROLE "+login+" LOGIN NOINHERIT PASSWORD '"+p.Password+"'",
		"CREATE ROLE "+owner+" LOGIN NOINHERIT",
		"CREATE DATABASE "+db,
		"ALTER ROLE "+login+" IN DATABASE "+db+" SET search_path = pg_catalog, pg_temp",
	)
	t.Cleanup(func() { dropProjectDatabase(t, base, p) })
	p.AdminDSN = withDatabase(t, base, p.Name, nil)
	inDB := openAdmin(t, p.AdminDSN)
	defer func() { _ = inDB.Close() }()
	schema := ident(runSchema)
	mustExec(t, inDB,
		"REVOKE CREATE ON SCHEMA public FROM PUBLIC",
		"CREATE SCHEMA "+schema+" AUTHORIZATION "+login,
		"GRANT USAGE ON SCHEMA "+schema+" TO "+owner,
		"ALTER DEFAULT PRIVILEGES FOR ROLE "+login+" IN SCHEMA "+schema+" GRANT SELECT ON TABLES TO "+owner,
	)
	p.DSN = withDatabase(t, base, p.Name, url.UserPassword(p.Login, p.Password))
	return p
}

func dropProjectDatabase(t testing.TB, base string, p RunDatabase) {
	t.Helper()
	admin := openAdmin(t, base)
	defer func() { _ = admin.Close() }()
	mustExec(t, admin,
		"DROP DATABASE IF EXISTS "+ident(p.Name)+" WITH (FORCE)",
		"DROP ROLE IF EXISTS "+ident(p.Login),
		"DROP ROLE IF EXISTS "+ident(p.Owner),
	)
}

func withDatabase(t testing.TB, base, name string, user *url.Userinfo) string {
	t.Helper()
	u, err := url.Parse(base)
	if err != nil {
		t.Fatalf("parse %s: %v", "DURARUN_TEST_PG_DSN", err)
	}
	u.Path = "/" + name
	query := u.Query()
	query.Del(searchPathParam)
	u.RawQuery = query.Encode()
	if user != nil {
		u.User = user
	}
	return u.String()
}

func openAdmin(t testing.TB, dsn string) *sql.DB {
	t.Helper()
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	return db
}

func mustExec(t testing.TB, db *sql.DB, statements ...string) {
	t.Helper()
	for _, statement := range statements {
		if _, err := db.Exec(statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
}

func ident(name string) string { return pgx.Identifier{name}.Sanitize() }

func randomHex(t testing.TB) string {
	t.Helper()
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		t.Fatalf("random: %v", err)
	}
	return hex.EncodeToString(b)
}
