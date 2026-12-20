// Package redistest gives the Redis adapters' contract runs a throwaway Redis.
package redistest

import (
	"context"
	"net/url"
	"os"
	"strconv"
	"testing"

	"github.com/redis/go-redis/v9"
)

// EnvTestRedisURL names a throwaway Redis for the Redis adapters' contract runs. Never
// point it at a shared Redis: every run flushes its database.
const EnvTestRedisURL = "DURARUN_TEST_REDIS_URL"

// FreshRedis returns the test Redis URL pinned to logical database db, flushed empty, and
// skips the test when EnvTestRedisURL is unset. Each adapter package pins its own db so
// one package's flush never wipes another's keys.
func FreshRedis(t *testing.T, db int) string {
	t.Helper()
	raw := os.Getenv(EnvTestRedisURL)
	if raw == "" {
		t.Skip(EnvTestRedisURL + " not set; skipping the Redis contract run")
	}
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatalf("parse %s: %v", EnvTestRedisURL, err)
	}
	u.Path = "/" + strconv.Itoa(db)
	pinned := u.String()

	opts, err := redis.ParseURL(pinned)
	if err != nil {
		t.Fatalf("parse redis url: %v", err)
	}
	rdb := redis.NewClient(opts)
	defer func() { _ = rdb.Close() }()
	if err := rdb.FlushDB(context.Background()).Err(); err != nil {
		t.Fatalf("flush redis: %v", err)
	}
	return pinned
}
