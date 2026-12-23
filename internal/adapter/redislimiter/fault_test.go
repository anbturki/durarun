package redislimiter_test

import (
	"context"
	"net/url"
	"testing"
	"time"

	"github.com/anbturki/durarun/enginetest/porttest/redistest"
	"github.com/anbturki/durarun/enginetest/testfault"
	"github.com/anbturki/durarun/internal/adapter/clock"
	"github.com/anbturki/durarun/internal/adapter/redislimiter"
)

// With Redis unreachable the limiter fails closed (an error, never an admission), and
// it answers again once Redis returns, with no restart.
func TestTheLimiterFailsClosedWhileRedisIsDownAndRecovers(t *testing.T) {
	u, err := url.Parse(redistest.FreshRedis(t, redisDB))
	if err != nil {
		t.Fatal(err)
	}
	proxy := testfault.Start(t, u.Host)
	u.Host = proxy.Addr()
	l, err := redislimiter.New(u.String(), clock.New())
	if err != nil {
		t.Fatalf("open redis limiter: %v", err)
	}
	t.Cleanup(func() { _ = l.Close() })
	ctx := context.Background()

	proxy.Cut()
	if admitted, err := l.Allow(ctx, "k", 10, time.Second); err == nil || admitted {
		t.Fatalf("Allow with Redis down = %v, %v; want an error and no admission", admitted, err)
	}
	if _, err := l.Reserve(ctx, "k", 10, 1, time.Second); err == nil {
		t.Fatal("Reserve with Redis down answered no error")
	}
	if err := l.Health(ctx); err == nil {
		t.Fatal("Health with Redis down answered no error")
	}
	proxy.Restore()
	if admitted, err := l.Allow(ctx, "k", 10, time.Second); err != nil || !admitted {
		t.Fatalf("Allow after Redis returned = %v, %v; want admitted", admitted, err)
	}
}
