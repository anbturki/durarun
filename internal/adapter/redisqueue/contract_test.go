package redisqueue_test

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/porttest"
	"github.com/anbturki/durarun/enginetest/porttest/redistest"
	"github.com/anbturki/durarun/internal/adapter/clock"
	"github.com/anbturki/durarun/internal/adapter/redisqueue"
)

const (
	redisDB = 15
	block   = 25 * time.Millisecond
)

func TestQueueContract(t *testing.T) {
	porttest.RunQueueContract(t, func(t *testing.T) porttest.QueueBackend {
		url := redistest.FreshRedis(t, redisDB)
		return func(t *testing.T) domain.QueueAdapter {
			q, err := redisqueue.New(url, clock.New(), slog.New(slog.NewTextHandler(io.Discard, nil)), block)
			if err != nil {
				t.Fatalf("open redis queue: %v", err)
			}
			t.Cleanup(q.Stop)
			return q
		}
	})
}

func TestEnqueueRefusesANamespaceWithANulByte(t *testing.T) {
	url := redistest.FreshRedis(t, redisDB)
	q, err := redisqueue.New(url, clock.New(), slog.New(slog.NewTextHandler(io.Discard, nil)), block)
	if err != nil {
		t.Fatalf("open redis queue: %v", err)
	}
	t.Cleanup(q.Stop)
	q.Enqueue("ns\x00forged", "run-1", time.Now())
	if d := q.Depth(context.Background()); d != 0 {
		t.Fatalf("depth = %d, want 0: a NUL would split the member format", d)
	}
}

func TestNewFailsOnBadURL(t *testing.T) {
	if _, err := redisqueue.New("not-a-redis-url", clock.New(), slog.New(slog.NewTextHandler(io.Discard, nil)), 0); err == nil {
		t.Fatal("expected an error for a malformed redis url")
	}
}
