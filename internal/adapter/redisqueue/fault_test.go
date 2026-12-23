package redisqueue_test

import (
	"context"
	"io"
	"log/slog"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/anbturki/durarun/enginetest/porttest/redistest"
	"github.com/anbturki/durarun/enginetest/testfault"
	"github.com/anbturki/durarun/internal/adapter/clock"
	"github.com/anbturki/durarun/internal/adapter/redisqueue"
)

const (
	faultDB      = 11
	faultSettle  = 10 * time.Second
	faultNS      = "ns-a"
	strandedRun  = "run-stranded"
	scheduledRun = "run-scheduled"
)

// behindProxy answers the Redis URL rewritten to a fault proxy in front of it.
func behindProxy(t *testing.T, raw string) (string, *testfault.Proxy) {
	t.Helper()
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	proxy := testfault.Start(t, u.Host)
	u.Host = proxy.Addr()
	return u.String(), proxy
}

// resyncRecorder stands in for the store's re-enqueue: each call enqueues the runs the
// store would hold and counts itself.
type resyncRecorder struct {
	calls atomic.Int32
	runs  []string
	queue *redisqueue.Queue
}

func (r *resyncRecorder) resync(context.Context) error {
	r.calls.Add(1)
	for _, run := range r.runs {
		r.queue.Enqueue(faultNS, run, time.Now())
	}
	return nil
}

func openFaultQueue(t *testing.T, raw string, runs ...string) (*redisqueue.Queue, *resyncRecorder) {
	t.Helper()
	q, err := redisqueue.New(raw, clock.New(), slog.New(slog.NewTextHandler(io.Discard, nil)), block)
	if err != nil {
		t.Fatalf("open redis queue: %v", err)
	}
	t.Cleanup(q.Stop)
	rec := &resyncRecorder{runs: runs, queue: q}
	q.SetResync(rec.resync)
	return q, rec
}

func awaitRun(t *testing.T, q *redisqueue.Queue, runID string) {
	t.Helper()
	deadline := time.After(faultSettle)
	for {
		select {
		case got := <-q.Ready():
			if got.RunID == runID {
				return
			}
		case <-deadline:
			t.Fatalf("%s never became ready", runID)
		}
	}
}

// A run enqueued while Redis is unreachable is lost from Redis; once Redis answers again
// the queue asks the store to re-enqueue, so the run is driven without an engine restart.
func TestARunEnqueuedDuringAnOutageIsResyncedWhenRedisReturns(t *testing.T) {
	raw, proxy := behindProxy(t, redistest.FreshRedis(t, faultDB))
	q, rec := openFaultQueue(t, raw, strandedRun)
	proxy.Cut()
	q.Enqueue(faultNS, strandedRun, time.Now())
	time.Sleep(10 * block)
	if rec.calls.Load() != 0 {
		t.Fatal("resynced while Redis was still unreachable")
	}
	proxy.Restore()
	awaitRun(t, q, strandedRun)
	if rec.calls.Load() == 0 {
		t.Fatal("the run came back without a resync")
	}
}

// Redis restarted without persistence (or flushed) loses every scheduled wake; the queue
// notices its marker is gone and resyncs from the store.
func TestALostDatasetIsResynced(t *testing.T) {
	raw := redistest.FreshRedis(t, faultDB)
	q, rec := openFaultQueue(t, raw, scheduledRun)
	q.Enqueue(faultNS, scheduledRun, time.Now().Add(time.Hour))
	opts, err := redis.ParseURL(raw)
	if err != nil {
		t.Fatal(err)
	}
	rdb := redis.NewClient(opts)
	t.Cleanup(func() { _ = rdb.Close() })
	if err := rdb.FlushDB(context.Background()).Err(); err != nil {
		t.Fatal(err)
	}
	awaitRun(t, q, scheduledRun)
	if rec.calls.Load() != 1 {
		t.Fatalf("resyncs = %d, want 1 for one lost dataset", rec.calls.Load())
	}
}

// A healthy Redis never triggers a resync: the store is read only after a loss.
func TestAHealthyQueueNeverResyncs(t *testing.T) {
	q, rec := openFaultQueue(t, redistest.FreshRedis(t, faultDB))
	q.Enqueue(faultNS, "run-1", time.Now())
	awaitRun(t, q, "run-1")
	time.Sleep(10 * block)
	if rec.calls.Load() != 0 {
		t.Fatalf("resyncs = %d on a healthy Redis, want 0", rec.calls.Load())
	}
}
