// Package redisqueue is a Redis-backed implementation of domain.Queue that hands due runs
// out round robin across namespaces, one rotation shared by every
// engine on the backend.
package redisqueue

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/redact"

	"github.com/redis/go-redis/v9"
)

const (
	runsKey   = "duraton:queue:runs"
	indexKey  = "duraton:queue:index"
	headsKey  = "duraton:queue:heads"
	cursorKey = "duraton:queue:cursor"
	signalKey = "duraton:queue:signal"
	// epochKey marks a dataset this queue has written to: gone means Redis lost its data
	// (a restart without persistence, a flush, a failover to an empty replica).
	epochKey = "duraton:queue:epoch"
	// dueDigits pads a due time in milliseconds so the lexicographic order of members
	// within one namespace is their due order.
	dueDigits    = 15
	defaultBlock = time.Second
	// minWake floors the BRPOP wake timeout: Redis blocking pops take a whole-second
	// timeout, so go-redis truncates a sub-second value to 1s (and logs a warning per
	// call). Sub-second due delivery is precise anyway - it rides the Go timer, not BRPOP.
	minWake        = time.Second
	connectTimeout = 5 * time.Second
	// poppedFields is the pop script's answer: namespace, run id.
	poppedFields = 2
	opTimeout    = 5 * time.Second
)

type Queue struct {
	rdb      *redis.Client
	clock    domain.Clock
	log      *slog.Logger
	block    time.Duration
	ready    chan domain.ReadyRun
	signal   chan struct{}
	ctx      context.Context
	cancel   context.CancelFunc
	wg       sync.WaitGroup
	stopOnce sync.Once
	resync   atomic.Pointer[func(context.Context) error]
	// stale is set when an enqueue or a pop failed, or the dataset was lost: Redis may
	// miss runs the store holds until a resync succeeds.
	stale atomic.Bool
}

var (
	_ domain.QueueAdapter  = (*Queue)(nil)
	_ domain.QueueResyncer = (*Queue)(nil)
)

// New creates a Queue. block caps how long the drain loop waits before it re-checks the
// schedule (the missed-signal safety net); block <= 0 selects the default. An Enqueue
// signals the loop over Redis, so a due item leaves on the next wake rather than the
// next timeout, and near-future items are delivered on a precise timer, not on a poll.
func New(url string, clock domain.Clock, log *slog.Logger, block time.Duration) (*Queue, error) {
	opts, err := redis.ParseURL(url)
	if err != nil {
		return nil, fmt.Errorf("parse redis url: %w", redact.Err(url, err))
	}
	if block <= 0 {
		block = defaultBlock
	}
	rdb := redis.NewClient(opts)
	pingCtx, cancelPing := context.WithTimeout(context.Background(), connectTimeout)
	defer cancelPing()
	if err := rdb.Ping(pingCtx).Err(); err != nil {
		_ = rdb.Close()
		return nil, fmt.Errorf("ping redis: %w", redact.Err(url, err))
	}
	if err := rdb.Set(pingCtx, epochKey, 1, 0).Err(); err != nil {
		_ = rdb.Close()
		return nil, fmt.Errorf("mark redis queue: %w", redact.Err(url, err))
	}

	ctx, cancel := context.WithCancel(context.Background())
	q := &Queue{
		rdb:    rdb,
		clock:  clock,
		log:    log,
		block:  block,
		ready:  make(chan domain.ReadyRun),
		signal: make(chan struct{}, 1),
		ctx:    ctx,
		cancel: cancel,
	}
	q.wg.Add(2)
	go q.loop()
	go q.signalWatch()
	return q, nil
}

// Enqueue never lets a later wake overwrite an earlier pending one, and signals the
// drain loop (the signal list is bounded to one element) so a due run is delivered on
// the next blocking wake rather than the next timeout.
func (q *Queue) Enqueue(namespaceID, runID string, runAfter time.Time) {
	if strings.ContainsRune(namespaceID, 0) {
		q.log.Error("redis enqueue: namespace holds a NUL byte", "runId", runID)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), opTimeout)
	defer cancel()
	due := fmt.Sprintf("%0*d", dueDigits, max(runAfter.UnixMilli(), 0))
	keys := []string{runsKey, indexKey, headsKey, signalKey}
	if err := enqueueScript.Run(ctx, q.rdb, keys, namespaceID, due, runID).Err(); err != nil {
		q.stale.Store(true)
		q.log.Error("redis enqueue", "runId", runID, "err", err)
	}
}

// SetResync names the store's re-enqueue of every incomplete run; the drain loop runs it
// once Redis answers again after a failed call, or after the dataset was lost.
func (q *Queue) SetResync(resync func(context.Context) error) { q.resync.Store(&resync) }

// heal resyncs a stale queue, or one whose dataset is gone, and leaves it stale when the
// resync fails so the next wake tries again.
func (q *Queue) heal() {
	ctx, cancel := context.WithTimeout(q.ctx, opTimeout)
	defer cancel()
	marked, err := q.rdb.Exists(ctx, epochKey).Result()
	if err != nil {
		q.stale.Store(true)
		return
	}
	if marked == 1 && !q.stale.Load() {
		return
	}
	resync := q.resync.Load()
	if resync == nil {
		return
	}
	q.stale.Store(false)
	if err := q.rdb.Set(ctx, epochKey, 1, 0).Err(); err != nil {
		q.stale.Store(true)
		return
	}
	q.log.Warn("redis queue resync", "datasetLost", marked == 0)
	if err := (*resync)(q.ctx); err != nil {
		q.stale.Store(true)
		q.log.Error("redis queue resync", "err", err)
	}
}

func (q *Queue) Ready() <-chan domain.ReadyRun { return q.ready }

// Depth is the count of runs currently scheduled (the metrics queue-depth gauge):
// every namespace's runs, due and not-yet-due alike. A read error reports 0 so the gauge
// degrades rather than wedging collection.
func (q *Queue) Depth(ctx context.Context) int64 {
	n, err := q.rdb.ZCard(ctx, runsKey).Result()
	if err != nil {
		q.log.Error("redis queue depth", "err", err)
		return 0
	}
	return n
}

func (q *Queue) Capabilities() []domain.QueueCapability {
	return []domain.QueueCapability{domain.QueueCapabilityCrossEngine}
}

func (q *Queue) Health(ctx context.Context) error { return q.rdb.Ping(ctx).Err() }

func (q *Queue) Stop() {
	q.stopOnce.Do(func() {
		q.cancel()
		// Close the client before waiting: a blocking BRPOP does not abort on context
		// cancellation, so closing its connection is what unblocks the signal watcher.
		// wg.Wait then guarantees no goroutine sends on ready before it is closed.
		_ = q.rdb.Close()
		q.wg.Wait()
		close(q.ready)
	})
}

func (q *Queue) loop() {
	defer q.wg.Done()
	timer := time.NewTimer(time.Hour)
	if !timer.Stop() {
		<-timer.C
	}
	defer timer.Stop()
	for {
		if q.ctx.Err() != nil {
			return
		}
		run, err := q.popDue()
		if err == nil {
			if q.stale.Load() {
				q.heal()
			}
			select {
			case q.ready <- run:
				continue
			case <-q.ctx.Done():
				return
			}
		}
		wait := q.block
		if errors.Is(err, redis.Nil) {
			q.heal()
			wait = q.nextWait()
		} else if q.ctx.Err() == nil {
			q.stale.Store(true)
			q.log.Error("redis due poll", "err", err)
		}
		timer.Reset(wait)
		select {
		case <-q.ctx.Done():
			if !timer.Stop() {
				<-timer.C
			}
			return
		case <-q.signal:
			if !timer.Stop() {
				<-timer.C
			}
		case <-timer.C:
		}
	}
}

// signalWatch turns each Enqueue's Redis signal into a loop wake, so a due item leaves
// the moment it is enqueued (on any engine) rather than on the next timer tick. The
// BRPOP timeout doubles as the missed-signal safety net: it fires a wake at least every
// wake interval even if no signal arrives. A transient error backs off to avoid a hot loop.
func (q *Queue) signalWatch() {
	defer q.wg.Done()
	wake := q.block
	if wake < minWake {
		wake = minWake
	}
	for {
		if q.ctx.Err() != nil {
			return
		}
		_, err := q.rdb.BRPop(q.ctx, wake, signalKey).Result()
		if q.ctx.Err() != nil {
			return
		}
		if err != nil && !errors.Is(err, redis.Nil) {
			q.log.Error("redis queue signal", "err", err)
			select {
			case <-q.ctx.Done():
				return
			case <-time.After(wake):
			}
		}
		select {
		case q.signal <- struct{}{}:
		default:
		}
	}
}

// nextWait is how long the loop waits before its next drain: zero when the earliest
// scheduled item is already due, the time until it comes due otherwise, capped at block
// so a lost signal still re-checks within one interval. An empty or unreadable set waits
// the full block. The wait feeds a Go timer, so sub-second delays stay precise.
func (q *Queue) nextWait() time.Duration {
	ctx, cancel := context.WithTimeout(q.ctx, opTimeout)
	defer cancel()
	zs, err := q.rdb.ZRangeWithScores(ctx, headsKey, 0, 0).Result()
	if err != nil || len(zs) == 0 {
		return q.block
	}
	wait := time.UnixMilli(int64(zs[0].Score)).Sub(q.clock.Now())
	switch {
	case wait <= 0:
		return 0
	case wait > q.block:
		return q.block
	default:
		return wait
	}
}

// popDue takes one due run, the next in the namespace rotation, only once the previous
// one was handed over: a run taken ahead of its reader would keep its place even after
// another namespace's run fell due. redis.Nil when nothing is due.
func (q *Queue) popDue() (domain.ReadyRun, error) {
	ctx, cancel := context.WithTimeout(q.ctx, opTimeout)
	defer cancel()
	keys := []string{runsKey, indexKey, headsKey, cursorKey}
	popped, err := popScript.Run(ctx, q.rdb, keys, q.clock.Now().UnixMilli()).StringSlice()
	if err != nil {
		return domain.ReadyRun{}, err
	}
	if len(popped) != poppedFields {
		return domain.ReadyRun{}, fmt.Errorf("redis due pop answered %d fields, want %d", len(popped), poppedFields)
	}
	return domain.ReadyRun{NamespaceID: popped[0], RunID: popped[1]}, nil
}
