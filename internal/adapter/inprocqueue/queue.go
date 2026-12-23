// Package inprocqueue is an in-process implementation of domain.Queue.
package inprocqueue

import (
	"container/heap"
	"context"
	"slices"
	"sync"
	"time"

	"github.com/anbturki/durarun/domain"
)

type item struct {
	runID    string
	runAfter time.Time
}

var _ domain.QueueAdapter = (*Queue)(nil)

// Queue keeps one min-heap per namespace and hands due runs out round robin across the
// namespaces with due work, so one namespace's backlog never
// holds back another's due run. The ready channel is unbuffered: a run leaves its heap
// only when a reader takes it, so the rotation decides the order a reader sees.
type Queue struct {
	mu    sync.Mutex
	heaps map[string]*pqueue
	order []string
	// last is the namespace served most recently and next the position after it: the
	// rotation resumes after last while it is listed, else at next, so neither a
	// namespace that joins meanwhile nor one that empties and refills loses its place.
	last   string
	next   int
	size   int
	ready  chan domain.ReadyRun
	kick   chan struct{}
	done   chan struct{}
	closed bool
}

func New() *Queue {
	q := &Queue{
		heaps: map[string]*pqueue{},
		ready: make(chan domain.ReadyRun),
		kick:  make(chan struct{}, 1),
		done:  make(chan struct{}),
	}
	go q.loop()
	return q
}

func (q *Queue) Enqueue(namespaceID, runID string, runAfter time.Time) {
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return
	}
	h, known := q.heaps[namespaceID]
	if !known {
		h = &pqueue{}
		q.heaps[namespaceID] = h
		q.order = append(q.order, namespaceID)
	}
	heap.Push(h, item{runID: runID, runAfter: runAfter})
	q.size++
	q.mu.Unlock()
	select {
	case q.kick <- struct{}{}:
	default:
	}
}

func (q *Queue) Ready() <-chan domain.ReadyRun { return q.ready }

func (q *Queue) Capabilities() []domain.QueueCapability { return nil }

func (q *Queue) Health(context.Context) error { return nil }

// Depth is the number of runs currently scheduled (the metrics queue-depth
// gauge). ctx is unused: the in-process heap read never blocks.
func (q *Queue) Depth(context.Context) int64 {
	q.mu.Lock()
	defer q.mu.Unlock()
	return int64(q.size)
}

func (q *Queue) Stop() {
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return
	}
	q.closed = true
	q.mu.Unlock()
	close(q.done)
}

const idleWait = time.Hour

func (q *Queue) loop() {
	timer := time.NewTimer(idleWait)
	timer.Stop()
	defer timer.Stop()

	for {
		wait := q.untilNextDue()
		if wait <= 0 {
			if !q.drainDue() {
				close(q.ready)
				return
			}
			continue
		}

		timer.Reset(wait)
		select {
		case <-q.done:
			close(q.ready)
			return
		case <-q.kick:
			timer.Stop()
		case <-timer.C:
		}
	}
}

// untilNextDue is the wait until the earliest run of any namespace falls due.
func (q *Queue) untilNextDue() time.Duration {
	q.mu.Lock()
	defer q.mu.Unlock()
	wait := idleWait
	for _, h := range q.heaps {
		wait = min(wait, time.Until((*h)[0].runAfter))
	}
	return wait
}

// drainDue hands out due runs one namespace turn at a time until none is due; false
// when the queue stopped meanwhile.
func (q *Queue) drainDue() bool {
	for {
		run, due := q.popDue(time.Now())
		if !due {
			return true
		}
		select {
		case q.ready <- run:
		case <-q.done:
			return false
		}
	}
}

// popDue takes the head of the next namespace in the rotation whose head is due.
func (q *Queue) popDue(now time.Time) (domain.ReadyRun, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	start := q.next
	if served := slices.Index(q.order, q.last); served >= 0 {
		start = served + 1
	}
	for i := range q.order {
		at := (start + i) % len(q.order)
		namespace := q.order[at]
		h := q.heaps[namespace]
		if (*h)[0].runAfter.After(now) {
			continue
		}
		it := heap.Pop(h).(item)
		q.size--
		q.last = namespace
		q.next = at + 1
		if h.Len() == 0 {
			delete(q.heaps, namespace)
			q.order = slices.Delete(q.order, at, at+1)
			q.next = at
		}
		return domain.ReadyRun{NamespaceID: namespace, RunID: it.runID}, true
	}
	return domain.ReadyRun{}, false
}

// pqueue is a min-heap of items by runAfter.
type pqueue []item

func (p pqueue) Len() int           { return len(p) }
func (p pqueue) Less(i, j int) bool { return p[i].runAfter.Before(p[j].runAfter) }
func (p pqueue) Swap(i, j int)      { p[i], p[j] = p[j], p[i] }
func (p *pqueue) Push(x any)        { *p = append(*p, x.(item)) }
func (p *pqueue) Pop() any {
	old := *p
	n := len(old)
	it := old[n-1]
	*p = old[:n-1]
	return it
}
