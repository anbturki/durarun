package scheduler

import (
	"sync"
	"time"

	"github.com/anbturki/durarun/domain"
)

// fakeQueue feeds run ids on a channel the test controls and records Enqueues.
type fakeQueue struct {
	ready      chan domain.ReadyRun
	mu         sync.Mutex
	enqueued   []string
	namespaces []string
}

func newFakeQueue() *fakeQueue { return &fakeQueue{ready: make(chan domain.ReadyRun, 8)} }

func (q *fakeQueue) Enqueue(namespaceID, runID string, _ time.Time) {
	q.mu.Lock()
	q.enqueued = append(q.enqueued, runID)
	q.namespaces = append(q.namespaces, namespaceID)
	q.mu.Unlock()
}
func (q *fakeQueue) Ready() <-chan domain.ReadyRun { return q.ready }
func (q *fakeQueue) Stop()                         { close(q.ready) }
func (q *fakeQueue) enqueues() []string {
	q.mu.Lock()
	defer q.mu.Unlock()
	return append([]string(nil), q.enqueued...)
}
