// Package eventbus is an in-process fan-out of ingested events to live
// subscribers (the SSE stream). It is best-effort: a subscriber whose buffer is
// full drops events rather than blocking the publisher, since the durable event
// log is the complete record.
package eventbus

import (
	"sync"

	"github.com/anbturki/durarun/domain"
)

// subscriberBuffer bounds each subscriber's backlog before events drop.
const subscriberBuffer = 32

type Bus struct {
	mu   sync.Mutex
	subs map[chan domain.EventRecord]struct{}
}

var _ domain.EventPublisher = (*Bus)(nil)

func New() *Bus {
	return &Bus{subs: make(map[chan domain.EventRecord]struct{})}
}

// Publish delivers e to every current subscriber without blocking; a full
// subscriber drops the event. It never closes a subscriber channel.
func (b *Bus) Publish(e domain.EventRecord) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for ch := range b.subs {
		select {
		case ch <- e:
		default:
		}
	}
}

// Subscribe registers a subscriber and returns its channel plus an idempotent
// cancel that retires it. cancel and Publish share the mutex, and the channel is
// never closed, so there is no send-on-closed race.
func (b *Bus) Subscribe() (<-chan domain.EventRecord, func()) {
	ch := make(chan domain.EventRecord, subscriberBuffer)
	b.mu.Lock()
	b.subs[ch] = struct{}{}
	b.mu.Unlock()

	var once sync.Once
	return ch, func() {
		once.Do(func() {
			b.mu.Lock()
			delete(b.subs, ch)
			b.mu.Unlock()
		})
	}
}
