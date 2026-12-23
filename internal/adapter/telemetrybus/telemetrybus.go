// Package telemetrybus is an in-process, best-effort fan-out of committed timeline
// frames to live stream subscribers: a full subscriber drops frames rather than
// blocking the publisher.
package telemetrybus

import (
	"context"
	"sync"

	"github.com/anbturki/durarun/domain"
)

// subscriberBuffer bounds each subscriber's backlog before frames drop.
const subscriberBuffer = 64

type Bus struct {
	mu   sync.Mutex
	subs map[chan domain.TelemetryFrame]struct{}
}

var _ domain.TelemetryAdapter = (*Bus)(nil)

func New() *Bus {
	return &Bus{subs: make(map[chan domain.TelemetryFrame]struct{})}
}

func (b *Bus) Capabilities() []domain.TelemetryCapability { return nil }

func (b *Bus) Health(context.Context) error { return nil }

func (b *Bus) Close() error { return nil }

// PublishTimeline delivers f to every current subscriber without blocking; a full
// subscriber drops the frame. It never closes a subscriber channel.
func (b *Bus) PublishTimeline(f domain.TelemetryFrame) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for ch := range b.subs {
		select {
		case ch <- f:
		default:
		}
	}
}

// SubscribeTimeline registers a subscriber and returns its channel plus an idempotent
// cancel that retires it. cancel and PublishTimeline share the mutex, and the channel
// is never closed, so there is no send-on-closed race.
func (b *Bus) SubscribeTimeline() (<-chan domain.TelemetryFrame, func()) {
	ch := make(chan domain.TelemetryFrame, subscriberBuffer)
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
