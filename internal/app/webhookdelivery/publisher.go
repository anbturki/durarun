package webhookdelivery

import (
	"context"
	"log/slog"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/protocol"
)

// Subscribers reports whether a namespace has a workflow an event name triggers.
type Subscribers interface {
	HasEventSubscribers(ctx context.Context, namespaceID, eventName string) (bool, error)
}

// Emitter ingests an engine event at a causal depth: *ingest.Ingestor.
type Emitter interface {
	Emit(ctx context.Context, namespaceID string, req protocol.EventRequest, depth int) error
}

// Publisher sends a webhooks/ event the engine raises as it sends a run event: to the
// endpoints subscribed to it, and into the namespace, under its id as the dedupe id, only
// when a workflow there triggers on it. Best effort: a failure is logged.
type Publisher struct {
	notifier    *Notifier
	subscribers Subscribers
	emitter     Emitter
	log         *slog.Logger
}

func NewPublisher(notifier *Notifier, subscribers Subscribers, emitter Emitter, log *slog.Logger) *Publisher {
	return &Publisher{notifier: notifier, subscribers: subscribers, emitter: emitter, log: log}
}

func (p *Publisher) Send(ctx context.Context, ev domain.WebhookEvent) {
	if err := p.notifier.Notify(ctx, ev); err != nil {
		p.log.Error("webhook event fan-out", "eventId", ev.ID, "event", string(ev.Type), "err", err)
	}
	has, err := p.subscribers.HasEventSubscribers(ctx, ev.NamespaceID, string(ev.Type))
	if err != nil {
		p.log.Error("webhook event subscriber check", "eventId", ev.ID, "event", string(ev.Type), "err", err)
		return
	}
	if !has {
		return
	}
	req := protocol.EventRequest{Name: string(ev.Type), App: ev.App, Data: ev.Data, DedupeID: ev.ID}
	if err := p.emitter.Emit(ctx, ev.NamespaceID, req, 0); err != nil {
		p.log.Error("webhook event emit", "eventId", ev.ID, "event", string(ev.Type), "err", err)
	}
}
