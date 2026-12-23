package httpserver

import (
	"context"
	"net/http"

	"github.com/anbturki/durarun/domain"
)

// NamespaceOf is the namespace inNamespace placed in context from the token-checked
// path; it never reads a body field, so the namespace cannot be spoofed.
func NamespaceOf(r *http.Request) string { return domain.NamespaceFromContext(r.Context()) }

// ownedRun loads a run and reports it not-found when it belongs to another namespace,
// so a wrong-namespace id cannot be read, controlled, or probed for existence. It scopes
// by the namespace in context (set by the auth layer), so every transport shares one guard.
func ownedRun(ctx context.Context, d Deps, id string) (domain.Run, error) {
	run, err := d.Reader.GetRun(ctx, id)
	if err != nil {
		return domain.Run{}, err
	}
	if run.NamespaceID != domain.NamespaceFromContext(ctx) {
		return domain.Run{}, domain.ErrRunNotFound
	}
	return run, nil
}

// ownedEvent reads one recorded event; another namespace's id reads back as not found.
func ownedEvent(ctx context.Context, d Deps, id string) (domain.EventRecord, error) {
	e, err := d.Reader.GetEvent(ctx, id)
	if err != nil {
		return domain.EventRecord{}, err
	}
	if e.NamespaceID != domain.NamespaceFromContext(ctx) {
		return domain.EventRecord{}, domain.ErrEventNotFound
	}
	return e, nil
}

// ownedWebhookDelivery is the by-id namespace guard for the outbound delivery log:
// GetWebhookDelivery is id-only, so a wrong-namespace id reads back as not-found and
// cannot be fetched or probed for existence.
func ownedWebhookDelivery(ctx context.Context, d Deps, id string) (domain.WebhookDelivery, []domain.WebhookDeliveryAttempt, error) {
	delivery, attempts, err := d.Reader.GetWebhookDelivery(ctx, id)
	if err != nil {
		return domain.WebhookDelivery{}, nil, err
	}
	if delivery.NamespaceID != domain.NamespaceFromContext(ctx) {
		return domain.WebhookDelivery{}, nil, domain.ErrWebhookDeliveryNotFound
	}
	return delivery, attempts, nil
}

// ownedWebhookEndpoint fetches one outbound endpoint by id, scoped to the caller's namespace.
func ownedWebhookEndpoint(ctx context.Context, d Deps, id string) (domain.WebhookEndpoint, error) {
	ep, err := d.Reader.GetWebhookEndpoint(ctx, id)
	if err != nil {
		return domain.WebhookEndpoint{}, err
	}
	if ep.NamespaceID != domain.NamespaceFromContext(ctx) {
		return domain.WebhookEndpoint{}, domain.ErrWebhookEndpointNotFound
	}
	return ep, nil
}
