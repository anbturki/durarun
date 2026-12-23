// Package webhookdelivery turns webhook intents into signed, retried HTTP POSTs.
// The Notifier enqueues durable delivery rows (one per subscribed endpoint at a
// run's terminal seams, or one per ctx.webhook.send), and the Sweeper drains them
// with the same lease-once guarantee the cron scheduler uses.
package webhookdelivery

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/app/webhookcfg"
	"github.com/anbturki/durarun/protocol"
)

// Enqueuer is the persistence the notifier fans an event out through: it finds the
// endpoints subscribed to the event and enqueues one durable delivery per endpoint.
// The sql store satisfies it.
type Enqueuer interface {
	ListEndpointsForEvent(ctx context.Context, namespaceID, app string, eventType domain.WebhookEventType) ([]domain.WebhookEndpoint, error)
	GetWebhookEndpoint(ctx context.Context, id string) (domain.WebhookEndpoint, error)
	EnqueueWebhookDelivery(ctx context.Context, d domain.WebhookDelivery) (created bool, err error)
}

// NotifierSettings: MaxAttempts is each delivery's attempt budget; an envelope longer than
// MaxPayloadBytes is sent thin, and 0 sends every envelope whole; URLs is the write-time
// URL rule a send to a URL is held to, as an endpoint's URL is.
type NotifierSettings struct {
	MaxAttempts     int
	MaxPayloadBytes int
	URLs            webhookcfg.URLPolicy
}

// Notifier writes delivery rows. It holds no cipher: enqueue only persists intent;
// signing happens in the Sweeper at delivery time.
type Notifier struct {
	store    Enqueuer
	clock    domain.Clock
	log      *slog.Logger
	settings NotifierSettings
}

func NewNotifier(store Enqueuer, clock domain.Clock, log *slog.Logger, settings NotifierSettings) *Notifier {
	settings.MaxAttempts = max(settings.MaxAttempts, 1)
	return &Notifier{store: store, clock: clock, log: log, settings: settings}
}

// NotifyRunTerminal sends the run's outcome event, then workflows/run.finished, to the
// endpoints subscribed to each. Best-effort: a failure is logged and swallowed so a webhook
// never fails the run that triggered it. The deterministic ids make a replayed terminal
// transition idempotent rather than a duplicate. The data is the run event's
// (domain.RunEventData): never the run's output or error text.
func (n *Notifier) NotifyRunTerminal(ctx context.Context, run domain.Run, kind domain.DeliveryEventKind, _ string, failure *protocol.StepError, _ json.RawMessage) {
	outcome, ok := kind.EventType()
	if !ok {
		return
	}
	data, err := runEventData(run, kind, failure)
	if err != nil {
		n.warn("webhook notify: payload", run.ID, err)
		return
	}
	now := n.clock.Now()
	for _, eventType := range []domain.WebhookEventType{outcome, domain.RunFinishedEvent} {
		err := n.Notify(ctx, domain.WebhookEvent{
			ID: runEventID(run.ID, eventType), NamespaceID: run.NamespaceID, App: run.App, Type: eventType,
			Data: data, SubjectID: run.ID, SourceRunID: run.ID, At: now,
		})
		if err != nil {
			n.warn("webhook notify", run.ID, err)
		}
	}
}

// Notify enqueues one delivery of ev per endpoint subscribed to its type, but ev.Except,
// each under a delivery id derived from the event and the endpoint, so sending the same
// event again adds no duplicate. An envelope over the payload cap is sent thin.
func (n *Notifier) Notify(ctx context.Context, ev domain.WebhookEvent) error {
	endpoints, err := n.store.ListEndpointsForEvent(ctx, ev.NamespaceID, ev.App, ev.Type)
	if err != nil {
		return fmt.Errorf("list endpoints: %w", err)
	}
	endpoints = slices.DeleteFunc(endpoints, func(e domain.WebhookEndpoint) bool { return e.ID == ev.Except })
	if len(endpoints) == 0 {
		return nil
	}
	payload, err := n.payload(ev)
	if err != nil {
		return fmt.Errorf("payload: %w", err)
	}
	now := n.clock.Now()
	var failed []error
	for _, e := range endpoints {
		_, err := n.store.EnqueueWebhookDelivery(ctx, domain.WebhookDelivery{
			ID: subscriptionDeliveryID(ev.ID, e.ID), EventID: ev.ID, NamespaceID: ev.NamespaceID, App: ev.App,
			EndpointID: e.ID, URL: e.URL, EventType: ev.Type, SourceRunID: ev.SourceRunID, Payload: payload,
			Status: domain.DeliveryPending, MaxAttempts: n.settings.MaxAttempts, NextAttemptAt: &now,
			CreatedAt: now, UpdatedAt: now,
		})
		if err != nil {
			failed = append(failed, fmt.Errorf("enqueue for endpoint %s: %w", e.ID, err))
		}
	}
	return errors.Join(failed...)
}

func (n *Notifier) payload(ev domain.WebhookEvent) (json.RawMessage, error) {
	full, err := domain.NewWebhookEnvelope(ev.Type, ev.At, ev.Data)
	if err != nil || n.settings.MaxPayloadBytes == 0 || len(full) <= n.settings.MaxPayloadBytes {
		return full, err
	}
	return domain.NewWebhookEnvelope(ev.Type, ev.At, domain.WebhookThinData{EventID: ev.ID, SubjectID: ev.SubjectID, Truncated: true})
}

// EnqueueSend records the delivery of a ctx.webhook.send under the step's deterministic id,
// so a replay finds it already there (created false). A send to an endpoint resolves it in
// the run's namespace and app and builds the envelope here; the sweeper signs it with the
// endpoint's secret. A refusal wraps domain.ErrWebhookSendRefused; any other error is the
// store's, and the caller retries the pass.
func (n *Notifier) EnqueueSend(ctx context.Context, run domain.Run, send domain.WebhookSend) (bool, error) {
	now := n.clock.Now()
	d := domain.WebhookDelivery{
		ID: send.DeliveryID, NamespaceID: run.NamespaceID, App: run.App, URL: send.URL, EventType: domain.WebhookCustomSend,
		SourceRunID: run.ID, Payload: send.Data, Status: domain.DeliveryPending, MaxAttempts: n.settings.MaxAttempts,
		NextAttemptAt: &now, CreatedAt: now, UpdatedAt: now,
	}
	if send.EndpointID != "" {
		ep, payload, err := n.endpointSend(ctx, run, send, now)
		if err != nil {
			return false, err
		}
		d.EndpointID, d.URL, d.Payload = ep.ID, ep.URL, payload
	} else if err := urlSendRefusal(send, n.settings.URLs); err != nil {
		return false, err
	}
	return n.store.EnqueueWebhookDelivery(ctx, d)
}

// urlSendRefusal holds a send to a URL to the rule an endpoint's URL is written under, so a
// workflow cannot reach a receiver an owner could not register.
func urlSendRefusal(send domain.WebhookSend, policy webhookcfg.URLPolicy) error {
	if send.URL == "" {
		return fmt.Errorf("%w: name an endpoint or a URL", domain.ErrWebhookSendRefused)
	}
	if send.Type != "" {
		return fmt.Errorf("%w: a type is sent only to an endpoint", domain.ErrWebhookSendRefused)
	}
	if refusal := webhookcfg.URLRefusalOf(send.URL, policy); refusal != "" {
		return fmt.Errorf("%w: the URL is refused: %s", domain.ErrWebhookSendRefused, refusal)
	}
	return nil
}

func (n *Notifier) endpointSend(ctx context.Context, run domain.Run, send domain.WebhookSend, now time.Time) (domain.WebhookEndpoint, json.RawMessage, error) {
	if send.URL != "" {
		return domain.WebhookEndpoint{}, nil, fmt.Errorf("%w: name an endpoint or a URL, not both", domain.ErrWebhookSendRefused)
	}
	eventType := send.Type
	if eventType == "" {
		eventType = string(domain.WebhookCustomSend)
	}
	if !domain.ValidWebhookSendType(eventType) {
		return domain.WebhookEndpoint{}, nil, fmt.Errorf("%w: a type is full-stop delimited identifiers of letters, digits and _, at most %d characters",
			domain.ErrWebhookSendRefused, domain.WebhookSendTypeMaxLen)
	}
	ep, err := n.store.GetWebhookEndpoint(ctx, send.EndpointID)
	foreign := err == nil && (ep.NamespaceID != run.NamespaceID || (ep.App != "" && ep.App != run.App))
	if errors.Is(err, domain.ErrWebhookEndpointNotFound) || foreign {
		return domain.WebhookEndpoint{}, nil, fmt.Errorf("%w: endpoint not found", domain.ErrWebhookSendRefused)
	}
	if err != nil {
		return domain.WebhookEndpoint{}, nil, fmt.Errorf("resolve endpoint: %w", err)
	}
	data := send.Data
	if len(data) == 0 {
		data = json.RawMessage("null")
	}
	payload, err := domain.NewWebhookEnvelope(domain.WebhookEventType(eventType), now, data)
	if err != nil {
		return domain.WebhookEndpoint{}, nil, fmt.Errorf("%w: data is not JSON", domain.ErrWebhookSendRefused)
	}
	if n.settings.MaxPayloadBytes > 0 && len(payload) > n.settings.MaxPayloadBytes {
		return domain.WebhookEndpoint{}, nil, fmt.Errorf("%w: the envelope is %d bytes, over the %d byte cap",
			domain.ErrWebhookSendRefused, len(payload), n.settings.MaxPayloadBytes)
	}
	return ep, payload, nil
}

func (n *Notifier) warn(msg, runID string, err error) {
	if n.log != nil {
		n.log.Warn(msg, "run", runID, "err", err)
	}
}

func runEventData(run domain.Run, kind domain.DeliveryEventKind, failure *protocol.StepError) (json.RawMessage, error) {
	data := domain.RunEventData{RunID: run.ID, Workflow: run.WorkflowName, App: run.App, Status: runStatusFor(kind)}
	if kind == domain.EventRunFailed && failure != nil {
		data.FailureCode = failure.Code
	}
	return json.Marshal(data)
}

func runStatusFor(kind domain.DeliveryEventKind) string {
	switch kind {
	case domain.EventRunSucceeded:
		return string(domain.RunSucceeded)
	case domain.EventRunCancelled:
		return string(domain.RunCancelled)
	default:
		return string(domain.RunFailed)
	}
}

// runEventID is the webhook-id of a run's event: the same for every endpoint and every
// attempt, so a receiver dedupes on it (Standard Webhooks, "Webhook headers").
func runEventID(runID string, eventType domain.WebhookEventType) string {
	sum := sha256.Sum256(fmt.Appendf(nil, "event\x00%s\x00%s", runID, eventType))
	return hex.EncodeToString(sum[:16])
}

// subscriptionDeliveryID is the stable id of the delivery an (event, endpoint) pair
// produces, so sending an event again resolves to the same row.
func subscriptionDeliveryID(eventID, endpointID string) string {
	sum := sha256.Sum256(fmt.Appendf(nil, "delivery\x00%s\x00%s", eventID, endpointID))
	return hex.EncodeToString(sum[:16])
}
