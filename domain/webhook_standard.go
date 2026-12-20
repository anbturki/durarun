package domain

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"regexp"
	"strings"
	"time"
)

// Standard Webhooks symmetric secrets: whsec_ and the base64 of 24 to 64 random bytes
// (https://github.com/standard-webhooks/standard-webhooks/blob/main/spec/standard-webhooks.md,
// "Signature scheme").
const (
	WebhookSecretPrefix   = "whsec_"
	WebhookSecretMinBytes = 24
	WebhookSecretMaxBytes = 64
	WebhookSecretBytes    = 32
)

var ErrWebhookSecretInvalid = errors.New("webhook secret is not whsec_ and the base64 of 24 to 64 bytes")

// WebhookMaxRotationOverlap is the longest a rotated-out secret may keep signing.
const WebhookMaxRotationOverlap = 168 * time.Hour

// WebhookSecretKey is the HMAC key a Standard Webhooks secret carries.
func WebhookSecretKey(secret string) ([]byte, error) {
	encoded, ok := strings.CutPrefix(secret, WebhookSecretPrefix)
	if !ok {
		return nil, ErrWebhookSecretInvalid
	}
	key, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil || len(key) < WebhookSecretMinBytes || len(key) > WebhookSecretMaxBytes {
		return nil, ErrWebhookSecretInvalid
	}
	return key, nil
}

// WebhookDisabledReason is why an endpoint stopped receiving: turned off by a caller, failing
// for longer than the auto-disable window, or answered 410 Gone. Closed set.
type WebhookDisabledReason string

const (
	WebhookDisabledManual  WebhookDisabledReason = "manual"
	WebhookDisabledFailing WebhookDisabledReason = "failing"
	WebhookDisabledGone    WebhookDisabledReason = "gone"
)

var WebhookDisabledReasons = []WebhookDisabledReason{WebhookDisabledManual, WebhookDisabledFailing, WebhookDisabledGone}

func (r WebhookDisabledReason) Valid() bool { return validEnum(r, WebhookDisabledReasons) }

// WebhookEventType is the catalogue event a delivery is sent as,
// the envelope's type.
type WebhookEventType string

// The webhooks/ events only the engine sends: an endpoint it turned off, a delivery that
// used its schedule, and a test send, which goes only to the endpoint it names.
const (
	WebhookEndpointDisabledEvent  WebhookEventType = "webhooks/endpoint.disabled"
	WebhookDeliveryExhaustedEvent WebhookEventType = "webhooks/delivery.exhausted"
	WebhookEndpointTestEvent      WebhookEventType = "webhooks/endpoint.test"
)

// WebhookCustomSend is the type of a ctx.webhook.send delivery: no catalogue event, so no
// endpoint subscribes to it. It is also the envelope type of an endpoint send given none.
const WebhookCustomSend WebhookEventType = "custom"

// WebhookSend is what a ctx.webhook.send step asks for: a registered endpoint of the run's
// namespace, sent a Standard Webhooks envelope of Type and signed with its secret, or the
// older form, Data posted unsigned to URL. DeliveryID is the step's own, so a replay adds none.
type WebhookSend struct {
	DeliveryID string
	EndpointID string
	URL        string
	Type       string
	Data       json.RawMessage
}

// ErrWebhookSendRefused is what every refused send wraps: the step fails with its message.
var ErrWebhookSendRefused = errors.New("webhook send refused")

// WebhookSendTypeMaxLen bounds an endpoint send's type, as an event name is bounded.
const WebhookSendTypeMaxLen = 256

// webhookSendTypePattern is Standard Webhooks' event type ("Event types"): full-stop delimited
// identifiers of [a-zA-Z0-9_]. A catalogue name always holds a "/", so none matches.
var webhookSendTypePattern = regexp.MustCompile(`^[A-Za-z0-9_]+(\.[A-Za-z0-9_]+)*$`)

// ValidWebhookSendType reports a type an endpoint send may carry.
func ValidWebhookSendType(t string) bool {
	return len(t) <= WebhookSendTypeMaxLen && webhookSendTypePattern.MatchString(t)
}

// WebhookEngineEventNames are the webhooks/ events the engine sends itself, held to
// webhookEngineEventNames in the shared closed-sets file; the relay never delivers one.
var WebhookEngineEventNames = []WebhookEventType{
	WebhookEndpointDisabledEvent, WebhookDeliveryExhaustedEvent, WebhookEndpointTestEvent,
}

func (t WebhookEventType) Subscribable() bool {
	return validEnum(t, installedCatalog().WebhookEventTypes)
}

// EngineSent reports a webhooks/ event only the engine sends.
func (t WebhookEventType) EngineSent() bool { return validEnum(t, WebhookEngineEventNames) }

// Delivered reports an event type a delivery may carry: a catalogue event, or one the
// engine sends itself (a test send).
func (t WebhookEventType) Delivered() bool { return t.Subscribable() || t.EngineSent() }

var runOutcomeEventTypes = map[DeliveryEventKind]WebhookEventType{
	EventRunSucceeded: RunSucceededEvent,
	EventRunFailed:    RunFailedEvent,
	EventRunCancelled: RunCancelledEvent,
}

// EventType is the catalogue event a run outcome is delivered as; step progress has none.
func (k DeliveryEventKind) EventType() (WebhookEventType, bool) {
	name, ok := runOutcomeEventTypes[k]
	return name, ok
}

// WebhookEnvelope is the Standard Webhooks payload structure ("Payload structure"): the
// event type, when the event happened, and its data.
type WebhookEnvelope struct {
	Type      string          `json:"type"`
	Timestamp time.Time       `json:"timestamp"`
	Data      json.RawMessage `json:"data"`
}

// NewWebhookEnvelope encodes the envelope of an event of type that happened at.
func NewWebhookEnvelope(eventType WebhookEventType, at time.Time, data any) (json.RawMessage, error) {
	encoded, err := json.Marshal(data)
	if err != nil {
		return nil, err
	}
	return json.Marshal(WebhookEnvelope{Type: string(eventType), Timestamp: at.UTC(), Data: encoded})
}

// WebhookEvent is one catalogue event to send to every endpoint subscribed to it. ID is the
// webhook-id; SubjectID is what the event is about, named in the thin data of an envelope
// over the payload cap; Except is an endpoint never sent it (the one a webhooks/ event is
// about, the loop guard).
type WebhookEvent struct {
	ID          string
	NamespaceID string
	App         string
	Type        WebhookEventType
	Data        json.RawMessage
	SubjectID   string
	SourceRunID string
	At          time.Time
	Except      string
}

// WebhookThinData is the data sent in place of an event's own when its envelope is over the
// payload cap: where to read the event, never a refusal (Standard Webhooks, "Payload size").
type WebhookThinData struct {
	EventID   string `json:"eventId"`
	SubjectID string `json:"subjectId,omitempty"`
	Truncated bool   `json:"truncated"`
}

// WebhookEndpointEventData is the data of webhooks/endpoint.disabled (with Reason) and
// webhooks/endpoint.test, v1.
type WebhookEndpointEventData struct {
	EndpointID string                `json:"endpointId"`
	Reason     WebhookDisabledReason `json:"reason,omitempty"`
}

// WebhookDeliveryExhaustedData is the data of webhooks/delivery.exhausted, v1: the delivery
// whose schedule ran out and the event it carried.
type WebhookDeliveryExhaustedData struct {
	EndpointID string           `json:"endpointId"`
	DeliveryID string           `json:"deliveryId"`
	EventID    string           `json:"eventId"`
	EventType  WebhookEventType `json:"eventType"`
	Attempts   int              `json:"attempts"`
}

// SigningSecrets are the sealed secrets a delivery is signed with: the current one, and the
// one a rotation replaced while its overlap lasts.
func (e WebhookEndpoint) SigningSecrets(now time.Time) [][]byte {
	secrets := [][]byte{e.SecretEnc}
	if len(e.PreviousSecretEnc) > 0 && e.PreviousSecretExpiresAt != nil && now.Before(*e.PreviousSecretExpiresAt) {
		secrets = append(secrets, e.PreviousSecretEnc)
	}
	return secrets
}
