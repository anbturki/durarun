package domain

import (
	"encoding/json"
	"slices"
	"time"
)

// WebhookDirection is closed: a new direction adds a constant here and to WebhookDirections.
type WebhookDirection string

const (
	WebhookInbound  WebhookDirection = "inbound"
	WebhookOutbound WebhookDirection = "outbound"
)

var WebhookDirections = []WebhookDirection{WebhookInbound, WebhookOutbound}

func (d WebhookDirection) Valid() bool { return validEnum(d, WebhookDirections) }

// SigningScheme names how a webhook payload is signed/verified. hmac_sha256 is the
// default (the engine's X-Duraton-Signature); provider presets add constants here
// and one verifier registry entry, without changing call sites.
type SigningScheme string

const (
	SchemeHMACSHA256       SigningScheme = "hmac_sha256"
	SchemeStripe           SigningScheme = "stripe"
	SchemeGitHub           SigningScheme = "github"
	SchemeStandardWebhooks SigningScheme = "standard_webhooks"
)

var SigningSchemes = []SigningScheme{
	SchemeHMACSHA256, SchemeStripe, SchemeGitHub, SchemeStandardWebhooks,
}

func (s SigningScheme) Valid() bool { return validEnum(s, SigningSchemes) }

// WebhookVerifyReason classifies why an inbound webhook failed signature verification.
// It is a stable, non-sensitive vocabulary safe to return to the sender so they can
// self-diagnose a rejected delivery (a missing header, clock skew, or a genuine
// mismatch) without the response revealing anything about the secret or the computed
// signature. Closed set: a new reason adds a constant here and to WebhookVerifyReasons.
type WebhookVerifyReason string

const (
	ReasonMissingSignature     WebhookVerifyReason = "missing_signature"
	ReasonMalformedSignature   WebhookVerifyReason = "malformed_signature"
	ReasonTimestampOutOfWindow WebhookVerifyReason = "timestamp_out_of_tolerance"
	ReasonSignatureMismatch    WebhookVerifyReason = "signature_mismatch"
	ReasonUnsupportedScheme    WebhookVerifyReason = "unsupported_scheme"
	ReasonVerificationFailed   WebhookVerifyReason = "verification_failed"
)

var WebhookVerifyReasons = []WebhookVerifyReason{
	ReasonMissingSignature, ReasonMalformedSignature, ReasonTimestampOutOfWindow,
	ReasonSignatureMismatch, ReasonUnsupportedScheme, ReasonVerificationFailed,
}

func (r WebhookVerifyReason) Valid() bool { return validEnum(r, WebhookVerifyReasons) }

// WebhookVerifyError pairs a scheme verifier's failure with a classified, non-sensitive
// Reason. The underlying scheme error is kept for server-side logging via Unwrap; only
// Reason is safe to return to the sender.
type WebhookVerifyError struct {
	Reason WebhookVerifyReason
	Err    error
}

func (e WebhookVerifyError) Error() string {
	if e.Err == nil {
		return string(e.Reason)
	}
	return string(e.Reason) + ": " + e.Err.Error()
}

func (e WebhookVerifyError) Unwrap() error { return e.Err }

// DeliveryStatus is the lifecycle of one outbound delivery. pending/delivering are
// transient (delivering is leased, in flight); succeeded/exhausted/dead are terminal.
// failed is non-terminal: an attempt failed but retries remain, so the row returns to
// pending with a backoff next_attempt_at. dead is a non-retryable response (stop now,
// distinct from exhausting the attempt budget).
type DeliveryStatus string

const (
	DeliveryPending    DeliveryStatus = "pending"
	DeliveryDelivering DeliveryStatus = "delivering"
	DeliverySucceeded  DeliveryStatus = "succeeded"
	DeliveryFailed     DeliveryStatus = "failed"
	DeliveryExhausted  DeliveryStatus = "exhausted"
	DeliveryDead       DeliveryStatus = "dead"
)

var DeliveryStatuses = []DeliveryStatus{
	DeliveryPending, DeliveryDelivering, DeliverySucceeded, DeliveryFailed, DeliveryExhausted, DeliveryDead,
}

// TerminalDeliveryStatuses is the settled subset: a delivery here will never be
// attempted again, so retention may purge it. pending/delivering/failed are still
// live (awaiting a first attempt, leased, or awaiting a retry) and are left alone.
var TerminalDeliveryStatuses = []DeliveryStatus{
	DeliverySucceeded, DeliveryExhausted, DeliveryDead,
}

func (s DeliveryStatus) Valid() bool { return validEnum(s, DeliveryStatuses) }

// AttemptOutcome records how a single delivery attempt resolved, finer-grained than
// the delivery status it drives.
type AttemptOutcome string

const (
	AttemptSucceeded       AttemptOutcome = "succeeded"
	AttemptHTTPError       AttemptOutcome = "http_error"
	AttemptTimeout         AttemptOutcome = "timeout"
	AttemptConnectionError AttemptOutcome = "connection_error"
	AttemptSkipped         AttemptOutcome = "skipped"
)

var AttemptOutcomes = []AttemptOutcome{
	AttemptSucceeded, AttemptHTTPError, AttemptTimeout, AttemptConnectionError, AttemptSkipped,
}

func (o AttemptOutcome) Valid() bool { return validEnum(o, AttemptOutcomes) }

// DeliveryEventKind is the run or step lifecycle transition the orchestrator reports at a
// terminal seam; only the run outcomes have a catalogue event (EventType) and are delivered.
type DeliveryEventKind string

const (
	EventRunSucceeded  DeliveryEventKind = "run.succeeded"
	EventRunFailed     DeliveryEventKind = "run.failed"
	EventRunCancelled  DeliveryEventKind = "run.cancelled"
	EventStepSucceeded DeliveryEventKind = "step.succeeded"
	EventStepFailed    DeliveryEventKind = "step.failed"
	EventStepSkipped   DeliveryEventKind = "step.skipped"
)

var DeliveryEventKinds = []DeliveryEventKind{
	EventRunSucceeded, EventRunFailed, EventRunCancelled,
	EventStepSucceeded, EventStepFailed, EventStepSkipped,
}

func (k DeliveryEventKind) Valid() bool { return validEnum(k, DeliveryEventKinds) }

func validEnum[T comparable](v T, set []T) bool {
	for _, x := range set {
		if v == x {
			return true
		}
	}
	return false
}

// WebhookSource maps a verified inbound POST to /webhooks/{Token} onto a duraton
// event. Token is the capability URL segment (globally unique, issued with entropy);
// SecretEnc is the verification secret sealed at rest.
type WebhookSource struct {
	ID          string
	NamespaceID string
	Name        string
	App         string
	Token       string
	EventName   string
	TargetApp   string
	Scheme      SigningScheme
	SecretEnc   []byte
	Enabled     bool
	// DedupeKey is an optional dotted field path (like a flow-control key). When set, an
	// inbound post is deduped within DedupePeriod on the value at that path, so a provider's
	// redelivery of the same event id emits at most once. Empty disables inbound dedupe.
	// DedupePeriod is the dedupe window; a non-positive value falls back to DefaultDedupeWindow.
	DedupeKey    string
	DedupePeriod time.Duration
	CreatedAt    time.Time
	UpdatedAt    time.Time
}

// WebhookEndpoint subscribes a URL to outbound delivery for a set of catalogue events.
// An empty App subscribes to every app's runs in the namespace; a set App narrows to one.
// PreviousSecretEnc is the secret a rotation replaced, still signing until
// PreviousSecretExpiresAt. FailingSince is the first failed attempt since the last
// success, nil while healthy.
type WebhookEndpoint struct {
	ID                      string
	NamespaceID             string
	Name                    string
	App                     string
	URL                     string
	Scheme                  SigningScheme
	SecretEnc               []byte
	PreviousSecretEnc       []byte
	PreviousSecretExpiresAt *time.Time
	EventTypes              []WebhookEventType
	Enabled                 bool
	DisabledReason          WebhookDisabledReason
	FailingSince            *time.Time
	Throttle                WebhookThrottle
	CreatedAt               time.Time
	UpdatedAt               time.Time
}

// Subscribes reports whether the endpoint delivers an event of type in app; an event with
// no app (a relayed embedder event) reaches only an endpoint scoped to no app.
func (e WebhookEndpoint) Subscribes(app string, eventType WebhookEventType) bool {
	if !e.Enabled || (e.App != "" && e.App != app) {
		return false
	}
	return slices.Contains(e.EventTypes, eventType)
}

// WebhookDelivery is one outbound delivery intent. EndpointID is "" for a
// ctx.webhook.send (no subscription). EventID is the webhook-id the receiver dedupes on:
// one per event, the same for every endpoint and every attempt; "" reads as ID.
// NextAttemptAt is the cursor the sweeper polls; LeaseOwner/LeaseExpiresAt guard a
// single sweeper per in-flight attempt.
type WebhookDelivery struct {
	ID             string
	EventID        string
	NamespaceID    string
	App            string
	EndpointID     string
	URL            string
	EventType      WebhookEventType
	SourceRunID    string
	Payload        json.RawMessage
	Status         DeliveryStatus
	Attempts       int
	MaxAttempts    int
	NextAttemptAt  *time.Time
	LeaseOwner     string
	LeaseExpiresAt *time.Time
	CreatedAt      time.Time
	UpdatedAt      time.Time
	// LastStatusCode is the HTTP code of the most recent attempt, populated only by the
	// delivery-list read so a row can show its last response without loading attempts.
	// 0 means no attempt has recorded a code yet (queued, or transport-only failures).
	LastStatusCode int
}

// WebhookEndpointStats is the rolled-up delivery health for one endpoint over a window,
// derived from the outbound delivery log (there is no stored health field). Sources
// have no equivalent: inbound posts become events with no source linkage to count.
type WebhookEndpointStats struct {
	EndpointID   string
	Delivered    int
	Succeeded    int
	Failed       int
	LastDelivery *time.Time
}

// WebhookDeliveryAttempt is one append-only record of a single POST. RequestHeaders
// is the exact header set sent (Content-Type, User-Agent and the Standard Webhooks
// webhook-id, webhook-timestamp and webhook-signature); ResponseHeaders is what the source returned, or
// nil when the attempt never got a response (transport failure or unsignable).
type WebhookDeliveryAttempt struct {
	ID              string
	DeliveryID      string
	NamespaceID     string
	Attempt         int
	Outcome         AttemptOutcome
	StatusCode      int
	ResponseSnippet string
	Error           string
	DurationMs      int
	RequestHeaders  map[string]string
	ResponseHeaders map[string]string
	CreatedAt       time.Time
	// RequestBytes is the body of a request the attempt sent, 0 when it sent none; it is
	// counted as usage, not stored.
	RequestBytes int
}

// ClaimWebhookDeliveriesInput leases at most Limit due deliveries to Owner until Now+Lease,
// taking them in turn across namespaces and leaving no endpoint more than
// EndpointConcurrency in flight.
type ClaimWebhookDeliveriesInput struct {
	Owner               string
	Lease               time.Duration
	Now                 time.Time
	Limit               int
	EndpointConcurrency int
}

// ListWebhookDeliveriesOptions filters the delivery log within one namespace, newest-first.
// CursorCreatedAt/CursorID are the keyset seek position (the last row of the prior
// page); a zero CursorCreatedAt means the first page.
type ListWebhookDeliveriesOptions struct {
	NamespaceID     string
	Status          DeliveryStatus
	App             string
	EndpointID      string
	EventType       WebhookEventType
	Limit           int
	CursorCreatedAt time.Time
	CursorID        string
}

// WebhookSourceDeliveryStatus is the admission outcome of one inbound POST to a source's
// receive URL. ingested = verified and emitted as an event; deduped = verified but dropped
// by the source's dedupe key. The rest are rejections: unauthorized (the signature did not
// verify - FailureReason carries which check failed), invalid (verified but the body was
// not JSON), too_large (body over the size limit), misconfigured (the source's stored
// secret could not be decrypted). Closed set: a new outcome adds a constant here and to
// WebhookSourceDeliveryStatuses.
type WebhookSourceDeliveryStatus string

const (
	SourceDeliveryIngested      WebhookSourceDeliveryStatus = "ingested"
	SourceDeliveryDeduped       WebhookSourceDeliveryStatus = "deduped"
	SourceDeliveryUnauthorized  WebhookSourceDeliveryStatus = "unauthorized"
	SourceDeliveryInvalid       WebhookSourceDeliveryStatus = "invalid"
	SourceDeliveryTooLarge      WebhookSourceDeliveryStatus = "too_large"
	SourceDeliveryMisconfigured WebhookSourceDeliveryStatus = "misconfigured"
)

var WebhookSourceDeliveryStatuses = []WebhookSourceDeliveryStatus{
	SourceDeliveryIngested, SourceDeliveryDeduped, SourceDeliveryUnauthorized,
	SourceDeliveryInvalid, SourceDeliveryTooLarge, SourceDeliveryMisconfigured,
}

func (s WebhookSourceDeliveryStatus) Valid() bool {
	return validEnum(s, WebhookSourceDeliveryStatuses)
}

// ReplayableSourceDeliveryStatuses is the subset a delivery may be replayed from: only a
// delivery whose signature verified (ingested or deduped) has a trusted stored body to
// re-ingest. A rejected delivery has nothing legitimate to replay.
var ReplayableSourceDeliveryStatuses = []WebhookSourceDeliveryStatus{
	SourceDeliveryIngested, SourceDeliveryDeduped,
}

// Replayable reports whether a delivery in this status may be manually replayed.
func (s WebhookSourceDeliveryStatus) Replayable() bool {
	return validEnum(s, ReplayableSourceDeliveryStatuses)
}

// WebhookSourceDeliveryTrigger names what caused one dispatch attempt: the initial ingest
// when the POST first arrived, or a later manual replay. Closed set.
type WebhookSourceDeliveryTrigger string

const (
	SourceDeliveryTriggerInitial WebhookSourceDeliveryTrigger = "initial"
	SourceDeliveryTriggerReplay  WebhookSourceDeliveryTrigger = "replay"
)

var WebhookSourceDeliveryTriggers = []WebhookSourceDeliveryTrigger{
	SourceDeliveryTriggerInitial, SourceDeliveryTriggerReplay,
}

func (t WebhookSourceDeliveryTrigger) Valid() bool {
	return validEnum(t, WebhookSourceDeliveryTriggers)
}

// WebhookSourceDelivery is one recorded inbound POST to a source's receive URL: its
// admission outcome plus, for a verified delivery, the raw body kept for replay (empty for
// a rejected one). Status, FailureReason, RunID, and Attempts hold the latest dispatch as a
// cache; the full history is the append-only attempt log.
type WebhookSourceDelivery struct {
	ID            string
	NamespaceID   string
	SourceID      string
	App           string
	EventName     string
	Status        WebhookSourceDeliveryStatus
	FailureReason WebhookVerifyReason
	// EventID and RunID record what the delivery's first admission produced, so a delivery
	// pivots to its event (and from there to the runs it woke). Both are empty when the
	// original admission created neither - a deduped or rejected post. They are frozen at
	// the first attempt: a later replay records its own outcome only in the attempt log.
	EventID        string
	RunID          string
	RequestBody    []byte
	RequestHeaders map[string]string
	BodySize       int
	Attempts       int
	CreatedAt      time.Time
	UpdatedAt      time.Time
}

// WebhookSourceDeliveryAttempt is one dispatch of a recorded delivery - attempt 1 is the
// initial ingest, later attempts are manual replays - with the outcome that dispatch
// produced. Append-only; Actor names who triggered a replay (empty for the initial ingest).
type WebhookSourceDeliveryAttempt struct {
	ID            string
	DeliveryID    string
	NamespaceID   string
	Attempt       int
	Trigger       WebhookSourceDeliveryTrigger
	Actor         string
	Status        WebhookSourceDeliveryStatus
	FailureReason WebhookVerifyReason
	EventID       string
	RunID         string
	CreatedAt     time.Time
}

// ListWebhookSourceDeliveriesOptions filters the inbound delivery log, newest-first. A
// SourceID scopes to one source; NamespaceID always scopes to the tenant. CursorCreatedAt/
// CursorID are the keyset seek position (the prior page's last row); a zero CursorCreatedAt
// means the first page.
type ListWebhookSourceDeliveriesOptions struct {
	NamespaceID     string
	SourceID        string
	Status          WebhookSourceDeliveryStatus
	Limit           int
	CursorCreatedAt time.Time
	CursorID        string
}
