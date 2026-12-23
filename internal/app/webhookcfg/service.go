// Package webhookcfg owns the webhook write surface: creating, editing, and deleting
// endpoints and sources (validation, secret sealing, id/token generation, timestamps
// that the CLI and config API both need), plus re-enqueueing a delivery for redelivery.
package webhookcfg

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/app/dedupe"
	"github.com/anbturki/durarun/internal/secretbox"
)

// ErrInvalid wraps every validation failure so a caller can map the whole class to one
// status while still surfacing the specific reason.
var ErrInvalid = errors.New("invalid webhook config")

// ErrSecretInvalid is a given endpoint secret that is not a Standard Webhooks one.
var ErrSecretInvalid = fmt.Errorf("%w: %w", ErrInvalid, domain.ErrWebhookSecretInvalid)

// ErrEndpointDisabled is a test send to an endpoint that is turned off.
var ErrEndpointDisabled = errors.New("webhook endpoint is disabled")

// URLRefusedError is an endpoint URL the write-time rule refused, with the rule.
type URLRefusedError struct {
	Refusal URLRefusal
}

func (e URLRefusedError) Error() string { return "webhook url refused: " + string(e.Refusal) }

func (e URLRefusedError) Unwrap() error { return ErrInvalid }

// Store is the persistence the config service writes through. The sql store satisfies it.
type Store interface {
	dedupe.Gate
	CreateWebhookEndpoint(ctx context.Context, e domain.WebhookEndpoint) error
	// PatchWebhookEndpoint applies patch to the endpoint as stored, under its row lock, and
	// writes the result back in the same transaction.
	PatchWebhookEndpoint(ctx context.Context, namespaceID, id string, patch func(*domain.WebhookEndpoint) error) (domain.WebhookEndpoint, error)
	GetWebhookEndpoint(ctx context.Context, id string) (domain.WebhookEndpoint, error)
	DeleteWebhookEndpoint(ctx context.Context, namespaceID, id string) error
	CreateWebhookSource(ctx context.Context, r domain.WebhookSource) error
	UpdateWebhookSource(ctx context.Context, r domain.WebhookSource) error
	GetWebhookSource(ctx context.Context, id string) (domain.WebhookSource, error)
	DeleteWebhookSource(ctx context.Context, namespaceID, id string) error
	RedeliverWebhookDelivery(ctx context.Context, namespaceID, id string, now time.Time) error
	GetWebhookDelivery(ctx context.Context, id string) (domain.WebhookDelivery, []domain.WebhookDeliveryAttempt, error)
	EnqueueWebhookDelivery(ctx context.Context, d domain.WebhookDelivery) (bool, error)
}

// Settings are the admin's: RotationOverlap is how long a rotated-out endpoint secret
// keeps signing when a rotation names none, URLs the write-time URL rule, MaxAttempts the
// attempt budget of a test send.
type Settings struct {
	RotationOverlap time.Duration
	URLs            URLPolicy
	MaxAttempts     int
}

type Service struct {
	store    Store
	cipher   *secretbox.Cipher
	ids      domain.IDGen
	clock    domain.Clock
	log      *slog.Logger
	settings Settings
}

// New builds the service; log records a dedupe claim that could not be given back, nil
// skips it.
func New(store Store, cipher *secretbox.Cipher, ids domain.IDGen, clock domain.Clock, log *slog.Logger, settings Settings) *Service {
	settings.MaxAttempts = max(settings.MaxAttempts, 1)
	return &Service{store: store, cipher: cipher, ids: ids, clock: clock, log: log, settings: settings}
}

// EndpointInput is the desired config for a new outbound endpoint. An empty Secret is
// generated and returned once; an empty Name falls back to the URL for display.
type EndpointInput struct {
	Name       string
	App        string
	URL        string
	EventTypes []domain.WebhookEventType
	Secret     string
	DedupeID   string
}

// EndpointPatch is a partial edit: nil fields are left as-is. RotateSecret issues a new
// secret (returned once); an empty patch with RotateSecret only rotates. RotateOverlap is
// how long the replaced secret keeps signing (0 revokes it at once); nil takes the
// service's default.
type EndpointPatch struct {
	Name          *string
	App           *string
	URL           *string
	EventTypes    *[]domain.WebhookEventType
	Enabled       *bool
	RotateSecret  bool
	RotateOverlap *time.Duration
	DedupeID      string
}

// SourceInput is the desired config for a new inbound source. The Token is never
// caller-supplied: it is always issued as a 128-bit random capability URL segment so the
// receive URL is unguessable (W3C capability-URL guidance), and it is immutable after
// create. An empty Secret is generated.
type SourceInput struct {
	Name      string
	App       string
	EventName string
	TargetApp string
	// Scheme selects how the sender signs the payload; empty defaults to the Duraton
	// HMAC scheme. Set it to accept a provider's own signature (e.g. Stripe).
	Scheme domain.SigningScheme
	Secret string
	// DedupeKey is an optional dotted field path deduped on within DedupePeriodMs, so a
	// provider's redelivery of the same event id emits at most once. Empty disables
	// dedupe; a non-positive period falls back to the default dedupe window.
	DedupeKey      string
	DedupePeriodMs int64
}

// SourcePatch is a partial edit; the token is never editable.
type SourcePatch struct {
	Name           *string
	App            *string
	EventName      *string
	TargetApp      *string
	Scheme         *domain.SigningScheme
	Enabled        *bool
	DedupeKey      *string
	DedupePeriodMs *int64
	RotateSecret   bool
}

// validateDedupe rejects a structurally-malformed dedupe key path (reusing the flow-key
// rule, so an empty segment can't silently collapse every post into one scope) and a
// negative window. An empty key disables dedupe and stays valid.
func validateDedupe(key string, periodMs int64) error {
	if !domain.ValidKeyPath(key) {
		return fmt.Errorf("%w: dedupe key path %q is invalid: path segments must not be empty", ErrInvalid, key)
	}
	if periodMs < 0 {
		return fmt.Errorf("%w: dedupe period must not be negative", ErrInvalid)
	}
	return nil
}

// resolveScheme defaults an empty scheme to the Duraton HMAC scheme and rejects an
// unknown one, so a source is never created with a scheme no verifier can handle.
func resolveScheme(scheme domain.SigningScheme) (domain.SigningScheme, error) {
	if scheme == "" {
		return domain.SchemeHMACSHA256, nil
	}
	if !scheme.Valid() {
		return "", fmt.Errorf("%w: unknown signature scheme %q", ErrInvalid, scheme)
	}
	return scheme, nil
}

func (s *Service) CreateEndpoint(ctx context.Context, namespaceID string, in EndpointInput) (domain.WebhookEndpoint, string, error) {
	if err := s.checkURL(in.URL); err != nil {
		return domain.WebhookEndpoint{}, "", err
	}
	types, err := validateEventTypes(in.EventTypes)
	if err != nil {
		return domain.WebhookEndpoint{}, "", err
	}
	secret, sealed, err := s.sealEndpointSecret(in.Secret)
	if err != nil {
		return domain.WebhookEndpoint{}, "", err
	}
	now := s.clock.Now().UTC()
	e := domain.WebhookEndpoint{
		NamespaceID: namespaceID, Name: strings.TrimSpace(in.Name), App: strings.TrimSpace(in.App), URL: in.URL,
		Scheme: domain.SchemeStandardWebhooks, SecretEnc: sealed, EventTypes: types, Enabled: true,
		CreatedAt: now, UpdatedAt: now,
	}
	err = s.once(ctx, createScope(namespaceID), in.DedupeID, func() error {
		e.ID = s.ids.NewID()
		return s.store.CreateWebhookEndpoint(ctx, e)
	})
	if err != nil {
		return domain.WebhookEndpoint{}, "", err
	}
	return e, secret, nil
}

func (s *Service) UpdateEndpoint(ctx context.Context, namespaceID, id string, p EndpointPatch) (domain.WebhookEndpoint, string, error) {
	e, err := s.store.GetWebhookEndpoint(ctx, id)
	if err != nil {
		return domain.WebhookEndpoint{}, "", err
	}
	if e.NamespaceID != namespaceID {
		return domain.WebhookEndpoint{}, "", domain.ErrWebhookEndpointNotFound
	}
	kind := writeUpdate
	if p.RotateSecret {
		kind = writeRotate
	}
	rotated := ""
	err = s.once(ctx, resourceScope(kind, namespaceID, e.ID), p.DedupeID, func() error {
		var patchErr error
		e, patchErr = s.store.PatchWebhookEndpoint(ctx, namespaceID, e.ID, func(cur *domain.WebhookEndpoint) error {
			var applyErr error
			rotated, applyErr = s.applyPatch(cur, p)
			return applyErr
		})
		return patchErr
	})
	if err != nil {
		return domain.WebhookEndpoint{}, "", err
	}
	return e, rotated, nil
}

func (s *Service) applyPatch(e *domain.WebhookEndpoint, p EndpointPatch) (string, error) {
	if p.Name != nil {
		e.Name = strings.TrimSpace(*p.Name)
	}
	if p.App != nil {
		e.App = strings.TrimSpace(*p.App)
	}
	if p.URL != nil {
		if err := s.checkURL(*p.URL); err != nil {
			return "", err
		}
		e.URL = *p.URL
	}
	if p.EventTypes != nil {
		types, err := validateEventTypes(*p.EventTypes)
		if err != nil {
			return "", err
		}
		e.EventTypes = types
	}
	if p.Enabled != nil {
		setEnabled(e, *p.Enabled)
	}
	now := s.clock.Now().UTC()
	rotated := ""
	if p.RotateSecret {
		var err error
		if rotated, err = s.rotate(e, p.RotateOverlap, now); err != nil {
			return "", err
		}
	}
	e.UpdatedAt = now
	return rotated, nil
}

func (s *Service) DeleteEndpoint(ctx context.Context, namespaceID, id string) error {
	return s.store.DeleteWebhookEndpoint(ctx, namespaceID, id)
}

func (s *Service) CreateSource(ctx context.Context, namespaceID string, in SourceInput) (domain.WebhookSource, string, error) {
	event := strings.TrimSpace(in.EventName)
	if event == "" {
		return domain.WebhookSource{}, "", fmt.Errorf("%w: event name is required", ErrInvalid)
	}
	scheme, err := resolveScheme(in.Scheme)
	if err != nil {
		return domain.WebhookSource{}, "", err
	}
	if err := validateDedupe(in.DedupeKey, in.DedupePeriodMs); err != nil {
		return domain.WebhookSource{}, "", err
	}
	token, err := randomHex(16)
	if err != nil {
		return domain.WebhookSource{}, "", err
	}
	secret, sealed, err := s.sealSecret(in.Secret)
	if err != nil {
		return domain.WebhookSource{}, "", err
	}
	now := s.clock.Now().UTC()
	r := domain.WebhookSource{
		ID: s.ids.NewID(), NamespaceID: namespaceID, Name: strings.TrimSpace(in.Name), App: strings.TrimSpace(in.App), Token: token,
		EventName: event, TargetApp: strings.TrimSpace(in.TargetApp), Scheme: scheme, SecretEnc: sealed,
		Enabled: true, DedupeKey: in.DedupeKey, DedupePeriod: time.Duration(in.DedupePeriodMs) * time.Millisecond,
		CreatedAt: now, UpdatedAt: now,
	}
	if err := s.store.CreateWebhookSource(ctx, r); err != nil {
		return domain.WebhookSource{}, "", err
	}
	return r, secret, nil
}

func (s *Service) UpdateSource(ctx context.Context, namespaceID, id string, p SourcePatch) (domain.WebhookSource, string, error) {
	r, err := s.store.GetWebhookSource(ctx, id)
	if err != nil {
		return domain.WebhookSource{}, "", err
	}
	if r.NamespaceID != namespaceID {
		return domain.WebhookSource{}, "", domain.ErrWebhookSourceNotFound
	}
	if p.Name != nil {
		r.Name = strings.TrimSpace(*p.Name)
	}
	if p.App != nil {
		r.App = strings.TrimSpace(*p.App)
	}
	if p.EventName != nil {
		event := strings.TrimSpace(*p.EventName)
		if event == "" {
			return domain.WebhookSource{}, "", fmt.Errorf("%w: event name is required", ErrInvalid)
		}
		r.EventName = event
	}
	if p.TargetApp != nil {
		r.TargetApp = strings.TrimSpace(*p.TargetApp)
	}
	if p.Scheme != nil {
		scheme, err := resolveScheme(*p.Scheme)
		if err != nil {
			return domain.WebhookSource{}, "", err
		}
		r.Scheme = scheme
	}
	if p.Enabled != nil {
		r.Enabled = *p.Enabled
	}
	if p.DedupeKey != nil {
		r.DedupeKey = *p.DedupeKey
	}
	if p.DedupePeriodMs != nil {
		r.DedupePeriod = time.Duration(*p.DedupePeriodMs) * time.Millisecond
	}
	if err := validateDedupe(r.DedupeKey, r.DedupePeriod.Milliseconds()); err != nil {
		return domain.WebhookSource{}, "", err
	}
	rotated := ""
	if p.RotateSecret {
		secret, sealed, err := s.sealSecret("")
		if err != nil {
			return domain.WebhookSource{}, "", err
		}
		r.SecretEnc, rotated = sealed, secret
	}
	r.UpdatedAt = s.clock.Now().UTC()
	if err := s.store.UpdateWebhookSource(ctx, r); err != nil {
		return domain.WebhookSource{}, "", err
	}
	return r, rotated, nil
}

func (s *Service) DeleteSource(ctx context.Context, namespaceID, id string) error {
	return s.store.DeleteWebhookSource(ctx, namespaceID, id)
}

// RedeliverDelivery re-queues a delivery for an immediate fresh attempt; the sweeper signs
// and POSTs it again. Refused while the delivery is in flight (ErrWebhookDeliveryActive).
func (s *Service) RedeliverDelivery(ctx context.Context, namespaceID, id, dedupeID string) error {
	redeliver := func() error {
		return s.store.RedeliverWebhookDelivery(ctx, namespaceID, id, s.clock.Now().UTC())
	}
	if dedupeID == "" {
		return redeliver()
	}
	d, _, err := s.store.GetWebhookDelivery(ctx, id)
	if err != nil {
		return err
	}
	if d.NamespaceID != namespaceID {
		return domain.ErrWebhookDeliveryNotFound
	}
	return s.once(ctx, resourceScope(writeRedeliver, namespaceID, d.ID), dedupeID, redeliver)
}

// SendTest queues one webhooks/endpoint.test delivery to the endpoint it names, under a new
// event id; no other endpoint receives it and no workflow is triggered by it.
func (s *Service) SendTest(ctx context.Context, namespaceID, id, dedupeID string) (domain.WebhookDelivery, error) {
	e, err := s.store.GetWebhookEndpoint(ctx, id)
	if err != nil {
		return domain.WebhookDelivery{}, err
	}
	if e.NamespaceID != namespaceID {
		return domain.WebhookDelivery{}, domain.ErrWebhookEndpointNotFound
	}
	if !e.Enabled {
		return domain.WebhookDelivery{}, ErrEndpointDisabled
	}
	now := s.clock.Now().UTC()
	payload, err := domain.NewWebhookEnvelope(domain.WebhookEndpointTestEvent, now, domain.WebhookEndpointEventData{EndpointID: e.ID})
	if err != nil {
		return domain.WebhookDelivery{}, err
	}
	d := domain.WebhookDelivery{
		NamespaceID: namespaceID, App: e.App, EndpointID: e.ID, URL: e.URL,
		EventType: domain.WebhookEndpointTestEvent, Payload: payload, Status: domain.DeliveryPending,
		MaxAttempts: s.settings.MaxAttempts, NextAttemptAt: &now, CreatedAt: now, UpdatedAt: now,
	}
	err = s.once(ctx, resourceScope(writeTest, namespaceID, e.ID), dedupeID, func() error {
		d.ID = s.ids.NewID()
		d.EventID = d.ID
		_, enqueueErr := s.store.EnqueueWebhookDelivery(ctx, d)
		return enqueueErr
	})
	if err != nil {
		return domain.WebhookDelivery{}, err
	}
	return d, nil
}

// setEnabled turns an endpoint on, forgetting why it was off and since when it failed, or
// off at a caller's request.
func setEnabled(e *domain.WebhookEndpoint, enabled bool) {
	e.Enabled = enabled
	if enabled {
		e.DisabledReason, e.FailingSince = "", nil
		return
	}
	e.DisabledReason = domain.WebhookDisabledManual
}

// rotate issues a new endpoint secret and keeps the replaced one signing for the overlap,
// so receivers can move to the new one without a refused delivery (Standard Webhooks,
// "Signature scheme": sign with the current and an old key for a set period).
func (s *Service) rotate(e *domain.WebhookEndpoint, overlap *time.Duration, now time.Time) (string, error) {
	keep := s.settings.RotationOverlap
	if overlap != nil {
		keep = *overlap
	}
	if keep < 0 || keep > domain.WebhookMaxRotationOverlap {
		return "", fmt.Errorf("%w: rotation overlap must be 0 to %s", ErrInvalid, domain.WebhookMaxRotationOverlap)
	}
	secret, sealed, err := s.sealSecret("")
	if err != nil {
		return "", err
	}
	e.PreviousSecretEnc, e.PreviousSecretExpiresAt = nil, nil
	if keep > 0 {
		expires := now.Add(keep)
		e.PreviousSecretEnc, e.PreviousSecretExpiresAt = e.SecretEnc, &expires
	}
	e.SecretEnc = sealed
	return secret, nil
}

// sealEndpointSecret seals a given endpoint secret only when it is a Standard Webhooks one,
// so every endpoint can be signed; an empty one is generated.
func (s *Service) sealEndpointSecret(provided string) (string, []byte, error) {
	given := strings.TrimSpace(provided)
	if given != "" {
		if _, err := domain.WebhookSecretKey(given); err != nil {
			return "", nil, ErrSecretInvalid
		}
	}
	return s.sealSecret(given)
}

// sealSecret returns the plaintext (provided or generated) and its sealed form, so a
// create/rotate can show the secret once and store only the sealed bytes.
func (s *Service) sealSecret(provided string) (plaintext string, sealed []byte, err error) {
	plaintext = strings.TrimSpace(provided)
	if plaintext == "" {
		if plaintext, err = GenerateSecret(); err != nil {
			return "", nil, err
		}
	}
	sealed, err = s.cipher.Seal([]byte(plaintext))
	if err != nil {
		return "", nil, fmt.Errorf("seal secret: %w", err)
	}
	return plaintext, sealed, nil
}

func (s *Service) checkURL(raw string) error {
	if refusal := URLRefusalOf(raw, s.settings.URLs); refusal != "" {
		return URLRefusedError{Refusal: refusal}
	}
	return nil
}

func validateEventTypes(types []domain.WebhookEventType) ([]domain.WebhookEventType, error) {
	if len(types) == 0 {
		return nil, fmt.Errorf("%w: at least one event type is required", ErrInvalid)
	}
	for _, t := range types {
		if !t.Subscribable() {
			return nil, fmt.Errorf("%w: event type %q is not one an endpoint may subscribe to", ErrInvalid, t)
		}
	}
	return types, nil
}

// GenerateSecret issues a show-once Standard Webhooks secret: whsec_ and the base64 of
// 32 random bytes. A crypto/rand failure aborts rather than silently producing a
// low-entropy secret.
func GenerateSecret() (string, error) {
	b := make([]byte, domain.WebhookSecretBytes)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return domain.WebhookSecretPrefix + base64.StdEncoding.EncodeToString(b), nil
}

func randomHex(n int) (string, error) {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}
