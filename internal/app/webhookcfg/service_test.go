package webhookcfg_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/internal/app/webhookcfg"
	"github.com/anbturki/durarun/internal/secretbox"
)

type fakeStore struct {
	endpoints   map[string]domain.WebhookEndpoint
	sources     map[string]domain.WebhookSource
	deliveries  map[string]domain.WebhookDelivery
	redelivered []string
	enqueued    []domain.WebhookDelivery
	dedupes     *fake.StateStore
}

func newFakeStore() *fakeStore {
	return &fakeStore{
		endpoints: map[string]domain.WebhookEndpoint{}, sources: map[string]domain.WebhookSource{},
		deliveries: map[string]domain.WebhookDelivery{}, dedupes: fake.NewStateStore(fixedClock{t: serviceNow}, domain.NoReservedApps{}),
	}
}

func (f *fakeStore) ClaimDedupe(ctx context.Context, scope, key string, expiresAt, now time.Time) (bool, error) {
	return f.dedupes.ClaimDedupe(ctx, scope, key, expiresAt, now)
}
func (f *fakeStore) ReleaseDedupe(ctx context.Context, scope, key string) error {
	return f.dedupes.ReleaseDedupe(ctx, scope, key)
}
func (f *fakeStore) GetWebhookDelivery(_ context.Context, id string) (domain.WebhookDelivery, []domain.WebhookDeliveryAttempt, error) {
	d, ok := f.deliveries[id]
	if !ok {
		return domain.WebhookDelivery{}, nil, domain.ErrWebhookDeliveryNotFound
	}
	return d, nil, nil
}

func (f *fakeStore) CreateWebhookEndpoint(_ context.Context, e domain.WebhookEndpoint) error {
	f.endpoints[e.ID] = e
	return nil
}
func (f *fakeStore) PatchWebhookEndpoint(_ context.Context, namespaceID, id string, patch func(*domain.WebhookEndpoint) error) (domain.WebhookEndpoint, error) {
	e, ok := f.endpoints[id]
	if !ok || e.NamespaceID != namespaceID {
		return domain.WebhookEndpoint{}, domain.ErrWebhookEndpointNotFound
	}
	if err := patch(&e); err != nil {
		return domain.WebhookEndpoint{}, err
	}
	f.endpoints[id] = e
	return e, nil
}
func (f *fakeStore) GetWebhookEndpoint(_ context.Context, id string) (domain.WebhookEndpoint, error) {
	e, ok := f.endpoints[id]
	if !ok {
		return domain.WebhookEndpoint{}, domain.ErrWebhookEndpointNotFound
	}
	return e, nil
}
func (f *fakeStore) DeleteWebhookEndpoint(_ context.Context, _, id string) error {
	delete(f.endpoints, id)
	return nil
}
func (f *fakeStore) CreateWebhookSource(_ context.Context, r domain.WebhookSource) error {
	for _, existing := range f.sources {
		if existing.Token == r.Token {
			return domain.ErrWebhookTokenTaken
		}
	}
	f.sources[r.ID] = r
	return nil
}
func (f *fakeStore) UpdateWebhookSource(_ context.Context, r domain.WebhookSource) error {
	f.sources[r.ID] = r
	return nil
}
func (f *fakeStore) GetWebhookSource(_ context.Context, id string) (domain.WebhookSource, error) {
	r, ok := f.sources[id]
	if !ok {
		return domain.WebhookSource{}, domain.ErrWebhookSourceNotFound
	}
	return r, nil
}
func (f *fakeStore) DeleteWebhookSource(_ context.Context, _, id string) error {
	delete(f.sources, id)
	return nil
}
func (f *fakeStore) RedeliverWebhookDelivery(_ context.Context, _, id string, _ time.Time) error {
	f.redelivered = append(f.redelivered, id)
	return nil
}
func (f *fakeStore) EnqueueWebhookDelivery(_ context.Context, d domain.WebhookDelivery) (bool, error) {
	f.enqueued = append(f.enqueued, d)
	return true, nil
}

type seqIDs struct{ n int }

func (s *seqIDs) NewID() string { s.n++; return "id-" + string(rune('0'+s.n)) }

type fixedClock struct{ t time.Time }

func (c fixedClock) Now() time.Time { return c.t }

func newService(t *testing.T, store webhookcfg.Store) *webhookcfg.Service {
	t.Helper()
	cipher, err := secretbox.New(make([]byte, secretbox.KeyLen))
	if err != nil {
		t.Fatalf("cipher: %v", err)
	}
	return webhookcfg.New(store, cipher, &seqIDs{}, fixedClock{t: serviceNow}, nil, webhookcfg.Settings{
		RotationOverlap: rotationOverlap, MaxAttempts: testSendAttempts,
	})
}

const testSendAttempts = 3

var serviceNow = time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)

const rotationOverlap = 24 * time.Hour

func open(t *testing.T, sealed []byte) string {
	t.Helper()
	cipher, err := secretbox.New(make([]byte, secretbox.KeyLen))
	if err != nil {
		t.Fatalf("cipher: %v", err)
	}
	plain, err := cipher.Open(sealed)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	return string(plain)
}

func TestAGeneratedSecretIsStandardWebhooks32Bytes(t *testing.T) {
	secret, err := webhookcfg.GenerateSecret()
	if err != nil {
		t.Fatalf("generate: %v", err)
	}
	encoded, ok := strings.CutPrefix(secret, domain.WebhookSecretPrefix)
	key, decodeErr := base64.StdEncoding.DecodeString(encoded)
	if !ok || decodeErr != nil || len(key) != domain.WebhookSecretBytes {
		t.Fatalf("secret %q: want whsec_ and the base64 of %d bytes", secret, domain.WebhookSecretBytes)
	}
}

func TestAnEndpointSecretGivenMustBeStandardWebhooks(t *testing.T) {
	ctx := context.Background()
	svc := newService(t, newFakeStore())
	kinds := []domain.WebhookEventType{domain.RunFailedEvent}
	if _, _, err := svc.CreateEndpoint(ctx, "ns", webhookcfg.EndpointInput{URL: "https://hooks.test/a", EventTypes: kinds, Secret: "hunter2"}); !errors.Is(err, webhookcfg.ErrSecretInvalid) {
		t.Fatalf("a non-standard secret err = %v, want ErrSecretInvalid", err)
	}
	given := domain.WebhookSecretPrefix + base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{0x00}, domain.WebhookSecretMinBytes))
	e, secret, err := svc.CreateEndpoint(ctx, "ns", webhookcfg.EndpointInput{URL: "https://hooks.test/b", EventTypes: kinds, Secret: given})
	if err != nil || secret != given || open(t, e.SecretEnc) != given {
		t.Fatalf("a standard secret = %q, %v; want it kept", secret, err)
	}
	if e.Scheme != domain.SchemeStandardWebhooks {
		t.Fatalf("scheme = %q, want %q", e.Scheme, domain.SchemeStandardWebhooks)
	}
}

func TestARotationKeepsTheOldSecretSigningForTheOverlap(t *testing.T) {
	ctx := context.Background()
	store := newFakeStore()
	svc := newService(t, store)
	e, first, _ := svc.CreateEndpoint(ctx, "ns", webhookcfg.EndpointInput{
		URL: "https://hooks.test/x", EventTypes: []domain.WebhookEventType{domain.RunFailedEvent},
	})
	rotated, second, err := svc.UpdateEndpoint(ctx, "ns", e.ID, webhookcfg.EndpointPatch{RotateSecret: true})
	if err != nil || second == first {
		t.Fatalf("rotate = %q, %v", second, err)
	}
	if open(t, rotated.SecretEnc) != second || open(t, rotated.PreviousSecretEnc) != first {
		t.Fatal("the rotation did not keep the old secret as the previous one")
	}
	if rotated.PreviousSecretExpiresAt == nil || !rotated.PreviousSecretExpiresAt.Equal(serviceNow.Add(rotationOverlap)) {
		t.Fatalf("previous expires at %v, want now plus the overlap", rotated.PreviousSecretExpiresAt)
	}
	if got := rotated.SigningSecrets(serviceNow); len(got) != 2 {
		t.Fatalf("signing secrets during the overlap = %d, want 2", len(got))
	}
	if got := rotated.SigningSecrets(serviceNow.Add(rotationOverlap)); len(got) != 1 {
		t.Fatalf("signing secrets after the overlap = %d, want 1", len(got))
	}

	now := time.Duration(0)
	revoked, _, err := svc.UpdateEndpoint(ctx, "ns", e.ID, webhookcfg.EndpointPatch{RotateSecret: true, RotateOverlap: &now})
	if err != nil || revoked.PreviousSecretEnc != nil || revoked.PreviousSecretExpiresAt != nil {
		t.Fatalf("a rotation with no overlap = %+v, %v; want no previous secret", revoked, err)
	}
	negative := -time.Hour
	if _, _, err := svc.UpdateEndpoint(ctx, "ns", e.ID, webhookcfg.EndpointPatch{RotateSecret: true, RotateOverlap: &negative}); !errors.Is(err, webhookcfg.ErrInvalid) {
		t.Fatalf("a negative overlap err = %v, want ErrInvalid", err)
	}
}

func TestEnablingClearsWhyAndSinceWhenAnEndpointFailed(t *testing.T) {
	ctx := context.Background()
	store := newFakeStore()
	svc := newService(t, store)
	e, _, _ := svc.CreateEndpoint(ctx, "ns", webhookcfg.EndpointInput{
		URL: "https://hooks.test/x", EventTypes: []domain.WebhookEventType{domain.RunFailedEvent},
	})
	off, on := false, true
	disabled, _, _ := svc.UpdateEndpoint(ctx, "ns", e.ID, webhookcfg.EndpointPatch{Enabled: &off})
	if disabled.Enabled || disabled.DisabledReason != domain.WebhookDisabledManual {
		t.Fatalf("disabled = %+v, want reason manual", disabled)
	}
	failing := serviceNow.Add(-time.Hour)
	stored := store.endpoints[e.ID]
	stored.DisabledReason, stored.FailingSince = domain.WebhookDisabledFailing, &failing
	store.endpoints[e.ID] = stored
	enabled, _, _ := svc.UpdateEndpoint(ctx, "ns", e.ID, webhookcfg.EndpointPatch{Enabled: &on})
	if !enabled.Enabled || enabled.DisabledReason != "" || enabled.FailingSince != nil {
		t.Fatalf("enabled = %+v, want no reason and no failing since", enabled)
	}
}

func TestCreateEndpointGeneratesSecretAndValidates(t *testing.T) {
	ctx := context.Background()
	store := newFakeStore()
	svc := newService(t, store)

	e, secret, err := svc.CreateEndpoint(ctx, "ns", webhookcfg.EndpointInput{
		URL: "https://hooks.test/x", EventTypes: []domain.WebhookEventType{domain.RunFailedEvent},
	})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if secret == "" || len(e.SecretEnc) == 0 {
		t.Fatalf("expected a generated, sealed secret; got secret=%q sealed=%d bytes", secret, len(e.SecretEnc))
	}
	if !e.Enabled || e.ID == "" {
		t.Fatalf("endpoint not initialized: %+v", e)
	}

	if _, _, err := svc.CreateEndpoint(ctx, "ns", webhookcfg.EndpointInput{URL: "https://hooks.test/y"}); !errors.Is(err, webhookcfg.ErrInvalid) {
		t.Fatalf("missing event kinds err = %v, want ErrInvalid", err)
	}
	if _, _, err := svc.CreateEndpoint(ctx, "ns", webhookcfg.EndpointInput{
		URL: "https://hooks.test/z", EventTypes: []domain.WebhookEventType{domain.WebhookCustomSend},
	}); !errors.Is(err, webhookcfg.ErrInvalid) {
		t.Fatalf("non-subscribable kind err = %v, want ErrInvalid", err)
	}
	if _, _, err := svc.CreateEndpoint(ctx, "ns", webhookcfg.EndpointInput{
		EventTypes: []domain.WebhookEventType{domain.RunFailedEvent},
	}); !errors.Is(err, webhookcfg.ErrInvalid) {
		t.Fatalf("missing url err = %v, want ErrInvalid", err)
	}
}

func TestAnEndpointURLIsHeldToTheWriteRule(t *testing.T) {
	ctx := context.Background()
	svc := newService(t, newFakeStore())
	types := []domain.WebhookEventType{domain.RunFailedEvent}
	for url, want := range map[string]webhookcfg.URLRefusal{
		"":                             webhookcfg.URLMalformed,
		" https://hooks.test/x":        webhookcfg.URLMalformed,
		"http://hooks.test/x":          webhookcfg.URLScheme,
		"https://user@hooks.example/x": webhookcfg.URLUserinfo,
		"https://hooks.test/x#y":       webhookcfg.URLFragment,
		"https://0x7f.1/":              webhookcfg.URLHostDenied,
		"https://metadata.goog/":       webhookcfg.URLHostDenied,
		"https://hooks.localhost:4700": webhookcfg.URLHostDenied,
	} {
		_, _, err := svc.CreateEndpoint(ctx, "ns", webhookcfg.EndpointInput{URL: url, EventTypes: types})
		var refused webhookcfg.URLRefusedError
		if !errors.As(err, &refused) || refused.Refusal != want || !errors.Is(err, webhookcfg.ErrInvalid) {
			t.Errorf("create %q: err = %v, want the refusal %q", url, err, want)
		}
	}
	e, _, err := svc.CreateEndpoint(ctx, "ns", webhookcfg.EndpointInput{URL: "https://hooks.test/x", EventTypes: types})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	moved := "https://127.0.0.1/x"
	var refused webhookcfg.URLRefusedError
	if _, _, err := svc.UpdateEndpoint(ctx, "ns", e.ID, webhookcfg.EndpointPatch{URL: &moved}); !errors.As(err, &refused) || refused.Refusal != webhookcfg.URLHostDenied {
		t.Fatalf("update to an IP literal: err = %v, want host_denied", err)
	}
}

func TestHTTPIsTakenOnlyWhenTheSettingsAllowIt(t *testing.T) {
	cipher, err := secretbox.New(make([]byte, secretbox.KeyLen))
	if err != nil {
		t.Fatalf("cipher: %v", err)
	}
	svc := webhookcfg.New(newFakeStore(), cipher, &seqIDs{}, fixedClock{t: serviceNow}, nil, webhookcfg.Settings{URLs: webhookcfg.URLPolicy{AllowHTTP: true}})
	if _, _, err := svc.CreateEndpoint(context.Background(), "ns", webhookcfg.EndpointInput{
		URL: "http://hooks.internal/x", EventTypes: []domain.WebhookEventType{domain.RunFailedEvent},
	}); err != nil {
		t.Fatalf("http with allowHttp: %v", err)
	}
}

func TestATestSendGoesOnlyToTheEndpointItNames(t *testing.T) {
	ctx := context.Background()
	store := newFakeStore()
	svc := newService(t, store)
	e, _, err := svc.CreateEndpoint(ctx, "ns", webhookcfg.EndpointInput{
		URL: "https://hooks.test/x", App: "shop", EventTypes: []domain.WebhookEventType{domain.RunFailedEvent},
	})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	d, err := svc.SendTest(ctx, "ns", e.ID, "")
	if err != nil {
		t.Fatalf("test send: %v", err)
	}
	if len(store.enqueued) != 1 || store.enqueued[0].ID != d.ID {
		t.Fatalf("enqueued %+v, want the one test delivery", store.enqueued)
	}
	if d.EndpointID != e.ID || d.URL != e.URL || d.EventType != domain.WebhookEndpointTestEvent || d.EventID == "" ||
		d.Status != domain.DeliveryPending || d.MaxAttempts != testSendAttempts || d.NextAttemptAt == nil || d.App != "shop" {
		t.Fatalf("test delivery = %+v", d)
	}
	var envelope struct {
		Type string `json:"type"`
		Data struct {
			EndpointID string `json:"endpointId"`
		} `json:"data"`
	}
	if err := json.Unmarshal(d.Payload, &envelope); err != nil || envelope.Type != string(domain.WebhookEndpointTestEvent) || envelope.Data.EndpointID != e.ID {
		t.Fatalf("payload %s: %v", d.Payload, err)
	}

	if _, err := svc.SendTest(ctx, "other", e.ID, ""); !errors.Is(err, domain.ErrWebhookEndpointNotFound) {
		t.Fatalf("another namespace's test send err = %v, want not found", err)
	}
	off := false
	if _, _, err := svc.UpdateEndpoint(ctx, "ns", e.ID, webhookcfg.EndpointPatch{Enabled: &off}); err != nil {
		t.Fatalf("disable: %v", err)
	}
	if _, err := svc.SendTest(ctx, "ns", e.ID, ""); !errors.Is(err, webhookcfg.ErrEndpointDisabled) {
		t.Fatalf("a disabled endpoint's test send err = %v, want ErrEndpointDisabled", err)
	}
}

func TestUpdateEndpointPatchesAndRotates(t *testing.T) {
	ctx := context.Background()
	store := newFakeStore()
	svc := newService(t, store)

	e, firstSecret, _ := svc.CreateEndpoint(ctx, "ns", webhookcfg.EndpointInput{
		URL: "https://hooks.test/x", EventTypes: []domain.WebhookEventType{domain.RunFailedEvent},
	})

	disabled := false
	name := "Renamed"
	updated, rotated, err := svc.UpdateEndpoint(ctx, "ns", e.ID, webhookcfg.EndpointPatch{
		Name: &name, Enabled: &disabled, RotateSecret: true,
	})
	if err != nil {
		t.Fatalf("update: %v", err)
	}
	if updated.Name != "Renamed" || updated.Enabled {
		t.Fatalf("patch not applied: %+v", updated)
	}
	if rotated == "" || rotated == firstSecret {
		t.Fatalf("expected a fresh rotated secret, got %q (first %q)", rotated, firstSecret)
	}

	// An untouched field stays put, and no rotate returns no secret.
	url := "https://hooks.test/moved"
	again, secret, err := svc.UpdateEndpoint(ctx, "ns", e.ID, webhookcfg.EndpointPatch{URL: &url})
	if err != nil {
		t.Fatalf("update2: %v", err)
	}
	if again.URL != url || again.Name != "Renamed" || secret != "" {
		t.Fatalf("partial update wrong: url=%q name=%q secret=%q", again.URL, again.Name, secret)
	}
}

func TestUpdateEndpointWrongNamespaceIsNotFound(t *testing.T) {
	ctx := context.Background()
	store := newFakeStore()
	svc := newService(t, store)

	e, _, _ := svc.CreateEndpoint(ctx, "ns-a", webhookcfg.EndpointInput{
		URL: "https://hooks.test/x", EventTypes: []domain.WebhookEventType{domain.RunFailedEvent},
	})
	if _, _, err := svc.UpdateEndpoint(ctx, "ns-b", e.ID, webhookcfg.EndpointPatch{}); !errors.Is(err, domain.ErrWebhookEndpointNotFound) {
		t.Fatalf("cross-namespace update err = %v, want not-found", err)
	}
}

func TestCreateSourceGeneratesTokenWhenOmitted(t *testing.T) {
	ctx := context.Background()
	store := newFakeStore()
	svc := newService(t, store)

	r, secret, err := svc.CreateSource(ctx, "ns", webhookcfg.SourceInput{EventName: "stripe.charge"})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if r.Token == "" || secret == "" {
		t.Fatalf("expected generated token and secret: token=%q secret=%q", r.Token, secret)
	}
	if _, _, err := svc.CreateSource(ctx, "ns", webhookcfg.SourceInput{}); !errors.Is(err, webhookcfg.ErrInvalid) {
		t.Fatalf("missing event name err = %v, want ErrInvalid", err)
	}
}

func TestCreateSourceDefaultsSchemeToHMAC(t *testing.T) {
	ctx := context.Background()
	svc := newService(t, newFakeStore())

	r, _, err := svc.CreateSource(ctx, "ns", webhookcfg.SourceInput{EventName: "order.paid"})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if r.Scheme != domain.SchemeHMACSHA256 {
		t.Fatalf("scheme = %q, want the default %q", r.Scheme, domain.SchemeHMACSHA256)
	}
}

func TestCreateSourceHonoursSelectedScheme(t *testing.T) {
	ctx := context.Background()
	svc := newService(t, newFakeStore())

	r, _, err := svc.CreateSource(ctx, "ns", webhookcfg.SourceInput{EventName: "stripe.charge", Scheme: domain.SchemeStripe})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if r.Scheme != domain.SchemeStripe {
		t.Fatalf("scheme = %q, want %q", r.Scheme, domain.SchemeStripe)
	}
}

func TestCreateSourceRejectsUnknownScheme(t *testing.T) {
	ctx := context.Background()
	svc := newService(t, newFakeStore())

	_, _, err := svc.CreateSource(ctx, "ns", webhookcfg.SourceInput{EventName: "x", Scheme: "made-up"})
	if !errors.Is(err, webhookcfg.ErrInvalid) {
		t.Fatalf("unknown scheme err = %v, want ErrInvalid", err)
	}
}

func TestCreateSourcePersistsDedupe(t *testing.T) {
	ctx := context.Background()
	svc := newService(t, newFakeStore())

	r, _, err := svc.CreateSource(ctx, "ns", webhookcfg.SourceInput{
		EventName: "stripe.charge", DedupeKey: "data.id", DedupePeriodMs: 60_000,
	})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if r.DedupeKey != "data.id" || r.DedupePeriod != 60_000*time.Millisecond {
		t.Fatalf("dedupe = {%q, %v}, want {data.id, 60s}", r.DedupeKey, r.DedupePeriod)
	}
}

func TestCreateSourceRejectsMalformedDedupeKey(t *testing.T) {
	ctx := context.Background()
	svc := newService(t, newFakeStore())

	_, _, err := svc.CreateSource(ctx, "ns", webhookcfg.SourceInput{EventName: "x", DedupeKey: "a..b"})
	if !errors.Is(err, webhookcfg.ErrInvalid) {
		t.Fatalf("malformed dedupe key err = %v, want ErrInvalid", err)
	}
	_, _, err = svc.CreateSource(ctx, "ns", webhookcfg.SourceInput{EventName: "x", DedupeKey: "id", DedupePeriodMs: -1})
	if !errors.Is(err, webhookcfg.ErrInvalid) {
		t.Fatalf("negative dedupe period err = %v, want ErrInvalid", err)
	}
}

func TestUpdateSourceRejectsMalformedDedupeKey(t *testing.T) {
	ctx := context.Background()
	svc := newService(t, newFakeStore())

	created, _, err := svc.CreateSource(ctx, "ns", webhookcfg.SourceInput{EventName: "order.paid"})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	bad := ".leading"
	if _, _, err := svc.UpdateSource(ctx, "ns", created.ID, webhookcfg.SourcePatch{DedupeKey: &bad}); !errors.Is(err, webhookcfg.ErrInvalid) {
		t.Fatalf("update malformed dedupe key err = %v, want ErrInvalid", err)
	}
}

func TestUpdateSourceChangesScheme(t *testing.T) {
	ctx := context.Background()
	svc := newService(t, newFakeStore())

	created, _, err := svc.CreateSource(ctx, "ns", webhookcfg.SourceInput{EventName: "order.paid"})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	stripe := domain.SchemeStripe
	updated, _, err := svc.UpdateSource(ctx, "ns", created.ID, webhookcfg.SourcePatch{Scheme: &stripe})
	if err != nil {
		t.Fatalf("update: %v", err)
	}
	if updated.Scheme != domain.SchemeStripe {
		t.Fatalf("scheme = %q, want %q after update", updated.Scheme, domain.SchemeStripe)
	}
}

func TestRedeliverDeliveryDelegatesToStore(t *testing.T) {
	ctx := context.Background()
	store := newFakeStore()
	svc := newService(t, store)

	if err := svc.RedeliverDelivery(ctx, "ns", "d1", ""); err != nil {
		t.Fatalf("redeliver: %v", err)
	}
	if len(store.redelivered) != 1 || store.redelivered[0] != "d1" {
		t.Fatalf("redelivered = %v, want [d1]", store.redelivered)
	}
}

func TestCreateTrimsWhitespaceScopingFields(t *testing.T) {
	ctx := context.Background()
	store := newFakeStore()
	svc := newService(t, store)

	e, _, err := svc.CreateEndpoint(ctx, "ns", webhookcfg.EndpointInput{
		Name: "  edge  ", App: "  billing  ", URL: "https://hooks.test/x",
		EventTypes: []domain.WebhookEventType{domain.RunFailedEvent},
	})
	if err != nil {
		t.Fatalf("create endpoint: %v", err)
	}
	if e.Name != "edge" || e.App != "billing" {
		t.Fatalf("endpoint trim = name=%q app=%q, want name=edge app=billing", e.Name, e.App)
	}

	r, _, err := svc.CreateSource(ctx, "ns", webhookcfg.SourceInput{
		EventName: "stripe.charge", App: "  inbound  ", TargetApp: "  worker  ",
	})
	if err != nil {
		t.Fatalf("create source: %v", err)
	}
	if r.App != "inbound" || r.TargetApp != "worker" {
		t.Fatalf("source trim = app=%q target=%q, want app=inbound target=worker", r.App, r.TargetApp)
	}
}
