package webhookdelivery

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/internal/adapter/signing"
	"github.com/anbturki/durarun/internal/egress"
	"github.com/anbturki/durarun/internal/secretbox"
)

const (
	allowLoopback = "127.0.0.0/8,::1/128"
	namespace     = "namespace-a"
	disableAfter  = 120 * time.Hour
)

var (
	endpointSecret = placeholderSecret(0x00)
	rotatedSecret  = placeholderSecret(0x01)
)

// placeholderSecret is a Standard Webhooks secret of one repeated byte, the shortest allowed.
func placeholderSecret(fill byte) string {
	key := bytes.Repeat([]byte{fill}, domain.WebhookSecretMinBytes)
	return domain.WebhookSecretPrefix + base64.StdEncoding.EncodeToString(key)
}

var testSchedule = []time.Duration{0, 5 * time.Second, 5 * time.Minute}

type seqIDs struct{ n atomic.Int64 }

func (s *seqIDs) NewID() string { return "a" + itoa(s.n.Add(1)) }

func itoa(n int64) string {
	if n == 0 {
		return "0"
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b[i:])
}

type standardSigners struct{}

func (standardSigners) NewSigner(secrets ...string) (Signer, error) {
	return signing.NewStandardWebhooks(secrets...)
}

type harness struct {
	sweeper  *Sweeper
	store    *fake.StateStore
	clock    *fake.Clock
	cipher   *secretbox.Cipher
	events   *capturedEvents
	attempts *recordedAttempts
}

type capturedEvents struct {
	mu   sync.Mutex
	sent []domain.WebhookEvent
}

func (c *capturedEvents) Send(_ context.Context, ev domain.WebhookEvent) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sent = append(c.sent, ev)
}

func (c *capturedEvents) all() []domain.WebhookEvent {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.sent)
}

// recordedAttempts keeps each attempt as the sweeper handed it to the store, RequestBytes
// included, which the store counts and does not keep.
type recordedAttempts struct {
	DeliveryStore
	mu  sync.Mutex
	got []domain.WebhookDeliveryAttempt
}

func (r *recordedAttempts) RecordWebhookAttempt(ctx context.Context, a domain.WebhookDeliveryAttempt) error {
	r.mu.Lock()
	r.got = append(r.got, a)
	r.mu.Unlock()
	return r.DeliveryStore.RecordWebhookAttempt(ctx, a)
}

func (r *recordedAttempts) all() []domain.WebhookDeliveryAttempt {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.got)
}

type option func(*Deps)

func withWorkers(n int) option { return func(d *Deps) { d.Workers = n } }

func newHarness(t *testing.T, opts ...option) *harness {
	t.Helper()
	clk := fake.NewClock(time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC))
	store := fake.NewStateStore(clk, domain.NoReservedApps{}, fake.WithNamespaces(namespace))
	cipher, err := secretbox.New(make([]byte, secretbox.KeyLen))
	if err != nil {
		t.Fatalf("cipher: %v", err)
	}
	policy, err := egress.NewPolicy(allowLoopback)
	if err != nil {
		t.Fatalf("egress: %v", err)
	}
	client := &http.Client{
		Timeout:       2 * time.Second,
		Transport:     &http.Transport{DialContext: policy.DialContext},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	events := &capturedEvents{}
	attempts := &recordedAttempts{DeliveryStore: store}
	deps := Deps{
		Store: attempts, Events: events, Clock: clk, IDGen: &seqIDs{}, Cipher: cipher, Client: client, Signers: standardSigners{},
		Retry:    RetryPolicy{Schedule: testSchedule, Jitter: 0.2, RetryAfterMax: time.Hour},
		Health:   Health{AutoDisable: true, DisableAfter: disableAfter},
		Throttle: domain.WebhookThrottlePolicy{MinDelay: time.Second, MaxDelay: time.Minute, RetryAfterMax: time.Hour},
		Log:      slog.New(slog.NewTextHandler(io.Discard, nil)), Owner: "engine-test",
		Workers: 8, EndpointConcurrency: 4, Interval: time.Second, LeaseMs: 30_000,
	}
	for _, o := range opts {
		o(&deps)
	}
	return &harness{sweeper: New(deps), store: store, clock: clk, cipher: cipher, events: events, attempts: attempts}
}

func (h *harness) seal(t *testing.T, secret string) []byte {
	t.Helper()
	sealed, err := h.cipher.Seal([]byte(secret))
	if err != nil {
		t.Fatalf("seal: %v", err)
	}
	return sealed
}

func (h *harness) addEndpoint(t *testing.T, id, url string, edit ...func(*domain.WebhookEndpoint)) {
	t.Helper()
	now := h.clock.Now()
	e := domain.WebhookEndpoint{
		ID: id, NamespaceID: namespace, App: "shop", URL: url, Scheme: domain.SchemeStandardWebhooks,
		SecretEnc: h.seal(t, endpointSecret), EventTypes: []domain.WebhookEventType{domain.RunFailedEvent},
		Enabled: true, CreatedAt: now, UpdatedAt: now,
	}
	for _, f := range edit {
		f(&e)
	}
	if err := h.store.CreateWebhookEndpoint(context.Background(), e); err != nil {
		t.Fatalf("endpoint: %v", err)
	}
}

func (h *harness) enqueue(t *testing.T, d domain.WebhookDelivery) {
	t.Helper()
	now := h.clock.Now()
	d.NamespaceID, d.Status, d.NextAttemptAt, d.CreatedAt, d.UpdatedAt = namespace, domain.DeliveryPending, &now, now, now
	if d.MaxAttempts == 0 {
		d.MaxAttempts = len(testSchedule)
	}
	if _, err := h.store.EnqueueWebhookDelivery(context.Background(), d); err != nil {
		t.Fatalf("enqueue: %v", err)
	}
}

func (h *harness) sweep() {
	h.sweeper.Sweep(context.Background())
	h.sweeper.wg.Wait()
}

func (h *harness) get(t *testing.T, id string) (domain.WebhookDelivery, []domain.WebhookDeliveryAttempt) {
	t.Helper()
	d, attempts, err := h.store.GetWebhookDelivery(context.Background(), id)
	if err != nil {
		t.Fatalf("delivery %q: %v", id, err)
	}
	return d, attempts
}

func (h *harness) endpoint(t *testing.T, id string) domain.WebhookEndpoint {
	t.Helper()
	e, err := h.store.GetWebhookEndpoint(context.Background(), id)
	if err != nil {
		t.Fatalf("endpoint %q: %v", id, err)
	}
	return e
}

func endpointDelivery(id, url string) domain.WebhookDelivery {
	return domain.WebhookDelivery{
		ID: id, EventID: "evt-" + id, App: "shop", EndpointID: "e1", URL: url, EventType: domain.RunFailedEvent,
		SourceRunID: "run-1", Payload: json.RawMessage(`{"type":"workflows/run.failed"}`),
	}
}

func answering(t *testing.T, status int, headers map[string]string) (*httptest.Server, *atomic.Int64) {
	t.Helper()
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		for k, v := range headers {
			w.Header().Set(k, v)
		}
		w.WriteHeader(status)
	}))
	t.Cleanup(srv.Close)
	return srv, &hits
}

// standardSignature is the spec's scheme computed here, apart from the signer.
func standardSignature(t *testing.T, secret, msgID, timestamp string, body []byte) string {
	t.Helper()
	key, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(secret, domain.WebhookSecretPrefix))
	if err != nil {
		t.Fatalf("secret: %v", err)
	}
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(msgID + "." + timestamp + "."))
	mac.Write(body)
	return "v1," + base64.StdEncoding.EncodeToString(mac.Sum(nil))
}

func TestASignedDeliveryCarriesTheStandardWebhooksHeaders(t *testing.T) {
	var got http.Header
	var gotBody []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Clone()
		gotBody, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	h := newHarness(t)
	h.addEndpoint(t, "e1", srv.URL)
	h.enqueue(t, endpointDelivery("d1", srv.URL))
	h.sweep()

	d, attempts := h.get(t, "d1")
	if d.Status != domain.DeliverySucceeded || d.Attempts != 1 || len(attempts) != 1 || attempts[0].Outcome != domain.AttemptSucceeded {
		t.Fatalf("delivery = %+v, attempts = %+v, want one success", d, attempts)
	}
	if string(gotBody) != `{"type":"workflows/run.failed"}` {
		t.Fatalf("body = %q, want the payload byte for byte", gotBody)
	}
	if got.Get("webhook-id") != "evt-d1" || got.Get("webhook-timestamp") == "" {
		t.Fatalf("headers = %v, want webhook-id of the event and a webhook-timestamp", got)
	}
	want := standardSignature(t, endpointSecret, "evt-d1", got.Get("webhook-timestamp"), gotBody)
	if got.Get("webhook-signature") != want {
		t.Fatalf("webhook-signature = %q, want %q", got.Get("webhook-signature"), want)
	}
	for _, legacy := range []string{"X-Duraton-Signature", "X-Duraton-Id", "X-Duraton-Event", "X-Duraton-Timestamp"} {
		if got.Get(legacy) != "" {
			t.Fatalf("%s was sent; the Standard Webhooks headers replace it", legacy)
		}
	}
	rh := attempts[0].RequestHeaders
	if rh[headerSignature] != want || rh[headerContentType] != contentTypeJSON || rh[headerUserAgent] != webhookUserAgent {
		t.Fatalf("recorded request headers = %v, want the set sent", rh)
	}
	if len(attempts[0].ResponseHeaders) == 0 {
		t.Fatal("the attempt did not record the receiver's response headers")
	}
	if e := h.endpoint(t, "e1"); e.FailingSince != nil || !e.Enabled {
		t.Fatalf("endpoint after a success = %+v", e)
	}
}

func TestADeliveryWithoutAnEventIDIsSentUnderItsOwnID(t *testing.T) {
	var gotID string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotID = r.Header.Get("webhook-id")
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	h := newHarness(t)
	h.addEndpoint(t, "e1", srv.URL)
	d := endpointDelivery("d1", srv.URL)
	d.EventID = ""
	h.enqueue(t, d)
	h.sweep()
	if gotID != "d1" {
		t.Fatalf("webhook-id = %q, want the delivery id", gotID)
	}
}

func TestARotatedEndpointSignsWithBothSecretsDuringTheOverlap(t *testing.T) {
	var sent []http.Header
	var bodies [][]byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		sent, bodies = append(sent, r.Header.Clone()), append(bodies, body)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	h := newHarness(t)
	expires := h.clock.Now().Add(time.Hour)
	h.addEndpoint(t, "e1", srv.URL, func(e *domain.WebhookEndpoint) {
		e.SecretEnc, e.PreviousSecretEnc, e.PreviousSecretExpiresAt = h.seal(t, rotatedSecret), h.seal(t, endpointSecret), &expires
	})
	h.enqueue(t, endpointDelivery("d1", srv.URL))
	h.sweep()
	h.clock.Advance(time.Hour)
	h.enqueue(t, endpointDelivery("d2", srv.URL))
	h.sweep()

	if len(sent) != 2 {
		t.Fatalf("deliveries = %d, want 2", len(sent))
	}
	signedWith := func(i int, secrets ...string) string {
		parts := make([]string, len(secrets))
		for j, secret := range secrets {
			parts[j] = standardSignature(t, secret, sent[i].Get("webhook-id"), sent[i].Get("webhook-timestamp"), bodies[i])
		}
		return strings.Join(parts, " ")
	}
	if got, want := sent[0].Get("webhook-signature"), signedWith(0, rotatedSecret, endpointSecret); got != want {
		t.Fatalf("during the overlap = %q, want the new secret's then the old one's: %q", got, want)
	}
	if got, want := sent[1].Get("webhook-signature"), signedWith(1, rotatedSecret); got != want {
		t.Fatalf("after the overlap = %q, want the new secret's only: %q", got, want)
	}
}

func TestSweeperRedactsSensitiveResponseHeaders(t *testing.T) {
	srv, _ := answering(t, http.StatusOK, map[string]string{
		"Set-Cookie": "session=super-secret", "X-Api-Key": "sk-live-leak", "X-Amz-Security-Token": "aws-token", "X-Request-Id": "req-123",
	})
	h := newHarness(t)
	h.addEndpoint(t, "e1", srv.URL)
	h.enqueue(t, endpointDelivery("d1", srv.URL))
	h.sweep()

	_, attempts := h.get(t, "d1")
	rh := attempts[0].ResponseHeaders
	for _, name := range []string{"Set-Cookie", "X-Api-Key", "X-Amz-Security-Token"} {
		if got := rh[name]; got != redactedHeaderValue {
			t.Fatalf("response header %s = %q, want it redacted", name, got)
		}
	}
	if rh["X-Request-Id"] != "req-123" {
		t.Fatalf("X-Request-Id = %q, want it kept", rh["X-Request-Id"])
	}
}

func TestAFailedDeliveryWaitsItsSlotOfTheScheduleThenExhausts(t *testing.T) {
	srv, hits := answering(t, http.StatusInternalServerError, nil)
	h := newHarness(t)
	h.addEndpoint(t, "e1", srv.URL)
	h.enqueue(t, endpointDelivery("d1", srv.URL))

	for attempt, wait := range testSchedule[1:] {
		h.sweep()
		d, _ := h.get(t, "d1")
		if d.Status != domain.DeliveryFailed || d.NextAttemptAt == nil || !d.NextAttemptAt.Equal(h.clock.Now().Add(wait)) {
			t.Fatalf("after attempt %d: %+v, want failed and due in %v", attempt+1, d, wait)
		}
		h.clock.Advance(wait - time.Millisecond)
		h.sweep()
		if hits.Load() != int64(attempt+1) {
			t.Fatalf("attempt %d was retried before its slot", attempt+1)
		}
		h.clock.Advance(time.Millisecond)
	}
	h.sweep()
	d, attempts := h.get(t, "d1")
	if d.Status != domain.DeliveryExhausted || len(attempts) != len(testSchedule) {
		t.Fatalf("after the schedule: %s with %d attempts, want exhausted after %d", d.Status, len(attempts), len(testSchedule))
	}
}

func TestTheRetryWaitIsJitteredWithinItsBound(t *testing.T) {
	slot := testSchedule[1]
	for random, want := range map[float64]time.Duration{0: slot * 8 / 10, 0.5: slot, 0.75: slot * 11 / 10} {
		policy := RetryPolicy{Schedule: testSchedule, Jitter: 0.2, RetryAfterMax: time.Hour, Random: func() float64 { return random }}
		if got := policy.Delay(1, 0); got != want {
			t.Errorf("random %v: delay %v, want %v", random, got, want)
		}
	}
	past := RetryPolicy{Schedule: testSchedule}
	if got := past.Delay(len(testSchedule)+3, 0); got != testSchedule[len(testSchedule)-1] {
		t.Errorf("past the schedule: delay %v, want its last slot", got)
	}
}

func TestRetryAfterIsWaitedWhenLongerAndBounded(t *testing.T) {
	now := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	cases := map[string]struct {
		status int
		header string
		want   time.Duration
	}{
		"seconds on 429":         {http.StatusTooManyRequests, "120", 120 * time.Second},
		"a date on 503":          {http.StatusServiceUnavailable, now.Add(10 * time.Minute).Format(http.TimeFormat), 10 * time.Minute},
		"past the bound":         {http.StatusTooManyRequests, "86400", time.Hour},
		"shorter than the slot":  {http.StatusTooManyRequests, "1", testSchedule[1]},
		"on a 500 it is ignored": {http.StatusInternalServerError, "120", testSchedule[1]},
		"seconds on 502":         {http.StatusBadGateway, "120", 120 * time.Second},
		"seconds on 504":         {http.StatusGatewayTimeout, "120", 120 * time.Second},
		"garbage":                {http.StatusTooManyRequests, "soon", testSchedule[1]},
		"negative":               {http.StatusTooManyRequests, "-5", testSchedule[1]},
		"a huge number":          {http.StatusTooManyRequests, "99999999999999999", time.Hour},
	}
	policy := RetryPolicy{Schedule: testSchedule, RetryAfterMax: time.Hour}
	for name, c := range cases {
		resp := &http.Response{StatusCode: c.status, Header: http.Header{"Retry-After": {c.header}}}
		if got := policy.Delay(1, retryAfter(resp, now)); got != c.want {
			t.Errorf("%s: delay %v, want %v", name, got, c.want)
		}
	}
}

func TestA429IsRetriedAfterItsRetryAfter(t *testing.T) {
	srv, _ := answering(t, http.StatusTooManyRequests, map[string]string{"Retry-After": "600"})
	h := newHarness(t)
	h.addEndpoint(t, "e1", srv.URL)
	h.enqueue(t, endpointDelivery("d1", srv.URL))
	h.sweep()
	d, _ := h.get(t, "d1")
	if d.Status != domain.DeliveryFailed || !d.NextAttemptAt.Equal(h.clock.Now().Add(10*time.Minute)) {
		t.Fatalf("delivery = %+v, want failed and due in 10 minutes", d)
	}
}

func TestStatusesSettleAsTheSpecSays(t *testing.T) {
	cases := map[int]domain.DeliveryStatus{
		http.StatusRequestTimeout:      domain.DeliveryFailed,
		http.StatusTooManyRequests:     domain.DeliveryFailed,
		http.StatusBadGateway:          domain.DeliveryFailed,
		http.StatusBadRequest:          domain.DeliveryDead,
		http.StatusUnauthorized:        domain.DeliveryDead,
		http.StatusNotModified:         domain.DeliveryDead,
		http.StatusGone:                domain.DeliveryDead,
		http.StatusNoContent:           domain.DeliverySucceeded,
		http.StatusInternalServerError: domain.DeliveryFailed,
	}
	for status, want := range cases {
		srv, _ := answering(t, status, nil)
		h := newHarness(t)
		h.addEndpoint(t, "e1", srv.URL)
		h.enqueue(t, endpointDelivery("d1", srv.URL))
		h.sweep()
		if d, _ := h.get(t, "d1"); d.Status != want {
			t.Errorf("%d: status %s, want %s", status, d.Status, want)
		}
	}
}

func TestA410DisablesTheEndpointAndStopsSending(t *testing.T) {
	srv, hits := answering(t, http.StatusGone, nil)
	h := newHarness(t)
	h.addEndpoint(t, "e1", srv.URL)
	h.enqueue(t, endpointDelivery("d1", srv.URL))
	h.enqueue(t, endpointDelivery("d2", srv.URL))
	h.sweeper.deliver(context.Background(), h.claimOne(t, "d1"))

	if e := h.endpoint(t, "e1"); e.Enabled || e.DisabledReason != domain.WebhookDisabledGone {
		t.Fatalf("endpoint = %+v, want disabled as gone", e)
	}
	h.sweep()
	d, attempts := h.get(t, "d2")
	if hits.Load() != 1 || d.Status != domain.DeliveryDead || attempts[0].Outcome != domain.AttemptSkipped {
		t.Fatalf("after the 410: %d posts, d2 %s %+v; want no post and d2 dead as skipped", hits.Load(), d.Status, attempts)
	}
}

// claimOne leases one delivery by claiming with a limit of one; the others stay pending.
func (h *harness) claimOne(t *testing.T, id string) domain.WebhookDelivery {
	t.Helper()
	claimed, err := h.store.ClaimDueWebhookDeliveries(context.Background(), domain.ClaimWebhookDeliveriesInput{
		Owner: "engine-test", Lease: 30 * time.Second, Now: h.clock.Now(), Limit: 1, EndpointConcurrency: 4,
	})
	if err != nil || len(claimed) != 1 || claimed[0].ID != id {
		t.Fatalf("claim = %+v, %v; want %s", claimed, err, id)
	}
	return claimed[0]
}

func TestAnEndpointFailingPastTheWindowIsDisabled(t *testing.T) {
	srv, _ := answering(t, http.StatusInternalServerError, nil)
	h := newHarness(t)
	failingSince := h.clock.Now().Add(-disableAfter + time.Minute)
	h.addEndpoint(t, "e1", srv.URL, func(e *domain.WebhookEndpoint) { e.FailingSince = &failingSince })
	h.enqueue(t, endpointDelivery("d1", srv.URL))
	h.sweep()
	if e := h.endpoint(t, "e1"); !e.Enabled || e.FailingSince == nil || !e.FailingSince.Equal(failingSince) {
		t.Fatalf("endpoint inside the window = %+v, want enabled and its streak kept", e)
	}
	h.clock.Advance(time.Minute)
	h.enqueue(t, endpointDelivery("d2", srv.URL))
	h.sweep()
	if e := h.endpoint(t, "e1"); e.Enabled || e.DisabledReason != domain.WebhookDisabledFailing {
		t.Fatalf("endpoint past the window = %+v, want disabled as failing", e)
	}
}

func TestAutoDisableOffKeepsAFailingEndpoint(t *testing.T) {
	srv, _ := answering(t, http.StatusInternalServerError, nil)
	h := newHarness(t, func(d *Deps) { d.Health.AutoDisable = false })
	failingSince := h.clock.Now().Add(-10 * disableAfter)
	h.addEndpoint(t, "e1", srv.URL, func(e *domain.WebhookEndpoint) { e.FailingSince = &failingSince })
	h.enqueue(t, endpointDelivery("d1", srv.URL))
	h.sweep()
	if e := h.endpoint(t, "e1"); !e.Enabled {
		t.Fatalf("endpoint = %+v, want it kept on", e)
	}
}

func TestASuccessEndsTheFailingStreak(t *testing.T) {
	srv, _ := answering(t, http.StatusOK, nil)
	h := newHarness(t)
	failingSince := h.clock.Now().Add(-time.Hour)
	h.addEndpoint(t, "e1", srv.URL, func(e *domain.WebhookEndpoint) { e.FailingSince = &failingSince })
	h.enqueue(t, endpointDelivery("d1", srv.URL))
	h.sweep()
	if e := h.endpoint(t, "e1"); e.FailingSince != nil {
		t.Fatalf("endpoint = %+v, want no failing streak", e)
	}
}

func TestSweeperDoesNotFollowRedirect(t *testing.T) {
	sink, sinkHits := answering(t, http.StatusOK, nil)
	redirector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, sink.URL, http.StatusFound)
	}))
	defer redirector.Close()

	h := newHarness(t)
	h.addEndpoint(t, "e1", redirector.URL)
	h.enqueue(t, endpointDelivery("d1", redirector.URL))
	h.sweep()

	d, attempts := h.get(t, "d1")
	if d.Status != domain.DeliveryDead || sinkHits.Load() != 0 {
		t.Fatalf("status = %s, sink hits %d: want dead and the redirect not followed", d.Status, sinkHits.Load())
	}
	if len(attempts) != 1 || attempts[0].StatusCode != http.StatusFound {
		t.Fatalf("attempts = %+v, want one recording the 302", attempts)
	}
}

func TestSweeperCustomSendIsUnsigned(t *testing.T) {
	var got http.Header
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Clone()
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	h := newHarness(t)
	h.enqueue(t, domain.WebhookDelivery{
		ID: "d1", App: "shop", URL: srv.URL, EventType: domain.WebhookCustomSend,
		SourceRunID: "run-1", Payload: json.RawMessage(`{"hi":1}`),
	})
	h.sweep()

	if d, _ := h.get(t, "d1"); d.Status != domain.DeliverySucceeded {
		t.Fatalf("status = %s, want succeeded", d.Status)
	}
	if got.Get("webhook-signature") != "" || got.Get("webhook-id") != "d1" {
		t.Fatalf("headers = %v, want an id and no signature: a custom send has no endpoint secret", got)
	}
}

// A ctx.webhook.send to a registered endpoint is signed with the endpoint's secret under the
// delivery's own id, is metered like any attempt, and counts toward the endpoint's health.
func TestAnEndpointSendIsSignedWithTheEndpointSecret(t *testing.T) {
	var got http.Header
	var gotBody []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Clone()
		gotBody, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	h := newHarness(t)
	failingSince := h.clock.Now().Add(-time.Hour)
	h.addEndpoint(t, "e1", srv.URL, func(e *domain.WebhookEndpoint) { e.FailingSince = &failingSince })
	h.enqueue(t, domain.WebhookDelivery{
		ID: "send-1", App: "shop", EndpointID: "e1", URL: srv.URL, EventType: domain.WebhookCustomSend,
		SourceRunID: "run-1", Payload: json.RawMessage(`{"type":"order.shipped","timestamp":"2030-01-01T00:00:00Z","data":{"id":7}}`),
	})
	h.sweep()

	if d, _ := h.get(t, "send-1"); d.Status != domain.DeliverySucceeded {
		t.Fatalf("status = %s, want succeeded", d.Status)
	}
	want := standardSignature(t, endpointSecret, "send-1", got.Get("webhook-timestamp"), gotBody)
	if got.Get("webhook-id") != "send-1" || got.Get("webhook-signature") != want {
		t.Fatalf("headers = %v, want webhook-id send-1 and signature %s", got, want)
	}
	if attempts := h.attempts.all(); len(attempts) != 1 || attempts[0].RequestBytes != len(gotBody) {
		t.Fatalf("attempts = %+v, want one metered attempt of %d bytes", attempts, len(gotBody))
	}
	if e := h.endpoint(t, "e1"); e.FailingSince != nil {
		t.Fatalf("failing since = %v, want the send's success to end the streak", e.FailingSince)
	}
}

// TestSweeperBlocksSSRFTarget is the regression test for #97: a URL that resolves to a
// link-local or metadata address is refused by the egress-guarded dialer before any
// connection, and settles dead in one attempt.
func TestSweeperBlocksSSRFTarget(t *testing.T) {
	h := newHarness(t)
	target := "http://169.254.169.254/latest/meta-data/"
	h.addEndpoint(t, "e1", target)
	h.enqueue(t, endpointDelivery("d1", target))
	h.sweep()

	d, attempts := h.get(t, "d1")
	if d.Status != domain.DeliveryDead || len(attempts) != 1 || attempts[0].Outcome != domain.AttemptConnectionError {
		t.Fatalf("delivery %s, attempts %+v: want dead in one connection-error attempt", d.Status, attempts)
	}
	if !strings.Contains(attempts[0].Error, "egress blocked") {
		t.Fatalf("attempt error = %q, want it to name the egress block", attempts[0].Error)
	}
	if e := h.endpoint(t, "e1"); e.FailingSince != nil {
		t.Fatalf("endpoint = %+v: a blocked target never reached it", e)
	}
}

// Two engines drain the same row; a delivery another engine holds under a live lease is
// not sent again, or the subscriber receives it once per engine.
func TestSweeperDoesNotDeliverWhatAnotherEngineHolds(t *testing.T) {
	srv, hits := answering(t, http.StatusOK, nil)
	h := newHarness(t)
	h.addEndpoint(t, "e1", srv.URL)
	h.enqueue(t, endpointDelivery("d1", srv.URL))
	h.claimOne(t, "d1")
	h.sweep()
	if hits.Load() != 0 {
		t.Fatalf("POSTed %d times without the lease, want 0", hits.Load())
	}
}

func TestASweepFillsOnlyItsIdleWorkers(t *testing.T) {
	release := make(chan struct{})
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		<-release
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	h := newHarness(t, withWorkers(2))
	h.addEndpoint(t, "e1", srv.URL)
	for _, id := range []string{"d1", "d2", "d3"} {
		h.enqueue(t, endpointDelivery(id, srv.URL))
	}
	h.sweeper.Sweep(context.Background())
	deadline := time.Now().Add(2 * time.Second)
	for hits.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	h.sweeper.Sweep(context.Background())
	if hits.Load() != 2 {
		t.Fatalf("in flight = %d, want the 2 workers busy and the third left due", hits.Load())
	}
	close(release)
	h.sweeper.wg.Wait()
	h.sweep()
	if d, _ := h.get(t, "d3"); d.Status != domain.DeliverySucceeded {
		t.Fatalf("d3 = %s, want sent once a worker was free", d.Status)
	}
}

func TestRunWaitsForTheDeliveriesInFlight(t *testing.T) {
	srv, _ := answering(t, http.StatusOK, nil)
	h := newHarness(t, func(d *Deps) { d.Interval = time.Millisecond })
	h.addEndpoint(t, "e1", srv.URL)
	h.enqueue(t, endpointDelivery("d1", srv.URL))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { h.sweeper.Run(ctx); close(done) }()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if d, _ := h.get(t, "d1"); d.Status == domain.DeliverySucceeded {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	<-done
	if d, _ := h.get(t, "d1"); d.Status != domain.DeliverySucceeded {
		t.Fatalf("d1 = %s, want delivered", d.Status)
	}
}

// deliver detaches from ctx, so a delivery claimed just as shutdown lands is still settled.
func TestDeliverSettlesAfterTheSweepContextIsCancelled(t *testing.T) {
	srv, _ := answering(t, http.StatusOK, nil)
	h := newHarness(t)
	h.addEndpoint(t, "e1", srv.URL)
	h.enqueue(t, endpointDelivery("d1", srv.URL))
	claimed := h.claimOne(t, "d1")

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	h.sweeper.deliver(ctx, claimed)

	if d, _ := h.get(t, "d1"); d.Status != domain.DeliverySucceeded || d.LeaseOwner != "" {
		t.Fatalf("delivery = %+v after cancellation, want it settled", d)
	}
}

func TestAnAttemptThatSentARequestCarriesItsBodyBytes(t *testing.T) {
	srv, _ := answering(t, http.StatusOK, nil)
	h := newHarness(t)
	h.addEndpoint(t, "e1", srv.URL)
	sent := endpointDelivery("d1", srv.URL)
	h.enqueue(t, sent)
	h.addEndpoint(t, "off", srv.URL+"/off", func(e *domain.WebhookEndpoint) { e.Enabled = false })
	skipped := endpointDelivery("d2", srv.URL+"/off")
	skipped.EndpointID = "off"
	h.enqueue(t, skipped)
	h.sweep()

	bytes := map[string]int{}
	for _, a := range h.attempts.all() {
		bytes[a.DeliveryID] = a.RequestBytes
	}
	if bytes["d1"] != len(sent.Payload) || bytes["d2"] != 0 {
		t.Fatalf("request bytes = %v, want d1 %d and d2 (never sent) 0", bytes, len(sent.Payload))
	}
}

func TestAnEndpointTurnedOffSendsEndpointDisabled(t *testing.T) {
	srv, _ := answering(t, http.StatusGone, nil)
	h := newHarness(t)
	h.addEndpoint(t, "e1", srv.URL)
	h.enqueue(t, endpointDelivery("d1", srv.URL))
	h.sweep()

	events := h.events.all()
	if len(events) != 1 {
		t.Fatalf("events = %+v, want one", events)
	}
	ev := events[0]
	var data domain.WebhookEndpointEventData
	if err := json.Unmarshal(ev.Data, &data); err != nil {
		t.Fatalf("data: %v", err)
	}
	if ev.Type != domain.WebhookEndpointDisabledEvent || ev.NamespaceID != namespace || ev.Except != "e1" || ev.ID == "" ||
		ev.SubjectID != "e1" || data != (domain.WebhookEndpointEventData{EndpointID: "e1", Reason: domain.WebhookDisabledGone}) {
		t.Fatalf("event = %+v, data %+v", ev, data)
	}
}

func TestAnEndpointFailingPastTheWindowSendsEndpointDisabled(t *testing.T) {
	srv, _ := answering(t, http.StatusInternalServerError, nil)
	h := newHarness(t)
	failingSince := h.clock.Now().Add(-disableAfter)
	h.addEndpoint(t, "e1", srv.URL, func(e *domain.WebhookEndpoint) { e.FailingSince = &failingSince })
	h.enqueue(t, endpointDelivery("d1", srv.URL))
	h.sweep()
	events := h.events.all()
	if len(events) != 1 || events[0].Type != domain.WebhookEndpointDisabledEvent || !strings.Contains(string(events[0].Data), `"reason":"failing"`) {
		t.Fatalf("events = %+v, want endpoint.disabled as failing", events)
	}
}

func TestAnExhaustedDeliverySendsDeliveryExhausted(t *testing.T) {
	srv, _ := answering(t, http.StatusInternalServerError, nil)
	h := newHarness(t, func(d *Deps) { d.Health.AutoDisable = false })
	h.addEndpoint(t, "e1", srv.URL)
	exhausting := endpointDelivery("d1", srv.URL)
	exhausting.MaxAttempts = 1
	h.enqueue(t, exhausting)
	h.sweep()

	events := h.events.all()
	if len(events) != 1 {
		t.Fatalf("events = %+v, want one", events)
	}
	ev := events[0]
	var data domain.WebhookDeliveryExhaustedData
	if err := json.Unmarshal(ev.Data, &data); err != nil {
		t.Fatalf("data: %v", err)
	}
	want := domain.WebhookDeliveryExhaustedData{EndpointID: "e1", DeliveryID: "d1", EventID: "evt-d1", EventType: domain.RunFailedEvent, Attempts: 1}
	if ev.Type != domain.WebhookDeliveryExhaustedEvent || ev.Except != "e1" || ev.SubjectID != "d1" || data != want {
		t.Fatalf("event = %+v, data %+v; want %+v", ev, data, want)
	}
}

// The loop guard: a webhooks/ event or a custom send that exhausts raises nothing.
func TestAnExhaustedWebhooksEventOrSendRaisesNothing(t *testing.T) {
	srv, _ := answering(t, http.StatusInternalServerError, nil)
	h := newHarness(t, func(d *Deps) { d.Health.AutoDisable = false })
	h.addEndpoint(t, "e1", srv.URL)
	notice := endpointDelivery("d1", srv.URL)
	notice.EventType, notice.MaxAttempts = domain.WebhookDeliveryExhaustedEvent, 1
	h.enqueue(t, notice)
	send := domain.WebhookDelivery{ID: "d2", App: "shop", URL: srv.URL, EventType: domain.WebhookCustomSend, MaxAttempts: 1}
	h.enqueue(t, send)
	endpointSend := domain.WebhookDelivery{ID: "d3", App: "shop", EndpointID: "e1", URL: srv.URL, EventType: domain.WebhookCustomSend, MaxAttempts: 1}
	h.enqueue(t, endpointSend)
	h.sweep()
	for _, id := range []string{"d1", "d2", "d3"} {
		if d, _ := h.get(t, id); d.Status != domain.DeliveryExhausted {
			t.Fatalf("%s: %s, want exhausted", id, d.Status)
		}
	}
	if events := h.events.all(); len(events) != 0 {
		t.Fatalf("events = %+v, want none", events)
	}
}

// An owner who moves an endpoint to a new URL moves its pending retries too: the attempt
// goes where the endpoint now points, signed with its secret, never to the URL stored at
// enqueue.
func TestARetryGoesToTheEndpointsCurrentURL(t *testing.T) {
	old, oldHits := answering(t, http.StatusOK, nil)
	moved, movedHits := answering(t, http.StatusOK, nil)
	h := newHarness(t)
	h.addEndpoint(t, "e1", moved.URL)
	h.enqueue(t, endpointDelivery("d1", old.URL))
	h.sweep()

	if oldHits.Load() != 0 || movedHits.Load() != 1 {
		t.Fatalf("hits old %d, moved %d: want the attempt at the endpoint's current URL", oldHits.Load(), movedHits.Load())
	}
	if d, _ := h.get(t, "d1"); d.Status != domain.DeliverySucceeded {
		t.Fatalf("delivery = %+v, want succeeded", d)
	}
}
