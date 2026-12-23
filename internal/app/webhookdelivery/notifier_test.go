package webhookdelivery

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/internal/app/webhookcfg"
	"github.com/anbturki/durarun/protocol"
)

// stubEnqueuer stands in for the two store calls the notifier makes. Which endpoints a
// given (app, kind) resolves to is ListEndpointsForEvent's contract, proved against
// Postgres in internal/adapter/sqlstore/webhook_test.go, and the ON CONFLICT that makes a
// second enqueue of the same id a no-op is EnqueueWebhookDelivery's. What is left here is
// the notifier's own behaviour: the deterministic id it derives, the payload it builds,
// one delivery per subscribed endpoint, and that nothing it does can fail a run.
type stubEnqueuer struct {
	endpoints []domain.WebhookEndpoint
	listErr   error

	enqueueErr error
	getErr     error
	enqueued   []domain.WebhookDelivery
}

func (s *stubEnqueuer) ListEndpointsForEvent(_ context.Context, _, app string, eventType domain.WebhookEventType) ([]domain.WebhookEndpoint, error) {
	var out []domain.WebhookEndpoint
	for _, e := range s.endpoints {
		if e.Subscribes(app, eventType) {
			out = append(out, e)
		}
	}
	return out, s.listErr
}

func (s *stubEnqueuer) EnqueueWebhookDelivery(_ context.Context, d domain.WebhookDelivery) (bool, error) {
	if s.enqueueErr != nil {
		return false, s.enqueueErr
	}
	for _, existing := range s.enqueued {
		if existing.ID == d.ID {
			return false, nil
		}
	}
	s.enqueued = append(s.enqueued, d)
	return true, nil
}

func (s *stubEnqueuer) GetWebhookEndpoint(_ context.Context, id string) (domain.WebhookEndpoint, error) {
	if s.getErr != nil {
		return domain.WebhookEndpoint{}, s.getErr
	}
	for _, e := range s.endpoints {
		if e.ID == id {
			return e, nil
		}
	}
	return domain.WebhookEndpoint{}, domain.ErrWebhookEndpointNotFound
}

func (s *stubEnqueuer) endpoint(id string) {
	s.endpoints = append(s.endpoints, domain.WebhookEndpoint{
		ID: id, NamespaceID: "namespace-a", App: "shop", URL: "https://hooks.example/" + id,
		Scheme: domain.SchemeHMACSHA256, SecretEnc: []byte{0x01}, Enabled: true,
		EventTypes: []domain.WebhookEventType{domain.RunSucceededEvent, domain.RunFailedEvent, domain.RunCancelledEvent},
	})
}

func (s *stubEnqueuer) subscribe(id string, eventTypes ...domain.WebhookEventType) {
	s.endpoint(id)
	s.endpoints[len(s.endpoints)-1].EventTypes = eventTypes
	s.endpoints[len(s.endpoints)-1].App = ""
}

const testPayloadCap = 1024

func newNotifier(store Enqueuer, maxAttempts int) (*Notifier, *fake.Clock) {
	clk := fake.NewClock(time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC))
	return NewNotifier(store, clk, slog.New(slog.NewTextHandler(io.Discard, nil)), NotifierSettings{
		MaxAttempts: maxAttempts, MaxPayloadBytes: testPayloadCap,
	}), clk
}

func testRun() domain.Run {
	return domain.Run{ID: "run-1", NamespaceID: "namespace-a", App: "shop", WorkflowName: "checkout"}
}

// One delivery per endpoint the store returned, each the Standard Webhooks envelope of the
// run's catalogue event, under one event id shared by every endpoint.
func TestNotifierEnqueuesOneDeliveryPerSubscribedEndpoint(t *testing.T) {
	store := &stubEnqueuer{}
	store.endpoint("e1")
	store.endpoint("e2")
	n, clk := newNotifier(store, 5)

	n.NotifyRunTerminal(context.Background(), testRun(), domain.EventRunFailed, "",
		&protocol.StepError{Message: "boom", Code: "step_failed"}, nil)

	if len(store.enqueued) != 2 {
		t.Fatalf("enqueued %d, want one per subscribed endpoint", len(store.enqueued))
	}
	first, second := store.enqueued[0], store.enqueued[1]
	if first.EndpointID != "e1" || second.EndpointID != "e2" {
		t.Fatalf("endpoints = %q/%q, want e1/e2", first.EndpointID, second.EndpointID)
	}
	if first.EventID == "" || first.EventID != second.EventID || first.ID == second.ID {
		t.Fatalf("event ids %q/%q, delivery ids %q/%q: want one event id, one delivery id per endpoint",
			first.EventID, second.EventID, first.ID, second.ID)
	}
	var envelope struct {
		Type      string            `json:"type"`
		Timestamp time.Time         `json:"timestamp"`
		Data      map[string]string `json:"data"`
	}
	if err := json.Unmarshal(first.Payload, &envelope); err != nil {
		t.Fatalf("payload: %v", err)
	}
	if envelope.Type != domain.RunFailedEvent || !envelope.Timestamp.Equal(clk.Now()) {
		t.Fatalf("envelope = %+v, want %s at the transition", envelope, domain.RunFailedEvent)
	}
	want := map[string]string{"runId": "run-1", "workflow": "checkout", "app": "shop", "status": "failed", "failureCode": "step_failed"}
	if len(envelope.Data) != len(want) {
		t.Fatalf("data = %v, want %v (the run event's data, never its error text or output)", envelope.Data, want)
	}
	for k, v := range want {
		if envelope.Data[k] != v {
			t.Fatalf("data = %v, want %v", envelope.Data, want)
		}
	}
}

// Step progress and custom sends are no catalogue event: a subscription never receives them.
func TestNotifierSendsNoKindWithoutAnEventType(t *testing.T) {
	store := &stubEnqueuer{}
	store.endpoint("e1")
	n, _ := newNotifier(store, 5)

	for _, kind := range []domain.DeliveryEventKind{domain.EventStepSucceeded, domain.EventStepFailed, domain.EventStepSkipped} {
		n.NotifyRunTerminal(context.Background(), testRun(), kind, "charge-card", nil, nil)
	}
	if len(store.enqueued) != 0 {
		t.Fatalf("enqueued %+v, want none", store.enqueued)
	}
}

// A succeeded run carries its outcome only: no output, no failure code.
func TestNotifierLeavesTheResultOut(t *testing.T) {
	store := &stubEnqueuer{}
	store.endpoint("e1")
	n, _ := newNotifier(store, 5)

	n.NotifyRunTerminal(context.Background(), testRun(), domain.EventRunSucceeded, "", nil, json.RawMessage(`{"card":"4242"}`))
	var envelope struct {
		Data map[string]any `json:"data"`
	}
	if err := json.Unmarshal(store.enqueued[0].Payload, &envelope); err != nil {
		t.Fatalf("payload: %v", err)
	}
	if _, has := envelope.Data["result"]; has || envelope.Data["failureCode"] != nil || envelope.Data["status"] != "succeeded" {
		t.Fatalf("data = %v, want the outcome only", envelope.Data)
	}
}

// A replayed terminal transition must resolve to the same id, or every replay of a failed
// run re-notifies every subscriber. The id is what makes the store's ON CONFLICT a no-op.
func TestNotifierDerivesAStableIdSoAReplayIsNotADuplicate(t *testing.T) {
	store := &stubEnqueuer{}
	store.endpoint("e1")
	n, _ := newNotifier(store, 5)
	ctx := context.Background()

	n.NotifyRunTerminal(ctx, testRun(), domain.EventRunFailed, "", nil, nil)
	first := store.enqueued[0].ID
	n.NotifyRunTerminal(ctx, testRun(), domain.EventRunFailed, "", nil, nil)

	if len(store.enqueued) != 1 {
		t.Fatalf("enqueued %d, want 1 (the replay resolved to the same id)", len(store.enqueued))
	}
	if first == "" {
		t.Fatal("delivery id is empty; the store would generate a fresh row on every replay")
	}
}

// A distinct kind, endpoint or run must NOT collide, or one subscriber's delivery
// silently suppresses another's.
func TestNotifierIdVariesByRunEndpointAndKind(t *testing.T) {
	store := &stubEnqueuer{}
	store.endpoint("e1")
	store.endpoint("e2")
	n, _ := newNotifier(store, 5)
	ctx := context.Background()

	n.NotifyRunTerminal(ctx, testRun(), domain.EventRunFailed, "", nil, nil)
	n.NotifyRunTerminal(ctx, testRun(), domain.EventRunSucceeded, "", nil, nil)
	other := testRun()
	other.ID = "run-2"
	n.NotifyRunTerminal(ctx, other, domain.EventRunFailed, "", nil, nil)

	seen := map[string]bool{}
	for _, d := range store.enqueued {
		seen[d.ID] = true
	}
	if len(seen) != len(store.enqueued) {
		t.Fatalf("%d deliveries collapsed to %d ids: %+v", len(store.enqueued), len(seen), store.enqueued)
	}
	if len(store.enqueued) != 6 {
		t.Fatalf("enqueued %d, want 2 endpoints x 3 distinct transitions", len(store.enqueued))
	}
}

// A webhook must never fail the run that triggered it: both store calls are best-effort.
func TestNotifierSwallowsAStoreFailure(t *testing.T) {
	ctx := context.Background()

	// The stub returns an endpoint alongside the error so this cannot pass vacuously: the
	// notifier has to honour the error rather than whatever rows came back with it.
	listing := &stubEnqueuer{listErr: errors.New("boom")}
	listing.endpoint("e1")
	n, _ := newNotifier(listing, 5)
	n.NotifyRunTerminal(ctx, testRun(), domain.EventRunFailed, "", nil, nil)
	if len(listing.enqueued) != 0 {
		t.Fatalf("enqueued %+v after a failed listing, want none", listing.enqueued)
	}

	enqueueing := &stubEnqueuer{enqueueErr: errors.New("boom")}
	enqueueing.endpoint("e1")
	n2, _ := newNotifier(enqueueing, 5)
	n2.NotifyRunTerminal(ctx, testRun(), domain.EventRunFailed, "", nil, nil)
}

func urlSend(id, url string, data string) domain.WebhookSend {
	return domain.WebhookSend{DeliveryID: id, URL: url, Data: json.RawMessage(data)}
}

func endpointSend(id, endpointID, eventType, data string) domain.WebhookSend {
	return domain.WebhookSend{DeliveryID: id, EndpointID: endpointID, Type: eventType, Data: json.RawMessage(data)}
}

// A ctx.webhook.send to a URL is a custom delivery: the caller supplies the id and the URL, so it
// carries no endpoint, and the second call with the same id is a no-op rather than an error.
func TestEnqueueSendIsCustomAndIdempotent(t *testing.T) {
	ctx := context.Background()
	store := &stubEnqueuer{}
	n, _ := newNotifier(store, 3)

	created, err := n.EnqueueSend(ctx, testRun(), urlSend("deadbeef", "https://partner.example/hook", `{"x":1}`))
	if err != nil || !created {
		t.Fatalf("first send created=%v err=%v, want true,nil", created, err)
	}
	again, err := n.EnqueueSend(ctx, testRun(), urlSend("deadbeef", "https://partner.example/hook", `{"x":1}`))
	if err != nil || again {
		t.Fatalf("replayed send created=%v err=%v, want false,nil", again, err)
	}

	if len(store.enqueued) != 1 {
		t.Fatalf("enqueued %d, want 1", len(store.enqueued))
	}
	d := store.enqueued[0]
	if d.EventType != domain.WebhookCustomSend || d.EndpointID != "" || d.MaxAttempts != 3 {
		t.Fatalf("custom delivery = %+v, want custom/no-endpoint/maxAttempts=3", d)
	}
	if d.ID != "deadbeef" || d.URL != "https://partner.example/hook" || string(d.Payload) != `{"x":1}` {
		t.Fatalf("delivery = %q/%q/%s, want the caller's id, URL and data as the body", d.ID, d.URL, d.Payload)
	}
}

// A send to a registered endpoint goes to its URL as a Standard Webhooks envelope of the
// given type, under the step's delivery id, so the sweeper signs it with the endpoint secret.
func TestEnqueueSendToAnEndpointIsAnEnvelopeForThatEndpoint(t *testing.T) {
	store := &stubEnqueuer{}
	store.endpoint("ep-1")
	n, clk := newNotifier(store, 3)

	created, err := n.EnqueueSend(context.Background(), testRun(), endpointSend("send-1", "ep-1", "order.shipped", `{"id":7}`))
	if err != nil || !created {
		t.Fatalf("send created=%v err=%v", created, err)
	}
	d := store.enqueued[0]
	if d.ID != "send-1" || d.EndpointID != "ep-1" || d.URL != "https://hooks.example/ep-1" || d.EventType != domain.WebhookCustomSend ||
		d.SourceRunID != "run-1" || d.App != "shop" || d.NamespaceID != "namespace-a" {
		t.Fatalf("delivery = %+v", d)
	}
	var envelope domain.WebhookEnvelope
	if err := json.Unmarshal(d.Payload, &envelope); err != nil {
		t.Fatalf("payload %s: %v", d.Payload, err)
	}
	if envelope.Type != "order.shipped" || string(envelope.Data) != `{"id":7}` || !envelope.Timestamp.Equal(clk.Now()) {
		t.Fatalf("envelope = %+v", envelope)
	}

	if _, err := n.EnqueueSend(context.Background(), testRun(), endpointSend("send-2", "ep-1", "", "")); err != nil {
		t.Fatalf("untyped send: %v", err)
	}
	if err := json.Unmarshal(store.enqueued[1].Payload, &envelope); err != nil || envelope.Type != string(domain.WebhookCustomSend) || string(envelope.Data) != "null" {
		t.Fatalf("untyped envelope %s: %v, want type custom and null data", store.enqueued[1].Payload, err)
	}
}

func TestASendIsRefusedWithoutEnqueueing(t *testing.T) {
	cases := map[string]domain.WebhookSend{
		"no target":                {DeliveryID: "s"},
		"both targets":             {DeliveryID: "s", EndpointID: "ep-1", URL: "https://x.example"},
		"a type on a URL send":     {DeliveryID: "s", URL: "https://x.example", Type: "order.shipped"},
		"http while it is off":     {DeliveryID: "s", URL: "http://x.example/hook"},
		"another scheme":           {DeliveryID: "s", URL: "ftp://x.example/hook"},
		"a loopback name":          {DeliveryID: "s", URL: "https://localhost/hook"},
		"an IP literal":            {DeliveryID: "s", URL: "https://127.0.0.1/hook"},
		"userinfo":                 {DeliveryID: "s", URL: "https://user:pass@x.example/hook"},
		"a fragment":               {DeliveryID: "s", URL: "https://x.example/hook#part"},
		"an unknown endpoint":      endpointSend("s", "nope", "", ""),
		"another namespace's":      endpointSend("s", "ep-other-ns", "", ""),
		"another app's":            endpointSend("s", "ep-other-app", "", ""),
		"a catalogue type":         endpointSend("s", "ep-1", string(domain.RunFailedEvent), ""),
		"an empty identifier":      endpointSend("s", "ep-1", "order..shipped", ""),
		"a character outside":      endpointSend("s", "ep-1", "order-shipped", ""),
		"a type past its length":   endpointSend("s", "ep-1", strings.Repeat("a", domain.WebhookSendTypeMaxLen+1), ""),
		"an envelope over the cap": endpointSend("s", "ep-1", "big", `"`+strings.Repeat("x", testPayloadCap)+`"`),
	}
	for name, send := range cases {
		t.Run(name, func(t *testing.T) {
			store := &stubEnqueuer{}
			store.endpoint("ep-1")
			store.endpoint("ep-other-ns")
			store.endpoints[1].NamespaceID = "namespace-b"
			store.endpoint("ep-other-app")
			store.endpoints[2].App = "billing"
			n, _ := newNotifier(store, 3)
			_, err := n.EnqueueSend(context.Background(), testRun(), send)
			if !errors.Is(err, domain.ErrWebhookSendRefused) {
				t.Fatalf("err = %v, want a refusal", err)
			}
			if len(store.enqueued) != 0 {
				t.Fatalf("enqueued %+v, want none", store.enqueued)
			}
		})
	}
}

// An endpoint scoped to no app takes a send from any app of its namespace.
func TestAnUnscopedEndpointTakesASendFromAnyApp(t *testing.T) {
	store := &stubEnqueuer{}
	store.endpoint("ep-1")
	store.endpoints[0].App = ""
	n, _ := newNotifier(store, 3)
	if _, err := n.EnqueueSend(context.Background(), testRun(), endpointSend("s", "ep-1", "", "")); err != nil {
		t.Fatalf("send: %v", err)
	}
}

// Unlike the fan-out, a send reports its failure: it is a step the workflow awaits. A store
// failure is not a refusal, so the pass is retried.
func TestEnqueueSendReportsAStoreFailure(t *testing.T) {
	store := &stubEnqueuer{enqueueErr: errors.New("boom")}
	n, _ := newNotifier(store, 3)
	if _, err := n.EnqueueSend(context.Background(), testRun(), urlSend("deadbeef", "https://partner.example/hook", `{}`)); err == nil {
		t.Fatal("EnqueueSend swallowed a store failure; the step would report success")
	}
	lookup := &stubEnqueuer{getErr: errors.New("boom")}
	n, _ = newNotifier(lookup, 3)
	_, err := n.EnqueueSend(context.Background(), testRun(), endpointSend("s", "ep-1", "", ""))
	if err == nil || errors.Is(err, domain.ErrWebhookSendRefused) {
		t.Fatalf("lookup failure = %v, want an error that is not a refusal", err)
	}
}

func TestNewNotifierFloorsMaxAttemptsAtOne(t *testing.T) {
	store := &stubEnqueuer{}
	n, _ := newNotifier(store, 0)
	if _, err := n.EnqueueSend(context.Background(), testRun(), urlSend("d1", "https://x.example", `{}`)); err != nil {
		t.Fatalf("send: %v", err)
	}
	if store.enqueued[0].MaxAttempts != 1 {
		t.Fatalf("maxAttempts = %d, want a floor of 1: zero would never deliver",
			store.enqueued[0].MaxAttempts)
	}
}

// workflows/run.finished follows every outcome, under its own event id, to the endpoints
// subscribed to it.
func TestNotifierSendsRunFinishedAfterTheOutcome(t *testing.T) {
	store := &stubEnqueuer{}
	store.subscribe("finished", domain.RunFinishedEvent)
	n, _ := newNotifier(store, 5)

	n.NotifyRunTerminal(context.Background(), testRun(), domain.EventRunCancelled, "", nil, nil)
	if len(store.enqueued) != 1 || store.enqueued[0].EventType != domain.RunFinishedEvent {
		t.Fatalf("enqueued %+v, want one workflows/run.finished", store.enqueued)
	}
	var envelope struct {
		Type string            `json:"type"`
		Data map[string]string `json:"data"`
	}
	if err := json.Unmarshal(store.enqueued[0].Payload, &envelope); err != nil || envelope.Type != domain.RunFinishedEvent || envelope.Data["status"] != "cancelled" {
		t.Fatalf("payload %s: %v", store.enqueued[0].Payload, err)
	}
}

// A relayed embedder event reaches each endpoint subscribed to its type, under its own id,
// and never the endpoint it names as the exception.
func TestNotifyFansAnEventOutToItsSubscribers(t *testing.T) {
	store := &stubEnqueuer{}
	created := domain.WebhookEventType("database/database.created")
	store.subscribe("e1", created)
	store.subscribe("e2", created)
	store.subscribe("other", domain.RunFailedEvent)
	n, _ := newNotifier(store, 4)
	at := time.Date(2030, 2, 1, 0, 0, 0, 0, time.UTC)

	err := n.Notify(context.Background(), domain.WebhookEvent{
		ID: "evt-1", NamespaceID: "namespace-a", Type: created, Data: json.RawMessage(`{"databaseId":"db-1"}`),
		SubjectID: "db-1", At: at, Except: "e2",
	})
	if err != nil || len(store.enqueued) != 1 {
		t.Fatalf("notify = %v, enqueued %+v; want e1 only", err, store.enqueued)
	}
	d := store.enqueued[0]
	if d.EndpointID != "e1" || d.EventID != "evt-1" || d.EventType != created || d.MaxAttempts != 4 || d.Status != domain.DeliveryPending {
		t.Fatalf("delivery = %+v", d)
	}
	var envelope struct {
		Type      string            `json:"type"`
		Timestamp time.Time         `json:"timestamp"`
		Data      map[string]string `json:"data"`
	}
	if err := json.Unmarshal(d.Payload, &envelope); err != nil || envelope.Type != string(created) || !envelope.Timestamp.Equal(at) || envelope.Data["databaseId"] != "db-1" {
		t.Fatalf("payload %s: %v", d.Payload, err)
	}
	if err := n.Notify(context.Background(), domain.WebhookEvent{ID: "evt-1", NamespaceID: "namespace-a", Type: created, At: at}); err != nil || len(store.enqueued) != 2 {
		t.Fatalf("the same event again: %v, %d enqueued; want e2 added and e1 not twice", err, len(store.enqueued))
	}
}

// An envelope over the cap is sent thin: the event id and subject with truncated set, never
// refused, so the event is not lost.
func TestNotifySendsAnEnvelopeOverTheCapThin(t *testing.T) {
	store := &stubEnqueuer{}
	created := domain.WebhookEventType("database/database.created")
	store.subscribe("e1", created)
	n, _ := newNotifier(store, 4)
	big, _ := json.Marshal(map[string]string{"blob": strings.Repeat("x", testPayloadCap)})

	if err := n.Notify(context.Background(), domain.WebhookEvent{ID: "evt-big", NamespaceID: "namespace-a", Type: created, Data: big, SubjectID: "db-1"}); err != nil {
		t.Fatalf("notify: %v", err)
	}
	payload := store.enqueued[0].Payload
	var envelope struct {
		Type string                 `json:"type"`
		Data domain.WebhookThinData `json:"data"`
	}
	if err := json.Unmarshal(payload, &envelope); err != nil || len(payload) > testPayloadCap {
		t.Fatalf("payload %d bytes: %v", len(payload), err)
	}
	if envelope.Type != string(created) || envelope.Data != (domain.WebhookThinData{EventID: "evt-big", SubjectID: "db-1", Truncated: true}) {
		t.Fatalf("thin envelope = %+v", envelope)
	}

	small := json.RawMessage(`{"databaseId":"db-2"}`)
	if err := n.Notify(context.Background(), domain.WebhookEvent{ID: "evt-small", NamespaceID: "namespace-a", Type: created, Data: small}); err != nil {
		t.Fatalf("notify: %v", err)
	}
	if !strings.Contains(string(store.enqueued[1].Payload), "db-2") {
		t.Fatalf("an envelope within the cap was not sent whole: %s", store.enqueued[1].Payload)
	}
}

// Unlike the run fan-out, Notify reports a store failure, so a relayed event is retried.
func TestNotifyReportsAStoreFailure(t *testing.T) {
	created := domain.WebhookEventType("database/database.created")
	listing := &stubEnqueuer{listErr: errors.New("boom")}
	n, _ := newNotifier(listing, 4)
	if err := n.Notify(context.Background(), domain.WebhookEvent{ID: "e", NamespaceID: "namespace-a", Type: created}); err == nil {
		t.Fatal("a failed listing was swallowed")
	}
	enqueueing := &stubEnqueuer{enqueueErr: errors.New("boom")}
	enqueueing.subscribe("e1", created)
	n2, _ := newNotifier(enqueueing, 4)
	if err := n2.Notify(context.Background(), domain.WebhookEvent{ID: "e", NamespaceID: "namespace-a", Type: created}); err == nil {
		t.Fatal("a failed enqueue was swallowed")
	}
}

// The admin's http switch reaches a send to a URL as it reaches an endpoint's URL.
func TestASendToAnHTTPURLFollowsTheHTTPSetting(t *testing.T) {
	store := &stubEnqueuer{}
	clk := fake.NewClock(time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC))
	n := NewNotifier(store, clk, slog.New(slog.NewTextHandler(io.Discard, nil)), NotifierSettings{
		MaxAttempts: 3, URLs: webhookcfg.URLPolicy{AllowHTTP: true},
	})
	if _, err := n.EnqueueSend(context.Background(), testRun(), urlSend("s", "http://partner.example/hook", `{}`)); err != nil {
		t.Fatalf("send: %v", err)
	}
}
