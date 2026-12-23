package standalone_test

import (
	"context"
	"encoding/hex"
	"net/http"
	"strings"
	"testing"

	"github.com/anbturki/durarun/internal/adapter/clock"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/embed"
	"github.com/anbturki/durarun/enginetest/testpg"
)

// The webhook writes take a dedupeId as the workflows writes do: a keyed retry after a
// lost answer writes nothing and answers 202 {"deduped":true}.

type webhookEngine struct {
	*engineUnderTest
	store  *embed.EngineStore
	cipher *embed.Cipher
}

func newWebhookEngine(t *testing.T) *webhookEngine {
	t.Helper()
	key := make([]byte, embed.CipherKeyLen)
	for i := range key {
		key[i] = byte(i + 1)
	}
	cipher, err := embed.NewCipher(key)
	if err != nil {
		t.Fatalf("cipher: %v", err)
	}
	e, dsn := newHarness(t)
	e.start(dsn, func(c *embed.Config) { c.SecretKey = hex.EncodeToString(key) })
	e.ensureNamespace(namespaceA)
	e.ensureNamespace(namespaceB)
	return &webhookEngine{engineUnderTest: e, store: testpg.OpenAgain(t, clock.New()), cipher: cipher}
}

type endpointWithSecret struct {
	ID     string `json:"id"`
	Secret string `json:"secret"`
}

func (w *webhookEngine) endpoints(namespace string) []endpointWithSecret {
	w.t.Helper()
	got := w.call(http.MethodGet, nsPath(namespace, "/webhook_endpoints"), namespace, nil)
	var page struct {
		Data []endpointWithSecret `json:"data"`
	}
	got.decode(w.t, &page)
	return page.Data
}

func (w *webhookEngine) secrets(id string) (current, previous string) {
	w.t.Helper()
	e, err := w.store.GetWebhookEndpoint(context.Background(), id)
	if err != nil {
		w.t.Fatalf("read endpoint: %v", err)
	}
	return w.open(e.SecretEnc), w.open(e.PreviousSecretEnc)
}

func (w *webhookEngine) open(sealed []byte) string {
	w.t.Helper()
	if sealed == nil {
		return ""
	}
	plain, err := w.cipher.Open(sealed)
	if err != nil {
		w.t.Fatalf("open secret: %v", err)
	}
	return string(plain)
}

var keyedEndpoint = map[string]any{
	"url": "https://hooks.example.com/in", "eventTypes": []string{string(domain.RunFailedEvent)}, "dedupeId": "c1",
}

func TestTwoKeyedCreatesMakeOneEndpoint(t *testing.T) {
	w := newWebhookEngine(t)
	create := nsPath(namespaceA, "/webhook_endpoints")

	first := w.call(http.MethodPost, create, namespaceA, keyedEndpoint)
	var made endpointWithSecret
	first.decode(t, &made)
	if first.status != http.StatusCreated || made.ID == "" || made.Secret == "" {
		t.Fatalf("create = %d %s", first.status, first.body)
	}
	again := w.call(http.MethodPost, create, namespaceA, keyedEndpoint)
	w.expectDeduped(again)
	if strings.Contains(string(again.body), "secret") {
		t.Fatalf("deduped answer %s carries a secret", again.body)
	}
	if got := w.endpoints(namespaceA); len(got) != 1 || got[0].ID != made.ID {
		t.Fatalf("endpoints = %+v, want the first only", got)
	}
	if got := w.call(http.MethodPost, nsPath(namespaceB, "/webhook_endpoints"), namespaceB, keyedEndpoint); got.status != http.StatusCreated {
		t.Fatalf("the same id in another namespace = %d %s, want 201", got.status, got.body)
	}
}

func TestTwoKeyedRotationsRotateOnceAndKeepTheOverlap(t *testing.T) {
	w := newWebhookEngine(t)
	created := w.call(http.MethodPost, nsPath(namespaceA, "/webhook_endpoints"), namespaceA, keyedEndpoint)
	var made endpointWithSecret
	created.decode(t, &made)
	endpoint := nsPath(namespaceA, "/webhook_endpoints/"+made.ID)
	rotate := map[string]any{"rotateSecret": true, "dedupeId": "r1"}

	first := w.call(http.MethodPatch, endpoint, namespaceA, rotate)
	var rotated endpointWithSecret
	first.decode(t, &rotated)
	if first.status != http.StatusOK || rotated.Secret == "" || rotated.Secret == made.Secret {
		t.Fatalf("rotate = %d %s", first.status, first.body)
	}
	again := w.call(http.MethodPatch, endpoint, namespaceA, rotate)
	w.expectDeduped(again)
	if strings.Contains(string(again.body), "secret") {
		t.Fatalf("deduped answer %s carries a secret", again.body)
	}
	current, previous := w.secrets(made.ID)
	if current != rotated.Secret || previous != made.Secret {
		t.Fatal("a resent rotation replaced the secret receivers hold during the overlap")
	}
	if got := w.call(http.MethodPatch, endpoint, namespaceA, map[string]any{"rotateSecret": true, "dedupeId": "r2"}); got.status != http.StatusOK {
		t.Fatalf("rotate with another id = %d %s", got.status, got.body)
	}
}

func TestTwoKeyedTestSendsQueueOneDelivery(t *testing.T) {
	w := newWebhookEngine(t)
	created := w.call(http.MethodPost, nsPath(namespaceA, "/webhook_endpoints"), namespaceA, keyedEndpoint)
	var made endpointWithSecret
	created.decode(t, &made)
	send := nsPath(namespaceA, "/webhook_endpoints/"+made.ID+"/test")

	if got := w.call(http.MethodPost, send, namespaceA, map[string]any{"dedupeId": "t1"}); got.status != http.StatusAccepted {
		t.Fatalf("test send = %d %s", got.status, got.body)
	}
	w.expectDeduped(w.call(http.MethodPost, send, namespaceA, map[string]any{"dedupeId": "t1"}))
	deliveries, err := w.store.ListWebhookDeliveries(context.Background(), domain.ListWebhookDeliveriesOptions{NamespaceID: namespaceA, Limit: 10})
	if err != nil || len(deliveries) != 1 {
		t.Fatalf("deliveries = %d, %v; want 1", len(deliveries), err)
	}
}
