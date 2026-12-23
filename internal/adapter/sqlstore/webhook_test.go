package sqlstore_test

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
	"github.com/anbturki/durarun/internal/jsontest"
)

func source(id, namespace, token string, at time.Time) domain.WebhookSource {
	return domain.WebhookSource{
		ID: id, NamespaceID: namespace, App: "shop", Token: token, EventName: "stripe.charge",
		Scheme: domain.SchemeHMACSHA256, SecretEnc: []byte{0x01, 0x02, 0x03}, Enabled: true,
		CreatedAt: at, UpdatedAt: at,
	}
}

func endpoint(id, namespace, app string, kinds []domain.WebhookEventType, at time.Time) domain.WebhookEndpoint {
	return domain.WebhookEndpoint{
		ID: id, NamespaceID: namespace, App: app, URL: "https://hooks.example/" + id,
		Scheme: domain.SchemeHMACSHA256, SecretEnc: []byte{0x09}, EventTypes: kinds, Enabled: true,
		CreatedAt: at, UpdatedAt: at,
	}
}

func delivery(id, namespace string, status domain.DeliveryStatus, at time.Time) domain.WebhookDelivery {
	return domain.WebhookDelivery{
		ID: id, NamespaceID: namespace, App: "shop", URL: "https://hooks.example/d", EventType: domain.RunFailedEvent,
		SourceRunID: "run-1", Payload: json.RawMessage(`{"runId":"run-1"}`), Status: status,
		MaxAttempts: 5, CreatedAt: at, UpdatedAt: at,
	}
}

func TestWebhookSourceRoundTripAndTokenLookup(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	at := time.Date(2030, 1, 1, 9, 0, 0, 0, time.UTC)

	in := source("r1", "namespace-a", "token-xyz", at)
	if err := store.CreateWebhookSource(ctx, in); err != nil {
		t.Fatalf("create: %v", err)
	}

	got, err := store.GetWebhookSourceByToken(ctx, "token-xyz")
	if err != nil {
		t.Fatalf("get by token: %v", err)
	}
	if got.NamespaceID != "namespace-a" || got.EventName != "stripe.charge" || string(got.SecretEnc) != "\x01\x02\x03" {
		t.Fatalf("round-trip lost fields: %+v", got)
	}

	list := mustSources(t, store, "namespace-a")
	if len(list) != 1 || list[0].ID != "r1" {
		t.Fatalf("list = %+v, want [r1]", list)
	}
}

func TestWebhookSourceDisabledAndMissingAreNotFound(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	at := time.Date(2030, 1, 1, 9, 0, 0, 0, time.UTC)

	disabled := source("r1", "namespace-a", "off", at)
	disabled.Enabled = false
	if err := store.CreateWebhookSource(ctx, disabled); err != nil {
		t.Fatalf("create: %v", err)
	}

	if _, err := store.GetWebhookSourceByToken(ctx, "off"); err != domain.ErrWebhookSourceNotFound {
		t.Fatalf("disabled lookup err = %v, want ErrWebhookSourceNotFound", err)
	}
	if _, err := store.GetWebhookSourceByToken(ctx, "never"); err != domain.ErrWebhookSourceNotFound {
		t.Fatalf("missing lookup err = %v, want ErrWebhookSourceNotFound", err)
	}
}

func TestWebhookEndpointSubscriptionFiltering(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	at := time.Date(2030, 1, 1, 9, 0, 0, 0, time.UTC)

	for _, e := range []domain.WebhookEndpoint{
		endpoint("e-wide", "namespace-a", "", []domain.WebhookEventType{domain.RunFailedEvent}, at),
		endpoint("e-shop", "namespace-a", "shop", []domain.WebhookEventType{domain.RunFailedEvent, domain.RunSucceededEvent}, at.Add(time.Second)),
		endpoint("e-other", "namespace-a", "billing", []domain.WebhookEventType{domain.RunFailedEvent}, at.Add(2*time.Second)),
		endpoint("e-success", "namespace-a", "shop", []domain.WebhookEventType{domain.RunSucceededEvent}, at.Add(3*time.Second)),
	} {
		if err := store.CreateWebhookEndpoint(ctx, e); err != nil {
			t.Fatalf("create %s: %v", e.ID, err)
		}
	}

	got := endpointIDs(mustEndpointsFor(t, store, "namespace-a", "shop", domain.RunFailedEvent))
	// namespace-wide + shop-scoped match run.failed for a shop run; billing and success-only do not.
	if len(got) != 2 || !got["e-wide"] || !got["e-shop"] {
		t.Fatalf("run.failed for shop = %v, want {e-wide, e-shop}", got)
	}

	all, err := store.ListWebhookEndpoints(ctx, "namespace-a")
	if err != nil {
		t.Fatalf("list endpoints: %v", err)
	}
	if len(all) != 4 {
		t.Fatalf("list endpoints = %d, want 4", len(all))
	}
	if len(all[0].EventTypes) == 0 {
		t.Fatal("event_kinds did not round-trip")
	}
}

func TestWebhookDeliveryEnqueueIsIdempotent(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	at := time.Date(2030, 1, 1, 9, 0, 0, 0, time.UTC)

	d := delivery("d1", "namespace-a", domain.DeliveryPending, at)
	created, err := store.EnqueueWebhookDelivery(ctx, d)
	if err != nil || !created {
		t.Fatalf("first enqueue created=%v err=%v, want true,nil", created, err)
	}
	// A replayed lifecycle/opcode enqueue with the same deterministic id is a no-op.
	again, err := store.EnqueueWebhookDelivery(ctx, d)
	if err != nil || again {
		t.Fatalf("second enqueue created=%v err=%v, want false,nil", again, err)
	}

	list, err := store.ListWebhookDeliveries(ctx, domain.ListWebhookDeliveriesOptions{NamespaceID: "namespace-a"})
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(list) != 1 {
		t.Fatalf("deliveries = %d, want 1 (no duplicate)", len(list))
	}
	if !jsontest.SameJSON(t, list[0].Payload, `{"runId":"run-1"}`) || list[0].MaxAttempts != 5 {
		t.Fatalf("delivery round-trip lost fields: %+v", list[0])
	}
}

func TestListWebhookDeliveriesKeysetTieBreaksOnEqualCreatedAt(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	at := time.Date(2030, 1, 1, 9, 0, 0, 0, time.UTC)

	// All five share one created_at, so paging correctness rests entirely on the
	// id tie-break in the keyset predicate, not the timestamp.
	for _, id := range []string{"d1", "d2", "d3", "d4", "d5"} {
		if _, err := store.EnqueueWebhookDelivery(ctx, delivery(id, "namespace-a", domain.DeliveryPending, at)); err != nil {
			t.Fatalf("enqueue %s: %v", id, err)
		}
	}

	var seen []string
	opts := domain.ListWebhookDeliveriesOptions{NamespaceID: "namespace-a", Limit: 2}
	for page := 0; page < 10; page++ {
		got, err := store.ListWebhookDeliveries(ctx, opts)
		if err != nil {
			t.Fatalf("list page %d: %v", page, err)
		}
		if len(got) == 0 {
			break
		}
		for _, d := range got {
			seen = append(seen, d.ID)
		}
		last := got[len(got)-1]
		opts.CursorCreatedAt, opts.CursorID = last.CreatedAt, last.ID
	}

	want := []string{"d5", "d4", "d3", "d2", "d1"}
	if len(seen) != len(want) {
		t.Fatalf("paged ids = %v, want %v (no row skipped or repeated across pages)", seen, want)
	}
	for i, id := range want {
		if seen[i] != id {
			t.Fatalf("paged order = %v, want %v (newest id first within equal created_at)", seen, want)
		}
	}
}

func TestConcurrentClaimsTakeEachDeliveryOnce(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	base := time.Date(2030, 1, 1, 9, 0, 0, 0, time.UTC)
	const total = 40
	for i := range total {
		d := delivery(fmt.Sprintf("d-%02d", i), fmt.Sprintf("namespace-%d", i%4), domain.DeliveryPending, base)
		d.EndpointID = fmt.Sprintf("ep-%d", i%8)
		if _, err := store.EnqueueWebhookDelivery(ctx, d); err != nil {
			t.Fatalf("enqueue %s: %v", d.ID, err)
		}
	}
	const sweepers = 4
	results := make(chan []domain.WebhookDelivery, sweepers)
	errs := make(chan error, sweepers)
	var wg sync.WaitGroup
	for i := range sweepers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			claimed, err := store.ClaimDueWebhookDeliveries(ctx, domain.ClaimWebhookDeliveriesInput{
				Owner: fmt.Sprintf("engine-%d", i), Lease: 30 * time.Second, Now: base, Limit: total, EndpointConcurrency: total,
			})
			errs <- err
			results <- claimed
		}()
	}
	wg.Wait()
	close(results)
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("claim: %v", err)
		}
	}
	seen := map[string]bool{}
	for claimed := range results {
		for _, d := range claimed {
			if seen[d.ID] {
				t.Fatalf("%s was claimed twice", d.ID)
			}
			seen[d.ID] = true
		}
	}
	if len(seen) != total {
		t.Fatalf("claimed %d of %d", len(seen), total)
	}
}

func TestWebhookDeliveryAttemptsAppendInOrder(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	at := time.Date(2030, 1, 1, 9, 0, 0, 0, time.UTC)

	if _, err := store.EnqueueWebhookDelivery(ctx, delivery("d1", "namespace-a", domain.DeliveryPending, at)); err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	attempts := []domain.WebhookDeliveryAttempt{
		{ID: "a1", DeliveryID: "d1", NamespaceID: "namespace-a", Attempt: 1, Outcome: domain.AttemptHTTPError, StatusCode: 500, Error: "boom", DurationMs: 12, CreatedAt: at},
		{ID: "a2", DeliveryID: "d1", NamespaceID: "namespace-a", Attempt: 2, Outcome: domain.AttemptSucceeded, StatusCode: 200, ResponseSnippet: "ok", DurationMs: 8, CreatedAt: at.Add(time.Second)},
	}
	for _, a := range attempts {
		if err := store.RecordWebhookAttempt(ctx, a); err != nil {
			t.Fatalf("record %s: %v", a.ID, err)
		}
	}

	_, got, err := store.GetWebhookDelivery(ctx, "d1")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if len(got) != 2 || got[0].Attempt != 1 || got[1].Attempt != 2 {
		t.Fatalf("attempts = %+v, want ordered 1,2", got)
	}
	if got[0].StatusCode != 500 || got[0].Outcome != domain.AttemptHTTPError || got[1].ResponseSnippet != "ok" {
		t.Fatalf("attempt round-trip lost fields: %+v", got)
	}
}

func mustSources(t *testing.T, store *sqlstore.Store, namespace string) []domain.WebhookSource {
	t.Helper()
	out, err := store.ListWebhookSources(context.Background(), namespace)
	if err != nil {
		t.Fatalf("list sources: %v", err)
	}
	return out
}

func mustEndpointsFor(t *testing.T, store *sqlstore.Store, namespace, app string, eventType domain.WebhookEventType) []domain.WebhookEndpoint {
	t.Helper()
	out, err := store.ListEndpointsForEvent(context.Background(), namespace, app, eventType)
	if err != nil {
		t.Fatalf("list endpoints for event: %v", err)
	}
	return out
}

func endpointIDs(es []domain.WebhookEndpoint) map[string]bool {
	ids := make(map[string]bool, len(es))
	for _, e := range es {
		ids[e.ID] = true
	}
	return ids
}

// Each attempt that sent a request counts one webhooks.deliveries and its body bytes as
// webhooks.egress_bytes, in the hour it was made and the transaction that records it.
func TestAWebhookAttemptCountsItsUsage(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	at := time.Date(2030, 1, 1, 9, 30, 0, 0, time.UTC)
	if _, err := store.EnqueueWebhookDelivery(ctx, delivery("d1", "namespace-a", domain.DeliveryPending, at)); err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	for i, a := range []domain.WebhookDeliveryAttempt{
		{Outcome: domain.AttemptHTTPError, StatusCode: 500, RequestBytes: 100},
		{Outcome: domain.AttemptSucceeded, StatusCode: 200, RequestBytes: 50},
		{Outcome: domain.AttemptSkipped},
	} {
		a.ID, a.DeliveryID, a.NamespaceID, a.Attempt, a.CreatedAt = fmt.Sprintf("a%d", i), "d1", "namespace-a", i+1, at
		if err := store.RecordWebhookAttempt(ctx, a); err != nil {
			t.Fatalf("record attempt %d: %v", i, err)
		}
	}
	counts, err := store.UsageSince(ctx, nil, at.Add(2*time.Hour), 10)
	if err != nil {
		t.Fatalf("usage: %v", err)
	}
	got := map[domain.UsageMeter]int64{}
	for _, c := range counts {
		if c.NamespaceID != "namespace-a" || !c.Hour.Equal(at.Truncate(time.Hour)) {
			t.Fatalf("usage row %+v, want namespace-a in the 09:00 hour", c)
		}
		got[c.Meter] += c.Count
	}
	if got[domain.UsageMeterWebhookDeliveries] != 2 || got[domain.UsageMeterWebhookEgressBytes] != 150 {
		t.Fatalf("usage = %v, want 2 deliveries and 150 bytes", got)
	}
}
