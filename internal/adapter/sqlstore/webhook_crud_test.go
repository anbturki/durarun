package sqlstore_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
)

func TestWebhookEndpointUpdateAndDelete(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	at := time.Date(2030, 1, 1, 9, 0, 0, 0, time.UTC)

	e := endpoint("e1", "ns-a", "shop", []domain.WebhookEventType{domain.RunFailedEvent}, at)
	e.Name = "first"
	if err := store.CreateWebhookEndpoint(ctx, e); err != nil {
		t.Fatalf("create: %v", err)
	}

	_, err := store.PatchWebhookEndpoint(ctx, "ns-a", "e1", func(cur *domain.WebhookEndpoint) error {
		cur.Name = "renamed"
		cur.Enabled = false
		cur.EventTypes = []domain.WebhookEventType{domain.RunSucceededEvent, domain.RunFailedEvent}
		cur.UpdatedAt = at.Add(time.Hour)
		return nil
	})
	if err != nil {
		t.Fatalf("update: %v", err)
	}

	got, err := store.GetWebhookEndpoint(ctx, "e1")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.Name != "renamed" || got.Enabled || len(got.EventTypes) != 2 {
		t.Fatalf("update lost fields: %+v", got)
	}

	if _, err := store.PatchWebhookEndpoint(ctx, "ns-other", "e1", keepEndpoint); !errors.Is(err, domain.ErrWebhookEndpointNotFound) {
		t.Fatalf("cross-namespace update err = %v, want not-found", err)
	}
	if err := store.DeleteWebhookEndpoint(ctx, "ns-other", "e1"); !errors.Is(err, domain.ErrWebhookEndpointNotFound) {
		t.Fatalf("cross-namespace delete err = %v, want not-found", err)
	}

	if err := store.DeleteWebhookEndpoint(ctx, "ns-a", "e1"); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if _, err := store.GetWebhookEndpoint(ctx, "e1"); !errors.Is(err, domain.ErrWebhookEndpointNotFound) {
		t.Fatalf("get after delete err = %v, want not-found", err)
	}
}

// The inbound dedupe config (key + period) round-trips through create, read, and update,
// confirming migration 0049's columns are written and scanned.
func TestWebhookSourceDedupeRoundTrip(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	at := time.Date(2030, 1, 1, 9, 0, 0, 0, time.UTC)

	s := source("sd1", "ns-a", "tok-sd1", at)
	s.DedupeKey = "data.id"
	s.DedupePeriod = 90 * time.Second
	if err := store.CreateWebhookSource(ctx, s); err != nil {
		t.Fatalf("create: %v", err)
	}
	got, err := store.GetWebhookSource(ctx, "sd1")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.DedupeKey != "data.id" || got.DedupePeriod != 90*time.Second {
		t.Fatalf("dedupe read back = {%q, %v}, want {data.id, 90s}", got.DedupeKey, got.DedupePeriod)
	}

	got.DedupeKey = ""
	got.DedupePeriod = 0
	got.UpdatedAt = at.Add(time.Hour)
	if err := store.UpdateWebhookSource(ctx, got); err != nil {
		t.Fatalf("update: %v", err)
	}
	cleared, err := store.GetWebhookSource(ctx, "sd1")
	if err != nil {
		t.Fatalf("get after update: %v", err)
	}
	if cleared.DedupeKey != "" || cleared.DedupePeriod != 0 {
		t.Fatalf("dedupe not cleared: {%q, %v}", cleared.DedupeKey, cleared.DedupePeriod)
	}
}

func TestWebhookSourceUpdateAndDelete(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	at := time.Date(2030, 1, 1, 9, 0, 0, 0, time.UTC)

	r := source("r1", "ns-a", "token-1", at)
	if err := store.CreateWebhookSource(ctx, r); err != nil {
		t.Fatalf("create: %v", err)
	}

	r.Name = "Stripe"
	r.EventName = "stripe.refund"
	r.Enabled = false
	r.UpdatedAt = at.Add(time.Hour)
	if err := store.UpdateWebhookSource(ctx, r); err != nil {
		t.Fatalf("update: %v", err)
	}

	got, err := store.GetWebhookSource(ctx, "r1")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.Name != "Stripe" || got.EventName != "stripe.refund" || got.Enabled || got.Token != "token-1" {
		t.Fatalf("update lost fields (token must be immutable): %+v", got)
	}

	if err := store.DeleteWebhookSource(ctx, "ns-a", "r1"); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if _, err := store.GetWebhookSource(ctx, "r1"); !errors.Is(err, domain.ErrWebhookSourceNotFound) {
		t.Fatalf("get after delete err = %v, want not-found", err)
	}
}

func TestCreateWebhookSourceDuplicateTokenIsConflict(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	at := time.Date(2030, 1, 1, 9, 0, 0, 0, time.UTC)

	if err := store.CreateWebhookSource(ctx, source("r1", "ns-a", "in-use", at)); err != nil {
		t.Fatalf("first create: %v", err)
	}
	// The token index is global (it routes inbound posts), so a different-namespace source
	// reusing the token must come back as a typed conflict, not a raw constraint 500.
	err := store.CreateWebhookSource(ctx, source("r2", "ns-b", "in-use", at))
	if !errors.Is(err, domain.ErrWebhookTokenTaken) {
		t.Fatalf("duplicate token err = %v, want ErrWebhookTokenTaken", err)
	}
}

func TestCreateWebhookSourceDuplicateNameIsConflict(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	at := time.Date(2030, 1, 1, 9, 0, 0, 0, time.UTC)

	r1 := source("r1", "ns-a", "token-1", at)
	r1.Name = "Stripe"
	if err := store.CreateWebhookSource(ctx, r1); err != nil {
		t.Fatalf("first create: %v", err)
	}
	// Same name, same namespace, different token: a name collision, mapped distinctly from
	// the token conflict so the two are told apart by which unique index fired.
	r2 := source("r2", "ns-a", "token-2", at)
	r2.Name = "Stripe"
	if err := store.CreateWebhookSource(ctx, r2); !errors.Is(err, domain.ErrWebhookSourceNameTaken) {
		t.Fatalf("duplicate name err = %v, want ErrWebhookSourceNameTaken", err)
	}
	// A different namespace may reuse the name.
	r3 := source("r3", "ns-b", "token-3", at)
	r3.Name = "Stripe"
	if err := store.CreateWebhookSource(ctx, r3); err != nil {
		t.Fatalf("cross-namespace same name must be allowed: %v", err)
	}
	// Unnamed rows store NULL, which is distinct from every other NULL: no collision.
	if err := store.CreateWebhookSource(ctx, source("r4", "ns-a", "token-4", at)); err != nil {
		t.Fatalf("first unnamed: %v", err)
	}
	if err := store.CreateWebhookSource(ctx, source("r5", "ns-a", "token-5", at)); err != nil {
		t.Fatalf("second unnamed must not collide: %v", err)
	}
}

func TestCreateWebhookEndpointDuplicateURLIsConflict(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	at := time.Date(2030, 1, 1, 9, 0, 0, 0, time.UTC)
	kinds := []domain.WebhookEventType{domain.RunFailedEvent}

	e1 := endpoint("e1", "ns-a", "shop", kinds, at)
	if err := store.CreateWebhookEndpoint(ctx, e1); err != nil {
		t.Fatalf("first create: %v", err)
	}
	// Same (namespace, app, url) is an exact duplicate subscription.
	e2 := endpoint("e2", "ns-a", "shop", kinds, at)
	e2.URL = e1.URL
	if err := store.CreateWebhookEndpoint(ctx, e2); !errors.Is(err, domain.ErrWebhookEndpointURLTaken) {
		t.Fatalf("duplicate url err = %v, want ErrWebhookEndpointURLTaken", err)
	}
	// The same url under a different app scope is a different subscription: allowed.
	e3 := endpoint("e3", "ns-a", "warehouse", kinds, at)
	e3.URL = e1.URL
	if err := store.CreateWebhookEndpoint(ctx, e3); err != nil {
		t.Fatalf("same url, different app must be allowed: %v", err)
	}
}

func TestCreateWebhookEndpointDuplicateNameIsConflict(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	at := time.Date(2030, 1, 1, 9, 0, 0, 0, time.UTC)
	kinds := []domain.WebhookEventType{domain.RunFailedEvent}

	e1 := endpoint("e1", "ns-a", "shop", kinds, at)
	e1.Name = "Alerts"
	if err := store.CreateWebhookEndpoint(ctx, e1); err != nil {
		t.Fatalf("first create: %v", err)
	}
	// Distinct url (helper derives it from the id) but the same name: a name collision.
	e2 := endpoint("e2", "ns-a", "shop", kinds, at)
	e2.Name = "Alerts"
	if err := store.CreateWebhookEndpoint(ctx, e2); !errors.Is(err, domain.ErrWebhookEndpointNameTaken) {
		t.Fatalf("duplicate name err = %v, want ErrWebhookEndpointNameTaken", err)
	}
}

func TestRedeliverWebhookDelivery(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	at := time.Date(2030, 1, 1, 9, 0, 0, 0, time.UTC)

	d := delivery("d1", "ns-a", domain.DeliveryExhausted, at)
	d.Attempts = d.MaxAttempts // exhausted: used its whole budget
	if _, err := store.EnqueueWebhookDelivery(ctx, d); err != nil {
		t.Fatalf("enqueue: %v", err)
	}

	redeliverAt := at.Add(time.Hour)
	if err := store.RedeliverWebhookDelivery(ctx, "ns-a", "d1", redeliverAt); err != nil {
		t.Fatalf("redeliver: %v", err)
	}
	got, _, err := store.GetWebhookDelivery(ctx, "d1")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.Status != domain.DeliveryPending {
		t.Fatalf("status = %q, want pending (re-queued)", got.Status)
	}
	if got.Attempts != d.MaxAttempts {
		t.Fatalf("attempts = %d, want %d (kept so the append-only log stays unique)", got.Attempts, d.MaxAttempts)
	}
	if got.MaxAttempts <= d.MaxAttempts {
		t.Fatalf("maxAttempts = %d, want a fresh budget above %d", got.MaxAttempts, d.MaxAttempts)
	}
	if got.NextAttemptAt == nil || !got.NextAttemptAt.Equal(redeliverAt) {
		t.Fatalf("nextAttemptAt = %v, want due now (%v)", got.NextAttemptAt, redeliverAt)
	}

	// A wrong-namespace or missing id is a clean not-found, never a silent no-op.
	if err := store.RedeliverWebhookDelivery(ctx, "ns-b", "d1", redeliverAt); !errors.Is(err, domain.ErrWebhookDeliveryNotFound) {
		t.Fatalf("cross-namespace redeliver = %v, want not-found", err)
	}
	if err := store.RedeliverWebhookDelivery(ctx, "ns-a", "missing", redeliverAt); !errors.Is(err, domain.ErrWebhookDeliveryNotFound) {
		t.Fatalf("missing redeliver = %v, want not-found", err)
	}
}

func TestRedeliverInFlightDeliveryIsConflict(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	at := time.Date(2030, 1, 1, 9, 0, 0, 0, time.UTC)

	d := delivery("d1", "ns-a", domain.DeliveryDelivering, at)
	if _, err := store.EnqueueWebhookDelivery(ctx, d); err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	// A delivery the sweeper is mid-POST on must not be re-queued underneath it.
	if err := store.RedeliverWebhookDelivery(ctx, "ns-a", "d1", at.Add(time.Hour)); !errors.Is(err, domain.ErrWebhookDeliveryActive) {
		t.Fatalf("redeliver in-flight = %v, want ErrWebhookDeliveryActive", err)
	}
}

func TestWebhookDeliveryListCarriesLastStatusCode(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	at := time.Date(2030, 1, 1, 9, 0, 0, 0, time.UTC)

	d := delivery("d1", "ns-a", domain.DeliveryFailed, at)
	d.EndpointID = "e1"
	if _, err := store.EnqueueWebhookDelivery(ctx, d); err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	for _, a := range []domain.WebhookDeliveryAttempt{
		{ID: "a1", DeliveryID: "d1", NamespaceID: "ns-a", Attempt: 1, Outcome: domain.AttemptHTTPError, StatusCode: 500, CreatedAt: at},
		{ID: "a2", DeliveryID: "d1", NamespaceID: "ns-a", Attempt: 2, Outcome: domain.AttemptHTTPError, StatusCode: 429, CreatedAt: at.Add(time.Second)},
	} {
		if err := store.RecordWebhookAttempt(ctx, a); err != nil {
			t.Fatalf("record %s: %v", a.ID, err)
		}
	}

	list, err := store.ListWebhookDeliveries(ctx, domain.ListWebhookDeliveriesOptions{NamespaceID: "ns-a", Limit: 10})
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(list) != 1 {
		t.Fatalf("list len = %d, want 1", len(list))
	}
	if list[0].LastStatusCode != 429 {
		t.Fatalf("LastStatusCode = %d, want 429 (latest attempt)", list[0].LastStatusCode)
	}

	// A delivery with no attempts yet reports 0 (omitted on the wire), not an error.
	if _, err := store.EnqueueWebhookDelivery(ctx, delivery("d2", "ns-a", domain.DeliveryPending, at.Add(time.Minute))); err != nil {
		t.Fatalf("enqueue d2: %v", err)
	}
	list, err = store.ListWebhookDeliveries(ctx, domain.ListWebhookDeliveriesOptions{NamespaceID: "ns-a", Limit: 10})
	if err != nil {
		t.Fatalf("list2: %v", err)
	}
	if list[0].ID != "d2" || list[0].LastStatusCode != 0 {
		t.Fatalf("newest row = %+v, want d2 with no code", list[0])
	}
}

func TestWebhookEndpointStats(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	at := time.Date(2030, 1, 1, 9, 0, 0, 0, time.UTC)

	statuses := []domain.DeliveryStatus{
		domain.DeliverySucceeded, domain.DeliverySucceeded, domain.DeliveryExhausted, domain.DeliveryPending,
	}
	for i, st := range statuses {
		d := delivery("d"+string(rune('1'+i)), "ns-a", st, at.Add(time.Duration(i)*time.Minute))
		d.EndpointID = "e1"
		if _, err := store.EnqueueWebhookDelivery(ctx, d); err != nil {
			t.Fatalf("enqueue: %v", err)
		}
	}

	stats, err := store.WebhookEndpointStats(ctx, "ns-a", at.Add(-time.Hour))
	if err != nil {
		t.Fatalf("stats: %v", err)
	}
	if len(stats) != 1 {
		t.Fatalf("stats len = %d, want 1", len(stats))
	}
	s := stats[0]
	if s.EndpointID != "e1" || s.Delivered != 4 || s.Succeeded != 2 || s.Failed != 1 {
		t.Fatalf("stats = %+v, want delivered=4 succeeded=2 failed=1", s)
	}
	if s.LastDelivery == nil {
		t.Fatalf("LastDelivery should be set")
	}
}

func keepEndpoint(*domain.WebhookEndpoint) error { return nil }

// A disable that arrives while an edit holds the endpoint waits for it, then lands on the
// edited row: the edit read under the row lock, so it never writes enabled back on.
func TestAnEndpointEditHoldsTheRowAgainstTheSweepersDisable(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	at := time.Date(2030, 1, 1, 9, 0, 0, 0, time.UTC)
	if err := store.CreateWebhookEndpoint(ctx, endpoint("e1", "ns-a", "shop", []domain.WebhookEventType{domain.RunFailedEvent}, at)); err != nil {
		t.Fatalf("create: %v", err)
	}
	read := make(chan struct{})
	release := make(chan struct{})
	disabled := make(chan error, 1)
	go func() {
		<-read
		disabled <- store.DisableWebhookEndpoint(ctx, "e1", domain.WebhookDisabledGone, at)
	}()
	_, err := store.PatchWebhookEndpoint(ctx, "ns-a", "e1", func(cur *domain.WebhookEndpoint) error {
		close(read)
		select {
		case err := <-disabled:
			t.Errorf("the disable did not wait for the edit (err %v)", err)
		case <-time.After(300 * time.Millisecond):
		}
		close(release)
		cur.Name = "renamed"
		return nil
	})
	if err != nil {
		t.Fatalf("patch: %v", err)
	}
	<-release
	select {
	case err := <-disabled:
		if err != nil {
			t.Fatalf("disable: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the disable never ran")
	}
	got, err := store.GetWebhookEndpoint(ctx, "e1")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.Name != "renamed" || got.Enabled || got.DisabledReason != domain.WebhookDisabledGone {
		t.Fatalf("endpoint = name %q enabled %v reason %q, want renamed, off, gone", got.Name, got.Enabled, got.DisabledReason)
	}
}

func TestARefusedEndpointPatchWritesNothing(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	at := time.Date(2030, 1, 1, 9, 0, 0, 0, time.UTC)
	if err := store.CreateWebhookEndpoint(ctx, endpoint("e1", "ns-a", "shop", []domain.WebhookEventType{domain.RunFailedEvent}, at)); err != nil {
		t.Fatalf("create: %v", err)
	}
	refused := errors.New("refused")
	_, err := store.PatchWebhookEndpoint(ctx, "ns-a", "e1", func(cur *domain.WebhookEndpoint) error {
		cur.Name = "half-written"
		return refused
	})
	if !errors.Is(err, refused) {
		t.Fatalf("patch err = %v, want the patch's own", err)
	}
	if got, _ := store.GetWebhookEndpoint(ctx, "e1"); got.Name == "half-written" {
		t.Fatal("a refused patch was written")
	}
}
