package sqlstore_test

import (
	"context"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
)

func sourceDelivery(id, namespace, sourceID string, status domain.WebhookSourceDeliveryStatus, at time.Time) domain.WebhookSourceDelivery {
	return domain.WebhookSourceDelivery{
		ID: id, NamespaceID: namespace, SourceID: sourceID, App: "shop", EventName: "stripe.charge",
		Status: status, EventID: "evt-1", RunID: "run-1", RequestBody: []byte(`{"id":"evt_1"}`),
		RequestHeaders: map[string]string{"Content-Type": "application/json"},
		BodySize:       14, Attempts: 1, CreatedAt: at, UpdatedAt: at,
	}
}

func firstAttempt(id, deliveryID, namespace string, status domain.WebhookSourceDeliveryStatus, at time.Time) domain.WebhookSourceDeliveryAttempt {
	return domain.WebhookSourceDeliveryAttempt{
		ID: id, DeliveryID: deliveryID, NamespaceID: namespace, Attempt: 1,
		Trigger: domain.SourceDeliveryTriggerInitial, Status: status, EventID: "evt-1", RunID: "run-1", CreatedAt: at,
	}
}

func TestWebhookSourceDeliveryRoundTripAndAttempts(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	at := time.Date(2030, 1, 1, 9, 0, 0, 0, time.UTC)

	d := sourceDelivery("wsd_1", "namespace-a", "src-1", domain.SourceDeliveryIngested, at)
	if err := store.RecordWebhookSourceDelivery(ctx, d, firstAttempt("wsda_1", "wsd_1", "namespace-a", domain.SourceDeliveryIngested, at)); err != nil {
		t.Fatalf("record: %v", err)
	}

	got, attempts, err := store.GetWebhookSourceDelivery(ctx, "wsd_1")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.SourceID != "src-1" || got.Status != domain.SourceDeliveryIngested || string(got.RequestBody) != `{"id":"evt_1"}` {
		t.Fatalf("round-trip lost fields: %+v", got)
	}
	if got.EventID != "evt-1" || got.RunID != "run-1" {
		t.Fatalf("round-trip lost eventId/runId: eventId=%q runId=%q", got.EventID, got.RunID)
	}
	if attempts[0].EventID != "evt-1" {
		t.Fatalf("attempt eventId not round-tripped: %q", attempts[0].EventID)
	}
	if got.RequestHeaders["Content-Type"] != "application/json" {
		t.Fatalf("headers not round-tripped: %+v", got.RequestHeaders)
	}
	if len(attempts) != 1 || attempts[0].Trigger != domain.SourceDeliveryTriggerInitial {
		t.Fatalf("want one initial attempt, got %+v", attempts)
	}

	// A replay appends attempt 2 but must NOT rewrite the delivery's headline outcome: the
	// status stays frozen at the original ingest, only the attempt count advances. The
	// replay's own (deduped) outcome lives on its attempt row, so a diagnostic replay never
	// mutates the status a later ?status= filter reads.
	replayAt := at.Add(time.Minute)
	replay := domain.WebhookSourceDeliveryAttempt{
		ID: "wsda_2", DeliveryID: "wsd_1", NamespaceID: "namespace-a", Attempt: 2,
		Trigger: domain.SourceDeliveryTriggerReplay, Actor: "key-alice",
		Status: domain.SourceDeliveryDeduped, CreatedAt: replayAt,
	}
	if err := store.AppendWebhookSourceDeliveryAttempt(ctx, replay); err != nil {
		t.Fatalf("append replay: %v", err)
	}
	got, attempts, err = store.GetWebhookSourceDelivery(ctx, "wsd_1")
	if err != nil {
		t.Fatalf("get after replay: %v", err)
	}
	if got.Status != domain.SourceDeliveryIngested || got.Attempts != 2 {
		t.Fatalf("replay must freeze status, only bump attempts: status=%s attempts=%d", got.Status, got.Attempts)
	}
	if len(attempts) != 2 || attempts[1].Actor != "key-alice" || attempts[1].Trigger != domain.SourceDeliveryTriggerReplay {
		t.Fatalf("want two attempts with a replay actor, got %+v", attempts)
	}
	if attempts[1].Status != domain.SourceDeliveryDeduped {
		t.Fatalf("replay outcome must live on the attempt: got %s", attempts[1].Status)
	}
}

func TestListWebhookSourceDeliveriesFiltersAndPaginates(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	base := time.Date(2030, 1, 1, 9, 0, 0, 0, time.UTC)

	// Three ingested for src-1, one unauthorized for src-1, one for a different source.
	for i, spec := range []struct {
		id     string
		src    string
		status domain.WebhookSourceDeliveryStatus
	}{
		{"d1", "src-1", domain.SourceDeliveryIngested},
		{"d2", "src-1", domain.SourceDeliveryIngested},
		{"d3", "src-1", domain.SourceDeliveryUnauthorized},
		{"d4", "src-1", domain.SourceDeliveryIngested},
		{"d5", "src-2", domain.SourceDeliveryIngested},
	} {
		at := base.Add(time.Duration(i) * time.Minute)
		d := sourceDelivery(spec.id, "namespace-a", spec.src, spec.status, at)
		if err := store.RecordWebhookSourceDelivery(ctx, d, firstAttempt("a_"+spec.id, spec.id, "namespace-a", spec.status, at)); err != nil {
			t.Fatalf("record %s: %v", spec.id, err)
		}
	}

	// Scope to src-1: four rows, newest first.
	all, err := store.ListWebhookSourceDeliveries(ctx, domain.ListWebhookSourceDeliveriesOptions{NamespaceID: "namespace-a", SourceID: "src-1", Limit: 50})
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(all) != 4 || all[0].ID != "d4" {
		t.Fatalf("want 4 src-1 rows newest-first, got %d (first %q)", len(all), first(all))
	}

	// Filter by status.
	ing, err := store.ListWebhookSourceDeliveries(ctx, domain.ListWebhookSourceDeliveriesOptions{NamespaceID: "namespace-a", SourceID: "src-1", Status: domain.SourceDeliveryIngested, Limit: 50})
	if err != nil {
		t.Fatalf("list ingested: %v", err)
	}
	if len(ing) != 3 {
		t.Fatalf("want 3 ingested, got %d", len(ing))
	}

	// Keyset page of 2 then the next page.
	page1, err := store.ListWebhookSourceDeliveries(ctx, domain.ListWebhookSourceDeliveriesOptions{NamespaceID: "namespace-a", SourceID: "src-1", Limit: 2})
	if err != nil || len(page1) != 2 {
		t.Fatalf("page1 = %d rows (err %v)", len(page1), err)
	}
	last := page1[1]
	page2, err := store.ListWebhookSourceDeliveries(ctx, domain.ListWebhookSourceDeliveriesOptions{
		NamespaceID: "namespace-a", SourceID: "src-1", Limit: 2,
		CursorCreatedAt: last.CreatedAt, CursorID: last.ID,
	})
	if err != nil || len(page2) != 2 {
		t.Fatalf("page2 = %d rows (err %v)", len(page2), err)
	}
	if page2[0].ID == page1[0].ID || page2[0].ID == page1[1].ID {
		t.Fatalf("page2 overlaps page1: %q after %q,%q", page2[0].ID, page1[0].ID, page1[1].ID)
	}
}

func TestDeleteSourceDeliveriesCreatedBefore(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	old := time.Date(2030, 1, 1, 9, 0, 0, 0, time.UTC)
	fresh := old.Add(48 * time.Hour)

	for _, spec := range []struct {
		id string
		at time.Time
	}{{"old1", old}, {"fresh1", fresh}} {
		d := sourceDelivery(spec.id, "namespace-a", "src-1", domain.SourceDeliveryIngested, spec.at)
		if err := store.RecordWebhookSourceDelivery(ctx, d, firstAttempt("a_"+spec.id, spec.id, "namespace-a", domain.SourceDeliveryIngested, spec.at)); err != nil {
			t.Fatalf("record %s: %v", spec.id, err)
		}
	}

	n, err := store.DeleteSourceDeliveriesCreatedBefore(ctx, old.Add(24*time.Hour))
	if err != nil {
		t.Fatalf("purge: %v", err)
	}
	if n != 1 {
		t.Fatalf("purged %d, want 1", n)
	}
	// The purged delivery's attempts went with it (ON DELETE CASCADE); the fresh one stays.
	if _, _, err := store.GetWebhookSourceDelivery(ctx, "old1"); err != domain.ErrWebhookSourceDeliveryNotFound {
		t.Fatalf("old delivery still present, err = %v", err)
	}
	if _, _, err := store.GetWebhookSourceDelivery(ctx, "fresh1"); err != nil {
		t.Fatalf("fresh delivery purged: %v", err)
	}
}

func first(ds []domain.WebhookSourceDelivery) string {
	if len(ds) == 0 {
		return ""
	}
	return ds[0].ID
}
