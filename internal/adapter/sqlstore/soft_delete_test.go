package sqlstore_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
)

func TestDeletedWebhookEndpointIsHiddenAndSkippedForDelivery(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	at := time.Date(2030, 1, 1, 9, 0, 0, 0, time.UTC)
	kinds := []domain.WebhookEventType{domain.RunFailedEvent}

	e := endpoint("e1", "ns-a", "shop", kinds, at)
	e.Name = "Alerts"
	if err := store.CreateWebhookEndpoint(ctx, e); err != nil {
		t.Fatalf("create: %v", err)
	}
	if err := store.DeleteWebhookEndpoint(ctx, "ns-a", "e1"); err != nil {
		t.Fatalf("delete: %v", err)
	}

	if got, err := store.ListWebhookEndpoints(ctx, "ns-a"); err != nil || len(got) != 0 {
		t.Fatalf("list after delete = %+v, %v, want empty", got, err)
	}
	targets, err := store.ListEndpointsForEvent(ctx, "ns-a", "shop", domain.RunFailedEvent)
	if err != nil || len(targets) != 0 {
		t.Fatalf("delivery targets after delete = %+v, %v, want none", targets, err)
	}
	if _, err := store.PatchWebhookEndpoint(ctx, "ns-a", "e1", keepEndpoint); !errors.Is(err, domain.ErrWebhookEndpointNotFound) {
		t.Fatalf("update after delete err = %v, want not-found", err)
	}
	if err := store.DeleteWebhookEndpoint(ctx, "ns-a", "e1"); !errors.Is(err, domain.ErrWebhookEndpointNotFound) {
		t.Fatalf("second delete err = %v, want not-found", err)
	}

	again := endpoint("e2", "ns-a", "shop", kinds, at)
	again.Name = "Alerts"
	again.URL = e.URL
	if err := store.CreateWebhookEndpoint(ctx, again); err != nil {
		t.Fatalf("re-create with the deleted name and url: %v", err)
	}
}

func TestDeletedWebhookSourceRejectsInboundAndKeepsItsToken(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	at := time.Date(2030, 1, 1, 9, 0, 0, 0, time.UTC)

	r := source("r1", "ns-a", "token-1", at)
	r.Name = "Stripe"
	if err := store.CreateWebhookSource(ctx, r); err != nil {
		t.Fatalf("create: %v", err)
	}
	if err := store.DeleteWebhookSource(ctx, "ns-a", "r1"); err != nil {
		t.Fatalf("delete: %v", err)
	}

	if _, err := store.GetWebhookSourceByToken(ctx, "token-1"); !errors.Is(err, domain.ErrWebhookSourceNotFound) {
		t.Fatalf("inbound lookup after delete err = %v, want not-found", err)
	}
	if got, err := store.ListWebhookSources(ctx, "ns-a"); err != nil || len(got) != 0 {
		t.Fatalf("list after delete = %+v, %v, want empty", got, err)
	}
	if err := store.UpdateWebhookSource(ctx, r); !errors.Is(err, domain.ErrWebhookSourceNotFound) {
		t.Fatalf("update after delete err = %v, want not-found", err)
	}
	if err := store.DeleteWebhookSource(ctx, "ns-a", "r1"); !errors.Is(err, domain.ErrWebhookSourceNotFound) {
		t.Fatalf("second delete err = %v, want not-found", err)
	}

	again := source("r2", "ns-a", "token-2", at)
	again.Name = "Stripe"
	if err := store.CreateWebhookSource(ctx, again); err != nil {
		t.Fatalf("re-create with the deleted name: %v", err)
	}
	reused := source("r3", "ns-a", "token-1", at)
	if err := store.CreateWebhookSource(ctx, reused); !errors.Is(err, domain.ErrWebhookTokenTaken) {
		t.Fatalf("reusing a deleted source's token err = %v, want ErrWebhookTokenTaken", err)
	}
}

func TestEraseRemovesSoftDeletedWebhookConfig(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	at := time.Date(2030, 1, 1, 9, 0, 0, 0, time.UTC)

	if err := store.CreateWebhookSource(ctx, source("r1", "ns-a", "token-1", at)); err != nil {
		t.Fatalf("create source: %v", err)
	}
	if err := store.DeleteWebhookSource(ctx, "ns-a", "r1"); err != nil {
		t.Fatalf("delete source: %v", err)
	}
	if _, err := store.EraseNamespaceData(ctx, "ns-a"); err != nil {
		t.Fatalf("erase: %v", err)
	}
	if err := store.CreateWebhookSource(ctx, source("r2", "ns-b", "token-1", at)); err != nil {
		t.Fatalf("token should be free once the erased row is gone: %v", err)
	}
}

func TestDeleteCryptoShredsSealedSecrets(t *testing.T) {
	ctx := context.Background()
	store, dsn := openPGShared(t, fake.NewClock(time.Now()))
	at := time.Date(2030, 1, 1, 9, 0, 0, 0, time.UTC)

	if err := store.CreateWebhookEndpoint(ctx, endpoint("e1", "ns-a", "shop", []domain.WebhookEventType{domain.RunFailedEvent}, at)); err != nil {
		t.Fatalf("create endpoint: %v", err)
	}
	if err := store.CreateWebhookSource(ctx, source("r1", "ns-a", "token-1", at)); err != nil {
		t.Fatalf("create source: %v", err)
	}
	if err := store.DeleteWebhookEndpoint(ctx, "ns-a", "e1"); err != nil {
		t.Fatalf("delete endpoint: %v", err)
	}
	if err := store.DeleteWebhookSource(ctx, "ns-a", "r1"); err != nil {
		t.Fatalf("delete source: %v", err)
	}

	for _, row := range []struct{ table, column, id string }{
		{"webhook_endpoint", "secret_enc", "e1"},
		{"webhook_source", "secret_enc", "r1"},
	} {
		if n := sealedSecretLen(t, dsn, row.table, row.column, row.id); n != 0 {
			t.Errorf("%s %s secret = %d bytes after delete, want shredded", row.table, row.id, n)
		}
	}
}
