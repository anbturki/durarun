package sqlstore_test

import (
	"context"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
)

// Rows written by the removed Kafka connector are history: its event provenance and audit
// kinds are gone from the closed sets, but the rows must still list rather than fail a read.
func TestRowsFromARemovedTransportStillReadBack(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	at := time.Date(2030, 1, 1, 9, 0, 0, 0, time.UTC)

	legacyEvent := event("e-kafka", "order.created", "shop", at)
	legacyEvent.Source = domain.EventSource("kafka")
	if err := store.PersistEvent(ctx, legacyEvent); err != nil {
		t.Fatalf("persist: %v", err)
	}
	got, err := store.GetEvent(ctx, "e-kafka")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.Source != "kafka" {
		t.Fatalf("source = %q, want the stored %q", got.Source, "kafka")
	}
	listed, err := store.ListEvents(ctx, domain.ListEventsOptions{NamespaceID: domain.DefaultNamespaceID})
	if err != nil {
		t.Fatalf("list events: %v", err)
	}
	if len(listed) != 1 || listed[0].ID != "e-kafka" {
		t.Fatalf("listed events = %+v, want [e-kafka]", listed)
	}

	legacyAction := controlAction("ca-kafka", "namespace-a", domain.ControlActionKind("kafka_source_create"), "", at)
	if err := store.RecordControlAction(ctx, legacyAction); err != nil {
		t.Fatalf("record: %v", err)
	}
	actions := mustList(t, store, domain.ListControlActionsOptions{NamespaceID: "namespace-a"})
	if len(actions) != 1 || actions[0].Action != "kafka_source_create" {
		t.Fatalf("listed actions = %+v, want one kafka_source_create", actions)
	}
}
