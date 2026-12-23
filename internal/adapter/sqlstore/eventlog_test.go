package sqlstore_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/jsontest"
)

func event(id, name, app string, at time.Time) domain.EventRecord {
	return domain.EventRecord{
		NamespaceID: domain.DefaultNamespaceID,
		ID:          id, Name: name, App: app, Source: domain.EventSourceAPI,
		Data: json.RawMessage(`{"k":"v"}`), ReceivedAt: at,
		Woke:      1,
		Triggered: []domain.TriggerOutcome{{Workflow: "wf", RunID: "r-" + id}},
	}
}

func TestPersistAndGetEventRoundTrip(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	at := time.Date(2030, 1, 1, 9, 0, 0, 0, time.UTC)
	in := event("e1", "order.created", "shop", at)
	if err := store.PersistEvent(ctx, in); err != nil {
		t.Fatalf("persist: %v", err)
	}
	got, err := store.GetEvent(ctx, "e1")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.Name != "order.created" || got.App != "shop" || got.Source != domain.EventSourceAPI {
		t.Fatalf("scalars mismatch: %+v", got)
	}
	if !got.ReceivedAt.Equal(at) {
		t.Fatalf("received_at = %v, want %v", got.ReceivedAt, at)
	}
	if !jsontest.SameJSON(t, got.Data, `{"k":"v"}`) {
		t.Fatalf("data = %s", got.Data)
	}
	if len(got.Triggered) != 1 || got.Triggered[0].Workflow != "wf" || got.Triggered[0].RunID != "r-e1" {
		t.Fatalf("triggered round-trip mismatch: %+v", got.Triggered)
	}
}

func TestGetEventMissingIsNotFound(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	if _, err := store.GetEvent(ctx, "nope"); !errors.Is(err, domain.ErrEventNotFound) {
		t.Fatalf("err = %v, want ErrEventNotFound", err)
	}
}

func TestListEventsOrdersDescAndFilters(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	base := time.Date(2030, 1, 1, 9, 0, 0, 0, time.UTC)
	must := func(e domain.EventRecord) {
		if err := store.PersistEvent(ctx, e); err != nil {
			t.Fatalf("persist %s: %v", e.ID, err)
		}
	}
	must(event("e1", "order.created", "shop", base))
	must(event("e2", "order.shipped", "shop", base.Add(time.Minute)))
	must(event("e3", "user.signup", "auth", base.Add(2*time.Minute)))

	all, err := store.ListEvents(ctx, domain.ListEventsOptions{NamespaceID: domain.DefaultNamespaceID})
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(all) != 3 || all[0].ID != "e3" || all[2].ID != "e1" {
		t.Fatalf("want newest-first e3,e2,e1; got %v", ids(all))
	}

	byApp, err := store.ListEvents(ctx, domain.ListEventsOptions{NamespaceID: domain.DefaultNamespaceID, App: "shop"})
	if err != nil {
		t.Fatalf("list app: %v", err)
	}
	if len(byApp) != 2 {
		t.Fatalf("app filter = %v, want 2", ids(byApp))
	}

	byName, err := store.ListEvents(ctx, domain.ListEventsOptions{NamespaceID: domain.DefaultNamespaceID, Name: "user.signup"})
	if err != nil {
		t.Fatalf("list name: %v", err)
	}
	if len(byName) != 1 || byName[0].ID != "e3" {
		t.Fatalf("name filter = %v, want [e3]", ids(byName))
	}

	limited, err := store.ListEvents(ctx, domain.ListEventsOptions{NamespaceID: domain.DefaultNamespaceID, Limit: 1})
	if err != nil {
		t.Fatalf("list limit: %v", err)
	}
	if len(limited) != 1 || limited[0].ID != "e3" {
		t.Fatalf("limit=1 = %v, want [e3]", ids(limited))
	}
}

func TestListEventsOrdersSubSecond(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	base := time.Date(2030, 1, 1, 9, 0, 0, 0, time.UTC)
	must := func(e domain.EventRecord) {
		if err := store.PersistEvent(ctx, e); err != nil {
			t.Fatalf("persist %s: %v", e.ID, err)
		}
	}
	must(event("mid", "e", "shop", base.Add(500*time.Millisecond)))
	must(event("low", "e", "shop", base))
	must(event("high", "e", "shop", base.Add(999999999*time.Nanosecond)))

	all, err := store.ListEvents(ctx, domain.ListEventsOptions{NamespaceID: domain.DefaultNamespaceID})
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	want := []string{"high", "mid", "low"}
	got := ids(all)
	if len(got) != len(want) {
		t.Fatalf("want newest-first %v; got %v", want, got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("want newest-first %v; got %v", want, got)
		}
	}
}

func ids(es []domain.EventRecord) []string {
	out := make([]string, len(es))
	for i, e := range es {
		out[i] = e.ID
	}
	return out
}
