package storetest

import (
	"encoding/json"
	"slices"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
)

func runEventCases(t *testing.T, newStore NewStore) {
	t.Run("events are kept per namespace and read newest first", func(t *testing.T) {
		h := open(t, newStore)
		triggered := []domain.TriggerOutcome{{Workflow: workflowName, App: appName, RunID: "run-1"}, {Workflow: "other", Debounced: true}}
		h.persistEvent(domain.EventRecord{ID: "e1", Name: "order.paid", NamespaceID: nsA, App: "web", Runner: "r1", Source: domain.EventSourceWebhook, Data: json.RawMessage(`{"id":1}`), Woke: 2, Triggered: triggered})
		h.persistEvent(domain.EventRecord{ID: "e2", Name: "order.sent", NamespaceID: nsA, App: "web", Source: domain.EventSourceAPI})
		h.persistEvent(domain.EventRecord{ID: "e3", Name: "order.paid", NamespaceID: nsA, App: "api", Source: domain.EventSourceEmit})
		h.persistEvent(domain.EventRecord{ID: "e4", Name: "order.paid", NamespaceID: nsB, Source: domain.EventSourceAPI})

		expectEventIDs(t, h, domain.ListEventsOptions{NamespaceID: nsA}, "e3", "e2", "e1")
		expectEventIDs(t, h, domain.ListEventsOptions{NamespaceID: nsA, App: "web"}, "e2", "e1")
		expectEventIDs(t, h, domain.ListEventsOptions{NamespaceID: nsA, Name: "order.paid"}, "e3", "e1")
		expectEventIDs(t, h, domain.ListEventsOptions{NamespaceID: nsA, Limit: 1}, "e3")
		expectEventIDs(t, h, domain.ListEventsOptions{NamespaceID: nsB}, "e4")

		got, err := h.store.GetEvent(h.ctx, "e1")
		expectNoErr(t, "get event", err)
		fields := got.Name == "order.paid" && got.NamespaceID == nsA && got.App == "web" && got.Runner == "r1" && got.Source == domain.EventSourceWebhook
		if !fields || got.Woke != 2 || !slices.Equal(got.Triggered, triggered) || !got.ReceivedAt.Equal(epoch) {
			t.Fatalf("event = %+v", got)
		}
		expectJSON(t, "data", got.Data, `{"id":1}`)
		if e2, _ := h.store.GetEvent(h.ctx, "e2"); e2.Triggered == nil || len(e2.Triggered) != 0 || e2.Data != nil {
			t.Fatalf("an event with no outcomes = %+v", e2)
		}
		_, err = h.store.GetEvent(h.ctx, "nope")
		expectErr(t, "get missing", err, domain.ErrEventNotFound)
	})

	t.Run("events filter by source and a time range and page after a cursor", func(t *testing.T) {
		h := open(t, newStore)
		at := func(n int) time.Time { return epoch.Add(time.Duration(n) * time.Minute) }
		h.persistEvent(domain.EventRecord{ID: "e1", Name: "a", NamespaceID: nsA, Source: domain.EventSourceAPI, ReceivedAt: at(1)})
		h.persistEvent(domain.EventRecord{ID: "e2", Name: "a", NamespaceID: nsA, Source: domain.EventSourceEmit, ReceivedAt: at(2)})
		h.persistEvent(domain.EventRecord{ID: "e3a", Name: "a", NamespaceID: nsA, Source: domain.EventSourceAPI, ReceivedAt: at(3)})
		h.persistEvent(domain.EventRecord{ID: "e3b", Name: "a", NamespaceID: nsA, Source: domain.EventSourceWebhook, ReceivedAt: at(3)})
		h.persistEvent(domain.EventRecord{ID: "e4", Name: "a", NamespaceID: nsA, Source: domain.EventSourceAPI, ReceivedAt: at(4)})
		h.persistEvent(domain.EventRecord{ID: "x1", Name: "a", NamespaceID: nsB, Source: domain.EventSourceAPI, ReceivedAt: at(3)})

		expectEventIDs(t, h, domain.ListEventsOptions{NamespaceID: nsA}, "e4", "e3b", "e3a", "e2", "e1")
		expectEventIDs(t, h, domain.ListEventsOptions{NamespaceID: nsA, Source: domain.EventSourceAPI}, "e4", "e3a", "e1")
		expectEventIDs(t, h, domain.ListEventsOptions{NamespaceID: nsA, Since: at(2), Until: at(4)}, "e3b", "e3a", "e2")
		expectEventIDs(t, h, domain.ListEventsOptions{NamespaceID: nsA, Since: at(3)}, "e4", "e3b", "e3a")
		expectEventIDs(t, h, domain.ListEventsOptions{NamespaceID: nsA, Until: at(3)}, "e2", "e1")
		after := &domain.EventCursor{ReceivedAt: at(3), ID: "e3b"}
		expectEventIDs(t, h, domain.ListEventsOptions{NamespaceID: nsA, After: after}, "e3a", "e2", "e1")
		expectEventIDs(t, h, domain.ListEventsOptions{NamespaceID: nsA, After: after, Limit: 1}, "e3a")
		expectEventIDs(t, h, domain.ListEventsOptions{NamespaceID: nsB, Since: at(3)}, "x1")
	})

	t.Run("persist event refuses an empty namespace and a duplicate id", func(t *testing.T) {
		h := open(t, newStore)
		expectErr(t, "empty namespace", h.store.PersistEvent(h.ctx, domain.EventRecord{ID: "e1", Name: "x", Source: domain.EventSourceAPI, ReceivedAt: h.now()}), domain.ErrNamespaceRequired)
		h.persistEvent(domain.EventRecord{ID: "e1", Name: "x", NamespaceID: nsA, Source: domain.EventSourceAPI})
		if err := h.store.PersistEvent(h.ctx, domain.EventRecord{ID: "e1", Name: "x", NamespaceID: nsA, Source: domain.EventSourceAPI, ReceivedAt: h.now()}); err == nil {
			t.Fatal("a duplicate event id was stored")
		}
	})

	t.Run("control actions read newest first, filtered by action and run", func(t *testing.T) {
		h := open(t, newStore)
		for _, a := range []domain.ControlAction{
			{ID: "c1", NamespaceID: nsA, Action: domain.ControlCancel, RunID: "run-a", Actor: "user:ana", Detail: json.RawMessage(`{"why":"stuck"}`)},
			{ID: "c2", NamespaceID: nsA, Action: domain.ControlReplay, RunID: "run-b", NewRunID: "run-a"},
			{ID: "c3", NamespaceID: nsA, Action: domain.ControlCancel, RunID: "run-c"},
			{ID: "c4", NamespaceID: nsB, Action: domain.ControlCancel, RunID: "run-a"},
		} {
			a.CreatedAt = h.advance(tick)
			expectNoErr(t, "record "+a.ID, h.store.RecordControlAction(h.ctx, a))
		}
		expectActionIDs(t, h, domain.ListControlActionsOptions{NamespaceID: nsA}, "c3", "c2", "c1")
		expectActionIDs(t, h, domain.ListControlActionsOptions{NamespaceID: nsA, Action: domain.ControlCancel}, "c3", "c1")
		expectActionIDs(t, h, domain.ListControlActionsOptions{NamespaceID: nsA, RunID: "run-a"}, "c2", "c1")
		expectActionIDs(t, h, domain.ListControlActionsOptions{NamespaceID: nsA, Limit: 2}, "c3", "c2")
		expectActionIDs(t, h, domain.ListControlActionsOptions{NamespaceID: nsB}, "c4")

		list, _ := h.store.ListControlActions(h.ctx, domain.ListControlActionsOptions{NamespaceID: nsA, Action: domain.ControlCancel})
		first := list[1]
		if first.Actor != "user:ana" || first.RunID != "run-a" || !first.CreatedAt.Equal(epoch.Add(tick)) {
			t.Fatalf("action = %+v", first)
		}
		expectJSON(t, "detail", first.Detail, `{"why":"stuck"}`)
		expectErr(t, "empty namespace", h.store.RecordControlAction(h.ctx, domain.ControlAction{ID: "c9", Action: domain.ControlCancel, CreatedAt: h.now()}), domain.ErrNamespaceRequired)
		if err := h.store.RecordControlAction(h.ctx, domain.ControlAction{ID: "c1", NamespaceID: nsA, Action: domain.ControlCancel, CreatedAt: h.now()}); err == nil {
			t.Fatal("a duplicate control action id was stored")
		}
	})
}

func expectEventIDs(t *testing.T, h *harness, opts domain.ListEventsOptions, want ...string) {
	t.Helper()
	list, err := h.store.ListEvents(h.ctx, opts)
	expectNoErr(t, "list events", err)
	ids := make([]string, len(list))
	for i, e := range list {
		ids[i] = e.ID
	}
	if !slices.Equal(ids, want) {
		t.Fatalf("events for %+v = %v, want %v", opts, ids, want)
	}
}

func expectActionIDs(t *testing.T, h *harness, opts domain.ListControlActionsOptions, want ...string) {
	t.Helper()
	list, err := h.store.ListControlActions(h.ctx, opts)
	expectNoErr(t, "list control actions", err)
	ids := make([]string, len(list))
	for i, a := range list {
		ids[i] = a.ID
	}
	if !slices.Equal(ids, want) {
		t.Fatalf("control actions for %+v = %v, want %v", opts, ids, want)
	}
}
