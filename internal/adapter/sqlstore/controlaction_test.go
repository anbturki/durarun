package sqlstore_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/jsontest"
)

func controlAction(id, namespace string, kind domain.ControlActionKind, runID string, at time.Time) domain.ControlAction {
	return domain.ControlAction{
		ID: id, NamespaceID: namespace, Action: kind, RunID: runID, Actor: "dashboard",
		Detail: json.RawMessage(`{"k":"v"}`), CreatedAt: at,
	}
}

func TestControlActionRoundTripAndNamespaceIsolation(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	base := time.Date(2030, 1, 1, 9, 0, 0, 0, time.UTC)

	for _, a := range []domain.ControlAction{
		controlAction("ca1", "namespace-a", domain.ControlCancel, "run-1", base),
		controlAction("ca2", "namespace-a", domain.ControlReplay, "run-1", base.Add(time.Second)),
		controlAction("ca3", "namespace-b", domain.ControlReplay, "run-9", base.Add(2*time.Second)),
	} {
		if err := store.RecordControlAction(ctx, a); err != nil {
			t.Fatalf("record %s: %v", a.ID, err)
		}
	}

	a := mustList(t, store, domain.ListControlActionsOptions{NamespaceID: "namespace-a"})
	if len(a) != 2 {
		t.Fatalf("namespace-a actions = %d, want 2", len(a))
	}
	// newest-first.
	if a[0].ID != "ca2" || a[1].ID != "ca1" {
		t.Fatalf("order = %s,%s, want ca2,ca1", a[0].ID, a[1].ID)
	}
	if a[0].Actor != "dashboard" || !jsontest.SameJSON(t, a[0].Detail, `{"k":"v"}`) {
		t.Fatalf("round-trip lost fields: %+v", a[0])
	}

	// namespace-b's entry never leaks into namespace-a, even filtering by its run id.
	leak := mustList(t, store, domain.ListControlActionsOptions{NamespaceID: "namespace-a", RunID: "run-9"})
	if len(leak) != 0 {
		t.Fatalf("cross-namespace leak: %+v", leak)
	}
}

func TestControlActionActionAndRunFilters(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	base := time.Date(2030, 1, 1, 9, 0, 0, 0, time.UTC)
	_ = store.RecordControlAction(ctx, controlAction("ca1", "namespace-a", domain.ControlCancel, "run-1", base))
	_ = store.RecordControlAction(ctx, controlAction("ca2", "namespace-a", domain.ControlReplay, "run-2", base.Add(time.Second)))

	byAction := mustList(t, store, domain.ListControlActionsOptions{NamespaceID: "namespace-a", Action: domain.ControlReplay})
	if len(byAction) != 1 || byAction[0].ID != "ca2" {
		t.Fatalf("action filter = %+v, want [ca2]", byAction)
	}
	byRun := mustList(t, store, domain.ListControlActionsOptions{NamespaceID: "namespace-a", RunID: "run-1"})
	if len(byRun) != 1 || byRun[0].ID != "ca1" {
		t.Fatalf("run filter = %+v, want [ca1]", byRun)
	}
}

func TestControlActionLimitClamping(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	base := time.Date(2030, 1, 1, 9, 0, 0, 0, time.UTC)
	for i, id := range []string{"ca1", "ca2", "ca3"} {
		a := controlAction(id, "namespace-a", domain.ControlCancel, "run-1", base.Add(time.Duration(i)*time.Second))
		if err := store.RecordControlAction(ctx, a); err != nil {
			t.Fatalf("record %s: %v", id, err)
		}
	}

	// An explicit positive limit caps the page (newest first).
	if got := mustList(t, store, domain.ListControlActionsOptions{NamespaceID: "namespace-a", Limit: 2}); len(got) != 2 || got[0].ID != "ca3" {
		t.Fatalf("limit 2 = %+v, want [ca3, ca2]", got)
	}
	// Zero and negative limits fall back to the default cap, returning all rows here.
	for _, n := range []int{0, -5} {
		if got := mustList(t, store, domain.ListControlActionsOptions{NamespaceID: "namespace-a", Limit: n}); len(got) != 3 {
			t.Fatalf("limit %d returned %d rows, want all 3 (default cap)", n, len(got))
		}
	}
}

func TestControlActionOrderDeterministicOnTimestampTie(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	at := time.Date(2030, 1, 1, 9, 0, 0, 0, time.UTC)
	// Identical created_at: the id DESC tiebreaker decides order (deterministic paging).
	for _, id := range []string{"ca1", "ca2"} {
		if err := store.RecordControlAction(ctx, controlAction(id, "namespace-a", domain.ControlCancel, "run-1", at)); err != nil {
			t.Fatalf("record %s: %v", id, err)
		}
	}
	got := mustList(t, store, domain.ListControlActionsOptions{NamespaceID: "namespace-a"})
	if len(got) != 2 || got[0].ID != "ca2" || got[1].ID != "ca1" {
		t.Fatalf("tie order = %+v, want [ca2, ca1] by id DESC", got)
	}
}

func TestControlActionNilDetailRoundTrips(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	at := time.Date(2030, 1, 1, 9, 0, 0, 0, time.UTC)
	a := domain.ControlAction{ID: "ca1", NamespaceID: "namespace-a", Action: domain.ControlCancel, RunID: "run-1", Actor: "dashboard", CreatedAt: at}
	if err := store.RecordControlAction(ctx, a); err != nil {
		t.Fatalf("record: %v", err)
	}
	got := mustList(t, store, domain.ListControlActionsOptions{NamespaceID: "namespace-a"})
	if len(got) != 1 || got[0].Detail != nil {
		t.Fatalf("nil detail round-trip = %+v, want Detail nil", got)
	}
}

func mustList(t *testing.T, store interface {
	ListControlActions(context.Context, domain.ListControlActionsOptions) ([]domain.ControlAction, error)
}, opts domain.ListControlActionsOptions) []domain.ControlAction {
	t.Helper()
	out, err := store.ListControlActions(context.Background(), opts)
	if err != nil {
		t.Fatalf("list control actions: %v", err)
	}
	return out
}
