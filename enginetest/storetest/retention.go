package storetest

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
)

func (h *harness) finishedRun(id, ns string, tags map[string]string) {
	h.t.Helper()
	h.createRun(domain.CreateRunInput{ID: id, NamespaceID: ns, Tags: tags})
	h.startStep(domain.StartStepInput{RunID: id, Name: "s"})
	if _, err := h.store.CompleteRun(h.ctx, id, nil); err != nil {
		h.t.Fatalf("complete %q: %v", id, err)
	}
}

func (h *harness) recordSourceDelivery(id, ns string, created time.Time) {
	h.t.Helper()
	d := domain.WebhookSourceDelivery{
		ID: id, NamespaceID: ns, SourceID: "src-1", App: appName, EventName: "stripe.event", Status: domain.SourceDeliveryIngested,
		RequestBody: []byte(`{"id":"evt"}`), BodySize: 12, Attempts: 1, CreatedAt: created, UpdatedAt: created,
	}
	first := domain.WebhookSourceDeliveryAttempt{
		ID: id + "-1", DeliveryID: id, NamespaceID: ns, Attempt: 1, Trigger: domain.SourceDeliveryTriggerInitial,
		Status: domain.SourceDeliveryIngested, CreatedAt: created,
	}
	expectNoErr(h.t, "record source delivery "+id, h.store.RecordWebhookSourceDelivery(h.ctx, d, first))
}

func (h *harness) expectRunGone(id string) {
	h.t.Helper()
	_, err := h.store.GetRun(h.ctx, id)
	expectErr(h.t, "get purged run "+id, err, domain.ErrRunNotFound)
	if len(h.steps(id)) != 0 || len(h.timeline(id)) != 0 {
		h.t.Fatalf("run %q left steps or frames behind", id)
	}
}

func runRetentionCases(t *testing.T, newStore NewStore) {
	t.Run("old finished runs go with their steps, frames and approvals", func(t *testing.T) {
		h := open(t, newStore)
		h.finishedRun("old", nsA, nil)
		h.run("parked-old")
		h.park("parked-old", "appr-old", "gate", 0)
		expectNoErr(t, "cancel", h.store.CancelRun(h.ctx, "parked-old"))
		h.run("live")
		cutoff := h.advance(time.Hour)
		h.finishedRun("recent", nsB, nil)

		n, err := h.store.DeleteRunsEndedBefore(h.ctx, cutoff)
		if err != nil || n != 2 {
			t.Fatalf("deleted = %d, %v", n, err)
		}
		h.expectRunGone("old")
		h.expectRunGone("parked-old")
		_, err = h.store.GetApproval(h.ctx, "appr-old")
		expectErr(t, "approval of a purged run", err, domain.ErrApprovalNotFound)
		h.getRun("live")
		h.getRun("recent")
	})

	t.Run("old events, settled deliveries and inbound deliveries are deleted", func(t *testing.T) {
		h := open(t, newStore)
		h.persistEvent(domain.EventRecord{ID: "old", Name: "e", NamespaceID: nsA, Source: domain.EventSourceAPI})
		h.enqueue(delivery("old-done", nsA, domain.DeliverySucceeded, h.now()))
		h.enqueue(delivery("old-dead", nsB, domain.DeliveryDead, h.now()))
		h.enqueue(delivery("old-pending", nsA, domain.DeliveryPending, h.now()))
		expectNoErr(t, "attempt", h.store.RecordWebhookAttempt(h.ctx, domain.WebhookDeliveryAttempt{ID: "a1", DeliveryID: "old-done", NamespaceID: nsA, Attempt: 1, Outcome: domain.AttemptSucceeded, CreatedAt: h.now()}))
		h.recordSourceDelivery("in-old", nsA, h.now())
		cutoff := h.advance(time.Hour)
		h.persistEvent(domain.EventRecord{ID: "new", Name: "e", NamespaceID: nsA, Source: domain.EventSourceAPI})
		h.enqueue(delivery("new-done", nsA, domain.DeliverySucceeded, cutoff))
		h.recordSourceDelivery("in-new", nsA, cutoff)

		for what, del := range map[string]func(time.Time) (int64, error){
			"events":            func(c time.Time) (int64, error) { return h.store.DeleteEventsReceivedBefore(h.ctx, c) },
			"deliveries":        func(c time.Time) (int64, error) { return h.store.DeleteDeliveriesCreatedBefore(h.ctx, c) },
			"source deliveries": func(c time.Time) (int64, error) { return h.store.DeleteSourceDeliveriesCreatedBefore(h.ctx, c) },
		} {
			want := map[string]int64{"events": 1, "deliveries": 2, "source deliveries": 1}[what]
			if n, err := del(cutoff); err != nil || n != want {
				t.Fatalf("deleted %s = %d, %v; want %d", what, n, err, want)
			}
		}
		_, err := h.store.GetEvent(h.ctx, "old")
		expectErr(t, "old event", err, domain.ErrEventNotFound)
		_, _, err = h.store.GetWebhookDelivery(h.ctx, "old-done")
		expectErr(t, "old delivery", err, domain.ErrWebhookDeliveryNotFound)
		for _, id := range []string{"old-pending", "new-done"} {
			if _, _, err := h.store.GetWebhookDelivery(h.ctx, id); err != nil {
				t.Fatalf("delivery %q: %v", id, err)
			}
		}
		if _, err := h.store.GetEvent(h.ctx, "new"); err != nil {
			t.Fatalf("new event: %v", err)
		}
	})

	t.Run("purging a namespace removes its runs, events and deliveries only", func(t *testing.T) {
		h := open(t, newStore)
		h.seedNamespaceData()
		counts, err := h.store.PurgeNamespaceData(h.ctx, nsA, time.Time{}, nil)
		expectNoErr(t, "purge", err)
		want := domain.NamespacePurgeCounts{Runs: 3, Events: 1, Deliveries: 1, SourceDeliveries: 1, Approvals: 1}
		if counts != want {
			t.Fatalf("counts = %+v, want %+v", counts, want)
		}
		h.expectRunGone("done-a")
		h.getRun("done-b")
		if list, _ := h.store.ListControlActions(h.ctx, domain.ListControlActionsOptions{NamespaceID: nsA}); len(list) != 1 {
			t.Fatal("a purge removed the audit log")
		}
		if defs := h.listWorkflows(nsA); len(defs) != 1 {
			t.Fatal("a purge removed configuration")
		}
		again, err := h.store.PurgeNamespaceData(h.ctx, nsA, time.Time{}, nil)
		if err != nil || again.Total() != 0 {
			t.Fatalf("second purge = %+v, %v", again, err)
		}
	})

	t.Run("purging with a cutoff or tags narrows what goes", func(t *testing.T) {
		h := open(t, newStore)
		h.seedNamespaceData()
		cutoff := h.now()
		h.advance(time.Hour)
		h.finishedRun("done-late", nsA, nil)

		tagged, err := h.store.PurgeNamespaceData(h.ctx, nsA, time.Time{}, map[string]string{"keep": "no"})
		expectNoErr(t, "purge by tag", err)
		if tagged != (domain.NamespacePurgeCounts{Runs: 1}) {
			t.Fatalf("tag purge = %+v", tagged)
		}
		h.expectRunGone("tagged-a")

		byAge, err := h.store.PurgeNamespaceData(h.ctx, nsA, cutoff, nil)
		expectNoErr(t, "purge by age", err)
		if byAge != (domain.NamespacePurgeCounts{Runs: 1, Events: 1, Deliveries: 1, SourceDeliveries: 1}) {
			t.Fatalf("age purge = %+v", byAge)
		}
		h.getRun("done-late")
		h.getRun("parked-a")
	})

	t.Run("erasing a namespace removes everything but its identity", func(t *testing.T) {
		h := open(t, newStore)
		h.seedNamespaceData()
		counts, err := h.store.EraseNamespaceData(h.ctx, nsA)
		expectNoErr(t, "erase", err)
		want := domain.NamespaceEraseCounts{
			NamespacePurgeCounts: domain.NamespacePurgeCounts{Runs: 3, Events: 1, Deliveries: 1, SourceDeliveries: 1, Approvals: 1},
			ControlActions:       1,
			Total:                15,
		}
		if counts != want {
			t.Fatalf("counts = %+v, want %+v", counts, want)
		}
		if defs := h.listWorkflows(nsA); len(defs) != 0 {
			t.Fatal("erase left a workflow")
		}
		if apps, _ := h.store.ListApps(h.ctx, nsA); len(apps) != 0 {
			t.Fatal("erase left an app")
		}
		if list, _ := h.store.ListNamespaces(h.ctx); len(list) != 3 {
			t.Fatal("erase removed the namespace")
		}
		h.getRun("done-b")
		again, err := h.store.EraseNamespaceData(h.ctx, nsA)
		if err != nil || again.Total != 0 {
			t.Fatalf("second erase = %+v, %v", again, err)
		}
	})
}

// seedNamespaceData gives nsA one of everything a purge or an erasure touches, and nsB a
// finished run that must survive both.
func (h *harness) seedNamespaceData() {
	h.t.Helper()
	h.finishedRun("done-a", nsA, nil)
	h.finishedRun("tagged-a", nsA, map[string]string{"keep": "no"})
	h.run("parked-a")
	h.park("parked-a", "appr-a", "gate", 0)
	h.finishedRun("done-b", nsB, nil)
	h.persistEvent(domain.EventRecord{ID: "evt-a", Name: "e", NamespaceID: nsA, Source: domain.EventSourceAPI})
	h.enqueue(delivery("dlv-a", nsA, domain.DeliverySucceeded, h.now()))
	h.recordSourceDelivery("in-a", nsA, h.now())
	expectNoErr(h.t, "control action", h.store.RecordControlAction(h.ctx, domain.ControlAction{ID: "ctl-a", NamespaceID: nsA, Action: domain.ControlCancel, CreatedAt: h.now()}))
	h.register(domain.WorkflowDefinition{Name: workflowName})
	expectNoErr(h.t, "app", h.store.UpsertApp(h.ctx, domain.App{NamespaceID: nsA, Name: appName}))
	expectNoErr(h.t, "endpoint", h.store.CreateWebhookEndpoint(h.ctx, endpoint("ep-a", nsA, "", appName, "https://a.test")))
	expectNoErr(h.t, "source", h.store.CreateWebhookSource(h.ctx, source("src-a", nsA, "", "tok-a")))
	expectNoErr(h.t, "debounce", h.store.UpsertDebounce(h.ctx, domain.DebouncePending{Workflow: workflowName, Key: "k", NamespaceID: nsA, FireAt: h.now()}))
	expectNoErr(h.t, "batch", h.store.AppendBatch(h.ctx, domain.BatchItem{ID: "batch-a", Workflow: workflowName, Key: "k", NamespaceID: nsA, Input: json.RawMessage(`{}`)}))
	h.advance(tick)
}
