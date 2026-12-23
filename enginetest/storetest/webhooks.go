package storetest

import (
	"encoding/json"
	"slices"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
)

func source(id, ns, name, token string) domain.WebhookSource {
	return domain.WebhookSource{
		ID: id, NamespaceID: ns, Name: name, App: appName, Token: token, EventName: "stripe.event", TargetApp: "billing",
		Scheme: domain.SchemeStripe, SecretEnc: []byte("sealed"), Enabled: true, DedupeKey: "event.data.id", DedupePeriod: time.Hour,
		CreatedAt: epoch, UpdatedAt: epoch,
	}
}

func endpoint(id, ns, name, app, url string, kinds ...domain.WebhookEventType) domain.WebhookEndpoint {
	return domain.WebhookEndpoint{
		ID: id, NamespaceID: ns, Name: name, App: app, URL: url, Scheme: domain.SchemeHMACSHA256,
		SecretEnc: []byte("sealed"), EventTypes: kinds, Enabled: true, CreatedAt: epoch, UpdatedAt: epoch,
	}
}

func delivery(id, ns string, status domain.DeliveryStatus, created time.Time) domain.WebhookDelivery {
	return domain.WebhookDelivery{
		ID: id, NamespaceID: ns, App: appName, EndpointID: "ep-1", URL: "https://example.test/hook", EventType: domain.RunSucceededEvent,
		SourceRunID: "run-a", Payload: json.RawMessage(`{"run":"run-a"}`), Status: status, MaxAttempts: 3, CreatedAt: created, UpdatedAt: created,
	}
}

func runWebhookCases(t *testing.T, newStore NewStore) {
	t.Run("sources are unique by token everywhere and by name per namespace", func(t *testing.T) {
		h := open(t, newStore)
		first := source("src-1", nsA, "stripe", "tok-1")
		expectNoErr(t, "create", h.store.CreateWebhookSource(h.ctx, first))
		second := source("src-2", nsA, "", "tok-2")
		second.CreatedAt = epoch.Add(tick)
		expectNoErr(t, "create unnamed", h.store.CreateWebhookSource(h.ctx, second))
		expectNoErr(t, "create another unnamed", h.store.CreateWebhookSource(h.ctx, source("src-3", nsA, "", "tok-3")))
		expectNoErr(t, "same name elsewhere", h.store.CreateWebhookSource(h.ctx, source("src-4", nsB, "stripe", "tok-4")))
		expectErr(t, "token taken", h.store.CreateWebhookSource(h.ctx, source("src-5", nsB, "other", "tok-1")), domain.ErrWebhookTokenTaken)
		expectErr(t, "name taken", h.store.CreateWebhookSource(h.ctx, source("src-6", nsA, "stripe", "tok-6")), domain.ErrWebhookSourceNameTaken)
		expectErr(t, "empty namespace", h.store.CreateWebhookSource(h.ctx, source("src-7", "", "x", "tok-7")), domain.ErrNamespaceRequired)
		unsealed := source("src-9", nsA, "", "tok-9")
		unsealed.SecretEnc = nil
		if err := h.store.CreateWebhookSource(h.ctx, unsealed); err == nil {
			t.Fatal("a source with no secret was stored")
		}

		list, err := h.store.ListWebhookSources(h.ctx, nsA)
		expectNoErr(t, "list", err)
		ids := make([]string, len(list))
		for i, s := range list {
			ids[i] = s.ID
		}
		if !slices.Equal(ids, []string{"src-2", "src-3", "src-1"}) {
			t.Fatalf("sources = %v", ids)
		}
		got, err := h.store.GetWebhookSourceByToken(h.ctx, "tok-1")
		expectNoErr(t, "by token", err)
		fields := got.ID == "src-1" && got.NamespaceID == nsA && got.Name == "stripe" && got.EventName == "stripe.event" && got.TargetApp == "billing"
		if !fields || got.Scheme != domain.SchemeStripe || string(got.SecretEnc) != "sealed" || got.DedupeKey != "event.data.id" || got.DedupePeriod != time.Hour {
			t.Fatalf("source = %+v", got)
		}
		disabled := source("src-8", nsA, "off", "tok-8")
		disabled.Enabled = false
		expectNoErr(t, "create disabled", h.store.CreateWebhookSource(h.ctx, disabled))
		_, err = h.store.GetWebhookSourceByToken(h.ctx, "tok-8")
		expectErr(t, "disabled", err, domain.ErrWebhookSourceNotFound)
		_, err = h.store.GetWebhookSourceByToken(h.ctx, "nope")
		expectErr(t, "unknown", err, domain.ErrWebhookSourceNotFound)
	})

	t.Run("endpoints are unique by url per app and by name per namespace", func(t *testing.T) {
		h := open(t, newStore)
		expectNoErr(t, "create", h.store.CreateWebhookEndpoint(h.ctx, endpoint("ep-1", nsA, "ops", appName, "https://a.test", domain.RunFailedEvent)))
		expectNoErr(t, "same url other app", h.store.CreateWebhookEndpoint(h.ctx, endpoint("ep-2", nsA, "", "other", "https://a.test", domain.RunFailedEvent)))
		expectNoErr(t, "same name elsewhere", h.store.CreateWebhookEndpoint(h.ctx, endpoint("ep-3", nsB, "ops", appName, "https://a.test")))
		expectErr(t, "url taken", h.store.CreateWebhookEndpoint(h.ctx, endpoint("ep-4", nsA, "", appName, "https://a.test")), domain.ErrWebhookEndpointURLTaken)
		expectErr(t, "name taken", h.store.CreateWebhookEndpoint(h.ctx, endpoint("ep-5", nsA, "ops", appName, "https://b.test")), domain.ErrWebhookEndpointNameTaken)
		expectErr(t, "empty namespace", h.store.CreateWebhookEndpoint(h.ctx, endpoint("ep-6", "", "", appName, "https://c.test")), domain.ErrNamespaceRequired)
		unsealed := endpoint("ep-7", nsA, "", appName, "https://d.test")
		unsealed.SecretEnc = nil
		if err := h.store.CreateWebhookEndpoint(h.ctx, unsealed); err == nil {
			t.Fatal("an endpoint with no secret was stored")
		}

		got, err := h.store.GetWebhookEndpoint(h.ctx, "ep-3")
		expectNoErr(t, "get", err)
		if got.NamespaceID != nsB || got.Name != "ops" || got.EventTypes == nil || len(got.EventTypes) != 0 || string(got.SecretEnc) != "sealed" {
			t.Fatalf("endpoint = %+v", got)
		}
		_, err = h.store.GetWebhookEndpoint(h.ctx, "nope")
		expectErr(t, "get missing", err, domain.ErrWebhookEndpointNotFound)
		list, err := h.store.ListWebhookEndpoints(h.ctx, nsA)
		if err != nil || len(list) != 2 || list[0].ID != "ep-2" || list[1].ID != "ep-1" {
			t.Fatalf("endpoints = %+v, %v", list, err)
		}
	})

	t.Run("endpoints for an event follow app, kind and enabled", func(t *testing.T) {
		h := open(t, newStore)
		every := endpoint("every-app", nsA, "", "", "https://every.test", domain.RunFailedEvent)
		every.CreatedAt = epoch.Add(tick)
		for _, e := range []domain.WebhookEndpoint{
			every,
			endpoint("this-app", nsA, "", appName, "https://this.test", domain.RunFailedEvent, domain.RunSucceededEvent),
			endpoint("other-app", nsA, "", "other", "https://other.test", domain.RunFailedEvent),
			endpoint("other-kind", nsA, "", appName, "https://kind.test", domain.WebhookEndpointDisabledEvent),
			endpoint("other-ns", nsB, "", appName, "https://ns.test", domain.RunFailedEvent),
		} {
			expectNoErr(t, "create "+e.ID, h.store.CreateWebhookEndpoint(h.ctx, e))
		}
		off := endpoint("disabled", nsA, "", appName, "https://off.test", domain.RunFailedEvent)
		off.Enabled = false
		expectNoErr(t, "create disabled", h.store.CreateWebhookEndpoint(h.ctx, off))
		list, err := h.store.ListEndpointsForEvent(h.ctx, nsA, appName, domain.RunFailedEvent)
		expectNoErr(t, "for event", err)
		ids := make([]string, len(list))
		for i, e := range list {
			ids[i] = e.ID
		}
		slices.Sort(ids)
		if !slices.Equal(ids, []string{"every-app", "this-app"}) {
			t.Fatalf("endpoints = %v", ids)
		}
	})

	t.Run("a delivery is enqueued once, claimed once and settled", func(t *testing.T) {
		h := open(t, newStore)
		d := delivery("d1", nsA, domain.DeliveryPending, h.now())
		d.EventID = "evt-1"
		created, err := h.store.EnqueueWebhookDelivery(h.ctx, d)
		if err != nil || !created {
			t.Fatalf("enqueue = %v, %v", created, err)
		}
		if created, _ := h.store.EnqueueWebhookDelivery(h.ctx, d); created {
			t.Fatal("a delivery was enqueued twice")
		}
		_, err = h.store.EnqueueWebhookDelivery(h.ctx, delivery("d9", "", domain.DeliveryPending, h.now()))
		expectErr(t, "empty namespace", err, domain.ErrNamespaceRequired)
		retryAt := h.now().Add(10 * time.Second)
		later := delivery("later", nsA, domain.DeliveryFailed, h.now())
		later.EndpointID = "ep-2"
		later.NextAttemptAt = &retryAt
		h.enqueue(later)

		claimed := h.claimDue(engineA, h.now(), 10, 4)
		if ids := deliveryIDs(claimed); !slices.Equal(ids, []string{"d1"}) {
			t.Fatalf("claimed = %v, want d1 (later is not due)", ids)
		}
		got := claimed[0]
		if got.Status != domain.DeliveryDelivering || got.LeaseOwner != engineA || got.EventID != "evt-1" {
			t.Fatalf("claimed = %+v", got)
		}
		expectTime(t, "lease", got.LeaseExpiresAt, h.now().Add(time.Duration(leaseMs)*time.Millisecond))
		if again := h.claimDue(engineB, h.now(), 10, 4); len(again) != 0 {
			t.Fatalf("a delivery under a live lease was claimed again: %v", deliveryIDs(again))
		}
		expired := h.now().Add(time.Duration(leaseMs)*time.Millisecond + tick)
		if ids := deliveryIDs(h.claimDue(engineB, expired, 10, 4)); !slices.Equal(sorted(ids), []string{"d1", "later"}) {
			t.Fatalf("after the lease = %v, want the expired d1 and the due later", ids)
		}
		h.advance(tick)
		expectErr(t, "settle by the lapsed lease", h.store.SettleWebhookDelivery(h.ctx, "d1", engineA, domain.DeliveryFailed, 1, nil), domain.ErrWebhookDeliveryLeaseLost)
		if held, _, _ := h.store.GetWebhookDelivery(h.ctx, "d1"); held.Status != domain.DeliveryDelivering || held.LeaseOwner != engineB {
			t.Fatalf("after a stale settle = %+v, want d1 still delivering under %s", held, engineB)
		}
		expectNoErr(t, "settle", h.store.SettleWebhookDelivery(h.ctx, "d1", engineB, domain.DeliverySucceeded, 1, nil))
		settled, _, _ := h.store.GetWebhookDelivery(h.ctx, "d1")
		if settled.Status != domain.DeliverySucceeded || settled.Attempts != 1 || settled.LeaseOwner != "" || settled.LeaseExpiresAt != nil || !settled.UpdatedAt.Equal(h.now()) {
			t.Fatalf("settled = %+v", settled)
		}
		expectJSON(t, "payload", settled.Payload, `{"run":"run-a"}`)
		if again := h.claimDue(engineA, expired.Add(time.Hour), 10, 4); slices.Contains(deliveryIDs(again), "d1") {
			t.Fatal("a settled delivery was claimed")
		}
		expectErr(t, "settle missing", h.store.SettleWebhookDelivery(h.ctx, "nope", engineA, domain.DeliveryFailed, 1, nil), domain.ErrWebhookDeliveryNotFound)
	})

	t.Run("a claim takes every namespace in turn and caps each endpoint", func(t *testing.T) {
		h := open(t, newStore)
		for i, id := range []string{"a1", "a2", "a3", "a4", "a5"} {
			d := delivery(id, nsA, domain.DeliveryPending, epoch.Add(time.Duration(i)*tick))
			d.EndpointID = "ep-busy"
			h.enqueue(d)
		}
		b := delivery("b1", nsB, domain.DeliveryPending, epoch.Add(9*tick))
		b.EndpointID = "ep-b"
		h.enqueue(b)
		custom := delivery("c1", nsA, domain.DeliveryPending, epoch.Add(10*tick))
		custom.EndpointID = ""
		h.enqueue(custom)

		first := deliveryIDs(h.claimDue(engineA, h.now(), 2, 2))
		if !slices.Equal(sorted(first), []string{"a1", "b1"}) {
			t.Fatalf("first claim = %v, want the oldest of each namespace", first)
		}
		second := deliveryIDs(h.claimDue(engineA, h.now(), 10, 2))
		if !slices.Equal(sorted(second), []string{"a2", "c1"}) {
			t.Fatalf("second claim = %v, want one more for ep-busy (cap 2) and the custom send", second)
		}
		if third := h.claimDue(engineA, h.now(), 10, 2); len(third) != 0 {
			t.Fatalf("third claim = %v, want none while ep-busy holds its cap", deliveryIDs(third))
		}
		expectNoErr(t, "settle a1", h.store.SettleWebhookDelivery(h.ctx, "a1", engineA, domain.DeliverySucceeded, 1, nil))
		if fourth := deliveryIDs(h.claimDue(engineA, h.now(), 10, 2)); !slices.Equal(fourth, []string{"a3"}) {
			t.Fatalf("fourth claim = %v, want a3 once a1 settled", fourth)
		}
		if none := h.claimDue(engineA, h.now(), 0, 2); len(none) != 0 {
			t.Fatalf("a claim of zero took %v", deliveryIDs(none))
		}
	})

	t.Run("a paused endpoint's backlog does not put its namespace behind the others", func(t *testing.T) {
		h := open(t, newStore)
		expectNoErr(t, "create", h.store.CreateWebhookEndpoint(h.ctx, endpoint("ep-p", nsA, "", appName, "https://p.test", domain.RunFailedEvent)))
		for i, id := range []string{"p1", "p2", "p3"} {
			d := delivery(id, nsA, domain.DeliveryPending, epoch.Add(time.Duration(i)*tick))
			d.EndpointID = "ep-p"
			h.enqueue(d)
		}
		a := delivery("a1", nsA, domain.DeliveryPending, epoch.Add(5*tick))
		a.EndpointID = "ep-a"
		h.enqueue(a)
		for i, id := range []string{"b1", "b2"} {
			d := delivery(id, nsB, domain.DeliveryPending, epoch.Add(time.Duration(3+i)*tick))
			d.EndpointID = "ep-b"
			h.enqueue(d)
		}
		policy := domain.WebhookThrottlePolicy{MinDelay: time.Second, MaxDelay: time.Minute, RetryAfterMax: time.Hour}
		_, err := h.store.ThrottleWebhookEndpoint(h.ctx, "ep-p", policy, domain.WebhookThrottleAnswer{
			SentAt: h.now(), At: h.now(), Throttled: true, RetryAfter: time.Minute,
		})
		expectNoErr(t, "pause", err)
		if ids := sorted(deliveryIDs(h.claimDue(engineA, h.now(), 2, 4))); !slices.Equal(ids, []string{"a1", "b1"}) {
			t.Fatalf("claim = %v, want the first claimable of each namespace", ids)
		}
	})

	t.Run("a throttled endpoint is paused, then holds one delivery in flight until it recovers", func(t *testing.T) {
		h := open(t, newStore)
		expectNoErr(t, "create", h.store.CreateWebhookEndpoint(h.ctx, endpoint("ep-t", nsA, "", appName, "https://t.test", domain.RunFailedEvent)))
		for i, id := range []string{"t1", "t2", "t3"} {
			d := delivery(id, nsA, domain.DeliveryPending, epoch.Add(time.Duration(i)*tick))
			d.EndpointID = "ep-t"
			h.enqueue(d)
		}
		other := delivery("o1", nsA, domain.DeliveryPending, epoch.Add(5*tick))
		other.EndpointID = "ep-other"
		h.enqueue(other)

		policy := domain.WebhookThrottlePolicy{MinDelay: time.Second, MaxDelay: time.Minute, RetryAfterMax: time.Hour}
		now := h.now()
		got, err := h.store.ThrottleWebhookEndpoint(h.ctx, "ep-t", policy, domain.WebhookThrottleAnswer{
			SentAt: now, At: now, Throttled: true, RetryAfter: 30 * time.Second,
		})
		expectNoErr(t, "throttle", err)
		expectTime(t, "paused until", got.Until, now.Add(30*time.Second))
		stored, err := h.store.GetWebhookEndpoint(h.ctx, "ep-t")
		expectNoErr(t, "get", err)
		if stored.Throttle.Delay != time.Second {
			t.Fatalf("stored throttle = %+v, want a one second delay", stored.Throttle)
		}
		expectTime(t, "stored pause", stored.Throttle.Until, now.Add(30*time.Second))
		expectTime(t, "stored change", stored.Throttle.ChangedAt, now)

		if ids := deliveryIDs(h.claimDue(engineA, now, 10, 4)); !slices.Equal(ids, []string{"o1"}) {
			t.Fatalf("claim during the pause = %v, want only the other endpoint's", ids)
		}
		expectNoErr(t, "settle o1", h.store.SettleWebhookDelivery(h.ctx, "o1", engineA, domain.DeliverySucceeded, 1, nil))
		later := now.Add(30 * time.Second)
		if ids := deliveryIDs(h.claimDue(engineA, later, 10, 4)); !slices.Equal(ids, []string{"t1"}) {
			t.Fatalf("claim after the pause = %v, want one for the throttled endpoint", ids)
		}
		if ids := h.claimDue(engineA, later, 10, 4); len(ids) != 0 {
			t.Fatalf("second claim = %v, want none while t1 is in flight", deliveryIDs(ids))
		}

		expectNoErr(t, "settle t1", h.store.SettleWebhookDelivery(h.ctx, "t1", engineA, domain.DeliverySucceeded, 1, nil))
		got, err = h.store.ThrottleWebhookEndpoint(h.ctx, "ep-t", policy, domain.WebhookThrottleAnswer{SentAt: later, At: later, Succeeded: true})
		expectNoErr(t, "recover", err)
		if got.Active() || got.Until != nil {
			t.Fatalf("after a success = %+v, want no throttle", got)
		}
		if ids := sorted(deliveryIDs(h.claimDue(engineA, later, 10, 4))); !slices.Equal(ids, []string{"t2", "t3"}) {
			t.Fatalf("claim after recovering = %v, want the endpoint's cap back", ids)
		}

		_, err = h.store.ThrottleWebhookEndpoint(h.ctx, "nope", policy, domain.WebhookThrottleAnswer{At: later, Throttled: true})
		expectErr(t, "throttle missing", err, domain.ErrWebhookEndpointNotFound)
	})

	t.Run("an endpoint keeps its rotation, health and disabled reason", func(t *testing.T) {
		h := open(t, newStore)
		e := endpoint("ep-1", nsA, "", appName, "https://a.test", domain.RunFailedEvent)
		expires := epoch.Add(24 * time.Hour)
		e.PreviousSecretEnc, e.PreviousSecretExpiresAt = []byte("old"), &expires
		expectNoErr(t, "create", h.store.CreateWebhookEndpoint(h.ctx, e))
		got, err := h.store.GetWebhookEndpoint(h.ctx, "ep-1")
		expectNoErr(t, "get", err)
		if string(got.PreviousSecretEnc) != "old" || got.FailingSince != nil || got.DisabledReason != "" {
			t.Fatalf("endpoint = %+v", got)
		}
		expectTime(t, "previous expiry", got.PreviousSecretExpiresAt, expires)

		failedAt := h.now()
		since, err := h.store.RecordWebhookEndpointOutcome(h.ctx, "ep-1", false, failedAt)
		expectNoErr(t, "first failure", err)
		expectTime(t, "failing since", since, failedAt)
		since, err = h.store.RecordWebhookEndpointOutcome(h.ctx, "ep-1", false, failedAt.Add(time.Hour))
		expectNoErr(t, "second failure", err)
		expectTime(t, "failing since kept", since, failedAt)
		since, err = h.store.RecordWebhookEndpointOutcome(h.ctx, "ep-1", true, failedAt.Add(2*time.Hour))
		if err != nil || since != nil {
			t.Fatalf("after a success failing since = %v, %v", since, err)
		}
		_, err = h.store.RecordWebhookEndpointOutcome(h.ctx, "nope", true, failedAt)
		expectErr(t, "outcome missing", err, domain.ErrWebhookEndpointNotFound)

		expectNoErr(t, "disable", h.store.DisableWebhookEndpoint(h.ctx, "ep-1", domain.WebhookDisabledGone, failedAt))
		got, _ = h.store.GetWebhookEndpoint(h.ctx, "ep-1")
		if got.Enabled || got.DisabledReason != domain.WebhookDisabledGone {
			t.Fatalf("disabled endpoint = %+v", got)
		}
		expectErr(t, "disable missing", h.store.DisableWebhookEndpoint(h.ctx, "nope", domain.WebhookDisabledGone, failedAt), domain.ErrWebhookEndpointNotFound)
	})

	t.Run("attempts are logged per delivery", func(t *testing.T) {
		h := open(t, newStore)
		h.enqueue(delivery("d1", nsA, domain.DeliveryPending, h.now()))
		for _, a := range []domain.WebhookDeliveryAttempt{
			{ID: "a2", DeliveryID: "d1", NamespaceID: nsA, Attempt: 2, Outcome: domain.AttemptSucceeded, StatusCode: 200, CreatedAt: h.now().Add(tick)},
			{ID: "a1", DeliveryID: "d1", NamespaceID: nsA, Attempt: 1, Outcome: domain.AttemptHTTPError, StatusCode: 500, ResponseSnippet: "oops", Error: "500", DurationMs: 12,
				RequestHeaders: map[string]string{"X-Sig": "s"}, ResponseHeaders: map[string]string{"Retry-After": "1"}, CreatedAt: h.now()},
		} {
			expectNoErr(t, "record "+a.ID, h.store.RecordWebhookAttempt(h.ctx, a))
		}
		_, attempts, err := h.store.GetWebhookDelivery(h.ctx, "d1")
		expectNoErr(t, "get", err)
		if len(attempts) != 2 || attempts[0].ID != "a1" || attempts[1].ID != "a2" {
			t.Fatalf("attempts = %+v", attempts)
		}
		first := attempts[0]
		fields := first.Outcome == domain.AttemptHTTPError && first.StatusCode == 500 && first.ResponseSnippet == "oops" && first.Error == "500" && first.DurationMs == 12
		if !fields || first.RequestHeaders["X-Sig"] != "s" || first.ResponseHeaders["Retry-After"] != "1" || attempts[1].RequestHeaders != nil {
			t.Fatalf("attempt = %+v / %+v", first, attempts[1])
		}
		if err := h.store.RecordWebhookAttempt(h.ctx, domain.WebhookDeliveryAttempt{ID: "a3", DeliveryID: "nope", NamespaceID: nsA, Attempt: 1, Outcome: domain.AttemptTimeout, CreatedAt: h.now()}); err == nil {
			t.Fatal("an attempt was logged for a delivery that does not exist")
		}
		expectErr(t, "empty namespace", h.store.RecordWebhookAttempt(h.ctx, domain.WebhookDeliveryAttempt{ID: "a4", DeliveryID: "d1", Attempt: 3, CreatedAt: h.now()}), domain.ErrNamespaceRequired)
		_, _, err = h.store.GetWebhookDelivery(h.ctx, "nope")
		expectErr(t, "get missing", err, domain.ErrWebhookDeliveryNotFound)
	})

	t.Run("the delivery log pages newest first with the last response", func(t *testing.T) {
		h := open(t, newStore)
		for i, d := range []domain.WebhookDelivery{
			delivery("d1", nsA, domain.DeliverySucceeded, epoch),
			delivery("d2", nsA, domain.DeliveryFailed, epoch.Add(tick)),
			delivery("d3", nsA, domain.DeliverySucceeded, epoch.Add(2*tick)),
			delivery("d4", nsB, domain.DeliverySucceeded, epoch.Add(3*tick)),
		} {
			if i == 2 {
				d.App = "other"
			}
			h.enqueue(d)
		}
		for _, a := range []domain.WebhookDeliveryAttempt{
			{ID: "a1", DeliveryID: "d2", NamespaceID: nsA, Attempt: 1, Outcome: domain.AttemptHTTPError, StatusCode: 502, CreatedAt: epoch},
			{ID: "a2", DeliveryID: "d2", NamespaceID: nsA, Attempt: 2, Outcome: domain.AttemptHTTPError, StatusCode: 503, CreatedAt: epoch},
		} {
			expectNoErr(t, "record", h.store.RecordWebhookAttempt(h.ctx, a))
		}
		page := h.deliveries(domain.ListWebhookDeliveriesOptions{NamespaceID: nsA, Limit: 2})
		if ids := deliveryIDs(page); !slices.Equal(ids, []string{"d3", "d2"}) || page[1].LastStatusCode != 503 || page[0].LastStatusCode != 0 {
			t.Fatalf("first page = %+v", page)
		}
		next := h.deliveries(domain.ListWebhookDeliveriesOptions{NamespaceID: nsA, CursorCreatedAt: page[1].CreatedAt, CursorID: page[1].ID})
		if ids := deliveryIDs(next); !slices.Equal(ids, []string{"d1"}) {
			t.Fatalf("second page = %v", ids)
		}
		if ids := deliveryIDs(h.deliveries(domain.ListWebhookDeliveriesOptions{NamespaceID: nsA, Status: domain.DeliverySucceeded})); !slices.Equal(ids, []string{"d3", "d1"}) {
			t.Fatalf("succeeded = %v", ids)
		}
		if ids := deliveryIDs(h.deliveries(domain.ListWebhookDeliveriesOptions{NamespaceID: nsA, App: "other"})); !slices.Equal(ids, []string{"d3"}) {
			t.Fatalf("app filter = %v", ids)
		}
		if ids := deliveryIDs(h.deliveries(domain.ListWebhookDeliveriesOptions{NamespaceID: nsB})); !slices.Equal(ids, []string{"d4"}) {
			t.Fatalf("other namespace = %v", ids)
		}
	})

	t.Run("the delivery log filters by endpoint and event type before it pages", func(t *testing.T) {
		h := open(t, newStore)
		for i, d := range []domain.WebhookDelivery{
			delivery("d1", nsA, domain.DeliverySucceeded, epoch),
			delivery("d2", nsA, domain.DeliverySucceeded, epoch.Add(tick)),
			delivery("d3", nsA, domain.DeliverySucceeded, epoch.Add(2*tick)),
			delivery("d4", nsA, domain.DeliverySucceeded, epoch.Add(3*tick)),
			delivery("d5", nsB, domain.DeliverySucceeded, epoch.Add(4*tick)),
		} {
			if i == 1 || i == 3 {
				d.EndpointID = "ep-2"
			}
			if i == 3 {
				d.EventType = domain.RunFailedEvent
			}
			h.enqueue(d)
		}
		page := h.deliveries(domain.ListWebhookDeliveriesOptions{NamespaceID: nsA, EndpointID: "ep-1", Limit: 1})
		if ids := deliveryIDs(page); !slices.Equal(ids, []string{"d3"}) {
			t.Fatalf("endpoint first page = %v", ids)
		}
		next := h.deliveries(domain.ListWebhookDeliveriesOptions{NamespaceID: nsA, EndpointID: "ep-1", CursorCreatedAt: page[0].CreatedAt, CursorID: page[0].ID})
		if ids := deliveryIDs(next); !slices.Equal(ids, []string{"d1"}) {
			t.Fatalf("endpoint second page = %v", ids)
		}
		if ids := deliveryIDs(h.deliveries(domain.ListWebhookDeliveriesOptions{NamespaceID: nsA, EventType: domain.RunFailedEvent})); !slices.Equal(ids, []string{"d4"}) {
			t.Fatalf("event type = %v", ids)
		}
		both := domain.ListWebhookDeliveriesOptions{NamespaceID: nsA, EndpointID: "ep-2", EventType: domain.RunSucceededEvent}
		if ids := deliveryIDs(h.deliveries(both)); !slices.Equal(ids, []string{"d2"}) {
			t.Fatalf("endpoint and event type = %v", ids)
		}
		if ids := deliveryIDs(h.deliveries(domain.ListWebhookDeliveriesOptions{NamespaceID: nsB, EndpointID: "ep-2"})); len(ids) != 0 {
			t.Fatalf("another namespace's endpoint = %v", ids)
		}
	})
}

func (h *harness) enqueue(d domain.WebhookDelivery) {
	h.t.Helper()
	if _, err := h.store.EnqueueWebhookDelivery(h.ctx, d); err != nil {
		h.t.Fatalf("enqueue %q: %v", d.ID, err)
	}
}

func (h *harness) deliveries(opts domain.ListWebhookDeliveriesOptions) []domain.WebhookDelivery {
	h.t.Helper()
	list, err := h.store.ListWebhookDeliveries(h.ctx, opts)
	expectNoErr(h.t, "list deliveries", err)
	return list
}

func deliveryIDs(list []domain.WebhookDelivery) []string {
	ids := make([]string, len(list))
	for i, d := range list {
		ids[i] = d.ID
	}
	return ids
}

func (h *harness) claimDue(owner string, now time.Time, limit, perEndpoint int) []domain.WebhookDelivery {
	h.t.Helper()
	claimed, err := h.store.ClaimDueWebhookDeliveries(h.ctx, domain.ClaimWebhookDeliveriesInput{
		Owner: owner, Lease: time.Duration(leaseMs) * time.Millisecond, Now: now, Limit: limit, EndpointConcurrency: perEndpoint,
	})
	expectNoErr(h.t, "claim due deliveries", err)
	return claimed
}

func sorted(ids []string) []string {
	out := slices.Clone(ids)
	slices.Sort(out)
	return out
}
