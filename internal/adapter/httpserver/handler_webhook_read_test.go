package httpserver

import (
	"encoding/base64"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
)

func quietDeps(f *fakeControl) Deps {
	return Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{}, Reader: f, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
}

func TestListWebhookDeliveriesFiltersAndPaginates(t *testing.T) {
	now := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	f := &fakeControl{deliveries: []domain.WebhookDelivery{
		{ID: "d3", NamespaceID: domain.DefaultNamespaceID, App: "shop", Status: domain.DeliverySucceeded, CreatedAt: now.Add(2 * time.Minute)},
		{ID: "d2", NamespaceID: domain.DefaultNamespaceID, App: "shop", Status: domain.DeliverySucceeded, CreatedAt: now.Add(time.Minute)},
		{ID: "d1", NamespaceID: domain.DefaultNamespaceID, App: "shop", Status: domain.DeliverySucceeded, CreatedAt: now},
	}}
	req := httptest.NewRequest(http.MethodGet, "/webhook_deliveries?status=succeeded&app=shop&limit=2", nil)
	rec := httptest.NewRecorder()
	testRoutes(quietDeps(f)).ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if f.deliveryOptsIn.Status != domain.DeliverySucceeded || f.deliveryOptsIn.App != "shop" {
		t.Fatalf("filters not threaded: %+v", f.deliveryOptsIn)
	}
	if f.deliveryOptsIn.Limit != 3 { // limit(2) + 1 over-fetch
		t.Fatalf("Limit = %d, want 3 (over-fetch by one)", f.deliveryOptsIn.Limit)
	}
	var out struct {
		Data       []map[string]any `json:"data"`
		NextCursor *string          `json:"nextCursor"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(out.Data) != 2 {
		t.Fatalf("returned %d deliveries, want 2 (page truncated)", len(out.Data))
	}
	if out.NextCursor == nil || *out.NextCursor == "" {
		t.Fatal("nextCursor empty; a following page exists")
	}

	// The cursor round-trips back into a keyset seek position on the next request.
	cursor := *out.NextCursor
	req2 := httptest.NewRequest(http.MethodGet, "/webhook_deliveries?cursor="+cursor, nil)
	testRoutes(quietDeps(f)).ServeHTTP(httptest.NewRecorder(), req2)
	if f.deliveryOptsIn.CursorID != "d2" || f.deliveryOptsIn.CursorCreatedAt.IsZero() {
		t.Fatalf("cursor decode = (%q, %v), want d2 + non-zero time", f.deliveryOptsIn.CursorID, f.deliveryOptsIn.CursorCreatedAt)
	}
}

func TestListWebhookDeliveriesThreadsEndpointAndEventType(t *testing.T) {
	f := &fakeControl{}
	req := httptest.NewRequest(http.MethodGet, "/webhook_deliveries?endpointId=ep_1&eventType=workflows/run.failed", nil)
	rec := httptest.NewRecorder()
	testRoutes(quietDeps(f)).ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if f.deliveryOptsIn.EndpointID != "ep_1" || f.deliveryOptsIn.EventType != domain.RunFailedEvent {
		t.Fatalf("filters not threaded: %+v", f.deliveryOptsIn)
	}
}

func TestListWebhookDeliveriesTakesTheTestSendEventType(t *testing.T) {
	f := &fakeControl{}
	req := httptest.NewRequest(http.MethodGet, "/webhook_deliveries?eventType="+string(domain.WebhookEndpointTestEvent), nil)
	rec := httptest.NewRecorder()
	testRoutes(quietDeps(f)).ServeHTTP(rec, req)

	if rec.Code != http.StatusOK || f.deliveryOptsIn.EventType != domain.WebhookEndpointTestEvent {
		t.Fatalf("status = %d, opts = %+v", rec.Code, f.deliveryOptsIn)
	}
}

func TestListWebhookDeliveriesRefusesAnUnknownEventType(t *testing.T) {
	f := &fakeControl{}
	req := httptest.NewRequest(http.MethodGet, "/webhook_deliveries?eventType=run.failed", nil)
	rec := httptest.NewRecorder()
	testRoutes(quietDeps(f)).ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", rec.Code)
	}
	if f.deliveryOptsIn.NamespaceID != "" {
		t.Fatalf("the store was asked: %+v", f.deliveryOptsIn)
	}
}

// A cursor this listener did not issue is refused, as on every other list, never read as
// the first page.
func TestListWebhookDeliveriesRefusesACursorItDidNotIssue(t *testing.T) {
	noID := base64.RawURLEncoding.EncodeToString([]byte(`{"v":"2030-01-01T00:00:00Z","id":""}`))
	badTime := base64.RawURLEncoding.EncodeToString([]byte(`{"v":"yesterday","id":"d1"}`))
	for _, cursor := range []string{"not-ours", "e30", noID, badTime} {
		f := &fakeControl{}
		rec := httptest.NewRecorder()
		testRoutes(quietDeps(f)).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/webhook_deliveries?cursor="+cursor, nil))
		var problem struct {
			Code string `json:"code"`
		}
		_ = json.Unmarshal(rec.Body.Bytes(), &problem)
		if rec.Code != http.StatusBadRequest || problem.Code != codeCursorInvalid {
			t.Errorf("cursor %q = %d %q, want 400 %s", cursor, rec.Code, problem.Code, codeCursorInvalid)
		}
		if f.deliveryOptsIn.NamespaceID != "" {
			t.Errorf("cursor %q: the store was asked for a page", cursor)
		}
	}
}

func TestListWebhookDeliveriesScopesToNamespace(t *testing.T) {
	f := &fakeControl{}
	req := httptest.NewRequest(http.MethodGet, "/webhook_deliveries", nil)
	testRoutes(quietDeps(f)).ServeHTTP(httptest.NewRecorder(), req)
	if f.deliveryOptsIn.NamespaceID != domain.DefaultNamespaceID {
		t.Fatalf("NamespaceID = %q, want the request's namespace", f.deliveryOptsIn.NamespaceID)
	}
}

func TestGetWebhookDeliveryReturnsAttempts(t *testing.T) {
	f := &fakeControl{
		delivery: domain.WebhookDelivery{ID: "d1", NamespaceID: domain.DefaultNamespaceID, URL: "https://x/h", Status: domain.DeliveryExhausted},
		attempts: []domain.WebhookDeliveryAttempt{
			{ID: "a1", Attempt: 1, Outcome: domain.AttemptHTTPError, StatusCode: 500, ResponseSnippet: "boom"},
			{ID: "a2", Attempt: 2, Outcome: domain.AttemptHTTPError, StatusCode: 500},
		},
	}
	req := httptest.NewRequest(http.MethodGet, "/webhook_deliveries/d1", nil)
	rec := httptest.NewRecorder()
	testRoutes(quietDeps(f)).ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	var detail struct {
		ID       string `json:"id"`
		Status   string `json:"status"`
		Attempts []struct {
			Attempt    int    `json:"attempt"`
			StatusCode int    `json:"statusCode"`
			Snippet    string `json:"responseSnippet"`
		} `json:"attempts"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &detail); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if detail.ID != "d1" || detail.Status != "exhausted" || len(detail.Attempts) != 2 {
		t.Fatalf("detail = %+v, want d1/exhausted with 2 attempts", detail)
	}
	if detail.Attempts[0].StatusCode != 500 || detail.Attempts[0].Snippet != "boom" {
		t.Fatalf("first attempt = %+v, want the recorded http_error", detail.Attempts[0])
	}
}

func TestGetWebhookDeliveryWrongNamespaceIs404(t *testing.T) {
	f := &fakeControl{delivery: domain.WebhookDelivery{ID: "d1", NamespaceID: "other-namespace"}}
	req := httptest.NewRequest(http.MethodGet, "/webhook_deliveries/d1", nil)
	rec := httptest.NewRecorder()
	testRoutes(quietDeps(f)).ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404 (wrong-namespace id must read as not-found)", rec.Code)
	}
}

func TestGetWebhookEndpointByID(t *testing.T) {
	f := &fakeControl{endpoints: []domain.WebhookEndpoint{{
		ID: "ep_1", NamespaceID: domain.DefaultNamespaceID, URL: "https://hooks/x",
		Scheme: domain.SchemeHMACSHA256, SecretEnc: []byte("SEALED"),
		EventTypes: []domain.WebhookEventType{domain.RunFailedEvent}, Enabled: true,
	}}}
	rec := httptest.NewRecorder()
	testRoutes(quietDeps(f)).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/webhook_endpoints/ep_1", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if body := rec.Body.String(); !strings.Contains(body, "ep_1") || strings.Contains(strings.ToLower(body), "secret") {
		t.Fatalf("body = %s, want the endpoint with no secret", body)
	}
}

func TestGetWebhookEndpointWrongNamespaceIs404(t *testing.T) {
	f := &fakeControl{endpoints: []domain.WebhookEndpoint{{ID: "ep_1", NamespaceID: "other-namespace"}}}
	rec := httptest.NewRecorder()
	testRoutes(quietDeps(f)).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/webhook_endpoints/ep_1", nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", rec.Code)
	}
}

func TestWebhookConfigListsNeverLeakSecrets(t *testing.T) {
	secret := []byte("TOP-SECRET-SEALED-BYTES")
	f := &fakeControl{
		endpoints: []domain.WebhookEndpoint{{
			ID: "e1", NamespaceID: domain.DefaultNamespaceID, App: "shop", URL: "https://x/h",
			Scheme: domain.SchemeHMACSHA256, SecretEnc: secret,
			EventTypes: []domain.WebhookEventType{domain.RunFailedEvent}, Enabled: true,
		}},
		sources: []domain.WebhookSource{{
			ID: "r1", NamespaceID: domain.DefaultNamespaceID, App: "shop", Token: "stripe-xyz",
			EventName: "payment.received", Scheme: domain.SchemeHMACSHA256, SecretEnc: secret, Enabled: true,
		}},
	}
	for _, path := range []string{"/webhook_endpoints"} {
		rec := httptest.NewRecorder()
		testRoutes(quietDeps(f)).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("%s status = %d, want 200", path, rec.Code)
		}
		body := rec.Body.String()
		if strings.Contains(body, "TOP-SECRET") || strings.Contains(strings.ToLower(body), "secret") {
			t.Fatalf("%s leaked a secret: %s", path, body)
		}
	}
}

func TestTheEndpointStatsWindowEndsAtTheInjectedClock(t *testing.T) {
	now := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	f := &fakeControl{}
	d := quietDeps(f)
	d.Now = func() time.Time { return now }
	rec := httptest.NewRecorder()
	testRoutes(d).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/webhook_endpoints/stats", nil))
	if rec.Code != http.StatusOK || !f.statsSince.Equal(now.Add(-defaultStatsWindow)) {
		t.Fatalf("status %d, since %v: want 200 and %v", rec.Code, f.statsSince, now.Add(-defaultStatsWindow))
	}
}
