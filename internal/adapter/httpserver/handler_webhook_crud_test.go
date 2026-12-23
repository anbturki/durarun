package httpserver

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/app/webhookcfg"
)

type fakeWebhookConfig struct {
	createdSecret string
	lastDeleteID  string
	createErr     error
	updateErr     error
	redeliverErr  error
	testErr       error
	lastInput     webhookcfg.EndpointInput
	lastPatch     webhookcfg.EndpointPatch
	updated       domain.WebhookEndpoint
	lastDedupeID  string
}

func (f *fakeWebhookConfig) CreateEndpoint(_ context.Context, ns string, in webhookcfg.EndpointInput) (domain.WebhookEndpoint, string, error) {
	if f.createErr != nil {
		return domain.WebhookEndpoint{}, "", f.createErr
	}
	f.lastInput = in
	return domain.WebhookEndpoint{ID: "ep_new", NamespaceID: ns, Name: in.Name, URL: in.URL, EventTypes: in.EventTypes, Enabled: true}, f.createdSecret, nil
}
func (f *fakeWebhookConfig) UpdateEndpoint(_ context.Context, ns, id string, p webhookcfg.EndpointPatch) (domain.WebhookEndpoint, string, error) {
	f.lastPatch = p
	if f.updateErr != nil {
		return domain.WebhookEndpoint{}, "", f.updateErr
	}
	if f.updated.ID != "" {
		return f.updated, "", nil
	}
	e := domain.WebhookEndpoint{ID: id, NamespaceID: ns, URL: "https://hooks/x", Enabled: true}
	if p.Enabled != nil {
		e.Enabled = *p.Enabled
	}
	return e, "", nil
}
func (f *fakeWebhookConfig) SendTest(_ context.Context, ns, id, dedupeID string) (domain.WebhookDelivery, error) {
	f.lastDedupeID = dedupeID
	if f.testErr != nil {
		return domain.WebhookDelivery{}, f.testErr
	}
	return domain.WebhookDelivery{ID: "whd_test", NamespaceID: ns, EndpointID: id, EventType: domain.WebhookEndpointTestEvent}, nil
}
func (f *fakeWebhookConfig) DeleteEndpoint(_ context.Context, _, id string) error {
	f.lastDeleteID = id
	return nil
}
func (f *fakeWebhookConfig) CreateSource(_ context.Context, ns string, in webhookcfg.SourceInput) (domain.WebhookSource, string, error) {
	if f.createErr != nil {
		return domain.WebhookSource{}, "", f.createErr
	}
	return domain.WebhookSource{ID: "rcv_new", NamespaceID: ns, Token: "token", EventName: in.EventName}, f.createdSecret, nil
}
func (f *fakeWebhookConfig) UpdateSource(_ context.Context, ns, id string, _ webhookcfg.SourcePatch) (domain.WebhookSource, string, error) {
	return domain.WebhookSource{ID: id, NamespaceID: ns}, "", nil
}
func (f *fakeWebhookConfig) DeleteSource(_ context.Context, _, id string) error { return nil }
func (f *fakeWebhookConfig) RedeliverDelivery(_ context.Context, _, _, dedupeID string) error {
	f.lastDedupeID = dedupeID
	return f.redeliverErr
}

func crudDeps(cfg WebhookConfigurer) Deps {
	return Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{},
		WebhookConfig: cfg,
		Log:           slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
}

func TestCreateEndpointReturnsShowOnceSecret(t *testing.T) {
	cfg := &fakeWebhookConfig{createdSecret: "whsec_shown_once"}
	req := httptest.NewRequest(http.MethodPost, "/webhook_endpoints",
		strings.NewReader(`{"url":"https://hooks/x","eventTypes":["workflows/run.failed"]}`))
	rec := httptest.NewRecorder()
	testRoutes(crudDeps(cfg)).ServeHTTP(rec, req)

	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201 (body %s)", rec.Code, rec.Body.String())
	}
	var body map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if body["secret"] != "whsec_shown_once" || body["id"] != "ep_new" {
		t.Fatalf("body = %v, want the new id and show-once secret", body)
	}
}

func TestConfigRoutesUnregisteredWhenWebhookConfigNil(t *testing.T) {
	req := httptest.NewRequest(http.MethodPost, "/webhook_endpoints", strings.NewReader(`{}`))
	rec := httptest.NewRecorder()
	testRoutes(crudDeps(nil)).ServeHTTP(rec, req)

	// With webhooks not configured the POST route is never registered, so the mux
	// rejects the method (the path still serves GET) rather than 500-ing on a nil config.
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("status = %d, want 405 (config write route off)", rec.Code)
	}
}

func TestCreateEndpointTakesCatalogueEventTypes(t *testing.T) {
	cfg := &fakeWebhookConfig{createdSecret: "whsec_x"}
	req := httptest.NewRequest(http.MethodPost, "/webhook_endpoints",
		strings.NewReader(`{"url":"https://hooks/x","eventTypes":["workflows/run.failed","workflows/token.completed"]}`))
	rec := httptest.NewRecorder()
	testRoutes(crudDeps(cfg)).ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d (body %s)", rec.Code, rec.Body.String())
	}
	want := []domain.WebhookEventType{domain.RunFailedEvent, domain.TokenCompletedEvent}
	if !slices.Equal(cfg.lastInput.EventTypes, want) {
		t.Fatalf("event types = %v, want %v", cfg.lastInput.EventTypes, want)
	}
	var body struct {
		EventTypes []string `json:"eventTypes"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil || len(body.EventTypes) != 2 {
		t.Fatalf("body %s: %v", rec.Body.String(), err)
	}
}

func TestARefusedURLOrSecretIs422(t *testing.T) {
	for name, c := range map[string]struct {
		err    error
		detail string
	}{
		"url":    {webhookcfg.URLRefusedError{Refusal: webhookcfg.URLHostDenied}, "host_denied"},
		"secret": {webhookcfg.ErrSecretInvalid, "whsec_"},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := &fakeWebhookConfig{createErr: c.err}
			req := httptest.NewRequest(http.MethodPost, "/webhook_endpoints", strings.NewReader(`{"url":"https://127.0.0.1/"}`))
			rec := httptest.NewRecorder()
			testRoutes(crudDeps(cfg)).ServeHTTP(rec, req)
			var problem problemBody
			if err := json.Unmarshal(rec.Body.Bytes(), &problem); err != nil {
				t.Fatalf("decode: %v", err)
			}
			if rec.Code != http.StatusUnprocessableEntity || problem.Code != codeUnprocessable || !strings.Contains(problem.Detail, c.detail) {
				t.Fatalf("status %d, problem %+v; want 422 unprocessable naming %q", rec.Code, problem, c.detail)
			}
		})
	}
}

func TestARotationTakesItsOverlapInHours(t *testing.T) {
	cfg := &fakeWebhookConfig{}
	req := httptest.NewRequest(http.MethodPatch, "/webhook_endpoints/ep_1", strings.NewReader(`{"rotateSecret":true,"rotateOverlapHours":12}`))
	rec := httptest.NewRecorder()
	testRoutes(crudDeps(cfg)).ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !cfg.lastPatch.RotateSecret || cfg.lastPatch.RotateOverlap == nil || *cfg.lastPatch.RotateOverlap != 12*time.Hour {
		t.Fatalf("status %d, patch %+v; want a 12 h overlap", rec.Code, cfg.lastPatch)
	}
	cfg = &fakeWebhookConfig{}
	req = httptest.NewRequest(http.MethodPatch, "/webhook_endpoints/ep_1", strings.NewReader(`{"rotateSecret":true,"rotateOverlapHours":0}`))
	rec = httptest.NewRecorder()
	testRoutes(crudDeps(cfg)).ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || cfg.lastPatch.RotateOverlap == nil || *cfg.lastPatch.RotateOverlap != 0 {
		t.Fatalf("status %d, patch %+v; want 0 (revoke at once), not the default", rec.Code, cfg.lastPatch)
	}
	cfg = &fakeWebhookConfig{}
	req = httptest.NewRequest(http.MethodPatch, "/webhook_endpoints/ep_1", strings.NewReader(`{"rotateSecret":true}`))
	rec = httptest.NewRecorder()
	testRoutes(crudDeps(cfg)).ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || cfg.lastPatch.RotateOverlap != nil {
		t.Fatalf("status %d, patch %+v; want the default overlap", rec.Code, cfg.lastPatch)
	}
}

func TestARotationOverlapOutOfBoundsOrAloneIs422(t *testing.T) {
	for _, body := range []string{
		`{"rotateSecret":true,"rotateOverlapHours":169}`,
		`{"rotateSecret":true,"rotateOverlapHours":-1}`,
		`{"rotateOverlapHours":12}`,
	} {
		cfg := &fakeWebhookConfig{}
		req := httptest.NewRequest(http.MethodPatch, "/webhook_endpoints/ep_1", strings.NewReader(body))
		rec := httptest.NewRecorder()
		testRoutes(crudDeps(cfg)).ServeHTTP(rec, req)
		if rec.Code != http.StatusUnprocessableEntity {
			t.Errorf("%s: status %d (body %s), want 422", body, rec.Code, rec.Body.String())
		}
	}
}

func TestAnEndpointAnswersWhyAndSinceWhenItStopped(t *testing.T) {
	failing := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	expires := failing.Add(24 * time.Hour)
	cfg := &fakeWebhookConfig{updated: domain.WebhookEndpoint{
		ID: "ep_1", URL: "https://hooks/x", DisabledReason: domain.WebhookDisabledFailing, FailingSince: &failing,
		PreviousSecretEnc: []byte("old"), PreviousSecretExpiresAt: &expires,
	}}
	req := httptest.NewRequest(http.MethodPatch, "/webhook_endpoints/ep_1", strings.NewReader(`{}`))
	rec := httptest.NewRecorder()
	testRoutes(crudDeps(cfg)).ServeHTTP(rec, req)
	var body map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if body["disabledReason"] != "failing" || body["failingSince"] != "2030-01-01T00:00:00Z" || body["previousSecretExpiresAt"] != "2030-01-02T00:00:00Z" {
		t.Fatalf("body = %v", body)
	}
	cfg = &fakeWebhookConfig{}
	req = httptest.NewRequest(http.MethodPatch, "/webhook_endpoints/ep_1", strings.NewReader(`{}`))
	rec = httptest.NewRecorder()
	testRoutes(crudDeps(cfg)).ServeHTTP(rec, req)
	body = map[string]any{}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if body["disabledReason"] != nil || body["failingSince"] != nil || body["previousSecretExpiresAt"] != nil {
		t.Fatalf("a healthy endpoint body = %v, want no reason or times", body)
	}
}

func TestATestSendIsAcceptedOrRefused(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want int
	}{
		{"ok", nil, http.StatusAccepted},
		{"missing", domain.ErrWebhookEndpointNotFound, http.StatusNotFound},
		{"disabled", webhookcfg.ErrEndpointDisabled, http.StatusConflict},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			cfg := &fakeWebhookConfig{testErr: c.err}
			req := httptest.NewRequest(http.MethodPost, "/webhook_endpoints/ep_1/test", nil)
			rec := httptest.NewRecorder()
			testRoutes(crudDeps(cfg)).ServeHTTP(rec, req)
			if rec.Code != c.want {
				t.Fatalf("status = %d, want %d (body %s)", rec.Code, c.want, rec.Body.String())
			}
			if c.err == nil && !strings.Contains(rec.Body.String(), `"deliveryId":"whd_test"`) {
				t.Fatalf("body = %s, want the delivery id", rec.Body.String())
			}
		})
	}
}

func TestCreateEndpointValidationMapsTo400(t *testing.T) {
	cfg := &fakeWebhookConfig{createErr: webhookcfg.ErrInvalid}
	req := httptest.NewRequest(http.MethodPost, "/webhook_endpoints", strings.NewReader(`{"url":""}`))
	rec := httptest.NewRecorder()
	testRoutes(crudDeps(cfg)).ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400 on invalid config", rec.Code)
	}
}

func TestWebhookConfigConflictsMapTo409(t *testing.T) {
	cases := []struct {
		name string
		path string
		body string
		err  error
	}{
		{"endpoint name", "/webhook_endpoints", `{"url":"https://hooks/x","eventTypes":["workflows/run.failed"],"name":"Alerts"}`, domain.ErrWebhookEndpointNameTaken},
		{"endpoint url", "/webhook_endpoints", `{"url":"https://hooks/x","eventTypes":["workflows/run.failed"]}`, domain.ErrWebhookEndpointURLTaken},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			cfg := &fakeWebhookConfig{createErr: c.err}
			req := httptest.NewRequest(http.MethodPost, c.path, strings.NewReader(c.body))
			rec := httptest.NewRecorder()
			testRoutes(crudDeps(cfg)).ServeHTTP(rec, req)
			if rec.Code != http.StatusConflict {
				t.Fatalf("status = %d, want 409 (body %s)", rec.Code, rec.Body.String())
			}
		})
	}
}

func TestRedeliverDeliveryStatusMapping(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want int
	}{
		{"ok", nil, http.StatusNoContent},
		{"missing", domain.ErrWebhookDeliveryNotFound, http.StatusNotFound},
		{"in flight", domain.ErrWebhookDeliveryActive, http.StatusConflict},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			cfg := &fakeWebhookConfig{redeliverErr: c.err}
			req := httptest.NewRequest(http.MethodPost, "/webhook_deliveries/d1/redeliver", nil)
			rec := httptest.NewRecorder()
			testRoutes(crudDeps(cfg)).ServeHTTP(rec, req)
			if rec.Code != c.want {
				t.Fatalf("status = %d, want %d (body %s)", rec.Code, c.want, rec.Body.String())
			}
		})
	}
}

func TestUnmappedErrorReturnsGeneric500Body(t *testing.T) {
	cfg := &fakeWebhookConfig{createErr: errors.New("pq: connection refused at 10.0.0.5:5432")}
	req := httptest.NewRequest(http.MethodPost, "/webhook_endpoints",
		strings.NewReader(`{"url":"https://x","eventTypes":["workflows/run.failed"]}`))
	rec := httptest.NewRecorder()
	testRoutes(crudDeps(cfg)).ServeHTTP(rec, req)

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", rec.Code)
	}
	if body := rec.Body.String(); strings.Contains(body, "10.0.0.5") || strings.Contains(body, "connection refused") {
		t.Fatalf("500 body leaked internal detail: %s", body)
	}
}

func TestDeleteEndpointReturns204(t *testing.T) {
	cfg := &fakeWebhookConfig{}
	req := httptest.NewRequest(http.MethodDelete, "/webhook_endpoints/ep_42", nil)
	rec := httptest.NewRecorder()
	testRoutes(crudDeps(cfg)).ServeHTTP(rec, req)

	if rec.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want 204", rec.Code)
	}
	if cfg.lastDeleteID != "ep_42" {
		t.Fatalf("deleted id = %q, want ep_42 (path value threaded)", cfg.lastDeleteID)
	}
}

func TestAnEndpointAnswersItsThrottleOnlyWhileItHasOne(t *testing.T) {
	policy := domain.WebhookThrottlePolicy{MinDelay: time.Second, MaxDelay: 8 * time.Second, RetryAfterMax: time.Minute}
	at := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	throttle := policy.Next(domain.WebhookThrottle{}, domain.WebhookThrottleAnswer{SentAt: at, At: at, Throttled: true})
	get := func(e domain.WebhookEndpoint) map[string]any {
		f := &fakeControl{endpoints: []domain.WebhookEndpoint{e}}
		rec := httptest.NewRecorder()
		testRoutes(quietDeps(f)).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/webhook_endpoints/"+e.ID, nil))
		var body map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatalf("decode: %v", err)
		}
		return body
	}
	body := get(domain.WebhookEndpoint{ID: "ep_1", NamespaceID: domain.DefaultNamespaceID, Throttle: throttle})
	if body["throttleDelayMs"] != float64(1000) || body["throttledUntil"] != "2030-01-01T00:00:01Z" {
		t.Fatalf("throttled endpoint body = %v, want 1000 ms until 00:00:01Z", body)
	}
	body = get(domain.WebhookEndpoint{ID: "ep_2", NamespaceID: domain.DefaultNamespaceID})
	if _, ok := body["throttleDelayMs"]; ok {
		t.Fatalf("plain endpoint body = %v, want no throttle fields", body)
	}
	if _, ok := body["throttledUntil"]; ok {
		t.Fatalf("plain endpoint body = %v, want no throttle fields", body)
	}
}
