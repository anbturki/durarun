package httpserver

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/enginetest/testpg"
	"github.com/anbturki/durarun/internal/adapter/celfilter"
	"github.com/anbturki/durarun/internal/adapter/eventbus"
	"github.com/anbturki/durarun/internal/adapter/idgen"
	"github.com/anbturki/durarun/internal/adapter/inproclimiter"
	"github.com/anbturki/durarun/internal/app/ingest"
	"github.com/anbturki/durarun/protocol"
)

type fakeIngestor struct{ called bool }

func (f *fakeIngestor) Ingest(context.Context, string, protocol.EventRequest) (ingest.Result, error) {
	f.called = true
	return ingest.Result{RunID: "run_1"}, nil
}

// oneEvent is the send body holding the single event body.
func oneEvent(body string) string { return `{"events":[` + body + `]}` }

func eventStatus(t *testing.T, body string) (int, bool) {
	t.Helper()
	ing := &fakeIngestor{}
	req := httptest.NewRequest(http.MethodPost, "/events", strings.NewReader(oneEvent(body)))
	rec := httptest.NewRecorder()
	testRoutes(Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{}, Ingestor: ing}).ServeHTTP(rec, req)
	return rec.Code, ing.called
}

func TestEventValidation(t *testing.T) {
	long := strings.Repeat("a", maxNameLen+1)
	cases := []struct {
		name       string
		body       string
		wantStatus int
		wantCalled bool
	}{
		{"object data", `{"name":"order.created","data":{"id":1}}`, http.StatusAccepted, true},
		{"array data", `{"name":"order.created","data":[1,2]}`, http.StatusAccepted, true},
		{"scalar data", `{"name":"order.created","data":42}`, http.StatusAccepted, true},
		{"absent data", `{"name":"order.created"}`, http.StatusAccepted, true},
		{"null data", `{"name":"order.created","data":null}`, http.StatusAccepted, true},
		{"empty name", `{"name":"","data":{}}`, http.StatusBadRequest, false},
		{"whitespace name", `{"name":"   ","data":{}}`, http.StatusBadRequest, false},
		{"oversized name", `{"name":"` + long + `","data":{}}`, http.StatusBadRequest, false},
		{"oversized app", `{"name":"x","app":"` + long + `","data":{}}`, http.StatusBadRequest, false},
		{"oversized runner", `{"name":"x","runner":"` + long + `","data":{}}`, http.StatusBadRequest, false},
		{"oversized targetApp", `{"name":"x","targetApp":"` + long + `","data":{}}`, http.StatusBadRequest, false},
		{"oversized session", `{"name":"x","session":"` + long + `","data":{}}`, http.StatusBadRequest, false},
		{"sized session", `{"name":"x","session":"conv-1","data":{}}`, http.StatusAccepted, true},
		{"reserved workflows name", `{"name":"workflows/token.completed","data":{}}`, http.StatusUnprocessableEntity, false},
		{"reserved engine name", `{"name":"workflows/run.paused","data":{}}`, http.StatusUnprocessableEntity, false},
		{"unreserved slash name", `{"name":"orders/created","data":{}}`, http.StatusAccepted, true},
		// Malformed data fails the decoder, so readJSON rejects the whole body.
		{"malformed data", `{"name":"x","data":{`, http.StatusBadRequest, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			status, called := eventStatus(t, tc.body)
			if status != tc.wantStatus {
				t.Fatalf("status = %d, want %d", status, tc.wantStatus)
			}
			if called != tc.wantCalled {
				t.Fatalf("ingestor called = %v, want %v", called, tc.wantCalled)
			}
		})
	}
}

type suspendedIngestor struct{}

func (suspendedIngestor) Ingest(context.Context, string, protocol.EventRequest) (ingest.Result, error) {
	return ingest.Result{Woke: 1, Suspended: true}, nil
}

func TestEventSuspendedNamespaceReturns202WithFlag(t *testing.T) {
	req := httptest.NewRequest(http.MethodPost, "/events", strings.NewReader(oneEvent(`{"name":"order.created"}`)))
	rec := httptest.NewRecorder()
	testRoutes(Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{}, Ingestor: suspendedIngestor{}}).ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202 (event received, fan-out suppressed)", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), `"suspended":true`) {
		t.Fatalf("body = %s, want suspended:true", rec.Body.String())
	}
}

// invalidDataIngestor stands in for the real Ingestor rejecting event data it cannot
// persist (internal/app/ingest validates this before any store write); this test
// asserts only the httpserver-side mapping of that error to a status code.
type invalidDataIngestor struct{}

func (invalidDataIngestor) Ingest(context.Context, string, protocol.EventRequest) (ingest.Result, error) {
	return ingest.Result{}, domain.ErrInvalidEventData
}

// TestEventInvalidDataMapsTo400: an Ingestor rejection for unstorable event data must
// reach the caller as a clean 4xx, not the unmapped-error 500 default - the regression
// this guards is a NUL-escape event 500ing instead of 400ing.
func TestEventInvalidDataMapsTo400(t *testing.T) {
	req := httptest.NewRequest(http.MethodPost, "/events", strings.NewReader(oneEvent(`{"name":"order.created","data":{"note":"bad"}}`)))
	rec := httptest.NewRecorder()
	testRoutes(Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{}, Ingestor: invalidDataIngestor{}}).ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400 (invalid event data must not 500)", rec.Code)
	}
}

func TestInvalidEventDataMapsTo400(t *testing.T) {
	if got := statusForError(domain.ErrInvalidEventData); got != http.StatusBadRequest {
		t.Fatalf("statusForError(ErrInvalidEventData) = %d, want 400", got)
	}
}

// realIngestor wires the actual Ingestor over a real store, so the NUL cases below
// exercise the guard itself rather than a stub standing in for it.
func realIngestor(t *testing.T) Ingestor {
	t.Helper()
	clk := fake.NewClock(time.Now())
	store := testpg.Open(t, clk)
	filter, err := celfilter.New()
	if err != nil {
		t.Fatalf("cel filter: %v", err)
	}
	return ingest.New(ingest.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Queue: noopQueue{}, Limiter: inproclimiter.New(clk), Filter: filter,
		Publisher: eventbus.New(), IDGen: idgen.New(), Clock: clk,
		Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
}

type noopQueue struct{}

func (noopQueue) Enqueue(string, string, time.Time) {}
func (noopQueue) Ready() <-chan domain.ReadyRun     { return nil }
func (noopQueue) Stop()                             {}

// TestEventNULEscapeInAnyFieldReturns400: a NUL escape in any text field the ingest
// path binds must surface as a 400 from the real Ingestor, never a 500 from Postgres
// refusing the bound parameter, and the body must name the field that carried it -
// reporting "data" for a bad name is what sent callers hunting the wrong field.
func TestEventNULEscapeInAnyFieldReturns400(t *testing.T) {
	cases := []struct {
		field string
		body  string
	}{
		{"name", `{"name":"order.\u0000created"}`},
		{"app", `{"name":"order.created","app":"a\u0000b"}`},
		{"runner", `{"name":"order.created","runner":"r\u00001"}`},
		{"dedupeId", `{"name":"order.created","dedupeId":"d\u00001"}`},
		{"targetApp", `{"name":"order.created","targetApp":"t\u0000a"}`},
		{"session", `{"name":"order.created","session":"s\u00001"}`},
		{"data", `{"name":"order.created","data":{"note":"bad\u0000byte"}}`},
	}
	for _, tc := range cases {
		t.Run(tc.field, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/events", strings.NewReader(oneEvent(tc.body)))
			rec := httptest.NewRecorder()
			testRoutes(Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{}, Ingestor: realIngestor(t)}).ServeHTTP(rec, req)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400 (NUL in %s must not 500)", rec.Code, tc.field)
			}
			want := (domain.InvalidEventFieldError{Field: tc.field}).Error()
			if !strings.Contains(rec.Body.String(), want) {
				t.Fatalf("body = %s, want it to name the field: %q", rec.Body.String(), want)
			}
		})
	}
}

// IngestFrom exists so the fake satisfies the interface. Provenance is what the inbound
// webhook path carries; this one is only ever reached through Ingest.
func (f *fakeIngestor) IngestFrom(ctx context.Context, namespaceID string, req protocol.EventRequest, _ domain.EventSource) (ingest.Result, error) {
	return f.Ingest(ctx, namespaceID, req)
}

// IngestFrom exists so the fake satisfies the interface. Provenance is what the inbound
// webhook path carries; this one is only ever reached through Ingest.
func (s suspendedIngestor) IngestFrom(ctx context.Context, namespaceID string, req protocol.EventRequest, _ domain.EventSource) (ingest.Result, error) {
	return s.Ingest(ctx, namespaceID, req)
}

// IngestFrom exists so the fake satisfies the interface. Provenance is what the inbound
// webhook path carries; this one is only ever reached through Ingest.
func (i invalidDataIngestor) IngestFrom(ctx context.Context, namespaceID string, req protocol.EventRequest, _ domain.EventSource) (ingest.Result, error) {
	return i.Ingest(ctx, namespaceID, req)
}

// countingNamespaces answers one namespace with a payload limit and counts its reads.
type countingNamespaces struct {
	Namespaces
	reads int
}

func (n *countingNamespaces) Namespace(context.Context, string) (domain.Namespace, error) {
	n.reads++
	return domain.Namespace{Limits: domain.NamespaceLimits{MaxEventPayloadBytes: 16}}, nil
}

func (n *countingNamespaces) NamespaceSuspended(context.Context, string) (bool, error) {
	return false, nil
}

// A send reads the namespace's payload limit once, however many events it holds.
func TestASendReadsThePayloadLimitOnce(t *testing.T) {
	events := `{"name":"a","data":{"n":1}},{"name":"b","data":{"n":2}},{"name":"c","data":{"n":3}}`
	ns := &countingNamespaces{}
	rec := httptest.NewRecorder()
	testRoutes(Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{}, Ingestor: &fakeIngestor{}, Namespaces: ns}).ServeHTTP(rec,
		httptest.NewRequest(http.MethodPost, "/events", strings.NewReader(`{"events":[`+events+`]}`)))
	if rec.Code != http.StatusAccepted || ns.reads != 1 {
		t.Fatalf("send = %d with %d namespace reads, want 202 and 1 read", rec.Code, ns.reads)
	}
	big := `{"name":"d","data":{"note":"` + strings.Repeat("x", 32) + `"}}`
	rec = httptest.NewRecorder()
	testRoutes(Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{}, Ingestor: &fakeIngestor{}, Namespaces: &countingNamespaces{}}).ServeHTTP(rec,
		httptest.NewRequest(http.MethodPost, "/events", strings.NewReader(`{"events":[`+events+`,`+big+`]}`)))
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("send with one event over the limit = %d, want 413", rec.Code)
	}
}
