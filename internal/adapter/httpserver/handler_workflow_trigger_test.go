package httpserver

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/anbturki/durarun/domain"
)

// TestTriggerWorkflowRouteErrorMapping walks the error table for
// POST /workflows/{app}/{name}/runs: each Controller.TriggerWorkflow failure (or a
// handler-level validation failure that never reaches the controller) must land on the
// documented status code.
func TestTriggerWorkflowRouteErrorMapping(t *testing.T) {
	long := strings.Repeat("a", maxNameLen+1)
	longDedupe := strings.Repeat("a", maxDedupeIDLen+1)
	cases := []struct {
		name       string
		body       string
		ctrlErr    error
		wantStatus int
	}{
		{"unknown workflow maps to 404", "", fmt.Errorf("%w: %w", domain.ErrWorkflowNotFound, domain.ErrUnknownWorkflow), http.StatusNotFound},
		{"no capable runner maps to 502", "", domain.ErrRunnerNotFound, http.StatusBadGateway},
		{"namespace suspended maps to 409", "", domain.ErrNamespaceSuspended, http.StatusConflict},
		{"queued runs at the cap maps to 429", "", domain.ErrQueuedRunLimitReached, http.StatusTooManyRequests},
		{"malformed json body maps to 400", `{"input":{`, nil, http.StatusBadRequest},
		{"invalid tag maps to 400", `{"tags":{"":"x"}}`, nil, http.StatusBadRequest},
		{"oversized eventName maps to 400", `{"eventName":"` + long + `"}`, nil, http.StatusBadRequest},
		{"oversized runner maps to 400", `{"runner":"` + long + `"}`, nil, http.StatusBadRequest},
		{"oversized dedupeId maps to 400", `{"dedupeId":"` + longDedupe + `"}`, nil, http.StatusBadRequest},
		{"oversized session maps to 400", `{"session":"` + long + `"}`, nil, http.StatusBadRequest},
		{"store failure maps to 500", "", fmt.Errorf("disk full"), http.StatusInternalServerError},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := &fakeControl{err: tc.ctrlErr}
			req := httptest.NewRequest(http.MethodPost, "/workflows/shop/nightly-report/runs", strings.NewReader(tc.body))
			rec := httptest.NewRecorder()
			testRoutes(Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{}, Controller: ctrl}).ServeHTTP(rec, req)
			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d (body %s)", rec.Code, tc.wantStatus, rec.Body.String())
			}
		})
	}
}

// TestTriggerWorkflowRouteBodylessRequestIsValid asserts §5.2: no body at all is a
// valid request (a cron-only case), and a gate short-circuit (here,
// debounced) is reported at 202, not thrown as an error.
func TestTriggerWorkflowRouteBodylessRequestIsValid(t *testing.T) {
	ctrl := &fakeControl{triggerOutcome: domain.TriggerOutcome{Debounced: true}}
	req := httptest.NewRequest(http.MethodPost, "/workflows/shop/nightly-report/runs", strings.NewReader(""))
	rec := httptest.NewRecorder()
	testRoutes(Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{}, Controller: ctrl}).ServeHTTP(rec, req)

	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202 (gate short-circuit reported, not an error): %s", rec.Code, rec.Body)
	}
	body := rec.Body.String()
	if !strings.Contains(body, `"eventName":"nightly-report"`) {
		t.Fatalf("body = %s, want eventName defaulted to the workflow name", body)
	}
	if !strings.Contains(body, `"debounced":true`) {
		t.Fatalf("body = %s, want debounced:true", body)
	}
	if strings.Contains(body, `"runId"`) {
		t.Fatalf("body = %s, want no runId (the gate produced no run)", body)
	}
}

// TestTriggerWorkflowRouteResponseShape: a started run answers 201 with the run, and the
// handler forwards every request field to the controller.
func TestTriggerWorkflowRouteResponseShape(t *testing.T) {
	ctrl := &fakeControl{
		triggerOutcome: domain.TriggerOutcome{RunID: "run_123"},
		run:            domain.Run{ID: "run_123", NamespaceID: domain.DefaultNamespaceID, App: "shop", WorkflowName: "nightly-report", Status: domain.RunQueued},
	}
	req := httptest.NewRequest(http.MethodPost, "/workflows/shop/nightly-report/runs",
		strings.NewReader(`{"input":{"a":1},"eventName":"order.created","dedupeId":"click-1","runner":"r1","session":"conv-1","tags":{"team":"billing"}}`))
	rec := httptest.NewRecorder()
	testRoutes(Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{}, Controller: ctrl, Reader: ctrl}).ServeHTTP(rec, req)

	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201: %s", rec.Code, rec.Body)
	}
	body := rec.Body.String()
	for _, want := range []string{
		`"workflowName":"nightly-report"`, `"app":"shop"`, `"id":"run_123"`, `"status":"queued"`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("body = %s, want it to contain %s", body, want)
		}
	}
	if len(ctrl.triggerWorkflows) != 1 {
		t.Fatalf("controller calls = %d, want 1", len(ctrl.triggerWorkflows))
	}
	in := ctrl.triggerWorkflows[0]
	if in.App != "shop" || in.Workflow != "nightly-report" || in.EventName != "order.created" ||
		in.DedupeID != "click-1" || in.Runner != "r1" || in.Session != "conv-1" || in.Tags["team"] != "billing" {
		t.Fatalf("controller input = %+v, unexpected", in)
	}
	if string(in.Input) != `{"a":1}` {
		t.Fatalf("controller input.Input = %s, want {\"a\":1}", in.Input)
	}
}

func TestWorkflowNotFoundMapsTo404(t *testing.T) {
	err := fmt.Errorf("%w: %w", domain.ErrWorkflowNotFound, domain.ErrUnknownWorkflow)
	if code, _ := problemFor(err); code != codeWorkflowNotFound {
		t.Fatalf("problemFor(wrapped ErrWorkflowNotFound) = %q, want %s", code, codeWorkflowNotFound)
	}
}

// TestBareUnknownWorkflowStays400 is the codec-level half of the RunEval
// non-regression: an unwrapped domain.ErrUnknownWorkflow (every pre-existing caller)
// must keep mapping to 400 now that a 404 branch for ErrWorkflowNotFound exists.
func TestBareUnknownWorkflowStays400(t *testing.T) {
	if got := statusForError(domain.ErrUnknownWorkflow); got != http.StatusBadRequest {
		t.Fatalf("statusForError(ErrUnknownWorkflow) = %d, want 400", got)
	}
}
