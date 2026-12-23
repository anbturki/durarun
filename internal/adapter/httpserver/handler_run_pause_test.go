package httpserver

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/problem"
)

type suspendedNamespaces struct{ Namespaces }

func (suspendedNamespaces) NamespaceSuspended(context.Context, string) (bool, error) {
	return true, nil
}

func pauseAnswer(t *testing.T, d Deps, action string) (int, problemBody) {
	t.Helper()
	rec := httptest.NewRecorder()
	testRoutes(d).ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/runs/run-1/"+action, nil))
	var body problemBody
	_ = json.Unmarshal(rec.Body.Bytes(), &body)
	return rec.Code, body
}

func TestPauseAndResumeAnswerTheRunOrTheirRefusal(t *testing.T) {
	cases := []struct {
		name   string
		action string
		err    error
		status int
		code   string
	}{
		{"pause ok", "pause", nil, http.StatusOK, ""},
		{"pause finished", "pause", domain.ErrRunTerminal, http.StatusConflict, codeWorkflowRunFinished},
		{"pause awaiting a decision", "pause", domain.ErrRunNotPausable, http.StatusConflict, "conflict"},
		{"pause unknown", "pause", domain.ErrRunNotFound, http.StatusNotFound, codeWorkflowRunNotFound},
		{"resume ok", "resume", nil, http.StatusOK, ""},
		{"resume not paused", "resume", domain.ErrRunNotPaused, http.StatusConflict, codeWorkflowRunNotPaused},
		{"resume unknown", "resume", domain.ErrRunNotFound, http.StatusNotFound, codeWorkflowRunNotFound},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := &fakeControl{err: tc.err, run: domain.Run{ID: "run-1", NamespaceID: domain.DefaultNamespaceID, Status: domain.RunPaused}}
			status, body := pauseAnswer(t, Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{}, Controller: f, Reader: f}, tc.action)
			if status != tc.status || body.Code != tc.code {
				t.Fatalf("answer = %d %q, want %d %q", status, body.Code, tc.status, tc.code)
			}
		})
	}
}

func TestPauseAndResumeAnswerTheRunDTO(t *testing.T) {
	for _, action := range []string{"pause", "resume"} {
		f := &fakeControl{run: domain.Run{ID: "run-1", NamespaceID: domain.DefaultNamespaceID, Status: domain.RunPaused}}
		rec := httptest.NewRecorder()
		testRoutes(Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{}, Controller: f, Reader: f}).ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/runs/run-1/"+action, nil))
		var run struct{ ID, Status string }
		if err := json.Unmarshal(rec.Body.Bytes(), &run); err != nil || run.ID != "run-1" || run.Status != string(domain.RunPaused) {
			t.Fatalf("%s = %d %s, want the run", action, rec.Code, rec.Body)
		}
	}
}

func TestPauseAndResumeOfAnotherNamespacesRunAreNotFound(t *testing.T) {
	for _, action := range []string{"pause", "resume"} {
		ctrl := &recordingControl{}
		f := &fakeControl{run: domain.Run{ID: "run-1", NamespaceID: "ns_other", Status: domain.RunRunning}}
		status, body := pauseAnswer(t, Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{}, Controller: ctrl, Reader: f}, action)
		if status != http.StatusNotFound || body.Code != codeWorkflowRunNotFound || ctrl.calls != 0 {
			t.Fatalf("%s = %d %q after %d control calls, want 404 and none", action, status, body.Code, ctrl.calls)
		}
	}
}

func TestResumeInASuspendedNamespaceIsRefusedAndPauseIsNot(t *testing.T) {
	run := domain.Run{ID: "run-1", NamespaceID: domain.DefaultNamespaceID, Status: domain.RunPaused}
	ctrl := &recordingControl{}
	d := Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{}, Controller: ctrl, Reader: &fakeControl{run: run}, Namespaces: suspendedNamespaces{}}
	if status, body := pauseAnswer(t, d, "resume"); status != http.StatusConflict || body.Code != codeWorkflowsSuspended || ctrl.calls != 0 {
		t.Fatalf("resume = %d %q after %d calls, want 409 %s and none", status, body.Code, ctrl.calls, codeWorkflowsSuspended)
	}
	if status, _ := pauseAnswer(t, d, "pause"); status != http.StatusOK || ctrl.calls != 1 {
		t.Fatalf("pause = %d after %d calls, want 200: suspension never stops the stopping of work", status, ctrl.calls)
	}
}

type recordingControl struct {
	fakeControl
	calls int
}

func (r *recordingControl) Pause(context.Context, string) error {
	r.calls++
	return nil
}

func (r *recordingControl) Resume(context.Context, string) error {
	r.calls++
	return nil
}

func TestEveryCodeTheEngineNamesIsShared(t *testing.T) {
	named := []string{
		codeBadRequest, codeUnauthenticated, codeForbidden, codeUnprocessable, codeInternal,
		codeWorkflowNotFound, codeWorkflowRunNotFound, codeWorkflowRunFinished, codeWorkflowRunNotPaused,
		codeWorkflowStepNotFound, codeWorkflowsSuspended, codeCronExpressionInvalid, codeTimezoneInvalid,
		codeScheduleNotFound, codeScheduleExternalIDTaken, codeQuotaExceeded, codeTokenNotFound,
		codeTokenNotWaiting, codeEventPayloadTooLarge, codeCursorInvalid, codeEventNameReserved,
		codeDatabaseReadOnly,
	}
	for _, code := range named {
		if _, found := problem.Lookup(code); !found {
			t.Errorf("%s is not in conformance/problem-codes.json: add it to the generator and run `go generate ./internal/problem`", code)
		}
	}
}

func TestAResumeOfARunNotPausedNamesItsCode(t *testing.T) {
	if code, _ := problemFor(domain.ErrRunNotPaused); code != codeWorkflowRunNotPaused {
		t.Fatalf("problemFor(ErrRunNotPaused) = %q, want %s", code, codeWorkflowRunNotPaused)
	}
}

func TestAReadOnlyRunDatabaseNamesItsOwnCode(t *testing.T) {
	code, _ := problemFor(domain.ErrDatabaseReadOnly)
	shared, found := problem.Lookup(code)
	if code != codeDatabaseReadOnly || !found || shared.Status != http.StatusConflict {
		t.Fatalf("problemFor(ErrDatabaseReadOnly) = %q (%+v), want %s 409", code, shared, codeDatabaseReadOnly)
	}
}
