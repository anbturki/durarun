package httpserver

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/protocol"
)

// A failed run's error.code reaches the runs list and get replies.
func TestRunRepliesCarryTheFailureCode(t *testing.T) {
	failed := domain.Run{
		ID: "run-1", NamespaceID: domain.DefaultNamespaceID, Status: domain.RunFailed,
		Error: &protocol.StepError{Message: "charge failed", Code: string(domain.RunFailureStepNonRetriable)},
	}
	f := &fakeControl{run: failed, runs: []domain.Run{failed}}
	routes := testRoutes(Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{}, Controller: f, Reader: f})

	cases := []struct {
		path string
		code func(body []byte) (string, error)
	}{
		{"/runs/run-1", func(body []byte) (string, error) {
			var run struct{ Error struct{ Code string } }
			err := json.Unmarshal(body, &run)
			return run.Error.Code, err
		}},
		{"/runs", func(body []byte) (string, error) {
			var list struct {
				Data []struct{ Error struct{ Code string } }
			}
			if err := json.Unmarshal(body, &list); err != nil || len(list.Data) != 1 {
				return "", err
			}
			return list.Data[0].Error.Code, nil
		}},
	}
	for _, tc := range cases {
		t.Run(tc.path, func(t *testing.T) {
			rec := httptest.NewRecorder()
			routes.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, tc.path, nil))
			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200 (%s)", rec.Code, rec.Body)
			}
			code, err := tc.code(rec.Body.Bytes())
			if err != nil || code != string(domain.RunFailureStepNonRetriable) {
				t.Fatalf("error.code = %q (%v), want %s in %s", code, err, domain.RunFailureStepNonRetriable, rec.Body)
			}
		})
	}
}
