package httpserver

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/anbturki/durarun/domain"
)

type eraseRecorder struct {
	Controller
	erased []string
}

func (e *eraseRecorder) EraseNamespaceData(ctx context.Context) (domain.NamespaceEraseCounts, error) {
	e.erased = append(e.erased, domain.NamespaceFromContext(ctx))
	return domain.NamespaceEraseCounts{}, nil
}

const tokenA, tokenB, tokenSystem = "token-a", "token-b", "token-system"

func contractTokens() fakeTokens {
	return fakeTokens{
		tokenA:      {Subject: "usr_1", NamespaceID: "tenant-a", RequestID: "r"},
		tokenB:      {Subject: "usr_2", NamespaceID: "tenant-b", RequestID: "r"},
		tokenSystem: {Subject: "sweep", RequestID: "r"},
	}
}

func contractCall(t *testing.T, h http.Handler, method, path, authorization string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader("{}"))
	if authorization != "" {
		req.Header.Set("Authorization", authorization)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

// A namespaced route runs only for a caller key whose namespace claim is the path's,
// and acts in that namespace alone.
func TestNamespacedRoutesTakeOnlyTheirOwnNamespacesToken(t *testing.T) {
	ctrl := &eraseRecorder{}
	h := Handler(Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{}, Callers: contractTokens(), Controller: ctrl, Log: slog.New(slog.NewTextHandler(io.Discard, nil))})
	erase := internalBase + "/namespaces/tenant-a/data"
	cases := []struct {
		name          string
		authorization string
		want          int
	}{
		{"no token", "", http.StatusUnauthorized},
		{"no bearer scheme", tokenA, http.StatusUnauthorized},
		{"an unknown token", bearerPrefix + "forged", http.StatusUnauthorized},
		{"another namespace's token", bearerPrefix + tokenB, http.StatusForbidden},
		{"a token with no namespace", bearerPrefix + tokenSystem, http.StatusForbidden},
		{"its own token", bearerPrefix + tokenA, http.StatusOK},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			before := len(ctrl.erased)
			rec := contractCall(t, h, http.MethodDelete, erase, tc.authorization)
			if rec.Code != tc.want {
				t.Fatalf("status = %d %s, want %d", rec.Code, rec.Body, tc.want)
			}
			reached := ctrl.erased[before:]
			if tc.want != http.StatusOK && len(reached) != 0 {
				t.Fatalf("a refused call reached the controller: %v", reached)
			}
			if tc.want != http.StatusOK && !strings.HasPrefix(rec.Header().Get("Content-Type"), contentTypeProblem) {
				t.Fatalf("refusal content type = %q, want %s", rec.Header().Get("Content-Type"), contentTypeProblem)
			}
			if tc.want == http.StatusOK && (len(reached) != 1 || reached[0] != "tenant-a") {
				t.Fatalf("erased %v, want [tenant-a]", reached)
			}
		})
	}
}

func TestPathsOutsideTheContractAre404(t *testing.T) {
	h := Handler(Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{}, Callers: contractTokens(), Log: slog.New(slog.NewTextHandler(io.Discard, nil))})
	for _, path := range []string{"/events", "/runs", "/mcp", "/connect", internalBase + "/namespaces/tenant-a/sessions"} {
		if rec := contractCall(t, h, http.MethodGet, path, bearerPrefix+tokenA); rec.Code != http.StatusNotFound {
			t.Errorf("GET %s = %d, want 404", path, rec.Code)
		}
	}
}

// Every authenticated request's log line carries the request id its caller key names,
// so an engine line joins the embedder's for the same call.
func TestTheRequestLogCarriesTheTokensRequestID(t *testing.T) {
	var logs strings.Builder
	tokens := fakeTokens{tokenA: {Subject: "usr_1", NamespaceID: "tenant-a", RequestID: "req_from_token"}}
	h := Handler(Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{}, Callers: tokens, Controller: &eraseRecorder{}, Log: slog.New(slog.NewTextHandler(&logs, nil))})
	contractCall(t, h, http.MethodDelete, internalBase+"/namespaces/tenant-a/data", "Bearer "+tokenA)
	if !strings.Contains(logs.String(), "requestId=req_from_token") {
		t.Fatalf("log = %q, want the token's request id", logs.String())
	}
	logs.Reset()
	contractCall(t, h, http.MethodDelete, internalBase+"/namespaces/tenant-a/data", "")
	if !strings.Contains(logs.String(), "status=401") || strings.Contains(logs.String(), "requestId=req") {
		t.Fatalf("log = %q, want the refusal logged with no request id", logs.String())
	}
}
