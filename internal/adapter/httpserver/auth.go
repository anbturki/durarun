package httpserver

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/anbturki/durarun/domain"
)

const bearerPrefix = "Bearer "

// Caller is who a verified bearer credential names: the audit actor, the one namespace it
// may reach ("" reaches only the unscoped routes) and the request id it carries.
type Caller struct {
	Subject     string
	NamespaceID string
	RequestID   string
}

// Callers verifies the bearer credential of a contract request.
type Callers interface {
	Verify(raw string, now time.Time) (Caller, error)
}

type callerKey struct{}

func callerFrom(ctx context.Context) Caller {
	caller, _ := ctx.Value(callerKey{}).(Caller)
	return caller
}

// callerAuth admits a request only with a credential callers verifies; its subject becomes
// the audit actor. A refusal says nothing about why.
func callerAuth(callers Callers, now func() time.Time) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			raw, hasScheme := strings.CutPrefix(r.Header.Get("Authorization"), bearerPrefix)
			if !hasScheme || raw == "" {
				writeProblem(w, codeUnauthenticated, "")
				return
			}
			caller, err := callers.Verify(raw, now())
			if err != nil {
				writeProblem(w, codeUnauthenticated, "")
				return
			}
			if entry := requestLogFrom(r.Context()); entry != nil {
				entry.requestID = caller.RequestID
			}
			ctx := context.WithValue(r.Context(), callerKey{}, caller)
			ctx = domain.ContextWithActor(ctx, caller.Subject)
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}

// inNamespace admits a namespaced route only when the caller's namespace is the {ns} of
// the path, and scopes every read and write below it to that namespace.
func inNamespace(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		namespace := r.PathValue(namespacePathValue)
		if namespace == "" || callerFrom(r.Context()).NamespaceID != namespace {
			writeProblem(w, codeForbidden, "")
			return
		}
		next.ServeHTTP(w, r.WithContext(domain.ContextWithNamespace(r.Context(), namespace)))
	})
}

// unscoped admits only a caller that names no namespace.
func unscoped(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if callerFrom(r.Context()).NamespaceID != "" {
			writeProblem(w, codeForbidden, "")
			return
		}
		next.ServeHTTP(w, r)
	})
}
