package httpserver

import (
	"net/http"

	"github.com/anbturki/durarun/domain"
)

// testRoutes serves one namespace's routes as the default namespace's caller key
// would reach them, for handler tests that are not about authentication.
func testRoutes(d Deps) http.Handler {
	h := namespaceRoutes(d)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := domain.ContextWithNamespace(r.Context(), domain.DefaultNamespaceID)
		h.ServeHTTP(w, r.WithContext(ctx))
	})
}
