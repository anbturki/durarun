package httpserver

import (
	"net/http"
	"strings"
)

// dedupedDTO is the 202 a replay, bulk replay or token create answers when its dedupeId
// was already used within the dedupe window: nothing was written.
type dedupedDTO struct {
	Deduped bool `json:"deduped"`
}

func writeDeduped(w http.ResponseWriter) {
	WriteJSON(w, http.StatusAccepted, dedupedDTO{Deduped: true})
}

// validateDedupeID holds a caller's dedupeId to the wire bound; a NUL is refused here
// because Postgres text cannot store it, which would otherwise surface as a 500.
func validateDedupeID(id string) error {
	if len(id) > maxDedupeIDLen {
		return clientErr("dedupeId too long")
	}
	if strings.ContainsRune(id, '\x00') {
		return clientErr("dedupeId must not contain a NUL character")
	}
	return nil
}
