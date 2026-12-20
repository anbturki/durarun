package httpserver

import (
	"fmt"
	"net/http"
	"time"
)

// streamHeartbeat keeps an idle SSE connection alive and surfaces a dead client
// (the flush error) so the handler can return.
const streamHeartbeat = 15 * time.Second

// initSSE writes the Server-Sent Events headers and opening comment, and clears the
// write deadline so a long-lived stream outlives the server WriteTimeout. It returns
// false (after writing the response) when streaming cannot start, so the caller returns.
func initSSE(w http.ResponseWriter) (*http.ResponseController, bool) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	rc := http.NewResponseController(w)
	if err := rc.SetWriteDeadline(time.Time{}); err != nil {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return nil, false
	}
	if _, err := fmt.Fprint(w, ": connected\n\n"); err != nil || rc.Flush() != nil {
		return nil, false
	}
	return rc, true
}
