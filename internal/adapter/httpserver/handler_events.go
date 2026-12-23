package httpserver

import (
	"net/http"
	"strings"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/app/ingest"
	"github.com/anbturki/durarun/protocol"
)

const maxDedupeIDLen = protocol.MaxDedupeIDLen
const maxNameLen = protocol.MaxNameLen

// validateEventRequest holds every event to the wire contract's name and identifier bounds.
func validateEventRequest(req protocol.EventRequest) error {
	if strings.TrimSpace(req.Name) == "" {
		return clientErr("event name required")
	}
	if len(req.Name) > maxNameLen {
		return clientErr("event name too long")
	}
	if domain.EventNameReserved(req.Name) {
		return domain.ErrEventNameReserved
	}
	if len(req.App) > maxNameLen || len(req.Runner) > maxNameLen || len(req.TargetApp) > maxNameLen {
		return clientErr("routing identifier too long")
	}
	if len(req.DedupeID) > maxDedupeIDLen {
		return clientErr("dedupeId too long")
	}
	if len(req.Session) > maxNameLen {
		return clientErr("session too long")
	}
	if err := domain.ValidateTags(req.Tags); err != nil {
		return clientErr(err.Error())
	}
	return nil
}

// MaxEventsPerRequest bounds one send; the embedder holds each namespace to its own
// workflows.max_events_per_send below it.
const MaxEventsPerRequest = 1000

type sendEventsRequest struct {
	Events []protocol.EventRequest `json:"events"`
}

// handleEvents ingests every event of the body in order and answers one outcome each.
// A suspended namespace takes none.
func handleEvents(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req sendEventsRequest
		if !DecodeBody(w, r, &req) {
			return
		}
		if len(req.Events) == 0 || len(req.Events) > MaxEventsPerRequest {
			writeProblem(w, codeUnprocessable, "events must hold between 1 and 1000 events.")
			return
		}
		for _, event := range req.Events {
			if err := validateEventRequest(event); err != nil {
				WriteError(w, err)
				return
			}
		}
		if refuseSuspended(w, r, d) {
			return
		}
		limit, err := payloadLimit(r, d, NamespaceOf(r))
		if err != nil {
			WriteError(w, err)
			return
		}
		for _, event := range req.Events {
			if payloadTooLarge(limit, event.Data) {
				WriteError(w, domain.ErrPayloadTooLarge)
				return
			}
		}
		out := make([]eventDTO, 0, len(req.Events))
		for _, event := range req.Events {
			res, err := d.Ingestor.Ingest(r.Context(), NamespaceOf(r), event)
			if err != nil {
				WriteError(w, err)
				return
			}
			out = append(out, toEventDTO(res))
		}
		WriteJSON(w, http.StatusAccepted, pageDTO[eventDTO]{Data: out})
	}
}

// refuseSuspended answers 409 workflows_suspended for a namespace that takes no new work.
func refuseSuspended(w http.ResponseWriter, r *http.Request, d Deps) bool {
	return RefuseSuspendedIn(w, r, d, NamespaceOf(r))
}

// RefuseSuspendedIn is refuseSuspended for a namespace the request path does not name.
func RefuseSuspendedIn(w http.ResponseWriter, r *http.Request, d Deps, namespaceID string) bool {
	if d.Namespaces == nil {
		return false
	}
	suspended, err := d.Namespaces.NamespaceSuspended(r.Context(), namespaceID)
	if err != nil {
		WriteError(w, err)
		return true
	}
	if suspended {
		WriteError(w, domain.ErrNamespaceSuspended)
	}
	return suspended
}

func toEventDTO(res ingest.Result) eventDTO {
	return eventDTO{
		EventID: res.EventID,
		RunID:   res.RunID, Woke: res.Woke,
		Skipped: res.Skipped, Dropped: res.Dropped, Debounced: res.Debounced,
		Batched: res.Batched, Deduped: res.Deduped, Suspended: res.Suspended,
		Triggered: toTriggeredDTOs(res.Triggered),
	}
}

type eventDTO struct {
	// EventID is absent when the request was deduped, because no event was created. Every
	// other outcome - including a suspended namespace, which records the event and starts
	// no run - carries one, so a caller can pivot from what it sent to what it became.
	EventID   string         `json:"eventId,omitempty"`
	RunID     string         `json:"runId,omitempty"`
	Woke      int            `json:"woke"`
	Skipped   bool           `json:"skipped,omitempty"`
	Dropped   bool           `json:"dropped,omitempty"`
	Debounced bool           `json:"debounced,omitempty"`
	Batched   bool           `json:"batched,omitempty"`
	Deduped   bool           `json:"deduped,omitempty"`
	Suspended bool           `json:"suspended,omitempty"`
	Triggered []triggeredDTO `json:"triggered,omitempty"`
}
