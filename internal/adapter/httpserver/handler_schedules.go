package httpserver

import (
	"encoding/json"
	"net/http"
	"time"

	"github.com/anbturki/durarun/domain"
)

type scheduleWorkflowDTO struct {
	App  string `json:"app"`
	Name string `json:"name"`
}

// putScheduleRequest is PUT /schedules/{id}: the whole definition; the embedder
// chooses the id.
type putScheduleRequest struct {
	Workflow             scheduleWorkflowDTO    `json:"workflow"`
	Cron                 string                 `json:"cron"`
	Timezone             string                 `json:"timezone"`
	Overlap              domain.ScheduleOverlap `json:"overlap"`
	MissedFire           domain.MissedFire      `json:"missedFire"`
	CatchUpWindowSeconds *int                   `json:"catchUpWindowSeconds,omitempty"`
	ExternalID           string                 `json:"externalId,omitempty"`
	Input                json.RawMessage        `json:"input,omitempty"`
	Paused               *bool                  `json:"paused,omitempty"`
}

type apiScheduleDTO struct {
	ID                   string              `json:"id"`
	Workflow             scheduleWorkflowDTO `json:"workflow"`
	Cron                 string              `json:"cron"`
	Timezone             string              `json:"timezone"`
	Overlap              string              `json:"overlap"`
	MissedFire           string              `json:"missedFire"`
	CatchUpWindowSeconds int                 `json:"catchUpWindowSeconds"`
	ExternalID           string              `json:"externalId,omitempty"`
	Input                json.RawMessage     `json:"input,omitempty"`
	Paused               bool                `json:"paused"`
	NextFireAt           string              `json:"nextFireAt"`
	LastFiredAt          *string             `json:"lastFiredAt"`
}

func toAPIScheduleDTO(s domain.WorkflowSchedule) apiScheduleDTO {
	var lastFired *string
	if s.LastFiredAt != nil {
		at := s.LastFiredAt.UTC().Format(time.RFC3339)
		lastFired = &at
	}
	return apiScheduleDTO{
		ID: s.ID, Workflow: scheduleWorkflowDTO{App: s.App, Name: s.Workflow}, Cron: s.Cron, Timezone: s.Timezone,
		Overlap: string(s.Overlap), MissedFire: string(s.MissedFire), CatchUpWindowSeconds: int(s.CatchUpWindow / time.Second),
		ExternalID: s.ExternalID, Input: s.Input, Paused: s.Paused,
		NextFireAt: s.NextFireAt.UTC().Format(time.RFC3339), LastFiredAt: lastFired,
	}
}

// scheduleOf checks the definition's own fields; the expression and zone are checked
// where the next fire is computed.
func scheduleOf(namespaceID, id string, req putScheduleRequest, limits domain.NamespaceLimits, reserved domain.ReservedApps) (domain.WorkflowSchedule, error) {
	window := domain.DefaultCatchUpWindow
	if req.CatchUpWindowSeconds != nil {
		window = time.Duration(*req.CatchUpWindowSeconds) * time.Second
	}
	if req.Timezone == "" {
		req.Timezone = DefaultCronTimezone
	}
	switch {
	case len(id) > domain.MaxScheduleIDLength:
		return domain.WorkflowSchedule{}, clientErr("schedule id too long")
	case req.Workflow.App == "" || req.Workflow.Name == "":
		return domain.WorkflowSchedule{}, Unprocessable("workflow.app and workflow.name are required.")
	case domain.AppReserved(reserved, req.Workflow.App):
		return domain.WorkflowSchedule{}, domain.ErrReservedApp
	case !req.Overlap.Valid() || !req.MissedFire.Valid():
		return domain.WorkflowSchedule{}, Unprocessable("overlap or missedFire is not one of its values.")
	case window < 0 || window > domain.MaxCatchUpWindow:
		return domain.WorkflowSchedule{}, Unprocessable("catchUpWindowSeconds must be between 0 and 86400.")
	case len(req.ExternalID) > domain.MaxExternalIDLength:
		return domain.WorkflowSchedule{}, Unprocessable("externalId is longer than 128 characters.")
	case !isJSONObjectOrAbsent(req.Input):
		return domain.WorkflowSchedule{}, Unprocessable("input must be a JSON object.")
	case limits.MaxEventPayloadBytes > 0 && len(req.Input) > limits.MaxEventPayloadBytes:
		return domain.WorkflowSchedule{}, domain.ErrPayloadTooLarge
	}
	return domain.WorkflowSchedule{
		ID: id, NamespaceID: namespaceID, App: req.Workflow.App, Workflow: req.Workflow.Name, ExternalID: req.ExternalID,
		Cron: req.Cron, Timezone: req.Timezone, Overlap: req.Overlap, MissedFire: req.MissedFire,
		CatchUpWindow: window, Input: req.Input,
	}, nil
}

func isJSONObjectOrAbsent(raw json.RawMessage) bool {
	if len(raw) == 0 {
		return true
	}
	var object map[string]json.RawMessage
	return json.Unmarshal(raw, &object) == nil && object != nil
}

// refuseStoredReservedSchedule answers 403 when the schedule the path names belongs to a
// reserved app: no caller's route changes or removes a schedule the embedder made. A
// schedule that does not exist is left to the route's own answer.
func refuseStoredReservedSchedule(w http.ResponseWriter, r *http.Request, d Deps) bool {
	stored, err := d.ScheduleStore.GetSchedule(r.Context(), NamespaceOf(r), r.PathValue("id"))
	if err != nil || !domain.AppReserved(d.Reserved, stored.App) {
		return false
	}
	WriteError(w, domain.ErrReservedApp)
	return true
}

func handlePutSchedule(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req putScheduleRequest
		if !DecodeBody(w, r, &req) || refuseStoredReservedSchedule(w, r, d) {
			return
		}
		ns, err := d.Namespaces.Namespace(r.Context(), NamespaceOf(r))
		if err != nil {
			WriteError(w, err)
			return
		}
		if ns.Suspended() {
			WriteError(w, domain.ErrNamespaceSuspended)
			return
		}
		sch, err := scheduleOf(ns.ID, r.PathValue("id"), req, ns.Limits, d.Reserved)
		if err != nil {
			WriteError(w, err)
			return
		}
		saved, created, err := d.Schedules.Put(r.Context(), sch, req.Paused, ns.Limits)
		if err != nil {
			WriteError(w, err)
			return
		}
		status := http.StatusOK
		if created {
			status = http.StatusCreated
		}
		WriteJSON(w, status, toAPIScheduleDTO(saved))
	}
}

func handleGetSchedule(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		sch, err := d.ScheduleStore.GetSchedule(r.Context(), NamespaceOf(r), r.PathValue("id"))
		if err != nil {
			WriteError(w, err)
			return
		}
		WriteJSON(w, http.StatusOK, toAPIScheduleDTO(sch))
	}
}

func handleListSchedules(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		after, err := decodeKeyset(r.URL.Query().Get("cursor"))
		if err != nil {
			WriteError(w, err)
			return
		}
		limit := ParseLimit(r.URL.Query().Get("limit"))
		var from *domain.WorkflowSchedule
		if after != nil {
			from = &domain.WorkflowSchedule{ID: after.ID, CreatedAt: after.At}
		}
		list, err := d.ScheduleStore.ListSchedules(r.Context(), NamespaceOf(r), from, limit+1)
		if err != nil {
			WriteError(w, err)
			return
		}
		next := ""
		if len(list) > limit {
			list = list[:limit]
			last := list[len(list)-1]
			next = encodeKeyset(keyset{At: last.CreatedAt, ID: last.ID})
		}
		out := make([]apiScheduleDTO, 0, len(list))
		for _, sch := range list {
			out = append(out, toAPIScheduleDTO(sch))
		}
		WritePage(w, out, next)
	}
}

func handlePauseSchedule(d Deps, paused bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if refuseStoredReservedSchedule(w, r, d) {
			return
		}
		sch, err := d.ScheduleStore.SetSchedulePaused(r.Context(), NamespaceOf(r), r.PathValue("id"), paused)
		if err != nil {
			WriteError(w, err)
			return
		}
		WriteJSON(w, http.StatusOK, toAPIScheduleDTO(sch))
	}
}

func handleDeleteSchedule(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if refuseStoredReservedSchedule(w, r, d) {
			return
		}
		if err := d.ScheduleStore.DeleteSchedule(r.Context(), NamespaceOf(r), r.PathValue("id")); err != nil {
			WriteError(w, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}
}

// handleTriggerSchedule starts one run of the schedule now (201 with the run), or answers
// the skip its overlap rule made (202).
func handleTriggerSchedule(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if refuseSuspended(w, r, d) {
			return
		}
		out, err := d.Schedules.FireNow(r.Context(), NamespaceOf(r), r.PathValue("id"))
		if err != nil {
			WriteError(w, err)
			return
		}
		if out.RunID == "" {
			WriteJSON(w, http.StatusAccepted, toManualTriggerDTO(out.Workflow, out.App, "", out))
			return
		}
		run, err := ownedRun(r.Context(), d, out.RunID)
		if err != nil {
			WriteError(w, err)
			return
		}
		WriteJSON(w, http.StatusCreated, toRunDTO(run))
	}
}
