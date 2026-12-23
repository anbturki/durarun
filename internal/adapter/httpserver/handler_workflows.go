package httpserver

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/anbturki/durarun/domain"
)

func handleListWorkflows(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		defs, err := d.Reader.ListWorkflows(r.Context(), NamespaceOf(r))
		if err != nil {
			WriteError(w, err)
			return
		}
		out := make([]workflowDTO, 0, len(defs))
		for _, def := range defs {
			out = append(out, toWorkflowDTO(def))
		}
		WritePage(w, out, "")
	}
}

func handleGetWorkflow(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		app, name := r.PathValue("app"), r.PathValue("name")
		defs, err := d.Reader.ListWorkflows(r.Context(), NamespaceOf(r))
		if err != nil {
			WriteError(w, err)
			return
		}
		for _, def := range defs {
			if def.App == app && def.Name == name {
				WriteJSON(w, http.StatusOK, toWorkflowDTO(def))
				return
			}
		}
		WriteError(w, domain.ErrWorkflowNotFound)
	}
}

// startRunRequest is POST /workflows/{app}/{name}/runs's body, entirely optional: a
// bodyless request starts a run with no input and the workflow's own name as
// ctx.event.name.
type startRunRequest struct {
	Input     json.RawMessage   `json:"input,omitempty"`
	EventName string            `json:"eventName,omitempty"`
	DedupeID  string            `json:"dedupeId,omitempty"`
	Runner    string            `json:"runner,omitempty"`
	Session   string            `json:"session,omitempty"`
	Tags      map[string]string `json:"tags,omitempty"`
	// StartAfter delays the run; TTLSeconds is how long after the start call it may still
	// begin, past which it is cancelled unstarted.
	StartAfter *time.Time `json:"startAfter,omitempty"`
	TTLSeconds *int64     `json:"ttlSeconds,omitempty"`
}

// handleStartRun starts one run of the workflow and answers it (201); a start flow
// control absorbed (deduped, skipped, debounced, batched) answers its outcome (202). The
// reserved apps are refused by the controller: only the embedder's own paths start their runs.
func handleStartRun(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		app, name := r.PathValue("app"), r.PathValue("name")
		startRun(d, w, r, runTarget{app: app, name: name})
	}
}

// StartReservedRun starts a run of a reserved app's workflow through the one run-creation
// path; only an embedder's own routes call it.
func StartReservedRun(d Deps, w http.ResponseWriter, r *http.Request, app, name string) {
	startRun(d, w, r, runTarget{app: app, name: name, reserved: true})
}

// runTarget is the workflow a start route runs; reserved is set only by StartReservedRun.
type runTarget struct {
	app, name string
	reserved  bool
}

// startRun is the one run-creation path: the generic route and StartReservedRun both
// start a run here.
func startRun(d Deps, w http.ResponseWriter, r *http.Request, target runTarget) {
	app, name := target.app, target.name
	var req startRunRequest
	if err := readJSON(w, r, &req); err != nil && !errors.Is(err, io.EOF) {
		writeProblem(w, codeBadRequest, "The request body is not valid JSON for this route.")
		return
	}
	if err := validateStartRunRequest(req); err != nil {
		WriteError(w, err)
		return
	}
	if refuseSuspended(w, r, d) || refusePayload(w, r, d, req.Input) {
		return
	}
	start, err := runStartOf(r, d, req)
	if err != nil {
		WriteError(w, err)
		return
	}
	out, err := d.Controller.TriggerWorkflow(r.Context(), domain.TriggerWorkflowInput{
		NamespaceID: NamespaceOf(r), App: app, Workflow: name, EventName: req.EventName,
		Input: req.Input, DedupeID: req.DedupeID, Runner: req.Runner, Session: req.Session, Tags: req.Tags,
		Start: start, Reserved: target.reserved,
	})
	if err != nil {
		WriteError(w, err)
		return
	}
	if out.RunID == "" {
		eventName := domain.ResolveManualEventName(name, req.EventName)
		WriteJSON(w, http.StatusAccepted, toManualTriggerDTO(name, app, eventName, out))
		return
	}
	run, err := ownedRun(r.Context(), d, out.RunID)
	if err != nil {
		WriteError(w, err)
		return
	}
	WriteJSON(w, http.StatusCreated, toRunDTO(run))
}

func validateStartRunRequest(req startRunRequest) error {
	switch {
	case req.Input != nil && !json.Valid(req.Input):
		return clientErr("input must be valid JSON")
	case len(req.EventName) > maxNameLen:
		return clientErr("eventName too long")
	case len(req.Runner) > maxNameLen:
		return clientErr("routing identifier too long")
	case len(req.Session) > maxNameLen:
		return clientErr("session too long")
	case req.TTLSeconds != nil && *req.TTLSeconds < 1:
		return Unprocessable("ttlSeconds must be at least 1.")
	}
	if err := validateDedupeID(req.DedupeID); err != nil {
		return err
	}
	if err := domain.ValidateTags(req.Tags); err != nil {
		return clientErr(err.Error())
	}
	return nil
}

// runStartOf is the request's delay and start deadline, the deadline counting from now;
// both at most the namespace's longest run ahead.
func runStartOf(r *http.Request, d Deps, req startRunRequest) (domain.RunStart, error) {
	var start domain.RunStart
	if req.StartAfter == nil && req.TTLSeconds == nil {
		return start, nil
	}
	bound, err := longestRun(r, d)
	if err != nil {
		return start, err
	}
	now := d.Now()
	if req.StartAfter != nil {
		if req.StartAfter.After(now.Add(bound)) {
			return start, Unprocessable("startAfter must be within the namespace's longest run from now.")
		}
		start.After = *req.StartAfter
	}
	if req.TTLSeconds != nil {
		if *req.TTLSeconds > int64(bound/time.Second) {
			return start, Unprocessable("ttlSeconds must be at most the namespace's longest run.")
		}
		expires := now.Add(time.Duration(*req.TTLSeconds) * time.Second)
		start.ExpiresAt = &expires
	}
	return start, nil
}

// longestRun is the namespace's maxRunDuration, or a year when it sets none.
func longestRun(r *http.Request, d Deps) (time.Duration, error) {
	if d.Namespaces == nil {
		return maxRunLifetime, nil
	}
	ns, err := d.Namespaces.Namespace(r.Context(), NamespaceOf(r))
	if err != nil {
		return 0, err
	}
	if ns.Limits.MaxRunDuration <= 0 {
		return maxRunLifetime, nil
	}
	return ns.Limits.MaxRunDuration, nil
}
