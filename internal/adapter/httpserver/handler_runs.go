package httpserver

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/anbturki/durarun/domain"
)

const (
	defaultPageLimit = 30
	maxPageLimit     = 200
)

func handleListRuns(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		opts, limit := listRunsOptionsFrom(r)
		if opts.CursorID == "" {
			// First page: freeze the walk to the newest run that exists now, read from the
			// database so the bound shares one clock domain with started_at. A process-clock
			// read here can sit behind a row committed by a faster-clocked node and silently
			// drop it from page one.
			snapshot, err := d.Reader.RunListSnapshot(r.Context(), opts)
			if err != nil {
				WriteError(w, err)
				return
			}
			opts.Snapshot = snapshot
		}
		// Over-fetch by one to tell whether another page follows without a COUNT.
		opts.Limit = limit + 1
		runs, err := d.Reader.ListRuns(r.Context(), opts)
		if err != nil {
			WriteError(w, err)
			return
		}

		next := ""
		if len(runs) > limit {
			runs = runs[:limit]
			next = encodeRunCursor(opts.Sort, opts.Desc, opts.Snapshot, runs[len(runs)-1])
		}

		out := make([]runDTO, 0, len(runs))
		for _, run := range runs {
			out = append(out, toRunDTO(run))
		}
		WritePage(w, out, next)
	}
}

// listRunsOptionsFrom parses the query into list options plus the requested page
// size (kept separate so the handler can over-fetch by one for has-more).
func listRunsOptionsFrom(r *http.Request) (domain.ListRunsOptions, int) {
	q := r.URL.Query()
	sort := domain.ParseRunSortKey(q.Get("sort"))
	desc := q.Get("dir") != "asc" // newest-first unless explicitly ascending
	cursor := decodeRunCursor(q.Get("cursor"), sort, desc)
	// The first-page freeze bound is captured from the database in the handler (see
	// RunListSnapshot); here Snapshot only carries a bound already frozen into a cursor.
	return domain.ListRunsOptions{
		NamespaceID:   NamespaceOf(r),
		App:           q.Get("app"),
		WorkflowName:  q.Get("workflow"),
		Status:        domain.RunStatus(q.Get("status")),
		TriggerKind:   parseTriggerKind(q.Get("runType")),
		EventID:       q.Get("eventId"),
		ReplayOf:      q.Get("replayOf"),
		ParentRunID:   q.Get("parentRunId"),
		Session:       q.Get("session"),
		BuildID:       q.Get("buildId"),
		Search:        q.Get("q"),
		SearchPayload: q.Get("deep") == "1",
		Tags:          parseTagFilters(q),
		Since:         parseSince(q.Get("since")),
		Sort:          sort,
		Desc:          desc,
		CursorValue:   cursor.Value,
		CursorStarted: cursor.Started,
		CursorID:      cursor.ID,
		Snapshot:      cursor.Snapshot,
	}, ParseLimit(q.Get("limit"))
}

// tagFilterPrefix marks a run-tag filter query param: tag.<key>=<value>, repeatable
// across keys (AND semantics), so a client filters runs by its own dimensions.
const tagFilterPrefix = "tag."

// parseTagFilters collects the repeatable tag.<key>=<value> query params into a tag
// filter map (nil when none are present). A param with an empty key or value is
// skipped, so "tag.=x" or "tag.k=" never filters.
func parseTagFilters(q url.Values) map[string]string {
	var tags map[string]string
	for param, values := range q {
		if !strings.HasPrefix(param, tagFilterPrefix) || len(values) == 0 {
			continue
		}
		key := strings.TrimPrefix(param, tagFilterPrefix)
		value := values[0]
		if key == "" || value == "" {
			continue
		}
		if tags == nil {
			tags = make(map[string]string)
		}
		tags[key] = value
	}
	return tags
}

// runCursor is the opaque keyset token: the last row's full order key (sort value,
// started_at, id), plus the sort it was issued for so a stale cursor from a different
// sort is ignored, and the instant the walk began so runs created since are held out
// of it (see Snapshot).
type runCursor struct {
	K  string `json:"k"`
	D  string `json:"d"`
	V  string `json:"v"`
	T  string `json:"t,omitempty"`
	ID string `json:"id"`
	S  string `json:"s,omitempty"`
}

// runPageCursor is a decoded cursor. A zero CursorID means "no cursor": either none was
// supplied, or it was unreadable / issued for a different sort, in which case the walk
// simply restarts from the first page rather than erroring.
type runPageCursor struct {
	Value   string
	Started time.Time
	ID      string
	// Snapshot is zero for a cursor issued before the field existed; such a walk pages
	// without the bound rather than erroring out midway.
	Snapshot time.Time
}

func sortDir(desc bool) string {
	if desc {
		return "desc"
	}
	return "asc"
}

func encodeRunCursor(sort domain.RunSortKey, desc bool, snapshot time.Time, run domain.Run) string {
	c := runCursor{
		K:  string(sort),
		D:  sortDir(desc),
		V:  runCursorValue(sort, run),
		T:  run.StartedAt.UTC().Format(time.RFC3339Nano),
		ID: run.ID,
		S:  snapshot.UTC().Format(time.RFC3339Nano),
	}
	b, err := json.Marshal(c)
	if err != nil {
		return ""
	}
	return base64.RawURLEncoding.EncodeToString(b)
}

func decodeRunCursor(token string, sort domain.RunSortKey, desc bool) runPageCursor {
	if token == "" {
		return runPageCursor{}
	}
	b, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return runPageCursor{}
	}
	var c runCursor
	if json.Unmarshal(b, &c) != nil {
		return runPageCursor{}
	}
	if domain.RunSortKey(c.K) != sort || c.D != sortDir(desc) {
		return runPageCursor{} // cursor was issued for a different sort; start fresh
	}
	started, err := time.Parse(time.RFC3339Nano, c.T)
	if err != nil {
		return runPageCursor{} // pre-row-value cursor: it cannot seek, so restart cleanly
	}
	snap, err := time.Parse(time.RFC3339Nano, c.S)
	if err != nil {
		snap = time.Time{}
	}
	return runPageCursor{Value: c.V, Started: started, ID: c.ID, Snapshot: snap}
}

func runCursorValue(sort domain.RunSortKey, run domain.Run) string {
	switch sort {
	case domain.RunSortWorkflow:
		return run.WorkflowName
	case domain.RunSortStatus:
		return string(run.Status)
	case domain.RunSortApp:
		return run.App
	case domain.RunSortDuration:
		if run.DurationMs == nil {
			return "-1"
		}
		return strconv.FormatInt(*run.DurationMs, 10)
	default:
		return run.StartedAt.UTC().Format(time.RFC3339Nano)
	}
}

// parseTriggerKind accepts only the known trigger kinds; anything else (including
// the dashboard's "all") yields no filter.
func parseTriggerKind(s string) domain.TriggerKind {
	k := domain.TriggerKind(s)
	if k.Valid() {
		return k
	}
	return ""
}

func clampLimit(n int) int {
	switch {
	case n <= 0:
		return defaultPageLimit
	case n > maxPageLimit:
		return maxPageLimit
	default:
		return n
	}
}

// ParseLimit is a list's limit query value, clamped; the default when it is not a number.
func ParseLimit(s string) int {
	n, err := strconv.Atoi(s)
	if err != nil {
		return defaultPageLimit
	}
	return clampLimit(n)
}

func parseSince(s string) time.Time {
	if s == "" {
		return time.Time{}
	}
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		return time.Time{}
	}
	return t
}

func handleGetRun(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		run, err := ownedRun(r.Context(), d, r.PathValue("id"))
		if err != nil {
			WriteError(w, err)
			return
		}
		WriteJSON(w, http.StatusOK, toRunDTO(run))
	}
}

func handleCancelRun(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		if _, err := ownedRun(r.Context(), d, id); err != nil {
			WriteError(w, err)
			return
		}
		writeRunOrError(d, w, r, id, d.Controller.Cancel(r.Context(), id))
	}
}

func handlePauseRun(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		if _, err := ownedRun(r.Context(), d, id); err != nil {
			WriteError(w, err)
			return
		}
		writeRunOrError(d, w, r, id, d.Controller.Pause(r.Context(), id))
	}
}

func handleResumeRun(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		if _, err := ownedRun(r.Context(), d, id); err != nil {
			WriteError(w, err)
			return
		}
		if refuseSuspended(w, r, d) {
			return
		}
		writeRunOrError(d, w, r, id, d.Controller.Resume(r.Context(), id))
	}
}

// replayRequest is the optional replay body: fromStep reruns from that step keeping the
// steps before it (retry from step), input overrides the new run's payload, dedupeId
// makes a resend fork nothing.
type replayRequest struct {
	FromStep string          `json:"fromStep,omitempty"`
	Input    json.RawMessage `json:"input,omitempty"`
	DedupeID string          `json:"dedupeId,omitempty"`
}

func handleReplayRun(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		if _, err := ownedRun(r.Context(), d, id); err != nil {
			WriteError(w, err)
			return
		}
		var req replayRequest
		if err := readJSON(w, r, &req); err != nil && !errors.Is(err, io.EOF) {
			writeProblem(w, codeBadRequest, "The request body is not valid JSON for this route.")
			return
		}
		if req.Input != nil && !json.Valid(req.Input) {
			WriteError(w, clientErr("input must be valid JSON"))
			return
		}
		if err := validateDedupeID(req.DedupeID); err != nil {
			WriteError(w, err)
			return
		}
		if req.FromStep != "" && req.Input != nil {
			writeProblem(w, codeUnprocessable, "fromStep and input cannot be combined.")
			return
		}
		if refuseSuspended(w, r, d) || refusePayload(w, r, d, req.Input) {
			return
		}
		out, err := d.Controller.ReplayRun(r.Context(), domain.ReplayRequest{
			NamespaceID: NamespaceOf(r), RunID: id, Input: req.Input, FromStep: req.FromStep, DedupeID: req.DedupeID,
		})
		if err != nil {
			WriteError(w, err)
			return
		}
		if out.Deduped {
			writeDeduped(w)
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

// bulkReplayRequest takes fromStep as replayRequest does, applied to every matched run;
// no input, which would overwrite every matched run's payload with one.
type bulkReplayRequest struct {
	App      string `json:"app"`
	Workflow string `json:"workflow"`
	Status   string `json:"status"`
	RunType  string `json:"runType"`
	Since    string `json:"since"`
	FromStep string `json:"fromStep,omitempty"`
	DedupeID string `json:"dedupeId,omitempty"`
}

type bulkReplayDTO struct {
	Matched  int  `json:"matched"`
	Replayed int  `json:"replayed"`
	Skipped  int  `json:"skipped"`
	Failed   int  `json:"failed"`
	Capped   bool `json:"capped"`
}

func handleBulkReplay(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req bulkReplayRequest
		if !DecodeBody(w, r, &req) {
			return
		}
		// Refuse an unscoped bulk replay so neither an empty body nor status="all" (the
		// no-status-filter alias) ever redrives the whole namespace.
		statusUnscoped := req.Status == "" || domain.RunStatus(req.Status) == domain.RunStatusAllFilter
		if req.App == "" && req.Workflow == "" && statusUnscoped && req.RunType == "" && req.Since == "" {
			WriteError(w, clientErr("at least one filter (status, since, app, workflow, runType) is required"))
			return
		}
		if err := validateDedupeID(req.DedupeID); err != nil {
			WriteError(w, err)
			return
		}
		if domain.AppReserved(d.Reserved, req.App) {
			WriteError(w, domain.ErrReservedApp)
			return
		}
		if refuseSuspended(w, r, d) {
			return
		}
		res, err := d.Controller.BulkReplay(r.Context(), domain.BulkReplayFilter{
			NamespaceID:  NamespaceOf(r),
			App:          req.App,
			WorkflowName: req.Workflow,
			Status:       domain.RunStatus(req.Status),
			TriggerKind:  parseTriggerKind(req.RunType),
			Since:        parseSince(req.Since),
			FromStep:     req.FromStep,
			DedupeID:     req.DedupeID,
		})
		if err != nil {
			WriteError(w, err)
			return
		}
		if res.Deduped {
			writeDeduped(w)
			return
		}
		WriteJSON(w, http.StatusOK, bulkReplayDTO{
			Matched: res.Matched, Replayed: res.Replayed, Skipped: res.Skipped, Failed: res.Failed, Capped: res.Capped,
		})
	}
}

type bulkCancelRequest struct {
	App      string            `json:"app"`
	Workflow string            `json:"workflow"`
	Status   string            `json:"status"`
	RunType  string            `json:"runType"`
	Tags     map[string]string `json:"tags"`
	Since    string            `json:"since"`
	Reason   string            `json:"reason"`
}

// validateReason bounds a cancel reason as the embedder's route model does.
func validateReason(reason string) error {
	if utf8.RuneCountInString(reason) > domain.MaxReasonLength {
		return clientErr("reason too long")
	}
	if strings.ContainsRune(reason, '\x00') {
		return clientErr("reason must not contain a NUL character")
	}
	return nil
}

type bulkCancelDTO struct {
	Matched   int  `json:"matched"`
	Cancelled int  `json:"cancelled"`
	Skipped   int  `json:"skipped"`
	Failed    int  `json:"failed"`
	Capped    bool `json:"capped"`
}

func handleBulkCancel(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req bulkCancelRequest
		if !DecodeBody(w, r, &req) {
			return
		}
		if err := domain.ValidateTags(req.Tags); err != nil {
			WriteError(w, err)
			return
		}
		if err := validateReason(req.Reason); err != nil {
			WriteError(w, err)
			return
		}
		// Refuse an unscoped bulk cancel so neither an empty body nor status="all" (the
		// no-status-filter alias) ever cancels the whole namespace.
		statusUnscoped := req.Status == "" || domain.RunStatus(req.Status) == domain.RunStatusAllFilter
		if req.App == "" && req.Workflow == "" && statusUnscoped && req.RunType == "" && req.Since == "" && len(req.Tags) == 0 {
			WriteError(w, clientErr("at least one filter (status, since, app, workflow, runType, tags) is required"))
			return
		}
		res, err := d.Controller.BulkCancel(r.Context(), domain.BulkCancelFilter{
			NamespaceID:  NamespaceOf(r),
			App:          req.App,
			WorkflowName: req.Workflow,
			Status:       domain.RunStatus(req.Status),
			TriggerKind:  parseTriggerKind(req.RunType),
			Tags:         req.Tags,
			Since:        parseSince(req.Since),
			Reason:       req.Reason,
		})
		if err != nil {
			WriteError(w, err)
			return
		}
		WriteJSON(w, http.StatusOK, bulkCancelDTO{
			Matched: res.Matched, Cancelled: res.Cancelled, Skipped: res.Skipped, Failed: res.Failed, Capped: res.Capped,
		})
	}
}

// writeRunOrError surfaces a control error, otherwise responds with the current
// DTO of the run identified by id.
func writeRunOrError(d Deps, w http.ResponseWriter, r *http.Request, id string, err error) {
	if err != nil {
		WriteError(w, err)
		return
	}
	run, err := ownedRun(r.Context(), d, id)
	if err != nil {
		WriteError(w, err)
		return
	}
	WriteJSON(w, http.StatusOK, toRunDTO(run))
}

func handleListSteps(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		if _, err := ownedRun(r.Context(), d, id); err != nil {
			WriteError(w, err)
			return
		}
		steps, err := d.Reader.ListSteps(r.Context(), id)
		if err != nil {
			WriteError(w, err)
			return
		}
		out := make([]stepDTO, 0, len(steps))
		for _, st := range steps {
			out = append(out, toStepDTO(st))
		}
		WritePage(w, out, "")
	}
}
