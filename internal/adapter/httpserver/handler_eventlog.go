package httpserver

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"net/url"
	"time"

	"github.com/anbturki/durarun/domain"
)

type eventLogDTO struct {
	ID         string          `json:"id"`
	Name       string          `json:"name"`
	App        string          `json:"app,omitempty"`
	Runner     string          `json:"runner,omitempty"`
	Source     string          `json:"source"`
	Data       json.RawMessage `json:"data,omitempty"`
	ReceivedAt string          `json:"receivedAt"`
	Woke       int             `json:"woke"`
	Triggered  []triggeredDTO  `json:"triggered"`
}

func toEventLogDTO(e domain.EventRecord) eventLogDTO {
	return eventLogDTO{
		ID: e.ID, Name: e.Name, App: e.App, Runner: e.Runner, Source: string(e.Source), Data: e.Data,
		ReceivedAt: isoOrEmpty(&e.ReceivedAt), Woke: e.Woke, Triggered: toTriggeredDTOs(e.Triggered),
	}
}

type runLogDTO struct {
	Seq     int64           `json:"seq"`
	Ts      string          `json:"ts"`
	Level   string          `json:"level"`
	Message string          `json:"message"`
	Fields  json.RawMessage `json:"fields,omitempty"`
	Scope   string          `json:"scope"`
	Attempt int             `json:"attempt"`
}

func toRunLogDTO(l domain.RunLogRecord) runLogDTO {
	return runLogDTO{
		Seq: l.Seq, Ts: isoOrEmpty(&l.Ts), Level: l.Level, Message: l.Message, Fields: l.Fields, Scope: l.Scope, Attempt: l.Attempt,
	}
}

func handleListEvents(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		opts, err := listEventsOptionsFrom(r)
		if err != nil {
			WriteError(w, err)
			return
		}
		limit := ParseLimit(r.URL.Query().Get("limit"))
		opts.Limit = limit + 1
		events, err := d.Reader.ListEvents(r.Context(), opts)
		if err != nil {
			WriteError(w, err)
			return
		}
		next := ""
		if len(events) > limit {
			events = events[:limit]
			last := events[len(events)-1]
			next = encodeKeyset(keyset{At: last.ReceivedAt, ID: last.ID})
		}
		out := make([]eventLogDTO, 0, len(events))
		for _, e := range events {
			out = append(out, toEventLogDTO(e))
		}
		WritePage(w, out, next)
	}
}

func listEventsOptionsFrom(r *http.Request) (domain.ListEventsOptions, error) {
	q := r.URL.Query()
	source := domain.EventSource(q.Get("source"))
	if source != "" && !source.Valid() {
		return domain.ListEventsOptions{}, clientErr("source is not one of the event sources")
	}
	since, err := instantParam(q, "since")
	if err != nil {
		return domain.ListEventsOptions{}, err
	}
	until, err := instantParam(q, "until")
	if err != nil {
		return domain.ListEventsOptions{}, err
	}
	after, err := decodeKeyset(q.Get("cursor"))
	if err != nil {
		return domain.ListEventsOptions{}, err
	}
	opts := domain.ListEventsOptions{
		NamespaceID: NamespaceOf(r), App: q.Get("app"), Name: q.Get("name"), Source: source, Since: since, Until: until,
	}
	if after != nil {
		opts.After = &domain.EventCursor{ReceivedAt: after.At, ID: after.ID}
	}
	return opts, nil
}

// instantParam reads an optional RFC 3339 query instant; anything else is refused.
func instantParam(q url.Values, name string) (time.Time, error) {
	raw := q.Get(name)
	if raw == "" {
		return time.Time{}, nil
	}
	t, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		return time.Time{}, clientErr(name + " is not an RFC 3339 instant")
	}
	return t, nil
}

func handleGetEvent(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		e, err := ownedEvent(r.Context(), d, r.PathValue("id"))
		if err != nil {
			WriteError(w, err)
			return
		}
		WriteJSON(w, http.StatusOK, toEventLogDTO(e))
	}
}

// logCursor is the opaque position in a run's newest-first log: the last line's seq.
type logCursor struct {
	Seq int64 `json:"s"`
}

func decodeLogCursor(cursor string) (int64, error) {
	if cursor == "" {
		return 0, nil
	}
	var c logCursor
	if !DecodeCursor(cursor, &c) || c.Seq <= 0 {
		return 0, ErrCursorInvalid
	}
	return c.Seq, nil
}

func encodeLogCursor(seq int64) string {
	raw, _ := json.Marshal(logCursor{Seq: seq})
	return encodeRaw(raw)
}

func handleListRunLogs(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		if _, err := ownedRun(r.Context(), d, id); err != nil {
			WriteError(w, err)
			return
		}
		q := r.URL.Query()
		before, err := decodeLogCursor(q.Get("cursor"))
		if err != nil {
			WriteError(w, err)
			return
		}
		limit := ParseLimit(q.Get("limit"))
		logs, err := d.Reader.ListRunLogsNewestFirst(r.Context(), domain.ListRunLogsBeforeOptions{RunID: id, Before: before, Limit: limit + 1})
		if err != nil {
			WriteError(w, err)
			return
		}
		next := ""
		if len(logs) > limit {
			logs = logs[:limit]
			next = encodeLogCursor(logs[len(logs)-1].Seq)
		}
		out := make([]runLogDTO, 0, len(logs))
		for _, l := range logs {
			out = append(out, toRunLogDTO(l))
		}
		WritePage(w, out, next)
	}
}

// handleListRunTransitions pages one run's run_status and step_status frames newest
// first, each the object the run stream sends for it: the list form of the stream, for
// a reader that wants what happened so far rather than a tail that stays open.
func handleListRunTransitions(d Deps) http.HandlerFunc {
	log := d.Log
	if log == nil {
		log = slog.Default()
	}
	return func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		if _, err := ownedRun(r.Context(), d, id); err != nil {
			WriteError(w, err)
			return
		}
		q := r.URL.Query()
		before, err := decodeLogCursor(q.Get("cursor"))
		if err != nil {
			WriteError(w, err)
			return
		}
		limit := ParseLimit(q.Get("limit"))
		frames, err := d.Reader.ListRunTransitionsNewestFirst(r.Context(), domain.ListRunTransitionsBeforeOptions{RunID: id, Before: before, Limit: limit + 1})
		if err != nil {
			WriteError(w, err)
			return
		}
		next := ""
		if len(frames) > limit {
			frames = frames[:limit]
			next = encodeLogCursor(frames[len(frames)-1].Seq)
		}
		out := make([]json.RawMessage, 0, len(frames))
		for _, f := range frames {
			data, err := timelineFrameJSON(id, f)
			if err != nil {
				log.Warn("run transition frame skipped: payload unreadable", "runId", id, "seq", f.Seq, "err", err)
				continue
			}
			out = append(out, data)
		}
		WritePage(w, out, next)
	}
}
