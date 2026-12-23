package httpserver

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
)

type eventLogReader struct {
	fakeControl
	events    []domain.EventRecord
	eventsIn  domain.ListEventsOptions
	logs      []domain.RunLogRecord
	logsIn    domain.ListRunLogsBeforeOptions
	getEvents map[string]domain.EventRecord
	frames    []domain.TimelineFrame
	framesIn  domain.ListRunTransitionsBeforeOptions
}

func (r *eventLogReader) ListRunTransitionsNewestFirst(_ context.Context, opts domain.ListRunTransitionsBeforeOptions) ([]domain.TimelineFrame, error) {
	r.framesIn = opts
	return limitedTo(r.frames, opts.Limit), nil
}

func (r *eventLogReader) ListEvents(_ context.Context, opts domain.ListEventsOptions) ([]domain.EventRecord, error) {
	r.eventsIn = opts
	return limitedTo(r.events, opts.Limit), nil
}

func (r *eventLogReader) GetEvent(_ context.Context, id string) (domain.EventRecord, error) {
	e, ok := r.getEvents[id]
	if !ok {
		return domain.EventRecord{}, domain.ErrEventNotFound
	}
	return e, nil
}

func (r *eventLogReader) ListRunLogsNewestFirst(_ context.Context, opts domain.ListRunLogsBeforeOptions) ([]domain.RunLogRecord, error) {
	r.logsIn = opts
	return limitedTo(r.logs, opts.Limit), nil
}

func limitedTo[T any](rows []T, limit int) []T {
	if limit > 0 && limit < len(rows) {
		return rows[:limit]
	}
	return rows
}

type listAnswer[T any] struct {
	status int
	code   string
	data   []T
	next   *string
}

func getList[T any](t *testing.T, r Reader, path string) listAnswer[T] {
	t.Helper()
	rec := httptest.NewRecorder()
	testRoutes(Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{}, Reader: r}).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
	var page struct {
		Data       []T     `json:"data"`
		NextCursor *string `json:"nextCursor"`
		Code       string  `json:"code"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &page); err != nil {
		t.Fatalf("GET %s = %d %s: %v", path, rec.Code, rec.Body, err)
	}
	return listAnswer[T]{status: rec.Code, code: page.Code, data: page.Data, next: page.NextCursor}
}

type eventView struct {
	ID         string          `json:"id"`
	Name       string          `json:"name"`
	App        string          `json:"app"`
	Source     string          `json:"source"`
	Data       json.RawMessage `json:"data"`
	ReceivedAt string          `json:"receivedAt"`
	Woke       int             `json:"woke"`
	Triggered  []struct {
		Workflow string `json:"workflow"`
		RunID    string `json:"runId"`
		Skipped  bool   `json:"skipped"`
	} `json:"triggered"`
}

var receivedAt = time.Date(2026, 11, 1, 9, 0, 0, 0, time.UTC)

func threeEvents() []domain.EventRecord {
	return []domain.EventRecord{
		{ID: "e3", Name: "order.paid", NamespaceID: domain.DefaultNamespaceID, App: "web", Source: domain.EventSourceAPI, Data: json.RawMessage(`{"id":3}`), ReceivedAt: receivedAt.Add(2 * time.Second), Woke: 1,
			Triggered: []domain.TriggerOutcome{{Workflow: "fulfil", App: "web", RunID: "run-9"}, {Workflow: "audit", Skipped: true}}},
		{ID: "e2", Name: "order.paid", NamespaceID: domain.DefaultNamespaceID, Source: domain.EventSourceAPI, ReceivedAt: receivedAt.Add(time.Second)},
		{ID: "e1", Name: "order.paid", NamespaceID: domain.DefaultNamespaceID, Source: domain.EventSourceAPI, ReceivedAt: receivedAt},
	}
}

func TestListEventsAnswersAPageWithTheRunsEachStarted(t *testing.T) {
	r := &eventLogReader{events: threeEvents()}
	page := getList[eventView](t, r, "/events?limit=2")
	if page.status != http.StatusOK || len(page.data) != 2 || page.next == nil {
		t.Fatalf("first page = %d %+v next %v", page.status, page.data, page.next)
	}
	first := page.data[0]
	fields := first.ID == "e3" && first.Name == "order.paid" && first.App == "web" && first.Source == "api" && first.Woke == 1
	if !fields || string(first.Data) != `{"id":3}` || first.ReceivedAt != "2026-11-01T09:00:02Z" {
		t.Fatalf("event = %+v", first)
	}
	if len(first.Triggered) != 2 || first.Triggered[0].RunID != "run-9" || !first.Triggered[1].Skipped {
		t.Fatalf("triggered = %+v, want the run id and the skip", first.Triggered)
	}
	if r.eventsIn.Limit != 3 || r.eventsIn.NamespaceID != domain.DefaultNamespaceID || r.eventsIn.After != nil {
		t.Fatalf("first page read %+v, want limit+1 in the namespace with no cursor", r.eventsIn)
	}

	r.events = threeEvents()[2:]
	rest := getList[eventView](t, r, "/events?limit=2&cursor="+url.QueryEscape(*page.next))
	if rest.status != http.StatusOK || len(rest.data) != 1 || rest.next != nil {
		t.Fatalf("last page = %d %+v next %v", rest.status, rest.data, rest.next)
	}
	want := domain.EventCursor{ReceivedAt: receivedAt.Add(time.Second), ID: "e2"}
	if r.eventsIn.After == nil || *r.eventsIn.After != want {
		t.Fatalf("cursor read as %+v, want %+v", r.eventsIn.After, want)
	}
}

func TestListEventsThreadsItsFilters(t *testing.T) {
	r := &eventLogReader{}
	path := "/events?name=order.paid&app=web&source=webhook&since=2026-11-01T09:00:00Z&until=2026-11-01T10:00:00.5Z"
	if page := getList[eventView](t, r, path); page.status != http.StatusOK || page.data == nil {
		t.Fatalf("GET %s = %d %+v", path, page.status, page.data)
	}
	in := r.eventsIn
	if in.Name != "order.paid" || in.App != "web" || in.Source != domain.EventSourceWebhook {
		t.Fatalf("filters = %+v", in)
	}
	if !in.Since.Equal(receivedAt) || !in.Until.Equal(receivedAt.Add(time.Hour+500*time.Millisecond)) {
		t.Fatalf("range = %v .. %v", in.Since, in.Until)
	}
}

func TestListEventsRefusesWhatItCannotRead(t *testing.T) {
	cases := map[string]string{
		"/events?source=carrier-pigeon": codeBadRequest,
		"/events?since=yesterday":       codeBadRequest,
		"/events?until=2026-11-01":      codeBadRequest,
		"/events?cursor=not-ours":       codeCursorInvalid,
	}
	for path, code := range cases {
		page := getList[eventView](t, &eventLogReader{}, path)
		if page.status != http.StatusBadRequest || page.code != code {
			t.Errorf("GET %s = %d %q, want 400 %s", path, page.status, page.code, code)
		}
	}
}

func TestGetEventAnswersOnlyTheNamespacesOwn(t *testing.T) {
	own := threeEvents()[0]
	other := domain.EventRecord{ID: "x1", Name: "order.paid", NamespaceID: "ns_other", Source: domain.EventSourceAPI, ReceivedAt: receivedAt}
	r := &eventLogReader{getEvents: map[string]domain.EventRecord{own.ID: own, other.ID: other}}
	for id, want := range map[string]int{"e3": http.StatusOK, "x1": http.StatusNotFound, "nope": http.StatusNotFound} {
		rec := httptest.NewRecorder()
		testRoutes(Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{}, Reader: r}).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/events/"+id, nil))
		if rec.Code != want {
			t.Errorf("GET /events/%s = %d %s, want %d", id, rec.Code, rec.Body, want)
		}
	}
	rec := httptest.NewRecorder()
	testRoutes(Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{}, Reader: r}).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/events/e3", nil))
	var got eventView
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil || got.ID != "e3" || len(got.Triggered) != 2 {
		t.Fatalf("event = %s", rec.Body)
	}
}

type logView struct {
	Seq     int64  `json:"seq"`
	Ts      string `json:"ts"`
	Level   string `json:"level"`
	Message string `json:"message"`
	Scope   string `json:"scope"`
	Attempt int    `json:"attempt"`
}

func TestRunLogsAnswerNewestFirstPages(t *testing.T) {
	r := &eventLogReader{
		fakeControl: fakeControl{run: domain.Run{ID: "run-1", NamespaceID: domain.DefaultNamespaceID}},
		logs: []domain.RunLogRecord{
			{Seq: 9, Ts: receivedAt, Level: "info", Message: "three", Scope: "@root", Attempt: 1},
			{Seq: 7, Ts: receivedAt, Level: "warn", Message: "two", Scope: "charge", Attempt: 2},
			{Seq: 4, Ts: receivedAt, Level: "info", Message: "one", Scope: "@root", Attempt: 1},
		},
	}
	page := getList[logView](t, r, "/runs/run-1/logs?limit=2")
	if page.status != http.StatusOK || len(page.data) != 2 || page.next == nil {
		t.Fatalf("first page = %d %+v next %v", page.status, page.data, page.next)
	}
	if got := page.data[1]; got.Seq != 7 || got.Level != "warn" || got.Message != "two" || got.Scope != "charge" || got.Attempt != 2 || got.Ts != "2026-11-01T09:00:00Z" {
		t.Fatalf("log = %+v", got)
	}
	if r.logsIn.RunID != "run-1" || r.logsIn.Limit != 3 || r.logsIn.Before != 0 {
		t.Fatalf("first page read %+v", r.logsIn)
	}
	r.logs = r.logs[2:]
	rest := getList[logView](t, r, "/runs/run-1/logs?limit=2&cursor="+url.QueryEscape(*page.next))
	if rest.status != http.StatusOK || len(rest.data) != 1 || rest.next != nil || r.logsIn.Before != 7 {
		t.Fatalf("last page = %d %+v next %v read %+v", rest.status, rest.data, rest.next, r.logsIn)
	}
}

func TestRunLogsRefuseAnotherNamespacesRunAndAForeignCursor(t *testing.T) {
	other := &eventLogReader{fakeControl: fakeControl{run: domain.Run{ID: "run-1", NamespaceID: "ns_other"}}}
	if page := getList[logView](t, other, "/runs/run-1/logs"); page.status != http.StatusNotFound || page.code != codeWorkflowRunNotFound {
		t.Fatalf("another namespace's logs = %d %q, want 404", page.status, page.code)
	}
	own := &eventLogReader{fakeControl: fakeControl{run: domain.Run{ID: "run-1", NamespaceID: domain.DefaultNamespaceID}}}
	for _, cursor := range []string{"not-ours", encodeRaw([]byte(`{"s":0}`)), encodeRaw([]byte(`{"s":-3}`))} {
		if page := getList[logView](t, own, "/runs/run-1/logs?cursor="+cursor); page.status != http.StatusBadRequest || page.code != codeCursorInvalid {
			t.Errorf("cursor %s = %d %q, want 400 %s", cursor, page.status, page.code, codeCursorInvalid)
		}
	}
}

type transitionView struct {
	Kind    string `json:"kind"`
	Seq     int64  `json:"seq"`
	Ts      string `json:"ts"`
	RunID   string `json:"runId"`
	Status  string `json:"status"`
	Name    string `json:"name"`
	Attempt int    `json:"attempt"`
}

func TestRunTransitionsAnswerNewestFirstPagesOfStreamFrames(t *testing.T) {
	r := &eventLogReader{
		fakeControl: fakeControl{run: domain.Run{ID: "run-1", NamespaceID: domain.DefaultNamespaceID}},
		frames: []domain.TimelineFrame{
			{Seq: 9, Ts: receivedAt, Kind: domain.TimelineKindRunStatus, Payload: json.RawMessage(`{"status":"failed"}`)},
			{Seq: 7, Ts: receivedAt, Kind: domain.TimelineKindStepStatus, Payload: json.RawMessage(`{"name":"charge","status":"failed","attempt":3}`)},
			{Seq: 4, Ts: receivedAt, Kind: domain.TimelineKindRunStatus, Payload: json.RawMessage(`{"status":"running"}`)},
		},
	}
	page := getList[transitionView](t, r, "/runs/run-1/transitions?limit=2")
	if page.status != http.StatusOK || len(page.data) != 2 || page.next == nil {
		t.Fatalf("first page = %d %+v next %v", page.status, page.data, page.next)
	}
	want := transitionView{Kind: "step_status", Seq: 7, Ts: "2026-11-01T09:00:00Z", RunID: "run-1", Status: "failed", Name: "charge", Attempt: 3}
	if got := page.data[1]; got != want {
		t.Fatalf("frame = %+v, want %+v", got, want)
	}
	if r.framesIn.RunID != "run-1" || r.framesIn.Limit != 3 || r.framesIn.Before != 0 {
		t.Fatalf("first page read %+v", r.framesIn)
	}
	r.frames = r.frames[2:]
	rest := getList[transitionView](t, r, "/runs/run-1/transitions?limit=2&cursor="+url.QueryEscape(*page.next))
	if rest.status != http.StatusOK || len(rest.data) != 1 || rest.next != nil || r.framesIn.Before != 7 {
		t.Fatalf("last page = %d %+v next %v read %+v", rest.status, rest.data, rest.next, r.framesIn)
	}
}

func TestRunTransitionsRefuseAnotherNamespacesRunAndAForeignCursor(t *testing.T) {
	other := &eventLogReader{fakeControl: fakeControl{run: domain.Run{ID: "run-1", NamespaceID: "ns_other"}}}
	if page := getList[transitionView](t, other, "/runs/run-1/transitions"); page.status != http.StatusNotFound || page.code != codeWorkflowRunNotFound {
		t.Fatalf("another namespace's transitions = %d %q, want 404", page.status, page.code)
	}
	own := &eventLogReader{fakeControl: fakeControl{run: domain.Run{ID: "run-1", NamespaceID: domain.DefaultNamespaceID}}}
	if page := getList[transitionView](t, own, "/runs/run-1/transitions?cursor=not-ours"); page.status != http.StatusBadRequest || page.code != codeCursorInvalid {
		t.Fatalf("a foreign cursor = %d %q, want 400 %s", page.status, page.code, codeCursorInvalid)
	}
}

func TestRunTransitionsLogAFrameTheyCannotRenderAndAnswerTheRest(t *testing.T) {
	var logged bytes.Buffer
	r := &eventLogReader{
		fakeControl: fakeControl{run: domain.Run{ID: "run-1", NamespaceID: domain.DefaultNamespaceID}},
		frames: []domain.TimelineFrame{
			{Seq: 5, Ts: receivedAt, Kind: domain.TimelineKindRunStatus, Payload: json.RawMessage(`{"status":"running"}`)},
			{Seq: 3, Ts: receivedAt, Kind: domain.TimelineKindStepStatus, Payload: json.RawMessage(`not json`)},
		},
	}
	rec := httptest.NewRecorder()
	d := Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{}, Reader: r, Log: slog.New(slog.NewJSONHandler(&logged, nil))}
	testRoutes(d).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/runs/run-1/transitions", nil))
	var page struct {
		Data []transitionView `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &page); err != nil || rec.Code != http.StatusOK || len(page.Data) != 1 {
		t.Fatalf("transitions = %d %s: %v", rec.Code, rec.Body, err)
	}
	var line struct {
		Msg   string `json:"msg"`
		RunID string `json:"runId"`
		Seq   int64  `json:"seq"`
	}
	if err := json.Unmarshal(logged.Bytes(), &line); err != nil || line.RunID != "run-1" || line.Seq != 3 {
		t.Fatalf("logged %q: %v", logged.String(), err)
	}
}
