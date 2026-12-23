package httpserver

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/adapter/telemetrybus"
)

// streamReader maps run-status frames and per-run attributes so the filtered stream can be
// exercised end to end: ListNamespaceTimeline feeds the tail, GetRun resolves app/workflow/
// tags for the predicate. It embeds fakeControl for the rest of the Reader surface.
type streamReader struct {
	*fakeControl
	frames []domain.NamespaceTimelineFrame
	runs   map[string]domain.Run
}

// ListNamespaceTimeline honors opts.Kinds (empty defaults to run_status), mirroring the store
// so the handler's kind opt-in is exercised end to end. It is a pure filter over the fixture
// frames - no shared mutable state - so the pump goroutine can call it concurrently.
func (s *streamReader) ListNamespaceTimeline(_ context.Context, opts domain.ListNamespaceTimelineOptions) ([]domain.NamespaceTimelineFrame, error) {
	kinds := opts.Kinds
	if len(kinds) == 0 {
		kinds = []domain.TimelineKind{domain.TimelineKindRunStatus}
	}
	wanted := map[domain.TimelineKind]bool{}
	for _, k := range kinds {
		wanted[k] = true
	}
	out := make([]domain.NamespaceTimelineFrame, 0, len(s.frames))
	for _, f := range s.frames {
		if wanted[f.Kind] {
			out = append(out, f)
		}
	}
	return out, nil
}

func (s *streamReader) GetRun(_ context.Context, id string) (domain.Run, error) {
	if r, ok := s.runs[id]; ok {
		return r, nil
	}
	return domain.Run{}, domain.ErrRunNotFound
}

func statusFrame(runID, status string) domain.NamespaceTimelineFrame {
	payload, _ := json.Marshal(domain.RunStatusPayload{Status: status})
	return domain.NamespaceTimelineFrame{
		RunID: runID, Seq: 1, Ts: time.Now(), Kind: domain.TimelineKindRunStatus, Payload: payload,
	}
}

func fixtureStreamReader() *streamReader {
	return &streamReader{
		fakeControl: &fakeControl{},
		frames: []domain.NamespaceTimelineFrame{
			statusFrame("r1", string(domain.RunRunning)),
			statusFrame("r2", string(domain.RunSucceeded)),
			statusFrame("r3", string(domain.RunRunning)),
		},
		runs: map[string]domain.Run{
			"r1": {App: "billing", WorkflowName: "charge", Tags: map[string]string{"tenant": "acme", "tier": "pro"}},
			"r2": {App: "billing", WorkflowName: "refund", Tags: map[string]string{"tenant": "acme", "tier": "free"}},
			"r3": {App: "crm", WorkflowName: "sync", Tags: map[string]string{"tenant": "globex", "tier": "pro"}},
		},
	}
}

// collectRunIDs opens the filtered stream with the given query and returns the distinct run
// ids delivered within a short window. Frames repeat each poll but are deduped per (run,seq)
// on the connection, so each matching run appears once; a fixed window is enough to observe
// the full matching set (and, by omission, that non-matching runs never arrive).
func collectRunIDs(t *testing.T, query string) []string {
	t.Helper()
	d := Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{},
		Reader:     fixtureStreamReader(),
		StreamPoll: 15 * time.Millisecond,
		Log:        slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	srv := httptest.NewServer(testRoutes(d))
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/transitions?"+query, nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("connect stream: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()

	seen := map[string]struct{}{}
	r := bufio.NewReader(resp.Body)
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			break // window elapsed (context cancel) or EOF
		}
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		var frame struct {
			RunID string `json:"runId"`
		}
		if json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &frame) == nil && frame.RunID != "" {
			seen[frame.RunID] = struct{}{}
		}
	}
	out := make([]string, 0, len(seen))
	for id := range seen {
		out = append(out, id)
	}
	sort.Strings(out)
	return out
}

func assertRunIDs(t *testing.T, got, want []string) {
	t.Helper()
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("delivered runs = %v, want %v", got, want)
	}
}

func TestFilteredStreamByApp(t *testing.T) {
	assertRunIDs(t, collectRunIDs(t, "app=billing"), []string{"r1", "r2"})
}

func TestFilteredStreamByWorkflow(t *testing.T) {
	assertRunIDs(t, collectRunIDs(t, "workflow=charge"), []string{"r1"})
}

func TestFilteredStreamByStatus(t *testing.T) {
	assertRunIDs(t, collectRunIDs(t, "status=running"), []string{"r1", "r3"})
}

func TestFilteredStreamByTagsAND(t *testing.T) {
	// tenant=acme alone matches r1 and r2; adding tier=pro must narrow to r1 only.
	assertRunIDs(t, collectRunIDs(t, "tag.tenant=acme&tag.tier=pro"), []string{"r1"})
}

func TestFilteredStreamNoFilterIsFirehose(t *testing.T) {
	assertRunIDs(t, collectRunIDs(t, ""), []string{"r1", "r2", "r3"})
}

func stepFrame(runID, name, status string, seq int64) domain.NamespaceTimelineFrame {
	payload, _ := json.Marshal(domain.StepStatusPayload{Name: name, Status: status, Attempt: 1})
	return domain.NamespaceTimelineFrame{
		RunID: runID, Seq: seq, Ts: time.Now(), Kind: domain.TimelineKindStepStatus, Payload: payload,
	}
}

// transitionStreamReader carries interleaved run_status and step_status frames so the
// namespace-wide transition stream can be exercised through the handler.
func transitionStreamReader() *streamReader {
	return &streamReader{
		fakeControl: &fakeControl{},
		frames: []domain.NamespaceTimelineFrame{
			statusFrame("r1", string(domain.RunRunning)),
			stepFrame("r1", "charge", string(domain.StepRunning), 2),
			stepFrame("r1", "charge", string(domain.StepSucceeded), 3),
		},
		runs: map[string]domain.Run{
			"r1": {App: "billing", WorkflowName: "charge"},
		},
	}
}

// collectFrameKinds opens the namespace stream with the given reader + query and returns the
// distinct "<kind>:<seq>" tokens delivered within a short window (deduped, since each poll
// re-scans the fixture).
func collectFrameKinds(t *testing.T, reader *streamReader, query string, maxLookback time.Duration) []string {
	t.Helper()
	d := Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{},
		Reader:                reader,
		StreamPoll:            15 * time.Millisecond,
		Log:                   slog.New(slog.NewTextHandler(io.Discard, nil)),
		TransitionMaxLookback: maxLookback,
	}
	srv := httptest.NewServer(testRoutes(d))
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/transitions?"+query, nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("connect stream: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()

	seen := map[string]struct{}{}
	r := bufio.NewReader(resp.Body)
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			break
		}
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		var frame struct {
			Kind string `json:"kind"`
			Seq  int64  `json:"seq"`
		}
		if json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &frame) == nil && frame.Kind != "" {
			seen[frame.Kind+":"+strconv.FormatInt(frame.Seq, 10)] = struct{}{}
		}
	}
	out := make([]string, 0, len(seen))
	for k := range seen {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func TestNamespaceStreamDefaultsToRunStatusOnly(t *testing.T) {
	// No kinds param: the step frames must be withheld (unchanged watchAll firehose).
	got := collectFrameKinds(t, transitionStreamReader(), "", 0)
	if len(got) != 1 || got[0] != "run_status:1" {
		t.Fatalf("default stream delivered %v, want only run_status:1", got)
	}
}

func TestNamespaceStreamCarriesStepFramesWhenRequested(t *testing.T) {
	got := collectFrameKinds(t, transitionStreamReader(), "kinds=run_status,step_status", 0)
	want := []string{"run_status:1", "step_status:2", "step_status:3"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("transition stream delivered %v, want %v", got, want)
	}
}

// TestResolveSinceCursor covers the pure clamp decision: within the bound honors the request
// unchanged, older than the bound pulls it forward to the bound and flags clamped, and no
// since at all (the connect-time tail) never clamps.
func TestResolveSinceCursor(t *testing.T) {
	now := time.Date(2026, 8, 6, 12, 0, 0, 0, time.UTC)
	maxLookback := time.Hour

	t.Run("zero since is untouched", func(t *testing.T) {
		got := resolveSinceCursor(time.Time{}, maxLookback, now)
		if got.clamped || !got.effective.IsZero() {
			t.Fatalf("got %+v, want zero-value unclamped cursor", got)
		}
	})

	t.Run("within bound is honored as-is", func(t *testing.T) {
		requested := now.Add(-30 * time.Minute)
		got := resolveSinceCursor(requested, maxLookback, now)
		if got.clamped {
			t.Fatalf("got clamped=true for a since within the bound")
		}
		if !got.effective.Equal(requested) {
			t.Fatalf("effective = %v, want the requested cursor %v unchanged", got.effective, requested)
		}
	})

	t.Run("older than bound is clamped to the floor", func(t *testing.T) {
		requested := now.Add(-2 * time.Hour)
		got := resolveSinceCursor(requested, maxLookback, now)
		if !got.clamped {
			t.Fatalf("got clamped=false for a since 2x older than the max lookback")
		}
		wantFloor := now.Add(-maxLookback)
		if !got.effective.Equal(wantFloor) {
			t.Fatalf("effective = %v, want the bound floor %v", got.effective, wantFloor)
		}
		if !got.requested.Equal(requested) {
			t.Fatalf("requested = %v, want the caller's original cursor %v preserved", got.requested, requested)
		}
	})
}

// firstSSEEvent connects to the namespace stream and returns the event name and raw data of
// the first SSE frame (skipping the ": connected\n\n" preamble), so a test can assert what a
// caller sees before any real timeline frame arrives.
func firstSSEEvent(t *testing.T, reader *streamReader, query string, maxLookback time.Duration) (event string, data []byte) {
	t.Helper()
	d := Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{},
		Reader:                reader,
		StreamPoll:            15 * time.Millisecond,
		Log:                   slog.New(slog.NewTextHandler(io.Discard, nil)),
		TransitionMaxLookback: maxLookback,
	}
	srv := httptest.NewServer(testRoutes(d))
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/transitions?"+query, nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("connect stream: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()

	r := bufio.NewReader(resp.Body)
	var eventLine string
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			t.Fatalf("stream ended before an SSE event arrived")
		}
		line = strings.TrimRight(line, "\n")
		switch {
		case strings.HasPrefix(line, "event: "):
			eventLine = strings.TrimPrefix(line, "event: ")
		case strings.HasPrefix(line, "data: "):
			return eventLine, []byte(strings.TrimPrefix(line, "data: "))
		}
	}
}

// TestNamespaceStreamClampsStaleSinceInsteadOfSilentlyTruncating proves a since older than the
// configured max lookback does not get silently honored: the connection's first SSE event is a
// cursor_clamped notice naming both the caller's requested cursor and the bound-floored one the
// stream actually resumed from, before any timeline frame.
func TestNamespaceStreamClampsStaleSinceInsteadOfSilentlyTruncating(t *testing.T) {
	const staleSince = "2020-01-01T00:00:00Z"
	event, data := firstSSEEvent(t, transitionStreamReader(), "since="+staleSince, 50*time.Millisecond)
	if event != cursorClampedEvent {
		t.Fatalf("first SSE event = %q, want %q", event, cursorClampedEvent)
	}
	var frame cursorClampedFrame
	if err := json.Unmarshal(data, &frame); err != nil {
		t.Fatalf("decode cursor_clamped frame: %v", err)
	}
	if frame.RequestedSince != staleSince {
		t.Errorf("requestedSince = %q, want %q (the caller's original cursor)", frame.RequestedSince, staleSince)
	}
	if frame.MaxLookbackMs != 50 {
		t.Errorf("maxLookbackMs = %d, want 50", frame.MaxLookbackMs)
	}
	effective, err := time.Parse(time.RFC3339Nano, frame.EffectiveSince)
	if err != nil {
		t.Fatalf("parse effectiveSince: %v", err)
	}
	if age := time.Since(effective); age < 0 || age > 2*time.Second {
		t.Errorf("effectiveSince = %v, want ~50ms before connect time (age %v)", effective, age)
	}
}

// TestNamespaceStreamWithinBoundSinceNeverClamps is the negative case: a since inside the
// default (unconfigured) max lookback connects straight into ordinary frames, no clamp notice.
func TestNamespaceStreamWithinBoundSinceNeverClamps(t *testing.T) {
	got := collectFrameKinds(t, transitionStreamReader(), "since="+time.Now().Add(-time.Hour).Format(time.RFC3339), 0)
	for _, tok := range got {
		if strings.HasPrefix(tok, cursorClampedEvent) {
			t.Fatalf("got a cursor_clamped frame for a since well within the default bound: %v", got)
		}
	}
}

func namespaceFrameAt(runID string, seq int64, ts time.Time, status string) domain.NamespaceTimelineFrame {
	payload, _ := json.Marshal(domain.RunStatusPayload{Status: status})
	return domain.NamespaceTimelineFrame{RunID: runID, Seq: seq, Ts: ts, Kind: domain.TimelineKindRunStatus, Payload: payload}
}

// historicalBoundaryReader carries one frame timestamped well before "now" (a catch-up replay
// row) and one timestamped well after (a live/future row, standing in for a frame that lands
// after the stream connects), so TestNamespaceStreamMarksHistoricalUntilLiveBoundary can assert
// the historical flag on each independently of poll timing.
func historicalBoundaryReader() *streamReader {
	now := time.Now()
	return &streamReader{
		fakeControl: &fakeControl{},
		frames: []domain.NamespaceTimelineFrame{
			namespaceFrameAt("r1", 1, now.Add(-time.Hour), string(domain.RunRunning)),
			namespaceFrameAt("r1", 2, now.Add(time.Hour), string(domain.RunSucceeded)),
		},
		runs: map[string]domain.Run{"r1": {App: "billing"}},
	}
}

// collectHistoricalBySeq opens the namespace stream and returns each run_status frame's
// historical flag keyed by seq.
func collectHistoricalBySeq(t *testing.T, reader *streamReader, query string) map[int64]bool {
	t.Helper()
	d := Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{},
		Reader:     reader,
		StreamPoll: 15 * time.Millisecond,
		Log:        slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	srv := httptest.NewServer(testRoutes(d))
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/transitions?"+query, nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("connect stream: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()

	out := map[int64]bool{}
	r := bufio.NewReader(resp.Body)
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			break
		}
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		var frame struct {
			Kind       string `json:"kind"`
			Seq        int64  `json:"seq"`
			Historical *bool  `json:"historical"`
		}
		if json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &frame) != nil {
			continue
		}
		if frame.Kind == string(domain.TimelineKindRunStatus) && frame.Historical != nil {
			out[frame.Seq] = *frame.Historical
		}
	}
	return out
}

// TestNamespaceStreamMarksHistoricalUntilLiveBoundary proves the catch-up/live split: a frame
// timestamped before the connection's live boundary (a resumed replay row) carries
// historical=true, and one timestamped after it (arrived after the stream is live) carries
// historical=false - the per-frame marker a consumer uses to suppress side effects during
// catch-up (see writeNamespaceFrame).
func TestNamespaceStreamMarksHistoricalUntilLiveBoundary(t *testing.T) {
	since := time.Now().Add(-2 * time.Hour).Format(time.RFC3339)
	got := collectHistoricalBySeq(t, historicalBoundaryReader(), "since="+since)
	want := map[int64]bool{1: true, 2: false}
	for seq, wantHistorical := range want {
		gotHistorical, ok := got[seq]
		if !ok {
			t.Fatalf("frame seq=%d never arrived; got %v", seq, got)
		}
		if gotHistorical != wantHistorical {
			t.Errorf("seq=%d historical = %v, want %v", seq, gotHistorical, wantHistorical)
		}
	}
}

func TestParseTimelineKinds(t *testing.T) {
	cases := []struct {
		name  string
		query string
		want  []domain.TimelineKind
	}{
		{"absent defaults to run_status", "", []domain.TimelineKind{domain.TimelineKindRunStatus}},
		{"transition set", "kinds=run_status,step_status", []domain.TimelineKind{domain.TimelineKindRunStatus, domain.TimelineKindStepStatus}},
		{"step only", "kinds=step_status", []domain.TimelineKind{domain.TimelineKindStepStatus}},
		{"log/ai_chunk rejected, falls back", "kinds=log,ai_chunk", []domain.TimelineKind{domain.TimelineKindRunStatus}},
		{"dedupes and drops unknown", "kinds=step_status,step_status,bogus", []domain.TimelineKind{domain.TimelineKindStepStatus}},
	}
	for _, c := range cases {
		r := httptest.NewRequest(http.MethodGet, "/transitions?"+c.query, nil)
		got := parseTimelineKinds(r)
		if len(got) != len(c.want) {
			t.Fatalf("%s: got %v, want %v", c.name, got, c.want)
		}
		for i := range c.want {
			if got[i] != c.want[i] {
				t.Fatalf("%s: got %v, want %v", c.name, got, c.want)
			}
		}
	}
}

func TestRunFrameFilterMatchers(t *testing.T) {
	run := domain.Run{App: "billing", WorkflowName: "charge", Tags: map[string]string{"tenant": "acme", "tier": "pro"}}
	cases := []struct {
		name   string
		filter runFrameFilter
		want   bool
	}{
		{"app match", runFrameFilter{app: "billing"}, true},
		{"app miss", runFrameFilter{app: "crm"}, false},
		{"workflow miss", runFrameFilter{workflow: "refund"}, false},
		{"tags AND match", runFrameFilter{tags: map[string]string{"tenant": "acme", "tier": "pro"}}, true},
		{"tags AND miss on one", runFrameFilter{tags: map[string]string{"tenant": "acme", "tier": "free"}}, false},
	}
	for _, c := range cases {
		if got := c.filter.matchRun(run); got != c.want {
			t.Errorf("%s: matchRun = %v, want %v", c.name, got, c.want)
		}
	}

	f := runFrameFilter{status: domain.RunRunning}
	running, _ := json.Marshal(domain.RunStatusPayload{Status: string(domain.RunRunning)})
	failed, _ := json.Marshal(domain.RunStatusPayload{Status: string(domain.RunFailed)})
	if !f.matchStatus(running) {
		t.Error("status filter should match a running frame")
	}
	if f.matchStatus(failed) {
		t.Error("status filter should reject a failed frame")
	}
}

// TestTelemetryFanoutSlowConsumer proves the backpressure policy the shared stream relies on:
// a stalled subscriber (one that never drains its channel) fills its bounded buffer and drops
// frames, while a healthy subscriber keeps receiving - and PublishTimeline never blocks. One
// slow client can neither block the publisher nor starve another subscriber.
func TestTelemetryFanoutSlowConsumer(t *testing.T) {
	bus := telemetrybus.New()
	slow, cancelSlow := bus.SubscribeTimeline()
	defer cancelSlow()
	healthy, cancelHealthy := bus.SubscribeTimeline()
	defer cancelHealthy()

	// Publish far more than one buffer's worth without draining `slow`. If a full subscriber
	// blocked the publisher, this would deadlock; it must return promptly instead.
	done := make(chan struct{})
	go func() {
		for i := 0; i < 500; i++ {
			bus.PublishTimeline(domain.TelemetryFrame{RunID: "r", Kind: domain.TimelineKindRunStatus})
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("PublishTimeline blocked on a full (slow) subscriber")
	}

	// The healthy subscriber still has frames buffered (was never starved by the slow one).
	select {
	case <-healthy:
	default:
		t.Fatal("healthy subscriber received nothing while a slow subscriber stalled")
	}
	_ = slow
}
