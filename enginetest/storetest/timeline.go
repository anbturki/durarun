package storetest

import (
	"encoding/json"
	"fmt"
	"slices"
	"testing"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/protocol"
)

func runTimelineCases(t *testing.T, newStore NewStore) {
	t.Run("run logs append once per line and are redacted", func(t *testing.T) {
		h := open(t, newStore)
		h.run("run-a")
		lines := []protocol.LogLine{
			{Level: "info", Message: "start", Scope: "@root", Index: 0},
			{Level: "warn", Message: "retrying", Scope: "charge", Index: 0, Fields: json.RawMessage(`{"password":"hunter2","pin":"1234","card":"visa"}`)},
		}
		expectNoErr(t, "append", h.store.AppendRunLogs(h.ctx, "run-a", 1, map[string]int{"charge": 2}, lines))
		expectNoErr(t, "append again", h.store.AppendRunLogs(h.ctx, "run-a", 1, map[string]int{"charge": 2}, lines))
		expectNoErr(t, "append nothing", h.store.AppendRunLogs(h.ctx, "run-a", 1, nil, nil))
		expectNoErr(t, "append to a missing run", h.store.AppendRunLogs(h.ctx, "nope", 1, nil, lines))

		logs := h.logs(domain.ListRunLogsOptions{RunID: "run-a"})
		if len(logs) != 2 {
			t.Fatalf("logs = %+v, want 2 (a replayed line lands once)", logs)
		}
		root, charge := logs[0], logs[1]
		if root.Level != "info" || root.Message != "start" || root.Scope != "@root" || root.Attempt != 1 || !root.Ts.Equal(h.now()) {
			t.Fatalf("root log = %+v", root)
		}
		if charge.Attempt != 2 || charge.Level != "warn" || charge.Seq <= root.Seq {
			t.Fatalf("scoped log = %+v", charge)
		}
		var fields map[string]string
		mustUnmarshal(t, charge.Fields, &fields)
		if fields["password"] == "hunter2" || fields[customRedactKey] == "1234" || fields["card"] != "visa" {
			t.Fatalf("fields = %v, want the built-in and the configured key redacted", fields)
		}

		expectNoErr(t, "retry attempt", h.store.AppendRunLogs(h.ctx, "run-a", 1, map[string]int{"charge": 3}, lines[1:]))
		if logs := h.logs(domain.ListRunLogsOptions{RunID: "run-a"}); len(logs) != 3 || logs[2].Attempt != 3 {
			t.Fatalf("a new attempt's line did not land: %+v", logs)
		}
		after := h.logs(domain.ListRunLogsOptions{RunID: "run-a", From: root.Seq, Limit: 1})
		if len(after) != 1 || after[0].Seq != charge.Seq {
			t.Fatalf("page after the first line = %+v", after)
		}
	})

	t.Run("run logs read newest first before a sequence", func(t *testing.T) {
		h := open(t, newStore)
		h.run("run-a")
		h.run("run-b")
		h.startStep(domain.StartStepInput{RunID: "run-a", Name: "a"})
		lines := []protocol.LogLine{
			{Level: "info", Message: "one", Scope: "@root", Index: 0},
			{Level: "info", Message: "two", Scope: "@root", Index: 1},
			{Level: "info", Message: "three", Scope: "@root", Index: 2},
		}
		expectNoErr(t, "append", h.store.AppendRunLogs(h.ctx, "run-a", 1, nil, lines))
		expectNoErr(t, "append other run", h.store.AppendRunLogs(h.ctx, "run-b", 1, nil, lines[:1]))

		newest := h.newestLogs(domain.ListRunLogsBeforeOptions{RunID: "run-a"})
		if got := logMessages(newest); !slices.Equal(got, []string{"three", "two", "one"}) {
			t.Fatalf("newest first = %v, want three, two, one: only log rows of this run", got)
		}
		page := h.newestLogs(domain.ListRunLogsBeforeOptions{RunID: "run-a", Limit: 2})
		if got := logMessages(page); !slices.Equal(got, []string{"three", "two"}) {
			t.Fatalf("first page = %v", got)
		}
		rest := h.newestLogs(domain.ListRunLogsBeforeOptions{RunID: "run-a", Before: page[1].Seq, Limit: 2})
		if got := logMessages(rest); !slices.Equal(got, []string{"one"}) {
			t.Fatalf("page before %d = %v, want one", page[1].Seq, got)
		}
		if missing := h.newestLogs(domain.ListRunLogsBeforeOptions{RunID: "nope"}); len(missing) != 0 {
			t.Fatalf("a missing run's logs = %+v", missing)
		}
	})

	t.Run("the run timeline pages by sequence", func(t *testing.T) {
		h := open(t, newStore)
		h.run("run-a")
		h.startStep(domain.StartStepInput{RunID: "run-a", Name: "a"})
		expectNoErr(t, "running", h.store.UpdateRunStatus(h.ctx, "run-a", domain.RunRunning))
		expectNoErr(t, "log", h.store.AppendRunLogs(h.ctx, "run-a", 1, nil, []protocol.LogLine{{Level: "info", Message: "m", Scope: "@root"}}))
		frames := h.timeline("run-a")
		kinds := make([]domain.TimelineKind, len(frames))
		for i, f := range frames {
			kinds[i] = f.Kind
		}
		if !slices.Equal(kinds, []domain.TimelineKind{domain.TimelineKindStepStatus, domain.TimelineKindRunStatus, domain.TimelineKindLog}) {
			t.Fatalf("kinds = %v", kinds)
		}
		if !frames[0].Ts.Equal(h.now()) {
			t.Fatalf("frame ts = %v", frames[0].Ts)
		}
		page, err := h.store.ListRunTimeline(h.ctx, domain.ListRunTimelineOptions{RunID: "run-a", From: frames[0].Seq, Limit: 1})
		if err != nil || len(page) != 1 || page[0].Seq != frames[1].Seq {
			t.Fatalf("page = %+v, %v", page, err)
		}
		if missing := h.timeline("nope"); len(missing) != 0 {
			t.Fatalf("a missing run has frames: %+v", missing)
		}
	})

	t.Run("run transitions read newest first, without logs, before a sequence", func(t *testing.T) {
		h := open(t, newStore)
		h.run("run-a")
		h.run("run-b")
		h.startStep(domain.StartStepInput{RunID: "run-a", Name: "a"})
		expectNoErr(t, "running", h.store.UpdateRunStatus(h.ctx, "run-a", domain.RunRunning))
		expectNoErr(t, "log", h.store.AppendRunLogs(h.ctx, "run-a", 1, nil, []protocol.LogLine{{Level: "info", Message: "m", Scope: "@root"}}))
		expectNoErr(t, "waiting", h.store.UpdateRunStatus(h.ctx, "run-a", domain.RunWaiting))
		expectNoErr(t, "other run", h.store.UpdateRunStatus(h.ctx, "run-b", domain.RunRunning))

		newest := h.newestTransitions(domain.ListRunTransitionsBeforeOptions{RunID: "run-a"})
		want := []domain.TimelineKind{domain.TimelineKindRunStatus, domain.TimelineKindRunStatus, domain.TimelineKindStepStatus}
		if got := timelineKinds(newest); !slices.Equal(got, want) {
			t.Fatalf("newest first = %v, want %v: this run's transitions only", got, want)
		}
		if newest[0].Seq <= newest[1].Seq || newest[1].Seq <= newest[2].Seq {
			t.Fatalf("seqs not descending: %+v", newest)
		}
		page := h.newestTransitions(domain.ListRunTransitionsBeforeOptions{RunID: "run-a", Limit: 2})
		rest := h.newestTransitions(domain.ListRunTransitionsBeforeOptions{RunID: "run-a", Before: page[1].Seq, Limit: 2})
		if len(page) != 2 || len(rest) != 1 || rest[0].Seq != newest[2].Seq {
			t.Fatalf("pages = %+v then %+v", page, rest)
		}
		if missing := h.newestTransitions(domain.ListRunTransitionsBeforeOptions{RunID: "nope"}); len(missing) != 0 {
			t.Fatalf("a missing run's transitions = %+v", missing)
		}
	})

	t.Run("the namespace timeline tails transitions since an instant", func(t *testing.T) {
		h := open(t, newStore)
		h.createRun(domain.CreateRunInput{ID: "run-b"})
		h.createRun(domain.CreateRunInput{ID: "run-a"})
		h.createRun(domain.CreateRunInput{ID: "foreign", NamespaceID: nsB})
		expectNoErr(t, "early", h.store.UpdateRunStatus(h.ctx, "run-a", domain.RunRunning))
		since := h.advance(tick)
		for _, id := range []string{"run-b", "run-a", "foreign"} {
			expectNoErr(t, "wait "+id, h.store.UpdateRunStatus(h.ctx, id, domain.RunWaiting))
		}
		h.startStep(domain.StartStepInput{RunID: "run-a", Name: "s"})
		expectNoErr(t, "log", h.store.AppendRunLogs(h.ctx, "run-a", 1, nil, []protocol.LogLine{{Level: "info", Message: "m", Scope: "@root"}}))

		frames := h.namespaceTimeline(domain.ListNamespaceTimelineOptions{NamespaceID: nsA, Since: since})
		if got := frameKeys(frames); !slices.Equal(got, []string{"run-a/2/run_status", "run-b/1/run_status"}) {
			t.Fatalf("run-status frames = %v", got)
		}
		transitions := h.namespaceTimeline(domain.ListNamespaceTimelineOptions{NamespaceID: nsA, Since: since, Kinds: domain.TransitionTimelineKinds})
		if got := frameKeys(transitions); !slices.Equal(got, []string{"run-a/2/run_status", "run-a/3/step_status", "run-b/1/run_status"}) {
			t.Fatalf("transition frames = %v", got)
		}
		limited := h.namespaceTimeline(domain.ListNamespaceTimelineOptions{NamespaceID: nsA, Limit: 1})
		if got := frameKeys(limited); !slices.Equal(got, []string{"run-a/1/run_status"}) {
			t.Fatalf("first frame = %v", got)
		}
		var p domain.RunStatusPayload
		mustUnmarshal(t, frames[0].Payload, &p)
		if p.Status != string(domain.RunWaiting) || !frames[0].Ts.Equal(since) {
			t.Fatalf("frame = %+v / %+v", frames[0], p)
		}
	})
}

func (h *harness) logs(opts domain.ListRunLogsOptions) []domain.RunLogRecord {
	h.t.Helper()
	logs, err := h.store.ListRunLogs(h.ctx, opts)
	expectNoErr(h.t, "list logs", err)
	return logs
}

func (h *harness) namespaceTimeline(opts domain.ListNamespaceTimelineOptions) []domain.NamespaceTimelineFrame {
	h.t.Helper()
	frames, err := h.store.ListNamespaceTimeline(h.ctx, opts)
	expectNoErr(h.t, "namespace timeline", err)
	return frames
}

func frameKeys(frames []domain.NamespaceTimelineFrame) []string {
	keys := make([]string, len(frames))
	for i, f := range frames {
		keys[i] = fmt.Sprintf("%s/%d/%s", f.RunID, f.Seq, f.Kind)
	}
	return keys
}

func (h *harness) newestLogs(opts domain.ListRunLogsBeforeOptions) []domain.RunLogRecord {
	h.t.Helper()
	logs, err := h.store.ListRunLogsNewestFirst(h.ctx, opts)
	if err != nil {
		h.t.Fatalf("list run logs newest first: %v", err)
	}
	return logs
}

func logMessages(logs []domain.RunLogRecord) []string {
	out := make([]string, len(logs))
	for i, l := range logs {
		out[i] = l.Message
	}
	return out
}

func (h *harness) newestTransitions(opts domain.ListRunTransitionsBeforeOptions) []domain.TimelineFrame {
	h.t.Helper()
	frames, err := h.store.ListRunTransitionsNewestFirst(h.ctx, opts)
	if err != nil {
		h.t.Fatalf("list run transitions newest first: %v", err)
	}
	return frames
}

func timelineKinds(frames []domain.TimelineFrame) []domain.TimelineKind {
	kinds := make([]domain.TimelineKind, len(frames))
	for i, f := range frames {
		kinds[i] = f.Kind
	}
	return kinds
}
