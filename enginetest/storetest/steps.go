package storetest

import (
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/protocol"
)

var errMatch = errors.New("predicate failed")

func runStepCases(t *testing.T, newStore NewStore) {
	t.Run("start step upserts the attempt and records a frame", func(t *testing.T) {
		h := open(t, newStore)
		h.run("run-a")
		started := h.now()
		h.startStep(domain.StartStepInput{RunID: "run-a", Name: "fetch", Index: 0, Kind: domain.StepKindInvoke, Input: json.RawMessage(`{"url":"u"}`), ChildRunID: "child-1"})
		s := h.step("run-a", "fetch")
		if s.ID != "run-a:fetch:1" || s.Status != domain.StepRunning || s.Kind != domain.StepKindInvoke || s.ChildRunID != "child-1" || s.EndedAt != nil {
			t.Fatalf("step = %+v", s)
		}
		expectTime(t, "started at", s.StartedAt, started)
		expectJSON(t, "input", s.Input, `{"url":"u"}`)
		if got := h.getRun("run-a").CurrentStepName; got != "fetch" {
			t.Fatalf("current step = %q", got)
		}
		frames := h.stepStatuses("run-a")
		if len(frames) != 1 || frames[0].Name != "fetch" || frames[0].Status != string(domain.StepRunning) || frames[0].Index == nil || *frames[0].Index != 0 {
			t.Fatalf("frames = %+v", frames)
		}

		h.advance(tick)
		wake := h.now().Add(time.Hour)
		h.startStep(domain.StartStepInput{RunID: "run-a", Name: "fetch", Index: 0, Kind: domain.StepKindWait, Status: domain.StepWaiting, RunAfter: &wake, EventName: "ready"})
		s = h.step("run-a", "fetch")
		if s.Status != domain.StepWaiting || s.Kind != domain.StepKindWait || s.EventName != "ready" || s.ChildRunID != "" || len(h.steps("run-a")) != 1 {
			t.Fatalf("re-started step = %+v", s)
		}
		expectTime(t, "run after", s.RunAfter, wake)
		expectTime(t, "started at kept", s.StartedAt, started)
	})

	t.Run("start step on a missing run fails", func(t *testing.T) {
		h := open(t, newStore)
		if err := h.store.StartStep(h.ctx, domain.StartStepInput{RunID: "nope", Name: "s", Attempt: 1, Status: domain.StepRunning}); err == nil {
			t.Fatal("started a step on a missing run")
		}
	})

	t.Run("start step on a finished run keeps its current step", func(t *testing.T) {
		h := open(t, newStore)
		h.run("run-a")
		h.startStep(domain.StartStepInput{RunID: "run-a", Name: "first"})
		if _, err := h.store.CompleteRun(h.ctx, "run-a", nil); err != nil {
			t.Fatal(err)
		}
		h.startStep(domain.StartStepInput{RunID: "run-a", Name: "late", Index: 1})
		if got := h.getRun("run-a").CurrentStepName; got != "first" {
			t.Fatalf("current step = %q, want first", got)
		}
		if len(h.steps("run-a")) != 2 {
			t.Fatal("the late step was not recorded")
		}
	})

	t.Run("complete step stores the output and the usage", func(t *testing.T) {
		h := open(t, newStore)
		h.run("run-a")
		h.startStep(domain.StartStepInput{RunID: "run-a", Name: "call"})
		h.advance(1500 * time.Millisecond)
		err := h.store.CompleteStep(h.ctx, domain.CompleteStepInput{
			RunID: "run-a", Name: "call", Attempt: 1, Output: json.RawMessage(`{"r":1}`), AI: json.RawMessage(`{"model":"m"}`),
			Usage: &protocol.Usage{Model: "m", TokensIn: ptr(int64(4)), TokensOut: ptr(int64(6))},
		})
		expectNoErr(t, "complete step", err)
		s := h.step("run-a", "call")
		if s.Status != domain.StepSucceeded {
			t.Fatalf("status = %q", s.Status)
		}
		expectJSON(t, "output", s.Output, `{"r":1}`)
		expectJSON(t, "ai", s.AI, `{"model":"m"}`)
		expectTime(t, "ended at", s.EndedAt, h.now())
		expectMs(t, "duration", s.DurationMs, 1500*time.Millisecond)
		if got := h.getRun("run-a").AITokens; got == nil || *got != 10 {
			t.Fatalf("run tokens = %v", got)
		}
		frames := h.stepStatuses("run-a")
		if last := frames[len(frames)-1]; last.Status != string(domain.StepSucceeded) || last.Attempt != 1 {
			t.Fatalf("frame = %+v", last)
		}
		err = h.store.CompleteStep(h.ctx, domain.CompleteStepInput{RunID: "run-a", Name: "nope", Attempt: 1})
		expectErr(t, "complete missing step", err, domain.ErrRunNotFound)
	})

	t.Run("fail step records the error and the retry", func(t *testing.T) {
		h := open(t, newStore)
		h.run("run-a")
		h.startStep(domain.StartStepInput{RunID: "run-a", Name: "call"})
		retryAt := h.now().Add(time.Minute)
		err := h.store.FailStep(h.ctx, domain.FailStepInput{RunID: "run-a", Name: "call", Attempt: 1, Error: protocol.StepError{Message: "503", Stack: "at x"}, RunAfter: &retryAt})
		expectNoErr(t, "fail step", err)
		s := h.step("run-a", "call")
		if s.Status != domain.StepFailed || s.Error == nil || s.Error.Message != "503" || s.Error.Stack != "at x" {
			t.Fatalf("step = %+v", s)
		}
		expectTime(t, "run after", s.RunAfter, retryAt)
		frames := h.stepStatuses("run-a")
		last := frames[len(frames)-1]
		if last.Status != string(domain.StepFailed) || !last.WillRetry || last.NextAttemptAt == nil || last.Error == nil {
			t.Fatalf("frame = %+v", last)
		}
		err = h.store.FailStep(h.ctx, domain.FailStepInput{RunID: "run-a", Name: "nope", Attempt: 1, Error: protocol.StepError{Message: "x"}})
		expectErr(t, "fail missing step", err, domain.ErrRunNotFound)
	})

	t.Run("skip step records a terminal skip in one shot", func(t *testing.T) {
		h := open(t, newStore)
		h.run("run-a")
		err := h.store.SkipStep(h.ctx, domain.SkipStepInput{RunID: "run-a", Name: "optional", Index: 3, Attempt: 1, Reason: json.RawMessage(`"not needed"`)})
		expectNoErr(t, "skip", err)
		s := h.step("run-a", "optional")
		if s.Status != domain.StepSkipped || s.Kind != domain.StepKindRun || s.Index != 3 || s.DurationMs == nil || *s.DurationMs != 0 {
			t.Fatalf("step = %+v", s)
		}
		expectJSON(t, "reason", s.Output, `"not needed"`)
		expectTime(t, "started at", s.StartedAt, h.now())
		expectTime(t, "ended at", s.EndedAt, h.now())
		frames := h.stepStatuses("run-a")
		if len(frames) != 1 || frames[0].Status != string(domain.StepSkipped) || frames[0].Index == nil || *frames[0].Index != 3 {
			t.Fatalf("frames = %+v", frames)
		}

		h.startStep(domain.StartStepInput{RunID: "run-a", Name: "busy", Index: 4})
		h.advance(tick)
		expectNoErr(t, "skip a running step", h.store.SkipStep(h.ctx, domain.SkipStepInput{RunID: "run-a", Name: "busy", Index: 4, Attempt: 1}))
		busy := h.step("run-a", "busy")
		if busy.Status != domain.StepSkipped || busy.Kind != domain.StepKindRun || *busy.DurationMs != 0 || busy.Output != nil {
			t.Fatalf("skipped running step = %+v", busy)
		}
		expectTime(t, "skipped step keeps its start", busy.StartedAt, h.now().Add(-tick))
		if err := h.store.SkipStep(h.ctx, domain.SkipStepInput{RunID: "nope", Name: "s", Attempt: 1}); err == nil {
			t.Fatal("skipped a step on a missing run")
		}
	})

	t.Run("complete waiting step only matures a waiting step", func(t *testing.T) {
		h := open(t, newStore)
		h.run("run-a")
		h.startStep(domain.StartStepInput{RunID: "run-a", Name: "nap", Status: domain.StepWaiting})
		h.advance(tick)
		expectNoErr(t, "mature", h.store.CompleteWaitingStep(h.ctx, "run-a", "nap", 1))
		s := h.step("run-a", "nap")
		if s.Status != domain.StepSucceeded || s.Output != nil {
			t.Fatalf("step = %+v", s)
		}
		expectMs(t, "duration", s.DurationMs, tick)
		framesAfter := len(h.stepStatuses("run-a"))
		if framesAfter != 2 {
			t.Fatalf("frames = %d, want 2", framesAfter)
		}

		h.startStep(domain.StartStepInput{RunID: "run-a", Name: "busy", Index: 1})
		expectNoErr(t, "mature a running step", h.store.CompleteWaitingStep(h.ctx, "run-a", "busy", 1))
		if h.step("run-a", "busy").Status != domain.StepRunning || len(h.stepStatuses("run-a")) != 3 {
			t.Fatal("a running step was matured")
		}
		expectNoErr(t, "mature missing", h.store.CompleteWaitingStep(h.ctx, "nope", "x", 1))
	})

	t.Run("timeline sequence numbers increase per run", func(t *testing.T) {
		h := open(t, newStore)
		h.run("run-a")
		h.startStep(domain.StartStepInput{RunID: "run-a", Name: "a"})
		expectNoErr(t, "complete waiting no-op", h.store.CompleteWaitingStep(h.ctx, "run-a", "a", 1))
		expectNoErr(t, "complete", h.store.CompleteStep(h.ctx, domain.CompleteStepInput{RunID: "run-a", Name: "a", Attempt: 1}))
		expectNoErr(t, "update", h.store.UpdateRunStatus(h.ctx, "run-a", domain.RunRunning))
		frames := h.timeline("run-a")
		seqs := make([]int64, len(frames))
		for i, f := range frames {
			seqs[i] = f.Seq
		}
		if !slices.Equal(seqs, []int64{1, 3, 4}) {
			t.Fatalf("seqs = %v, want [1 3 4]: a no-op write still spends its number", seqs)
		}
	})

	t.Run("list steps orders by index then attempt", func(t *testing.T) {
		h := open(t, newStore)
		h.run("run-a")
		h.startStep(domain.StartStepInput{RunID: "run-a", Name: "b", Index: 1, Attempt: 2})
		h.startStep(domain.StartStepInput{RunID: "run-a", Name: "b", Index: 1, Attempt: 1})
		h.startStep(domain.StartStepInput{RunID: "run-a", Name: "a", Index: 0})
		var got []string
		for _, s := range h.steps("run-a") {
			got = append(got, s.ID)
		}
		if !slices.Equal(got, []string{"run-a:a:1", "run-a:b:1", "run-a:b:2"}) {
			t.Fatalf("steps = %v", got)
		}
		if steps := h.steps("nope"); len(steps) != 0 {
			t.Fatalf("missing run has steps: %v", steps)
		}
	})

	t.Run("wake event waiters wakes matching waiters in one namespace", func(t *testing.T) {
		h := open(t, newStore)
		for _, w := range []struct{ run, ns, event, predicate string }{
			{"plain", nsA, "order.paid", ""},
			{"picky", nsA, "order.paid", "accept"},
			{"refuses", nsA, "order.paid", "reject"},
			{"other-event", nsA, "order.sent", ""},
			{"other-ns", nsB, "order.paid", ""},
		} {
			h.createRun(domain.CreateRunInput{ID: w.run, NamespaceID: w.ns})
			h.startStep(domain.StartStepInput{RunID: w.run, Name: "await", Status: domain.StepWaiting, EventName: w.event, EventIf: w.predicate})
		}
		h.advance(tick)
		match := func(expr string) (bool, error) { return expr == "accept", nil }
		woke, err := h.store.WakeEventWaiters(h.ctx, nsA, "order.paid", []byte(`{"paid":true}`), match)
		expectNoErr(t, "wake", err)
		slices.Sort(woke)
		if !slices.Equal(woke, []string{"picky", "plain"}) {
			t.Fatalf("woke = %v", woke)
		}
		for run, want := range map[string]domain.StepStatus{"plain": domain.StepSucceeded, "picky": domain.StepSucceeded, "refuses": domain.StepWaiting, "other-event": domain.StepWaiting, "other-ns": domain.StepWaiting} {
			if got := h.step(run, "await").Status; got != want {
				t.Fatalf("%s await = %q, want %q", run, got, want)
			}
		}
		woken := h.step("plain", "await")
		expectJSON(t, "woken output", woken.Output, `{"paid":true}`)
		expectMs(t, "woken duration", woken.DurationMs, tick)
		if len(h.stepStatuses("plain")) != 1 {
			t.Fatal("a wake wrote a timeline frame")
		}

		woke, err = h.store.WakeEventWaiters(h.ctx, nsA, "order.paid", nil, match)
		if err != nil || len(woke) != 0 {
			t.Fatalf("second wake = %v, %v", woke, err)
		}
	})

	t.Run("wake event waiters leaves a waiter another writer completed meanwhile", func(t *testing.T) {
		h := open(t, newStore)
		h.run("plain")
		h.startStep(domain.StartStepInput{RunID: "plain", Name: "await", Status: domain.StepWaiting, EventName: "e"})
		h.run("picky")
		h.startStep(domain.StartStepInput{RunID: "picky", Name: "await", Status: domain.StepWaiting, EventName: "e", EventIf: "x"})
		match := func(string) (bool, error) {
			return true, h.store.CompleteWaitingStep(h.ctx, "plain", "await", 1)
		}
		if _, err := h.store.WakeEventWaiters(h.ctx, nsA, "e", []byte(`{"late":true}`), match); err != nil {
			t.Fatalf("wake: %v", err)
		}
		if out := h.step("plain", "await").Output; out != nil {
			t.Fatalf("a waiter completed during the wake was overwritten with %s", out)
		}
		expectJSON(t, "picky output", h.step("picky", "await").Output, `{"late":true}`)
	})

	t.Run("wake event waiters wakes nothing when a predicate errors", func(t *testing.T) {
		h := open(t, newStore)
		h.run("plain")
		h.startStep(domain.StartStepInput{RunID: "plain", Name: "await", Status: domain.StepWaiting, EventName: "e"})
		h.run("picky")
		h.startStep(domain.StartStepInput{RunID: "picky", Name: "await", Status: domain.StepWaiting, EventName: "e", EventIf: "x"})
		_, err := h.store.WakeEventWaiters(h.ctx, nsA, "e", nil, func(string) (bool, error) { return false, errMatch })
		if err == nil {
			t.Fatal("a failing predicate did not fail the wake")
		}
		if h.step("plain", "await").Status != domain.StepWaiting {
			t.Fatal("a failed wake still woke a waiter")
		}
	})

	t.Run("complete wait from retained takes the newest matching event", func(t *testing.T) {
		h := open(t, newStore)
		h.run("run-a")
		h.startStep(domain.StartStepInput{RunID: "run-a", Name: "await", Status: domain.StepWaiting, EventName: "order.paid"})
		since := h.now()
		for _, e := range []struct{ id, ns, data string }{
			{"old", nsA, `{"n":1}`}, {"mid", nsA, `{"n":2}`}, {"new", nsA, `{"n":3}`}, {"foreign", nsB, `{"n":2}`},
		} {
			h.persistEvent(domain.EventRecord{ID: e.id, Name: "order.paid", NamespaceID: e.ns, Source: domain.EventSourceAPI, Data: json.RawMessage(e.data)})
		}
		pw := domain.ParkedWait{RunID: "run-a", StepName: "await", Attempt: 1, NamespaceID: nsA, EventName: "order.paid"}
		var seen []string
		woke, err := h.store.CompleteWaitFromRetained(h.ctx, pw, since, func(data json.RawMessage) (bool, error) {
			seen = append(seen, string(compactJSON(t, data)))
			return !sameJSON(data, `{"n":3}`), nil
		})
		if err != nil || !woke {
			t.Fatalf("retained wake = %v, %v", woke, err)
		}
		if !slices.Equal(seen, []string{`{"n":3}`, `{"n":2}`}) {
			t.Fatalf("predicate saw %v, want newest first and stop at the first match", seen)
		}
		expectJSON(t, "woken output", h.step("run-a", "await").Output, `{"n":2}`)

		woke, err = h.store.CompleteWaitFromRetained(h.ctx, pw, since, func(json.RawMessage) (bool, error) { return true, nil })
		if err != nil || woke {
			t.Fatalf("second retained wake = %v, %v; the step is no longer waiting", woke, err)
		}
	})

	t.Run("complete wait from retained ignores events before since", func(t *testing.T) {
		h := open(t, newStore)
		h.run("run-a")
		h.startStep(domain.StartStepInput{RunID: "run-a", Name: "await", Status: domain.StepWaiting, EventName: "e"})
		h.persistEvent(domain.EventRecord{ID: "early", Name: "e", NamespaceID: nsA, Source: domain.EventSourceAPI})
		pw := domain.ParkedWait{RunID: "run-a", StepName: "await", Attempt: 1, NamespaceID: nsA, EventName: "e"}
		woke, err := h.store.CompleteWaitFromRetained(h.ctx, pw, h.now(), func(json.RawMessage) (bool, error) { return true, nil })
		if err != nil || woke {
			t.Fatalf("retained wake = %v, %v; the only event is older than since", woke, err)
		}
		_, err = h.store.CompleteWaitFromRetained(h.ctx, pw, time.Time{}, func(json.RawMessage) (bool, error) { return false, errMatch })
		if err == nil {
			t.Fatal("a failing predicate did not fail the retained wake")
		}
	})
}

func (h *harness) persistEvent(e domain.EventRecord) {
	h.t.Helper()
	if e.ReceivedAt.IsZero() {
		e.ReceivedAt = h.now()
	}
	expectNoErr(h.t, "persist event "+e.ID, h.store.PersistEvent(h.ctx, e))
	h.advance(tick)
}

func compactJSON(t *testing.T, raw json.RawMessage) json.RawMessage {
	t.Helper()
	var v any
	mustUnmarshal(t, raw, &v)
	out, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return out
}
