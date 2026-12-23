package storetest

import (
	"encoding/json"
	"slices"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/protocol"
)

func runRunCases(t *testing.T, newStore NewStore) {
	t.Run("create run applies the defaults", func(t *testing.T) {
		h := open(t, newStore)
		created := h.createRun(domain.CreateRunInput{ID: "run-a", Input: json.RawMessage(`{"x":1}`)})
		for _, r := range []domain.Run{created, h.getRun("run-a")} {
			expectDefaultRun(t, h, r)
		}
		if lean, err := h.store.GetRunLean(h.ctx, "run-a"); err != nil || lean.ID != "run-a" || lean.CurrentStepIndex != -1 {
			t.Fatalf("lean = %+v, %v", lean, err)
		}
	})

	t.Run("create run keeps what the caller set", func(t *testing.T) {
		h := open(t, newStore)
		in := fullRunInput()
		h.createRun(in)
		got := h.getRun(in.ID)
		expectFullRun(t, got, in)
	})

	t.Run("create run refuses an empty namespace", func(t *testing.T) {
		h := open(t, newStore)
		_, err := h.store.CreateRun(h.ctx, domain.CreateRunInput{ID: "run-a", WorkflowName: workflowName, App: appName})
		expectErr(t, "create run", err, domain.ErrNamespaceRequired)
		_, err = h.store.CreateRunWithSteps(h.ctx, domain.CreateRunInput{ID: "run-a", WorkflowName: workflowName, App: appName}, nil)
		expectErr(t, "create run with steps", err, domain.ErrNamespaceRequired)
	})

	t.Run("create run refuses a duplicate id", func(t *testing.T) {
		h := open(t, newStore)
		h.run("run-a")
		if _, err := h.store.CreateRun(h.ctx, domain.CreateRunInput{ID: "run-a", NamespaceID: nsA, WorkflowName: workflowName, App: appName}); err == nil {
			t.Fatal("a second run with the same id was created")
		}
	})

	t.Run("a missing run is not found", func(t *testing.T) {
		h := open(t, newStore)
		_, err := h.store.GetRun(h.ctx, "nope")
		expectErr(t, "get run", err, domain.ErrRunNotFound)
		_, err = h.store.GetRunLean(h.ctx, "nope")
		expectErr(t, "get run lean", err, domain.ErrRunNotFound)
	})

	t.Run("create run with steps seeds completed steps in one go", func(t *testing.T) {
		h := open(t, newStore)
		began := h.now().Add(-time.Minute)
		ended := began.Add(1500 * time.Millisecond)
		seeded := []domain.SeededStep{
			{Name: "a", Index: 0, Status: domain.StepSucceeded, Kind: domain.StepKindSleep, Input: json.RawMessage(`{"in":1}`), Output: json.RawMessage(`{"a":1}`), StartedAt: &began, EndedAt: &ended},
			{Name: "b", Index: 1, Status: domain.StepSkipped},
		}
		in := domain.CreateRunInput{ID: "fork", NamespaceID: nsA, WorkflowName: workflowName, App: appName, Tags: map[string]string{"k": "v"}}
		run, err := h.store.CreateRunWithSteps(h.ctx, in, seeded)
		expectNoErr(t, "create run with steps", err)
		if run.Status != domain.RunQueued || run.Session != "fork" {
			t.Fatalf("run = %+v", run)
		}
		steps := h.steps("fork")
		if len(steps) != 2 || steps[0].ID != "fork:a:1" || steps[0].Attempt != 1 || steps[1].Status != domain.StepSkipped {
			t.Fatalf("steps = %+v", steps)
		}
		if steps[0].Kind != domain.StepKindSleep || steps[1].Kind != "" {
			t.Fatalf("seeded kinds = %q, %q; want the seed's own", steps[0].Kind, steps[1].Kind)
		}
		expectJSON(t, "seeded output", steps[0].Output, `{"a":1}`)
		expectJSON(t, "seeded input", steps[0].Input, `{"in":1}`)
		expectMs(t, "seeded duration", steps[0].DurationMs, 1500*time.Millisecond)
		if steps[1].DurationMs != nil || steps[1].StartedAt != nil {
			t.Fatalf("an unstarted seed has timing: %+v", steps[1])
		}
		got := h.getRun("fork")
		if got.StepCount != 2 || got.Tags["k"] != "v" {
			t.Fatalf("run = %+v", got)
		}
	})

	t.Run("update run status moves an active run and records the transition", func(t *testing.T) {
		h := open(t, newStore)
		h.run("run-a")
		h.startStep(domain.StartStepInput{RunID: "run-a", Name: "s"})
		expectNoErr(t, "update", h.store.UpdateRunStatus(h.ctx, "run-a", domain.RunRunning))
		if got := h.getRun("run-a").Status; got != domain.RunRunning {
			t.Fatalf("status = %q", got)
		}
		frames := h.runStatuses("run-a")
		want := domain.RunStatusPayload{Status: string(domain.RunRunning), CurrentStepName: "s", Attempt: 1}
		if len(frames) != 1 || frames[0] != want {
			t.Fatalf("frames = %+v, want [%+v]", frames, want)
		}

		expectNoErr(t, "pause", h.store.PauseRun(h.ctx, "run-a", domain.PausedBy{Reason: domain.PauseManual, Since: h.now()}))
		expectNoErr(t, "update paused", h.store.UpdateRunStatus(h.ctx, "run-a", domain.RunWaiting))
		if got := h.getRun("run-a").Status; got != domain.RunPaused {
			t.Fatalf("a paused run moved to %q", got)
		}
		expectNoErr(t, "update missing", h.store.UpdateRunStatus(h.ctx, "nope", domain.RunRunning))
	})

	t.Run("set executed by records the runner", func(t *testing.T) {
		h := open(t, newStore)
		h.run("run-a")
		expectNoErr(t, "set", h.store.SetRunExecutedBy(h.ctx, "run-a", "runner-1"))
		if got := h.getRun("run-a").ExecutedBy; got != "runner-1" {
			t.Fatalf("executed by = %q", got)
		}
		expectNoErr(t, "set missing", h.store.SetRunExecutedBy(h.ctx, "nope", "runner-1"))
	})

	t.Run("set run build keeps the first build and stamps each step attempt with the pass's", func(t *testing.T) {
		h := open(t, newStore)
		h.run("run-a")
		if r := h.getRun("run-a"); r.BuildID != "" || r.StartedBuildID != "" {
			t.Fatalf("a run never dispatched has builds %q and %q", r.BuildID, r.StartedBuildID)
		}
		expectNoErr(t, "set first", h.store.SetRunBuild(h.ctx, "run-a", "build-1"))
		h.startStep(domain.StartStepInput{RunID: "run-a", Name: "first"})
		expectNoErr(t, "set second", h.store.SetRunBuild(h.ctx, "run-a", "build-2"))
		h.startStep(domain.StartStepInput{RunID: "run-a", Name: "second"})
		expectNoErr(t, "skip", h.store.SkipStep(h.ctx, domain.SkipStepInput{RunID: "run-a", Name: "skipped", Index: 2, Attempt: 1}))
		r := h.getRun("run-a")
		if r.StartedBuildID != "build-1" || r.BuildID != "build-2" {
			t.Fatalf("builds = started %q, last %q, want build-1 and build-2", r.StartedBuildID, r.BuildID)
		}
		for name, want := range map[string]string{"first": "build-1", "second": "build-2", "skipped": "build-2"} {
			if got := h.step("run-a", name).BuildID; got != want {
				t.Fatalf("step %s build = %q, want %s", name, got, want)
			}
		}
		for build, want := range map[string]int{"build-2": 1, "build-1": 0} {
			listed, err := h.store.ListRuns(h.ctx, domain.ListRunsOptions{NamespaceID: nsA, BuildID: build, Limit: 10})
			if err != nil || len(listed) != want {
				t.Fatalf("runs on %s = %d (%v), want %d: the filter is the latest build", build, len(listed), err, want)
			}
		}
		expectNoErr(t, "set missing", h.store.SetRunBuild(h.ctx, "nope", "build-1"))
	})

	t.Run("mark awaiting runner keeps the first stamp until cleared", func(t *testing.T) {
		h := open(t, newStore)
		h.run("run-a")
		first := h.now()
		since, err := h.store.MarkAwaitingRunner(h.ctx, "run-a", first)
		if err != nil || !since.Equal(first) {
			t.Fatalf("first mark = %v, %v", since, err)
		}
		since, err = h.store.MarkAwaitingRunner(h.ctx, "run-a", first.Add(time.Minute))
		if err != nil || !since.Equal(first) {
			t.Fatalf("second mark = %v, %v; want the first stamp", since, err)
		}
		expectTime(t, "awaiting since", h.getRun("run-a").AwaitingRunnerSince, first)
		expectNoErr(t, "clear", h.store.ClearAwaitingRunner(h.ctx, "run-a"))
		if got := h.getRun("run-a").AwaitingRunnerSince; got != nil {
			t.Fatalf("cleared stamp = %v", got)
		}
		later := first.Add(time.Hour)
		if since, _ := h.store.MarkAwaitingRunner(h.ctx, "run-a", later); !since.Equal(later) {
			t.Fatalf("mark after clear = %v, want %v", since, later)
		}
		if _, err := h.store.MarkAwaitingRunner(h.ctx, "nope", later); err == nil {
			t.Fatal("marking a missing run succeeded")
		}
	})

	t.Run("complete run applies once", func(t *testing.T) {
		h := open(t, newStore)
		r := h.run("run-a")
		h.advance(2 * time.Second)
		applied, err := h.store.CompleteRun(h.ctx, "run-a", json.RawMessage(`{"ok":true}`))
		if err != nil || !applied {
			t.Fatalf("complete = %v, %v", applied, err)
		}
		got := h.getRun("run-a")
		if got.Status != domain.RunSucceeded {
			t.Fatalf("status = %q", got.Status)
		}
		expectJSON(t, "result", got.Result, `{"ok":true}`)
		expectTime(t, "ended at", got.EndedAt, h.now())
		expectMs(t, "duration", got.DurationMs, h.now().Sub(r.StartedAt))
		if frames := h.runStatuses("run-a"); len(frames) != 1 || frames[0].Status != string(domain.RunSucceeded) {
			t.Fatalf("frames = %+v", frames)
		}

		applied, err = h.store.CompleteRun(h.ctx, "run-a", json.RawMessage(`{"ok":false}`))
		if err != nil || applied {
			t.Fatalf("second complete = %v, %v; want not applied", applied, err)
		}
		expectJSON(t, "result after second complete", h.getRun("run-a").Result, `{"ok":true}`)
		_, err = h.store.CompleteRun(h.ctx, "nope", nil)
		expectErr(t, "complete missing", err, domain.ErrRunNotFound)
	})

	t.Run("complete run applies to a suspended run", func(t *testing.T) {
		h := open(t, newStore)
		h.run("run-a")
		expectNoErr(t, "pause", h.store.PauseRun(h.ctx, "run-a", domain.PausedBy{Reason: domain.PauseManual, Since: h.now()}))
		if applied, err := h.store.CompleteRun(h.ctx, "run-a", nil); err != nil || !applied {
			t.Fatalf("complete paused = %v, %v", applied, err)
		}
	})

	t.Run("fail run cascade fails the run and cancels what was in flight", func(t *testing.T) {
		h := open(t, newStore)
		h.run("run-a")
		h.startStep(domain.StartStepInput{RunID: "run-a", Name: "done", Index: 0})
		expectNoErr(t, "complete step", h.store.CompleteStep(h.ctx, domain.CompleteStepInput{RunID: "run-a", Name: "done", Attempt: 1}))
		h.startStep(domain.StartStepInput{RunID: "run-a", Name: "busy", Index: 1})
		h.startStep(domain.StartStepInput{RunID: "run-a", Name: "nap", Index: 2, Status: domain.StepWaiting})
		h.park("run-a", "appr-1", "gate", 3)
		h.advance(time.Second)

		applied, err := h.store.FailRunCascade(h.ctx, "run-a", protocol.StepError{Message: "boom"})
		if err != nil || !applied {
			t.Fatalf("fail = %v, %v", applied, err)
		}
		got := h.getRun("run-a")
		if got.Status != domain.RunFailed || got.ErrorCount != 1 || got.Error == nil || got.Error.Message != "boom" {
			t.Fatalf("run = %+v", got)
		}
		expectTime(t, "ended at", got.EndedAt, h.now())
		for name, want := range map[string]domain.StepStatus{"done": domain.StepSucceeded, "busy": domain.StepCancelled, "nap": domain.StepCancelled, "gate": domain.StepCancelled} {
			if s := h.step("run-a", name); s.Status != want {
				t.Fatalf("step %q = %q, want %q", name, s.Status, want)
			}
		}
		expectTime(t, "cancelled step ended at", h.step("run-a", "busy").EndedAt, h.now())
		if a := h.approval("appr-1"); a.Status != domain.ApprovalCancelled {
			t.Fatalf("approval = %q, want cancelled", a.Status)
		}
		statuses := h.runStatuses("run-a")
		if last := statuses[len(statuses)-1]; last.Status != string(domain.RunFailed) {
			t.Fatalf("last frame = %+v", last)
		}

		applied, err = h.store.FailRunCascade(h.ctx, "run-a", protocol.StepError{Message: "again"})
		if err != nil || applied {
			t.Fatalf("second fail = %v, %v", applied, err)
		}
		if got := h.getRun("run-a"); got.ErrorCount != 1 || got.Error.Message != "boom" {
			t.Fatalf("second fail changed the run: %+v", got)
		}
		applied, err = h.store.FailRunCascade(h.ctx, "nope", protocol.StepError{Message: "x"})
		if err != nil || applied {
			t.Fatalf("fail missing = %v, %v", applied, err)
		}
	})

	t.Run("cancel run cancels once", func(t *testing.T) {
		h := open(t, newStore)
		h.run("run-a")
		h.startStep(domain.StartStepInput{RunID: "run-a", Name: "busy"})
		h.park("run-a", "appr-1", "gate", 1)
		expectNoErr(t, "cancel", h.store.CancelRun(h.ctx, "run-a"))
		got := h.getRun("run-a")
		if got.Status != domain.RunCancelled || got.EndedAt == nil || got.DurationMs == nil {
			t.Fatalf("run = %+v", got)
		}
		if h.step("run-a", "busy").Status != domain.StepCancelled || h.approval("appr-1").Status != domain.ApprovalCancelled {
			t.Fatal("cancel left a step or an approval open")
		}
		expectErr(t, "cancel again", h.store.CancelRun(h.ctx, "run-a"), domain.ErrRunTerminal)
		expectErr(t, "cancel missing", h.store.CancelRun(h.ctx, "nope"), domain.ErrRunNotFound)
	})

	t.Run("pause and resume", func(t *testing.T) {
		h := open(t, newStore)
		h.run("run-a")
		first := domain.PausedBy{Reason: domain.PauseManual, Detail: "first", Since: h.now()}
		expectNoErr(t, "pause", h.store.PauseRun(h.ctx, "run-a", first))
		got := h.getRun("run-a")
		if got.Status != domain.RunPaused || got.PausedBy == nil || got.PausedBy.Detail != "first" || !got.PausedBy.Since.Equal(first.Since) {
			t.Fatalf("paused run = %+v", got)
		}
		second := domain.PausedBy{Reason: domain.PauseManual, Detail: "second", Since: h.advance(tick)}
		expectNoErr(t, "pause again", h.store.PauseRun(h.ctx, "run-a", second))
		if got := h.getRun("run-a").PausedBy; got == nil || got.Detail != "second" {
			t.Fatalf("restamped provenance = %+v", got)
		}
		frames := h.runStatuses("run-a")
		if len(frames) != 1 || frames[0].Status != string(domain.RunPaused) || frames[0].Reason != string(domain.PauseManual) {
			t.Fatalf("frames after two pauses = %+v, want one pause frame", frames)
		}

		expectNoErr(t, "resume", h.store.ResumeRun(h.ctx, "run-a"))
		got = h.getRun("run-a")
		if got.Status != domain.RunQueued || got.PausedBy != nil {
			t.Fatalf("resumed run = %+v", got)
		}
		if frames := h.runStatuses("run-a"); len(frames) != 2 || frames[1].Status != string(domain.RunQueued) {
			t.Fatalf("frames = %+v", frames)
		}
		expectErr(t, "resume again", h.store.ResumeRun(h.ctx, "run-a"), domain.ErrRunNotPaused)
		expectErr(t, "resume missing", h.store.ResumeRun(h.ctx, "nope"), domain.ErrRunNotFound)
		expectErr(t, "pause missing", h.store.PauseRun(h.ctx, "nope", first), domain.ErrRunNotFound)
	})

	t.Run("resume returns a run to waiting only when it was paused while waiting", func(t *testing.T) {
		h := open(t, newStore)
		by := domain.PausedBy{Reason: domain.PauseManual, Since: h.now()}
		resumedAs := map[domain.RunStatus]domain.RunStatus{
			domain.RunQueued: domain.RunQueued, domain.RunRunning: domain.RunQueued, domain.RunWaiting: domain.RunWaiting,
		}
		for held, want := range resumedAs {
			id := "held-" + string(held)
			h.run(id)
			if held != domain.RunQueued {
				expectNoErr(t, "hold "+id, h.store.UpdateRunStatus(h.ctx, id, held))
			}
			h.startStep(domain.StartStepInput{RunID: id, Name: "await", Status: domain.StepWaiting, EventName: "e"})
			expectNoErr(t, "pause "+id, h.store.PauseRun(h.ctx, id, by))
			expectNoErr(t, "pause again "+id, h.store.PauseRun(h.ctx, id, by))
			expectNoErr(t, "resume "+id, h.store.ResumeRun(h.ctx, id))

			if got := h.getRun(id); got.Status != want || got.PausedBy != nil {
				t.Fatalf("%s resumed as %+v, want %s", id, got, want)
			}
			frames := h.runStatuses(id)
			if last := frames[len(frames)-1]; last.Status != string(want) {
				t.Fatalf("%s resume frame = %+v, want %s", id, last, want)
			}
			if s := h.step(id, "await"); s.Status != domain.StepWaiting {
				t.Fatalf("%s wait step = %s, want it still waiting", id, s.Status)
			}
		}
	})

	t.Run("a run parked while paused resumes to waiting", func(t *testing.T) {
		h := open(t, newStore)
		h.run("run-a")
		expectNoErr(t, "running", h.store.UpdateRunStatus(h.ctx, "run-a", domain.RunRunning))
		expectNoErr(t, "pause", h.store.PauseRun(h.ctx, "run-a", domain.PausedBy{Reason: domain.PauseManual, Since: h.now()}))
		before := len(h.runStatuses("run-a"))
		expectNoErr(t, "park under the pause", h.store.UpdateRunStatus(h.ctx, "run-a", domain.RunWaiting))
		if got := h.getRun("run-a").Status; got != domain.RunPaused {
			t.Fatalf("a paused run moved to %q", got)
		}
		if after := len(h.runStatuses("run-a")); after != before {
			t.Fatalf("a write under the pause appended %d frames", after-before)
		}
		expectNoErr(t, "resume", h.store.ResumeRun(h.ctx, "run-a"))
		if got := h.getRun("run-a").Status; got != domain.RunWaiting {
			t.Fatalf("resumed run = %q, want waiting", got)
		}
	})

	t.Run("pause refuses a parked or terminal run", func(t *testing.T) {
		h := open(t, newStore)
		h.run("parked")
		h.park("parked", "appr-1", "gate", 0)
		by := domain.PausedBy{Reason: domain.PauseManual, Since: h.now()}
		expectErr(t, "pause parked", h.store.PauseRun(h.ctx, "parked", by), domain.ErrRunNotPausable)
		h.run("done")
		if _, err := h.store.CompleteRun(h.ctx, "done", nil); err != nil {
			t.Fatal(err)
		}
		expectErr(t, "pause terminal", h.store.PauseRun(h.ctx, "done", by), domain.ErrRunTerminal)
	})

	t.Run("a failed pass counts, holds the run and skips a terminal one", func(t *testing.T) {
		h := open(t, newStore)
		h.run("run-a")
		retryAt := h.now().Add(time.Minute)
		expectNoErr(t, "record", h.store.RecordFailedPass(h.ctx, "run-a", retryAt))
		failed := h.getRun("run-a")
		if failed.Attempt != 2 || failed.FailedPasses != 1 {
			t.Fatalf("attempt = %d, failed passes = %d", failed.Attempt, failed.FailedPasses)
		}
		expectTime(t, "run after", failed.RunAfter, retryAt)
		expectNoErr(t, "clear", h.store.ClearFailedPasses(h.ctx, "run-a"))
		if got := h.getRun("run-a"); got.Attempt != 2 || got.FailedPasses != 0 {
			t.Fatalf("after clear: attempt = %d, failed passes = %d", got.Attempt, got.FailedPasses)
		}
		if _, err := h.store.CompleteRun(h.ctx, "run-a", nil); err != nil {
			t.Fatal(err)
		}
		expectNoErr(t, "record terminal", h.store.RecordFailedPass(h.ctx, "run-a", retryAt))
		if got := h.getRun("run-a").Attempt; got != 2 {
			t.Fatalf("terminal attempt moved to %d", got)
		}
		expectErr(t, "record missing", h.store.RecordFailedPass(h.ctx, "nope", retryAt), domain.ErrRunNotFound)
	})

	t.Run("get run rolls up steps and model usage", func(t *testing.T) {
		h := open(t, newStore)
		h.run("ai")
		h.completeStepWithUsage("ai", "plan", 0, &protocol.Usage{Model: "m", TokensIn: ptr(int64(10)), TokensOut: ptr(int64(5)), CacheReadTokens: ptr(int64(3)), Cost: ptr(0.25)})
		h.startStep(domain.StartStepInput{RunID: "ai", Name: "act", Index: 1})
		h.startStep(domain.StartStepInput{RunID: "ai", Name: "act", Index: 1, Attempt: 2})
		got := h.getRun("ai")
		if got.StepCount != 2 || got.CurrentStepName != "act" || got.CurrentStepIndex != 1 {
			t.Fatalf("progress = %d steps, current %q at %d", got.StepCount, got.CurrentStepName, got.CurrentStepIndex)
		}
		if got.AITokens == nil || *got.AITokens != 18 || got.AICost == nil || *got.AICost != 0.25 {
			t.Fatalf("usage = %v tokens, %v cost", got.AITokens, got.AICost)
		}
		lean, err := h.store.GetRunLean(h.ctx, "ai")
		expectNoErr(t, "lean", err)
		if lean.StepCount != 0 || lean.CurrentStepIndex != -1 || lean.AITokens != nil || lean.AICost != nil || lean.Tags != nil {
			t.Fatalf("lean run carries rollups: %+v", lean)
		}

		h.run("priced")
		h.completeStepWithUsage("priced", "call", 0, &protocol.Usage{Cost: ptr(1.5)})
		if got := h.getRun("priced"); got.AITokens != nil || got.AICost == nil || *got.AICost != 1.5 {
			t.Fatalf("cost-only usage = %v tokens, %v cost", got.AITokens, got.AICost)
		}
		h.run("plain")
		if got := h.getRun("plain"); got.AITokens != nil || got.AICost != nil || got.StepCount != 0 {
			t.Fatalf("a run with no model call has usage: %+v", got)
		}
	})
}

func expectDefaultRun(t *testing.T, h *harness, r domain.Run) {
	t.Helper()
	identity := r.ID == "run-a" && r.NamespaceID == nsA && r.WorkflowName == workflowName && r.App == appName
	if !identity || r.Status != domain.RunQueued || r.Attempt != 1 || r.ErrorCount != 0 {
		t.Fatalf("run = %+v", r)
	}
	if !r.StartedAt.Equal(h.now()) || r.EndedAt != nil || r.DurationMs != nil {
		t.Fatalf("timing = %v / %v / %v", r.StartedAt, r.EndedAt, r.DurationMs)
	}
	if r.TriggerKind != domain.TriggerEvent || r.Session != "run-a" || r.TraceID == "" || r.RootSpanID == "" {
		t.Fatalf("defaults = %q, %q, %q, %q", r.TriggerKind, r.Session, r.TraceID, r.RootSpanID)
	}
	if r.Tags != nil || r.LeasedBy != "" || r.LeaseExpiresAt != nil || r.CurrentStepIndex != -1 {
		t.Fatalf("unset fields = %+v", r)
	}
	expectJSON(t, "input", r.Input, `{"x":1}`)
}

func fullRunInput() domain.CreateRunInput {
	return domain.CreateRunInput{
		ID: "child", WorkflowName: workflowName, EventName: "order.created", SourceEventID: "evt-1",
		TriggerKind: domain.TriggerCron, NamespaceID: nsA, App: appName, Input: json.RawMessage(`{"n":2}`),
		Session: "conversation", ParentRunID: "parent", ParentStep: "spawn", ParentAttempt: 2, Depth: 1,
		Runner: "runner-1", ConcurrencyKey: "k", ConcurrencyLimit: 3, SingletonKey: "s", OnFailure: true,
		SourceRunID: "failed-run", ReplayOf: "original", Fork: &domain.ForkSpec{Step: "plan", Model: "m2", Params: json.RawMessage(`{"t":0.1}`)},
		TraceID: "0af7651916cd43dd8448eb211c80319c", RootSpanID: "b7ad6b7169203331", LinkTraceparent: "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
		Tags: map[string]string{"tier": "gold", "region": "eu"},
	}
}

func expectFullRun(t *testing.T, got domain.Run, in domain.CreateRunInput) {
	t.Helper()
	ids := []string{got.EventName, got.SourceEventID, got.Session, got.ParentRunID, got.ParentStep, got.Runner, got.SourceRunID, got.ReplayOf, got.TraceID, got.RootSpanID, got.LinkTraceparent, got.ConcurrencyKey, got.SingletonKey}
	want := []string{in.EventName, in.SourceEventID, in.Session, in.ParentRunID, in.ParentStep, in.Runner, in.SourceRunID, in.ReplayOf, in.TraceID, in.RootSpanID, in.LinkTraceparent, in.ConcurrencyKey, in.SingletonKey}
	if !slices.Equal(ids, want) {
		t.Fatalf("stored strings = %v, want %v", ids, want)
	}
	numbers := got.ParentAttempt == in.ParentAttempt && got.Depth == in.Depth && got.ConcurrencyLimit == in.ConcurrencyLimit
	if !numbers || got.TriggerKind != in.TriggerKind || !got.OnFailure {
		t.Fatalf("run = %+v", got)
	}
	if got.Fork == nil || got.Fork.Step != "plan" || got.Fork.Model != "m2" || !sameJSON(got.Fork.Params, `{"t":0.1}`) {
		t.Fatalf("fork = %+v", got.Fork)
	}
	if len(got.Tags) != 2 || got.Tags["tier"] != "gold" || got.Tags["region"] != "eu" {
		t.Fatalf("tags = %v", got.Tags)
	}
	expectJSON(t, "input", got.Input, `{"n":2}`)
}

func (h *harness) completeStepWithUsage(runID, name string, index int, usage *protocol.Usage) {
	h.t.Helper()
	h.startStep(domain.StartStepInput{RunID: runID, Name: name, Index: index})
	err := h.store.CompleteStep(h.ctx, domain.CompleteStepInput{RunID: runID, Name: name, Attempt: 1, Usage: usage})
	expectNoErr(h.t, "complete step "+name, err)
}
