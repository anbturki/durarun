package sqlstore_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
	"github.com/anbturki/durarun/protocol"
)

// TestNamespaceTimelineCarriesStepTransitionsAndResumesFromCursor is the namespace timeline
// contract: the namespace-wide stream carries step_status frames when they are requested, and a
// consumer resumes from a ?since cursor without a gap (the boundary frame repeats - delivery is
// at-least-once, deduped on (run_id, seq)).
func TestNamespaceTimelineCarriesStepTransitionsAndResumesFromCursor(t *testing.T) {
	withStoreClk(t, func(t *testing.T, store *sqlstore.Store, clk *fake.Clock) {
		ctx := context.Background()
		if _, err := store.CreateRun(ctx, domain.CreateRunInput{
			ID: "r1", NamespaceID: "ns-a", WorkflowName: "wf", App: "demo", Input: []byte(`{}`),
		}); err != nil {
			t.Fatalf("create run: %v", err)
		}

		// Each transition lands at a distinct ts so the cursor has a real ordering to seek.
		if err := store.UpdateRunStatus(ctx, "r1", domain.RunRunning); err != nil { // t0 run_status
			t.Fatalf("update status: %v", err)
		}
		clk.Advance(time.Second)
		if err := store.StartStep(ctx, domain.StartStepInput{
			RunID: "r1", Name: "charge", Index: 0, Attempt: 1, Status: domain.StepRunning,
		}); err != nil { // t1 step_status
			t.Fatalf("start step: %v", err)
		}
		clk.Advance(time.Second)
		if err := store.CompleteStep(ctx, domain.CompleteStepInput{
			RunID: "r1", Name: "charge", Attempt: 1, Output: []byte(`{"ok":true}`),
		}); err != nil { // t2 step_status
			t.Fatalf("complete step: %v", err)
		}
		clk.Advance(time.Second)
		if _, err := store.CompleteRun(ctx, "r1", []byte(`{"done":true}`)); err != nil { // t3 run_status
			t.Fatalf("complete run: %v", err)
		}

		// Default (no Kinds) stays the run-status-only firehose: the step rows are excluded.
		def, err := store.ListNamespaceTimeline(ctx, domain.ListNamespaceTimelineOptions{NamespaceID: "ns-a"})
		if err != nil {
			t.Fatalf("list default: %v", err)
		}
		if got := namespaceKinds(def); len(got) != 2 || got[0] != domain.TimelineKindRunStatus || got[1] != domain.TimelineKindRunStatus {
			t.Fatalf("default kinds = %v, want two run_status", got)
		}

		// Transition kinds carry both step transitions, interleaved with the run transitions in ts order.
		full, err := store.ListNamespaceTimeline(ctx, domain.ListNamespaceTimelineOptions{
			NamespaceID: "ns-a", Kinds: domain.TransitionTimelineKinds,
		})
		if err != nil {
			t.Fatalf("list transitions: %v", err)
		}
		wantKinds := []domain.TimelineKind{
			domain.TimelineKindRunStatus, domain.TimelineKindStepStatus,
			domain.TimelineKindStepStatus, domain.TimelineKindRunStatus,
		}
		got := namespaceKinds(full)
		if len(got) != len(wantKinds) {
			t.Fatalf("transition kinds = %v, want %v", got, wantKinds)
		}
		for i := range wantKinds {
			if got[i] != wantKinds[i] {
				t.Fatalf("frame %d kind = %s, want %s", i, got[i], wantKinds[i])
			}
			if i > 0 && full[i].Ts.Before(full[i-1].Ts) {
				t.Fatalf("frames not ts-ordered at %d", i)
			}
		}
		var step domain.StepStatusPayload
		if err := json.Unmarshal(full[1].Payload, &step); err != nil {
			t.Fatalf("step payload: %v", err)
		}
		if step.Name != "charge" || step.Status != string(domain.StepRunning) {
			t.Fatalf("first step frame = %+v", step)
		}

		// Resume from the cursor at the third frame's ts (the CompleteStep). The window is
		// ts >= since, so it returns that frame and everything after it - no earlier frame,
		// no missing frame. The boundary frame repeats (at-least-once); (run_id, seq) dedupes.
		cursor := full[2].Ts
		resumed, err := store.ListNamespaceTimeline(ctx, domain.ListNamespaceTimelineOptions{
			NamespaceID: "ns-a", Kinds: domain.TransitionTimelineKinds, Since: cursor,
		})
		if err != nil {
			t.Fatalf("list resumed: %v", err)
		}
		if len(resumed) != 2 {
			t.Fatalf("resumed frames = %d, want 2 (from the cursor forward)", len(resumed))
		}
		for _, f := range resumed {
			if f.Ts.Before(cursor) {
				t.Fatalf("resumed frame ts %v precedes cursor %v", f.Ts, cursor)
			}
		}
		// No gap: the frames before the cursor plus the resumed set cover every frame, with
		// exactly the boundary frame (r1, seq) overlapping.
		key := func(f domain.NamespaceTimelineFrame) string { return fmt.Sprintf("%s:%d", f.RunID, f.Seq) }
		union := map[string]bool{}
		for _, f := range full[:2] {
			union[key(f)] = true
		}
		for _, f := range resumed {
			union[key(f)] = true
		}
		if len(union) != 4 {
			t.Fatalf("pre-cursor + resumed cover %d distinct frames, want all 4", len(union))
		}
	})
}

func namespaceKinds(frames []domain.NamespaceTimelineFrame) []domain.TimelineKind {
	out := make([]domain.TimelineKind, len(frames))
	for i, f := range frames {
		out[i] = f.Kind
	}
	return out
}

func kinds(frames []domain.TimelineFrame) []domain.TimelineKind {
	out := make([]domain.TimelineKind, len(frames))
	for i, f := range frames {
		out[i] = f.Kind
	}
	return out
}

func TestTimelineRecordsStatusTransitionsInOrder(t *testing.T) {
	withStore(t, func(t *testing.T, store *sqlstore.Store) {
		ctx := context.Background()
		mustCreateRun(t, store, "r1")

		if err := store.UpdateRunStatus(ctx, "r1", domain.RunRunning); err != nil {
			t.Fatalf("update status: %v", err)
		}
		if err := store.StartStep(ctx, domain.StartStepInput{
			RunID: "r1", Name: "charge", Index: 0, Attempt: 1, Status: domain.StepRunning,
		}); err != nil {
			t.Fatalf("start step: %v", err)
		}
		if err := store.CompleteStep(ctx, domain.CompleteStepInput{
			RunID: "r1", Name: "charge", Attempt: 1, Output: []byte(`{"ok":true}`),
		}); err != nil {
			t.Fatalf("complete step: %v", err)
		}
		if _, err := store.CompleteRun(ctx, "r1", []byte(`{"done":true}`)); err != nil {
			t.Fatalf("complete run: %v", err)
		}

		frames, err := store.ListRunTimeline(ctx, domain.ListRunTimelineOptions{RunID: "r1"})
		if err != nil {
			t.Fatalf("list timeline: %v", err)
		}
		want := []domain.TimelineKind{
			domain.TimelineKindRunStatus, domain.TimelineKindStepStatus,
			domain.TimelineKindStepStatus, domain.TimelineKindRunStatus,
		}
		if got := kinds(frames); len(got) != len(want) {
			t.Fatalf("kinds = %v, want %v", got, want)
		}
		for i := range want {
			if frames[i].Kind != want[i] {
				t.Fatalf("frame %d kind = %s, want %s", i, frames[i].Kind, want[i])
			}
			if i > 0 && frames[i].Seq <= frames[i-1].Seq {
				t.Fatalf("seq not ascending at %d: %d then %d", i, frames[i-1].Seq, frames[i].Seq)
			}
		}

		var step domain.StepStatusPayload
		if err := json.Unmarshal(frames[1].Payload, &step); err != nil {
			t.Fatalf("step payload: %v", err)
		}
		if step.Name != "charge" || step.Status != string(domain.StepRunning) {
			t.Fatalf("step frame = %+v", step)
		}
		var run domain.RunStatusPayload
		if err := json.Unmarshal(frames[3].Payload, &run); err != nil {
			t.Fatalf("run payload: %v", err)
		}
		if run.Status != string(domain.RunSucceeded) {
			t.Fatalf("terminal frame status = %q", run.Status)
		}
	})
}

func TestTimelineSkipsNoOpTransition(t *testing.T) {
	withStore(t, func(t *testing.T, store *sqlstore.Store) {
		ctx := context.Background()
		mustCreateRun(t, store, "r1")
		if err := store.CancelRun(ctx, "r1"); err != nil {
			t.Fatalf("cancel: %v", err)
		}
		before, _ := store.ListRunTimeline(ctx, domain.ListRunTimelineOptions{RunID: "r1"})

		// Terminal: UpdateRunStatus is guarded out, so no frame is appended.
		if err := store.UpdateRunStatus(ctx, "r1", domain.RunRunning); err != nil {
			t.Fatalf("update status: %v", err)
		}
		after, _ := store.ListRunTimeline(ctx, domain.ListRunTimelineOptions{RunID: "r1"})
		if len(after) != len(before) {
			t.Fatalf("no-op transition added a frame: %d -> %d", len(before), len(after))
		}
		if len(before) != 1 || before[0].Kind != domain.TimelineKindRunStatus {
			t.Fatalf("cancel frames = %v, want one run_status", kinds(before))
		}
	})
}

// Both the step writers and CancelRun touch the run row and a step row; if they
// took those locks in opposite orders they could deadlock on Postgres. Racing a
// cancel against a step completion many times must never surface a database error.
func TestConcurrentCancelAndCompleteDoNotDeadlock(t *testing.T) {
	withStore(t, func(t *testing.T, store *sqlstore.Store) {
		ctx := context.Background()
		for i := 0; i < 30; i++ {
			runID := fmt.Sprintf("r%d", i)
			mustCreateRun(t, store, runID)
			if err := store.StartStep(ctx, domain.StartStepInput{
				RunID: runID, Name: "work", Index: 0, Attempt: 1, Status: domain.StepRunning,
			}); err != nil {
				t.Fatalf("start step: %v", err)
			}

			var wg sync.WaitGroup
			errs := make([]error, 2)
			wg.Add(2)
			go func() {
				defer wg.Done()
				errs[0] = store.CompleteStep(ctx, domain.CompleteStepInput{
					RunID: runID, Name: "work", Attempt: 1, Output: []byte(`{}`),
				})
			}()
			go func() {
				defer wg.Done()
				errs[1] = store.CancelRun(ctx, runID)
			}()
			wg.Wait()

			for j, err := range errs {
				if err != nil && !errors.Is(err, domain.ErrRunTerminal) && !errors.Is(err, domain.ErrRunNotFound) {
					t.Fatalf("iter %d op %d: unexpected error (possible deadlock): %v", i, j, err)
				}
			}
		}
	})
}

func TestNamespaceTimelineFiltersToNamespaceAndRunStatus(t *testing.T) {
	withStore(t, func(t *testing.T, store *sqlstore.Store) {
		ctx := context.Background()
		mk := func(id, namespace string) {
			if _, err := store.CreateRun(ctx, domain.CreateRunInput{
				ID: id, NamespaceID: namespace, WorkflowName: "wf", App: "demo", Input: []byte(`{}`),
			}); err != nil {
				t.Fatalf("create run %s: %v", id, err)
			}
		}
		mk("a1", "namespace-a")
		mk("a2", "namespace-a")
		mk("b1", "namespace-b")
		for _, id := range []string{"a1", "a2", "b1"} {
			if err := store.UpdateRunStatus(ctx, id, domain.RunRunning); err != nil {
				t.Fatalf("update status %s: %v", id, err)
			}
		}
		// A log and a step row in namespace-a must NOT surface on the namespace run-status stream.
		if err := store.AppendRunLogs(ctx, "a1", 1, nil,
			[]protocol.LogLine{{Level: "info", Message: "hi", Scope: "@root", Index: 0}}); err != nil {
			t.Fatalf("append log: %v", err)
		}
		if err := store.StartStep(ctx, domain.StartStepInput{
			RunID: "a1", Name: "s", Index: 0, Attempt: 1, Status: domain.StepRunning,
		}); err != nil {
			t.Fatalf("start step: %v", err)
		}

		frames, err := store.ListNamespaceTimeline(ctx, domain.ListNamespaceTimelineOptions{NamespaceID: "namespace-a"})
		if err != nil {
			t.Fatalf("list namespace timeline: %v", err)
		}
		if len(frames) != 2 {
			t.Fatalf("namespace-a frames = %d, want 2 (run_status only, no log/step)", len(frames))
		}
		seen := map[string]bool{}
		for _, f := range frames {
			if f.Kind != domain.TimelineKindRunStatus {
				t.Fatalf("frame kind = %s, want run_status", f.Kind)
			}
			seen[f.RunID] = true
			var p domain.RunStatusPayload
			if err := json.Unmarshal(f.Payload, &p); err != nil {
				t.Fatalf("payload: %v", err)
			}
			if p.Status != string(domain.RunRunning) {
				t.Fatalf("status = %q, want running", p.Status)
			}
		}
		if !seen["a1"] || !seen["a2"] || seen["b1"] {
			t.Fatalf("namespace-a run ids = %v, want a1+a2 only", seen)
		}

		bFrames, err := store.ListNamespaceTimeline(ctx, domain.ListNamespaceTimelineOptions{NamespaceID: "namespace-b"})
		if err != nil {
			t.Fatalf("list namespace-b: %v", err)
		}
		if len(bFrames) != 1 || bFrames[0].RunID != "b1" {
			t.Fatalf("namespace-b frames = %d, want one b1", len(bFrames))
		}

		// Since is an inclusive ts bound: at the frame ts it includes, strictly after excludes.
		at := frames[0].Ts
		incl, _ := store.ListNamespaceTimeline(ctx, domain.ListNamespaceTimelineOptions{NamespaceID: "namespace-a", Since: at})
		if len(incl) != 2 {
			t.Fatalf("Since=ts (inclusive) = %d, want 2", len(incl))
		}
		after, _ := store.ListNamespaceTimeline(ctx, domain.ListNamespaceTimelineOptions{NamespaceID: "namespace-a", Since: at.Add(time.Second)})
		if len(after) != 0 {
			t.Fatalf("Since=ts+1s = %d, want 0", len(after))
		}
	})
}

func TestAppendAIChunkTenantScopedAndOrdered(t *testing.T) {
	withStore(t, func(t *testing.T, store *sqlstore.Store) {
		ctx := context.Background()
		if _, err := store.CreateRun(ctx, domain.CreateRunInput{ID: "r1", NamespaceID: "ns-a", WorkflowName: "wf", App: "demo", Input: []byte(`{}`)}); err != nil {
			t.Fatalf("create run: %v", err)
		}

		ttft := 238
		if err := store.AppendAIChunk(ctx, "ns-a", "r1", domain.AIChunkPayload{Step: "gen", Attempt: 1, Index: 0, Delta: "Hello ", TTFTMs: &ttft}); err != nil {
			t.Fatalf("append chunk 0: %v", err)
		}
		if err := store.AppendAIChunk(ctx, "ns-a", "r1", domain.AIChunkPayload{Step: "gen", Attempt: 1, Index: 1, Delta: "world"}); err != nil {
			t.Fatalf("append chunk 1: %v", err)
		}

		// A chunk from another tenant, or for a missing run, is dropped as not-found
		// (no existence leak) and appends nothing.
		if err := store.AppendAIChunk(ctx, "ns-b", "r1", domain.AIChunkPayload{Step: "gen", Attempt: 1, Index: 2, Delta: "leak"}); !errors.Is(err, domain.ErrRunNotFound) {
			t.Fatalf("cross-namespace append = %v, want ErrRunNotFound", err)
		}
		if err := store.AppendAIChunk(ctx, "ns-a", "ghost", domain.AIChunkPayload{Step: "gen", Delta: "x"}); !errors.Is(err, domain.ErrRunNotFound) {
			t.Fatalf("missing-run append = %v, want ErrRunNotFound", err)
		}

		frames, err := store.ListRunTimeline(ctx, domain.ListRunTimelineOptions{RunID: "r1"})
		if err != nil {
			t.Fatalf("list timeline: %v", err)
		}
		var chunks []domain.AIChunkPayload
		for _, f := range frames {
			if f.Kind != domain.TimelineKindAIChunk {
				continue
			}
			var p domain.AIChunkPayload
			if err := json.Unmarshal(f.Payload, &p); err != nil {
				t.Fatalf("decode chunk: %v", err)
			}
			chunks = append(chunks, p)
		}
		if len(chunks) != 2 {
			t.Fatalf("ai_chunk rows = %d, want 2 (cross-namespace + missing dropped)", len(chunks))
		}
		if chunks[0].Delta != "Hello " || chunks[0].Index != 0 || chunks[0].TTFTMs == nil || *chunks[0].TTFTMs != 238 {
			t.Fatalf("chunk 0 = %+v", chunks[0])
		}
		if chunks[1].Delta != "world" || chunks[1].Index != 1 || chunks[1].TTFTMs != nil {
			t.Fatalf("chunk 1 = %+v", chunks[1])
		}
	})
}

func TestTimelineInterleavesLogsAndStatusWithCursor(t *testing.T) {
	withStore(t, func(t *testing.T, store *sqlstore.Store) {
		ctx := context.Background()
		mustCreateRun(t, store, "r1")

		if err := store.UpdateRunStatus(ctx, "r1", domain.RunRunning); err != nil {
			t.Fatalf("update status: %v", err)
		}
		if err := store.AppendRunLogs(ctx, "r1", 1, nil,
			[]protocol.LogLine{{Level: "info", Message: "hi", Scope: "@root", Index: 0}}); err != nil {
			t.Fatalf("append log: %v", err)
		}
		if _, err := store.CompleteRun(ctx, "r1", []byte(`{}`)); err != nil {
			t.Fatalf("complete run: %v", err)
		}

		all, err := store.ListRunTimeline(ctx, domain.ListRunTimelineOptions{RunID: "r1"})
		if err != nil {
			t.Fatalf("list timeline: %v", err)
		}
		if got := kinds(all); len(got) != 3 {
			t.Fatalf("kinds = %v, want 3 (run_status, log, run_status)", got)
		}
		if all[1].Kind != domain.TimelineKindLog {
			t.Fatalf("log not interleaved: %v", kinds(all))
		}

		// The log timeline view filters to log rows only.
		logs, err := store.ListRunLogs(ctx, domain.ListRunLogsOptions{RunID: "r1"})
		if err != nil {
			t.Fatalf("list logs: %v", err)
		}
		if len(logs) != 1 {
			t.Fatalf("logs = %d, want 1", len(logs))
		}

		// ?from resumes strictly past a seq.
		rest, err := store.ListRunTimeline(ctx, domain.ListRunTimelineOptions{RunID: "r1", From: all[0].Seq})
		if err != nil {
			t.Fatalf("list from: %v", err)
		}
		if len(rest) != 2 || rest[0].Seq <= all[0].Seq {
			t.Fatalf("cursor did not advance: %v", kinds(rest))
		}
	})
}
