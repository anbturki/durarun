package sqlstore_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
)

func ctrlStore(t *testing.T) *sqlstore.Store {
	t.Helper()
	store := openPG(t, fake.NewClock(time.Now()))
	return store
}

func ctrlSeed(t *testing.T, s *sqlstore.Store, id string) {
	t.Helper()
	if _, err := s.CreateRun(context.Background(), domain.CreateRunInput{NamespaceID: domain.DefaultNamespaceID, ID: id, WorkflowName: "wf", App: "app"}); err != nil {
		t.Fatalf("create run: %v", err)
	}
}

func runStatus(t *testing.T, s *sqlstore.Store, id string) domain.RunStatus {
	t.Helper()
	run, err := s.GetRun(context.Background(), id)
	if err != nil {
		t.Fatalf("get run: %v", err)
	}
	return run.Status
}

func TestPauseRun(t *testing.T) {
	ctx := context.Background()
	s := ctrlStore(t)
	ctrlSeed(t, s, "run-1")

	if err := s.PauseRun(ctx, "run-1", domain.PausedBy{Reason: domain.PauseManual}); err != nil {
		t.Fatalf("pause: %v", err)
	}
	if got := runStatus(t, s, "run-1"); got != domain.RunPaused {
		t.Fatalf("status = %q, want paused", got)
	}
	// idempotent
	if err := s.PauseRun(ctx, "run-1", domain.PausedBy{Reason: domain.PauseManual}); err != nil {
		t.Fatalf("re-pause: %v", err)
	}
}

func TestPauseRunErrors(t *testing.T) {
	ctx := context.Background()
	s := ctrlStore(t)

	if err := s.PauseRun(ctx, "missing", domain.PausedBy{Reason: domain.PauseManual}); !errors.Is(err, domain.ErrRunNotFound) {
		t.Fatalf("pause missing = %v, want ErrRunNotFound", err)
	}
	ctrlSeed(t, s, "run-1")
	if err := s.CancelRun(ctx, "run-1"); err != nil {
		t.Fatalf("cancel: %v", err)
	}
	if err := s.PauseRun(ctx, "run-1", domain.PausedBy{Reason: domain.PauseManual}); !errors.Is(err, domain.ErrRunTerminal) {
		t.Fatalf("pause terminal = %v, want ErrRunTerminal", err)
	}
}

func TestResumeRun(t *testing.T) {
	ctx := context.Background()
	s := ctrlStore(t)
	ctrlSeed(t, s, "run-1")
	if err := s.PauseRun(ctx, "run-1", domain.PausedBy{Reason: domain.PauseManual}); err != nil {
		t.Fatalf("pause: %v", err)
	}
	if err := s.ResumeRun(ctx, "run-1"); err != nil {
		t.Fatalf("resume: %v", err)
	}
	if got := runStatus(t, s, "run-1"); got != domain.RunQueued {
		t.Fatalf("status = %q, want queued", got)
	}
}

func TestResumeRunErrors(t *testing.T) {
	ctx := context.Background()
	s := ctrlStore(t)

	if err := s.ResumeRun(ctx, "missing"); !errors.Is(err, domain.ErrRunNotFound) {
		t.Fatalf("resume missing = %v, want ErrRunNotFound", err)
	}
	ctrlSeed(t, s, "run-1") // queued, not paused
	if err := s.ResumeRun(ctx, "run-1"); !errors.Is(err, domain.ErrRunNotPaused) {
		t.Fatalf("resume not-paused = %v, want ErrRunNotPaused", err)
	}
}

// Pause records why a run was paused; resume clears that provenance.
func TestPauseRunRecordsProvenance(t *testing.T) {
	ctx := context.Background()
	s := ctrlStore(t)
	ctrlSeed(t, s, "run-1")

	if err := s.PauseRun(ctx, "run-1", domain.PausedBy{Reason: domain.PauseManual, Detail: "paused for review"}); err != nil {
		t.Fatalf("pause: %v", err)
	}
	run, err := s.GetRun(ctx, "run-1")
	if err != nil {
		t.Fatalf("get run: %v", err)
	}
	if run.PausedBy == nil {
		t.Fatal("PausedBy = nil, want manual provenance")
	}
	if run.PausedBy.Reason != domain.PauseManual || run.PausedBy.Detail != "paused for review" {
		t.Fatalf("PausedBy = %+v, want {manual, paused for review}", *run.PausedBy)
	}

	if err := s.ResumeRun(ctx, "run-1"); err != nil {
		t.Fatalf("resume: %v", err)
	}
	run, err = s.GetRun(ctx, "run-1")
	if err != nil {
		t.Fatalf("get run: %v", err)
	}
	if run.PausedBy != nil {
		t.Fatalf("PausedBy = %+v after resume, want nil", *run.PausedBy)
	}
}

// A paused run must not be moved off paused by the generic status updater - the
// path an in-flight cycle uses to set running/waiting. Otherwise a pause that
// races an active run is silently lost.
func TestUpdateRunStatusRespectsPaused(t *testing.T) {
	ctx := context.Background()
	s := ctrlStore(t)
	ctrlSeed(t, s, "run-1")
	if err := s.PauseRun(ctx, "run-1", domain.PausedBy{Reason: domain.PauseManual}); err != nil {
		t.Fatalf("pause: %v", err)
	}
	for _, st := range []domain.RunStatus{domain.RunRunning, domain.RunWaiting} {
		if err := s.UpdateRunStatus(ctx, "run-1", st); err != nil {
			t.Fatalf("update to %s: %v", st, err)
		}
		if got := runStatus(t, s, "run-1"); got != domain.RunPaused {
			t.Fatalf("after update to %s, status = %q, want paused", st, got)
		}
	}
}

func TestClaimRunSkipsPaused(t *testing.T) {
	ctx := context.Background()
	s := ctrlStore(t)
	ctrlSeed(t, s, "run-1")
	if err := s.PauseRun(ctx, "run-1", domain.PausedBy{Reason: domain.PauseManual}); err != nil {
		t.Fatalf("pause: %v", err)
	}
	claim, err := s.ClaimRun(ctx, "run-1", "engine-1", 60_000)
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	if claim.Claimed {
		t.Fatal("a paused run must not be claimable")
	}
}

func TestSuspendForAttention(t *testing.T) {
	ctx := context.Background()
	s := ctrlStore(t)
	ctrlSeed(t, s, "run-1")

	if err := s.SuspendForAttention(ctx, "run-1"); err != nil {
		t.Fatalf("suspend: %v", err)
	}
	if got := runStatus(t, s, "run-1"); got != domain.RunNeedsAttention {
		t.Fatalf("status = %q, want needs_attention", got)
	}
	// idempotent
	if err := s.SuspendForAttention(ctx, "run-1"); err != nil {
		t.Fatalf("re-suspend: %v", err)
	}
}

func TestSuspendForAttentionErrors(t *testing.T) {
	ctx := context.Background()
	s := ctrlStore(t)

	if err := s.SuspendForAttention(ctx, "missing"); !errors.Is(err, domain.ErrRunNotFound) {
		t.Fatalf("suspend missing = %v, want ErrRunNotFound", err)
	}
	ctrlSeed(t, s, "run-1")
	if err := s.CancelRun(ctx, "run-1"); err != nil {
		t.Fatalf("cancel: %v", err)
	}
	if err := s.SuspendForAttention(ctx, "run-1"); !errors.Is(err, domain.ErrRunTerminal) {
		t.Fatalf("suspend terminal = %v, want ErrRunTerminal", err)
	}
}

func TestResumeFromAttention(t *testing.T) {
	ctx := context.Background()
	s := ctrlStore(t)
	ctrlSeed(t, s, "run-1")
	if err := s.SuspendForAttention(ctx, "run-1"); err != nil {
		t.Fatalf("suspend: %v", err)
	}
	if err := s.ResumeFromAttention(ctx, "run-1"); err != nil {
		t.Fatalf("resume: %v", err)
	}
	if got := runStatus(t, s, "run-1"); got != domain.RunQueued {
		t.Fatalf("status = %q, want queued", got)
	}
}

func TestResumeFromAttentionErrors(t *testing.T) {
	ctx := context.Background()
	s := ctrlStore(t)

	if err := s.ResumeFromAttention(ctx, "missing"); !errors.Is(err, domain.ErrRunNotFound) {
		t.Fatalf("resume missing = %v, want ErrRunNotFound", err)
	}
	ctrlSeed(t, s, "run-1") // queued, not needs_attention
	if err := s.ResumeFromAttention(ctx, "run-1"); !errors.Is(err, domain.ErrRunNotAwaitingAttention) {
		t.Fatalf("resume not-attention = %v, want ErrRunNotAwaitingAttention", err)
	}
}

// A needs_attention run must not be moved off by the generic status updater - the
// same suspended-durable guarantee paused has, so an approval that races an active
// run's in-flight cycle is never silently lost.
func TestUpdateRunStatusRespectsNeedsAttention(t *testing.T) {
	ctx := context.Background()
	s := ctrlStore(t)
	ctrlSeed(t, s, "run-1")
	if err := s.SuspendForAttention(ctx, "run-1"); err != nil {
		t.Fatalf("suspend: %v", err)
	}
	for _, st := range []domain.RunStatus{domain.RunRunning, domain.RunWaiting} {
		if err := s.UpdateRunStatus(ctx, "run-1", st); err != nil {
			t.Fatalf("update to %s: %v", st, err)
		}
		if got := runStatus(t, s, "run-1"); got != domain.RunNeedsAttention {
			t.Fatalf("after update to %s, status = %q, want needs_attention", st, got)
		}
	}
}

func TestClaimRunSkipsNeedsAttention(t *testing.T) {
	ctx := context.Background()
	s := ctrlStore(t)
	ctrlSeed(t, s, "run-1")
	if err := s.SuspendForAttention(ctx, "run-1"); err != nil {
		t.Fatalf("suspend: %v", err)
	}
	claim, err := s.ClaimRun(ctx, "run-1", "engine-1", 60_000)
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	if claim.Claimed {
		t.Fatal("a needs_attention run must not be claimable")
	}
}

// countPauseFrames tallies the run_status frames that record a transition into paused.
func countPauseFrames(t *testing.T, s *sqlstore.Store, runID string) int {
	t.Helper()
	frames, err := s.ListRunTimeline(context.Background(), domain.ListRunTimelineOptions{RunID: runID})
	if err != nil {
		t.Fatalf("list timeline: %v", err)
	}
	n := 0
	for _, f := range frames {
		if f.Kind != domain.TimelineKindRunStatus {
			continue
		}
		var p domain.RunStatusPayload
		if err := json.Unmarshal(f.Payload, &p); err != nil {
			t.Fatalf("decode run_status frame: %v (%s)", err, f.Payload)
		}
		if p.Status == string(domain.RunPaused) {
			n++
		}
	}
	return n
}

// Two engines racing to pause the same running run must leave exactly one pause frame.
// The pause transition is guarded on the still-running precondition, so only the engine
// that actually moves the run into paused writes a frame - the loser finds it already
// paused and appends nothing, rather than dirtying the status timeline with a duplicate.
func TestConcurrentPauseWritesOneFrame(t *testing.T) {
	ctx := context.Background()
	s := ctrlStore(t)
	ctrlSeed(t, s, "run-1")
	if err := s.UpdateRunStatus(ctx, "run-1", domain.RunRunning); err != nil {
		t.Fatalf("run running: %v", err)
	}

	const engines = 8
	start := make(chan struct{})
	errs := make(chan error, engines)
	var wg sync.WaitGroup
	for range engines {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			errs <- s.PauseRun(ctx, "run-1", domain.PausedBy{Reason: domain.PauseManual})
		}()
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent pause: %v", err)
		}
	}

	if got := runStatus(t, s, "run-1"); got != domain.RunPaused {
		t.Fatalf("status = %q, want paused", got)
	}
	if n := countPauseFrames(t, s, "run-1"); n != 1 {
		t.Fatalf("pause frames = %d, want exactly 1 (%d engines raced)", n, engines)
	}
}

// A re-pause must not append a second frame, but it must still re-stamp the provenance,
// so the latest pause is the one the run reports.
func TestRePauseRestampsProvenanceWithoutDuplicateFrame(t *testing.T) {
	ctx := context.Background()
	s := ctrlStore(t)
	ctrlSeed(t, s, "run-1")

	if err := s.PauseRun(ctx, "run-1", domain.PausedBy{Reason: domain.PauseManual, Detail: "first"}); err != nil {
		t.Fatalf("first pause: %v", err)
	}
	if err := s.PauseRun(ctx, "run-1", domain.PausedBy{Reason: domain.PauseManual}); err != nil {
		t.Fatalf("manual re-pause: %v", err)
	}

	if n := countPauseFrames(t, s, "run-1"); n != 1 {
		t.Fatalf("pause frames = %d, want exactly 1 (the re-pause must not add one)", n)
	}
	run, err := s.GetRun(ctx, "run-1")
	if err != nil {
		t.Fatalf("get run: %v", err)
	}
	if run.PausedBy == nil || run.PausedBy.Reason != domain.PauseManual || run.PausedBy.Detail != "" {
		t.Fatalf("PausedBy = %+v, want the re-pause to have overwritten the first provenance", run.PausedBy)
	}
}
