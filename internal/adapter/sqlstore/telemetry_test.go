package sqlstore_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/enginetest/testpg"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
	"github.com/anbturki/durarun/protocol"
)

type fakeTelemetry struct {
	mu     sync.Mutex
	frames []domain.TelemetryFrame
}

func (f *fakeTelemetry) PublishTimeline(fr domain.TelemetryFrame) {
	f.mu.Lock()
	f.frames = append(f.frames, fr)
	f.mu.Unlock()
}

func (f *fakeTelemetry) snapshot() []domain.TelemetryFrame {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]domain.TelemetryFrame(nil), f.frames...)
}

// TestTelemetryPublishesCommittedFramesOnce asserts the store broadcasts exactly the
// timeline rows it commits - same seqs, same order - and that a log re-emitted on
// replay (ON CONFLICT no-op, no row written) is not broadcast a second time.
func TestTelemetryPublishesCommittedFramesOnce(t *testing.T) {
	run := func(t *testing.T, open func(tele domain.TelemetryPublisher) *sqlstore.Store) {
		tele := &fakeTelemetry{}
		store := open(tele)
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
		logs := []protocol.LogLine{{Level: "info", Message: "charged", Scope: "charge", Index: 0}}
		if err := store.AppendRunLogs(ctx, "r1", 1, map[string]int{"charge": 1}, logs); err != nil {
			t.Fatalf("append logs: %v", err)
		}
		// Same log again: dedupe_id collides, the insert no-ops, so no new frame.
		if err := store.AppendRunLogs(ctx, "r1", 1, map[string]int{"charge": 1}, logs); err != nil {
			t.Fatalf("append logs (replay): %v", err)
		}

		published := tele.snapshot()
		persisted, err := store.ListRunTimeline(ctx, domain.ListRunTimelineOptions{RunID: "r1"})
		if err != nil {
			t.Fatalf("list timeline: %v", err)
		}
		if len(published) != len(persisted) {
			t.Fatalf("published %d frames, persisted %d", len(published), len(persisted))
		}
		wantKinds := []domain.TimelineKind{
			domain.TimelineKindRunStatus, domain.TimelineKindStepStatus,
			domain.TimelineKindStepStatus, domain.TimelineKindRunStatus,
			domain.TimelineKindLog,
		}
		logCount := 0
		for i, f := range published {
			if f.Kind != wantKinds[i] {
				t.Fatalf("frame %d kind = %s, want %s", i, f.Kind, wantKinds[i])
			}
			if f.Seq != persisted[i].Seq {
				t.Fatalf("frame %d seq = %d, persisted %d", i, f.Seq, persisted[i].Seq)
			}
			if f.RunID != "r1" || f.NamespaceID == "" {
				t.Fatalf("frame %d ids = (run %q, namespace %q), want run r1 with a namespace", i, f.RunID, f.NamespaceID)
			}
			if f.Kind == domain.TimelineKindLog {
				logCount++
			}
		}
		if logCount != 1 {
			t.Fatalf("log frames published = %d, want 1 (replay must not re-broadcast)", logCount)
		}
	}

	clk := fake.NewClock(time.Unix(0, 0))
	run(t, func(tele domain.TelemetryPublisher) *sqlstore.Store {
		return testpg.Open(t, clk, sqlstore.WithTelemetry(tele))
	})
}
