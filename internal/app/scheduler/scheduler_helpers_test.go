package scheduler

import (
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
)

const (
	testEngineID = "engine-test"
	testLeaseMs  = 60_000
)

func discardLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func newSchedulerWithWorkers(stepper stepper, q domain.Queue, store Store, workers int) *Scheduler {
	return New(Deps{
		Orchestrator: stepper,
		Queue:        q,
		Store:        store,
		Clock:        fake.NewClock(time.Now()),
		Log:          discardLogger(),
		EngineID:     testEngineID,
		Workers:      workers,
		LeaseMs:      testLeaseMs,
	})
}

func waitFor(t *testing.T, cond func() bool, d time.Duration, what string) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func waitClosed(t *testing.T, ch <-chan struct{}, d time.Duration, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(d):
		t.Fatalf("timed out waiting for %s", what)
	}
}
