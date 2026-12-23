package scheduler

import (
	"context"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/enginetest/testpg"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
)

// This file keeps a REAL store on purpose. The cap is applied by ClaimRun inside its own
// transaction - two engines both reading "< limit" and both claiming is exactly what the
// SQL prevents - so a fake reproducing it would only be asserting the fake. Recorded at
// checklist 4.3.7.3.

func newRealStore(t *testing.T) *sqlstore.Store {
	t.Helper()
	store := testpg.Open(t, fake.NewClock(time.Now()))
	return store
}

func TestConcurrencyCapHoldsUnderPool(t *testing.T) {
	store := newRealStore(t)
	ctx0 := context.Background()
	if err := store.RegisterWorkflow(ctx0, domain.WorkflowDefinition{NamespaceID: domain.DefaultNamespaceID, Name: "wf", App: "app"}); err != nil {
		t.Fatalf("register workflow: %v", err)
	}
	ids := []string{"c1", "c2", "c3", "c4"}
	for _, id := range ids {
		if _, err := store.CreateRun(ctx0, domain.CreateRunInput{
			NamespaceID: domain.DefaultNamespaceID,
			ID:          id, WorkflowName: "wf", App: "app", ConcurrencyKey: "k", ConcurrencyLimit: 2,
		}); err != nil {
			t.Fatalf("create run %s: %v", id, err)
		}
	}
	q := newFakeQueue()
	probe := newConcProbe(2)
	sched := newSchedulerWithWorkers(probe, q, store, len(ids))

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); sched.Run(ctx) }()
	for _, id := range ids {
		q.ready <- domain.ReadyRun{RunID: id}
	}
	waitClosed(t, probe.reachedCh, 2*time.Second, "two runs in flight under the cap")
	waitFor(t, func() bool { return len(q.enqueues()) >= 2 }, 2*time.Second, "capped runs re-enqueued")
	if got := probe.peakVal(); got != 2 {
		t.Fatalf("peak concurrency in scope = %d, want 2 (the cap)", got)
	}
	close(probe.release)
	cancel()
	waitClosed(t, done, 2*time.Second, "scheduler shutdown")
}
