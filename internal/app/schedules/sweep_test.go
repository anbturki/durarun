package schedules_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/enginetest/testpg"
	"github.com/anbturki/durarun/internal/adapter/cronparse"
	"github.com/anbturki/durarun/internal/app/schedules"
)

type recordingStarter struct {
	mu      sync.Mutex
	started []string
}

func (s *recordingStarter) TriggerWorkflow(_ context.Context, in domain.TriggerWorkflowInput) (domain.TriggerOutcome, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.started = append(s.started, in.NamespaceID)
	return domain.TriggerOutcome{Workflow: in.Workflow, App: in.App, RunID: "run_" + in.NamespaceID}, nil
}

func (s *recordingStarter) Cancel(context.Context, string) error { return nil }

func (s *recordingStarter) startedIn(namespaceID string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, started := range s.started {
		if started == namespaceID {
			return true
		}
	}
	return false
}

// More never-firing schedules than one sweep reads (stored before the expression was
// refused, so their next fire is the zero time) must not keep another namespace's due
// schedule from firing.
func TestSchedulesThatNeverFireDoNotStarveOthers(t *testing.T) {
	ctx := context.Background()
	clk := fake.NewClock(time.Now())
	store := testpg.Open(t, clk)
	for _, namespace := range []string{"prj_stuck", "prj_live"} {
		if _, err := store.EnsureNamespace(ctx, domain.NamespaceSpec{ID: namespace}); err != nil {
			t.Fatalf("ensure %s: %v", namespace, err)
		}
	}
	const stuck = 101
	for i := range stuck {
		put(t, store, domain.WorkflowSchedule{ID: fmt.Sprintf("wfs_stuck_%03d", i), NamespaceID: "prj_stuck", Cron: "0 0 30 2 *"})
	}
	put(t, store, domain.WorkflowSchedule{ID: "wfs_live", NamespaceID: "prj_live", Cron: "* * * * *", NextFireAt: clk.Now().Add(-time.Second)})

	starter := &recordingStarter{}
	service := schedules.New(schedules.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Starter: starter, Cron: cronparse.New(), Clock: clk,
		Log: slog.New(slog.NewTextHandler(io.Discard, nil)), Interval: 20 * time.Millisecond,
	})
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { defer close(done); service.Run(runCtx) }()
	defer func() { stop(); <-done }()

	deadline := time.Now().Add(3 * time.Second)
	for !starter.startedIn("prj_live") {
		if time.Now().After(deadline) {
			t.Fatal("the live schedule never fired: never-firing schedules hold the due list")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if starter.startedIn("prj_stuck") {
		t.Fatal("a schedule that never fires started a run")
	}
	due, err := store.DueSchedules(ctx, clk.Now(), stuck+1)
	if err != nil {
		t.Fatalf("due schedules: %v", err)
	}
	if len(due) != 0 {
		t.Fatalf("%d schedules still due, want none: a never-firing schedule leaves the due list", len(due))
	}
}

func put(t *testing.T, store schedules.Store, sch domain.WorkflowSchedule) {
	t.Helper()
	putWith(t, store, sch, nil)
}

func putWith(t *testing.T, store schedules.Store, sch domain.WorkflowSchedule, paused *bool) {
	t.Helper()
	sch.App, sch.Workflow, sch.Timezone = "app", "report", "UTC"
	sch.Overlap, sch.MissedFire, sch.CatchUpWindow = domain.ScheduleOverlapAllowAll, domain.MissedFireOnce, time.Hour
	if _, _, err := store.PutSchedule(context.Background(), sch, paused, 0); err != nil {
		t.Fatalf("put %s: %v", sch.ID, err)
	}
}

// refusingStarter refuses every start until a runner registers, as the controller does
// while an engine that just started waits for its workers to dial back in.
type refusingStarter struct {
	recordingStarter
	registered atomic.Bool
	inputs     []string
}

func (s *refusingStarter) TriggerWorkflow(ctx context.Context, in domain.TriggerWorkflowInput) (domain.TriggerOutcome, error) {
	if !s.registered.Load() {
		return domain.TriggerOutcome{}, domain.ErrRunnerNotFound
	}
	s.mu.Lock()
	s.inputs = append(s.inputs, string(in.Input))
	s.mu.Unlock()
	return s.recordingStarter.TriggerWorkflow(ctx, in)
}

func (s *refusingStarter) started() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.inputs)
}

// An engine down across several ticks of a fire_once schedule
// fires one run for the newest tick, though its workers dial back in only after it starts.
func TestAfterARestartTheCatchUpTickWaitsForWorkersToReconnect(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 10, 30, 19, 35, 20, 0, time.UTC)
	clk := fake.NewClock(now)
	store := testpg.Open(t, clk)
	if _, err := store.EnsureNamespace(ctx, domain.NamespaceSpec{ID: "prj_restart"}); err != nil {
		t.Fatalf("ensure: %v", err)
	}
	put(t, store, domain.WorkflowSchedule{ID: "wfs_restart", NamespaceID: "prj_restart", Cron: "* * * * *", NextFireAt: now.Add(-100 * time.Second)})

	starter := &refusingStarter{}
	const reconnectAfter = 150 * time.Millisecond
	service := schedules.New(schedules.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Starter: starter, Cron: cronparse.New(), Clock: clk,
		Log: slog.New(slog.NewTextHandler(io.Discard, nil)), Interval: 20 * time.Millisecond, StartGrace: 3 * reconnectAfter,
	})
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { defer close(done); service.Run(runCtx) }()
	defer func() { stop(); <-done }()

	time.Sleep(reconnectAfter)
	starter.registered.Store(true)
	deadline := time.Now().Add(3 * time.Second)
	for len(starter.started()) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("no run for the missed ticks: the catch-up tick was spent before the workers reconnected")
		}
		time.Sleep(20 * time.Millisecond)
	}
	time.Sleep(100 * time.Millisecond)
	got := starter.started()
	if len(got) != 1 || !strings.Contains(got[0], `"scheduledFor":"2026-10-30T19:35:00Z"`) {
		t.Fatalf("runs started = %v, want one for the newest missed tick 19:35:00", got)
	}
}

// A schedule created paused fires no tick: the sweep moves its next fire on without a run,
// so it leaves the due list, as a schedule paused later does.
func TestAScheduleCreatedPausedNeverFires(t *testing.T) {
	ctx := context.Background()
	clk := fake.NewClock(time.Now())
	store := testpg.Open(t, clk)
	for _, namespace := range []string{"prj_paused", "prj_live"} {
		if _, err := store.EnsureNamespace(ctx, domain.NamespaceSpec{ID: namespace}); err != nil {
			t.Fatalf("ensure %s: %v", namespace, err)
		}
	}
	paused := true
	putWith(t, store, domain.WorkflowSchedule{ID: "wfs_paused", NamespaceID: "prj_paused", Cron: "* * * * *", NextFireAt: clk.Now().Add(-time.Second)}, &paused)
	put(t, store, domain.WorkflowSchedule{ID: "wfs_live", NamespaceID: "prj_live", Cron: "* * * * *", NextFireAt: clk.Now().Add(-time.Second)})

	starter := &recordingStarter{}
	service := schedules.New(schedules.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Starter: starter, Cron: cronparse.New(), Clock: clk,
		Log: slog.New(slog.NewTextHandler(io.Discard, nil)), Interval: 20 * time.Millisecond,
	})
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { defer close(done); service.Run(runCtx) }()
	defer func() { stop(); <-done }()

	deadline := time.Now().Add(3 * time.Second)
	for !starter.startedIn("prj_live") {
		if time.Now().After(deadline) {
			t.Fatal("the live schedule never fired")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if starter.startedIn("prj_paused") {
		t.Fatal("a schedule created paused started a run")
	}
	due, err := store.DueSchedules(ctx, clk.Now(), 10)
	if err != nil {
		t.Fatalf("due schedules: %v", err)
	}
	if len(due) != 0 {
		t.Fatalf("due = %+v, want none: the paused schedule's tick moves on unfired", due)
	}
}
