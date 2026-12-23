// Package scheduler consumes ready run ids from the queue and drives the
// orchestrator under a single-writer lease.
package scheduler

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/app/orchestrator"
)

const releaseTimeout = 5 * time.Second

// claimRetryDelay is how long a run whose claim was refused waits before the
// scheduler retries it.
const claimRetryDelay = time.Second

// stepper decouples the scheduler from the concrete orchestrator so the drain
// logic can be exercised in isolation.
type stepper interface {
	RunOnce(ctx context.Context, runID string) (orchestrator.Outcome, error)
}

// Store is the persistence the scheduler leases runs through. The sql store satisfies it.
type Store interface {
	ListIncompleteRuns(ctx context.Context) ([]domain.Run, error)
	GetRunLean(ctx context.Context, runID string) (domain.Run, error)
	ClaimRun(ctx context.Context, runID, engineID string, leaseMs int64) (domain.ClaimResult, error)
	RenewRun(ctx context.Context, runID, engineID string, leaseMs int64) (bool, error)
	ReleaseRun(ctx context.Context, runID, engineID string) error
}

// Deps are the scheduler's collaborators.
type Deps struct {
	Orchestrator stepper
	Queue        domain.Queue
	Store        Store
	Clock        domain.Clock
	Log          *slog.Logger
	EngineID     string
	// Workers bounds how many runs are driven concurrently. The lease is a
	// single writer per run, so distinct runs run in parallel safely; the pool
	// caps that under the DB connection pool. Non-positive is treated as 1.
	Workers int
	// NamespaceShare is the most of Workers one namespace holds while another namespace
	// has due work (DURARUN_SCHEDULER_NAMESPACE_SHARE); 0 or 1 sets no cap.
	NamespaceShare float64
	LeaseMs        int64
	// LeaseRenewInterval is how often an in-flight run's lease is renewed. Zero
	// disables renewal (the lease then stands for its full LeaseMs).
	LeaseRenewInterval time.Duration
}

// Scheduler pulls due runs and executes them.
type Scheduler struct {
	deps Deps
}

func New(d Deps) *Scheduler { return &Scheduler{deps: d} }

// Run consumes the queue until ctx is cancelled or the queue closes, driving up to
// Workers runs concurrently. The single-writer lease fences each run, so distinct
// runs run in parallel safely; an inflight set keeps at most one worker per run id so
// a duplicate ready signal (the queue heap does not dedup, and a wake can arrive mid-
// cycle) can never race two same-engine claims. A signal that lands while a run is in
// flight sets its dirty bit, and the worker re-enqueues once on completion so no wake
// is lost. Ready runs wait in a per-namespace dispatcher that hands workers out round
// robin, holding a namespace to its share while another namespace has work waiting.
func (s *Scheduler) Run(ctx context.Context) {
	ready := s.deps.Queue.Ready()
	workers := max(s.deps.Workers, 1)
	d := newDispatcher(workers, shareCap(workers, s.deps.NamespaceShare))
	inflight := newInflightSet()
	finished := make(chan string, workers)
	var wg sync.WaitGroup
	stop := func() {
		wg.Wait()
		d.drainPending(func(namespace, runID string) {
			inflight.finish(runID)
			s.deps.Queue.Enqueue(namespace, runID, s.deps.Clock.Now())
		})
	}
	for {
		for {
			runID, namespace, ok := d.next()
			if !ok {
				break
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				s.process(ctx, namespace, runID)
				if inflight.finish(runID) {
					s.deps.Queue.Enqueue(namespace, runID, s.deps.Clock.Now())
				}
				finished <- namespace
			}()
		}
		readable := ready
		if d.full() {
			readable = nil
		}
		select {
		case <-ctx.Done():
			stop()
			return
		case namespace := <-finished:
			d.done(namespace)
		case run, ok := <-readable:
			if !ok {
				stop()
				return
			}
			admit(d, inflight, run)
			admitWaiting(d, inflight, ready)
		}
	}
}

func admit(d *dispatcher, inflight *inflightSet, run domain.ReadyRun) {
	if inflight.begin(run.RunID) {
		d.add(run.NamespaceID, run.RunID)
	}
}

// admitWaiting reads every run already due before dispatching, so the round robin sees
// each namespace with work instead of whichever was read first.
func admitWaiting(d *dispatcher, inflight *inflightSet, ready <-chan domain.ReadyRun) {
	for !d.full() {
		select {
		case run, ok := <-ready:
			if !ok {
				return
			}
			admit(d, inflight, run)
		default:
			return
		}
	}
}

// inflightSet tracks the run ids a worker currently holds, so the dispatcher never
// hands the same run to two workers. A ready signal for an already-held run marks it
// dirty instead of being dropped; finish reports the dirty bit so the worker can
// re-enqueue and re-drive the run exactly once, preserving the wake.
type inflightSet struct {
	mu    sync.Mutex
	dirty map[string]bool
}

func newInflightSet() *inflightSet { return &inflightSet{dirty: make(map[string]bool)} }

// begin claims the run for a worker, returning false if another worker holds it
// (recording that a fresh signal arrived so finish re-enqueues it).
func (s *inflightSet) begin(runID string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, held := s.dirty[runID]; held {
		s.dirty[runID] = true
		return false
	}
	s.dirty[runID] = false
	return true
}

// finish releases the run and reports whether a signal arrived while it was held.
func (s *inflightSet) finish(runID string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	dirty := s.dirty[runID]
	delete(s.dirty, runID)
	return dirty
}

// process claims the run's lease and steps it forward until the run parks,
// blocks, or completes; on shutdown it checkpoints after the current cycle. The
// lease is always released at the end.
func (s *Scheduler) process(ctx context.Context, namespace, runID string) {
	// Detach the work from the shutdown signal (the cycle in flight finishes or
	// checkpoints cleanly rather than erroring out mid-invoke), and carry the run's
	// namespace, so the store answers from its namespace's own database.
	workCtx := domain.ContextWithNamespace(context.WithoutCancel(ctx), namespace)

	claim, err := s.deps.Store.ClaimRun(workCtx, runID, s.deps.EngineID, s.deps.LeaseMs)
	if err != nil {
		// The store failed, not the run: retry, or a waiting run with a free lease would
		// never be taken again (the reaper sweeps only lapsed or missing running leases).
		s.deps.Log.Error("claim run", "runId", runID, "err", err)
		s.deps.Queue.Enqueue(namespace, runID, s.deps.Clock.Now().Add(claimRetryDelay))
		return
	}
	if !claim.Claimed {
		// The run still has to be driven (a full scope, a race we lost, a peer that may
		// not have seen this wake): wait and retry rather than abandon it. Dropping it
		// here would strand it, since a queued run holding no lease is not swept by the
		// stuck-run reaper.
		if claim.Requeue {
			s.deps.Queue.Enqueue(namespace, runID, s.deps.Clock.Now().Add(claimRetryDelay))
		}
		return
	}
	defer func() {
		releaseCtx, cancel := context.WithTimeout(workCtx, releaseTimeout)
		defer cancel()
		if err := s.deps.Store.ReleaseRun(releaseCtx, runID, s.deps.EngineID); err != nil {
			s.deps.Log.Error("release run", "runId", runID, "err", err)
		}
	}()

	// Renew the lease while this run is in flight so a step that outlives LeaseMs
	// is not re-claimed by a peer. runCtx is cancelled if the lease is lost, which
	// fences this engine out of the run before it can double-apply a pass.
	runCtx, cancelRun := context.WithCancel(workCtx)
	defer cancelRun()
	go s.renewLease(runCtx, runID, cancelRun)

	for {
		outcome, err := s.deps.Orchestrator.RunOnce(runCtx, runID)
		if err != nil {
			s.deps.Log.Error("run once", "runId", runID, "err", err)
			if runCtx.Err() == nil {
				s.deps.Queue.Enqueue(namespace, runID, s.deps.Clock.Now().Add(claimRetryDelay))
			}
			return
		}
		// A child or onFailure run is created in its parent's namespace.
		for _, childID := range outcome.EnqueueRunIDs {
			s.deps.Queue.Enqueue(namespace, childID, s.deps.Clock.Now())
		}
		switch outcome.Kind {
		case orchestrator.Continue:
			if ctx.Err() != nil {
				// Shutdown signalled: checkpoint after this cycle and release the
				// lease so a peer continues the run immediately.
				s.deps.Queue.Enqueue(namespace, runID, s.deps.Clock.Now())
				return
			}
			continue
		case orchestrator.Parked:
			s.deps.Queue.Enqueue(namespace, runID, outcome.RunAfter)
			return
		case orchestrator.Blocked:
			// Parked with no timer; woken only when its child run completes.
			return
		case orchestrator.Done:
			s.wakeParent(workCtx, runID)
			return
		}
	}
}

// renewLease extends the run's lease on a ticker until ctx ends. A definitive loss
// (RenewRun reports the lease is no longer ours) fences this engine by cancelling
// the run; a transient store error is retried on the next tick (the lease may still
// be valid). Disabled when LeaseRenewInterval is zero.
func (s *Scheduler) renewLease(ctx context.Context, runID string, lost context.CancelFunc) {
	if s.deps.LeaseRenewInterval <= 0 {
		return
	}
	t := time.NewTicker(s.deps.LeaseRenewInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			ok, err := s.deps.Store.RenewRun(ctx, runID, s.deps.EngineID, s.deps.LeaseMs)
			if err != nil {
				s.deps.Log.Error("renew lease", "runId", runID, "err", err)
				continue
			}
			if !ok {
				s.deps.Log.Warn("lease lost; fencing run", "runId", runID)
				lost()
				return
			}
		}
	}
}

// wakeParent re-enqueues the parent of a just-terminal run so it can resolve its
// runWorkflow step against the now-finished child.
func (s *Scheduler) wakeParent(ctx context.Context, runID string) {
	run, err := s.deps.Store.GetRunLean(ctx, runID)
	if err != nil {
		s.deps.Log.Error("wake parent: get run", "runId", runID, "err", err)
		return
	}
	if run.ParentRunID != "" {
		s.deps.Queue.Enqueue(run.NamespaceID, run.ParentRunID, s.deps.Clock.Now())
	}
}
