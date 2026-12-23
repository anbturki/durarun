// Package debounce turns due coalescing buffers into runs. Events for a
// (workflow, key) collapse into one buffer at ingest; this sweep fires the
// buffer once its sliding deadline passes.
package debounce

import (
	"context"
	"log/slog"
	"time"

	"github.com/anbturki/durarun/domain"
)

const DefaultInterval = 250 * time.Millisecond

// Store is the persistence the debounce sweeper flushes through. The sql store satisfies it.
type Store interface {
	DueDebounces(ctx context.Context, asOf time.Time) ([]domain.DebouncePending, error)
	ClaimDebounce(ctx context.Context, namespaceID, workflow, key string, asOf time.Time) (bool, error)
	NamespaceSuspended(ctx context.Context, namespaceID string) (bool, error)
	CreateRun(ctx context.Context, in domain.CreateRunInput) (domain.Run, error)
}

type Deps struct {
	Store    Store
	Queue    domain.Queue
	IDGen    domain.IDGen
	Clock    domain.Clock
	Log      *slog.Logger
	Interval time.Duration
}

type Sweeper struct{ deps Deps }

func New(d Deps) *Sweeper {
	if d.Interval <= 0 {
		d.Interval = DefaultInterval
	}
	return &Sweeper{deps: d}
}

// Run sweeps on each tick until ctx is cancelled. Undelivered buffers persist in
// the store, so a buffer fires on the next startup if shutdown interrupts a tick.
func (s *Sweeper) Run(ctx context.Context) {
	ticker := time.NewTicker(s.deps.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.Sweep(ctx)
		}
	}
}

func (s *Sweeper) Sweep(ctx context.Context) {
	now := s.deps.Clock.Now()
	due, err := s.deps.Store.DueDebounces(ctx, now)
	if err != nil {
		s.deps.Log.Error("debounce due poll", "err", err)
		return
	}
	for _, p := range due {
		s.fire(ctx, p, now)
	}
}

// fire claims one buffer and creates its run. The claim+create runs on a detached
// context so a buffer removed from the store always yields its run, even if
// shutdown cancels ctx mid-sweep.
func (s *Sweeper) fire(ctx context.Context, p domain.DebouncePending, asOf time.Time) {
	workCtx := context.WithoutCancel(ctx)
	// Hold the buffer for a suspended namespace rather than firing or dropping it; it
	// drains on resume, so suspension starts no new run even from buffered work.
	suspended, err := s.deps.Store.NamespaceSuspended(workCtx, p.NamespaceID)
	if err != nil {
		s.deps.Log.Error("debounce namespace check", "workflow", p.Workflow, "err", err)
		return
	}
	if suspended {
		return
	}
	claimed, err := s.deps.Store.ClaimDebounce(workCtx, p.NamespaceID, p.Workflow, p.Key, asOf)
	if err != nil {
		s.deps.Log.Error("debounce claim", "workflow", p.Workflow, "err", err)
		return
	}
	if !claimed {
		return
	}
	run, err := s.deps.Store.CreateRun(workCtx, domain.CreateRunInput{
		ID:           s.deps.IDGen.NewID(),
		WorkflowName: p.Workflow,
		NamespaceID:  p.NamespaceID,
		App:          p.App,
		Input:        p.Input,
		Runner:       p.Runner,
	})
	if err != nil {
		s.deps.Log.Error("debounce create run", "workflow", p.Workflow, "key", p.Key, "err", err)
		return
	}
	s.deps.Queue.Enqueue(p.NamespaceID, run.ID, s.deps.Clock.Now())
}
