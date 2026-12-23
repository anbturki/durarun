package batch

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	"github.com/anbturki/durarun/domain"
)

const DefaultInterval = 250 * time.Millisecond

// Store is the persistence the batch sweeper flushes through. The sql store satisfies it.
type Store interface {
	BatchGroups(ctx context.Context) ([]domain.BatchGroup, error)
	ClaimBatch(ctx context.Context, namespaceID, workflow, key string) ([]json.RawMessage, error)
	GetWorkflow(ctx context.Context, namespaceID, app, name string) (domain.WorkflowDefinition, error)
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

// Run polls until ctx is cancelled. Unflushed buffers persist in the store, so a
// scope resumes on next startup if shutdown interrupts mid-sweep.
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
	groups, err := s.deps.Store.BatchGroups(ctx)
	if err != nil {
		s.deps.Log.Error("batch groups poll", "err", err)
		return
	}
	for _, g := range groups {
		if s.due(ctx, g, now) {
			s.flush(ctx, g)
		}
	}
}

// due returns true if a scope lost its batch config (drain immediately).
func (s *Sweeper) due(ctx context.Context, g domain.BatchGroup, now time.Time) bool {
	def, err := s.deps.Store.GetWorkflow(ctx, g.NamespaceID, g.App, g.Workflow)
	if err != nil {
		s.deps.Log.Error("batch get workflow", "workflow", g.Workflow, "err", err)
		return false
	}
	b := def.Flow.Batch
	if b == nil {
		return true
	}
	return g.Count >= b.MaxSize || !now.Before(g.OldestAt.Add(b.Timeout))
}

// flush uses a detached context so a claimed scope always produces its run even if
// shutdown cancels ctx mid-sweep.
func (s *Sweeper) flush(ctx context.Context, g domain.BatchGroup) {
	workCtx := context.WithoutCancel(ctx)
	// Hold the batch for a suspended namespace rather than firing or dropping it; it
	// drains on resume, so suspension starts no new run even from buffered work.
	suspended, err := s.deps.Store.NamespaceSuspended(workCtx, g.NamespaceID)
	if err != nil {
		s.deps.Log.Error("batch namespace check", "workflow", g.Workflow, "err", err)
		return
	}
	if suspended {
		return
	}
	events, err := s.deps.Store.ClaimBatch(workCtx, g.NamespaceID, g.Workflow, g.Key)
	if err != nil {
		s.deps.Log.Error("batch claim", "workflow", g.Workflow, "key", g.Key, "err", err)
		return
	}
	if len(events) == 0 {
		return
	}
	payload, err := json.Marshal(events)
	if err != nil {
		s.deps.Log.Error("batch marshal", "workflow", g.Workflow, "key", g.Key, "err", err)
		return
	}
	run, err := s.deps.Store.CreateRun(workCtx, domain.CreateRunInput{
		ID:           s.deps.IDGen.NewID(),
		WorkflowName: g.Workflow,
		NamespaceID:  g.NamespaceID,
		App:          g.App,
		Input:        payload,
		Runner:       g.Runner,
	})
	if err != nil {
		s.deps.Log.Error("batch create run", "workflow", g.Workflow, "key", g.Key, "err", err)
		return
	}
	s.deps.Queue.Enqueue(g.NamespaceID, run.ID, s.deps.Clock.Now())
}
