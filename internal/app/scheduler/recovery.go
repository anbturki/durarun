package scheduler

import "context"

// Recover re-enqueues every incomplete run found in the store on startup. This
// is what makes runs survive an engine restart: a run sleeping when the engine
// died is reloaded and re-parked (RunOnce returns Parked if its wake time has
// not yet arrived). Enqueue-now is safe; the orchestrator re-derives timing.
func (s *Scheduler) Recover(ctx context.Context) error {
	runs, err := s.deps.Store.ListIncompleteRuns(ctx)
	if err != nil {
		return err
	}
	now := s.deps.Clock.Now()
	for _, run := range runs {
		s.deps.Queue.Enqueue(run.NamespaceID, run.ID, now)
	}
	s.deps.Log.Info("recovered runs", "count", len(runs))
	return nil
}
