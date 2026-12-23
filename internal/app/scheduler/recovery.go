package scheduler

import "context"

// Recover re-enqueues every incomplete run found in the store on startup. This
// is what makes runs survive an engine restart: a run sleeping when the engine
// died is reloaded and re-parked (RunOnce returns Parked if its wake time has
// not yet arrived). A run with a RunAfter goes back on the queue at that time.
func (s *Scheduler) Recover(ctx context.Context) error {
	runs, err := s.deps.Store.ListIncompleteRuns(ctx)
	if err != nil {
		return err
	}
	now := s.deps.Clock.Now()
	for _, run := range runs {
		due := now
		if run.RunAfter != nil {
			due = *run.RunAfter
		}
		s.deps.Queue.Enqueue(run.NamespaceID, run.ID, due)
	}
	s.deps.Log.Info("recovered runs", "count", len(runs))
	return nil
}
