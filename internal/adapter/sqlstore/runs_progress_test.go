package sqlstore_test

import (
	"context"
	"testing"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
)

// TestRunStepProgress checks the step-count + current-step-index the runs list carries
// for "ix/total" progress: a run with no steps reads 0 / -1, the count is distinct
// steps (a retried step does not inflate it), and the index tracks the current step.
func TestRunStepProgress(t *testing.T) {
	withStore(t, func(t *testing.T, store *sqlstore.Store) {
		ctx := context.Background()
		mustCreateRun(t, store, "r1")

		empty, err := store.GetRun(ctx, "r1")
		if err != nil {
			t.Fatalf("get run: %v", err)
		}
		if empty.StepCount != 0 || empty.CurrentStepIndex != -1 {
			t.Fatalf("no steps: StepCount=%d CurrentStepIndex=%d, want 0/-1", empty.StepCount, empty.CurrentStepIndex)
		}

		start := func(name string, index, attempt int) {
			if err := store.StartStep(ctx, domain.StartStepInput{
				RunID: "r1", Name: name, Index: index, Attempt: attempt, Status: domain.StepRunning,
			}); err != nil {
				t.Fatalf("start %s (attempt %d): %v", name, attempt, err)
			}
		}
		start("charge", 0, 1)
		start("charge", 0, 2) // a retry shares step_index 0, so it must not add to the count
		start("settle", 1, 1)

		run, err := store.GetRun(ctx, "r1")
		if err != nil {
			t.Fatalf("get run: %v", err)
		}
		if run.StepCount != 2 {
			t.Fatalf("StepCount=%d, want 2 (charge + settle; the charge retry excluded)", run.StepCount)
		}
		if run.CurrentStepName != "settle" || run.CurrentStepIndex != 1 {
			t.Fatalf("current step = %q at index %d, want settle at 1", run.CurrentStepName, run.CurrentStepIndex)
		}
	})
}

// TestGetRunLeanOmitsRollups pins the lean contract: GetRunLean returns the stored
// fields identically to GetRun but leaves the derived rollups at their zero values
// (the correlated subqueries are not run), so internal callers read the same run
// without paying for aggregates they never use.
func TestGetRunLeanOmitsRollups(t *testing.T) {
	withStore(t, func(t *testing.T, store *sqlstore.Store) {
		ctx := context.Background()
		mustCreateRun(t, store, "r1")
		if err := store.StartStep(ctx, domain.StartStepInput{
			RunID: "r1", Name: "charge", Index: 0, Attempt: 1, Status: domain.StepRunning,
		}); err != nil {
			t.Fatalf("start step: %v", err)
		}

		full, err := store.GetRun(ctx, "r1")
		if err != nil {
			t.Fatalf("get run: %v", err)
		}
		lean, err := store.GetRunLean(ctx, "r1")
		if err != nil {
			t.Fatalf("get run lean: %v", err)
		}

		if full.StepCount != 1 {
			t.Fatalf("full StepCount=%d, want 1 (guard: the run has a step)", full.StepCount)
		}
		if lean.ID != full.ID || lean.Status != full.Status ||
			lean.WorkflowName != full.WorkflowName || lean.NamespaceID != full.NamespaceID ||
			lean.CurrentStepName != full.CurrentStepName {
			t.Fatalf("lean base fields diverge from full: %+v vs %+v", lean, full)
		}
		if lean.StepCount != 0 || lean.CurrentStepIndex != -1 ||
			lean.AITokens != nil || lean.AICost != nil {
			t.Fatalf("lean should omit rollups: StepCount=%d CurrentStepIndex=%d AITokens=%v AICost=%v",
				lean.StepCount, lean.CurrentStepIndex, lean.AITokens, lean.AICost)
		}
	})
}
