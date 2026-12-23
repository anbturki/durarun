package sqlstore_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
	"github.com/anbturki/durarun/protocol"
)

func openStore(t *testing.T) *sqlstore.Store {
	t.Helper()
	return openPG(t, fake.NewClock(time.Now()))
}

func seedRun(t *testing.T, ctx context.Context, s *sqlstore.Store) {
	t.Helper()
	if _, err := s.CreateRun(ctx, domain.CreateRunInput{
		NamespaceID: domain.DefaultNamespaceID,
		ID:          "run-1", WorkflowName: "order.created", App: "order-app",
	}); err != nil {
		t.Fatalf("create run: %v", err)
	}
}

func stepStatus(t *testing.T, ctx context.Context, s *sqlstore.Store, name string) domain.StepStatus {
	t.Helper()
	steps, err := s.ListSteps(ctx, "run-1")
	if err != nil {
		t.Fatalf("list steps: %v", err)
	}
	for _, st := range steps {
		if st.Name == name {
			return st.Status
		}
	}
	t.Fatalf("step %q not found", name)
	return ""
}

func TestCancelRunMarksRunAndInFlightSteps(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	seedRun(t, ctx, store)

	if err := store.StartStep(ctx, domain.StartStepInput{
		RunID: "run-1", Name: "charge", Index: 0, Attempt: 1, Status: domain.StepRunning,
	}); err != nil {
		t.Fatalf("start charge: %v", err)
	}
	if err := store.CompleteStep(ctx, domain.CompleteStepInput{
		RunID: "run-1", Name: "charge", Attempt: 1,
	}); err != nil {
		t.Fatalf("complete charge: %v", err)
	}
	wake := time.Now().Add(time.Hour)
	if err := store.StartStep(ctx, domain.StartStepInput{
		RunID: "run-1", Name: "wait", Index: 1, Attempt: 1, Status: domain.StepWaiting, RunAfter: &wake,
	}); err != nil {
		t.Fatalf("start wait: %v", err)
	}

	if err := store.CancelRun(ctx, "run-1"); err != nil {
		t.Fatalf("cancel run: %v", err)
	}

	run, err := store.GetRun(ctx, "run-1")
	if err != nil {
		t.Fatalf("get run: %v", err)
	}
	if run.Status != domain.RunCancelled {
		t.Fatalf("run status = %s, want cancelled", run.Status)
	}
	if run.EndedAt == nil {
		t.Fatal("cancelled run has no ended_at")
	}
	if got := stepStatus(t, ctx, store, "wait"); got != domain.StepCancelled {
		t.Fatalf("waiting step status = %s, want cancelled", got)
	}
	if got := stepStatus(t, ctx, store, "charge"); got != domain.StepSucceeded {
		t.Fatalf("finished step status = %s, want succeeded (untouched)", got)
	}
}

func TestCancelRunOnTerminalRunIsConflict(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	seedRun(t, ctx, store)
	if _, err := store.CompleteRun(ctx, "run-1", []byte(`"done"`)); err != nil {
		t.Fatalf("complete run: %v", err)
	}

	if err := store.CancelRun(ctx, "run-1"); !errors.Is(err, domain.ErrRunTerminal) {
		t.Fatalf("cancel terminal run err = %v, want ErrRunTerminal", err)
	}
	if run, _ := store.GetRun(ctx, "run-1"); run.Status != domain.RunSucceeded {
		t.Fatalf("run status = %s, want succeeded (unchanged)", run.Status)
	}
}

func TestCancelRunOnMissingRunIsNotFound(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	if err := store.CancelRun(ctx, "nope"); !errors.Is(err, domain.ErrRunNotFound) {
		t.Fatalf("cancel missing run err = %v, want ErrRunNotFound", err)
	}
}

// A status-changing transition must never overwrite a terminal status: whichever
// terminal state a run reaches first wins. These pin the invariant that stops a
// concurrent cancel from being resurrected or reclassified when the orchestrator
// runs UpdateRunStatus/CompleteRun/FailRunCascade later in the same cycle.
func TestTerminalStatusIsImmutableAgainstCancel(t *testing.T) {
	transitions := map[string]func(*sqlstore.Store, context.Context) error{
		"UpdateRunStatus": func(s *sqlstore.Store, ctx context.Context) error {
			return s.UpdateRunStatus(ctx, "run-1", domain.RunWaiting)
		},
		"CompleteRun": func(s *sqlstore.Store, ctx context.Context) error {
			applied, err := s.CompleteRun(ctx, "run-1", []byte(`"done"`))
			if err == nil && applied {
				return errors.New("CompleteRun reported applied on a cancelled run")
			}
			return err
		},
		"FailRunCascade": func(s *sqlstore.Store, ctx context.Context) error {
			applied, err := s.FailRunCascade(ctx, "run-1", protocol.StepError{Message: "boom"})
			if err == nil && applied {
				return errors.New("FailRunCascade reported applied on a cancelled run")
			}
			return err
		},
	}
	for name, transition := range transitions {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			store := openStore(t)
			seedRun(t, ctx, store)
			if err := store.CancelRun(ctx, "run-1"); err != nil {
				t.Fatalf("cancel run: %v", err)
			}
			if err := transition(store, ctx); err != nil {
				t.Fatalf("%s on cancelled run errored: %v", name, err)
			}
			if run, _ := store.GetRun(ctx, "run-1"); run.Status != domain.RunCancelled {
				t.Fatalf("run status = %s, want cancelled (terminal is immutable)", run.Status)
			}
		})
	}
}

func TestCompleteRunOnMissingRunIsNotFound(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	if _, err := store.CompleteRun(ctx, "nope", []byte(`"x"`)); !errors.Is(err, domain.ErrRunNotFound) {
		t.Fatalf("complete missing run err = %v, want ErrRunNotFound", err)
	}
}
