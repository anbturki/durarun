package sqlstore_test

import (
	"context"
	"errors"
	"testing"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/jsontest"
)

func TestCreateRunWithStepsSeedsRunAndSteps(t *testing.T) {
	ctx := context.Background()
	s := openStore(t)

	run, err := s.CreateRunWithSteps(ctx, domain.CreateRunInput{
		NamespaceID: domain.DefaultNamespaceID,
		ID:          "fork-1", WorkflowName: "wf", App: "demo", Input: []byte(`{}`),
	}, []domain.SeededStep{
		{Name: "a", Index: 0, Status: domain.StepSucceeded, Output: []byte(`{"a":1}`)},
		{Name: "b", Index: 1, Status: domain.StepSucceeded, Output: []byte(`{"b":2}`)},
	})
	if err != nil {
		t.Fatalf("create run with steps: %v", err)
	}
	if run.Status != domain.RunQueued {
		t.Fatalf("status = %q, want queued", run.Status)
	}

	steps, err := s.ListSteps(ctx, "fork-1")
	if err != nil {
		t.Fatalf("list steps: %v", err)
	}
	if len(steps) != 2 {
		t.Fatalf("seeded %d steps, want 2", len(steps))
	}
	if steps[0].Name != "a" || steps[0].Status != domain.StepSucceeded || !jsontest.SameJSON(t, steps[0].Output, `{"a":1}`) {
		t.Fatalf("seeded step a = %+v", steps[0])
	}
}

func TestCreateRunWithStepsIsAtomic(t *testing.T) {
	ctx := context.Background()
	s := openStore(t)

	// Two seeds share a name: the second insert violates the (run, name, attempt)
	// unique index, so the whole transaction - run row included - must roll back.
	_, err := s.CreateRunWithSteps(ctx, domain.CreateRunInput{
		NamespaceID: domain.DefaultNamespaceID,
		ID:          "fork-bad", WorkflowName: "wf", App: "demo", Input: []byte(`{}`),
	}, []domain.SeededStep{
		{Name: "dup", Index: 0, Status: domain.StepSucceeded},
		{Name: "dup", Index: 1, Status: domain.StepSucceeded},
	})
	if err == nil {
		t.Fatal("create run with duplicate seeds = nil, want an error")
	}
	if _, err := s.GetRun(ctx, "fork-bad"); !errors.Is(err, domain.ErrRunNotFound) {
		t.Fatalf("run after failed seed = %v, want ErrRunNotFound (rolled back)", err)
	}
}
