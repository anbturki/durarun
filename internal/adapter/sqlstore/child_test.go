package sqlstore_test

import (
	"context"
	"testing"

	"github.com/anbturki/durarun/domain"
)

func TestCreateRunRoundTripsParentLinkage(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)

	child, err := store.CreateRun(ctx, domain.CreateRunInput{
		NamespaceID: domain.DefaultNamespaceID,
		ID:          "child-1", WorkflowName: "child.wf", App: "a",
		ParentRunID: "parent-1", ParentStep: "invoke", ParentAttempt: 2, Depth: 3,
	})
	if err != nil {
		t.Fatalf("create child: %v", err)
	}
	if child.ParentRunID != "parent-1" || child.ParentStep != "invoke" || child.ParentAttempt != 2 || child.Depth != 3 {
		t.Fatalf("parent linkage = %+v, want parent-1/invoke/2 depth 3", child)
	}

	got, err := store.GetRun(ctx, "child-1")
	if err != nil {
		t.Fatalf("get child: %v", err)
	}
	if got.ParentRunID != "parent-1" || got.Depth != 3 {
		t.Fatalf("reloaded linkage = %+v, want parent-1 depth 3", got)
	}

	root, err := store.CreateRun(ctx, domain.CreateRunInput{NamespaceID: domain.DefaultNamespaceID, ID: "root-1", WorkflowName: "w", App: "a"})
	if err != nil {
		t.Fatalf("create root: %v", err)
	}
	if root.ParentRunID != "" || root.Depth != 0 {
		t.Fatalf("root run linkage = %+v, want empty parent / depth 0", root)
	}
}

func TestStartStepRoundTripsChildRunID(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	if _, err := store.CreateRun(ctx, domain.CreateRunInput{NamespaceID: domain.DefaultNamespaceID, ID: "run-1", WorkflowName: "w", App: "a"}); err != nil {
		t.Fatalf("create run: %v", err)
	}
	if err := store.StartStep(ctx, domain.StartStepInput{
		RunID: "run-1", Name: "invoke", Index: 0, Attempt: 1,
		Status: domain.StepWaiting, ChildRunID: "child-1",
	}); err != nil {
		t.Fatalf("start step: %v", err)
	}
	steps, err := store.ListSteps(ctx, "run-1")
	if err != nil {
		t.Fatalf("list steps: %v", err)
	}
	if len(steps) != 1 || steps[0].ChildRunID != "child-1" {
		t.Fatalf("step child_run_id = %+v, want child-1", steps)
	}
}
