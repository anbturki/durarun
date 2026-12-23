package orchestrator_test

import (
	"context"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/enginetest/testpg"
	"github.com/anbturki/durarun/internal/app/orchestrator"
)

// A runWorkflow child inherits its parent's tags and merges its own on top (child key
// wins), the same lineage rule as session - so "all runs for customer X" spans children.
func TestRunWorkflowChildInheritsAndOverridesParentTags(t *testing.T) {
	ctx := context.Background()
	clk := fake.NewClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	store := testpg.Open(t, clk)

	for _, name := range []string{"order.created", "child.wf"} {
		if err := store.RegisterWorkflow(ctx, domain.WorkflowDefinition{
			NamespaceID: domain.DefaultNamespaceID,
			Name:        name, App: "order-app", Retry: domain.DefaultRetryPolicy(),
		}); err != nil {
			t.Fatalf("register workflow %s: %v", name, err)
		}
	}
	if err := store.Register(ctx, domain.RunnerRegistration{
		NamespaceID: domain.DefaultNamespaceID, App: "order-app", RunnerID: "", URL: "http://runner.invalid/invoke",
		Workflows: seededWorkflows,
	}); err != nil {
		t.Fatalf("register runner: %v", err)
	}
	if _, err := store.CreateRun(ctx, domain.CreateRunInput{
		NamespaceID: domain.DefaultNamespaceID,
		ID:          "run-1", WorkflowName: "order.created", App: "order-app",
		Tags: map[string]string{"customerId": "A", "region": "eu"},
	}); err != nil {
		t.Fatalf("create parent run: %v", err)
	}

	runner := fake.NewRunner([]fake.ScriptStep{
		{Name: "spawn", ChildName: "child.wf", ChildTags: map[string]string{"region": "us", "batchId": "7"}},
	}, "done")
	orch := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Registry: store, Runner: runner, Clock: clk, Log: quietLog(),
	})

	out, err := orch.RunOnce(ctx, "run-1")
	if err != nil {
		t.Fatalf("run once: %v", err)
	}
	childID := firstChild(t, out)
	child, err := store.GetRun(ctx, childID)
	if err != nil {
		t.Fatalf("get child run: %v", err)
	}

	want := map[string]string{"customerId": "A", "region": "us", "batchId": "7"}
	if len(child.Tags) != len(want) {
		t.Fatalf("child tags = %v, want %v", child.Tags, want)
	}
	for k, v := range want {
		if child.Tags[k] != v {
			t.Fatalf("child tag %q = %q, want %q (full: %v)", k, child.Tags[k], v, child.Tags)
		}
	}
}
