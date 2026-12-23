package sqlstore_test

import (
	"context"
	"testing"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
)

func TestRegisterWorkflowRoundTripsStepManifest(t *testing.T) {
	withStore(t, func(t *testing.T, store *sqlstore.Store) {
		ctx := context.Background()
		def := domain.WorkflowDefinition{
			Name: "checkout", NamespaceID: domain.DefaultNamespaceID, App: "shop",
			Steps: []domain.StepManifest{
				{Name: "validate", Description: "check the cart"},
				{Name: "charge", Hidden: true},
				{Name: "ship", Description: "hand to carrier"},
			},
		}
		if err := store.RegisterWorkflow(ctx, def); err != nil {
			t.Fatalf("register: %v", err)
		}
		got, err := store.GetWorkflow(ctx, domain.DefaultNamespaceID, "shop", "checkout")
		if err != nil {
			t.Fatalf("get: %v", err)
		}
		if len(got.Steps) != 3 {
			t.Fatalf("steps = %d, want 3", len(got.Steps))
		}
		// Order is preserved (array order is the declared order).
		if got.Steps[0].Name != "validate" || got.Steps[2].Name != "ship" {
			t.Fatalf("order not preserved: %+v", got.Steps)
		}
		if got.Steps[0].Description != "check the cart" {
			t.Fatalf("description lost: %+v", got.Steps[0])
		}
		if !got.Steps[1].Hidden {
			t.Fatalf("hidden flag lost on charge: %+v", got.Steps[1])
		}
		if got.Steps[0].Hidden {
			t.Fatalf("validate should not be hidden: %+v", got.Steps[0])
		}
	})
}

// A workflow that declares no manifest keeps a nil Steps slice: unchanged behaviour.
func TestRegisterWorkflowWithoutManifestHasNilSteps(t *testing.T) {
	withStore(t, func(t *testing.T, store *sqlstore.Store) {
		ctx := context.Background()
		def := domain.WorkflowDefinition{Name: "bare", NamespaceID: domain.DefaultNamespaceID, App: "shop"}
		if err := store.RegisterWorkflow(ctx, def); err != nil {
			t.Fatalf("register: %v", err)
		}
		got, err := store.GetWorkflow(ctx, domain.DefaultNamespaceID, "shop", "bare")
		if err != nil {
			t.Fatalf("get: %v", err)
		}
		if got.Steps != nil {
			t.Fatalf("steps = %+v, want nil for a manifest-less workflow", got.Steps)
		}
	})
}

// Re-registering with a different manifest replaces it (upsert), and clearing it drops it.
func TestRegisterWorkflowReplacesStepManifest(t *testing.T) {
	withStore(t, func(t *testing.T, store *sqlstore.Store) {
		ctx := context.Background()
		base := domain.WorkflowDefinition{Name: "wf", NamespaceID: domain.DefaultNamespaceID, App: "shop"}
		withManifest := base
		withManifest.Steps = []domain.StepManifest{{Name: "a"}, {Name: "b"}}
		if err := store.RegisterWorkflow(ctx, withManifest); err != nil {
			t.Fatalf("register with manifest: %v", err)
		}
		if err := store.RegisterWorkflow(ctx, base); err != nil {
			t.Fatalf("re-register without manifest: %v", err)
		}
		got, err := store.GetWorkflow(ctx, domain.DefaultNamespaceID, "shop", "wf")
		if err != nil {
			t.Fatalf("get: %v", err)
		}
		if got.Steps != nil {
			t.Fatalf("steps = %+v, want nil after re-register cleared the manifest", got.Steps)
		}
	})
}

// The read model exposes enough to diff a declared manifest against a run's executed
// steps: pending (declared, not executed), executed (declared and executed), undeclared
// (executed, not declared - discovery wins), and hidden (excluded from the customer view).
func TestStepManifestDiffAgainstExecutedStepsIsDerivable(t *testing.T) {
	withStore(t, func(t *testing.T, store *sqlstore.Store) {
		ctx := context.Background()
		def := domain.WorkflowDefinition{
			Name: "checkout", NamespaceID: domain.DefaultNamespaceID, App: "shop",
			Steps: []domain.StepManifest{
				{Name: "validate"},
				{Name: "charge", Hidden: true},
				{Name: "ship"},
			},
		}
		if err := store.RegisterWorkflow(ctx, def); err != nil {
			t.Fatalf("register: %v", err)
		}
		if _, err := store.CreateRun(ctx, domain.CreateRunInput{
			NamespaceID: domain.DefaultNamespaceID,
			ID:          "run1", WorkflowName: "checkout", App: "shop", Input: []byte(`{}`),
		}); err != nil {
			t.Fatalf("create run: %v", err)
		}
		// validate ran (declared); audit ran but was never declared (discovery wins).
		if err := store.StartStep(ctx, domain.StartStepInput{RunID: "run1", Name: "validate", Index: 0, Attempt: 1, Status: domain.StepRunning}); err != nil {
			t.Fatalf("start validate: %v", err)
		}
		if err := store.StartStep(ctx, domain.StartStepInput{RunID: "run1", Name: "audit", Index: 1, Attempt: 1, Status: domain.StepRunning}); err != nil {
			t.Fatalf("start audit: %v", err)
		}

		wf, err := store.GetWorkflow(ctx, domain.DefaultNamespaceID, "shop", "checkout")
		if err != nil {
			t.Fatalf("get workflow: %v", err)
		}
		steps, err := store.ListSteps(ctx, "run1")
		if err != nil {
			t.Fatalf("list steps: %v", err)
		}

		executed := make(map[string]struct{}, len(steps))
		for _, s := range steps {
			executed[s.Name] = struct{}{}
		}
		declared := make(map[string]struct{}, len(wf.Steps))

		var pendingVisible, executedDeclared, hidden []string
		for _, m := range wf.Steps {
			declared[m.Name] = struct{}{}
			if m.Hidden {
				hidden = append(hidden, m.Name)
			}
			_, ran := executed[m.Name]
			switch {
			case ran:
				executedDeclared = append(executedDeclared, m.Name)
			case !m.Hidden:
				pendingVisible = append(pendingVisible, m.Name)
			}
		}
		var undeclared []string
		for _, s := range steps {
			if _, ok := declared[s.Name]; !ok {
				undeclared = append(undeclared, s.Name)
			}
		}

		if want := []string{"ship"}; !equalStrings(pendingVisible, want) {
			t.Fatalf("pending (visible) = %v, want %v", pendingVisible, want)
		}
		if want := []string{"validate"}; !equalStrings(executedDeclared, want) {
			t.Fatalf("executed declared = %v, want %v", executedDeclared, want)
		}
		if want := []string{"audit"}; !equalStrings(undeclared, want) {
			t.Fatalf("undeclared executed (discovery wins) = %v, want %v", undeclared, want)
		}
		if want := []string{"charge"}; !equalStrings(hidden, want) {
			t.Fatalf("hidden = %v, want %v", hidden, want)
		}
	})
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
