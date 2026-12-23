package sqlstore_test

import (
	"context"
	"errors"
	"testing"

	"github.com/anbturki/durarun/domain"
)

func TestLookupWorkflowPrefersAppThenAnyApp(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	for _, app := range []string{"app-a", "app-b"} {
		if err := store.RegisterWorkflow(ctx, domain.WorkflowDefinition{NamespaceID: domain.DefaultNamespaceID, Name: "shared", App: app}); err != nil {
			t.Fatalf("register shared in %s: %v", app, err)
		}
	}
	if err := store.RegisterWorkflow(ctx, domain.WorkflowDefinition{NamespaceID: domain.DefaultNamespaceID, Name: "only-b", App: "app-b"}); err != nil {
		t.Fatalf("register only-b: %v", err)
	}

	if def, err := store.LookupWorkflow(ctx, domain.DefaultNamespaceID, "app-b", "shared"); err != nil || def.App != "app-b" {
		t.Fatalf("lookup shared prefer app-b = (%q, %v), want app-b", def.App, err)
	}
	if def, err := store.LookupWorkflow(ctx, domain.DefaultNamespaceID, "app-a", "only-b"); err != nil || def.App != "app-b" {
		t.Fatalf("lookup only-b prefer app-a = (%q, %v), want cross-app app-b", def.App, err)
	}
	if _, err := store.LookupWorkflow(ctx, domain.DefaultNamespaceID, "app-a", "missing"); !errors.Is(err, domain.ErrUnknownWorkflow) {
		t.Fatalf("lookup missing err = %v, want ErrUnknownWorkflow", err)
	}
}

func TestListWorkflowsHydratesTriggers(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)

	defs := []domain.WorkflowDefinition{
		{NamespaceID: domain.DefaultNamespaceID, Name: "welcome.pro", App: "demo", Triggers: []domain.Trigger{
			{Kind: domain.TriggerEvent, EventPattern: "user.signup", If: `event.data.plan == "pro"`},
		}},
		{NamespaceID: domain.DefaultNamespaceID, Name: "cron.rollup", App: "demo", Triggers: []domain.Trigger{
			{Kind: domain.TriggerCron, CronExpr: "@every 1m"},
		}},
		// No declared triggers: the store materializes an event trigger on the name.
		{NamespaceID: domain.DefaultNamespaceID, Name: "order.created", App: "demo"},
	}
	for _, d := range defs {
		if err := store.RegisterWorkflow(ctx, d); err != nil {
			t.Fatalf("register %s: %v", d.Name, err)
		}
	}

	list, err := store.ListWorkflows(ctx, domain.DefaultNamespaceID)
	if err != nil {
		t.Fatalf("list workflows: %v", err)
	}
	got := map[string]domain.WorkflowDefinition{}
	for _, d := range list {
		got[d.Name] = d
	}

	welcome := got["welcome.pro"].Triggers
	if len(welcome) != 1 || welcome[0].Kind != domain.TriggerEvent ||
		welcome[0].EventPattern != "user.signup" || welcome[0].If != `event.data.plan == "pro"` {
		t.Fatalf("welcome.pro triggers = %+v, want one event trigger with CEL if", welcome)
	}

	rollup := got["cron.rollup"]
	if len(rollup.Triggers) != 1 || rollup.Triggers[0].Kind != domain.TriggerCron || rollup.Triggers[0].CronExpr != "@every 1m" {
		t.Fatalf("cron.rollup triggers = %+v, want one cron trigger", rollup.Triggers)
	}
	if len(rollup.Schedules) != 1 || rollup.Schedules[0].Cron != "@every 1m" {
		t.Fatalf("cron.rollup schedules = %+v, want cron schedule derived from triggers", rollup.Schedules)
	}

	order := got["order.created"].Triggers
	if len(order) != 1 || order[0].Kind != domain.TriggerEvent || order[0].EventPattern != "order.created" {
		t.Fatalf("order.created triggers = %+v, want implicit event trigger on the name", order)
	}
}

func TestResolveRunnerURLPinned(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	if err := store.Register(ctx, domain.RunnerRegistration{NamespaceID: domain.DefaultNamespaceID, App: "app", RunnerID: "r1", URL: "http://r1/invoke", Workflows: []string{testWorkflow}}); err != nil {
		t.Fatalf("register r1: %v", err)
	}
	if err := store.Register(ctx, domain.RunnerRegistration{NamespaceID: domain.DefaultNamespaceID, App: "app", RunnerID: "r2", URL: "http://r2/invoke", Workflows: []string{testWorkflow}}); err != nil {
		t.Fatalf("register r2: %v", err)
	}

	if url, err := store.ResolveRunnerURL(ctx, domain.DefaultNamespaceID, "app", testWorkflow, "r2"); err != nil || url != "http://r2/invoke" {
		t.Fatalf("pinned resolve = (%q, %v), want http://r2/invoke", url, err)
	}
	if _, err := store.ResolveRunnerURL(ctx, domain.DefaultNamespaceID, "app", testWorkflow, "missing"); !errors.Is(err, domain.ErrRunnerNotFound) {
		t.Fatalf("pin to missing runner err = %v, want ErrRunnerNotFound", err)
	}
}

func TestResolveRunnerURLAnycastPicksAMember(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	pool := map[string]bool{"http://r1/invoke": true, "http://r2/invoke": true}
	if err := store.Register(ctx, domain.RunnerRegistration{NamespaceID: domain.DefaultNamespaceID, App: "app", RunnerID: "r1", URL: "http://r1/invoke", Workflows: []string{testWorkflow}}); err != nil {
		t.Fatalf("register r1: %v", err)
	}
	if err := store.Register(ctx, domain.RunnerRegistration{NamespaceID: domain.DefaultNamespaceID, App: "app", RunnerID: "r2", URL: "http://r2/invoke", Workflows: []string{testWorkflow}}); err != nil {
		t.Fatalf("register r2: %v", err)
	}

	// RANDOM() pick: assert membership in the pool, never a specific url.
	for i := 0; i < 10; i++ {
		url, err := store.ResolveRunnerURL(ctx, domain.DefaultNamespaceID, "app", testWorkflow, "")
		if err != nil || !pool[url] {
			t.Fatalf("anycast resolve = (%q, %v), want a member of the pool", url, err)
		}
	}
}

func TestResolveRunnerURLAnycastNoRunner(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	if _, err := store.ResolveRunnerURL(ctx, domain.DefaultNamespaceID, "app", testWorkflow, ""); !errors.Is(err, domain.ErrRunnerNotFound) {
		t.Fatalf("anycast with no runners err = %v, want ErrRunnerNotFound", err)
	}
}

func TestRegisterDefaultsIDToURLAndUpserts(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)

	// Blank runner id defaults to the url, so the row is addressable by url.
	if err := store.Register(ctx, domain.RunnerRegistration{NamespaceID: domain.DefaultNamespaceID, App: "app", RunnerID: "", URL: "http://only/invoke", Workflows: []string{testWorkflow}}); err != nil {
		t.Fatalf("register: %v", err)
	}
	if url, err := store.ResolveRunnerURL(ctx, domain.DefaultNamespaceID, "app", testWorkflow, "http://only/invoke"); err != nil || url != "http://only/invoke" {
		t.Fatalf("default-id resolve = (%q, %v), want http://only/invoke", url, err)
	}

	// Re-register the same (app, runner_id) upserts the url, not a second row.
	if err := store.Register(ctx, domain.RunnerRegistration{NamespaceID: domain.DefaultNamespaceID, App: "app", RunnerID: "r1", URL: "http://old/invoke", Workflows: []string{testWorkflow}}); err != nil {
		t.Fatalf("register r1: %v", err)
	}
	if err := store.Register(ctx, domain.RunnerRegistration{NamespaceID: domain.DefaultNamespaceID, App: "app", RunnerID: "r1", URL: "http://new/invoke", Workflows: []string{testWorkflow}}); err != nil {
		t.Fatalf("re-register r1: %v", err)
	}
	if url, _ := store.ResolveRunnerURL(ctx, domain.DefaultNamespaceID, "app", testWorkflow, "r1"); url != "http://new/invoke" {
		t.Fatalf("upsert url = %q, want http://new/invoke", url)
	}
}
