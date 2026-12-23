package sqlstore_test

import (
	"context"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
)

func cronDef(name, expr string, next time.Time) domain.WorkflowDefinition {
	return domain.WorkflowDefinition{
		NamespaceID: domain.DefaultNamespaceID,
		Name:        name, App: "a",
		Triggers: []domain.Trigger{{Kind: domain.TriggerCron, CronExpr: expr, NextFireAt: next}},
	}
}

func TestHasEventSubscribers(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	if err := store.RegisterWorkflow(ctx, domain.WorkflowDefinition{
		NamespaceID: domain.DefaultNamespaceID,
		Name:        "grade", App: "a",
		Triggers: []domain.Trigger{{Kind: domain.TriggerEvent, EventPattern: "duraton/run.finished"}},
	}); err != nil {
		t.Fatalf("register: %v", err)
	}
	if err := store.RegisterWorkflow(ctx, domain.WorkflowDefinition{
		NamespaceID: domain.DefaultNamespaceID,
		Name:        "orders", App: "a",
		Triggers: []domain.Trigger{{Kind: domain.TriggerEvent, EventPattern: "order.*"}},
	}); err != nil {
		t.Fatalf("register wildcard: %v", err)
	}

	cases := []struct {
		name  string
		event string
		want  bool
	}{
		{"exact match", "duraton/run.finished", true},
		{"wildcard prefix match", "order.created", true},
		{"no match", "duraton/run.started", false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := store.HasEventSubscribers(ctx, domain.DefaultNamespaceID, c.event)
			if err != nil {
				t.Fatalf("has subscribers: %v", err)
			}
			if got != c.want {
				t.Fatalf("HasEventSubscribers(%q) = %v, want %v", c.event, got, c.want)
			}
		})
	}

	if got, err := store.HasEventSubscribers(ctx, "other-ns", "duraton/run.finished"); err != nil || got {
		t.Fatalf("cross-namespace subscribers = %v (err %v), want false", got, err)
	}
}

func TestRegisterSynthesizesImplicitEventTrigger(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	if err := store.RegisterWorkflow(ctx, domain.WorkflowDefinition{NamespaceID: domain.DefaultNamespaceID, Name: "order.created", App: "a"}); err != nil {
		t.Fatalf("register: %v", err)
	}
	matches, err := store.MatchEventTriggers(ctx, domain.DefaultNamespaceID, "order.created")
	if err != nil {
		t.Fatalf("match: %v", err)
	}
	if len(matches) != 1 || matches[0].Workflow.Name != "order.created" {
		t.Fatalf("matches = %+v, want one implicit match for order.created", matches)
	}
}

func TestRegisterPreservesCronCursorOnUnchangedExpr(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	t1 := time.Date(2030, 1, 1, 9, 0, 0, 0, time.UTC)
	if err := store.RegisterWorkflow(ctx, cronDef("daily", "0 9 * * *", t1)); err != nil {
		t.Fatalf("register: %v", err)
	}

	// Re-register with the same expression but a different computed next time.
	t2 := time.Date(2031, 6, 6, 9, 0, 0, 0, time.UTC)
	if err := store.RegisterWorkflow(ctx, cronDef("daily", "0 9 * * *", t2)); err != nil {
		t.Fatalf("re-register: %v", err)
	}

	due, err := store.DueCronTriggers(ctx, t1.Add(time.Hour))
	if err != nil {
		t.Fatalf("due: %v", err)
	}
	if len(due) != 1 {
		t.Fatalf("due = %d, want 1 (cursor preserved at t1)", len(due))
	}
	if !due[0].NextFireAt.Equal(t1) {
		t.Fatalf("cursor = %v, want preserved %v", due[0].NextFireAt, t1)
	}
}

func TestRegisterPreservesCronCursorForEveryExpr(t *testing.T) {
	// Cursor preservation is keyed on the raw CronExpr string (replaceTriggers), with no
	// special-casing by syntax - assert it holds for "@every" too, not just wall-clock cron.
	ctx := context.Background()
	store := openStore(t)
	t1 := time.Date(2030, 1, 1, 9, 0, 0, 0, time.UTC)
	if err := store.RegisterWorkflow(ctx, cronDef("sweep", "@every 15m", t1)); err != nil {
		t.Fatalf("register: %v", err)
	}

	t2 := time.Date(2030, 1, 1, 9, 10, 0, 0, time.UTC)
	if err := store.RegisterWorkflow(ctx, cronDef("sweep", "@every 15m", t2)); err != nil {
		t.Fatalf("re-register: %v", err)
	}

	due, err := store.DueCronTriggers(ctx, t1.Add(time.Hour))
	if err != nil {
		t.Fatalf("due: %v", err)
	}
	if len(due) != 1 {
		t.Fatalf("due = %d, want 1 (cursor preserved at t1)", len(due))
	}
	if !due[0].NextFireAt.Equal(t1) {
		t.Fatalf("cursor = %v, want preserved %v (a redeploy must not re-anchor @every)", due[0].NextFireAt, t1)
	}
}

func TestRegisterRecomputesCronCursorOnChangedExpr(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	t1 := time.Date(2030, 1, 1, 9, 0, 0, 0, time.UTC)
	if err := store.RegisterWorkflow(ctx, cronDef("daily", "0 9 * * *", t1)); err != nil {
		t.Fatalf("register: %v", err)
	}
	t2 := time.Date(2030, 1, 1, 12, 0, 0, 0, time.UTC)
	if err := store.RegisterWorkflow(ctx, cronDef("daily", "0 12 * * *", t2)); err != nil {
		t.Fatalf("re-register: %v", err)
	}

	due, err := store.DueCronTriggers(ctx, t2.Add(time.Hour))
	if err != nil {
		t.Fatalf("due: %v", err)
	}
	if len(due) != 1 || !due[0].NextFireAt.Equal(t2) {
		t.Fatalf("cursor = %+v, want recomputed %v", due, t2)
	}
}

func TestClaimCronTickFiresOnce(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	t1 := time.Date(2030, 1, 1, 9, 0, 0, 0, time.UTC)
	if err := store.RegisterWorkflow(ctx, cronDef("daily", "0 9 * * *", t1)); err != nil {
		t.Fatalf("register: %v", err)
	}
	due, err := store.DueCronTriggers(ctx, t1.Add(time.Hour))
	if err != nil || len(due) != 1 {
		t.Fatalf("due = %+v err %v", due, err)
	}
	next := time.Date(2030, 1, 2, 9, 0, 0, 0, time.UTC)

	first, err := store.ClaimCronTick(ctx, due[0].ID, due[0].NextFireAt, next, t1)
	if err != nil {
		t.Fatalf("claim 1: %v", err)
	}
	second, err := store.ClaimCronTick(ctx, due[0].ID, due[0].NextFireAt, next, t1)
	if err != nil {
		t.Fatalf("claim 2: %v", err)
	}
	if !first || second {
		t.Fatalf("claims = (%v, %v), want exactly one winner", first, second)
	}
}

// TestClaimCronTickStampsLastFiredAt checks last_fired_at lands atomically with the
// next_fire_at advance: a winning claim stamps it with the fire instant it saw, and
// a losing claim (guard mismatch) leaves it untouched.
func TestClaimCronTickStampsLastFiredAt(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	t1 := time.Date(2030, 1, 1, 9, 0, 0, 0, time.UTC)
	if err := store.RegisterWorkflow(ctx, cronDef("daily", "0 9 * * *", t1)); err != nil {
		t.Fatalf("register: %v", err)
	}
	due, err := store.DueCronTriggers(ctx, t1.Add(time.Hour))
	if err != nil || len(due) != 1 {
		t.Fatalf("due = %+v err %v", due, err)
	}
	next := time.Date(2030, 1, 2, 9, 0, 0, 0, time.UTC)
	firedAt := t1.Add(time.Minute)

	claimed, err := store.ClaimCronTick(ctx, due[0].ID, due[0].NextFireAt, next, firedAt)
	if err != nil || !claimed {
		t.Fatalf("claim = %v err %v, want a winning claim", claimed, err)
	}

	wfs, err := store.ListWorkflows(ctx, domain.DefaultNamespaceID)
	if err != nil {
		t.Fatalf("list workflows: %v", err)
	}
	sched := scheduleFor(t, wfs, "daily")
	if sched.LastFiredAt == nil || !sched.LastFiredAt.Equal(firedAt) {
		t.Fatalf("lastFiredAt = %+v, want %v", sched.LastFiredAt, firedAt)
	}

	// A second claim against the same (now stale) guard loses the CAS and must not
	// overwrite the stamp a later real claim would set.
	later := firedAt.Add(time.Hour)
	if claimed, err := store.ClaimCronTick(ctx, due[0].ID, due[0].NextFireAt, next, later); err != nil || claimed {
		t.Fatalf("second claim = %v err %v, want a losing claim", claimed, err)
	}
	wfs, err = store.ListWorkflows(ctx, domain.DefaultNamespaceID)
	if err != nil {
		t.Fatalf("list workflows: %v", err)
	}
	sched = scheduleFor(t, wfs, "daily")
	if !sched.LastFiredAt.Equal(firedAt) {
		t.Fatalf("lastFiredAt after losing claim = %v, want unchanged %v", sched.LastFiredAt, firedAt)
	}
}

func scheduleFor(t *testing.T, wfs []domain.WorkflowDefinition, name string) domain.Schedule {
	t.Helper()
	for _, w := range wfs {
		if w.Name == name && len(w.Schedules) > 0 {
			return w.Schedules[0]
		}
	}
	t.Fatalf("no schedule for workflow %q", name)
	return domain.Schedule{}
}
