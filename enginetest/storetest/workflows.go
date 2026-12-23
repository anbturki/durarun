package storetest

import (
	"encoding/json"
	"slices"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
)

const hourly = "0 * * * *"

func (h *harness) register(def domain.WorkflowDefinition) {
	h.t.Helper()
	if def.NamespaceID == "" {
		def.NamespaceID = nsA
	}
	if def.App == "" {
		def.App = appName
	}
	expectNoErr(h.t, "register "+def.Name, h.store.RegisterWorkflow(h.ctx, def))
}

func (h *harness) listWorkflows(ns string) []domain.WorkflowDefinition {
	h.t.Helper()
	defs, err := h.store.ListWorkflows(h.ctx, ns)
	expectNoErr(h.t, "list workflows", err)
	return defs
}

func fullDefinition() domain.WorkflowDefinition {
	return domain.WorkflowDefinition{
		Name: workflowName, NamespaceID: nsA, App: appName,
		Retry:     domain.RetryPolicy{MaxAttempts: 3, Backoff: domain.BackoffExponential, InitialDelayMs: 200, MaxDelayMs: 5_000},
		Flow:      domain.FlowControl{Concurrency: &domain.Concurrency{Limit: 2, Key: "event.data.user"}, Throttle: &domain.Rate{Limit: 5, Per: time.Minute}},
		OnFailure: true,
		Steps:     []domain.StepManifest{{Name: "charge", Description: "charge the card"}},
		Tools:     []domain.ToolManifest{{Name: "refund", Source: "code", RequiresApproval: true}},
		Agents:    []domain.AgentManifest{{ID: "support", Model: "m", MaxIterations: 4}},
	}
}

func runWorkflowCases(t *testing.T, newStore NewStore) {
	t.Run("register stores the definition and re-registering updates it", func(t *testing.T) {
		h := open(t, newStore)
		registered := h.now()
		def := fullDefinition()
		h.register(def)
		got, err := h.store.GetWorkflow(h.ctx, nsA, appName, workflowName)
		expectNoErr(t, "get", err)
		expectDefinition(t, got, def)
		if !got.RegisteredAt.Equal(registered) || !got.UpdatedAt.Equal(registered) || got.Triggers != nil || got.Schedules != nil {
			t.Fatalf("definition = %+v", got)
		}

		h.advance(tick)
		def.Retry.MaxAttempts, def.OnFailure, def.Steps, def.Tools, def.Agents = 1, false, nil, nil, nil
		def.Flow = domain.FlowControl{}
		h.register(def)
		got, _ = h.store.GetWorkflow(h.ctx, nsA, appName, workflowName)
		if got.Retry.MaxAttempts != 1 || got.OnFailure || got.Steps != nil || got.Tools != nil || got.Agents != nil || got.Flow.Concurrency != nil {
			t.Fatalf("updated definition = %+v", got)
		}
		if !got.RegisteredAt.Equal(registered) || !got.UpdatedAt.Equal(h.now()) {
			t.Fatalf("timestamps = %v / %v", got.RegisteredAt, got.UpdatedAt)
		}
		_, err = h.store.GetWorkflow(h.ctx, nsB, appName, workflowName)
		expectErr(t, "get from another namespace", err, domain.ErrUnknownWorkflow)
		expectErr(t, "empty namespace", h.store.RegisterWorkflow(h.ctx, domain.WorkflowDefinition{Name: "x", App: appName}), domain.ErrNamespaceRequired)
	})

	t.Run("lookup prefers the caller's app, then the first app by name", func(t *testing.T) {
		h := open(t, newStore)
		for _, app := range []string{"beta", "alpha"} {
			h.register(domain.WorkflowDefinition{Name: "notify", App: app})
		}
		for prefer, want := range map[string]string{"beta": "beta", "alpha": "alpha", "gamma": "alpha"} {
			got, err := h.store.LookupWorkflow(h.ctx, nsA, prefer, "notify")
			if err != nil || got.App != want {
				t.Fatalf("lookup preferring %q = %q, %v; want %q", prefer, got.App, err, want)
			}
		}
		_, err := h.store.LookupWorkflow(h.ctx, nsB, "beta", "notify")
		expectErr(t, "lookup in another namespace", err, domain.ErrUnknownWorkflow)
	})

	t.Run("list workflows attaches triggers and schedules", func(t *testing.T) {
		h := open(t, newStore)
		next := h.now().Add(time.Hour)
		h.register(domain.WorkflowDefinition{Name: "sync", App: "web", Triggers: []domain.Trigger{
			{Kind: domain.TriggerEvent, EventPattern: "user.*", If: "event.data.vip"},
			{Kind: domain.TriggerCron, CronExpr: hourly, NextFireAt: next},
		}})
		h.register(domain.WorkflowDefinition{Name: "audit", App: "web"})
		h.register(domain.WorkflowDefinition{Name: "zeta", App: "api"})
		h.register(domain.WorkflowDefinition{Name: "elsewhere", NamespaceID: nsB})

		defs := h.listWorkflows(nsA)
		names := make([]string, len(defs))
		for i, d := range defs {
			names[i] = d.App + "/" + d.Name
		}
		if !slices.Equal(names, []string{"api/zeta", "web/audit", "web/sync"}) {
			t.Fatalf("workflows = %v", names)
		}
		audit, sync := defs[1], defs[2]
		if len(audit.Triggers) != 1 || audit.Triggers[0].Kind != domain.TriggerEvent || audit.Triggers[0].EventPattern != "audit" || audit.Schedules != nil {
			t.Fatalf("default trigger = %+v / %+v", audit.Triggers, audit.Schedules)
		}
		if len(sync.Triggers) != 2 || sync.Triggers[0].If != "event.data.vip" || sync.Triggers[1].CronExpr != hourly || !sync.Triggers[1].NextFireAt.Equal(next) {
			t.Fatalf("triggers = %+v", sync.Triggers)
		}
		if len(sync.Schedules) != 1 || sync.Schedules[0].Cron != hourly || !sync.Schedules[0].NextFireAt.Equal(next) || sync.Schedules[0].IsStale {
			t.Fatalf("schedules = %+v", sync.Schedules)
		}

		h.advance(4 * time.Hour)
		if stale := h.listWorkflows(nsA)[2].Schedules[0]; !stale.IsStale {
			t.Fatalf("a schedule that missed its ticks = %+v", stale)
		}
	})

	t.Run("event triggers match exact and wildcard names in one namespace", func(t *testing.T) {
		h := open(t, newStore)
		h.register(domain.WorkflowDefinition{Name: "exact", Triggers: []domain.Trigger{{Kind: domain.TriggerEvent, EventPattern: "order.paid", If: "event.data.big"}}})
		h.register(domain.WorkflowDefinition{Name: "wild", Triggers: []domain.Trigger{{Kind: domain.TriggerEvent, EventPattern: "order.*"}}})
		h.register(domain.WorkflowDefinition{Name: "unrelated", Triggers: []domain.Trigger{{Kind: domain.TriggerEvent, EventPattern: "user.*"}}})
		h.register(domain.WorkflowDefinition{Name: "scheduled", Triggers: []domain.Trigger{{Kind: domain.TriggerCron, CronExpr: hourly, NextFireAt: h.now()}}})
		h.register(domain.WorkflowDefinition{Name: "foreign", NamespaceID: nsB, Triggers: []domain.Trigger{{Kind: domain.TriggerEvent, EventPattern: "order.paid"}}})

		matches, err := h.store.MatchEventTriggers(h.ctx, nsA, "order.paid")
		expectNoErr(t, "match", err)
		got := map[string]string{}
		for _, m := range matches {
			got[m.Workflow.Name] = m.If
			if m.Workflow.NamespaceID != nsA || m.Workflow.App != appName {
				t.Fatalf("matched definition = %+v", m.Workflow)
			}
		}
		if len(got) != 2 || got["exact"] != "event.data.big" || got["wild"] != "" {
			t.Fatalf("matches = %v", got)
		}
		if m, _ := h.store.MatchEventTriggers(h.ctx, nsA, "order"); len(m) != 0 {
			t.Fatalf("a bare prefix matched %+v", m)
		}
		if m, _ := h.store.MatchEventTriggers(h.ctx, nsA, "unrelated"); len(m) != 0 {
			t.Fatalf("a workflow with declared triggers matched its own name: %+v", m)
		}
		for event, want := range map[string]bool{"order.sent": true, "user.created": true, "invoice.paid": false} {
			if has, err := h.store.HasEventSubscribers(h.ctx, nsA, event); err != nil || has != want {
				t.Fatalf("subscribers of %q = %v, %v; want %v", event, has, err, want)
			}
		}
		if has, _ := h.store.HasEventSubscribers(h.ctx, nsB, "order.sent"); has {
			t.Fatal("a subscriber leaked across namespaces")
		}
	})

	t.Run("cron ticks are due once and claimed once", func(t *testing.T) {
		h := open(t, newStore)
		first := h.now().Add(time.Minute)
		h.register(domain.WorkflowDefinition{Name: "report", Triggers: []domain.Trigger{{Kind: domain.TriggerCron, CronExpr: hourly, NextFireAt: first}}})
		h.register(domain.WorkflowDefinition{Name: "elsewhere", NamespaceID: nsB, Triggers: []domain.Trigger{{Kind: domain.TriggerCron, CronExpr: hourly, NextFireAt: first.Add(time.Hour)}}})

		if due := h.dueCron(first.Add(-tick)); len(due) != 0 {
			t.Fatalf("due early = %+v", due)
		}
		due := h.dueCron(first)
		if len(due) != 1 || due[0].WorkflowName != "report" || due[0].NamespaceID != nsA || due[0].App != appName || due[0].CronExpr != hourly || !due[0].NextFireAt.Equal(first) {
			t.Fatalf("due = %+v", due)
		}
		next := first.Add(time.Hour)
		firedAt := h.advance(time.Minute)
		ok, err := h.store.ClaimCronTick(h.ctx, due[0].ID, first, next, firedAt)
		if err != nil || !ok {
			t.Fatalf("claim = %v, %v", ok, err)
		}
		if ok, _ := h.store.ClaimCronTick(h.ctx, due[0].ID, first, next, firedAt); ok {
			t.Fatal("a tick was claimed twice")
		}
		if due := h.dueCron(first); len(due) != 0 {
			t.Fatalf("a claimed tick is still due: %+v", due)
		}
		if got := h.dueCron(next); len(got) != 2 {
			t.Fatalf("due at the next tick = %+v", got)
		}
		report := h.listWorkflows(nsA)[0].Schedules[0]
		expectTime(t, "last fired", report.LastFiredAt, firedAt)
		if !report.NextFireAt.Equal(next) {
			t.Fatalf("next fire = %v", report.NextFireAt)
		}

		h.register(domain.WorkflowDefinition{Name: "report", Triggers: []domain.Trigger{{Kind: domain.TriggerCron, CronExpr: hourly, NextFireAt: h.now()}}})
		kept := h.listWorkflows(nsA)[0].Schedules[0]
		if !kept.NextFireAt.Equal(next) || kept.LastFiredAt == nil {
			t.Fatalf("an unchanged expression lost its cursor: %+v", kept)
		}
		fresh := h.now().Add(2 * time.Hour)
		h.register(domain.WorkflowDefinition{Name: "report", Triggers: []domain.Trigger{{Kind: domain.TriggerCron, CronExpr: "30 * * * *", NextFireAt: fresh}}})
		changed := h.listWorkflows(nsA)[0].Schedules[0]
		if !changed.NextFireAt.Equal(fresh) {
			t.Fatalf("a changed expression kept the old next fire: %+v", changed)
		}
		expectTime(t, "last fired carried to a changed expression", changed.LastFiredAt, firedAt)
	})
}

func (h *harness) dueCron(asOf time.Time) []domain.DueCronTrigger {
	h.t.Helper()
	due, err := h.store.DueCronTriggers(h.ctx, asOf)
	expectNoErr(h.t, "due cron", err)
	return due
}

func expectDefinition(t *testing.T, got, want domain.WorkflowDefinition) {
	t.Helper()
	identity := got.Name == want.Name && got.NamespaceID == want.NamespaceID && got.App == want.App
	if !identity || got.Retry != want.Retry || got.OnFailure != want.OnFailure {
		t.Fatalf("definition = %+v", got)
	}
	gotFlow, _ := json.Marshal(got.Flow)
	wantFlow, _ := json.Marshal(want.Flow)
	if string(gotFlow) != string(wantFlow) {
		t.Fatalf("flow = %s, want %s", gotFlow, wantFlow)
	}
	if !slices.Equal(got.Steps, want.Steps) || len(got.Tools) != 1 || got.Tools[0].Name != "refund" || !got.Tools[0].RequiresApproval {
		t.Fatalf("manifests = %+v / %+v", got.Steps, got.Tools)
	}
	if len(got.Agents) != 1 || got.Agents[0].ID != "support" || got.Agents[0].MaxIterations != 4 {
		t.Fatalf("agents = %+v", got.Agents)
	}
}
