package control_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/enginetest/testpg"
	"github.com/anbturki/durarun/internal/adapter/idgen"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
	"github.com/anbturki/durarun/internal/app/control"
	"github.com/anbturki/durarun/protocol"
)

// fakeDispatcher stands in for *ingest.Ingestor so control.TriggerWorkflow's own
// ordering (lookup, resolve-runner, dedupe, dispatch, audit) can be tested in
// isolation from ingest's flow-control internals.
type fakeDispatcher struct {
	err     error
	outcome domain.TriggerOutcome
	calls   []fakeDispatchCall
}

type fakeDispatchCall struct {
	namespaceID string
	workflow    string
	app         string
	req         protocol.EventRequest
	kind        domain.TriggerKind
}

func (f *fakeDispatcher) TriggerAs(_ context.Context, namespaceID string, def domain.WorkflowDefinition, req protocol.EventRequest, kind domain.TriggerKind, _ domain.RunStart) (domain.TriggerOutcome, error) {
	f.calls = append(f.calls, fakeDispatchCall{namespaceID: namespaceID, workflow: def.Name, app: def.App, req: req, kind: kind})
	if f.err != nil {
		return domain.TriggerOutcome{}, f.err
	}
	out := f.outcome
	out.Workflow, out.App = def.Name, def.App
	return out, nil
}

func newTriggerController(t *testing.T, disp *fakeDispatcher) (*control.Controller, *sqlstore.Store) {
	t.Helper()
	store := testpg.Open(t, fake.NewClock(time.Now()))
	c := control.New(control.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Queue: &fakeQueue{}, IDGen: idgen.New(), Clock: fake.NewClock(time.Now()),
		Dispatcher: disp, Runners: store,
	})
	return c, store
}

func registerWorkflowWithRunner(t *testing.T, ctx context.Context, store *sqlstore.Store, def domain.WorkflowDefinition) {
	t.Helper()
	if err := store.RegisterWorkflow(ctx, def); err != nil {
		t.Fatalf("register workflow: %v", err)
	}
	if err := store.Register(ctx, domain.RunnerRegistration{
		NamespaceID: domain.DefaultNamespaceID, App: def.App, RunnerID: "r1",
		URL: "http://r1/invoke", Workflows: []string{def.Name},
	}); err != nil {
		t.Fatalf("register runner: %v", err)
	}
}

func TestTriggerWorkflowUnknownWorkflowWrapsNotFoundSentinel(t *testing.T) {
	ctx := authedCtx()
	c, _ := newTriggerController(t, &fakeDispatcher{})

	_, err := c.TriggerWorkflow(ctx, domain.TriggerWorkflowInput{
		NamespaceID: domain.DefaultNamespaceID, App: "shop", Workflow: "missing",
	})
	if !errors.Is(err, domain.ErrWorkflowNotFound) {
		t.Fatalf("err = %v, want it to wrap ErrWorkflowNotFound", err)
	}
	if !errors.Is(err, domain.ErrUnknownWorkflow) {
		t.Fatalf("err = %v, want it to still match ErrUnknownWorkflow (existing callers)", err)
	}
}

func TestTriggerWorkflowNoCapableRunnerReturnsErrRunnerNotFound(t *testing.T) {
	ctx := authedCtx()
	c, store := newTriggerController(t, &fakeDispatcher{})
	if err := store.RegisterWorkflow(ctx, domain.WorkflowDefinition{NamespaceID: domain.DefaultNamespaceID, Name: "report", App: "a"}); err != nil {
		t.Fatalf("register: %v", err)
	}

	_, err := c.TriggerWorkflow(ctx, domain.TriggerWorkflowInput{
		NamespaceID: domain.DefaultNamespaceID, App: "a", Workflow: "report",
	})
	if !errors.Is(err, domain.ErrRunnerNotFound) {
		t.Fatalf("err = %v, want ErrRunnerNotFound", err)
	}
}

func TestTriggerWorkflowGateShortCircuitReportedNotThrown(t *testing.T) {
	ctx := authedCtx()
	disp := &fakeDispatcher{outcome: domain.TriggerOutcome{Debounced: true}}
	c, store := newTriggerController(t, disp)
	registerWorkflowWithRunner(t, ctx, store, domain.WorkflowDefinition{NamespaceID: domain.DefaultNamespaceID, Name: "report", App: "a"})

	out, err := c.TriggerWorkflow(ctx, domain.TriggerWorkflowInput{
		NamespaceID: domain.DefaultNamespaceID, App: "a", Workflow: "report",
	})
	if err != nil {
		t.Fatalf("trigger workflow: %v", err)
	}
	if !out.Debounced || out.RunID != "" {
		t.Fatalf("out = %+v, want a reported debounce with no run, not an error", out)
	}

	acts, err := store.ListControlActions(ctx, domain.ListControlActionsOptions{
		NamespaceID: domain.DefaultNamespaceID, Action: domain.ControlTriggerWorkflow,
	})
	if err != nil {
		t.Fatalf("list control actions: %v", err)
	}
	if len(acts) != 1 {
		t.Fatalf("control actions = %d, want 1 (recorded even though the gate produced no run)", len(acts))
	}
}

func TestTriggerWorkflowDedupeClaimReleasedOnDispatchFailure(t *testing.T) {
	ctx := authedCtx()
	disp := &fakeDispatcher{err: errors.New("dispatch boom")}
	c, store := newTriggerController(t, disp)
	registerWorkflowWithRunner(t, ctx, store, domain.WorkflowDefinition{NamespaceID: domain.DefaultNamespaceID, Name: "report", App: "a"})

	in := domain.TriggerWorkflowInput{
		NamespaceID: domain.DefaultNamespaceID, App: "a", Workflow: "report", DedupeID: "click-1",
	}
	if _, err := c.TriggerWorkflow(ctx, in); err == nil {
		t.Fatalf("want the dispatch error to propagate")
	}

	// If the claim were not released, this retry would see !fresh and report Deduped
	// instead of dispatching a second time.
	disp.err = nil
	out, err := c.TriggerWorkflow(ctx, in)
	if err != nil {
		t.Fatalf("retry after release: %v", err)
	}
	if out.Deduped {
		t.Fatalf("retry reported deduped, want the released claim to allow a fresh dispatch")
	}
	if len(disp.calls) != 2 {
		t.Fatalf("dispatch calls = %d, want 2 (the failed attempt plus the retry)", len(disp.calls))
	}
}

func TestTriggerWorkflowDedupeClaimLossSkipsDispatch(t *testing.T) {
	ctx := authedCtx()
	disp := &fakeDispatcher{}
	c, store := newTriggerController(t, disp)
	registerWorkflowWithRunner(t, ctx, store, domain.WorkflowDefinition{NamespaceID: domain.DefaultNamespaceID, Name: "report", App: "a"})

	in := domain.TriggerWorkflowInput{
		NamespaceID: domain.DefaultNamespaceID, App: "a", Workflow: "report", DedupeID: "click-1",
	}
	if _, err := c.TriggerWorkflow(ctx, in); err != nil {
		t.Fatalf("first trigger: %v", err)
	}
	if len(disp.calls) != 1 {
		t.Fatalf("dispatch calls = %d, want 1", len(disp.calls))
	}

	out, err := c.TriggerWorkflow(ctx, in)
	if err != nil {
		t.Fatalf("second trigger: %v", err)
	}
	if !out.Deduped {
		t.Fatalf("out = %+v, want deduped", out)
	}
	if len(disp.calls) != 1 {
		t.Fatalf("dispatch calls after a lost claim = %d, want still 1 (no second dispatch)", len(disp.calls))
	}
}

func TestTriggerWorkflowDefaultsEventNameAndInput(t *testing.T) {
	ctx := authedCtx()
	disp := &fakeDispatcher{outcome: domain.TriggerOutcome{RunID: "run-1"}}
	c, store := newTriggerController(t, disp)
	registerWorkflowWithRunner(t, ctx, store, domain.WorkflowDefinition{NamespaceID: domain.DefaultNamespaceID, Name: "report", App: "a"})

	out, err := c.TriggerWorkflow(ctx, domain.TriggerWorkflowInput{
		NamespaceID: domain.DefaultNamespaceID, App: "a", Workflow: "report",
	})
	if err != nil {
		t.Fatalf("trigger: %v", err)
	}
	if out.RunID != "run-1" {
		t.Fatalf("runId = %q, want run-1", out.RunID)
	}
	if len(disp.calls) != 1 {
		t.Fatalf("dispatch calls = %d, want 1", len(disp.calls))
	}
	call := disp.calls[0]
	if call.kind != domain.TriggerManual {
		t.Fatalf("kind = %q, want manual", call.kind)
	}
	if call.req.Name != "report" {
		t.Fatalf("event name = %q, want the workflow name as default", call.req.Name)
	}
	if string(call.req.Data) != "{}" {
		t.Fatalf("data = %s, want the {} default", call.req.Data)
	}
}

func TestTriggerWorkflowEventNameOverrideIsLabelOnly(t *testing.T) {
	ctx := authedCtx()
	disp := &fakeDispatcher{}
	c, store := newTriggerController(t, disp)
	registerWorkflowWithRunner(t, ctx, store, domain.WorkflowDefinition{NamespaceID: domain.DefaultNamespaceID, Name: "report", App: "a"})

	if _, err := c.TriggerWorkflow(ctx, domain.TriggerWorkflowInput{
		NamespaceID: domain.DefaultNamespaceID, App: "a", Workflow: "report",
		EventName: "order.created", Input: []byte(`{"id":1}`),
	}); err != nil {
		t.Fatalf("trigger: %v", err)
	}
	call := disp.calls[0]
	if call.req.Name != "order.created" {
		t.Fatalf("event name = %q, want the override", call.req.Name)
	}
	if string(call.req.Data) != `{"id":1}` {
		t.Fatalf("data = %s, want the caller's input", call.req.Data)
	}
}
