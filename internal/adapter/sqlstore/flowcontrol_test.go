package sqlstore_test

import (
	"context"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
)

func flowStore(t *testing.T) *sqlstore.Store {
	t.Helper()
	s := openPG(t, fake.NewClock(time.Now()))
	return s
}

func TestWorkflowFlowControlRoundTrip(t *testing.T) {
	ctx := context.Background()
	s := flowStore(t)
	want := domain.FlowControl{
		Concurrency: &domain.Concurrency{Limit: 5, Key: "accountId"},
		Throttle:    &domain.Rate{Limit: 10, Per: time.Minute, Key: "tenant"},
		Singleton:   &domain.Singleton{Key: "id", Mode: domain.SingletonCancel},
	}
	if err := s.RegisterWorkflow(ctx, domain.WorkflowDefinition{NamespaceID: domain.DefaultNamespaceID, Name: "wf", App: "app", Flow: want}); err != nil {
		t.Fatalf("register: %v", err)
	}
	got, err := s.GetWorkflow(ctx, domain.DefaultNamespaceID, "app", "wf")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if c := got.Flow.Concurrency; c == nil || c.Limit != 5 || c.Key != "accountId" {
		t.Fatalf("concurrency round-trip = %+v", c)
	}
	if r := got.Flow.Throttle; r == nil || r.Limit != 10 || r.Per != time.Minute || r.Key != "tenant" {
		t.Fatalf("throttle round-trip = %+v", r)
	}
	if sg := got.Flow.Singleton; sg == nil || sg.Mode != domain.SingletonCancel {
		t.Fatalf("singleton round-trip = %+v", sg)
	}
}

func TestWorkflowNoFlowControl(t *testing.T) {
	ctx := context.Background()
	s := flowStore(t)
	if err := s.RegisterWorkflow(ctx, domain.WorkflowDefinition{NamespaceID: domain.DefaultNamespaceID, Name: "wf", App: "app"}); err != nil {
		t.Fatalf("register: %v", err)
	}
	got, err := s.GetWorkflow(ctx, domain.DefaultNamespaceID, "app", "wf")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.Flow.Concurrency != nil || got.Flow.Throttle != nil || got.Flow.Singleton != nil {
		t.Fatalf("expected zero FlowControl, got %+v", got.Flow)
	}
}

func TestActiveSingletonRunsExcludesTerminal(t *testing.T) {
	ctx := context.Background()
	s := flowStore(t)
	mk := func(id, key string) {
		if _, err := s.CreateRun(ctx, domain.CreateRunInput{
			NamespaceID: domain.DefaultNamespaceID,
			ID:          id, WorkflowName: "wf", App: "app", SingletonKey: key,
		}); err != nil {
			t.Fatalf("create %s: %v", id, err)
		}
	}
	mk("r1", "k")
	mk("r2", "k")
	mk("other", "j")

	active, err := s.ActiveSingletonRuns(ctx, domain.DefaultNamespaceID, "wf", "k")
	if err != nil {
		t.Fatalf("active: %v", err)
	}
	if len(active) != 2 {
		t.Fatalf("active = %v, want 2 runs in scope k", active)
	}

	if err := s.CancelRun(ctx, "r1"); err != nil {
		t.Fatalf("cancel r1: %v", err)
	}
	active, err = s.ActiveSingletonRuns(ctx, domain.DefaultNamespaceID, "wf", "k")
	if err != nil {
		t.Fatalf("active after cancel: %v", err)
	}
	if len(active) != 1 || active[0] != "r2" {
		t.Fatalf("active = %v, want [r2] (terminal excluded)", active)
	}
}
