package sqlstore_test

import (
	"context"
	"testing"

	"github.com/anbturki/durarun/domain"
)

// TestRunSessionFallbackAndPassthrough covers the session model: a run with no
// supplied session falls back to its own id (it roots its own conversation), a
// caller-supplied session passes through verbatim, and a child threads its
// parent's session in from the call site (proving the column carries it).
func TestRunSessionFallbackAndPassthrough(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)

	solo, err := store.CreateRun(ctx, domain.CreateRunInput{NamespaceID: domain.DefaultNamespaceID, ID: "solo", WorkflowName: "wf", App: "a"})
	if err != nil {
		t.Fatalf("create solo: %v", err)
	}
	if solo.Session != "solo" {
		t.Fatalf("solo session = %q, want its own id %q (fallback)", solo.Session, "solo")
	}

	supplied, err := store.CreateRun(ctx, domain.CreateRunInput{
		NamespaceID: domain.DefaultNamespaceID,
		ID:          "run-a", WorkflowName: "wf", App: "a", Session: "conv-1",
	})
	if err != nil {
		t.Fatalf("create supplied: %v", err)
	}
	if supplied.Session != "conv-1" {
		t.Fatalf("supplied session = %q, want %q (passthrough wins)", supplied.Session, "conv-1")
	}
	if reload := mustGetRun(t, store, "run-a"); reload.Session != "conv-1" {
		t.Fatalf("reloaded session = %q, want %q", reload.Session, "conv-1")
	}

	child, err := store.CreateRun(ctx, domain.CreateRunInput{
		NamespaceID: domain.DefaultNamespaceID,
		ID:          "run-b", WorkflowName: "wf", App: "a", ParentRunID: "run-a", Session: supplied.Session,
	})
	if err != nil {
		t.Fatalf("create child: %v", err)
	}
	if child.Session != "conv-1" {
		t.Fatalf("child session = %q, want inherited %q", child.Session, "conv-1")
	}
}

// TestListRunsBySession scopes the run listing to one conversation, the primitive a
// sessions view drills through.
func TestListRunsBySession(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)

	for _, id := range []string{"r1", "r2"} {
		if _, err := store.CreateRun(ctx, domain.CreateRunInput{NamespaceID: domain.DefaultNamespaceID, ID: id, WorkflowName: "wf", App: "a", Session: "conv-x"}); err != nil {
			t.Fatalf("create %s: %v", id, err)
		}
	}
	if _, err := store.CreateRun(ctx, domain.CreateRunInput{NamespaceID: domain.DefaultNamespaceID, ID: "r3", WorkflowName: "wf", App: "a", Session: "conv-y"}); err != nil {
		t.Fatalf("create r3: %v", err)
	}

	got, err := store.ListRuns(ctx, domain.ListRunsOptions{NamespaceID: domain.DefaultNamespaceID, Session: "conv-x"})
	if err != nil {
		t.Fatalf("list by session: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("conv-x runs = %d, want 2", len(got))
	}
	for _, r := range got {
		if r.Session != "conv-x" {
			t.Fatalf("run %s session = %q, want conv-x", r.ID, r.Session)
		}
	}
}
