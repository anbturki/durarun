package sqlstore_test

import (
	"context"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/enginetest/testpg"
)

func TestOpenIsIdempotentAndPreservesData(t *testing.T) {
	ctx := context.Background()
	clk := fake.NewClock(time.Now())
	store, _ := openPGShared(t, clk)

	run, err := store.CreateRun(ctx, domain.CreateRunInput{
		NamespaceID: domain.DefaultNamespaceID,
		ID:          "run-1", WorkflowName: "wf", App: "demo", Input: []byte(`{}`),
	})
	if err != nil {
		t.Fatalf("create run: %v", err)
	}
	_ = store.Close()

	reopened := testpg.OpenAgain(t, clk)

	got, err := reopened.GetRun(ctx, run.ID)
	if err != nil {
		t.Fatalf("run lost across re-open: %v", err)
	}
	if got.ID != "run-1" {
		t.Fatalf("got run %q, want run-1", got.ID)
	}
}

func TestPingReportsReachability(t *testing.T) {
	ctx := context.Background()
	store := openPG(t, fake.NewClock(time.Now()))
	if err := store.Ping(ctx); err != nil {
		t.Fatalf("ping on open store: %v", err)
	}
	_ = store.Close()
	if err := store.Ping(ctx); err == nil {
		t.Fatal("ping on closed store should error")
	}
}
