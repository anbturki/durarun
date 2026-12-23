package sqlstore_test

import (
	"context"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
)

func tagStore(t *testing.T) *sqlstore.Store {
	t.Helper()
	store := openPG(t, fake.NewClock(time.Now()))
	return store
}

func createTaggedRun(t *testing.T, ctx context.Context, s *sqlstore.Store, id string, tags map[string]string) {
	t.Helper()
	if _, err := s.CreateRun(ctx, domain.CreateRunInput{
		ID: id, WorkflowName: "wf", App: "app", NamespaceID: "ns-1", Tags: tags,
	}); err != nil {
		t.Fatalf("create run %s: %v", id, err)
	}
}

func TestRunTagsWriteAndReadBack(t *testing.T) {
	ctx := context.Background()
	s := tagStore(t)
	createTaggedRun(t, ctx, s, "run-1", map[string]string{"customerId": "abc", "region": "eu"})

	run, err := s.GetRun(ctx, "run-1")
	if err != nil {
		t.Fatalf("get run: %v", err)
	}
	if run.Tags["customerId"] != "abc" || run.Tags["region"] != "eu" || len(run.Tags) != 2 {
		t.Fatalf("tags = %v, want {customerId:abc, region:eu}", run.Tags)
	}
}

func TestRunTagsListEnriches(t *testing.T) {
	ctx := context.Background()
	s := tagStore(t)
	createTaggedRun(t, ctx, s, "run-1", map[string]string{"customerId": "abc"})
	createTaggedRun(t, ctx, s, "run-2", nil)

	runs, err := s.ListRuns(ctx, domain.ListRunsOptions{NamespaceID: "ns-1", Limit: 10})
	if err != nil {
		t.Fatalf("list runs: %v", err)
	}
	byID := map[string]domain.Run{}
	for _, r := range runs {
		byID[r.ID] = r
	}
	if byID["run-1"].Tags["customerId"] != "abc" {
		t.Fatalf("run-1 tags = %v, want customerId:abc", byID["run-1"].Tags)
	}
	if byID["run-2"].Tags != nil {
		t.Fatalf("run-2 has no tags, want nil, got %v", byID["run-2"].Tags)
	}
}

func TestRunTagsFilterSingle(t *testing.T) {
	ctx := context.Background()
	s := tagStore(t)
	createTaggedRun(t, ctx, s, "run-eu", map[string]string{"region": "eu"})
	createTaggedRun(t, ctx, s, "run-us", map[string]string{"region": "us"})
	createTaggedRun(t, ctx, s, "run-none", nil)

	runs, err := s.ListRuns(ctx, domain.ListRunsOptions{
		NamespaceID: "ns-1", Tags: map[string]string{"region": "eu"}, Limit: 10,
	})
	if err != nil {
		t.Fatalf("list runs: %v", err)
	}
	if len(runs) != 1 || runs[0].ID != "run-eu" {
		t.Fatalf("filter region=eu returned %d runs, want just run-eu (%v)", len(runs), tagRunIDsOf(runs))
	}
}

func TestRunTagsFilterAndAcrossKeys(t *testing.T) {
	ctx := context.Background()
	s := tagStore(t)
	createTaggedRun(t, ctx, s, "run-both", map[string]string{"region": "eu", "plan": "pro"})
	createTaggedRun(t, ctx, s, "run-eu-only", map[string]string{"region": "eu", "plan": "free"})
	createTaggedRun(t, ctx, s, "run-pro-only", map[string]string{"region": "us", "plan": "pro"})

	runs, err := s.ListRuns(ctx, domain.ListRunsOptions{
		NamespaceID: "ns-1", Tags: map[string]string{"region": "eu", "plan": "pro"}, Limit: 10,
	})
	if err != nil {
		t.Fatalf("list runs: %v", err)
	}
	if len(runs) != 1 || runs[0].ID != "run-both" {
		t.Fatalf("AND filter returned %d runs, want just run-both (%v)", len(runs), tagRunIDsOf(runs))
	}
}

func TestRunTagsFilterMissReturnsNone(t *testing.T) {
	ctx := context.Background()
	s := tagStore(t)
	createTaggedRun(t, ctx, s, "run-1", map[string]string{"region": "eu"})

	runs, err := s.ListRuns(ctx, domain.ListRunsOptions{
		NamespaceID: "ns-1", Tags: map[string]string{"region": "does-not-exist"}, Limit: 10,
	})
	if err != nil {
		t.Fatalf("list runs: %v", err)
	}
	if len(runs) != 0 {
		t.Fatalf("filter on absent value returned %d runs, want 0 (%v)", len(runs), tagRunIDsOf(runs))
	}
}

func tagRunIDsOf(runs []domain.Run) []string {
	ids := make([]string, len(runs))
	for i, r := range runs {
		ids[i] = r.ID
	}
	return ids
}
