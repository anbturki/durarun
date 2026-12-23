package sqlstore

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
)

func openInternal(t *testing.T) *Store {
	t.Helper()
	s := openPGInternal(t, fake.NewClock(time.Now()))
	return s
}

// AC #5: the tag filter must be index-backed. The EXISTS on run_tag has to seek
// run_tag_lookup, never scan the table - a scan turns every tag filter into a full walk of
// a tenant's tag rows.
//
// The planner only prefers an index once the table is big enough to be worth one, so the
// rows are seeded first: on an empty table a sequential scan is the correct plan and the
// assertion would be measuring the seed size, not the index.
func TestRunTagFilterUsesIndexNotScan(t *testing.T) {
	ctx := context.Background()
	s := openInternal(t)

	for i := range 500 {
		runID := fmt.Sprintf("run-%d", i)
		if _, err := s.CreateRun(ctx, domain.CreateRunInput{
			ID: runID, NamespaceID: "ns-1", WorkflowName: "wf", App: "app",
			Tags: map[string]string{"customerId": fmt.Sprintf("cust-%d", i)},
		}); err != nil {
			t.Fatalf("seed %s: %v", runID, err)
		}
	}
	if _, err := s.db.ExecContext(ctx, "ANALYZE "+RunSchema+".run_tag"); err != nil {
		t.Fatalf("analyze: %v", err)
	}

	opts := domain.ListRunsOptions{NamespaceID: "ns-1", Tags: map[string]string{"customerId": "cust-7"}}
	conds, args := s.runListConds(opts)
	query := "EXPLAIN SELECT id FROM workflow_run" + whereClause(conds)

	rows, err := s.query(ctx, query, args...)
	if err != nil {
		t.Fatalf("explain: %v", err)
	}
	defer func() { _ = rows.Close() }()

	var plan strings.Builder
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			t.Fatalf("scan plan row: %v", err)
		}
		plan.WriteString(line)
		plan.WriteByte('\n')
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows: %v", err)
	}

	planStr := plan.String()
	if !strings.Contains(planStr, "run_tag_lookup") {
		t.Fatalf("tag filter did not use run_tag_lookup, plan:\n%s", planStr)
	}
	if strings.Contains(planStr, "Seq Scan on run_tag") {
		t.Fatalf("tag filter sequentially scanned run_tag instead of seeking, plan:\n%s", planStr)
	}
}

// A run's tags are cleared when the run is purged (ON DELETE CASCADE), so retention
// never strands orphan tag rows.
func TestRunTagsCascadeDeleteWithRun(t *testing.T) {
	ctx := context.Background()
	s := openInternal(t)

	if _, err := s.CreateRun(ctx, domain.CreateRunInput{
		ID: "run-1", WorkflowName: "wf", App: "app", NamespaceID: "ns-1",
		Tags: map[string]string{"customerId": "abc", "region": "eu"},
	}); err != nil {
		t.Fatalf("create run: %v", err)
	}
	if got := countRunTags(t, ctx, s, "run-1"); got != 2 {
		t.Fatalf("run_tag rows before delete = %d, want 2", got)
	}

	if _, err := s.CompleteRun(ctx, "run-1", []byte(`"done"`)); err != nil {
		t.Fatalf("complete run: %v", err)
	}
	if _, err := s.DeleteRunsEndedBefore(ctx, s.clock.Now().Add(time.Hour)); err != nil {
		t.Fatalf("delete runs: %v", err)
	}
	if got := countRunTags(t, ctx, s, "run-1"); got != 0 {
		t.Fatalf("run_tag rows after run delete = %d, want 0 (cascade)", got)
	}
}

func countRunTags(t *testing.T, ctx context.Context, s *Store, runID string) int {
	t.Helper()
	var n int
	if err := s.queryRow(ctx, `SELECT COUNT(*) FROM run_tag WHERE run_id = ?`, runID).Scan(&n); err != nil {
		t.Fatalf("count run_tag: %v", err)
	}
	return n
}
