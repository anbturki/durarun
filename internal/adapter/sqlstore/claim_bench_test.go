package sqlstore_test

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/enginetest/testpg"
)

// BenchmarkClaimRunNamespaceScan measures how ClaimRun scales with the number of runs
// already in the namespace. The namespace concurrency cap counts active leases across
// the whole namespace; if that count is not index-supported it re-scans the namespace's
// run history on every claim, so ns/op grows with history. A supporting index keeps it
// flat. The namespace limit is set high so claims succeed and the count still runs.
func BenchmarkClaimRunNamespaceScan(b *testing.B) {
	for _, history := range []int{0, 1_000, 10_000} {
		b.Run(fmt.Sprintf("history=%d", history), func(b *testing.B) {
			ctx := context.Background()
			dsn := os.Getenv("DURARUN_TEST_PG_DSN")
			if dsn == "" {
				b.Skip("DURARUN_TEST_PG_DSN not set; skipping")
			}
			// Each size starts empty: the three share one database, so without this the
			// second reuses the first's run ids.
			testpg.Reset(b, dsn)
			s := testpg.OpenAgain(b, fake.NewClock(time.Now()))

			if err := s.SetNamespaceConcurrencyLimit(ctx, domain.DefaultNamespaceID, 1_000_000); err != nil {
				b.Fatalf("set limit: %v", err)
			}
			for i := 0; i < history; i++ {
				if _, err := s.CreateRun(ctx, domain.CreateRunInput{
					NamespaceID: domain.DefaultNamespaceID,
					ID:          fmt.Sprintf("h%d", i), WorkflowName: "wf", App: "app",
				}); err != nil {
					b.Fatalf("seed history run: %v", err)
				}
			}
			if _, err := s.CreateRun(ctx, domain.CreateRunInput{
				NamespaceID: domain.DefaultNamespaceID,
				ID:          "target", WorkflowName: "wf", App: "app",
			}); err != nil {
				b.Fatalf("create target: %v", err)
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				// Re-claim by the same engine is idempotent, so this repeatedly exercises
				// the claim gate (and its namespace-count subquery) against one row.
				if _, err := s.ClaimRun(ctx, "target", "e1", 60_000); err != nil {
					b.Fatalf("claim: %v", err)
				}
			}
		})
	}
}
