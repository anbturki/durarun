package sqlstore_test

import (
	"context"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
)

// withStoreClk is withStore with the test clock exposed, so a test can control each run's
// started_at (the time-series bucket key) and its duration.
func withStoreClk(t *testing.T, fn func(t *testing.T, store *sqlstore.Store, clk *fake.Clock)) {
	t.Helper()
	clk := fake.NewClock(time.Unix(0, 0).UTC())
	fn(t, openPG(t, clk), clk)
}

func TestRunTimeSeriesBucketsByStartedAt(t *testing.T) {
	withStoreClk(t, func(t *testing.T, store *sqlstore.Store, clk *fake.Clock) {
		ctx := context.Background()
		const bucket = 3600

		// Two runs land in bucket 0 (started 0s and 100s), both succeeded with known
		// durations; a third starts at 4000s (bucket 3600) and stays queued.
		mustCreateRun(t, store, "a") // started_at = 0
		clk.Advance(2 * time.Second)
		if _, err := store.CompleteRun(ctx, "a", []byte(`{}`)); err != nil { // duration 2000ms
			t.Fatalf("complete a: %v", err)
		}
		clk.Advance(98 * time.Second)                                        // now = 100s
		mustCreateRun(t, store, "b")                                         // started_at = 100s
		clk.Advance(4 * time.Second)                                         // now = 104s
		if _, err := store.CompleteRun(ctx, "b", []byte(`{}`)); err != nil { // duration 4000ms
			t.Fatalf("complete b: %v", err)
		}
		clk.Advance(3896 * time.Second) // now = 4000s
		mustCreateRun(t, store, "c")    // started_at = 4000s, stays queued

		points, err := store.RunTimeSeries(ctx, domain.ListRunsOptions{NamespaceID: domain.DefaultNamespaceID}, bucket)
		if err != nil {
			t.Fatalf("run time series: %v", err)
		}
		if len(points) != 2 {
			t.Fatalf("got %d points, want 2: %+v", len(points), points)
		}

		zero := points[0]
		if zero.BucketUnix != 0 || zero.Status != domain.RunSucceeded || zero.Count != 2 {
			t.Fatalf("bucket 0 = %+v, want {0 succeeded 2 ...}", zero)
		}
		if zero.SumMs != 6000 || zero.MaxMs != 4000 {
			t.Fatalf("bucket 0 durations = sum %d max %d, want 6000 / 4000", zero.SumMs, zero.MaxMs)
		}

		later := points[1]
		if later.BucketUnix != bucket || later.Status != domain.RunQueued || later.Count != 1 {
			t.Fatalf("bucket %d = %+v, want {%d queued 1 ...}", bucket, later, bucket)
		}
		if later.SumMs != 0 || later.MaxMs != 0 {
			t.Fatalf("queued bucket carried a duration: sum %d max %d", later.SumMs, later.MaxMs)
		}
	})
}

// completeWithDurations creates runs that all start inside one bucket and finish with
// the given per-run durations (seconds), so a test controls the bucket's latency set.
func completeWithDurations(t *testing.T, store *sqlstore.Store, clk *fake.Clock, secs []int) {
	t.Helper()
	ctx := context.Background()
	for i, s := range secs {
		id := "r" + string(rune('a'+i))
		mustCreateRun(t, store, id)
		clk.Advance(time.Duration(s) * time.Second)
		if _, err := store.CompleteRun(ctx, id, []byte(`{}`)); err != nil {
			t.Fatalf("complete %s: %v", id, err)
		}
	}
}

func TestRunTimeSeriesPercentiles(t *testing.T) {
	withStoreClk(t, func(t *testing.T, store *sqlstore.Store, clk *fake.Clock) {
		ctx := context.Background()
		// Durations 1,2,3,4,10s (all started within one hour bucket). Continuous
		// percentiles: p50=3000ms (middle), p95=8800ms (0.8 from 4000 to 10000).
		completeWithDurations(t, store, clk, []int{1, 2, 3, 4, 10})

		points, err := store.RunTimeSeries(ctx, domain.ListRunsOptions{NamespaceID: domain.DefaultNamespaceID}, 3600)
		if err != nil {
			t.Fatalf("run time series: %v", err)
		}
		if len(points) != 1 {
			t.Fatalf("got %d points, want 1: %+v", len(points), points)
		}
		p := points[0]
		if p.P50Ms == nil || p.P95Ms == nil {
			t.Fatalf("bucket carried no percentiles: %+v", p)
		}
		if *p.P50Ms != 3000 {
			t.Fatalf("p50 = %d, want 3000", *p.P50Ms)
		}
		if *p.P95Ms != 8800 {
			t.Fatalf("p95 = %d, want 8800", *p.P95Ms)
		}
	})
}

// The run-stats scope percentiles reuse the series over one all-time bucket: with
// every run in a single bucket, FoldRunSeries yields exactly that scope's p50/p95.
func TestRunTimeSeriesScopePercentilesFold(t *testing.T) {
	withStoreClk(t, func(t *testing.T, store *sqlstore.Store, clk *fake.Clock) {
		ctx := context.Background()
		completeWithDurations(t, store, clk, []int{1, 2, 3, 4, 10})

		points, err := store.RunTimeSeries(ctx, domain.ListRunsOptions{NamespaceID: domain.DefaultNamespaceID}, 3600)
		if err != nil {
			t.Fatalf("run time series: %v", err)
		}
		buckets := domain.FoldRunSeries(points)
		if len(buckets) != 1 {
			t.Fatalf("got %d buckets, want 1", len(buckets))
		}
		b := buckets[0]
		if b.P50Ms == nil || b.P95Ms == nil {
			t.Fatalf("folded bucket carried no percentiles: %+v", b)
		}
		if *b.P50Ms != 3000 || *b.P95Ms != 8800 {
			t.Fatalf("folded p50/p95 = %d/%d, want 3000/8800", *b.P50Ms, *b.P95Ms)
		}
		// Average stays the mean (20000/5), independent of the percentiles.
		if b.AvgMs == nil || *b.AvgMs != 4000 {
			t.Fatalf("avg = %v, want 4000", b.AvgMs)
		}
	})
}

// A bucket with no finished run reports no percentiles (nil, not zero), matching avgMs.
func TestRunTimeSeriesPercentilesAbsentWhenNoneFinished(t *testing.T) {
	withStoreClk(t, func(t *testing.T, store *sqlstore.Store, clk *fake.Clock) {
		ctx := context.Background()
		mustCreateRun(t, store, "queued") // never completed

		points, err := store.RunTimeSeries(ctx, domain.ListRunsOptions{NamespaceID: domain.DefaultNamespaceID}, 3600)
		if err != nil {
			t.Fatalf("run time series: %v", err)
		}
		if len(points) != 1 {
			t.Fatalf("got %d points, want 1", len(points))
		}
		if points[0].P50Ms != nil || points[0].P95Ms != nil {
			t.Fatalf("unfinished bucket carried percentiles: %+v", points[0])
		}
	})
}

func TestRunTimeSeriesSinceExcludesOlderBuckets(t *testing.T) {
	withStoreClk(t, func(t *testing.T, store *sqlstore.Store, clk *fake.Clock) {
		ctx := context.Background()
		mustCreateRun(t, store, "old") // started_at = 0
		clk.Advance(10_000 * time.Second)
		mustCreateRun(t, store, "new") // started_at = 10000s

		since := time.Unix(5000, 0).UTC()
		points, err := store.RunTimeSeries(ctx, domain.ListRunsOptions{NamespaceID: domain.DefaultNamespaceID, Since: since}, 3600)
		if err != nil {
			t.Fatalf("run time series: %v", err)
		}
		if len(points) != 1 || points[0].Count != 1 {
			t.Fatalf("since filter = %+v, want a single bucket holding only the newer run", points)
		}
	})
}
