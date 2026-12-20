package domain

import "math"

// RunStats summarizes run counts by status. SuccessRate is the rounded percentage
// of finished (succeeded + failed) runs that succeeded; 100 while nothing has
// finished, so a fresh namespace doesn't read as failing.
type RunStats struct {
	Total       int
	Active      int
	Queued      int
	Running     int
	Succeeded   int
	Failed      int
	SuccessRate int
}

func SummarizeRunCounts(c map[RunStatus]int) RunStats {
	total := 0
	for _, n := range c {
		total += n
	}
	succeeded, failed := c[RunSucceeded], c[RunFailed]
	rate := 100
	if finished := succeeded + failed; finished > 0 {
		rate = int(math.Round(float64(succeeded) / float64(finished) * 100))
	}
	return RunStats{
		Total:       total,
		Active:      c[RunRunning] + c[RunWaiting] + c[RunQueued],
		Queued:      c[RunQueued],
		Running:     c[RunRunning],
		Succeeded:   succeeded,
		Failed:      failed,
		SuccessRate: rate,
	}
}

// RunSeriesBucket is one time bucket of the run time-series: per-status counts
// plus a latency summary (avg/max/p50/p95 over the bucket's terminal runs, the only
// ones carrying a duration).
type RunSeriesBucket struct {
	BucketUnix int64
	Counts     map[RunStatus]int
	Total      int
	AvgMs      *int64
	MaxMs      *int64
	P50Ms      *int64
	P95Ms      *int64
}

// FoldRunSeries folds the flat (bucket, status) rows - already ordered by bucket -
// into one aggregate per bucket.
func FoldRunSeries(points []RunSeriesPoint) []RunSeriesBucket {
	var buckets []RunSeriesBucket
	for _, group := range groupByBucket(points) {
		buckets = append(buckets, foldBucket(group))
	}
	return buckets
}

// groupByBucket splits a bucket-ordered slice into contiguous runs of rows that
// share a BucketUnix.
func groupByBucket(points []RunSeriesPoint) [][]RunSeriesPoint {
	var groups [][]RunSeriesPoint
	start := 0
	for i := range points {
		last := i+1 == len(points)
		if last || points[i+1].BucketUnix != points[start].BucketUnix {
			groups = append(groups, points[start:i+1])
			start = i + 1
		}
	}
	return groups
}

func foldBucket(group []RunSeriesPoint) RunSeriesBucket {
	b := RunSeriesBucket{
		BucketUnix: group[0].BucketUnix,
		Counts:     map[RunStatus]int{},
	}
	var termCount, termSumMs int64
	for _, p := range group {
		b.Counts[p.Status] += p.Count
		b.Total += p.Count
		// P50Ms/P95Ms are bucket-wide (identical on every slot of the bucket): take
		// them from the first slot that carries them, not only the terminal ones.
		if b.P50Ms == nil && p.P50Ms != nil {
			b.P50Ms, b.P95Ms = p.P50Ms, p.P95Ms
		}
		if !p.Status.IsTerminal() {
			continue
		}
		termCount += int64(p.Count)
		termSumMs += p.SumMs
		if b.MaxMs == nil || p.MaxMs > *b.MaxMs {
			m := p.MaxMs
			b.MaxMs = &m
		}
	}
	if termCount > 0 {
		avg := termSumMs / termCount
		b.AvgMs = &avg
	}
	return b
}
