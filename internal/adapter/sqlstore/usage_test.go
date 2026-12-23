package sqlstore_test

import (
	"context"
	"database/sql"
	"strings"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/enginetest/testpg"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
)

// Runs, step attempts and accepted events count in the hour they
// happen, and only a closed hour is read.
func TestUsageCountsInTheHourAndReadsClosedHours(t *testing.T) {
	withStore(t, func(t *testing.T, store *sqlstore.Store) {
		ctx := context.Background()
		mustCreateRun(t, store, "r1")
		if err := store.StartStep(ctx, domain.StartStepInput{RunID: "r1", Name: "a", Index: 0, Attempt: 1, Status: domain.StepRunning}); err != nil {
			t.Fatalf("start step: %v", err)
		}
		if err := store.FailStep(ctx, domain.FailStepInput{RunID: "r1", Name: "a", Attempt: 1}); err != nil {
			t.Fatalf("fail step: %v", err)
		}
		if err := store.StartStep(ctx, domain.StartStepInput{RunID: "r1", Name: "a", Index: 0, Attempt: 2, Status: domain.StepRunning}); err != nil {
			t.Fatalf("start retry: %v", err)
		}
		if err := store.CompleteStep(ctx, domain.CompleteStepInput{RunID: "r1", Name: "a", Attempt: 2}); err != nil {
			t.Fatalf("complete step: %v", err)
		}
		run, err := store.GetRun(ctx, "r1")
		if err != nil {
			t.Fatalf("get run: %v", err)
		}
		now := run.StartedAt
		if err := store.PersistEvent(ctx, domain.EventRecord{ID: "e1", Name: "x", NamespaceID: domain.DefaultNamespaceID, Source: domain.EventSourceAPI, ReceivedAt: now}); err != nil {
			t.Fatalf("persist event: %v", err)
		}

		open, err := store.UsageSince(ctx, nil, now.Truncate(time.Hour), 10)
		if err != nil || len(open) != 0 {
			t.Fatalf("usage of the open hour = %+v, %v, want none", open, err)
		}
		closed, err := store.UsageSince(ctx, nil, now.Add(2*time.Hour), 10)
		if err != nil {
			t.Fatalf("usage: %v", err)
		}
		got := map[domain.UsageMeter]int64{}
		for _, c := range closed {
			got[c.Meter] += c.Count
		}
		want := map[domain.UsageMeter]int64{domain.UsageMeterRuns: 1, domain.UsageMeterSteps: 2, domain.UsageMeterEvents: 1}
		for meter, n := range want {
			if got[meter] != n {
				t.Fatalf("usage = %v, want %v", got, want)
			}
		}
		after := domain.UsageKey{Hour: closed[0].Hour, NamespaceID: closed[0].NamespaceID, Meter: closed[0].Meter}
		rest, err := store.UsageSince(ctx, &after, now.Add(2*time.Hour), 10)
		if err != nil || len(rest) != len(closed)-1 {
			t.Fatalf("usage after the first = %d rows, %v, want %d", len(rest), err, len(closed)-1)
		}
	})
}

// An erase keeps the counters the usage sweep has not read yet, so a
// deleted namespace's last hours are still billed.
func TestEraseKeepsUsageCountersForTheSweep(t *testing.T) {
	withStore(t, func(t *testing.T, store *sqlstore.Store) {
		ctx := context.Background()
		mustCreateRun(t, store, "r1")
		later := time.Now().Add(2 * time.Hour)
		before, err := store.UsageSince(ctx, nil, later, 10)
		if err != nil || len(before) == 0 {
			t.Fatalf("usage before the erase = %+v, %v, want the run counted", before, err)
		}
		if _, err := store.EraseNamespaceData(ctx, domain.DefaultNamespaceID); err != nil {
			t.Fatalf("erase: %v", err)
		}
		after, err := store.UsageSince(ctx, nil, later, 10)
		if err != nil || len(after) != len(before) || after[0].Count != before[0].Count {
			t.Fatalf("usage after the erase = %+v, %v, want %+v still there for the sweep", after, err, before)
		}
	})
}

func stateByteHours(t *testing.T, store *sqlstore.Store) map[time.Time]int64 {
	t.Helper()
	counts, err := store.UsageSince(context.Background(), nil, time.Now().Add(24*time.Hour), 100)
	if err != nil {
		t.Fatalf("usage: %v", err)
	}
	out := map[time.Time]int64{}
	for _, c := range counts {
		if c.Meter == domain.UsageMeterStateByteHours {
			out[c.Hour.UTC()] = c.Count
		}
	}
	return out
}

func persistEvent(t *testing.T, store *sqlstore.Store, id string, data []byte) {
	t.Helper()
	err := store.PersistEvent(context.Background(), domain.EventRecord{
		ID: id, Name: "x", NamespaceID: domain.DefaultNamespaceID, Source: domain.EventSourceAPI, Data: data, ReceivedAt: time.Now(),
	})
	if err != nil {
		t.Fatalf("persist event: %v", err)
	}
}

// An hour's byte-hours are the namespace's journal bytes, sampled
// in that hour, at their peak (bytes x 1 hour), as database.storage_byte_hours.
func TestStateByteHoursAreTheHoursPeakJournalBytes(t *testing.T) {
	withStore(t, func(t *testing.T, store *sqlstore.Store) {
		ctx := context.Background()
		hour := time.Date(2026, 10, 30, 9, 0, 0, 0, time.UTC)
		sample := func(at time.Time) {
			t.Helper()
			if err := store.SampleStateBytes(ctx, at); err != nil {
				t.Fatalf("sample: %v", err)
			}
		}
		sample(hour.Add(time.Minute))
		if got := stateByteHours(t, store); len(got) != 0 {
			t.Fatalf("an empty namespace = %v, want no byte-hours", got)
		}

		mustCreateRun(t, store, "r1")
		sample(hour.Add(5 * time.Minute))
		first := stateByteHours(t, store)[hour]
		if first <= 0 {
			t.Fatalf("byte-hours with one run = %d, want > 0", first)
		}

		const payloadBytes = 1500
		payload := []byte(`"` + strings.Repeat("ab", payloadBytes/2) + `"`)
		persistEvent(t, store, "e1", payload)
		sample(hour.Add(30 * time.Minute))
		grown := stateByteHours(t, store)[hour]
		if delta := grown - first; delta < payloadBytes || delta > payloadBytes+512 {
			t.Fatalf("an event of %d bytes added %d byte-hours, want its size plus row overhead", payloadBytes, delta)
		}

		if _, err := store.DeleteEventsReceivedBefore(ctx, time.Now().Add(time.Hour)); err != nil {
			t.Fatalf("delete events: %v", err)
		}
		sample(hour.Add(50 * time.Minute))
		next := hour.Add(time.Hour)
		sample(next.Add(time.Minute))
		got := stateByteHours(t, store)
		if got[hour] != grown || got[next] != first {
			t.Fatalf("byte-hours = %v, want %d for %s (its peak) and %d for %s", got, grown, hour, first, next)
		}
	})
}

// One replica samples at a time: a sample that finds another holding the sampler's lock
// records nothing, rather than a second full scan of every journal.
func TestStateBytesSampleSkipsWhileAnotherReplicaSamples(t *testing.T) {
	withStore(t, func(t *testing.T, store *sqlstore.Store) {
		ctx := context.Background()
		mustCreateRun(t, store, "r1")
		other, err := sql.Open("pgx", testpg.DSN(t))
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer func() { _ = other.Close() }()
		conn, err := other.Conn(ctx)
		if err != nil {
			t.Fatalf("conn: %v", err)
		}
		defer func() { _ = conn.Close() }()
		if _, err := conn.ExecContext(ctx, "SELECT pg_advisory_lock($1)", sqlstore.StateBytesSampleLockKey); err != nil {
			t.Fatalf("hold the sampler's lock: %v", err)
		}
		hour := time.Date(2026, 10, 30, 9, 0, 0, 0, time.UTC)
		if err := store.SampleStateBytes(ctx, hour); err != nil {
			t.Fatalf("sample: %v", err)
		}
		if got := stateByteHours(t, store); len(got) != 0 {
			t.Fatalf("byte-hours = %v, want none while another replica holds the lock", got)
		}
		if _, err := conn.ExecContext(ctx, "SELECT pg_advisory_unlock($1)", sqlstore.StateBytesSampleLockKey); err != nil {
			t.Fatalf("release: %v", err)
		}
		if err := store.SampleStateBytes(ctx, hour); err != nil {
			t.Fatalf("sample: %v", err)
		}
		if got := stateByteHours(t, store)[hour]; got <= 0 {
			t.Fatalf("byte-hours = %d once the lock is free, want > 0", got)
		}
	})
}

// Counters older than the embedder ledger's limit (domain.UsageMaxAge) can never be
// billed, so the purge takes them, at most limit rows a call; newer hours and the open
// hour stay for the usage sweep.
func TestDeleteUsageBeforeTakesOnlyHoursPastTheCutoff(t *testing.T) {
	withStoreClk(t, func(t *testing.T, store *sqlstore.Store, clk *fake.Clock) {
		ctx := context.Background()
		clk.Advance(time.Since(clk.Now()))
		mustCreateRun(t, store, "r1")
		now := clk.Now().UTC()
		cutoff := now.Add(-domain.UsageMaxAge)
		old := []time.Time{cutoff.Add(-3 * time.Hour), cutoff.Add(-2 * time.Hour), cutoff.Add(-time.Hour)}
		kept := []time.Time{cutoff.Add(time.Hour), now}
		for _, at := range append(append([]time.Time{}, old...), kept...) {
			if err := store.SampleStateBytes(ctx, at); err != nil {
				t.Fatalf("sample: %v", err)
			}
		}
		openHour := now.Truncate(time.Hour)
		before := stateByteHours(t, store)

		first, err := store.DeleteUsageBefore(ctx, cutoff, 2)
		if err != nil || first != 2 {
			t.Fatalf("first batch = %d, %v, want 2 (the limit)", first, err)
		}
		second, err := store.DeleteUsageBefore(ctx, cutoff, 2)
		if err != nil || second != 1 {
			t.Fatalf("second batch = %d, %v, want the last old hour", second, err)
		}
		if again, err := store.DeleteUsageBefore(ctx, cutoff, 2); err != nil || again != 0 {
			t.Fatalf("third batch = %d, %v, want nothing left", again, err)
		}

		after := stateByteHours(t, store)
		for _, at := range old {
			if _, ok := after[at.Truncate(time.Hour)]; ok {
				t.Errorf("hour %s past the cutoff survived the purge", at.Truncate(time.Hour))
			}
		}
		for _, at := range kept {
			hour := at.Truncate(time.Hour)
			if after[hour] != before[hour] || after[hour] == 0 {
				t.Errorf("hour %s = %d, want %d kept", hour, after[hour], before[hour])
			}
		}
		if _, ok := after[openHour]; !ok {
			t.Errorf("the open hour %s was purged", openHour)
		}
		rest, err := store.UsageSince(ctx, nil, now.Add(2*time.Hour), 100)
		if err != nil {
			t.Fatalf("usage: %v", err)
		}
		for _, c := range rest {
			if c.Hour.Before(cutoff) {
				t.Errorf("counter %+v is older than the cutoff", c)
			}
		}
	})
}
