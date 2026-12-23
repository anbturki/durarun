// Package porttest holds the contract suites every adapter of an engine full port passes,
// so the in-process and Redis adapters cannot drift apart.
package porttest

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
)

// QueueBackend opens one engine's queue on a shared backend: every call is another
// engine on the same backend.
type QueueBackend func(t *testing.T) domain.QueueAdapter

// NewQueueBackend returns a fresh, empty backend for one test case.
type NewQueueBackend func(t *testing.T) QueueBackend

const (
	deliveryWait = 2 * time.Second
	quietWait    = 150 * time.Millisecond
	nearFuture   = 400 * time.Millisecond
)

// RunQueueContract runs every queue case against the adapter newBackend opens. Due
// times run on the wall clock: the in-process adapter schedules on it.
func RunQueueContract(t *testing.T, newBackend NewQueueBackend) {
	t.Run("declares capabilities from the closed set", func(t *testing.T) {
		q := newBackend(t)(t)
		for _, c := range q.Capabilities() {
			if !slices.Contains(domain.QueueCapabilities, c) {
				t.Fatalf("capability %q is not in domain.QueueCapabilities", c)
			}
		}
	})

	t.Run("is healthy against a live backend", func(t *testing.T) {
		q := newBackend(t)(t)
		if err := q.Health(context.Background()); err != nil {
			t.Fatalf("health = %v, want nil", err)
		}
	})

	t.Run("delivers a run that is already due", func(t *testing.T) {
		q := newBackend(t)(t)
		q.Enqueue("ns-a", "run-due", time.Now())
		expectDelivered(t, q.Ready(), "ns-a", "run-due", deliveryWait)
	})

	t.Run("holds a future run until it is due", func(t *testing.T) {
		q := newBackend(t)(t)
		q.Enqueue("ns-a", "run-later", time.Now().Add(nearFuture))
		expectQuiet(t, q.Ready(), quietWait)
		expectDelivered(t, q.Ready(), "ns-a", "run-later", deliveryWait)
	})

	t.Run("delivers in due order", func(t *testing.T) {
		q := newBackend(t)(t)
		now := time.Now()
		q.Enqueue("ns-a", "run-second", now.Add(300*time.Millisecond))
		q.Enqueue("ns-a", "run-first", now.Add(100*time.Millisecond))
		expectDelivered(t, q.Ready(), "ns-a", "run-first", deliveryWait)
		expectDelivered(t, q.Ready(), "ns-a", "run-second", deliveryWait)
	})

	t.Run("a later enqueue does not postpone an earlier wake", func(t *testing.T) {
		q := newBackend(t)(t)
		now := time.Now()
		q.Enqueue("ns-a", "run-1", now)
		q.Enqueue("ns-a", "run-1", now.Add(time.Hour))
		expectDelivered(t, q.Ready(), "ns-a", "run-1", deliveryWait)
	})

	t.Run("an earlier enqueue brings a scheduled run forward", func(t *testing.T) {
		q := newBackend(t)(t)
		now := time.Now()
		q.Enqueue("ns-a", "run-1", now.Add(time.Hour))
		q.Enqueue("ns-a", "run-1", now)
		expectDelivered(t, q.Ready(), "ns-a", "run-1", deliveryWait)
	})

	t.Run("depth counts scheduled runs", func(t *testing.T) {
		q := newBackend(t)(t)
		ctx := context.Background()
		if d := q.Depth(ctx); d != 0 {
			t.Fatalf("empty depth = %d, want 0", d)
		}
		later := time.Now().Add(time.Hour)
		q.Enqueue("ns-a", "run-a", later)
		q.Enqueue("ns-a", "run-b", later)
		waitForDepth(t, q, 2)
	})

	t.Run("stop closes ready and is idempotent", func(t *testing.T) {
		q := newBackend(t)(t)
		q.Stop()
		q.Stop()
		expectClosed(t, q.Ready())
	})

	t.Run("concurrent stops are safe", func(t *testing.T) {
		q := newBackend(t)(t)
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(q.Stop)
		}
		wg.Wait()
		expectClosed(t, q.Ready())
	})

	t.Run("enqueue after stop is dropped without panicking", func(t *testing.T) {
		q := newBackend(t)(t)
		q.Stop()
		q.Enqueue("ns-a", "run-after-stop", time.Now())
	})

	t.Run("delivers each run with its own namespace", func(t *testing.T) {
		q := newBackend(t)(t)
		now := time.Now()
		q.Enqueue("ns-a", "run-a", now.Add(-time.Second))
		q.Enqueue("ns-b", "run-b", now)
		got := map[string]string{}
		for _, ready := range receiveN(t, q.Ready(), 2) {
			got[ready.RunID] = ready.NamespaceID
		}
		if got["run-a"] != "ns-a" || got["run-b"] != "ns-b" {
			t.Fatalf("delivered %v, want run-a in ns-a and run-b in ns-b", got)
		}
	})

	t.Run("one namespace's backlog does not starve another's due run", func(t *testing.T) {
		q := newBackend(t)(t)
		now := time.Now()
		const backlog = 20
		for i := range backlog {
			q.Enqueue("ns-flood", fmt.Sprintf("flood-%d", i), now.Add(-time.Duration(backlog-i)*time.Second))
		}
		q.Enqueue("ns-quiet", "quiet-1", now)
		first := runIDs(receiveN(t, q.Ready(), 2))
		if !slices.Contains(first, "quiet-1") {
			t.Fatalf("first two deliveries = %v, want quiet-1 among them (round robin across namespaces with due work)", first)
		}
	})

	t.Run("the rotation keeps due order within each namespace", func(t *testing.T) {
		q := newBackend(t)(t)
		now := time.Now()
		want := map[string][]string{
			"ns-a": {"a-1", "a-2", "a-3"},
			"ns-b": {"b-1", "b-2"},
		}
		for namespace, runs := range want {
			for i, runID := range runs {
				q.Enqueue(namespace, runID, now.Add(-time.Duration(len(runs)-i)*time.Second))
			}
		}
		got := map[string][]string{}
		for _, ready := range receiveN(t, q.Ready(), 5) {
			got[ready.NamespaceID] = append(got[ready.NamespaceID], ready.RunID)
		}
		for namespace, runs := range want {
			if !slices.Equal(got[namespace], runs) {
				t.Fatalf("%s delivered %v, want %v", namespace, got[namespace], runs)
			}
		}
	})

	t.Run("engines on one backend each take a due run once", func(t *testing.T) {
		open := newBackend(t)
		first := open(t)
		if !domain.Supports(first, domain.QueueCapabilityCrossEngine) {
			t.Skip("adapter does not declare cross-engine")
		}
		second := open(t)
		const runs = 20
		for i := range runs {
			first.Enqueue("ns-a", fmt.Sprintf("run-%d", i), time.Now())
		}
		counts := map[string]int{}
		deadline := time.After(5 * time.Second)
		for len(counts) < runs {
			select {
			case ready := <-first.Ready():
				counts[ready.RunID]++
			case ready := <-second.Ready():
				counts[ready.RunID]++
			case <-deadline:
				t.Fatalf("received %d of %d runs", len(counts), runs)
			}
		}
		expectQuiet(t, first.Ready(), quietWait)
		expectQuiet(t, second.Ready(), quietWait)
		for id, n := range counts {
			if n != 1 {
				t.Fatalf("run %q delivered %d times across engines, want 1", id, n)
			}
		}
	})
}

func expectDelivered(t *testing.T, ready <-chan domain.ReadyRun, namespaceID, runID string, within time.Duration) {
	t.Helper()
	want := domain.ReadyRun{NamespaceID: namespaceID, RunID: runID}
	select {
	case got, ok := <-ready:
		if !ok || got != want {
			t.Fatalf("delivered (%+v, open=%v), want %+v", got, ok, want)
		}
	case <-time.After(within):
		t.Fatalf("%+v not delivered within %s", want, within)
	}
}

func receiveN(t *testing.T, ready <-chan domain.ReadyRun, n int) []domain.ReadyRun {
	t.Helper()
	got := make([]domain.ReadyRun, 0, n)
	for len(got) < n {
		select {
		case run := <-ready:
			got = append(got, run)
		case <-time.After(deliveryWait):
			t.Fatalf("received %v, want %d runs", got, n)
		}
	}
	return got
}

func runIDs(runs []domain.ReadyRun) []string {
	ids := make([]string, 0, len(runs))
	for _, run := range runs {
		ids = append(ids, run.RunID)
	}
	return ids
}

func expectQuiet(t *testing.T, ready <-chan domain.ReadyRun, during time.Duration) {
	t.Helper()
	select {
	case got := <-ready:
		t.Fatalf("delivered %+v, want nothing yet", got)
	case <-time.After(during):
	}
}

func expectClosed(t *testing.T, ready <-chan domain.ReadyRun) {
	t.Helper()
	select {
	case _, ok := <-ready:
		if ok {
			t.Fatal("ready delivered a run after stop, want it closed")
		}
	case <-time.After(deliveryWait):
		t.Fatal("ready still open after stop")
	}
}
func waitForDepth(t *testing.T, q domain.QueueAdapter, want int64) {
	t.Helper()
	deadline := time.Now().Add(deliveryWait)
	for {
		got := q.Depth(context.Background())
		if got == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("depth = %d, want %d", got, want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
