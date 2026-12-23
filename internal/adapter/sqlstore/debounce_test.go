package sqlstore_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
)

func TestDueDebouncesReturnsThePastAndTheBoundaryInFireOrder(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 6, 14, 10, 0, 0, 0, time.UTC)
	store := openPG(t, fake.NewClock(t0))

	pending := func(key string, fireAt time.Time) {
		t.Helper()
		if err := store.UpsertDebounce(ctx, domain.DebouncePending{
			NamespaceID: domain.DefaultNamespaceID,
			Workflow:    "report", Key: key, App: "app", Runner: "r1",
			Input: json.RawMessage(`{"key":"` + key + `"}`), FireAt: fireAt,
		}); err != nil {
			t.Fatalf("upsert %s: %v", key, err)
		}
	}
	pending("late", t0.Add(4*time.Minute))
	pending("early", t0.Add(1*time.Minute))
	pending("boundary", t0.Add(5*time.Minute))
	pending("future", t0.Add(6*time.Minute))

	due, err := store.DueDebounces(ctx, t0.Add(5*time.Minute))
	if err != nil {
		t.Fatalf("due debounces: %v", err)
	}
	keys := make([]string, len(due))
	for i, p := range due {
		keys[i] = p.Key
	}
	// A scope whose fire_at equals the sweep instant has waited its full window, so
	// the predicate is inclusive; excluding it would hold that scope for another tick.
	want := []string{"early", "late", "boundary"}
	if len(keys) != len(want) {
		t.Fatalf("due keys = %v, want %v", keys, want)
	}
	for i := range want {
		if keys[i] != want[i] {
			t.Fatalf("due keys = %v, want %v (oldest deadline first)", keys, want)
		}
	}

	first := due[0]
	if first.App != "app" || first.Runner != "r1" || first.NamespaceID != domain.DefaultNamespaceID {
		t.Fatalf("due row identity = %+v, want app/r1 in the default namespace", first)
	}
	if !first.FireAt.Equal(t0.Add(1 * time.Minute)) {
		t.Fatalf("fire_at = %s, want %s", first.FireAt, t0.Add(1*time.Minute))
	}
	assertJSONEqual(t, json.RawMessage(`{"key":"early"}`), first.Input)
}

// The sweep is unfiltered for the same reason BatchGroups is: a namespace predicate
// would leave every other tenant's debounce buffered past its deadline.
func TestDueDebouncesSpanEveryNamespace(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 6, 14, 10, 0, 0, 0, time.UTC)
	store := openPG(t, fake.NewClock(t0))

	for _, ns := range []string{domain.DefaultNamespaceID, "namespace-other"} {
		if err := store.UpsertDebounce(ctx, domain.DebouncePending{
			Workflow: "report", Key: "doc-1", NamespaceID: ns, App: "app",
			Input: json.RawMessage(`{}`), FireAt: t0,
		}); err != nil {
			t.Fatalf("upsert %s: %v", ns, err)
		}
	}

	due, err := store.DueDebounces(ctx, t0)
	if err != nil {
		t.Fatalf("due debounces: %v", err)
	}
	seen := map[string]bool{}
	for _, p := range due {
		seen[p.NamespaceID] = true
	}
	if len(due) != 2 || !seen[domain.DefaultNamespaceID] || !seen["namespace-other"] {
		t.Fatalf("due = %+v, want one row per namespace", due)
	}
}

// The sliding window is the whole point of a debounce, and the ON CONFLICT clause is what
// implements it. Every other caller in the tree upserts distinct keys, so nothing exercised
// the update path until here.
func TestUpsertDebounceSlidesTheDeadlineAndKeepsOnlyTheLatestPayload(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 6, 14, 10, 0, 0, 0, time.UTC)
	store := openPG(t, fake.NewClock(t0))

	upsert := func(app, runner, input string, fireAt time.Time) {
		t.Helper()
		if err := store.UpsertDebounce(ctx, domain.DebouncePending{
			NamespaceID: domain.DefaultNamespaceID,
			Workflow:    "digest", Key: "user-1", App: app, Runner: runner,
			Input: json.RawMessage(input), FireAt: fireAt,
		}); err != nil {
			t.Fatalf("upsert: %v", err)
		}
	}
	upsert("app", "r1", `{"n":1}`, t0.Add(time.Minute))
	upsert("app2", "r2", `{"n":2}`, t0.Add(3*time.Minute))

	// The original deadline has passed; the slid one has not, so the buffer is still waiting.
	atOriginalDeadline, err := store.DueDebounces(ctx, t0.Add(2*time.Minute))
	if err != nil {
		t.Fatalf("due at original deadline: %v", err)
	}
	if len(atOriginalDeadline) != 0 {
		t.Fatalf("due = %+v, want none: the second upsert slid fire_at to +3m", atOriginalDeadline)
	}

	due, err := store.DueDebounces(ctx, t0.Add(4*time.Minute))
	if err != nil {
		t.Fatalf("due: %v", err)
	}
	if len(due) != 1 {
		t.Fatalf("due = %d rows, want 1 coalesced buffer", len(due))
	}
	got := due[0]
	// jsonb round-trips with its own spacing, so compare the decoded value, not the bytes.
	var payload struct{ N int }
	if err := json.Unmarshal(got.Input, &payload); err != nil {
		t.Fatalf("input %s is not the stored object: %v", got.Input, err)
	}
	if payload.N != 2 {
		t.Errorf("input = %s, want the latest payload {\"n\":2}", got.Input)
	}
	if got.App != "app2" || got.Runner != "r2" {
		t.Errorf("app/runner = %q/%q, want the latest upsert's app2/r2", got.App, got.Runner)
	}
	if !got.FireAt.Equal(t0.Add(3 * time.Minute)) {
		t.Errorf("fire_at = %s, want the slid deadline %s", got.FireAt, t0.Add(3*time.Minute))
	}
}

// The claim re-checks fire_at rather than trusting the read that selected the buffer. A
// deadline that slid forward in between must lose the claim, or an event arriving during
// the sweep is dropped: its buffer fires without it and the row is gone.
func TestClaimDebounceRefusesABufferWhoseDeadlineSlidPastTheClaim(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 6, 14, 10, 0, 0, 0, time.UTC)
	store := openPG(t, fake.NewClock(t0))

	if err := store.UpsertDebounce(ctx, domain.DebouncePending{
		NamespaceID: domain.DefaultNamespaceID,
		Workflow:    "digest", Key: "user-1", App: "app", FireAt: t0.Add(time.Minute),
	}); err != nil {
		t.Fatalf("upsert: %v", err)
	}
	asOf := t0.Add(2 * time.Minute)
	if err := store.UpsertDebounce(ctx, domain.DebouncePending{
		NamespaceID: domain.DefaultNamespaceID,
		Workflow:    "digest", Key: "user-1", App: "app", FireAt: t0.Add(5 * time.Minute),
	}); err != nil {
		t.Fatalf("re-upsert: %v", err)
	}

	claimed, err := store.ClaimDebounce(ctx, domain.DefaultNamespaceID, "digest", "user-1", asOf)
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	if claimed {
		t.Fatal("claimed a buffer whose deadline had slid past asOf, so the new event was dropped")
	}

	stillThere, err := store.DueDebounces(ctx, t0.Add(6*time.Minute))
	if err != nil {
		t.Fatalf("due: %v", err)
	}
	if len(stillThere) != 1 {
		t.Fatalf("buffer rows = %d, want the refused claim to have left it intact", len(stillThere))
	}
}

func TestClaimDebounceRefusesABufferThatIsNotThere(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 6, 14, 10, 0, 0, 0, time.UTC)
	store := openPG(t, fake.NewClock(t0))

	claimed, err := store.ClaimDebounce(ctx, domain.DefaultNamespaceID, "digest", "no-such-key", t0)
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	if claimed {
		t.Fatal("claimed a buffer that was never upserted")
	}
}
