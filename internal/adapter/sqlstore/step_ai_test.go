package sqlstore_test

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
)

// TestStepAIJournalRoundTrips asserts the ai:{...} block written at CompleteStep
// survives a write/read cycle, and that a step which carried no
// AI metadata reads back with a nil AI blob (so non-AI steps stay untouched).
func TestStepAIJournalRoundTrips(t *testing.T) {
	aiBlock := json.RawMessage(`{"kind":"generate","model":"claude-opus-4-8","provider":"anthropic","tokensIn":1200,"tokensOut":340,"cost":0.021,"ttft":180,"structured":true,"events":[{"at":0,"label":"429 retry"}]}`)

	run := func(t *testing.T, store *sqlstore.Store) {
		ctx := context.Background()
		mustCreateRun(t, store, "r1")
		if err := store.UpdateRunStatus(ctx, "r1", domain.RunRunning); err != nil {
			t.Fatalf("update status: %v", err)
		}

		startStep(t, store, "r1", "call-model", 0)
		if err := store.CompleteStep(ctx, domain.CompleteStepInput{
			RunID: "r1", Name: "call-model", Attempt: 1, Output: []byte(`{"ok":true}`), AI: aiBlock,
		}); err != nil {
			t.Fatalf("complete AI step: %v", err)
		}

		startStep(t, store, "r1", "charge", 1)
		if err := store.CompleteStep(ctx, domain.CompleteStepInput{
			RunID: "r1", Name: "charge", Attempt: 1, Output: []byte(`{"charged":true}`),
		}); err != nil {
			t.Fatalf("complete non-AI step: %v", err)
		}

		steps, err := store.ListSteps(ctx, "r1")
		if err != nil {
			t.Fatalf("list steps: %v", err)
		}
		if len(steps) != 2 {
			t.Fatalf("got %d steps, want 2", len(steps))
		}
		byName := map[string]domain.Step{}
		for _, s := range steps {
			byName[s.Name] = s
		}

		ai := byName["call-model"].AI
		if len(ai) == 0 {
			t.Fatal("AI step: ai blob is empty, want the journal block")
		}
		// Semantic compare: Postgres JSONB does not preserve key order or whitespace.
		if !jsonEqual(t, ai, aiBlock) {
			t.Fatalf("AI step: ai blob = %s, want %s", ai, aiBlock)
		}

		if got := byName["charge"].AI; got != nil {
			t.Fatalf("non-AI step: ai = %s, want nil", got)
		}
	}

	clk := fake.NewClock(time.Unix(0, 0))
	run(t, openPG(t, clk))
}

// TestStepAIJournalStoredVerbatim proves the engine treats the AI block as opaque:
// arbitrary JSON shapes (a non-object, and an object with keys the engine has never
// heard of) round-trip byte-for-byte. The engine must never parse, reshape, or strip
// the block - it stores exactly what the runner supplied.
func TestStepAIJournalStoredVerbatim(t *testing.T) {
	cases := map[string]json.RawMessage{
		"unknown-fields": json.RawMessage(`{"kind":"loop","unknownFutureField":{"nested":[1,2,3]},"iteration":7}`),
		"json-array":     json.RawMessage(`[1,2,3]`),
		"json-scalar":    json.RawMessage(`"opaque"`),
	}

	run := func(t *testing.T, store *sqlstore.Store) {
		ctx := context.Background()
		mustCreateRun(t, store, "r1")
		if err := store.UpdateRunStatus(ctx, "r1", domain.RunRunning); err != nil {
			t.Fatalf("update status: %v", err)
		}
		i := 0
		for name, block := range cases {
			startStep(t, store, "r1", name, i)
			if err := store.CompleteStep(ctx, domain.CompleteStepInput{
				RunID: "r1", Name: name, Attempt: 1, Output: []byte(`{}`), AI: block,
			}); err != nil {
				t.Fatalf("complete %q: %v", name, err)
			}
			i++
		}
		steps, err := store.ListSteps(ctx, "r1")
		if err != nil {
			t.Fatalf("list steps: %v", err)
		}
		got := map[string]json.RawMessage{}
		for _, s := range steps {
			got[s.Name] = s.AI
		}
		for name, block := range cases {
			if !jsonEqual(t, got[name], block) {
				t.Fatalf("%s: ai = %s, want verbatim %s", name, got[name], block)
			}
		}
	}

	clk := fake.NewClock(time.Unix(0, 0))
	run(t, openPG(t, clk))
}

func startStep(t *testing.T, store *sqlstore.Store, runID, name string, index int) {
	t.Helper()
	if err := store.StartStep(context.Background(), domain.StartStepInput{
		RunID: runID, Name: name, Index: index, Attempt: 1, Status: domain.StepRunning,
	}); err != nil {
		t.Fatalf("start step %q: %v", name, err)
	}
}

func jsonEqual(t *testing.T, a, b json.RawMessage) bool {
	t.Helper()
	var av, bv any
	if err := json.Unmarshal(a, &av); err != nil {
		t.Fatalf("unmarshal a: %v", err)
	}
	if err := json.Unmarshal(b, &bv); err != nil {
		t.Fatalf("unmarshal b: %v", err)
	}
	return reflect.DeepEqual(av, bv)
}
