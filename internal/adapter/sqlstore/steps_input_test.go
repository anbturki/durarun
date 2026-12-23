package sqlstore_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
)

// A step's input round-trips through StartStep/ListSteps; a step with no input
// keeps a null input, so the dashboard shows no Input tab for a bare step.run.
func TestStartStepRoundTripsInput(t *testing.T) {
	withStore(t, func(t *testing.T, store *sqlstore.Store) {
		ctx := context.Background()
		mustCreateRun(t, store, "r1")

		if err := store.StartStep(ctx, domain.StartStepInput{
			RunID: "r1", Name: "charge", Index: 0, Attempt: 1, Status: domain.StepRunning,
			Input: json.RawMessage(`{"orderId":"A1","amount":42}`),
		}); err != nil {
			t.Fatalf("start step with input: %v", err)
		}
		if err := store.StartStep(ctx, domain.StartStepInput{
			RunID: "r1", Name: "notify", Index: 1, Attempt: 1, Status: domain.StepRunning,
		}); err != nil {
			t.Fatalf("start step without input: %v", err)
		}

		steps, err := store.ListSteps(ctx, "r1")
		if err != nil {
			t.Fatalf("list steps: %v", err)
		}
		byName := map[string]domain.Step{}
		for _, s := range steps {
			byName[s.Name] = s
		}

		// Postgres stores input as JSONB and normalizes whitespace, so compare the
		// decoded value rather than the raw bytes.
		var got map[string]any
		if err := json.Unmarshal(byName["charge"].Input, &got); err != nil {
			t.Fatalf("charge input not valid json: %s (%v)", byName["charge"].Input, err)
		}
		if got["orderId"] != "A1" {
			t.Fatalf("charge input = %v, want orderId A1", got)
		}
		if len(byName["notify"].Input) != 0 {
			t.Fatalf("notify input = %s, want empty (a bare step.run captures no input)", byName["notify"].Input)
		}
	})
}

// Re-applying the same step opcode (crash-replay) upserts the same row and keeps the
// input intact - input is deterministic, so the ON CONFLICT update never loses it.
func TestStartStepConflictKeepsInput(t *testing.T) {
	withStore(t, func(t *testing.T, store *sqlstore.Store) {
		ctx := context.Background()
		mustCreateRun(t, store, "r1")
		in := domain.StartStepInput{
			RunID: "r1", Name: "charge", Index: 0, Attempt: 1, Status: domain.StepRunning,
			Input: json.RawMessage(`{"v":1}`),
		}
		if err := store.StartStep(ctx, in); err != nil {
			t.Fatalf("first start: %v", err)
		}
		if err := store.StartStep(ctx, in); err != nil {
			t.Fatalf("replay start: %v", err)
		}

		steps, err := store.ListSteps(ctx, "r1")
		if err != nil {
			t.Fatalf("list steps: %v", err)
		}
		if len(steps) != 1 {
			t.Fatalf("step rows = %d, want 1 (upsert, not a duplicate)", len(steps))
		}
		var got map[string]int
		if err := json.Unmarshal(steps[0].Input, &got); err != nil {
			t.Fatalf("input not json: %s (%v)", steps[0].Input, err)
		}
		if got["v"] != 1 {
			t.Fatalf("input = %v, want v=1 kept across the conflict upsert", got)
		}
	})
}

// A unicode + sizeable input round-trips through JSONB, so multi-byte payloads are not
// corrupted on store/read.
func TestStartStepRoundTripsLargeUnicodeInput(t *testing.T) {
	withStore(t, func(t *testing.T, store *sqlstore.Store) {
		ctx := context.Background()
		mustCreateRun(t, store, "r1")
		blob := strings.Repeat("x", 64*1024)
		raw, err := json.Marshal(map[string]string{"emoji": "✅🚀", "note": "café résumé 日本語", "blob": blob})
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		if err := store.StartStep(ctx, domain.StartStepInput{
			RunID: "r1", Name: "s", Attempt: 1, Status: domain.StepRunning, Input: raw,
		}); err != nil {
			t.Fatalf("start step: %v", err)
		}

		steps, err := store.ListSteps(ctx, "r1")
		if err != nil {
			t.Fatalf("list steps: %v", err)
		}
		var got map[string]string
		if err := json.Unmarshal(steps[0].Input, &got); err != nil {
			t.Fatalf("input not json: %v", err)
		}
		if got["emoji"] != "✅🚀" || got["note"] != "café résumé 日本語" || len(got["blob"]) != len(blob) {
			t.Fatalf("large/unicode input did not round-trip: emoji=%q noteLen=%d blobLen=%d",
				got["emoji"], len(got["note"]), len(got["blob"]))
		}
	})
}

// SkipStep records a deliberately bypassed step as terminal "skipped" in one shot,
// with the reason stored as the step output, so the stage is visible rather than absent.
func TestSkipStepRecordsSkippedWithReason(t *testing.T) {
	withStore(t, func(t *testing.T, store *sqlstore.Store) {
		ctx := context.Background()
		mustCreateRun(t, store, "r1")

		if err := store.SkipStep(ctx, domain.SkipStepInput{
			RunID: "r1", Name: "charge", Index: 0, Attempt: 1,
			Reason: json.RawMessage(`"already paid"`),
		}); err != nil {
			t.Fatalf("skip step: %v", err)
		}

		steps, err := store.ListSteps(ctx, "r1")
		if err != nil {
			t.Fatalf("list steps: %v", err)
		}
		if len(steps) != 1 {
			t.Fatalf("got %d steps, want 1", len(steps))
		}
		if steps[0].Status != domain.StepSkipped {
			t.Fatalf("status = %q, want skipped", steps[0].Status)
		}
		var reason string
		if err := json.Unmarshal(steps[0].Output, &reason); err != nil {
			t.Fatalf("output not a json string: %s (%v)", steps[0].Output, err)
		}
		if reason != "already paid" {
			t.Fatalf("reason = %q, want %q", reason, "already paid")
		}
		if steps[0].EndedAt == nil {
			t.Fatalf("skipped step should be terminal (ended_at set)")
		}
	})
}
