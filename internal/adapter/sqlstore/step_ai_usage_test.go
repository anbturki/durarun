package sqlstore_test

import (
	"context"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
	"github.com/anbturki/durarun/protocol"
)

// TestRunAIUsageRollup asserts the run-level metering rollup summed from the explicit
// per-step usage axes: AITokens is the sum of in+out across a run's AI steps, AICost
// sums only the costs a caller supplied (nil when none did), and a run with no model
// call rolls up to nil on both axes.
func TestRunAIUsageRollup(t *testing.T) {
	run := func(t *testing.T, store *sqlstore.Store) {
		// r1: an AI step with a supplied cost, an AI step with tokens only, and a
		// non-AI step. Tokens sum across both AI steps; cost counts only the first.
		startRunning(t, store, "r1")
		startStep(t, store, "r1", "gen", 0)
		completeWithUsage(t, store, "r1", "gen", &protocol.Usage{
			Model: "claude-opus-4-8", TokensIn: i64(1200), TokensOut: i64(340), Cost: f64(0.021),
		})
		startStep(t, store, "r1", "embed", 1)
		completeWithUsage(t, store, "r1", "embed", &protocol.Usage{
			Model: "voyage-3", TokensIn: i64(500), TokensOut: i64(0),
		})
		startStep(t, store, "r1", "charge", 2)
		completeStep(t, store, "r1", "charge")

		r1 := mustGetRun(t, store, "r1")
		if r1.AITokens == nil || *r1.AITokens != 2040 {
			t.Fatalf("r1 aiTokens = %v, want 2040", derefI64(r1.AITokens))
		}
		if r1.AICost == nil || *r1.AICost != 0.021 {
			t.Fatalf("r1 aiCost = %v, want 0.021", derefF64(r1.AICost))
		}

		// r2: only a non-AI step - no model call, so no rollup on either axis.
		startRunning(t, store, "r2")
		startStep(t, store, "r2", "plain", 0)
		completeStep(t, store, "r2", "plain")
		r2 := mustGetRun(t, store, "r2")
		if r2.AITokens != nil {
			t.Fatalf("r2 aiTokens = %v, want nil (no AI step)", *r2.AITokens)
		}
		if r2.AICost != nil {
			t.Fatalf("r2 aiCost = %v, want nil (no AI step)", *r2.AICost)
		}

		// r3: an AI step reporting tokens but no cost - tokens roll up, cost stays nil
		// (the engine sums only what it is given; it never prices).
		startRunning(t, store, "r3")
		startStep(t, store, "r3", "gen", 0)
		completeWithUsage(t, store, "r3", "gen", &protocol.Usage{Model: "m", TokensIn: i64(10), TokensOut: i64(5)})
		r3 := mustGetRun(t, store, "r3")
		if r3.AITokens == nil || *r3.AITokens != 15 {
			t.Fatalf("r3 aiTokens = %v, want 15", derefI64(r3.AITokens))
		}
		if r3.AICost != nil {
			t.Fatalf("r3 aiCost = %v, want nil (no cost supplied)", *r3.AICost)
		}
	}

	clk := fake.NewClock(time.Unix(0, 0))
	run(t, openPG(t, clk))
}

func startRunning(t *testing.T, store *sqlstore.Store, id string) {
	t.Helper()
	mustCreateRun(t, store, id)
	if err := store.UpdateRunStatus(context.Background(), id, domain.RunRunning); err != nil {
		t.Fatalf("run %q running: %v", id, err)
	}
}

func completeWithUsage(t *testing.T, store *sqlstore.Store, runID, name string, u *protocol.Usage) {
	t.Helper()
	if err := store.CompleteStep(context.Background(), domain.CompleteStepInput{
		RunID: runID, Name: name, Attempt: 1, Output: []byte(`{"ok":true}`), Usage: u,
	}); err != nil {
		t.Fatalf("complete usage step %q: %v", name, err)
	}
}

func completeStep(t *testing.T, store *sqlstore.Store, runID, name string) {
	t.Helper()
	if err := store.CompleteStep(context.Background(), domain.CompleteStepInput{
		RunID: runID, Name: name, Attempt: 1, Output: []byte(`{}`),
	}); err != nil {
		t.Fatalf("complete step %q: %v", name, err)
	}
}

func mustGetRun(t *testing.T, store *sqlstore.Store, id string) domain.Run {
	t.Helper()
	r, err := store.GetRun(context.Background(), id)
	if err != nil {
		t.Fatalf("get run %q: %v", id, err)
	}
	return r
}

func i64(v int64) *int64     { return &v }
func f64(v float64) *float64 { return &v }
func derefI64(p *int64) int64 {
	if p == nil {
		return -1
	}
	return *p
}
func derefF64(p *float64) float64 {
	if p == nil {
		return -1
	}
	return *p
}
