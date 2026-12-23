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

// TestListSessionsGroupsByConversation asserts the sessions rollup: runs group by
// their session id into per-conversation summaries carrying the run count, the
// per-status breakdown, and the AI token/cost rollup (nil when no run reported) -
// most-recent session first.
func TestListSessionsGroupsByConversation(t *testing.T) {
	run := func(t *testing.T, store *sqlstore.Store, clk *fake.Clock) {
		// conv-A: a succeeded run with a costed AI step + a plain step, and a failed
		// run with a tokens-only AI step. Tokens sum across both; cost counts the first.
		createSessionRun(t, store, "a1", "conv-A")
		startStep(t, store, "a1", "gen", 0)
		completeWithUsage(t, store, "a1", "gen", &protocol.Usage{TokensIn: i64(1000), TokensOut: i64(200), Cost: f64(0.02)})
		startStep(t, store, "a1", "charge", 1)
		completeStep(t, store, "a1", "charge")
		setRunStatus(t, store, "a1", domain.RunSucceeded)

		createSessionRun(t, store, "a2", "conv-A")
		startStep(t, store, "a2", "gen", 0)
		completeWithUsage(t, store, "a2", "gen", &protocol.Usage{TokensIn: i64(300)})
		setRunStatus(t, store, "a2", domain.RunFailed)

		// conv-B is more recent (clock advanced) and made no model call.
		clk.Advance(time.Hour)
		createSessionRun(t, store, "b1", "conv-B")
		startStep(t, store, "b1", "work", 0)
		completeStep(t, store, "b1", "work")
		setRunStatus(t, store, "b1", domain.RunSucceeded)

		sessions, err := store.ListSessions(context.Background(), domain.ListRunsOptions{NamespaceID: domain.DefaultNamespaceID}, 0)
		if err != nil {
			t.Fatalf("list sessions: %v", err)
		}
		if len(sessions) != 2 {
			t.Fatalf("sessions = %d, want 2", len(sessions))
		}
		// Most-recent first: conv-B (advanced clock) leads conv-A.
		if sessions[0].Session != "conv-B" {
			t.Fatalf("first session = %q, want conv-B (most recent)", sessions[0].Session)
		}

		byID := map[string]domain.SessionSummary{}
		for _, s := range sessions {
			byID[s.Session] = s
		}

		a := byID["conv-A"]
		if a.RunCount != 2 {
			t.Fatalf("conv-A runCount = %d, want 2", a.RunCount)
		}
		if a.StatusCounts[domain.RunSucceeded] != 1 || a.StatusCounts[domain.RunFailed] != 1 {
			t.Fatalf("conv-A statusCounts = %v, want {succeeded:1, failed:1}", a.StatusCounts)
		}
		if a.AITokens == nil || *a.AITokens != 1500 {
			t.Fatalf("conv-A aiTokens = %v, want 1500", derefI64(a.AITokens))
		}
		if a.AICost == nil || *a.AICost != 0.02 {
			t.Fatalf("conv-A aiCost = %v, want 0.02", derefF64(a.AICost))
		}

		b := byID["conv-B"]
		if b.RunCount != 1 || b.StatusCounts[domain.RunSucceeded] != 1 {
			t.Fatalf("conv-B = runCount %d statusCounts %v, want 1 {succeeded:1}", b.RunCount, b.StatusCounts)
		}
		if b.AITokens != nil {
			t.Fatalf("conv-B aiTokens = %v, want nil (no model call)", *b.AITokens)
		}
		if b.AICost != nil {
			t.Fatalf("conv-B aiCost = %v, want nil (no model call)", *b.AICost)
		}
	}

	clk := fake.NewClock(time.Unix(1000, 0))
	run(t, openPG(t, clk), clk)
}

func createSessionRun(t *testing.T, store *sqlstore.Store, id, session string) {
	t.Helper()
	if _, err := store.CreateRun(context.Background(), domain.CreateRunInput{
		NamespaceID: domain.DefaultNamespaceID,
		ID:          id, WorkflowName: "wf", App: "a", Session: session,
	}); err != nil {
		t.Fatalf("create run %q: %v", id, err)
	}
	if err := store.UpdateRunStatus(context.Background(), id, domain.RunRunning); err != nil {
		t.Fatalf("run %q running: %v", id, err)
	}
}

func setRunStatus(t *testing.T, store *sqlstore.Store, id string, st domain.RunStatus) {
	t.Helper()
	if err := store.UpdateRunStatus(context.Background(), id, st); err != nil {
		t.Fatalf("run %q -> %s: %v", id, st, err)
	}
}
