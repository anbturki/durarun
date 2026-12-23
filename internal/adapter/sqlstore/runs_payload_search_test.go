package sqlstore_test

import (
	"context"
	"testing"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
	"github.com/anbturki/durarun/protocol"
)

func runIDSet(runs []domain.Run) map[string]bool {
	out := make(map[string]bool, len(runs))
	for _, r := range runs {
		out[r.ID] = true
	}
	return out
}

// Deep search widens the metadata LIKE to the run's input/result/error JSON. The
// token sits only inside the payload (never in id/workflow/app), so it is found
// only when SearchPayload is on - and the match is case-insensitive.
func TestPayloadSearchMatchesInputResultError(t *testing.T) {
	withStore(t, func(t *testing.T, store *sqlstore.Store) {
		ctx := context.Background()
		mk := func(id, workflow string, input []byte) {
			if _, err := store.CreateRun(ctx, domain.CreateRunInput{
				NamespaceID: domain.DefaultNamespaceID,
				ID:          id, WorkflowName: workflow, App: "demo", Input: input,
			}); err != nil {
				t.Fatalf("create %s: %v", id, err)
			}
		}
		mk("in", "order.created", []byte(`{"orderId":"ABC-123"}`))
		mk("res", "order.created", []byte(`{}`))
		mk("err", "order.created", []byte(`{}`))
		mk("none", "order.created", []byte(`{"orderId":"ZZZ-999"}`))
		if _, err := store.CompleteRun(ctx, "res", []byte(`{"ref":"abc-123-ok"}`)); err != nil {
			t.Fatalf("complete res: %v", err)
		}
		if _, err := store.FailRunCascade(ctx, "err", protocol.StepError{Message: "charge ABC-123 declined"}); err != nil {
			t.Fatalf("fail err: %v", err)
		}

		// Lowercase token proves case-insensitivity (the stored values mix cases).
		deep, err := store.ListRuns(ctx, domain.ListRunsOptions{NamespaceID: domain.DefaultNamespaceID, Search: "abc-123", SearchPayload: true, Limit: 100})
		if err != nil {
			t.Fatalf("deep list: %v", err)
		}
		got := runIDSet(deep)
		for _, want := range []string{"in", "res", "err"} {
			if !got[want] {
				t.Fatalf("deep search missed %q; got %v", want, got)
			}
		}
		if got["none"] {
			t.Fatalf("deep search matched the non-matching run")
		}

		// Without the flag the token lives nowhere in id/workflow/app, so nothing matches.
		shallow, err := store.ListRuns(ctx, domain.ListRunsOptions{NamespaceID: domain.DefaultNamespaceID, Search: "abc-123", Limit: 100})
		if err != nil {
			t.Fatalf("shallow list: %v", err)
		}
		if len(shallow) != 0 {
			t.Fatalf("metadata search matched payload content: %d runs", len(shallow))
		}
	})
}

func TestPayloadSearchIsNamespaceScoped(t *testing.T) {
	withStore(t, func(t *testing.T, store *sqlstore.Store) {
		ctx := context.Background()
		mk := func(id, namespace string) {
			if _, err := store.CreateRun(ctx, domain.CreateRunInput{
				ID: id, WorkflowName: "wf", App: "demo", NamespaceID: namespace, Input: []byte(`{"token":"SECRET-XYZ"}`),
			}); err != nil {
				t.Fatalf("create %s: %v", id, err)
			}
		}
		mk("mine", domain.DefaultNamespaceID)
		mk("theirs", "namespace-other")

		runs, err := store.ListRuns(ctx, domain.ListRunsOptions{
			NamespaceID: domain.DefaultNamespaceID, Search: "SECRET-XYZ", SearchPayload: true, Limit: 100,
		})
		if err != nil {
			t.Fatalf("list: %v", err)
		}
		got := runIDSet(runs)
		if !got["mine"] || got["theirs"] {
			t.Fatalf("payload search leaked across namespaces; got %v", got)
		}
	})
}
