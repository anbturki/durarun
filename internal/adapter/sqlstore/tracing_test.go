package sqlstore_test

import (
	"context"
	"testing"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
)

func TestRunTraceAnchorRoundTrips(t *testing.T) {
	withStore(t, func(t *testing.T, store *sqlstore.Store) {
		ctx := context.Background()

		linked, err := store.CreateRun(ctx, domain.CreateRunInput{
			NamespaceID: domain.DefaultNamespaceID,
			ID:          "r-linked", WorkflowName: "wf", App: "a",
			TraceID: "0af7651916cd43dd8448eb211c80319c", RootSpanID: "b7ad6b7169203331",
			LinkTraceparent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
		})
		if err != nil {
			t.Fatalf("create linked run: %v", err)
		}
		got, err := store.GetRun(ctx, "r-linked")
		if err != nil {
			t.Fatalf("get linked run: %v", err)
		}
		if got.TraceID != linked.TraceID || got.RootSpanID != linked.RootSpanID {
			t.Fatalf("anchor = (%q,%q), want (%q,%q)", got.TraceID, got.RootSpanID, linked.TraceID, linked.RootSpanID)
		}
		if got.LinkTraceparent != "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01" {
			t.Fatalf("LinkTraceparent = %q", got.LinkTraceparent)
		}

		// An unset anchor is defaulted at creation (every run is its own trace); an
		// unset link stays empty (cron/child runs have no triggering-event span).
		defaulted, err := store.CreateRun(ctx, domain.CreateRunInput{NamespaceID: domain.DefaultNamespaceID, ID: "r-cron", WorkflowName: "wf", App: "a"})
		if err != nil {
			t.Fatalf("create cron run: %v", err)
		}
		if len(defaulted.TraceID) != 32 || len(defaulted.RootSpanID) != 16 {
			t.Fatalf("defaulted anchor = (%q,%q), want 32/16 hex", defaulted.TraceID, defaulted.RootSpanID)
		}
		if defaulted.LinkTraceparent != "" {
			t.Fatalf("cron LinkTraceparent = %q, want empty", defaulted.LinkTraceparent)
		}
	})
}
