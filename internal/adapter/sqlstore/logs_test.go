package sqlstore_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
	"github.com/anbturki/durarun/protocol"
)

func withStore(t *testing.T, fn func(t *testing.T, store *sqlstore.Store)) {
	t.Helper()
	fn(t, openPG(t, fake.NewClock(time.Unix(0, 0))))
}

func mustCreateRun(t *testing.T, store *sqlstore.Store, id string) {
	t.Helper()
	if _, err := store.CreateRun(context.Background(), domain.CreateRunInput{
		NamespaceID: domain.DefaultNamespaceID,
		ID:          id, WorkflowName: "wf", App: "demo", Input: []byte(`{}`),
	}); err != nil {
		t.Fatalf("create run: %v", err)
	}
}

func TestAppendRunLogsPersistsAndRedacts(t *testing.T) {
	withStore(t, func(t *testing.T, store *sqlstore.Store) {
		ctx := context.Background()
		mustCreateRun(t, store, "r1")

		logs := []protocol.LogLine{
			{Level: "info", Message: "starting", Scope: "@root", Index: 0},
			{Level: "info", Message: "charged", Scope: "charge", Index: 0,
				Fields: json.RawMessage(`{"amount":42,"password":"hunter2"}`)},
		}
		if err := store.AppendRunLogs(ctx, "r1", 1, nil, logs); err != nil {
			t.Fatalf("append: %v", err)
		}

		got, err := store.ListRunLogs(ctx, domain.ListRunLogsOptions{RunID: "r1"})
		if err != nil {
			t.Fatalf("list: %v", err)
		}
		if len(got) != 2 {
			t.Fatalf("got %d logs, want 2", len(got))
		}
		if got[0].Message != "starting" || got[0].Scope != "@root" || got[0].Attempt != 1 {
			t.Fatalf("first log = %+v", got[0])
		}
		if got[0].Seq >= got[1].Seq {
			t.Fatalf("seq not ascending: %d then %d", got[0].Seq, got[1].Seq)
		}
		var fields map[string]any
		if err := json.Unmarshal(got[1].Fields, &fields); err != nil {
			t.Fatalf("fields: %v", err)
		}
		if fields["password"] != "[redacted]" {
			t.Fatalf("password not redacted: %v", fields["password"])
		}
		if fields["amount"].(float64) != 42 {
			t.Fatalf("amount altered: %v", fields["amount"])
		}
	})
}

func TestWithRedactKeysExtendsDenylist(t *testing.T) {
	ctx := context.Background()
	store := openPGWith(t, fake.NewClock(time.Unix(0, 0)), sqlstore.WithRedactKeys("ssn"))
	if err := error(nil); err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	mustCreateRun(t, store, "r1")

	line := []protocol.LogLine{{Level: "info", Message: "m", Scope: "@root", Index: 0,
		Fields: json.RawMessage(`{"ssn":"123-45-6789","keep":"ok"}`)}}
	if err := store.AppendRunLogs(ctx, "r1", 1, nil, line); err != nil {
		t.Fatalf("append: %v", err)
	}
	got, _ := store.ListRunLogs(ctx, domain.ListRunLogsOptions{RunID: "r1"})
	var fields map[string]any
	if err := json.Unmarshal(got[0].Fields, &fields); err != nil {
		t.Fatalf("fields: %v", err)
	}
	if fields["ssn"] != "[redacted]" {
		t.Fatalf("custom key not redacted: %v", fields["ssn"])
	}
	if fields["keep"] != "ok" {
		t.Fatalf("keep altered: %v", fields["keep"])
	}
}

func TestAppendRunLogsIsIdempotentUnderReplay(t *testing.T) {
	withStore(t, func(t *testing.T, store *sqlstore.Store) {
		ctx := context.Background()
		mustCreateRun(t, store, "r1")

		// A top-level log re-emits identically on every replay pass: same attempt,
		// scope, and index, so re-appending must not duplicate it.
		root := []protocol.LogLine{{Level: "info", Message: "top-level", Scope: "@root", Index: 0}}
		for i := 0; i < 3; i++ {
			if err := store.AppendRunLogs(ctx, "r1", 1, nil, root); err != nil {
				t.Fatalf("append pass %d: %v", i, err)
			}
		}
		got, err := store.ListRunLogs(ctx, domain.ListRunLogsOptions{RunID: "r1"})
		if err != nil {
			t.Fatalf("list: %v", err)
		}
		if len(got) != 1 {
			t.Fatalf("got %d logs, want 1 (deduped across replays)", len(got))
		}

		// A genuine retry bumps the attempt, so the same log is recorded again.
		if err := store.AppendRunLogs(ctx, "r1", 2, nil, root); err != nil {
			t.Fatalf("append attempt 2: %v", err)
		}
		got, _ = store.ListRunLogs(ctx, domain.ListRunLogsOptions{RunID: "r1"})
		if len(got) != 2 {
			t.Fatalf("got %d logs, want 2 (one per attempt)", len(got))
		}
	})
}

func TestAppendRunLogsKeepsRetriedStepLogsDistinct(t *testing.T) {
	withStore(t, func(t *testing.T, store *sqlstore.Store) {
		ctx := context.Background()
		mustCreateRun(t, store, "r1")

		// The same in-step log (scope "work", index 0) emitted on attempt 1 and then
		// attempt 2 of a retried step must persist as two rows, not collapse.
		line := []protocol.LogLine{{Level: "info", Message: "working", Scope: "work", Index: 0}}
		if err := store.AppendRunLogs(ctx, "r1", 1, map[string]int{"work": 1}, line); err != nil {
			t.Fatalf("append attempt 1: %v", err)
		}
		if err := store.AppendRunLogs(ctx, "r1", 1, map[string]int{"work": 2}, line); err != nil {
			t.Fatalf("append attempt 2: %v", err)
		}
		got, err := store.ListRunLogs(ctx, domain.ListRunLogsOptions{RunID: "r1"})
		if err != nil {
			t.Fatalf("list: %v", err)
		}
		if len(got) != 2 {
			t.Fatalf("got %d logs, want 2 (one per step attempt)", len(got))
		}
		if got[0].Attempt != 1 || got[1].Attempt != 2 {
			t.Fatalf("attempts = %d, %d; want 1, 2", got[0].Attempt, got[1].Attempt)
		}
	})
}

func TestListRunLogsPaginates(t *testing.T) {
	withStore(t, func(t *testing.T, store *sqlstore.Store) {
		ctx := context.Background()
		mustCreateRun(t, store, "r1")

		var lines []protocol.LogLine
		for i := 0; i < 5; i++ {
			lines = append(lines, protocol.LogLine{Level: "info", Message: "n", Scope: "@root", Index: i})
		}
		if err := store.AppendRunLogs(ctx, "r1", 1, nil, lines); err != nil {
			t.Fatalf("append: %v", err)
		}

		first, err := store.ListRunLogs(ctx, domain.ListRunLogsOptions{RunID: "r1", Limit: 2})
		if err != nil {
			t.Fatalf("list page 1: %v", err)
		}
		if len(first) != 2 {
			t.Fatalf("page 1 = %d, want 2", len(first))
		}
		rest, err := store.ListRunLogs(ctx, domain.ListRunLogsOptions{RunID: "r1", From: first[1].Seq})
		if err != nil {
			t.Fatalf("list page 2: %v", err)
		}
		if len(rest) != 3 {
			t.Fatalf("page 2 = %d, want 3", len(rest))
		}
		if rest[0].Seq <= first[1].Seq {
			t.Fatalf("page 2 did not advance past cursor")
		}
	})
}
