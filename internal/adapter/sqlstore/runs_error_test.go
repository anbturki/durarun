package sqlstore_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
	"github.com/anbturki/durarun/protocol"
)

// A failed run carries its terminal error on Error (not Result); Result stays for a
// succeeded run's output, so the two are never conflated.
func TestFailRunCascadeRecordsErrorNotResult(t *testing.T) {
	withStore(t, func(t *testing.T, store *sqlstore.Store) {
		ctx := context.Background()
		mustCreateRun(t, store, "r1")

		if _, err := store.FailRunCascade(ctx, "r1", protocol.StepError{Message: "boom", Stack: "at x"}); err != nil {
			t.Fatalf("fail run: %v", err)
		}

		run, err := store.GetRun(ctx, "r1")
		if err != nil {
			t.Fatalf("get run: %v", err)
		}
		if run.Status != domain.RunFailed {
			t.Fatalf("status = %q, want failed", run.Status)
		}
		if run.Error == nil || run.Error.Message != "boom" || run.Error.Stack != "at x" {
			t.Fatalf("run.Error = %+v, want {boom, at x}", run.Error)
		}
		if len(run.Result) != 0 {
			t.Fatalf("run.Result = %s, want empty (error must not leak into result)", run.Result)
		}
	})
}

// A succeeded run carries its output on Result and no Error.
func TestCompleteRunRecordsResultNotError(t *testing.T) {
	withStore(t, func(t *testing.T, store *sqlstore.Store) {
		ctx := context.Background()
		mustCreateRun(t, store, "r1")

		if _, err := store.CompleteRun(ctx, "r1", []byte(`{"ok":true}`)); err != nil {
			t.Fatalf("complete run: %v", err)
		}

		run, err := store.GetRun(ctx, "r1")
		if err != nil {
			t.Fatalf("get run: %v", err)
		}
		if run.Error != nil {
			t.Fatalf("run.Error = %+v, want nil on a succeeded run", run.Error)
		}
		// Postgres stores result as JSONB and normalizes whitespace, so compare the
		// decoded value rather than the raw bytes.
		var got map[string]bool
		if err := json.Unmarshal(run.Result, &got); err != nil {
			t.Fatalf("result not valid json: %s (%v)", run.Result, err)
		}
		if !got["ok"] {
			t.Fatalf("run.Result = %s, want the output with ok=true", run.Result)
		}
	})
}
