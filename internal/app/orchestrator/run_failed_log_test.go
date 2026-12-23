package orchestrator_test

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/internal/app/orchestrator"
)

// TestAFailedRunWritesOneLogLine: the line a failed-runs filter counts: identity
// and outcome, never input, output or the error text.
func TestAFailedRunWritesOneLogLine(t *testing.T) {
	ctx := context.Background()
	clk := fake.NewClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	store := openSeededPolicy(t, ctx, domain.RetryPolicy{MaxAttempts: 1, Backoff: domain.BackoffFixed})
	var out bytes.Buffer
	log := slog.New(slog.NewJSONHandler(&out, nil))
	runner := fake.NewRunner([]fake.ScriptStep{{Name: "charge", FailFirst: 5, NonRetriable: true}}, "complete")
	orch := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{}, Store: store, Registry: store, Runner: runner, Clock: clk, Log: log})

	if res := driveThroughBackoffs(t, ctx, orch, clk, "run-1"); res.Kind != orchestrator.Done {
		t.Fatalf("outcome = %v, want Done", res.Kind)
	}

	var failed []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(out.String()), "\n") {
		var fields map[string]any
		if err := json.Unmarshal([]byte(line), &fields); err != nil {
			t.Fatalf("decode %q: %v", line, err)
		}
		if fields["msg"] == orchestrator.RunFailedLogMessage {
			failed = append(failed, fields)
		}
	}
	if len(failed) != 1 {
		t.Fatalf("got %d %q lines, want 1: %s", len(failed), orchestrator.RunFailedLogMessage, out.String())
	}
	line := failed[0]
	want := map[string]any{
		"runId":       "run-1",
		"namespace":   domain.DefaultNamespaceID,
		"failureCode": string(domain.RunFailureStepNonRetriable),
	}
	for key, value := range want {
		if line[key] != value {
			t.Errorf("%s = %v, want %v", key, line[key], value)
		}
	}
	for _, key := range []string{"message", "stack", "input", "output", "error"} {
		if _, ok := line[key]; ok {
			t.Errorf("the line carries %q: %v", key, line)
		}
	}
}
