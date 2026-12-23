package sqlstore_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
	"github.com/anbturki/durarun/protocol"
)

func parkForTimeout(t *testing.T, s *sqlstore.Store, runID, apprID string) {
	t.Helper()
	ctx := context.Background()
	if _, err := s.CreateRun(ctx, domain.CreateRunInput{NamespaceID: domain.DefaultNamespaceID, ID: runID, WorkflowName: "wf", App: "app"}); err != nil {
		t.Fatalf("create run: %v", err)
	}
	if err := s.UpdateRunStatus(ctx, runID, domain.RunRunning); err != nil {
		t.Fatalf("run running: %v", err)
	}
	if err := s.ParkRunForApproval(ctx, domain.ParkApprovalInput{
		Approval: domain.CreateApprovalInput{
			NamespaceID: domain.DefaultNamespaceID,
			ID:          apprID, RunID: runID, StepName: "gate", Tool: "issue-refund",
			OnTimeout: domain.OnTimeoutFail, RequestedAt: time.Now(),
		},
		Step: domain.StartStepInput{RunID: runID, Name: "gate", Attempt: 1, Status: domain.StepWaiting},
	}); err != nil {
		t.Fatalf("park: %v", err)
	}
}

func stepFrames(t *testing.T, s *sqlstore.Store, runID string) []domain.StepStatusPayload {
	t.Helper()
	frames, err := s.ListRunTimeline(context.Background(), domain.ListRunTimelineOptions{RunID: runID})
	if err != nil {
		t.Fatalf("list timeline: %v", err)
	}
	var out []domain.StepStatusPayload
	for _, f := range frames {
		if f.Kind != domain.TimelineKindStepStatus {
			continue
		}
		var p domain.StepStatusPayload
		if err := json.Unmarshal(f.Payload, &p); err != nil {
			t.Fatalf("decode step frame: %v (%s)", err, f.Payload)
		}
		out = append(out, p)
	}
	return out
}

// A gate the clock failed changes the step's state, so the live timeline has to show it.
// Approve and reject emit a step transition through completeApprovalStepTx; without the
// same frame here a run resolved by fail shows its gate frozen at waiting for ever,
// while its run-status frame says failed.
func TestCloseApprovalForTimeoutEmitsTheStepFrame(t *testing.T) {
	ctx := context.Background()
	s := apprStore(t)
	parkForTimeout(t, s, "run-1", "apr-1")

	applied, err := s.CloseApprovalForTimeout(ctx, domain.CloseApprovalInput{
		NamespaceID: domain.DefaultNamespaceID,
		ID:          "apr-1", Error: protocol.StepError{Message: "approval: no decision before the deadline"},
	})
	if err != nil || !applied {
		t.Fatalf("close for timeout = (%v, %v), want applied", applied, err)
	}

	frames := stepFrames(t, s, "run-1")
	if len(frames) != 2 {
		t.Fatalf("step frames = %+v, want the waiting park frame and a failed frame", frames)
	}
	last := frames[len(frames)-1]
	if last.Name != "gate" || last.Status != string(domain.StepFailed) {
		t.Fatalf("last step frame = %+v, want gate failed", last)
	}
	if last.Error == nil || last.Error.Message != "approval: no decision before the deadline" {
		t.Fatalf("step frame error = %+v, want the deadline's message", last.Error)
	}
	if last.WillRetry {
		t.Error("a gate the clock killed is terminal, so the frame must not promise a retry")
	}
}

// The step payload is what the SDK resolves ctx.step.approval() to, and it is the only
// record an ungated call has. A human decision must carry the surface there too, or the
// field would mean "a rule decided" and nothing else.
func TestDecideApprovalCarriesTheSurfaceOntoTheStep(t *testing.T) {
	ctx := context.Background()
	s := apprStore(t)
	parkForTimeout(t, s, "run-1", "apr-1")

	if _, err := s.DecideApproval(ctx, domain.DecideApprovalInput{
		NamespaceID: domain.DefaultNamespaceID,
		ID:          "apr-1", Status: domain.ApprovalApproved, Decision: domain.DecisionApprove,
		DecidedBy: "alice@example.com", DecidedVia: domain.DecidedViaSession, DecidedAt: time.Now(),
	}); err != nil {
		t.Fatalf("decide: %v", err)
	}

	steps, err := s.ListSteps(ctx, "run-1")
	if err != nil || len(steps) != 1 {
		t.Fatalf("list steps = (%v, %v), want one", steps, err)
	}
	var payload domain.ApprovalDecision
	if err := json.Unmarshal(steps[0].Output, &payload); err != nil {
		t.Fatalf("decode step output: %v (%s)", err, steps[0].Output)
	}
	if payload.DecidedVia != domain.DecidedViaSession {
		t.Fatalf("step payload decidedVia = %q, want %q", payload.DecidedVia, domain.DecidedViaSession)
	}
}
