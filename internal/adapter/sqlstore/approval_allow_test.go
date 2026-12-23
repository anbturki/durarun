package sqlstore_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/jsontest"
)

func parkGate(t *testing.T, s interface {
	CreateRun(context.Context, domain.CreateRunInput) (domain.Run, error)
	UpdateRunStatus(context.Context, string, domain.RunStatus) error
	ParkRunForApproval(context.Context, domain.ParkApprovalInput) error
}, allow []domain.HitlDecision,
) {
	t.Helper()
	ctx := context.Background()
	if _, err := s.CreateRun(ctx, domain.CreateRunInput{NamespaceID: domain.DefaultNamespaceID, ID: "run-1", WorkflowName: "wf", App: "app"}); err != nil {
		t.Fatalf("create run: %v", err)
	}
	if err := s.UpdateRunStatus(ctx, "run-1", domain.RunRunning); err != nil {
		t.Fatalf("run running: %v", err)
	}
	if err := s.ParkRunForApproval(ctx, domain.ParkApprovalInput{
		Approval: domain.CreateApprovalInput{
			NamespaceID: domain.DefaultNamespaceID,
			ID:          "apr-1", RunID: "run-1", StepName: "gate", Tool: "issue-refund",
			Args: json.RawMessage(`{"amount":4900}`), Allow: allow, RequestedAt: time.Now(),
		},
		Step: domain.StartStepInput{RunID: "run-1", Name: "gate", Attempt: 1, Status: domain.StepWaiting},
	}); err != nil {
		t.Fatalf("park: %v", err)
	}
}

func TestAllowRoundTripsOntoTheRequest(t *testing.T) {
	s := apprStore(t)
	parkGate(t, s, []domain.HitlDecision{domain.DecisionApprove, domain.DecisionReject})

	appr, err := s.GetApproval(context.Background(), "apr-1")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if len(appr.Allow) != 2 || appr.Allow[0] != domain.DecisionApprove || appr.Allow[1] != domain.DecisionReject {
		t.Fatalf("allow = %v, want approve+reject", appr.Allow)
	}
}

// The producer narrowed what this reviewer may do, so the engine refuses the verb it
// did not offer. A mechanism check: whether the caller may decide at all is upstream.
func TestADecisionTheRequestDidNotOfferIsRefused(t *testing.T) {
	s := apprStore(t)
	parkGate(t, s, []domain.HitlDecision{domain.DecisionApprove, domain.DecisionReject})

	_, err := s.DecideApproval(context.Background(), domain.DecideApprovalInput{
		NamespaceID: domain.DefaultNamespaceID,
		ID:          "apr-1", Status: domain.ApprovalApproved, Decision: domain.DecisionEdit,
		EditedArgs: json.RawMessage(`{"amount":1}`), DecidedAt: time.Now(),
	})
	if !errors.Is(err, domain.ErrApprovalDecisionNotAllowed) {
		t.Fatalf("err = %v, want ErrApprovalDecisionNotAllowed", err)
	}

	appr, err := s.GetApproval(context.Background(), "apr-1")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if !appr.Status.IsOpen() {
		t.Fatalf("status = %q, want the gate still open after a refused verb", appr.Status)
	}
}

func TestNoAllowListPermitsEveryVerb(t *testing.T) {
	s := apprStore(t)
	parkGate(t, s, nil)

	if _, err := s.DecideApproval(context.Background(), domain.DecideApprovalInput{
		NamespaceID: domain.DefaultNamespaceID,
		ID:          "apr-1", Status: domain.ApprovalApproved, Decision: domain.DecisionEdit,
		EditedArgs: json.RawMessage(`{"amount":1}`), DecidedAt: time.Now(),
	}); err != nil {
		t.Fatalf("decide: %v", err)
	}
}

// The reason and the response are the point of the whole change: they ride the step
// output, which is what the SDK reads back and hands to the model.
func TestARefusalCarriesItsReasonOntoTheStep(t *testing.T) {
	ctx := context.Background()
	s := apprStore(t)
	parkGate(t, s, nil)

	if _, err := s.DecideApproval(ctx, domain.DecideApprovalInput{
		NamespaceID: domain.DefaultNamespaceID,
		ID:          "apr-1", Status: domain.ApprovalDenied, Decision: domain.DecisionReject,
		Reason: "the customer already got a refund last week", DecidedAt: time.Now(),
	}); err != nil {
		t.Fatalf("decide: %v", err)
	}

	payload := decisionPayload(t, s, "run-1")
	if payload.Decision != domain.DecisionReject {
		t.Fatalf("decision = %q, want reject", payload.Decision)
	}
	if payload.Reason != "the customer already got a refund last week" {
		t.Fatalf("reason = %q, want the refusal to say why", payload.Reason)
	}
}

func TestARespondCarriesTheAnswerOntoTheStep(t *testing.T) {
	ctx := context.Background()
	s := apprStore(t)
	parkGate(t, s, nil)

	if _, err := s.DecideApproval(ctx, domain.DecideApprovalInput{
		NamespaceID: domain.DefaultNamespaceID,
		ID:          "apr-1", Status: domain.ApprovalDenied, Decision: domain.DecisionRespond,
		Response: json.RawMessage(`{"refunded":true,"by":"support"}`), DecidedAt: time.Now(),
	}); err != nil {
		t.Fatalf("decide: %v", err)
	}

	payload := decisionPayload(t, s, "run-1")
	if payload.Decision != domain.DecisionRespond {
		t.Fatalf("decision = %q, want respond", payload.Decision)
	}
	if !jsontest.SameJSON(t, payload.Response, `{"refunded":true,"by":"support"}`) {
		t.Fatalf("response = %s, want the decider's answer", payload.Response)
	}
}

func decisionPayload(t *testing.T, s interface {
	ListSteps(context.Context, string) ([]domain.Step, error)
}, runID string,
) domain.ApprovalDecision {
	t.Helper()
	steps, err := s.ListSteps(context.Background(), runID)
	if err != nil || len(steps) != 1 {
		t.Fatalf("list steps = (%v, %v), want one", steps, err)
	}
	var payload domain.ApprovalDecision
	if err := json.Unmarshal(steps[0].Output, &payload); err != nil {
		t.Fatalf("decode step output: %v (%s)", err, steps[0].Output)
	}
	return payload
}
