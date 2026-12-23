package storetest

import (
	"encoding/json"
	"slices"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/protocol"
)

func parkInput(runID, approvalID, step string, index int) domain.ParkApprovalInput {
	return domain.ParkApprovalInput{
		Approval: domain.CreateApprovalInput{
			ID: approvalID, NamespaceID: nsA, RunID: runID, StepName: step, Tool: "refund",
			Args: json.RawMessage(`{"amount":10}`), Summary: "refund 10",
		},
		Step: domain.StartStepInput{RunID: runID, Name: step, Index: index, Attempt: 1, Status: domain.StepWaiting, Input: json.RawMessage(`{"tool":"refund"}`)},
	}
}

// park suspends runID on a fresh approval, requested at the current instant.
func (h *harness) park(runID, approvalID, step string, index int) {
	h.t.Helper()
	in := parkInput(runID, approvalID, step, index)
	in.Approval.RequestedAt = h.now()
	expectNoErr(h.t, "park "+approvalID, h.store.ParkRunForApproval(h.ctx, in))
}

func (h *harness) parkWith(in domain.ParkApprovalInput) {
	h.t.Helper()
	if in.Approval.RequestedAt.IsZero() {
		in.Approval.RequestedAt = h.now()
	}
	expectNoErr(h.t, "park "+in.Approval.ID, h.store.ParkRunForApproval(h.ctx, in))
}

func (h *harness) approval(id string) domain.Approval {
	h.t.Helper()
	a, err := h.store.GetApproval(h.ctx, id)
	if err != nil {
		h.t.Fatalf("get approval %q: %v", id, err)
	}
	return a
}

func decideInput(h *harness, id string, decision domain.HitlDecision) domain.DecideApprovalInput {
	return domain.DecideApprovalInput{
		ID: id, NamespaceID: nsA, Status: decision.Status(), Decision: decision,
		DecidedBy: "user:ana", DecidedVia: domain.DecidedViaSession, Reason: "looks fine", DecidedAt: h.now(),
	}
}

func runApprovalCases(t *testing.T, newStore NewStore) {
	t.Run("park records the approval, its waiting step and the suspension", func(t *testing.T) {
		h := open(t, newStore)
		h.run("run-a")
		h.park("run-a", "appr-1", "gate", 2)

		a := h.approval("appr-1")
		fields := a.NamespaceID == nsA && a.RunID == "run-a" && a.StepName == "gate" && a.Tool == "refund" && a.Summary == "refund 10"
		defaults := a.Risk == domain.RiskMedium && a.OnTimeout == domain.OnTimeoutEscalate && a.Status == domain.ApprovalPending && a.RaisedBy == ""
		if !fields || !defaults || a.Allow != nil || a.Workflow != workflowName || a.App != appName || !a.RequestedAt.Equal(h.now()) {
			t.Fatalf("approval = %+v", a)
		}
		if a.DecidedVia != domain.DecidedViaUnrecorded || a.DecidedAt != nil || a.ExpiresAt != nil {
			t.Fatalf("undecided approval = %+v", a)
		}
		expectJSON(t, "args", a.Args, `{"amount":10}`)
		s := h.step("run-a", "gate")
		if s.Status != domain.StepWaiting || s.Index != 2 || s.ID != "run-a:gate:1" {
			t.Fatalf("step = %+v", s)
		}
		run := h.getRun("run-a")
		if run.Status != domain.RunNeedsAttention || run.CurrentStepName != "gate" {
			t.Fatalf("run = %+v", run)
		}
		steps, runs := h.stepStatuses("run-a"), h.runStatuses("run-a")
		if len(steps) != 1 || steps[0].Status != string(domain.StepWaiting) || steps[0].Index == nil || *steps[0].Index != 2 {
			t.Fatalf("step frames = %+v", steps)
		}
		if len(runs) != 1 || runs[0].Status != string(domain.RunNeedsAttention) {
			t.Fatalf("run frames = %+v", runs)
		}

		h.park("run-a", "appr-1", "gate", 2)
		list, err := h.store.ListApprovals(h.ctx, domain.ListApprovalsOptions{NamespaceID: nsA})
		expectNoErr(t, "list", err)
		if len(list) != 1 || len(h.steps("run-a")) != 1 {
			t.Fatalf("a replayed park duplicated: %d approvals, %d steps", len(list), len(h.steps("run-a")))
		}
	})

	t.Run("park stores what the caller set", func(t *testing.T) {
		h := open(t, newStore)
		h.run("run-a")
		in := parkInput("run-a", "appr-1", "gate", 0)
		in.Approval.Risk = domain.RiskHigh
		in.Approval.Policy, in.Approval.Context, in.Approval.EscalatesTo = "p", "c", "team"
		in.Approval.Allow = []domain.HitlDecision{domain.DecisionApprove, domain.DecisionReject}
		in.Approval.ExpiresAt = ptr(h.now().Add(time.Hour))
		in.Approval.OnTimeout = domain.OnTimeoutReject
		in.Approval.RaisedBy = domain.RaisedByRule
		h.parkWith(in)
		a := h.approval("appr-1")
		set := a.Risk == domain.RiskHigh && a.Policy == "p" && a.Context == "c" && a.EscalatesTo == "team"
		if !set || a.OnTimeout != domain.OnTimeoutReject || a.RaisedBy != domain.RaisedByRule || !slices.Equal(a.Allow, in.Approval.Allow) {
			t.Fatalf("approval = %+v", a)
		}
		expectTime(t, "expires at", a.ExpiresAt, *in.Approval.ExpiresAt)
	})

	t.Run("park refuses an empty namespace", func(t *testing.T) {
		h := open(t, newStore)
		h.run("run-a")
		in := parkInput("run-a", "appr-1", "gate", 0)
		in.Approval.NamespaceID = ""
		expectErr(t, "park", h.store.ParkRunForApproval(h.ctx, in), domain.ErrNamespaceRequired)
	})

	t.Run("park on a missing run fails and leaves nothing", func(t *testing.T) {
		h := open(t, newStore)
		in := parkInput("nope", "appr-1", "gate", 0)
		in.Approval.RequestedAt = h.now()
		if err := h.store.ParkRunForApproval(h.ctx, in); err == nil {
			t.Fatal("parked a missing run")
		}
		_, err := h.store.GetApproval(h.ctx, "appr-1")
		expectErr(t, "get approval", err, domain.ErrApprovalNotFound)
	})

	t.Run("park on a terminal run records the gate without suspending", func(t *testing.T) {
		h := open(t, newStore)
		h.run("run-a")
		expectNoErr(t, "cancel", h.store.CancelRun(h.ctx, "run-a"))
		h.park("run-a", "appr-1", "gate", 0)
		if got := h.getRun("run-a").Status; got != domain.RunCancelled {
			t.Fatalf("status = %q", got)
		}
		if h.approval("appr-1").Status != domain.ApprovalPending || h.step("run-a", "gate").Status != domain.StepWaiting {
			t.Fatal("park on a terminal run did not record the gate")
		}
	})

	t.Run("decide applies once and resumes the run", func(t *testing.T) {
		h := open(t, newStore)
		h.run("run-a")
		h.park("run-a", "appr-1", "gate", 0)
		h.advance(tick)
		in := decideInput(h, "appr-1", domain.DecisionApprove)
		got, err := h.store.DecideApproval(h.ctx, in)
		expectNoErr(t, "decide", err)
		decided := got.Status == domain.ApprovalApproved && got.Decision == domain.DecisionApprove && got.DecidedBy == "user:ana"
		if !decided || got.DecidedVia != domain.DecidedViaSession || got.Reason != "looks fine" {
			t.Fatalf("approval = %+v", got)
		}
		expectTime(t, "decided at", got.DecidedAt, in.DecidedAt)
		step := h.step("run-a", "gate")
		if step.Status != domain.StepSucceeded {
			t.Fatalf("gate step = %q", step.Status)
		}
		var payload domain.ApprovalDecision
		mustUnmarshal(t, step.Output, &payload)
		if payload.Decision != domain.DecisionApprove || payload.DecidedBy != "user:ana" || !sameJSON(payload.Args, `{"amount":10}`) {
			t.Fatalf("gate output = %s", step.Output)
		}
		expectMs(t, "gate duration", step.DurationMs, tick)
		if run := h.getRun("run-a"); run.Status != domain.RunQueued {
			t.Fatalf("run = %q", run.Status)
		}
		runs := h.runStatuses("run-a")
		if last := runs[len(runs)-1]; last.Status != string(domain.RunQueued) {
			t.Fatalf("last run frame = %+v", last)
		}

		_, err = h.store.DecideApproval(h.ctx, in)
		expectErr(t, "decide again", err, domain.ErrApprovalNotOpen)
		other := in
		other.NamespaceID = nsB
		_, err = h.store.DecideApproval(h.ctx, other)
		expectErr(t, "decide from another namespace", err, domain.ErrApprovalNotFound)
		in.ID = "nope"
		_, err = h.store.DecideApproval(h.ctx, in)
		expectErr(t, "decide missing", err, domain.ErrApprovalNotFound)
	})

	t.Run("decide carries edited args into the step", func(t *testing.T) {
		h := open(t, newStore)
		h.run("run-a")
		h.park("run-a", "appr-1", "gate", 0)
		in := decideInput(h, "appr-1", domain.DecisionEdit)
		in.EditedArgs = json.RawMessage(`{"amount":5}`)
		got, err := h.store.DecideApproval(h.ctx, in)
		expectNoErr(t, "decide", err)
		expectJSON(t, "edited args", got.EditedArgs, `{"amount":5}`)
		var payload domain.ApprovalDecision
		mustUnmarshal(t, h.step("run-a", "gate").Output, &payload)
		expectJSON(t, "step args", payload.Args, `{"amount":5}`)
	})

	t.Run("decide refuses a verb the approval does not allow", func(t *testing.T) {
		h := open(t, newStore)
		h.run("run-a")
		in := parkInput("run-a", "appr-1", "gate", 0)
		in.Approval.Allow = []domain.HitlDecision{domain.DecisionReject}
		h.parkWith(in)
		_, err := h.store.DecideApproval(h.ctx, decideInput(h, "appr-1", domain.DecisionApprove))
		expectErr(t, "decide", err, domain.ErrApprovalDecisionNotAllowed)
		if h.approval("appr-1").Status != domain.ApprovalPending {
			t.Fatal("a refused decision changed the approval")
		}
	})

	t.Run("decide rolls back when the run no longer awaits it", func(t *testing.T) {
		h := open(t, newStore)
		h.run("run-a")
		h.park("run-a", "appr-1", "gate", 0)
		if _, err := h.store.CompleteRun(h.ctx, "run-a", nil); err != nil {
			t.Fatal(err)
		}
		framesBefore := len(h.timeline("run-a"))
		_, err := h.store.DecideApproval(h.ctx, decideInput(h, "appr-1", domain.DecisionApprove))
		expectErr(t, "decide", err, domain.ErrRunNotAwaitingAttention)
		if a := h.approval("appr-1"); a.Status != domain.ApprovalPending || a.DecidedAt != nil {
			t.Fatalf("approval after rollback = %+v", a)
		}
		if s := h.step("run-a", "gate"); s.Status != domain.StepWaiting {
			t.Fatalf("step after rollback = %q", s.Status)
		}
		if got := len(h.timeline("run-a")); got != framesBefore {
			t.Fatalf("rollback left %d frames, want %d", got, framesBefore)
		}
	})

	t.Run("escalate moves expired escalating approvals once", func(t *testing.T) {
		h := open(t, newStore)
		h.run("run-a")
		h.run("run-b")
		h.run("run-c")
		deadline := h.now().Add(time.Minute)
		for _, p := range []struct {
			run, id   string
			onTimeout domain.OnTimeout
			expires   time.Time
		}{
			{"run-a", "escalates", domain.OnTimeoutEscalate, deadline},
			{"run-b", "rejects", domain.OnTimeoutReject, deadline},
			{"run-c", "later", domain.OnTimeoutEscalate, deadline.Add(time.Hour)},
		} {
			in := parkInput(p.run, p.id, "gate", 0)
			in.Approval.OnTimeout, in.Approval.ExpiresAt = p.onTimeout, &p.expires
			h.parkWith(in)
		}
		got, err := h.store.EscalateExpiredApprovals(h.ctx, deadline)
		expectNoErr(t, "escalate", err)
		if len(got) != 1 || got[0].ID != "escalates" || got[0].Status != domain.ApprovalEscalated || got[0].Workflow != workflowName {
			t.Fatalf("escalated = %+v", got)
		}
		if h.getRun("run-a").Status != domain.RunNeedsAttention {
			t.Fatal("escalation touched the run")
		}
		again, err := h.store.EscalateExpiredApprovals(h.ctx, deadline)
		if err != nil || len(again) != 0 {
			t.Fatalf("second escalate = %+v, %v", again, err)
		}
	})

	t.Run("list expired approvals reads deciding deadlines in order", func(t *testing.T) {
		h := open(t, newStore)
		base := h.now()
		for i, p := range []struct {
			id        string
			onTimeout domain.OnTimeout
			expires   time.Duration
		}{
			{"second", domain.OnTimeoutApprove, 2 * time.Minute},
			{"first", domain.OnTimeoutFail, time.Minute},
			{"escalating", domain.OnTimeoutEscalate, time.Minute},
			{"future", domain.OnTimeoutReject, time.Hour},
		} {
			runID := "run-" + p.id
			h.run(runID)
			in := parkInput(runID, p.id, "gate", i)
			in.Approval.OnTimeout, in.Approval.ExpiresAt = p.onTimeout, ptr(base.Add(p.expires))
			h.parkWith(in)
		}
		got, err := h.store.ListExpiredApprovals(h.ctx, base.Add(10*time.Minute))
		expectNoErr(t, "list expired", err)
		ids := make([]string, len(got))
		for i, a := range got {
			ids[i] = a.ID
		}
		if !slices.Equal(ids, []string{"first", "second"}) {
			t.Fatalf("expired = %v, want [first second]", ids)
		}
	})

	t.Run("close for timeout fails the gate and the run", func(t *testing.T) {
		h := open(t, newStore)
		h.run("run-a")
		h.startStep(domain.StartStepInput{RunID: "run-a", Name: "side", Index: 0})
		h.park("run-a", "appr-1", "gate", 1)
		h.advance(tick)
		in := domain.CloseApprovalInput{ID: "appr-1", NamespaceID: nsA, Error: protocol.StepError{Message: "timed out"}}
		applied, err := h.store.CloseApprovalForTimeout(h.ctx, in)
		if err != nil || !applied {
			t.Fatalf("close = %v, %v", applied, err)
		}
		a := h.approval("appr-1")
		if a.Status != domain.ApprovalCancelled || a.DecidedBy != domain.SystemTimeoutActor || a.DecidedVia != domain.DecidedViaTimeout {
			t.Fatalf("approval = %+v", a)
		}
		expectTime(t, "decided at", a.DecidedAt, h.now())
		gate := h.step("run-a", "gate")
		if gate.Status != domain.StepFailed || gate.Error == nil || gate.Error.Message != "timed out" {
			t.Fatalf("gate = %+v", gate)
		}
		if h.step("run-a", "side").Status != domain.StepCancelled {
			t.Fatal("a sibling step stayed in flight")
		}
		run := h.getRun("run-a")
		if run.Status != domain.RunFailed || run.ErrorCount != 1 || run.Error == nil || run.Error.Message != "timed out" {
			t.Fatalf("run = %+v", run)
		}
		_, err = h.store.CloseApprovalForTimeout(h.ctx, in)
		expectErr(t, "close again", err, domain.ErrApprovalNotOpen)
		in.NamespaceID = nsB
		_, err = h.store.CloseApprovalForTimeout(h.ctx, in)
		expectErr(t, "close from another namespace", err, domain.ErrApprovalNotFound)
	})

	t.Run("close for timeout on a finished run still closes the gate", func(t *testing.T) {
		h := open(t, newStore)
		h.run("run-a")
		h.park("run-a", "appr-1", "gate", 0)
		if _, err := h.store.CompleteRun(h.ctx, "run-a", nil); err != nil {
			t.Fatal(err)
		}
		applied, err := h.store.CloseApprovalForTimeout(h.ctx, domain.CloseApprovalInput{ID: "appr-1", NamespaceID: nsA, Error: protocol.StepError{Message: "late"}})
		if err != nil || applied {
			t.Fatalf("close = %v, %v; want not applied", applied, err)
		}
		if h.approval("appr-1").Status != domain.ApprovalCancelled || h.step("run-a", "gate").Status != domain.StepFailed {
			t.Fatal("the gate stayed open")
		}
		if h.getRun("run-a").Status != domain.RunSucceeded {
			t.Fatal("a finished run was failed")
		}
	})

	t.Run("list approvals filters and orders newest first", func(t *testing.T) {
		h := open(t, newStore)
		h.run("run-a")
		h.run("run-b")
		h.park("run-a", "old", "gate", 0)
		h.advance(tick)
		h.park("run-b", "new", "gate", 0)
		h.createRun(domain.CreateRunInput{ID: "run-other", NamespaceID: nsB})
		other := parkInput("run-other", "other", "gate", 0)
		other.Approval.NamespaceID, other.Approval.RequestedAt = nsB, h.now()
		h.parkWith(other)
		if _, err := h.store.DecideApproval(h.ctx, decideInput(h, "old", domain.DecisionReject)); err != nil {
			t.Fatal(err)
		}

		expectApprovalIDs(t, h, domain.ListApprovalsOptions{NamespaceID: nsA}, "new", "old")
		expectApprovalIDs(t, h, domain.ListApprovalsOptions{NamespaceID: nsA, Status: domain.ApprovalPending}, "new")
		expectApprovalIDs(t, h, domain.ListApprovalsOptions{NamespaceID: nsA, RunID: "run-a"}, "old")
		expectApprovalIDs(t, h, domain.ListApprovalsOptions{NamespaceID: nsA, Limit: 1}, "new")
		expectApprovalIDs(t, h, domain.ListApprovalsOptions{NamespaceID: nsB}, "other")
	})
}

func expectApprovalIDs(t *testing.T, h *harness, opts domain.ListApprovalsOptions, want ...string) {
	t.Helper()
	list, err := h.store.ListApprovals(h.ctx, opts)
	expectNoErr(t, "list approvals", err)
	ids := make([]string, len(list))
	for i, a := range list {
		ids[i] = a.ID
	}
	if !slices.Equal(ids, want) {
		t.Fatalf("approvals for %+v = %v, want %v", opts, ids, want)
	}
}
