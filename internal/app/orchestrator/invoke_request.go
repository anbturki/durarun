package orchestrator

import (
	"context"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/tracing"
	"github.com/anbturki/durarun/protocol"
)

// buildInvokeRequest assembles the replay request: the triggering event plus the
// memo map keyed by hashed step id. A completed step replays its output; a step
// still in flight (a parked sleep/waitForEvent/runWorkflow) is marked pending so
// the runner blocks on it instead of re-discovering it. A running step is left out:
// it was cut off as it was recorded, so its body runs again. For an onFailure run the
// request carries the failure flag + terminal error so the runner dispatches to
// the onFailure handler.
func buildInvokeRequest(ctx context.Context, run domain.Run, steps []domain.Step, failErr *protocol.StepError) protocol.InvokeRequest {
	memo := make(map[string]protocol.StepMemo, len(steps))
	for _, s := range steps {
		switch {
		case s.Status.IsComplete():
			memo[protocol.HashStepID(s.Name)] = protocol.StepMemo{Data: s.Output}
		case s.Status == domain.StepWaiting:
			memo[protocol.HashStepID(s.Name)] = protocol.StepMemo{Pending: true}
		}
	}
	// event.name is the triggering event (informational); ctx.workflow is the
	// dispatch key. They differ when a trigger starts a workflow named differently
	// from its event. A run with no EventName uses WorkflowName.
	eventName := run.EventName
	if eventName == "" {
		eventName = run.WorkflowName
	}
	sourceRunID := ""
	if run.OnFailure {
		sourceRunID = run.SourceRunID
	}
	return protocol.InvokeRequest{
		Event: protocol.Event{Name: eventName, Data: run.Input},
		Steps: memo,
		Ctx: protocol.RunCtx{
			RunID:       run.ID,
			Workflow:    run.WorkflowName,
			Attempt:     run.Attempt,
			App:         run.App,
			Runner:      run.Runner,
			OnFailure:   run.OnFailure,
			Error:       failErr,
			SourceRunID: sourceRunID,
			Depth:       run.Depth,
			Spent:       runSpend(run),
			Traceparent: tracing.Traceparent(ctx),
			Fork:        forkOverride(run),
		},
	}
}

// forkOverride maps a shadow fork run's declared change into the invoke ctx so the
// SDK can apply it on the matching step's re-execution. Nil for every ordinary run.
func forkOverride(run domain.Run) *protocol.ForkOverride {
	if run.Fork == nil {
		return nil
	}
	return &protocol.ForkOverride{
		Step:   run.Fork.Step,
		Model:  run.Fork.Model,
		Prompt: run.Fork.Prompt,
		Params: run.Fork.Params,
	}
}

// runSpend maps the run's rolled-up AI spend for the invoke ctx so the runner
// can enforce a per-run cap against prior-pass spend. Nil when the run made no model
// call, so a non-AI run carries nothing extra.
func runSpend(run domain.Run) *protocol.RunSpend {
	if run.AITokens == nil && run.AICost == nil {
		return nil
	}
	return &protocol.RunSpend{Cost: run.AICost, Tokens: run.AITokens}
}
