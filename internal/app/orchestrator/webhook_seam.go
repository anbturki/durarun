package orchestrator

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/protocol"
)

// WebhookNotifier enqueues outbound webhook deliveries at a run's terminal seams
// and for ctx.webhook.send opcodes. The orchestrator depends on this narrow
// interface (not the delivery package), so this file is the only webhook-aware
// seam in an otherwise webhook-agnostic package.
type WebhookNotifier interface {
	// NotifyRunTerminal fans a lifecycle event out to every subscribed endpoint.
	// Best-effort by contract: the implementation logs and swallows errors so a
	// webhook write can never fail or stall a run.
	NotifyRunTerminal(ctx context.Context, run domain.Run, kind domain.DeliveryEventKind, step string, failure *protocol.StepError, result json.RawMessage)
	// EnqueueSend records one ctx.webhook.send delivery under its deterministic id; created
	// is false when that id already exists (a replay). A refusal wraps
	// domain.ErrWebhookSendRefused.
	EnqueueSend(ctx context.Context, run domain.Run, send domain.WebhookSend) (created bool, err error)
}

// notifyRunTerminal forwards a terminal lifecycle event when a notifier is wired;
// a nil notifier (webhooks not configured) is a no-op. A shadow (fork-compare) run
// fires no terminal webhook either - it is a dry-run replay of a workflow, not a
// real completion an external subscriber should hear about.
func (o *Orchestrator) notifyRunTerminal(ctx context.Context, run domain.Run, kind domain.DeliveryEventKind, step string, failure *protocol.StepError, result json.RawMessage) {
	if o.deps.Webhooks == nil || run.Shadowed() {
		return
	}
	o.deps.Webhooks.NotifyRunTerminal(ctx, run, kind, step, failure, result)
}

// applyWebhook enqueues a durable outbound delivery for a ctx.webhook.send opcode,
// then records the step done so replay never re-enqueues - the at-least-once shape
// of applyEmit, made exactly-once by the deterministic delivery id. A refused send fails
// the step; a store failure errors out (retrying the pass) rather than dropping the send.
func (o *Orchestrator) applyWebhook(ctx context.Context, run domain.Run, op protocol.Opcode, index, attempt int) (*protocol.StepError, error) {
	// A shadow (fork-compare) run renders the send as a step but does not deliver, so a
	// finished run can be re-run with a changed model without firing its webhooks again.
	if o.deps.Webhooks != nil && !run.Shadowed() {
		_, err := o.deps.Webhooks.EnqueueSend(ctx, run, domain.WebhookSend{
			DeliveryID: childRunID(run.ID, op.Name, attempt), EndpointID: op.WebhookEndpointID, URL: op.WebhookURL,
			Type: op.WebhookType, Data: op.Data,
		})
		if errors.Is(err, domain.ErrWebhookSendRefused) {
			return o.recordFailedStep(ctx, run.ID, op, index, attempt, err.Error())
		}
		if err != nil {
			return nil, err
		}
	}
	if err := o.deps.Store.StartStep(ctx, domain.StartStepInput{
		RunID: run.ID, Name: op.Name, Index: index, Attempt: attempt, Status: domain.StepRunning, Kind: stepKind(op), Input: stepInput(op),
	}); err != nil {
		return nil, err
	}
	return nil, o.deps.Store.CompleteStep(ctx, domain.CompleteStepInput{RunID: run.ID, Name: op.Name, Attempt: attempt})
}
