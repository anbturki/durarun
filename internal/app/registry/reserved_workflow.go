package registry

import (
	"context"
	"fmt"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/protocol"
)

// ReservedWorkflow validates the manifests of a workflow the embedder registers for a
// reserved app and maps them to a definition with the default retry policy, its failure
// handler as the caller declares it, and no triggers: the caller sets the triggers, and no
// runner reaches this path.
func (r *Registrar) ReservedWorkflow(namespaceID, app string, wf protocol.RegisterWorkflow) (domain.WorkflowDefinition, error) {
	if err := r.validateWorkflow(wf); err != nil {
		return domain.WorkflowDefinition{}, err
	}
	return domain.WorkflowDefinition{
		Name:        wf.Name,
		NamespaceID: namespaceID,
		App:         app,
		Retry:       retryFromWire(wf.Retry),
		OnFailure:   wf.OnFailure,
		Steps:       stepsFromWire(wf.Steps),
		Tools:       toolsFromWire(wf.Tools),
		Agents:      agentsFromWire(wf.Agents),
	}, nil
}

// ReservedTriggers validates the triggers the embedder sets on a reserved app's workflow as
// Register validates a runner's: CEL conditions compiled, crons parsed and held to the
// namespace's minimum schedule interval and schedule cap.
func (r *Registrar) ReservedTriggers(ctx context.Context, namespaceID, workflow string, triggers []protocol.Trigger) ([]domain.Trigger, error) {
	limits, err := domain.NamespaceLimitsOf(ctx, r.deps.Namespaces, namespaceID)
	if err != nil {
		return nil, fmt.Errorf("registry: namespace limits: %w", err)
	}
	wf := protocol.RegisterWorkflow{Name: workflow, Triggers: triggers}
	return r.triggersFromWire(wf, newCronChecks(limits, r.deps.Clock.Now()))
}
