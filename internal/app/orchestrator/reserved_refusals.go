package orchestrator

import (
	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/protocol"
)

// emitRefusal is why a worker may not emit op's event, or empty when it may.
func emitRefusal(op protocol.Opcode) string {
	if domain.EventNameReserved(op.EventName) {
		return "emit: the event name is reserved"
	}
	return ""
}

// childRefusal is why run may not start child as a child run, or empty when it may. A
// reserved app's workflow is a child only of a run of that same app.
func (o *Orchestrator) childRefusal(run domain.Run, child domain.WorkflowDefinition) string {
	if domain.AppReserved(o.deps.Reserved, child.App) && child.App != run.App {
		return "runWorkflow: the child workflow belongs to a reserved app"
	}
	return ""
}
