package registry

import "github.com/anbturki/durarun/protocol"

// FlowControlConflict names the two flow-control fields a workflow may not combine.
type FlowControlConflict struct {
	Field string
	With  string
}

func (c *FlowControlConflict) Error() string {
	return "flow_control_invalid: " + c.Field + " with " + c.With
}

// Is lets a conflict match ErrInvalid, so every registration refusal maps alike.
func (c *FlowControlConflict) Is(target error) bool { return target == ErrInvalid }

type flowField struct {
	name string
	set  func(protocol.RegisterWorkflow) bool
}

var (
	batchField     = flowField{"batch", func(wf protocol.RegisterWorkflow) bool { return wf.Batch != nil }}
	rateLimitField = flowField{"rateLimit", func(wf protocol.RegisterWorkflow) bool { return wf.RateLimit != nil }}
	priorityField  = flowField{"priority", func(wf protocol.RegisterWorkflow) bool { return wf.Priority != nil }}
	singletonField = flowField{"singleton", func(wf protocol.RegisterWorkflow) bool { return wf.Singleton != nil }}
	debounceField  = flowField{"debounce", func(wf protocol.RegisterWorkflow) bool { return wf.Debounce != nil }}
)

// invalidFlowPairs are the flow-control pairs that cannot meet: a batch collects many events into one
// run, so a per-event rate limit, priority or singleton has no event to act on, and a
// debounce already collapses the events a batch would gather.
var invalidFlowPairs = [][2]flowField{
	{batchField, rateLimitField},
	{batchField, priorityField},
	{batchField, singletonField},
	{debounceField, batchField},
}

// ValidateFlowControl refuses the combinations invalidFlowPairs lists; a
// refusal is a *FlowControlConflict.
func ValidateFlowControl(wf protocol.RegisterWorkflow) error {
	for _, pair := range invalidFlowPairs {
		if pair[0].set(wf) && pair[1].set(wf) {
			return &FlowControlConflict{Field: pair[0].name, With: pair[1].name}
		}
	}
	return nil
}
