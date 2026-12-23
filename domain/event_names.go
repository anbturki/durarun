package domain

import (
	"errors"
	"strings"
)

// ErrEventNameReserved is an event named under a reserved prefix.
var ErrEventNameReserved = errors.New("event name reserved")

// EventNameReserved reports whether name falls under a reserved prefix.
func EventNameReserved(name string) bool {
	for _, prefix := range installedCatalog().ReservedEventPrefixes {
		if strings.HasPrefix(name, prefix) {
			return true
		}
	}
	return false
}

// MaxInvokeDepth bounds causal nesting - runWorkflow children, emit-triggered runs and
// runs started by a run event all carry depth - so a workflow that invokes or emits its
// way back to itself fails fast instead of spawning runs without bound.
const MaxInvokeDepth = 64

// The run events the engine sends at a run's terminal transition:
// one named for the outcome, then RunFinishedEvent for any outcome.
const (
	RunSucceededEvent = "workflows/run.succeeded"
	RunFailedEvent    = "workflows/run.failed"
	RunCancelledEvent = "workflows/run.cancelled"
	RunFinishedEvent  = "workflows/run.finished"
)

// EngineEventNames are the events only the engine sends, in the order of
// conformance/closed-sets.json.
var EngineEventNames = []string{RunSucceededEvent, RunFailedEvent, RunCancelledEvent, RunFinishedEvent, TokenCompletedEvent}

const runEventPrefix = "workflows/run."

// IsRunEvent reports a run event's name.
func IsRunEvent(name string) bool { return strings.HasPrefix(name, runEventPrefix) }

// RunEventFor names the event of one terminal status; ok is false for any other.
func RunEventFor(status RunStatus) (name string, ok bool) {
	switch status {
	case RunSucceeded:
		return RunSucceededEvent, true
	case RunFailed:
		return RunFailedEvent, true
	case RunCancelled:
		return RunCancelledEvent, true
	default:
		return "", false
	}
}

// RunEventData is a run event's data, v1: the run's identity and outcome, never its input
// or output. FailureCode is the run's RUN_FAILURE_CODES entry.
type RunEventData struct {
	RunID       string `json:"runId"`
	Workflow    string `json:"workflow"`
	App         string `json:"app"`
	Status      string `json:"status"`
	FailureCode string `json:"failureCode,omitempty"`
}
