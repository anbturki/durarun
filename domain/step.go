package domain

import (
	"encoding/json"
	"slices"
	"time"

	"github.com/anbturki/durarun/protocol"
)

// StepStatus is the lifecycle state of a single step within a run.
type StepStatus string

const (
	StepRunning   StepStatus = "running"
	StepWaiting   StepStatus = "waiting"
	StepSucceeded StepStatus = "succeeded"
	StepFailed    StepStatus = "failed"
	StepSkipped   StepStatus = "skipped"
	StepCancelled StepStatus = "cancelled"
)

// StepKind is what a step does, from the opcode that created it. A token wait is a
// waitForEvent on the token event, so it is a wait.
type StepKind string

const (
	StepKindRun      StepKind = "run"
	StepKindSleep    StepKind = "sleep"
	StepKindWait     StepKind = "wait"
	StepKindInvoke   StepKind = "invoke"
	StepKindEmit     StepKind = "emit"
	StepKindWebhook  StepKind = "webhook"
	StepKindApproval StepKind = "approval"
)

var StepKinds = []StepKind{
	StepKindRun, StepKindSleep, StepKindWait, StepKindInvoke, StepKindEmit, StepKindWebhook, StepKindApproval,
}

func (k StepKind) Valid() bool { return slices.Contains(StepKinds, k) }

var stepKindByOpcode = map[string]StepKind{
	protocol.OpStepRun:      StepKindRun,
	protocol.OpSkip:         StepKindRun,
	protocol.OpSleep:        StepKindSleep,
	protocol.OpSleepUntil:   StepKindSleep,
	protocol.OpWaitForEvent: StepKindWait,
	protocol.OpRunWorkflow:  StepKindInvoke,
	protocol.OpEmit:         StepKindEmit,
	protocol.OpWebhook:      StepKindWebhook,
	protocol.OpApproval:     StepKindApproval,
}

// StepKindOf is the kind of the step an opcode creates; an unknown opcode has none.
func StepKindOf(op string) (StepKind, bool) {
	kind, known := stepKindByOpcode[op]
	return kind, known
}

// IsComplete reports whether the step's result is final and may be replayed
// from the memo map rather than re-executed.
func (s StepStatus) IsComplete() bool {
	return s == StepSucceeded || s == StepSkipped
}

// Step is one durable unit within a run. Name is the human-readable id; the
// hashed form (protocol.HashStepID) is the memo key.
type Step struct {
	ID      string
	RunID   string
	Name    string
	Index   int
	Attempt int
	Status  StepStatus
	// Kind is empty for a step recorded before the engine stored it.
	Kind   StepKind
	Input  json.RawMessage
	Output json.RawMessage
	Error  *protocol.StepError
	// AI is the opaque runner-supplied journal block for a step that made a model
	// call; stored verbatim (the engine never parses it), nil for non-AI steps.
	AI         json.RawMessage
	RunAfter   *time.Time
	EventName  string
	ChildRunID string
	StartedAt  *time.Time
	EndedAt    *time.Time
	DurationMs *int64
	// BuildID is the build of the pass that recorded this attempt.
	BuildID string
}

// SeededStep is a finished step copied into a forked run so it replays from the
// memo instead of re-executing. Carried by retry-from-step for the steps before
// the chosen one; Status is always a complete status (succeeded/skipped).
type SeededStep struct {
	Name      string
	Index     int
	Status    StepStatus
	Kind      StepKind
	Input     json.RawMessage
	Output    json.RawMessage
	StartedAt *time.Time
	EndedAt   *time.Time
}

// StartStepInput marks a step running (or waiting, for a sleep/waitForEvent/
// runWorkflow). EventName is set only for a waitForEvent step (the event it is
// parked on); EventIf is its optional CEL wake predicate; ChildRunID only for a
// runWorkflow step (the child it blocks on).
type StartStepInput struct {
	RunID      string
	Name       string
	Index      int
	Attempt    int
	Status     StepStatus
	Kind       StepKind
	Input      json.RawMessage
	RunAfter   *time.Time
	EventName  string
	EventIf    string
	ChildRunID string
}

// CompleteStepInput records a successful step output. AI carries the opaque AI
// journal block when the step made a model call (nil otherwise); Usage carries the
// same call's explicit metering axes (model + tokens + optional cost), which the
// engine stores as first-class columns without ever parsing the AI journal.
type CompleteStepInput struct {
	RunID   string
	Name    string
	Attempt int
	Output  json.RawMessage
	AI      json.RawMessage
	Usage   *protocol.Usage
}

// FailStepInput records a step failure. RunAfter nil marks a final failure.
type FailStepInput struct {
	RunID    string
	Name     string
	Attempt  int
	Error    protocol.StepError
	RunAfter *time.Time
}

// SkipStepInput records a deliberately bypassed step as terminal "skipped".
// Reason is the optional caller-supplied note (stored as the step's output).
type SkipStepInput struct {
	RunID   string
	Name    string
	Index   int
	Attempt int
	Reason  json.RawMessage
}
