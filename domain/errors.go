package domain

import (
	"errors"
	"fmt"
)

var (
	ErrRunNotFound    = errors.New("run not found")
	ErrRunTerminal    = errors.New("run already in a terminal state")
	ErrRunNotTerminal = errors.New("run is not in a terminal state")
	ErrRunNotPaused   = errors.New("run is not paused")
	// ErrRunNotPausable is returned when a pause targets a run that is already suspended
	// for another reason (parked in needs_attention awaiting a decision). Such a run holds
	// no worker and is spending nothing, and pausing it would strand its open approval:
	// the gate would stay in the inbox but no decision could resume it.
	ErrRunNotPausable = errors.New("run is awaiting a decision and cannot be paused")
	// ErrRunNotAwaitingAttention is returned when a resume-from-attention transition
	// targets a run that is not in needs_attention (no decision was pending).
	ErrRunNotAwaitingAttention = errors.New("run is not awaiting a decision")
	ErrStepNotFound            = errors.New("step not found")
	ErrEventNotFound           = errors.New("event not found")
	ErrUnknownWorkflow         = errors.New("workflow not registered")
	// ErrWorkflowNotFound marks an unknown workflow that was addressed by path rather
	// than named in a body field, so the REST layer answers 404 instead of 400. It is
	// joined with ErrUnknownWorkflow at the call site (fmt.Errorf("%w: %w", ...)), so
	// every existing errors.Is(err, ErrUnknownWorkflow) check still matches.
	ErrWorkflowNotFound = errors.New("workflow not found")
	ErrRunnerNotFound   = errors.New("runner not registered")
	// ErrRunnerUnreachable marks a runner whose endpoint row is valid but whose socket
	// this engine cannot reach - it lives in another process's memory, which a rolling
	// deploy makes routine. Distinct from ErrRunnerNotFound (nothing registered at all)
	// because the run should wait for the socket to come back rather than spend the
	// retry budget reserved for a runner that answered badly.
	ErrRunnerUnreachable       = errors.New("runner unreachable")
	ErrLeaseHeld               = errors.New("run lease held by another instance")
	ErrStepConflict            = errors.New("step attempt already recorded")
	ErrUnauthorized            = errors.New("unauthorized")
	ErrForbidden               = errors.New("forbidden")
	ErrNamespaceSuspended      = errors.New("namespace suspended")
	ErrNamespaceNotFound       = errors.New("namespace not found")
	ErrNamespaceRequired       = errors.New("namespace required")
	ErrInvalidConcurrencyLimit = errors.New("concurrency limit must be zero or positive")
	ErrInvalidSuspendReason    = errors.New("unknown suspend reason")
	// ErrInvalidEventData is returned when event data decodes to a NUL byte (a JSON
	// \u0000 escape). Postgres jsonb cannot store it - a NUL byte has no
	// representation in Postgres's text type - so it is rejected at ingest rather
	// than surfacing as a write failure.
	// InvalidEventFieldError names the offending field; this sentinel stays the single
	// match target for transport mapping.
	ErrInvalidEventData = errors.New("event data contains an unsupported character")

	ErrApprovalNotFound = errors.New("approval not found")
	// ErrInvalidApproval is returned when the request itself is unusable - today, an
	// onTimeout that would resolve a gate nobody was allowed to resolve unattended.
	// The request never parks: a run that parked on it would auto-decide later, with
	// nobody watching and no way for the author to learn.
	ErrInvalidApproval = errors.New("invalid approval request")
	// ErrApprovalNotOpen is returned when a decision targets an approval that is
	// already decided (approved or denied), so it can no longer be decided.
	ErrApprovalNotOpen = errors.New("approval is not open")
	// ErrInvalidApprovalDecision is returned when a decision carries a status that is
	// not a terminal decision (only approved or denied may be applied).
	ErrInvalidApprovalDecision = errors.New("invalid approval decision")
	// ErrApprovalDecisionNotAllowed is returned when the verb is valid but the request
	// did not offer it - the producer narrowed what this reviewer may do. A mechanism
	// check: whether the caller may decide at all is authorization, decided upstream.
	ErrApprovalDecisionNotAllowed = errors.New("approval does not allow that decision")
	// ErrApprovalNeedsHuman is returned when an approval at or above the configured
	// risk floor is decided by a caller that does not name a person. An agent is a
	// legitimate decider, but a gate exists to place a named someone between a
	// proposed action and its execution, and above the floor that someone must be a
	// person rather than the credential proposing the action.
	ErrApprovalNeedsHuman = errors.New("approval at this risk requires a human decider")

	ErrWebhookSourceNotFound   = errors.New("webhook source not found")
	ErrWebhookEndpointNotFound = errors.New("webhook endpoint not found")
	ErrWebhookDeliveryNotFound = errors.New("webhook delivery not found")
	ErrWebhookDeliveryActive   = errors.New("webhook delivery is in flight")
	// ErrWebhookDeliveryLeaseLost is a settle by a worker whose lease another claim took over.
	ErrWebhookDeliveryLeaseLost = errors.New("webhook delivery lease is held by another worker")

	ErrWebhookSourceDeliveryNotFound      = errors.New("webhook source delivery not found")
	ErrWebhookSourceDeliveryNotReplayable = errors.New("webhook source delivery cannot be replayed")
	ErrWebhookTokenTaken                  = errors.New("webhook token already in use")
	ErrWebhookSourceNameTaken             = errors.New("webhook source name already in use")
	ErrWebhookEndpointNameTaken           = errors.New("webhook endpoint name already in use")
	ErrWebhookEndpointURLTaken            = errors.New("webhook endpoint url already subscribed")

	// ErrInvalidEventField is the single match target for an event field the wire
	// contract's bounds refuse. MissingEventFieldError and EventFieldTooLongError name
	// the field and say which bound it broke.
	ErrInvalidEventField = errors.New("invalid event field")
)

// InvalidEventFieldError reports which inbound event field carried the unsupported
// character. It unwraps to ErrInvalidEventData, so transports keep matching the one
// sentinel while the client sees a message that names the field.
type InvalidEventFieldError struct{ Field string }

func (e InvalidEventFieldError) Error() string {
	return fmt.Sprintf("event %s contains an unsupported character", e.Field)
}

func (e InvalidEventFieldError) Unwrap() error { return ErrInvalidEventData }

// MissingEventFieldError names a required event field the caller left empty.
type MissingEventFieldError struct{ Field string }

func (e MissingEventFieldError) Error() string {
	return fmt.Sprintf("event %s is required", e.Field)
}

func (e MissingEventFieldError) Unwrap() error { return ErrInvalidEventField }

// EventFieldTooLongError names an event field longer than the wire contract allows, and
// the limit it broke, so a caller mapping a field from data it does not control knows
// what to truncate to.
type EventFieldTooLongError struct {
	Field string
	Limit int
}

func (e EventFieldTooLongError) Error() string {
	return fmt.Sprintf("event %s is longer than %d characters", e.Field, e.Limit)
}

func (e EventFieldTooLongError) Unwrap() error { return ErrInvalidEventField }

// OutputTooLargeError is a pass whose reply was above the wire's message cap, so it was
// never read whole: Step is the step whose output the cap cut, empty when it cut a run's
// final result or a frame that named no step.
type OutputTooLargeError struct {
	Step       string
	LimitBytes int
}

func (e *OutputTooLargeError) Error() string {
	if e.Step == "" {
		return fmt.Sprintf("the runner's reply is above the %d-byte message limit", e.LimitBytes)
	}
	return fmt.Sprintf("step %q returned an output above the %d-byte message limit", e.Step, e.LimitBytes)
}

// ErrDatabaseReadOnly is a database over its storage cap: the engine starts no new run
// there, and runs already started finish.
var ErrDatabaseReadOnly = errors.New("database read-only")
