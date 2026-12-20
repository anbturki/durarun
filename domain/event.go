package domain

import (
	"encoding/json"
	"slices"
	"time"
)

// EventRecord is one ingested event retained for the event log: the event itself
// plus what it did (runs it woke or triggered). API events and emitted events
// are recorded; a cron firing is not an event and produces no record.
type EventRecord struct {
	ID          string
	Name        string
	NamespaceID string
	App         string
	Runner      string
	Source      EventSource
	Data        json.RawMessage
	ReceivedAt  time.Time
	Woke        int
	Triggered   []TriggerOutcome
}

// DefaultEventLookbackWindow bounds how far before a waitForEvent park the engine
// looks back for an already-arrived matching event, when none is configured. It
// caps the dispatch-then-park race window to "recently arrived"; the run's own
// start time is the other, always-applied lower bound. Overridden by config.
const DefaultEventLookbackWindow = time.Minute

// ParkedWait identifies a waitForEvent step that has just parked, for the
// park-time lookback that closes the dispatch-then-park race (an event that
// arrived before its waiter parked). EventIf is the waiter's CEL predicate;
// RunStartedAt is the lower time bound (a run never matches an event older than
// itself). The event bus narrows the look-back further to a bounded window.
type ParkedWait struct {
	RunID        string
	StepName     string
	Attempt      int
	NamespaceID  string
	EventName    string
	EventIf      string
	RunStartedAt time.Time
}

// RetainedEventMatchFunc reports whether a retained event's payload satisfies a
// parked waiter's CEL predicate. CompleteWaitFromRetained calls it per candidate
// event (most-recent first) so the store stays free of CEL - the inverse of
// EventMatchFunc, which fixes the event and varies the predicate.
type RetainedEventMatchFunc func(eventData json.RawMessage) (bool, error)

// EventSource is how an event entered the system. Every configured ingress kind reports the
// transport it actually arrived on; only a direct post by an API key holder is "api".
type EventSource string

const (
	EventSourceAPI     EventSource = "api"
	EventSourceEmit    EventSource = "emit"
	EventSourceWebhook EventSource = "webhook"
)

var EventSources = []EventSource{EventSourceAPI, EventSourceEmit, EventSourceWebhook}

func (s EventSource) Valid() bool { return slices.Contains(EventSources, s) }

// TriggerOutcome is one workflow's result for an event. RunID is set when a run
// was created; a boolean reports the flow-control gate that short-circuited it.
type TriggerOutcome struct {
	Workflow  string
	App       string
	RunID     string
	Skipped   bool
	Dropped   bool
	Debounced bool
	Batched   bool
	Deduped   bool
}

// Flow-control outcome labels: the closed set a trigger can resolve to, used as
// the metric label and anywhere an outcome is named.
const (
	OutcomeTriggered = "triggered"
	OutcomeSkipped   = "skipped"
	OutcomeDropped   = "dropped"
	OutcomeDebounced = "debounced"
	OutcomeBatched   = "batched"
	OutcomeDeduped   = "deduped"
)

// Kind reports the single flow-control outcome label for o (the gate that
// short-circuited it, or "triggered" when a run was created).
func (o TriggerOutcome) Kind() string {
	switch {
	case o.Deduped:
		return OutcomeDeduped
	case o.Debounced:
		return OutcomeDebounced
	case o.Batched:
		return OutcomeBatched
	case o.Dropped:
		return OutcomeDropped
	case o.Skipped:
		return OutcomeSkipped
	default:
		return OutcomeTriggered
	}
}

// ListEventsOptions filters the event log listing, newest first. NamespaceID is mandatory
// (the tenant scope); the rest narrow it. Since is inclusive and Until exclusive; After
// resumes past the last event of the previous page.
type ListEventsOptions struct {
	NamespaceID string
	App         string
	Name        string
	Source      EventSource
	Since       time.Time
	Until       time.Time
	After       *EventCursor
	Limit       int
}

// EventCursor is the position of one event in the newest-first order.
type EventCursor struct {
	ReceivedAt time.Time
	ID         string
}

// EventPublisher fans an ingested event out to live subscribers (the SSE
// stream). It is best-effort: a slow subscriber drops events, never blocking
// ingestion - the persisted log is the complete record.
type EventPublisher interface {
	Publish(e EventRecord)
}
