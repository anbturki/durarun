package domain

import (
	"encoding/json"
	"slices"
	"strings"
	"time"
)

// TriggerKind distinguishes how a workflow run started.
type TriggerKind string

const (
	TriggerEvent TriggerKind = "event"
	TriggerCron  TriggerKind = "cron"
	// TriggerManual marks a run started by an admin through TriggerWorkflow, off
	// schedule and outside any declared trigger. It is a run's origin tag only - never
	// a workflow trigger the registry stores.
	TriggerManual TriggerKind = "manual"
)

// TriggerKinds is every run origin: the values a run's trigger_kind column may hold
// and the runType filter may name.
var TriggerKinds = []TriggerKind{TriggerEvent, TriggerCron, TriggerManual}

// WorkflowTriggerKinds is the subset a workflow may declare - the only values legal in
// workflow_trigger.kind. manual is a run origin with no declared trigger behind it.
var WorkflowTriggerKinds = []TriggerKind{TriggerEvent, TriggerCron}

// Valid reports whether k is a known run origin.
func (k TriggerKind) Valid() bool { return slices.Contains(TriggerKinds, k) }

// ValidForWorkflow reports whether k is a kind a workflow may declare a trigger for.
func (k TriggerKind) ValidForWorkflow() bool { return slices.Contains(WorkflowTriggerKinds, k) }

// Trigger is one entry in a workflow's trigger set. An event trigger fires on a
// matching event name (EventPattern, optionally ending in a "*" wildcard) with
// an optional CEL filter (If); a cron trigger fires on a schedule (CronExpr,
// which may carry a leading "TZ="/"CRON_TZ=" timezone prefix).
type Trigger struct {
	Kind         TriggerKind
	EventPattern string
	If           string
	CronExpr     string
	// NextFireAt is the registry's freshly-computed first fire time for a cron
	// trigger; the store keeps the existing cursor instead when the expression is
	// unchanged across re-registration. Zero for event triggers.
	NextFireAt time.Time
	// LastFiredAt is the scheduled time of the tick ClaimCronTick last fired for this
	// trigger. A re-registration carries it over: the expression's own when unchanged,
	// else the workflow's latest, so changing the expression never resets the guard on
	// the minimum schedule interval. Nil for an event trigger, and for a cron trigger that
	// has never fired.
	LastFiredAt *time.Time
}

// IsWildcard reports whether an event pattern ends in the single trailing "*"
// wildcard. The pattern "order.*" matches any event whose name starts with the
// prefix before the "*".
func (t Trigger) IsWildcard() bool {
	return t.Kind == TriggerEvent && strings.HasSuffix(t.EventPattern, "*")
}

// MatchesEvent reports whether an inbound event name matches this event
// trigger's pattern (exact, or trailing-"*" prefix). The CEL If filter is a
// separate gate evaluated by the caller; matching only covers the name.
func (t Trigger) MatchesEvent(eventName string) bool {
	if t.Kind != TriggerEvent {
		return false
	}
	if t.IsWildcard() {
		return strings.HasPrefix(eventName, strings.TrimSuffix(t.EventPattern, "*"))
	}
	return eventName == t.EventPattern
}

// TriggerWorkflowInput is Controller.TriggerWorkflow's argument: an admin-facing,
// off-schedule firing of one workflow, addressed by (namespace, app, workflow) rather
// than by event name.
type TriggerWorkflowInput struct {
	NamespaceID string
	App         string
	Workflow    string
	// EventName overrides ctx.event.name; empty defaults to Workflow (see
	// ResolveManualEventName). Label only - it never causes an event to fire or fan out.
	EventName string
	// Input becomes ctx.event.data; nil defaults to an empty JSON object.
	Input    json.RawMessage
	DedupeID string
	Runner   string
	// Session threads the run into a conversation (Run.Session); empty falls back to
	// the run's own id.
	Session string
	Tags    map[string]string
	// Start delays the run and bounds when it may still begin.
	Start RunStart
	// Reserved is set only by the embedder's own start paths; a run of a reserved app is
	// refused without it.
	Reserved bool
	// Kind is the run's origin; empty is manual. A schedule's runs are cron runs.
	Kind TriggerKind
}

// ResolveManualEventName is the manual-trigger default for ctx.event.name: the
// caller's override when given, else the workflow's own name - the same convention
// replaceTriggers already uses for a workflow with no declared trigger.
func ResolveManualEventName(workflow, override string) string {
	if override != "" {
		return override
	}
	return workflow
}
