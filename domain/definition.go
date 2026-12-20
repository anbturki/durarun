package domain

import (
	"encoding/json"
	"time"
)

// WorkflowDefinition is a registered workflow: its identity plus per-workflow
// retry policy. Steps are still discovered dynamically at replay time (the runner
// emits them); Steps here is an optional advisory manifest for rendering only, never
// a constraint on what executes.
type WorkflowDefinition struct {
	Name         string
	NamespaceID  string
	App          string
	Triggers     []Trigger
	Retry        RetryPolicy
	Flow         FlowControl
	OnFailure    bool
	RegisteredAt time.Time
	UpdatedAt    time.Time
	// Schedules is the read-side view of the workflow's cron triggers (expression
	// + next fire time), populated by the list/get queries. Nil for event-only
	// workflows; the registration path uses Triggers, not this.
	Schedules []Schedule
	// Steps is the optional advisory step manifest (declaration order). Nil for a
	// workflow that declared none, in which case behaviour is unchanged. It is never
	// matched against executed steps by the engine; the run view diffs the two.
	Steps []StepManifest
	// Tools is the optional advisory tool manifest, the same shape of promise as Steps:
	// never a constraint on what a run's agent actually calls.
	Tools []ToolManifest
	// Agents is the optional advisory agent manifest, the same shape of promise again:
	// what bounds each agent loop this workflow runs, never a constraint on it.
	Agents []AgentManifest
}

// StepManifest is one declared step: Name is the id an executed step is matched to,
// Description an optional label, Hidden excludes it from the customer-facing view.
type StepManifest struct {
	Name        string
	Description string
	Hidden      bool
}

// ToolManifest is one declared tool or MCP server. Source distinguishes the two
// ("declared" vs "mcpServer"); an "mcpServer" entry carries only Name and Source, since
// its tools are discovered at run time. InputSchema, OutputSchema, Annotations and
// Approval are opaque - the engine stores and re-emits them, never parses them.
//
// Tagged (unlike StepManifest) because this struct is itself marshaled into the tools
// storage column: a RawMessage field with no omitempty tag marshals a nil value to the
// literal `null` rather than omitting it, which would round-trip back as a 4-byte
// "null" RawMessage instead of staying nil - silently defeating "an mcpServer entry
// carries no schema fields".
type ToolManifest struct {
	Name             string          `json:"name"`
	Description      string          `json:"description,omitempty"`
	InputSchema      json.RawMessage `json:"inputSchema,omitempty"`
	OutputSchema     json.RawMessage `json:"outputSchema,omitempty"`
	Annotations      json.RawMessage `json:"annotations,omitempty"`
	RequiresApproval bool            `json:"requiresApproval,omitempty"`
	Approval         json.RawMessage `json:"approval,omitempty"`
	Integration      string          `json:"integration,omitempty"`
	AgentID          string          `json:"agentId,omitempty"`
	Source           string          `json:"source"`
}

// AgentManifest is one declared agent loop: what bounds it, not what it says. ID is the
// loop's step id, which is also the AgentID a ToolManifest entry carries, so the tools
// belonging to an agent are recoverable without repeating their declarations here.
//
// Approval, Output, Context and StopWhen are opaque - stored and re-emitted, never
// parsed. Tagged for the same reason ToolManifest is: this struct is marshaled into the
// agents storage column, and an untagged RawMessage would round-trip nil as a literal
// `null`.
//
// There is deliberately no prompt or instructions field: prompt text never enters the
// durable record.
type AgentManifest struct {
	ID            string          `json:"id"`
	Model         string          `json:"model,omitempty"`
	Provider      string          `json:"provider,omitempty"`
	KeySource     string          `json:"keySource,omitempty"`
	Credential    string          `json:"credential,omitempty"`
	Strategy      string          `json:"strategy,omitempty"`
	MaxIterations int             `json:"maxIterations,omitempty"`
	MaxApprovals  *int            `json:"maxApprovals,omitempty"`
	MaxTokens     *int            `json:"maxTokens,omitempty"`
	Temperature   *float64        `json:"temperature,omitempty"`
	Approval      json.RawMessage `json:"approval,omitempty"`
	Output        json.RawMessage `json:"output,omitempty"`
	Context       json.RawMessage `json:"context,omitempty"`
	StopWhen      json.RawMessage `json:"stopWhen,omitempty"`
	Tools         []string        `json:"tools,omitempty"`
	McpServers    []string        `json:"mcpServers,omitempty"`
	Guardrails    []string        `json:"guardrails,omitempty"`
}

// Schedule is a cron trigger's read-side projection: the expression, its next
// computed fire time, and its observability fields (see IsScheduleStale).
type Schedule struct {
	Cron       string
	NextFireAt time.Time
	// LastFiredAt is when the sweep last claimed a tick for this schedule; nil if it
	// has never fired.
	LastFiredAt *time.Time
	// IsStale reports whether the cadence implies more than StaleAfterMissedTicks
	// ticks have passed since LastFiredAt (or since registration, if never fired)
	// without a claim - the signal that the sweep itself has stopped, not that a
	// tick found nothing to do (skip-and-forward already covers that silently).
	IsStale bool
}
