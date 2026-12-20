package domain

import (
	"encoding/json"
	"time"
)

// FlowControl fields are opt-in: nil means off, zero-value is a no-op.
type FlowControl struct {
	Concurrency *Concurrency `json:"concurrency,omitempty"`
	Throttle    *Rate        `json:"throttle,omitempty"`
	RateLimit   *Rate        `json:"rateLimit,omitempty"`
	Debounce    *Debounce    `json:"debounce,omitempty"`
	Batch       *Batch       `json:"batch,omitempty"`
	Priority    *Priority    `json:"priority,omitempty"`
	Singleton   *Singleton   `json:"singleton,omitempty"`
	Idempotency *Idempotency `json:"idempotency,omitempty"`
}

// DefaultDedupeWindow is the dedupe retention used when none is configured: the
// fixed window for event dedupe and the default Period for workflow idempotency.
const DefaultDedupeWindow = 24 * time.Hour

// Idempotency suppresses a second run of the workflow for the same derived Key
// within Period. An empty Key scopes it to the whole workflow (one run per Period
// regardless of event data).
type Idempotency struct {
	Key    string        `json:"key,omitempty"`
	Period time.Duration `json:"period"`
}

// Concurrency - a sleeping/waiting run releases its lease and does not consume a slot.
type Concurrency struct {
	Limit int    `json:"limit"`
	Key   string `json:"key,omitempty"`
}

type Rate struct {
	Limit int           `json:"limit"`
	Per   time.Duration `json:"per"`
	Key   string        `json:"key,omitempty"`
}

// Debounce - sliding window: only the last event's data survives.
type Debounce struct {
	Period time.Duration `json:"period"`
	Key    string        `json:"key,omitempty"`
}

type Batch struct {
	MaxSize int           `json:"maxSize"`
	Timeout time.Duration `json:"timeout"`
	Key     string        `json:"key,omitempty"`
}

type Priority struct {
	Shift time.Duration `json:"shift"`
}

const (
	SingletonSkip   = "skip"
	SingletonCancel = "cancel"
)

type Singleton struct {
	Key  string `json:"key,omitempty"`
	Mode string `json:"mode,omitempty"`
}

type DebouncePending struct {
	Workflow    string
	Key         string
	NamespaceID string
	App         string
	Runner      string
	Input       json.RawMessage
	FireAt      time.Time
}

type BatchItem struct {
	ID          string
	Workflow    string
	Key         string
	NamespaceID string
	App         string
	Runner      string
	Input       json.RawMessage
}

type BatchGroup struct {
	Workflow    string
	Key         string
	NamespaceID string
	App         string
	Runner      string
	Count       int
	OldestAt    time.Time
}

// DebounceBacklog is a namespace's pending debounce state for one workflow. A debounce
// buffer is a sliding window (one row per Key), so Pending counts the distinct Key
// scopes currently waiting and NextFireAt is the earliest of them.
type DebounceBacklog struct {
	Workflow   string
	App        string
	Pending    int
	NextFireAt time.Time
}

// BatchBacklog is a namespace's pending batch state for one workflow. A batch scope
// accumulates events until it fills or times out, so Buffered is the total events
// held across the workflow's scopes and OldestAt is the earliest still waiting.
type BatchBacklog struct {
	Workflow string
	App      string
	Buffered int
	OldestAt time.Time
}

// NamespaceConcurrency is a namespace's live concurrency ceiling and its current draw:
// Limit is the cap (0 = unlimited) and InUse is the runs holding a live lease right now.
// A claim is refused while InUse has reached a non-zero Limit.
type NamespaceConcurrency struct {
	Limit int
	InUse int
}
