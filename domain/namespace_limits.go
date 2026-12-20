package domain

import (
	"errors"
	"time"
)

// SuspendReason is why a namespace refuses new top-level runs (WORKFLOW_SUSPEND_REASONS).
type SuspendReason string

const (
	SuspendReasonDisabled SuspendReason = "disabled"
	SuspendReasonDeleted  SuspendReason = "deleted"
)

func (r SuspendReason) Valid() bool { return validEnum(r, installedCatalog().SuspendReasons) }

// NamespaceLimits are a namespace's resolved workflow limits, pushed by the embedder
// and enforced by the engine.
type NamespaceLimits struct {
	MaxStepsPerRun    int
	MaxConcurrentRuns int
	MaxQueuedRuns     int
	MaxSchedules      int
	// MinScheduleInterval is the shortest gap its schedules and cron triggers may fire at;
	// zero (a namespace pushed before the limit existed) reads as DefaultMinScheduleInterval.
	MinScheduleInterval  time.Duration
	MaxConnections       int
	MaxStepOutputBytes   int
	MaxRunStateBytes     int
	MaxEventPayloadBytes int
	MaxEventsPerSend     int
	MaxRunDuration       time.Duration
	MaxSleep             time.Duration
	Retention            time.Duration
	// TransitionLookback bounds how far back a transition stream may resume.
	TransitionLookback time.Duration
}

// NamespaceSpec is the desired state PUT /internal/workflows/v1/namespaces/:ns carries:
// the namespace id (the embedder's tenant id) and its limits at a version.
type NamespaceSpec struct {
	ID            string
	Limits        NamespaceLimits
	LimitsVersion int64
}

// NamespaceCounts is what three of a namespace's limits measure now:
// QueuedRuns runs not started and not claimed (maxQueuedRuns), ConcurrentRuns runs holding a
// live lease (maxConcurrentRuns, the count a claim checks), Schedules its schedules
// (maxSchedules). Connections (maxConnections) lives in the connect listener's memory.
type NamespaceCounts struct {
	QueuedRuns     int
	ConcurrentRuns int
	Schedules      int
}

// ErrQueuedRunLimitReached refuses a start while the namespace holds its maxQueuedRuns.
var ErrQueuedRunLimitReached = errors.New("the namespace holds its most queued runs")
