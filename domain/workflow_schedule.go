package domain

import (
	"encoding/json"
	"errors"
	"time"
)

// ScheduleOverlap is SCHEDULE_OVERLAP_POLICIES: what a tick does while the schedule's
// previous run is still active.
type ScheduleOverlap string

const (
	ScheduleOverlapSkip          ScheduleOverlap = "skip"
	ScheduleOverlapCancelRunning ScheduleOverlap = "cancel_running"
	ScheduleOverlapAllowAll      ScheduleOverlap = "allow_all"
)

var ScheduleOverlaps = []ScheduleOverlap{ScheduleOverlapSkip, ScheduleOverlapCancelRunning, ScheduleOverlapAllowAll}

func (o ScheduleOverlap) Valid() bool { return validEnum(o, ScheduleOverlaps) }

// MissedFire is MISSED_FIRE_POLICIES: what a schedule does with ticks the engine was
// down for.
type MissedFire string

const (
	MissedFireOnce MissedFire = "fire_once"
	MissedFireSkip MissedFire = "skip"
)

var MissedFires = []MissedFire{MissedFireOnce, MissedFireSkip}

func (m MissedFire) Valid() bool { return validEnum(m, MissedFires) }

// The catch-up window bounds.
const (
	DefaultCatchUpWindow = time.Hour
	MaxCatchUpWindow     = 24 * time.Hour
	MaxScheduleIDLength  = 128
	MaxExternalIDLength  = 128
)

// ScheduleTagKey is the run tag naming the schedule that started a run, which the
// overlap policy reads back.
const ScheduleTagKey = "duraton.schedule"

// WorkflowSchedule is an imperative schedule a namespace creates through the API, beside
// the cron triggers a worker declares in code.
type WorkflowSchedule struct {
	ID            string
	NamespaceID   string
	App           string
	Workflow      string
	ExternalID    string
	Cron          string
	Timezone      string
	Overlap       ScheduleOverlap
	MissedFire    MissedFire
	CatchUpWindow time.Duration
	Input         json.RawMessage
	Paused        bool
	NextFireAt    time.Time
	LastFiredAt   *time.Time
	CreatedAt     time.Time
	UpdatedAt     time.Time
}

var (
	ErrScheduleNotFound        = errors.New("schedule not found")
	ErrScheduleExternalIDTaken = errors.New("a schedule with this external id already exists")
	ErrScheduleLimitReached    = errors.New("the namespace holds its most schedules")
)

// TokenStatus is TOKEN_STATUSES.
type TokenStatus string

const (
	TokenWaiting   TokenStatus = "waiting"
	TokenCompleted TokenStatus = "completed"
	TokenTimedOut  TokenStatus = "timed_out"
	TokenCancelled TokenStatus = "cancelled"
)

var TokenStatuses = []TokenStatus{TokenWaiting, TokenCompleted, TokenTimedOut, TokenCancelled}

func (s TokenStatus) Valid() bool { return validEnum(s, TokenStatuses) }

// TokenCompletedEvent is the reserved event a completed token sends; a run waits on it
// with `event.data.tokenId == "<id>"`.
const TokenCompletedEvent = "workflows/token.completed"

// WaitToken is a token a run waits on until someone completes it or it times out. Only
// the SHA-256 of its secret is kept.
type WaitToken struct {
	ID          string
	NamespaceID string
	RunID       *string
	Status      TokenStatus
	SecretHash  [32]byte
	ExpiresAt   time.Time
	CompletedAt *time.Time
	Data        json.RawMessage
	CreatedAt   time.Time
}

// TokenWaitOutcome is TOKEN_WAIT_OUTCOMES: how a run's wait on a token ends.
type TokenWaitOutcome string

const (
	TokenWaitCompleted TokenWaitOutcome = "completed"
	TokenWaitTimeout   TokenWaitOutcome = "timeout"
)

var TokenWaitOutcomes = []TokenWaitOutcome{TokenWaitCompleted, TokenWaitTimeout}

var (
	ErrTokenNotFound   = errors.New("token not found")
	ErrTokenNotWaiting = errors.New("the token is no longer waiting")
)

// UsageMeter is the engine's share of USAGE_METERS.
type UsageMeter string

const (
	UsageMeterRuns   UsageMeter = "workflows.runs"
	UsageMeterSteps  UsageMeter = "workflows.steps"
	UsageMeterEvents UsageMeter = "workflows.events"
	// UsageMeterStateByteHours counts an hour's peak sampled journal bytes (bytes x 1 hour).
	UsageMeterStateByteHours UsageMeter = "workflows.state_byte_hours"
	// UsageMeterWebhookDeliveries counts delivery attempts that sent a request.
	UsageMeterWebhookDeliveries UsageMeter = "webhooks.deliveries"
	// UsageMeterWebhookEgressBytes counts the request body bytes of those attempts.
	UsageMeterWebhookEgressBytes UsageMeter = "webhooks.egress_bytes"
)

// WebhookUsageMeters are the meters counted per delivery attempt, held to
// webhookUsageMeters in the shared closed-sets file.
var WebhookUsageMeters = []UsageMeter{UsageMeterWebhookDeliveries, UsageMeterWebhookEgressBytes}

// UsageMeters is every meter the engine counts, held to usageMeters then
// webhookUsageMeters in the shared closed-sets file: the embedder's usage sweep drops
// a meter it does not know.
var UsageMeters = []UsageMeter{
	UsageMeterRuns, UsageMeterSteps, UsageMeterEvents, UsageMeterStateByteHours,
	UsageMeterWebhookDeliveries, UsageMeterWebhookEgressBytes,
}

// UsageMaxAge is USAGE_MAX_AGE_SECONDS, held to the shared closed-sets file: the control
// plane's usage ledger refuses a row whose hour is older, so a counter past it can never
// be billed and is purged.
const UsageMaxAge = 35 * 24 * time.Hour

// UsageCount is one closed hour of one meter in one namespace.
type UsageCount struct {
	NamespaceID string
	Hour        time.Time
	Meter       UsageMeter
	Count       int64
}

// UsageKey orders usage counts for paging: hour, then namespace, then meter.
type UsageKey struct {
	Hour        time.Time
	NamespaceID string
	Meter       UsageMeter
}

// RunFailureCode is RUN_FAILURE_CODES: why a run failed, on Run.error.code.
type RunFailureCode string

const (
	RunFailureStepFailed            RunFailureCode = "step_failed"
	RunFailureStepNonRetriable      RunFailureCode = "step_non_retriable"
	RunFailureStepTimeout           RunFailureCode = "step_timeout"
	RunFailureNoWorker              RunFailureCode = "no_worker"
	RunFailureWorkflowNotRegistered RunFailureCode = "workflow_not_registered"
	RunFailureStepLimitExceeded     RunFailureCode = "step_limit_exceeded"
	RunFailureOutputTooLarge        RunFailureCode = "output_too_large"
	RunFailureStateTooLarge         RunFailureCode = "state_too_large"
	RunFailureRunDurationExceeded   RunFailureCode = "run_duration_exceeded"
	RunFailureStepKindUnavailable   RunFailureCode = "step_kind_unavailable"
	RunFailureProtocolViolation     RunFailureCode = "protocol_violation"
	RunFailureInternal              RunFailureCode = "internal"
)

// RunFailureCodes is every RunFailureCode in RUN_FAILURE_CODES order, held to
// conformance/run-failure-codes.json.
var RunFailureCodes = []RunFailureCode{
	RunFailureStepFailed,
	RunFailureStepNonRetriable,
	RunFailureStepTimeout,
	RunFailureNoWorker,
	RunFailureWorkflowNotRegistered,
	RunFailureStepLimitExceeded,
	RunFailureOutputTooLarge,
	RunFailureStateTooLarge,
	RunFailureRunDurationExceeded,
	RunFailureStepKindUnavailable,
	RunFailureProtocolViolation,
	RunFailureInternal,
}

// RunStart is when a run may begin and the latest it may still begin.
type RunStart struct {
	After     time.Time
	ExpiresAt *time.Time
}

// ErrPayloadTooLarge is event data or run input above the namespace's limit.
var ErrPayloadTooLarge = errors.New("event data above the namespace's limit")
