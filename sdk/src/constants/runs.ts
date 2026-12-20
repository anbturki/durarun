/** How the engine reaches the code a run executes: a worker dialled in, a worker's URL, or a runner the install adds (`hosted`). */
export const WORKFLOW_RUNNER_KINDS = ["connect", "serve", "hosted"] as const;
export type WorkflowRunnerKind = (typeof WORKFLOW_RUNNER_KINDS)[number];

export const WORKFLOW_RUNNER_KIND = {
  connect: "connect",
  serve: "serve",
  hosted: "hosted",
} as const satisfies { readonly [Kind in WorkflowRunnerKind]: Kind };

/** A run's status. */
export const RUN_STATUSES = [
  "queued",
  "running",
  "waiting",
  "paused",
  "needs_attention",
  "succeeded",
  "failed",
  "cancelled",
] as const;
export type RunStatus = (typeof RUN_STATUSES)[number];

export const RUN_STATUS = {
  queued: "queued",
  running: "running",
  waiting: "waiting",
  paused: "paused",
  needsAttention: "needs_attention",
  succeeded: "succeeded",
  failed: "failed",
  cancelled: "cancelled",
} as const satisfies { readonly [Key in string]: RunStatus };

export const TERMINAL_RUN_STATUSES = [
  RUN_STATUS.succeeded,
  RUN_STATUS.failed,
  RUN_STATUS.cancelled,
] as const;
export type TerminalRunStatus = (typeof TERMINAL_RUN_STATUSES)[number];

export const STEP_STATUSES = [
  "running",
  "waiting",
  "succeeded",
  "failed",
  "skipped",
  "cancelled",
] as const;
export type StepStatus = (typeof STEP_STATUSES)[number];

export const STEP_STATUS = {
  running: "running",
  waiting: "waiting",
  succeeded: "succeeded",
  failed: "failed",
  skipped: "skipped",
  cancelled: "cancelled",
} as const satisfies { readonly [Kind in StepStatus]: Kind };

/** What a step does, from the step tool that recorded it; a step recorded before kinds existed has none. */
export const STEP_KINDS = [
  "run",
  "sleep",
  "wait",
  "invoke",
  "emit",
  "webhook",
  "approval",
] as const;
export type StepKind = (typeof STEP_KINDS)[number];

export const STEP_KIND = {
  run: "run",
  sleep: "sleep",
  wait: "wait",
  invoke: "invoke",
  emit: "emit",
  webhook: "webhook",
  approval: "approval",
} as const satisfies { readonly [Kind in StepKind]: Kind };

/** Why a run is paused; a manual pause lifts only on a resume. */
export const RUN_PAUSE_REASONS = ["manual"] as const;
export type RunPauseReason = (typeof RUN_PAUSE_REASONS)[number];

export const RUN_PAUSE_REASON = {
  manual: "manual",
} as const satisfies { readonly [Kind in RunPauseReason]: Kind };

/** How an event reached the engine: the events API, a step's emit, or an inbound webhook. */
export const EVENT_SOURCES = ["api", "emit", "webhook"] as const;
export type EventSource = (typeof EVENT_SOURCES)[number];

export const EVENT_SOURCE = {
  api: "api",
  emit: "emit",
  webhook: "webhook",
} as const satisfies { readonly [Kind in EventSource]: Kind };

export const TRANSITION_KINDS = ["run_status", "step_status"] as const;
export type TransitionKind = (typeof TRANSITION_KINDS)[number];

export const TRANSITION_KIND = {
  runStatus: "run_status",
  stepStatus: "step_status",
} as const satisfies { readonly [Key in string]: TransitionKind };

/** `?kinds=` names one or more transition kinds joined by this. */
export const TRANSITION_KINDS_SEPARATOR = ",";

const TRANSITION_KIND_CHOICE = `(${TRANSITION_KINDS.join("|")})`;

/** What `?kinds=` takes: one or more of `TRANSITION_KINDS`, comma-joined. */
export const TRANSITION_KINDS_PATTERN = `^${TRANSITION_KIND_CHOICE}(${TRANSITION_KINDS_SEPARATOR}${TRANSITION_KIND_CHOICE})*$`;

/** What started a run, as the engine records it; the declared-trigger set stays `event` and `cron`. */
export const RUN_TRIGGER_KINDS = ["event", "cron", "manual"] as const;
export type RunTriggerKind = (typeof RUN_TRIGGER_KINDS)[number];

export const RUN_TRIGGER_KIND = {
  event: "event",
  cron: "cron",
  manual: "manual",
} as const satisfies { readonly [Kind in RunTriggerKind]: Kind };

/** Why a run failed, on `Run.error.code`. */
export const RUN_FAILURE_CODES = [
  "step_failed",
  "step_non_retriable",
  "step_timeout",
  "no_worker",
  "workflow_not_registered",
  "step_limit_exceeded",
  "output_too_large",
  "state_too_large",
  "run_duration_exceeded",
  "step_kind_unavailable",
  "protocol_violation",
  "internal",
] as const;
export type RunFailureCode = (typeof RUN_FAILURE_CODES)[number];

export const SCHEDULE_OVERLAP_POLICIES = [
  "skip",
  "cancel_running",
  "allow_all",
] as const;
export type ScheduleOverlapPolicy = (typeof SCHEDULE_OVERLAP_POLICIES)[number];

export const SCHEDULE_OVERLAP_POLICY = {
  skip: "skip",
  cancelRunning: "cancel_running",
  allowAll: "allow_all",
} as const satisfies { readonly [Key in string]: ScheduleOverlapPolicy };

export const MISSED_FIRE_POLICIES = ["fire_once", "skip"] as const;
export type MissedFirePolicy = (typeof MISSED_FIRE_POLICIES)[number];

export const MISSED_FIRE_POLICY = {
  fireOnce: "fire_once",
  skip: "skip",
} as const satisfies { readonly [Key in string]: MissedFirePolicy };

export const TOKEN_STATUSES = [
  "waiting",
  "completed",
  "timed_out",
  "cancelled",
] as const;
export type TokenStatus = (typeof TOKEN_STATUSES)[number];

export const TOKEN_STATUS = {
  waiting: "waiting",
  completed: "completed",
  timedOut: "timed_out",
  cancelled: "cancelled",
} as const satisfies { readonly [Key in string]: TokenStatus };

export const TOKEN_WAIT_OUTCOMES = ["completed", "timeout"] as const;
export type TokenWaitOutcome = (typeof TOKEN_WAIT_OUTCOMES)[number];

export const TOKEN_WAIT_OUTCOME = {
  completed: "completed",
  timeout: "timeout",
} as const satisfies { readonly [Key in string]: TokenWaitOutcome };

/** Why the engine closes a worker's socket (`register_invalid`: a bad `buildId` or `maxConcurrency`); close reasons, not HTTP codes. */
export const CONNECT_CLOSE_REASONS = [
  "flow_control_invalid",
  "connection_limit_reached",
  "workflows_not_enabled",
  "api_key_revoked",
  "register_invalid",
] as const;
export type ConnectCloseReason = (typeof CONNECT_CLOSE_REASONS)[number];

export const CONNECT_CLOSE_REASON = {
  flowControlInvalid: "flow_control_invalid",
  connectionLimitReached: "connection_limit_reached",
  workflowsNotEnabled: "workflows_not_enabled",
  apiKeyRevoked: "api_key_revoked",
  registerInvalid: "register_invalid",
} as const satisfies { readonly [Key in string]: ConnectCloseReason };

/** The engine's numeric workflow limits, by setting kind. */
export const WORKFLOW_SETTING_KINDS = [
  "workflows.max_steps_per_run",
  "workflows.max_step_output_bytes",
  "workflows.max_run_state_bytes",
  "workflows.max_event_payload_bytes",
  "workflows.max_events_per_send",
  "workflows.max_run_duration_days",
  "workflows.max_concurrent_runs",
  "workflows.max_queued_runs",
  "workflows.max_schedules",
  "workflows.min_schedule_interval_seconds",
  "workflows.max_connections",
  "workflows.retention_days",
  "workflows.deletion_grace_days",
  "workflows.transition_lookback_hours",
  "workflows.stream_max_seconds",
  "workflows.stream_keepalive_seconds",
] as const;
export type WorkflowSettingKind = (typeof WORKFLOW_SETTING_KINDS)[number];

export const WORKFLOW_SETTING_KIND = {
  maxStepsPerRun: "workflows.max_steps_per_run",
  maxStepOutputBytes: "workflows.max_step_output_bytes",
  maxRunStateBytes: "workflows.max_run_state_bytes",
  maxEventPayloadBytes: "workflows.max_event_payload_bytes",
  maxEventsPerSend: "workflows.max_events_per_send",
  maxRunDurationDays: "workflows.max_run_duration_days",
  maxConcurrentRuns: "workflows.max_concurrent_runs",
  maxQueuedRuns: "workflows.max_queued_runs",
  maxSchedules: "workflows.max_schedules",
  minScheduleIntervalSeconds: "workflows.min_schedule_interval_seconds",
  maxConnections: "workflows.max_connections",
  retentionDays: "workflows.retention_days",
  deletionGraceDays: "workflows.deletion_grace_days",
  transitionLookbackHours: "workflows.transition_lookback_hours",
  streamMaxSeconds: "workflows.stream_max_seconds",
  streamKeepaliveSeconds: "workflows.stream_keepalive_seconds",
} as const satisfies { readonly [Key in string]: WorkflowSettingKind };

export function isWorkflowSettingKind(
  kind: string,
): kind is WorkflowSettingKind {
  return WORKFLOW_SETTING_KINDS.some((setting) => setting === kind);
}

/** Every field a run list filters by (`GET /runs`). */
export const WORKFLOW_RUN_FILTER_FIELDS = [
  "app",
  "workflow",
  "status",
  "runType",
  "eventId",
  "since",
  "until",
  "buildId",
  "tags",
] as const;
export type WorkflowRunFilterField =
  (typeof WORKFLOW_RUN_FILTER_FIELDS)[number];

/** The run filter fields a bulk cancel selects runs by; any other is refused, never dropped. */
export const WORKFLOW_BULK_CANCEL_FILTER_FIELDS = [
  "app",
  "workflow",
  "status",
  "runType",
  "since",
  "tags",
] as const satisfies readonly WorkflowRunFilterField[];

/** The run filter fields a bulk replay selects runs by: no tags. */
export const WORKFLOW_BULK_REPLAY_FILTER_FIELDS = [
  "app",
  "workflow",
  "status",
  "runType",
  "since",
] as const satisfies readonly WorkflowRunFilterField[];
