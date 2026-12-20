import type {
  EventSource,
  JsonValue,
  MissedFirePolicy,
  RunFailureCode,
  RunLogLevel,
  RunPauseReason,
  RunStatus,
  RunTriggerKind,
  ScheduleOverlapPolicy,
  StepKind,
  StepStatus,
  TokenStatus,
  TRANSITION_KIND,
  TransitionKind,
  WORKFLOW_BULK_CANCEL_FILTER_FIELDS,
  WORKFLOW_BULK_REPLAY_FILTER_FIELDS,
  WorkflowRunnerKind,
  WorkflowSettingKind,
} from "../constants";

export type {
  EventSource,
  MissedFirePolicy,
  RunPauseReason,
  RunStatus,
  ScheduleOverlapPolicy,
  StepKind,
  StepStatus,
  TokenStatus,
  TransitionKind,
  WorkflowRunnerKind,
  WorkflowSettingKind,
};

export type Tags = Readonly<Record<string, string>>;

/** One entry of a workflow's step manifest: how a step is named and shown. */
export interface StepManifestEntry {
  readonly name: string;
  readonly description?: string;
  readonly hidden?: boolean;
}

export interface SendEventInput {
  readonly name: string;
  readonly app?: string;
  readonly data?: unknown;
  readonly dedupeId?: string;
  readonly tags?: Tags;
}

export interface SendEventResult {
  readonly runId?: string;
  readonly woke: number;
  readonly skipped?: boolean;
  readonly dropped?: boolean;
  readonly debounced?: boolean;
  readonly batched?: boolean;
  readonly deduped?: boolean;
  readonly suspended?: boolean;
}

export interface RunError {
  readonly message: string;
  readonly code?: RunFailureCode;
}

/** Why and since when a run is paused. */
export interface RunPausedBy {
  readonly reason: RunPauseReason;
  readonly since: string;
}

export interface Run {
  readonly id: string;
  readonly workflowName: string;
  readonly app: string;
  readonly status: RunStatus;
  readonly input?: unknown;
  readonly result?: unknown;
  readonly error?: RunError;
  readonly errorCount: number;
  readonly attempt: number;
  readonly triggerKind: RunTriggerKind;
  readonly currentStepName?: string;
  /** Present only while the run is paused. */
  readonly pausedBy?: RunPausedBy;
  readonly eventName?: string;
  readonly eventId?: string;
  readonly replayOf?: string;
  readonly executedBy?: string;
  readonly stepCount: number;
  readonly currentStepIndex: number;
  readonly startedAt: string;
  readonly endedAt?: string;
  readonly durationMs?: number;
  readonly tags?: Tags;
  readonly buildId?: string;
  readonly startedBuildId?: string;
}

export interface Step {
  readonly name: string;
  readonly index: number;
  readonly attempt: number;
  readonly status: StepStatus;
  /** Absent on a step recorded before kinds were. */
  readonly kind?: StepKind;
  readonly input?: unknown;
  readonly output?: unknown;
  readonly error?: RunError;
  readonly willRetry?: boolean;
  readonly nextAttemptAt?: string;
  readonly startedAt?: string;
  readonly endedAt?: string;
  readonly durationMs?: number;
  readonly buildId?: string;
}

/** One line a run's worker logged (`GET /runs/{id}/logs`); `scope` is the step that logged it, or `@root`. */
export interface RunLog {
  readonly seq: number;
  readonly ts: string;
  readonly level: RunLogLevel;
  readonly message: string;
  readonly fields?: Readonly<Record<string, unknown>>;
  readonly scope: string;
  readonly attempt: number;
}

/** What one received event did for one workflow it matched. */
export interface EventTriggered {
  readonly workflow: string;
  readonly app?: string;
  readonly runId?: string;
  readonly skipped?: boolean;
  readonly dropped?: boolean;
  readonly debounced?: boolean;
  readonly batched?: boolean;
  readonly deduped?: boolean;
}

/** An event the engine received (`GET /events`, `GET /events/{id}`). */
export interface ReceivedEvent {
  readonly id: string;
  readonly name: string;
  readonly app?: string;
  readonly runner?: string;
  readonly source: EventSource;
  readonly data?: unknown;
  readonly receivedAt: string;
  /** Waiting runs it woke. */
  readonly woke: number;
  readonly triggered: readonly EventTriggered[];
}

/** RFC 3339 instants: `since` included, `until` excluded. */
export interface ListEventsOptions extends PageOptions {
  readonly name?: string;
  readonly app?: string;
  readonly source?: EventSource;
  readonly since?: string;
  readonly until?: string;
}

export interface RunStatusFrame {
  readonly kind: typeof TRANSITION_KIND.runStatus;
  readonly seq: number;
  readonly ts: string;
  readonly runId: string;
  readonly status: RunStatus;
  readonly currentStepName?: string;
  readonly attempt?: number;
}

export interface StepStatusFrame {
  readonly kind: typeof TRANSITION_KIND.stepStatus;
  readonly seq: number;
  readonly ts: string;
  readonly runId: string;
  readonly name: string;
  readonly status: StepStatus;
  readonly attempt: number;
  readonly index?: number;
  readonly error?: RunError;
}

export type TransitionFrame = RunStatusFrame | StepStatusFrame;

export interface RunFilter {
  readonly app?: string;
  readonly workflow?: string;
  readonly status?: RunStatus;
  readonly runType?: RunTriggerKind;
  readonly eventId?: string;
  readonly since?: string;
  readonly until?: string;
  readonly buildId?: string;
  readonly tags?: Tags;
}

/** What a bulk cancel selects runs by; any other run filter is refused with `workflow_bulk_filter_unsupported`. */
export type BulkCancelFilter = Pick<
  RunFilter,
  (typeof WORKFLOW_BULK_CANCEL_FILTER_FIELDS)[number]
>;

/** What a bulk replay selects runs by: no tags. */
export type BulkReplayFilter = Pick<
  RunFilter,
  (typeof WORKFLOW_BULK_REPLAY_FILTER_FIELDS)[number]
>;

export interface ListRunsOptions extends RunFilter {
  readonly limit?: number;
  readonly cursor?: string;
}

export interface RunsPage {
  readonly runs: readonly Run[];
  readonly nextCursor: string | null;
}

export interface BulkCancelResult {
  readonly matched: number;
  readonly cancelled: number;
  readonly skipped: number;
  readonly failed: number;
  readonly capped: boolean;
}

export interface BulkReplayResult {
  readonly matched: number;
  readonly replayed: number;
  readonly skipped: number;
  readonly failed: number;
  readonly capped: boolean;
}

export interface WatchTransitionsOptions {
  readonly kinds?: readonly TransitionKind[];
  readonly since?: string;
  readonly app?: string;
  readonly workflow?: string;
  readonly status?: RunStatus;
  readonly signal?: AbortSignal;
}

export interface RunTimelineOptions {
  /** The last `seq` read: the timeline resumes after it; from the start when left out. */
  readonly from?: number;
  readonly signal?: AbortSignal;
}

/** `POST /workflows/{app}/{name}/runs`: every field may be left out. */
export interface StartRunOptions {
  readonly input?: unknown;
  /** RFC 3339: the run waits until then. */
  readonly startAfter?: string;
  readonly ttlSeconds?: number;
  readonly tags?: Tags;
  /** A second start with the same id answers the first run. */
  readonly dedupeId?: string;
}

export interface ReplayOptions {
  readonly fromStep?: string;
  readonly input?: unknown;
}

/** A bulk replay forks each run with its own input, whole or from `fromStep`. */
export interface BulkReplayOptions {
  readonly fromStep?: string;
}

export interface ScheduleInput {
  readonly workflow: { readonly app: string; readonly name: string };
  readonly cron: string;
  readonly timezone?: string;
  readonly overlap?: ScheduleOverlapPolicy;
  readonly missedFire?: MissedFirePolicy;
  readonly catchUpWindowSeconds?: number;
  readonly externalId?: string;
  readonly input?: unknown;
  /** Absent on create is live; absent on update keeps the pause. */
  readonly paused?: boolean;
}

export interface Schedule extends ScheduleInput {
  readonly id: string;
  readonly timezone: string;
  readonly overlap: ScheduleOverlapPolicy;
  readonly missedFire: MissedFirePolicy;
  readonly paused: boolean;
  readonly nextFireAt: string;
  readonly lastFiredAt: string | null;
}

export interface CronPreviewInput {
  readonly cron: string;
  /** An IANA time zone; `UTC` when left out. */
  readonly timezone?: string;
  /** How many fire times, 1 to 10; 5 when left out. */
  readonly count?: number;
}

export interface Token {
  readonly id: string;
  readonly status: TokenStatus;
  readonly expiresAt: string;
  readonly runId: string | null;
  readonly completedAt: string | null;
  readonly data?: unknown;
}

export interface TokenCreateInput {
  readonly timeoutSeconds: number;
  readonly data?: unknown;
  /** The run the token is for; left out, a token made in workflow code names that code's run; `null` names none. */
  readonly runId?: string | null;
}

export interface CreatedToken extends Token {
  readonly callbackUrl: string;
}

export interface Page<T> {
  readonly data: readonly T[];
  readonly nextCursor: string | null;
}

export interface PageOptions {
  readonly limit?: number;
  readonly cursor?: string;
}

/** A worker connected to the engine now (`GET /runners`). */
export interface Runner {
  readonly app: string;
  readonly kind: WorkflowRunnerKind;
  readonly buildId: string;
  readonly sdk: string;
  /** When the worker's socket connected; absent when another server process holds it. */
  readonly connectedAt?: string;
  /** Passes sent to it and not yet answered. */
  readonly inFlight: number;
  readonly draining: boolean;
}

/** The workflow limits in force (`GET /limits`), by setting kind. */
export type WorkflowLimits = Readonly<Record<WorkflowSettingKind, number>>;

/** What four limits measure now, each named for its limit without `max`. */
export interface WorkflowCounts {
  readonly queuedRuns: number;
  readonly concurrentRuns: number;
  readonly schedules: number;
  readonly connections: number;
}

/** `GET /limits`: the limits in force and what they measure now. */
export interface WorkflowLimitsAnswer {
  readonly limits: WorkflowLimits;
  readonly counts: WorkflowCounts;
}

/** A trigger a worker registered: an event, with its optional `if` condition, or a cron. */
export interface RegisteredTrigger {
  readonly event?: string;
  readonly if?: string;
  readonly cron?: string;
  readonly runOnStart?: boolean;
}

/** A workflow the workers registered (`GET /workflows`, `GET /workflows/{app}/{name}`). */
export interface RegisteredWorkflow {
  readonly app: string;
  readonly name: string;
  /** JSON Schema of the input, `null` when the workflow declares none. */
  readonly inputSchema: JsonValue;
  readonly triggers: readonly RegisteredTrigger[];
  /** Builds of the app with a worker connected now. */
  readonly liveBuilds: readonly string[];
}
