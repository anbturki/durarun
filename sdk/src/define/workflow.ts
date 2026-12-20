import type { StepManifestEntry } from "../client/types";
import type { TOKEN_WAIT_OUTCOME } from "../constants";

/** A duration: integer milliseconds, or `<n>ms|s|m|h|d` such as `"30m"`. */
export type Duration = number | `${number}${"ms" | "s" | "m" | "h" | "d"}`;

export interface EventTrigger {
  readonly event: string;
  /** A CEL filter on the event, such as `event.data.orgId == "org_1"`. */
  readonly if?: string;
}

export interface CronTrigger {
  /** Five or six fields, optionally prefixed `TZ=<Area/City> `. */
  readonly cron: string;
  readonly runOnStart?: boolean;
}

export type Trigger = EventTrigger | CronTrigger;

export const RETRY_BACKOFF = {
  exponential: "exponential",
  fixed: "fixed",
} as const;
export type RetryBackoff = (typeof RETRY_BACKOFF)[keyof typeof RETRY_BACKOFF];

export interface RetryConfig {
  readonly maxAttempts: number;
  readonly backoff?: RetryBackoff;
  readonly initialDelayMs?: number;
  readonly maxDelayMs?: number;
}

export const SINGLETON_MODE = { skip: "skip", cancel: "cancel" } as const;
export type SingletonMode =
  (typeof SINGLETON_MODE)[keyof typeof SINGLETON_MODE];

/** A key names an event data field: runs share a limit per value of it. */
export interface FlowControl {
  readonly concurrency?: { readonly limit: number; readonly key?: string };
  readonly throttle?: {
    readonly limit: number;
    readonly perMs: number;
    readonly key?: string;
  };
  readonly rateLimit?: {
    readonly limit: number;
    readonly perMs: number;
    readonly key?: string;
  };
  readonly debounce?: { readonly periodMs: number; readonly key?: string };
  readonly batch?: {
    readonly maxSize: number;
    readonly timeoutMs: number;
    readonly key?: string;
  };
  readonly priority?: { readonly shiftMs: number };
  readonly singleton?: { readonly key?: string; readonly mode?: SingletonMode };
  readonly idempotency?: { readonly key?: string; readonly periodMs?: number };
}

/** What a step's handler may log: a message and named fields. */
export interface Logger {
  (message: string, fields?: Readonly<Record<string, unknown>>): void;
  debug(message: string, fields?: Readonly<Record<string, unknown>>): void;
  info(message: string, fields?: Readonly<Record<string, unknown>>): void;
  warn(message: string, fields?: Readonly<Record<string, unknown>>): void;
  error(message: string, fields?: Readonly<Record<string, unknown>>): void;
}

export interface WaitForEventOptions {
  readonly event: string;
  readonly timeout: Duration;
  readonly if?: string;
}

export interface WaitForTokenOptions {
  readonly timeout: Duration;
}

/** How a wait on a token ended; a timeout is an answer, not an error. */
export type TokenWaitResult<T> =
  | { readonly ok: true; readonly data: T | null }
  | { readonly ok: false; readonly reason: typeof TOKEN_WAIT_OUTCOME.timeout };

export interface PollOptions<T = unknown> {
  readonly every: Duration;
  readonly timeout: Duration;
  /** Readiness of a non-null probe value; without it any non-null value is ready. */
  readonly until?: (value: T) => boolean;
}

export interface EmitInput {
  readonly name: string;
  readonly data?: unknown;
  readonly dedupeId?: string;
  readonly app?: string;
}

export interface RunWorkflowInput {
  readonly workflow: string;
  readonly data?: unknown;
  readonly app?: string;
}

export interface ApprovalInput {
  readonly tool: string;
  readonly data?: unknown;
  readonly summary?: string;
  readonly timeout?: Duration;
}

export interface Step {
  run<T>(id: string, fn: () => T | Promise<T>): Promise<T>;
  run<I, T>(id: string, input: I, fn: (input: I) => T | Promise<T>): Promise<T>;
  skip(id: string, reason?: string): Promise<void>;
  /** Throws `PollTimeoutError` when no check was ready within `timeout`. */
  poll<T>(
    id: string,
    probe: () => Promise<T | null | undefined> | T | null | undefined,
    options: PollOptions<T>,
  ): Promise<T>;
  sleep(id: string, duration: Duration): Promise<void>;
  sleepUntil(id: string, at: Date | string | number): Promise<void>;
  waitForEvent<T>(id: string, options: WaitForEventOptions): Promise<T | null>;
  runWorkflow<T>(id: string, input: RunWorkflowInput): Promise<T>;
  emit(id: string, input: EmitInput): Promise<void>;
  approval<T>(id: string, input: ApprovalInput): Promise<T>;
}

/** A send to one of the engine's webhook endpoints, signed with its secret; `type` defaults to `custom`. */
export interface WebhookEndpointSend {
  readonly endpointId: string;
  readonly type?: string;
  readonly data?: unknown;
  readonly url?: never;
}

/** A send of `data` as the body to a URL, unsigned. */
export interface WebhookUrlSend {
  readonly url: string;
  readonly data?: unknown;
  readonly endpointId?: never;
  readonly type?: never;
}

export type WebhookSendInput = WebhookEndpointSend | WebhookUrlSend;

export interface Webhook {
  send(id: string, input: WebhookSendInput): Promise<void>;
}

export interface StepAssertions {
  usedStep(name: string): Promise<boolean>;
  sequence(names: readonly string[]): Promise<boolean>;
  equals(actual: unknown, expected: unknown): Promise<boolean>;
}

/** What a handler is given; `TStep` is `Step` plus what a worker extension adds. */
export interface StepContext<TData = unknown, TStep extends Step = Step> {
  readonly event: { readonly name: string; readonly data: TData };
  readonly step: TStep;
  readonly webhook: Webhook;
  readonly log: Logger;
  score(name: string, value: number): Promise<void>;
  readonly assert: StepAssertions;
  readonly runId: string;
  readonly attempt: number;
  readonly app: string;
  readonly runner: string;
  /** How many runs started this one in a chain (`step.runWorkflow`, `step.emit`, a run event), 0 for a run nothing else started; counted by the engine, never by the caller; absent reads as 0. */
  readonly depth?: number;
}

export interface FailureContext<TData = unknown, TStep extends Step = Step>
  extends StepContext<TData, TStep> {
  readonly error?: { readonly message: string; readonly stack?: string };
  readonly sourceRunId?: string;
}

export interface WorkflowDefinition<
  TData = unknown,
  TResult = unknown,
  TStep extends Step = Step,
> extends FlowControl {
  readonly name: string;
  readonly triggers?: readonly Trigger[];
  readonly retry?: RetryConfig;
  readonly steps?: readonly StepManifestEntry[];
  readonly handler: (context: StepContext<TData, TStep>) => Promise<TResult>;
  readonly onFailure?: (
    context: FailureContext<TData, TStep>,
  ) => Promise<unknown>;
}

/**
 * Any workflow, whatever its event data: what `connect` registers. The
 * handlers are methods, so a definition typed for its own event data is
 * assignable (method parameters compare bivariantly, TypeScript handbook,
 * `strictFunctionTypes`): the event data is the caller's claim.
 */
export interface AnyWorkflowDefinition<TStep extends Step = Step>
  extends FlowControl {
  readonly name: string;
  readonly triggers?: readonly Trigger[];
  readonly retry?: RetryConfig;
  readonly steps?: readonly StepManifestEntry[];
  handler(context: StepContext<unknown, TStep>): Promise<unknown>;
  onFailure?(context: FailureContext<unknown, TStep>): Promise<unknown>;
}

export function defineWorkflow<TData = unknown, TResult = unknown>(
  definition: WorkflowDefinition<TData, TResult>,
): WorkflowDefinition<TData, TResult> {
  return definition;
}
