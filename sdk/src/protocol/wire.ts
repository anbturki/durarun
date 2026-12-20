import { createHash } from "node:crypto";
import { PROTOCOL_VERSION_HEADER, type RunLogLevel } from "../constants";

/** `duraton.connect.v0`, the worker connection protocol. */
export const CONNECT_SUBPROTOCOL = "duraton.connect.v0";
export const CONNECT_PATH_SEGMENT = "connect";
/** The protocol body version this SDK speaks, low and high (section 5). */
export const MIN_PROTOCOL_VERSION = 1;
export const MAX_PROTOCOL_VERSION = 1;
/** The header that carries the negotiated body version on an HTTP invoke. */
export { PROTOCOL_VERSION_HEADER };
/** Each side's inbound frame limit (section 2.2). */
export const MAX_FRAME_BYTES = 1 << 20;

/** The message types, plus `runner.drain`. */
export const MESSAGE_TYPE = {
  hello: "hello",
  register: "runner.register",
  drain: "runner.drain",
  invoke: "invoke",
  result: "invoke.result",
  ping: "ping",
  pong: "pong",
} as const;

/** The opcodes (section 6.2). */
export const OPCODE = {
  stepRun: "StepRun",
  skip: "Skip",
  sleep: "Sleep",
  sleepUntil: "SleepUntil",
  waitForEvent: "WaitForEvent",
  runWorkflow: "RunWorkflow",
  emit: "Emit",
  webhook: "Webhook",
  approval: "Approval",
} as const;
export type Opcode = (typeof OPCODE)[keyof typeof OPCODE];

/** HTTP-style pass outcomes (section 3.4). */
export const PASS_STATUS = {
  done: 200,
  discovered: 206,
  badRequest: 400,
  failed: 500,
} as const;

export interface Envelope {
  readonly type: string;
  readonly id?: string;
  readonly payload?: unknown;
}

export interface WireError {
  readonly message: string;
  readonly stack?: string;
}

export interface StepMemo {
  readonly data?: unknown;
  readonly error?: WireError;
  readonly pending?: boolean;
}

export interface RunCtx {
  readonly runId: string;
  readonly workflow?: string;
  readonly attempt: number;
  readonly app: string;
  readonly runner?: string;
  readonly onFailure?: boolean;
  readonly error?: WireError;
  readonly sourceRunId?: string;
  /** The run's causal nesting as the engine counts it; absent for a run nothing started. */
  readonly depth?: number;
}

export interface InvokeRequest {
  readonly event: { readonly name: string; readonly data: unknown };
  readonly steps: Readonly<Record<string, StepMemo>>;
  readonly ctx: RunCtx;
}

/** Fields a step extension adds to its opcode, sent as given and never read by the SDK. */
export type OpcodeFields = Readonly<Record<string, unknown>>;

/** One opcode a pass discovered; op-specific fields beside the common ones. */
export interface WireOpcode {
  readonly op: Opcode;
  readonly id: string;
  readonly name: string;
  readonly [field: string]: unknown;
}

/** The scope of a line logged outside any `step.run` (section 3.4). */
export const ROOT_LOG_SCOPE = "@root";

export interface LogLine {
  readonly level: RunLogLevel;
  readonly message: string;
  readonly fields?: Readonly<Record<string, unknown>>;
  readonly scope: string;
  readonly index: number;
  readonly tsMs?: number;
}

/** The cross-language memo key: lowercase hex SHA-256 of the UTF-8 step name (section 6.1). */
export function hashStepId(name: string): string {
  return createHash("sha256").update(name, "utf8").digest("hex");
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

export function isEnvelope(value: unknown): value is Envelope {
  return isObject(value) && typeof value.type === "string";
}

/** The structural guard of section 3.3: a malformed invoke is dropped, never fatal. */
export function isInvokeRequest(value: unknown): value is InvokeRequest {
  return (
    isObject(value) &&
    isObject(value.event) &&
    isObject(value.steps) &&
    isObject(value.ctx) &&
    typeof value.ctx.runId === "string"
  );
}

export function isObjectRecord(
  value: unknown,
): value is Record<string, unknown> {
  return isObject(value);
}
