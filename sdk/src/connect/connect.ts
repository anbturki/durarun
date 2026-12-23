import {
  API_KEY_HEADER,
  CONNECT_CLOSE_REASON,
  type ConnectCloseReason,
} from "../constants";
import type { AnyWorkflowDefinition, Step } from "../define/workflow";
import { ConnectRefusedError, IncompatibleProtocolError } from "../errors";
import {
  CONNECT_PATH_SEGMENT,
  CONNECT_SUBPROTOCOL,
  type Envelope,
  type InvokeRequest,
  isEnvelope,
  isInvokeRequest,
  isObjectRecord,
  MAX_PROTOCOL_VERSION,
  MESSAGE_TYPE,
  MIN_PROTOCOL_VERSION,
  PASS_STATUS,
} from "../protocol/wire";
import {
  executePass,
  type Middleware,
  type PassResult,
} from "../runtime/execute";
import {
  PLAIN_WORKER,
  type WorkerExtension,
} from "../runtime/worker-extension";
import { registerPayloadOf } from "./register";

export interface ConnectOptions<TWorkflow = AnyWorkflowDefinition> {
  /** The engine's `/workflows/v1` base. */
  readonly url: string;
  /** The key the engine gave this worker, sent as `apikey`. */
  readonly apiKey: string;
  readonly app: string;
  readonly workflows: readonly TWorkflow[];
  /** The build this process runs; else the engine derives one from the manifest. */
  readonly buildId?: string;
  readonly maxConcurrency?: number;
  /** How long `close()` waits for passes in flight before closing anyway. */
  readonly drainTimeoutMs?: number;
  readonly middleware?: Middleware;
  readonly runner?: string;
  readonly pingMs?: number;
  /** Extra upgrade headers; `apikey` is always the key's. */
  readonly headers?: Readonly<Record<string, string>>;
  readonly reconnect?: ReconnectOptions;
}

/** How a dropped connection is dialled again: exponential backoff with full jitter. */
export interface ReconnectOptions {
  /** The first delay's ceiling; default 500 ms. */
  readonly initialDelayMs?: number;
  /** The ceiling no delay passes; default 30 s. */
  readonly maxDelayMs?: number;
  /** A connection that said hello and stayed up this long starts the backoff over; default 30 s. */
  readonly stableAfterMs?: number;
}

export interface ConnectHandle {
  /** Settles once the engine has the registration. */
  readonly ready: Promise<void>;
  /** Settles once the worker stops after `close()`; rejects with `ConnectRefusedError` or `IncompatibleProtocolError` when the server refuses it for good, and it stops dialling. */
  readonly closed: Promise<void>;
  /** Drains: no new passes, the ones in flight finish, then a normal closure. */
  close(): void;
}

const NORMAL_CLOSURE = 1000;
const PROTOCOL_ERROR = 1002;
/** RFC 6455 section 7.4.1: every refusal the server means for good closes with it. */
const POLICY_VIOLATION = 1008;
const DEFAULT_DRAIN_TIMEOUT_MS = 30_000;
const DEFAULT_PING_MS = 25_000;
const DEFAULT_RECONNECT = {
  initialDelayMs: 500,
  maxDelayMs: 30_000,
  stableAfterMs: 30_000,
} as const satisfies Required<ReconnectOptions>;
/** `register_invalid: buildId`: the reason, then what it is about. */
const CLOSE_DETAIL_SEPARATOR = ":";

/** Refusals a new connection with the same key and registration meets again. `workflows_not_enabled` is not one: the engine sends it while a namespace is not made yet, so the worker redials with backoff. */
const TERMINAL_CLOSE_REASONS: readonly ConnectCloseReason[] = [
  CONNECT_CLOSE_REASON.apiKeyRevoked,
  CONNECT_CLOSE_REASON.registerInvalid,
  CONNECT_CLOSE_REASON.flowControlInvalid,
];

function refusalOf(code: number, reason: string): ConnectRefusedError | null {
  if (code !== POLICY_VIOLATION) return null;
  const named = reason.split(CLOSE_DETAIL_SEPARATOR)[0]?.trim();
  const terminal = TERMINAL_CLOSE_REASONS.find((known) => known === named);
  return terminal === undefined
    ? null
    : new ConnectRefusedError(terminal, reason);
}

/** `http(s)://host/workflows/v1` becomes `ws(s)://host/workflows/v1/connect`. */
function connectUrlOf(base: string): string {
  const url = new URL(base);
  url.protocol = url.protocol.replace(/^http/, "ws");
  url.pathname = `${url.pathname.replace(/\/$/, "")}/${CONNECT_PATH_SEGMENT}`;
  return url.toString();
}

function versionRangeOf(payload: unknown): readonly [number, number] {
  if (!isObjectRecord(payload)) return [1, 1];
  const low = payload.minProtocolVersion ?? payload.protocolVersion ?? 1;
  const high = payload.maxProtocolVersion ?? low;
  const isNumbers = typeof low === "number" && typeof high === "number";
  return isNumbers ? [low, high] : [1, 1];
}

function speaksOurs(range: readonly [number, number]): boolean {
  const low = Math.max(MIN_PROTOCOL_VERSION, range[0]);
  const high = Math.min(MAX_PROTOCOL_VERSION, range[1]);
  return high >= low;
}

/** A frame that is not JSON is dropped like one that is not an envelope: a listener that throws would end the process. */
function envelopeOf(data: unknown): Envelope | null {
  let parsed: unknown;
  try {
    parsed = JSON.parse(String(data));
  } catch {
    return null;
  }
  return isEnvelope(parsed) ? parsed : null;
}

interface Settlement {
  readonly promise: Promise<void>;
  resolve(): void;
  reject(error: Error): void;
}

function settlementOf(): Settlement {
  let resolve = () => {};
  let reject: (error: Error) => void = () => {};
  const promise = new Promise<void>((done, fail) => {
    resolve = done;
    reject = fail;
  });
  return { promise, resolve, reject };
}

interface Worker {
  readonly options: ConnectOptions<unknown>;
  readonly pass: (request: InvokeRequest) => Promise<PassResult>;
  readonly register: unknown;
  readonly reconnect: Required<ReconnectOptions>;
  readonly random: () => number;
  readonly ready: Settlement;
  readonly closed: Settlement;
  socket: WebSocket | null;
  closing: boolean;
  inFlight: number;
  attempt: number;
  helloAt: number | null;
  ping: ReturnType<typeof setInterval> | undefined;
  redial: ReturnType<typeof setTimeout> | undefined;
}

function reconnectOf(asked: ReconnectOptions | undefined) {
  return {
    initialDelayMs: asked?.initialDelayMs ?? DEFAULT_RECONNECT.initialDelayMs,
    maxDelayMs: asked?.maxDelayMs ?? DEFAULT_RECONNECT.maxDelayMs,
    stableAfterMs: asked?.stableAfterMs ?? DEFAULT_RECONNECT.stableAfterMs,
  };
}

function send(worker: Worker, envelope: Envelope): void {
  worker.socket?.send(JSON.stringify(envelope));
}

/** Stops for good: no new dial, and both promises carry `error`. */
function stop(worker: Worker, error: Error): void {
  worker.closing = true;
  clearInterval(worker.ping);
  worker.ready.reject(error);
  worker.closed.reject(error);
}

/** Full jitter: a random wait up to the doubled ceiling. */
function nextDelayMs(worker: Worker): number {
  const ceiling = Math.min(
    worker.reconnect.maxDelayMs,
    worker.reconnect.initialDelayMs * 2 ** worker.attempt,
  );
  worker.attempt += 1;
  return worker.random() * ceiling;
}

function closeIfDrained(worker: Worker): void {
  if (worker.closing && worker.inFlight === 0) {
    worker.socket?.close(NORMAL_CLOSURE);
  }
}

function resultFrame(id: string | undefined, payload: PassResult): string {
  return JSON.stringify({ type: MESSAGE_TYPE.result, id, payload });
}

/** Answers the pass as failed when middleware throws or a result is not JSON: nothing awaits this, so an error would end the process. */
async function answerOf(
  worker: Worker,
  id: string | undefined,
  request: InvokeRequest,
): Promise<string> {
  try {
    return resultFrame(id, await worker.pass(request));
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    return resultFrame(id, {
      status: PASS_STATUS.failed,
      body: { error: message },
    });
  }
}

/** The answer goes to the connection that asked. Once that is gone it is dropped, and the engine asks again. */
async function servePass(
  worker: Worker,
  asker: WebSocket,
  envelope: Envelope,
): Promise<void> {
  if (!isInvokeRequest(envelope.payload) || worker.closing) return;
  worker.inFlight += 1;
  const answer = await answerOf(worker, envelope.id, envelope.payload);
  if (asker.readyState === WebSocket.OPEN) asker.send(answer);
  worker.inFlight -= 1;
  closeIfDrained(worker);
}

function onHello(worker: Worker, payload: unknown): void {
  const engineRange = versionRangeOf(payload);
  if (!speaksOurs(engineRange)) {
    const ours = [MIN_PROTOCOL_VERSION, MAX_PROTOCOL_VERSION] as const;
    stop(worker, new IncompatibleProtocolError(engineRange, ours));
    worker.socket?.close(PROTOCOL_ERROR);
    return;
  }
  send(worker, { type: MESSAGE_TYPE.register, payload: worker.register });
  worker.helloAt = performance.now();
  clearInterval(worker.ping);
  worker.ping = setInterval(
    () => send(worker, { type: MESSAGE_TYPE.ping }),
    worker.options.pingMs ?? DEFAULT_PING_MS,
  );
  worker.ready.resolve();
}

function onMessage(worker: Worker, from: WebSocket, data: unknown): void {
  const parsed = envelopeOf(data);
  if (parsed === null) return;
  if (parsed.type === MESSAGE_TYPE.hello) onHello(worker, parsed.payload);
  if (parsed.type === MESSAGE_TYPE.invoke) void servePass(worker, from, parsed);
}

function dial(worker: Worker): void {
  const { options } = worker;
  const opened = new WebSocket(connectUrlOf(options.url), {
    protocols: [CONNECT_SUBPROTOCOL],
    headers: { ...options.headers, [API_KEY_HEADER]: options.apiKey },
  });
  worker.socket = opened;
  opened.addEventListener("message", (event) =>
    onMessage(worker, opened, event.data),
  );
  opened.addEventListener("close", (event) =>
    onClose(worker, event.code, event.reason),
  );
}

function onClose(worker: Worker, code: number, reason: string): void {
  clearInterval(worker.ping);
  const upFor =
    worker.helloAt === null ? 0 : performance.now() - worker.helloAt;
  worker.helloAt = null;
  if (worker.closing) {
    worker.closed.resolve();
    return;
  }
  const refusal = refusalOf(code, reason);
  if (refusal !== null) {
    stop(worker, refusal);
    return;
  }
  if (upFor >= worker.reconnect.stableAfterMs) worker.attempt = 0;
  worker.redial = setTimeout(() => dial(worker), nextDelayMs(worker));
}

function drain(worker: Worker): void {
  if (worker.closing) return;
  worker.closing = true;
  clearInterval(worker.ping);
  clearTimeout(worker.redial);
  const current = worker.socket;
  if (current === null || current.readyState === WebSocket.CLOSED) {
    worker.closed.resolve();
    return;
  }
  if (current.readyState !== WebSocket.OPEN) {
    current.close(NORMAL_CLOSURE);
    return;
  }
  send(worker, { type: MESSAGE_TYPE.drain });
  setTimeout(
    () => worker.socket?.close(NORMAL_CLOSURE),
    worker.options.drainTimeoutMs ?? DEFAULT_DRAIN_TIMEOUT_MS,
  );
  closeIfDrained(worker);
}

/**
 * Dials the engine and serves passes for `workflows` until closed;
 * reconnects with backoff and registers again on every connection.
 */
export function connect(options: ConnectOptions): ConnectHandle {
  return openConnection(options, PLAIN_WORKER, Math.random);
}

/** `connect` with the steps and registration fields `extension` adds. */
export function connectWith<
  TStep extends Step,
  TWorkflow extends AnyWorkflowDefinition<TStep>,
>(
  options: ConnectOptions<TWorkflow>,
  extension: WorkerExtension<TStep, TWorkflow>,
): ConnectHandle {
  return openConnection(options, extension, Math.random);
}

/** `connectWith` with the jitter's random source given. */
export function openConnection<
  TStep extends Step,
  TWorkflow extends AnyWorkflowDefinition<TStep>,
>(
  options: ConnectOptions<TWorkflow>,
  extension: WorkerExtension<TStep, TWorkflow>,
  random: () => number,
): ConnectHandle {
  const workflows = new Map(options.workflows.map((w) => [w.name, w]));
  const middleware = options.middleware ?? {};
  const worker: Worker = {
    options,
    pass: (request) => executePass(workflows, request, middleware, extension),
    register: registerPayloadOf(options, extension),
    reconnect: reconnectOf(options.reconnect),
    random,
    ready: settlementOf(),
    closed: settlementOf(),
    socket: null,
    closing: false,
    inFlight: 0,
    attempt: 0,
    helloAt: null,
    ping: undefined,
    redial: undefined,
  };
  /** A worker that only awaits `ready` must not end on an unhandled rejection. */
  worker.closed.promise.catch(() => {});
  dial(worker);
  return {
    ready: worker.ready.promise,
    closed: worker.closed.promise,
    close: () => drain(worker),
  };
}
