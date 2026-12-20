import {
  INVOKE_REFUSAL,
  INVOKE_SIGNATURE_HEADER,
  type InvokeRefusal,
  SERVE_CHECK,
  type ServeCheck,
} from "../constants";
import type { AnyWorkflowDefinition, Step } from "../define/workflow";
import {
  hashStepId,
  type InvokeRequest,
  isInvokeRequest,
  MAX_FRAME_BYTES,
  MAX_PROTOCOL_VERSION,
  MIN_PROTOCOL_VERSION,
  PASS_STATUS,
  PROTOCOL_VERSION_HEADER,
} from "../protocol/wire";
import { executePass, type Middleware } from "../runtime/execute";
import {
  PLAIN_WORKER,
  type WorkerExtension,
} from "../runtime/worker-extension";
import type { Bytes, InvokeVerdict, InvokeVerifier } from "./invoke-signature";

export interface ServedWorkflowQuery {
  readonly namespaceId: string;
  readonly workflow: string;
  /** The engine's id of the run this pass belongs to, from the signed invoke. */
  readonly runId: string;
  /** What a step of this run already returned, by the name the workflow gives it; `undefined` before it ran. */
  readonly memoOf: (stepName: string) => unknown;
}

/** One refused invoke, for the host's own log: never answered to the caller. */
export interface RefusedInvoke {
  readonly namespaceId: string;
  readonly refusal: InvokeRefusal;
}

export interface ServeOptions<TWorkflow = AnyWorkflowDefinition> {
  /** The check of the engine's signature and its first use, a `createInvokeVerifier` over a per-namespace key resolver and a replay store. */
  readonly verifier: InvokeVerifier;
  /** Whether the invoke's app is one this host serves: `refused` is 401, `undecided` (or a throw) 503. */
  readonly isAppServed: (app: string) => ServeCheck | Promise<ServeCheck>;
  /** Whether the workflow is live for the namespace: `refused` is 401, `undecided` (or a throw) 503. */
  readonly isWorkflowLive: (
    query: ServedWorkflowQuery,
  ) => ServeCheck | Promise<ServeCheck>;
  /** The definition a live workflow runs. */
  readonly workflowOf: (
    query: ServedWorkflowQuery,
  ) => TWorkflow | undefined | Promise<TWorkflow | undefined>;
  readonly middleware?: Middleware;
  /** The largest invoke body read; past it the answer is 413 before any check. */
  readonly maxBodyBytes?: number;
  readonly onRefused?: (refused: RefusedInvoke) => void;
}

export type ServeHandler = (
  request: Request,
  namespaceId: string,
) => Promise<Response>;

/** Larger than any invoke the engine sends: its memos ride inside messages of at most `MAX_FRAME_BYTES`. */
const MAX_INVOKE_BODY_BYTES = MAX_FRAME_BYTES * 16;
const HTTP_METHOD_POST = "POST";
const STATUS_UNAUTHENTICATED = 401;
const STATUS_METHOD_NOT_ALLOWED = 405;
const STATUS_TOO_LARGE = 413;
const STATUS_INTERNAL = 500;
const STATUS_UNAVAILABLE = 503;
const JSON_HEADERS = { "content-type": "application/json" } as const;

function answer(status: number, body: unknown): Response {
  const headers = {
    ...JSON_HEADERS,
    [PROTOCOL_VERSION_HEADER]: String(MAX_PROTOCOL_VERSION),
  };
  return new Response(JSON.stringify(body), { status, headers });
}

const unauthenticated = () =>
  answer(STATUS_UNAUTHENTICATED, { error: "unauthenticated" });
const badRequest = () =>
  answer(PASS_STATUS.badRequest, { error: "bad request" });

function isVersionServed(header: string | null): boolean {
  if (header === null) return true;
  const version = Number(header);
  const isWhole = Number.isInteger(version);
  return (
    isWhole &&
    version >= MIN_PROTOCOL_VERSION &&
    version <= MAX_PROTOCOL_VERSION
  );
}

async function checked(
  check: () => ServeCheck | Promise<ServeCheck>,
): Promise<ServeCheck> {
  try {
    return await check();
  } catch {
    return SERVE_CHECK.undecided;
  }
}

function jsonOf(bytes: Bytes): unknown {
  try {
    return JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(bytes));
  } catch {
    return undefined;
  }
}

function joined(chunks: readonly Uint8Array[], size: number): Bytes {
  const body = new Uint8Array(size);
  let offset = 0;
  for (const chunk of chunks) {
    body.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return body;
}

/** The body read as it arrives, counted chunk by chunk: `null` as soon as it passes the cap, whatever `content-length` claimed. */
async function bodyOf(request: Request, cap: number): Promise<Bytes | null> {
  if (request.body === null) return new Uint8Array(0);
  const reader = request.body.getReader();
  const chunks: Uint8Array[] = [];
  let size = 0;
  for (;;) {
    const { done, value } = await reader.read();
    if (done) return joined(chunks, size);
    size += value.byteLength;
    if (size > cap) {
      await reader.cancel();
      return null;
    }
    chunks.push(value);
  }
}

function assertWired(options: ServeOptions<unknown>): void {
  const isWired =
    typeof options.verifier?.verify === "function" &&
    typeof options.isAppServed === "function" &&
    typeof options.isWorkflowLive === "function" &&
    typeof options.workflowOf === "function";
  if (!isWired) {
    throw new Error(
      "serve needs a verifier, both checks and a workflow lookup",
    );
  }
}

async function verdictOf(
  options: ServeOptions<unknown>,
  request: Request,
  namespaceId: string,
  body: Bytes,
): Promise<InvokeVerdict> {
  const signatureHeader = request.headers.get(INVOKE_SIGNATURE_HEADER);
  const verdict = await options.verifier
    .verify({ namespaceId, signatureHeader, body })
    .catch(() => null);
  return verdict ?? { ok: false, refusal: INVOKE_REFUSAL.signatureMismatch };
}

/** Refusals the engine should try again: nothing was decided against the invoke. */
const RETRIED_REFUSALS: readonly InvokeRefusal[] = [
  INVOKE_REFUSAL.replayStoreFull,
  INVOKE_REFUSAL.checkUnavailable,
];

function refusedAnswer(
  options: ServeOptions<unknown>,
  namespaceId: string,
  refusal: InvokeRefusal,
): Response {
  options.onRefused?.({ namespaceId, refusal });
  if (RETRIED_REFUSALS.includes(refusal)) {
    return answer(STATUS_UNAVAILABLE, { error: "unavailable" });
  }
  return unauthenticated();
}

function refusalOf(
  check: ServeCheck,
  refused: InvokeRefusal,
): InvokeRefusal | null {
  if (check === SERVE_CHECK.holds) return null;
  if (check === SERVE_CHECK.refused) return refused;
  return INVOKE_REFUSAL.checkUnavailable;
}

/** The app and the workflow come from the signed body alone; a definite no refuses, a check that cannot tell (or throws) is retried. */
async function admissionOf(
  options: ServeOptions<unknown>,
  invoke: InvokeRequest,
  query: ServedWorkflowQuery,
): Promise<InvokeRefusal | null> {
  const app = await checked(() => options.isAppServed(invoke.ctx.app));
  const appRefusal = refusalOf(app, INVOKE_REFUSAL.appRefused);
  if (appRefusal !== null) return appRefusal;
  const live = await checked(() => options.isWorkflowLive(query));
  return refusalOf(live, INVOKE_REFUSAL.workflowNotLive);
}

/** Runs one pass of the invoke's workflow with the steps `extension` adds; a lookup or pass that throws is a 500. */
type PassRunner = (
  invoke: InvokeRequest,
  query: ServedWorkflowQuery,
) => Promise<Response>;

function passRunnerOf<
  TStep extends Step,
  TWorkflow extends AnyWorkflowDefinition<TStep>,
>(
  options: ServeOptions<TWorkflow>,
  extensionOf: (namespaceId: string) => WorkerExtension<TStep, TWorkflow>,
): PassRunner {
  return async (invoke, query) => {
    try {
      const definition = await options.workflowOf(query);
      const workflows = new Map<string, TWorkflow>();
      if (definition !== undefined) workflows.set(query.workflow, definition);
      const pass = await executePass(
        workflows,
        invoke,
        options.middleware ?? {},
        extensionOf(query.namespaceId),
      );
      return answer(pass.status, pass.body);
    } catch {
      return answer(STATUS_INTERNAL, { error: "internal" });
    }
  };
}

function admittedOf(invoke: InvokeRequest, namespaceId: string) {
  const workflow = invoke.ctx.workflow ?? invoke.event.name;
  const memoOf = (stepName: string) => invoke.steps[hashStepId(stepName)]?.data;
  return { namespaceId, workflow, runId: invoke.ctx.runId, memoOf };
}

function handlerOf(
  options: ServeOptions<unknown>,
  runPass: PassRunner,
): ServeHandler {
  assertWired(options);
  const cap = options.maxBodyBytes ?? MAX_INVOKE_BODY_BYTES;
  return async (request, namespaceId) => {
    if (request.method !== HTTP_METHOD_POST) {
      return answer(STATUS_METHOD_NOT_ALLOWED, { error: "method not allowed" });
    }
    const body = await bodyOf(request, cap);
    if (body === null) return answer(STATUS_TOO_LARGE, { error: "too large" });
    const verdict = await verdictOf(options, request, namespaceId, body);
    if (!verdict.ok)
      return refusedAnswer(options, namespaceId, verdict.refusal);
    if (!isVersionServed(request.headers.get(PROTOCOL_VERSION_HEADER))) {
      return badRequest();
    }
    const invoke = jsonOf(body);
    if (!isInvokeRequest(invoke)) return badRequest();
    const query = admittedOf(invoke, namespaceId);
    const refusal = await admissionOf(options, invoke, query);
    if (refusal !== null) return refusedAnswer(options, namespaceId, refusal);
    return runPass(invoke, query);
  };
}

/** The server half of the engine's HTTP invoke: one POST per pass at `<url>/<namespaceId>`. Nothing runs before the size, the signature, its first use, the app and the live check all hold; a refusal says nothing of which failed. */
export function serve(options: ServeOptions): ServeHandler {
  return handlerOf(
    options,
    passRunnerOf(options, () => PLAIN_WORKER),
  );
}

/** `serve` with the steps `extensionOf` adds for the invoke's namespace. */
export function serveWith<
  TStep extends Step,
  TWorkflow extends AnyWorkflowDefinition<TStep>,
>(
  options: ServeOptions<TWorkflow>,
  extensionOf: (namespaceId: string) => WorkerExtension<TStep, TWorkflow>,
): ServeHandler {
  return handlerOf(options, passRunnerOf(options, extensionOf));
}
