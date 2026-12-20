import { RUN_LOG_LEVEL, type RunLogLevel } from "../constants";
import type {
  AnyWorkflowDefinition,
  Logger,
  Step,
  StepContext,
} from "../define/workflow";
import {
  type InvokeRequest,
  type LogLine,
  PASS_STATUS,
  type WireOpcode,
} from "../protocol/wire";
import { createLogScope, type LogScope } from "./log-scope";
import { runScope } from "./run-scope";
import { createStepProxy, type StepProxy } from "./step-proxy";
import type { WorkerExtension } from "./worker-extension";

/** What middleware sees of one pass. */
export interface InvokeInfo {
  readonly runId: string;
  readonly workflow: string;
  readonly attempt: number;
  readonly app: string;
  readonly event: { readonly name: string; readonly data: unknown };
}

export type PassOutcome =
  | { readonly ok: true; readonly data: unknown }
  | { readonly ok: false; readonly error: Error };

export interface Middleware {
  onInvoke?(info: InvokeInfo): unknown;
  onResult?(info: InvokeInfo, outcome: PassOutcome): unknown;
}

export interface PassResult {
  readonly status: number;
  readonly body: unknown;
}

/** Each line is numbered within its scope, in call order, so a replayed pass gives a line the number it had before. */
function loggerOf(lines: LogLine[], logScope: LogScope): Logger {
  const nextIndexByScope = new Map<string, number>();
  function line(level: RunLogLevel) {
    return (message: string, fields?: Readonly<Record<string, unknown>>) => {
      const scope = logScope.current();
      const index = nextIndexByScope.get(scope) ?? 0;
      nextIndexByScope.set(scope, index + 1);
      lines.push({ level, message, fields, scope, index });
    };
  }
  return Object.assign(line(RUN_LOG_LEVEL.info), {
    debug: line(RUN_LOG_LEVEL.debug),
    info: line(RUN_LOG_LEVEL.info),
    warn: line(RUN_LOG_LEVEL.warn),
    error: line(RUN_LOG_LEVEL.error),
  });
}

function contextOf<TStep extends Step>(
  request: InvokeRequest,
  proxy: StepProxy,
  step: TStep,
  log: Logger,
): StepContext<unknown, TStep> {
  return {
    event: request.event,
    step,
    webhook: proxy.webhook,
    log,
    score: async () => {},
    assert: proxy.assert,
    runId: request.ctx.runId,
    attempt: request.ctx.attempt,
    app: request.ctx.app,
    runner: request.ctx.runner ?? "",
    depth: request.ctx.depth ?? 0,
  };
}

function nextTurn(): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, 0));
}

type Settled = { readonly done: true; readonly outcome: PassOutcome } | null;

/** Runs the handler until it returns, throws, or blocks on steps the engine must carry out (protocol section 4). */
async function quiesce(
  work: Promise<unknown>,
  proxy: StepProxy,
): Promise<Settled> {
  const state: { settled: Settled } = { settled: null };
  work.then(
    (data) => {
      state.settled = { done: true, outcome: { ok: true, data } };
    },
    (error: unknown) => {
      const failure = error instanceof Error ? error : new Error(String(error));
      state.settled = { done: true, outcome: { ok: false, error: failure } };
    },
  );
  let seen = -1;
  while (state.settled === null) {
    await nextTurn();
    const isStill = !proxy.isRunning() && proxy.activity() === seen;
    if (isStill) break;
    seen = proxy.activity();
  }
  return state.settled;
}

function infoOf(request: InvokeRequest, workflow: string): InvokeInfo {
  return {
    runId: request.ctx.runId,
    workflow,
    attempt: request.ctx.attempt,
    app: request.ctx.app,
    event: request.event,
  };
}

/** One pass of one run: 200 done, 206 new opcodes, 400 unknown workflow, 500 the handler threw (protocol section 3.4). */
export async function executePass<
  TStep extends Step,
  TWorkflow extends AnyWorkflowDefinition<TStep>,
>(
  workflows: ReadonlyMap<string, TWorkflow>,
  request: InvokeRequest,
  middleware: Middleware,
  extension: WorkerExtension<TStep, TWorkflow>,
): Promise<PassResult> {
  const key = request.ctx.workflow ?? request.event.name;
  const workflow = workflows.get(key);
  if (!workflow) {
    return {
      status: PASS_STATUS.badRequest,
      body: { error: `unknown workflow: ${key}` },
    };
  }
  const info = infoOf(request, key);
  await middleware.onInvoke?.(info);
  const logs: LogLine[] = [];
  const logScope = createLogScope();
  const proxy = createStepProxy(request.steps, logScope, request.ctx.runId);
  const step = extension.step(proxy.step, proxy.primitives);
  const context = contextOf(request, proxy, step, loggerOf(logs, logScope));
  const work = runScope.enter(request.ctx.runId, () =>
    request.ctx.onFailure === true && workflow.onFailure !== undefined
      ? workflow.onFailure({
          ...context,
          error: request.ctx.error,
          sourceRunId: request.ctx.sourceRunId,
        })
      : workflow.handler(context),
  );
  const settled = await quiesce(work, proxy);
  if (settled === null) {
    const opcodes: WireOpcode[] = proxy.opcodes();
    return { status: PASS_STATUS.discovered, body: { opcodes, logs } };
  }
  await middleware.onResult?.(info, settled.outcome);
  if (settled.outcome.ok) {
    return {
      status: PASS_STATUS.done,
      body: { data: settled.outcome.data ?? null, logs },
    };
  }
  return {
    status: PASS_STATUS.failed,
    body: { error: settled.outcome.error.message, logs },
  };
}
