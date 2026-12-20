import type {
  ApprovalInput,
  Duration,
  PollOptions,
  RunWorkflowInput,
  Step,
  StepAssertions,
  WaitForEventOptions,
  Webhook,
} from "../define/workflow";
import { PollTimeoutError } from "../errors";
import { OPCODE, type OpcodeFields, type StepMemo } from "../protocol/wire";
import { durationMs } from "./duration";
import { createLogScope, type LogScope } from "./log-scope";
import { createStepMemos, replayed, type StepMemos } from "./step-memos";

export { replayed } from "./step-memos";

/** What a worker extension builds extra step members on: the same stored step and child run `step.run` and `step.runWorkflow` use. */
export interface StepPrimitives {
  readonly runId: string;
  /** Runs `body` once as the step `id`; `fields` adds what the step reports to its opcode, sent as given. */
  stored<T>(
    id: string,
    body: (stepName: string) => T | Promise<T>,
    fields?: (data: T) => OpcodeFields,
  ): Promise<T>;
  /** Starts a workflow as a child run of this one, its result the child's. */
  child<T>(id: string, input: RunWorkflowInput): Promise<T>;
}

function runOf(memos: StepMemos): Step["run"] {
  function run<T>(id: string, fn: () => T | Promise<T>): Promise<T>;
  function run<I, T>(
    id: string,
    input: I,
    fn: (input: I) => T | Promise<T>,
  ): Promise<T>;
  function run(
    id: string,
    inputOrFn: unknown,
    fn?: (input: unknown) => unknown,
  ): Promise<unknown> {
    if (typeof inputOrFn === "function" && fn === undefined) {
      return memos.runBody(id, undefined, () => inputOrFn());
    }
    if (fn === undefined) throw new TypeError("step.run needs a function");
    return memos.runBody(id, inputOrFn, () => fn(inputOrFn));
  }
  return run;
}

function childRunOf(memos: StepMemos) {
  return async <T>(id: string, input: RunWorkflowInput): Promise<T> => {
    const data = await memos.park(id, OPCODE.runWorkflow, {
      childName: input.workflow,
      childData: input.data,
      childApp: input.app,
    });
    return replayed<T>(data);
  };
}

function sleepOf(memos: StepMemos) {
  return async (id: string, duration: Duration): Promise<void> => {
    await memos.park(id, OPCODE.sleep, { sleepMs: durationMs(duration) });
  };
}

/** Sub-steps `<id>:probe:N` and `<id>:gap:N`, the names earlier releases recorded. */
function pollOf(memos: StepMemos): Step["poll"] {
  const sleep = sleepOf(memos);
  return async <T>(
    id: string,
    probe: () => Promise<T | null | undefined> | T | null | undefined,
    options: PollOptions<T>,
  ): Promise<T> => {
    const everyMs = durationMs(options.every);
    const isReady = options.until ?? (() => true);
    const attempts = Math.max(
      1,
      Math.ceil(durationMs(options.timeout) / everyMs),
    );
    for (let attempt = 0; attempt < attempts; attempt += 1) {
      const found = await memos.runBody(
        `${id}:probe:${attempt}`,
        undefined,
        probe,
      );
      const isFound = found !== null && found !== undefined;
      if (isFound && isReady(found)) return found;
      await sleep(`${id}:gap:${attempt}`, everyMs);
    }
    throw new PollTimeoutError(
      `poll "${id}" not ready within ${String(options.timeout)}`,
    );
  };
}

function waitsOf(memos: StepMemos) {
  return {
    waitForEvent: async <T>(id: string, options: WaitForEventOptions) => {
      const data = await memos.park(id, OPCODE.waitForEvent, {
        eventName: options.event,
        timeoutMs: durationMs(options.timeout),
        eventIf: options.if,
      });
      return replayed<T | null>(data);
    },
    approval: async <T>(id: string, input: ApprovalInput) => {
      const data = await memos.park(id, OPCODE.approval, {
        tool: input.tool,
        data: input.data,
        summary: input.summary,
        timeoutMs:
          input.timeout === undefined ? undefined : durationMs(input.timeout),
      });
      return replayed<T>(data);
    },
  };
}

function stepOf(memos: StepMemos): Step {
  const { waitForEvent, approval } = waitsOf(memos);
  return {
    run: runOf(memos),
    skip: async (id, reason) => {
      await memos.park(id, OPCODE.skip, { data: reason });
    },
    poll: pollOf(memos),
    sleep: sleepOf(memos),
    sleepUntil: async (id, at) => {
      await memos.park(id, OPCODE.sleepUntil, {
        sleepUntilMs: new Date(at).getTime(),
      });
    },
    waitForEvent,
    runWorkflow: childRunOf(memos),
    emit: async (id, input) => {
      await memos.park(id, OPCODE.emit, {
        eventName: input.name,
        data: input.data,
        dedupeId: input.dedupeId,
        targetApp: input.app,
      });
    },
    approval,
  };
}

function webhookOf(memos: StepMemos): Webhook {
  return {
    send: async (id, input) => {
      await memos.park(id, OPCODE.webhook, {
        webhookEndpointId: input.endpointId,
        webhookType: input.type,
        webhookUrl: input.url,
        data: input.data,
      });
    },
  };
}

function assertOf(memos: StepMemos): StepAssertions {
  return {
    usedStep: async (name) => memos.hasMemo(name),
    sequence: async (names) => names.every((name) => memos.hasMemo(name)),
    equals: async (actual, expected) =>
      JSON.stringify(actual) === JSON.stringify(expected),
  };
}

/** One pass's step calls against the memo map: hits resolve, misses record one opcode each, in call order. */
export function createStepProxy(
  memos: Readonly<Record<string, StepMemo>>,
  logScope: LogScope = createLogScope(),
  runId = "",
) {
  const recorded = createStepMemos(memos, logScope);
  const primitives: StepPrimitives = {
    runId,
    stored: (id, body, fields) => recorded.runBody(id, undefined, body, fields),
    child: childRunOf(recorded),
  };
  return {
    step: stepOf(recorded),
    webhook: webhookOf(recorded),
    assert: assertOf(recorded),
    primitives,
    opcodes: recorded.opcodes,
    isRunning: recorded.isRunning,
    activity: recorded.activity,
  };
}

export type StepProxy = ReturnType<typeof createStepProxy>;
