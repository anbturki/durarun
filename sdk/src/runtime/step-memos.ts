import { NonRetriableError, RetryAfterError } from "../errors";
import {
  hashStepId,
  OPCODE,
  type Opcode,
  type OpcodeFields,
  type StepMemo,
  type WireOpcode,
} from "../protocol/wire";
import type { LogScope } from "./log-scope";

/** A promise that never settles: a step the engine has not finished blocks this pass (protocol section 7.1). */
function blocked<T>(): Promise<T> {
  return new Promise<T>(() => {});
}

/**
 * A replayed result is what the step's body returned on an earlier pass, as
 * the engine stored it in JSON: the one place the SDK takes the caller's
 * type on trust, as any durable-execution SDK must. A copy, so a handler
 * cannot change the memo it was given.
 */
export function replayed<T>(data: unknown): T {
  return JSON.parse(JSON.stringify(data ?? null));
}

function errorOf(memo: StepMemo): Error {
  return new Error(memo.error?.message ?? "step failed");
}

/** The step a thrown error recorded: retriable unless the code said otherwise. */
function failedFields(error: unknown) {
  const message = error instanceof Error ? error.message : String(error);
  const retryAfterMs =
    error instanceof RetryAfterError ? error.retryAfterMs : undefined;
  return {
    error: { message },
    retriable: !(error instanceof NonRetriableError),
    retryAfterMs,
  };
}

const NO_FIELDS = (): OpcodeFields => ({});

interface MemoState {
  readonly memos: Readonly<Record<string, StepMemo>>;
  readonly logScope: LogScope;
  readonly seen: Map<string, number>;
  readonly slots: (WireOpcode | null)[];
  running: number;
  activity: number;
}

interface ResolvedStep {
  readonly name: string;
  readonly hashed: string;
  readonly memo: StepMemo | undefined;
}

/** Step names repeat as `id`, `id:1`, `id:2`, counted when called (protocol section 6.4). */
function resolve(state: MemoState, id: string): ResolvedStep {
  const repeats = state.seen.get(id) ?? 0;
  state.seen.set(id, repeats + 1);
  const name = repeats === 0 ? id : `${id}:${repeats}`;
  const hashed = hashStepId(name);
  return { name, hashed, memo: state.memos[hashed] };
}

/** A step the engine carries out (a timer, a wait, an emit): its memo's data on a hit. */
function park(
  state: MemoState,
  call: {
    readonly id: string;
    readonly op: Opcode;
    readonly fields: OpcodeFields;
  },
): Promise<unknown> {
  const { name, hashed, memo } = resolve(state, call.id);
  state.activity += 1;
  if (memo !== undefined && memo.pending !== true) {
    if (memo.error !== undefined) return Promise.reject(errorOf(memo));
    return Promise.resolve(memo.data);
  }
  if (memo === undefined) {
    state.slots.push({ op: call.op, id: hashed, name, ...call.fields });
    state.activity += 1;
  }
  return blocked();
}

interface BodyWork<T> {
  readonly input: unknown;
  readonly body: (name: string) => T | Promise<T>;
  readonly fields: (data: T) => OpcodeFields;
}

async function settle<T>(
  state: MemoState,
  slot: number,
  step: ResolvedStep,
  work: BodyWork<T>,
): Promise<void> {
  const common = {
    op: OPCODE.stepRun,
    id: step.hashed,
    name: step.name,
    input: work.input,
  };
  try {
    const data = await state.logScope.enter(step.name, () =>
      work.body(step.name),
    );
    state.slots[slot] = { ...common, data, ...work.fields(data) };
  } catch (error) {
    state.slots[slot] = { ...common, ...failedFields(error) };
  }
}

/** A step whose body runs here once, its result stored by the engine and replayed after. */
async function runBody<T>(
  state: MemoState,
  id: string,
  work: BodyWork<T>,
): Promise<T> {
  const step = resolve(state, id);
  state.activity += 1;
  if (step.memo !== undefined && step.memo.pending !== true) {
    if (step.memo.error !== undefined) throw errorOf(step.memo);
    return replayed<T>(step.memo.data);
  }
  if (step.memo !== undefined) return blocked();
  const slot = state.slots.length;
  state.slots.push(null);
  state.running += 1;
  try {
    await settle(state, slot, step, work);
  } finally {
    state.running -= 1;
    state.activity += 1;
  }
  return blocked();
}

/** One pass's step calls against the memo map: hits resolve, misses record one opcode each, in call order. */
export function createStepMemos(
  memos: Readonly<Record<string, StepMemo>>,
  logScope: LogScope,
) {
  const state: MemoState = {
    memos,
    logScope,
    seen: new Map(),
    slots: [],
    running: 0,
    activity: 0,
  };
  return {
    park: (id: string, op: Opcode, fields: OpcodeFields) =>
      park(state, { id, op, fields }),
    runBody: <T>(
      id: string,
      input: unknown,
      body: (name: string) => T | Promise<T>,
      fields: (data: T) => OpcodeFields = NO_FIELDS,
    ) => runBody(state, id, { input, body, fields }),
    /** The opcodes recorded so far, in call order; a body still running is not yet one. */
    opcodes: (): WireOpcode[] =>
      state.slots.filter((slot): slot is WireOpcode => slot !== null),
    isRunning: () => state.running > 0,
    activity: () => state.activity,
    hasMemo: (name: string) => memos[hashStepId(name)] !== undefined,
  };
}

export type StepMemos = ReturnType<typeof createStepMemos>;
