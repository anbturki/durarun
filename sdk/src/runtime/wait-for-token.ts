import { ENGINE_EVENT_NAME, TOKEN_WAIT_OUTCOME } from "../constants";
import type {
  Step,
  TokenWaitResult,
  WaitForTokenOptions,
} from "../define/workflow";
import { replayed } from "./step-memos";

/** A token id goes into the wait's CEL filter as a string literal, so it holds no quote or escape. */
const TOKEN_ID_PATTERN = /^[A-Za-z0-9_-]+$/;

const TIMED_OUT = {
  ok: false,
  reason: TOKEN_WAIT_OUTCOME.timeout,
} as const;

/** The token event's data (`{ tokenId, outcome, data? }`) the wait woke on, or `null` once its timeout passed. */
function tokenWaitResultOf<T>(woken: unknown): TokenWaitResult<T> {
  if (typeof woken !== "object" || woken === null) return TIMED_OUT;
  const outcome = "outcome" in woken ? woken.outcome : undefined;
  if (outcome !== TOKEN_WAIT_OUTCOME.completed) return TIMED_OUT;
  const data: unknown = "data" in woken ? woken.data : null;
  return { ok: true, data: replayed<T | null>(data) };
}

/**
 * Waits in a workflow for the token `tokenId` (made by `client.tokens.create`
 * inside a `step.run`, so a replay keeps it) to be completed, at most
 * `timeout`; the token id is the step's id. A `waitForEvent` on the reserved
 * token event, filtered to the token: a function, not a `Step` member, so
 * `Step` keeps its shape.
 */
export async function waitForToken<T = unknown>(
  step: Pick<Step, "waitForEvent">,
  tokenId: string,
  options: WaitForTokenOptions,
): Promise<TokenWaitResult<T>> {
  if (!TOKEN_ID_PATTERN.test(tokenId)) {
    throw new TypeError("a token id holds only letters, digits, - and _");
  }
  const woken = await step.waitForEvent<unknown>(tokenId, {
    event: ENGINE_EVENT_NAME.workflowsTokenCompleted,
    timeout: options.timeout,
    if: `event.data.tokenId == "${tokenId}"`,
  });
  return tokenWaitResultOf<T>(woken);
}
