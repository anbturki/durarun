import {
  fieldOf,
  jsonOf,
  listOf,
  optionalFlagOf,
  optionalTextOf,
  recordOf,
  textOf,
  unexpected,
} from "./narrow";
import type { Page, RegisteredTrigger, RegisteredWorkflow } from "./types";

function triggerOf(value: unknown): RegisteredTrigger {
  const record = recordOf(value, "trigger");
  return {
    event: optionalTextOf(record, "event"),
    if: optionalTextOf(record, "if"),
    cron: optionalTextOf(record, "cron"),
    runOnStart: optionalFlagOf(record, "runOnStart"),
  };
}

function buildOf(value: unknown): string {
  if (typeof value !== "string") throw unexpected("build");
  return value;
}

/** `GET /workflows/{app}/{name}`: one registered workflow. */
export function workflowOf(value: unknown): RegisteredWorkflow {
  const record = recordOf(value, "workflow");
  return {
    app: textOf(record, "app"),
    name: textOf(record, "name"),
    inputSchema: jsonOf(fieldOf(record, "inputSchema")),
    triggers: listOf(record, "triggers", triggerOf),
    liveBuilds: listOf(record, "liveBuilds", buildOf),
  };
}

function cursorOf(record: object): string | null {
  const cursor = fieldOf(record, "nextCursor");
  if (cursor !== null && typeof cursor !== "string") {
    throw unexpected("nextCursor");
  }
  return cursor;
}

/** `GET /workflows`: `{ data, nextCursor }`, only `nextCursor: null` ending the list. */
export function workflowPageOf(body: unknown): Page<RegisteredWorkflow> {
  const record = recordOf(body, "workflow list");
  return {
    data: listOf(record, "data", workflowOf),
    nextCursor: cursorOf(record),
  };
}
