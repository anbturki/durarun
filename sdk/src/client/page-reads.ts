import { fieldOf, recordOf, unexpected } from "./narrow";
import { isTransitionFrame } from "./sse";
import type { Page, TransitionFrame } from "./types";

/** `{ data, nextCursor }`, each item read by `itemOf`, which throws on one of another shape. */
export function pageOf<T>(
  body: unknown,
  itemOf: (value: unknown) => T,
  what: string,
): Page<T> {
  const page = recordOf(body, what);
  const data = fieldOf(page, "data");
  const nextCursor = fieldOf(page, "nextCursor");
  const hasCursor = nextCursor === null || typeof nextCursor === "string";
  if (!Array.isArray(data) || !hasCursor) throw unexpected(what);
  return { data: data.map(itemOf), nextCursor };
}

export function transitionOf(value: unknown): TransitionFrame {
  if (!isTransitionFrame(value)) throw unexpected("transition");
  return value;
}

function isText(value: unknown): value is string {
  return typeof value === "string";
}

/** `{ data: string[] }`: a cron preview's fire times. */
export function fireTimesOf(body: unknown): readonly string[] {
  const data = fieldOf(recordOf(body, "cron preview"), "data");
  if (!Array.isArray(data) || !data.every(isText)) {
    throw unexpected("cron preview");
  }
  return data;
}
