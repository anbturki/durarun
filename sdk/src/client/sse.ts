import { TRANSITION_KINDS } from "../constants";
import { isObjectRecord } from "../protocol/wire";
import type { TransitionFrame } from "./types";

const TRANSITION_EVENT = "transition";
const END_EVENT = "end";
const FIELD_SEPARATOR = ":";
const EVENT_SEPARATOR = /\r?\n\r?\n/;

/** One Server-Sent Event: its type (`message` when unnamed), data and `id`, `null` when it sent none. */
export interface SseEvent {
  readonly event: string;
  readonly data: string;
  readonly id: string | null;
}

/** One event block (WHATWG HTML section 9.2.6): a `:` line is a comment; `data` lines join with a newline. */
function parseBlock(block: string): SseEvent | null {
  let event = "message";
  let id: string | null = null;
  const data: string[] = [];
  for (const line of block.split(/\r?\n/)) {
    if (line === "" || line.startsWith(FIELD_SEPARATOR)) continue;
    const at = line.indexOf(FIELD_SEPARATOR);
    const field = at === -1 ? line : line.slice(0, at);
    const value = at === -1 ? "" : line.slice(at + 1).replace(/^ /, "");
    if (field === "event") event = value;
    if (field === "data") data.push(value);
    if (field === "id") id = value;
  }
  return data.length ? { event, data: data.join("\n"), id } : null;
}

/** The structural guard: a frame of another shape is dropped, never handed on as one. */
export function isTransitionFrame(value: unknown): value is TransitionFrame {
  if (!isObjectRecord(value)) return false;
  const isKnownKind = TRANSITION_KINDS.some((kind) => kind === value.kind);
  return (
    isKnownKind &&
    typeof value.runId === "string" &&
    typeof value.seq === "number"
  );
}

/** A stream's events with data, in order, until it ends; comments and empty blocks are skipped. */
export async function* sseEvents(
  body: ReadableStream<Uint8Array>,
): AsyncGenerator<SseEvent> {
  const decoder = new TextDecoder();
  let buffered = "";
  for await (const chunk of body) {
    buffered += decoder.decode(chunk, { stream: true });
    const blocks = buffered.split(EVENT_SEPARATOR);
    buffered = blocks.pop() ?? "";
    for (const block of blocks) {
      const parsed = parseBlock(block);
      if (parsed !== null) yield parsed;
    }
  }
}

/** The `transition` events of a stream, until it ends or sends `end`. */
export async function* transitionFrames(
  body: ReadableStream<Uint8Array>,
): AsyncGenerator<TransitionFrame> {
  for await (const parsed of sseEvents(body)) {
    if (parsed.event === END_EVENT) return;
    if (parsed.event !== TRANSITION_EVENT) continue;
    const frame: unknown = JSON.parse(parsed.data);
    if (isTransitionFrame(frame)) yield frame;
  }
}
