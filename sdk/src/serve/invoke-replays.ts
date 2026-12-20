import { INVOKE_MAX_SKEW_SECONDS } from "../constants";

export const REPLAY_TAKE = {
  taken: "taken",
  repeated: "repeated",
  full: "full",
} as const;

export type ReplayTake = (typeof REPLAY_TAKE)[keyof typeof REPLAY_TAKE];

/** One invoke a host takes: its namespace, its key and the second its window ends. */
export interface ReplayEntry {
  readonly namespaceId: string;
  readonly key: string;
  readonly expiresAtSeconds: number;
}

/** Where the invokes a host already took are kept for their window. One host process may keep them in memory; several replicas need one shared store, or a replay passes on the replica that never saw it. */
export interface InvokeReplayStore {
  /** `repeated` for an invoke taken before inside its window, `full` when no room is left for a new one, else `taken`, keeping it until `expiresAtSeconds`. */
  take(entry: ReplayEntry): ReplayTake | Promise<ReplayTake>;
}

export interface MemoryReplayStoreOptions {
  /** The most invokes held; with every one still inside its window a new invoke is refused rather than one forgotten. */
  readonly maxEntries: number;
  /** The most one namespace holds, so one busy namespace never fills the store for the others. */
  readonly maxEntriesPerNamespace: number;
  readonly now?: () => Date;
}

/** The default most invokes one in-process store holds. */
export const DEFAULT_REPLAY_MAX_ENTRIES = 100_000;
/** The default most invokes of one namespace it holds. */
export const DEFAULT_REPLAY_MAX_ENTRIES_PER_NAMESPACE = 10_000;

const MS_PER_SECOND = 1_000;

interface Held {
  readonly namespaceId: string;
  readonly key: string;
  readonly expiresAtMs: number;
}

/** A binary min-heap on expiry: the soonest to leave its window is always at the top. */
function createExpiryHeap() {
  const items: Held[] = [];
  const before = (a: number, b: number) =>
    (items[a]?.expiresAtMs ?? 0) < (items[b]?.expiresAtMs ?? 0);
  function swap(a: number, b: number): void {
    const held = items[a];
    const other = items[b];
    if (held === undefined || other === undefined) return;
    items[a] = other;
    items[b] = held;
  }
  function siftDown(start: number): void {
    let at = start;
    for (;;) {
      const left = at * 2 + 1;
      const right = left + 1;
      let least = at;
      if (left < items.length && before(left, least)) least = left;
      if (right < items.length && before(right, least)) least = right;
      if (least === at) return;
      swap(at, least);
      at = least;
    }
  }
  return {
    peek: (): Held | undefined => items[0],
    push(held: Held): void {
      items.push(held);
      let at = items.length - 1;
      while (at > 0) {
        const parent = (at - 1) >> 1;
        if (!before(at, parent)) return;
        swap(at, parent);
        at = parent;
      }
    },
    pop(): void {
      const last = items.pop();
      if (last === undefined || !items.length) return;
      items[0] = last;
      siftDown(0);
    },
  };
}

/** One process's taken invokes, each kept until its timestamp leaves the window and dropped in expiry order, never by a scan. */
export function createMemoryReplayStore(
  options: MemoryReplayStoreOptions,
): InvokeReplayStore {
  const now = options.now ?? (() => new Date());
  const expiresAtByKey = new Map<string, number>();
  const heldByNamespace = new Map<string, number>();
  const heap = createExpiryHeap();

  function forget(held: Held): void {
    expiresAtByKey.delete(held.key);
    const left = (heldByNamespace.get(held.namespaceId) ?? 1) - 1;
    if (left) heldByNamespace.set(held.namespaceId, left);
    else heldByNamespace.delete(held.namespaceId);
  }

  function forgetExpired(nowMs: number): void {
    for (let top = heap.peek(); top !== undefined; top = heap.peek()) {
      if (top.expiresAtMs > nowMs) return;
      heap.pop();
      forget(top);
    }
  }

  function isFull(namespaceId: string): boolean {
    const held = heldByNamespace.get(namespaceId) ?? 0;
    const isNamespaceFull = held >= options.maxEntriesPerNamespace;
    return isNamespaceFull || expiresAtByKey.size >= options.maxEntries;
  }

  return {
    take({ namespaceId, key, expiresAtSeconds }) {
      const nowMs = now().getTime();
      forgetExpired(nowMs);
      if (expiresAtByKey.has(key)) return REPLAY_TAKE.repeated;
      if (isFull(namespaceId)) return REPLAY_TAKE.full;
      const expiresAtMs = expiresAtSeconds * MS_PER_SECOND;
      expiresAtByKey.set(key, expiresAtMs);
      heldByNamespace.set(
        namespaceId,
        (heldByNamespace.get(namespaceId) ?? 0) + 1,
      );
      heap.push({ namespaceId, key, expiresAtMs });
      return REPLAY_TAKE.taken;
    },
  };
}

/** The last second a signature made at `signedAtSeconds` is still accepted, plus one: past it the timestamp is stale anyway. */
export function replayExpiryOf(signedAtSeconds: number): number {
  return signedAtSeconds + INVOKE_MAX_SKEW_SECONDS + 1;
}
