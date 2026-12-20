import { AsyncLocalStorage } from "node:async_hooks";

const storage = new AsyncLocalStorage<string>();

/** The run the current pass belongs to, carried across awaits, so a client call made in workflow code can name it. */
export const runScope = {
  current: (): string | undefined => storage.getStore(),
  enter: <T>(runId: string, body: () => T): T => storage.run(runId, body),
};
