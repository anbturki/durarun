import { AsyncLocalStorage } from "node:async_hooks";
import { ROOT_LOG_SCOPE } from "../protocol/wire";

/** The step a line is logged in, carried across awaits so steps run side by side keep their own. */
export interface LogScope {
  current(): string;
  enter<T>(step: string, body: () => T): T;
}

export function createLogScope(): LogScope {
  const storage = new AsyncLocalStorage<string>();
  return {
    current: () => storage.getStore() ?? ROOT_LOG_SCOPE,
    enter: (step, body) => storage.run(step, body),
  };
}
