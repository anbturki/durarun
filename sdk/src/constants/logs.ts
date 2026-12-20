/** The levels a worker's `ctx.log` writes a workflow run's lines at. */
export const RUN_LOG_LEVELS = ["debug", "info", "warn", "error"] as const;

export type RunLogLevel = (typeof RUN_LOG_LEVELS)[number];

export const RUN_LOG_LEVEL = {
  debug: "debug",
  info: "info",
  warn: "warn",
  error: "error",
} as const satisfies { readonly [Level in RunLogLevel]: Level };
