/** The events the engine itself sends when a run ends or a token is completed, named `workflows/<entity>.<event>`. */
export const ENGINE_EVENT_NAMES = [
  "workflows/run.succeeded",
  "workflows/run.failed",
  "workflows/run.cancelled",
  "workflows/run.finished",
  "workflows/token.completed",
] as const;
export type EngineEventName = (typeof ENGINE_EVENT_NAMES)[number];

export const ENGINE_EVENT_NAME = {
  workflowsRunSucceeded: "workflows/run.succeeded",
  workflowsRunFailed: "workflows/run.failed",
  workflowsRunCancelled: "workflows/run.cancelled",
  workflowsRunFinished: "workflows/run.finished",
  workflowsTokenCompleted: "workflows/token.completed",
} as const satisfies { readonly [Key in string]: EngineEventName };
