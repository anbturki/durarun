import type { AnyWorkflowDefinition, Step } from "../define/workflow";
import type { OpcodeFields } from "../protocol/wire";
import type { StepPrimitives } from "./step-proxy";

/** What a package built on this SDK adds to every worker: step members, registration fields and the name it registers under. */
export interface WorkerExtension<
  TStep extends Step = Step,
  TWorkflow extends AnyWorkflowDefinition<TStep> = AnyWorkflowDefinition<TStep>,
> {
  /** Sent as `sdkName` on `runner.register`. */
  readonly sdkName: string;
  /** The step a handler is given, built per pass on `base` and the primitives. */
  step(base: Step, primitives: StepPrimitives): TStep;
  /** Fields added to a workflow's registration manifest, sent as given. */
  manifest(workflow: TWorkflow): OpcodeFields;
}

const SDK_NAME = "durarun";

/** The worker as this SDK ships it: `Step` as is, nothing added to the registration. */
export const PLAIN_WORKER: WorkerExtension = {
  sdkName: SDK_NAME,
  step: (base) => base,
  manifest: () => ({}),
};
