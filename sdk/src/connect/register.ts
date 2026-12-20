import type { AnyWorkflowDefinition, Step } from "../define/workflow";
import { MAX_PROTOCOL_VERSION, MIN_PROTOCOL_VERSION } from "../protocol/wire";
import type { WorkerExtension } from "../runtime/worker-extension";

const FRAMEWORK = "connect";
const LANGUAGE = "typescript";
const DRAIN_CAPABILITY = "drain";

export interface RegisterOptions<TWorkflow> {
  readonly app: string;
  readonly workflows: readonly TWorkflow[];
  readonly buildId?: string;
  readonly maxConcurrency?: number;
  readonly runner?: string;
}

function manifestOf<
  TStep extends Step,
  TWorkflow extends AnyWorkflowDefinition<TStep>,
>(workflow: TWorkflow, extension: WorkerExtension<TStep, TWorkflow>) {
  return {
    name: workflow.name,
    triggers: workflow.triggers ?? [],
    retry: workflow.retry,
    concurrency: workflow.concurrency,
    throttle: workflow.throttle,
    rateLimit: workflow.rateLimit,
    debounce: workflow.debounce,
    batch: workflow.batch,
    priority: workflow.priority,
    singleton: workflow.singleton,
    idempotency: workflow.idempotency,
    steps: workflow.steps,
    ...extension.manifest(workflow),
    onFailure: workflow.onFailure !== undefined,
  };
}

/** `runner.register` (protocol section 3.2) with the additive `buildId`, `maxConcurrency` and `capabilities` fields. */
export function registerPayloadOf<
  TStep extends Step,
  TWorkflow extends AnyWorkflowDefinition<TStep>,
>(
  options: RegisterOptions<TWorkflow>,
  extension: WorkerExtension<TStep, TWorkflow>,
) {
  return {
    app: options.app,
    runner: options.runner,
    language: LANGUAGE,
    sdkName: extension.sdkName,
    framework: FRAMEWORK,
    protocolVersion: MIN_PROTOCOL_VERSION,
    minProtocolVersion: MIN_PROTOCOL_VERSION,
    maxProtocolVersion: MAX_PROTOCOL_VERSION,
    buildId: options.buildId,
    maxConcurrency: options.maxConcurrency,
    capabilities: [DRAIN_CAPABILITY],
    workflows: options.workflows.map((workflow) =>
      manifestOf(workflow, extension),
    ),
  };
}
