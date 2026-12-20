import {
  WORKFLOW_SETTING_KIND as LIMIT,
  WORKFLOW_RUNNER_KINDS,
  type WorkflowRunnerKind,
  type WorkflowSettingKind,
} from "../constants";
import {
  countOf,
  fieldOf,
  flagOf,
  optionalTextOf,
  recordOf,
  textOf,
  unexpected,
} from "./narrow";
import type {
  Runner,
  WorkflowCounts,
  WorkflowLimits,
  WorkflowLimitsAnswer,
} from "./types";

function runnerKindOf(record: object): WorkflowRunnerKind {
  const value = fieldOf(record, "kind");
  const kind = WORKFLOW_RUNNER_KINDS.find((known) => known === value);
  if (kind === undefined) throw unexpected("runner kind");
  return kind;
}

export function runnerOf(value: unknown): Runner {
  const record = recordOf(value, "runner");
  return {
    app: textOf(record, "app"),
    kind: runnerKindOf(record),
    buildId: textOf(record, "buildId"),
    sdk: textOf(record, "sdk"),
    connectedAt: optionalTextOf(record, "connectedAt"),
    inFlight: countOf(record, "inFlight"),
    draining: flagOf(record, "draining"),
  };
}

function countsOf(record: object): WorkflowCounts {
  return {
    queuedRuns: countOf(record, "queuedRuns"),
    concurrentRuns: countOf(record, "concurrentRuns"),
    schedules: countOf(record, "schedules"),
    connections: countOf(record, "connections"),
  };
}

/** `GET /limits`: `{ limits, counts }`, one number per workflow limit and per count. */
export function limitsAnswerOf(body: unknown): WorkflowLimitsAnswer {
  const answer = recordOf(body, "limits");
  return {
    limits: limitsOf(recordOf(fieldOf(answer, "limits"), "limits")),
    counts: countsOf(recordOf(fieldOf(answer, "counts"), "counts")),
  };
}

function limitsOf(limits: object): WorkflowLimits {
  const read = (kind: WorkflowSettingKind) => countOf(limits, kind);
  return {
    [LIMIT.maxStepsPerRun]: read(LIMIT.maxStepsPerRun),
    [LIMIT.maxStepOutputBytes]: read(LIMIT.maxStepOutputBytes),
    [LIMIT.maxRunStateBytes]: read(LIMIT.maxRunStateBytes),
    [LIMIT.maxEventPayloadBytes]: read(LIMIT.maxEventPayloadBytes),
    [LIMIT.maxEventsPerSend]: read(LIMIT.maxEventsPerSend),
    [LIMIT.maxRunDurationDays]: read(LIMIT.maxRunDurationDays),
    [LIMIT.maxConcurrentRuns]: read(LIMIT.maxConcurrentRuns),
    [LIMIT.maxQueuedRuns]: read(LIMIT.maxQueuedRuns),
    [LIMIT.maxSchedules]: read(LIMIT.maxSchedules),
    [LIMIT.minScheduleIntervalSeconds]: read(LIMIT.minScheduleIntervalSeconds),
    [LIMIT.maxConnections]: read(LIMIT.maxConnections),
    [LIMIT.retentionDays]: read(LIMIT.retentionDays),
    [LIMIT.deletionGraceDays]: read(LIMIT.deletionGraceDays),
    [LIMIT.transitionLookbackHours]: read(LIMIT.transitionLookbackHours),
    [LIMIT.streamMaxSeconds]: read(LIMIT.streamMaxSeconds),
    [LIMIT.streamKeepaliveSeconds]: read(LIMIT.streamKeepaliveSeconds),
  };
}
