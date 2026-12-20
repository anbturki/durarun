import {
  ENGINE_EVENT_NAMES,
  EVENT_SOURCES,
  MISSED_FIRE_POLICIES,
  RUN_PAUSE_REASONS,
  SCHEDULE_OVERLAP_POLICIES,
  STEP_KINDS,
  TOKEN_STATUSES,
  TOKEN_WAIT_OUTCOMES,
} from "../src/constants";

/** The day the contract was written; fixed so the file regenerates byte for byte. */
const CONTRACT_DATE = "2026-10-30";

/** `conformance/closed-sets.json`: every closed set the engine mirrors from the SDK's constants. */
export function closedSetsFile() {
  return {
    "$schema-note":
      "Closed sets the engine mirrors from sdk/src/constants. Generated; never edited by hand.",
    meta: {
      contract: "durarun.closed-sets.v1",
      generatedFrom:
        "sdk/scripts/generate-vectors.ts (bun run vectors:generate in sdk)",
      date: CONTRACT_DATE,
    },
    rules: [
      "engineEventNames are the events the engine sends itself when a run ends or a token is completed.",
      "stepKinds are what a step does, from the step tool that recorded it; a step recorded before kinds existed carries none.",
      "eventSources are how an event reached the engine: the events API, a step's emit, or an inbound webhook.",
      "pauseReasons are why a run is paused: manual (a caller paused it).",
    ],
    tokenStatuses: [...TOKEN_STATUSES],
    tokenWaitOutcomes: [...TOKEN_WAIT_OUTCOMES],
    scheduleOverlapPolicies: [...SCHEDULE_OVERLAP_POLICIES],
    missedFirePolicies: [...MISSED_FIRE_POLICIES],
    engineEventNames: [...ENGINE_EVENT_NAMES],
    stepKinds: [...STEP_KINDS],
    eventSources: [...EVENT_SOURCES],
    pauseReasons: [...RUN_PAUSE_REASONS],
  };
}
