import { RUN_FAILURE_CODES } from "../src/constants";

/** The day the contract was written; fixed so the file regenerates byte for byte. */
const CONTRACT_DATE = "2026-10-30";

/** `conformance/run-failure-codes.json`: every code the engine may set on `Run.error.code`. */
export function runFailureCodesFile() {
  return {
    "$schema-note":
      "Every run failure code (sdk/src/constants/runs.ts RUN_FAILURE_CODES). The engine sets exactly one of these on a failed run's error.code. Generated; never edited by hand.",
    meta: {
      contract: "durarun.run-failure-codes.v1",
      generatedFrom:
        "sdk/scripts/generate-vectors.ts (bun run vectors:generate in sdk)",
      date: CONTRACT_DATE,
    },
    rules: [
      "The engine never sets a code absent from this file, and never passes on a code a runner sent.",
      "A code is never renamed or reused: a stored run keeps the code it failed with.",
    ],
    codes: [...RUN_FAILURE_CODES],
  };
}
