import { join } from "node:path";
import { closedSetsFile } from "./closed-sets-file";
import { goldenVectorsFile } from "./golden-vectors-file";
import { invokeSignatureFile } from "./invoke-signature-file";
import { problemCodesFile } from "./problem-codes-file";
import { runFailureCodesFile } from "./run-failure-codes-file";
import { webhookEventDataFile } from "./webhook-event-data-file";
import { webhookUrlsFile } from "./webhook-urls-file";

/** The directory the engine's conformance vectors are written to and read from. */
export const CONFORMANCE_DIR = join(import.meta.dir, "../../conformance");

/** Every generated vector file: its name under `CONFORMANCE_DIR` and the builder that writes it. */
export const CONFORMANCE_FILES = [
  { name: "golden-vectors.json", build: goldenVectorsFile },
  { name: "closed-sets.json", build: closedSetsFile },
  { name: "run-failure-codes.json", build: runFailureCodesFile },
  { name: "problem-codes.json", build: problemCodesFile },
  { name: "webhook-urls.json", build: webhookUrlsFile },
  { name: "webhook-event-data.json", build: webhookEventDataFile },
  { name: "invoke-signature.json", build: invokeSignatureFile },
] as const;
