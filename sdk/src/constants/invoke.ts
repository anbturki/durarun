/** The engine's HTTP invoke signature header: `t=<unix seconds>&s=<hex>`, one `s` per live key. */
export const INVOKE_SIGNATURE_HEADER = "x-duraton-signature";

/** The only preimage tag an invoke verifies under: HMAC-SHA256 over `v1.<t>.<body>`. */
export const INVOKE_SIGNATURE_VERSION = "v1";

/** How far a signed invoke's timestamp may be from the host's clock, either way; a signature is never taken twice within it. */
export const INVOKE_MAX_SKEW_SECONDS = 300;

/** The shortest install signing key an invoke host takes, in bytes (the engine's own floor). */
export const INVOKE_MIN_SIGNING_KEY_BYTES = 32;

/** Why a host refused an invoke: each a 401 `unauthenticated` with no detail before any work, but `replay_store_full` and `check_unavailable` (a check that could not decide), which are 503 so the engine retries. A body that is not an invoke, or an unserved protocol version, is 400. */
export const INVOKE_REFUSALS = [
  "signature_missing",
  "signature_malformed",
  "signature_stale",
  "signature_mismatch",
  "signature_replayed",
  "app_refused",
  "workflow_not_live",
  "replay_store_full",
  "check_unavailable",
] as const;

export type InvokeRefusal = (typeof INVOKE_REFUSALS)[number];

export const INVOKE_REFUSAL = {
  signatureMissing: "signature_missing",
  signatureMalformed: "signature_malformed",
  signatureStale: "signature_stale",
  signatureMismatch: "signature_mismatch",
  signatureReplayed: "signature_replayed",
  appRefused: "app_refused",
  workflowNotLive: "workflow_not_live",
  replayStoreFull: "replay_store_full",
  checkUnavailable: "check_unavailable",
} as const satisfies Record<string, InvokeRefusal>;

/** What a host's check of an invoke decided: it holds, a definite no (401), or it could not tell (503, the engine retries). */
export const SERVE_CHECKS = ["holds", "refused", "undecided"] as const;
export type ServeCheck = (typeof SERVE_CHECKS)[number];
export const SERVE_CHECK = {
  holds: "holds",
  refused: "refused",
  undecided: "undecided",
} as const satisfies Record<string, ServeCheck>;
