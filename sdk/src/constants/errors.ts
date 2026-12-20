/** One code per HTTP status class: the fallback for any error that is not a more specific one. */
export const GENERIC_ERROR_CODES = [
  "bad_request",
  "unauthenticated",
  "forbidden",
  "not_found",
  "conflict",
  "unprocessable",
  "rate_limited",
  "provider_failure",
  "not_implemented",
  "unavailable",
  "internal",
] as const;

export type GenericErrorCode = (typeof GENERIC_ERROR_CODES)[number];

export const GENERIC_ERROR_CODE = {
  badRequest: "bad_request",
  unauthenticated: "unauthenticated",
  forbidden: "forbidden",
  notFound: "not_found",
  conflict: "conflict",
  unprocessable: "unprocessable",
  rateLimited: "rate_limited",
  providerFailure: "provider_failure",
  notImplemented: "not_implemented",
  unavailable: "unavailable",
  internal: "internal",
} as const satisfies Record<string, GenericErrorCode>;

export type JsonValue =
  | string
  | number
  | boolean
  | null
  | readonly JsonValue[]
  | { readonly [key: string]: JsonValue };
