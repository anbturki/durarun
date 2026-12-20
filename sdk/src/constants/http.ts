/** The HTTP methods the clients send (RFC 9110 section 9). */
export const HTTP_METHODS = [
  "GET",
  "HEAD",
  "POST",
  "PUT",
  "PATCH",
  "DELETE",
] as const;
export type HttpMethod = (typeof HTTP_METHODS)[number];

export const HTTP_METHOD = {
  get: "GET",
  head: "HEAD",
  post: "POST",
  put: "PUT",
  patch: "PATCH",
  delete: "DELETE",
} as const satisfies { readonly [Key in string]: HttpMethod };

export function isHttpMethod(method: string): method is HttpMethod {
  return HTTP_METHODS.some((known) => known === method);
}

/** The header a client sends its API key in. */
export const API_KEY_HEADER = "apikey";

/** draft-ietf-httpapi-idempotency-key-header-07 section 2. */
export const IDEMPOTENCY_KEY_HEADER = "idempotency-key";

/** The header that carries the protocol body version on an engine invoke and its answer. */
export const PROTOCOL_VERSION_HEADER = "x-duraton-protocol";

/** Rows one list page may hold: `limit` from 1 to 100, 20 when absent. */
export const PAGE_LIMIT_MIN = 1;
export const PAGE_LIMIT_MAX = 100;
export const DEFAULT_PAGE_LIMIT = 20;
