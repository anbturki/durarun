import { GENERIC_ERROR_CODE, type GenericErrorCode } from "./constants";
import { httpDateOf } from "./http-date";

/** RFC 9457 problem details, as every engine refusal is sent. */
export interface ProblemDetails {
  readonly type: string;
  readonly title: string;
  readonly status: number;
  readonly detail: string;
  readonly instance: string;
  /** A stable code; a newer server may send one this SDK does not know yet. */
  readonly code: GenericErrorCode | (string & {});
  readonly [extension: string]: unknown;
}

/** RFC 9110 status classes: the code a refusal without a problem body is reported under. */
const CODE_FOR_STATUS: Readonly<Record<number, GenericErrorCode>> = {
  400: GENERIC_ERROR_CODE.badRequest,
  401: GENERIC_ERROR_CODE.unauthenticated,
  403: GENERIC_ERROR_CODE.forbidden,
  404: GENERIC_ERROR_CODE.notFound,
  409: GENERIC_ERROR_CODE.conflict,
  422: GENERIC_ERROR_CODE.unprocessable,
  429: GENERIC_ERROR_CODE.rateLimited,
  501: GENERIC_ERROR_CODE.notImplemented,
  502: GENERIC_ERROR_CODE.providerFailure,
};

const INTERNAL = GENERIC_ERROR_CODE.internal;

function isRecord(value: unknown): value is Readonly<Record<string, unknown>> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function stringOf(
  record: Readonly<Record<string, unknown>>,
  key: string,
  fallback: string,
): string {
  const value = record[key];
  return typeof value === "string" ? value : fallback;
}

/** Reads a problem document, or describes a bare status the same way the server would. */
export function problemOf(
  status: number,
  body: unknown,
  url: string,
): ProblemDetails {
  const fallbackCode = CODE_FOR_STATUS[status] ?? INTERNAL;
  if (!isRecord(body)) {
    return {
      type: "about:blank",
      title: fallbackCode,
      status,
      detail: fallbackCode,
      instance: url,
      code: fallbackCode,
    };
  }
  return {
    ...body,
    type: stringOf(body, "type", "about:blank"),
    title: stringOf(body, "title", fallbackCode),
    status,
    detail: stringOf(body, "detail", fallbackCode),
    instance: stringOf(body, "instance", url),
    code: stringOf(body, "code", fallbackCode),
  };
}

const DELAY_SECONDS = /^\d+$/;
const MS_PER_SECOND = 1000;

/** `Retry-After` as a time (RFC 9110 section 10.2.3): an HTTP-date, or seconds counted from `receivedAt`; `null` for none or one that is neither. */
export function retryAfterOf(
  header: string | null,
  receivedAt: Date,
): Date | null {
  if (header === null) return null;
  const value = header.trim();
  if (DELAY_SECONDS.test(value)) {
    return new Date(receivedAt.getTime() + Number(value) * MS_PER_SECOND);
  }
  return httpDateOf(value, receivedAt);
}

/** A request the engine refused: the problem it sent, the request id to quote, and when to try again if it said. */
export class DurarunApiError extends Error {
  readonly status: number;
  readonly code: ProblemDetails["code"];
  readonly detail: string;
  readonly problem: ProblemDetails;
  /** The server's own id for the request (`x-request-id`). */
  readonly requestId: string | null;
  /** From `Retry-After`, on a refusal that names when it lifts (`rate_limited`). */
  readonly retryAfter: Date | null;

  constructor(
    problem: ProblemDetails,
    requestId: string | null,
    retryAfter: Date | null = null,
  ) {
    super(problem.detail);
    this.name = "DurarunApiError";
    this.status = problem.status;
    this.code = problem.code;
    this.detail = problem.detail;
    this.problem = problem;
    this.requestId = requestId;
    this.retryAfter = retryAfter;
  }
}

/** How a transport turns a refusal into the error it throws; a package built on this SDK passes its own subclass. */
export type RefusalFactory<TError extends Error = DurarunApiError> = (
  problem: ProblemDetails,
  requestId: string | null,
  retryAfter: Date | null,
) => TError;

export const ENGINE_REFUSAL: RefusalFactory = (
  problem,
  requestId,
  retryAfter,
) => new DurarunApiError(problem, requestId, retryAfter);
