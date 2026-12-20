import { GENERIC_ERROR_CODE } from "../src/constants";

/** The day the contract was written; fixed so the file regenerates byte for byte. */
const CONTRACT_DATE = "2026-10-20";

const HTTP_STATUS = {
  badRequest: 400,
  unauthorized: 401,
  forbidden: 403,
  notFound: 404,
  conflict: 409,
  contentTooLarge: 413,
  unprocessable: 422,
  tooManyRequests: 429,
  internal: 500,
  notImplemented: 501,
  badGateway: 502,
  unavailable: 503,
} as const;

interface ProblemCode {
  readonly code: string;
  readonly status: number;
  readonly detail: string;
}

const GENERIC_CODES: readonly ProblemCode[] = [
  {
    code: GENERIC_ERROR_CODE.badRequest,
    status: HTTP_STATUS.badRequest,
    detail: "The request could not be understood.",
  },
  {
    code: GENERIC_ERROR_CODE.unauthenticated,
    status: HTTP_STATUS.unauthorized,
    detail: "Authentication is required.",
  },
  {
    code: GENERIC_ERROR_CODE.forbidden,
    status: HTTP_STATUS.forbidden,
    detail: "This action is not permitted.",
  },
  {
    code: GENERIC_ERROR_CODE.notFound,
    status: HTTP_STATUS.notFound,
    detail: "The requested resource was not found.",
  },
  {
    code: GENERIC_ERROR_CODE.conflict,
    status: HTTP_STATUS.conflict,
    detail: "The request conflicts with the current state.",
  },
  {
    code: GENERIC_ERROR_CODE.unprocessable,
    status: HTTP_STATUS.unprocessable,
    detail: "Validation failed.",
  },
  {
    code: GENERIC_ERROR_CODE.rateLimited,
    status: HTTP_STATUS.tooManyRequests,
    detail: "Too many requests.",
  },
  {
    code: GENERIC_ERROR_CODE.providerFailure,
    status: HTTP_STATUS.badGateway,
    detail: "This request could not be completed right now. Retry later.",
  },
  {
    code: GENERIC_ERROR_CODE.notImplemented,
    status: HTTP_STATUS.notImplemented,
    detail: "This feature is not implemented yet.",
  },
  {
    code: GENERIC_ERROR_CODE.unavailable,
    status: HTTP_STATUS.unavailable,
    detail: "The service is temporarily unavailable.",
  },
  {
    code: GENERIC_ERROR_CODE.internal,
    status: HTTP_STATUS.internal,
    detail: "Something went wrong.",
  },
];

const ENGINE_CODES: readonly ProblemCode[] = [
  {
    code: "api_key_revoked",
    status: HTTP_STATUS.unauthorized,
    detail: "The API key has been revoked. Use an active key.",
  },
  {
    code: "cursor_invalid",
    status: HTTP_STATUS.badRequest,
    detail:
      "The cursor is not valid for this list. Start again from the first page.",
  },
  {
    code: "quota_exceeded",
    status: HTTP_STATUS.tooManyRequests,
    detail:
      "The namespace has used its quota for this period. It resets at the time in Retry-After.",
  },
  {
    code: "database_read_only",
    status: HTTP_STATUS.conflict,
    detail:
      "The database is read-only. Writes work again once it takes writes.",
  },
  {
    code: "workflow_not_found",
    status: HTTP_STATUS.notFound,
    detail: "The workflow was not found.",
  },
  {
    code: "workflow_run_not_found",
    status: HTTP_STATUS.notFound,
    detail: "The run was not found.",
  },
  {
    code: "workflow_run_finished",
    status: HTTP_STATUS.conflict,
    detail: "The run has already finished.",
  },
  {
    code: "workflow_run_not_paused",
    status: HTTP_STATUS.conflict,
    detail: "The run is not paused.",
  },
  {
    code: "workflow_step_not_found",
    status: HTTP_STATUS.notFound,
    detail: "The step was not found in this run.",
  },
  {
    code: "workflows_suspended",
    status: HTTP_STATUS.conflict,
    detail: "Workflows are suspended for this namespace.",
  },
  {
    code: "event_name_reserved",
    status: HTTP_STATUS.unprocessable,
    detail: "Event names starting with this prefix are reserved.",
  },
  {
    code: "event_payload_too_large",
    status: HTTP_STATUS.contentTooLarge,
    detail: "The event data is too large.",
  },
  {
    code: "schedule_not_found",
    status: HTTP_STATUS.notFound,
    detail: "The schedule was not found.",
  },
  {
    code: "schedule_external_id_taken",
    status: HTTP_STATUS.conflict,
    detail: "A schedule with this external id already exists.",
  },
  {
    code: "cron_expression_invalid",
    status: HTTP_STATUS.unprocessable,
    detail: "The cron expression is not valid.",
  },
  {
    code: "schedule_interval_too_short",
    status: HTTP_STATUS.unprocessable,
    detail:
      "The schedule fires more often than the namespace's minimum schedule interval allows.",
  },
  {
    code: "timezone_invalid",
    status: HTTP_STATUS.unprocessable,
    detail: "The time zone is not a valid IANA name.",
  },
  {
    code: "token_not_found",
    status: HTTP_STATUS.notFound,
    detail: "The token was not found.",
  },
  {
    code: "token_not_waiting",
    status: HTTP_STATUS.conflict,
    detail: "The token has already been completed, timed out or cancelled.",
  },
];

function statusCodes() {
  const byStatus = [...GENERIC_CODES].sort(
    (left, right) => left.status - right.status,
  );
  return byStatus.map(({ status, code }) => ({ status, code }));
}

/** `conformance/problem-codes.json`: every code the engine writes, with its status, title and public detail. */
export function problemCodesFile() {
  return {
    "$schema-note":
      "Every error code the engine writes in an RFC 9457 problem body, with its status, title and public detail. Generated; never edited by hand.",
    meta: {
      contract: "durarun.problem-codes.v1",
      generatedFrom:
        "sdk/scripts/generate-vectors.ts (bun run vectors:generate in sdk)",
      date: CONTRACT_DATE,
    },
    statusCodes: statusCodes(),
    vectors: [...GENERIC_CODES, ...ENGINE_CODES].map(
      ({ code, status, detail }) => ({ code, status, title: code, detail }),
    ),
  };
}
