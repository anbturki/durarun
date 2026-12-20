import { HTTP_METHOD, WORKFLOW_ROUTE_SEGMENTS as SEGMENT } from "../constants";
import { everyItem } from "../every-item";
import { runScope } from "../runtime/run-scope";
import { path, posterOf } from "./calls-path";
import { checkLimit, type Transport, type WriteOptions } from "./http";
import { fireTimesOf, pageOf } from "./page-reads";
import { limitsAnswerOf, runnerOf } from "./setup-reads";
import type {
  CreatedToken,
  CronPreviewInput,
  Page,
  PageOptions,
  Schedule,
  ScheduleInput,
  Token,
  TokenCreateInput,
  TokenStatus,
} from "./types";

function tokenBodyOf({ runId, ...input }: TokenCreateInput) {
  const linked = runId === undefined ? runScope.current() : runId;
  return { ...input, runId: linked ?? undefined };
}

function scheduleWritesOf(http: Transport) {
  const post = posterOf(http);
  return {
    create: (input: ScheduleInput, write?: WriteOptions) =>
      post<Schedule>([SEGMENT.schedules], input, write),
    update: (
      id: string,
      change: Partial<ScheduleInput>,
      write: WriteOptions = {},
    ) =>
      http.write<Schedule>(
        HTTP_METHOD.patch,
        path(SEGMENT.schedules, id),
        change,
        write,
      ),
    delete: (id: string, write: WriteOptions = {}) =>
      http.write<{ readonly deleted: boolean }>(
        HTTP_METHOD.delete,
        path(SEGMENT.schedules, id),
        undefined,
        write,
      ),
    pause: (id: string, write?: WriteOptions) =>
      post<Schedule>([SEGMENT.schedules, id, SEGMENT.pause], undefined, write),
    resume: (id: string, write?: WriteOptions) =>
      post<Schedule>([SEGMENT.schedules, id, SEGMENT.resume], undefined, write),
  };
}

/** `client.schedules`. */
export function scheduleCallsOf(http: Transport) {
  return {
    ...scheduleWritesOf(http),
    get: (id: string) =>
      http.json<Schedule>(HTTP_METHOD.get, path(SEGMENT.schedules, id)),
    list: (page: PageOptions = {}) => {
      checkLimit(page.limit);
      return http.json<Page<Schedule>>(
        HTTP_METHOD.get,
        path(SEGMENT.schedules),
        Object.entries(page),
      );
    },
    /** The next fire times of a cron expression, ISO 8601; it only reads, so it takes no idempotency key. */
    previewCron: async (input: CronPreviewInput) =>
      fireTimesOf(await http.readWithBody(path(SEGMENT.cronPreviews), input)),
  };
}

/** `client.tokens`. */
export function tokenCallsOf(http: Transport) {
  const post = posterOf(http);
  return {
    create: (input: TokenCreateInput, write?: WriteOptions) =>
      post<CreatedToken>([SEGMENT.tokens], tokenBodyOf(input), write),
    get: (id: string) =>
      http.json<Token>(HTTP_METHOD.get, path(SEGMENT.tokens, id)),
    list: (list: PageOptions & { readonly status?: TokenStatus } = {}) => {
      checkLimit(list.limit);
      return http.json<Page<Token>>(
        HTTP_METHOD.get,
        path(SEGMENT.tokens),
        Object.entries(list),
      );
    },
    complete: (id: string, data: unknown, write?: WriteOptions) =>
      post<Token>([SEGMENT.tokens, id, SEGMENT.complete], { data }, write),
  };
}

/** `client.runners`. */
export function runnerCallsOf(http: Transport) {
  const list = (page: PageOptions = {}) => {
    checkLimit(page.limit);
    return http
      .read(path(SEGMENT.runners), Object.entries(page))
      .then((body) => pageOf(body, runnerOf, "runner page"));
  };
  return {
    /** One page of the workers connected now, 20 when no limit is given. */
    list,
    iterate: (page: Omit<PageOptions, "cursor"> = {}) =>
      everyItem((cursor) => list({ ...page, cursor })),
  };
}

/** `client.limits`. */
export function limitCallsOf(http: Transport) {
  return {
    get: async () => limitsAnswerOf(await http.read(path(SEGMENT.limits))),
  };
}
