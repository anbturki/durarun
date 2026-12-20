import { HTTP_METHOD, WORKFLOW_ROUTE_SEGMENTS as SEGMENT } from "../constants";
import { path, posterOf } from "./calls-path";
import { checkLimit, type Transport, type WriteOptions } from "./http";
import { pageOf, transitionOf } from "./page-reads";
import { runParameters, watchParameters } from "./run-query";
import { transitionFrames } from "./sse";
import type {
  BulkCancelFilter,
  BulkCancelResult,
  BulkReplayFilter,
  BulkReplayOptions,
  BulkReplayResult,
  ListRunsOptions,
  Page,
  PageOptions,
  ReplayOptions,
  Run,
  RunLog,
  RunsPage,
  RunTimelineOptions,
  Step,
  TransitionFrame,
  WatchTransitionsOptions,
} from "./types";

const SSE_TYPE = "text/event-stream";

function runStreamsOf(http: Transport) {
  async function* watchTransitions(
    watch: WatchTransitionsOptions = {},
  ): AsyncGenerator<TransitionFrame> {
    const url = http.urlOf(
      path(SEGMENT.runs, SEGMENT.stream),
      watchParameters(watch),
    );
    const response = await http.stream(url, SSE_TYPE, watch.signal);
    if (response.body === null) return;
    yield* transitionFrames(response.body);
  }

  /** The run's own status changes after `from`, then each new one, until the run finishes or the stream's time is up. */
  async function* timeline(
    runId: string,
    { from, signal }: RunTimelineOptions = {},
  ): AsyncGenerator<TransitionFrame> {
    const url = http.urlOf(path(SEGMENT.runs, runId, SEGMENT.stream), [
      ["from", from],
    ]);
    const response = await http.stream(url, SSE_TYPE, signal);
    if (response.body === null) return;
    yield* transitionFrames(response.body);
  }

  return { watchTransitions, timeline };
}

async function stepsOf(http: Transport, runId: string) {
  const steps: Step[] = [];
  let cursor: string | null = null;
  do {
    const page: Page<Step> = await http.json<Page<Step>>(
      HTTP_METHOD.get,
      path(SEGMENT.runs, runId, SEGMENT.steps),
      [["cursor", cursor ?? undefined]],
    );
    steps.push(...page.data);
    cursor = page.nextCursor;
  } while (cursor !== null);
  return steps;
}

function runReadsOf(http: Transport) {
  return {
    async list(list: ListRunsOptions = {}): Promise<RunsPage> {
      checkLimit(list.limit);
      const page = await http.json<Page<Run>>(
        HTTP_METHOD.get,
        path(SEGMENT.runs),
        runParameters(list),
      );
      return { runs: page.data, nextCursor: page.nextCursor };
    },
    get: (runId: string) =>
      http.json<Run>(HTTP_METHOD.get, path(SEGMENT.runs, runId)),
    steps: (runId: string): Promise<readonly Step[]> => stepsOf(http, runId),
    logs: (runId: string, page: PageOptions = {}) => {
      checkLimit(page.limit);
      return http.json<Page<RunLog>>(
        HTTP_METHOD.get,
        path(SEGMENT.runs, runId, SEGMENT.logs),
        Object.entries(page),
      );
    },
    /** The run's own status changes, newest first, a page at a time: the list form of `timeline`. */
    transitions: (runId: string, page: PageOptions = {}) => {
      checkLimit(page.limit);
      return http
        .read(
          path(SEGMENT.runs, runId, SEGMENT.transitions),
          Object.entries(page),
        )
        .then((body) => pageOf(body, transitionOf, "transition page"));
    },
  };
}

function runWritesOf(http: Transport) {
  const post = posterOf(http);
  return {
    pause: (runId: string, write?: WriteOptions) =>
      post<Run>([SEGMENT.runs, runId, SEGMENT.pause], undefined, write),
    resume: (runId: string, write?: WriteOptions) =>
      post<Run>([SEGMENT.runs, runId, SEGMENT.resume], undefined, write),
    cancel: (runId: string, reason?: string, write?: WriteOptions) =>
      post<Run>([SEGMENT.runs, runId, SEGMENT.cancel], { reason }, write),
    replay: (runId: string, replay: ReplayOptions = {}, write?: WriteOptions) =>
      post<Run>([SEGMENT.runs, runId, SEGMENT.replay], replay, write),
    bulkCancel: (filter: BulkCancelFilter, write?: WriteOptions) =>
      post<BulkCancelResult>([SEGMENT.runs, SEGMENT.bulkCancel], filter, write),
    bulkReplay: (
      filter: BulkReplayFilter & BulkReplayOptions,
      write?: WriteOptions,
    ) =>
      post<BulkReplayResult>([SEGMENT.runs, SEGMENT.bulkReplay], filter, write),
  };
}

/** `client.runs`: reads, the run controls and the transition streams. */
export function runCallsOf(http: Transport) {
  return {
    ...runReadsOf(http),
    ...runWritesOf(http),
    ...runStreamsOf(http),
  };
}
