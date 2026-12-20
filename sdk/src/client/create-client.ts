import { HTTP_METHOD, WORKFLOW_ROUTE_SEGMENTS as SEGMENT } from "../constants";
import { path, posterOf } from "./calls-path";
import {
  type ClientOptions,
  checkLimit,
  createTransport,
  type Transport,
  type WriteOptions,
} from "./http";
import { runCallsOf } from "./run-calls";
import {
  limitCallsOf,
  runnerCallsOf,
  scheduleCallsOf,
  tokenCallsOf,
} from "./setup-calls";
import type {
  ListEventsOptions,
  Page,
  PageOptions,
  ReceivedEvent,
  Run,
  SendEventInput,
  SendEventResult,
  StartRunOptions,
} from "./types";
import { workflowOf, workflowPageOf } from "./workflow-reads";

function eventCallsOf(http: Transport) {
  const post = posterOf(http);
  return {
    send: (input: SendEventInput, write?: WriteOptions) =>
      post<SendEventResult>([SEGMENT.events], input, write),
    sendMany: async (
      inputs: readonly SendEventInput[],
      write?: WriteOptions,
    ) => {
      type Sent = { readonly data: readonly SendEventResult[] };
      return (await post<Sent>([SEGMENT.events], inputs, write)).data;
    },
    list: (list: ListEventsOptions = {}) => {
      checkLimit(list.limit);
      return http.json<Page<ReceivedEvent>>(
        HTTP_METHOD.get,
        path(SEGMENT.events),
        Object.entries(list),
      );
    },
    get: (eventId: string) =>
      http.json<ReceivedEvent>(HTTP_METHOD.get, path(SEGMENT.events, eventId)),
  };
}

function workflowCallsOf(http: Transport) {
  const post = posterOf(http);
  return {
    async list(page: PageOptions = {}) {
      checkLimit(page.limit);
      return workflowPageOf(
        await http.read(path(SEGMENT.workflows), Object.entries(page)),
      );
    },
    get: async (app: string, name: string) =>
      workflowOf(await http.read(path(SEGMENT.workflows, app, name))),
    start: (
      app: string,
      name: string,
      start: StartRunOptions = {},
      write?: WriteOptions,
    ) => post<Run>([SEGMENT.workflows, app, name, SEGMENT.runs], start, write),
  };
}

/** The engine's `/workflows/v1` API. */
export function createClient(options: ClientOptions) {
  return createClientOn(createTransport(options));
}

/** `createClient` over a transport made with its own hooks. */
export function createClientOn(http: Transport) {
  return {
    events: eventCallsOf(http),
    workflows: workflowCallsOf(http),
    runs: runCallsOf(http),
    schedules: scheduleCallsOf(http),
    tokens: tokenCallsOf(http),
    runners: runnerCallsOf(http),
    limits: limitCallsOf(http),
  };
}

export type DurarunClient = ReturnType<typeof createClient>;
