import { describe, expect, test } from "bun:test";
import {
  IDEMPOTENCY_KEY_HEADER,
  RUN_STATUS,
  RUN_TRIGGER_KIND,
  TRANSITION_KIND,
  WORKFLOW_RUNNER_KIND,
  WORKFLOW_SETTING_KIND,
  WORKFLOW_SETTING_KINDS,
} from "../constants";
import { createClient, type DurarunClient } from "./create-client";
import { PageLimitError, type WriteOptions } from "./http";
import type { Run } from "./types";

const BASE = "https://engine.example.com/workflows/v1";
const API_KEY = "test-secret-key";
const OUTCOME = {
  matched: 2,
  replayed: 1,
  skipped: 0,
  failed: 1,
  capped: false,
};

function recordingClient() {
  const sent: Request[] = [];
  const fetchStub = async (
    ...[input, init]: Parameters<typeof fetch>
  ): Promise<Response> => {
    sent.push(
      input instanceof Request ? input : new Request(input.toString(), init),
    );
    return Response.json(OUTCOME);
  };
  const client = createClient({
    url: BASE,
    apiKey: API_KEY,
    fetch: Object.assign(fetchStub, { preconnect: fetch.preconnect }),
  });
  return { client, sent };
}

describe("runs.bulkReplay", () => {
  test("posts the filter and fromStep to /runs/bulk_replay and reads the outcome", async () => {
    const { client, sent } = recordingClient();

    const outcome = await client.runs.bulkReplay({
      workflow: "ship",
      fromStep: "pack",
    });

    expect(outcome).toEqual(OUTCOME);
    expect(sent[0]?.url).toBe(`${BASE}/runs/bulk_replay`);
    expect(await sent[0]?.json()).toEqual({
      workflow: "ship",
      fromStep: "pack",
    });
  });

  test("takes no input: each run replays with its own", () => {
    const { client } = recordingClient();

    // @ts-expect-error a bulk replay has no input option
    const call = () => client.runs.bulkReplay({ input: { order: 7 } });

    expect(typeof call).toBe("function");
  });
});

function answering(body: unknown) {
  const sent: Request[] = [];
  const fetchStub = async (
    ...[input, init]: Parameters<typeof fetch>
  ): Promise<Response> => {
    sent.push(
      input instanceof Request ? input : new Request(input.toString(), init),
    );
    return Response.json(body);
  };
  const client = createClient({
    url: BASE,
    apiKey: API_KEY,
    fetch: Object.assign(fetchStub, { preconnect: fetch.preconnect }),
  });
  return { client, sent };
}

const RUNNER = {
  app: "shop",
  kind: WORKFLOW_RUNNER_KIND.connect,
  buildId: "b-1",
  sdk: "durarun",
  connectedAt: "2026-10-31T10:00:00.000Z",
  inFlight: 2,
  draining: false,
};

describe("runners.list", () => {
  test("reads GET /runners with the key and answers one page of connected workers", async () => {
    const { client, sent } = answering({ data: [RUNNER], nextCursor: "c2" });

    const page = await client.runners.list({ limit: 5, cursor: "c1" });

    expect(page).toEqual({ data: [RUNNER], nextCursor: "c2" });
    expect(sent[0]?.method).toBe("GET");
    expect(sent[0]?.url).toBe(`${BASE}/runners?limit=5&cursor=c1`);
    expect(sent[0]?.headers.get("apikey")).toBe(API_KEY);
  });

  test("a runner whose socket another engine process holds has no connectedAt", async () => {
    const { connectedAt: _held, ...elsewhere } = RUNNER;
    const { client } = answering({ data: [elsewhere], nextCursor: null });

    const { data } = await client.runners.list();

    expect(data[0]).toEqual(elsewhere);
    expect(data[0]?.connectedAt).toBeUndefined();
  });

  test("an answer that is not a runner page is refused, never passed on", async () => {
    const malformed = [
      { data: [{ ...RUNNER, kind: "pager" }], nextCursor: null },
      { data: 1, nextCursor: null },
      { data: [RUNNER] },
      { data: [RUNNER], nextCursor: 3 },
    ];
    for (const body of malformed) {
      const { client } = answering(body);

      await expect(client.runners.list()).rejects.toBeInstanceOf(TypeError);
    }
  });

  test("a limit above the page maximum is refused before any request", () => {
    const { client, sent } = answering({ data: [], nextCursor: null });

    expect(() => client.runners.list({ limit: 101 })).toThrow(PageLimitError);
    expect(sent).toHaveLength(0);
  });
});

describe("runners.iterate", () => {
  test("follows nextCursor until it is null, one page at a time", async () => {
    const pages = [
      { data: [RUNNER], nextCursor: "c2" },
      { data: [{ ...RUNNER, buildId: "b-2" }], nextCursor: null },
    ];
    const sent: Request[] = [];
    const fetchStub = async (
      ...[input, init]: Parameters<typeof fetch>
    ): Promise<Response> => {
      sent.push(
        input instanceof Request ? input : new Request(input.toString(), init),
      );
      return Response.json(pages[sent.length - 1]);
    };
    const client = createClient({
      url: BASE,
      apiKey: API_KEY,
      fetch: Object.assign(fetchStub, { preconnect: fetch.preconnect }),
    });

    const builds: string[] = [];
    for await (const runner of client.runners.iterate({ limit: 1 })) {
      builds.push(runner.buildId);
    }

    expect(builds).toEqual(["b-1", "b-2"]);
    expect(sent.map((request) => request.url)).toEqual([
      `${BASE}/runners?limit=1`,
      `${BASE}/runners?limit=1&cursor=c2`,
    ]);
  });
});

describe("runs.list", () => {
  test("sends the build filter as buildId and reads the builds on each run", async () => {
    const run = {
      id: "run_1",
      workflowName: "ship",
      app: "shop",
      status: "succeeded",
      errorCount: 0,
      attempt: 1,
      triggerKind: "event",
      stepCount: 1,
      currentStepIndex: 0,
      startedAt: "2026-10-31T10:00:00.000Z",
      startedBuildId: "b-1",
      buildId: "b-2",
    };
    const { client, sent } = answering({ data: [run], nextCursor: null });

    const page = await client.runs.list({ buildId: "b-2" });

    expect(new URL(sent[0]?.url ?? "").searchParams.get("buildId")).toBe("b-2");
    expect(page.runs[0]).toMatchObject({
      startedBuildId: "b-1",
      buildId: "b-2",
    });
  });
});

describe("limits.get", () => {
  const LIMITS = Object.fromEntries(
    WORKFLOW_SETTING_KINDS.map((kind, index) => [kind, index + 1]),
  );
  const COUNTS = {
    queuedRuns: 4,
    concurrentRuns: 2,
    schedules: 3,
    connections: 1,
  };

  test("reads GET /limits and answers every workflow limit by its kind, and what each measures now", async () => {
    const { client, sent } = answering({ limits: LIMITS, counts: COUNTS });

    const answer = await client.limits.get();

    expect(Object.entries(answer.limits)).toEqual(Object.entries(LIMITS));
    expect(answer.limits[WORKFLOW_SETTING_KIND.maxStepsPerRun]).toBe(1);
    expect(answer.counts).toEqual(COUNTS);
    expect(sent[0]?.url).toBe(`${BASE}/limits`);
  });

  test("an answer missing a limit or a count, or holding a non-number, is refused", async () => {
    const [first] = WORKFLOW_SETTING_KINDS;
    const missing = { ...LIMITS };
    delete missing[first];
    const { schedules: _schedules, ...missingCount } = COUNTS;
    const malformed = [
      { limits: missing, counts: COUNTS },
      { limits: { ...LIMITS, [first]: "1000" }, counts: COUNTS },
      { limits: LIMITS },
      { limits: LIMITS, counts: missingCount },
      { limits: LIMITS, counts: { ...COUNTS, connections: "1" } },
      { data: LIMITS },
    ];
    for (const body of malformed) {
      const { client } = answering(body);

      await expect(client.limits.get()).rejects.toBeInstanceOf(TypeError);
    }
  });
});

const WORKFLOW = {
  app: "shop",
  name: "ship",
  inputSchema: { type: "object", required: ["orderId"] },
  triggers: [
    { event: "order.created", if: "event.data.total > 0" },
    { cron: "0 9 * * 1-5", runOnStart: true },
  ],
  liveBuilds: ["b-1"],
};

describe("workflows.list", () => {
  test("reads GET /workflows with the page options and answers `{ data, nextCursor }`", async () => {
    const { client, sent } = answering({
      data: [{ ...WORKFLOW, unknownField: 1 }],
      nextCursor: "c2",
    });

    const page = await client.workflows.list({ limit: 10, cursor: "c1" });

    expect(page).toEqual({ data: [WORKFLOW], nextCursor: "c2" });
    expect(sent[0]?.method).toBe("GET");
    expect(sent[0]?.url).toBe(`${BASE}/workflows?limit=10&cursor=c1`);
    expect(sent[0]?.headers.get("apikey")).toBe(API_KEY);
  });

  test("a limit above 100 is refused before any request", async () => {
    const { client, sent } = answering({ data: [], nextCursor: null });

    await expect(client.workflows.list({ limit: 101 })).rejects.toBeInstanceOf(
      PageLimitError,
    );
    expect(sent).toEqual([]);
  });

  test("an answer that is not a workflow page is refused, never passed on", async () => {
    const malformed = [
      { data: [{ ...WORKFLOW, triggers: [{ event: 7 }] }], nextCursor: null },
      { data: [{ ...WORKFLOW, liveBuilds: "b-1" }], nextCursor: null },
      { data: [{ ...WORKFLOW, inputSchema: undefined }], nextCursor: null },
      { data: [WORKFLOW] },
      { data: WORKFLOW, nextCursor: null },
    ];
    for (const body of malformed) {
      const { client } = answering(body);

      await expect(client.workflows.list()).rejects.toBeInstanceOf(TypeError);
    }
  });
});

describe("workflows.get", () => {
  test("reads GET /workflows/{app}/{name}, each segment encoded, and answers the workflow", async () => {
    const { client, sent } = answering({ ...WORKFLOW, inputSchema: null });

    const workflow = await client.workflows.get("shop", "ship/now");

    expect(workflow).toEqual({ ...WORKFLOW, inputSchema: null });
    expect(sent[0]?.url).toBe(`${BASE}/workflows/shop/ship%2Fnow`);
  });

  test("a trigger flag that is not a boolean is refused", async () => {
    const { client } = answering({
      ...WORKFLOW,
      triggers: [{ cron: "* * * * *", runOnStart: "yes" }],
    });

    await expect(client.workflows.get("shop", "ship")).rejects.toBeInstanceOf(
      TypeError,
    );
  });
});

describe("schedules", () => {
  test("create sends paused as given; update sends it only when named", async () => {
    const { client, sent } = answering({ id: "wfs_1", paused: true });
    const definition = {
      workflow: { app: "shop", name: "ship" },
      cron: "0 9 * * *",
    };

    await client.schedules.create({ ...definition, paused: true });
    await client.schedules.update("wfs_1", { cron: "0 10 * * *" });
    await client.schedules.update("wfs_1", { paused: false });

    expect(sent.map((request) => [request.method, request.url])).toEqual([
      ["POST", `${BASE}/schedules`],
      ["PATCH", `${BASE}/schedules/wfs_1`],
      ["PATCH", `${BASE}/schedules/wfs_1`],
    ]);
    expect(await sent[0]?.json()).toEqual({ ...definition, paused: true });
    expect(await sent[1]?.json()).toEqual({ cron: "0 10 * * *" });
    expect(await sent[2]?.json()).toEqual({ paused: false });
  });
});

describe("workflows.start", () => {
  test("posts the run options to /workflows/{app}/{name}/runs and reads the new run", async () => {
    const run: Run = {
      id: "run_1",
      workflowName: "ship",
      app: "shop",
      status: RUN_STATUS.queued,
      errorCount: 0,
      attempt: 1,
      triggerKind: RUN_TRIGGER_KIND.manual,
      stepCount: 0,
      currentStepIndex: 0,
      startedAt: "2026-10-31T09:00:00.000Z",
    };
    const sent: Request[] = [];
    const fetchStub = async (
      ...[input, init]: Parameters<typeof fetch>
    ): Promise<Response> => {
      sent.push(
        input instanceof Request ? input : new Request(input.toString(), init),
      );
      return Response.json(run, { status: 201 });
    };
    const client = createClient({
      url: BASE,
      apiKey: API_KEY,
      fetch: Object.assign(fetchStub, { preconnect: fetch.preconnect }),
    });

    const started = await client.workflows.start("shop", "ship/eu", {
      input: { order: 7 },
      tags: { team: "a" },
      dedupeId: "order-7",
    });

    expect(started).toEqual(run);
    expect(sent[0]?.method).toBe("POST");
    expect(sent[0]?.url).toBe(`${BASE}/workflows/shop/ship%2Feu/runs`);
    expect(await sent[0]?.json()).toEqual({
      input: { order: 7 },
      tags: { team: "a" },
      dedupeId: "order-7",
    });
  });
});

describe("writes take an idempotency key", () => {
  const KEY = "order-7-retry";
  const SCHEDULE = {
    workflow: { app: "shop", name: "ship" },
    cron: "0 9 * * *",
  };
  const WRITES: readonly (readonly [
    string,
    (client: DurarunClient, write: WriteOptions) => Promise<unknown>,
  ])[] = [
    ["events.send", (c, w) => c.events.send({ name: "order.created" }, w)],
    ["events.sendMany", (c, w) => c.events.sendMany([{ name: "a" }], w)],
    ["workflows.start", (c, w) => c.workflows.start("shop", "ship", {}, w)],
    ["runs.cancel", (c, w) => c.runs.cancel("run_1", "stale", w)],
    ["runs.replay", (c, w) => c.runs.replay("run_1", {}, w)],
    ["runs.bulkCancel", (c, w) => c.runs.bulkCancel({ workflow: "ship" }, w)],
    ["runs.bulkReplay", (c, w) => c.runs.bulkReplay({ workflow: "ship" }, w)],
    ["schedules.create", (c, w) => c.schedules.create(SCHEDULE, w)],
    ["schedules.update", (c, w) => c.schedules.update("wfs_1", {}, w)],
    ["schedules.delete", (c, w) => c.schedules.delete("wfs_1", w)],
    ["schedules.pause", (c, w) => c.schedules.pause("wfs_1", w)],
    ["schedules.resume", (c, w) => c.schedules.resume("wfs_1", w)],
    ["tokens.create", (c, w) => c.tokens.create({ timeoutSeconds: 60 }, w)],
    ["tokens.complete", (c, w) => c.tokens.complete("wft_1", {}, w)],
  ];

  test.each(WRITES)("%s sends it as Idempotency-Key", async (_name, write) => {
    const { client, sent } = answering({ data: [] });

    await write(client, { idempotencyKey: KEY });

    expect(sent[0]?.headers.get(IDEMPOTENCY_KEY_HEADER)).toBe(KEY);
  });
});

describe("runs.watchTransitions", () => {
  const FRAME = {
    kind: TRANSITION_KIND.runStatus,
    seq: 1,
    ts: "2026-10-30T10:00:00.123456789Z",
    runId: "run_1",
    status: RUN_STATUS.running,
  };

  /** The engine's stream at its time limit: a frame, `event: end`, then a frame no client may see, never closed by the server. */
  function streamingClient() {
    const sent: Request[] = [];
    let released = false;
    const encoder = new TextEncoder();
    const fetchStub = async (
      ...[input, init]: Parameters<typeof fetch>
    ): Promise<Response> => {
      sent.push(
        input instanceof Request ? input : new Request(input.toString(), init),
      );
      const body = new ReadableStream<Uint8Array>({
        start(controller) {
          controller.enqueue(
            encoder.encode(
              `: connected\n\nevent: transition\nid: ${FRAME.ts}\ndata: ${JSON.stringify(FRAME)}\n\nevent: end\ndata: {}\n\nevent: transition\ndata: ${JSON.stringify({ ...FRAME, seq: 2 })}\n\n`,
            ),
          );
        },
        cancel() {
          released = true;
        },
      });
      return new Response(body, {
        headers: { "content-type": "text/event-stream" },
      });
    };
    const client = createClient({
      url: BASE,
      apiKey: API_KEY,
      fetch: Object.assign(fetchStub, { preconnect: fetch.preconnect }),
    });
    return { client, sent, isReleased: () => released };
  }

  test("`event: end` ends the watch after one request, releases the body, and nothing after it arrives", async () => {
    const { client, sent, isReleased } = streamingClient();

    const frames = [];
    for await (const frame of client.runs.watchTransitions()) {
      frames.push(frame);
    }

    expect(frames).toEqual([FRAME]);
    expect(sent).toHaveLength(1);
    expect(sent[0]?.url).toBe(`${BASE}/runs/stream`);
    expect(isReleased()).toBe(true);
  });
});
