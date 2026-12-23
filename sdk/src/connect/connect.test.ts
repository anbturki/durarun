import { expect, test } from "bun:test";
import type { ServerWebSocket } from "bun";
import { defineWorkflow } from "../define/workflow";
import {
  MAX_PROTOCOL_VERSION,
  MESSAGE_TYPE,
  PASS_STATUS,
} from "../protocol/wire";
import { connect } from "./connect";

const INVOKE = {
  event: { name: "job", data: {} },
  steps: {},
  ctx: { runId: "run-1", workflow: "job", attempt: 1, app: "test" },
};

test("a step that finishes while the worker reconnects does not end the worker", async () => {
  const stepStarted = Promise.withResolvers<void>();
  const stepMayFinish = Promise.withResolvers<void>();
  const redialled = Promise.withResolvers<void>();
  const redialMayOpen = Promise.withResolvers<void>();
  const answered = Promise.withResolvers<{ id: string; status: number }>();
  const sockets: ServerWebSocket<undefined>[] = [];
  let dials = 0;

  const engine = Bun.serve({
    port: 0,
    hostname: "127.0.0.1",
    async fetch(request, server) {
      dials += 1;
      if (dials > 1) {
        redialled.resolve();
        await redialMayOpen.promise;
      }
      server.upgrade(request);
      return undefined;
    },
    websocket: {
      open(socket) {
        sockets.push(socket);
        const payload = { protocolVersion: MAX_PROTOCOL_VERSION };
        socket.send(JSON.stringify({ type: MESSAGE_TYPE.hello, payload }));
      },
      message(socket, data) {
        const frame = JSON.parse(String(data));
        if (frame.type === MESSAGE_TYPE.register) {
          const id = `pass-${sockets.length}`;
          const invoke = { type: MESSAGE_TYPE.invoke, id, payload: INVOKE };
          socket.send(JSON.stringify(invoke));
        }
        if (frame.type === MESSAGE_TYPE.result) {
          answered.resolve({ id: frame.id, status: frame.payload.status });
        }
      },
    },
  });

  const job = defineWorkflow({
    name: "job",
    triggers: [{ event: "job" }],
    handler: ({ step }) =>
      step.run("slow", async () => {
        stepStarted.resolve();
        await stepMayFinish.promise;
        return "ok";
      }),
  });
  const worker = connect({
    url: `http://127.0.0.1:${engine.port}/workflows/v1`,
    apiKey: "key",
    app: "test",
    workflows: [job],
    reconnect: { initialDelayMs: 1, maxDelayMs: 1 },
  });

  await stepStarted.promise;
  sockets[0]?.terminate();
  await redialled.promise;
  stepMayFinish.resolve();
  await Bun.sleep(50);
  redialMayOpen.resolve();

  expect(await answered.promise).toEqual({
    id: "pass-2",
    status: PASS_STATUS.discovered,
  });
  worker.close();
  await engine.stop(true);
});
