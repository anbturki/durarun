import { describe, expect, test } from "bun:test";
import golden from "../../../conformance/golden-vectors.json";
import { registerPayloadOf } from "../connect/register";
import { defineWorkflow, type WebhookSendInput } from "../define/workflow";
import { executePass } from "../runtime/execute";
import { createStepProxy } from "../runtime/step-proxy";
import { PLAIN_WORKER } from "../runtime/worker-extension";
import {
  hashStepId,
  type InvokeRequest,
  isEnvelope,
  isInvokeRequest,
  isObjectRecord,
  MESSAGE_TYPE,
} from "./wire";

const CHARGE = "charge";
const CHARGE_RESULT = { chargeId: "ch_1" };

interface Identified {
  readonly id: string;
}

function vectorOf<T extends Identified>(vectors: readonly T[], id: string): T {
  const found = vectors.find((vector) => vector.id === id);
  if (found === undefined) throw new Error(`no vector ${id}`);
  return found;
}

function onTheWire(value: unknown): unknown {
  return JSON.parse(JSON.stringify(value));
}

function invokeOf(frame: unknown): InvokeRequest {
  if (!isEnvelope(frame) || !isInvokeRequest(frame.payload)) {
    throw new Error("not an invoke frame");
  }
  return frame.payload;
}

function stringField(record: Record<string, unknown>, key: string) {
  const value = record[key];
  return typeof value === "string" ? value : undefined;
}

/** The vector's language-neutral send, read into this SDK's input. */
function sendInputOf(send: unknown): WebhookSendInput {
  if (!isObjectRecord(send)) throw new Error("send is not an object");
  const url = stringField(send, "url");
  if (url !== undefined) return { url, data: send.data };
  const endpointId = stringField(send, "endpointId");
  if (endpointId === undefined) throw new Error("send names no target");
  return { endpointId, type: stringField(send, "type"), data: send.data };
}

const fulfill = defineWorkflow({
  name: "fulfill",
  triggers: [{ event: "order.created" }],
  handler: async ({ step }) => step.run(CHARGE, async () => CHARGE_RESULT),
});
const onOrderCreated = defineWorkflow({
  name: "order.created",
  handler: async ({ step }) => step.run(CHARGE, async () => CHARGE_RESULT),
});
const workflows = new Map([
  [fulfill.name, fulfill],
  [onOrderCreated.name, onOrderCreated],
]);

async function passOf(request: InvokeRequest) {
  return onTheWire(await executePass(workflows, request, {}, PLAIN_WORKER));
}

describe("golden vectors: step ids", () => {
  test("hashStepId reproduces every hash vector", () => {
    for (const vector of golden.stepIdHash.vectors) {
      expect({ id: vector.id, hash: hashStepId(vector.name) }).toEqual({
        id: vector.id,
        hash: vector.expected,
      });
    }
  });

  test("a name's listed bytes are its UTF-8 encoding", () => {
    for (const vector of golden.stepIdHash.vectors) {
      if (vector.nameBytesUtf8Hex === undefined) continue;
      const bytes = Buffer.from(vector.name, "utf8").toString("hex");
      expect({ id: vector.id, bytes }).toEqual({
        id: vector.id,
        bytes: vector.nameBytesUtf8Hex,
      });
    }
  });

  test("repeated step names get the suffixes the dedup vectors list", async () => {
    for (const vector of golden.stepIdDedup.vectors) {
      if (vector.calls === undefined) continue;
      const proxy = createStepProxy({});
      for (const call of vector.calls) void proxy.step.run(call, () => null);
      await Bun.sleep(0);
      const opcodes = proxy.opcodes();
      expect({
        id: vector.id,
        names: opcodes.map((opcode) => opcode.name),
      }).toEqual({ id: vector.id, names: vector.expectedNames });
      if (vector.expectedHashes === undefined) continue;
      expect(opcodes.map((opcode) => opcode.id)).toEqual(vector.expectedHashes);
    }
  });
});

describe("golden vectors: envelopes", () => {
  const vectors = golden.envelopes.vectors;

  test("the message types the vectors name are this SDK's", () => {
    const sdkTypes: readonly string[] = Object.values(MESSAGE_TYPE);
    for (const id of ["EV-01", "EV-04", "EV-05", "EV-07", "EV-11", "EV-12"]) {
      expect({
        id,
        known: sdkTypes.includes(vectorOf(vectors, id).type),
      }).toEqual({
        id,
        known: true,
      });
    }
  });

  test("EV-04: register sends the app, version 1 and the workflows, never a url, key fingerprint or lease", () => {
    const vector = vectorOf(vectors, "EV-04");
    const sent = registerPayloadOf(
      {
        app: vector.assert.app ?? "",
        runner: vector.message?.runner,
        workflows: [fulfill],
      },
      PLAIN_WORKER,
    );
    const wire = onTheWire(sent);
    expect(wire).toMatchObject({
      app: vector.assert.app,
      framework: vector.message?.framework,
      protocolVersion: vector.assert.protocolVersion,
      workflows: [{ name: vector.assert["workflows[0].name"] }],
    });
    expect(wire).not.toHaveProperty("url");
    expect(wire).not.toHaveProperty("keyFingerprint");
    expect(wire).not.toHaveProperty("leaseId");
  });

  test("EV-05 and EV-07: a memo hit replays and the pass is done with the data and logs", async () => {
    const pass = await passOf(invokeOf(vectorOf(vectors, "EV-05").frame));
    expect(pass).toEqual({
      status: vectorOf(vectors, "EV-07").status,
      body: { data: CHARGE_RESULT, logs: [] },
    });
  });

  test("EV-06: a pending memo blocks the branch and records no opcode, dispatched by event name", async () => {
    const pass = await passOf(invokeOf(vectorOf(vectors, "EV-06").frame));
    expect(pass).toEqual({
      status: vectorOf(vectors, "EV-08").status,
      body: { opcodes: [], logs: [] },
    });
  });

  test("EV-17: an onFailure handler reads the failed run's id from its context", async () => {
    let seen: string | undefined;
    const handled = defineWorkflow({
      name: "fulfill",
      handler: async () => null,
      onFailure: async (context) => {
        seen = context.sourceRunId;
        return null;
      },
    });
    const request = invokeOf(vectorOf(vectors, "EV-17").frame);
    await executePass(
      new Map([[handled.name, handled]]),
      request,
      {},
      PLAIN_WORKER,
    );
    expect(seen).toBe(request.ctx.sourceRunId);
    expect(seen).toBe("r1");
  });

  test("EV-08: a new step is a StepRun opcode under its hashed id", async () => {
    const request = invokeOf(vectorOf(vectors, "EV-05").frame);
    const vector = vectorOf(vectors, "EV-08");
    const pass = await passOf({ ...request, steps: {} });
    expect(pass).toEqual({
      status: vector.status,
      body: vector.message?.body,
    });
  });

  test("EV-09: a handler that throws fails the pass with its message and logs", async () => {
    const vector = vectorOf(vectors, "EV-09");
    const failing = defineWorkflow({
      name: "fulfill",
      handler: async () => {
        throw new Error(vector.assert["body.error"]);
      },
    });
    const request = invokeOf(vectorOf(vectors, "EV-05").frame);
    const pass = await executePass(
      new Map([[failing.name, failing]]),
      request,
      {},
      PLAIN_WORKER,
    );
    expect(onTheWire(pass)).toEqual({
      status: vector.status,
      body: vector.message?.body,
    });
  });

  test("EV-10: an unknown workflow is a bare 400 error", async () => {
    const vector = vectorOf(vectors, "EV-10");
    const request = invokeOf(vectorOf(vectors, "EV-05").frame);
    const pass = await passOf({
      ...request,
      ctx: { ...request.ctx, workflow: "ghost" },
    });
    expect(pass).toEqual({ status: vector.status, body: vector.message?.body });
  });

  test("EV-15: a malformed invoke fails the structural guard", () => {
    const frame = vectorOf(vectors, "EV-15").frame;
    expect(isEnvelope(frame)).toBe(true);
    expect(isEnvelope(frame) && isInvokeRequest(frame.payload)).toBe(false);
  });

  test("EV-16: a lease id is ignored and the invoke runs", async () => {
    const pass = await passOf(invokeOf(vectorOf(vectors, "EV-16").frame));
    expect(pass).toMatchObject({ status: vectorOf(vectors, "EV-10").status });
  });
});

describe("golden vectors: opcodes", () => {
  test("every opcode vector is a webhook send in one of its two forms", () => {
    const forms = golden.opcodes.vectors.map((vector) => ({
      call: vector.call,
      endpoint: "webhookEndpointId" in vector.opcode,
      url: "webhookUrl" in vector.opcode,
    }));
    expect(forms).toEqual([
      { call: "webhook.send", endpoint: true, url: false },
      { call: "webhook.send", endpoint: true, url: false },
      { call: "webhook.send", endpoint: false, url: true },
    ]);
  });

  test("webhook.send records exactly the opcode each vector lists", async () => {
    for (const vector of golden.opcodes.vectors) {
      const proxy = createStepProxy({});
      void proxy.webhook.send(vector.step, sendInputOf(vector.send));
      await Bun.sleep(0);
      expect({
        id: vector.id,
        opcodes: onTheWire(proxy.opcodes()),
      }).toStrictEqual({
        id: vector.id,
        opcodes: [vector.opcode],
      });
    }
  });
});
