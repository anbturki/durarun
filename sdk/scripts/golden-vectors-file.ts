import {
  CONNECT_SUBPROTOCOL,
  MAX_PROTOCOL_VERSION,
  MESSAGE_TYPE,
  OPCODE,
  PASS_STATUS,
} from "../src/protocol/wire";
import { ctxInvokeVectors } from "./ctx-invoke-vectors";
import {
  CHARGE_HASH,
  CHARGE_HASH_NAME,
  sha256Hex,
  stepIdDedup,
  stepIdHash,
} from "./hash-vectors";
import { versionNegotiation } from "./version-vectors";

const WEBHOOK_STEP = "notify-billing";
const WEBHOOK_ENDPOINT_ID = "whe_0193a1b2c3d4";
const WEBHOOK_URL = "https://example.com/hooks/orders";
const WEBHOOK_DATA = { orderId: "ord_1", total: 42 };

function helloVectors() {
  return [
    {
      id: "EV-01",
      dir: "decode",
      type: MESSAGE_TYPE.hello,
      frame: {
        type: MESSAGE_TYPE.hello,
        payload: {
          protocol: CONNECT_SUBPROTOCOL,
          protocolVersion: 1,
          heartbeatMs: 30000,
        },
      },
      assert: { protocolVersion: 1, compatible: true, pingIntervalCap: 30000 },
      why: "Engine's first frame. Runner must accept protocolVersion 1 and cap its ping interval at min(configured, heartbeatMs).",
    },
    {
      id: "EV-02",
      dir: "decode",
      type: MESSAGE_TYPE.hello,
      frame: { type: MESSAGE_TYPE.hello, payload: { heartbeatMs: 30000 } },
      assert: { protocolVersion: "absent", compatible: true },
      why: "Absent protocolVersion is compatible (lenient on absence). A polyglot SDK MUST NOT require the field.",
    },
    {
      id: "EV-03",
      dir: "decode",
      type: MESSAGE_TYPE.hello,
      frame: {
        type: MESSAGE_TYPE.hello,
        payload: { protocolVersion: 2, heartbeatMs: 30000 },
      },
      assert: { compatible: false, action: "close-and-suppress-reconnect" },
      why: "Present mismatch is fail-closed. Runner logs, sets closed, closes the socket.",
    },
  ];
}

function registerVector() {
  return {
    id: "EV-04",
    dir: "encode",
    type: MESSAGE_TYPE.register,
    message: {
      app: "orders",
      runner: "orders-1",
      framework: "connect",
      protocolVersion: 1,
      workflows: [{ name: "fulfill", triggers: [{ event: "order.created" }] }],
    },
    assert: {
      app: "orders",
      protocolVersion: 1,
      "workflows[0].name": "fulfill",
      url: "absent",
      keyFingerprint: "absent",
      leaseId: "absent",
    },
    why: "Connect register omits url and keyFingerprint. protocolVersion 1 always sent.",
  };
}

function invokeDecodeVectors() {
  return [
    {
      id: "EV-05",
      dir: "decode",
      type: MESSAGE_TYPE.invoke,
      frame: {
        type: MESSAGE_TYPE.invoke,
        id: "inv-abc",
        payload: {
          event: { name: "order.created", data: { id: "o1" } },
          steps: { [CHARGE_HASH]: { data: { chargeId: "ch_1" } } },
          ctx: { runId: "r1", workflow: "fulfill", attempt: 1, app: "orders" },
        },
      },
      assert: {
        envelopeId: "inv-abc",
        "event.name": "order.created",
        memoHit: "charge->{chargeId:ch_1}",
        workflowDispatchKey: "fulfill",
      },
      why: "One replay pass with a memo hit on 'charge'. envelope.id MUST be echoed verbatim on the result. workflow (not event.name) is the dispatch key.",
    },
    {
      id: "EV-06",
      dir: "decode",
      type: MESSAGE_TYPE.invoke,
      frame: {
        type: MESSAGE_TYPE.invoke,
        id: "inv-p",
        payload: {
          event: { name: "order.created", data: {} },
          steps: { [CHARGE_HASH]: { pending: true } },
          ctx: { runId: "r2", attempt: 1, app: "orders" },
        },
      },
      assert: { memoState: "pending", action: "block-branch-emit-no-opcode" },
      why: "A pending memo MUST block that branch and emit no opcode (parked engine-side). Also: ctx.workflow absent -> event.name is the dispatch key.",
    },
    ...ctxInvokeVectors(),
  ];
}

function passResultVectors() {
  return [
    {
      id: "EV-07",
      dir: "encode",
      type: MESSAGE_TYPE.result,
      status: PASS_STATUS.done,
      message: {
        envelopeId: "inv-abc",
        status: PASS_STATUS.done,
        body: { data: { ok: true }, logs: [] },
      },
      assert: {
        envelopeId: "inv-abc",
        status: PASS_STATUS.done,
        "body.data": { ok: true },
        "body.logs": "array",
      },
      why: "Pass done (v1 object-wrapped body). envelope.id echoes the invoke.",
    },
    {
      id: "EV-08",
      dir: "encode",
      type: MESSAGE_TYPE.result,
      status: PASS_STATUS.discovered,
      message: {
        envelopeId: "inv-abc",
        status: PASS_STATUS.discovered,
        body: {
          opcodes: [
            {
              op: OPCODE.stepRun,
              id: CHARGE_HASH,
              name: CHARGE_HASH_NAME,
              data: { chargeId: "ch_1" },
            },
          ],
          logs: [],
        },
      },
      assert: {
        status: PASS_STATUS.discovered,
        "body.opcodes[0].op": OPCODE.stepRun,
        "body.opcodes[0].id": "hash(charge)",
      },
      why: "Newly-discovered step(s). Opcode.id is the hashed step id. Engine allocates index/attempt (runner MUST NOT send them).",
    },
  ];
}

function errorResultVectors() {
  return [
    {
      id: "EV-09",
      dir: "encode",
      type: MESSAGE_TYPE.result,
      status: PASS_STATUS.failed,
      message: {
        envelopeId: "inv-abc",
        status: PASS_STATUS.failed,
        body: { error: "boom", logs: [] },
      },
      assert: {
        status: PASS_STATUS.failed,
        retriable: true,
        "body.error": "boom",
      },
      why: "Handler threw. >=500 is retriable. Logs up to the throw still ship.",
    },
    {
      id: "EV-10",
      dir: "encode",
      type: MESSAGE_TYPE.result,
      status: PASS_STATUS.badRequest,
      message: {
        envelopeId: "inv-abc",
        status: PASS_STATUS.badRequest,
        body: { error: "unknown workflow: ghost" },
      },
      assert: {
        status: PASS_STATUS.badRequest,
        retriable: false,
        "body.error": "unknown workflow: ghost",
      },
      why: "Unknown dispatch key. 4xx is non-retriable. Note the 400 body is bare {error} (no logs).",
    },
  ];
}

function resultVectors() {
  return [...passResultVectors(), ...errorResultVectors()];
}

function livenessVectors() {
  return [
    {
      id: "EV-11",
      dir: "encode",
      type: MESSAGE_TYPE.ping,
      message: { type: MESSAGE_TYPE.ping },
      assert: { type: MESSAGE_TYPE.ping, payload: "absent" },
      why: "App-level liveness probe, runner->engine only, no payload.",
    },
    {
      id: "EV-12",
      dir: "decode",
      type: MESSAGE_TYPE.pong,
      frame: { type: MESSAGE_TYPE.pong },
      assert: { action: "clear-pong-watchdog-then-drop" },
      why: "Engine->runner only. Any inbound frame clears the watchdog; a pong is dropped after clearing. The runner MUST NEVER send a pong.",
    },
    {
      id: "EV-13",
      dir: "encode",
      type: "stream.chunk",
      message: {
        type: "stream.chunk",
        payload: {
          runId: "r1",
          step: "draft",
          attempt: 1,
          index: 0,
          delta: "Hel",
          ttftMs: 42,
        },
      },
      assert: { runId: "r1", index: 0, delta: "Hel", ttftMs: 42 },
      why: "Self-addressed by runId (the engine keeps no invoke->run map). Fire-and-forget; ttftMs only on the first chunk.",
    },
  ];
}

function ignoredFrameVectors() {
  return [
    {
      id: "EV-14",
      dir: "decode",
      type: "unknown",
      frame: { type: "definitely.not.a.real.type", payload: {} },
      assert: { action: "ignore-keep-socket-open" },
      why: "Unknown type is ignored by both sides (no switch default). MUST NOT close the socket.",
    },
    {
      id: "EV-15",
      dir: "decode",
      type: MESSAGE_TYPE.invoke,
      frame: {
        type: MESSAGE_TYPE.invoke,
        id: "inv-bad",
        payload: { event: "not-an-object", steps: null, ctx: 3 },
      },
      assert: { action: "drop-frame-log-keep-socket-open" },
      why: "Malformed invoke body (event/steps/ctx not all objects). Structural guard drops it with a log, socket stays open.",
    },
    {
      id: "EV-16",
      dir: "decode",
      type: MESSAGE_TYPE.invoke,
      frame: {
        type: MESSAGE_TYPE.invoke,
        id: "inv-lease",
        leaseId: "should-be-ignored",
        payload: {
          event: { name: "e", data: {} },
          steps: {},
          ctx: { runId: "r3", attempt: 1, app: "orders" },
        },
      },
      assert: { leaseId: "ignored", processedNormally: true },
      why: "leaseId is reserved/unused in v0; MUST be ignored on receipt.",
    },
  ];
}

function envelopes() {
  return {
    note: "Semantic round-trip vectors. 'decode' vectors: given this JSON frame, an SDK MUST parse the listed fields to the listed values. 'encode' vectors: given this logical message, an SDK MUST emit a frame that decodes back to these fields (key ORDER is not asserted; presence/absence and value/type ARE). leaseId MUST be omitted on send and ignored on receipt.",
    source:
      "sdk/src/connect/connect.ts, sdk/src/connect/register.ts, sdk/src/runtime/execute.ts, sdk/src/protocol/wire.ts",
    vectors: [
      ...helloVectors(),
      registerVector(),
      ...invokeDecodeVectors(),
      ...resultVectors(),
      ...livenessVectors(),
      ...ignoredFrameVectors(),
    ],
  };
}

function webhookOpcode(fields: Readonly<Record<string, unknown>>) {
  return {
    op: OPCODE.webhook,
    id: sha256Hex(WEBHOOK_STEP),
    name: WEBHOOK_STEP,
    ...fields,
  };
}

function opcodes() {
  return {
    note: "Encode vectors for the opcodes a pass records. Given the call on step 'step' with the input 'send', an SDK MUST emit an opcode whose JSON is exactly 'opcode': every listed key with its value, and no other key (an absent optional field is not sent). The engine decodes 'opcode' and encodes it back unchanged.",
    source: "sdk/src/runtime/step-proxy.ts (webhook.send)",
    vectors: [
      {
        id: "OV-01",
        call: "webhook.send",
        step: WEBHOOK_STEP,
        send: {
          endpointId: WEBHOOK_ENDPOINT_ID,
          type: "order.paid",
          data: WEBHOOK_DATA,
        },
        opcode: webhookOpcode({
          webhookEndpointId: WEBHOOK_ENDPOINT_ID,
          webhookType: "order.paid",
          data: WEBHOOK_DATA,
        }),
        why: "Endpoint form: the engine delivers a Standard Webhooks envelope of webhookType carrying data, signed with the endpoint's secret.",
      },
      {
        id: "OV-02",
        call: "webhook.send",
        step: WEBHOOK_STEP,
        send: { endpointId: WEBHOOK_ENDPOINT_ID },
        opcode: webhookOpcode({ webhookEndpointId: WEBHOOK_ENDPOINT_ID }),
        why: "Endpoint form with no type and no data: webhookType and data are not sent at all, never sent empty.",
      },
      {
        id: "OV-03",
        call: "webhook.send",
        step: WEBHOOK_STEP,
        send: { url: WEBHOOK_URL, data: WEBHOOK_DATA },
        opcode: webhookOpcode({ webhookUrl: WEBHOOK_URL, data: WEBHOOK_DATA }),
        why: "URL form: data posted as the body to webhookUrl, unsigned. It carries no endpoint and no type: an opcode names exactly one target.",
      },
    ],
  };
}

/** `conformance/golden-vectors.json`, as JSON would write it: a key left undefined is not written. */
export function goldenVectorsFile(): unknown {
  const file = {
    "$schema-note":
      "Language-neutral golden fixtures for the connect protocol (v0). Every SDK's offline conformance tier MUST reproduce every value here. The step-id hash vectors are byte-exact (an SDK computes the hash and compares the hex string). The envelope and opcode vectors are semantic round-trip vectors (decode -> assert fields; encode -> assert fields present with the documented types) because byte-exact envelope equality would require a canonical JSON key order that the protocol does not mandate.",
    meta: {
      protocol: CONNECT_SUBPROTOCOL,
      protocolBodyVersion: MAX_PROTOCOL_VERSION,
      generatedBy:
        "bun run vectors:generate in sdk, from sdk/scripts/golden-vectors-file.ts",
    },
    stepIdHash: stepIdHash(),
    stepIdDedup: stepIdDedup(),
    envelopes: envelopes(),
    opcodes: opcodes(),
    versionNegotiation: versionNegotiation(),
  };
  return JSON.parse(JSON.stringify(file));
}
