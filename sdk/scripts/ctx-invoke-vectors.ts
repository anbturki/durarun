import { MESSAGE_TYPE } from "../src/protocol/wire";

function onFailureInvokeVector() {
  return {
    id: "EV-17",
    dir: "decode",
    type: MESSAGE_TYPE.invoke,
    frame: {
      type: MESSAGE_TYPE.invoke,
      id: "inv-f",
      payload: {
        event: { name: "order.created", data: {} },
        steps: {},
        ctx: {
          runId: "r3",
          workflow: "fulfill",
          attempt: 1,
          app: "orders",
          onFailure: true,
          error: { message: "charge declined" },
          sourceRunId: "r1",
        },
      },
    },
    assert: { "ctx.sourceRunId": "r1", "ctx.onFailure": true },
    why: "An onFailure invoke names the failed run in ctx.sourceRunId; every other run omits it.",
  };
}

function runDepthInvokeVector() {
  return {
    id: "EV-18",
    dir: "decode",
    type: MESSAGE_TYPE.invoke,
    frame: {
      type: MESSAGE_TYPE.invoke,
      id: "inv-d",
      payload: {
        event: { name: "order.split.run", data: { order: "o1" } },
        steps: {},
        ctx: {
          runId: "r4",
          workflow: "order.split",
          attempt: 1,
          app: "orders",
          depth: 3,
        },
      },
    },
    assert: { "ctx.depth": 3 },
    why: "A run another run started (step.runWorkflow, step.emit, a run event) carries the engine's count of that nesting in ctx.depth; a run nothing started omits it, read as 0.",
  };
}

/** The invoke vectors that pin a field of ctx. */
export function ctxInvokeVectors() {
  return [onFailureInvokeVector(), runDepthInvokeVector()];
}
