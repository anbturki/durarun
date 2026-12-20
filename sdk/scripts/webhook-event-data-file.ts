/** The day the contract was written; fixed so the file regenerates byte for byte. */
const CONTRACT_DATE = "2026-11-01";

const FIELD_TYPES = ["string", "integer", "boolean"] as const;
type FieldType = (typeof FIELD_TYPES)[number];
const FIELD_TYPE = {
  string: "string",
  integer: "integer",
  boolean: "boolean",
} as const satisfies Record<string, FieldType>;

const SHAPE = {
  endpoint: "endpoint",
  deliveryExhausted: "delivery_exhausted",
  thin: "thin",
} as const;

const EVENT_VERSION = 1;

const SHAPES = [
  {
    name: SHAPE.endpoint,
    events: [
      { type: "webhooks/endpoint.disabled", version: EVENT_VERSION },
      { type: "webhooks/endpoint.test", version: EVENT_VERSION },
    ],
    fields: [
      { name: "endpointId", type: FIELD_TYPE.string, required: true },
      { name: "reason", type: FIELD_TYPE.string, required: false },
    ],
  },
  {
    name: SHAPE.deliveryExhausted,
    events: [{ type: "webhooks/delivery.exhausted", version: EVENT_VERSION }],
    fields: [
      { name: "endpointId", type: FIELD_TYPE.string, required: true },
      { name: "deliveryId", type: FIELD_TYPE.string, required: true },
      { name: "eventId", type: FIELD_TYPE.string, required: true },
      { name: "eventType", type: FIELD_TYPE.string, required: true },
      { name: "attempts", type: FIELD_TYPE.integer, required: true },
    ],
  },
  {
    name: SHAPE.thin,
    events: [],
    fields: [
      { name: "eventId", type: FIELD_TYPE.string, required: true },
      { name: "subjectId", type: FIELD_TYPE.string, required: false },
      { name: "truncated", type: FIELD_TYPE.boolean, required: true },
    ],
  },
] as const;

const CASES = [
  {
    name: "endpoint disabled after failing",
    shape: SHAPE.endpoint,
    data: {
      endpointId: "0199a000-0000-7000-8000-000000000001",
      reason: "failing",
    },
  },
  {
    name: "endpoint disabled by 410 Gone",
    shape: SHAPE.endpoint,
    data: {
      endpointId: "0199a000-0000-7000-8000-000000000002",
      reason: "gone",
    },
  },
  {
    name: "endpoint test send",
    shape: SHAPE.endpoint,
    data: { endpointId: "0199a000-0000-7000-8000-000000000003" },
  },
  {
    name: "delivery exhausted",
    shape: SHAPE.deliveryExhausted,
    data: {
      endpointId: "0199a000-0000-7000-8000-000000000001",
      deliveryId: "0199a000-0000-7000-8000-000000000004",
      eventId: "0199a000-0000-7000-8000-000000000005",
      eventType: "order.created",
      attempts: 8,
    },
  },
  {
    name: "thin data naming its subject",
    shape: SHAPE.thin,
    data: {
      eventId: "0199a000-0000-7000-8000-000000000006",
      subjectId: "0199a000-0000-7000-8000-000000000007",
      truncated: true,
    },
  },
  {
    name: "thin data with no subject",
    shape: SHAPE.thin,
    data: { eventId: "0199a000-0000-7000-8000-000000000008", truncated: true },
  },
] as const;

/** `conformance/webhook-event-data.json`: the `data` of each webhook event the engine sends itself, and the thin data that replaces an event's own over the payload cap. */
export function webhookEventDataFile() {
  return {
    "$schema-note":
      "The data member of the webhook envelope for each event the engine sends itself, and the thin data. Generated; never edited by hand.",
    meta: {
      contract: "durarun.webhook-event-data.v1",
      generatedFrom:
        "sdk/scripts/generate-vectors.ts (bun run vectors:generate in sdk)",
      date: CONTRACT_DATE,
    },
    rules: [
      "Each shape names its fields in order; a field not required is left out when it has no value, never sent as null.",
      "A shape's events carry that data at the version listed; a change to a shape is a new version, never an edit.",
      "thin replaces the data of any event whose envelope is over the payload cap; truncated is always true.",
      "endpoint.reason is why the endpoint stopped receiving and is sent with webhooks/endpoint.disabled only.",
      "delivery_exhausted.eventType is the type of the event the delivery carried.",
    ],
    fieldTypes: [...FIELD_TYPES],
    shapes: SHAPES.map((shape) => ({
      name: shape.name,
      events: shape.events.map((event) => ({ ...event })),
      fields: shape.fields.map((field) => ({ ...field })),
    })),
    cases: CASES.map((entry) => ({ ...entry, data: { ...entry.data } })),
  };
}
