function scalarVersionVectors() {
  return [
    {
      id: "VV-01",
      input: null,
      compatible: true,
      why: "absent/null lenient",
    },
    {
      id: "VV-02",
      input: "",
      compatible: true,
      why: "empty string treated as absent",
    },
    {
      id: "VV-03",
      input: 1,
      compatible: true,
      why: "exact match to PROTOCOL_VERSION",
    },
    { id: "VV-04", input: 0, compatible: false, why: "present, != 1" },
    {
      id: "VV-05",
      input: 2,
      compatible: false,
      why: "present, != 1 (the v2 hard-cutover case)",
    },
    {
      id: "VV-06",
      input: 1.5,
      compatible: false,
      why: "not an integer (Number.isInteger fails)",
    },
  ];
}

function negotiateVectors() {
  return [
    {
      id: "VV-07",
      self: [1, 1],
      peer: { minProtocolVersion: 1, maxProtocolVersion: 1 },
      expected: 1,
      why: "trivial overlap, today's [1,1] world",
    },
    {
      id: "VV-08",
      self: [1, 2],
      peer: { minProtocolVersion: 1, maxProtocolVersion: 2 },
      expected: 2,
      why: "highest common version",
    },
    {
      id: "VV-09",
      self: [1, 2],
      peer: { minProtocolVersion: 1, maxProtocolVersion: 1 },
      expected: 1,
      why: "new engine + lagging runner degrades gracefully to 1",
    },
    {
      id: "VV-10",
      self: [2, 3],
      peer: { minProtocolVersion: 1, maxProtocolVersion: 1 },
      expected: null,
      why: "disjoint ranges: NO_OVERLAP -> typed error",
    },
    {
      id: "VV-11",
      self: [1, 2],
      peer: { protocolVersion: 1 },
      expected: 1,
      why: "legacy scalar-only peer: fall back to [1,1]",
    },
    {
      id: "VV-12",
      self: [1, 2],
      peer: {},
      expected: 1,
      why: "absent peer: lenient, assume [1,1], negotiates 1 (back-compat preserved)",
    },
    {
      id: "VV-13",
      self: [2, 2],
      peer: { protocolVersion: 1 },
      expected: null,
      why: "v1 dropped (min=2): a v1-only laggard is cleanly desupported with a typed no-overlap error",
    },
  ];
}

export function versionNegotiation() {
  return {
    source: "sdk/src/connect/connect.ts",
    rule: "compatible(v) := v is absent/null/empty  OR  (isInteger(v) AND v == 1)",
    vectors: scalarVersionVectors(),
    negotiate: {
      rule: "resolvePeerRange(peer) := maxProtocolVersion present ? [minProtocolVersion, maxProtocolVersion] : protocolVersion present ? [protocolVersion, protocolVersion] : [LEGACY_VERSION, LEGACY_VERSION]; negotiate(selfMin, selfMax, peerLo, peerHi) := let lo = max(selfMin, peerLo), hi = min(selfMax, peerHi) in hi >= lo ? hi : NO_OVERLAP. LEGACY_VERSION = 1 (absent peer assumed to speak exactly v1).",
      note: "Two-range negotiation (superset of the scalar predicate above). expected = the highest common version, or null for NO_OVERLAP (a typed error, never a silent drop). VV-01..06 stay green via resolvePeerRange's legacy/absent fallback.",
      vectors: negotiateVectors(),
    },
  };
}
