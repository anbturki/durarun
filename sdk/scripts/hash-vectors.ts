import { createHash } from "node:crypto";

/** The reference digest: SHA-256 over the UTF-8 bytes, lowercase hex. Computed here, never through the SDK it checks. */
export function sha256Hex(name: string): string {
  return createHash("sha256").update(Buffer.from(name, "utf8")).digest("hex");
}

const NAME_DETAIL = {
  codepoints: "codepoints",
  bytes: "bytes",
  length: "length",
} as const;
type NameDetail = (typeof NAME_DETAIL)[keyof typeof NAME_DETAIL];

interface HashCase {
  readonly id: string;
  readonly name: string;
  readonly why: string;
  readonly authoritative?: true;
  readonly detail?: readonly NameDetail[];
}

export const CHARGE_HASH_NAME = "charge";
function codepointsOf(name: string): string {
  const points: string[] = [];
  for (const char of name) {
    const hex = (char.codePointAt(0) ?? 0).toString(16).toUpperCase();
    points.push(`U+${hex.padStart(4, "0")}`);
  }
  return points.join(" ");
}

export const HASH_CASES: readonly HashCase[] = [
  {
    id: "HV-01",
    name: CHARGE_HASH_NAME,
    why: "Canonical vector shared with the engine, which pins it in its own hash tests.",
    authoritative: true,
  },
  {
    id: "HV-02",
    name: "charge:1",
    why: "Canonical dedup vector (2nd use of 'charge'), pinned by the engine's hash tests.",
    authoritative: true,
  },
  {
    id: "HV-03",
    name: "charge:2",
    why: "Added coverage: 3rd use of 'charge'. Pins that the suffix is the raw 1-based repeat count with no zero-padding.",
  },
  {
    id: "HV-04",
    name: "ship",
    why: "Case-sensitivity pair (lower). MUST differ from HV-05.",
  },
  {
    id: "HV-05",
    name: "Ship",
    why: "Case-sensitivity pair (upper). Confirms no case-folding.",
  },
  {
    id: "HV-06",
    name: "",
    why: "Empty string edge. This is the SHA-256 of zero bytes; a non-JS SDK that special-cases empty input would diverge here.",
  },
  {
    id: "HV-07",
    name: " ",
    why: "Single ASCII space. Confirms no trimming/whitespace stripping before hashing.",
  },
  {
    id: "HV-08",
    name: "café",
    why: "Unicode Latin-1 accent. 'é' is U+00E9 PRECOMPOSED (2 UTF-8 bytes c3 a9). Pins that the id is hashed as precomposed UTF-8, not decomposed.",
    detail: [NAME_DETAIL.bytes],
  },
  {
    id: "HV-09",
    name: "café",
    why: "DECOMPOSED form of HV-08: 'e' + U+0301 COMBINING ACUTE. Byte-different from HV-08 and MUST hash differently. This is the critical no-normalization vector: an SDK that NFC-normalizes ids before hashing would collapse HV-08 and HV-09 to the same key and silently corrupt replay.",
    detail: [NAME_DETAIL.codepoints, NAME_DETAIL.bytes],
  },
  {
    id: "HV-10",
    name: "日本語",
    why: "Multi-byte CJK. Confirms UTF-8 (not UTF-16 / not per-language default) encoding.",
  },
  {
    id: "HV-11",
    name: "\u{1F680}",
    why: "Astral-plane emoji (4-byte UTF-8, surrogate pair in UTF-16). A JS SDK using String.length or Go code using rune count would still hash the same bytes; this pins that.",
    detail: [NAME_DETAIL.codepoints, NAME_DETAIL.bytes],
  },
  {
    id: "HV-12",
    name: "step:with:colons",
    why: "A human id that itself contains colons is hashed verbatim (its 1st use is bare). Confirms the ':n' dedup suffix is appended structurally by the dedup layer, never parsed out of the human id.",
  },
  {
    id: "HV-14",
    name: "Ünïçödé:1",
    why: "Unicode id carrying a dedup suffix. Confirms the suffix is appended to the UTF-8 id before hashing, not to some transcoded form.",
  },
  {
    id: "HV-15",
    name: "a".repeat(256),
    why: "Long id (256 'a'). Confirms no truncation / no length cap before hashing.",
    detail: [NAME_DETAIL.length],
  },
];

function hashVectorOf(entry: HashCase) {
  const detail = new Set(entry.detail ?? []);
  return {
    id: entry.id,
    name: entry.name,
    nameCodepoints: detail.has(NAME_DETAIL.codepoints)
      ? codepointsOf(entry.name)
      : undefined,
    nameBytesUtf8Hex: detail.has(NAME_DETAIL.bytes)
      ? Buffer.from(entry.name, "utf8").toString("hex")
      : undefined,
    nameLength: detail.has(NAME_DETAIL.length) ? entry.name.length : undefined,
    expected: sha256Hex(entry.name),
    why: entry.why,
    authoritative: entry.authoritative,
  };
}

const CHARGE_NAMES = ["charge", "charge:1", "charge:2"];
export const CHARGE_HASH = sha256Hex(CHARGE_HASH_NAME);

export function stepIdDedup() {
  return {
    source: "sdk/src/runtime/step-proxy.ts (createStepProxy)",
    algorithm:
      "Per-pass Map<string,int> 'seen', incremented SYNCHRONOUSLY at each dispatch (before any await). n = seen[id] (default 0); seen[id] = n+1; name = n==0 ? id : id + ':' + n. Then hashStepId(name).",
    vectors: [
      {
        id: "DV-01",
        calls: ["charge", "charge", "charge"],
        expectedNames: CHARGE_NAMES,
        expectedHashes: CHARGE_NAMES.map(sha256Hex),
        why: "First use bare, then :1, :2. The names feed hashStepId, matching HV-01/02/03.",
      },
      {
        id: "DV-02",
        calls: ["charge", "ship", "charge"],
        expectedNames: ["charge", "ship", "charge:1"],
        why: "The counter is per-id, not global. The intervening 'ship' does not advance 'charge''s counter.",
      },
      {
        id: "DV-04",
        note: "ORDERING INVARIANT (not a byte vector): given two concurrent branches (Promise.all / goroutines / asyncio.gather) that both call ctx.step.run('x'), the ':n' suffix MUST be assigned by dispatch order, decided synchronously before the step body is awaited - NOT by which branch completes first. A replay MUST produce the identical name->hash mapping regardless of completion order. Verified offline by driving dispatch from two interleaved coroutines and asserting stable names across 100 shuffled runs.",
      },
    ],
  };
}

export function stepIdHash() {
  return {
    algorithm: "lowercase_hex( SHA-256( utf8_bytes(name) ) )",
    source: "sdk/src/protocol/wire.ts (hashStepId)",
    rules: [
      "Input is the UTF-8 encoding of the *deduplicated* human step id (see stepIdDedup). No salt, no separators, no length prefix.",
      "Output is lowercase hex of the full 32-byte digest, always exactly 64 hex chars.",
      "Case-sensitive. No Unicode normalization (NFC/NFD/case-fold) is applied before hashing - hash the raw UTF-8 bytes.",
    ],
    vectors: HASH_CASES.map(hashVectorOf),
  };
}
