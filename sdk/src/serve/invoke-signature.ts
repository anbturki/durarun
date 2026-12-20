import {
  INVOKE_MAX_SKEW_SECONDS,
  INVOKE_MIN_SIGNING_KEY_BYTES,
  INVOKE_REFUSAL,
  INVOKE_SIGNATURE_VERSION,
  type InvokeRefusal,
} from "../constants";
import {
  createMemoryReplayStore,
  DEFAULT_REPLAY_MAX_ENTRIES,
  DEFAULT_REPLAY_MAX_ENTRIES_PER_NAMESPACE,
  type InvokeReplayStore,
  REPLAY_TAKE,
  replayExpiryOf,
} from "./invoke-replays";

export type Bytes = Uint8Array<ArrayBuffer>;

export type InvokeKeyResolver = (
  namespaceId: string,
) => readonly Bytes[] | Promise<readonly Bytes[]>;

export interface InvokeCheckInput {
  readonly namespaceId: string;
  readonly signatureHeader: string | null;
  readonly body: Bytes;
}

export type InvokeVerdict =
  | { readonly ok: true }
  | { readonly ok: false; readonly refusal: InvokeRefusal };

export interface InvokeVerifier {
  verify(input: InvokeCheckInput): Promise<InvokeVerdict>;
}

export interface InvokeVerifierOptions {
  readonly now?: () => Date;
  /** Where taken invokes are kept; an in-process store when omitted, which is right for one host process only. */
  readonly replays?: InvokeReplayStore;
}

const MS_PER_SECOND = 1_000;
const MAX_SIGNATURES = 2;
const TIMESTAMP = /^[0-9]{1,12}$/;
const SIGNATURE = /^[0-9a-f]{64}$/;
const KEY_BITS = 256;
const HEX_RADIX = 16;
const HEX_DIGITS_PER_BYTE = 2;
const NO_SALT = new Uint8Array(0);
const utf8 = new TextEncoder();

const accepted: InvokeVerdict = { ok: true };
const refused = (refusal: InvokeRefusal): InvokeVerdict => ({
  ok: false,
  refusal,
});

interface SignatureParts {
  readonly signedAtSeconds: number;
  readonly candidates: readonly Bytes[];
}

function bytesOfHex(hex: string): Bytes {
  const bytes = new Uint8Array(hex.length / HEX_DIGITS_PER_BYTE);
  for (let index = 0; index < bytes.length; index++) {
    const start = index * HEX_DIGITS_PER_BYTE;
    const pair = hex.slice(start, start + HEX_DIGITS_PER_BYTE);
    bytes[index] = Number.parseInt(pair, HEX_RADIX);
  }
  return bytes;
}

function hexOf(bytes: ArrayBuffer): string {
  const digits = Array.from(new Uint8Array(bytes), (byte) =>
    byte.toString(HEX_RADIX).padStart(HEX_DIGITS_PER_BYTE, "0"),
  );
  return digits.join("");
}

function partsOf(header: string): SignatureParts | null {
  let signedAt: string | null = null;
  const candidates: Bytes[] = [];
  for (const part of header.split("&")) {
    const [key, value, ...rest] = part.split("=");
    if (value === undefined || rest.length) return null;
    if (key === "t" && signedAt === null && TIMESTAMP.test(value)) {
      signedAt = value;
    } else if (key === "s" && SIGNATURE.test(value)) {
      candidates.push(bytesOfHex(value));
    } else {
      return null;
    }
  }
  const isComplete = signedAt !== null && candidates.length > 0;
  if (!isComplete || candidates.length > MAX_SIGNATURES) return null;
  return { signedAtSeconds: Number(signedAt), candidates };
}

function preimageOf(signedAtSeconds: number, body: Bytes): Bytes {
  const prefix = utf8.encode(`${INVOKE_SIGNATURE_VERSION}.${signedAtSeconds}.`);
  const preimage = new Uint8Array(prefix.length + body.length);
  preimage.set(prefix);
  preimage.set(body, prefix.length);
  return preimage;
}

async function matchesAny(
  keys: readonly Bytes[],
  parts: SignatureParts,
  body: Bytes,
): Promise<boolean> {
  const preimage = preimageOf(parts.signedAtSeconds, body);
  let isMatch = false;
  for (const rawKey of keys) {
    const key = await crypto.subtle.importKey(
      "raw",
      rawKey,
      { name: "HMAC", hash: "SHA-256" },
      false,
      ["verify"],
    );
    for (const candidate of parts.candidates) {
      const isValid = await crypto.subtle.verify(
        "HMAC",
        key,
        candidate,
        preimage,
      );
      isMatch = isMatch || isValid;
    }
  }
  return isMatch;
}

const REFUSAL_OF_TAKE = {
  [REPLAY_TAKE.taken]: null,
  [REPLAY_TAKE.repeated]: INVOKE_REFUSAL.signatureReplayed,
  [REPLAY_TAKE.full]: INVOKE_REFUSAL.replayStoreFull,
} as const;

async function replayKeyOf(input: InvokeCheckInput, signedAtSeconds: number) {
  const digest = await crypto.subtle.digest("SHA-256", input.body);
  return `${input.namespaceId}.${signedAtSeconds}.${hexOf(digest)}`;
}

/** The invoke's first use within its window: the key is the namespace, the timestamp and the body, so a second valid signature of the same invoke (a rotation's previous key) is the same invoke. */
async function firstUse(
  replays: InvokeReplayStore,
  input: InvokeCheckInput,
  signedAtSeconds: number,
): Promise<InvokeVerdict> {
  const take = await replays.take({
    namespaceId: input.namespaceId,
    key: await replayKeyOf(input, signedAtSeconds),
    expiresAtSeconds: replayExpiryOf(signedAtSeconds),
  });
  const refusal = REFUSAL_OF_TAKE[take];
  return refusal === null ? accepted : refused(refusal);
}

/** The engine's invoke check: `t=<unix seconds>&s=<hex>` over `v1.<t>.<body>`, within the window, under any key of the namespace, and never taken before inside the window; a resolver that throws or answers no key refuses. */
export function createInvokeVerifier(
  keys: InvokeKeyResolver,
  options: InvokeVerifierOptions = {},
): InvokeVerifier {
  if (typeof keys !== "function") {
    throw new Error("an invoke verifier needs a key resolver");
  }
  const now = options.now ?? (() => new Date());
  const replays =
    options.replays ??
    createMemoryReplayStore({
      maxEntries: DEFAULT_REPLAY_MAX_ENTRIES,
      maxEntriesPerNamespace: DEFAULT_REPLAY_MAX_ENTRIES_PER_NAMESPACE,
      now,
    });
  return {
    async verify(input) {
      if (input.signatureHeader === null) {
        return refused(INVOKE_REFUSAL.signatureMissing);
      }
      const parts = partsOf(input.signatureHeader);
      if (parts === null) {
        return refused(INVOKE_REFUSAL.signatureMalformed);
      }
      const nowSeconds = Math.floor(now().getTime() / MS_PER_SECOND);
      const skew = Math.abs(nowSeconds - parts.signedAtSeconds);
      if (skew > INVOKE_MAX_SKEW_SECONDS) {
        return refused(INVOKE_REFUSAL.signatureStale);
      }
      const live = await Promise.resolve(keys(input.namespaceId)).catch(
        () => [],
      );
      if (!(await matchesAny(live, parts, input.body))) {
        return refused(INVOKE_REFUSAL.signatureMismatch);
      }
      return firstUse(replays, input, parts.signedAtSeconds);
    },
  };
}

async function deriveKey(installKey: Bytes, info: Bytes): Promise<Bytes> {
  const material = await crypto.subtle.importKey(
    "raw",
    installKey,
    "HKDF",
    false,
    ["deriveBits"],
  );
  const bits = await crypto.subtle.deriveBits(
    { name: "HKDF", hash: "SHA-256", salt: NO_SALT, info },
    material,
    KEY_BITS,
  );
  return new Uint8Array(bits);
}

/** The install signing keys and the HKDF info the engine prefixes to a namespace id when it derives that namespace's key. */
export interface InvokeKeyDerivation {
  readonly infoPrefix: string;
  readonly installKey: string;
  /** Set during a rotation: it gives each namespace a second key. */
  readonly previousInstallKey?: string;
}

/** One key per namespace, HKDF-SHA256 over the install signing key as the engine derives it; the previous install key, set during a rotation, gives the second. Refuses a key under the engine's floor. */
export function deriveInvokeKeys({
  infoPrefix,
  installKey,
  previousInstallKey,
}: InvokeKeyDerivation): InvokeKeyResolver {
  const installs = [installKey, previousInstallKey]
    .filter((key): key is string => key !== undefined && key !== "")
    .map((key) => utf8.encode(key));
  const isFirmEnough = installs.every(
    (key) => key.length >= INVOKE_MIN_SIGNING_KEY_BYTES,
  );
  if (!installs.length || !isFirmEnough) {
    throw new Error("the install signing key is missing or too short");
  }
  return (namespaceId) => {
    const info = utf8.encode(`${infoPrefix}${namespaceId}`);
    return Promise.all(installs.map((install) => deriveKey(install, info)));
  };
}
