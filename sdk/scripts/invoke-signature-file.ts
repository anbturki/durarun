import { createHmac, hkdfSync } from "node:crypto";
import {
  INVOKE_MAX_SKEW_SECONDS,
  INVOKE_SIGNATURE_HEADER,
  INVOKE_SIGNATURE_VERSION,
  PROTOCOL_VERSION_HEADER,
} from "../src/constants";

/** The day the contract was written; fixed so the file regenerates byte for byte. */
const CONTRACT_DATE = "2026-12-08";

const KDF_INFO_PREFIX = "durarun.invoke.v1:";

const KEY_BYTES = 32;

const VECTOR = {
  installKey: "install-signing-key-of-32-bytes-or-more",
  namespaceId: "ns_vector",
  signedAtSeconds: 1_765_000_000,
  body: '{"event":{"name":"order.created","data":null},"steps":{},"ctx":{"runId":"run_vector","app":"orders","attempt":1}}',
} as const;

function signatureOf() {
  const key = Buffer.from(
    hkdfSync(
      "sha256",
      Buffer.from(VECTOR.installKey),
      Buffer.alloc(0),
      Buffer.from(`${KDF_INFO_PREFIX}${VECTOR.namespaceId}`),
      KEY_BYTES,
    ),
  );
  const mac = createHmac("sha256", key);
  mac.update(
    `${INVOKE_SIGNATURE_VERSION}.${VECTOR.signedAtSeconds}.${VECTOR.body}`,
  );
  return mac.digest("hex");
}

/** `conformance/invoke-signature.json`: one HTTP invoke the engine signs and a host verifies to the same bytes. */
export function invokeSignatureFile() {
  return {
    "$schema-note":
      "One HTTP invoke both the engine's signer and a host's verifier derive and sign to the same bytes. Generated; never edited by hand.",
    meta: {
      contract: "durarun.invoke-signature.v1",
      generatedFrom:
        "sdk/scripts/generate-vectors.ts (bun run vectors:generate in sdk)",
      date: CONTRACT_DATE,
    },
    rules: [
      "A namespace's invoke key is HKDF-SHA256 over the install signing key, with no salt and kdfInfoPrefix plus the namespace id as info.",
      "The signature is HMAC-SHA256 over `v1.<t>.<body>` with that key, sent as `t=<t>&s=<hex>` in signatureHeader.",
      "A host takes an invoke only within maxSkewSeconds of its clock and never takes one signature twice.",
    ],
    kdfInfoPrefix: KDF_INFO_PREFIX,
    invoke: {
      signatureHeader: INVOKE_SIGNATURE_HEADER,
      protocolHeader: PROTOCOL_VERSION_HEADER,
      maxSkewSeconds: INVOKE_MAX_SKEW_SECONDS,
      vector: { ...VECTOR, signature: signatureOf() },
    },
  };
}
