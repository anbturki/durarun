import { describe, expect, test } from "bun:test";
import { join } from "node:path";
import golden from "../../conformance/golden-vectors.json";
import { CONFORMANCE_DIR, CONFORMANCE_FILES } from "./conformance-files";
import { HASH_CASES } from "./hash-vectors";

describe("conformance vectors", () => {
  test.each(CONFORMANCE_FILES)(
    "$name matches its source; run `bun run vectors:generate` after changing it",
    async ({ name, build }) => {
      const committed: unknown = await Bun.file(
        join(CONFORMANCE_DIR, name),
      ).json();
      expect(build()).toEqual(committed);
    },
  );

  test("hash vector ids are unique", () => {
    const ids = HASH_CASES.map((entry) => entry.id);
    expect(new Set(ids).size).toBe(ids.length);
  });

  test("the canonical hashes the engine pins stay what they were", () => {
    const authoritative = golden.stepIdHash.vectors
      .filter((vector) => vector.authoritative === true)
      .map(({ name, expected }) => ({ name, expected }));
    expect(authoritative).toEqual([
      {
        name: "charge",
        expected:
          "97488fbab3282166738a47c2f619037228568494475d4ac107c46c02678cb728",
      },
      {
        name: "charge:1",
        expected:
          "c4cf5b994d81d4e39be60158eab188add2e93d67e41fa26eaa35ebd4151c2834",
      },
    ]);
  });
});
