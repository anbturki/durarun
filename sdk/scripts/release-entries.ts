/** Where `release:build` stages the publishable package; `npm publish` runs from here. */
export const RELEASE_STAGE_DIR = "out";
export const RELEASE_DIST_DIR = `${RELEASE_STAGE_DIR}/dist`;

/** One row per subpath in the source manifest's `exports`; the published manifest points each at `dist/<file>`. */
export const RELEASE_ENTRIES = [
  { subpath: ".", file: "index", source: "src/index.ts" },
  { subpath: "./client", file: "client/index", source: "src/client/index.ts" },
  { subpath: "./serve", file: "serve/index", source: "src/serve/index.ts" },
  {
    subpath: "./constants",
    file: "constants/index",
    source: "src/constants/index.ts",
  },
  { subpath: "./extend", file: "extend", source: "src/extend.ts" },
] as const;
