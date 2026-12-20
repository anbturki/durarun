import { defineConfig } from "tsdown";
import { RELEASE_DIST_DIR, RELEASE_ENTRIES } from "./scripts/release-entries";

export default defineConfig({
  entry: Object.fromEntries(
    RELEASE_ENTRIES.map(({ file, source }) => [file, source]),
  ),
  outDir: RELEASE_DIST_DIR,
  format: "esm",
  platform: "node",
  target: "node20",
  fixedExtension: false,
  dts: true,
  sourcemap: false,
  treeshake: { propertyReadSideEffects: false },
  inputOptions: {
    optimization: { inlineConst: { mode: "all", pass: 3 } },
  },
  minify: {
    compress: { treeshake: { propertyReadSideEffects: false } },
    mangle: false,
    codegen: { removeWhitespace: false },
  },
  outputOptions: { comments: { jsdoc: false, legal: true, annotation: true } },
});
