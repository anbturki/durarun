import { copyFile } from "node:fs/promises";
import { resolve } from "node:path";
import { RELEASE_ENTRIES, RELEASE_STAGE_DIR } from "./release-entries";

/** Files copied next to `dist/` in the staged package: where each is read from, relative to the package, and its name there. */
export const RELEASE_COPIED_FILES = [
  { from: "../LICENSE", to: "LICENSE" },
  { from: "../NOTICE", to: "NOTICE" },
  { from: "README.md", to: "README.md" },
] as const;

const NODE_ENGINE = ">=22";
const BUNDLED_FIELDS = [
  "dependencies",
  "peerDependencies",
  "optionalDependencies",
] as const;

export interface SourceManifest {
  readonly name: string;
  readonly version?: string;
  readonly description?: string;
  readonly license?: string;
  readonly [field: string]: unknown;
}

function exportsOf() {
  return Object.fromEntries(
    RELEASE_ENTRIES.map(({ subpath, file }) => [
      subpath,
      {
        types: `./dist/${file}.d.ts`,
        import: `./dist/${file}.js`,
        default: `./dist/${file}.js`,
      },
    ]),
  );
}

/** The published manifest: no `scripts` or dependencies; the package runs on its own `dist`. */
export function publishedManifestOf(source: SourceManifest) {
  const runtime = BUNDLED_FIELDS.filter((field) => source[field] !== undefined);
  if (runtime.length > 0) {
    throw new Error(
      `${source.name} declares ${runtime.join(", ")}; the published package bundles everything, so move them to devDependencies`,
    );
  }
  if (!source.version) throw new Error(`${source.name} has no version`);
  return {
    name: source.name,
    version: source.version,
    description: source.description,
    license: source.license,
    repository: source.repository,
    type: "module",
    sideEffects: false,
    exports: exportsOf(),
    files: ["dist", "NOTICE"],
    engines: { node: NODE_ENGINE },
  };
}

async function stageRelease(packageDir: string) {
  const stageDir = resolve(packageDir, RELEASE_STAGE_DIR);
  const source: SourceManifest = await Bun.file(
    resolve(packageDir, "package.json"),
  ).json();
  const manifest = publishedManifestOf(source);
  await Bun.write(
    resolve(stageDir, "package.json"),
    `${JSON.stringify(manifest, null, 2)}\n`,
  );
  for (const { from, to } of RELEASE_COPIED_FILES) {
    await copyFile(resolve(packageDir, from), resolve(stageDir, to));
  }
}

if (import.meta.main) {
  await stageRelease(resolve(import.meta.dir, ".."));
}
