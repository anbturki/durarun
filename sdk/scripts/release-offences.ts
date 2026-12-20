import { RELEASE_ENTRIES } from "./release-entries";

export interface PackedFile {
  readonly path: string;
  readonly text: string;
}

/** Apache-2.0 section 4(d): a NOTICE that exists travels with every redistribution, beside the license. */
const LICENSE_FILES = ["LICENSE", "NOTICE"] as const;
const TOP_LEVEL_FILES = [
  "package.json",
  "README.md",
  ...LICENSE_FILES,
] as const;
const DIST_FILE = /^dist\/[\w./-]+\.(js|d\.ts)$/;
/** npm trusted publishing and provenance both refuse a package whose `repository` does not name the publishing repository. */
const MANIFEST_REQUIRED_FIELDS = ["version", "repository"] as const;
const MANIFEST_BANNED_FIELDS = [
  "private",
  "scripts",
  "dependencies",
  "devDependencies",
  "peerDependencies",
  "optionalDependencies",
] as const;

/** Text no published file may carry: internal source paths, engine source files and source maps. */
export const INTERNAL_TEXT = [
  /\/internal\//,
  /\w\.go\b/,
  /sourceMappingURL/,
] as const;

const MODULE_SPECIFIERS = [
  /^\s*(?:import|export)\b[^;'"]*?\bfrom\s*["']([^"'\n]+)["']/gm,
  /^\s*import\s*["']([^"'\n]+)["']/gm,
  /\bimport\(\s*["']([^"'\n]+)["']\s*\)/g,
] as const;

function isAllowedPath(path: string) {
  return TOP_LEVEL_FILES.some((file) => file === path) || DIST_FILE.test(path);
}

function isSelfContained(specifier: string) {
  return (
    specifier.startsWith("./") ||
    specifier.startsWith("../") ||
    specifier.startsWith("node:")
  );
}

function importOffences(file: PackedFile) {
  return MODULE_SPECIFIERS.flatMap((pattern) => [
    ...file.text.matchAll(pattern),
  ])
    .map((match) => match[1] ?? "")
    .filter((specifier) => !isSelfContained(specifier))
    .map((specifier) => `${file.path} imports ${specifier}`);
}

function textOffences(file: PackedFile) {
  return INTERNAL_TEXT.filter((pattern) => pattern.test(file.text)).map(
    (pattern) => `${file.path} contains ${pattern}`,
  );
}

function manifestOffences(manifest: Record<string, unknown>) {
  const banned = MANIFEST_BANNED_FIELDS.filter(
    (field) => manifest[field] !== undefined,
  ).map((field) => `package.json has "${field}"`);
  const missing = MANIFEST_REQUIRED_FIELDS.filter(
    (field) => manifest[field] === undefined,
  ).map((field) => `package.json has no "${field}"`);
  return [...banned, ...missing];
}

function missingEntryOffences(paths: ReadonlySet<string>) {
  const required = [
    ...LICENSE_FILES,
    ...RELEASE_ENTRIES.flatMap(({ file }) => [
      `dist/${file}.js`,
      `dist/${file}.d.ts`,
    ]),
  ];
  return required
    .filter((path) => !paths.has(path))
    .map((path) => `${path} is missing`);
}

/** Every reason the packed files are not fit to publish; empty when they are. */
export function releaseOffences(
  files: readonly PackedFile[],
  manifest: Record<string, unknown>,
) {
  const paths = new Set(files.map((file) => file.path));
  const contentOffences = files.flatMap((file) => [
    ...(isAllowedPath(file.path) ? [] : [`${file.path} is not publishable`]),
    ...(file.path.startsWith("dist/") ? importOffences(file) : []),
    ...(file.path === "LICENSE" ? [] : textOffences(file)),
  ]);
  return [
    ...contentOffences,
    ...manifestOffences(manifest),
    ...missingEntryOffences(paths),
  ];
}
