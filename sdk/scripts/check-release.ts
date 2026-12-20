import { resolve } from "node:path";
import { RELEASE_STAGE_DIR } from "./release-entries";
import { type PackedFile, releaseOffences } from "./release-offences";

interface PackReport {
  readonly files: readonly { readonly path: string }[];
}

/** The file list `npm pack` would publish from the staged package, so the check reads what npm reads. */
function packedPaths(stageDir: string) {
  const pack = Bun.spawnSync(["npm", "pack", "--dry-run", "--json"], {
    cwd: stageDir,
    stderr: "pipe",
  });
  if (pack.exitCode !== 0) {
    throw new Error(`npm pack --dry-run failed: ${pack.stderr.toString()}`);
  }
  const [report]: PackReport[] = JSON.parse(pack.stdout.toString());
  if (!report) throw new Error("npm pack --dry-run reported no package");
  return report.files.map((file) => file.path);
}

async function checkRelease(stageDir: string) {
  const files: PackedFile[] = await Promise.all(
    packedPaths(stageDir).map(async (path) => ({
      path,
      text: await Bun.file(resolve(stageDir, path)).text(),
    })),
  );
  const manifest = await Bun.file(resolve(stageDir, "package.json")).json();
  return { files, offences: releaseOffences(files, manifest) };
}

if (import.meta.main) {
  const stageDir = resolve(import.meta.dir, "..", RELEASE_STAGE_DIR);
  const { files, offences } = await checkRelease(stageDir);
  for (const offence of offences) process.stderr.write(`${offence}\n`);
  if (offences.length > 0) process.exit(1);
  process.stdout.write(
    `${files.length} files fit to publish from ${stageDir}\n`,
  );
}
