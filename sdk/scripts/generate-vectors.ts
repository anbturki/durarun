import { writeFile } from "node:fs/promises";
import { join } from "node:path";
import { CONFORMANCE_DIR, CONFORMANCE_FILES } from "./conformance-files";

for (const { name, build } of CONFORMANCE_FILES) {
  const output = join(CONFORMANCE_DIR, name);
  await writeFile(output, `${JSON.stringify(build(), null, 2)}\n`);
  process.stdout.write(`wrote ${output}\n`);
}
