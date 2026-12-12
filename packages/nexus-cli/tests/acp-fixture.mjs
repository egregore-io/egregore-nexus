import { createHash } from "node:crypto";
import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

const sha256 = bytes => createHash("sha256").update(bytes).digest("hex");

// Lightweight stand-in for the release builder. Never install adapters in launcher tests.
export function acpFixture(root, revision = "original", verify = false, spec) {
  if (!verify) mkdirSync(join(root, "bin"), { recursive: true });
  const files = ["bin/claude-agent-acp.mjs", "bin/codex-acp.mjs", "manifest.json"];
  const checksums = files.map(file => {
    const bytes = file === "manifest.json" && spec ? spec : JSON.stringify({ file, revision });
    if (!verify) writeFileSync(join(root, file), bytes, { mode: 0o755 });
    if (readFileSync(join(root, file), "utf8") !== bytes) throw new Error("stale ACP fixture");
    return `${sha256(bytes)}  ${file}\n`;
  }).join("");
  if (!verify) writeFileSync(join(root, "SHA256SUMS"), checksums);
  if (readFileSync(join(root, "SHA256SUMS"), "utf8") !== checksums) throw new Error("stale ACP checksums");
  return sha256(checksums);
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  if (!process.argv.includes("--dest")) throw new Error("missing ACP destination");
  const spec = process.env.FIXTURE_ACP_SPEC;
  acpFixture(process.argv[process.argv.indexOf("--dest") + 1], "original", process.argv.includes("--verify"),
    spec && readFileSync(spec, "utf8"));
}
