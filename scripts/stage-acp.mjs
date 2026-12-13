#!/usr/bin/env node
// Only the build host resolves packages. The installed runtime needs Node, not npm.
import { execFileSync } from "node:child_process";
import { acpChecksums as checksums } from "../packages/nexus-cli/lib/native-package.mjs";
import { patchClaudeAcpSteering, patchCodexAcpSteering } from "./acp/patch-steering.mjs";
import {
  chmodSync,
  copyFileSync,
  existsSync,
  lstatSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  readdirSync,
  renameSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { basename, dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";

const here = dirname(fileURLToPath(import.meta.url));
const spec = readFileSync(join(here, "../core/crates/nexus-common/src/acp-manifest.json"), "utf8");
const rules = JSON.parse(spec);
const { values } = parseArgs({
  options: {
    dest: { type: "string" },
    verify: { type: "boolean" },
    help: { type: "boolean" },
  },
});
if (values.help) {
  console.log("Usage: node scripts/stage-acp.mjs --dest <runtime>/acp [--verify]");
  process.exit(0);
}
if (!values.dest || basename(values.dest) !== "acp") throw Error("specify --dest <runtime>/acp");
const dest = resolve(values.dest);

function verify(dir) {
  if (!lstatSync(dir).isDirectory() || readFileSync(join(dir, "manifest.json"), "utf8") !== spec)
    throw Error("ACP compatibility manifest mismatch");
  const expected = checksums(dir);
  if (readFileSync(join(dir, "SHA256SUMS"), "utf8") !== expected) throw Error("ACP checksums mismatch");
  for (const { bridge } of Object.values(rules)) {
    if (bridge && !lstatSync(join(dir, "bin", bridge + ".mjs")).isFile())
      throw Error("missing " + bridge);
  }
}

function build(work, out) {
  for (const file of ["package.json", "package-lock.json"])
    copyFileSync(join(here, "acp", file), join(work, file));
  execFileSync(
    process.platform === "win32" ? "npm.cmd" : "npm",
    ["ci", "--ignore-scripts", "--no-audit", "--no-fund", "--omit=optional", "--prefer-offline"],
    { cwd: work, stdio: "inherit", shell: process.platform === "win32" },
  );
  const require = createRequire(join(work, "package.json"));
  const esbuild = require("esbuild-wasm");
  mkdirSync(join(out, "bin"), { recursive: true });
  writeFileSync(join(out, "manifest.json"), spec);
  const licenses = new Set();
  for (const [harness, { bridge, version }] of Object.entries(rules)) {
    if (!bridge) continue;
    const pkg = "node_modules/@agentclientprotocol/" + bridge;
    const meta = require("./" + pkg + "/package.json");
    if (meta.version !== version) throw Error("wrong adapter: " + bridge);
    const variable = harness === "codex" ? "CODEX_PATH" : "CLAUDE_CODE_EXECUTABLE";
    const guard = "if (!process.env." + variable + ') throw Error("Nexus requires ' + variable + '");';
    const outfile = join(out, "bin", bridge + ".mjs");
    if (harness === "codex") {
      // This release is already a self-contained ESM build. Do not copy its
      // @openai/codex dependency or allow the unconfigured fallback.
      const source = patchCodexAcpSteering(
        readFileSync(join(work, pkg, meta.bin[bridge]), "utf8").replace(/^#!.*\n/, ""),
      );
      writeFileSync(outfile, guard + "\n" + source);
    } else {
      // Native Claude binaries are optional SDK dependencies, never inputs.
      const result = esbuild.buildSync({
        absWorkingDir: work,
        entryPoints: [pkg + "/" + meta.bin[bridge]],
        outfile,
        bundle: true,
        platform: "node",
        target: "node22",
        format: "esm",
        // The bridge applies managed settings to process.env at startup.
        // Bind CLI selection to the path Nexus already version-checked.
        define: { "process.env.CLAUDE_CODE_EXECUTABLE": "nexusClaudeExecutable" },
        metafile: true,
        banner: {
          js:
            guard +
            "\nconst nexusClaudeExecutable = process.env.CLAUDE_CODE_EXECUTABLE;" +
            '\nimport {createRequire as nexusRequire} from "node:module"; const require = nexusRequire(import.meta.url);',
        },
      });
      writeFileSync(outfile, patchClaudeAcpSteering(readFileSync(outfile, "utf8")));
      for (const file of Object.keys(result.metafile.inputs)) {
        const dep = file.match(/^node_modules\/((?:@[^/]+\/)?[^/]+)/)?.[1];
        if (
          !dep ||
          ![
            "@agentclientprotocol/claude-agent-acp",
            "@agentclientprotocol/sdk",
            "@anthropic-ai/claude-agent-sdk",
            "zod",
          ].includes(dep)
        )
          throw Error("unexpected Claude bundle input: " + file);
        licenses.add(dep);
      }
    }
    licenses.add(meta.name);
  }
  for (const name of licenses) {
    const directory = join(work, "node_modules", name);
    const file = readdirSync(directory).find((f) => /^license(\.md|\.txt)?$/i.test(f));
    if (!file) throw Error("missing license for " + name);
    copyFileSync(join(directory, file), join(out, "LICENSE-" + name.replace("/", "-")));
  }
  writeFileSync(join(out, "SHA256SUMS"), checksums(out));
  verify(out);
}

if (values.verify) verify(dest);
else {
  if (existsSync(dest)) throw Error("refusing to overwrite existing " + dest);
  mkdirSync(dirname(dest), { recursive: true });
  const work = mkdtempSync(join(tmpdir(), "nexus-acp-"));
  const out = mkdtempSync(join(dirname(dest), ".acp-stage-"));
  try {
    build(work, out);
    chmodSync(out, 0o755);
    renameSync(out, dest);
  } finally {
    rmSync(work, { recursive: true, force: true });
    rmSync(out, { recursive: true, force: true });
  }
}
