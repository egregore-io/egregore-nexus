#!/usr/bin/env node
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { chmodSync, copyFileSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { join, relative, resolve, isAbsolute } from "node:path";
import { fileURLToPath } from "node:url";

export function recorderSource(directory, catalog = new URL("../plugins/official.json", import.meta.url)) {
  const plugin = JSON.parse(readFileSync(catalog, "utf8")).find(entry => entry.name === "pact-recorder");
  if (plugin?.distribution !== "optional" || !/^[a-f0-9]{40}$/.test(plugin.commit)) {
    throw new Error("Expected an optional pact-recorder with a full commit pin");
  }
  const root = resolve(directory);
  let subdir = root;
  if (plugin.path !== undefined) {
    if (typeof plugin.path !== "string" || !plugin.path.trim() || isAbsolute(plugin.path)) {
      throw new Error("Invalid pact-recorder path in official.json");
    }
    subdir = resolve(root, plugin.path);
    const rel = relative(root, subdir);
    if (rel === ".." || rel.startsWith("../") || rel.startsWith("..\\") || isAbsolute(rel)) {
      throw new Error("pact-recorder path must stay inside the checkout");
    }
  }
  const git = (...args) => execFileSync("git", ["-C", root, ...args], { encoding: "utf8" }).trim();
  if (git("rev-parse", "HEAD") !== plugin.commit || git("status", "--porcelain", "--untracked-files=all")) {
    throw new Error(`Expected a clean ${plugin.repo} checkout at ${plugin.commit}`);
  }
  return { root, subdir, plugin };
}

function build(directory, destination) {
  const { subdir, plugin } = recorderSource(directory);
  const cwd = join(subdir, "plugins", plugin.name);
  const manifest = JSON.parse(readFileSync(join(cwd, "nexus-plugin.json.template"), "utf8"));
  if (manifest.id !== plugin.name || manifest.package !== plugin.package) {
    throw new Error("Recorder manifest differs from the official plugin list");
  }
  const target = resolve(process.env.CARGO_TARGET_DIR || join(cwd, "target"));
  execFileSync("cargo", ["build", "--locked", "--release", "--target-dir", target], { cwd, stdio: "inherit" });
  const binary = "nexus-pact-recorder" + (process.platform === "win32" ? ".exe" : "");
  const output = join(destination, "bin", binary);
  mkdirSync(join(destination, "bin"), { recursive: true });
  copyFileSync(join(target, "release", binary), output);
  chmodSync(output, 0o755);
  manifest.binary = "bin/" + binary;
  manifest.files = { [manifest.binary]: createHash("sha256").update(readFileSync(output)).digest("hex") };
  writeFileSync(join(destination, "nexus-plugin.json"), JSON.stringify(manifest, null, 2) + "\n");
}

if (resolve(process.argv[1] ?? "") === fileURLToPath(import.meta.url)) {
  const args = process.argv.slice(2);
  if (args.includes("--help") || args.includes("-h")) {
    console.log("Usage: node scripts/recorder-package.mjs RECORDER_CHECKOUT OUTPUT_DIRECTORY");
  } else if (args.length !== 2) {
    throw new Error("Expected a recorder checkout and output directory. See --help.");
  } else {
    build(...args);
  }
}
