import assert from "node:assert/strict";
import {
  chmodSync, closeSync, copyFileSync, cpSync, existsSync, linkSync, mkdirSync,
  mkdtempSync, openSync, readFileSync, readdirSync, realpathSync, renameSync, rmSync, symlinkSync, writeFileSync,
} from "node:fs";
import { createHash } from "node:crypto";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { spawnSync } from "node:child_process";
import { fileURLToPath } from "node:url";
import test from "node:test";
import { materializeNativeBinary, resolveNativeBinary, selectedNativePackage } from "../lib/native-package.mjs";
import { platformTarget } from "../lib/platform-target.mjs";
import { acpFixture } from "./acp-fixture.mjs";

const currentHost = {
  platform: process.platform, arch: process.arch,
  glibcVersionRuntime: process.platform === "linux" ? process.report.getReport().header.glibcVersionRuntime : undefined,
};
const hosts = [
  { platform: "linux", arch: "x64", glibcVersionRuntime: "2.39" },
  { platform: "linux", arch: "arm64", glibcVersionRuntime: "2.39" },
  { platform: "darwin", arch: "x64" }, { platform: "darwin", arch: "arm64" },
  { platform: "win32", arch: "x64" },
];
function fixture(host = currentHost) {
  const directory = realpathSync(mkdtempSync(join(tmpdir(), "nexus-native-package-")));
  const packageRoot = join(directory, "facade");
  const target = platformTarget(host);
  const name = `@egregore/nexus-cli-${target}`;
  const optional = join(packageRoot, "node_modules", name);
  const binaryName = host.platform === "win32" ? "nexus.exe" : "nexus";
  const binary = join(optional, "bin", binaryName);
  const compatibility = join(packageRoot, "native", target, binaryName);
  const bytes = Buffer.from("#!/bin/sh\nprintf '0.2.4-fixture\\n'\n");
  mkdirSync(dirname(binary), { recursive: true });
  writeFileSync(join(packageRoot, "package.json"), JSON.stringify({
    name: "@egregore/nexus-cli", version: "0.2.4", optionalDependencies: { [name]: "0.2.4" },
  }));
  const manifest = { name, version: "0.2.4", os: [host.platform], cpu: [host.arch],
    ...(host.platform === "linux" ? { libc: ["glibc"] } : {}) };
  writeFileSync(join(optional, "package.json"), JSON.stringify(manifest));
  writeFileSync(binary, bytes); chmodSync(binary, 0o755);
  const integrity = { version: "0.2.4", target, sha256: createHash("sha256").update(bytes).digest("hex"),
    acpSha256: acpFixture(join(optional, "acp")) };
  writeFileSync(join(optional, "integrity.json"), JSON.stringify(integrity));
  return { directory, packageRoot, optional, binary, compatibility, bytes, manifest, integrity,
    options: { packageRoot, ...host }, close: () => rmSync(directory, { recursive: true, force: true }) };
}
function oldCompatibility(f) {
  mkdirSync(dirname(f.compatibility), { recursive: true });
  writeFileSync(f.compatibility, "old-running-binary"); chmodSync(f.compatibility, 0o755);
}
function code(expected) { return error => error.code === expected; }

for (const host of hosts) test(`selects and verifies only ${platformTarget(host)} metadata/binary`, () => {
  const f = fixture(host);
  try {
    const selected = selectedNativePackage(f.options);
    assert.equal(selected.binary, f.binary);
    assert.equal(selected.sha256, f.integrity.sha256);
    assert.equal(resolveNativeBinary({ ...f.options, env: {} }), f.binary);
    assert.equal(existsSync(f.compatibility), false); // --ignore-scripts has no materialized facade binary.
    assert.equal(materializeNativeBinary(f.options), f.compatibility);
    assert.deepEqual(readFileSync(f.compatibility), f.bytes);
    assert.equal(acpFixture(join(dirname(f.compatibility), "acp"), "original", true), f.integrity.acpSha256);
    assert.equal(resolveNativeBinary({ ...f.options, env: {} }), f.compatibility);
  } finally { f.close(); }
});

test("refuses missing, stale, or extra ACP files before replacing a captured runtime", () => {
  const f = fixture();
  try {
    oldCompatibility(f);
    const root = join(f.optional, "acp");
    for (const tamper of [
      () => rmSync(join(root, "bin/codex-acp.mjs")),
      () => writeFileSync(join(root, "manifest.json"), "{}"),
      () => acpFixture(root, "stale"),
      () => writeFileSync(join(root, "bin/claude"), "unwanted CLI"),
    ]) {
      acpFixture(root);
      tamper();
      assert.throws(() => materializeNativeBinary(f.options), code("acp_integrity_mismatch"));
      assert.equal(readFileSync(f.compatibility, "utf8"), "old-running-binary");
    }
  } finally { f.close(); }
});

test("a damaged compatibility adapter selects the intact platform runtime until repaired", () => {
  const f = fixture();
  try {
    const captured = materializeNativeBinary(f.options);
    const file = join(dirname(captured), "acp/bin/codex-acp.mjs");
    rmSync(file);
    if (process.platform !== "win32") symlinkSync(join(f.optional, "acp/bin/codex-acp.mjs"), file);
    assert.equal(resolveNativeBinary({ ...f.options, env: {} }), f.binary);
    assert.equal(materializeNativeBinary(f.options), captured);
    assert.equal(resolveNativeBinary({ ...f.options, env: {} }), captured);
  } finally { f.close(); }
});

test("failed replacement restores the old adapter tree; upgrade and rollback follow the exact package", () => {
  const f = fixture();
  try {
    const captured = materializeNativeBinary(f.options);
    const installed = join(dirname(captured), "acp");
    function select(revision) {
      const version = revision === "original" ? "0.2.4" : "0.2.5";
      const bytes = revision === "original" ? f.bytes : Buffer.from("new-binary");
      const acpSha256 = acpFixture(join(f.optional, "acp"), revision);
      rmSync(f.binary); // Simulate npm replacing the source inode, not truncating the old hard link.
      writeFileSync(f.binary, bytes, { mode: 0o755 });
      writeFileSync(join(f.packageRoot, "package.json"), JSON.stringify({
        name: "@egregore/nexus-cli", version, optionalDependencies: { [f.manifest.name]: version },
      }));
      writeFileSync(join(f.optional, "package.json"), JSON.stringify({ ...f.manifest, version }));
      writeFileSync(join(f.optional, "integrity.json"), JSON.stringify({
        ...f.integrity, version, acpSha256, sha256: createHash("sha256").update(bytes).digest("hex"),
      }));
    }
    select("upgraded");
    assert.throws(() => materializeNativeBinary({ ...f.options, operations: {
      linkSync, copyFileSync, renameSync() {
        acpFixture(installed, "upgraded", true);
        throw new Error("binary replacement failed");
      },
    } }), code("materialization_failed"));
    assert.deepEqual(readFileSync(captured), f.bytes);
    acpFixture(installed, "original", true);
    assert.equal(materializeNativeBinary(f.options), captured);
    assert.equal(readFileSync(captured, "utf8"), "new-binary");
    acpFixture(installed, "upgraded", true);
    select("original");
    assert.equal(materializeNativeBinary(f.options), captured);
    assert.deepEqual(readFileSync(captured), f.bytes);
    acpFixture(installed, "original", true);
  } finally { f.close(); }
});

test("exact version, target, OS/CPU/libc and integrity mismatches refuse even with a stale facade binary", () => {
  for (const [file, mutation, expected] of [
    ["package.json", value => ({ ...value, version: "0.2.3" }), "version_mismatch"],
    ["package.json", value => ({ ...value, cpu: ["wrong-cpu"] }), "platform_mismatch"],
    ["package.json", value => ({ ...value, os: ["wrong-os"] }), "platform_mismatch"],
    ["package.json", value => ({ ...value, libc: ["musl"] }), "platform_mismatch"],
    ["integrity.json", value => ({ ...value, version: "0.2.3" }), "invalid_integrity"],
    ["integrity.json", value => ({ ...value, target: "wrong-target" }), "invalid_integrity"],
    ["integrity.json", value => ({ ...value, sha256: value.sha256.toUpperCase() }), "invalid_integrity"],
    ["integrity.json", value => ({ ...value, extra: true }), "invalid_integrity"],
  ]) {
    const f = fixture(hosts[0]);
    try {
      oldCompatibility(f);
      const original = file === "package.json" ? f.manifest : f.integrity;
      writeFileSync(join(f.optional, file), JSON.stringify(mutation(original)));
      assert.throws(() => materializeNativeBinary(f.options), code(expected));
      assert.equal(readFileSync(f.compatibility, "utf8"), "old-running-binary");
    } finally { f.close(); }
  }
});

test("missing, tampered, unsupported or missing exact optional pin never runs old Cargo/fat binaries", () => {
  const f = fixture(hosts[0]);
  try {
    oldCompatibility(f);
    const cargo = join(f.directory, "cargo/bin/nexus");
    mkdirSync(dirname(cargo), { recursive: true }); writeFileSync(cargo, "cargo-old"); chmodSync(cargo, 0o755);
    writeFileSync(f.binary, "tampered");
    assert.throws(() => resolveNativeBinary({ ...f.options, env: { CARGO_HOME: join(f.directory, "cargo") } }), code("integrity_mismatch"));
    rmSync(f.optional, { recursive: true });
    assert.throws(() => resolveNativeBinary({ ...f.options, env: {} }), code("missing_platform_package"));
    assert.throws(() => resolveNativeBinary({ ...f.options, glibcVersionRuntime: undefined, env: {} }), code("unsupported_platform"));
    const manifest = JSON.parse(readFileSync(join(f.packageRoot, "package.json")));
    manifest.optionalDependencies = {};
    writeFileSync(join(f.packageRoot, "package.json"), JSON.stringify(manifest));
    assert.throws(() => resolveNativeBinary({ ...f.options, env: {} }), code("invalid_facade_version"));
  } finally { f.close(); }
});

test("explicit valid override is retained without an optional dependency; invalid override is not a fallback", () => {
  const f = fixture();
  try {
    rmSync(f.optional, { recursive: true });
    const override = join(f.directory, "intentional-nexus");
    writeFileSync(override, "explicit-override"); chmodSync(override, 0o755);
    assert.equal(resolveNativeBinary({ ...f.options, env: { NEXUS_NATIVE_BIN: override } }), override);
    if (process.platform !== "win32") {
      const alias = join(f.directory, "explicit-alias");
      symlinkSync(override, alias);
      assert.equal(resolveNativeBinary({ ...f.options, env: { NEXUS_NATIVE_BIN: alias } }), override);
    }
    assert.throws(() => resolveNativeBinary({ ...f.options, env: { NEXUS_NATIVE_BIN: join(f.directory, "missing") } }), code("invalid_override"));
  } finally { f.close(); }
});

test("old canonical updater pathname is atomically replaced without changing the old open inode", { skip: process.platform === "win32" }, () => {
  const f = fixture(); let oldFd;
  try {
    oldCompatibility(f);
    const captured = f.compatibility;
    oldFd = openSync(captured, "r");
    let links = 0;
    assert.equal(materializeNativeBinary({ ...f.options, operations: {
      linkSync(source, destination) { links++; linkSync(source, destination); }, copyFileSync, renameSync,
    } }), captured);
    assert.equal(links, 1);
    assert.equal(readFileSync(oldFd, "utf8"), "old-running-binary");
    assert.deepEqual(readFileSync(captured), f.bytes);
    const verified = spawnSync(captured, ["--version"], { encoding: "utf8", env: { PATH: "/usr/bin:/bin" } });
    assert.equal(verified.status, 0, verified.stderr);
    assert.equal(verified.stdout, "0.2.4-fixture\n");
  } finally { if (oldFd !== undefined) closeSync(oldFd); f.close(); }
});

test("EXDEV uses an exclusive temporary copy; copy/rename failures preserve the old pathname bytes", () => {
  for (const failure of [undefined, "copy", "corrupt", "rename", "link"]) {
    const f = fixture();
    try {
      oldCompatibility(f);
      const operations = {
        linkSync() { throw Object.assign(new Error("fixture"), { code: failure === "link" ? "EACCES" : "EXDEV" }); },
        copyFileSync(source, destination, flags) {
          if (failure === "copy") { writeFileSync(destination, "partial"); throw new Error("fixture-copy"); }
          if (failure === "corrupt") { writeFileSync(destination, "corrupt-copy"); chmodSync(destination, 0o755); return; }
          copyFileSync(source, destination, flags);
        },
        renameSync(source, destination) {
          if (failure === "rename") throw new Error("fixture-rename");
          renameSync(source, destination);
        },
      };
      if (failure) {
        assert.throws(() => materializeNativeBinary({ ...f.options, operations }), code(failure === "corrupt" ? "integrity_mismatch" : "materialization_failed"));
        assert.equal(readFileSync(f.compatibility, "utf8"), "old-running-binary");
      } else {
        materializeNativeBinary({ ...f.options, operations });
        assert.deepEqual(readFileSync(f.compatibility), f.bytes);
      }
      assert.deepEqual(readdirSync(dirname(f.compatibility)).sort(),
        [...(failure ? [] : ["acp"]), process.platform === "win32" ? "nexus.exe" : "nexus"]);
    } finally { f.close(); }
  }
});

test("real postinstall materializes before the simulated old updater verifies its captured path", { skip: process.platform === "win32" }, () => {
  const f = fixture();
  try {
    const source = fileURLToPath(new URL("..", import.meta.url));
    for (const path of ["bin", "lib", "scripts"]) cpSync(join(source, path), join(f.packageRoot, path), { recursive: true });
    const fresh = spawnSync(process.execPath, [join(f.packageRoot, "bin/nexus.mjs"), "--version"], {
      encoding: "utf8", env: { PATH: "/usr/bin:/bin" },
    });
    assert.equal(fresh.status, 0, fresh.stderr);
    assert.equal(fresh.stdout, "0.2.4-fixture\n");
    assert.equal(existsSync(f.compatibility), false);
    oldCompatibility(f);
    const captured = f.compatibility;
    const installed = spawnSync(process.execPath, [join(f.packageRoot, "scripts/postinstall.mjs")], {
      encoding: "utf8", env: { PATH: "/usr/bin:/bin", NEXUS_NATIVE_BIN: captured, npm_config_global: "false" },
    });
    assert.equal(installed.status, 0, installed.stderr);
    const verified = spawnSync(captured, ["--version"], { encoding: "utf8" });
    assert.equal(verified.status, 0, verified.stderr);
    assert.equal(verified.stdout, "0.2.4-fixture\n");
    const launched = spawnSync(process.execPath, [join(f.packageRoot, "bin/nexus.mjs"), "--version"], { encoding: "utf8", env: { PATH: "/usr/bin:/bin" } });
    assert.equal(launched.status, 0, launched.stderr);
    assert.equal(launched.stdout, "0.2.4-fixture\n");
  } finally { f.close(); }
});

test("real supported-platform launcher refuses missing optional package despite executable Cargo fallback", { skip: process.platform === "win32" }, () => {
  const f = fixture();
  try {
    const source = fileURLToPath(new URL("..", import.meta.url));
    for (const path of ["bin", "lib"]) cpSync(join(source, path), join(f.packageRoot, path), { recursive: true });
    rmSync(f.optional, { recursive: true });
    const cargo = join(f.directory, "cargo");
    const binary = join(cargo, "bin/nexus");
    mkdirSync(dirname(binary), { recursive: true }); writeFileSync(binary, f.bytes); chmodSync(binary, 0o755);
    const missing = spawnSync(process.execPath, [join(f.packageRoot, "bin/nexus.mjs"), "--version"], {
      encoding: "utf8", env: { HOME: f.directory, CARGO_HOME: cargo, PATH: "/usr/bin:/bin" },
    });
    assert.equal(missing.status, 127);
    assert.equal(missing.stdout, "");
    assert.match(missing.stderr, /missing_platform_package/);
    const intentional = spawnSync(process.execPath, [join(f.packageRoot, "bin/nexus.mjs"), "--version"], {
      encoding: "utf8", env: { NEXUS_NATIVE_BIN: binary, PATH: "/usr/bin:/bin" },
    });
    assert.equal(intentional.status, 0, intentional.stderr);
    assert.equal(intentional.stdout, "0.2.4-fixture\n");
  } finally { f.close(); }
});
