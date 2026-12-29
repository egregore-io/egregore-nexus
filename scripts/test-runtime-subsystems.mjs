import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import {
  chmodSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  realpathSync,
  rmSync,
  symlinkSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

import { materializeNativeBinary } from "../packages/nexus-cli/lib/native-package.mjs";
import { platformTarget } from "../packages/nexus-cli/lib/platform-target.mjs";
import { acpFixture } from "../packages/nexus-cli/tests/acp-fixture.mjs";
import { provisionRuntimeSubsystems } from "../packages/nexus/scripts/provision-runtime.mjs";
import { stageRuntimeSubsystems, verifyRuntimeSubsystems } from "./stage-runtime-subsystems.mjs";

const REPO_ROOT = resolve(dirname(fileURLToPath(import.meta.url)), "..");

function makeFakeProxy(dir) {
  mkdirSync(join(dir, "bin"), { recursive: true });
  mkdirSync(join(dir, "src"), { recursive: true });
  writeFileSync(
    join(dir, "package.json"),
    JSON.stringify({
      name: "@egregore/nexus-proxy",
      version: "0.2.5",
      type: "module",
      bin: { "nexus-proxy": "bin/nexus-proxy.mjs" },
    }),
  );
  writeFileSync(join(dir, "bin", "nexus-proxy.mjs"), "#!/usr/bin/env node\n");
  writeFileSync(join(dir, "src", "model-http.mjs"), "export const ok = true;\n");
}

test("stages, verifies, and tamper-detects runtime subsystems without the optional recorder", () => {
  const root = realpathSync(mkdtempSync(join(tmpdir(), "nexus-t1700-stage-")));
  try {
    const proxyDir = join(root, "src-proxy");
    makeFakeProxy(proxyDir);
    const accountsBin = join(root, "nexus-accounts");
    const accountsTpl = join(root, "nexus-plugin.json.template");
    const memoryBin = join(root, "pact-memory-mcp");
    writeFileSync(accountsBin, "#!/bin/sh\nexit 0\n");
    chmodSync(accountsBin, 0o755);
    writeFileSync(
      accountsTpl,
      JSON.stringify({ id: "accounts", command: ["__NEXUS_ACCOUNTS_BIN__"] }) + "\n",
    );
    writeFileSync(memoryBin, "#!/bin/sh\nexit 0\n");
    chmodSync(memoryBin, 0o755);

    const dest = join(root, "pkg");
    const manifest = stageRuntimeSubsystems({
      dest,
      target: "linux-x64-gnu",
      proxyDir,
      accountsBinary: accountsBin,
      accountsManifest: accountsTpl,
      memoryBinary: memoryBin,
      repoRoot: REPO_ROOT,
    });

    assert.equal(manifest.schemaVersion, 1);
    assert.ok(manifest.subsystems.proxy);
    assert.ok(manifest.subsystems.accounts);
    assert.ok(manifest.subsystems.memory);
    assert.equal(manifest.subsystems.recordingWorker, undefined);
    assert.ok(existsSync(join(dest, "bin", "pact-memory-mcp")));
    assert.ok(existsSync(join(dest, "bin", "nexus-accounts")));
    assert.ok(existsSync(join(dest, "share", "nexus-proxy", "package.json")));
    assert.ok(!existsSync(join(dest, "share", "recording-worker")));

    verifyRuntimeSubsystems(dest);

    // Tampering any staged file fails verification.
    writeFileSync(join(dest, "share", "nexus-proxy", "src", "model-http.mjs"), "tampered\n");
    assert.throws(() => verifyRuntimeSubsystems(dest), /checksum mismatch/);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test("refuses symlinks while staging proxy directory", () => {
  const root = realpathSync(mkdtempSync(join(tmpdir(), "nexus-t1700-sym-")));
  try {
    const proxyDir = join(root, "src-proxy");
    makeFakeProxy(proxyDir);
    symlinkSync("/etc/hosts", join(proxyDir, "src", "leak.mjs"));
    assert.throws(
      () =>
        stageRuntimeSubsystems({
          dest: join(root, "pkg"),
          proxyDir,
          repoRoot: REPO_ROOT,
        }),
      /symlink/,
    );
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test("materializeNativeBinary + provisionRuntimeSubsystems deliver bundled subsystems with zero manual steps", () => {
  const root = realpathSync(mkdtempSync(join(tmpdir(), "nexus-t1700-e2e-")));
  try {
    const host = {
      platform: process.platform,
      arch: process.arch,
      glibcVersionRuntime:
        process.platform === "linux" ? process.report?.getReport?.().header?.glibcVersionRuntime : undefined,
    };
    const target = platformTarget(host);
    assert.ok(target, "current host must be a supported target");

    const facadeRoot = join(root, "facade");
    const pkgName = `@egregore/nexus-cli-${target}`;
    const optionalDir = join(facadeRoot, "node_modules", pkgName);
    const exeName = host.platform === "win32" ? "nexus.exe" : "nexus";
    const binaryPath = join(optionalDir, "bin", exeName);
    const bytes = Buffer.from("#!/bin/sh\nprintf 'nexus 0.2.5\\n'\n");

    mkdirSync(dirname(binaryPath), { recursive: true });
    writeFileSync(
      join(facadeRoot, "package.json"),
      JSON.stringify({ name: "@egregore/nexus-cli", version: "0.2.5", optionalDependencies: { [pkgName]: "0.2.5" } }),
    );
    writeFileSync(
      join(optionalDir, "package.json"),
      JSON.stringify({
        name: pkgName,
        version: "0.2.5",
        os: [host.platform],
        cpu: [host.arch],
        ...(host.platform === "linux" ? { libc: ["glibc"] } : {}),
      }),
    );
    writeFileSync(binaryPath, bytes);
    chmodSync(binaryPath, 0o755);
    const integrity = {
      version: "0.2.5",
      target,
      sha256: createHash("sha256").update(bytes).digest("hex"),
      acpSha256: acpFixture(join(optionalDir, "acp")),
    };
    writeFileSync(join(optionalDir, "integrity.json"), JSON.stringify(integrity));

    const proxyDir = join(root, "src-proxy");
    makeFakeProxy(proxyDir);
    const accountsBin = join(root, "nexus-accounts");
    const accountsTpl = join(root, "nexus-plugin.json.template");
    const memoryBin = join(root, "pact-memory-mcp");
    writeFileSync(accountsBin, "#!/bin/sh\nexit 0\n");
    chmodSync(accountsBin, 0o755);
    writeFileSync(
      accountsTpl,
      JSON.stringify({
        schemaVersion: 1,
        id: "accounts",
        package: "nexus-accounts",
        version: "0.1.0",
        cliSubcommand: "accounts",
        binary: "bin/nexus-accounts",
        capabilities: ["accounts.provider", "account_bindings", "telemetry.account_ref"],
        files: { "bin/nexus-accounts": "__REPLACE_WITH_64_HEX_SHA256__" },
      }) + "\n",
    );
    writeFileSync(memoryBin, "#!/bin/sh\nexit 0\n");
    chmodSync(memoryBin, 0o755);

    stageRuntimeSubsystems({
      dest: optionalDir,
      target,
      proxyDir,
      accountsBinary: accountsBin,
      accountsManifest: accountsTpl,
      memoryBinary: memoryBin,
      repoRoot: REPO_ROOT,
    });

    const materializedExe = materializeNativeBinary({ packageRoot: facadeRoot, ...host });
    const nativeDir = dirname(materializedExe);
    assert.ok(existsSync(join(nativeDir, "pact-memory-mcp")), "pact-memory-mcp sibling materialized");
    assert.ok(existsSync(join(nativeDir, "nexus-accounts")), "nexus-accounts sibling materialized");
    assert.ok(existsSync(join(nativeDir, "share", "nexus-proxy", "package.json")), "nexus-proxy materialized");

    // Fast-path re-materialization reconciles missing share/ and sibling binaries.
    rmSync(join(nativeDir, "share"), { recursive: true, force: true });
    rmSync(join(nativeDir, "pact-memory-mcp"), { force: true });
    materializeNativeBinary({ packageRoot: facadeRoot, ...host });
    assert.ok(existsSync(join(nativeDir, "share", "nexus-proxy", "package.json")), "fast-path restored share/");
    assert.ok(existsSync(join(nativeDir, "pact-memory-mcp")), "fast-path restored pact-memory-mcp");

    const nexusHome = join(root, ".nexus");
    // Pre-seed another plugin in registry.json to verify preservation.
    mkdirSync(join(nexusHome, "plugins"), { recursive: true });
    writeFileSync(
      join(nexusHome, "plugins", "registry.json"),
      JSON.stringify({ schemaVersion: 1, plugins: { existing: { id: "existing", state: "enabled" } } }),
    );

    const prov = provisionRuntimeSubsystems({ nativeDir, nexusHome });
    assert.equal(prov.accounts.status, "provisioned");
    const expectedSha = createHash("sha256").update(readFileSync(accountsBin)).digest("hex");
    assert.equal(prov.accounts.sha256, expectedSha);
    assert.ok(existsSync(join(nexusHome, "plugins", "accounts", "bin", "nexus-accounts")));
    assert.ok(existsSync(join(nexusHome, "bin", "nexus-accounts")));

    const renderedManifest = JSON.parse(readFileSync(prov.accounts.manifestPath, "utf8"));
    assert.equal(renderedManifest.binary, "bin/nexus-accounts");
    assert.equal(renderedManifest.files["bin/nexus-accounts"], expectedSha);
    assert.ok(!readFileSync(prov.accounts.manifestPath, "utf8").includes("__REPLACE_WITH_64_HEX_SHA256__"));

    const registry = JSON.parse(readFileSync(prov.accounts.registryPath, "utf8"));
    assert.equal(registry.plugins.existing.state, "enabled", "must preserve existing plugins");
    assert.equal(registry.plugins.accounts.state, "enabled");
    assert.equal(registry.plugins.accounts.stateDir, "accounts");
    assert.equal(registry.plugins.accounts.installDir, join(nexusHome, "plugins", "accounts"));
    assert.equal(registry.plugins.accounts.activatedBinary, join(nexusHome, "bin", "nexus-accounts"));
    assert.equal(registry.plugins.accounts.manifest.files["bin/nexus-accounts"], expectedSha);

    assert.deepEqual(prov.recordingWorker, { status: "skipped", reason: "not_bundled" });
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test("provisionRuntimeSubsystems discovers arbitrary bundled plugins from share/*/nexus-plugin.json.template and rejects unsafe ids/paths", () => {
  const root = realpathSync(mkdtempSync(join(tmpdir(), "nexus-t1866-prov-")));
  try {
    const nativeDir = join(root, "native");
    const nexusHome = join(root, ".nexus");
    mkdirSync(join(nativeDir, "bin"), { recursive: true });
    mkdirSync(join(nativeDir, "share", "custom-alpha"), { recursive: true });
    mkdirSync(join(nativeDir, "share", "bad-traversal"), { recursive: true });

    const alphaBin = join(nativeDir, "bin", "nexus-alpha");
    writeFileSync(alphaBin, "#!/bin/sh\nexit 0\n");
    chmodSync(alphaBin, 0o755);
    writeFileSync(
      join(nativeDir, "share", "custom-alpha", "nexus-plugin.json.template"),
      JSON.stringify({
        schemaVersion: 2,
        id: "alpha",
        version: "0.2.0",
        binary: "bin/nexus-alpha",
        capabilities: ["alpha.demo"],
        files: { "bin/nexus-alpha": "__REPLACE_WITH_64_HEX_SHA256__" },
      }),
    );

    // Unsafe traversal id/binary must be ignored.
    writeFileSync(
      join(nativeDir, "share", "bad-traversal", "nexus-plugin.json.template"),
      JSON.stringify({
        schemaVersion: 2,
        id: "../escape",
        version: "0.1.0",
        binary: "../bin/nexus-alpha",
      }),
    );

    const prov = provisionRuntimeSubsystems({ nativeDir, nexusHome });
    assert.equal(prov.plugins.alpha.status, "provisioned");
    assert.equal(prov.alpha.status, "provisioned");
    assert.equal(prov.plugins["../escape"], undefined);
    assert.ok(existsSync(join(nexusHome, "plugins", "alpha", "bin", "nexus-alpha")));
    assert.ok(existsSync(join(nexusHome, "bin", "nexus-alpha")));

    const registry = JSON.parse(readFileSync(join(nexusHome, "plugins", "registry.json"), "utf8"));
    assert.equal(registry.plugins.alpha.state, "enabled");
    assert.equal(registry.plugins.alpha.stateDir, "alpha");
    assert.equal(Object.keys(registry.plugins).length, 1);

    // Daemon-only plugin (`cliSubcommand: null`, no `commands`) skips `nexusHome/bin/` and sets `activatedBinary: null`.
    mkdirSync(join(nativeDir, "share", "daemon-only"), { recursive: true });
    const daemonBin = join(nativeDir, "bin", "nexus-daemon-only");
    writeFileSync(daemonBin, "#!/bin/sh\nexit 0\n");
    chmodSync(daemonBin, 0o755);
    writeFileSync(
      join(nativeDir, "share", "daemon-only", "nexus-plugin.json.template"),
      JSON.stringify({
        schemaVersion: 2,
        id: "daemon-only",
        version: "0.1.0",
        cliSubcommand: null,
        binary: "bin/nexus-daemon-only",
        files: { "bin/nexus-daemon-only": "__REPLACE_WITH_64_HEX_SHA256__" },
      }),
    );
    const secondProvision = provisionRuntimeSubsystems({ nativeDir, nexusHome });
    assert.equal(secondProvision.plugins["daemon-only"].status, "provisioned");
    assert.equal(secondProvision.plugins["daemon-only"].activatedBinary, null);
    assert.ok(existsSync(join(nexusHome, "plugins", "daemon-only", "bin", "nexus-daemon-only")));
    assert.ok(!existsSync(join(nexusHome, "bin", "nexus-daemon-only")));
    const registry2 = JSON.parse(readFileSync(join(nexusHome, "plugins", "registry.json"), "utf8"));
    assert.equal(registry2.plugins["daemon-only"].activatedBinary, null);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test("worker staging requires a matching clean recorder checkout and removes stale staged files", () => {
  const root = mkdtempSync(join(tmpdir(), "optional-worker-"));
  try {
    const repoRoot = join(root, "core");
    const dest = join(root, "dest");
    const recorderDir = join(root, "external");
    const src = join(recorderDir, "integrations/pact-recorder/src/nexus_pact_recorder");
    mkdirSync(src, { recursive: true });
    mkdirSync(join(repoRoot, "plugins"), { recursive: true });
    mkdirSync(join(repoRoot, "sdk/python/src/egregore"), { recursive: true });
    const file = join(src, "worker.py");
    writeFileSync(file, "# fixture");
    const git = (...args) => execFileSync("git", args, { cwd: recorderDir, encoding: "utf8" }).trim();
    git("init", "-q");
    git("add", ".");
    git("-c", "user.name=Test", "-c", "user.email=test@example.invalid", "commit", "-qm", "Fixture");
    const pin = commit => writeFileSync(join(repoRoot, "plugins/official.json"), JSON.stringify([
      { name: "pact-recorder", distribution: "optional", commit },
    ]));
    const stage = () => stageRuntimeSubsystems({ repoRoot, dest, recorderDir });
    pin("0".repeat(40));
    assert.throws(stage, /clean .*checkout/);
    pin(git("rev-parse", "HEAD"));
    assert.equal(stage().subsystems.recordingWorker.commit, git("rev-parse", "HEAD"));
    verifyRuntimeSubsystems(dest);
    writeFileSync(file, "# changed");
    assert.throws(stage, /clean .*checkout/);
    stageRuntimeSubsystems({ repoRoot, dest });
    assert.ok(!existsSync(join(dest, "share/recording-worker")));
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test("worker staging honors a monorepo plugin path and rejects escaping paths", () => {
  const root = mkdtempSync(join(tmpdir(), "optional-worker-path-"));
  try {
    const repoRoot = join(root, "core");
    const dest = join(root, "dest");
    const monorepoDir = join(root, "lens");
    const src = join(monorepoDir, "nexus-pact-recorder/integrations/pact-recorder/src/nexus_pact_recorder");
    mkdirSync(src, { recursive: true });
    mkdirSync(join(repoRoot, "plugins"), { recursive: true });
    mkdirSync(join(repoRoot, "sdk/python/src/egregore"), { recursive: true });
    writeFileSync(join(src, "worker.py"), "# fixture");
    const git = (...args) => execFileSync("git", args, { cwd: monorepoDir, encoding: "utf8" }).trim();
    git("init", "-q");
    git("add", ".");
    git("-c", "user.name=Test", "-c", "user.email=test@example.invalid", "commit", "-qm", "Fixture");
    const commit = git("rev-parse", "HEAD");
    const pin = path => writeFileSync(join(repoRoot, "plugins/official.json"), JSON.stringify([
      { name: "pact-recorder", distribution: "optional", path, commit },
    ]));
    pin("../escape");
    assert.throws(() => stageRuntimeSubsystems({ repoRoot, dest, recorderDir: monorepoDir }), /inside the checkout/);
    pin("nexus-pact-recorder");
    assert.equal(stageRuntimeSubsystems({ repoRoot, dest, recorderDir: monorepoDir }).subsystems.recordingWorker.commit, commit);
    verifyRuntimeSubsystems(dest);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});
