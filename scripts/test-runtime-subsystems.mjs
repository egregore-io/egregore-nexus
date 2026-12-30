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
import {
  resolveOfficialPluginPin,
  SAME_AS_BUILD,
  stageRuntimeSubsystems,
  validateOfficialPluginPins,
  verifyRuntimeSubsystems,
} from "./stage-runtime-subsystems.mjs";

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
      repoRoot: REPO_ROOT,
    });

    assert.equal(manifest.schemaVersion, 1);
    assert.ok(manifest.subsystems.proxy);
    assert.match(manifest.subsystems.proxy.catalogCommit, /^[a-f0-9]{40}$/);
    assert.equal(manifest.subsystems.proxy.commit, null);
    assert.equal(manifest.subsystems.proxy.provenance, "unverified");
    assert.ok(manifest.subsystems.accounts);
    assert.match(manifest.subsystems.accounts.catalogCommit, /^[a-f0-9]{40}$/);
    assert.equal(manifest.subsystems.accounts.commit, null);
    assert.equal(manifest.subsystems.accounts.provenance, "unverified");
    assert.equal(manifest.subsystems.memory, undefined);
    assert.equal(manifest.subsystems.recordingWorker, undefined);
    assert.ok(!existsSync(join(dest, "bin", "pact-memory-mcp")));
    assert.ok(existsSync(join(dest, "bin", "nexus-accounts")));
    assert.ok(existsSync(join(dest, "share", "nexus-proxy", "package.json")));
    assert.ok(!existsSync(join(dest, "share", "recording-worker")));

    verifyRuntimeSubsystems(dest);

    // pact-memory is excluded from 0.3.10 and must be refused without a commit pin.
    assert.throws(
      () =>
        stageRuntimeSubsystems({
          dest: join(root, "pkg-mem"),
          target: "linux-x64-gnu",
          proxyDir,
          memoryBinary: memoryBin,
          repoRoot: REPO_ROOT,
        }),
      /missing a pinned 40-char commit/,
    );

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
      repoRoot: REPO_ROOT,
    });

    const materializedExe = materializeNativeBinary({ packageRoot: facadeRoot, ...host });
    const nativeDir = dirname(materializedExe);
    assert.ok(existsSync(join(nativeDir, "nexus-accounts")), "nexus-accounts sibling materialized");
    assert.ok(existsSync(join(nativeDir, "share", "nexus-proxy", "package.json")), "nexus-proxy materialized");

    // Fast-path re-materialization reconciles missing share/ and sibling binaries.
    rmSync(join(nativeDir, "share"), { recursive: true, force: true });
    rmSync(join(nativeDir, "nexus-accounts"), { force: true });
    materializeNativeBinary({ packageRoot: facadeRoot, ...host });
    assert.ok(existsSync(join(nativeDir, "share", "nexus-proxy", "package.json")), "fast-path restored share/");
    assert.ok(existsSync(join(nativeDir, "nexus-accounts")), "fast-path restored nexus-accounts");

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
      { name: "pact-recorder", repo: "egregore-io/egregore-lens", distribution: "optional", commit },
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
      { name: "pact-recorder", repo: "egregore-io/egregore-lens", distribution: "optional", path, commit },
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

test("official plugin pin resolution validates SHAs, resolves same-as-build mcp-hub, and enforces remote checks", () => {
  const head = execFileSync("git", ["-C", REPO_ROOT, "rev-parse", "HEAD"], { encoding: "utf8" }).trim();
  const checked = [];
  const resolved = validateOfficialPluginPins(REPO_ROOT, {
    names: ["lens", "pact-recorder", "accounts", "identities", "mcp-hub", "proxy"],
    verifyRemote: true,
    checkRemoteCommit: (repo, commit) => checked.push([repo, commit]),
    log: () => {},
  });
  assert.equal(resolved["mcp-hub"].commit, head);
  assert.equal(resolved["mcp-hub"].path, "core/crates/nexus-mcp-hub");
  assert.equal(checked.length, 6);

  assert.throws(
    () =>
      resolveOfficialPluginPin(REPO_ROOT, "pact-memory", {
        verifyRemote: true,
        checkRemoteCommit: () => {},
      }),
    /missing a pinned 40-char commit/,
  );

  assert.throws(
    () =>
      resolveOfficialPluginPin(REPO_ROOT, "proxy", {
        verifyRemote: true,
        checkRemoteCommit: () => {
          throw new Error("HTTP 422");
        },
      }),
    /not reachable on GitHub/,
  );

  const root = mkdtempSync(join(tmpdir(), "official-pin-self-"));
  try {
    mkdirSync(join(root, "plugins"), { recursive: true });
    writeFileSync(
      join(root, "plugins", "official.json"),
      JSON.stringify([
        { name: "external", repo: "egregore-io/other", commit: SAME_AS_BUILD },
      ]),
    );
    assert.throws(
      () => resolveOfficialPluginPin(root, "external"),
      /cannot use 'same as this build' for external repo/,
    );
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test("artifact provenance rejects stale checkouts, dirty trees, bad receipts, and unverified artifacts under strict mode", () => {
  const root = realpathSync(mkdtempSync(join(tmpdir(), "official-pin-prov-")));
  try {
    const repoRoot = join(root, "core");
    const dest = join(root, "dest");
    const proxyDir = join(root, "proxy");
    makeFakeProxy(proxyDir);
    mkdirSync(join(repoRoot, "plugins"), { recursive: true });
    const git = (...args) =>
      execFileSync("git", args, { cwd: proxyDir, encoding: "utf8" }).trim();
    git("init", "-q");
    git("add", ".");
    git(
      "-c", "user.name=Test",
      "-c", "user.email=test@example.invalid",
      "commit", "-qm", "Fixture",
    );
    const actualSha = git("rev-parse", "HEAD");
    const writeCatalog = commit =>
      writeFileSync(
        join(repoRoot, "plugins", "official.json"),
        JSON.stringify([{ name: "proxy", repo: "egregore-io/nexus-proxy", distribution: "bundled", commit }]),
      );

    // 1. Clean git checkout matching pin succeeds with provenance="git".
    writeCatalog(actualSha);
    const okGit = stageRuntimeSubsystems({
      dest,
      proxyDir,
      repoRoot,
      requireProvenance: true,
    });
    assert.equal(okGit.subsystems.proxy.commit, actualSha);
    assert.equal(okGit.subsystems.proxy.provenance, "git");

    // 2. Stale git checkout fails loudly.
    writeCatalog("0".repeat(40));
    assert.throws(
      () => stageRuntimeSubsystems({ dest, proxyDir, repoRoot, requireProvenance: true }),
      /commit mismatch/,
    );

    // 3. Dirty git checkout fails loudly even at the matching commit.
    writeCatalog(actualSha);
    writeFileSync(join(proxyDir, "src", "model-http.mjs"), "export const ok = false;\n");
    assert.throws(
      () => stageRuntimeSubsystems({ dest, proxyDir, repoRoot, requireProvenance: true }),
      /uncommitted or untracked/,
    );

    // 4. Plain directory without .git or receipt fails under requireProvenance.
    const plainProxy = join(root, "plain-proxy");
    makeFakeProxy(plainProxy);
    assert.throws(
      () => stageRuntimeSubsystems({ dest, proxyDir: plainProxy, repoRoot, requireProvenance: true }),
      /cannot verify provenance/,
    );

    // 5. Valid build receipt tying exact digests to pin succeeds with provenance="receipt".
    const shaOf = rel => createHash("sha256").update(readFileSync(join(plainProxy, rel))).digest("hex");
    const receiptPath = join(root, "proxy.build-receipt.json");
    writeFileSync(
      receiptPath,
      JSON.stringify({
        commit: actualSha,
        files: {
          "package.json": shaOf("package.json"),
          "bin/nexus-proxy.mjs": shaOf("bin/nexus-proxy.mjs"),
          "src/model-http.mjs": shaOf("src/model-http.mjs"),
        },
      }),
    );
    const okReceipt = stageRuntimeSubsystems({
      dest,
      proxyDir: plainProxy,
      proxyReceipt: receiptPath,
      repoRoot,
      requireProvenance: true,
    });
    assert.equal(okReceipt.subsystems.proxy.commit, actualSha);
    assert.equal(okReceipt.subsystems.proxy.provenance, "receipt");

    // 6. Mismatched receipt commit fails loudly.
    writeFileSync(
      receiptPath,
      JSON.stringify({
        commit: "1".repeat(40),
        files: {
          "package.json": shaOf("package.json"),
          "bin/nexus-proxy.mjs": shaOf("bin/nexus-proxy.mjs"),
          "src/model-http.mjs": shaOf("src/model-http.mjs"),
        },
      }),
    );
    assert.throws(
      () =>
        stageRuntimeSubsystems({
          dest,
          proxyDir: plainProxy,
          proxyReceipt: receiptPath,
          repoRoot,
          requireProvenance: true,
        }),
      /receipt commit mismatch/,
    );

    // 7. Mismatched receipt digest fails loudly.
    writeFileSync(
      receiptPath,
      JSON.stringify({
        commit: actualSha,
        files: {
          "package.json": shaOf("package.json"),
          "bin/nexus-proxy.mjs": shaOf("bin/nexus-proxy.mjs"),
          "src/model-http.mjs": "f".repeat(64),
        },
      }),
    );
    assert.throws(
      () =>
        stageRuntimeSubsystems({
          dest,
          proxyDir: plainProxy,
          proxyReceipt: receiptPath,
          repoRoot,
          requireProvenance: true,
        }),
      /receipt digest mismatch/,
    );

    // 8. Accounts binary + manifest template receipt checks (both must be covered).
    const accountsBin = join(root, "nexus-accounts");
    const accountsTpl = join(root, "nexus-plugin.json.template");
    writeFileSync(accountsBin, "#!/bin/sh\nexit 0\n");
    chmodSync(accountsBin, 0o755);
    writeFileSync(accountsTpl, JSON.stringify({ id: "accounts" }));
    const accSha = createHash("sha256").update(readFileSync(accountsBin)).digest("hex");
    const tplSha = createHash("sha256").update(readFileSync(accountsTpl)).digest("hex");
    const accPin = "2".repeat(40);
    writeFileSync(
      join(repoRoot, "plugins", "official.json"),
      JSON.stringify([{ name: "accounts", repo: "egregore-io/nexus-accounts", distribution: "optional", commit: accPin }]),
    );
    const accReceipt = join(root, "accounts.build-receipt.json");
    writeFileSync(
      accReceipt,
      JSON.stringify({
        commit: accPin,
        files: {
          "bin/nexus-accounts": accSha,
          "share/nexus-accounts/nexus-plugin.json.template": tplSha,
        },
      }),
    );
    const okAcc = stageRuntimeSubsystems({
      dest,
      accountsBinary: accountsBin,
      accountsManifest: accountsTpl,
      accountsReceipt: accReceipt,
      repoRoot,
      requireProvenance: true,
    });
    assert.equal(okAcc.subsystems.accounts.commit, accPin);
    assert.equal(okAcc.subsystems.accounts.provenance, "receipt");

    // Single-binary sha256 receipt must be rejected when manifest template is also staged.
    writeFileSync(accReceipt, JSON.stringify({ commit: accPin, sha256: accSha }));
    assert.throws(
      () =>
        stageRuntimeSubsystems({
          dest,
          accountsBinary: accountsBin,
          accountsManifest: accountsTpl,
          accountsReceipt: accReceipt,
          repoRoot,
          requireProvenance: true,
        }),
      /must contain 'files'/,
    );

    // Receipt covering only the binary (missing manifest template digest) must fail.
    writeFileSync(
      accReceipt,
      JSON.stringify({ commit: accPin, files: { "bin/nexus-accounts": accSha } }),
    );
    assert.throws(
      () =>
        stageRuntimeSubsystems({
          dest,
          accountsBinary: accountsBin,
          accountsManifest: accountsTpl,
          accountsReceipt: accReceipt,
          repoRoot,
          requireProvenance: true,
        }),
      /receipt digest mismatch/,
    );

    // Mixed manifest template digest must fail.
    writeFileSync(
      accReceipt,
      JSON.stringify({
        commit: accPin,
        files: {
          "bin/nexus-accounts": accSha,
          "share/nexus-accounts/nexus-plugin.json.template": "3".repeat(64),
        },
      }),
    );
    assert.throws(
      () =>
        stageRuntimeSubsystems({
          dest,
          accountsBinary: accountsBin,
          accountsManifest: accountsTpl,
          accountsReceipt: accReceipt,
          repoRoot,
          requireProvenance: true,
        }),
      /receipt digest mismatch/,
    );

    // 9. Ignored generated file inside a clean git checkout at matching HEAD must fail.
    const ignoredProxy = join(root, "ignored-proxy");
    makeFakeProxy(ignoredProxy);
    writeFileSync(join(ignoredProxy, ".gitignore"), "bin/stale.bin\n");
    const igGit = (...args) =>
      execFileSync("git", args, { cwd: ignoredProxy, encoding: "utf8" }).trim();
    igGit("init", "-q");
    igGit("add", ".");
    igGit(
      "-c", "user.name=Test",
      "-c", "user.email=test@example.invalid",
      "commit", "-qm", "Fixture",
    );
    const igSha = igGit("rev-parse", "HEAD");
    writeFileSync(join(ignoredProxy, "bin", "stale.bin"), "stale-generated-bytes");
    writeFileSync(
      join(repoRoot, "plugins", "official.json"),
      JSON.stringify([{ name: "proxy", repo: "egregore-io/nexus-proxy", distribution: "bundled", commit: igSha }]),
    );
    assert.throws(
      () =>
        stageRuntimeSubsystems({
          dest,
          proxyDir: ignoredProxy,
          repoRoot,
          requireProvenance: true,
        }),
      /not tracked at pinned commit/,
    );

    // 10. Auto-discovered root build-receipt.json in a bundled plugin is NOT copied into staged output.
    const bundledSrc = join(root, "bundled-proxy");
    mkdirSync(join(bundledSrc, "bin"), { recursive: true });
    writeFileSync(join(bundledSrc, "bin", "nexus-proxy.mjs"), "#!/usr/bin/env node\n");
    const bpSha = createHash("sha256").update(readFileSync(join(bundledSrc, "bin", "nexus-proxy.mjs"))).digest("hex");
    writeFileSync(
      join(bundledSrc, "nexus-plugin.json"),
      JSON.stringify({
        schemaVersion: 1,
        id: "proxy",
        version: "0.3.0",
        binary: "bin/nexus-proxy.mjs",
        files: { "bin/nexus-proxy.mjs": bpSha },
      }),
    );
    const manifestSha = createHash("sha256").update(readFileSync(join(bundledSrc, "nexus-plugin.json"))).digest("hex");
    const bpPin = "4".repeat(40);
    writeFileSync(
      join(bundledSrc, "build-receipt.json"),
      JSON.stringify({
        commit: bpPin,
        files: {
          "bin/nexus-proxy.mjs": bpSha,
          "nexus-plugin.json": manifestSha,
        },
      }),
    );
    writeFileSync(
      join(repoRoot, "plugins", "official.json"),
      JSON.stringify([{ name: "proxy", repo: "egregore-io/nexus-proxy", distribution: "bundled", commit: bpPin }]),
    );
    const okBundled = stageRuntimeSubsystems({
      dest,
      proxyPluginDir: bundledSrc,
      repoRoot,
      requireProvenance: true,
    });
    assert.equal(okBundled.subsystems.proxyPlugin.commit, bpPin);
    assert.equal(okBundled.subsystems.proxyPlugin.provenance, "receipt");
    assert.ok(!existsSync(join(dest, "plugins", "proxy", "build-receipt.json")), "build-receipt.json must not be copied into staged plugin");
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});
