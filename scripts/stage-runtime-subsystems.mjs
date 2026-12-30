#!/usr/bin/env node

import { recorderSource } from "./recorder-package.mjs";
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import {
  chmodSync,
  copyFileSync,
  existsSync,
  lstatSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { dirname, join, relative, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const REPO_ROOT = resolve(dirname(fileURLToPath(import.meta.url)), "..");

function usage() {
  console.log(`Usage: scripts/stage-runtime-subsystems.mjs --dest DIR [options]

Options:
  --dest DIR                 Target package root (writes bin/, plugins/, and share/)
  --target TARGET            Target triple (default: linux-x64-gnu)
  --proxy-dir DIR            Path to @egregore/nexus-proxy package (auto-detects ../nexus-proxy)
  --identities-dir DIR       Path to bundled identities plugin directory (nexus-plugin.json + bin/nexus-identities)
  --mcp-hub-dir DIR          Path to bundled mcp-hub plugin directory (nexus-plugin.json + bin/nexus-mcp-hub)
  --proxy-plugin-dir DIR     Path to bundled proxy plugin directory (nexus-plugin.json + proxy files)
  --accounts-binary PATH     Optional: path to nexus-accounts binary (excluded from default bundle)
  --accounts-manifest PATH   Optional: path to nexus-plugin.json.template for nexus-accounts
  --memory-binary PATH       Optional: path to pact-memory-mcp binary
  --recording-worker DIR     Include Python worker from the pinned recorder checkout
  --no-recording-worker      Explicitly skip staging recording-worker sources (default)
  --verify                   Verify an already-staged --dest directory against share/runtime-subsystems.json
  --check-pins               Validate plugins/official.json commit pins (bundled plugins by default)
  --verify-pins-remote       Verify each resolved plugin commit exists on GitHub via gh api
  --require-source-provenance Require clean git checkout or build-receipt.json tying bytes to pin
  --proxy-receipt PATH       Build receipt JSON tying @egregore/nexus-proxy files to its pinned commit
  --identities-receipt PATH  Build receipt JSON tying identities plugin files to its pinned commit
  --mcp-hub-receipt PATH     Build receipt JSON tying mcp-hub plugin files to its pinned commit
  --accounts-receipt PATH    Build receipt JSON tying nexus-accounts binary to its pinned commit
  --memory-receipt PATH      Build receipt JSON tying pact-memory-mcp binary to its pinned commit
`);
}

export const SAME_AS_BUILD = "same as this build";
const FULL_SHA_RE = /^[a-f0-9]{40}$/;

function verifyBuildReceipt(pluginName, pin, receiptPath, expectedFiles) {
  if (!existsSync(receiptPath) || !lstatSync(receiptPath).isFile()) {
    throw new Error(`build receipt for '${pluginName}' not found: ${receiptPath}`);
  }
  const receipt = JSON.parse(readFileSync(receiptPath, "utf8"));
  if (receipt.commit !== pin.commit) {
    throw new Error(
      `build receipt commit mismatch for '${pluginName}': receipt has ${receipt.commit}, catalog expects ${pin.commit}`,
    );
  }
  if (typeof receipt.sha256 === "string" && expectedFiles.length === 1) {
    if (receipt.sha256 !== expectedFiles[0].sha256) {
      throw new Error(
        `build receipt digest mismatch for '${pluginName}' (${expectedFiles[0].path}): receipt has ${receipt.sha256}, actual is ${expectedFiles[0].sha256}`,
      );
    }
    return { commit: pin.commit, provenance: "receipt" };
  }
  if (!receipt.files || typeof receipt.files !== "object") {
    throw new Error(`build receipt for '${pluginName}' must contain 'files' or 'sha256'`);
  }
  for (const file of expectedFiles) {
    const key = file.relPath ?? file.path;
    const expected = receipt.files[key];
    if (expected !== file.sha256) {
      throw new Error(
        `build receipt digest mismatch for '${pluginName}' (${key}): receipt has ${expected ?? "missing"}, actual is ${file.sha256}`,
      );
    }
  }
  return { commit: pin.commit, provenance: "receipt" };
}

export function verifyArtifactProvenance({
  pluginName,
  pin,
  sourceDir = null,
  expectedFiles = [],
  receiptPath = null,
  requireProvenance = false,
}) {
  const autoReceipt = receiptPath
    || (sourceDir && existsSync(join(sourceDir, "build-receipt.json"))
      ? join(sourceDir, "build-receipt.json")
      : null);
  if (autoReceipt) {
    return verifyBuildReceipt(pluginName, pin, autoReceipt, expectedFiles);
  }
  if (sourceDir && existsSync(join(sourceDir, ".git"))) {
    const git = (...args) =>
      execFileSync("git", ["-C", sourceDir, ...args], {
        encoding: "utf8",
        stdio: ["ignore", "pipe", "pipe"],
      }).trim();
    const head = git("rev-parse", "HEAD");
    if (head !== pin.commit) {
      throw new Error(
        `source checkout commit mismatch for '${pluginName}': checkout is at ${head}, catalog expects ${pin.commit}`,
      );
    }
    if (git("status", "--porcelain", "--untracked-files=all")) {
      throw new Error(
        `source checkout for '${pluginName}' at ${head} has uncommitted or untracked changes`,
      );
    }
    const trackedRaw = execFileSync(
      "git",
      ["-C", sourceDir, "ls-tree", "-r", "-z", "--name-only", pin.commit],
      { encoding: "utf8", maxBuffer: 16 * 1024 * 1024, stdio: ["ignore", "pipe", "pipe"] },
    );
    const tracked = new Set(trackedRaw.split("\0").filter(Boolean));
    for (const file of expectedFiles) {
      const rel = file.relPath ?? file.path;
      if (!tracked.has(rel)) {
        throw new Error(
          `staged file '${rel}' for '${pluginName}' is not tracked at pinned commit ${pin.commit} (ignored generated files require a build-receipt.json)`,
        );
      }
      const blob = execFileSync(
        "git",
        ["-C", sourceDir, "show", `${pin.commit}:${rel}`],
        { maxBuffer: 64 * 1024 * 1024, stdio: ["ignore", "pipe", "pipe"] },
      );
      const expectedSha = createHash("sha256").update(blob).digest("hex");
      if (expectedSha !== file.sha256) {
        throw new Error(
          `staged file '${rel}' for '${pluginName}' does not match pinned commit ${pin.commit}: expected ${expectedSha}, actual ${file.sha256}`,
        );
      }
    }
    return { commit: pin.commit, provenance: "git" };
  }
  if (requireProvenance) {
    throw new Error(
      `cannot verify provenance for '${pluginName}' against pinned commit ${pin.commit}: provide a clean git checkout or matching build-receipt.json`,
    );
  }
  return { commit: null, provenance: "unverified" };
}

function defaultCheckRemoteCommit(repo, commit) {
  execFileSync("gh", ["api", `repos/${repo}/commits/${commit}`, "--jq", ".sha"], {
    encoding: "utf8",
    stdio: ["ignore", "pipe", "pipe"],
  });
}

function resolveSelfBuildCommit(repoRoot) {
  const sha = execFileSync("git", ["-C", repoRoot, "rev-parse", "HEAD"], {
    encoding: "utf8",
    stdio: ["ignore", "pipe", "pipe"],
  }).trim();
  if (!FULL_SHA_RE.test(sha)) {
    throw new Error(`failed to resolve current build commit hash from ${repoRoot}`);
  }
  return sha;
}

export function resolveOfficialPluginPin(
  repoRoot,
  pluginName,
  { verifyRemote = false, checkRemoteCommit = defaultCheckRemoteCommit, log = console.error } = {},
) {
  const catalogPath = join(repoRoot, "plugins", "official.json");
  if (!existsSync(catalogPath)) {
    throw new Error(`missing official plugin catalog: ${catalogPath}`);
  }
  const catalog = JSON.parse(readFileSync(catalogPath, "utf8"));
  const entry = catalog.find(item => item.name === pluginName);
  if (!entry) {
    throw new Error(`official plugin '${pluginName}' is missing from plugins/official.json`);
  }
  if (typeof entry.repo !== "string" || !entry.repo.includes("/")) {
    throw new Error(`official plugin '${pluginName}' has invalid repository: ${entry.repo}`);
  }
  let resolvedCommit;
  if (entry.commit === SAME_AS_BUILD) {
    if (entry.repo !== "egregore-io/egregore-nexus") {
      throw new Error(
        `official plugin '${pluginName}' cannot use '${SAME_AS_BUILD}' for external repo ${entry.repo}`,
      );
    }
    resolvedCommit = resolveSelfBuildCommit(repoRoot);
    log(`official plugin '${pluginName}': '${SAME_AS_BUILD}' -> ${resolvedCommit}`);
  } else if (typeof entry.commit === "string" && FULL_SHA_RE.test(entry.commit)) {
    resolvedCommit = entry.commit;
  } else {
    throw new Error(
      `official plugin '${pluginName}' (${entry.repo}) is missing a pinned 40-char commit in plugins/official.json`,
    );
  }
  if (verifyRemote) {
    try {
      checkRemoteCommit(entry.repo, resolvedCommit);
    } catch (error) {
      throw new Error(
        `official plugin '${pluginName}' commit ${resolvedCommit} is not reachable on GitHub (${entry.repo}): ${error.message}`,
      );
    }
  }
  return { ...entry, commit: resolvedCommit };
}

export function validateOfficialPluginPins(
  repoRoot,
  { names = null, verifyRemote = false, checkRemoteCommit, log } = {},
) {
  const catalogPath = join(repoRoot, "plugins", "official.json");
  const catalog = JSON.parse(readFileSync(catalogPath, "utf8"));
  const targetNames = names ?? catalog.map(entry => entry.name);
  const resolved = {};
  for (const name of targetNames) {
    resolved[name] = resolveOfficialPluginPin(repoRoot, name, {
      verifyRemote,
      checkRemoteCommit,
      log,
    });
  }
  return resolved;
}

function sha256File(filePath) {
  return createHash("sha256").update(readFileSync(filePath)).digest("hex");
}

function copyTreeNoSymlinks(
  src,
  dest,
  {
    excludeNames = new Set(["__pycache__", ".git", "node_modules", ".DS_Store"]),
    skipRootNames = new Set(),
  } = {},
) {
  const stat = lstatSync(src);
  if (stat.isSymbolicLink()) {
    throw new Error(`refusing symlink while staging runtime subsystem: ${src}`);
  }
  if (stat.isDirectory()) {
    mkdirSync(dest, { recursive: true });
    for (const entry of readdirSync(src).sort()) {
      if (
        excludeNames.has(entry)
        || skipRootNames.has(entry)
        || entry.endsWith(".pyc")
        || entry.endsWith(".pyo")
      ) {
        continue;
      }
      copyTreeNoSymlinks(join(src, entry), join(dest, entry), { excludeNames });
    }
    return;
  }
  if (!stat.isFile()) {
    throw new Error(`refusing non-regular file while staging runtime subsystem: ${src}`);
  }
  mkdirSync(dirname(dest), { recursive: true });
  copyFileSync(src, dest);
}

function collectFileDigests(rootDir, baseDir = rootDir) {
  const out = [];
  if (!existsSync(rootDir)) return out;
  const walk = (current) => {
    const stat = lstatSync(current);
    if (stat.isSymbolicLink()) {
      throw new Error(`symlink not permitted in staged runtime subsystem: ${current}`);
    }
    if (stat.isDirectory()) {
      for (const name of readdirSync(current).sort()) {
        walk(join(current, name));
      }
      return;
    }
    if (!stat.isFile()) {
      throw new Error(`non-regular file not permitted in staged runtime subsystem: ${current}`);
    }
    const rel = relative(baseDir, current).replaceAll("\\", "/");
    out.push({ path: rel, sha256: sha256File(current), bytes: stat.size });
  };
  walk(rootDir);
  return out;
}

function isValidProxyDir(dir) {
  if (!dir || !existsSync(join(dir, "package.json"))) return false;
  try {
    const pkg = JSON.parse(readFileSync(join(dir, "package.json"), "utf8"));
    return pkg?.name === "@egregore/nexus-proxy"
      && typeof pkg?.bin?.["nexus-proxy"] === "string"
      && existsSync(join(dir, pkg.bin["nexus-proxy"]));
  } catch {
    return false;
  }
}

function stageBundledPluginDir({ root, pluginName, srcDir, siblingBinName, isWin }) {
  const resolvedSrc = resolve(srcDir);
  const manifestPath = join(resolvedSrc, "nexus-plugin.json");
  if (!existsSync(manifestPath) || !lstatSync(manifestPath).isFile()) {
    throw new Error(`bundled plugin '${pluginName}' missing nexus-plugin.json in ${resolvedSrc}`);
  }
  const manifest = JSON.parse(readFileSync(manifestPath, "utf8"));
  if (typeof manifest?.id !== "string" || !manifest.id.trim()) {
    throw new Error(`bundled plugin '${pluginName}' has invalid manifest id`);
  }
  const pluginDest = join(root, "plugins", pluginName);
  rmSync(pluginDest, { recursive: true, force: true });
  copyTreeNoSymlinks(resolvedSrc, pluginDest, { skipRootNames: new Set(["build-receipt.json"]) });

  // Verify every declared manifest file exists and matches its pinned SHA-256, and ensure executable bit on bin/*.
  if (manifest.files && typeof manifest.files === "object") {
    for (const [relPath, expectedSha] of Object.entries(manifest.files)) {
      const targetFile = join(pluginDest, relPath);
      if (!existsSync(targetFile) || !lstatSync(targetFile).isFile()) {
        throw new Error(`bundled plugin '${pluginName}' missing manifest file: ${relPath}`);
      }
      const actualSha = sha256File(targetFile);
      if (actualSha !== expectedSha) {
        throw new Error(`bundled plugin '${pluginName}' SHA-256 mismatch for ${relPath}: expected ${expectedSha}, got ${actualSha}`);
      }
      if (!isWin && relPath.startsWith("bin/")) {
        chmodSync(targetFile, 0o755);
      }
    }
  }
  if (typeof manifest.binary === "string" && manifest.binary.trim()) {
    const binPath = join(pluginDest, manifest.binary);
    if (existsSync(binPath) && lstatSync(binPath).isFile() && !isWin) {
      chmodSync(binPath, 0o755);
    }
  }

  const extraFiles = [];
  if (siblingBinName) {
    const srcBin = join(pluginDest, "bin", siblingBinName);
    if (!existsSync(srcBin) || !lstatSync(srcBin).isFile()) {
      throw new Error(`bundled plugin '${pluginName}' missing expected binary bin/${siblingBinName}`);
    }
    const destBinRel = `bin/${siblingBinName}`;
    const destBin = join(root, destBinRel);
    copyFileSync(srcBin, destBin);
    if (!isWin) chmodSync(destBin, 0o755);
    extraFiles.push({ path: destBinRel, sha256: sha256File(destBin), bytes: lstatSync(destBin).size });
  }

  return {
    id: manifest.id,
    version: manifest.version ?? null,
    path: `plugins/${pluginName}`,
    files: [...extraFiles, ...collectFileDigests(pluginDest, root)],
  };
}

export function stageRuntimeSubsystems({
  dest,
  target = "linux-x64-gnu",
  proxyDir,
  identitiesDir,
  mcpHubDir,
  proxyPluginDir,
  accountsBinary,
  accountsManifest,
  memoryBinary,
  recorderDir,
  repoRoot = REPO_ROOT,
  verifyPinsRemote = false,
  requireProvenance = verifyPinsRemote,
  proxyReceipt,
  identitiesReceipt,
  mcpHubReceipt,
  accountsReceipt,
  memoryReceipt,
  checkRemoteCommit,
}) {
  if (!dest) throw new Error("--dest is required");
  const isWin = target.startsWith("win32-");
  const exeSuffix = isWin ? ".exe" : "";
  const root = resolve(dest);
  mkdirSync(join(root, "bin"), { recursive: true });
  mkdirSync(join(root, "plugins"), { recursive: true });
  mkdirSync(join(root, "share"), { recursive: true });

  const pinOpts = { verifyRemote: verifyPinsRemote, checkRemoteCommit };
  const resolvedPin = name => resolveOfficialPluginPin(repoRoot, name, pinOpts);
  const relFiles = (files, prefix) =>
    files.map(f => ({
      ...f,
      relPath: f.path.startsWith(prefix) ? f.path.slice(prefix.length) : f.path,
    }));

  const subsystems = {};

  // 1. @egregore/nexus-proxy (pure Node ESM)
  const resolvedProxyDir = proxyDir
    ? resolve(proxyDir)
    : (proxyPluginDir && isValidProxyDir(resolve(proxyPluginDir))
      ? resolve(proxyPluginDir)
      : (isValidProxyDir(resolve(repoRoot, "..", "nexus-proxy")) ? resolve(repoRoot, "..", "nexus-proxy") : null));
  const proxyPin = (resolvedProxyDir || proxyPluginDir) ? resolvedPin("proxy") : null;
  if (resolvedProxyDir) {
    if (!isValidProxyDir(resolvedProxyDir)) {
      throw new Error(`invalid @egregore/nexus-proxy package directory: ${resolvedProxyDir}`);
    }
    const proxyDest = join(root, "share", "nexus-proxy");
    rmSync(proxyDest, { recursive: true, force: true });
    mkdirSync(proxyDest, { recursive: true });
    for (const item of ["package.json", "bin", "src", "schemas", "LICENSE", "README.md"]) {
      const candidate = join(resolvedProxyDir, item);
      if (existsSync(candidate)) {
        copyTreeNoSymlinks(candidate, join(proxyDest, item));
      }
    }
    const proxyPkg = JSON.parse(readFileSync(join(proxyDest, "package.json"), "utf8"));
    const proxyFiles = collectFileDigests(proxyDest, root);
    const prov = verifyArtifactProvenance({
      pluginName: "proxy",
      pin: proxyPin,
      sourceDir: resolvedProxyDir,
      expectedFiles: relFiles(proxyFiles, "share/nexus-proxy/"),
      receiptPath: proxyReceipt ? resolve(proxyReceipt) : null,
      requireProvenance,
    });
    subsystems.proxy = {
      name: proxyPkg.name,
      version: proxyPkg.version,
      catalogCommit: proxyPin.commit,
      commit: prov.commit,
      provenance: prov.provenance,
      path: "share/nexus-proxy",
      files: proxyFiles,
    };
  }

  // 1b. Bundled core plugins in plugins/{identities,mcp-hub,proxy} (auto-registered on fresh homes)
  if (identitiesDir) {
    const identitiesPin = resolvedPin("identities");
    const staged = stageBundledPluginDir({
      root,
      pluginName: "identities",
      srcDir: identitiesDir,
      siblingBinName: `nexus-identities${exeSuffix}`,
      isWin,
    });
    const prov = verifyArtifactProvenance({
      pluginName: "identities",
      pin: identitiesPin,
      sourceDir: resolve(identitiesDir),
      expectedFiles: relFiles(staged.files, "plugins/identities/"),
      receiptPath: identitiesReceipt ? resolve(identitiesReceipt) : null,
      requireProvenance,
    });
    subsystems.identitiesPlugin = {
      catalogCommit: identitiesPin.commit,
      commit: prov.commit,
      provenance: prov.provenance,
      ...staged,
    };
  }
  if (mcpHubDir) {
    const mcpHubPin = resolvedPin("mcp-hub");
    const staged = stageBundledPluginDir({
      root,
      pluginName: "mcp-hub",
      srcDir: mcpHubDir,
      siblingBinName: `nexus-mcp-hub${exeSuffix}`,
      isWin,
    });
    const prov = verifyArtifactProvenance({
      pluginName: "mcp-hub",
      pin: mcpHubPin,
      sourceDir: resolve(mcpHubDir),
      expectedFiles: relFiles(staged.files, "plugins/mcp-hub/"),
      receiptPath: mcpHubReceipt ? resolve(mcpHubReceipt) : null,
      requireProvenance,
    });
    subsystems.mcpHubPlugin = {
      catalogCommit: mcpHubPin.commit,
      commit: prov.commit,
      provenance: prov.provenance,
      ...staged,
    };
  }
  if (proxyPluginDir) {
    const resolvedProxyPlugin = resolve(proxyPluginDir);
    const proxyBinName = `nexus-proxy${exeSuffix}`;
    const staged = stageBundledPluginDir({
      root,
      pluginName: "proxy",
      srcDir: proxyPluginDir,
      siblingBinName: existsSync(join(resolvedProxyPlugin, "bin", proxyBinName)) ? proxyBinName : null,
      isWin,
    });
    const prov = verifyArtifactProvenance({
      pluginName: "proxy",
      pin: proxyPin,
      sourceDir: resolve(proxyPluginDir),
      expectedFiles: relFiles(staged.files, "plugins/proxy/"),
      receiptPath: proxyReceipt ? resolve(proxyReceipt) : null,
      requireProvenance,
    });
    subsystems.proxyPlugin = {
      catalogCommit: proxyPin.commit,
      commit: prov.commit,
      provenance: prov.provenance,
      ...staged,
    };
  }

  // 2. nexus-accounts plugin (binary + manifest template)
  if (accountsBinary) {
    const accountsPin = resolvedPin("accounts");
    const srcBin = resolve(accountsBinary);
    if (!existsSync(srcBin) || !lstatSync(srcBin).isFile()) {
      throw new Error(`--accounts-binary is not a regular file: ${srcBin}`);
    }
    const destBinRel = `bin/nexus-accounts${exeSuffix}`;
    const destBin = join(root, destBinRel);
    copyFileSync(srcBin, destBin);
    chmodSync(destBin, 0o755);

    const accountsShareDir = join(root, "share", "nexus-accounts");
    mkdirSync(accountsShareDir, { recursive: true });
    const manifestSrc = accountsManifest
      ? resolve(accountsManifest)
      : resolve(repoRoot, "..", "nexus-accounts", "nexus-plugin.json.template");
    if (!existsSync(manifestSrc) || !lstatSync(manifestSrc).isFile()) {
      throw new Error(`nexus-accounts manifest template not found: ${manifestSrc}`);
    }
    copyFileSync(manifestSrc, join(accountsShareDir, "nexus-plugin.json.template"));
    const binEntry = { path: destBinRel, sha256: sha256File(destBin), bytes: lstatSync(destBin).size };
    const accountsFiles = [
      binEntry,
      ...collectFileDigests(accountsShareDir, root),
    ];
    const defaultAccountsReceipt = existsSync(`${srcBin}.build-receipt.json`)
      ? `${srcBin}.build-receipt.json`
      : null;
    const prov = verifyArtifactProvenance({
      pluginName: "accounts",
      pin: accountsPin,
      expectedFiles: accountsFiles,
      receiptPath: accountsReceipt ? resolve(accountsReceipt) : defaultAccountsReceipt,
      requireProvenance,
    });
    subsystems.accounts = {
      catalogCommit: accountsPin.commit,
      commit: prov.commit,
      provenance: prov.provenance,
      binary: destBinRel,
      manifestTemplate: "share/nexus-accounts/nexus-plugin.json.template",
      files: accountsFiles,
    };
  }

  // 3. pact-memory-mcp binary (sibling of bin/nexus[.exe]) — refused unless pinned in official.json
  if (memoryBinary) {
    const memoryPin = resolvedPin("pact-memory");
    const srcMem = resolve(memoryBinary);
    if (!existsSync(srcMem) || !lstatSync(srcMem).isFile()) {
      throw new Error(`--memory-binary is not a regular file: ${srcMem}`);
    }
    const destMemRel = `bin/pact-memory-mcp${exeSuffix}`;
    const destMem = join(root, destMemRel);
    copyFileSync(srcMem, destMem);
    chmodSync(destMem, 0o755);
    const binEntry = { path: destMemRel, sha256: sha256File(destMem), bytes: lstatSync(destMem).size };
    const defaultMemoryReceipt = existsSync(`${srcMem}.build-receipt.json`)
      ? `${srcMem}.build-receipt.json`
      : null;
    const prov = verifyArtifactProvenance({
      pluginName: "pact-memory",
      pin: memoryPin,
      expectedFiles: [binEntry],
      receiptPath: memoryReceipt ? resolve(memoryReceipt) : defaultMemoryReceipt,
      requireProvenance,
    });
    subsystems.memory = {
      catalogCommit: memoryPin.commit,
      commit: prov.commit,
      provenance: prov.provenance,
      binary: destMemRel,
      files: [binEntry],
    };
  }

  // 4. recording-worker pure-Python sources (nexus_pact_recorder + egregore.nexus)
  const workerDest = join(root, "share", "recording-worker");
  if (recorderDir) {
    const recorderPin = resolvedPin("pact-recorder");
    const source = recorderSource(recorderDir, join(repoRoot, "plugins", "official.json"));
    const recorderSrc = join(source.subdir, "integrations", "pact-recorder", "src", "nexus_pact_recorder");
    const sdkSrc = join(repoRoot, "sdk", "python", "src", "egregore");
    if (!existsSync(recorderSrc) || !existsSync(sdkSrc)) {
      throw new Error("recording-worker needs integrations/pact-recorder in the pinned checkout and sdk/python in Nexus");
    }
    rmSync(workerDest, { recursive: true, force: true });
    copyTreeNoSymlinks(recorderSrc, join(workerDest, "site-packages", "nexus_pact_recorder"));
    copyTreeNoSymlinks(sdkSrc, join(workerDest, "site-packages", "egregore"));
    subsystems.recordingWorker = {
      commit: recorderPin.commit,
      path: "share/recording-worker",
      sitePackages: "share/recording-worker/site-packages",
      files: collectFileDigests(workerDest, root),
    };
  } else {
    rmSync(workerDest, { recursive: true, force: true });
  }

  const manifest = {
    schemaVersion: 1,
    target,
    subsystems,
  };
  writeFileSync(
    join(root, "share", "runtime-subsystems.json"),
    JSON.stringify(manifest, null, 2) + "\n",
    "utf8",
  );
  return manifest;
}

export function verifyRuntimeSubsystems(dest) {
  const root = resolve(dest);
  const manifestPath = join(root, "share", "runtime-subsystems.json");
  if (!existsSync(manifestPath)) {
    throw new Error(`missing runtime-subsystems.json in ${root}`);
  }
  const manifest = JSON.parse(readFileSync(manifestPath, "utf8"));
  if (manifest.schemaVersion !== 1 || typeof manifest.subsystems !== "object") {
    throw new Error("invalid runtime-subsystems.json schema");
  }
  for (const [name, entry] of Object.entries(manifest.subsystems)) {
    if (!Array.isArray(entry.files) || entry.files.length === 0) {
      throw new Error(`subsystem ${name} has empty file list`);
    }
    for (const file of entry.files) {
      const abs = join(root, file.path);
      if (!existsSync(abs) || lstatSync(abs).isSymbolicLink() || !lstatSync(abs).isFile()) {
        throw new Error(`subsystem ${name} missing or invalid file: ${file.path}`);
      }
      if (sha256File(abs) !== file.sha256) {
        throw new Error(`subsystem ${name} checksum mismatch: ${file.path}`);
      }
    }
  }
  return manifest;
}

if (resolve(process.argv[1] ?? "") === fileURLToPath(import.meta.url)) {
  const args = process.argv.slice(2);
  let dest;
  let target = "linux-x64-gnu";
  let proxyDir;
  let identitiesDir;
  let mcpHubDir;
  let proxyPluginDir;
  let accountsBinary;
  let accountsManifest;
  let memoryBinary;
  let recorderDir;
  let verifyOnly = false;
  let checkPins = false;
  let verifyPinsRemote = false;
  let requireProvenance = false;
  let proxyReceipt;
  let identitiesReceipt;
  let mcpHubReceipt;
  let accountsReceipt;
  let memoryReceipt;

  for (let i = 0; i < args.length; i += 1) {
    const arg = args[i];
    if (arg === "-h" || arg === "--help") {
      usage();
      process.exit(0);
    } else if (arg === "--dest") {
      dest = args[++i];
    } else if (arg === "--target") {
      target = args[++i];
    } else if (arg === "--proxy-dir") {
      proxyDir = args[++i];
    } else if (arg === "--identities-dir") {
      identitiesDir = args[++i];
    } else if (arg === "--mcp-hub-dir") {
      mcpHubDir = args[++i];
    } else if (arg === "--proxy-plugin-dir") {
      proxyPluginDir = args[++i];
    } else if (arg === "--accounts-binary") {
      accountsBinary = args[++i];
    } else if (arg === "--accounts-manifest") {
      accountsManifest = args[++i];
    } else if (arg === "--memory-binary") {
      memoryBinary = args[++i];
    } else if (arg === "--recording-worker") {
      recorderDir = args[++i];
      if (!recorderDir || recorderDir.startsWith("--")) throw new Error("--recording-worker requires a checkout");
    } else if (arg === "--no-recording-worker") {
      recorderDir = undefined;
    } else if (arg === "--verify") {
      verifyOnly = true;
    } else if (arg === "--check-pins") {
      checkPins = true;
    } else if (arg === "--verify-pins-remote") {
      verifyPinsRemote = true;
    } else if (arg === "--require-source-provenance") {
      requireProvenance = true;
    } else if (arg === "--proxy-receipt") {
      proxyReceipt = args[++i];
    } else if (arg === "--identities-receipt") {
      identitiesReceipt = args[++i];
    } else if (arg === "--mcp-hub-receipt") {
      mcpHubReceipt = args[++i];
    } else if (arg === "--accounts-receipt") {
      accountsReceipt = args[++i];
    } else if (arg === "--memory-receipt") {
      memoryReceipt = args[++i];
    } else {
      console.error(`unknown argument: ${arg}`);
      process.exit(2);
    }
  }

  try {
    if (checkPins) {
      const catalog = JSON.parse(readFileSync(join(REPO_ROOT, "plugins", "official.json"), "utf8"));
      const releaseNames = catalog
        .filter(entry => entry.name !== "pact-memory")
        .map(entry => entry.name);
      const resolved = validateOfficialPluginPins(REPO_ROOT, {
        names: releaseNames,
        verifyRemote: verifyPinsRemote,
      });
      for (const [name, entry] of Object.entries(resolved)) {
        console.log(`${name}: ${entry.repo} @ ${entry.commit}`);
      }
    } else if (verifyOnly) {
      verifyRuntimeSubsystems(dest);
    } else {
      stageRuntimeSubsystems({
        dest,
        target,
        proxyDir,
        identitiesDir,
        mcpHubDir,
        proxyPluginDir,
        accountsBinary,
        accountsManifest,
        memoryBinary,
        recorderDir,
        verifyPinsRemote,
        requireProvenance: requireProvenance || verifyPinsRemote,
        proxyReceipt,
        identitiesReceipt,
        mcpHubReceipt,
        accountsReceipt,
        memoryReceipt,
      });
    }
  } catch (error) {
    console.error(`stage-runtime-subsystems failed: ${error.message}`);
    process.exit(1);
  }
}
