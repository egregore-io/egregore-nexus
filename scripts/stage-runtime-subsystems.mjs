#!/usr/bin/env node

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
  --dest DIR                 Target package root (writes bin/ and share/)
  --target TARGET            Target triple (default: linux-x64-gnu)
  --proxy-dir DIR            Path to @egregore/nexus-proxy package (auto-detects ../nexus-proxy)
  --accounts-binary PATH     Path to nexus-accounts binary
  --accounts-manifest PATH   Path to nexus-plugin.json.template for nexus-accounts
  --memory-binary PATH       Path to pact-memory-mcp binary
  --no-recording-worker      Skip staging pure-Python recording-worker sources
  --verify                   Verify an already-staged --dest directory against share/runtime-subsystems.json
`);
}

function sha256File(filePath) {
  return createHash("sha256").update(readFileSync(filePath)).digest("hex");
}

function copyTreeNoSymlinks(src, dest, { excludeNames = new Set(["__pycache__", ".git", "node_modules", ".DS_Store"]) } = {}) {
  const stat = lstatSync(src);
  if (stat.isSymbolicLink()) {
    throw new Error(`refusing symlink while staging runtime subsystem: ${src}`);
  }
  if (stat.isDirectory()) {
    mkdirSync(dest, { recursive: true });
    for (const entry of readdirSync(src).sort()) {
      if (excludeNames.has(entry) || entry.endsWith(".pyc") || entry.endsWith(".pyo")) {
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

export function stageRuntimeSubsystems({
  dest,
  target = "linux-x64-gnu",
  proxyDir,
  accountsBinary,
  accountsManifest,
  memoryBinary,
  includeRecordingWorker = true,
  repoRoot = REPO_ROOT,
}) {
  if (!dest) throw new Error("--dest is required");
  const isWin = target.startsWith("win32-");
  const exeSuffix = isWin ? ".exe" : "";
  const root = resolve(dest);
  mkdirSync(join(root, "bin"), { recursive: true });
  mkdirSync(join(root, "share"), { recursive: true });

  const subsystems = {};

  // 1. @egregore/nexus-proxy (pure Node ESM)
  const resolvedProxyDir = proxyDir
    ? resolve(proxyDir)
    : (isValidProxyDir(resolve(repoRoot, "..", "nexus-proxy")) ? resolve(repoRoot, "..", "nexus-proxy") : null);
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
    subsystems.proxy = {
      name: proxyPkg.name,
      version: proxyPkg.version,
      path: "share/nexus-proxy",
      files: collectFileDigests(proxyDest, root),
    };
  }

  // 2. nexus-accounts plugin (binary + manifest template)
  if (accountsBinary) {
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
    subsystems.accounts = {
      binary: destBinRel,
      manifestTemplate: "share/nexus-accounts/nexus-plugin.json.template",
      files: [
        { path: destBinRel, sha256: sha256File(destBin), bytes: lstatSync(destBin).size },
        ...collectFileDigests(accountsShareDir, root),
      ],
    };
  }

  // 3. pact-memory-mcp binary (sibling of bin/nexus[.exe])
  if (memoryBinary) {
    const srcMem = resolve(memoryBinary);
    if (!existsSync(srcMem) || !lstatSync(srcMem).isFile()) {
      throw new Error(`--memory-binary is not a regular file: ${srcMem}`);
    }
    const destMemRel = `bin/pact-memory-mcp${exeSuffix}`;
    const destMem = join(root, destMemRel);
    copyFileSync(srcMem, destMem);
    chmodSync(destMem, 0o755);
    subsystems.memory = {
      binary: destMemRel,
      files: [{ path: destMemRel, sha256: sha256File(destMem), bytes: lstatSync(destMem).size }],
    };
  }

  // 4. recording-worker pure-Python sources (nexus_pact_recorder + egregore.nexus)
  if (includeRecordingWorker) {
    const recorderSrc = join(repoRoot, "integrations", "pact-recorder", "src", "nexus_pact_recorder");
    const sdkSrc = join(repoRoot, "sdk", "python", "src", "egregore");
    if (!existsSync(recorderSrc) || !existsSync(sdkSrc)) {
      throw new Error("recording-worker sources missing from repo (integrations/pact-recorder or sdk/python)");
    }
    const workerDest = join(root, "share", "recording-worker");
    rmSync(workerDest, { recursive: true, force: true });
    copyTreeNoSymlinks(recorderSrc, join(workerDest, "site-packages", "nexus_pact_recorder"));
    copyTreeNoSymlinks(sdkSrc, join(workerDest, "site-packages", "egregore"));
    subsystems.recordingWorker = {
      path: "share/recording-worker",
      sitePackages: "share/recording-worker/site-packages",
      files: collectFileDigests(workerDest, root),
    };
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
  let accountsBinary;
  let accountsManifest;
  let memoryBinary;
  let includeRecordingWorker = true;
  let verifyOnly = false;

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
    } else if (arg === "--accounts-binary") {
      accountsBinary = args[++i];
    } else if (arg === "--accounts-manifest") {
      accountsManifest = args[++i];
    } else if (arg === "--memory-binary") {
      memoryBinary = args[++i];
    } else if (arg === "--no-recording-worker") {
      includeRecordingWorker = false;
    } else if (arg === "--verify") {
      verifyOnly = true;
    } else {
      console.error(`unknown argument: ${arg}`);
      process.exit(2);
    }
  }

  try {
    if (verifyOnly) {
      verifyRuntimeSubsystems(dest);
    } else {
      stageRuntimeSubsystems({
        dest,
        target,
        proxyDir,
        accountsBinary,
        accountsManifest,
        memoryBinary,
        includeRecordingWorker,
      });
    }
  } catch (error) {
    console.error(`stage-runtime-subsystems failed: ${error.message}`);
    process.exit(1);
  }
}
