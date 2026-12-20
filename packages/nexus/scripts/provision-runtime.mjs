#!/usr/bin/env node

import { spawnSync } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import {
  chmodSync,
  copyFileSync,
  cpSync,
  existsSync,
  lstatSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  renameSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { createRequire } from "node:module";
import { homedir } from "node:os";
import { basename, dirname, join, resolve } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

function isGlobalInstall(env) {
  return env.npm_config_global === "true" || env.npm_config_location === "global";
}

function defaultNexusHome(env) {
  if (env.NEXUS_HOME && env.NEXUS_HOME.trim()) {
    return resolve(env.NEXUS_HOME.trim());
  }
  const home = env.HOME || env.USERPROFILE || homedir();
  return join(home, ".nexus");
}

function sha256File(path) {
  return createHash("sha256").update(readFileSync(path)).digest("hex");
}

function atomicCopyExecutable(src, dest, platform) {
  mkdirSync(dirname(dest), { recursive: true, mode: 0o700 });
  const tmp = `${dest}.${process.pid}.${randomUUID()}.tmp`;
  try {
    copyFileSync(src, tmp);
    if (platform !== "win32") chmodSync(tmp, 0o755);
    renameSync(tmp, dest);
  } finally {
    rmSync(tmp, { force: true });
  }
}

function atomicWritePrivateJson(dest, value, platform) {
  mkdirSync(dirname(dest), { recursive: true, mode: 0o700 });
  const tmp = `${dest}.${process.pid}.${randomUUID()}.tmp`;
  try {
    writeFileSync(tmp, JSON.stringify(value, null, 2) + "\n", { mode: 0o600 });
    if (platform !== "win32") chmodSync(tmp, 0o600);
    renameSync(tmp, dest);
  } finally {
    rmSync(tmp, { force: true });
  }
}

async function resolveNativeDir(umbrellaRoot) {
  try {
    const req = createRequire(join(umbrellaRoot, "package.json"));
    const cliPkgPath = req.resolve("@egregore/nexus-cli/package.json");
    const cliRoot = dirname(cliPkgPath);
    const nativeRoot = join(cliRoot, "native");
    if (existsSync(nativeRoot)) {
      for (const entry of readdirSync(nativeRoot)) {
        const candidate = join(nativeRoot, entry);
        if (lstatSync(candidate).isDirectory() && existsSync(join(candidate, "share"))) {
          return candidate;
        }
      }
    }
    // Fallback when @egregore/nexus postinstall runs before @egregore/nexus-cli postinstall.
    const nativePkgMod = await import(pathToFileURL(join(cliRoot, "lib", "native-package.mjs")).href);
    const selected = nativePkgMod.selectedNativePackage({ packageRoot: cliRoot });
    if (selected?.packageDir && existsSync(join(selected.packageDir, "share"))) {
      return selected.packageDir;
    }
  } catch {
    // Package not materialized or platform package unavailable.
  }
  return null;
}

const SAFE_PLUGIN_ID_RE = /^[a-z0-9][a-z0-9_-]{0,63}$/;
const SAFE_EXE_NAME_RE = /^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/;

function resolveBundledBinary(nativeDir, exeName) {
  const direct = join(nativeDir, exeName);
  if (existsSync(direct) && lstatSync(direct).isFile()) return direct;
  const nested = join(nativeDir, "bin", exeName);
  if (existsSync(nested) && lstatSync(nested).isFile()) return nested;
  return null;
}

function resolveTemplateExeName(template, platform) {
  if (typeof template?.binary !== "string" || !template.binary.trim()) {
    return null;
  }
  const normalized = template.binary.replace(/\\/g, "/");
  if (normalized.startsWith("/") || normalized.split("/").some((seg) => seg === "..")) {
    return null;
  }
  let exeName = basename(normalized);
  if (platform === "win32" && !exeName.toLowerCase().endsWith(".exe")) {
    exeName = `${exeName}.exe`;
  }
  return SAFE_EXE_NAME_RE.test(exeName) ? exeName : null;
}

function provisionBundledPlugins({ nativeDir, nexusHome, platform = process.platform }) {
  const shareDir = join(nativeDir, "share");
  if (!existsSync(shareDir) || !lstatSync(shareDir).isDirectory()) {
    return {};
  }

  const registryPath = join(nexusHome, "plugins", "registry.json");
  let registry = { schemaVersion: 1, plugins: {} };
  if (existsSync(registryPath)) {
    try {
      const parsed = JSON.parse(readFileSync(registryPath, "utf8"));
      if (parsed && typeof parsed === "object" && typeof parsed.plugins === "object") {
        registry = parsed;
      }
    } catch {
      // Fall back to fresh registry structure if corrupted.
    }
  }

  const provisioned = {};
  let registryDirty = false;

  for (const entry of readdirSync(shareDir).sort()) {
    const entryDir = join(shareDir, entry);
    if (!lstatSync(entryDir).isDirectory()) continue;
    const templatePath = join(entryDir, "nexus-plugin.json.template");
    if (!existsSync(templatePath) || !lstatSync(templatePath).isFile()) continue;

    let template;
    try {
      template = JSON.parse(readFileSync(templatePath, "utf8"));
    } catch {
      continue;
    }

    const pluginId = typeof template?.id === "string" ? template.id.trim() : "";
    if (!SAFE_PLUGIN_ID_RE.test(pluginId)) continue;

    const exeName = resolveTemplateExeName(template, platform);
    const srcBinary = exeName ? resolveBundledBinary(nativeDir, exeName) : null;
    if (!exeName || !srcBinary) {
      provisioned[pluginId] = { status: "skipped", reason: "not_bundled" };
      continue;
    }

    const installDir = join(nexusHome, "plugins", pluginId);
    const installedBinaryRel = `bin/${exeName}`;
    const installedBinary = join(installDir, "bin", exeName);
    const activatedBinary = join(nexusHome, "bin", exeName);
    const manifestPath = join(installDir, "nexus-plugin.json");

    atomicCopyExecutable(srcBinary, installedBinary, platform);
    atomicCopyExecutable(srcBinary, activatedBinary, platform);

    const digest = sha256File(installedBinary);
    const manifest = {
      ...template,
      binary: installedBinaryRel,
      files: {
        [installedBinaryRel]: digest,
      },
    };
    atomicWritePrivateJson(manifestPath, manifest, platform);

    const now = Date.now();
    const prev = registry.plugins?.[pluginId];
    registry.schemaVersion = 1;
    registry.plugins = {
      ...(registry.plugins ?? {}),
      [pluginId]: {
        id: pluginId,
        state: "enabled",
        stateDir: pluginId,
        installDir,
        activatedBinary,
        installedAt: typeof prev?.installedAt === "number" ? prev.installedAt : now,
        updatedAt: now,
        manifest,
      },
    };
    registryDirty = true;

    provisioned[pluginId] = {
      status: "provisioned",
      installDir,
      installedBinary,
      activatedBinary,
      manifestPath,
      registryPath,
      sha256: digest,
    };
  }

  if (registryDirty) {
    atomicWritePrivateJson(registryPath, registry, platform);
  }

  return provisioned;
}

function findVenvSitePackages(venvDir, platform = process.platform) {
  if (platform === "win32") {
    const sp = join(venvDir, "Lib", "site-packages");
    return existsSync(sp) ? sp : null;
  }
  const libDir = join(venvDir, "lib");
  if (!existsSync(libDir)) return null;
  for (const entry of readdirSync(libDir).sort()) {
    if (entry.startsWith("python")) {
      const sp = join(libDir, entry, "site-packages");
      if (existsSync(sp)) return sp;
    }
  }
  return null;
}

function provisionRecordingWorker({ nativeDir, nexusHome, platform = process.platform, pythonBin = "python3" }) {
  const bundledSite = join(nativeDir, "share", "recording-worker", "site-packages");
  if (!existsSync(bundledSite)) {
    return { status: "skipped", reason: "not_bundled" };
  }
  const venvDir = join(nexusHome, "runtime", "recording-worker");
  const venvPython = platform === "win32"
    ? join(venvDir, "Scripts", "python.exe")
    : join(venvDir, "bin", "python");

  if (!existsSync(venvPython)) {
    mkdirSync(dirname(venvDir), { recursive: true, mode: 0o700 });
    const created = spawnSync(pythonBin, ["-m", "venv", "--without-pip", venvDir], {
      encoding: "utf8",
      timeout: 30_000,
      windowsHide: true,
    });
    if (created.status !== 0) {
      return {
        status: "skipped",
        reason: `python_venv_unavailable: ${(created.stderr || created.error?.message || "exit " + created.status).trim()}`,
      };
    }
  }

  const sitePackages = findVenvSitePackages(venvDir, platform);
  if (!sitePackages) {
    return { status: "skipped", reason: "venv_site_packages_missing" };
  }

  for (const pkg of ["nexus_pact_recorder", "egregore"]) {
    const src = join(bundledSite, pkg);
    if (!existsSync(src)) continue;
    const dst = join(sitePackages, pkg);
    rmSync(dst, { recursive: true, force: true });
    cpSync(src, dst, { recursive: true });
  }

  return { status: "provisioned", venvDir, python: venvPython };
}

export function provisionRuntimeSubsystems({
  nativeDir,
  nexusHome,
  platform = process.platform,
  pythonBin = "python3",
}) {
  if (!nativeDir || !existsSync(nativeDir)) {
    return {
      plugins: {},
      recordingWorker: { status: "skipped", reason: "no_native_dir" },
    };
  }
  mkdirSync(nexusHome, { recursive: true, mode: 0o700 });
  const plugins = provisionBundledPlugins({ nativeDir, nexusHome, platform });
  const recordingWorker = provisionRecordingWorker({ nativeDir, nexusHome, platform, pythonBin });
  return { plugins, ...plugins, recordingWorker };
}

if (resolve(process.argv[1] ?? "") === fileURLToPath(import.meta.url)) {
  if (isGlobalInstall(process.env) && process.env.NEXUS_SKIP_RUNTIME_PROVISION !== "1") {
    try {
      const umbrellaRoot = resolve(dirname(fileURLToPath(import.meta.url)), "..");
      const nativeDir = await resolveNativeDir(umbrellaRoot);
      if (nativeDir) {
        provisionRuntimeSubsystems({
          nativeDir,
          nexusHome: defaultNexusHome(process.env),
        });
      }
    } catch (error) {
      process.stderr.write(`nexus postinstall runtime provisioning warning: ${error.message}\n`);
    }
  }
}
