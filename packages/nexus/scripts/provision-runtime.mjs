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
  realpathSync,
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

const WINDOWS_PRESERVED_EXTENSIONS = new Set([
  ".exe",
  ".com",
  ".cmd",
  ".bat",
  ".ps1",
  ".mjs",
  ".cjs",
  ".js",
  ".sh",
  ".py",
]);

function hasWindowsPreservedExtension(filename) {
  const lower = filename.toLowerCase();
  const dot = lower.lastIndexOf(".");
  if (dot <= 0) return false;
  return WINDOWS_PRESERVED_EXTENSIONS.has(lower.slice(dot));
}

export function resolveTemplateExeName(template, platform) {
  if (typeof template?.binary !== "string" || !template.binary.trim()) {
    return null;
  }
  const normalized = template.binary.replace(/\\/g, "/");
  if (normalized.startsWith("/") || normalized.split("/").some((seg) => seg === "..")) {
    return null;
  }
  let exeName = basename(normalized);
  if (platform === "win32" && !hasWindowsPreservedExtension(exeName)) {
    exeName = `${exeName}.exe`;
  }
  return SAFE_EXE_NAME_RE.test(exeName) ? exeName : null;
}

function provisionBundledPlugins({ nativeDir, nexusHome, platform = process.platform }) {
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

  // 1. Register full bundled plugin directories under <nativeDir>/plugins/<name>/nexus-plugin.json
  //    (matching the local runtime's runtime/plugins/ layout: identities, mcp-hub, proxy).
  const pluginsDir = join(nativeDir, "plugins");
  if (existsSync(pluginsDir) && lstatSync(pluginsDir).isDirectory()) {
    for (const entry of readdirSync(pluginsDir).sort()) {
      const entryDir = join(pluginsDir, entry);
      if (!lstatSync(entryDir).isDirectory()) continue;
      const manifestSrc = join(entryDir, "nexus-plugin.json");
      if (!existsSync(manifestSrc) || !lstatSync(manifestSrc).isFile()) continue;

      let manifest;
      try {
        manifest = JSON.parse(readFileSync(manifestSrc, "utf8"));
      } catch {
        continue;
      }
      const pluginId = typeof manifest?.id === "string" ? manifest.id.trim() : "";
      if (!SAFE_PLUGIN_ID_RE.test(pluginId)) continue;
      // Non-destructive: never overwrite an already-registered plugin entry.
      if (registry.plugins && Object.hasOwn(registry.plugins, pluginId)) {
        provisioned[pluginId] = { status: "skipped", reason: "already_registered" };
        continue;
      }

      const installDir = join(nexusHome, "plugins", pluginId);
      mkdirSync(dirname(installDir), { recursive: true, mode: 0o700 });
      rmSync(installDir, { recursive: true, force: true });
      cpSync(entryDir, installDir, { recursive: true });
      if (platform !== "win32" && typeof manifest.binary === "string" && manifest.binary.trim()) {
        const installedBin = join(installDir, manifest.binary);
        if (existsSync(installedBin) && lstatSync(installedBin).isFile()) {
          chmodSync(installedBin, 0o755);
        }
      }

      let activatedBinary = null;
      const exeName = resolveTemplateExeName(manifest, platform);
      const isDaemonOnly =
        (manifest?.cliSubcommand === null || manifest?.cliSubcommand === undefined) &&
        (!Array.isArray(manifest?.commands) || manifest.commands.length === 0);
      if (!isDaemonOnly && exeName && typeof manifest.binary === "string") {
        const srcBin = join(installDir, manifest.binary);
        if (existsSync(srcBin) && lstatSync(srcBin).isFile()) {
          activatedBinary = join(nexusHome, "bin", exeName);
          atomicCopyExecutable(srcBin, activatedBinary, platform);
        }
      }

      const now = Date.now();
      registry.schemaVersion = 1;
      registry.plugins = {
        ...(registry.plugins ?? {}),
        [pluginId]: {
          id: pluginId,
          state: "enabled",
          stateDir: typeof manifest?.stateDir === "string" ? manifest.stateDir : pluginId,
          installDir,
          activatedBinary,
          installedAt: now,
          updatedAt: now,
          manifest,
        },
      };
      registryDirty = true;
      provisioned[pluginId] = {
        status: "provisioned",
        installDir,
        activatedBinary,
        manifestPath: join(installDir, "nexus-plugin.json"),
        registryPath,
      };
    }
  }

  // 2. Legacy template-based plugins under <nativeDir>/share/*/nexus-plugin.json.template
  const shareDir = join(nativeDir, "share");
  if (!existsSync(shareDir) || !lstatSync(shareDir).isDirectory()) {
    if (registryDirty) {
      atomicWritePrivateJson(registryPath, registry, platform);
    }
    return provisioned;
  }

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
    const isDaemonOnly =
      template?.cliSubcommand === null &&
      (!Array.isArray(template?.commands) || template.commands.length === 0);
    const activatedBinary = isDaemonOnly ? null : join(nexusHome, "bin", exeName);
    const manifestPath = join(installDir, "nexus-plugin.json");

    atomicCopyExecutable(srcBinary, installedBinary, platform);
    if (activatedBinary) {
      atomicCopyExecutable(srcBinary, activatedBinary, platform);
    }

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
        stateDir: typeof template?.stateDir === "string" ? template.stateDir : pluginId,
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

function safeRealpath(p) {
  try {
    return realpathSync(p);
  } catch {
    return resolve(p);
  }
}

function isPidAlive(pid, killFn = process.kill) {
  if (!Number.isInteger(pid) || pid <= 0) return false;
  try {
    killFn(pid, 0);
    return true;
  } catch (err) {
    return err?.code === "EPERM";
  }
}

function parseSystemdUnitExecBinary(unitPath) {
  if (!existsSync(unitPath)) return null;
  try {
    const text = readFileSync(unitPath, "utf8");
    for (const line of text.split(/\r?\n/)) {
      const trimmed = line.trim();
      if (!trimmed.startsWith("ExecStart=")) continue;
      let rhs = trimmed.slice("ExecStart=".length).trim();
      rhs = rhs.replace(/^[-@:+!]+/, "").trim();
      if (!rhs) return null;
      if (rhs.startsWith("\"")) {
        const end = rhs.indexOf("\"", 1);
        return end > 1 ? rhs.slice(1, end) : null;
      }
      return rhs.split(/\s+/)[0] || null;
    }
  } catch {
    // Ignore unreadable unit files.
  }
  return null;
}

export function reconcileRunningDaemon({
  nexusHome,
  nativeBinary,
  installedVersion = "",
  platform = process.platform,
  env = process.env,
  stdout = process.stdout,
  stderr = process.stderr,
  spawnSyncImpl = spawnSync,
  killImpl = process.kill,
}) {
  const markerPath = join(nexusHome, ".daemon-upgrade-pending.json");

  // 1. On Linux, check if a systemd --user unit points to a different Nexus binary.
  //    Safer default: never silently overwrite a user's systemd unit during `npm install`;
  //    print the exact single command (`nexus daemon install`) to repoint it explicitly.
  if (platform === "linux" && nativeBinary) {
    const home = env.HOME || homedir();
    const xdgConfig = env.XDG_CONFIG_HOME && env.XDG_CONFIG_HOME.trim()
      ? env.XDG_CONFIG_HOME.trim()
      : join(home, ".config");
    const unitPath = join(xdgConfig, "systemd", "user", "nexus-daemon.service");
    const unitExec = parseSystemdUnitExecBinary(unitPath);
    if (unitExec) {
      const unitReal = safeRealpath(unitExec);
      const nativeReal = safeRealpath(nativeBinary);
      if (unitReal !== nativeReal) {
        stdout.write(
          [
            "Notice: systemd user unit nexus-daemon.service currently points to a different Nexus binary:",
            `  ${unitExec}`,
            "This npm install placed Nexus at:",
            `  ${nativeBinary}`,
            "To repoint the background daemon to this npm install, run:",
            "  nexus daemon install",
            "",
          ].join("\n"),
        );
        return {
          status: "foreign_systemd_unit",
          unitPath,
          unitExec,
          nativeBinary,
        };
      }
    }
  }

  // 2. Check if a daemon is currently running for this NEXUS_HOME.
  const pidPath = join(nexusHome, "daemon.pid");
  if (!existsSync(pidPath)) {
    rmSync(markerPath, { force: true });
    return { status: "not_running" };
  }
  const pid = Number.parseInt(readFileSync(pidPath, "utf8").trim(), 10);
  if (!isPidAlive(pid, killImpl)) {
    rmSync(markerPath, { force: true });
    return { status: "stale_pid", pid };
  }

  if (!nativeBinary || !existsSync(nativeBinary)) {
    return { status: "skipped", reason: "no_native_binary", pid };
  }

  // 3. Running daemon without a foreign systemd unit: attempt a clean restart onto the new binary.
  const restarted = spawnSyncImpl(nativeBinary, ["daemon", "restart"], {
    encoding: "utf8",
    env: { ...env, NEXUS_HOME: nexusHome },
    timeout: 15_000,
    windowsHide: true,
  });
  if (restarted.status === 0) {
    rmSync(markerPath, { force: true });
    stdout.write(`Nexus restarted the running daemon (previous pid ${pid}) onto the newly installed binary.\n`);
    return { status: "restarted", pid };
  }

  // Restart failed while old daemon is still running: write upgrade-pending marker and warn loudly.
  const detail = (restarted.stderr || restarted.stdout || restarted.error?.message || `exit ${restarted.status}`).trim();
  atomicWritePrivateJson(
    markerPath,
    {
      pid,
      installedVersion,
      nativeBinary,
      detectedAt: new Date().toISOString(),
      detail,
    },
    platform,
  );
  stderr.write(
    [
      `WARNING: An older Nexus daemon (pid ${pid}) is still running and could not be restarted automatically.`,
      detail ? `  Reason: ${detail}` : "",
      "  Run `nexus daemon stop` followed by `nexus daemon start` (or `nexus daemon restart`) before using the new CLI.",
      "",
    ]
      .filter(Boolean)
      .join("\n"),
  );
  return { status: "restart_failed", pid, detail, markerPath };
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
      const nexusHome = defaultNexusHome(process.env);
      if (nativeDir) {
        provisionRuntimeSubsystems({
          nativeDir,
          nexusHome,
        });
      }
    } catch (error) {
      process.stderr.write(`nexus postinstall runtime provisioning warning: ${error.message}\n`);
    }
  }
}
