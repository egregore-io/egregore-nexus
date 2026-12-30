import { spawn, spawnSync } from "node:child_process";
import crypto from "node:crypto";
import fs from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import process from "node:process";
import { fileURLToPath } from "node:url";

const LIB_DIR = path.dirname(fileURLToPath(import.meta.url));
export const REPO_ROOT = path.resolve(LIB_DIR, "..", "..");
export const STATIC_SERVER_SCRIPT = path.join(LIB_DIR, "nexus-sandbox-static-server.mjs");

export const FORBIDDEN_GATEWAY_PORTS = new Set([
  4100, 4101, 4102, 4103, 4104, 4105, 4106, 4107, 4108, 4109, 4110, 9463,
]);

export const SANDBOX_NAME_RE = /^[a-z0-9][a-z0-9_-]{0,31}$/;

/** Six standing test agents covering Claude, Codex, and agy in headed and headless modes. */
export const TEST_AGENTS = Object.freeze([
  Object.freeze({ name: "sb-claude-headed", harness: "claude", mode: "headed", role: "sandbox-test-claude-headed" }),
  Object.freeze({ name: "sb-claude-headless", harness: "claude", mode: "headless", role: "sandbox-test-claude-headless" }),
  Object.freeze({ name: "sb-codex-headed", harness: "codex", mode: "headed", role: "sandbox-test-codex-headed" }),
  Object.freeze({ name: "sb-codex-headless", harness: "codex", mode: "headless", role: "sandbox-test-codex-headless" }),
  Object.freeze({ name: "sb-agy-headed", harness: "agy", mode: "headed", role: "sandbox-test-agy-headed" }),
  Object.freeze({ name: "sb-agy-headless", harness: "agy", mode: "headless", role: "sandbox-test-agy-headless" }),
]);

/**
 * Resolve the real OS user's home directory via getpwuid (os.userInfo), NOT $HOME.
 * Agents launched under isolated account homes have HOME pointing into ~/.nexus/accounts/homes/...,
 * so relying on $HOME would mis-detect live ~/.nexus and user tools.
 */
export function resolveRealUserHome(overrideHome) {
  if (overrideHome && path.isAbsolute(overrideHome)) {
    return path.resolve(overrideHome);
  }
  try {
    const info = os.userInfo();
    if (info?.homedir && path.isAbsolute(info.homedir)) {
      return path.resolve(info.homedir);
    }
  } catch {
    // Fallback to os.homedir() below.
  }
  return path.resolve(os.homedir());
}

/**
 * Deterministic, conflict-free port block per sandbox name, far outside 4100..4110 and 9463.
 * - "default": gateway 4610, mcpHub 4612, lensUi 4614, lensCdp 9610
 * - named sandboxes: gateway 4620..5090 (stride 10), mcpHub +2, lensUi +4, lensCdp 9611..9658
 */
export function portsForSandboxName(name = "default") {
  if (name === "default") {
    return {
      gatewayPort: 4610,
      mcpHubPort: 4612,
      lensUiPort: 4614,
      lensCdpPort: 9610,
    };
  }
  const digest = crypto.createHash("sha256").update(`egregore-sandbox:${name}`).digest();
  const slot = 1 + (digest.readUInt16BE(0) % 48); // 1..48
  const base = 4610 + slot * 10; // 4620..5090
  return {
    gatewayPort: base,
    mcpHubPort: base + 2,
    lensUiPort: base + 4,
    lensCdpPort: 9610 + slot, // 9611..9658
  };
}

function isSameOrInside(candidate, forbidden) {
  const a = path.resolve(candidate);
  const b = path.resolve(forbidden);
  return a === b || a.startsWith(b + path.sep);
}

function safeRealpathOrResolve(target) {
  const resolved = path.resolve(target);
  try {
    return fs.realpathSync(resolved);
  } catch {
    // Walk up until an existing ancestor resolves so symlinked parents are still caught.
    const tail = [];
    let cur = resolved;
    while (true) {
      const parent = path.dirname(cur);
      tail.unshift(path.basename(cur));
      if (parent === cur) return resolved;
      try {
        const realParent = fs.realpathSync(parent);
        return path.join(realParent, ...tail);
      } catch {
        cur = parent;
      }
    }
  }
}

export function assertSandboxPath(label, dir, home) {
  const realHome = resolveRealUserHome(home);
  const liveNexus = path.join(realHome, ".nexus");
  const liveLensDev = path.join(realHome, ".local", "state", "lens-projects-dev");
  const liveLensShare = path.join(realHome, ".local", "share", "egregore-lens");

  if (!dir || !path.isAbsolute(dir)) {
    throw new Error(`Sandbox ${label} must be an absolute path (got: ${dir})`);
  }
  const resolved = safeRealpathOrResolve(dir);
  if (resolved === "/" || resolved === realHome || resolved === "/tmp") {
    throw new Error(`Refusing unsafe sandbox ${label}: ${resolved}`);
  }
  if (isSameOrInside(resolved, liveNexus) || isSameOrInside(liveNexus, resolved)) {
    throw new Error(
      `Refusing sandbox ${label} (${resolved}): overlaps live Nexus home (${liveNexus})`,
    );
  }
  if (isSameOrInside(resolved, liveLensDev) || isSameOrInside(liveLensDev, resolved)) {
    throw new Error(
      `Refusing sandbox ${label} (${resolved}): overlaps live Lens dev state (${liveLensDev})`,
    );
  }
  if (isSameOrInside(resolved, liveLensShare) || isSameOrInside(liveLensShare, resolved)) {
    throw new Error(
      `Refusing sandbox ${label} (${resolved}): overlaps live Lens share state (${liveLensShare})`,
    );
  }
}

/**
 * Fail-closed isolation invariant checker. Called before every mutating operation.
 * Guarantees the sandbox can NEVER target live ~/.nexus, port 4100..4110, live MCP Hub 4102,
 * live Lens data home, or live Lens CDP port 9463.
 */
export function assertSafeSandboxConfig(cfg) {
  if (!cfg.name || !SANDBOX_NAME_RE.test(cfg.name)) {
    throw new Error(
      `Invalid sandbox name "${cfg.name}": must match ${SANDBOX_NAME_RE}`,
    );
  }

  for (const [label, dir] of [
    ["sandboxRoot", cfg.sandboxRoot],
    ["nexusHome", cfg.nexusHome],
    ["lensDataHome", cfg.lensDataHome],
    ["recordingRoot", cfg.recordingRoot],
    ["workspaceDir", cfg.workspaceDir],
  ]) {
    assertSandboxPath(label, dir, cfg.realUserHome);
  }

  const seenPorts = new Map();
  for (const [label, port] of [
    ["gatewayPort", cfg.gatewayPort],
    ["mcpHubPort", cfg.mcpHubPort],
    ["lensUiPort", cfg.lensUiPort],
    ["lensCdpPort", cfg.lensCdpPort],
  ]) {
    if (!Number.isInteger(port) || port < 1024 || port > 65535) {
      throw new Error(`Invalid sandbox ${label}: ${port}`);
    }
    if (FORBIDDEN_GATEWAY_PORTS.has(port)) {
      throw new Error(
        `Refusing sandbox ${label}=${port}: reserved for live Nexus/Lens (4100-4110, 9463)`,
      );
    }
    if (seenPorts.has(port)) {
      throw new Error(
        `Sandbox port collision: ${label} and ${seenPorts.get(port)} both use ${port}`,
      );
    }
    seenPorts.set(port, label);
  }
}

function isExecutableFile(filePath) {
  try {
    const st = fs.statSync(filePath);
    if (!st.isFile()) return false;
    fs.accessSync(filePath, fs.constants.X_OK);
    return true;
  } catch {
    return false;
  }
}

function findNewestDesktopRuntime(realHome) {
  const stateDir = path.join(realHome, ".local", "state", "nexus");
  let entries = [];
  try {
    entries = fs.readdirSync(stateDir, { withFileTypes: true });
  } catch {
    return null;
  }
  const candidates = [];
  for (const ent of entries) {
    if (!ent.isDirectory() || !ent.name.startsWith("desktop-")) continue;
    const runtimeDir = path.join(stateDir, ent.name, "runtime");
    const bin = path.join(runtimeDir, "bin", "nexus");
    const gw = path.join(runtimeDir, "gateway", "scripts", "nexus-gateway.mjs");
    if (isExecutableFile(bin) && fs.existsSync(gw)) {
      try {
        const markerPath = path.join(runtimeDir, "SOURCE-COMMIT");
        const st = fs.existsSync(markerPath)
          ? fs.statSync(markerPath)
          : fs.statSync(runtimeDir);
        candidates.push({ runtimeDir, mtimeMs: st.mtimeMs });
      } catch {
        // ignore race
      }
    }
  }
  candidates.sort((a, b) => b.mtimeMs - a.mtimeMs);
  return candidates[0]?.runtimeDir || null;
}

export function findBestLensBundle(realHome, env = process.env) {
  const projectBase = path.join(realHome, "Projects", "egregore-project");
  const candidates = [
    env.LENS_SOURCE_DIR ? path.resolve(env.LENS_SOURCE_DIR) : null,
    path.join(projectBase, "egregore-lens"),
  ].filter(Boolean);
  for (const dir of candidates) {
    const mainCjs = path.join(dir, "electron", "main.cjs");
    const distIdx = path.join(dir, "dist", "index.html");
    const electronBin = path.join(dir, "node_modules", "electron", "dist", "electron");
    if (fs.existsSync(mainCjs) && fs.existsSync(distIdx) && isExecutableFile(electronBin)) {
      const venvPy = [
        path.join(dir, ".venv", "bin", "python"),
        path.join(projectBase, "egregore-lens", ".venv", "bin", "python"),
      ].find(isExecutableFile);
      return {
        lensDir: dir,
        distDir: path.join(dir, "dist"),
        mainCjs,
        electronBin,
        pythonBin: venvPy || "python3",
      };
    }
  }
  // Fallback to newest Lens release cache layout: explicit LENS_RELEASE_CACHE first,
  // then ~/.cache/lens-release and any ~/.cache/*-lens-release directory.
  const cacheDirs = [];
  if (env.LENS_RELEASE_CACHE && env.LENS_RELEASE_CACHE.trim()) {
    cacheDirs.push(path.resolve(env.LENS_RELEASE_CACHE.trim()));
  } else {
    const dotCache = path.join(realHome, ".cache");
    cacheDirs.push(path.join(dotCache, "lens-release"));
    try {
      for (const ent of fs.readdirSync(dotCache, { withFileTypes: true })) {
        if (ent.isDirectory() && ent.name.endsWith("-lens-release")) {
          cacheDirs.push(path.join(dotCache, ent.name));
        }
      }
    } catch {
      // ignore missing ~/.cache
    }
  }
  const found = [];
  for (const cacheDir of cacheDirs) {
    try {
      const entries = fs.readdirSync(cacheDir, { withFileTypes: true });
      for (const ent of entries) {
        if (!ent.isDirectory()) continue;
        const base = path.join(cacheDir, ent.name);
        const hostDir = path.join(base, "host");
        const distDir = path.join(base, "renderer");
        const mainCjs = path.join(hostDir, "electron", "main.cjs");
        const electronBin = path.join(hostDir, "node_modules", "electron", "dist", "electron");
        if (
          fs.existsSync(mainCjs) &&
          fs.existsSync(path.join(distDir, "index.html")) &&
          isExecutableFile(electronBin)
        ) {
          const venvPy = path.join(hostDir, ".venv", "bin", "python");
          found.push({
            mtimeMs: fs.statSync(base).mtimeMs,
            lensDir: hostDir,
            distDir,
            mainCjs,
            electronBin,
            pythonBin: isExecutableFile(venvPy) ? venvPy : "python3",
          });
        }
      }
    } catch {
      // ignore
    }
  }
  found.sort((a, b) => b.mtimeMs - a.mtimeMs);
  return found[0] || null;
}

export function resolveRuntimePaths(opts = {}, realHome = resolveRealUserHome()) {
  const desktopRuntime = findNewestDesktopRuntime(realHome);
  const projectBase = path.join(realHome, "Projects", "egregore-project");

  const nexusBin =
    opts.nexusBin ||
    process.env.NEXUS_SANDBOX_BIN ||
    (desktopRuntime ? path.join(desktopRuntime, "bin", "nexus") : null) ||
    [
      path.join(REPO_ROOT, "core", "target", "release", "nexus"),
      path.join(REPO_ROOT, "core", "target", "debug", "nexus"),
    ].find(isExecutableFile) ||
    null;

  const binRuntimeParent = nexusBin ? path.resolve(path.dirname(nexusBin), "..") : null;

  const gatewayDir =
    opts.gatewayDir ||
    process.env.NEXUS_SANDBOX_GATEWAY_DIR ||
    [
      binRuntimeParent ? path.join(binRuntimeParent, "gateway") : null,
      desktopRuntime ? path.join(desktopRuntime, "gateway") : null,
      path.join(REPO_ROOT, "gateway"),
    ].find((d) => d && fs.existsSync(path.join(d, "scripts", "nexus-gateway.mjs"))) ||
    null;

  const proxyDir =
    opts.proxyDir ||
    process.env.NEXUS_SANDBOX_PROXY_DIR ||
    [
      binRuntimeParent ? path.join(binRuntimeParent, "nexus-proxy") : null,
      desktopRuntime ? path.join(desktopRuntime, "nexus-proxy") : null,
      path.join(projectBase, "nexus-proxy"),
    ].find((d) => d && fs.existsSync(path.join(d, "bin", "nexus-proxy.mjs"))) ||
    null;

  const recordingPython =
    opts.recordingPython ||
    process.env.NEXUS_SANDBOX_RECORDING_PYTHON ||
    [
      binRuntimeParent ? path.join(binRuntimeParent, "recording-worker", "bin", "python") : null,
      desktopRuntime ? path.join(desktopRuntime, "recording-worker", "bin", "python") : null,
    ].find((p) => p && isExecutableFile(p)) ||
    null;

  let lens = null;
  const explicitLensDir = opts.lensDir || process.env.NEXUS_SANDBOX_LENS_DIR;
  if (explicitLensDir) {
    const dir = path.resolve(explicitLensDir);
    const electronBin = path.join(dir, "node_modules", "electron", "dist", "electron");
    const venvPy = [
      path.join(dir, ".venv", "bin", "python"),
      path.join(projectBase, "egregore-lens", ".venv", "bin", "python"),
    ].find(isExecutableFile);
    lens = {
      lensDir: dir,
      distDir: path.join(dir, "dist"),
      mainCjs: path.join(dir, "electron", "main.cjs"),
      electronBin,
      pythonBin: venvPy || "python3",
    };
  } else {
    lens = findBestLensBundle(realHome);
  }

  const nodeBin =
    opts.nodeBin ||
    process.env.NEXUS_SANDBOX_NODE ||
    [
      path.join(realHome, ".nvm", "versions", "node", "v24.12.0", "bin", "node"),
      process.execPath,
    ].find(isExecutableFile) ||
    process.execPath;

  const xvfbRun = ["/usr/bin/xvfb-run", "/bin/xvfb-run"].find(isExecutableFile) || null;

  return {
    desktopRuntime,
    nexusBin,
    gatewayDir,
    proxyDir,
    recordingPython,
    lens,
    nodeBin,
    xvfbRun,
  };
}

export function buildSandboxConfig(opts = {}) {
  const realUserHome = resolveRealUserHome(opts.realUserHome);
  const name = opts.name || process.env.NEXUS_SANDBOX_NAME || "default";
  const basePorts = portsForSandboxName(name);
  const sandboxRoot = path.resolve(
    opts.root ||
      process.env.NEXUS_SANDBOX_ROOT ||
      path.join(realUserHome, ".local", "state", "egregore-sandbox", name),
  );
  const gatewayPort = Number(opts.gatewayPort || process.env.NEXUS_SANDBOX_GATEWAY_PORT || basePorts.gatewayPort);
  const mcpHubPort = Number(opts.mcpHubPort || process.env.NEXUS_SANDBOX_MCP_PORT || basePorts.mcpHubPort);
  const lensUiPort = Number(opts.lensUiPort || process.env.NEXUS_SANDBOX_LENS_UI_PORT || basePorts.lensUiPort);
  const lensCdpPort = Number(opts.lensCdpPort || process.env.NEXUS_SANDBOX_LENS_CDP_PORT || basePorts.lensCdpPort);

  const cfg = {
    name,
    realUserHome,
    sandboxRoot,
    nexusHome: path.join(sandboxRoot, "nexus"),
    recordingRoot: path.join(sandboxRoot, "recordings"),
    lensDataHome: path.join(sandboxRoot, "lens"),
    lensUserDataDir: path.join(sandboxRoot, "lens", "electron-user-data"),
    workspaceDir: path.join(sandboxRoot, "workspace"),
    runDir: path.join(sandboxRoot, "run"),
    logsDir: path.join(sandboxRoot, "logs"),
    gatewayPort,
    mcpHubPort,
    lensUiPort,
    lensCdpPort,
    gatewayUrl: `http://127.0.0.1:${gatewayPort}`,
    mcpHubBind: `127.0.0.1:${mcpHubPort}`,
    lensUiUrl: `http://127.0.0.1:${lensUiPort}`,
    lensCdpUrl: `http://127.0.0.1:${lensCdpPort}`,
    operatorToken: opts.token || process.env.NEXUS_SANDBOX_TOKEN || null,
    runtime: resolveRuntimePaths(opts, realUserHome),
  };

  assertSafeSandboxConfig(cfg);
  return cfg;
}

export function buildSandboxPath(cfg) {
  const parts = [];
  if (cfg.runtime.nexusBin) parts.push(path.dirname(cfg.runtime.nexusBin));
  if (cfg.runtime.nodeBin) parts.push(path.dirname(cfg.runtime.nodeBin));
  parts.push(path.join(cfg.realUserHome, ".local", "bin"));
  parts.push(path.join(cfg.realUserHome, ".bun", "bin"));
  parts.push(path.join(cfg.realUserHome, ".cargo", "bin"));
  for (const seg of (process.env.PATH || "").split(path.delimiter)) {
    if (seg && !parts.includes(seg)) parts.push(seg);
  }
  return parts.join(path.delimiter);
}

/** Build the clean, isolated environment inherited by all sandbox processes and `exec`. */
export function buildSandboxEnv(cfg, extra = {}) {
  const env = { ...process.env };
  // Strip ALL inherited live NEXUS_*, LENS_*, and EGREGORE_* variables (including NEXUS_CLIENT_KEY)
  // so an agent invoking nexus-sandbox never leaks live bus identity or proxy settings into sandbox.
  for (const key of Object.keys(env)) {
    if (
      key.startsWith("NEXUS_") ||
      key.startsWith("LENS_") ||
      key.startsWith("EGREGORE_")
    ) {
      delete env[key];
    }
  }
  // Use the real user home so Claude/Codex/agy harness logins work natively without per-account homes.
  env.HOME = cfg.realUserHome;
  env.PATH = buildSandboxPath(cfg);
  env.NEXUS_HOME = cfg.nexusHome;
  env.NEXUS_GATEWAY_PORT = String(cfg.gatewayPort);
  env.NEXUS_GATEWAY_BIND = "127.0.0.1";
  env.NEXUS_GATEWAY_URL = cfg.gatewayUrl;
  env.LENS_DATA_HOME = cfg.lensDataHome;
  env.EGREGORE_LENS_DATA_HOME = cfg.lensDataHome;
  env.LENS_ELECTRON_USER_DATA_DIR = cfg.lensUserDataDir;
  env.LENS_NEXUS_GATEWAY_URL = cfg.gatewayUrl;
  env.LENS_MCP_HUB_STATE_DIR = path.join(cfg.nexusHome, "mcp-hub");
  if (cfg.runtime.proxyDir) {
    env.NEXUS_PROXY_PACKAGE_DIR = cfg.runtime.proxyDir;
  }
  if (cfg.runtime.recordingPython) {
    env.NEXUS_RECORDING_PYTHON = cfg.runtime.recordingPython;
    env.NEXUS_RECORDING_GATEWAY_URL = cfg.gatewayUrl;
  } else {
    env.NEXUS_RECORDING_ENABLED = "0";
  }
  return { ...env, ...extra };
}

/** Ensure 0700 private directories (required by @egregore/nexus-proxy & Gateway recording fence). */
export function ensureSandboxDirs(cfg) {
  assertSafeSandboxConfig(cfg);
  const parentRoot = path.dirname(cfg.sandboxRoot);
  fs.mkdirSync(parentRoot, { recursive: true, mode: 0o700 });
  try {
    fs.chmodSync(parentRoot, 0o700);
  } catch {
    // ignore if owned by root
  }
  for (const dir of [
    cfg.sandboxRoot,
    cfg.nexusHome,
    cfg.recordingRoot,
    cfg.lensDataHome,
    cfg.lensUserDataDir,
    cfg.runDir,
    cfg.logsDir,
  ]) {
    fs.mkdirSync(dir, { recursive: true, mode: 0o700 });
    fs.chmodSync(dir, 0o700);
  }
  const settings = path.join(cfg.nexusHome, "nexus.toml");
  if (cfg.runtime.recordingPython && !fs.existsSync(settings)) {
    fs.writeFileSync(settings, `[recording]\nroot = ${JSON.stringify(cfg.recordingRoot)}\n`, { mode: 0o600, flag: "wx" });
  }
  fs.mkdirSync(cfg.workspaceDir, { recursive: true, mode: 0o755 });
  // Initialize a lightweight git repo in the sandbox workspace so Claude/Codex/agy behave normally.
  if (!fs.existsSync(path.join(cfg.workspaceDir, ".git"))) {
    const readme = path.join(cfg.workspaceDir, "README.md");
    if (!fs.existsSync(readme)) {
      fs.writeFileSync(
        readme,
        `# Egregore Sandbox Workspace (${cfg.name})\n\nIsolated test workspace for T-1864 / T-1866 / T-1858 verification.\n`,
        "utf8",
      );
    }
    spawnSync("git", ["init", "-q", "-b", "main"], { cwd: cfg.workspaceDir, stdio: "ignore" });
    spawnSync("git", ["config", "user.name", "Sandbox Test"], { cwd: cfg.workspaceDir, stdio: "ignore" });
    spawnSync("git", ["config", "user.email", "sandbox@example.invalid"], { cwd: cfg.workspaceDir, stdio: "ignore" });
    spawnSync("git", ["add", "README.md"], { cwd: cfg.workspaceDir, stdio: "ignore" });
    spawnSync("git", ["commit", "-q", "-m", "Initial sandbox workspace"], { cwd: cfg.workspaceDir, stdio: "ignore" });
  }
  // Persist sandbox manifest so any tool/agent can discover ports & paths cleanly.
  const manifestPath = path.join(cfg.sandboxRoot, "sandbox.json");
  fs.writeFileSync(
    manifestPath,
    `${JSON.stringify(
      {
        schemaVersion: 1,
        name: cfg.name,
        sandboxRoot: cfg.sandboxRoot,
        nexusHome: cfg.nexusHome,
        recordingRoot: cfg.recordingRoot,
        lensDataHome: cfg.lensDataHome,
        workspaceDir: cfg.workspaceDir,
        gatewayPort: cfg.gatewayPort,
        gatewayUrl: cfg.gatewayUrl,
        mcpHubPort: cfg.mcpHubPort,
        mcpHubBind: cfg.mcpHubBind,
        lensUiPort: cfg.lensUiPort,
        lensUiUrl: cfg.lensUiUrl,
        lensCdpPort: cfg.lensCdpPort,
        lensCdpUrl: cfg.lensCdpUrl,
        nexusBin: cfg.runtime.nexusBin,
        gatewayDir: cfg.runtime.gatewayDir,
        proxyDir: cfg.runtime.proxyDir,
        lensDir: cfg.runtime.lens?.lensDir || null,
        testAgents: TEST_AGENTS,
        updatedAt: new Date().toISOString(),
      },
      null,
      2,
    )}\n`,
    { mode: 0o600 },
  );
}

/** Read Linux /proc/<pid>/stat start time (field 22) for PID-reuse safety. */
export function readProcStartTicks(pid) {
  if (!Number.isInteger(pid) || pid <= 1) return null;
  try {
    const raw = fs.readFileSync(`/proc/${pid}/stat`, "utf8");
    const rparen = raw.lastIndexOf(")");
    if (rparen === -1) return null;
    const fields = raw.slice(rparen + 2).trim().split(/\s+/);
    // Field 3 is index 0 after ") "; field 22 (starttime) is index 19.
    return fields[19] || null;
  } catch {
    return null;
  }
}

export function readProcCmdline(pid) {
  if (!Number.isInteger(pid) || pid <= 1) return null;
  try {
    return fs.readFileSync(`/proc/${pid}/cmdline`, "utf8").replace(/\0/g, " ").trim();
  } catch {
    return null;
  }
}

export function isProcessAlive(pid) {
  if (!Number.isInteger(pid) || pid <= 1) return false;
  try {
    process.kill(pid, 0);
    return true;
  } catch {
    return false;
  }
}

export function pidRecordMatchesLive(rec) {
  if (!rec || !Number.isInteger(rec.pid) || rec.pid <= 1) return false;
  if (!isProcessAlive(rec.pid)) return false;
  if (rec.startTicks) {
    const curTicks = readProcStartTicks(rec.pid);
    if (!curTicks || curTicks !== rec.startTicks) return false;
  }
  if (rec.marker) {
    const cmd = readProcCmdline(rec.pid);
    if (!cmd || !cmd.includes(rec.marker)) return false;
  }
  return true;
}

export function readPidRecord(cfg, service) {
  const file = path.join(cfg.runDir, `${service}.json`);
  try {
    const parsed = JSON.parse(fs.readFileSync(file, "utf8"));
    return { ...parsed, file };
  } catch {
    return null;
  }
}

export function writePidRecord(cfg, service, pid, marker, extra = {}) {
  const file = path.join(cfg.runDir, `${service}.json`);
  const rec = {
    service,
    pid,
    startTicks: readProcStartTicks(pid),
    marker,
    startedAt: new Date().toISOString(),
    ...extra,
  };
  fs.writeFileSync(file, `${JSON.stringify(rec, null, 2)}\n`, { mode: 0o600 });
  return rec;
}

export function removePidRecord(cfg, service) {
  try {
    fs.unlinkSync(path.join(cfg.runDir, `${service}.json`));
  } catch {
    // ignore
  }
}

export function spawnDetachedLogged(cfg, service, command, args, env, cwd, marker, extra = {}) {
  const logPath = path.join(cfg.logsDir, `${service}.log`);
  const logFd = fs.openSync(logPath, "a", 0o600);
  try {
    const child = spawn(command, args, {
      cwd: cwd || cfg.sandboxRoot,
      env,
      detached: true,
      stdio: ["ignore", logFd, logFd],
    });
    child.unref();
    return writePidRecord(cfg, service, child.pid, marker, {
      command,
      args,
      logPath,
      ...extra,
    });
  } finally {
    fs.closeSync(logFd);
  }
}

export async function sleep(ms) {
  await new Promise((resolve) => setTimeout(resolve, ms));
}

export async function stopManagedService(cfg, service, graceMs = 6000) {
  const rec = readPidRecord(cfg, service);
  if (!rec) return { service, stopped: false, reason: "not_tracked" };
  if (!pidRecordMatchesLive(rec)) {
    removePidRecord(cfg, service);
    return { service, stopped: false, reason: "already_stopped" };
  }
  // Signal process group first (detached spawn makes pid == pgid), falling back to pid.
  try {
    process.kill(-rec.pid, "SIGTERM");
  } catch {
    try {
      process.kill(rec.pid, "SIGTERM");
    } catch {
      // already gone
    }
  }
  const deadline = Date.now() + graceMs;
  while (Date.now() < deadline) {
    if (!pidRecordMatchesLive(rec)) {
      removePidRecord(cfg, service);
      return { service, stopped: true, pid: rec.pid, signal: "SIGTERM" };
    }
    await sleep(100);
  }
  try {
    process.kill(-rec.pid, "SIGKILL");
  } catch {
    try {
      process.kill(rec.pid, "SIGKILL");
    } catch {
      // already gone
    }
  }
  await sleep(150);
  removePidRecord(cfg, service);
  return { service, stopped: true, pid: rec.pid, signal: "SIGKILL" };
}

export function isTcpPortOpen(port, host = "127.0.0.1", timeoutMs = 400) {
  return new Promise((resolve) => {
    const sock = net.createConnection({ host, port });
    const done = (ok) => {
      sock.destroy();
      resolve(ok);
    };
    sock.setTimeout(timeoutMs, () => done(false));
    sock.once("connect", () => done(true));
    sock.once("error", () => done(false));
  });
}

export async function fetchJsonWithTimeout(url, timeoutMs = 2000, init = {}) {
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), timeoutMs);
  try {
    const res = await fetch(url, { ...init, redirect: "error", signal: ctrl.signal });
    const text = await res.text();
    let json = null;
    try {
      json = JSON.parse(text);
    } catch {
      // non-JSON
    }
    return { ok: res.ok, status: res.status, json, text };
  } catch (error) {
    return { ok: false, status: 0, error: error instanceof Error ? error.message : String(error) };
  } finally {
    clearTimeout(timer);
  }
}

export function runNexusCli(cfg, args, opts = {}) {
  if (!cfg.runtime.nexusBin || !isExecutableFile(cfg.runtime.nexusBin)) {
    throw new Error(
      `Nexus binary not found (${cfg.runtime.nexusBin || "none"}); pass --nexus-bin <path>`,
    );
  }
  const env = buildSandboxEnv(cfg, opts.env || {});
  return spawnSync(cfg.runtime.nexusBin, args, {
    cwd: opts.cwd || cfg.workspaceDir,
    env,
    encoding: "utf8",
    timeout: opts.timeoutMs || 15_000,
  });
}

export async function waitUntil(checkFn, timeoutMs, intervalMs = 150) {
  const deadline = Date.now() + timeoutMs;
  let lastError = null;
  while (Date.now() < deadline) {
    try {
      const value = await checkFn();
      if (value) return value;
    } catch (error) {
      lastError = error;
    }
    await sleep(intervalMs);
  }
  if (lastError) throw lastError;
  return null;
}

export function readSandboxProxyInfo(cfg) {
  const supDir = path.join(cfg.nexusHome, "runtime", "proxy-supervisor");
  const proxyCfgPath = path.join(supDir, "proxy.json");
  const markerPath = fs.existsSync(path.join(supDir, "managed.json"))
    ? path.join(supDir, "managed.json")
    : path.join(supDir, "managed-proxy.json");
  let proxyCfg = null;
  let marker = null;
  try {
    proxyCfg = JSON.parse(fs.readFileSync(proxyCfgPath, "utf8"));
  } catch {
    // not provisioned yet
  }
  try {
    marker = JSON.parse(fs.readFileSync(markerPath, "utf8"));
  } catch {
    // optional
  }
  const controlPort =
    marker?.controlPort ||
    marker?.control_port ||
    proxyCfg?.control?.port ||
    proxyCfg?.controlPort ||
    null;
  const modelPort =
    marker?.modelPort ||
    marker?.model_port ||
    proxyCfg?.model?.port ||
    proxyCfg?.modelPort ||
    null;
  return {
    configPath: fs.existsSync(proxyCfgPath) ? proxyCfgPath : null,
    controlPort,
    modelPort,
    grantId: marker?.grantId || marker?.grant_id || null,
  };
}

export function selectTestAgents({ only = null, mode = "both" } = {}) {
  const onlySet = only
    ? new Set(
        String(only)
          .split(",")
          .map((s) => s.trim().toLowerCase())
          .filter(Boolean),
      )
    : null;
  const normalizedMode = String(mode || "both").trim().toLowerCase();
  if (!["both", "headed", "headless"].includes(normalizedMode)) {
    throw new Error(`Invalid --mode "${mode}": expected headed, headless, or both`);
  }
  return TEST_AGENTS.filter((agent) => {
    if (normalizedMode !== "both" && agent.mode !== normalizedMode) return false;
    if (onlySet && !onlySet.has(agent.name) && !onlySet.has(agent.harness)) return false;
    return true;
  });
}

export function daemonIpcReady(cfg) {
  const endpointPath = path.join(cfg.nexusHome, "daemon-ipc-endpoint.json");
  const sockPath = path.join(cfg.nexusHome, "daemon-ipc.sock");
  if (!fs.existsSync(endpointPath) || !fs.existsSync(sockPath)) return false;
  try {
    const ep = JSON.parse(fs.readFileSync(endpointPath, "utf8"));
    return Boolean(ep && typeof ep.token === "string" && ep.token.length > 0);
  } catch {
    return false;
  }
}

export async function startDaemon(cfg) {
  const existing = readPidRecord(cfg, "daemon");
  if (existing && pidRecordMatchesLive(existing) && daemonIpcReady(cfg)) {
    return { alreadyRunning: true, pid: existing.pid };
  }
  if (!cfg.runtime.nexusBin || !isExecutableFile(cfg.runtime.nexusBin)) {
    throw new Error("Could not find nexus binary; pass --nexus-bin <path>");
  }
  const env = buildSandboxEnv(cfg);
  const rec = spawnDetachedLogged(
    cfg,
    "daemon",
    cfg.runtime.nexusBin,
    ["daemon", "run"],
    env,
    cfg.sandboxRoot,
    "daemon run",
  );
  // Wait for daemon IPC endpoint manifest + Unix socket to come up cleanly.
  const ready = await waitUntil(async () => {
    if (!pidRecordMatchesLive(rec)) {
      throw new Error(`Sandbox daemon exited early; inspect ${rec.logPath}`);
    }
    return daemonIpcReady(cfg);
  }, 15_000, 150);
  if (!ready) {
    throw new Error(`Timed out waiting for sandbox daemon IPC; inspect ${rec.logPath}`);
  }
  // Wait briefly (up to 8s) for supervised @egregore/nexus-proxy to finish provisioning if present.
  if (cfg.runtime.proxyDir) {
    await waitUntil(async () => {
      const info = readSandboxProxyInfo(cfg);
      if (!info.controlPort) return false;
      return isTcpPortOpen(info.controlPort);
    }, 8_000, 200);
  }
  return { alreadyRunning: false, pid: rec.pid };
}

export async function startGateway(cfg) {
  const existing = readPidRecord(cfg, "gateway");
  if (existing && pidRecordMatchesLive(existing)) {
    return { alreadyRunning: true, pid: existing.pid };
  }
  if (!cfg.runtime.gatewayDir) {
    throw new Error("Could not find gateway directory; pass --gateway-dir <path>");
  }
  const entry = path.join(cfg.runtime.gatewayDir, "scripts", "nexus-gateway.mjs");
  if (!fs.existsSync(entry)) {
    throw new Error(`Missing gateway entrypoint: ${entry}`);
  }
  const env = buildSandboxEnv(cfg);
  const rec = spawnDetachedLogged(
    cfg,
    "gateway",
    cfg.runtime.nodeBin,
    [entry, "--api-only"],
    env,
    cfg.runtime.gatewayDir,
    "nexus-gateway.mjs",
  );
  const ready = await waitUntil(async () => {
    if (!pidRecordMatchesLive(rec)) {
      throw new Error(`Sandbox gateway exited early; inspect ${rec.logPath}`);
    }
    const res = await fetchJsonWithTimeout(`${cfg.gatewayUrl}/api/v1/health`, 1000);
    return res.status > 0 && res.status < 500;
  }, 15_000, 200);
  if (!ready) {
    throw new Error(`Timed out waiting for sandbox gateway on ${cfg.gatewayUrl}; inspect ${rec.logPath}`);
  }
  return { alreadyRunning: false, pid: rec.pid };
}

export async function startMcpHub(cfg) {
  const existing = readPidRecord(cfg, "mcp-hub");
  if (existing && pidRecordMatchesLive(existing)) {
    return { alreadyRunning: true, pid: existing.pid };
  }
  const env = buildSandboxEnv(cfg);
  const rec = spawnDetachedLogged(
    cfg,
    "mcp-hub",
    cfg.runtime.nexusBin,
    ["mcp-hub", "run", "--nexus-home", cfg.nexusHome, "--bind", cfg.mcpHubBind],
    env,
    cfg.sandboxRoot,
    "mcp-hub run",
  );
  const ready = await waitUntil(async () => {
    if (!pidRecordMatchesLive(rec)) {
      throw new Error(`Sandbox mcp-hub exited early; inspect ${rec.logPath}`);
    }
    return isTcpPortOpen(cfg.mcpHubPort);
  }, 10_000, 150);
  if (!ready) {
    throw new Error(`Timed out waiting for sandbox mcp-hub on ${cfg.mcpHubBind}; inspect ${rec.logPath}`);
  }
  return { alreadyRunning: false, pid: rec.pid };
}

export async function startLens(cfg, { ui = false } = {}) {
  if (!cfg.runtime.lens) {
    throw new Error("Could not find a built Lens checkout; pass --lens-dir <path>");
  }
  const { lensDir, distDir, mainCjs, electronBin, pythonBin } = cfg.runtime.lens;
  if (!fs.existsSync(path.join(distDir, "index.html"))) {
    throw new Error(`Lens dist/index.html missing under ${distDir}; build Lens or pass --lens-dir`);
  }
  if (!isExecutableFile(electronBin)) {
    throw new Error(`Lens Electron binary missing at ${electronBin}`);
  }

  // 1. Static renderer HTTP server on loopback lensUiPort.
  let staticRec = readPidRecord(cfg, "lens-static");
  if (!staticRec || !pidRecordMatchesLive(staticRec)) {
    const env = buildSandboxEnv(cfg);
    staticRec = spawnDetachedLogged(
      cfg,
      "lens-static",
      cfg.runtime.nodeBin,
      [STATIC_SERVER_SCRIPT, distDir, String(cfg.lensUiPort)],
      env,
      cfg.sandboxRoot,
      "nexus-sandbox-static-server.mjs",
    );
    const ok = await waitUntil(async () => {
      const res = await fetchJsonWithTimeout(`${cfg.lensUiUrl}/__sandbox_health`, 800);
      return res.ok;
    }, 8_000, 100);
    if (!ok) {
      throw new Error(`Sandbox Lens static server failed on ${cfg.lensUiUrl}; inspect ${staticRec.logPath}`);
    }
  }

  // 2. Electron shell + Python bridge (headless under xvfb-run by default; visible desktop with --ui).
  const existing = readPidRecord(cfg, "lens-electron");
  if (existing && pidRecordMatchesLive(existing)) {
    if (Boolean(existing.ui) === Boolean(ui)) {
      return { alreadyRunning: true, pid: existing.pid, ui: Boolean(ui) };
    }
    await stopManagedService(cfg, "lens-electron");
  }

  const lensEnv = buildSandboxEnv(cfg, {
    NODE_ENV: "development",
    VITE_DEV_SERVER_URL: cfg.lensUiUrl,
    LENS_PYTHON: pythonBin,
    LENS_DATA_HOME: cfg.lensDataHome,
    EGREGORE_LENS_DATA_HOME: cfg.lensDataHome,
    LENS_ELECTRON_USER_DATA_DIR: cfg.lensUserDataDir,
    LENS_NEXUS_GATEWAY_URL: cfg.gatewayUrl,
    LENS_MCP_HUB_STATE_DIR: path.join(cfg.nexusHome, "mcp-hub"),
    LENS_MOBILE_ENABLED: "0",
    ...(ui ? {} : { LENS_GL: "swiftshader" }),
  });

  const electronArgs = [
    `--remote-debugging-port=${cfg.lensCdpPort}`,
    "--no-sandbox",
    ...(ui ? [] : ["--disable-gpu", "--use-gl=angle", "--use-angle=swiftshader"]),
    mainCjs,
  ];

  let cmd = electronBin;
  let args = electronArgs;
  let marker = "main.cjs";
  if (!ui) {
    if (!cfg.runtime.xvfbRun) {
      throw new Error("xvfb-run not found for headless Lens; install xvfb or use --ui / --no-lens");
    }
    cmd = cfg.runtime.xvfbRun;
    args = ["-a", "-s", "-screen 0 1280x800x24", electronBin, ...electronArgs];
    marker = "xvfb-run";
  }

  const electronRec = spawnDetachedLogged(
    cfg,
    "lens-electron",
    cmd,
    args,
    lensEnv,
    lensDir,
    marker,
    { ui: Boolean(ui) },
  );

  // Wait for CDP endpoint AND Lens Python bridge (`state.json` in isolated LENS_DATA_HOME) to come up.
  const lensStateJson = path.join(cfg.lensDataHome, "state.json");
  const ready = await waitUntil(async () => {
    if (!pidRecordMatchesLive(electronRec)) {
      throw new Error(`Sandbox Lens exited early; inspect ${electronRec.logPath}`);
    }
    const cdp = await fetchJsonWithTimeout(`${cfg.lensCdpUrl}/json/version`, 800);
    return cdp.ok && fs.existsSync(lensStateJson);
  }, 25_000, 250);

  if (!ready) {
    throw new Error(
      `Timed out waiting for sandbox Lens (CDP ${cfg.lensCdpUrl} + state.json); inspect ${electronRec.logPath}`,
    );
  }
  return { alreadyRunning: false, pid: electronRec.pid, ui: Boolean(ui) };
}

function authHeaders(cfg) {
  if (!cfg.operatorToken) return {};
  return { authorization: `Bearer ${cfg.operatorToken}` };
}

export async function listSandboxMembers(cfg) {
  if (cfg.operatorToken) {
    const res = await fetchJsonWithTimeout(
      `${cfg.gatewayUrl}/api/v1/members?includeOffline=true`,
      3000,
      { headers: authHeaders(cfg) },
    );
    if (res.ok && res.json) {
      const members = Array.isArray(res.json)
        ? res.json
        : Array.isArray(res.json.members)
          ? res.json.members
          : Array.isArray(res.json.data)
            ? res.json.data
            : null;
      if (members) return { ok: true, members, source: "gateway" };
    }
    return { ok: false, members: [], source: "gateway", status: res.status };
  }
  const cli = runNexusCli(cfg, ["members", "--json"], { timeoutMs: 4000 });
  if (cli.status === 0) {
    try {
      const parsed = JSON.parse(cli.stdout || "[]");
      const members = Array.isArray(parsed) ? parsed : parsed.members || [];
      return { ok: true, members, source: "cli" };
    } catch {
      // fall through
    }
  }
  const stderr = (cli.stderr || "").trim();
  const operatorDenied = stderr.includes("operator authority refused");
  return { ok: false, members: [], operatorDenied, stderr };
}

// Gateway ready() clears volatile hook lanes on reconnect. A waiting lane
// alone proves nothing about a write. Require this run's canary in history.
export function sandboxHistoryMatches(status, history, prompt) {
  if (status.error || !["waiting", "active"].includes(status.state)) {
    throw new Error("recording hook unhealthy");
  }
  return Boolean(prompt && history.recordingId && Array.isArray(history.records) &&
    history.records.some(row => JSON.stringify(row.record ?? {}).includes(prompt)));
}

export function sandboxLaunchBody(agent, cwd, initialPrompt) {
  return {
    kind: agent.harness,
    name: agent.name,
    cwd,
    headless: agent.mode === "headless",
    ...(initialPrompt ? { initialPrompt } : {}),
  };
}

export function parseAcceptanceMatrixOptions(flags = {}) {
  const allowed = new Set(["mode", "identities", "only"]);
  for (const key of Object.keys(flags)) {
    if (!allowed.has(key)) {
      throw new Error(
        `Acceptance accepts only --mode, --identities, and --only (got --${key})`,
      );
    }
  }
  const mode = flags.mode || "both";
  if (!["headed", "headless", "both"].includes(mode)) {
    throw new Error(`Invalid --mode "${mode}": expected headed | headless | both`);
  }
  const identities = flags.identities || "off";
  if (!["off", "on", "both"].includes(identities)) {
    throw new Error(`Invalid --identities "${identities}": expected off | on | both`);
  }
  const only = flags.only || "";
  if (only) {
    // Validate early via selectTestAgents
    selectTestAgents({ only, mode });
  }
  return {
    mode,
    identitiesList: identities === "both" ? ["off", "on"] : [identities],
    only,
  };
}

export function assertSandboxDoctorHealthy(entry, { transport, expectIdle = true } = {}) {
  if (!entry || typeof entry !== "object") {
    throw new Error("agents doctor returned no entry");
  }
  if (!entry.healthy || (Array.isArray(entry.discrepancies) && entry.discrepancies.length > 0)) {
    throw new Error(
      `agents doctor reported drift for ${entry.name}: ${(entry.discrepancies || []).join(", ") || "unhealthy"}`,
    );
  }
  if (!entry.registryActive) {
    throw new Error(`agents doctor expected active runtime for ${entry.name}`);
  }
  if (!Number.isInteger(entry.registryOsPid) || entry.registryOsPid <= 0) {
    throw new Error(`agents doctor reported null/invalid os_pid for ${entry.name}`);
  }
  if (entry.observedPidAlive !== true) {
    throw new Error(`agents doctor observed dead os_pid=${entry.registryOsPid} for ${entry.name}`);
  }
  if (!entry.promptReady) {
    throw new Error(`agents doctor reported prompt not ready (${entry.inputHealth}) for ${entry.name}`);
  }
  if (expectIdle && entry.registryPresence === "busy" && !entry.activeTurn) {
    throw new Error(`agents doctor reported stale busy presence for ${entry.name}`);
  }
  if (transport === "pty") {
    if (entry.muxOwnerState !== "live_verified") {
      throw new Error(`agents doctor expected live_verified mux owner for ${entry.name} (got ${entry.muxOwnerState})`);
    }
    if (entry.muxBuildMatchesDaemon === false) {
      throw new Error(`agents doctor reported mux-host build mismatch for ${entry.name}`);
    }
  }
  if (entry.deliveryStalled) {
    throw new Error(`agents doctor reported delivery_stalled for ${entry.name}`);
  }
}

export async function launchTestAgents(cfg, { only = null, mode = "both", waitSecs = 12 } = {}) {
  const targets = selectTestAgents({ only, mode });
  const results = [];
  for (const agent of targets) {
    if (cfg.operatorToken) {
      const res = await fetchJsonWithTimeout(`${cfg.gatewayUrl}/api/v1/agents`, 25_000, {
        method: "POST",
        headers: { "content-type": "application/json", ...authHeaders(cfg) },
        body: JSON.stringify(sandboxLaunchBody(agent, cfg.workspaceDir)),
      });
      const payload = res.json || {};
      results.push({
        ...agent,
        ok: res.ok,
        status: res.status,
        sessionId: payload.sessionId || payload.session_id || payload.agent?.sessionId || null,
        agentId: payload.agentId || payload.agent_id || payload.agent?.agentId || null,
        stderr: res.ok ? "" : (payload?.error?.message || res.text || res.error || "").slice(0, 300),
      });
      continue;
    }

    const args = [
      "launch",
      "--name",
      agent.name,
      "--project",
      `sandbox-${cfg.name}`,
      "--role",
      agent.role,
      "--cwd",
      cfg.workspaceDir,
      "--detach",
      "--json",
      agent.mode === "headless" ? "--headless" : "--tui",
      agent.harness,
    ];
    const res = runNexusCli(cfg, args, { timeoutMs: 25_000 });
    let payload = {};
    try {
      payload = JSON.parse((res.stdout || "").trim() || "{}");
    } catch {
      // non-JSON
    }
    const stderr = (res.stderr || "").trim();
    results.push({
      ...agent,
      ok: res.status === 0,
      status: res.status,
      sessionId: payload.sessionId || payload.session_id || null,
      agentId: payload.agentId || payload.agent_id || null,
      operatorDenied: stderr.includes("operator authority refused"),
      stderr: stderr.slice(0, 300),
    });
  }
  if (waitSecs > 0 && results.some((r) => r.ok)) {
    const wantedNames = new Set(results.filter((r) => r.ok).map((r) => r.name));
    await waitUntil(async () => {
      const m = await listSandboxMembers(cfg);
      if (!m.ok) return false;
      const liveNames = new Set(
        m.members
          .filter((x) => x.status !== "offline" && x.status !== "stopped")
          .map((x) => x.name),
      );
      for (const n of wantedNames) {
        if (!liveNames.has(n)) return false;
      }
      return true;
    }, waitSecs * 1000, 400);
  }
  return results;
}

export async function stopTestAgents(cfg, { only = null, mode = "both", allMembers = false } = {}) {
  const m = await listSandboxMembers(cfg);
  const byName = new Map();
  if (m.ok) {
    for (const item of m.members) {
      if (item.name) byName.set(item.name, item);
    }
  }
  const names = new Set();
  if (allMembers) {
    for (const name of byName.keys()) names.add(name);
  }
  for (const agent of selectTestAgents({ only, mode })) {
    if (byName.size === 0 || byName.has(agent.name)) names.add(agent.name);
  }
  const results = [];
  for (const name of names) {
    if (cfg.operatorToken) {
      const rec = byName.get(name);
      const id = rec?.agentId || rec?.agent_id || rec?.sessionId || rec?.session_id || name;
      const res = await fetchJsonWithTimeout(
        `${cfg.gatewayUrl}/api/v1/agents/${encodeURIComponent(id)}?kill=1`,
        8000,
        { method: "DELETE", headers: authHeaders(cfg) },
      );
      results.push({ name, id, ok: res.ok, status: res.status, stderr: res.ok ? "" : (res.text || res.error || "") });
      continue;
    }
    const res = runNexusCli(cfg, ["admin", "remove", name, "--kill"], { timeoutMs: 8000 });
    results.push({ name, ok: res.status === 0, stderr: (res.stderr || "").trim() });
  }
  return results;
}

export async function stopAllServices(cfg) {
  // First gracefully kill any running sandbox agents while Gateway + daemon are still up.
  const gwRec = readPidRecord(cfg, "gateway");
  if (gwRec && pidRecordMatchesLive(gwRec)) {
    try {
      await stopTestAgents(cfg, { allMembers: true });
    } catch {
      // proceed to stop services anyway
    }
  }
  const stopped = [];
  for (const service of ["lens-electron", "lens-static", "mcp-hub", "gateway", "daemon"]) {
    stopped.push(await stopManagedService(cfg, service));
  }
  return stopped;
}

export async function getSandboxStatus(cfg) {
  const services = {};
  for (const svc of ["daemon", "gateway", "mcp-hub", "lens-static", "lens-electron"]) {
    const rec = readPidRecord(cfg, svc);
    const alive = rec ? pidRecordMatchesLive(rec) : false;
    services[svc] = {
      running: alive,
      pid: alive ? rec.pid : null,
      ui: svc === "lens-electron" && alive ? Boolean(rec.ui) : undefined,
      logPath: rec?.logPath || path.join(cfg.logsDir, `${svc}.log`),
    };
  }
  const gwHealth = await fetchJsonWithTimeout(`${cfg.gatewayUrl}/api/v1/health`, 1000);
  const gwCaps = await fetchJsonWithTimeout(`${cfg.gatewayUrl}/api/v1/capabilities`, 1000);
  const proxyInfo = readSandboxProxyInfo(cfg);
  const proxyControlUp = proxyInfo.controlPort ? await isTcpPortOpen(proxyInfo.controlPort) : false;
  const proxyModelUp = proxyInfo.modelPort ? await isTcpPortOpen(proxyInfo.modelPort) : false;
  const mcpHubUp = await isTcpPortOpen(cfg.mcpHubPort);
  const lensCdp = await fetchJsonWithTimeout(`${cfg.lensCdpUrl}/json/version`, 800);
  const lensBridgeReady =
    fs.existsSync(path.join(cfg.lensDataHome, "state.json")) ||
    fs.existsSync(path.join(cfg.lensDataHome, "comment-reply", "reply.sock"));
  const membersInfo = services.gateway.running || services.daemon.running
    ? await listSandboxMembers(cfg)
    : { ok: false, members: [] };

  const memberMap = new Map(membersInfo.members.map((m) => [m.name, m]));
  const testAgents = TEST_AGENTS.map((a) => {
    const live = memberMap.get(a.name);
    return {
      ...a,
      registered: Boolean(live),
      status: live?.status || "stopped",
      sessionId: live?.session_id || live?.sessionId || null,
      agentId: live?.agent_id || live?.agentId || null,
    };
  });

  return {
    name: cfg.name,
    sandboxRoot: cfg.sandboxRoot,
    nexusHome: cfg.nexusHome,
    lensDataHome: cfg.lensDataHome,
    workspaceDir: cfg.workspaceDir,
    endpoints: {
      gatewayUrl: cfg.gatewayUrl,
      mcpHubBind: cfg.mcpHubBind,
      lensUiUrl: cfg.lensUiUrl,
      lensCdpUrl: cfg.lensCdpUrl,
      proxyControlPort: proxyInfo.controlPort,
      proxyModelPort: proxyInfo.modelPort,
    },
    health: {
      daemon: services.daemon.running && daemonIpcReady(cfg),
      proxy: proxyControlUp && proxyModelUp,
      gateway:
        gwHealth.ok &&
        gwHealth.json?.status === "ok" &&
        gwHealth.json?.projection?.status === "ok" &&
        gwCaps.status > 0 &&
        gwCaps.status < 500,
      gatewayProjectionEpoch: gwHealth.json?.projection?.daemonEpoch || null,
      mcpHub: mcpHubUp,
      lens: services["lens-electron"].running && lensCdp.ok && lensBridgeReady,
      lensCdpBrowser: lensCdp.json?.Browser || null,
    },
    services,
    testAgents,
    membersQuery: { ok: membersInfo.ok, operatorDenied: Boolean(membersInfo.operatorDenied) },
    totalMembers: membersInfo.members.length,
    isolation: {
      liveNexusUntouched: !isSameOrInside(cfg.nexusHome, path.join(cfg.realUserHome, ".nexus")),
      nonLiveGatewayPort: !FORBIDDEN_GATEWAY_PORTS.has(cfg.gatewayPort),
    },
  };
}

export async function wipeSandboxState(cfg) {
  assertSafeSandboxConfig(cfg);
  await stopAllServices(cfg);
  for (const dir of [
    cfg.nexusHome,
    cfg.recordingRoot,
    cfg.lensDataHome,
    cfg.workspaceDir,
    cfg.runDir,
    cfg.logsDir,
  ]) {
    fs.rmSync(dir, { recursive: true, force: true });
  }
  ensureSandboxDirs(cfg);
}
