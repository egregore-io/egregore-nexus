// Exercise a published npm installation with unpublished candidate tarballs.
import { spawnSync } from "node:child_process";
import {
  chmodSync, existsSync, mkdtempSync, readdirSync, readFileSync, realpathSync, rmSync, writeFileSync,
} from "node:fs";
import { basename, dirname, isAbsolute, join, resolve, sep } from "node:path";
import { releaseTarballs, usesPlatformPackages } from "./nexus-npm-release-layout.mjs";
import { fetchPublishedRollbackArchives, startFixtureRegistry } from "./nexus-macos-update-fixture-registry.mjs";

if (process.platform !== "darwin" || process.arch !== "arm64"
    || process.env.GITHUB_ACTIONS !== "true" || process.env.RUNNER_ENVIRONMENT !== "github-hosted") {
  throw new Error("Requires a GitHub-hosted Apple Silicon runner");
}

const [input, version, output] = process.argv.slice(2);
if (!input || !/^\d+\.\d+\.\d+$/.test(version) || !output) {
  throw new Error("Expected tarball directory, version and receipt path");
}
const split = usesPlatformPackages(version);
const fromVersion = split ? "0.2.3" : "0.2.2";
const archives = releaseTarballs(resolve(input), version);
if (archives.some(path => !existsSync(path))) throw new Error("Candidate tarball missing");

const domain = `gui/${process.getuid()}`;
const gatewayLabel = `${domain}/io.egregore.nexus.gateway`;
const daemonLabel = `${domain}/io.egregore.nexus.daemon`;
function invoke(program, args, env, accepted = [0]) {
  const started = Date.now();
  console.log(`[upgrade-smoke] ${basename(program)} ${args.join(" ")}`);
  const result = spawnSync(program, args, { env, encoding: "utf8", timeout: 150_000 });
  console.log(`[upgrade-smoke] status=${result.status} elapsedMs=${Date.now() - started}`);
  if (result.error || !accepted.includes(result.status)) {
    throw new Error(`${basename(program)} exited ${result.status}: ${result.error?.message ?? (result.stderr || result.stdout || "(no output)")}`);
  }
  return result.stdout.trim();
}

function launchdPid(label, env) {
  const status = invoke("/bin/launchctl", ["print", label], env);
  const pid = status.match(/^\s*pid = ([1-9][0-9]*)\s*$/m)?.[1];
  if (!pid) throw new Error(`${label} does not have a running process`);
  return Number(pid);
}

function verifyGateway(env, pid) {
  const discovery = JSON.parse(readFileSync(join(env.NEXUS_HOME, "gateway.json"), "utf8"));
  if (!/^http:\/\/127\.0\.0\.1:[1-9][0-9]{0,4}$/.test(discovery.url) || discovery.pid !== pid) {
    throw new Error("Expected Gateway discovery to identify the live loopback LaunchAgent");
  }
  invoke("/usr/bin/curl", ["--noproxy", "*", "--fail", "--silent", "--show-error", "--max-time", "5",
    `${discovery.url}/api/v1/health`], env);
}

for (const label of [gatewayLabel, daemonLabel, `${domain}/io.egregore.nexus.webconsole`]) {
  invoke("/bin/launchctl", ["print", label], undefined, [113]);
}
const root = mkdtempSync("/tmp/nx-update-");
const prefix = join(root, ".npm-global");
const bin = join(prefix, "bin");
const nexus = join(bin, "nexus");
const npm = realpathSync(join(dirname(process.execPath), "npm"));
const plist = join(root, "Library", "LaunchAgents", "io.egregore.nexus.gateway.plist");
const daemonPlist = join(dirname(plist), "io.egregore.nexus.daemon.plist");
const gateway = join(prefix, "lib/node_modules/@egregore/nexus/bin/nexus-gateway.mjs");
const env = {
  HOME: root, NEXUS_HOME: root, TMPDIR: root,
  PATH: [bin, dirname(process.execPath), "/usr/bin", "/bin", "/usr/sbin", "/sbin"].join(":"),
  LANG: "C", NEXUS_NO_SETUP: "1", NEXUS_REVIVE_ON_STARTUP: "false",
  NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL: "1", NEXUS_SKIP_AGENT_HOOK_INSTALL: "1",
  npm_config_registry: "https://registry.npmjs.org", npm_config_prefix: prefix,
  npm_config_userconfig: join(root, "user.npmrc"), npm_config_globalconfig: join(root, "global.npmrc"),
  npm_config_cache: join(root, "npm-cache"), npm_config_update_notifier: "false",
};
const errors = [];
const updateReceipt = join(root, "update-receipt.json");
let installed = false;
let registry;
let receipt;
try {
  writeFileSync(env.npm_config_userconfig, "");
  writeFileSync(env.npm_config_globalconfig, "");
  writeFileSync(join(root, "nexus.toml"), `db_path = ${JSON.stringify(join(root, "nexus.db"))}\n`);
  if (split) {
    // The same registry serves both the candidate and the byte-exact public
    // predecessor. Start on the predecessor by exact version, not latest.
    registry = startFixtureRegistry(join(root, "registry.port"), archives, env, await fetchPublishedRollbackArchives(root));
  }
  const installEnv = registry ? { ...env, npm_config_registry: registry.url } : env;
  invoke(process.execPath, [npm, "install", "--global", "--ignore-scripts", "--no-fund", "--no-audit", `@egregore/nexus@${fromVersion}`], installEnv);
  installed = true;
  if (invoke(nexus, ["--version"], env) !== "nexus " + fromVersion) throw new Error("Wrong starting release");

  // Bootstrap the old Gateway under the runner's Node without modifying launchd's global PATH.
  const bootstrap = join(root, "gateway-bootstrap");
  const quote = value => "'" + value.replaceAll("'", "'\\''") + "'";
  writeFileSync(bootstrap, `#!/bin/sh\nexec ${quote(process.execPath)} ${quote(gateway)} "$@"\n`);
  chmodSync(bootstrap, 0o700);
  invoke(nexus, ["daemon", "install"], { ...env, NEXUS_GATEWAY_BIN: bootstrap });
  invoke(nexus, ["gateway", "install"], { ...env, NEXUS_GATEWAY_BIN: bootstrap });
  invoke(nexus, ["gateway", "stop"], env);
  invoke("/usr/bin/plutil", ["-replace", "ProgramArguments.0", "-string", gateway, plist], env);
  invoke("/usr/bin/plutil", ["-insert", "EnvironmentVariables.PATH", "-string", env.PATH, plist], env);
  // Start the edited service through launchd so the newer CLI cannot repair it
  // before the update exercise begins.
  invoke("/bin/launchctl", ["bootstrap", domain, plist], env);
  const original = readFileSync(plist, "utf8");
  const capturedDaemon = invoke("/usr/bin/plutil", ["-extract", "ProgramArguments.0", "raw", daemonPlist], env);
  const oldDaemon = launchdPid(daemonLabel, env);
  let oldGateway;
  const startupDeadline = Date.now() + 15_000;
  for (;;) {
    try {
      oldGateway = launchdPid(gatewayLabel, env);
      verifyGateway(env, oldGateway);
      break;
    } catch (error) {
      if (Date.now() >= startupDeadline) throw error;
      Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 250);
    }
  }

  // Keep npm's real dependency graph: install the umbrella by name, with
  // its two Nexus dependencies resolved from exact candidate tarballs.
  registry ??= startFixtureRegistry(join(root, "registry.port"), archives, env);
  const candidateEnv = { ...env, npm_config_registry: registry.url };
  if (split) {
    // Published 0.2.3 writes service progress to stdout. Validate its
    // machine-readable transaction receipt instead of parsing that stream.
    if (existsSync(updateReceipt)) throw new Error("Unexpected pre-existing update receipt");
    invoke(nexus, ["update"], candidateEnv);
    const update = JSON.parse(readFileSync(updateReceipt, "utf8"));
    if (update.version !== 1 || update.status !== "updated" || update.installMethod !== "npm"
        || update.currentVersion !== fromVersion || update.targetVersion !== version || update.rollback?.attempted !== false) {
      throw new Error("The published updater did not complete the platform-package upgrade");
    }
    if (invoke(capturedDaemon, ["--version"], env) !== "nexus " + version) {
      throw new Error("The published updater's captured native path no longer runs the upgraded binary");
    }
  } else {
    invoke(process.execPath, [npm, "install", "--global", "--no-fund", "--no-audit", "@egregore/nexus"], candidateEnv);
    if (readFileSync(plist, "utf8") !== original) throw new Error("npm changed the LaunchAgent before the first command");
  }
  const members = JSON.parse(invoke(nexus, ["--json", "members"], env));
  if (!Array.isArray(members.members) || invoke(nexus, ["--version"], env) !== "nexus " + version) {
    throw new Error("The replacement CLI did not read members from the ready daemon");
  }
  const pinnedNode = invoke("/usr/bin/plutil", ["-extract", "ProgramArguments.0", "raw", plist], env);
  const pinnedGateway = invoke("/usr/bin/plutil", ["-extract", "ProgramArguments.1", "raw", plist], env);
  const pinnedDaemon = invoke("/usr/bin/plutil", ["-extract", "ProgramArguments.0", "raw", daemonPlist], env);
  if (!isAbsolute(pinnedNode) || realpathSync(pinnedNode) !== realpathSync(process.execPath)
      || !isAbsolute(pinnedGateway) || realpathSync(pinnedGateway) !== realpathSync(gateway)
      || !isAbsolute(pinnedDaemon) || !realpathSync(pinnedDaemon).startsWith(realpathSync(prefix) + sep)
      || invoke(pinnedDaemon, ["--version"], env) !== "nexus " + version) {
    throw new Error("Managed services do not point to the candidate Node, Gateway and daemon");
  }
  const newDaemon = launchdPid(daemonLabel, env);
  const newGateway = launchdPid(gatewayLabel, env);
  if (newDaemon === oldDaemon || newGateway === oldGateway
      || Number(readFileSync(join(root, "daemon.pid"), "utf8")) !== newDaemon) {
    throw new Error("The first command did not replace both LaunchAgent processes");
  }
  verifyGateway(env, newGateway);
  const repaired = readFileSync(plist, "utf8");
  if (repaired === original) throw new Error("The first command left the edited plist in place");
  const secondMembers = JSON.parse(invoke(nexus, ["--json", "members"], env));
  if (!Array.isArray(secondMembers.members) || launchdPid(daemonLabel, env) !== newDaemon
      || launchdPid(gatewayLabel, env) !== newGateway || readFileSync(plist, "utf8") !== repaired) {
    throw new Error("The completed service upgrade ran again on the second command");
  }
  const help = invoke(gateway, ["--help"], { ...env, PATH: "/usr/bin:/bin" });
  if (!help.startsWith("Usage: nexus-gateway")) throw new Error("The installed Gateway depends on the manager PATH");
  receipt = {
    fromVersion, version, arch: process.arch, nodeVersion: process.version,
    method: split ? "nexus-update" : "npm-install-then-first-command", capturedNativePathVerified: split,
    customPrefix: basename(prefix), editedPlistRepaired: true, daemonIpcReady: true,
    gatewayHealthy: true, pinnedNode: true, idempotent: true, oldDaemon, newDaemon, oldGateway, newGateway,
  };
  console.log(`Nexus ${fromVersion} upgraded to ${version}; the edited LaunchAgent was repaired and both services stayed healthy.`);
} catch (error) {
  errors.push(error.message);
  if (existsSync(updateReceipt)) {
    const { status, currentVersion, targetVersion, rollback, error: failure } = JSON.parse(readFileSync(updateReceipt, "utf8"));
    console.error(`[upgrade-smoke] updater receipt ${JSON.stringify({ status, currentVersion, targetVersion, rollback,
      errorCode: failure?.code, failedFacet: failure?.failedFacet ?? null })}`);
  }
  const npmLogs = join(env.npm_config_cache, "_logs");
  if (existsSync(npmLogs)) {
    for (const file of readdirSync(npmLogs).filter(name => name.endsWith("-debug-0.log")).sort().slice(-6)) {
      const lines = readFileSync(join(npmLogs, file), "utf8").split("\n");
      const evidence = lines.filter(line => /^\d+ (?:error code [A-Z_]+|verbose exit -?\d+|info run @egregore\/nexus(?:-cli|-gateway)?@\d+\.\d+\.\d+ postinstall \{ code: \d+, signal: null \})$/.test(line));
      if (evidence.length) console.error(`[upgrade-smoke] npm ${file}: ${evidence.join(" | ")}`);
    }
  }
  for (const log of ["gateway.log", "daemon.log"]) {
    if (existsSync(join(root, log))) {
      const last = readFileSync(join(root, log), "utf8").trim().split("\n").slice(-25).join("\n");
      console.error(`[upgrade-smoke] ${log}\n${last}`);
    }
  }
} finally {
  registry?.stop();
  if (installed) {
    for (const service of ["gateway", "daemon"]) {
      try { invoke(nexus, [service, "uninstall"], env); }
      catch (error) { errors.push(error.message); }
    }
  }
  rmSync(root, { force: true, recursive: true });
}
if (errors.length) throw new Error(errors.join("\n"));
writeFileSync(output, JSON.stringify(receipt, null, 2) + "\n", { flag: "wx" });
