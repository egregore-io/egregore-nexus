// Exercise the published 0.2.2 updater with the unpublished candidate tarballs.
import { spawnSync } from "node:child_process";
import {
  chmodSync, existsSync, mkdirSync, mkdtempSync, readFileSync, realpathSync, rmSync, writeFileSync,
} from "node:fs";
import { basename, dirname, join, resolve } from "node:path";

if (process.platform !== "darwin" || process.arch !== "arm64"
    || process.env.GITHUB_ACTIONS !== "true" || process.env.RUNNER_ENVIRONMENT !== "github-hosted") {
  throw new Error("Requires a GitHub-hosted Apple Silicon runner");
}

const [input, version] = process.argv.slice(2);
if (!input || !/^\d+\.\d+\.\d+$/.test(version)) throw new Error("Expected tarball directory and version");
const archives = ["nexus-cli", "nexus-gateway", "nexus"]
  .map(name => resolve(input, `egregore-${name}-${version}.tgz`));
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

for (const label of [gatewayLabel, daemonLabel, `${domain}/io.egregore.nexus.webconsole`]) {
  invoke("/bin/launchctl", ["print", label], undefined, [113]);
}
const root = mkdtempSync("/tmp/nx-update-");
const prefix = join(root, ".npm-global");
const bin = join(prefix, "bin");
const mux = join(root, "npm-fixture");
const nexus = join(bin, "nexus");
const npm = realpathSync(join(dirname(process.execPath), "npm"));
const plist = join(root, "Library", "LaunchAgents", "io.egregore.nexus.gateway.plist");
const gateway = join(prefix, "lib/node_modules/@egregore/nexus/bin/nexus-gateway.mjs");
const env = {
  HOME: root, NEXUS_HOME: root, TMPDIR: root,
  PATH: [mux, bin, dirname(process.execPath), "/usr/bin", "/bin", "/usr/sbin", "/sbin"].join(":"),
  LANG: "C", NEXUS_NO_SETUP: "1", NEXUS_REVIVE_ON_STARTUP: "false",
  NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL: "1", NEXUS_SKIP_AGENT_HOOK_INSTALL: "1",
  npm_config_registry: "https://registry.npmjs.org", npm_config_prefix: prefix,
  npm_config_userconfig: join(root, "user.npmrc"), npm_config_globalconfig: join(root, "global.npmrc"),
  npm_config_cache: join(root, "npm-cache"), npm_config_update_notifier: "false",
};
const errors = [];
let installed = false;
try {
  mkdirSync(mux);
  writeFileSync(env.npm_config_userconfig, "");
  writeFileSync(env.npm_config_globalconfig, "");
  writeFileSync(join(root, "nexus.toml"), `db_path = ${JSON.stringify(join(root, "nexus.db"))}\n`);
  invoke(process.execPath, [npm, "install", "--global", "--ignore-scripts", "--no-fund", "--no-audit", "@egregore/nexus@0.2.2"], env);
  installed = true;
  if (invoke(nexus, ["--version"], env) !== "nexus 0.2.2") throw new Error("Wrong starting release");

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
  invoke(nexus, ["gateway", "start"], env);
  const original = readFileSync(plist, "utf8");

  // npm still performs the install and all lifecycle hooks. Only substitute
  // the unpublished artifacts for the registry version check and package spec.
  writeFileSync(join(mux, "npm"), `#!/usr/bin/env node
const { spawnSync } = require("node:child_process");
let args = process.argv.slice(2);
const target = ${JSON.stringify("@egregore/nexus@" + version)};
if (JSON.stringify(args) === JSON.stringify(["view", "@egregore/nexus", "version", "--json"])) {
  console.log(JSON.stringify(${JSON.stringify(version)}));
} else {
  if (args[0] === "install" && args.includes(target)) {
    args.splice(args.indexOf(target), 1, ...${JSON.stringify(archives)});
  }
  const result = spawnSync(process.execPath, [${JSON.stringify(npm)}, ...args], { stdio: "inherit" });
  process.exit(result.status ?? 1);
}
`, { mode: 0o700 });
  const update = JSON.parse(invoke(nexus, ["--json", "update"], env));
  if (update.status !== "updated" || update.targetVersion !== version
      || invoke(nexus, ["--version"], env) !== "nexus " + version) {
    throw new Error("The old updater did not install and verify the candidate");
  }
  if (readFileSync(plist, "utf8") === original) throw new Error("The updater left the edited plist in place");
  const { url } = JSON.parse(readFileSync(join(root, "gateway.json"), "utf8"));
  if (!/^http:\/\/127\.0\.0\.1:[0-9]+$/.test(url)) throw new Error("Expected an isolated loopback Gateway");
  invoke("/usr/bin/curl", ["--noproxy", "*", "--fail", "--silent", "--show-error", `${url}/api/v1/health`], env);
  const help = invoke(gateway, ["--help"], { ...env, PATH: "/usr/bin:/bin" });
  if (!help.startsWith("Usage: nexus-gateway")) throw new Error("The installed Gateway depends on the manager PATH");
  console.log("0.2.2 updater replaced a hand-edited plist; the candidate and Gateway are active with a custom npm prefix.");
} catch (error) {
  errors.push(error.message);
  for (const log of ["gateway.log", "daemon.log"]) {
    if (existsSync(join(root, log))) {
      const last = readFileSync(join(root, log), "utf8").trim().split("\n").slice(-25).join("\n");
      console.error(`[upgrade-smoke] ${log}\n${last}`);
    }
  }
} finally {
  if (installed) {
    for (const service of ["gateway", "daemon"]) {
      try { invoke(nexus, [service, "uninstall"], env); }
      catch (error) { errors.push(error.message); }
    }
  }
  rmSync(root, { force: true, recursive: true });
}
if (errors.length) throw new Error(errors.join("\n"));
