#!/usr/bin/env node
/**
 * Real-binary isolated Core-to-proxy pairing check meant to run inside a fresh
 * container fixture (no AI-harness ancestry, isolated NEXUS_HOME under /tmp).
 */
import assert from "node:assert/strict";
import { spawn, spawnSync } from "node:child_process";
import { createHash, randomBytes } from "node:crypto";
import {
  chmodSync, copyFileSync, existsSync, mkdirSync, mkdtempSync,
  readdirSync, readFileSync, realpathSync, rmSync,
} from "node:fs";
import { createServer } from "node:net";
import { dirname, join } from "node:path";
import { createInterface } from "node:readline";

const nexusBin = process.argv[2] ?? "/fixture/nexus";
const proxySrc = process.argv[3] ?? "/fixture/proxy";
const privateFileMjs = process.argv[4] ?? "/fixture/private-file.mjs";

function freePort() {
  return new Promise((resolve, reject) => {
    const srv = createServer();
    srv.once("error", reject);
    srv.listen(0, "127.0.0.1", () => {
      const { port } = srv.address();
      srv.close(err => (err ? reject(err) : resolve(port)));
    });
  });
}

function runNexus(args, env, { stdin, expectExit } = {}) {
  const res = spawnSync(nexusBin, args, {
    env,
    input: stdin,
    encoding: "utf8",
    timeout: 15_000,
  });
  if (expectExit !== undefined) {
    assert.equal(
      res.status,
      expectExit,
      `nexus ${args.join(" ")} exit ${res.status} != ${expectExit}\nstdout=${res.stdout}\nstderr=${res.stderr}`,
    );
  }
  return res;
}

async function waitForDaemon(env) {
  for (let i = 0; i < 60; i += 1) {
    const res = runNexus(["plugin", "status", "egregore.proxy", "--json"], env);
    if (res.stdout.trim()) {
      try {
        const parsed = JSON.parse(res.stdout);
        if (parsed.state === "absent" || parsed.state === "ready") {
          return parsed;
        }
      } catch { /* retry */ }
    }
    await new Promise(r => setTimeout(r, 200));
  }
  throw new Error("isolated nexus daemon did not become ready");
}

const root = realpathSync(mkdtempSync("/tmp/t1010-container-pair-"));
chmodSync(root, 0o700);
const home = join(root, "home");
const binDir = dirname(nexusBin);

// Stage clean owner-private disjoint copy of @egregore/nexus-proxy.
const pkgDir = join(root, "pkg");
for (const sub of ["", "bin", "src", "schemas", "schemas/v1"]) {
  mkdirSync(join(pkgDir, sub), { recursive: true, mode: 0o700 });
  chmodSync(join(pkgDir, sub), 0o700);
}
copyFileSync(join(proxySrc, "package.json"), join(pkgDir, "package.json"));
chmodSync(join(pkgDir, "package.json"), 0o600);
copyFileSync(join(proxySrc, "bin/nexus-proxy.mjs"), join(pkgDir, "bin/nexus-proxy.mjs"));
chmodSync(join(pkgDir, "bin/nexus-proxy.mjs"), 0o700);
for (const name of readdirSync(join(proxySrc, "src"))) {
  if (name.endsWith(".mjs")) {
    copyFileSync(join(proxySrc, "src", name), join(pkgDir, "src", name));
    chmodSync(join(pkgDir, "src", name), 0o600);
  }
}
for (const name of readdirSync(join(proxySrc, "schemas/v1"))) {
  if (name.endsWith(".json")) {
    copyFileSync(join(proxySrc, "schemas/v1", name), join(pkgDir, "schemas/v1", name));
    chmodSync(join(pkgDir, "schemas/v1", name), 0o600);
  }
}

const env = {
  PATH: `${binDir}:${process.env.PATH}`,
  HOME: root,
  NEXUS_HOME: home,
  NEXUS_NO_AUTOSTART: "1",
  NEXUS_NO_SETUP: "1",
  USER: "fixture-operator",
  LOGNAME: "fixture-operator",
};

let daemonProc, proxyProc;
try {
  // 1. Absent home before daemon/registration -> proxy_not_installed (without creating home).
  const preStatus = runNexus(["plugin", "status", "egregore.proxy", "--json"], env, { expectExit: 1 });
  const preJson = JSON.parse(preStatus.stdout);
  assert.equal(preJson.state, "absent");
  assert.equal(preJson.error.code, "proxy_not_installed");
  assert.equal(existsSync(home), false);

  // 1b. Existing home without a running daemon -> proxy_unavailable.
  mkdirSync(home, { mode: 0o700 });
  const noDaemon = runNexus(["plugin", "status", "egregore.proxy", "--json"], env, { expectExit: 1 });
  const noDaemonJson = JSON.parse(noDaemon.stdout);
  assert.equal(noDaemonJson.state, "unavailable");
  assert.equal(noDaemonJson.error.code, "proxy_unavailable");

  // 2. Start real isolated nexus daemon.
  daemonProc = spawn(nexusBin, ["daemon", "run"], {
    env,
    stdio: ["ignore", "pipe", "inherit"],
  });
  const afterStart = await waitForDaemon(env);
  assert.equal(afterStart.state, "absent");
  assert.equal(afterStart.error.code, "proxy_not_installed");

  // 3. Run real setupProxy (using real writePrivateFileExclusive + real `nexus plugin register`).
  const { setupProxy } = await import(join(pkgDir, "src/setup.mjs"));
  const { writePrivateFileExclusive } = await import(privateFileMjs);
  const controlPort = await freePort();
  const modelPort = await freePort();
  const configPath = join(home, "plugins", "egregore.proxy", "proxy.json");
  const setupInput = {
    schemaVersion: 1,
    kind: "proxy.setup",
    requestId: randomBytes(16).toString("hex"),
    expectedRegistryRevision: 0,
    nexusHome: home,
    packageRoot: pkgDir,
    configPath,
    manifest: {
      pluginInterface: 1,
      id: "egregore.proxy",
      package: "@egregore/nexus-proxy",
      version: "0.0.0-dev.1",
      controlEndpoint: { transport: "http", host: "127.0.0.1", port: controlPort },
      modelListener: { scheme: "http", host: "127.0.0.1", port: modelPort },
      capabilities: ["model.proxy", "health"],
      protocols: ["anthropic.messages"],
    },
    upstreams: {
      "anthropic.messages": { origin: "https://127.0.0.1:4443", basePath: "" },
    },
  };
  const oldEnv = { PATH: process.env.PATH, HOME: process.env.HOME, USER: process.env.USER, LOGNAME: process.env.LOGNAME };
  process.env.PATH = env.PATH;
  process.env.HOME = env.HOME;
  process.env.USER = env.USER;
  process.env.LOGNAME = env.LOGNAME;
  let reg;
  try {
    reg = await setupProxy(setupInput, { nexusHome: home, configPath }, {
      publish: writePrivateFileExclusive,
    });
  } finally {
    for (const [k, v] of Object.entries(oldEnv)) {
      if (v === undefined) delete process.env[k];
      else process.env[k] = v;
    }
  }
  assert.equal(reg.pluginId, "egregore.proxy");
  assert.equal(reg.registryRevision, 1);
  assert.equal(existsSync(configPath), true);

  // 4. While proxy is registered but NOT running -> proxy_unavailable.
  const stoppedRes = runNexus(["plugin", "status", "egregore.proxy", "--json"], env, { expectExit: 1 });
  const stoppedJson = JSON.parse(stoppedRes.stdout);
  assert.equal(stoppedJson.state, "unavailable");
  assert.equal(stoppedJson.error.code, "proxy_unavailable");

  // 5. Start real standalone nexus-proxy process with Claude outgoing text hook flag.
  proxyProc = spawn(process.execPath, [
    join(pkgDir, "bin/nexus-proxy.mjs"),
    "--config",
    configPath,
    "--claude-outgoing-text-prefix",
    "[container-hook] ",
  ], { env, stdio: ["ignore", "pipe", "pipe"] });
  const readyLine = await new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error("proxy ready timeout")), 5000);
    const rl = createInterface({ input: proxyProc.stdout });
    rl.once("line", line => { clearTimeout(timer); rl.close(); resolve(line); });
    proxyProc.once("exit", code => { clearTimeout(timer); reject(new Error(`proxy exited ${code}`)); });
  });
  const readyObj = JSON.parse(readyLine);
  assert.equal(readyObj.status, "ready");

  // 6. Real `nexus plugin status egregore.proxy --json` authenticates HMAC v1 health -> ready!
  const readyRes = runNexus(["plugin", "status", "egregore.proxy", "--json"], env, { expectExit: 0 });
  const readyJson = JSON.parse(readyRes.stdout);
  assert.equal(readyJson.state, "ready");
  assert.equal(readyJson.health.instanceId, readyObj.instanceId);
  assert.deepEqual(readyJson.health.protocols, ["anthropic.messages"]);

  // 7. Stop proxy -> real `nexus plugin status` returns proxy_unavailable again.
  proxyProc.kill("SIGTERM");
  await new Promise(r => proxyProc.once("exit", r));
  const afterStopRes = runNexus(["plugin", "status", "egregore.proxy", "--json"], env, { expectExit: 1 });
  const afterStopJson = JSON.parse(afterStopRes.stdout);
  assert.equal(afterStopJson.state, "unavailable");
  assert.equal(afterStopJson.error.code, "proxy_unavailable");

  console.log(JSON.stringify({
    ok: true,
    grantId: reg.grantId,
    instanceId: readyObj.instanceId,
    checks: [
      "absent_proxy_not_installed",
      "real_daemon_setup_and_register",
      "stopped_proxy_unavailable",
      "live_proxy_hmac_health_ready",
      "post_stop_proxy_unavailable",
    ],
  }));
} finally {
  try { proxyProc?.kill("SIGTERM"); } catch { /* ignore */ }
  try { daemonProc?.kill("SIGTERM"); } catch { /* ignore */ }
  rmSync(root, { recursive: true, force: true });
}
