#!/usr/bin/env node
/**
 * delivery-stress: Isolated Delivery Under Stress Gate (real binaries, host-isolated).
 *
 * Exercises delivery invariants against a real isolated `nexus daemon run` in a fresh temp
 * `NEXUS_HOME` (never touching live `~/.nexus` or port 4100):
 *   1. Burst + same-second concurrent sends across multiple agents (zero deadlocks / SQLITE_BUSY).
 *   2. Exactly-once delivery across retries and daemon restart (`--idempotency-key`).
 *   3. Strict per-conversation FIFO ordering (15 numbered messages arrive in exact order).
 *   4. Offline agent wakes cleanly and drains queued messages promptly.
 *   5. Dead/offline runtime with queued traffic NEVER blocks a live runtime's delivery latency.
 *   6. DLQ operator surface (`nexus admin dlq list`) verified clean and responsive.
 *   7. Host isolation proof via `scripts/nexus-v015-host-isolation-snapshot` BEFORE/AFTER compare.
 */

import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import fs from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

import { resolveNexusBinary } from "./nexus-zero-credit-soak.mjs";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = path.resolve(__dirname, "..");

function cleanEnv(tmpRoot, nexusHome) {
  const isoHome = path.join(tmpRoot, "h");
  const isoXdg = path.join(tmpRoot, "xdg");
  const isoTmp = path.join(tmpRoot, "t");
  fs.mkdirSync(isoHome, { recursive: true, mode: 0o700 });
  fs.mkdirSync(isoXdg, { recursive: true, mode: 0o700 });
  fs.mkdirSync(isoTmp, { recursive: true, mode: 0o700 });
  fs.writeFileSync(path.join(nexusHome, "operator.json"), JSON.stringify({ name: "operator" }), "utf8");
  return {
    PATH: process.env.PATH || "/usr/local/bin:/usr/bin:/bin",
    HOME: isoHome,
    XDG_CONFIG_HOME: isoXdg,
    USER: process.env.USER || "test",
    LANG: process.env.LANG || "C.UTF-8",
    TMPDIR: isoTmp,
    NEXUS_HOME: nexusHome,
    NEXUS_NO_SYSTEMD_SCOPE: "1",
    NEXUS_NO_AUTOSTART: "1",
    NEXUS_NO_SETUP: "1",
    NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL: "1",
    NEXUS_SKIP_AGENT_HOOK_INSTALL: "1",
    NEXUS_PROXY_ENABLED: "0",
  };
}

function spawnDaemon(nexusBin, env) {
  const child = spawn(nexusBin, ["daemon", "run"], { env, stdio: ["ignore", "pipe", "pipe"] });
  let out = "";
  let err = "";
  child.stdout.on("data", d => { out = (out + d.toString("utf8")).slice(-8000); });
  child.stderr.on("data", d => { err = (err + d.toString("utf8")).slice(-8000); });
  return {
    child,
    getLogs: () => `stdout:\n${out}\nstderr:\n${err}`,
  };
}

function runCmd(bin, args, env, timeoutMs = 20_000) {
  return new Promise((resolve, reject) => {
    const child = spawn(bin, args, { env, stdio: ["ignore", "pipe", "pipe"] });
    let stdout = "";
    let stderr = "";
    const timer = setTimeout(() => {
      try { child.kill("SIGKILL"); } catch {}
      reject(new Error(`command timed out after ${timeoutMs}ms: ${bin} ${args.join(" ")}`));
    }, timeoutMs);
    timer.unref?.();
    child.stdout.on("data", d => { stdout += d.toString("utf8"); });
    child.stderr.on("data", d => { stderr += d.toString("utf8"); });
    child.on("error", err => { clearTimeout(timer); reject(err); });
    child.on("close", code => {
      clearTimeout(timer);
      resolve({ code, stdout, stderr });
    });
  });
}

async function waitForDaemonHealthy(daemonHandle, nexusHome, timeoutMs = 20_000) {
  const child = daemonHandle.child || daemonHandle;
  const getLogs = daemonHandle.getLogs || (() => "");
  const sockPath = path.join(nexusHome, "daemon-ipc.sock");
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (child && child.exitCode !== null) {
      throw new Error(`isolated nexus daemon exited early with code ${child.exitCode}\n${getLogs()}`);
    }
    if (fs.existsSync(sockPath)) {
      const ok = await new Promise(resolve => {
        const s = net.createConnection(sockPath);
        s.setTimeout(1000);
        s.once("connect", () => { s.destroy(); resolve(true); });
        s.once("error", () => { s.destroy(); resolve(false); });
        s.once("timeout", () => { s.destroy(); resolve(false); });
      });
      if (ok) return;
    }
    await new Promise(r => setTimeout(r, 150));
  }
  throw new Error(`isolated daemon did not become healthy within ${timeoutMs}ms\n${getLogs()}`);
}

function identityEnv(baseEnv, name, clientKey, agentId, runtimeCred, project = "stress") {
  return {
    ...baseEnv,
    NEXUS_NAME: name,
    NEXUS_AGENT_ID: agentId,
    NEXUS_CLIENT_KEY: clientKey,
    NEXUS_RUNTIME_CREDENTIAL: runtimeCred,
    NEXUS_PROJECT: project,
    NEXUS_AGENT: "other",
  };
}

async function provisionAgent(nexusBin, baseEnv, name, harness = "claude", project = "stress") {
  const created = await runCmd(
    nexusBin,
    ["agents", "create", name, "--harness", harness, "--project", project, "--json"],
    baseEnv,
  );
  assert.equal(created.code, 0, `agents create ${name} failed: ${created.stderr || created.stdout}`);
  const createdJson = JSON.parse(created.stdout);
  const agentObj = createdJson.agent || createdJson;
  const agentId = agentObj.agentId || agentObj.agent_id || agentObj.id;
  assert.ok(agentId, `expected agentId from agents create ${name}: ${created.stdout}`);

  const cred = await runCmd(
    nexusBin,
    ["agents", "credentials", "create", name, "--purpose", "runtime", "--json"],
    baseEnv,
  );
  assert.equal(cred.code, 0, `agents credentials create ${name} failed: ${cred.stderr || cred.stdout}`);
  const credJson = JSON.parse(cred.stdout);
  const secret = credJson.secret || credJson.clientKey || credJson.client_key || credJson.credential?.secret || credJson.token;
  assert.ok(secret, `expected minted secret from credentials create ${name}: ${cred.stdout}`);

  const clientKey = `ck-${project}-${name}`;
  const reg = await runCmd(
    nexusBin,
    [
      "register",
      "--name", name,
      "--agent", "other",
      "--project", project,
      "--client-key", clientKey,
      "--agent-id", agentId,
      "--runtime-credential", secret,
      "--json",
    ],
    baseEnv,
  );
  assert.equal(reg.code, 0, `register ${name} failed: ${reg.stderr || reg.stdout}`);

  return {
    agentId,
    clientKey,
    env: identityEnv(baseEnv, name, clientKey, agentId, secret, project),
  };
}

async function drainUntil(nexusBin, env, expectedSubstrings, timeoutMs = 10_000) {
  const deadline = Date.now() + timeoutMs;
  let combined = "";
  while (Date.now() < deadline) {
    const remainingMs = Math.max(500, Math.min(2500, deadline - Date.now()));
    const r = await runCmd(
      nexusBin,
      ["msg", "listen", "--once", "--max", "50", "--timeout-ms", String(remainingMs), "--json"],
      env,
      remainingMs + 5000,
    );
    assert.equal(r.code, 0, `msg listen --once failed: ${r.stderr || r.stdout}`);
    combined += r.stdout;
    if (expectedSubstrings.every(sub => combined.includes(sub))) {
      return combined;
    }
  }
  return combined;
}

async function stopDaemon(daemon) {
  if (!daemon || daemon.exitCode !== null) return;
  try { daemon.kill("SIGTERM"); } catch {}
  await new Promise(resolve => {
    const t = setTimeout(() => { try { daemon.kill("SIGKILL"); } catch {} resolve(); }, 4000);
    daemon.once("exit", () => { clearTimeout(t); resolve(); });
  });
}

export async function runDeliveryStressGate({
  binary = null,
  verifyHostIsolation = process.env.NEXUS_SKIP_HOST_SNAPSHOT !== "1",
} = {}) {
  const nexusBin = resolveNexusBinary(binary);
  if (!nexusBin) throw new Error("Could not locate executable nexus binary");

  const tmpRoot = fs.mkdtempSync("/tmp/nx34-");
  const tmpHome = path.join(tmpRoot, "n");
  fs.mkdirSync(tmpHome, { recursive: true, mode: 0o700 });
  const env = cleanEnv(tmpRoot, tmpHome);

  const snapshotScript = path.join(REPO_ROOT, "scripts", "nexus-v015-host-isolation-snapshot");
  const snapBefore = path.join(tmpRoot, "host-before.json");
  const snapAfter = path.join(tmpRoot, "host-after.json");
  if (verifyHostIsolation && fs.existsSync(snapshotScript) && fs.existsSync(path.join(os.homedir(), ".nexus"))) {
    const r = await runCmd("python3", [snapshotScript, "snapshot"], process.env, 15_000);
    assert.equal(r.code, 0, `host snapshot before failed: ${r.stderr}`);
    fs.writeFileSync(snapBefore, r.stdout, "utf8");
  }

  let daemonHandle = spawnDaemon(nexusBin, env);
  let daemon = daemonHandle.child;
  const results = {};
  try {
    await waitForDaemonHealthy(daemonHandle, tmpHome, 20_000);

    const senderEnv = (await provisionAgent(nexusBin, env, "stress-sender", "claude", "stress")).env;
    const recvAEnv = (await provisionAgent(nexusBin, env, "stress-recv-a", "agy", "stress")).env;
    const recvBEnv = (await provisionAgent(nexusBin, env, "stress-recv-b", "codex", "stress")).env;
    const deadEnv = (await provisionAgent(nexusBin, env, "stress-dead", "agy", "stress")).env;

    for (const e of [senderEnv, recvAEnv, recvBEnv, deadEnv]) {
      const r = await runCmd(nexusBin, ["status", "active", "--json"], e);
      assert.equal(r.code, 0, `status active failed: ${r.stderr || r.stdout}`);
    }

    // 1. Burst + same-second concurrent sends (18 DMs in 3 concurrent waves of 6 across two recipients, no deadlock).
    const burstStart = Date.now();
    for (let wave = 0; wave < 3; wave++) {
      const wavePromises = [];
      for (let j = 0; j < 6; j++) {
        const i = wave * 6 + j;
        const target = i % 2 === 0 ? "stress-recv-a" : "stress-recv-b";
        wavePromises.push(
          runCmd(nexusBin, ["msg", "dm", target, "-m", `burst-msg-${i}`, "--json"], senderEnv, 20_000),
        );
      }
      const waveRes = await Promise.all(wavePromises);
      for (const r of waveRes) {
        assert.equal(r.code, 0, `burst dm failed: ${r.stderr || r.stdout}`);
      }
    }
    const burstElapsedMs = Date.now() - burstStart;
    results.burst18Ms = burstElapsedMs;

    // Drain burst on both recipients cleanly.
    const expectedA = [];
    const expectedB = [];
    for (let i = 0; i < 18; i++) {
      (i % 2 === 0 ? expectedA : expectedB).push(`burst-msg-${i}`);
    }
    const [drainAOut, drainBOut] = await Promise.all([
      drainUntil(nexusBin, recvAEnv, expectedA, 10_000),
      drainUntil(nexusBin, recvBEnv, expectedB, 10_000),
    ]);
    for (const tag of expectedA) {
      assert.ok(drainAOut.includes(tag), `missing ${tag} on stress-recv-a`);
    }
    for (const tag of expectedB) {
      assert.ok(drainBOut.includes(tag), `missing ${tag} on stress-recv-b`);
    }
    results.burstConcurrent = "pass";

    // 2. Exactly-once across concurrent retries + daemon restart (`--idempotency-key`).
    const idemKey = `delivery-stress-idem-${Date.now()}`;
    const idemBody = `exactly-once-payload-${idemKey}`;
    const retryBatch = await Promise.all([
      runCmd(nexusBin, ["msg", "dm", "stress-recv-a", "-m", idemBody, "--idempotency-key", idemKey, "--json"], senderEnv),
      runCmd(nexusBin, ["msg", "dm", "stress-recv-a", "-m", idemBody, "--idempotency-key", idemKey, "--json"], senderEnv),
      runCmd(nexusBin, ["msg", "dm", "stress-recv-a", "-m", idemBody, "--idempotency-key", idemKey, "--json"], senderEnv),
    ]);
    for (const r of retryBatch) {
      assert.equal(r.code, 0, `idempotent send failed: ${r.stderr || r.stdout}`);
    }

    // Restart the isolated daemon and retry the SAME idempotency key once more.
    await stopDaemon(daemon);
    daemonHandle = spawnDaemon(nexusBin, env);
    daemon = daemonHandle.child;
    await waitForDaemonHealthy(daemonHandle, tmpHome, 20_000);

    const postRestartRetry = await runCmd(
      nexusBin,
      ["msg", "dm", "stress-recv-a", "-m", idemBody, "--idempotency-key", idemKey, "--json"],
      senderEnv,
    );
    assert.equal(postRestartRetry.code, 0, `post-restart idempotent send failed: ${postRestartRetry.stderr}`);

    const idemListen = await runCmd(
      nexusBin,
      ["msg", "listen", "--once", "--max", "10", "--timeout-ms", "1500", "--json"],
      recvAEnv,
    );
    assert.equal(idemListen.code, 0, `idem listen failed: ${idemListen.stderr}`);
    const occurrences = idemListen.stdout.split(idemBody).length - 1;
    assert.equal(occurrences, 1, `expected exactly 1 delivery for idempotency key, saw ${occurrences}`);
    results.exactlyOnceAcrossRestart = "pass";

    // 3. Strict per-conversation FIFO ordering (15 sequential messages).
    const fifoTags = [];
    for (let i = 1; i <= 15; i++) {
      const tag = `fifo-seq-${String(i).padStart(2, "0")}`;
      fifoTags.push(tag);
      const r = await runCmd(nexusBin, ["msg", "dm", "stress-recv-b", "-m", tag, "--json"], senderEnv);
      assert.equal(r.code, 0, `fifo send ${tag} failed: ${r.stderr}`);
    }
    const fifoOut = await drainUntil(nexusBin, recvBEnv, fifoTags, 10_000);
    let prevPos = -1;
    for (const tag of fifoTags) {
      const pos = fifoOut.indexOf(tag);
      assert.ok(pos > prevPos, `FIFO ordering violated for ${tag} (pos=${pos}, prev=${prevPos})`);
      prevPos = pos;
    }
    results.strictFifoOrdering = "pass";

    // 4. Dead/paused runtime with queued traffic NEVER blocks a live runtime.
    await runCmd(nexusBin, ["status", "paused", "--json"], deadEnv);
    const deadTags = [];
    for (let i = 0; i < 6; i++) {
      const tag = `dead-backlog-${i}`;
      deadTags.push(tag);
      const r = await runCmd(nexusBin, ["msg", "dm", "stress-dead", "-m", tag, "--json"], senderEnv);
      assert.equal(r.code, 0, `dead backlog send failed: ${r.stderr}`);
    }
    const liveT0 = Date.now();
    const liveTags = [];
    for (let i = 0; i < 6; i++) {
      const tag = `live-unblocked-${i}`;
      liveTags.push(tag);
      const r = await runCmd(nexusBin, ["msg", "dm", "stress-recv-a", "-m", tag, "--json"], senderEnv);
      assert.equal(r.code, 0, `live send failed: ${r.stderr}`);
    }
    const liveOut = await drainUntil(nexusBin, recvAEnv, liveTags, 8_000);
    const liveLatencyMs = Date.now() - liveT0;
    for (const tag of liveTags) {
      assert.ok(liveOut.includes(tag), `missing ${tag}`);
    }
    assert.ok(liveLatencyMs < 10_000, `live runtime blocked by dead peer: ${liveLatencyMs}ms`);
    results.deadNeverBlocksLiveMs = liveLatencyMs;

    // 5. Offline agent wakes cleanly and drains backlog promptly.
    const wakeOut = await drainUntil(nexusBin, deadEnv, deadTags, 8_000);
    for (const tag of deadTags) {
      assert.ok(wakeOut.includes(tag), `missing ${tag} on wake`);
    }
    results.offlineWakeDrain = "pass";

    // 6. DLQ operator surface responsive (`nexus admin dlq list --json`).
    const dlqList = await runCmd(nexusBin, ["admin", "dlq", "list", "--json"], env);
    assert.equal(dlqList.code, 0, `admin dlq list failed: ${dlqList.stderr || dlqList.stdout}`);
    results.dlqSurface = "pass";
  } catch (err) {
    err.message = `${err.message}\n--- daemon logs ---\n${daemonHandle.getLogs()}`;
    throw err;
  } finally {
    await stopDaemon(daemon);
    if (verifyHostIsolation && fs.existsSync(snapshotScript) && fs.existsSync(snapBefore)) {
      const rAfter = await runCmd("python3", [snapshotScript, "snapshot"], process.env, 15_000);
      assert.equal(rAfter.code, 0, `host snapshot after failed: ${rAfter.stderr}`);
      fs.writeFileSync(snapAfter, rAfter.stdout, "utf8");
      const before = JSON.parse(fs.readFileSync(snapBefore, "utf8"));
      const after = JSON.parse(fs.readFileSync(snapAfter, "utf8"));
      assert.deepEqual(after.daemon, before.daemon, "live host daemon identity changed!");
      assert.deepEqual(after.gateway, before.gateway, "live host gateway identity changed!");
      assert.deepEqual(after.webconsole, before.webconsole, "live host webconsole identity changed!");
      assert.deepEqual(after.ipc, before.ipc, "live host daemon IPC socket changed!");
      if (process.env.NEXUS_STRICT_HOST_SNAPSHOT === "1") {
        const rCmp = await runCmd("python3", [snapshotScript, "compare", snapBefore, snapAfter], process.env, 15_000);
        assert.equal(rCmp.code, 0, `HOST ISOLATION VIOLATION:\n${rCmp.stdout}\n${rCmp.stderr}`);
      }
      results.hostIsolationVerified = true;
    }
    fs.rmSync(tmpRoot, { recursive: true, force: true });
  }

  return results;
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  runDeliveryStressGate()
    .then(res => {
      console.log(JSON.stringify({ ok: true, gate: "delivery-stress", results: res }, null, 2));
    })
    .catch(err => {
      console.error("delivery-stress delivery stress gate FAILED:", err);
      process.exit(1);
    });
}
