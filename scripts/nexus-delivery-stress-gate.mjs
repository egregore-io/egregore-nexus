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

/**
 * Parse JSON batch output from one or more `nexus msg listen --once --json` invocations.
 * Rejects malformed output so substring errors cannot pass silently.
 */
export function parseListenMessages(rawStdout) {
  const trimmed = String(rawStdout ?? "").trim();
  if (!trimmed) return [];
  const messages = [];
  const lines = trimmed.split(/\r?\n/).map(line => line.trim()).filter(Boolean);
  let chunks = [];
  try {
    chunks = [JSON.parse(trimmed)];
  } catch {
    chunks = lines.map(line => {
      try {
        return JSON.parse(line);
      } catch (err) {
        throw new Error(`malformed listen --json output: ${err.message}\n${line.slice(0, 300)}`);
      }
    });
  }
  for (const batch of chunks) {
    if (!batch || typeof batch !== "object" || !Array.isArray(batch.dms) || !Array.isArray(batch.threads)) {
      throw new Error(`unexpected listen --json batch shape: ${JSON.stringify(batch).slice(0, 300)}`);
    }
    for (const msg of [...batch.dms, ...batch.threads]) {
      assert.ok(msg && typeof msg.id === "string" && typeof msg.body === "string" && typeof msg.from === "string",
        `invalid batch message entry: ${JSON.stringify(msg)}`);
      messages.push({ id: msg.id, from: msg.from, body: msg.body });
    }
  }
  return messages;
}

/**
 * Assert that `received` contains every expected message exactly once (matching exact id, from,
 * and body when provided) with zero missing, duplicate, or unexpected entries.
 */
export function assertExactDeliverySet(received, expected, label) {
  const byBody = new Map();
  const byId = new Map();
  for (const msg of received) {
    byBody.set(msg.body, (byBody.get(msg.body) || 0) + 1);
    byId.set(msg.id, (byId.get(msg.id) || 0) + 1);
  }
  for (const [id, count] of byId.entries()) {
    assert.equal(count, 1, `${label}: duplicate message id ${id} delivered ${count} times`);
  }
  for (const exp of expected) {
    const matches = received.filter(msg => msg.body === exp.body);
    assert.equal(matches.length, 1, `${label}: expected exact body "${exp.body}" once, saw ${matches.length}`);
    const actual = matches[0];
    if (exp.id !== undefined) {
      assert.equal(actual.id, exp.id, `${label}: messageId mismatch for "${exp.body}"`);
    }
    if (exp.from !== undefined) {
      assert.equal(actual.from, exp.from, `${label}: sender mismatch for "${exp.body}"`);
    }
  }
  const expectedBodies = new Set(expected.map(exp => exp.body));
  const extras = received.filter(msg => !expectedBodies.has(msg.body));
  assert.equal(
    received.length,
    expected.length,
    `${label}: expected ${expected.length} messages, got ${received.length}; extras=${JSON.stringify(extras)}`,
  );
}

/**
 * Assert strict FIFO ordering by exact message bodies in the parsed delivery sequence.
 */
export function assertStrictFifo(received, expectedBodies, label) {
  assert.deepEqual(
    received.map(msg => msg.body),
    expectedBodies,
    `${label}: FIFO sequence mismatch`,
  );
}

export function parseStatusPaused(stdout, label) {
  const parsed = JSON.parse(stdout);
  assert.ok(
    parsed && typeof parsed === "object" && typeof parsed.paused === "boolean",
    `${label}: expected boolean paused in StatusResponse: ${stdout}`,
  );
  return parsed.paused;
}

function parseDmAckId(stdout, label) {
  const parsed = JSON.parse(stdout);
  assert.ok(parsed && typeof parsed.messageId === "string" && parsed.messageId.length > 0,
    `${label}: missing messageId in dm ack: ${stdout}`);
  return parsed.messageId;
}

/**
 * Separate Nexus's synthetic post-restart/post-pause catch-up digest (`id: ""`, `from: "nexus"`,
 * `"While you were away: ..."`) from real delivered messages. Never hides arbitrary `nexus` messages
 * or entries with a real `messageId`.
 */
export function separateCatchUpNotices(messages) {
  const realMessages = [];
  const catchUpNotices = [];
  for (const msg of messages) {
    if (
      msg.id === "" &&
      msg.from === "nexus" &&
      /^While you were away: \d+ messages? for you\./.test(msg.body)
    ) {
      catchUpNotices.push(msg);
    } else {
      realMessages.push(msg);
    }
  }
  return { realMessages, catchUpNotices };
}

async function drainMessages(nexusBin, env, expectedCount, timeoutMs = 10_000, quietPollMs = 500) {
  const deadline = Date.now() + timeoutMs;
  const collected = [];
  while (Date.now() < deadline) {
    const remainingMs = Math.max(300, Math.min(2500, deadline - Date.now()));
    const r = await runCmd(
      nexusBin,
      ["msg", "listen", "--once", "--max", "50", "--timeout-ms", String(remainingMs), "--json"],
      env,
      remainingMs + 5000,
    );
    assert.equal(r.code, 0, `msg listen --once failed: ${r.stderr || r.stdout}`);
    const batch = parseListenMessages(r.stdout);
    collected.push(...batch);
    const { realMessages } = separateCatchUpNotices(collected);
    if (expectedCount !== null && realMessages.length >= expectedCount) {
      // One short follow-up poll catches delayed duplicates rather than stopping early.
      const extra = await runCmd(
        nexusBin,
        ["msg", "listen", "--once", "--max", "50", "--timeout-ms", String(quietPollMs), "--json"],
        env,
        quietPollMs + 5000,
      );
      assert.equal(extra.code, 0, `msg listen follow-up failed: ${extra.stderr || extra.stdout}`);
      collected.push(...parseListenMessages(extra.stdout));
      return collected;
    }
  }
  return collected;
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

  const snapshotScript = path.join(REPO_ROOT, "scripts", "nexus-host-isolation-snapshot");
  const snapBefore = path.join(tmpRoot, "host-before.json");
  const snapAfter = path.join(tmpRoot, "host-after.json");
  const canSnapshotHost = verifyHostIsolation && fs.existsSync(snapshotScript) && fs.existsSync(path.join(os.homedir(), ".nexus"));
  if (canSnapshotHost) {
    const r = await runCmd("python3", [snapshotScript, "snapshot"], process.env, 15_000);
    assert.equal(r.code, 0, `host snapshot before failed: ${r.stderr}`);
    fs.writeFileSync(snapBefore, r.stdout, "utf8");
  }

  let daemonHandle = spawnDaemon(nexusBin, env);
  let daemon = daemonHandle.child;
  const results = { hostIsolation: "skipped" };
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
    const expectedA = [];
    const expectedB = [];
    for (let wave = 0; wave < 3; wave++) {
      const waveSpecs = [];
      for (let j = 0; j < 6; j++) {
        const i = wave * 6 + j;
        const target = i % 2 === 0 ? "stress-recv-a" : "stress-recv-b";
        waveSpecs.push({ target, body: `burst-msg-${i}` });
      }
      const waveRes = await Promise.all(
        waveSpecs.map(spec =>
          runCmd(nexusBin, ["msg", "dm", spec.target, "-m", spec.body, "--json"], senderEnv, 20_000),
        ),
      );
      for (let idx = 0; idx < waveRes.length; idx++) {
        const r = waveRes[idx];
        assert.equal(r.code, 0, `burst dm failed: ${r.stderr || r.stdout}`);
        const id = parseDmAckId(r.stdout, `burst ${waveSpecs[idx].body}`);
        const rec = { id, from: "stress-sender", body: waveSpecs[idx].body };
        (waveSpecs[idx].target === "stress-recv-a" ? expectedA : expectedB).push(rec);
      }
    }
    const burstElapsedMs = Date.now() - burstStart;
    results.burst18Ms = burstElapsedMs;

    // Drain burst on both recipients cleanly and verify exact id/from/body multiplicity (no lost/dup/extra).
    const [drainA, drainB] = await Promise.all([
      drainMessages(nexusBin, recvAEnv, expectedA.length, 10_000),
      drainMessages(nexusBin, recvBEnv, expectedB.length, 10_000),
    ]);
    assertExactDeliverySet(drainA, expectedA, "burst stress-recv-a");
    assertExactDeliverySet(drainB, expectedB, "burst stress-recv-b");
    results.burstConcurrent = "pass";

    // 2. Exactly-once across concurrent retries + daemon restart (`--idempotency-key`).
    const idemKey = `delivery-stress-idem-${Date.now()}`;
    const idemBody = `exactly-once-payload-${idemKey}`;
    const retryBatch = await Promise.all([
      runCmd(nexusBin, ["msg", "dm", "stress-recv-a", "-m", idemBody, "--idempotency-key", idemKey, "--json"], senderEnv),
      runCmd(nexusBin, ["msg", "dm", "stress-recv-a", "-m", idemBody, "--idempotency-key", idemKey, "--json"], senderEnv),
      runCmd(nexusBin, ["msg", "dm", "stress-recv-a", "-m", idemBody, "--idempotency-key", idemKey, "--json"], senderEnv),
    ]);
    const retryIds = [];
    for (const r of retryBatch) {
      assert.equal(r.code, 0, `idempotent send failed: ${r.stderr || r.stdout}`);
      retryIds.push(parseDmAckId(r.stdout, "idempotent pre-restart"));
    }
    const canonicalIdemId = retryIds[0];
    assert.ok(retryIds.every(id => id === canonicalIdemId),
      `pre-restart idempotency retries returned different ids: ${JSON.stringify(retryIds)}`);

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
    const postRestartId = parseDmAckId(postRestartRetry.stdout, "idempotent post-restart");
    assert.equal(postRestartId, canonicalIdemId, "post-restart idempotent retry must return the same messageId");

    const idemMsgs = await drainMessages(nexusBin, recvAEnv, 1, 5_000, 800);
    assertExactDeliverySet(
      idemMsgs,
      [{ id: canonicalIdemId, from: "stress-sender", body: idemBody }],
      "idempotency across restart",
    );
    results.exactlyOnceAcrossRestart = "pass";

    // 3. Strict per-conversation FIFO ordering (15 sequential messages).
    const fifoExpected = [];
    for (let i = 1; i <= 15; i++) {
      const tag = `fifo-seq-${String(i).padStart(2, "0")}`;
      const r = await runCmd(nexusBin, ["msg", "dm", "stress-recv-b", "-m", tag, "--json"], senderEnv);
      assert.equal(r.code, 0, `fifo send ${tag} failed: ${r.stderr}`);
      fifoExpected.push({ id: parseDmAckId(r.stdout, `fifo ${tag}`), from: "stress-sender", body: tag });
    }
    const fifoRaw = await drainMessages(nexusBin, recvBEnv, fifoExpected.length, 10_000);
    const { realMessages: fifoMsgs, catchUpNotices: fifoDigests } = separateCatchUpNotices(fifoRaw);
    assert.ok(fifoDigests.length <= 1, `expected at most 1 catch-up digest, got ${fifoDigests.length}`);
    assertExactDeliverySet(fifoMsgs, fifoExpected, "fifo delivery set");
    assertStrictFifo(fifoMsgs, fifoExpected.map(m => m.body), "fifo order");
    results.strictFifoOrdering = "pass";
    results.fifoCatchUpDigests = fifoDigests.length;

    // 4. Dead/paused runtime with queued traffic NEVER blocks a live runtime.
    const pauseRes = await runCmd(nexusBin, ["status", "paused", "--json"], deadEnv);
    assert.equal(pauseRes.code, 0, `status paused failed: ${pauseRes.stderr || pauseRes.stdout}`);
    assert.equal(parseStatusPaused(pauseRes.stdout, "status paused"), true,
      "status paused must report paused=true");
    const deadExpected = [];
    for (let i = 0; i < 6; i++) {
      const tag = `dead-backlog-${i}`;
      const r = await runCmd(nexusBin, ["msg", "dm", "stress-dead", "-m", tag, "--json"], senderEnv);
      assert.equal(r.code, 0, `dead backlog send failed: ${r.stderr}`);
      deadExpected.push({ id: parseDmAckId(r.stdout, `dead ${tag}`), from: "stress-sender", body: tag });
    }
    const liveT0 = Date.now();
    const liveExpected = [];
    for (let i = 0; i < 6; i++) {
      const tag = `live-unblocked-${i}`;
      const r = await runCmd(nexusBin, ["msg", "dm", "stress-recv-a", "-m", tag, "--json"], senderEnv);
      assert.equal(r.code, 0, `live send failed: ${r.stderr}`);
      liveExpected.push({ id: parseDmAckId(r.stdout, `live ${tag}`), from: "stress-sender", body: tag });
    }
    const liveMsgs = await drainMessages(nexusBin, recvAEnv, liveExpected.length, 8_000);
    const liveLatencyMs = Date.now() - liveT0;
    assertExactDeliverySet(liveMsgs, liveExpected, "live unblocked delivery set");
    assert.ok(liveLatencyMs < 10_000, `live runtime blocked by dead peer: ${liveLatencyMs}ms`);
    results.deadNeverBlocksLiveMs = liveLatencyMs;

    // 5. Paused agent wakes cleanly and drains exact backlog promptly.
    const wakeStatus = await runCmd(nexusBin, ["status", "active", "--json"], deadEnv);
    assert.equal(wakeStatus.code, 0, `wake status active failed: ${wakeStatus.stderr || wakeStatus.stdout}`);
    assert.equal(parseStatusPaused(wakeStatus.stdout, "status active"), false,
      "status active must report paused=false");
    const wakeRaw = await drainMessages(nexusBin, deadEnv, deadExpected.length, 8_000);
    const { realMessages: wakeMsgs, catchUpNotices: wakeDigests } = separateCatchUpNotices(wakeRaw);
    assert.ok(wakeDigests.length <= 1, `expected at most 1 wake catch-up digest, got ${wakeDigests.length}`);
    assertExactDeliverySet(wakeMsgs, deadExpected, "wake backlog delivery set");
    assertStrictFifo(wakeMsgs, deadExpected.map(m => m.body), "wake backlog fifo");
    results.offlineWakeDrain = "pass";
    results.wakeCatchUpDigests = wakeDigests.length;

    // 6. DLQ operator surface responsive and empty after clean run (`nexus admin dlq list --json`).
    const dlqList = await runCmd(nexusBin, ["admin", "dlq", "list", "--json"], env);
    assert.equal(dlqList.code, 0, `admin dlq list failed: ${dlqList.stderr || dlqList.stdout}`);
    const dlqJson = JSON.parse(dlqList.stdout);
    assert.ok(Array.isArray(dlqJson.rows), `expected dlq rows array: ${dlqList.stdout}`);
    assert.equal(dlqJson.total, 0, `expected empty DLQ after clean run, got total=${dlqJson.total}`);
    assert.equal(dlqJson.rows.length, 0, `expected 0 DLQ rows, got ${dlqJson.rows.length}`);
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
      results.hostIsolation = "verified";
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
