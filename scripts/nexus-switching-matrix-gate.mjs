#!/usr/bin/env node
/**
 * switching-matrix: Isolated Switching Matrix Gate (real binaries, zero paid egress, host-isolated).
 *
 * Exercises switching invariants on a real isolated `nexus` daemon + real `nexus-proxy`
 * `createModelServer` routed strictly to a 127.0.0.1 fake model upstream:
 *   1. Durable agent identity stability across approval mode & auto-reply updates
 *      (`nexus agents update --mode/--auto-reply`) with persisted `defaultMode` verified in
 *      `nexus agents show`.
 *   2. Proxy-layer harness & model switching through real `nexus-proxy` to loopback fake
 *      upstream (local route table only), asserting observed models and exact loopback request counts.
 *   3. Proxy-layer account switch (`personal <-> work`) + concurrent distinct multi-account
 *      requests through real `nexus-proxy`, asserting per-request `accountRef` attribution.
 *   4. Presence, bus continuity, and doctor cleanliness across updates.
 *   5. Bounded daemon RSS across the matrix.
 *   6. Host isolation proof via `scripts/nexus-host-isolation-snapshot` when enabled and present
 *      (otherwise explicitly reported as `hostIsolation: "skipped"`).
 */

import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import fs from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

import { createFakeModelUpstream } from "./nexus-fake-model-upstream.mjs";
import { parseListenMessages } from "./nexus-delivery-stress-gate.mjs";
import { resolveNexusBinary } from "./nexus-zero-credit-soak.mjs";

/**
 * Resolve `nexus-proxy/src/model-http.mjs` strictly from an explicit file path or
 * `NEXUS_PROXY_REPO_DIR`. Never falls back to installed `~/.nexus` or sibling directories.
 */
export function resolveExplicitProxyModelHttp(proxyModelHttp = null, env = process.env) {
  if (proxyModelHttp !== null && proxyModelHttp !== undefined && String(proxyModelHttp).trim() !== "") {
    return fs.existsSync(proxyModelHttp) ? proxyModelHttp : null;
  }
  const repoDir = typeof env?.NEXUS_PROXY_REPO_DIR === "string" ? env.NEXUS_PROXY_REPO_DIR.trim() : "";
  if (!repoDir) return null;
  const candidate = path.join(repoDir, "src", "model-http.mjs");
  return fs.existsSync(candidate) ? candidate : null;
}

/**
 * Assert exact per-agent account attribution sequences from proxy usage events.
 */
export function assertAccountIsolation(usageEvents, expectedByAgent) {
  for (const [agentId, expectedAccounts] of Object.entries(expectedByAgent)) {
    const actual = usageEvents.filter(e => e.agentId === agentId).map(e => e.accountRef);
    assert.deepEqual(actual, expectedAccounts, `account attribution mismatch for ${agentId}`);
  }
}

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

function readRssKb(pid) {
  try {
    const raw = fs.readFileSync(`/proc/${pid}/status`, "utf8");
    const m = raw.match(/^VmRSS:\s+(\d+)\s+kB/m);
    return m ? Number(m[1]) : 0;
  } catch {
    return 0;
  }
}

function identityEnv(baseEnv, name, clientKey, agentId, runtimeCred, project = "switching") {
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

async function provisionAgent(nexusBin, baseEnv, name, harness = "claude", project = "switching") {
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

export async function runSwitchingMatrixGate({
  binary = null,
  proxyModelHttp = null,
  verifyHostIsolation = process.env.NEXUS_SKIP_HOST_SNAPSHOT !== "1",
} = {}) {
  const nexusBin = resolveNexusBinary(binary);
  if (!nexusBin) throw new Error("Could not locate executable nexus binary");
  const modelHttpPath = resolveExplicitProxyModelHttp(proxyModelHttp, process.env);
  if (!modelHttpPath) {
    throw new Error(
      "switching-matrix requires an explicit real nexus-proxy src/model-http.mjs (fail-closed; pass NEXUS_PROXY_REPO_DIR or proxyModelHttp)",
    );
  }

  const tmpRoot = fs.mkdtempSync("/tmp/nx31-");
  const tmpHome = path.join(tmpRoot, "n");
  fs.mkdirSync(tmpHome, { recursive: true, mode: 0o700 });
  const env = cleanEnv(tmpRoot, tmpHome);

  const snapshotScript = path.join(REPO_ROOT, "scripts", "nexus-host-isolation-snapshot");
  const snapBefore = path.join(tmpRoot, "host-before.json");
  const snapAfter = path.join(tmpRoot, "host-after.json");
  if (verifyHostIsolation && fs.existsSync(snapshotScript) && fs.existsSync(path.join(os.homedir(), ".nexus"))) {
    const r = await runCmd("python3", [snapshotScript, "snapshot"], process.env, 15_000);
    assert.equal(r.code, 0, `host snapshot before failed: ${r.stderr}`);
    fs.writeFileSync(snapBefore, r.stdout, "utf8");
  }

  let upstream = null;
  let proxy = null;
  let proxyOrigin = null;
  const proxyEvents = [];
  const routeTable = new Map();
  const tokenAlpha = "a".repeat(64);
  const tokenBeta = "b".repeat(64);
  if (modelHttpPath) {
    const { createModelServer } = await import(pathToFileURL(modelHttpPath).href);
    upstream = createFakeModelUpstream({ latencyMs: 5 });
    const { origin: upstreamOrigin } = await upstream.start();
    routeTable.set(tokenAlpha, {
      bindingId: "b_alpha",
      agentId: "a_alpha",
      sessionId: "s_alpha",
      accountRef: "acc_personal",
      harness: "claude",
    });
    routeTable.set(tokenBeta, {
      bindingId: "b_beta",
      agentId: "a_beta",
      sessionId: "s_beta",
      accountRef: "acc_work",
      harness: "agy",
    });

    const proxyState = {
      async admitModelRequest(token, _digest, { signal }) {
        const entry = routeTable.get(token);
        if (!entry) throw Object.assign(new Error("proxy_route_unknown"), { code: "proxy_route_unknown" });
        const controller = new AbortController();
        const abort = () => controller.abort();
        signal.addEventListener("abort", abort, { once: true });
        if (signal.aborted) abort();
        return {
          requestId: "33".repeat(16),
          signal: controller.signal,
          claim: () => ({ binding: { ...entry } }),
          release: () => {},
        };
      },
    };

    proxy = createModelServer({
      state: proxyState,
      allowLoopbackHttpForTests: true,
      upstreams: {
        "anthropic.messages": { origin: upstreamOrigin, basePath: "" },
        "openai.responses": { origin: upstreamOrigin, basePath: "/v1" },
        "openai.chat": { origin: upstreamOrigin, basePath: "/v1" },
        "google.cloudcode": { origin: upstreamOrigin, basePath: "" },
      },
      onEvent: ev => proxyEvents.push(ev),
    });
    await new Promise(resolve => proxy.listen(0, "127.0.0.1", resolve));
    proxyOrigin = `http://127.0.0.1:${proxy.address().port}`;
  }

  const daemonHandle = spawnDaemon(nexusBin, env);
  const daemon = daemonHandle.child;

  const results = { scope: "daemon-modes-and-proxy-routing", hostIsolation: "skipped" };
  try {
    await waitForDaemonHealthy(daemonHandle, tmpHome, 20_000);
    const rssBeforeKb = readRssKb(daemon.pid);

    // 1. Create durable agent identities with real minted credentials and verify persisted approval
    //    mode and auto-reply updates.
    const alpha = await provisionAgent(nexusBin, env, "matrix-alpha", "claude", "switching");
    const beta = await provisionAgent(nexusBin, env, "matrix-beta", "agy", "switching");
    const stableAgentId = alpha.agentId;

    for (const mode of ["ask", "accept-edits", "skip-all", "auto"]) {
      const upd = await runCmd(
        nexusBin,
        ["agents", "update", "matrix-alpha", "--mode", mode, "--auto-reply", "all", "--json"],
        env,
      );
      assert.equal(upd.code, 0, `agents update --mode ${mode} failed: ${upd.stderr || upd.stdout}`);
      const showMode = await runCmd(nexusBin, ["agents", "show", "matrix-alpha", "--json"], env);
      assert.equal(showMode.code, 0, `agents show after mode=${mode} failed: ${showMode.stderr || showMode.stdout}`);
      const shownModeJson = JSON.parse(showMode.stdout);
      const shownModeAgent = shownModeJson.agent || shownModeJson;
      assert.equal(shownModeAgent.agentId || shownModeAgent.agent_id || shownModeAgent.id, stableAgentId,
        "agentId must remain stable across updates");
      assert.equal(shownModeAgent.defaultMode, mode,
        `expected persisted defaultMode=${mode}, got ${shownModeAgent.defaultMode}`);
      assert.equal(shownModeAgent.autoReply, "all",
        `expected autoReply=all, got ${shownModeAgent.autoReply}`);
    }
    results.identityAndModeSwitch = "pass";

    // 2. Proxy-layer harness & model switching through real nexus-proxy (local route table only;
    //    does not claim daemon runtime-session continuity).
    if (proxyOrigin) {
      const rClaude1 = await fetch(`${proxyOrigin}/a/${tokenAlpha}/claude/v1/messages`, {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "anthropic-version": "2023-06-01",
        },
        body: JSON.stringify({ model: "claude-sonnet-4-5-20250929", stream: true, max_tokens: 16, messages: [{ role: "user", content: "m1" }] }),
      });
      assert.equal(rClaude1.status, 200);
      await rClaude1.text();

      // Switch model mid-session on claude
      const rClaude2 = await fetch(`${proxyOrigin}/a/${tokenAlpha}/claude/v1/messages`, {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "anthropic-version": "2023-06-01",
        },
        body: JSON.stringify({ model: "claude-opus-4-6", stream: true, max_tokens: 16, messages: [{ role: "user", content: "m2" }] }),
      });
      assert.equal(rClaude2.status, 200);
      await rClaude2.text();

      // Switch harness claude -> codex -> agy on the proxy route table entry
      routeTable.get(tokenAlpha).harness = "codex";
      const rCodex = await fetch(`${proxyOrigin}/a/${tokenAlpha}/codex/v1/responses`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ model: "gpt-5.4", stream: true, input: "m3" }),
      });
      assert.equal(rCodex.status, 200);
      await rCodex.text();

      routeTable.get(tokenAlpha).harness = "agy";
      const rAgy = await fetch(`${proxyOrigin}/a/${tokenAlpha}/antigravity/v1internal:streamGenerateContent?alt=sse`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ model: "gemini-model-a", request: { contents: [{ parts: [{ text: "m4" }] }] } }),
      });
      assert.equal(rAgy.status, 200);
      await rAgy.text();
      results.proxyHarnessAndModelSwitch = "pass";

      // 3. Proxy-layer account switch + concurrent DISTINCT multi-account isolation (no bleed).
      routeTable.get(tokenAlpha).accountRef = "acc_work";
      routeTable.get(tokenBeta).accountRef = "acc_personal";
      const [concA, concB] = await Promise.all([
        fetch(`${proxyOrigin}/a/${tokenAlpha}/antigravity/v1internal:streamGenerateContent?alt=sse`, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ model: "gemini-model-a", request: { contents: [{ parts: [{ text: "alpha-work" }] }] } }),
        }),
        fetch(`${proxyOrigin}/a/${tokenBeta}/antigravity/v1internal:streamGenerateContent?alt=sse`, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ model: "gemini-4-hydrogen", request: { contents: [{ parts: [{ text: "beta-personal" }] }] } }),
        }),
      ]);
      assert.equal(concA.status, 200);
      assert.equal(concB.status, 200);
      await Promise.all([concA.text(), concB.text()]);

      routeTable.get(tokenAlpha).accountRef = "acc_personal";
      const rBackPersonal = await fetch(`${proxyOrigin}/a/${tokenAlpha}/antigravity/v1internal:streamGenerateContent?alt=sse`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ model: "gemini-model-a", request: { contents: [{ parts: [{ text: "alpha-personal" }] }] } }),
      });
      assert.equal(rBackPersonal.status, 200);
      await rBackPersonal.text();

      const usageEvents = proxyEvents.filter(e => e.kind === "usage_observed");
      assert.equal(usageEvents.length, 7, `expected 7 usage_observed events, got ${usageEvents.length}`);
      assertAccountIsolation(usageEvents, {
        a_alpha: ["acc_personal", "acc_personal", "acc_personal", "acc_personal", "acc_work", "acc_personal"],
        a_beta: ["acc_personal"],
      });
      assert.deepEqual(
        usageEvents.filter(e => e.agentId === "a_alpha").map(e => e.model),
        [
          "claude-sonnet-4-5-20250929",
          "claude-opus-4-6",
          "gpt-5.4",
          "gemini-model-a",
          "gemini-model-a",
          "gemini-model-a",
        ],
      );
      assert.deepEqual(
        usageEvents.filter(e => e.agentId === "a_beta").map(e => e.model),
        ["gemini-4-hydrogen"],
      );
      results.proxyAccountSwitchAndConcurrentIsolation = "pass";
    }

    // 4. Presence + bus continuity + doctor cleanliness across switches.
    const alphaEnv = alpha.env;
    const betaEnv = beta.env;
    const dmRes = await runCmd(nexusBin, ["msg", "dm", "matrix-beta", "-m", "post-switch-ping", "--json"], alphaEnv);
    assert.equal(dmRes.code, 0, `post-switch dm failed: ${dmRes.stderr || dmRes.stdout}`);
    const dmId = JSON.parse(dmRes.stdout).messageId;
    const listenRes = await runCmd(nexusBin, ["msg", "listen", "--once", "--timeout-ms", "5000", "--json"], betaEnv);
    assert.equal(listenRes.code, 0, `post-switch listen failed: ${listenRes.stderr || listenRes.stdout}`);
    const postSwitchMsgs = parseListenMessages(listenRes.stdout);
    assert.equal(postSwitchMsgs.length, 1, `expected exactly 1 post-switch dm, got ${postSwitchMsgs.length}`);
    assert.equal(postSwitchMsgs[0].id, dmId);
    assert.equal(postSwitchMsgs[0].from, "matrix-alpha");
    assert.equal(postSwitchMsgs[0].body, "post-switch-ping");
    const statusRes = await runCmd(nexusBin, ["status", "active", "--work", "switching-matrix-check", "--json"], alphaEnv);
    assert.equal(statusRes.code, 0, `status update failed: ${statusRes.stderr || statusRes.stdout}`);

    const docRes = await runCmd(nexusBin, ["agents", "doctor", "--json"], env);
    assert.ok(docRes.code === 0 || docRes.code === 1, `agents doctor errored unexpectedly (exit ${docRes.code}): ${docRes.stderr || docRes.stdout}`);
    const doc = JSON.parse(docRes.stdout);
    assert.equal(doc.totalAgents, 2, `expected 2 agents in doctor report, got ${doc.totalAgents}`);
    const docAlpha = doc.agents.find(a => a.name === "matrix-alpha");
    const docBeta = doc.agents.find(a => a.name === "matrix-beta");
    assert.ok(docAlpha && docBeta, `expected matrix-alpha and matrix-beta in doctor report: ${docRes.stdout}`);
    assert.equal(docAlpha.agentId, stableAgentId, "doctor agentId must match stableAgentId");
    assert.equal(docAlpha.pendingDeliveries, 0, "matrix-alpha must have 0 pending deliveries");
    assert.equal(docBeta.pendingDeliveries, 0, "matrix-beta must have 0 pending deliveries");
    assert.equal(docAlpha.deliveryStalled, false, "matrix-alpha must not be deliveryStalled");
    assert.equal(docBeta.deliveryStalled, false, "matrix-beta must not be deliveryStalled");
    results.presenceBusAndDoctor = "pass";

    // 5. Measure loopback upstream requests & bounded daemon RSS (no hardcoded constant claims).
    const rssAfterKb = readRssKb(daemon.pid);
    assert.equal(upstream.stats.totalRequests, 7,
      `expected all 7 proxy requests to arrive at loopback fake upstream, got ${upstream.stats.totalRequests}`);
    assert.deepEqual(upstream.stats.byProvider, {
      anthropic: 2,
      openai: 1,
      "google.cloudcode": 4,
    });
    assert.ok(rssAfterKb < 512 * 1024, `daemon RSS unexpectedly high: ${rssAfterKb} kB`);
    results.rssBeforeMb = +(rssBeforeKb / 1024).toFixed(1);
    results.rssAfterMb = +(rssAfterKb / 1024).toFixed(1);
    results.loopbackRequestsObserved = upstream.stats.totalRequests;
    results.loopbackByProvider = { ...upstream.stats.byProvider };
  } catch (err) {
    err.message = `${err.message}\n--- daemon logs ---\n${daemonHandle.getLogs()}`;
    throw err;
  } finally {
    try { daemon.kill("SIGTERM"); } catch {}
    await new Promise(resolve => {
      const t = setTimeout(() => { try { daemon.kill("SIGKILL"); } catch {} resolve(); }, 4000);
      daemon.once("exit", () => { clearTimeout(t); resolve(); });
    });
    if (proxy) await new Promise(resolve => proxy.close(resolve));
    if (upstream) await upstream.stop();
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
  runSwitchingMatrixGate()
    .then(res => {
      console.log(JSON.stringify({ ok: true, gate: "switching-matrix", results: res }, null, 2));
    })
    .catch(err => {
      console.error("switching-matrix switching matrix gate FAILED:", err);
      process.exit(1);
    });
}
