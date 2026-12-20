#!/usr/bin/env node
/**
 * T-1695: Full-stack zero-credit soak driver with scheduled fault injection.
 *
 * Boots an isolated NEXUS_HOME with:
 *   1. Local loopback fake model upstream (scripts/nexus-fake-model-upstream.mjs)
 *   2. Real nexus-proxy createModelServer routed strictly to 127.0.0.1 fake upstream
 *   3. Isolated real `nexus` daemon (bus DM send, held listener, queued offline drain)
 *
 * Drives continuous cycles across Anthropic, OpenAI/Codex, and Gemini CloudCode
 * protocols with scheduled fault injection (429 Retry-After passthrough with zero
 * retry amplification, 500 fault, daemon SIGTERM + restart recovery <= 30s),
 * enforces the hard `paidEgressCalls === 0` invariant, and optionally emits
 * structured cycle summaries into the T-586 daily soak metrics JSONL ledger.
 */

import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import fs from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

import { createFakeModelUpstream } from "./nexus-fake-model-upstream.mjs";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = path.resolve(__dirname, "..");

const STRIP_NEXUS_ENV = [
  "NEXUS_NAME",
  "NEXUS_SESSION_ID",
  "NEXUS_AGENT_ID",
  "NEXUS_RUNTIME_ID",
  "NEXUS_PROJECT",
  "NEXUS_CLIENT_KEY",
  "NEXUS_DAEMON_URL",
  "NEXUS_GATEWAY_URL",
  "NEXUS_REST_TOKEN",
  "NEXUS_RUNTIME_CREDENTIAL",
  "NEXUS_KIND",
  "NEXUS_TIER",
  "NEXUS_MCP_HUB_ADMIN_TOKEN",
];

function cleanEnv(nexusHome) {
  const env = { ...process.env };
  for (const k of STRIP_NEXUS_ENV) delete env[k];
  env.NEXUS_HOME = nexusHome;
  env.NEXUS_NO_AUTOSTART = "1";
  return env;
}

export function resolveNexusBinary(explicit) {
  const candidates = [
    explicit,
    process.env.NEXUS_SOAK_BINARY,
    path.join(REPO_ROOT, "core", "target", "release", "nexus"),
    path.join(REPO_ROOT, "core", "target", "debug", "nexus"),
    path.join(os.homedir(), ".local", "bin", "nexus"),
  ].filter(Boolean);
  for (const c of candidates) {
    try {
      fs.accessSync(c, fs.constants.X_OK);
      return fs.realpathSync(c);
    } catch {
      // continue
    }
  }
  return null;
}

export function resolveProxyModelHttp(explicit) {
  const envRepo = process.env.NEXUS_PROXY_REPO_DIR
    ? path.join(process.env.NEXUS_PROXY_REPO_DIR, "src", "model-http.mjs")
    : null;
  const candidates = [
    explicit,
    process.env.NEXUS_PROXY_MODEL_HTTP,
    envRepo,
    path.join(os.homedir(), ".nexus", "runtime", "proxy-package", "src", "model-http.mjs"),
    path.resolve(REPO_ROOT, "..", "nexus-proxy-t1664-rook", "src", "model-http.mjs"),
    path.resolve(REPO_ROOT, "..", "nexus-proxy", "src", "model-http.mjs"),
  ].filter(Boolean);
  return candidates.find(p => fs.existsSync(p)) ?? null;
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

async function waitForDaemonHealthy(child, nexusHome, timeoutMs = 20_000) {
  const sockPath = path.join(nexusHome, "daemon-ipc.sock");
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (child && child.exitCode !== null) {
      throw new Error(`isolated nexus daemon exited early with code ${child.exitCode}`);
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
  throw new Error(`isolated nexus daemon did not bind ${sockPath} within ${timeoutMs}ms`);
}

function startIsolatedDaemon(bin, env, logPath) {
  const fd = fs.openSync(logPath, "a", 0o600);
  const child = spawn(bin, ["daemon", "run"], { env, stdio: ["ignore", fd, fd] });
  fs.closeSync(fd);
  return child;
}

async function stopChild(child, timeoutMs = 8_000) {
  if (!child || child.exitCode !== null) return;
  try { child.kill("SIGTERM"); } catch {}
  const deadline = Date.now() + timeoutMs;
  while (child.exitCode === null && Date.now() < deadline) {
    await new Promise(r => setTimeout(r, 100));
  }
  if (child.exitCode === null) {
    try { child.kill("SIGKILL"); } catch {}
  }
}

async function runProxiedTurnBatch(proxyOrigin, token, events) {
  const beforeUsage = events.filter(e => e.kind === "usage_observed").length;

  const r1 = await fetch(`${proxyOrigin}/a/${token}/claude/v1/messages`, {
    method: "POST",
    headers: { "content-type": "application/json", "anthropic-version": "2023-06-01" },
    body: JSON.stringify({ model: "claude-sonnet-4-5-20250929", stream: true, messages: [{ role: "user", content: "soak ping" }] }),
  });
  assert.equal(r1.status, 200);
  await r1.text();

  const r2 = await fetch(`${proxyOrigin}/a/${token}/codex/v1/responses`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ model: "gpt-5.4", stream: true, input: "soak ping" }),
  });
  assert.equal(r2.status, 200);
  await r2.text();

  const r3 = await fetch(`${proxyOrigin}/a/${token}/antigravity/v1internal:streamGenerateContent?alt=sse`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ model: "gemini-2.5-pro", request: { contents: [{ parts: [{ text: "soak ping" }] }] } }),
  });
  assert.equal(r3.status, 200);
  await r3.text();

  const afterUsage = events.filter(e => e.kind === "usage_observed").length;
  assert.equal(afterUsage - beforeUsage, 3, "expected 3 usage_observed events (Anthropic, OpenAI, Gemini)");
}

function identityEnv(baseEnv, name, key) {
  return {
    ...baseEnv,
    NEXUS_NAME: name,
    NEXUS_CLIENT_KEY: key,
    NEXUS_PROJECT: "soak",
    NEXUS_AGENT: "other",
  };
}

async function runBusRoundTrip(bin, env, cycle) {
  const token = `zero-credit-soak-c${cycle}-${Date.now()}`;
  const senderEnv = identityEnv(env, "soak-sender", "key-soak-sender");
  const recvEnv = identityEnv(env, "soak-recv", "key-soak-recv");

  // Queue message while receiver is offline, then drain once via `nexus listen --once`.
  const sendRes = await runCmd(bin, ["send", "--to", "soak-recv", "-m", token, "--json"], senderEnv, 15_000);
  assert.equal(sendRes.code, 0, `send failed: ${sendRes.stderr || sendRes.stdout}`);

  const listenRes = await runCmd(bin, ["listen", "--once", "--timeout-ms", "8000", "--json"], recvEnv, 15_000);
  assert.equal(listenRes.code, 0, `listen --once failed: ${listenRes.stderr || listenRes.stdout}`);
  assert.ok(listenRes.stdout.includes(token), `expected soak token ${token} in listener output`);
}

/**
 * Execute N zero-credit soak cycles against an isolated NEXUS_HOME + real nexus-proxy + fake upstream.
 */
export async function runZeroCreditSoak({
  cycles = 2,
  faultEvery = 2,
  latencyMs = 5,
  binary = null,
  proxyModelHttp = null,
  skipDaemon = false,
  writeMetricsDir = null,
} = {}) {
  const modelHttpPath = resolveProxyModelHttp(proxyModelHttp);
  if (!modelHttpPath) throw new Error("Could not locate nexus-proxy src/model-http.mjs");
  const nexusBin = skipDaemon ? null : resolveNexusBinary(binary);
  if (!skipDaemon && !nexusBin) throw new Error("Could not locate executable nexus binary");

  const { createModelServer } = await import(pathToFileURL(modelHttpPath).href);
  const tmpHome = fs.mkdtempSync(path.join(os.tmpdir(), "nexus-zero-credit-soak-"));
  const env = cleanEnv(tmpHome);
  const upstream = createFakeModelUpstream({ latencyMs });
  const { origin: upstreamOrigin } = await upstream.start();

  const events = [];
  const routeToken = "b".repeat(64);
  const state = {
    async admitModelRequest(value, _digest, { signal, expectedHarness }) {
      assert.equal(value, routeToken);
      const controller = new AbortController();
      const abort = () => controller.abort();
      signal.addEventListener("abort", abort, { once: true });
      if (signal.aborted) abort();
      return {
        requestId: "22".repeat(16),
        signal: controller.signal,
        claim() {
          return {
            binding: {
              bindingId: "b_soak",
              agentId: "a_soak",
              sessionId: "s_soak",
              accountRef: "acc_zero_credit",
              harness: expectedHarness,
            },
          };
        },
        release() {
          signal.removeEventListener("abort", abort);
        },
      };
    },
  };

  const proxy = createModelServer({
    state,
    allowLoopbackHttpForTests: true,
    upstreams: {
      "anthropic.messages": { origin: upstreamOrigin, basePath: "" },
      "openai.responses": { origin: upstreamOrigin, basePath: "" },
      "google.cloudcode": { origin: upstreamOrigin, basePath: "" },
    },
    onEvent: evt => events.push(evt),
  });
  await new Promise(resolve => proxy.listen(0, "127.0.0.1", resolve));
  const proxyOrigin = `http://127.0.0.1:${proxy.address().port}`;

  let daemon = null;
  const startedAt = Date.now();
  const cycleResults = [];

  try {
    if (!skipDaemon) {
      daemon = startIsolatedDaemon(nexusBin, env, path.join(tmpHome, "daemon.log"));
      await waitForDaemonHealthy(daemon, tmpHome);
      // Register sender & receiver once
      const rA = await runCmd(
        nexusBin,
        ["register", "--name", "soak-sender", "--kind", "app", "--agent", "other", "--project", "soak", "--client-key", "key-soak-sender", "--json"],
        identityEnv(env, "soak-sender", "key-soak-sender"),
      );
      assert.equal(rA.code, 0, `register sender failed: ${rA.stderr || rA.stdout}`);
      const rB = await runCmd(
        nexusBin,
        ["register", "--name", "soak-recv", "--kind", "app", "--agent", "other", "--project", "soak", "--client-key", "key-soak-recv", "--json"],
        identityEnv(env, "soak-recv", "key-soak-recv"),
      );
      assert.equal(rB.code, 0, `register receiver failed: ${rB.stderr || rB.stdout}`);
    }

    for (let c = 1; c <= cycles; c += 1) {
      const cStart = Date.now();
      const faultsRun = [];
      await runProxiedTurnBatch(proxyOrigin, routeToken, events);

      if (!skipDaemon) {
        await runBusRoundTrip(nexusBin, env, c);
      }

      if (faultEvery > 0 && c % faultEvery === 0) {
        // Fault 1: 429 Retry-After passthrough with zero retry amplification
        const reqsBefore = upstream.stats.totalRequests;
        upstream.faultQueue.push({ provider: "anthropic", status: 429, retryAfterSec: 3, count: 1 });
        const f429 = await fetch(`${proxyOrigin}/a/${routeToken}/claude/v1/messages`, {
          method: "POST",
          headers: { "content-type": "application/json", "anthropic-version": "2023-06-01" },
          body: JSON.stringify({ model: "claude-sonnet-4-5-20250929", stream: true, messages: [{ role: "user", content: "fault 429" }] }),
        });
        assert.equal(f429.status, 429);
        assert.equal(f429.headers.get("retry-after"), "3");
        await f429.text();
        assert.equal(upstream.stats.totalRequests, reqsBefore + 1, "429 must never be retried by proxy");
        faultsRun.push("upstream_429_passthrough");

        // Fault 2: 500 upstream error passthrough
        upstream.faultQueue.push({ provider: "openai", status: 500, count: 1 });
        const f500 = await fetch(`${proxyOrigin}/a/${routeToken}/codex/v1/responses`, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ model: "gpt-5.4", stream: true, input: "fault 500" }),
        });
        assert.equal(f500.status, 500);
        await f500.text();
        faultsRun.push("upstream_500_passthrough");

        // Fault 3: Isolated daemon SIGTERM + restart recovery <= 30s + post-restart DM
        if (!skipDaemon) {
          const recStart = Date.now();
          await stopChild(daemon);
          daemon = startIsolatedDaemon(nexusBin, env, path.join(tmpHome, "daemon.log"));
          await waitForDaemonHealthy(daemon, tmpHome, 30_000);
          const recMs = Date.now() - recStart;
          assert.ok(recMs <= 30_000, `daemon recovery exceeded 30s: ${recMs}ms`);
          // Re-register app agents after fresh daemon boot epoch (matching T-1658 live-daemon-restart-recovery).
          const rA2 = await runCmd(
            nexusBin,
            ["register", "--name", "soak-sender", "--kind", "app", "--agent", "other", "--project", "soak", "--client-key", "key-soak-sender", "--json"],
            identityEnv(env, "soak-sender", "key-soak-sender"),
          );
          assert.equal(rA2.code, 0, `re-register sender failed: ${rA2.stderr || rA2.stdout}`);
          const rB2 = await runCmd(
            nexusBin,
            ["register", "--name", "soak-recv", "--kind", "app", "--agent", "other", "--project", "soak", "--client-key", "key-soak-recv", "--json"],
            identityEnv(env, "soak-recv", "key-soak-recv"),
          );
          assert.equal(rB2.code, 0, `re-register receiver failed: ${rB2.stderr || rB2.stdout}`);
          await runBusRoundTrip(nexusBin, env, `${c}-post-restart`);
          faultsRun.push(`daemon_restart_recovery:${recMs}ms`);
        }
      }

      // Hard zero-paid-tokens invariant
      assert.equal(upstream.stats.paidEgressCalls, 0, "soak must never call paid external providers");

      cycleResults.push({
        cycle: c,
        ok: true,
        duration_ms: Date.now() - cStart,
        faults: faultsRun,
      });
    }

    const summary = {
      schemaVersion: 1,
      ok: true,
      ts: new Date().toISOString(),
      cycles_completed: cycleResults.length,
      duration_ms: Date.now() - startedAt,
      paid_egress_calls: upstream.stats.paidEgressCalls,
      total_upstream_requests: upstream.stats.totalRequests,
      faults_injected: upstream.stats.faultsInjected,
      usage_observed_events: events.filter(e => e.kind === "usage_observed").length,
      daemon_tested: !skipDaemon,
      cycles: cycleResults,
    };

    if (writeMetricsDir) {
      fs.mkdirSync(writeMetricsDir, { recursive: true, mode: 0o700 });
      const day = summary.ts.slice(0, 10);
      const outPath = path.join(writeMetricsDir, `zero-credit-soak-${day}.jsonl`);
      const fd = fs.openSync(outPath, fs.constants.O_WRONLY | fs.constants.O_CREAT | fs.constants.O_APPEND | (fs.constants.O_NOFOLLOW || 0), 0o600);
      fs.writeSync(fd, `${JSON.stringify(summary)}\n`);
      fs.closeSync(fd);
    }

    return summary;
  } finally {
    await stopChild(daemon);
    await new Promise(resolve => proxy.close(resolve));
    await upstream.stop();
    fs.rmSync(tmpHome, { recursive: true, force: true });
  }
}

function parseArgs(argv) {
  const opts = { cycles: 2, faultEvery: 2, latencyMs: 5, binary: null, skipDaemon: false, writeMetricsDir: null, json: false };
  for (let i = 0; i < argv.length; i += 1) {
    const a = argv[i];
    if (a === "--cycles" && argv[i + 1]) opts.cycles = Number(argv[++i]);
    else if (a === "--fault-every" && argv[i + 1]) opts.faultEvery = Number(argv[++i]);
    else if (a === "--latency-ms" && argv[i + 1]) opts.latencyMs = Number(argv[++i]);
    else if (a === "--binary" && argv[i + 1]) opts.binary = argv[++i];
    else if (a === "--skip-daemon") opts.skipDaemon = true;
    else if (a === "--write-metrics" && argv[i + 1]) opts.writeMetricsDir = argv[++i];
    else if (a === "--json") opts.json = true;
    else if (a === "--help" || a === "-h") {
      console.log("Usage: nexus-zero-credit-soak.mjs [--cycles 2] [--fault-every 2] [--latency-ms 5] [--binary PATH] [--skip-daemon] [--write-metrics DIR] [--json]");
      process.exit(0);
    }
  }
  return opts;
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const opts = parseArgs(process.argv.slice(2));
  const result = await runZeroCreditSoak(opts);
  if (opts.json) {
    console.log(JSON.stringify(result, null, 2));
  } else {
    console.log(
      `Zero-credit soak PASS: cycles=${result.cycles_completed} usage_observed=${result.usage_observed_events} ` +
      `faults=${result.faults_injected} paid_egress=${result.paid_egress_calls} duration=${result.duration_ms}ms`
    );
  }
}
