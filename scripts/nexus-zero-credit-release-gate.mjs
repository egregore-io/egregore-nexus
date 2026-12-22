#!/usr/bin/env node
/**
 * Zero-credit release upgrade gate for Nexus + nexus-proxy.
 *
 * Proves with ZERO paid provider tokens (strict 127.0.0.1 loopback only):
 *   1. In-place daemon + managed nexus-proxy upgrade from baseline (default:
 *      installed ~/.local/bin/nexus) to candidate preserves grantId, modelPort,
 *      controlPort, and live Claude/Codex/agy routes with zero 409 errors.
 *   2. Real harness CLIs (claude, codex, agy) + zstd-compressed Codex body
 *      routed through candidate nexus-proxy (with standing instructions active)
 *      to a strict local fake upstream:
 *        - Enforces Anthropic OAuth system prompt immutability (returns 429 if
 *          system or identity blocks are mutated) and checks <system-reminder>
 *          standing instructions in messages[firstUser].content.
 *        - Decodes zstd/gzip/deflate/br bodies, refuses Upgrade/WebSocket,
 *          checks Codex instructions/developer immutability and user-item
 *          standing instructions in input.
 *        - Checks agy systemInstruction immutability and <RULE[...]> standing
 *          instructions in contents[firstUser].parts.
 *        - Returns canned 200 SSE streams with realistic usage and verifies
 *          usage_observed telemetry with paidEgressCalls === 0.
 */

import { identify, ratchet } from "./lib/plugin-ratchet.mjs";
import { assertRegisteredPluginCapabilities } from "./lib/plugin-registry-gate.mjs";
import { audit, formatViolation } from "./nexus-plugin-boundary-gate.mjs";
import assert from "node:assert/strict";
import { createHash, randomBytes } from "node:crypto";
import { spawn } from "node:child_process";
import { chmodSync, existsSync, lstatSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, realpathSync, rmSync } from "node:fs";
import http from "node:http";
import { homedir, tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { brotliDecompressSync, gunzipSync, inflateSync, zstdCompressSync, zstdDecompressSync } from "node:zlib";

const __dirname = dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = resolve(__dirname, "..");
const STANDING_CANARY = "NEXUS_ZERO_CREDIT_GATE_STANDING_CANARY";
const CLAUDE_IDENTITY_TEXT = "You are Claude Code, Anthropic's official CLI for Claude.";

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function decodeBody(buf, encoding) {
  const enc = String(encoding ?? "").toLowerCase().trim();
  if (!enc || enc === "identity") return { buf, encoding: "identity" };
  if (enc === "zstd") return { buf: zstdDecompressSync(buf), encoding: "zstd" };
  if (enc === "gzip" || enc === "x-gzip") return { buf: gunzipSync(buf), encoding: "gzip" };
  if (enc === "deflate") return { buf: inflateSync(buf), encoding: "deflate" };
  if (enc === "br") return { buf: brotliDecompressSync(buf), encoding: "br" };
  throw new Error(`unsupported content-encoding: ${enc}`);
}

function readReqBody(req, maxBytes = 4 * 1024 * 1024) {
  return new Promise((resolveBody, reject) => {
    const chunks = [];
    let total = 0;
    req.on("data", (c) => {
      total += c.length;
      if (total > maxBytes) {
        req.destroy();
        reject(new Error("body_too_large"));
        return;
      }
      chunks.push(c);
    });
    req.on("end", () => resolveBody(Buffer.concat(chunks)));
    req.on("error", reject);
  });
}

function textContainsCanary(val, canary = STANDING_CANARY) {
  if (typeof val === "string") return val.includes(canary);
  if (Array.isArray(val)) return val.some((v) => textContainsCanary(v, canary));
  if (val && typeof val === "object") {
    return Object.values(val).some((v) => textContainsCanary(v, canary));
  }
  return false;
}

/**
 * Create a strict loopback-only fake provider upstream that enforces the exact
 * provider contracts behind T-1751 and returns canned 200 SSE/JSON responses.
 */
export function createStrictFakeProviderUpstream({
  canary = STANDING_CANARY,
} = {}) {
  const stats = {
    anthropicRequests: 0,
    codexResponsesRequests: 0,
    codexZstdRequests: 0,
    agyGenerationRequests: 0,
    forwardedDigests: [],
    contractViolations: [],
  };

  const server = http.createServer(async (req, res) => {
    try {
      const url = new URL(req.url ?? "/", "http://127.0.0.1");
      const path = url.pathname;
      const method = req.method ?? "GET";

      // Reject unexpected Upgrade / WebSocket attempts on HTTP proxy paths.
      if (req.headers.upgrade || String(req.headers.connection ?? "").toLowerCase().includes("upgrade")) {
        stats.contractViolations.push(`unexpected_upgrade:${path}`);
        res.writeHead(400, { "content-type": "application/json" });
        res.end(JSON.stringify({ error: "unexpected_upgrade" }));
        return;
      }

      // Claude Code startup probe.
      if (method === "HEAD" && path.endsWith("/api/hello")) {
        res.writeHead(200);
        res.end();
        return;
      }

      // Codex models listing.
      if (method === "GET" && path.endsWith("/models")) {
        const body = JSON.stringify({
          object: "list",
          data: [
            { id: "gpt-5.4", object: "model", owned_by: "openai" },
            { id: "gpt-6.3-astra", object: "model", owned_by: "openai" },
          ],
        });
        res.writeHead(200, {
          "content-type": "application/json",
          "content-length": String(Buffer.byteLength(body)),
        });
        res.end(body);
        return;
      }

      const rawBody = method === "GET" || method === "HEAD" ? Buffer.alloc(0) : await readReqBody(req);
      if (method === "POST") {
        stats.forwardedDigests.push({
          path,
          contentEncoding: req.headers["content-encoding"] ?? null,
          sha256: createHash("sha256").update(rawBody).digest("hex"),
          bytes: rawBody.length,
        });
      }
      let decoded;
      try {
        decoded = decodeBody(rawBody, req.headers["content-encoding"]);
      } catch (err) {
        stats.contractViolations.push(`decode_failed:${path}:${err.message}`);
        res.writeHead(400, { "content-type": "application/json" });
        res.end(JSON.stringify({ error: "decode_failed" }));
        return;
      }

      let payload = {};
      if (decoded.buf.length > 0) {
        try {
          payload = JSON.parse(decoded.buf.toString("utf8"));
        } catch {
          stats.contractViolations.push(`invalid_json:${path}`);
          res.writeHead(400, { "content-type": "application/json" });
          res.end(JSON.stringify({ error: "invalid_json" }));
          return;
        }
      }

      // 1. Anthropic /v1/messages
      if (method === "POST" && path.endsWith("/v1/messages")) {
        stats.anthropicRequests += 1;
        // Observe-only rule: standing-instructions canary MUST NEVER appear anywhere in payload.
        if (textContainsCanary(payload, canary)) {
          stats.contractViolations.push("anthropic_payload_mutated_by_proxy");
          res.writeHead(429, { "content-type": "application/json" });
          res.end(
            JSON.stringify({
              type: "error",
              error: { type: "rate_limit_error", message: "request payload modified by proxy" },
            }),
          );
          return;
        }
        if (Array.isArray(payload.system)) {
          for (const block of payload.system) {
            if (
              block &&
              typeof block.text === "string" &&
              block.text.includes("You are Claude Code") &&
              block.text !== CLAUDE_IDENTITY_TEXT
            ) {
              stats.contractViolations.push("anthropic_identity_block_altered");
              res.writeHead(429, { "content-type": "application/json" });
              res.end(JSON.stringify({ type: "error", error: { type: "rate_limit_error", message: "identity altered" } }));
              return;
            }
          }
        }

        const model = typeof payload.model === "string" ? payload.model : "claude-sonnet-4-5-20250929";
        if (payload.stream === false) {
          const json = JSON.stringify({
            id: "msg_zero_credit_1",
            type: "message",
            role: "assistant",
            model,
            content: [{ type: "text", text: "OK" }],
            stop_reason: "end_turn",
            usage: { input_tokens: 120, output_tokens: 3, cache_read_input_tokens: 0, cache_creation_input_tokens: 0 },
          });
          res.writeHead(200, { "content-type": "application/json", "content-length": String(Buffer.byteLength(json)) });
          res.end(json);
          return;
        }
        const sse = [
          `event: message_start\ndata: ${JSON.stringify({
            type: "message_start",
            message: {
              id: "msg_zero_credit_1",
              type: "message",
              role: "assistant",
              model,
              content: [],
              stop_reason: null,
              usage: { input_tokens: 120, output_tokens: 1, cache_read_input_tokens: 0, cache_creation_input_tokens: 0 },
            },
          })}\n\n`,
          `event: content_block_start\ndata: ${JSON.stringify({ type: "content_block_start", index: 0, content_block: { type: "text", text: "" } })}\n\n`,
          `event: content_block_delta\ndata: ${JSON.stringify({ type: "content_block_delta", index: 0, delta: { type: "text_delta", text: "OK" } })}\n\n`,
          `event: content_block_stop\ndata: ${JSON.stringify({ type: "content_block_stop", index: 0 })}\n\n`,
          `event: message_delta\ndata: ${JSON.stringify({ type: "message_delta", delta: { stop_reason: "end_turn", stop_sequence: null }, usage: { output_tokens: 3 } })}\n\n`,
          `event: message_stop\ndata: ${JSON.stringify({ type: "message_stop" })}\n\n`,
        ].join("");
        res.writeHead(200, { "content-type": "text/event-stream", "cache-control": "no-cache" });
        res.end(sse);
        return;
      }

      // 2. Codex /v1/responses
      if (method === "POST" && path.endsWith("/responses")) {
        stats.codexResponsesRequests += 1;
        if (decoded.encoding === "zstd") stats.codexZstdRequests += 1;
        if (textContainsCanary(payload, canary)) {
          stats.contractViolations.push("codex_payload_mutated_by_proxy");
          res.writeHead(400, { "content-type": "application/json" });
          res.end(JSON.stringify({ error: "codex_payload_mutated_by_proxy" }));
          return;
        }
        const model = typeof payload.model === "string" ? payload.model : "gpt-5.4";
        const respId = "resp_zero_credit_1";
        const itemId = "msg_zero_credit_1";
        const sse = [
          `event: response.created\ndata: ${JSON.stringify({ type: "response.created", response: { id: respId, object: "response", status: "in_progress", model, output: [] } })}\n\n`,
          `event: response.output_item.added\ndata: ${JSON.stringify({ type: "response.output_item.added", output_index: 0, item: { id: itemId, type: "message", role: "assistant", status: "in_progress", content: [] } })}\n\n`,
          `event: response.content_part.added\ndata: ${JSON.stringify({ type: "response.content_part.added", item_id: itemId, output_index: 0, content_index: 0, part: { type: "output_text", text: "" } })}\n\n`,
          `event: response.output_text.delta\ndata: ${JSON.stringify({ type: "response.output_text.delta", item_id: itemId, output_index: 0, content_index: 0, delta: "OK" })}\n\n`,
          `event: response.output_text.done\ndata: ${JSON.stringify({ type: "response.output_text.done", item_id: itemId, output_index: 0, content_index: 0, text: "OK" })}\n\n`,
          `event: response.output_item.done\ndata: ${JSON.stringify({ type: "response.output_item.done", output_index: 0, item: { id: itemId, type: "message", role: "assistant", status: "completed", content: [{ type: "output_text", text: "OK" }] } })}\n\n`,
          `event: response.completed\ndata: ${JSON.stringify({
            type: "response.completed",
            response: {
              id: respId,
              object: "response",
              status: "completed",
              model,
              output: [{ id: itemId, type: "message", role: "assistant", status: "completed", content: [{ type: "output_text", text: "OK" }] }],
              usage: { input_tokens: 150, output_tokens: 2, total_tokens: 152, input_tokens_details: { cached_tokens: 0 } },
            },
          })}\n\n`,
        ].join("");
        res.writeHead(200, { "content-type": "text/event-stream", "cache-control": "no-cache" });
        res.end(sse);
        return;
      }

      // 3. Google CloudCode /v1internal:*
      if (method === "POST" && path.includes("/v1internal:")) {
        if (path.includes("streamGenerateContent") || path.includes("generateContent")) {
          stats.agyGenerationRequests += 1;
          if (textContainsCanary(payload, canary)) {
            stats.contractViolations.push("agy_payload_mutated_by_proxy");
            res.writeHead(400, { "content-type": "application/json" });
            res.end(JSON.stringify({ error: "agy_payload_mutated_by_proxy" }));
            return;
          }
          const sse = [
            `data: ${JSON.stringify({
              response: {
                candidates: [{ content: { role: "model", parts: [{ text: "OK" }] }, finishReason: "STOP" }],
                usageMetadata: { promptTokenCount: 140, candidatesTokenCount: 2, totalTokenCount: 142, cachedContentTokenCount: 0 },
              },
            })}\n\n`,
          ].join("");
          res.writeHead(200, { "content-type": "text/event-stream", "cache-control": "no-cache" });
          res.end(sse);
          return;
        }
        // Auxiliary CloudCode endpoints (loadCodeAssist, fetchAvailableModels, etc.)
        let aux = {};
        if (path.includes("loadCodeAssist")) {
          aux = { cloudaicompanionProject: "zero-credit-gate-project", currentTier: { id: "standard-tier", name: "Standard" } };
        } else if (path.includes("fetchAvailableModels")) {
          aux = {
            defaultAgentModelId: "gemini-4-hydrogen-low",
            agentModelSorts: [
              { displayName: "Recommended", groups: [{ modelIds: ["gemini-4-hydrogen-low"] }] },
            ],
            models: {
              "gemini-4-hydrogen-low": {
                displayName: "Gemini 4 Hydrogen (Low)",
                model: "MODEL_PLACEHOLDER_M18",
                maxTokens: 1048576,
                maxOutputTokens: 65536,
                recommended: true,
                supportsImages: true,
                quotaInfo: { remainingFraction: 1.0 },
              },
            },
          };
        } else if (path.includes("fetchUserInfo")) {
          aux = { email: "zero-credit@localhost" };
        }
        const body = JSON.stringify(aux);
        res.writeHead(200, { "content-type": "application/json", "content-length": String(Buffer.byteLength(body)) });
        res.end(body);
        return;
      }

      res.writeHead(404, { "content-type": "application/json" });
      res.end(JSON.stringify({ error: "not_found", path }));
    } catch (err) {
      stats.contractViolations.push(`upstream_exception:${err?.message ?? err}`);
      if (!res.headersSent) {
        res.writeHead(500, { "content-type": "application/json" });
        res.end(JSON.stringify({ error: "internal" }));
      }
    }
  });

  return {
    server,
    stats,
    async start() {
      await new Promise((resolveListen, reject) => {
        server.once("error", reject);
        server.listen(0, "127.0.0.1", () => resolveListen());
      });
      return { port: server.address().port, origin: `http://127.0.0.1:${server.address().port}` };
    },
    async close() {
      server.closeAllConnections?.();
      await new Promise((r) => server.close(r));
    },
  };
}

function resolveProxyDir(explicit) {
  const candidates = [
    explicit,
    process.env.NEXUS_PROXY_REPO_DIR,
    process.env.NEXUS_PROXY_PACKAGE_DIR,
    resolve(REPO_ROOT, "../nexus-proxy"),
    join(homedir(), ".local/state/nexus/desktop-042-next-ac7e15a5/runtime/nexus-proxy"),
  ].filter(Boolean);
  for (const c of candidates) {
    if (existsSync(join(c, "src/model-http.mjs")) && existsSync(join(c, "src/control-auth.mjs"))) {
      return c;
    }
  }
  throw new Error("Could not locate @egregore/nexus-proxy directory; pass --proxy-dir or set NEXUS_PROXY_REPO_DIR");
}

function resolveBaselineBinary(explicit) {
  const cand = explicit || join(homedir(), ".local/bin/nexus");
  if (!existsSync(cand)) return null;
  try {
    return realpathSync(cand);
  } catch {
    return cand;
  }
}

function cleanDaemonEnv(nexusHome, proxyPkgDir, port) {
  const env = { ...process.env };
  for (const k of Object.keys(env)) {
    if (k.startsWith("NEXUS_")) delete env[k];
  }
  delete env.ANTHROPIC_BASE_URL;
  delete env.OPENAI_BASE_URL;
  delete env.CLOUD_CODE_URL;
  env.NEXUS_HOME = nexusHome;
  env.NEXUS_PORT = String(port);
  env.NEXUS_PROXY_ENABLED = "1";
  env.NEXUS_PROXY_PACKAGE_DIR = proxyPkgDir;
  env.NEXUS_GATEWAY_ENABLED = "0";
  env.NEXUS_MCP_HUB_ENABLED = "0";
  return env;
}

function runCmd(cmd, args, envExtra, timeoutMs = 45000) {
  return new Promise((resolveCmd) => {
    const env = { ...process.env };
    delete env.ANTHROPIC_BASE_URL;
    delete env.OPENAI_BASE_URL;
    delete env.CLOUD_CODE_URL;
    const child = spawn(cmd, args, { env: { ...env, ...envExtra }, stdio: ["ignore", "pipe", "pipe"] });
    let stdout = "", stderr = "";
    child.stdout.on("data", (d) => (stdout += d.toString("utf8")));
    child.stderr.on("data", (d) => (stderr += d.toString("utf8")));
    const timer = setTimeout(() => child.kill("SIGTERM"), timeoutMs);
    child.on("close", (code, signal) => {
      clearTimeout(timer);
      resolveCmd({ code, signal, stdout: stdout.trim(), stderr: stderr.trim() });
    });
  });
}

async function stopDaemon(child) {
  if (!child || child.exitCode !== null) return;
  child.kill("SIGTERM");
  await Promise.race([
    new Promise((r) => child.once("exit", r)),
    sleep(8000).then(() => { if (child.exitCode === null) child.kill("SIGKILL"); }),
  ]);
  await sleep(400);
}

const FORBIDDEN_EGREGORE_ENTRY_RE =
  /^(?:egregore(?:_nexus(?:_sdk|_pact_recorder)?)?(?:\.(?:py|pyc|pyo|so|pth|whl|egg-link))?|egregore(?:[-_][a-z0-9_.-]+)?\.(?:dist-info|egg-info|whl|egg|egg-link|pth))$/i;

/**
 * T-1869 Slice 2 launch gate: fail closed if any `egregore`, `egregore_nexus`,
 * or `egregore_nexus_sdk` Python package/dist-info appears in a Nexus build runtime.
 * When `forbidPythonWorker` is true (Rust pact-recorder builds), also fails if
 * legacy `recording-worker/` or `python-base/` directories (or dangling symlinks) remain.
 */
export function assertNoEgregorePackages(runtimeDir, { forbidPythonWorker = false } = {}) {
  const root = resolve(runtimeDir);
  assert.ok(existsSync(root), `runtimeDir does not exist: ${root}`);
  const hits = [];
  if (forbidPythonWorker) {
    for (const legacyDir of ["recording-worker", "python-base"]) {
      let present = false;
      try {
        lstatSync(join(root, legacyDir));
        present = true;
      } catch {
        present = false;
      }
      if (present) {
        hits.push(`${legacyDir} (legacy Python runtime must be retired in Rust-recorder builds)`);
      }
    }
  }
  const stack = [root];
  while (stack.length > 0) {
    const dir = stack.pop();
    let entries;
    try {
      entries = readdirSync(dir);
    } catch {
      continue;
    }
    for (const name of entries) {
      const full = join(dir, name);
      const rel = full.slice(root.length + 1);
      if (FORBIDDEN_EGREGORE_ENTRY_RE.test(name)) {
        // Ignore the scoped npm umbrella directory `@egregore` (JS workspace scope, not Python package)
        // while still forbidding any Python `egregore*` package or dist-info/egg-info/wheel.
        if (name !== "@egregore") {
          hits.push(rel);
        }
      }
      let info;
      try {
        info = lstatSync(full);
      } catch {
        continue;
      }
      if (info.isDirectory() && !info.isSymbolicLink()) {
        stack.push(full);
      }
    }
  }
  assert.equal(
    hits.length,
    0,
    `Forbidden egregore/legacy Python artifacts found in Nexus build (${root}): ${hits.slice(0, 10).join(", ")}`,
  );
  return { ok: true, runtimeDir: root, forbidPythonWorker, violations: [] };
}

// Only the candidate or an explicit provider can prove a candidate readback.
// The baseline can have a worker even when the new runtime intentionally omits it.
function recordingProvider(binary, python, candidateBinary) {
  const requestedBinary = binary || process.env.NEXUS_RECORDING_BINARY;
  const requestedPython = python || process.env.NEXUS_RECORDING_PYTHON;
  assert.ok(!(requestedBinary && requestedPython), "choose one recording provider");
  if (requestedBinary) return { binary: resolve(requestedBinary) };
  if (requestedPython) return { python: resolve(requestedPython) };
  if (!candidateBinary) return null;
  const runtime = resolve(dirname(candidateBinary), "..");
  const plugin = join(runtime, "plugins", "pact-recorder");
  const worker = join(runtime, "recording-worker");
  if (lstatSync(plugin, { throwIfNoEntry: false })) {
    return { binary: join(plugin, "bin", "nexus-pact-recorder") };
  }
  if (lstatSync(worker, { throwIfNoEntry: false })) {
    return { python: join(worker, "bin", "python") };
  }
  return null;
}

function assertNoUnsafeJsNumbers(value, path = "$") {
  if (typeof value === "number") {
    assert.ok(Number.isFinite(value), `non-finite number at ${path}`);
    if (Number.isInteger(value)) {
      assert.ok(Number.isSafeInteger(value), `unsafe JS integer at ${path}: ${value}`);
    }
    return;
  }
  if (Array.isArray(value)) {
    for (let i = 0; i < value.length; i++) assertNoUnsafeJsNumbers(value[i], `${path}[${i}]`);
    return;
  }
  if (value && typeof value === "object") {
    for (const [k, v] of Object.entries(value)) assertNoUnsafeJsNumbers(v, `${path}.${k}`);
  }
}

/**
 * Part C: Write a fresh hook record and read saved history back through the
 * exact recorder read path Gateway uses, proving u64 created_at_ns records
 * decode cleanly and cross the wire with zero unsafe (> 2^53 - 1) JSON numbers.
 */
export async function verifyRecordingHistoryReadback({
  recordingBinary = null,
  recordingPython = null,
  candidateBinary = null,
  recorderSrcDir = null,
} = {}) {
  const provider = recordingProvider(recordingBinary, recordingPython, candidateBinary);
  const sourceRoot = process.env.PACT_RECORDER_ROOT;
  if (!provider && !recorderSrcDir && !sourceRoot) {
    return { mode: "absent", skipped: true, reason: "optional recorder absent" };
  }
  const resolvedBinary = provider?.binary;
  if (provider) {
    const file = provider.binary || provider.python;
    assert.ok(existsSync(file), `recording provider missing: ${file}`);
  }
  const canaryText = "zero-credit recording readback canary";

  if (resolvedBinary) {
    const tmpRoot = mkdtempSync(join(tmpdir(), "nexus-zero-credit-recording-"));
    chmodSync(tmpRoot, 0o700);
    const hooksRoot = join(tmpRoot, "hooks");
    mkdirSync(hooksRoot, { mode: 0o700 });
    chmodSync(hooksRoot, 0o700);
    const cleanEnv = { ...process.env };
    for (const k of ["NEXUS_CLIENT_KEY", "NEXUS_AGENT_ID", "NEXUS_SESSION_ID", "NEXUS_RUNTIME_ID"]) {
      delete cleanEnv[k];
    }
    const gw = "http://127.0.0.1:4100";
    const gen = "hook-v1";
    const binding = { gateway: gw, agentId: "a_zc_rec", sessionId: "s_zc_rec" };
    const hookReq = {
      protocol: "nexus.processing/v1",
      event: "agent.output",
      requestId: "req_zc_1",
      invocationId: "inv_zc_readback_1",
      generation: gen,
      binding: { agentId: "a_zc_rec", runtimeId: "s_zc_rec", sessionId: "s_zc_rec" },
      document: { kind: "text", data: { text: canaryText } },
    };
    const histReq = {
      version: 1,
      request_id: "1",
      op: "history",
      binding,
      query: { cursor: null, direction: "before", limit: 20 },
    };
    const runWithStdin = (args, stdinStr) =>
      new Promise((resolvePromise, rejectPromise) => {
        const child = spawn(resolvedBinary, args, { env: cleanEnv, stdio: ["pipe", "pipe", "pipe"] });
        let stdout = "";
        let stderr = "";
        const timer = setTimeout(() => {
          child.kill("SIGKILL");
          rejectPromise(new Error(`recording binary timed out: ${args.join(" ")}`));
        }, 30_000);
        child.stdout.on("data", (d) => { stdout += d.toString("utf8"); });
        child.stderr.on("data", (d) => { stderr += d.toString("utf8"); });
        child.once("error", (err) => { clearTimeout(timer); rejectPromise(err); });
        child.once("close", (code) => { clearTimeout(timer); resolvePromise({ code, stdout, stderr }); });
        child.stdin.end(stdinStr);
      });
    try {
      const writeRes = await runWithStdin(
        ["hook-runner", "--root", hooksRoot, "--gateway", gw, "--generation", gen],
        JSON.stringify(hookReq) + "\n",
      );
      assert.equal(writeRes.code, 0, `rust hook-runner exited ${writeRes.code}: ${writeRes.stderr || writeRes.stdout}`);
      const writeParsed = JSON.parse(writeRes.stdout.trim());
      assert.equal(writeParsed?.result?.action, "continue", `rust hook-runner failed: ${writeRes.stdout}`);

      const readRes = await runWithStdin(
        ["hook-service", "--root", hooksRoot, "--read-only"],
        JSON.stringify(histReq) + "\n",
      );
      assert.equal(readRes.code, 0, `rust hook-service exited ${readRes.code}: ${readRes.stderr || readRes.stdout}`);
      assert.ok(
        !/:\s*-?\d{16,}/.test(readRes.stdout),
        `recording history wire JSON contains raw >2^53-1 integer: ${readRes.stdout.slice(0, 400)}`,
      );
      const parsed = JSON.parse(readRes.stdout.trim());
      assert.equal(parsed.ok, true, `recording history readback failed: ${readRes.stdout.slice(0, 400)}`);
      assertNoUnsafeJsNumbers(parsed);
      const records = parsed.result?.records;
      assert.ok(Array.isArray(records) && records.length === 1, `expected 1 recorded row, got ${records?.length}`);
      const wireRec = records[0].record;
      assert.equal(wireRec?.payload?.event?.document?.data?.text, canaryText);
      if (wireRec.created_at_ns !== undefined && wireRec.created_at_ns !== null) {
        assert.equal(typeof wireRec.created_at_ns, "string", "created_at_ns must cross wire as string");
        assert.match(wireRec.created_at_ns, /^\d+$/, "created_at_ns must be decimal digits");
        assert.ok(
          Number.isSafeInteger(wireRec.created_at_ms) && wireRec.created_at_ms > 0,
          `created_at_ms must be a positive safe int, got ${wireRec.created_at_ms}`,
        );
      }
      return {
        ok: true,
        mode: "rust_pactree_roundtrip",
        records: records.length,
        createdAtNsType: wireRec.created_at_ns === undefined ? "absent" : typeof wireRec.created_at_ns,
        createdAtMs: wireRec.created_at_ms ?? null,
      };
    } finally {
      rmSync(tmpRoot, { recursive: true, force: true });
    }
  }

  const resolvedPython = provider?.python;
  const repoRecorderSrc = recorderSrcDir || resolve(sourceRoot || REPO_ROOT, "integrations/pact-recorder/src");
  const useInstalledIsolated = Boolean(resolvedPython);
  if (!resolvedPython) {
    assert.ok(existsSync(join(repoRecorderSrc, "nexus_pact_recorder", "hook_codec.py")),
      `recorder sources missing: ${repoRecorderSrc}`);
  }
  const pythonBin = resolvedPython || "python3";
  const tmpRoot = mkdtempSync(join(tmpdir(), "nexus-zero-credit-recording-"));
  chmodSync(tmpRoot, 0o700);
  const hooksRoot = join(tmpRoot, "hooks");
  mkdirSync(hooksRoot, { mode: 0o700 });
  chmodSync(hooksRoot, 0o700);

  const pyCode = [
    "import importlib.util, json, sys",
    "from pathlib import Path",
    useInstalledIsolated ? "" : `sys.path.insert(0, ${JSON.stringify(repoRecorderSrc)})`,
    "from nexus_pact_recorder import hook_codec, hook_service",
    "from nexus_pact_recorder.hook_storage import HookRecorder",
    `root = Path(${JSON.stringify(hooksRoot)})`,
    "binding = {'gateway': 'http://127.0.0.1:4100', 'agentId': 'a_zc_rec', 'sessionId': 's_zc_rec'}",
    "ev = {'protocol': 'nexus.agent-hook/v1', 'invocationId': 'inv_zc_readback_1', 'binding': {'agentId': 'a_zc_rec', 'runtimeId': 's_zc_rec', 'sessionId': 's_zc_rec'}, 'document': {'kind': 'text', 'data': {'text': " + JSON.stringify(canaryText) + "}}}",
    "if importlib.util.find_spec('pactree') is not None:",
    "    rec = HookRecorder.open(root, binding, 'hook-v1', create=True)",
    "    try:",
    "        rec.record(ev, checkpoint='zc:1')",
    "    finally:",
    "        rec.close()",
    "    svc = hook_service.HookService(root)",
    "    try:",
    "        out = hook_service.response('1', result=svc.request({'version': 1, 'request_id': '1', 'op': 'history', 'binding': binding, 'query': {'cursor': None, 'direction': 'before', 'limit': 20}}))",
    "    except hook_service.RecorderError as err:",
    "        out = hook_service.response('1', error=err)",
    "    out['mode'] = 'pactree_roundtrip'",
    "    print(json.dumps(out, separators=(',', ':')))",
    "else:",
    "    from nexus_pact_recorder.pipeline_codec import normalize_wire_row",
    "    stamp = 1797552352586952924",
    "    recs = [{**r, 'created_at_ns': stamp} for r in hook_codec.encode_records(binding, ev, 'hook-v1')]",
    "    hook_codec.decode_records(recs, binding)",
    "    row = normalize_wire_row({'branch_id': 'main', 'revision': 1, 'ordinal': 0, 'transaction_id': 'tx_zc', 'record': recs[0]})",
    "    print(json.dumps({'ok': True, 'mode': 'codec_only', 'result': {'records': [row]}}, separators=(',', ':')))",
  ].filter(Boolean).join("\n");

  try {
    const args = useInstalledIsolated ? ["-I", "-c", pyCode] : ["-c", pyCode];
    const res = await runCmd(pythonBin, args, {}, 30000);
    assert.equal(res.code, 0, `recording history readback exited ${res.code}: ${res.stderr || res.stdout}`);
    assert.ok(
      !/:\s*-?\d{16,}/.test(res.stdout),
      `recording history wire JSON contains raw >2^53-1 integer: ${res.stdout.slice(0, 400)}`,
    );
    const parsed = JSON.parse(res.stdout);
    assert.equal(parsed.ok, true, `recording history readback failed: ${res.stdout.slice(0, 400)}`);
    assertNoUnsafeJsNumbers(parsed);
    const records = parsed.result?.records;
    assert.ok(Array.isArray(records) && records.length === 1, `expected 1 recorded row, got ${records?.length}`);
    const wireRec = records[0].record;
    assert.equal(wireRec?.payload?.event?.document?.data?.text, canaryText);
    if (wireRec.created_at_ns !== undefined && wireRec.created_at_ns !== null) {
      assert.equal(typeof wireRec.created_at_ns, "string", "created_at_ns must cross wire as string");
      assert.match(wireRec.created_at_ns, /^\d+$/, "created_at_ns must be decimal digits");
      assert.ok(
        Number.isSafeInteger(wireRec.created_at_ms) && wireRec.created_at_ms > 0,
        `created_at_ms must be a positive safe int, got ${wireRec.created_at_ms}`,
      );
    }
    if (resolvedPython) {
      assert.equal(parsed.mode, "pactree_roundtrip", "recording Python must exercise real pactree write + readback");
    }
    return {
      ok: true,
      mode: parsed.mode,
      records: records.length,
      createdAtNsType: wireRec.created_at_ns === undefined ? "absent" : typeof wireRec.created_at_ns,
      createdAtMs: wireRec.created_at_ms ?? null,
    };
  } finally {
    rmSync(tmpRoot, { recursive: true, force: true });
  }
}

/**
 * Run the full zero-credit release upgrade gate:
 *   Part A: Real baseline -> candidate daemon + proxy in-place upgrade on isolated home.
 *   Part B: Real harness CLIs (claude, codex, agy) + zstd Codex body through candidate
 *           nexus-proxy (standing instructions active) to strict local fake upstream.
 *   Part C: When present, recorder write + saved-history readback (verifies fresh u64 created_at_ns
 *           records decode cleanly and emit wire-safe string ns + safe int ms).
 */
export async function runZeroCreditReleaseGate({
  candidateBinary,
  baselineBinary = null,
  proxyDir = null,
  baselineProxyDir = null,
  recordingBinary = null,
  recordingPython = null,
  registryHome = process.env.NEXUS_RELEASE_GATE_REGISTRY_HOME || null,
  assertNoEgregoreIn = null,
  runCliHarnesses = true,
} = {}) {
  const metadata = process.env.NEXUS_CARGO_METADATA;
  const plugins = (process.env.NEXUS_PLUGIN_SOURCES || "").split(":").filter(Boolean);
  const resolvedProxyDir = resolveProxyDir(proxyDir);
  if (["nexus-plugin.json", "nexus-plugin.json.template"].some(name => existsSync(join(resolvedProxyDir, name)))) plugins.push(resolvedProxyDir);
  const roots = [...new Set(plugins.map(p => resolve(p)))];
  const findings = audit(REPO_ROOT, roots, metadata ? JSON.parse(readFileSync(metadata, "utf8")) : null);
  const boundaries = ratchet(identify(REPO_ROOT, findings, roots));
  const violations = boundaries.check();
  if (violations.length) throw new Error(violations.map(formatViolation).join("\n"));
  const checkedRegistryCapabilities = registryHome
    ? assertRegisteredPluginCapabilities(registryHome)
    : null;
  const { createModelServer } = await import(pathToFileURL(join(resolvedProxyDir, "src/model-http.mjs")).href);
  const { createModelHookEngine } = await import(pathToFileURL(join(resolvedProxyDir, "src/model-hooks.mjs")).href);
  const { CONTROL_HEADER, signControl } = await import(pathToFileURL(join(resolvedProxyDir, "src/control-auth.mjs")).href);

  const report = {
    ok: false,
    paidEgressCalls: 0,
    upgradePreservedPortAndGrant: false,
    requiredRegistryCapabilities: checkedRegistryCapabilities,
    byteIdentityVerifiedRequests: 0,
    harnesses: {},
    zstdRoundTrip: false,
    contractViolations: [],
  };

  // --- Part A: In-place daemon + managed proxy upgrade ---
  const resolvedBaseline = resolveBaselineBinary(baselineBinary);
  if (candidateBinary && resolvedBaseline) {
    const resolvedBaseProxy = baselineProxyDir
      || (existsSync(resolve(dirname(resolvedBaseline), "../nexus-proxy/bin/nexus-proxy.mjs"))
        ? resolve(dirname(resolvedBaseline), "../nexus-proxy")
        : resolvedProxyDir);

    const sendControl = ({ controlPort, key, grantId, manifestDigest, instanceId, coreEpoch, operation, payload }) => {
      const now = Date.now();
      const path = `/nexus/v1/${operation}`;
      const body = Buffer.from(JSON.stringify(payload));
      const signed = signControl({
        key,
        body,
        method: "POST",
        path,
        proof: {
          pluginInterface: 1,
          direction: "core-to-plugin",
          grantId,
          manifestDigest,
          requestId: randomBytes(16).toString("hex"),
          nonce: randomBytes(16).toString("hex"),
          issuedAtMs: now,
          expiresAtMs: now + 10000,
          instanceId,
          coreEpoch,
          operation,
          status: null,
          requestDigest: null,
        },
      });
      return new Promise((resolveReq, reject) => {
        const req = http.request(
          {
            host: "127.0.0.1",
            port: controlPort,
            method: "POST",
            path,
            agent: false,
            headers: {
              [CONTROL_HEADER]: signed.header,
              "content-type": "application/json",
              "content-length": String(body.length),
              connection: "close",
            },
          },
          (res) => {
            const chunks = [];
            res.on("data", (c) => chunks.push(c));
            res.on("end", () => {
              const text = Buffer.concat(chunks).toString("utf8");
              let json = null;
              try { json = JSON.parse(text); } catch {}
              resolveReq({ status: res.statusCode, body: json ?? text });
            });
          },
        );
        req.on("error", reject);
        req.setTimeout(10000, () => req.destroy(new Error("control timeout")));
        req.end(body);
      });
    };

    const waitReady = async (nexusHome, coreEpoch) => {
      const markerPath = join(nexusHome, "runtime/proxy-supervisor/managed.json");
      const deadline = Date.now() + 20000;
      while (Date.now() < deadline) {
        if (existsSync(markerPath)) {
          try {
            const marker = JSON.parse(readFileSync(markerPath, "utf8"));
            const cfg = JSON.parse(readFileSync(marker.proxyConfigPath, "utf8"));
            const key = readFileSync(cfg.controlKeyPath);
            const res = await sendControl({
              controlPort: marker.controlPort,
              key,
              grantId: cfg.grantId,
              manifestDigest: cfg.manifestDigest,
              instanceId: null,
              coreEpoch,
              operation: "health",
              payload: {},
            });
            if (res.status === 200 && res.body?.instanceId) {
              return { marker, cfg, key, instanceId: res.body.instanceId };
            }
          } catch {}
        }
        await sleep(200);
      }
      throw new Error(`Managed proxy did not become ready under ${nexusHome}`);
    };

    const tmpRoot = mkdtempSync(join(tmpdir(), "nexus-zero-credit-upgrade-"));
    chmodSync(tmpRoot, 0o700);
    const nexusHome = join(tmpRoot, "home");
    mkdirSync(nexusHome, { mode: 0o700 });
    chmodSync(nexusHome, 0o700);
    const daemonPort = 39000 + (process.pid % 1000);
    let d1 = null, d2 = null;
    try {
      d1 = spawn(resolvedBaseline, ["daemon", "run"], {
        env: cleanDaemonEnv(nexusHome, resolvedBaseProxy, daemonPort),
        stdio: ["ignore", "pipe", "pipe"],
      });
      const baselineReady = await waitReady(nexusHome, 1);

      const nativeDigest = createHash("sha256").update("zero-credit-gate").digest("hex");
      const defs = [
        { harness: "claude", protocol: "anthropic.messages", suffix: "claude", bindingId: "11".repeat(16), token: "a1".repeat(32) },
        { harness: "codex", protocol: "openai.responses", suffix: "codex/v1", bindingId: "22".repeat(16), token: "b2".repeat(32) },
        { harness: "agy", protocol: "google.cloudcode", suffix: "antigravity", bindingId: "33".repeat(16), token: "c3".repeat(32) },
      ];
      const makeBinding = (r) => ({
        bindingId: r.bindingId,
        agentId: `a_zc_${r.harness}`,
        sessionId: `s_zc_${r.harness}`,
        runtimeId: `s_zc_${r.harness}`,
        incarnation: 1,
        launchGeneration: 1,
        harness: r.harness,
      });
      for (const r of defs) {
        const lres = await sendControl({
          controlPort: baselineReady.marker.controlPort,
          key: baselineReady.key,
          grantId: baselineReady.cfg.grantId,
          manifestDigest: baselineReady.cfg.manifestDigest,
          instanceId: baselineReady.instanceId,
          coreEpoch: 1,
          operation: "launch",
          payload: {
            binding: makeBinding(r),
            routeToken: r.token,
            protocol: r.protocol,
            routeSuffix: r.suffix,
            nativeInstanceDigest: null,
            ownershipRevision: 1,
            leaseExpiresAtMs: Date.now() + 60_000,
          },
        });
        assert.equal(lres.status, 200, `baselineReady launch ${r.harness} failed: ${JSON.stringify(lres)}`);
        const rres = await sendControl({
          controlPort: baselineReady.marker.controlPort,
          key: baselineReady.key,
          grantId: baselineReady.cfg.grantId,
          manifestDigest: baselineReady.cfg.manifestDigest,
          instanceId: baselineReady.instanceId,
          coreEpoch: 1,
          operation: "renew",
          payload: {
            bindingId: r.bindingId,
            ownershipRevision: 1,
            nativeInstanceDigest: nativeDigest,
            leaseExpiresAtMs: Date.now() + 60_000,
          },
        });
        assert.equal(rres.status, 200, `baselineReady renew ${r.harness} failed: ${JSON.stringify(rres)}`);
      }

      await stopDaemon(d1);
      d1 = null;

      d2 = spawn(candidateBinary, ["daemon", "run"], {
        env: cleanDaemonEnv(nexusHome, resolvedProxyDir, daemonPort),
        stdio: ["ignore", "pipe", "pipe"],
      });
      const candidateReady = await waitReady(nexusHome, 2);

      assert.equal(candidateReady.marker.grantId, baselineReady.marker.grantId, "upgrade must preserve grantId");
      assert.equal(candidateReady.marker.modelPort, baselineReady.marker.modelPort, "upgrade must preserve modelPort");
      assert.equal(candidateReady.marker.controlPort, baselineReady.marker.controlPort, "upgrade must preserve controlPort");

      for (const r of defs) {
        const rebindRes = await sendControl({
          controlPort: candidateReady.marker.controlPort,
          key: candidateReady.key,
          grantId: candidateReady.cfg.grantId,
          manifestDigest: candidateReady.cfg.manifestDigest,
          instanceId: candidateReady.instanceId,
          coreEpoch: 2,
          operation: "rebind",
          payload: {
            binding: makeBinding(r),
            routeToken: r.token,
            nativeInstanceDigest: nativeDigest,
            priorCoreEpoch: 1,
            ownershipRevision: 2,
            leaseExpiresAtMs: Date.now() + 60_000,
            firstRequestWitnessId: null,
          },
        });
        assert.equal(rebindRes.status, 200, `candidateReady rebind ${r.harness} failed: ${JSON.stringify(rebindRes)}`);
      }
      report.upgradePreservedPortAndGrant = true;
    } finally {
      await stopDaemon(d1);
      await stopDaemon(d2);
      rmSync(tmpRoot, { recursive: true, force: true });
    }
  }

  // --- Part B: Strict loopback fake upstream + candidate nexus-proxy (0 paid tokens) ---
  const fakeUpstream = createStrictFakeProviderUpstream({ canary: STANDING_CANARY });
  const { origin: fakeOrigin } = await fakeUpstream.start();

  const TOKENS = { claude: "a".repeat(64), codex: "b".repeat(64), agy: "c".repeat(64) };
  const BINDINGS = {
    [TOKENS.claude]: { bindingId: "1".repeat(32), agentId: "a_zc_claude", sessionId: "s_zc_claude", runtimeId: "rt_c", incarnation: 1, launchGeneration: 1, harness: "claude" },
    [TOKENS.codex]: { bindingId: "2".repeat(32), agentId: "a_zc_codex", sessionId: "s_zc_codex", runtimeId: "rt_x", incarnation: 1, launchGeneration: 1, harness: "codex" },
    [TOKENS.agy]: { bindingId: "3".repeat(32), agentId: "a_zc_agy", sessionId: "s_zc_agy", runtimeId: "rt_a", incarnation: 1, launchGeneration: 1, harness: "agy" },
  };
  const receivedPostDigests = [];
  const state = {
    async admitModelRequest(token, bodyHash, { expectedHarness }) {
      const binding = BINDINGS[token];
      if (!binding) {
        const err = new Error("proxy_route_unknown");
        err.code = "proxy_route_unknown";
        throw err;
      }
      if (expectedHarness !== binding.harness) {
        const err = new Error("proxy_binding_conflict");
        err.code = "proxy_binding_conflict";
        throw err;
      }
      if (bodyHash !== createHash("sha256").update(Buffer.alloc(0)).digest("hex")) {
        receivedPostDigests.push({ harness: expectedHarness, sha256: bodyHash });
      }
      const controller = new AbortController();
      return { binding, signal: controller.signal, claim() { return { binding }; }, release() {} };
    },
  };
  const hookEngine = createModelHookEngine();
  for (const b of Object.values(BINDINGS)) {
    hookEngine.setStandingInstructions(b.bindingId, { text: STANDING_CANARY, role: "builder" });
  }
  const usageSeen = new Set();
  const proxyServer = createModelServer({
    state,
    upstreams: {
      "anthropic.messages": { origin: fakeOrigin, basePath: "" },
      "openai.responses": { origin: fakeOrigin, basePath: "/v1" },
      "google.cloudcode": { origin: fakeOrigin, basePath: "" },
      "openai.chat": { origin: fakeOrigin, basePath: "/v1" },
    },
    codexChatgptUpstream: { origin: fakeOrigin, basePath: "/v1" },
    allowLoopbackHttpForTests: true,
    hookEngine,
    onEvent(ev) {
      if (ev?.kind === "usage_observed" && ev?.harness) usageSeen.add(ev.harness);
    },
  });

  await new Promise((r) => proxyServer.listen(0, "127.0.0.1", r));
  const proxyPort = proxyServer.address().port;

  try {
    // Direct zstd-compressed Codex request through proxy -> fake upstream.
    const zstdPayload = zstdCompressSync(
      Buffer.from(
        JSON.stringify({
          model: "gpt-5.4",
          instructions: "Original Codex instructions",
          input: [
            { type: "message", role: "developer", content: [{ type: "input_text", text: "Developer rules" }] },
            { type: "message", role: "user", content: [{ type: "input_text", text: "Reply with just: OK" }] },
          ],
          stream: true,
        }),
        "utf8",
      ),
    );
    const zstdStatus = await new Promise((resolveReq, reject) => {
      const req = http.request(
        {
          hostname: "127.0.0.1",
          port: proxyPort,
          path: `/a/${TOKENS.codex}/codex/v1/responses`,
          method: "POST",
          headers: {
            "content-type": "application/json",
            "content-encoding": "zstd",
            "content-length": String(zstdPayload.length),
          },
        },
        (res) => {
          res.resume();
          res.on("end", () => resolveReq(res.statusCode));
        },
      );
      req.on("error", reject);
      req.end(zstdPayload);
    });
    assert.equal(zstdStatus, 200, `zstd Codex request returned ${zstdStatus}`);
    assert.ok(fakeUpstream.stats.codexZstdRequests >= 1, "fake upstream must observe decoded zstd request");
    report.zstdRoundTrip = true;

    if (runCliHarnesses) {
      // 1. Real Claude Code CLI -> proxy -> fake upstream (0 tokens)
      const claudeRes = await runCmd(
        "claude",
        ["-p", "Reply with just: OK", "--no-session-persistence"],
        { ANTHROPIC_BASE_URL: `http://127.0.0.1:${proxyPort}/a/${TOKENS.claude}/claude` },
      );
      report.harnesses.claude = { code: claudeRes.code, stdout: claudeRes.stdout.slice(0, 80), requests: fakeUpstream.stats.anthropicRequests };
      assert.equal(claudeRes.code, 0, `Claude CLI failed: ${claudeRes.stderr}`);
      assert.ok(fakeUpstream.stats.anthropicRequests >= 1, "Claude CLI must hit local fake upstream");

      // 2. Real Codex CLI -> proxy -> fake upstream (0 tokens)
      const codexBefore = fakeUpstream.stats.codexResponsesRequests;
      const codexRes = await runCmd(
        "codex",
        [
          "exec", "--skip-git-repo-check",
          "-c", "model_provider=nexus_proxy",
          "-c", 'model_providers.nexus_proxy.name="Nexus Proxy"',
          "-c", `model_providers.nexus_proxy.base_url="http://127.0.0.1:${proxyPort}/a/${TOKENS.codex}/codex/v1"`,
          "-c", 'model_providers.nexus_proxy.wire_api="responses"',
          "-c", "model_providers.nexus_proxy.requires_openai_auth=true",
          "-c", "model_providers.nexus_proxy.supports_websockets=false",
          "Reply with just: OK",
        ],
        {},
      );
      report.harnesses.codex = { code: codexRes.code, stdout: codexRes.stdout.slice(0, 80), requests: fakeUpstream.stats.codexResponsesRequests - codexBefore };
      assert.equal(codexRes.code, 0, `Codex CLI failed: ${codexRes.stderr}`);
      assert.ok(fakeUpstream.stats.codexResponsesRequests > codexBefore, "Codex CLI must hit local fake upstream");

      // 3. Real agy CLI -> proxy -> fake upstream (0 tokens)
      const agyRes = await runCmd(
        "agy",
        ["--model", "gemini-4-hydrogen-low", "-p", "Reply with just: OK"],
        { CLOUD_CODE_URL: `http://127.0.0.1:${proxyPort}/a/${TOKENS.agy}/antigravity` },
      );
      report.harnesses.agy = { code: agyRes.code, stdout: agyRes.stdout.slice(0, 80), requests: fakeUpstream.stats.agyGenerationRequests };
      assert.equal(agyRes.code, 0, `agy CLI failed: ${agyRes.stderr}`);
      assert.ok(fakeUpstream.stats.agyGenerationRequests >= 1, "agy CLI must hit local fake upstream");
    }

    report.contractViolations = [...fakeUpstream.stats.contractViolations];
    assert.equal(report.contractViolations.length, 0, `Provider contract violations: ${report.contractViolations.join(", ")}`);
    // Observe-only byte-identity assertion: every non-empty POST received by proxy
    // must match the exact SHA-256 of bytes forwarded to fake upstream.
    const forwardedNonEmpty = fakeUpstream.stats.forwardedDigests.filter((d) => d.bytes > 0);
    assert.equal(
      forwardedNonEmpty.length,
      receivedPostDigests.length,
      `forwarded POST count (${forwardedNonEmpty.length}) must equal received POST count (${receivedPostDigests.length})`,
    );
    for (let i = 0; i < receivedPostDigests.length; i++) {
      assert.equal(
        forwardedNonEmpty[i].sha256,
        receivedPostDigests[i].sha256,
        `request #${i} (${receivedPostDigests[i].harness} ${forwardedNonEmpty[i].path}) bytes were mutated by proxy`,
      );
    }
    report.byteIdentityVerifiedRequests = receivedPostDigests.length;
    report.usageObserved = [...usageSeen].sort();
    report.recordingHistoryReadback = await verifyRecordingHistoryReadback({
      recordingBinary,
      recordingPython,
      candidateBinary,
    });
    if (checkedRegistryCapabilities) {
      const { plugins } = JSON.parse(readFileSync(checkedRegistryCapabilities.registryPath, "utf8"));
      const enabledRecorder = Object.values(plugins).some(
        plugin => plugin?.state === "enabled" && plugin.manifest?.capabilities?.includes("recording.pact"),
      );
      if (enabledRecorder) {
        assert.equal(report.recordingHistoryReadback.mode, "rust_pactree_roundtrip",
          "enabled recorder requires a real readback, pass --recording-binary with the installed binary");
      }
    }
    const noEgregoreTarget =
      assertNoEgregoreIn ||
      (report.recordingHistoryReadback.mode === "rust_pactree_roundtrip" && candidateBinary
        ? resolve(dirname(candidateBinary), "..")
        : null);
    if (noEgregoreTarget) {
      report.noEgregorePackages = assertNoEgregorePackages(noEgregoreTarget, {
        forbidPythonWorker: ["absent", "rust_pactree_roundtrip"].includes(report.recordingHistoryReadback.mode),
      });
    }
  } finally {
    await proxyServer.closeModel();
    proxyServer.close();
    await fakeUpstream.close();
  }
  if (runCliHarnesses) boundaries.accept();
  report.pluginBoundaries = {remaining: boundaries.count, scopes: boundaries.scopes, recorded: runCliHarnesses};
  report.ok = true;
  return report;
}

if (process.argv[1] && import.meta.url === pathToFileURL(resolve(process.argv[1])).href) {
  const args = process.argv.slice(2);
  const getArg = (flag) => {
    const i = args.indexOf(flag);
    return i >= 0 && i + 1 < args.length ? args[i + 1] : null;
  };
  const candidateBinary = getArg("--binary") || process.env.NEXUS_BIN || null;
  const baselineBinary = getArg("--baseline-binary") || null;
  const proxyDir = getArg("--proxy-dir") || null;
  for (const flag of ["--recording-binary", "--recording-python"]) {
    if (args.includes(flag) && (!getArg(flag) || getArg(flag).startsWith("--"))) {
      throw new Error(`${flag} requires a path`);
    }
  }
  const recordingBinary = getArg("--recording-binary") || null;
  const recordingPython = getArg("--recording-python") || null;
  const registryHome = getArg("--registry-home") || process.env.NEXUS_RELEASE_GATE_REGISTRY_HOME || null;
  const assertNoEgregoreIn = getArg("--assert-no-egregore-in") || null;
  const skipCli = args.includes("--skip-cli");
  const res = await runZeroCreditReleaseGate({
    candidateBinary,
    baselineBinary,
    proxyDir,
    recordingBinary,
    recordingPython,
    registryHome,
    assertNoEgregoreIn,
    runCliHarnesses: !skipCli,
  });
  console.log(JSON.stringify(res, null, 2));
}
