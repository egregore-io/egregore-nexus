#!/usr/bin/env node
/**
 * T-1694 unit + real nexus-proxy integration tests for scripts/nexus-fake-model-upstream.mjs.
 */

import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";
import { fileURLToPath, pathToFileURL } from "node:url";

import { createFakeModelUpstream } from "./nexus-fake-model-upstream.mjs";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = path.resolve(__dirname, "..");

function findProxyModelHttp() {
  const candidates = [
    path.resolve(REPO_ROOT, "..", "nexus-proxy-t1664-rook", "src", "model-http.mjs"),
    path.resolve(REPO_ROOT, "..", "nexus-proxy", "src", "model-http.mjs"),
  ];
  return candidates.find(p => fs.existsSync(p)) ?? null;
}

test("refuses non-loopback bind host", () => {
  assert.throws(() => createFakeModelUpstream({ host: "0.0.0.0" }), /loopback-only/i);
});

test("serves Anthropic, OpenAI, and Gemini SSE/JSON with usage fields and zero paid egress", async () => {
  const upstream = createFakeModelUpstream({ latencyMs: 1 });
  const { origin } = await upstream.start();
  try {
    // 1. Anthropic SSE
    const aRes = await fetch(`${origin}/v1/messages`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ model: "claude-sonnet-4-5-20250929", stream: true, messages: [{ role: "user", content: "hi" }] }),
    });
    assert.equal(aRes.status, 200);
    const aText = await aRes.text();
    assert.match(aText, /"cache_read_input_tokens":128/);
    assert.match(aText, /"output_tokens":96/);

    // 2. OpenAI /v1/responses SSE
    const oRes = await fetch(`${origin}/v1/responses`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ model: "gpt-5.4", stream: true, input: "hi" }),
    });
    assert.equal(oRes.status, 200);
    const oText = await oRes.text();
    assert.match(oText, /"type":"response\.completed"/);
    assert.match(oText, /"cached_tokens":128/);

    // 3. Gemini CloudCode SSE
    const gRes = await fetch(`${origin}/v1internal:streamGenerateContent?alt=sse`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ model: "gemini-2.5-pro", request: { contents: [{ parts: [{ text: "hi" }] }] } }),
    });
    assert.equal(gRes.status, 200);
    const gText = await gRes.text();
    assert.match(gText, /"usageMetadata"/);
    assert.match(gText, /"thoughtsTokenCount":24/);

    // 4. Health confirms 0 paid egress
    const health = await (await fetch(`${origin}/__fake/health`)).json();
    assert.equal(health.ok, true);
    assert.equal(health.totalRequests, 3);
    assert.equal(health.paidEgressCalls, 0);
  } finally {
    await upstream.stop();
  }
});

test("deterministic fault injection: 429 Retry-After, 500, and mid-stream reset", async () => {
  const upstream = createFakeModelUpstream({ latencyMs: 1 });
  const { origin } = await upstream.start();
  try {
    const cfg = await fetch(`${origin}/__fake/faults`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        faults: [
          { provider: "anthropic", status: 429, retryAfterSec: 7, count: 1 },
          { provider: "openai", status: 500, count: 1 },
          { provider: "google.cloudcode", mode: "reset", count: 1 },
        ],
      }),
    });
    assert.equal(cfg.status, 200);

    const r429 = await fetch(`${origin}/v1/messages`, { method: "POST", body: JSON.stringify({ model: "claude-sonnet-4-5-20250929" }) });
    assert.equal(r429.status, 429);
    assert.equal(r429.headers.get("retry-after"), "7");

    const r500 = await fetch(`${origin}/v1/responses`, { method: "POST", body: JSON.stringify({ model: "gpt-5.4" }) });
    assert.equal(r500.status, 500);

    await assert.rejects(async () => {
      const r = await fetch(`${origin}/v1internal:streamGenerateContent?alt=sse`, { method: "POST", body: "{}" });
      await r.text();
    });

    // Next request succeeds normally after queue drains.
    const ok = await fetch(`${origin}/v1/messages`, { method: "POST", body: JSON.stringify({ stream: false }) });
    assert.equal(ok.status, 200);
    const stats = await (await fetch(`${origin}/__fake/stats`)).json();
    assert.equal(stats.faultsInjected, 3);
    assert.equal(stats.paidEgressCalls, 0);
  } finally {
    await upstream.stop();
  }
});

test("real nexus-proxy integration emits usage_observed for all 3 providers and passes 429 through without retry amplification", async t => {
  const modelHttpPath = findProxyModelHttp();
  if (!modelHttpPath) {
    t.skip("adjacent nexus-proxy repo not present");
    return;
  }
  const { createModelServer } = await import(pathToFileURL(modelHttpPath).href);
  const upstream = createFakeModelUpstream({ latencyMs: 1 });
  const { origin } = await upstream.start();

  const events = [];
  const token = "a".repeat(64);
  const state = {
    async admitModelRequest(value, _digest, { signal, expectedHarness }) {
      assert.equal(value, token);
      const controller = new AbortController();
      const abort = () => controller.abort();
      signal.addEventListener("abort", abort, { once: true });
      if (signal.aborted) abort();
      return {
        requestId: "11".repeat(16),
        signal: controller.signal,
        claim() {
          return {
            binding: {
              bindingId: "b_soak_1",
              agentId: "a_soak_1",
              sessionId: "s_soak_1",
              accountRef: "acc_soak_zero_credit",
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
      "anthropic.messages": { origin, basePath: "" },
      "openai.responses": { origin, basePath: "" },
      "google.cloudcode": { origin, basePath: "" },
    },
    onEvent: evt => events.push(evt),
  });

  await new Promise(resolve => proxy.listen(0, "127.0.0.1", resolve));
  const proxyPort = proxy.address().port;
  const proxyOrigin = `http://127.0.0.1:${proxyPort}`;

  try {
    // 1. Anthropic through real nexus-proxy
    const r1 = await fetch(`${proxyOrigin}/a/${token}/claude/v1/messages`, {
      method: "POST",
      headers: { "content-type": "application/json", "anthropic-version": "2023-06-01" },
      body: JSON.stringify({ model: "claude-sonnet-4-5-20250929", stream: true, messages: [{ role: "user", content: "hello" }] }),
    });
    assert.equal(r1.status, 200);
    await r1.text();

    // 2. OpenAI /v1/responses through real nexus-proxy
    const r2 = await fetch(`${proxyOrigin}/a/${token}/codex/v1/responses`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ model: "gpt-5.4", stream: true, input: "hello" }),
    });
    assert.equal(r2.status, 200);
    await r2.text();

    // 3. Gemini CloudCode through real nexus-proxy
    const r3 = await fetch(`${proxyOrigin}/a/${token}/antigravity/v1internal:streamGenerateContent?alt=sse`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ model: "gemini-2.5-pro", request: { contents: [{ parts: [{ text: "hello" }] }] } }),
    });
    assert.equal(r3.status, 200);
    await r3.text();

    // 4. Inject 429 and confirm exact 1 upstream call (zero retry amplification)
    const beforeTotal = upstream.stats.totalRequests;
    upstream.faultQueue.push({ provider: "anthropic", status: 429, retryAfterSec: 4, count: 1 });
    const r429 = await fetch(`${proxyOrigin}/a/${token}/claude/v1/messages`, {
      method: "POST",
      headers: { "content-type": "application/json", "anthropic-version": "2023-06-01" },
      body: JSON.stringify({ model: "claude-sonnet-4-5-20250929", stream: true, messages: [{ role: "user", content: "rate limit test" }] }),
    });
    assert.equal(r429.status, 429);
    assert.equal(r429.headers.get("retry-after"), "4");
    await r429.text();
    assert.equal(upstream.stats.totalRequests, beforeTotal + 1, "proxy must never amplify 429s with retries");

    const usageEvents = events.filter(e => e.kind === "usage_observed");
    assert.equal(usageEvents.length, 3, `expected 3 usage_observed events, got ${usageEvents.length}`);
    const models = new Set(usageEvents.map(e => e.model));
    assert.ok(models.has("claude-sonnet-4-5-20250929"));
    assert.ok(models.has("gpt-5.4"));
    assert.ok(models.has("gemini-2.5-pro"));
    for (const u of usageEvents) {
      assert.ok(u.inputTokens > 0, `expected positive inputTokens for ${u.model}`);
      assert.ok(u.outputTokens > 0, `expected positive outputTokens for ${u.model}`);
      assert.equal(u.cacheReadTokens, 128);
    }
    assert.equal(upstream.stats.paidEgressCalls, 0);
  } finally {
    await new Promise(resolve => proxy.close(resolve));
    await upstream.stop();
  }
});
