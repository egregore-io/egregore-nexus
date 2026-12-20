#!/usr/bin/env node
/**
 * T-1696: Free local Ollama/OpenAI-compatible soak profile for zero-credit T-586 soaks.
 *
 * Routes realistic multi-turn sessions through the real `nexus-proxy`
 * `createModelServer` (`openai.chat` -> local Ollama `/v1/chat/completions`),
 * strictly enforcing loopback-only upstream origins so zero paid provider
 * credits can ever be consumed.
 *
 * Usage:
 *   ./scripts/nexus-local-llm-soak.mjs [--origin http://127.0.0.1:11434] [--model AUTO] [--turns 3] [--write-metrics DIR] [--json]
 */

import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { pathToFileURL } from "node:url";

import { resolveProxyModelHttp } from "./nexus-zero-credit-soak.mjs";

const LOOPBACK_HOSTS = new Set(["127.0.0.1", "localhost", "::1", "[::1]"]);
const PREFERRED_MODEL_PREFIXES = ["qwen2.5-coder", "qwen3", "llama3.2", "llama3.1", "mistral", "gemma"];

/**
 * Strictly validate that the local LLM origin is HTTP on a loopback host.
 * Refuses any remote or paid provider URL.
 */
export function assertLoopbackLocalOrigin(rawOrigin) {
  let parsed;
  try {
    parsed = new URL(rawOrigin);
  } catch {
    throw new Error(`Invalid local LLM origin: '${rawOrigin}'`);
  }
  if (parsed.protocol !== "http:") {
    throw new Error(`Refusing non-http local LLM origin '${rawOrigin}'; local Ollama soak is loopback http-only.`);
  }
  if (!LOOPBACK_HOSTS.has(parsed.hostname)) {
    throw new Error(`Refusing non-loopback host '${parsed.hostname}'; zero-credit soak forbids external/paid providers.`);
  }
  return parsed.origin;
}

/**
 * Query Ollama's `/api/tags` on loopback to discover an installed local model.
 */
export async function discoverLocalOllamaModel(origin) {
  const safeOrigin = assertLoopbackLocalOrigin(origin);
  const res = await fetch(`${safeOrigin}/api/tags`, { signal: AbortSignal.timeout(5_000) });
  if (!res.ok) {
    throw new Error(`Local Ollama /api/tags returned HTTP ${res.status}`);
  }
  const data = await res.json();
  const names = (Array.isArray(data?.models) ? data.models : [])
    .map(m => (typeof m?.name === "string" ? m.name.trim() : ""))
    .filter(Boolean);
  if (names.length === 0) {
    throw new Error(`No local models installed in Ollama at ${safeOrigin}. Run e.g. 'ollama pull qwen2.5-coder:7b'.`);
  }
  for (const prefix of PREFERRED_MODEL_PREFIXES) {
    const match = names.find(n => n.toLowerCase().startsWith(prefix));
    if (match) return match;
  }
  return names[0];
}

const DEFAULT_PROMPTS = [
  "Reply with one concise sentence confirming you received soak turn 1 and include the token SOAK_OK.",
  "Now summarize your previous sentence in under 10 words and include SOAK_TURN_2.",
  "Give a 1-line JSON object {\"status\":\"ok\",\"turn\":3} with no extra commentary.",
];

/**
 * Run a multi-turn realistic local LLM soak session through the real nexus-proxy.
 */
export async function runLocalLlmSoak({
  origin = "http://127.0.0.1:11434",
  model = null,
  turns = 2,
  proxyModelHttp = null,
  writeMetricsDir = null,
} = {}) {
  const safeOrigin = assertLoopbackLocalOrigin(origin);
  const modelHttpPath = resolveProxyModelHttp(proxyModelHttp);
  if (!modelHttpPath) {
    throw new Error("Could not locate nexus-proxy src/model-http.mjs");
  }
  const chosenModel = model && model !== "AUTO" ? model : await discoverLocalOllamaModel(safeOrigin);
  const { createModelServer } = await import(pathToFileURL(modelHttpPath).href);

  const events = [];
  const routeToken = "c".repeat(64);
  const state = {
    async admitModelRequest(value, _digest, { signal, expectedHarness }) {
      assert.equal(value, routeToken);
      const controller = new AbortController();
      const abort = () => controller.abort();
      signal.addEventListener("abort", abort, { once: true });
      if (signal.aborted) abort();
      return {
        requestId: "33".repeat(16),
        signal: controller.signal,
        claim() {
          return {
            binding: {
              bindingId: "b_local_llm_soak",
              agentId: "a_local_llm_soak",
              sessionId: "s_local_llm_soak",
              accountRef: "acc_local_ollama_free",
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
      "openai.chat": { origin: safeOrigin, basePath: "/v1" },
    },
    onEvent: evt => events.push(evt),
  });

  await new Promise(resolve => proxy.listen(0, "127.0.0.1", resolve));
  const proxyOrigin = `http://127.0.0.1:${proxy.address().port}`;
  const startedAt = Date.now();
  const messages = [{ role: "system", content: "You are a terse local soak test assistant." }];
  const turnStats = [];

  try {
    const count = Math.max(1, Math.min(10, Math.trunc(Number(turns) || 2)));
    for (let i = 0; i < count; i += 1) {
      const prompt = DEFAULT_PROMPTS[i % DEFAULT_PROMPTS.length];
      messages.push({ role: "user", content: prompt });
      const t0 = Date.now();
      const res = await fetch(`${proxyOrigin}/a/${routeToken}/opencode/v1/chat/completions`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          model: chosenModel,
          stream: false,
          temperature: 0,
          messages,
        }),
        signal: AbortSignal.timeout(120_000),
      });
      assert.equal(res.status, 200, `local LLM turn ${i + 1} failed with HTTP ${res.status}`);
      const payload = await res.json();
      const reply = payload?.choices?.[0]?.message?.content ?? "";
      assert.ok(typeof reply === "string" && reply.trim().length > 0, `empty reply on turn ${i + 1}`);
      messages.push({ role: "assistant", content: reply });
      turnStats.push({
        turn: i + 1,
        latency_ms: Date.now() - t0,
        reply_chars: reply.length,
      });
    }

    const usageEvents = events.filter(e => e.kind === "usage_observed");
    assert.equal(usageEvents.length, turnStats.length, `expected ${turnStats.length} usage_observed events, got ${usageEvents.length}`);
    for (const u of usageEvents) {
      assert.ok(u.inputTokens > 0 || u.outputTokens > 0, "expected positive token counts on local LLM usage_observed");
    }

    const summary = {
      schemaVersion: 1,
      ok: true,
      ts: new Date().toISOString(),
      origin: safeOrigin,
      model: chosenModel,
      turns_completed: turnStats.length,
      duration_ms: Date.now() - startedAt,
      paid_egress_calls: 0,
      usage_observed_events: usageEvents.length,
      turns: turnStats,
    };

    if (writeMetricsDir) {
      fs.mkdirSync(writeMetricsDir, { recursive: true, mode: 0o700 });
      const day = summary.ts.slice(0, 10);
      const outPath = path.join(writeMetricsDir, `local-llm-soak-${day}.jsonl`);
      const fd = fs.openSync(
        outPath,
        fs.constants.O_WRONLY | fs.constants.O_CREAT | fs.constants.O_APPEND | (fs.constants.O_NOFOLLOW || 0),
        0o600,
      );
      fs.writeSync(fd, `${JSON.stringify(summary)}\n`);
      fs.closeSync(fd);
    }

    return summary;
  } finally {
    await new Promise(resolve => proxy.close(resolve));
  }
}

function parseArgs(argv) {
  const opts = { origin: "http://127.0.0.1:11434", model: "AUTO", turns: 2, writeMetricsDir: null, json: false };
  for (let i = 0; i < argv.length; i += 1) {
    const a = argv[i];
    if (a === "--origin" && argv[i + 1]) opts.origin = argv[++i];
    else if (a === "--model" && argv[i + 1]) opts.model = argv[++i];
    else if (a === "--turns" && argv[i + 1]) opts.turns = Number(argv[++i]);
    else if (a === "--write-metrics" && argv[i + 1]) opts.writeMetricsDir = argv[++i];
    else if (a === "--json") opts.json = true;
    else if (a === "--help" || a === "-h") {
      console.log("Usage: nexus-local-llm-soak.mjs [--origin http://127.0.0.1:11434] [--model AUTO] [--turns 2] [--write-metrics DIR] [--json]");
      process.exit(0);
    }
  }
  return opts;
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const opts = parseArgs(process.argv.slice(2));
  const result = await runLocalLlmSoak(opts);
  if (opts.json) {
    console.log(JSON.stringify(result, null, 2));
  } else {
    console.log(
      `Local LLM soak PASS: model=${result.model} turns=${result.turns_completed} ` +
      `usage_observed=${result.usage_observed_events} paid_egress=${result.paid_egress_calls} duration=${result.duration_ms}ms`,
    );
  }
}
