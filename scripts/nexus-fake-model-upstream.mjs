#!/usr/bin/env node
/**
 * T-1694: Local loopback fake model upstream server for zero-credit T-586 soaks.
 *
 * Implements Anthropic (/v1/messages), OpenAI/Codex (/v1/responses,
 * /v1/chat/completions), and Gemini/Antigravity CloudCode
 * (streamGenerateContent?alt=sse, generateContent) endpoints behind the real
 * nexus-proxy with realistic token usage, configurable latency, and
 * deterministic fault injection (429 + Retry-After, 500/503, mid-stream reset,
 * timeout). Makes zero outbound network calls (0 paid provider tokens).
 */

import http from "node:http";
import { pathToFileURL } from "node:url";

const LOOPBACK_HOSTS = new Set(["127.0.0.1", "::1", "localhost"]);
const MAX_BODY_BYTES = 2 * 1024 * 1024;

function clampInt(value, fallback, min = 0, max = 10_000_000) {
  const n = Number(value);
  if (!Number.isFinite(n)) return fallback;
  return Math.max(min, Math.min(max, Math.trunc(n)));
}

function sleep(ms) {
  if (ms <= 0) return Promise.resolve();
  return new Promise(resolve => {
    const t = setTimeout(resolve, ms);
    t.unref?.();
  });
}

function readBody(req, maxBytes = MAX_BODY_BYTES) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let total = 0;
    req.on("data", chunk => {
      total += chunk.length;
      if (total > maxBytes) {
        reject(new Error("request_body_too_large"));
        req.destroy();
        return;
      }
      chunks.push(chunk);
    });
    req.on("end", () => resolve(Buffer.concat(chunks)));
    req.on("error", reject);
  });
}

function parseJsonSafe(buf) {
  if (!buf || buf.length === 0) return {};
  try {
    const parsed = JSON.parse(buf.toString("utf8"));
    return parsed && typeof parsed === "object" ? parsed : {};
  } catch {
    return {};
  }
}

function detectProvider(urlPath, urlSearch) {
  const path = urlPath.toLowerCase();
  if (path.includes("streamgeneratecontent") || path.includes("generatecontent")) {
    const isStream = path.includes("streamgeneratecontent") || urlSearch.includes("alt=sse");
    return { provider: "google.cloudcode", format: isStream ? "gemini_sse" : "gemini_json" };
  }
  if (path.endsWith("/messages") || path.includes("/v1/messages")) {
    return { provider: "anthropic", format: "anthropic" };
  }
  if (path.endsWith("/responses") || path.includes("/v1/responses")) {
    return { provider: "openai", format: "openai_responses" };
  }
  if (path.endsWith("/chat/completions") || path.includes("/chat/completions")) {
    return { provider: "openai", format: "openai_chat" };
  }
  return null;
}

function defaultModelFor(provider) {
  if (provider === "anthropic") return "claude-sonnet-4-5-20250929";
  if (provider === "openai") return "gpt-5.4";
  return "gemini-2.5-pro";
}

function pickModel(body, provider) {
  const candidate = body?.model ?? body?.request?.model ?? null;
  if (typeof candidate === "string" && candidate.trim() && candidate.length <= 128) {
    return candidate.trim();
  }
  return defaultModelFor(provider);
}

function computeUsage(bodyBytes, baseUsage) {
  const estInput = Math.max(64, Math.min(50_000, Math.round(bodyBytes / 4) + baseUsage.inputTokens));
  return {
    inputTokens: estInput,
    outputTokens: baseUsage.outputTokens,
    cacheReadTokens: baseUsage.cacheReadTokens,
    cacheCreationTokens: baseUsage.cacheCreationTokens,
    thoughtTokens: baseUsage.thoughtTokens,
  };
}

/**
 * Create a loopback-only fake model upstream HTTP server.
 */
export function createFakeModelUpstream({
  host = "127.0.0.1",
  port = 0,
  latencyMs = 15,
  jitterMs = 0,
  defaultUsage = {},
  initialFaultQueue = [],
} = {}) {
  if (!LOOPBACK_HOSTS.has(host)) {
    throw new Error(`Refusing non-loopback bind host '${host}'; fake upstream is loopback-only.`);
  }

  const config = {
    latencyMs: clampInt(latencyMs, 15, 0, 60_000),
    jitterMs: clampInt(jitterMs, 0, 0, 30_000),
    usage: {
      inputTokens: clampInt(defaultUsage.inputTokens, 256, 1),
      outputTokens: clampInt(defaultUsage.outputTokens, 96, 1),
      cacheReadTokens: clampInt(defaultUsage.cacheReadTokens, 128, 0),
      cacheCreationTokens: clampInt(defaultUsage.cacheCreationTokens, 32, 0),
      thoughtTokens: clampInt(defaultUsage.thoughtTokens, 24, 0),
    },
  };

  /** @type {Array<Record<string, unknown>>} */
  const faultQueue = Array.isArray(initialFaultQueue) ? [...initialFaultQueue] : [];
  const stats = {
    totalRequests: 0,
    byProvider: { anthropic: 0, openai: 0, "google.cloudcode": 0 },
    faultsInjected: 0,
    paidEgressCalls: 0,
  };

  function nextLatencyMs(overrideMs) {
    const base = overrideMs !== undefined ? clampInt(overrideMs, config.latencyMs, 0, 120_000) : config.latencyMs;
    if (config.jitterMs <= 0) return base;
    return base + Math.floor(Math.random() * (config.jitterMs + 1));
  }

  function dequeueFault(provider) {
    const idx = faultQueue.findIndex(f => !f.provider || f.provider === provider);
    if (idx === -1) return null;
    const entry = faultQueue[idx];
    const remaining = clampInt(entry.count, 1, 1);
    if (remaining <= 1) faultQueue.splice(idx, 1);
    else entry.count = remaining - 1;
    return entry;
  }

  async function handleControl(req, res, url) {
    if (req.method === "GET" && url.pathname === "/__fake/health") {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ ok: true, ...stats, queuedFaults: faultQueue.length }));
      return true;
    }
    if (req.method === "GET" && url.pathname === "/__fake/stats") {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ ...stats, config, queuedFaults: faultQueue.length }));
      return true;
    }
    if (req.method === "POST" && url.pathname === "/__fake/faults") {
      const body = parseJsonSafe(await readBody(req));
      if (body.clear === true) faultQueue.length = 0;
      if (body.latencyMs !== undefined) config.latencyMs = clampInt(body.latencyMs, config.latencyMs, 0, 60_000);
      if (body.jitterMs !== undefined) config.jitterMs = clampInt(body.jitterMs, config.jitterMs, 0, 30_000);
      if (Array.isArray(body.faults)) {
        for (const f of body.faults) {
          if (f && typeof f === "object") faultQueue.push({ ...f });
        }
      } else if (body.status || body.mode) {
        faultQueue.push({ ...body });
      }
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ ok: true, queuedFaults: faultQueue.length, config }));
      return true;
    }
    return false;
  }

  async function writeFault(res, fault) {
    stats.faultsInjected += 1;
    if (fault.mode === "timeout") {
      await sleep(clampInt(fault.delayMs, 5_000, 10, 120_000));
      if (!res.writableEnded) {
        res.writeHead(504, { "content-type": "application/json" });
        res.end(JSON.stringify({ error: { code: "fake_timeout", message: "simulated upstream timeout" } }));
      }
      return;
    }
    if (fault.mode === "reset") {
      res.writeHead(200, { "content-type": "text/event-stream; charset=utf-8" });
      res.write("data: {\"type\":\"partial\"}\n\n");
      await sleep(5);
      res.socket?.destroy();
      return;
    }
    const status = clampInt(fault.status, 500, 400, 599);
    const headers = { "content-type": "application/json" };
    if (fault.retryAfterSec !== undefined) {
      headers["retry-after"] = String(clampInt(fault.retryAfterSec, 2, 0, 3600));
    }
    res.writeHead(status, headers);
    res.end(
      JSON.stringify({
        error: {
          code: status === 429 ? "RESOURCE_EXHAUSTED" : "fake_upstream_error",
          status,
          message: `simulated HTTP ${status} fault`,
        },
      })
    );
  }

  async function respondAnthropic(res, body, model, usage, delayMs) {
    const stream = body.stream !== false;
    await sleep(delayMs);
    if (!stream) {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(
        JSON.stringify({
          id: "msg_fake_soak",
          type: "message",
          role: "assistant",
          model,
          content: [{ type: "text", text: "ok (zero-credit fake anthropic)" }],
          stop_reason: "end_turn",
          usage: {
            input_tokens: usage.inputTokens,
            output_tokens: usage.outputTokens,
            cache_read_input_tokens: usage.cacheReadTokens,
            cache_creation_input_tokens: usage.cacheCreationTokens,
          },
        })
      );
      return;
    }
    res.writeHead(200, { "content-type": "text/event-stream; charset=utf-8", "cache-control": "no-cache" });
    const events = [
      {
        event: "message_start",
        data: {
          type: "message_start",
          message: {
            id: "msg_fake_soak",
            type: "message",
            role: "assistant",
            model,
            usage: {
              input_tokens: usage.inputTokens,
              output_tokens: 1,
              cache_read_input_tokens: usage.cacheReadTokens,
              cache_creation_input_tokens: usage.cacheCreationTokens,
            },
          },
        },
      },
      {
        event: "content_block_delta",
        data: { type: "content_block_delta", index: 0, delta: { type: "text_delta", text: "ok (zero-credit fake anthropic)" } },
      },
      {
        event: "message_delta",
        data: { type: "message_delta", delta: { stop_reason: "end_turn" }, usage: { output_tokens: usage.outputTokens } },
      },
      { event: "message_stop", data: { type: "message_stop" } },
    ];
    for (const e of events) {
      res.write(`event: ${e.event}\ndata: ${JSON.stringify(e.data)}\n\n`);
    }
    res.end();
  }

  async function respondOpenAiResponses(res, body, model, usage, delayMs) {
    const stream = body.stream !== false;
    await sleep(delayMs);
    const usageObj = {
      input_tokens: usage.inputTokens,
      output_tokens: usage.outputTokens,
      total_tokens: usage.inputTokens + usage.outputTokens,
      input_tokens_details: { cached_tokens: usage.cacheReadTokens },
    };
    if (!stream) {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(
        JSON.stringify({
          id: "resp_fake_soak",
          object: "response",
          status: "completed",
          model,
          output: [{ type: "message", role: "assistant", content: [{ type: "output_text", text: "ok (zero-credit fake openai responses)" }] }],
          usage: usageObj,
        })
      );
      return;
    }
    res.writeHead(200, { "content-type": "text/event-stream; charset=utf-8", "cache-control": "no-cache" });
    const frames = [
      { type: "response.created", response: { id: "resp_fake_soak", model, status: "in_progress" } },
      { type: "response.output_text.delta", delta: "ok (zero-credit fake openai responses)" },
      { type: "response.completed", response: { id: "resp_fake_soak", model, status: "completed", usage: usageObj } },
    ];
    for (const f of frames) {
      res.write(`event: ${f.type}\ndata: ${JSON.stringify(f)}\n\n`);
    }
    res.end();
  }

  async function respondOpenAiChat(res, body, model, usage, delayMs) {
    const stream = body.stream === true;
    await sleep(delayMs);
    const usageObj = {
      prompt_tokens: usage.inputTokens,
      completion_tokens: usage.outputTokens,
      total_tokens: usage.inputTokens + usage.outputTokens,
      prompt_tokens_details: { cached_tokens: usage.cacheReadTokens },
    };
    if (!stream) {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(
        JSON.stringify({
          id: "chatcmpl_fake_soak",
          object: "chat.completion",
          model,
          choices: [{ index: 0, message: { role: "assistant", content: "ok (zero-credit fake openai chat)" }, finish_reason: "stop" }],
          usage: usageObj,
        })
      );
      return;
    }
    res.writeHead(200, { "content-type": "text/event-stream; charset=utf-8", "cache-control": "no-cache" });
    res.write(`data: ${JSON.stringify({ id: "chatcmpl_fake_soak", object: "chat.completion.chunk", model, choices: [{ index: 0, delta: { content: "ok" }, finish_reason: null }] })}\n\n`);
    res.write(`data: ${JSON.stringify({ id: "chatcmpl_fake_soak", object: "chat.completion.chunk", model, choices: [{ index: 0, delta: {}, finish_reason: "stop" }], usage: usageObj })}\n\n`);
    res.write("data: [DONE]\n\n");
    res.end();
  }

  async function respondGemini(res, format, model, usage, delayMs) {
    await sleep(delayMs);
    const payload = {
      response: {
        modelVersion: model,
        candidates: [
          {
            index: 0,
            content: { role: "model", parts: [{ text: "ok (zero-credit fake gemini)" }] },
            finishReason: "STOP",
          },
        ],
        usageMetadata: {
          promptTokenCount: usage.inputTokens,
          candidatesTokenCount: usage.outputTokens,
          thoughtsTokenCount: usage.thoughtTokens,
          cachedContentTokenCount: usage.cacheReadTokens,
        },
      },
    };
    if (format === "gemini_json") {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify(payload));
      return;
    }
    res.writeHead(200, { "content-type": "text/event-stream; charset=utf-8", "cache-control": "no-cache" });
    res.write(`data: ${JSON.stringify(payload)}\n\n`);
    res.end();
  }

  const server = http.createServer(async (req, res) => {
    try {
      const url = new URL(req.url || "/", `http://${host}`);
      if (await handleControl(req, res, url)) return;

      const route = detectProvider(url.pathname, url.search);
      if (!route || req.method !== "POST") {
        res.writeHead(404, { "content-type": "application/json" });
        res.end(JSON.stringify({ error: { code: "not_found", path: url.pathname } }));
        return;
      }

      const rawBody = await readBody(req);
      const body = parseJsonSafe(rawBody);
      stats.totalRequests += 1;
      stats.byProvider[route.provider] = (stats.byProvider[route.provider] || 0) + 1;

      const fault = dequeueFault(route.provider);
      if (fault) {
        await writeFault(res, fault);
        return;
      }

      const model = pickModel(body, route.provider);
      const usage = computeUsage(rawBody.length, config.usage);
      const delayMs = nextLatencyMs();

      if (route.format === "anthropic") {
        await respondAnthropic(res, body, model, usage, delayMs);
      } else if (route.format === "openai_responses") {
        await respondOpenAiResponses(res, body, model, usage, delayMs);
      } else if (route.format === "openai_chat") {
        await respondOpenAiChat(res, body, model, usage, delayMs);
      } else {
        await respondGemini(res, route.format, model, usage, delayMs);
      }
    } catch (err) {
      if (!res.headersSent) {
        res.writeHead(500, { "content-type": "application/json" });
        res.end(JSON.stringify({ error: { code: "internal_error", message: String(err?.message || err) } }));
      } else if (!res.writableEnded) {
        res.end();
      }
    }
  });

  return {
    server,
    config,
    stats,
    faultQueue,
    start() {
      return new Promise((resolve, reject) => {
        server.once("error", reject);
        server.listen(port, host, () => {
          server.off("error", reject);
          const addr = server.address();
          const boundPort = typeof addr === "object" && addr ? addr.port : port;
          resolve({ host, port: boundPort, origin: `http://${host}:${boundPort}` });
        });
      });
    },
    stop() {
      return new Promise(resolve => server.close(() => resolve()));
    },
  };
}

function parseCliArgs(argv) {
  const opts = { host: "127.0.0.1", port: 0, latencyMs: 15, jitterMs: 0 };
  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    if (arg === "--host" && argv[i + 1]) opts.host = argv[++i];
    else if (arg === "--port" && argv[i + 1]) opts.port = Number(argv[++i]);
    else if (arg === "--latency-ms" && argv[i + 1]) opts.latencyMs = Number(argv[++i]);
    else if (arg === "--jitter-ms" && argv[i + 1]) opts.jitterMs = Number(argv[++i]);
    else if (arg === "--help" || arg === "-h") {
      console.log("Usage: nexus-fake-model-upstream.mjs [--host 127.0.0.1] [--port 0] [--latency-ms 15] [--jitter-ms 0]");
      process.exit(0);
    }
  }
  return opts;
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const opts = parseCliArgs(process.argv.slice(2));
  const upstream = createFakeModelUpstream(opts);
  const info = await upstream.start();
  console.log(JSON.stringify({ ready: true, ...info }));
  const shutdown = async () => {
    await upstream.stop();
    process.exit(0);
  };
  process.once("SIGINT", shutdown);
  process.once("SIGTERM", shutdown);
}
