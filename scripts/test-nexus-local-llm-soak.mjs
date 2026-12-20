#!/usr/bin/env node
/**
 * T-1696 tests for scripts/nexus-local-llm-soak.mjs.
 */

import assert from "node:assert/strict";
import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import test from "node:test";

import { assertLoopbackLocalOrigin, discoverLocalOllamaModel, runLocalLlmSoak } from "./nexus-local-llm-soak.mjs";
import { resolveProxyModelHttp } from "./nexus-zero-credit-soak.mjs";

test("refuses non-loopback and HTTPS paid-provider origins", () => {
  assert.throws(() => assertLoopbackLocalOrigin("https://api.openai.com"), /loopback http-only/i);
  assert.throws(() => assertLoopbackLocalOrigin("https://api.anthropic.com"), /loopback http-only/i);
  assert.throws(() => assertLoopbackLocalOrigin("http://192.168.1.50:11434"), /forbids external\/paid/i);
  assert.equal(assertLoopbackLocalOrigin("http://127.0.0.1:11434/v1"), "http://127.0.0.1:11434");
});

test("discovers local Ollama model and runs multi-turn soak through real nexus-proxy with 0 paid credits", async t => {
  if (!resolveProxyModelHttp()) {
    t.skip("nexus-proxy model-http.mjs not present");
    return;
  }

  let chatCalls = 0;
  const mockOllama = http.createServer(async (req, res) => {
    if (req.method === "GET" && req.url === "/api/tags") {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ models: [{ name: "mistral:7b" }, { name: "qwen2.5-coder:7b" }] }));
      return;
    }
    if (req.method === "POST" && req.url === "/v1/chat/completions") {
      chatCalls += 1;
      const chunks = [];
      for await (const c of req) chunks.push(c);
      const body = JSON.parse(Buffer.concat(chunks).toString("utf8"));
      res.writeHead(200, { "content-type": "application/json" });
      res.end(
        JSON.stringify({
          id: `chatcmpl_local_${chatCalls}`,
          object: "chat.completion",
          model: body.model,
          choices: [
            {
              index: 0,
              message: { role: "assistant", content: `SOAK_OK local turn ${chatCalls} (msgs=${body.messages.length})` },
              finish_reason: "stop",
            },
          ],
          usage: {
            prompt_tokens: 40 * chatCalls,
            completion_tokens: 18,
            total_tokens: 40 * chatCalls + 18,
          },
        }),
      );
      return;
    }
    res.writeHead(404);
    res.end();
  });

  await new Promise(resolve => mockOllama.listen(0, "127.0.0.1", resolve));
  const origin = `http://127.0.0.1:${mockOllama.address().port}`;
  const metricsDir = fs.mkdtempSync(path.join(os.tmpdir(), "t1696-metrics-"));

  try {
    const detected = await discoverLocalOllamaModel(origin);
    assert.equal(detected, "qwen2.5-coder:7b");

    const result = await runLocalLlmSoak({
      origin,
      model: "AUTO",
      turns: 2,
      writeMetricsDir: metricsDir,
    });
    assert.equal(result.ok, true);
    assert.equal(result.model, "qwen2.5-coder:7b");
    assert.equal(result.turns_completed, 2);
    assert.equal(result.usage_observed_events, 2);
    assert.equal(result.paid_egress_calls, 0);
    assert.equal(chatCalls, 2);

    const files = fs.readdirSync(metricsDir).filter(f => f.startsWith("local-llm-soak-") && f.endsWith(".jsonl"));
    assert.equal(files.length, 1);
  } finally {
    await new Promise(resolve => mockOllama.close(resolve));
    fs.rmSync(metricsDir, { recursive: true, force: true });
  }
});
