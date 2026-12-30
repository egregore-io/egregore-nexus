import { test } from 'node:test';
import assert from 'node:assert/strict';
import { openai } from '../src/formats/openai/index.mjs';
import { google } from '../src/formats/google/index.mjs';
import { findHarnessTools, toolHasRole } from '../src/harnesses/index.mjs';

test('openai Responses stream (Codex/Hermes) handles UTF-8 split, reasoning, toolCall, usage, limits, and refusal', () => {
  assert.equal(openai.speaks('/backend-api/codex/responses'), true);
  assert.equal(openai.speaks('/v1/chat/completions'), true);
  assert.equal(openai.speaks('/v1/messages'), false);

  const frames = [
    { type: 'response.created', response: { id: 'resp_1', model: 'gpt-5.4' } },
    { type: 'response.reasoning_summary_text.delta', delta: 'checking files' },
    { type: 'response.output_text.delta', delta: 'Grüße 🚀' },
    { type: 'response.output_item.done', item: { type: 'function_call', call_id: 'call_1', name: 'spawn_agent', arguments: '{"role":"helper"}' } },
    { type: 'response.completed', response: { model: 'gpt-5.4', usage: { input_tokens: 40, output_tokens: 10, input_tokens_details: { cached_tokens: 12 } } } },
  ];
  const sse = frames.map((f) => `data: ${JSON.stringify(f)}\n\n`).join('') + 'data: [DONE]\n\n';
  const read = openai.reader();
  const evs = [];
  for (const b of Buffer.from(sse, 'utf8')) {
    evs.push(...read(Uint8Array.of(b)));
  }
  evs.push(...read.end());

  assert.deepEqual(evs, [
    { kind: 'message', role: 'assistant', text: '', id: 'resp_1', model: 'gpt-5.4' },
    { kind: 'thinking', value: 'checking files' },
    { kind: 'text', value: 'Grüße 🚀' },
    { kind: 'toolCall', id: 'call_1', tool: 'spawn_agent', input: { role: 'helper' } },
    { kind: 'usage', input: 40, output: 10, cached: 12, model: 'gpt-5.4' },
  ]);

  const limits = openai.limitsFromHeaders({
    'x-codex-primary-used-percent': '67.5',
    'x-codex-primary-reset-at': '1700010000',
    'retry-after': '30',
  });
  assert.deepEqual(limits, [{
    kind: 'limit',
    windows: [{ window: 'primary', usedPercent: 67.5, resetsAtUnixSec: 1700010000, status: null }],
    retryAfterMs: 30_000,
  }]);

  assert.deepEqual(openai.refuse('stop now'), {
    status: 403,
    body: { error: { type: 'permission_denied', message: 'stop now' } },
  });
});

test('openai Chat Completions stream reassembles chunked tool_calls and usage', () => {
  const chunks = [
    { id: 'chatcmpl-1', model: 'deepseek-v4-flash', choices: [{ delta: { content: 'Hi ' } }] },
    { id: 'chatcmpl-1', choices: [{ delta: { tool_calls: [{ index: 0, id: 'tc_9', function: { name: 'bash', arguments: '{"cmd":' } }] } }] },
    { id: 'chatcmpl-1', choices: [{ delta: { tool_calls: [{ index: 0, function: { arguments: '"pwd"}' } }] }, finish_reason: 'tool_calls' }] },
    { id: 'chatcmpl-1', choices: [], usage: { prompt_tokens: 15, completion_tokens: 7 } },
  ];
  const read = openai.reader();
  const evs = [];
  for (const c of chunks) evs.push(...read(c));
  evs.push(...read.end());

  assert.deepEqual(evs, [
    { kind: 'text', value: 'Hi ' },
    { kind: 'toolCall', id: 'tc_9', tool: 'bash', input: { cmd: 'pwd' } },
    { kind: 'usage', input: 15, output: 7, cached: 0, model: 'deepseek-v4-flash' },
  ]);
});

test('google handles wrapped & unwrapped streamGenerateContent with UTF-8 split, thoughts, functionCall, usage, and refusal', () => {
  assert.equal(google.speaks('/v1internal:streamGenerateContent'), true);
  assert.equal(google.speaks('/v1/models/gemini-2.5-pro:generateContent'), true);
  assert.equal(google.speaks('/v1/responses'), false);

  const frames = [
    { response: { modelVersion: 'gemini-2.5-pro', candidates: [{ content: { parts: [{ thought: true, text: 'reasoning' }, { text: 'Grüße 🚀' }] } }] } },
    { response: { candidates: [{ content: { parts: [{ functionCall: { id: 'fc_1', name: 'run_command', args: { cmd: 'ls' } } }] } }], usageMetadata: { promptTokenCount: 100, candidatesTokenCount: 25, cachedContentTokenCount: 10 } } },
  ];
  const sse = frames.map((f) => `data: ${JSON.stringify(f)}\n\n`).join('');
  const read = google.reader();
  const evs = [];
  for (const b of Buffer.from(sse, 'utf8')) {
    evs.push(...read(Uint8Array.of(b)));
  }
  evs.push(...read.end());

  assert.deepEqual(evs, [
    { kind: 'thinking', value: 'reasoning' },
    { kind: 'text', value: 'Grüße 🚀' },
    { kind: 'toolCall', id: 'fc_1', tool: 'run_command', input: { cmd: 'ls' } },
    { kind: 'usage', input: 100, output: 25, cached: 10, model: 'gemini-2.5-pro' },
  ]);

  assert.deepEqual(google.refuse('denied'), {
    status: 403,
    body: { error: { code: 403, status: 'PERMISSION_DENIED', message: 'denied' } },
  });
});

test('data-driven harness tool table resolves roles without code changes', () => {
  assert.equal(toolHasRole('claude', 'Agent', 'subagent'), true);
  assert.equal(toolHasRole('codex', 'spawn_agent', 'subagent'), true);
  assert.equal(toolHasRole('antigravity', 'invoke_subagent', 'subagent'), true);
  assert.equal(toolHasRole('hermes', 'Bash', 'shell'), false);
  assert.equal(toolHasRole('custom', 'my_sub', 'subagent', { custom: { subagent: ['my_sub'] } }), true);
  assert.equal(findHarnessTools('unknown-program'), null);
});
