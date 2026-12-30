import { test } from 'node:test';
import assert from 'node:assert/strict';
import { anthropic } from '../src/formats/anthropic/index.mjs';

test('anthropic speaks /v1/messages and /api/oauth/usage', () => {
  assert.equal(anthropic.speaks('/v1/messages'), true);
  assert.equal(anthropic.speaks('/v1/messages?beta=true'), true);
  assert.equal(anthropic.speaks('/api/oauth/usage'), true);
  assert.equal(anthropic.speaks('/v1/responses'), false);
});

test('anthropic streams recorded SSE byte-by-byte including UTF-8 split inside a character', () => {
  const frames = [
    { type: 'message_start', message: { id: 'msg_live_1', model: 'claude-opus-4-6', usage: { input_tokens: 1200, output_tokens: 1, cache_read_input_tokens: 800, cache_creation_input_tokens: 100 } } },
    { type: 'content_block_start', index: 0, content_block: { type: 'thinking', thinking: '' } },
    { type: 'content_block_delta', index: 0, delta: { type: 'thinking_delta', thinking: 'plan step' } },
    { type: 'content_block_stop', index: 0 },
    { type: 'content_block_start', index: 1, content_block: { type: 'text', text: '' } },
    { type: 'content_block_delta', index: 1, delta: { type: 'text_delta', text: 'Grüße 🚀' } },
    { type: 'content_block_delta', index: 1, delta: { type: 'text_delta', text: ' world' } },
    { type: 'content_block_stop', index: 1 },
    { type: 'content_block_start', index: 2, content_block: { type: 'tool_use', id: 'tu_1', name: 'Bash' } },
    { type: 'content_block_delta', index: 2, delta: { type: 'input_json_delta', partial_json: '{"com' } },
    { type: 'content_block_delta', index: 2, delta: { type: 'input_json_delta', partial_json: 'mand":"ls"}' } },
    { type: 'content_block_stop', index: 2 },
    { type: 'message_delta', usage: { output_tokens: 300 } },
    { type: 'message_delta', usage: { output_tokens: 299 } },
    { type: 'message_stop' },
  ];

  const sse = frames.map((f) => `event: ${f.type}\r\ndata: ${JSON.stringify(f)}\r\n\r\n`).join('');
  const read = anthropic.reader();
  const events = [];
  for (const byte of Buffer.from(sse, 'utf8')) {
    events.push(...read(Uint8Array.of(byte)));
  }
  events.push(...read.end());

  assert.deepEqual(events[0], { kind: 'message', role: 'assistant', text: '', id: 'msg_live_1', model: 'claude-opus-4-6' });
  assert.deepEqual(events[1], { kind: 'thinking', value: 'plan step' });
  assert.equal(
    events.filter((e) => e.kind === 'text').map((e) => e.value).join(''),
    'Grüße 🚀 world',
  );
  assert.deepEqual(events.find((e) => e.kind === 'toolCall'), {
    kind: 'toolCall',
    id: 'tu_1',
    tool: 'Bash',
    input: { command: 'ls' },
  });
  // Monotonic usage: 299 never shrinks 300
  const usages = events.filter((e) => e.kind === 'usage');
  assert.equal(usages.length, 2);
  assert.deepEqual(usages[1], {
    kind: 'usage',
    input: 1200,
    output: 300,
    cached: 800,
    cacheWrite: 100,
    model: 'claude-opus-4-6',
  });
});

test('anthropic handles non-streaming JSON, broken tool JSON, errors, unknown events, limits, and refusal back', () => {
  const read = anthropic.reader();
  const nonStream = JSON.stringify({
    id: 'msg_2',
    type: 'message',
    role: 'assistant',
    model: 'claude-sonnet-4-6',
    content: [
      { type: 'text', text: 'Done.' },
      { type: 'tool_use', id: 'tu_2', name: 'Read', input: { path: 'a.txt' } },
    ],
    usage: { input_tokens: 50, output_tokens: 12, cache_read_input_tokens: 5 },
  });
  const evs = [...read(Buffer.from(nonStream, 'utf8')), ...read.end()];
  assert.equal(evs[0].kind, 'message');
  assert.equal(evs[0].text, 'Done.');
  assert.deepEqual(evs[2], { kind: 'toolCall', id: 'tu_2', tool: 'Read', input: { path: 'a.txt' } });
  assert.deepEqual(evs[3], { kind: 'usage', input: 50, output: 12, cached: 5, model: 'claude-sonnet-4-6' });

  // Broken tool JSON is handed on as text, never throws
  const read2 = anthropic.reader();
  read2({ type: 'content_block_start', index: 0, content_block: { type: 'tool_use', id: 'tu_bad', name: 'Edit' } });
  read2({ type: 'content_block_delta', index: 0, delta: { type: 'input_json_delta', partial_json: '{bad' } });
  const badTool = read2({ type: 'content_block_stop', index: 0 });
  assert.deepEqual(badTool, [{ kind: 'toolCall', id: 'tu_bad', tool: 'Edit', input: '{bad' }]);

  assert.deepEqual(
    read2({ type: 'error', error: { type: 'overloaded_error', message: 'Overloaded' } }),
    [{ kind: 'error', reason: 'Overloaded', errorKind: 'overloaded_error' }],
  );
  assert.deepEqual(read2({ type: 'brand_new_event', x: 1 }), [{ kind: 'unknown' }]);

  // Passive rate-limit headers (ignoring auth headers)
  const limits = anthropic.limitsFromHeaders({
    authorization: 'Bearer redacted-test-only',
    'anthropic-ratelimit-unified-5h-utilization': '0.42',
    'anthropic-ratelimit-unified-5h-reset': '1700003600',
    'anthropic-ratelimit-unified-5h-status': 'allowed',
    'anthropic-ratelimit-unified-7d-utilization': '0.15',
  });
  assert.deepEqual(limits, [{
    kind: 'limit',
    windows: [
      { window: '5h', usedPercent: 42, resetsAtUnixSec: 1700003600, status: 'allowed' },
      { window: '7d', usedPercent: 15, resetsAtUnixSec: null, status: null },
    ],
  }]);

  // Refusal back in Anthropic wire shape
  assert.deepEqual(anthropic.refuse('Say what this is for.'), {
    status: 403,
    body: {
      type: 'error',
      error: { type: 'permission_error', message: 'Say what this is for.' },
    },
  });
});
