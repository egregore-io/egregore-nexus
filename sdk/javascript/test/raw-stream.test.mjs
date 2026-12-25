import { test } from 'node:test';
import assert from 'node:assert/strict';
import { brotliCompressSync, gzipSync } from 'node:zlib';
import { Nexus } from '../src/proxy/listen.mjs';
import { createRawStreamConsumer } from '../src/proxy/raw-stream.mjs';

test('raw stream consumer reads 5-kind NDJSON with base64 chunks, gzip/br decoding, caller resolution, and gap markers', async () => {
  const nexus = new Nexus();
  const seen = [];
  const gaps = [];

  nexus.on('message', (m) => seen.push(`msg:${m.role}:${m.text}`));
  nexus.on('text', (t) => seen.push(`text:${t.caller.program}:${t.value}`));
  nexus.on('toolCall', (c) => seen.push(`tool:${c.tool}:${JSON.stringify(c.input)}`));
  nexus.on('usage', (u) => seen.push(`usage:${u.input}+${u.output}`));
  nexus.on('limit', (l) => seen.push(`limit:${l.windows[0]?.usedPercent}`));

  const consumer = createRawStreamConsumer(nexus, {
    after: 0,
    resolveCaller: ({ bindingId }) => (bindingId === 'b_1'
      ? { agent: 'builder', session: 's_1', program: 'claude', model: 'opus', login: 'sub-1' }
      : undefined),
    onGap: (g) => gaps.push(g),
  });

  const reqBody = Buffer.from(JSON.stringify({
    model: 'claude-opus-4-6',
    messages: [{ role: 'user', content: 'Hello from raw stream' }],
  }), 'utf8');

  const sseBody = [
    { type: 'message_start', message: { id: 'm_1', usage: { input_tokens: 100 } } },
    { type: 'content_block_delta', index: 0, delta: { type: 'text_delta', text: 'Grüße 🚀' } },
    { type: 'content_block_start', index: 1, content_block: { type: 'tool_use', id: 'tu_1', name: 'Bash' } },
    { type: 'content_block_delta', index: 1, delta: { type: 'input_json_delta', partial_json: '{"cmd":"ls"}' } },
    { type: 'content_block_stop', index: 1 },
    { type: 'message_delta', usage: { output_tokens: 25 } },
  ].map((e) => `data: ${JSON.stringify(e)}\n\n`).join('');

  const gz = gzipSync(Buffer.from(sseBody, 'utf8'));
  const mid = Math.floor(gz.length / 2);

  const records = [
    { kind: 'gap', oldestAvailable: 10, requestedAfter: 0 },
    { kind: 'start', number: 10, exchangeId: 'ex_1', bindingId: 'b_1', ts: 1000, method: 'POST', path: '/v1/messages', query: '', headers: [['content-type', 'application/json']] },
    { kind: 'request_piece', number: 11, exchangeId: 'ex_1', bindingId: 'b_1', ts: 1001, data: reqBody.toString('base64') },
    { kind: 'response_head', number: 12, exchangeId: 'ex_1', bindingId: 'b_1', ts: 1002, status: 200, headers: [['content-encoding', 'gzip'], ['anthropic-ratelimit-unified-5h-utilization', '0.33']] },
    { kind: 'response_piece', number: 13, exchangeId: 'ex_1', bindingId: 'b_1', ts: 1003, data: gz.subarray(0, mid).toString('base64') },
    { kind: 'response_piece', number: 14, exchangeId: 'ex_1', bindingId: 'b_1', ts: 1004, data: gz.subarray(mid).toString('base64') },
    { kind: 'end', number: 15, exchangeId: 'ex_1', bindingId: 'b_1', ts: 1005, ok: true, status: 200 },
  ];

  // Feed as an async NDJSON stream cut into arbitrary 17-byte slices
  const ndjson = Buffer.from(records.map((r) => JSON.stringify(r)).join('\n') + '\n', 'utf8');
  async function* chunks() {
    for (let i = 0; i < ndjson.length; i += 17) {
      yield ndjson.subarray(i, i + 17);
    }
  }
  await consumer.consume(chunks());

  assert.equal(consumer.lastNumber, 15);
  assert.deepEqual(gaps, [{ kind: 'gap', oldestAvailable: 10, requestedAfter: 0 }]);
  assert.deepEqual(seen, [
    'limit:33',
    'msg:user:Hello from raw stream',
    'msg:assistant:',
    'text:claude:Grüße 🚀',
    'tool:Bash:{"cmd":"ls"}',
    'usage:100+25',
  ]);

  // Also test brotli response decoding on OpenAI Responses
  const brSse = 'data: {"type":"response.output_text.delta","delta":"Brotli ok"}\n\n';
  const br = brotliCompressSync(Buffer.from(brSse, 'utf8'));
  await consumer.feedRecord({ kind: 'start', number: 16, exchangeId: 'ex_2', path: '/backend-api/codex/responses', caller: { program: 'hermes' } });
  await consumer.feedRecord({ kind: 'response_head', number: 17, exchangeId: 'ex_2', status: 200, headers: [['content-encoding', 'br']] });
  await consumer.feedRecord({ kind: 'response_piece', number: 18, exchangeId: 'ex_2', data: br.toString('base64') });
  await consumer.feedRecord({ kind: 'end', number: 19, exchangeId: 'ex_2', ok: true, status: 200 });

  assert.equal(consumer.lastNumber, 19);
  assert.ok(seen.includes('text:hermes:Brotli ok'));
});
