import { test } from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import { brotliCompressSync, gzipSync } from 'node:zlib';
import { Nexus, UnsupportedStopError } from '../src/proxy/listen.mjs';
import {
  connectNexusRawStream,
  connectProxyRawStream,
  createRawStreamConsumer,
} from '../src/proxy/raw-stream.mjs';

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

test('UnsupportedStopError propagates through raw consumer for identity and gzip while normal listener faults stay isolated', async () => {
  for (const encoding of ['identity', 'gzip']) {
    const nexus = new Nexus();
    let ordinaryRan = 0;
    nexus.on('subagentStart', () => {
      ordinaryRan += 1;
      throw new Error('ordinary listener bug');
    });
    nexus.on('subagentStart', (call) => {
      call.stop('blocked without hook');
    });

    const consumer = createRawStreamConsumer(nexus);
    const sse = `data: ${JSON.stringify({
      candidates: [{ content: { parts: [{ functionCall: { id: 'fc_1', name: 'invoke_subagent', args: {} } }] } }],
    })}\n\n`;
    const body = encoding === 'gzip' ? gzipSync(Buffer.from(sse, 'utf8')) : Buffer.from(sse, 'utf8');

    await consumer.feedRecord({
      kind: 'start',
      number: 1,
      exchangeId: `ex_${encoding}`,
      path: '/v1internal:streamGenerateContent',
      caller: { agent: 'a1', session: 's1', program: 'antigravity' },
    });
    await consumer.feedRecord({
      kind: 'response_head',
      number: 2,
      exchangeId: `ex_${encoding}`,
      status: 200,
      headers: encoding === 'gzip' ? [['content-encoding', 'gzip']] : [],
    });

    await assert.rejects(
      async () => {
        await consumer.feedRecord({
          kind: 'response_piece',
          number: 3,
          exchangeId: `ex_${encoding}`,
          data: body.toString('base64'),
        });
        await consumer.feedRecord({ kind: 'end', number: 4, exchangeId: `ex_${encoding}`, ok: true, status: 200 });
      },
      (err) => err instanceof UnsupportedStopError,
      `expected UnsupportedStopError for encoding=${encoding}`,
    );
    assert.equal(ordinaryRan, 1, `ordinary listener must still run for encoding=${encoding}`);
  }
});

test('connectNexusRawStream and connectProxyRawStream surface UnsupportedStopError without replay', async () => {
  const sse = `data: ${JSON.stringify({
    candidates: [{ content: { parts: [{ functionCall: { id: 'fc_2', name: 'invoke_subagent', args: {} } }] } }],
  })}\n\n`;
  const recs = [
    { kind: 'start', number: 1, exchangeId: 'rpc_1', path: '/v1internal:streamGenerateContent', caller: { program: 'antigravity' } },
    { kind: 'response_head', number: 2, exchangeId: 'rpc_1', status: 200, headers: [] },
    { kind: 'response_piece', number: 3, exchangeId: 'rpc_1', data: Buffer.from(sse, 'utf8').toString('base64') },
    { kind: 'end', number: 4, exchangeId: 'rpc_1', ok: true, status: 200 },
  ];

  // 1. RPC pull connector must reject done and call onError once with no retry/replay.
  let rpcCalls = 0;
  const rpcErrors = [];
  const nexusRpc = new Nexus();
  nexusRpc.on('subagentStart', (call) => call.stop('nope'));
  const rpcHandle = connectNexusRawStream(nexusRpc, {
    retryDelayMs: 5,
    rpc: async (method) => {
      if (method === 'plugin.list') {
        return { plugins: [{ pluginId: 'nexus-proxy', enabled: true, running: true, capabilities: ['proxy.routing'] }] };
      }
      if (method === 'proxy.mode.get') {
        return { globalEnabled: true, proxyOn: true };
      }
      rpcCalls += 1;
      return { records: recs, lastNumber: 4 };
    },
    onError: (err) => rpcErrors.push(err),
  });
  await assert.rejects(() => rpcHandle.done, (err) => err instanceof UnsupportedStopError);
  assert.equal(rpcCalls, 1, 'RPC loop must not replay after UnsupportedStopError');
  assert.ok(rpcErrors.length === 1 && rpcErrors[0] instanceof UnsupportedStopError);

  // 2. Proxy HTTP NDJSON connector must reject done and call onError with no silent swallow.
  const proxyErrors = [];
  const server = http.createServer((_req, res) => {
    res.writeHead(200, { 'content-type': 'application/x-ndjson' });
    res.end(recs.map((r) => JSON.stringify(r)).join('\n') + '\n');
  });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  const { port } = server.address();
  try {
    const nexusProxy = new Nexus();
    nexusProxy.on('subagentStart', (call) => call.stop('nope'));
    const proxyHandle = connectProxyRawStream(nexusProxy, {
      url: `http://127.0.0.1:${port}`,
      onError: (err) => proxyErrors.push(err),
    });
    await assert.rejects(() => proxyHandle.done, (err) => err instanceof UnsupportedStopError);
    assert.ok(proxyErrors.length === 1 && proxyErrors[0] instanceof UnsupportedStopError);
  } finally {
    await new Promise((resolve) => server.close(resolve));
  }
});

test('gap resets decoder, request buffers, and exchange state so split Anthropic SSE never fabricates text', async () => {
  const nexus = new Nexus();
  const texts = [];
  nexus.on('text', (t) => texts.push(t.value));

  const consumer = createRawStreamConsumer(nexus, { maxOutputLength: 1024 });
  const before = Buffer.from('data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"before', 'utf8');
  const after = Buffer.from('after"}}\n\n', 'utf8');

  await consumer.feedRecord({
    kind: 'start',
    number: 1,
    exchangeId: 'gap_ex',
    path: '/v1/messages',
    caller: { agent: 'a1', session: 's1', program: 'claude' },
  });
  await consumer.feedRecord({
    kind: 'request_piece',
    number: 2,
    exchangeId: 'gap_ex',
    data: Buffer.from('{"messages":[{"role":"user","content":"part1', 'utf8').toString('base64'),
  });
  await consumer.feedRecord({
    kind: 'response_head',
    number: 3,
    exchangeId: 'gap_ex',
    status: 200,
    headers: [],
  });
  await consumer.feedRecord({
    kind: 'response_piece',
    number: 4,
    exchangeId: 'gap_ex',
    data: before.toString('base64'),
  });
  await consumer.feedRecord({ kind: 'gap', oldestAvailable: 10, requestedAfter: 4 });
  await consumer.feedRecord({
    kind: 'response_piece',
    number: 10,
    exchangeId: 'gap_ex',
    data: after.toString('base64'),
  });
  await consumer.feedRecord({ kind: 'end', number: 11, exchangeId: 'gap_ex', ok: true, status: 200 });

  assert.deepEqual(texts, []);
});

test('raw stream consumer enforces maxOutputLength on gzipped request and response bodies', async () => {
  const nexus = new Nexus();
  let reqMsgs = 0;
  let respBytes = 0;
  nexus.on('message', () => { reqMsgs += 1; });
  nexus.on('text', (t) => { respBytes += Buffer.byteLength(t.value, 'utf8'); });

  const consumer = createRawStreamConsumer(nexus, { maxOutputLength: 64 });
  const bigReq = gzipSync(Buffer.from(JSON.stringify({ messages: [{ role: 'user', content: 'x'.repeat(500) }] })));
  const bigResp = gzipSync(Buffer.from(`data: ${JSON.stringify({
    type: 'content_block_delta',
    index: 0,
    delta: { type: 'text_delta', text: 'y'.repeat(500) },
  })}\n\n`));

  await consumer.feedRecord({
    kind: 'start',
    number: 1,
    exchangeId: 'cap_ex',
    path: '/v1/messages',
    headers: [['content-encoding', 'gzip']],
    caller: { agent: 'a1', session: 's1', program: 'claude' },
  });
  await consumer.feedRecord({ kind: 'request_piece', number: 2, exchangeId: 'cap_ex', data: bigReq.toString('base64') });
  await consumer.feedRecord({
    kind: 'response_head',
    number: 3,
    exchangeId: 'cap_ex',
    status: 200,
    headers: [['content-encoding', 'gzip']],
  });
  await consumer.feedRecord({ kind: 'response_piece', number: 4, exchangeId: 'cap_ex', data: bigResp.toString('base64') });
  await consumer.feedRecord({ kind: 'end', number: 5, exchangeId: 'cap_ex', ok: true, status: 200 });

  assert.equal(reqMsgs, 0, 'oversized gzipped request must not be retained or emitted');
  assert.ok(respBytes <= 64, `expected response bytes <= 64, got ${respBytes}`);
});
