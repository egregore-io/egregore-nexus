import { test } from 'node:test';
import assert from 'node:assert/strict';
import * as zlib from 'node:zlib';
import {
  createStreamDecoder,
  decodeBody,
  encodeBody,
  encodeModifiedRequest,
} from '../src/shape/codec.mjs';
import { Nexus } from '../src/proxy/listen.mjs';
import { createRawStreamConsumer } from '../src/proxy/raw-stream.mjs';

test('streaming decoder inflates gzip, deflate, br, and zstd as pieces arrive', async () => {
  const plain = Buffer.from('data: {"text":"Grüße 🚀"}\n\n'.repeat(16), 'utf8');
  const cases = [
    ['gzip', zlib.gzipSync(plain)],
    ['x-gzip', zlib.gzipSync(plain)],
    ['deflate', zlib.deflateSync(plain)],
    ['br', zlib.brotliCompressSync(plain)],
    ['zstd', zlib.zstdCompressSync(plain)],
  ];

  for (const [enc, compressed] of cases) {
    const out = [];
    let receivedBeforeEnd = 0;
    const dec = createStreamDecoder(enc, (bytes) => {
      out.push(Buffer.from(bytes));
      receivedBeforeEnd += bytes.byteLength;
    });
    assert.equal(dec.known, true, enc);
    for (let i = 0; i < compressed.length; i += 7) {
      await dec.push(compressed.subarray(i, i + 7), i);
    }
    const midBytes = receivedBeforeEnd;
    await dec.end();
    assert.equal(Buffer.concat(out).toString('utf8'), plain.toString('utf8'), enc);
    assert.ok(midBytes > 0, `${enc} should emit decoded bytes while pieces arrive`);
  }
});

test('unknown encoding hands on original unchanged and corrupt bytes never throw', async () => {
  const original = Buffer.from('opaque-payload', 'utf8');
  const out = [];
  const dec = createStreamDecoder('mystery-codec', (b) => out.push(Buffer.from(b)));
  assert.equal(dec.known, false);
  await dec.push(original, 1);
  await dec.end(2);
  assert.deepEqual(Buffer.concat(out), original);

  // Corrupt gzip never throws
  const bad = [];
  const decBad = createStreamDecoder('gzip', (b) => bad.push(Buffer.from(b)));
  await decBad.push(Buffer.from('not valid gzip bytes'), 1);
  await decBad.end(2);
  assert.equal(bad.length, 0);

  // One-shot unknown & corrupt fallback
  assert.deepEqual(decodeBody(original, 'mystery-codec'), original);
  assert.deepEqual(decodeBody(Buffer.from('not gzip'), 'gzip'), Buffer.from('not gzip'));
});

test('modified request re-encodes in its original encoding with exact content-length', () => {
  for (const enc of ['gzip', 'deflate', 'br', 'zstd', '']) {
    const headers = enc
      ? [['Content-Type', 'application/json'], ['Content-Encoding', enc], ['Content-Length', '9999']]
      : { 'Content-Type': 'application/json', 'Content-Length': '9999' };
    const modified = JSON.stringify({ model: 'gpt-5.4', input: 'updated Grüße 🚀' });
    const res = encodeModifiedRequest(modified, headers);
    const roundTripped = decodeBody(res.body, enc).toString('utf8');
    assert.equal(roundTripped, modified, enc || 'identity');

    const cl = Array.isArray(res.headers)
      ? res.headers.find(([k]) => k.toLowerCase() === 'content-length')?.[1]
      : res.headers['content-length'];
    assert.equal(cl, String(res.body.byteLength), enc || 'identity');
  }
  assert.deepEqual(encodeBody(Buffer.from('raw'), 'unknown-enc'), Buffer.from('raw'));
});

test('raw stream consumer decodes zstd request and zstd Codex response while pieces arrive', async () => {
  const nexus = new Nexus();
  const events = [];
  nexus.on('text', (t) => events.push(`text:${t.number}:${t.value}`));
  nexus.on('usage', (u) => events.push(`usage:${u.input}+${u.output}`));

  const consumer = createRawStreamConsumer(nexus);
  const reqZstd = zlib.zstdCompressSync(Buffer.from(JSON.stringify({ model: 'gpt-5.4', input: 'hi' })));
  const respSse = [
    'data: {"type":"response.output_text.delta","delta":"Codex zstd 🚀"}\n\n',
    'data: {"type":"response.completed","response":{"usage":{"input_tokens":20,"output_tokens":5}}}\n\n',
  ].join('');
  const respZstd = zlib.zstdCompressSync(Buffer.from(respSse, 'utf8'));

  await consumer.feedRecord({
    kind: 'start',
    number: 1,
    exchangeId: 'z_1',
    path: '/backend-api/codex/responses',
    headers: [['content-encoding', 'zstd']],
    caller: { agent: 'a1', session: 's1', program: 'codex', model: 'gpt-5.4', login: 'codex-1' },
  });
  await consumer.feedRecord({ kind: 'request_piece', number: 2, exchangeId: 'z_1', data: reqZstd.toString('base64') });
  await consumer.feedRecord({
    kind: 'response_head',
    number: 3,
    exchangeId: 'z_1',
    status: 200,
    headers: [['content-encoding', 'zstd']],
  });
  await consumer.feedRecord({ kind: 'response_piece', number: 4, exchangeId: 'z_1', data: respZstd.toString('base64') });
  await consumer.feedRecord({ kind: 'end', number: 5, exchangeId: 'z_1', ok: true, status: 200 });

  assert.deepEqual(events, ['text:4:Codex zstd 🚀', 'usage:20+5']);
});

test('streaming gzip decoder enforces cumulative maxOutputLength before emitting', async () => {
  const payload = Buffer.alloc(500, 0x61); // 500 bytes of 'a'
  const gz = zlib.gzipSync(payload);
  let total = 0;
  const decoder = createStreamDecoder('gzip', (chunk) => {
    total += chunk.byteLength;
  }, { maxOutputLength: 64 });

  // Feed in tiny 4-byte slices to ensure cumulative accounting across multiple chunks.
  for (let i = 0; i < gz.length; i += 4) {
    await decoder.push(gz.subarray(i, i + 4), i);
  }
  await decoder.end(gz.length);

  assert.ok(total <= 64, `expected decoded bytes <= 64, got ${total}`);

  // Also verify one-shot decodeBody respects maxOutputLength.
  assert.deepEqual(decodeBody(gz, 'gzip', { maxOutputLength: 64 }), gz);
});
