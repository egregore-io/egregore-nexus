import { test } from 'node:test';
import assert from 'node:assert/strict';
import {
  EVENT_KINDS,
  UNKNOWN,
  makeEvent,
  normalizeCaller,
} from '../src/shape/events.mjs';
import { createStreamFramer, safeJson } from '../src/shape/sse.mjs';
import {
  errorKindFromStatus,
  matchesFormatPath,
  parseRetryAfterMs,
} from '../src/formats/format.mjs';

test('one shape covers all event kinds with agent, session, number, caller, and original', () => {
  assert.deepEqual(EVENT_KINDS, [
    'message',
    'text',
    'thinking',
    'toolCall',
    'usage',
    'limit',
    'error',
    'unknown',
  ]);

  const raw = { rawField: 42 };
  const caller = {
    agent: 'builder',
    session: 's_1',
    program: 'hermes',
    model: 'gpt-5',
    login: 'codex-main',
    labels: { job: 'review' },
  };
  const stopped = [];
  const ev = makeEvent(
    { kind: 'toolCall', id: 'tc_1', tool: 'Bash', input: { command: 'ls' } },
    { number: 7, caller, original: raw, stop: (r) => stopped.push(r) },
  );

  assert.equal(ev.kind, 'toolCall');
  assert.equal(ev.agent, 'builder');
  assert.equal(ev.session, 's_1');
  assert.equal(ev.number, 7);
  assert.deepEqual(ev.caller, caller);
  assert.strictEqual(ev.original, raw);
  assert.equal(ev.label('job'), 'review');
  assert.equal(ev.label('missing'), undefined);
  ev.stop('missing label');
  assert.deepEqual(stopped, ['missing label']);
});

test('missing caller fields default to unknown and makeEvent never throws', () => {
  const c = normalizeCaller({ agent: '  ', program: 'claude' });
  assert.deepEqual(c, {
    agent: UNKNOWN,
    session: UNKNOWN,
    program: 'claude',
    model: UNKNOWN,
    login: UNKNOWN,
    labels: {},
  });

  const ev = makeEvent(null, {
    number: Number.NaN,
    original: 'raw',
    stop: () => { throw new Error('boom'); },
  });
  assert.equal(ev.kind, 'unknown');
  assert.equal(ev.agent, UNKNOWN);
  assert.equal(ev.session, UNKNOWN);
  assert.equal(ev.number, 0);
  assert.equal(ev.original, 'raw');
});

test('safeJson never throws on broken JSON', () => {
  assert.deepEqual(safeJson('{"a":1}'), { a: 1 });
  assert.deepEqual(safeJson(''), {});
  assert.equal(safeJson('{broken'), '{broken');
});

test('stream framer reassembles SSE cut byte-by-byte inside multi-byte UTF-8 characters', () => {
  const sse = 'event: content_block_delta\r\ndata: {"text":"Grüße 🚀"}\r\n\r\ndata: [DONE]\r\n\r\n';
  const bytes = Buffer.from(sse, 'utf8');
  const framer = createStreamFramer();
  const received = [];
  for (const b of bytes) {
    received.push(...framer.push(Uint8Array.of(b)));
  }
  received.push(...framer.end());
  assert.equal(received.length, 1);
  assert.deepEqual(received[0].payload, { text: 'Grüße 🚀' });
});

test('data-driven format path matching and header helpers', () => {
  assert.equal(matchesFormatPath('anthropic', '/v1/messages'), true);
  assert.equal(matchesFormatPath('anthropic', '/v1/messages?beta=true'), true);
  assert.equal(matchesFormatPath('openai', '/backend-api/codex/responses'), true);
  assert.equal(matchesFormatPath('openai', '/v1/chat/completions'), true);
  assert.equal(matchesFormatPath('google', '/v1internal:streamGenerateContent'), true);
  assert.equal(matchesFormatPath('google', '/v1/models/gemini:generateContent'), true);
  assert.equal(matchesFormatPath('anthropic', '/something/new'), false);

  assert.equal(parseRetryAfterMs({ 'Retry-After': '4' }), 4000);
  assert.equal(parseRetryAfterMs({ 'retry-after': '999999999999' }), 3_600_000);
  assert.equal(parseRetryAfterMs({ 'retry-after': 'soon' }), undefined);
  assert.equal(errorKindFromStatus(429), 'rate_limit');
  assert.equal(errorKindFromStatus(529), 'overload');
  assert.equal(errorKindFromStatus(500), 'server_error');
  assert.equal(errorKindFromStatus(200), undefined);
});
