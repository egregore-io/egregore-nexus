import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { Client, Messaging, GatewayError, ProtocolError, TransportError } from '../src/index.mjs';

const fixture = JSON.parse(await readFile(new URL('../../fixtures/messaging.v1.json', import.meta.url), 'utf8'));
const camel = name => name.replace(/_([a-z])/gu, (_, letter) => letter.toUpperCase());
const options = kwargs => Object.fromEntries(Object.entries(kwargs).map(([key, value]) => [camel(key), value]));
const invoke = (client, entry, extra = {}) => client.messaging[camel(entry.call)](...entry.args, { ...options(entry.kwargs), ...extra });

/** A fake fetch that records every call and answers with `reply(url, init)`. */
function fake(reply) {
  const calls = [];
  const fetch = async (url, init) => { calls.push({ url, init }); return reply(url, init); };
  return { calls, fetch };
}
const respond = (status, body, raw) => new Response(raw ?? (body === undefined ? null : JSON.stringify(body)),
  { status, headers: { 'content-type': 'application/json' } });
const client = fetch => new Client(fixture.gateway, fixture.token, { fetch });
/** Never answers; rejects like fetch does once the request signal aborts (or at once if it already has). */
const hanging = (url, init) => new Promise((_, reject) => {
  if (init.signal.aborted) reject(init.signal.reason);
  else init.signal.addEventListener('abort', () => reject(init.signal.reason), { once: true });
});

for (const entry of fixture.cases) {
  test(`fixture case: ${entry.name}`, async () => {
    const { calls, fetch } = fake(() => respond(entry.response.status, entry.response.body));
    const nexus = client(fetch);
    try {
      assert.deepStrictEqual(await invoke(nexus, entry), entry.result);
      assert.equal(calls.length, 1);
      const [{ url, init }] = calls;
      const { method, path, query, body } = entry.request;
      assert.equal(init.method, method);
      assert.equal(url.origin, fixture.gateway);
      assert.equal(url.pathname, path);
      assert.deepStrictEqual(Object.fromEntries(url.searchParams), query);
      assert.equal(init.credentials, 'omit');
      assert.equal(init.redirect, 'manual');
      assert.ok(init.signal instanceof AbortSignal);
      const headers = Object.fromEntries(Object.entries(init.headers).map(([key, value]) => [key.toLowerCase(), value]));
      assert.equal(headers.authorization, `Bearer ${fixture.token}`);
      assert.equal(headers.accept, 'application/json');
      assert.equal(headers.cookie, undefined);
      if (body === null) {
        assert.equal(init.body, undefined);
        assert.equal(headers['content-type'], undefined);
      } else {
        assert.deepStrictEqual(JSON.parse(init.body), body);
        assert.equal(headers['content-type'], 'application/json');
      }
    } finally { await nexus.close(); }
  });
}

for (const entry of fixture.failures) {
  test(`fixture failure: ${entry.name}`, async () => {
    const { calls, fetch } = fake(() => respond(entry.response.status, entry.response.body, entry.raw));
    const nexus = client(fetch);
    try {
      const kind = { GatewayError, ProtocolError }[entry.error];
      await assert.rejects(invoke(nexus, entry), error => {
        assert.ok(error instanceof kind, `${error?.name}: ${error?.message}`);
        if (entry.status !== undefined) assert.equal(error.statusCode, entry.status);
        if ('code' in entry) {
          assert.equal(error.code ?? null, entry.code);
          assert.equal(error.remoteMessage ?? null, entry.remoteMessage);
          if (entry.remoteMessage) assert.ok(error.message.includes(entry.remoteMessage), error.message);
        }
        return true;
      });
      assert.equal(calls.length, 1, 'never retried');
    } finally { await nexus.close(); }
  });
}

for (const entry of fixture.invalid) {
  test(`fixture invalid: ${entry.name}`, async () => {
    const { calls, fetch } = fake(() => assert.fail('fetch must not be called'));
    const nexus = client(fetch);
    try {
      await assert.rejects(invoke(nexus, entry), TypeError);
      assert.equal(calls.length, 0);
    } finally { await nexus.close(); }
  });
}

test('more argument checks fail before any request', async () => {
  const { calls, fetch } = fake(() => assert.fail('fetch must not be called'));
  const bus = client(fetch).messaging;
  const bad = [
    () => bus.post('', 'x'), () => bus.post('t'.repeat(4097), 'x'), () => bus.post('t', 42),
    () => bus.post('t', 'x', { summary: 1 }), () => bus.post('t', 'x', { mention: 'ben' }), () => bus.post('t', 'x', { idempotencyKey: '' }),
    () => bus.read('m\u0000'), () => bus.threadHistory('t', { limit: 1.5 }), () => bus.threadHistory('t', { after: -1 }),
    () => bus.threadHistory('t', { after: 1, afterRowid: -1 }), () => bus.threadHistory('t', { after: 1, waitMs: 1.5 }),
    () => bus.threadHistory('t', { after: '' }), () => bus.createThread('ops', { members: 'ben' }),
    () => bus.createThread('ops', { members: [''] }), () => bus.addMember('t', ''), () => bus.whoami({ signal: 'no' }),
  ];
  for (const call of bad) await assert.rejects(call(), TypeError);
  assert.equal(calls.length, 0);
  assert.throws(() => new Messaging('not a function'), TypeError);
});

test('history accepts 0 and 30000 waitMs and bigint cursors', async () => {
  const { calls, fetch } = fake(() => respond(200, []));
  const bus = client(fetch).messaging;
  await bus.threadHistory('t', { after: 0, waitMs: 0 });
  await bus.dmHistory('ben', { after: 12345678901234567890n, waitMs: 30_000 });
  assert.deepStrictEqual(Object.fromEntries(calls[0].url.searchParams), { after: '0', waitMs: '0' });
  assert.deepStrictEqual(Object.fromEntries(calls[1].url.searchParams), { after: '12345678901234567890', waitMs: '30000' });
});

test('empty body is null; 202 is accepted; other 2xx and 3xx are GatewayError', async () => {
  let status = 202;
  const { fetch } = fake(() => new Response(null, { status, headers: status === 302 ? { location: 'http://elsewhere.test/' } : {} }));
  const bus = client(fetch).messaging;
  assert.equal(await bus.join('design'), null);
  for (status of [204, 302, 500]) {
    await assert.rejects(bus.leave('design'), error => error instanceof GatewayError && error.statusCode === status);
  }
});

test('non-2xx cancels the response body', async () => {
  let cancelled = false;
  const stream = new ReadableStream({ pull() {}, cancel() { cancelled = true; } });
  const { fetch } = fake(() => new Response(stream, { status: 403 }));
  await assert.rejects(client(fetch).messaging.whoami(), error => error instanceof GatewayError && error.statusCode === 403);
  assert.equal(cancelled, true);
});

test('T-898 r2: closing an error body cannot defer the settled status past the deadline', async () => {
  let release; let timer;
  const released = new Promise(resolve => { release = resolve; });
  const body = new ReadableStream({
    start(controller) { controller.enqueue(new Uint8Array(64 * 1024 + 1)); },
    cancel() { return released; },
  });
  const { calls, fetch } = fake(() => new Response(body, { status: 403 }));
  const nexus = client(fetch);
  const result = nexus.messaging.whoami().then(v => v, e => e);
  try {
    const value = await Promise.race([result, new Promise(resolve => {
      timer = setTimeout(() => resolve('GatewayError still pending after 1.5s'), 1500);
    })]);
    assert.ok(value instanceof GatewayError, String(value));
    assert.equal(value.statusCode, 403);
    assert.equal(calls.length, 1);
  } finally { clearTimeout(timer); release(); await result; await nexus.close(); }
});

test('response shape checks', async () => {
  let body;
  const { fetch } = fake(() => respond(200, body));
  const bus = client(fetch).messaging;
  for ([body] of [[[1]], [[null]], [{}], ['x']]) await assert.rejects(bus.threads(), ProtocolError);
  for ([body] of [[{ members: {} }], [[]], [null]]) await assert.rejects(bus.threadMembers('t'), ProtocolError);
  for ([body] of [[{ messageId: '' }], [{ messageId: 1 }], [[]], [null]]) await assert.rejects(bus.reply('x'), ProtocolError);
  for ([body] of [[[]], [null], ['me']]) await assert.rejects(bus.whoami(), ProtocolError);
  body = { created: true };
  assert.deepStrictEqual(await bus.createThread('ops'), { created: true }, 'commands return the parsed body as-is');
});

test('strict JSON: duplicate keys (also nested and escaped), invalid UTF-8, BOM and malformed text are ProtocolError', async () => {
  let raw;
  const { fetch } = fake(() => new Response(raw, { status: 200 }));
  const bus = client(fetch).messaging;
  for (raw of ['{"a":{"b":1,"b":2}}', '{"a":1,"\\u0061":2}', '[{"x":"a","x":"b"}]', '{"a":', 'NaN']) {
    await assert.rejects(bus.whoami(), ProtocolError, raw);
  }
  for (raw of [new Uint8Array([0x7b, 0xff, 0x7d]), new Uint8Array([0xef, 0xbb, 0xbf, 0x7b, 0x7d])]) {
    await assert.rejects(bus.whoami(), ProtocolError);
  }
  raw = '{"a":{"k":1},"b":{"k":2},"c":["k","k"],"k":"\\"k\\""}';
  assert.deepStrictEqual(await bus.whoami(), { a: { k: 1 }, b: { k: 2 }, c: ['k', 'k'], k: '"k"' });
});

test('8 MiB response cap is a ProtocolError and stops reading', async () => {
  const chunk = new Uint8Array(1024 * 1024).fill(0x20);
  let pulls = 0, cancelled = false;
  const stream = new ReadableStream({ pull(controller) { pulls++; controller.enqueue(chunk); }, cancel() { cancelled = true; } });
  const { fetch } = fake(() => new Response(stream, { status: 200 }));
  await assert.rejects(client(fetch).messaging.whoami(), /exceeds byte limit/u);
  assert.ok(pulls <= 10, `pulled ${pulls} chunks`);
  assert.equal(cancelled, true);
  const exact = new Uint8Array(8 * 1024 * 1024).fill(0x20); exact[0] = 0x7b; exact[exact.length - 1] = 0x7d;
  const ok = fake(() => new Response(exact, { status: 200 }));
  assert.deepStrictEqual(await client(ok.fetch).messaging.whoami(), {}, 'exactly 8 MiB is allowed');
});

test('close() aborts an in-flight call and refuses new ones', async () => {
  const { calls, fetch } = fake(hanging);
  const nexus = client(fetch);
  const pending = nexus.messaging.threadHistory('design', { after: 1, waitMs: 30_000 });
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(calls.length, 1);
  await nexus.close();
  await assert.rejects(pending, /client is closed/u);
  assert.equal(calls[0].init.signal.aborted, true);
  await assert.rejects(nexus.messaging.whoami(), /client is closed/u);
  assert.equal(calls.length, 1);
});

test('caller signal aborts the call with its own reason', async () => {
  const { fetch } = fake(hanging);
  const nexus = client(fetch);
  const controller = new AbortController();
  const pending = nexus.messaging.post('design', 'hello', { signal: controller.signal });
  const reason = new Error('caller gave up');
  controller.abort(reason);
  await assert.rejects(pending, error => error === reason);
  await assert.rejects(nexus.messaging.whoami({ signal: AbortSignal.abort() }), { name: 'AbortError' });
  await nexus.close();
});

test('35 s deadline aborts with a TransportError that says a send may have been accepted', async t => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const { fetch } = fake(hanging);
  const nexus = client(fetch);
  const pending = nexus.messaging.dm('ben', 'hi');
  await new Promise(resolve => setImmediate(resolve));
  t.mock.timers.tick(34_999);
  t.mock.timers.tick(1);
  await assert.rejects(pending, error => error instanceof TransportError && /deadline exceeded; a send may still have been accepted; not retried/u.test(error.message));
  await nexus.close();
});

test('network failure is a TransportError, not retried', async () => {
  const { calls, fetch } = fake(() => { throw new TypeError('fetch failed'); });
  await assert.rejects(client(fetch).messaging.publish('builds', 'green'), error => error instanceof TransportError && error.cause instanceof TypeError);
  assert.equal(calls.length, 1);
});

test('the token is not reachable from the messaging surface', () => {
  const nexus = client(async () => respond(200, {}));
  assert.ok(nexus.messaging instanceof Messaging);
  assert.doesNotMatch(JSON.stringify(nexus) + JSON.stringify(nexus.messaging) + Object.keys(nexus.messaging).join(), new RegExp(fixture.token, 'u'));
});
