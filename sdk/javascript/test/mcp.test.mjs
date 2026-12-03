import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { Client, GatewayError, Mcp, McpError, McpProviderError, ProtocolError } from '../src/index.mjs';

const FIXTURE = JSON.parse(await readFile(new URL('../../fixtures/mcp.v1.json', import.meta.url), 'utf8'));
const ERRORS = { McpError, GatewayError, ProtocolError };
const camel = key => key.replace(/_([a-z])/gu, (_, c) => c.toUpperCase());
const json = (status, body) => new Response(JSON.stringify(body), { status, headers: { 'content-type': 'application/json' } });

/** A Client whose fetch answers with `responses` in order and records each request. */
function make(...responses) {
  const requests = [];
  const fetch = async (url, init) => {
    requests.push({ url: String(url), init, body: JSON.parse(init.body) });
    const next = responses.shift();
    if (next instanceof Error) throw next;
    return typeof next === 'function' ? next(init) : next;
  };
  const client = new Client(FIXTURE.gateway, FIXTURE.token, { fetch });
  return { client, requests };
}

function assertWire(request, expected) {
  assert.equal(request.init.method, expected.method);
  assert.equal(request.url, FIXTURE.gateway + expected.path);
  assert.equal(request.init.headers.Authorization, `Bearer ${FIXTURE.token}`);
  assert.equal(request.init.headers.Accept, 'application/json');
  assert.equal(request.init.headers['Content-Type'], 'application/json');
  assert.equal(request.init.credentials, 'omit');
  assert.equal(request.init.redirect, 'manual');
  assert.deepEqual(request.body, expected.body);
}

for (const fixtureCase of FIXTURE.cases) {
  test(`fixture: ${fixtureCase.name}`, async () => {
    const { client, requests } = make(...fixtureCase.exchanges.map(x => json(x.response.status, x.response.body)));
    const options = Object.fromEntries(Object.entries(fixtureCase.kwargs).map(([k, v]) => [camel(k), v]));
    const args = fixtureCase.call === 'call' ? [fixtureCase.args[0], fixtureCase.args[1], options] : [options];
    const call = client.mcp[fixtureCase.call](...args);
    if (fixtureCase.error) {
      const expected = fixtureCase.error;
      await assert.rejects(call, error => {
        assert.ok(error instanceof ERRORS[expected.type], `${error}`);
        if ('code' in expected) {
          assert.equal(error.code, expected.code); assert.equal(error.remoteMessage, expected.message);
          assert.deepEqual(error.data, expected.data);
        }
        if ('status' in expected) assert.equal(error.statusCode, expected.status);
        return true;
      });
    } else {
      assert.deepEqual(await call, fixtureCase.result);
    }
    assert.equal(requests.length, fixtureCase.exchanges.length);
    requests.forEach((request, i) => assertWire(request, fixtureCase.exchanges[i].request));
  });
}

test('client.mcp is an Mcp and ids increase per client', async () => {
  const reply = id => json(200, { jsonrpc: '2.0', id, result: { tools: [] } });
  const { client, requests } = make(reply(1), reply(2));
  assert.ok(client.mcp instanceof Mcp);
  await client.mcp.tools(); await client.mcp.tools();
  assert.deepEqual(requests.map(r => r.body.id), [1, 2]);
});

test('arguments are validated before any request', async () => {
  const { client, requests } = make();
  for (const args of [[''], [1], ['a\nb'], ['x', []], ['x', 'a'], ['x', {}, { idempotencyKey: '' }]]) {
    await assert.rejects(client.mcp.call(...args), TypeError, JSON.stringify(args));
  }
  assert.equal(requests.length, 0);
});

test('envelope problems are protocol errors', async () => {
  const bad = [
    () => new Response('not json', { status: 200 }),
    () => new Response(new Uint8Array([0xff, 0xfe]), { status: 200 }),
    () => new Response('', { status: 200 }),
    () => json(200, [1]),
    () => json(200, { jsonrpc: '1.0', id: 1, result: { tools: [] } }),
    () => json(200, { jsonrpc: '2.0', id: 1 }),
    () => json(200, { jsonrpc: '2.0', id: 1, error: { code: 'x', message: 'm' } }),
    () => json(200, { jsonrpc: '2.0', id: 1, error: { code: 1, message: 'm' }, result: {} }),
    () => json(200, { jsonrpc: '2.0', id: 1, result: { tools: [], nextCursor: 3 } }),
    () => json(200, { jsonrpc: '2.0', id: true, result: { tools: [] } }),
    // The same strict decode as Messaging: no BOM, no duplicate keys.
    () => new Response(`\uFEFF${JSON.stringify({ jsonrpc: '2.0', id: 1, result: { tools: [] } })}`, { status: 200 }),
    () => new Response('{"jsonrpc":"2.0","id":1,"id":1,"result":{"tools":[]}}', { status: 200 }),
  ];
  for (const response of bad) {
    const { client } = make(response());
    await assert.rejects(client.mcp.tools(), ProtocolError);
  }
});

test('a body whose cancel rejects still clears the deadline timer', async t => {
  const realSet = globalThis.setTimeout, realClear = globalThis.clearTimeout;
  const deadlines = [], cleared = new Set();
  globalThis.setTimeout = (fn, ms, ...rest) => { const id = realSet(fn, ms, ...rest); if (ms === 65_000) deadlines.push(id); return id; };
  globalThis.clearTimeout = id => { cleared.add(id); realClear(id); };
  t.after(() => { globalThis.setTimeout = realSet; globalThis.clearTimeout = realClear; });
  const bytes = new TextEncoder().encode(JSON.stringify({ jsonrpc: '2.0', id: 1, result: { tools: [] } }));
  let reads = 0;
  const failingCancel = async () => { throw new Error('cancel failed'); };
  const body = { getReader: () => ({ read: async () => (reads++ ? { done: true } : { done: false, value: bytes }), cancel: failingCancel, releaseLock() {} }) };
  const ok = make({ status: 200, body });
  assert.deepEqual(await ok.client.mcp.tools(), []);
  const refused = make({ status: 503, body: { cancel: failingCancel } });
  await assert.rejects(refused.client.mcp.tools(), error => error instanceof GatewayError && error.statusCode === 503);
  assert.equal(deadlines.length, 2);
  assert.ok(deadlines.every(id => cleared.has(id)));
});

test('redirects are not followed and transport failures propagate', async () => {
  const redirected = make(new Response(null, { status: 307, headers: { location: 'http://elsewhere.test/api/mcp' } }));
  await assert.rejects(redirected.client.mcp.tools(), error => error instanceof GatewayError && error.statusCode === 307);
  const broken = make(new TypeError('fetch failed'));
  await assert.rejects(broken.client.mcp.call('post', {}), TypeError);
});

test('caller signal aborts the request and close() fences further calls', async () => {
  const hanging = init => new Promise((_, reject) => init.signal.addEventListener('abort', () => reject(init.signal.reason), { once: true }));
  const { client } = make(hanging, hanging);
  const controller = new AbortController();
  const pending = client.mcp.tools({ signal: controller.signal });
  controller.abort();
  await assert.rejects(pending);
  const second = client.mcp.call('post', {});
  await client.close();
  await assert.rejects(second);
  await assert.rejects(client.mcp.tools(), /client is closed/u);
});

// --- provider half: tool() and serve() ---------------------------------------------------------

const PROVIDER = FIXTURE.provider;
const REGISTER = '/api/v1/mcp/providers';
const BASE = '/api/v1/mcp/providers/notes';
const POLL = `${BASE}/invocations/poll`, HEARTBEAT = `${BASE}/heartbeat`, RESULT = id => `${BASE}/invocations/${id}/result`;
const reply = spec => new Response('body' in spec ? JSON.stringify(spec.body) : null, { status: spec.status, headers: { 'content-type': 'application/json' } });
const invocation = (requestId = 'req_1', deadlineInMs = 10_000, overrides = {}, omit = []) => {
  const payload = { ...PROVIDER.invocation, requestId, deadlineAtMs: Date.now() + deadlineInMs, ...overrides };
  for (const key of omit) delete payload[key];
  return json(200, payload);
};
const turn = () => new Promise(resolve => setImmediate(resolve));
const turns = async (n = 10) => { for (let i = 0; i < n; i += 1) await turn(); };
/** Lets pending work run, advances mocked setTimeout by `ms`, then lets it run again. */
async function advance(t, ms) { await turns(); t.mock.timers.tick(ms); await turns(); }
const hang = init => new Promise((_, reject) => {
  if (init.signal.aborted) reject(init.signal.reason);
  init.signal.addEventListener('abort', () => reject(init.signal.reason), { once: true });
});
async function until(predicate, timeoutMs = 3000) {
  const deadline = Date.now() + timeoutMs;
  while (!predicate()) {
    if (Date.now() > deadline) throw new Error('condition not reached');
    await turn();
  }
}

/** Provider routes answered from per-route queues. Without a queued answer a poll hangs until
 * aborted; heartbeat, result and DELETE answer with the fixture's success shapes. */
function fakeGateway() {
  const requests = [], queues = new Map();
  const queue = (method, path, ...responses) => queues.set(`${method} ${path}`, [...(queues.get(`${method} ${path}`) ?? []), ...responses]);
  queue('POST', REGISTER, reply(PROVIDER.register.response));
  const fetch = async (url, init) => {
    const parsed = new URL(url);
    requests.push({ method: init.method, path: parsed.pathname, raw: parsed.pathname + parsed.search, init, body: init.body === undefined ? undefined : JSON.parse(init.body) });
    const key = `${init.method} ${parsed.pathname}`;
    let item = queues.get(key)?.shift();
    if (item === undefined) {
      if (key === `POST ${POLL}`) {
        item = () => new Promise((_, reject) => {
          if (init.signal.aborted) reject(init.signal.reason);
          init.signal.addEventListener('abort', () => reject(init.signal.reason), { once: true });
        });
      } else if (key === `POST ${HEARTBEAT}`) item = reply(PROVIDER.heartbeat.response);
      else if (init.method === 'POST' && parsed.pathname.endsWith('/result')) item = reply(PROVIDER.result.response);
      else if (init.method === 'DELETE') item = reply(PROVIDER.unregister.response);
      else throw new Error(`unexpected request ${key}`);
    }
    if (item instanceof Error) throw item;
    return typeof item === 'function' ? item(init) : item;
  };
  const calls = (method, path) => requests.filter(r => r.method === method && r.path === path);
  const replace = (method, path, ...responses) => queues.set(`${method} ${path}`, responses);
  return { fetch, requests, queue, replace, calls };
}

function provider({ behaviour = () => '2 hits' } = {}) {
  const gateway = fakeGateway();
  const client = new Client(FIXTURE.gateway, FIXTURE.token, { fetch: gateway.fetch });
  const seen = [];
  const state = { behaviour };
  for (const spec of PROVIDER.tools) {
    const options = { description: spec.description, effect: spec.effect };
    if (spec.input_schema) options.inputSchema = spec.input_schema;
    if (spec.title) options.title = spec.title;
    if (spec.timeout_ms) options.timeoutMs = spec.timeout_ms;
    client.mcp.tool(spec.name, options, (args, ctx) => { seen.push({ args, ctx }); return state.behaviour(args, ctx); });
  }
  const controller = new AbortController();
  const serve = (options = {}) => client.mcp.serve(PROVIDER.serve.providerId, {
    displayName: PROVIDER.serve.displayName, version: PROVIDER.serve.version, leaseTtlSec: PROVIDER.serve.leaseTtlSec, signal: controller.signal, ...options });
  const results = (id = 'req_1') => gateway.calls('POST', RESULT(id));
  return { gateway, client, seen, state, controller, serve, results };
}

function assertProviderWire(request, expected) {
  assert.equal(request.method, expected.method);
  assert.equal(request.raw, expected.path);
  assert.equal(request.init.headers.Authorization, `Bearer ${FIXTURE.token}`);
  assert.equal(request.init.credentials, 'omit');
  assert.equal(request.init.redirect, 'manual');
  if ('body' in expected) { assert.equal(request.init.headers['Content-Type'], 'application/json'); assert.deepEqual(request.body, expected.body); }
}

test('provider: register, heartbeat cadence, poll and unregister wire', async t => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const p = provider();
  p.gateway.queue('POST', POLL, reply(PROVIDER.poll.idle));
  const serving = p.serve();
  await until(() => p.gateway.calls('POST', POLL).length === 2);
  assertProviderWire(p.gateway.calls('POST', REGISTER)[0], PROVIDER.register.request);
  for (const poll of p.gateway.calls('POST', POLL)) assertProviderWire(poll, PROVIDER.poll.request);
  const interval = PROVIDER.heartbeatIntervalSec * 1000;
  t.mock.timers.tick(interval - 1); await turn();
  assert.equal(p.gateway.calls('POST', HEARTBEAT).length, 0);
  t.mock.timers.tick(1);
  await until(() => p.gateway.calls('POST', HEARTBEAT).length === 1);
  assertProviderWire(p.gateway.calls('POST', HEARTBEAT)[0], PROVIDER.heartbeat.request);
  for (let i = 0; i < 5; i += 1) await turn();
  t.mock.timers.tick(interval);
  await until(() => p.gateway.calls('POST', HEARTBEAT).length === 2);
  p.controller.abort();
  assert.equal(await serving, undefined);
  assertProviderWire(p.gateway.requests.at(-1), PROVIDER.unregister.request);
});

test('provider: poll 204 then 200 calls the handler with arguments and caller', async () => {
  const p = provider();
  p.gateway.queue('POST', POLL, reply(PROVIDER.poll.idle), invocation());
  const serving = p.serve();
  await until(() => p.results().length === 1);
  const [{ args, ctx }] = p.seen;
  assert.deepEqual(args, PROVIDER.invocation.arguments);
  assert.deepEqual(ctx.caller, PROVIDER.invocation.caller);
  assert.deepEqual([ctx.requestId, ctx.toolId, ctx.providerId, ctx.registrationId, ctx.idempotencyKey, ctx.timeoutMs], ['req_1', 'search', 'notes', 'reg_1', 'k1', 5000]);
  assert.ok(Number.isSafeInteger(ctx.deadlineAtMs) && ctx.signal instanceof AbortSignal && !ctx.signal.aborted);
  assert.ok(Object.isFrozen(ctx));
  assertProviderWire(p.results()[0], { ...PROVIDER.result.request, body: PROVIDER.results[0].body });
  p.controller.abort(); await serving;
});

for (const fixtureCase of PROVIDER.results) {
  test(`provider result: ${fixtureCase.name}`, async () => {
    const handler = fixtureCase.handler;
    const p = provider({ behaviour: Object.hasOwn(handler, 'raises') ? () => { throw new Error(handler.raises); } : () => structuredClone(handler.returns) });
    const overrides = fixtureCase.invocation ?? {};
    p.gateway.queue('POST', POLL, invocation('req_1', 10_000, overrides));
    const serving = p.serve();
    await until(() => p.results().length === 1);
    assert.deepEqual(p.results()[0].body, fixtureCase.body);
    p.controller.abort(); await serving;
  });
}

test('provider: a deadline already passed is a timeout result without calling the handler', async () => {
  const p = provider();
  p.gateway.queue('POST', POLL, invocation('req_1', -1));
  const serving = p.serve();
  await until(() => p.results().length === 1);
  assert.equal(p.seen.length, 0);
  assert.deepEqual(p.results()[0].body, { registrationId: 'reg_1', isError: true, content: [{ type: 'text', text: PROVIDER.timeoutText }] });
  p.controller.abort(); await serving;
});

test('provider: a handler past its deadline is aborted and reported as a timeout', async () => {
  let signal;
  const p = provider({ behaviour: (args, ctx) => { signal = ctx.signal; return new Promise(() => {}); } });
  p.gateway.queue('POST', POLL, invocation('req_1', 50));
  const serving = p.serve();
  await until(() => p.results().length === 1);
  assert.equal(signal.aborted, true);
  assert.equal(p.results()[0].body.content[0].text, PROVIDER.timeoutText);
  p.controller.abort(); await serving;
});

for (const gone of PROVIDER.gone) {
  test(`provider: ${gone.status} ${gone.body.error.code} registers again and polling continues`, async () => {
    const p = provider();
    p.gateway.queue('POST', REGISTER, reply(PROVIDER.reregister.response));
    p.gateway.queue('POST', POLL, reply(PROVIDER.poll.idle), reply(gone), invocation('req_1', 10_000, { registrationId: 'reg_2' }));
    const serving = p.serve();
    await until(() => p.results().length === 1);
    assert.equal(p.gateway.calls('POST', REGISTER).length, 2);
    assert.deepEqual(p.gateway.calls('POST', POLL).slice(0, 3).map(r => r.body.registrationId), ['reg_1', 'reg_1', 'reg_2']);
    assert.equal(p.results()[0].body.registrationId, 'reg_2');
    p.controller.abort(); await serving;
    assert.equal(p.gateway.requests.at(-1).raw, '/api/v1/mcp/providers/notes?registrationId=reg_2');
  });
}

test('provider: a lost lease seen by the heartbeat registers again', async t => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const p = provider();
  p.gateway.queue('POST', REGISTER, reply(PROVIDER.reregister.response));
  p.gateway.queue('POST', POLL, reply(PROVIDER.poll.idle));
  p.gateway.queue('POST', HEARTBEAT, reply(PROVIDER.gone[1]));
  const serving = p.serve();
  await until(() => p.gateway.calls('POST', POLL).length === 2);
  t.mock.timers.tick(PROVIDER.heartbeatIntervalSec * 1000);
  await until(() => p.gateway.calls('POST', REGISTER).length === 2);
  for (let i = 0; i < 5; i += 1) await turn();
  t.mock.timers.tick(PROVIDER.heartbeatIntervalSec * 1000);
  await until(() => p.gateway.calls('POST', HEARTBEAT).length === 2);
  assert.equal(p.gateway.calls('POST', HEARTBEAT)[1].body.registrationId, 'reg_2');
  p.controller.abort(); await serving;
});

test('provider: after a Gateway restart a conflicting old lease is waited out once', async t => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const p = provider();
  p.gateway.queue('POST', REGISTER, reply(PROVIDER.conflict), reply(PROVIDER.reregister.response));
  p.gateway.queue('POST', POLL, reply(PROVIDER.poll.idle), reply(PROVIDER.gone[2]), invocation('req_1', 10_000, { registrationId: 'reg_2' }));
  const serving = p.serve();
  await until(() => p.gateway.calls('POST', REGISTER).length === 2);
  for (let i = 0; i < 5; i += 1) await turn();
  t.mock.timers.tick((PROVIDER.serve.leaseTtlSec + 1) * 1000);
  await until(() => p.results().length === 1);
  assert.equal(p.gateway.calls('POST', REGISTER).length, 3);
  p.controller.abort(); await serving;
});

test('provider: a registration lost before the hub ever answered rejects serve', async () => {
  const p = provider();
  p.gateway.queue('POST', POLL, reply(PROVIDER.gone[0]));
  await assert.rejects(p.serve(), error => error instanceof McpProviderError && error.statusCode === 410 && error.code === 'provider_gone');
  assert.equal(p.gateway.requests.at(-1).method, 'DELETE');
});

test('provider: a refused registration rejects with the Gateway code and sends no DELETE', async () => {
  const gateway = fakeGateway();
  const client = new Client(FIXTURE.gateway, FIXTURE.token, { fetch: async (url, init) => (new URL(url).pathname === REGISTER ? reply(PROVIDER.conflict) : gateway.fetch(url, init)) });
  client.mcp.tool('echo', args => args);
  await assert.rejects(client.mcp.serve('notes'), error => {
    assert.ok(error instanceof McpProviderError && error instanceof GatewayError);
    assert.equal(error.statusCode, 409); assert.equal(error.code, 'provider_conflict');
    assert.match(error.message, /another principal/u);
    return true;
  });
  assert.equal(gateway.requests.length, 0);
});

test('provider: abort stops serve, aborts handlers in flight and deletes the registration', async () => {
  let signal;
  const p = provider({ behaviour: (args, ctx) => { signal = ctx.signal; return new Promise(() => {}); } });
  p.gateway.queue('POST', POLL, invocation());
  const serving = p.serve();
  await until(() => signal !== undefined);
  p.controller.abort();
  assert.equal(await serving, undefined);
  assert.equal(signal.aborted, true);
  assert.equal(p.results().length, 0);
  assertProviderWire(p.gateway.requests.at(-1), PROVIDER.unregister.request);
  p.client.mcp.tool('later', () => 'declared after serve() returned');
});

test('provider: client.close() stops serve and waits for its DELETE', async () => {
  const p = provider();
  p.gateway.queue('POST', POLL, reply(PROVIDER.poll.idle));
  const serving = p.client.mcp.serve('notes');
  await until(() => p.gateway.calls('POST', POLL).length === 2);
  await p.client.close();
  assert.equal(p.gateway.requests.at(-1).method, 'DELETE');
  assert.equal(await serving, undefined);
  await assert.rejects(p.client.mcp.serve('notes'), /client is closed/u);
});

test('provider: the concurrency bound is respected', async () => {
  const running = []; let release;
  const gate = new Promise(resolve => { release = resolve; });
  const p = provider({ behaviour: async (args, ctx) => { running.push(ctx.requestId); await gate; return 'done'; } });
  p.gateway.queue('POST', POLL, invocation('req_1'), invocation('req_2'), invocation('req_3'));
  const serving = p.serve({ concurrency: 2 });
  await until(() => running.length === 2);
  await new Promise(resolve => setTimeout(resolve, 30));
  assert.deepEqual(running, ['req_1', 'req_2']);
  assert.equal(p.gateway.calls('POST', POLL).length, 2, 'no poll while every slot is busy');
  release();
  await until(() => running.length === 3 && p.results('req_3').length === 1);
  p.controller.abort(); await serving;
});

test('provider: an expired or failed result post does not stop the loop', async () => {
  const p = provider();
  p.gateway.queue('POST', RESULT('req_1'), reply(PROVIDER.result.expired));
  p.gateway.queue('POST', RESULT('req_2'), new TypeError('fetch failed'));
  p.gateway.queue('POST', POLL, invocation('req_1'), invocation('req_2'), json(200, { no: 'requestId' }), invocation('req_3'));
  const serving = p.serve();
  await until(() => p.results('req_3').length === 1);
  p.controller.abort(); await serving;
});

test('provider: transient poll failures back off and recover', async t => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const p = provider();
  p.gateway.queue('POST', POLL, reply({ status: 503, body: { error: { code: 'mcp_hub_unavailable', message: 'x' } } }), new TypeError('fetch failed'), invocation());
  const serving = p.serve();
  await until(() => p.gateway.calls('POST', POLL).length === 1);
  for (let i = 0; i < 5; i += 1) await turn();
  t.mock.timers.tick(999); for (let i = 0; i < 5; i += 1) await turn();
  assert.equal(p.gateway.calls('POST', POLL).length, 1);
  t.mock.timers.tick(1);
  await until(() => p.gateway.calls('POST', POLL).length === 2);
  for (let i = 0; i < 5; i += 1) await turn();
  t.mock.timers.tick(2000);
  await until(() => p.results().length === 1);
  p.controller.abort(); await serving;
});

test('provider: tool declarations and serve arguments are validated before any request', async () => {
  const gateway = fakeGateway();
  const client = new Client(FIXTURE.gateway, FIXTURE.token, { fetch: gateway.fetch });
  await assert.rejects(client.mcp.serve('notes'), TypeError, 'no tools declared');
  assert.equal(client.mcp.tool('plain', () => null), client.mcp);
  for (const [toolName, options] of [['a__b', {}], ['has space', {}], ['x'.repeat(65), {}], ['', {}], [1, {}], ['t', { effect: 'delete' }],
    ['t', { inputSchema: [] }], ['t', { timeoutMs: 0 }], ['t', { timeoutMs: 60_001 }], ['t', { title: '' }], ['t', { description: 1 }], ['plain', {}]]) {
    assert.throws(() => client.mcp.tool(toolName, options, () => null), TypeError, JSON.stringify([toolName, options]));
  }
  assert.throws(() => client.mcp.tool('t', {}, 'not a function'), TypeError);
  for (const [id, options] of [['Notes', {}], ['1abc', {}], ['n'.repeat(33), {}], ['notes', { leaseTtlSec: 0 }], ['notes', { leaseTtlSec: 301 }],
    ['notes', { concurrency: 0 }], ['notes', { displayName: '' }], ['notes', { signal: 'x' }]]) {
    await assert.rejects(client.mcp.serve(id, options), TypeError, JSON.stringify([id, options]));
  }
  assert.equal(gateway.requests.length, 0);
});

test('provider: declaring while serving and serving twice are refused', async () => {
  const p = provider();
  const serving = p.serve();
  await until(() => p.gateway.calls('POST', POLL).length === 1);
  assert.throws(() => p.client.mcp.tool('late', () => null), /before serve/u);
  await assert.rejects(p.client.mcp.serve('notes'), /already serving/u);
  p.controller.abort(); await serving;
});

for (const fixtureCase of PROVIDER.malformed) {
  test(`provider malformed invocation: ${fixtureCase.name}`, async () => {
    const p = provider();
    p.gateway.queue('POST', POLL, invocation('req_1', 10_000, fixtureCase.invocation ?? {}, fixtureCase.omit ?? []), invocation('req_2'));
    const serving = p.serve();
    await until(() => p.results('req_2').length === 1);
    assert.deepEqual(p.seen.map(({ ctx }) => ctx.requestId), ['req_2'], 'no handler ran for the malformed one');
    const posted = p.gateway.requests.filter(r => r.path.endsWith('/result'));
    if (fixtureCase.skipped) assert.equal(posted.length, 1);
    else assert.deepEqual(p.results('req_1')[0].body, fixtureCase.body);
    p.controller.abort(); await serving;
  });
}

test('provider: a handler ignoring ctx.signal keeps its slot until the grace passes', async t => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  let signal;
  const p = provider({ behaviour: (args, ctx) => { signal = ctx.signal; return new Promise(() => {}); } });
  p.gateway.queue('POST', POLL, invocation('req_1', 50), invocation('req_2', 10_000));
  const serving = p.serve({ concurrency: 1 });
  await until(() => p.seen.length === 1);
  await advance(t, 50);
  await until(() => p.results('req_1').length === 1);
  assert.equal(signal.aborted, true);
  assert.equal(p.results('req_1')[0].body.content[0].text, PROVIDER.timeoutText);
  await advance(t, 4_999);
  assert.equal(p.gateway.calls('POST', POLL).length, 1, 'the slot stays taken within the grace');
  await advance(t, 1);
  await until(() => p.seen.length === 2);
  // Stopping waits at most the grace for the second, equally deaf handler, then deletes.
  let stopped = false;
  p.controller.abort();
  void serving.then(() => { stopped = true; });
  await advance(t, 4_999);
  assert.equal(stopped, false);
  assert.equal(p.gateway.calls('DELETE', BASE).length, 0);
  await advance(t, 1);
  await serving;
  assertProviderWire(p.gateway.requests.at(-1), PROVIDER.unregister.request);
});

test('provider: a handler settling after its deadline frees its slot without waiting the grace', async t => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  let settle;
  const p = provider({ behaviour: () => new Promise(resolve => { settle = resolve; }) });
  p.gateway.queue('POST', POLL, invocation('req_1', 50));
  const serving = p.serve({ concurrency: 1 });
  await until(() => p.seen.length === 1);
  await advance(t, 50);
  await until(() => p.results('req_1').length === 1);
  assert.equal(p.gateway.calls('POST', POLL).length, 1);
  settle('late');
  await until(() => p.gateway.calls('POST', POLL).length === 2);
  assert.equal(p.results('req_1').length, 1, 'the late value is not posted');
  p.controller.abort(); await serving;
});

test('provider: transient registration failures back off, then register', async t => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const p = provider();
  p.gateway.replace('POST', REGISTER, reply({ status: 503 }), new TypeError('fetch failed'), reply(PROVIDER.register.response));
  const serving = p.serve();
  await until(() => p.gateway.calls('POST', REGISTER).length === 1);
  await advance(t, 999);
  assert.equal(p.gateway.calls('POST', REGISTER).length, 1);
  await advance(t, 1);
  await until(() => p.gateway.calls('POST', REGISTER).length === 2);
  await advance(t, 2_000);
  await until(() => p.gateway.calls('POST', POLL).length === 1);
  p.controller.abort(); await serving;
  assertProviderWire(p.gateway.requests.at(-1), PROVIDER.unregister.request);
});

test('provider: registration gives up after the recovery budget', async t => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const p = provider();
  p.gateway.replace('POST', REGISTER, ...Array.from({ length: 20 }, () => reply({ status: 503 })));
  let outcome;
  const serving = p.serve().then(() => { outcome = 'resolved'; }, error => { outcome = error; });
  for (let i = 0; i < 20 && outcome === undefined; i += 1) await advance(t, 30_000);
  assert.ok(outcome instanceof McpProviderError && outcome.statusCode === 503, String(outcome));
  // 1+2+4+8+16 s, then 30 s waits while the total stays within 300 s: 14 attempts.
  assert.equal(p.gateway.calls('POST', REGISTER).length, 14);
  assert.equal(p.gateway.calls('DELETE', BASE).length, 0, 'every answer was definite: nothing to delete');
  await serving;
});

test('provider: a transient failure while registering again is retried', async t => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const p = provider();
  p.gateway.queue('POST', REGISTER, reply({ status: 502 }), new TypeError('fetch failed'), reply(PROVIDER.reregister.response));
  p.gateway.queue('POST', POLL, reply(PROVIDER.poll.idle), reply(PROVIDER.gone[0]), invocation('req_1', 60_000, { registrationId: 'reg_2' }));
  const serving = p.serve();
  await until(() => p.gateway.calls('POST', REGISTER).length === 2);
  await advance(t, 1_000);
  await until(() => p.gateway.calls('POST', REGISTER).length === 3);
  await advance(t, 2_000);
  await until(() => p.results().length === 1);
  assert.equal(p.results()[0].body.registrationId, 'reg_2');
  p.controller.abort(); await serving;
  assert.equal(p.gateway.requests.at(-1).raw, '/api/v1/mcp/providers/notes?registrationId=reg_2');
});

test('provider: transient heartbeat failures back off and a renewal resets the interval', async t => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const p = provider();
  p.gateway.queue('POST', HEARTBEAT, reply({ status: 503 }), new TypeError('fetch failed'), reply({ status: 503 }));
  const serving = p.serve();
  await until(() => p.gateway.calls('POST', POLL).length === 1);
  const beats = () => p.gateway.calls('POST', HEARTBEAT).length;
  await advance(t, 10_000); assert.equal(beats(), 1);
  await advance(t, 1_000); assert.equal(beats(), 2);
  await advance(t, 1_999); assert.equal(beats(), 2);
  await advance(t, 1); assert.equal(beats(), 3);
  await advance(t, 4_000); assert.equal(beats(), 4);
  await advance(t, 9_999); assert.equal(beats(), 4);
  await advance(t, 1); assert.equal(beats(), 5);
  p.controller.abort(); await serving;
});

test('provider: an abort during registration deletes by provider id', async () => {
  const p = provider();
  p.gateway.replace('POST', REGISTER, hang);
  const serving = p.serve();
  await until(() => p.gateway.calls('POST', REGISTER).length === 1);
  p.controller.abort();
  assert.equal(await serving, undefined);
  assert.deepEqual(p.gateway.requests.map(r => [r.method, r.raw]), [['POST', REGISTER], ['DELETE', BASE]]);
});

test('provider: an unreadable registration answer rejects and deletes by provider id', async () => {
  const p = provider();
  p.gateway.replace('POST', REGISTER, json(200, { providerId: 'notes' }));
  await assert.rejects(p.serve(), ProtocolError);
  assert.equal(p.gateway.requests.at(-1).raw, BASE);
  assert.equal(p.gateway.requests.at(-1).method, 'DELETE');
});

test('provider: a stop aborts a result post in flight', { timeout: 3000 }, async () => {
  const p = provider();
  p.gateway.queue('POST', POLL, invocation());
  p.gateway.queue('POST', RESULT('req_1'), hang);
  const serving = p.serve();
  await until(() => p.results().length === 1);
  p.controller.abort();
  assert.equal(await serving, undefined);
  assertProviderWire(p.gateway.requests.at(-1), PROVIDER.unregister.request);
});
