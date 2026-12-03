import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { Client, GatewayError, Mcp, McpError, ProtocolError } from '../src/index.mjs';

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
  ];
  for (const response of bad) {
    const { client } = make(response());
    await assert.rejects(client.mcp.tools(), ProtocolError);
  }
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
