import { test } from 'node:test';
import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { Client, AcpError, GatewayError, ProtocolError } from '../src/index.mjs';

const options = [{ id: 'native-model', name: 'Model', type: 'select', currentValue: 'm/a', options: [
  { group: 'preferred', name: 'Preferred', options: [{ value: 'm/a', name: '日本語' }] },
], _meta: { retained: true } }];
const state = { version: 1, binding: { agentId: 'a', sessionId: 's', runtimeId: 'r' }, backend: 'acp', revision: 1,
  initialize: { protocolVersion: 1 }, session: { sessionId: 'native', configOptions: options }, methods: ['session/set_config_option'] };

async function server(handler) {
  const requests = [];
  const http = createServer(async (req, res) => {
    const chunks = []; for await (const chunk of req) chunks.push(chunk);
    const body = chunks.length ? JSON.parse(Buffer.concat(chunks).toString()) : undefined;
    requests.push({ url: req.url, method: req.method, headers: req.headers, body });
    res.setHeader('x-nexus-agent-id', 'a'); res.setHeader('x-nexus-session-id', 's');
    await handler(req, res, body);
  });
  await new Promise(resolve => http.listen(0, '127.0.0.1', resolve));
  return { url: `http://127.0.0.1:${http.address().port}`, requests,
    close: () => new Promise(resolve => { http.close(resolve); http.closeAllConnections(); }) };
}

test('real HTTP exact-session state and ACP setter preserve native full config', async () => {
  const s = await server((req, res, body) => res.end(JSON.stringify(body ? { jsonrpc: '2.0', id: body.id, result: { configOptions: options } } : state)));
  const client = new Client(s.url, 'secret');
  try {
    const session = client.sessions.bind('a', 's');
    assert.deepEqual(await session.acp.state(), state);
    assert.deepEqual(await session.acp.setConfigOption('native-model', 'm/a'), { configOptions: options });
    assert.equal(s.requests[0].method, 'GET');
    assert.deepEqual(s.requests[1].body.params, { sessionId: 's', configId: 'native-model', value: 'm/a' });
    assert.equal(s.requests[1].body.method, 'session/set_config_option');
    for (const req of s.requests) {
      assert.equal(req.headers.authorization, 'Bearer secret'); assert.equal(req.headers.cookie, undefined);
      const url = new URL(req.url, s.url); assert.equal(url.searchParams.get('agentId'), 'a'); assert.equal(url.searchParams.get('expectedSessionId'), 's');
    }
  } finally { client.close(); await s.close(); }
});
test('HTTP boolean setters preserve false/true and never turn strings into booleans', async () => {
  const s = await server((req, res, body) => res.end(JSON.stringify({ jsonrpc: '2.0', id: body.id,
    result: { configOptions: [{ id: 'toggle', name: 'Toggle', type: 'boolean', currentValue: body.params.value }] } })));
  const client = new Client(s.url, 'secret');
  try {
    const acp = client.sessions.bind('a', 's').acp;
    for (const value of [false, true]) {
      const result = await acp.setConfigOption('toggle', value);
      assert.equal(result.configOptions[0].currentValue, value);
      assert.deepEqual(s.requests.at(-1).body.params, { sessionId: 's', configId: 'toggle', type: 'boolean', value });
    }
    for (const value of ['false', 'true']) {
      await acp.setConfigOption('select-id', value);
      assert.deepEqual(s.requests.at(-1).body.params, { sessionId: 's', configId: 'select-id', value });
    }
    for (const value of [0, 1, new Boolean(false)]) await assert.rejects(acp.setConfigOption('toggle', value), TypeError);
    assert.equal(s.requests.length, 4);
  } finally { await client.close(); await s.close(); }
});
test('native error and foreign response do not become success', async () => {
  let fault = 'error';
  const s = await server((req, res, body) => {
    if (fault === 'header') res.setHeader('x-nexus-agent-id', 'other');
    res.end(JSON.stringify(fault === 'error'
      ? { jsonrpc: '2.0', id: body.id, error: { code: -32601, message: 'unsupported', data: { native: true } } }
      : fault === 'id' ? { jsonrpc: '2.0', id: 'foreign', result: {} } : state));
  });
  const client = new Client(s.url, 'secret');
  try {
    const acp = client.sessions.bind('a', 's').acp;
    await assert.rejects(acp.setMode('code'), error => error instanceof AcpError && error.code === -32601 && error.data.native);
    fault = 'header'; await assert.rejects(acp.state(), ProtocolError);
    fault = 'id'; await assert.rejects(acp.setMode('code'), ProtocolError);
  } finally { client.close(); await s.close(); }
});
test('scope failure and redirect do not replay or forward credentials', async () => {
  let status = 403;
  const s = await server((req, res) => { res.statusCode = status; res.setHeader('location', 'http://127.0.0.1:1/secret'); res.end(); });
  const client = new Client(s.url, 'secret');
  try {
    const acp = client.sessions.bind('a', 's').acp;
    await assert.rejects(acp.setMode('code'), GatewayError);
    status = 302; await assert.rejects(acp.state(), GatewayError);
    assert.equal(s.requests.length, 2);
  } finally { client.close(); await s.close(); }
});
test('cancel is a notification; invalid config values never invoke transport', async () => {
  const s = await server((req, res, body) => { assert.deepEqual(body, { jsonrpc: '2.0', method: 'session/cancel', params: { sessionId: 's' } }); res.statusCode = 204; res.end(); });
  const client = new Client(s.url, 'secret');
  try {
    const acp = client.sessions.bind('a', 's').acp;
    for (const value of [null, 0, 1, {}, [], '']) await assert.rejects(acp.setConfigOption('native-model', value), TypeError);
    await acp.cancel(); assert.equal(s.requests.length, 1);
  } finally { client.close(); await s.close(); }
});
test('cancel native rejection preserves its null-id error instead of hiding it', async () => {
  const s = await server((req, res) => res.end(JSON.stringify({ jsonrpc: '2.0', id: null,
    error: { code: -32601, message: 'cancel unsupported', data: { native: true } } })));
  const client = new Client(s.url, 'secret');
  try {
    await assert.rejects(client.sessions.bind('a', 's').acp.cancel(), error => error instanceof AcpError && error.code === -32601 && error.data.native);
    assert.equal(s.requests.length, 1);
  } finally { client.close(); await s.close(); }
});
test('client close joins/cancels held HTTP ownership and prevents new requests', async () => {
  let received; const admitted = new Promise(resolve => { received = resolve; });
  const s = await server(() => received()); const client = new Client(s.url, 'secret');
  try {
    const pending = client.sessions.bind('a', 's').acp.state();
    const rejected = assert.rejects(pending); await admitted; client.close(); await rejected;
    await assert.rejects(client.sessions.bind('a', 's').acp.state(), /closed/); assert.equal(s.requests.length, 1);
  } finally { client.close(); await s.close(); }
});
test('invalid origins and identifiers cannot smuggle credentials or endpoints', () => {
  for (const origin of ['http://a/#', 'http://a/?', 'http://user:secret@a', 'file:///tmp/a']) assert.throws(() => new Client(origin, 'secret'));
  const client = new Client('http://localhost', 'secret');
  assert.throws(() => client.sessions.bind('a', ''), TypeError); client.close();
});
test('invalid configuration envelopes fail before use', async () => {
  for (const [field, value] of [['backend', 'fabricated'], ['revision', true], ['methods', [null]], ['session', {}]]) {
    const s = await server((req, res) => res.end(JSON.stringify({ ...state, [field]: value })));
    const client = new Client(s.url, 'secret');
    try { await assert.rejects(client.sessions.bind('a', 's').acp.state(), ProtocolError); }
    finally { client.close(); await s.close(); }
  }
});
