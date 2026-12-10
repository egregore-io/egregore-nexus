import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { Client, Agents, SessionAcp, GatewayError, ProtocolError, TransportError } from '../src/index.mjs';

const fixture = JSON.parse(await readFile(new URL('../../fixtures/agents.v1.json', import.meta.url), 'utf8'));
const camel = name => name.replace(/_([a-z])/gu, (_, letter) => letter.toUpperCase());
const options = kwargs => Object.fromEntries(Object.entries(kwargs).map(([key, value]) => [camel(key), value]));
const invoke = (client, entry, extra = {}) => client.agents[camel(entry.call)](...entry.args, { ...options(entry.kwargs), ...extra });

function fake(reply) {
  const calls = [];
  const fetch = async (url, init) => { calls.push({ url, init }); return reply(url, init); };
  return { calls, fetch };
}
const respond = (status, body, raw, headers = {}) => new Response(raw ?? (body === undefined ? null : JSON.stringify(body)),
  { status, headers: { 'content-type': 'application/json', ...headers } });
const client = fetch => new Client(fixture.gateway, fixture.token, { fetch });
const lower = headers => Object.fromEntries(Object.entries(headers).map(([key, value]) => [key.toLowerCase(), value]));

for (const entry of fixture.cases) {
  test(`agents fixture case: ${entry.name}`, async () => {
    const { calls, fetch } = fake(() => respond(entry.response.status, entry.response.body));
    const nexus = client(fetch);
    try {
      assert.deepStrictEqual(await invoke(nexus, entry), entry.result);
      assert.equal(calls.length, 1);
      const [{ url, init }] = calls;
      const { method, path, query, headers: expected, body } = entry.request;
      assert.equal(init.method, method);
      assert.equal(url.origin, fixture.gateway);
      assert.equal(url.pathname, path);
      assert.deepStrictEqual(Object.fromEntries(url.searchParams), query);
      assert.equal(init.credentials, 'omit');
      assert.equal(init.redirect, 'manual');
      assert.ok(init.signal instanceof AbortSignal);
      const headers = lower(init.headers);
      assert.equal(headers.authorization, `Bearer ${fixture.token}`);
      assert.equal(headers.accept, 'application/json');
      assert.equal(headers.cookie, undefined);
      for (const [key, value] of Object.entries(expected)) assert.equal(headers[key], value);
      if (!Object.hasOwn(expected, 'idempotency-key')) assert.equal(headers['idempotency-key'], undefined);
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
  test(`agents fixture failure: ${entry.name}`, async () => {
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
  test(`agents fixture invalid: ${entry.name}`, async () => {
    const { calls, fetch } = fake(() => assert.fail('fetch must not be called'));
    const nexus = client(fetch);
    try {
      await assert.rejects(invoke(nexus, entry), TypeError);
      assert.equal(calls.length, 0);
    } finally { await nexus.close(); }
  });
}

test('more agents argument checks fail before any request', async () => {
  const { calls, fetch } = fake(() => assert.fail('fetch must not be called'));
  const agents = client(fetch).agents;
  const bad = [
    () => agents.get(42), () => agents.get('a'.repeat(4097)), () => agents.runtimes({ includeStopped: 1 }),
    () => agents.launch(undefined), () => agents.launch('claude', { name: 7 }), () => agents.launch('claude', { cwd: '' }),
    () => agents.launch('claude', { initialPrompt: 3 }), () => agents.launch('claude', { autoReply: 'All' }),
    () => agents.launch('claude', { launchConfig: { version: 1 } }),
    () => agents.stop('a_ben', 's'.repeat(257)), () => agents.stop('a_ben', ' s'), () => agents.stop('a_ben', '.'),
    () => agents.stop('a_ben', 's\\x'), () => agents.stop('a_ben', 's\u007f'), () => agents.stop('a_ben', 's '),
    () => agents.stop('a_ben', 's_ben', { idempotencyKey: 'k'.repeat(257) }), () => agents.restart('a_ben', 's_ben', { idempotencyKey: 1 }),
    () => agents.lifecycleStatus('a_ben', 'c_1', undefined), () => agents.get('a_ben', { signal: 'no' }),
  ];
  for (const call of bad) await assert.rejects(call(), TypeError);
  assert.equal(calls.length, 0);
  assert.throws(() => new Agents('not an object'), TypeError);
});

test('exact lifecycle ids accept 256 characters', async () => {
  const receipt = { commandId: 'c', status: 'pending', createdAt: 1, revision: 1, seq: 1, sessionId: 's'.repeat(256) };
  const { calls, fetch } = fake(() => respond(202, receipt));
  assert.deepStrictEqual(await client(fetch).agents.stop('a_ben', 's'.repeat(256), { idempotencyKey: 'k'.repeat(256) }), receipt);
  assert.equal(lower(calls[0].init.headers)['idempotency-key'], 'k'.repeat(256));
});

test('lifecycle actions share one private call; no public free-form action', () => {
  const agents = client(async () => respond(200, {})).agents;
  assert.equal(agents.lifecycle, undefined);
  for (const action of ['stop', 'restart', 'resume']) assert.equal(typeof agents[action], 'function');
});

test('agents calls ride the shared request: closed client, network failure and redirects', async () => {
  const closed = fake(() => assert.fail('fetch must not be called'));
  const nexus = client(closed.fetch); await nexus.close();
  await assert.rejects(nexus.agents.get('a_ben'), /client is closed/u);
  assert.equal(closed.calls.length, 0);
  const failing = fake(() => { throw new TypeError('fetch failed'); });
  await assert.rejects(client(failing.fetch).agents.stop('a_ben', 's_ben'), error => error instanceof TransportError && /not retried/u.test(error.message));
  assert.equal(failing.calls.length, 1);
  const redirect = fake(() => new Response(null, { status: 302, headers: { location: 'http://elsewhere.test/' } }));
  await assert.rejects(client(redirect.fetch).agents.runtimes(), error => error instanceof GatewayError && error.statusCode === 302);
  assert.equal(redirect.calls.length, 1);
});

test('config is the existing SessionAcp on the same Gateway and token', async () => {
  const state = { version: 1, binding: { agentId: 'a_ben', sessionId: 's_ben', runtimeId: 's_ben' }, backend: 'acp', revision: 1,
    initialize: null, session: null, methods: [] };
  const { calls, fetch } = fake(() => respond(200, state, undefined, { 'x-nexus-agent-id': 'a_ben', 'x-nexus-session-id': 's_ben' }));
  const nexus = client(fetch);
  try {
    const config = nexus.agents.config('a_ben', 's_ben');
    assert.ok(config instanceof SessionAcp);
    assert.equal(calls.length, 0, 'binding sends nothing');
    assert.deepStrictEqual(await config.state(), state);
    const [{ url, init }] = calls;
    assert.equal(url.pathname, '/api/v1/sessions/s_ben/config');
    assert.deepStrictEqual(Object.fromEntries(url.searchParams), { agentId: 'a_ben', expectedSessionId: 's_ben' });
    assert.equal(lower(init.headers).authorization, `Bearer ${fixture.token}`);
    assert.throws(() => nexus.agents.config('a_ben', ''), TypeError);
    assert.throws(() => nexus.agents.config('', 's_ben'), TypeError);
  } finally { await nexus.close(); }
});

test('acp is the existing bound connect and keeps bind', async () => {
  const nexus = client(async () => respond(200, {}));
  assert.equal(typeof nexus.agents.bind('a_ben', 's_ben').acp.connect, 'function', 'bind() is unchanged');
  await assert.rejects(nexus.agents.acp('a\nb', 's_ben'), TypeError);
  await nexus.close();
  await assert.rejects(nexus.agents.acp('a_ben', 's_ben'), /closed/u, 'same owned connect: refused after close');
});

test('T-898: the existing agents.bind can still be passed as a callback', async () => {
  const nexus = client(() => assert.fail('bind must not perform I/O'));
  try {
    const { bind } = nexus.agents;
    assert.equal(typeof bind('a_ben', 's_ben').acp.connect, 'function');
  } finally { await nexus.close(); }
});

test('T-898: the README restarts the new session under the matching owner', async () => {
  const readme = await readFile(new URL('../README.md', import.meta.url), 'utf8');
  const [, example] = /## Agents\n[\s\S]*?```js\n([\s\S]*?)\n```/u.exec(readme);
  const launch = { sessionId: 's_worker' };
  const worker = { agentId: 'a_worker_1', name: 'worker-1' };
  const ben = fixture.cases[0].result;
  const { fetch } = fake((url, init) => {
    const path = url.pathname;
    if (path === '/api/v1/agents/a_ben') return respond(200, ben);
    if (path === '/api/v1/agents/worker-1') return respond(200, { agent: worker, runtimes: [{ ...launch, runtimeId: launch.sessionId, agentId: worker.agentId }] });
    if (path === '/api/v1/agents/a_ben/runtimes' || path === '/api/v1/runtimes') return respond(200, { runtimes: ben.runtimes });
    if (path === '/api/v1/agents' && init.method === 'POST') return respond(201, launch);
    if (path.endsWith('/lifecycle') && init.method === 'POST') {
      const { sessionId } = JSON.parse(init.body);
      if (path !== '/api/v1/agents/a_worker_1/lifecycle' || sessionId !== launch.sessionId) {
        return respond(404, { error: 'runtime not found for this agent/session pair' });
      }
      return respond(202, { ...launch, commandId: 'c_worker', status: 'pending', createdAt: 1, revision: 1, seq: 1 });
    }
    if (path === '/api/v1/agents/a_worker_1/lifecycle/c_worker' && url.searchParams.get('sessionId') === launch.sessionId) {
      return respond(200, { ...launch, agentId: worker.agentId, commandId: 'c_worker', action: 'restart', phase: 'queued', revision: 1 });
    }
    assert.fail(`unmodelled README call: ${init.method} ${path}`);
  });
  const nexus = client(fetch);
  const AsyncFunction = Object.getPrototypeOf(async function () {}).constructor;
  try {
    await new AsyncFunction('client', example)(nexus);
  } finally { await nexus.close(); }
});

test('the token is not reachable from the agents surface', () => {
  const nexus = client(async () => respond(200, {}));
  assert.ok(nexus.agents instanceof Agents);
  assert.doesNotMatch(JSON.stringify(nexus.agents) + Object.keys(nexus.agents).join(), new RegExp(fixture.token, 'u'));
});
