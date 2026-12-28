import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { bindIdentities } from '@egregore/nexus-sdk/identities';
import { Client, GatewayError, IdentityError } from '../src/index.mjs';

const fixture = JSON.parse(await readFile(new URL('../../fixtures/identities.json', import.meta.url), 'utf8'));
const camel = name => ({ who_am_i: 'whoAmI' })[name] ?? name.replace(/_([a-z])/gu, (_, letter) => letter.toUpperCase());
const invoke = (bound, { call, args, kwargs }) => {
  const options = Object.fromEntries(Object.entries(kwargs).map(([key, value]) => [camel(key), value]));
  const owner = call.startsWith('send') ? bound : bound.identities;
  return owner[camel(call)](...args, options);
};
function client(response) {
  const calls = [];
  const fetch = async (url, init) => {
    calls.push({ url, init });
    return new Response(JSON.stringify(response.body), { status: response.status });
  };
  return { calls, nexus: new Client(fixture.gateway, fixture.token, { fetch }) };
}

for (const entry of fixture.cases) {
  test(`fixture case: ${entry.name}`, async () => {
    const { calls, nexus } = client(entry.response);
    assert.deepStrictEqual(await invoke(nexus, entry), entry.result);
    assert.equal(calls.length, entry.request ? 1 : 0);
    if (!entry.request) return;
    const [{ url, init }] = calls;
    assert.equal(init.method, entry.request.method);
    assert.equal(url.pathname, entry.request.path);
    assert.deepStrictEqual(Object.fromEntries(url.searchParams), entry.request.query);
    assert.deepStrictEqual(init.body === undefined ? null : JSON.parse(init.body), entry.request.body);
  });
}

for (const entry of fixture.failures) {
  test(`fixture failure: ${entry.name}`, async () => {
    const { nexus } = client(entry.response);
    await assert.rejects(invoke(nexus, entry), error =>
      error instanceof { GatewayError, IdentityError }[entry.error] && error.code === entry.code);
  });
}

for (const entry of fixture.invalid) {
  test(`fixture invalid: ${entry.name}`, async () => {
    const { calls, nexus } = client({ status: 200, body: {} });
    await assert.rejects(invoke(nexus, entry), TypeError);
    assert.equal(calls.length, 0);
  });
}

test('the standalone module works over any request function, and a stored route still sends', async () => {
  const requests = [];
  const [person, agent] = fixture.cases[0].result;
  const { identities, send } = bindIdentities(async (method, path, options) => {
    requests.push({ method, path, body: options.body });
    if (method === 'POST') return { messageId: 'm_1' };
    return { identities: [person, agent], notChecked: [] };
  });
  const seen = [];
  for await (const route of identities) seen.push(route.name);
  assert.deepStrictEqual(seen, ['morgan', 'review']);
  await send(JSON.parse(JSON.stringify(agent)), 'hello');
  assert.equal(requests.length, 2, 'sending looks nothing up');
  assert.deepStrictEqual(requests[1].body.to, { verb: 'route', kind: 'agent', id: agent.id, nodeId: agent.node.id });
});

test('no command argument needs quoting in any shell', async () => {
  const { sendCommand } = bindIdentities(async () => assert.fail('no request'));
  const base = fixture.cases[0].result[1];
  for (const id of ['a_1', '-rf', '%PATH%', '$(x)', "it's", 'ünïcode', 'a b', '.x', '^&|']) {
    const { argv } = await sendCommand({ ...base, kind: 'topic', id });
    for (const argument of argv) assert.match(argument, /^(--)?[A-Za-z0-9_][A-Za-z0-9_.-]*$/u);
  }
});
