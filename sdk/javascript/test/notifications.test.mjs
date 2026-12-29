import { test } from 'node:test';
import assert from 'node:assert/strict';
import { Client } from '@egregore/nexus-sdk';

function makeMockFetch(responder = async () => ({ messageId: 'm_1' })) {
  const calls = [];
  const fetchImpl = async (url, init) => {
    const body = init.body ? JSON.parse(init.body) : undefined;
    calls.push({ url: String(url), method: init.method, headers: init.headers, body });
    const payload = await responder({ url: String(url), method: init.method, body });
    return new Response(JSON.stringify(payload), {
      status: 201,
      headers: { 'content-type': 'application/json' },
    });
  };
  return { fetchImpl, calls };
}

test('notifications.send posts validated target, source, body, and idempotencyKey to /api/v1/notifications', async () => {
  const { fetchImpl, calls } = makeMockFetch();
  const client = new Client('http://127.0.0.1:4100', 'tok_test', { fetch: fetchImpl });
  try {
    const cases = [
      { kind: 'auto', value: 'ops' },
      { kind: 'agent', agentId: 'a_123' },
      { kind: 'name', name: 'operator-one' },
      { kind: 'group', group: 'maintainers' },
      { kind: 'thread', thread: 'builds' },
    ];
    for (const target of cases) {
      const ack = await client.notifications.send({
        target,
        source: 'change-watch',
        body: 'Something changed',
        idempotencyKey: `notif:${target.kind}:1`,
      });
      assert.equal(ack.messageId, 'm_1');
    }

    assert.equal(calls.length, 5);
    assert.equal(calls[1].url, 'http://127.0.0.1:4100/api/v1/notifications');
    assert.equal(calls[1].method, 'POST');
    assert.equal(calls[1].headers.Authorization, 'Bearer tok_test');
    assert.deepEqual(calls[1].body, {
      target: { kind: 'agent', agentId: 'a_123' },
      source: 'change-watch',
      body: 'Something changed',
      idempotencyKey: 'notif:agent:1',
    });
  } finally {
    await client.close();
  }
});

test('notifications.send accepts muted/empty response objects and rejects invalid arguments before fetch', async () => {
  const { fetchImpl, calls } = makeMockFetch(async () => ({
    delivered: false,
    status: 'muted_for_agent',
    source: 'change-watch',
    agentId: 'a_123',
  }));
  const client = new Client('http://127.0.0.1:4100', 'tok_test', { fetch: fetchImpl });
  try {
    const res = await client.notifications.send({
      target: { kind: 'agent', agentId: 'a_123' },
      source: 'change-watch',
      body: 'Muted check',
    });
    assert.equal(res.delivered, false);
    assert.equal(res.status, 'muted_for_agent');
    assert.equal(calls.length, 1);

    await assert.rejects(
      () => client.notifications.send({ target: { kind: 'bogus', value: 'x' }, body: 'hi' }),
      TypeError,
    );
    await assert.rejects(
      () => client.notifications.send({ target: { kind: 'agent', agentId: '' }, body: 'hi' }),
      TypeError,
    );
    await assert.rejects(
      () => client.notifications.send({ target: { kind: 'agent', agentId: 'a_1' }, body: '   ' }),
      TypeError,
    );
    await assert.rejects(
      () => client.notifications.send({ target: { kind: 'agent', agentId: 'a_1' }, source: '', body: 'hi' }),
      TypeError,
    );
    assert.equal(calls.length, 1);
  } finally {
    await client.close();
  }
});
