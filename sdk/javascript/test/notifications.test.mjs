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

test('notifications.list, feed, and markRead call Gateway routes with validated inputs', async () => {
  const { fetchImpl, calls } = makeMockFetch(async ({ url }) => {
    if (url.includes('/notifications/feed')) {
      return {
        items: [{ id: 'n_1', kind: 'delivery_failure', seen: false }],
        nextBefore: 1700000000000,
        hasMore: true,
        counts: { unread: 1, needsAttention: 1, byKind: { notification: 0, delivery_failure: 1 } },
      };
    }
    if (url.includes('/notifications/read')) {
      return { ok: true, updated: 1 };
    }
    return [{ id: 'n_0' }];
  });
  const client = new Client('http://127.0.0.1:4100', 'tok_test', { fetch: fetchImpl });
  try {
    const rows = await client.notifications.list({ limit: 25, before: 1700000000001 });
    assert.equal(rows.length, 1);
    assert.equal(calls[0].method, 'GET');
    assert.equal(calls[0].url, 'http://127.0.0.1:4100/api/v1/notifications?limit=25&before=1700000000001');

    const feed = await client.notifications.feed({
      limit: 10,
      before: 1700000000002,
      agentId: 'a_1',
      source: 'watch',
      kind: 'delivery_failure',
      needsAttention: true,
    });
    assert.equal(feed.counts.needsAttention, 1);
    assert.equal(feed.hasMore, true);
    assert.equal(calls[1].method, 'GET');
    assert.equal(
      calls[1].url,
      'http://127.0.0.1:4100/api/v1/notifications/feed?limit=10&before=1700000000002&agentId=a_1&source=watch&kind=delivery_failure&needsAttention=true',
    );

    const read = await client.notifications.markRead(['n_1']);
    assert.equal(read.ok, true);
    assert.equal(calls[2].method, 'POST');
    assert.equal(calls[2].url, 'http://127.0.0.1:4100/api/v1/notifications/read');
    assert.deepEqual(calls[2].body, { ids: ['n_1'] });

    await assert.rejects(() => client.notifications.list({ limit: 0 }), TypeError);
    await assert.rejects(() => client.notifications.feed({ kind: 'bad' }), TypeError);
    await assert.rejects(() => client.notifications.feed({ needsAttention: 'yes' }), TypeError);
    await assert.rejects(() => client.notifications.markRead([]), TypeError);
    await assert.rejects(() => client.notifications.markRead(['   ']), TypeError);
    assert.equal(calls.length, 3);
  } finally {
    await client.close();
  }
});
