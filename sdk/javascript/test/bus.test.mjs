import test from 'node:test';
import assert from 'node:assert/strict';
import { Bus, Client, ProtocolError } from '../src/index.mjs';

test('bus routes opaque bytes via one Gateway request, retaining envelope metadata', async t => {
  const calls = [];
  let reply = {};
  const client = new Client('http://gateway.test', 'demo', { fetch: async (url, init) => {
    assert.equal(init.method, 'POST');
    assert.equal(init.headers.Authorization, 'Bearer demo');
    calls.push([url.pathname, JSON.parse(init.body)]);
    return Response.json(reply);
  } });
  t.after(() => client.close());
  const { bus } = client;
  assert.ok(bus instanceof Bus);
  await bus.register('worker', { ttlMs: 8000 });
  await bus.send('worker@east', Uint8Array.of(255, 0), { ttlMs: 50, headers: { a_b: 'c' }, idempotencyKey: 'send-1' });
  reply = { deliveries: [{ payload: '/wA=' }] };
  assert.deepEqual(await bus.receive('worker', { leaseMs: 1000 }), reply);
  assert.deepEqual(calls, [
    ['/api/v1/bus/register', { name: 'worker', ttlMs: 8000 }],
    ['/api/v1/bus/send', { to: 'worker@east', payload: '/wA=', ttlMs: 50, headers: { a_b: 'c' }, idempotencyKey: 'send-1' }],
    ['/api/v1/bus/receive', { name: 'worker', leaseMs: 1000 }],
  ]);
  reply = {};
  await bus.create('ticks', 'ephemeral');
  await bus.subscribe('worker', 'ticks');
  await bus.publish('ticks', Buffer.from('x'), { key: 'sensor' });
  await bus.ack('worker', { cursor: 3 });
  await bus.nack('worker', ['d4']);
  await bus.dlq('worker', 'list', { limit: 5 });
  await bus.dlq('worker', 'expire', { all: true });
  assert.deepEqual(calls.slice(3).map(([path]) => path.split('/').at(-1)),
    ['create', 'subscribe', 'send', 'ack', 'nack', 'dlq', 'dlq']);
  assert.deepEqual(calls[5][1], { channel: 'ticks', key: 'sensor', payload: 'eA==' });
  assert.deepEqual(calls.at(-1)[1], { name: 'worker', action: 'expire', all: true });
  await assert.rejects(bus.dlq('worker', 'discard'), TypeError);
  await assert.rejects(bus.ack('worker', { ids: ['id'], cursor: 1 }), TypeError);
  assert.equal(calls.length, 10);
  await assert.rejects(bus.receive('worker'), ProtocolError);
});
