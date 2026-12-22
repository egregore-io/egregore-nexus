import test from 'node:test';
import assert from 'node:assert/strict';
import { PassThrough } from 'node:stream';

import {
  ImAdapter,
  createImAdapter,
  receipt,
  retry,
  uncertain,
  reject,
  TRANSPORT_PROTOCOL_VERSION,
} from '../src/im.mjs';

function runAdapter(handlers, inboundFrames) {
  const input = new PassThrough();
  const output = new PassThrough();
  const chunks = [];
  output.on('data', (c) => chunks.push(c));
  const adapter = createImAdapter(handlers, { input, output });
  const runPromise = adapter.run();
  for (const frame of inboundFrames) {
    input.write(`${JSON.stringify(frame)}\n`);
  }
  input.end();
  return runPromise.then(() =>
    Buffer.concat(chunks)
      .toString('utf8')
      .trim()
      .split('\n')
      .filter(Boolean)
      .map((line) => JSON.parse(line)),
  );
}

test('ImAdapter speaks transport v2 hello, init, ingress, deliver outcomes, queries, and shutdown', async () => {
  let seenToken = '';
  let disconnected = false;
  const frames = await runAdapter(
    {
      connect(ctx) {
        seenToken = ctx.credentials.botToken;
        ctx.emitMessage({
          ingressId: 'm_ext_1',
          external: { userId: 'U1', displayName: 'Owner' },
          chatId: 'C1',
          text: 'hello from im',
          roomKind: 'channel',
          sentAt: 1234,
          mentionsSelf: true,
        });
        return {
          self: { userId: 'U_BOT', displayName: 'nexus', workspace: 'T1' },
          close: () => {
            disconnected = true;
          },
        };
      },
      send(delivery) {
        if (delivery.obligationId === 'ob_ok') return receipt('ext_100');
        if (delivery.obligationId === 'ob_retry') return retry('ratelimited', 5000);
        if (delivery.obligationId === 'ob_reject') return reject('channel_not_found');
        if (delivery.obligationId === 'ob_throw') throw new Error('socket reset mid-write');
        return uncertain('lost_ack');
      },
      rooms() {
        return [{ id: 'C1', name: 'general' }];
      },
      members(room) {
        return [{ id: 'U1', room }];
      },
      ensureRoom(threadName) {
        return `C_${threadName}`;
      },
    },
    [
      {
        t: 'transport/init',
        protocolVersions: [1, 2],
        config: { mirrorThreads: true },
        generation: 1,
        account: { accountId: 'slack', provider: 'slack', workspace: 'T1', mode: 'relay' },
        credentials: { botToken: 'xoxb-test' },
        since: 1000,
      },
      { t: 'transport/deliver', obligationId: 'ob_ok', externalChatId: 'C1', lane: { kind: 'thread', name: 'design' }, text: 'hi' },
      { t: 'transport/deliver', obligationId: 'ob_retry', externalChatId: 'C1', lane: { kind: 'thread', name: 'design' }, text: 'hi' },
      { t: 'transport/deliver', obligationId: 'ob_reject', externalChatId: 'C1', lane: { kind: 'thread', name: 'design' }, text: 'hi' },
      { t: 'transport/deliver', obligationId: 'ob_throw', externalChatId: 'C1', lane: { kind: 'thread', name: 'design' }, text: 'hi' },
      { t: 'transport/query', id: 'q1', op: 'rooms' },
      { t: 'transport/query', id: 'q2', op: 'members', room: 'C1' },
      { t: 'transport/query', id: 'q3', op: 'ensureRoom', threadName: 'ops' },
      { t: 'transport/shutdown' },
    ],
  );

  assert.equal(seenToken, 'xoxb-test');
  assert.equal(disconnected, true);
  assert.deepEqual(frames[0], { t: 'transport/hello', protocolVersion: TRANSPORT_PROTOCOL_VERSION });
  assert.ok(frames.some((f) => f.t === 'transport/health' && f.state === 'ready' && f.self?.workspace === 'T1'));
  assert.ok(frames.some((f) => f.t === 'transport/ingress' && f.ingressId === 'm_ext_1' && f.mentionsSelf === true));
  assert.ok(frames.some((f) => f.t === 'transport/receipt' && f.obligationId === 'ob_ok' && f.externalMessageId === 'ext_100'));
  assert.ok(frames.some((f) => f.t === 'transport/retry' && f.obligationId === 'ob_retry' && f.retryAfterMs === 5000));
  assert.ok(frames.some((f) => f.t === 'transport/reject' && f.obligationId === 'ob_reject' && f.reason === 'channel_not_found'));
  assert.ok(frames.some((f) => f.t === 'transport/uncertain' && f.obligationId === 'ob_throw' && f.reason === 'send_threw'));
  assert.ok(frames.some((f) => f.t === 'transport/result' && f.id === 'q1' && f.ok === true && f.rows.length === 1));
  assert.ok(frames.some((f) => f.t === 'transport/result' && f.id === 'q2' && f.ok === true && f.rows[0].room === 'C1'));
  assert.ok(frames.some((f) => f.t === 'transport/result' && f.id === 'q3' && f.ok === true && f.roomId === 'C_ops'));
  assert.ok(frames.some((f) => f.t === 'transport/health' && f.state === 'stopped'));
  // Never leaks credentials on stdout frames
  assert.ok(!JSON.stringify(frames).includes('xoxb-test'));
});

test('ImAdapter validates handler types', () => {
  assert.throws(() => new ImAdapter({ send: 'not-a-fn' }), TypeError);
  assert.throws(() => receipt(''), TypeError);
  assert.throws(() => retry('x', -1), TypeError);
});
