import { test } from 'node:test';
import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { WebSocketServer } from 'ws';
import {
  Client, AcpProtocolError, AcpRemoteError, NEXUS_SESSION_METHODS, nexusExtensions, nexusSessionEvent,
  parseAcpJson, parseAcpMessage,
} from '../src/index.mjs';

/** One scripted peer: `answer(frame)` returns the raw JSON text of `result`, or `{ error }`. */
async function fixture(answer) {
  const frames = [], peers = new Set(), sockets = new Set();
  const http = createServer(); const wss = new WebSocketServer({ noServer: true, perMessageDeflate: false });
  http.on('connection', socket => { sockets.add(socket); socket.on('close', () => sockets.delete(socket)); });
  http.on('upgrade', (request, socket, head) => wss.handleUpgrade(request, socket, head, peer => {
    peers.add(peer); peer.on('error', () => {}); peer.on('close', () => peers.delete(peer));
    peer.on('message', data => {
      const frame = parseAcpMessage(data.toString()); frames.push(frame);
      const reply = answer(frame, peer); if (reply === undefined) return;
      const id = JSON.stringify(frame.value.id);
      peer.send(typeof reply === 'string' ? `{"jsonrpc":"2.0","id":${id},"result":${reply}}` : `{"jsonrpc":"2.0","id":${id},"error":${JSON.stringify(reply.error)}}`);
    });
  }));
  await new Promise(resolve => http.listen(0, '127.0.0.1', resolve));
  const client = new Client(`http://127.0.0.1:${http.address().port}`, 'test-secret');
  const channel = await client.agents.bind('agent', 'session').acp.connect();
  return { frames, channel, session: channel.attachExisting(),
    async close() { await channel.close(); await client.close(); for (const peer of peers) peer.terminate(); for (const socket of sockets) socket.destroy();
      await new Promise(resolve => wss.close(resolve)); await new Promise(resolve => http.close(resolve)); } };
}
const sent = frame => { const { method, params } = JSON.parse(frame.raw); return { method, params }; };
const notification = (method, params) => parseAcpMessage(JSON.stringify({ jsonrpc: '2.0', method, params }));

test('terminal controls send one exact primary request and return the validated outcome', async () => {
  const s = await fixture(frame => frame.method === NEXUS_SESSION_METHODS.sendQueuedNow
    ? '{"outcome":"sent"}' : '{"outcome":"not_sent","reason":"no active turn is running","future":1e400}');
  try {
    assert.equal((await s.session.sendQueuedNow()).outcome, 'sent');
    const refused = await s.session.backgroundTask();
    assert.equal(refused.outcome, 'not_sent'); assert.equal(refused.reason, 'no active turn is running');
    assert.equal(refused.future.raw, '1e400', 'unknown fields stay lossless');
    assert.deepEqual(s.frames.map(sent), [
      { method: '_nexus/session/send_queued_now', params: { sessionId: 'primary' } },
      { method: '_nexus/session/background_task', params: { sessionId: 'primary' } },
    ]);
  } finally { await s.close(); }
});

test('a malformed control outcome is a protocol failure, never a fabricated result', async () => {
  for (const result of ['{}', '{"outcome":"queued"}', '{"outcome":"not_sent"}', '{"outcome":"not_sent","reason":7}', '"sent"', 'null']) {
    const s = await fixture(() => result);
    try { await assert.rejects(s.session.sendQueuedNow(), AcpProtocolError, result); assert.equal(s.frames.length, 1); }
    finally { await s.close(); }
  }
});

test('an unadvertised or refused control surfaces the peer error unchanged, without retry', async () => {
  const s = await fixture(frame => frame.method === NEXUS_SESSION_METHODS.backgroundTask
    ? { error: { code: -32601, message: 'method not found' } }
    : { error: { code: -32000, message: 'outcome unknown', data: { outcome: 'not_sent', reason: 'key write failed' } } });
  try {
    const unsupported = await s.session.backgroundTask().catch(error => error);
    assert.ok(unsupported instanceof AcpRemoteError); assert.equal(unsupported.code, -32601);
    const failed = await s.session.sendQueuedNow().catch(error => error);
    assert.ok(failed instanceof AcpRemoteError); assert.equal(failed.code, -32000);
    assert.equal(failed.data.reason, 'key write failed');
    assert.equal(s.frames.length, 2);
  } finally { await s.close(); }
});

test('queue snapshot and mutate use Core field names and keep revisions lossless', async () => {
  const s = await fixture(frame => frame.method === NEXUS_SESSION_METHODS.queueSnapshot
    ? '{"target":"agent","turnActive":false,"seq":9007199254740993,"revision":4,"commands":[]}' : '{"revision":5,"commands":[]}');
  try {
    const snapshot = await s.session.queueSnapshot();
    assert.equal(snapshot.seq.raw, '9007199254740993'); assert.equal(snapshot.revision.asSafeInteger(), 4);
    const mutated = await s.session.queueMutate({ action: 'edit', clientMutationId: 'mut-1', commandId: 'cmd_1', expectedRevision: 4, text: 'Updated', commandIds: undefined });
    assert.equal(mutated.revision.asSafeInteger(), 5);
    await s.session.queueMutate({ action: 'reorder', clientMutationId: 'mut-2', commandIds: ['b', 'a'], expectedRevisions: [{ commandId: 'a', revision: 1 }] });
    assert.deepEqual(s.frames.map(sent), [
      { method: '_nexus/session/queue/snapshot', params: { sessionId: 'primary' } },
      { method: '_nexus/session/queue/mutate', params: { sessionId: 'primary', action: 'edit', clientMutationId: 'mut-1', commandId: 'cmd_1', expectedRevision: 4, text: 'Updated' } },
      { method: '_nexus/session/queue/mutate', params: { sessionId: 'primary', action: 'reorder', clientMutationId: 'mut-2', commandIds: ['b', 'a'], expectedRevisions: [{ commandId: 'a', revision: 1 }] } },
    ]);
  } finally { await s.close(); }
});

test('an invalid queue mutation is refused locally with zero sends; a conflict keeps the channel usable', async () => {
  const s = await fixture(frame => frame.method === NEXUS_SESSION_METHODS.queueMutate
    ? { error: { code: -32000, message: 'queue mutation conflict', data: { error: 'queue mutation conflict', revision: 6 } } } : '{"commands":[]}');
  try {
    for (const mutation of [undefined, null, [], { action: 'delete', clientMutationId: 'm' }, { action: 'cancel' }, { action: 'cancel', clientMutationId: '  ' },
      { action: 'cancel', clientMutationId: 'm', sessionId: 's_other' }, { action: 'cancel', clientMutationId: 'm', agentId: 'a_other' }]) {
      await assert.rejects(s.session.queueMutate(mutation), TypeError);
    }
    assert.equal(s.frames.length, 0);
    const conflict = await s.session.queueMutate({ action: 'cancel', clientMutationId: 'm', commandId: 'c', expectedRevision: 5 }).catch(error => error);
    assert.ok(conflict instanceof AcpRemoteError); assert.equal(conflict.code, -32000);
    assert.equal(conflict.data.revision.asSafeInteger(), 6);
    assert.ok(Array.isArray((await s.session.queueSnapshot()).commands), 'channel still open after a conflict');
  } finally { await s.close(); }
});

test('nexusExtensions reads the initialize advertisement and refuses a malformed one', () => {
  const result = extensions => parseAcpJson(`{"protocolVersion":1,"_meta":{"nexus":{"extensions":${extensions}}}}`);
  const offered = nexusExtensions(result('["_nexus/session/send_queued_now","_nexus/session/reception"]'));
  assert.deepEqual([...offered], ['_nexus/session/send_queued_now', '_nexus/session/reception']);
  assert.ok(Object.isFrozen(offered)); assert.equal(offered.includes(NEXUS_SESSION_METHODS.backgroundTask), false);
  for (const absent of ['{"protocolVersion":1}', '{"protocolVersion":1,"_meta":null}', '{"protocolVersion":1,"_meta":{"nexus":{}}}']) assert.deepEqual([...nexusExtensions(parseAcpJson(absent))], []);
  for (const malformed of ['"all"', '[1]', 'null', '{}']) assert.throws(() => nexusExtensions(result(malformed)), AcpProtocolError, malformed);
  assert.throws(() => nexusExtensions(null), AcpProtocolError);
});

test('nexusSessionEvent types reception and settlement facts and ignores everything else', () => {
  const received = nexusSessionEvent(notification('_nexus/session/reception', { sessionId: 'primary', requestId: 'p-1', stage: 'terminal_received', admission: 'submitted' }));
  assert.deepEqual({ ...received }, { type: 'reception', sessionId: 'primary', stage: 'terminal_received', admission: 'submitted', hasRequestId: true, requestId: 'p-1' });
  const accepted = nexusSessionEvent(parseAcpMessage('{"jsonrpc":"2.0","method":"_nexus/session/reception","params":{"sessionId":"primary","requestId":9007199254740993,"stage":"api_accepted"}}'));
  assert.equal(accepted.stage, 'api_accepted'); assert.equal(accepted.admission, undefined); assert.equal(accepted.requestId.raw, '9007199254740993');
  assert.equal(nexusSessionEvent(notification('_nexus/session/reception', { sessionId: 'primary', stage: 'api_accepted' })).hasRequestId, false);
  const settled = nexusSessionEvent(notification('_nexus/session/request_settled', { sessionId: 'primary', requestId: 'req_abc', state: 'resolved', resolvedBy: 'acp' }));
  assert.deepEqual({ ...settled }, { type: 'request_settled', sessionId: 'primary', requestId: 'req_abc', state: 'resolved', resolvedBy: 'acp' });

  assert.equal(nexusSessionEvent(notification('session/update', { sessionId: 'primary', update: {} })), undefined);
  assert.equal(nexusSessionEvent(parseAcpMessage('{"jsonrpc":"2.0","id":1,"method":"_nexus/session/reception","params":{}}')), undefined, 'a request is not a fact');
  assert.equal(nexusSessionEvent(undefined), undefined);
  for (const params of [{ stage: 'api_accepted' }, { sessionId: 'primary' }, { sessionId: 'primary', stage: 'x', admission: 1 }]) assert.throws(() => nexusSessionEvent(notification('_nexus/session/reception', params)), AcpProtocolError);
  for (const params of [{ sessionId: 'primary', requestId: 'r', state: 'resolved' }, { sessionId: 'primary', requestId: 1, state: 'resolved', resolvedBy: 'acp' }]) assert.throws(() => nexusSessionEvent(notification('_nexus/session/request_settled', params)), AcpProtocolError);
});

test('reception facts arrive through updates() in order with the prompt they describe', async () => {
  const s = await fixture((frame, peer) => {
    if (frame.method !== 'session/prompt') return undefined;
    const id = JSON.stringify(frame.value.id);
    peer.send(`{"jsonrpc":"2.0","method":"_nexus/session/reception","params":{"sessionId":"primary","requestId":${id},"stage":"terminal_received","admission":"written"}}`);
    peer.send('{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"primary","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"hi"}}}}');
    peer.send(`{"jsonrpc":"2.0","method":"_nexus/session/reception","params":{"sessionId":"primary","requestId":${id},"stage":"api_accepted"}}`);
    return '{"stopReason":"end_turn"}';
  });
  try {
    const updates = s.channel.updates(), seen = [];
    const prompt = s.session.prompt([{ type: 'text', text: 'hello' }]);
    for (let i = 0; i < 3; i++) { const { value } = await updates.next(); const fact = nexusSessionEvent(value); seen.push(fact ? `${fact.stage}:${fact.requestId}` : value.method); }
    await updates.return();
    assert.equal((await prompt).stopReason, 'end_turn');
    const id = s.frames[0].value.id;
    assert.deepEqual(seen, [`terminal_received:${id}`, 'session/update', `api_accepted:${id}`]);
  } finally { await s.close(); }
});
