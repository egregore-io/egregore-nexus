import { test } from 'node:test';
import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { once } from 'node:events';
import { inspect } from 'node:util';
import WebSocket, { WebSocketServer } from 'ws';
import { Client, AcpChannel, AcpRemoteError, parseAcpMessage, stringifyAcpJson } from '../src/index.mjs';

const tick = () => new Promise(resolve => setImmediate(resolve));
const timeout = (promise, ms = 2000) => Promise.race([promise, new Promise((_, reject) => {
  const timer = setTimeout(() => reject(new Error('test witness timed out')), ms); timer.unref();
})]);
function deferred() { let resolve; const promise = new Promise(r => { resolve = r; }); return { promise, resolve }; }
async function fixture(handler, upgrade) {
  const requests = [], frames = [], peers = new Set(), sockets = new Set();
  const http = createServer(); const wss = new WebSocketServer({ noServer: true, perMessageDeflate: false });
  http.on('connection', socket => { sockets.add(socket); socket.on('close', () => sockets.delete(socket)); });
  http.on('upgrade', (request, socket, head) => {
    requests.push(request);
    if (upgrade) { upgrade(request, socket); return; }
    wss.handleUpgrade(request, socket, head, peer => {
      peers.add(peer); peer.on('error', () => {}); peer.on('close', () => peers.delete(peer));
      peer.on('message', data => {
        const raw = data.toString(); frames.push(raw);
        try { handler?.(peer, parseAcpMessage(raw)); } catch (error) { peer.terminate(); throw error; }
      });
    });
  });
  await new Promise(resolve => http.listen(0, '127.0.0.1', resolve));
  return { url: `http://127.0.0.1:${http.address().port}`, requests, frames, peers,
    async close() { for (const peer of peers) peer.terminate(); for (const socket of sockets) socket.destroy();
      await new Promise(resolve => wss.close(resolve)); await new Promise(resolve => http.close(resolve)); } };
}
async function connect(s, options) {
  const client = new Client(s.url, 'test-secret');
  assert.ok(client.agents, 'exact existing-runtime duplex API exists');
  try { return { client, channel: await client.agents.bind('a/日本語', 's exact').acp.connect(options) }; }
  catch (error) { await client.close(); throw error; }
}
function response(peer, frame, result) { peer.send(stringifyAcpJson({ jsonrpc: '2.0', id: frame.value.id, result })); }
const rawRequest = id => `{"jsonrpc":"2.0","id":${id},"method":"initialize","params":{"protocolVersion":1}}`;

// SDK-only writer ownership gate: the actual socket writes this frame, while
// its public ws.send callback remains held. This is not native/Core admission.
function heldWrite(t, raw = '{"jsonrpc":"2.0","method":"_fixture/active"}') {
  const entered = deferred(), released = deferred();
  const send = WebSocket.prototype.send;
  t.mock.method(WebSocket.prototype, 'send', function (data, options, callback) {
    if (data !== raw) return send.call(this, data, options, callback);
    return send.call(this, data, options, error => {
      entered.resolve();
      void released.promise.then(forced => callback(error ?? forced));
    });
  });
  return { raw, entered: entered.promise, release: released.resolve };
}

test('dependent cancel follows its queued prompt and the preceding ordinary FIFO', async t => {
  const gate = heldWrite(t), drained = deferred();
  const s = await fixture((peer, frame) => {
    if (frame.kind === 'request') response(peer, frame, frame.method === 'session/prompt' ? { stopReason: 'end_turn' } : {});
    if (frame.method === '_fixture/done') drained.resolve();
  }); let client;
  try {
    const connected = await connect(s); client = connected.client; const { channel } = connected;
    const active = channel.notifyRaw(gate.raw); await timeout(gate.entered);
    const init = channel.requestRaw(rawRequest(1));
    const config = channel.requestRaw('{"jsonrpc":"2.0","id":2,"method":"session/set_config_option","params":{"sessionId":"primary","configId":"model","value":"offered"}}');
    const prompt = channel.attachExisting().prompt([{ type: 'text', text: 'ordered' }]);
    const cancel = channel.attachExisting().cancel();
    const done = channel.notifyRaw('{"jsonrpc":"2.0","method":"_fixture/done"}');
    gate.release();
    await Promise.all([active, init, config, prompt, cancel, done]); await timeout(drained.promise);
    assert.deepEqual(s.frames.map(raw => parseAcpMessage(raw).method), [
      '_fixture/active', 'initialize', 'session/set_config_option', 'session/prompt', 'session/cancel', '_fixture/done',
    ]);
  } finally { gate.release(); await timeout(client?.close()); await s.close(); }
});

test('callback response retains priority over a blocked dependent cancel', async t => {
  const gate = heldWrite(t), serialized = deferred(), drained = deferred();
  const s = await fixture((peer, frame) => {
    if (frame.kind === 'request') response(peer, frame, frame.method === 'session/prompt' ? { stopReason: 'end_turn' } : {});
    if (frame.method === '_fixture/done') drained.resolve();
  }); let client;
  try {
    const connected = await connect(s, { callbacks: { '_fixture/callback': () => new Proxy({ acknowledged: true }, {
      ownKeys(target) { serialized.resolve(); return Reflect.ownKeys(target); },
    }) } }); client = connected.client; const { channel } = connected;
    const active = channel.notifyRaw(gate.raw); await timeout(gate.entered);
    const init = channel.requestRaw(rawRequest(1));
    const prompt = channel.attachExisting().prompt([{ type: 'text', text: 'ordered' }]);
    const cancel = channel.attachExisting().cancel();
    [...s.peers][0].send('{"jsonrpc":"2.0","id":9007199254740993,"method":"_fixture/callback","params":{}}');
    // Serialization completes synchronously through callback enqueue before
    // this waiter resumes; no private channel state or scheduler sleep is used.
    await timeout(serialized.promise);
    const done = channel.notifyRaw('{"jsonrpc":"2.0","method":"_fixture/done"}');
    gate.release(); await Promise.all([active, init, prompt, cancel, done]); await timeout(drained.promise);
    const frames = s.frames.map(parseAcpMessage);
    assert.deepEqual(frames.map(frame => frame.kind === 'response' ? 'callback response' : frame.method), [
      '_fixture/active', 'callback response', 'initialize', 'session/prompt', 'session/cancel', '_fixture/done',
    ]);
    assert.equal(frames[1].value.id.raw, '9007199254740993');
    assert.equal(frames[1].value.result.acknowledged, true);
  } finally { gate.release(); await timeout(client?.close()); await s.close(); }
});

test('withdrawing an unsent queued prompt rejects its cancels without reaching future work', async t => {
  const gate = heldWrite(t), drained = deferred();
  const s = await fixture((peer, frame) => {
    if (frame.kind === 'request') response(peer, frame, frame.method === 'session/prompt' ? { stopReason: 'end_turn' } : {});
    if (frame.method === '_fixture/done') drained.resolve();
  }); let client;
  try {
    const connected = await connect(s); client = connected.client; const { channel } = connected;
    const active = channel.notifyRaw(gate.raw); await timeout(gate.entered);
    const controller = new AbortController();
    const prompt = channel.attachExisting().prompt([{ type: 'text', text: 'withdrawn' }], { signal: controller.signal });
    const promptRejected = assert.rejects(prompt, /aborted/);
    const cancel = channel.attachExisting().cancel(), another = channel.attachExisting().cancel();
    const cancelled = Promise.allSettled([cancel, another]);
    controller.abort(); await promptRejected;
    const successor = channel.attachExisting().prompt([{ type: 'text', text: 'successor' }]);
    const done = channel.notifyRaw('{"jsonrpc":"2.0","method":"_fixture/done"}');
    gate.release(); await Promise.all([active, successor, done]); await timeout(drained.promise);
    assert.deepEqual((await cancelled).map(result => result.status), ['rejected', 'rejected']);
    assert.deepEqual(s.frames.map(raw => parseAcpMessage(raw).method), ['_fixture/active', 'session/prompt', '_fixture/done']);
    assert.equal(parseAcpMessage(s.frames[1]).value.params.prompt[0].text, 'successor');
  } finally { gate.release(); await timeout(client?.close()); await s.close(); }
});

for (const previousContext of [undefined, 'foreign']) test(`cancel has no dependency on ${previousContext ?? 'future-only'} prompt context`, async t => {
  const gate = heldWrite(t), drained = deferred();
  const s = await fixture((peer, frame) => {
    if (frame.kind === 'request') response(peer, frame, frame.method === 'session/prompt' ? { stopReason: 'end_turn' } : {});
    if (frame.method === '_fixture/done') drained.resolve();
  }); let client;
  try {
    const connected = await connect(s); client = connected.client; const { channel } = connected;
    const active = channel.notifyRaw(gate.raw); await timeout(gate.entered);
    const init = channel.requestRaw(rawRequest(1));
    const foreign = previousContext === undefined ? undefined : channel.request('session/prompt', { sessionId: previousContext, prompt: [] });
    const cancel = channel.attachExisting().cancel();
    const future = channel.attachExisting().prompt([{ type: 'text', text: 'later' }]);
    const done = channel.notifyRaw('{"jsonrpc":"2.0","method":"_fixture/done"}');
    gate.release(); await Promise.all([active, init, foreign, cancel, future, done]); await timeout(drained.promise);
    assert.deepEqual(s.frames.map(raw => {
      const frame = parseAcpMessage(raw); return frame.method === 'session/prompt' ? frame.value.params.sessionId : frame.method;
    }), ['_fixture/active', 'session/cancel', 'initialize', ...(previousContext === undefined ? [] : [previousContext]), 'primary', '_fixture/done']);
  } finally { gate.release(); await timeout(client?.close()); await s.close(); }
});

test('aborting a queued dependent cancel leaves its prompt owned and sends no cancel', async t => {
  const gate = heldWrite(t), drained = deferred();
  const s = await fixture((peer, frame) => {
    if (frame.kind === 'request') response(peer, frame, { stopReason: 'end_turn' });
    if (frame.method === '_fixture/done') drained.resolve();
  }); let client;
  try {
    const connected = await connect(s); client = connected.client; const { channel } = connected;
    const active = channel.notifyRaw(gate.raw); await timeout(gate.entered);
    const prompt = channel.attachExisting().prompt([{ type: 'text', text: 'kept' }]);
    const controller = new AbortController();
    const cancel = channel.attachExisting().cancel({ signal: controller.signal });
    const rejected = assert.rejects(cancel, /aborted/); controller.abort(); await rejected;
    const done = channel.notifyRaw('{"jsonrpc":"2.0","method":"_fixture/done"}');
    gate.release(); await Promise.all([active, prompt, done]); await timeout(drained.promise);
    assert.deepEqual(s.frames.map(raw => parseAcpMessage(raw).method), ['_fixture/active', 'session/prompt', '_fixture/done']);
  } finally { gate.release(); await timeout(client?.close()); await s.close(); }
});

for (const cause of ['close', 'write failure']) test(`${cause} settles queued prompt and dependent cancel without emission`, async t => {
  const gate = heldWrite(t), s = await fixture(); let client;
  try {
    const connected = await connect(s); client = connected.client; const { channel } = connected;
    const active = channel.notifyRaw(gate.raw), activeSettled = Promise.allSettled([active]); await timeout(gate.entered);
    const prompt = channel.attachExisting().prompt([{ type: 'text', text: 'not emitted' }]);
    const cancel = channel.attachExisting().cancel(), settled = Promise.allSettled([prompt, cancel]);
    const closed = cause === 'close' ? channel.close() : channel.closed;
    gate.release(cause === 'write failure' ? new Error('owned fixture write refused') : undefined);
    await timeout(closed); await activeSettled;
    assert.deepEqual((await settled).map(result => result.status), ['rejected', 'rejected']);
    assert.equal(s.frames.some(raw => ['session/prompt', 'session/cancel'].includes(parseAcpMessage(raw).method)), false);
    await assert.rejects(channel.notifyRaw('{"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":"primary"}}'), /closed|unavailable/);
  } finally { gate.release(); await timeout(client?.close()); await s.close(); }
});

test('caller abort after prompt emission does not withdraw its explicit queued cancel', async t => {
  const raw = '{"jsonrpc":"2.0","id":1e0,"method":"session/prompt","params":{"sessionId":"primary","prompt":[]}}';
  const gate = heldWrite(t, raw), cancelled = deferred(); let promptFrame;
  const s = await fixture((peer, frame) => {
    if (frame.method === 'session/prompt') promptFrame = frame;
    if (frame.method === 'session/cancel') { cancelled.resolve(); response(peer, promptFrame, { stopReason: 'cancelled' }); }
  }); let client;
  try {
    const connected = await connect(s); client = connected.client; const { channel } = connected;
    const controller = new AbortController();
    const prompt = channel.requestRaw(raw, { signal: controller.signal }), rejected = assert.rejects(prompt, /aborted/);
    await timeout(gate.entered);
    const cancel = channel.attachExisting().cancel(); controller.abort(); await rejected;
    gate.release(); await cancel; await timeout(cancelled.promise);
    assert.deepEqual(s.frames.map(raw => parseAcpMessage(raw).method), ['session/prompt', 'session/cancel']);
    assert.equal(parseAcpMessage(s.frames[0]).value.id.raw, '1e0');
  } finally { gate.release(); await timeout(client?.close()); await s.close(); }
});

test('explicit bootstrap intent preserves raw calls but refuses primary attachment locally', async () => {
  const s = await fixture((peer, frame) => response(peer, frame, {})); let client;
  try {
    const connected = await connect(s, { intent: 'initial-launch-authentication' }); client = connected.client;
    assert.equal(connected.channel.intent, 'initial-launch-authentication');
    assert.throws(() => connected.channel.attachExisting()); assert.equal(s.frames.length, 0);
    await connected.channel.requestRaw('{"jsonrpc":"2.0","id":-0,"method":"authenticate","params":{"methodId":"offered"}}');
    const url = new URL(s.requests[0].url, s.url);
    assert.deepEqual(url.searchParams.getAll('intent'), ['initial-launch-authentication']);
  } finally { await client?.close(); await s.close(); }
});

test('invalid bootstrap intents fail before creating a socket', async () => {
  const s = await fixture();
  try {
    for (const intent of ['', 'primary', null, false, 'initial-launch-authentication&x=y'])
      await assert.rejects(connect(s, { intent }));
    assert.equal(s.requests.length, 0);
  } finally { await s.close(); }
});

test('named initialize defaults advertise only boolean config and preserve explicit opt-outs', async () => {
  const s = await fixture((peer, frame) => response(peer, frame, { protocolVersion: 1 }));
  let client;
  try {
    const connected = await connect(s); client = connected.client;
    await connected.channel.initialize();
    assert.deepEqual(JSON.parse(s.frames.at(-1)).params.clientCapabilities, { session: { configOptions: { boolean: {} } } });
    for (const capabilities of [{}, null, { session: null }, { session: { configOptions: { boolean: null } } }]) {
      await connected.channel.initialize({ clientCapabilities: capabilities });
      assert.deepEqual(JSON.parse(s.frames.at(-1)).params.clientCapabilities, capabilities);
    }
  } finally { await client?.close(); await s.close(); }
});

test('real WS owns receive so permission and updates progress while prompt result is pending', async () => {
  const admitted = deferred(); let callbackRaw;
  const s = await fixture((peer, frame) => {
    if (frame.method === 'initialize') response(peer, frame, { protocolVersion: 1, agentCapabilities: {} });
    if (frame.method === 'session/prompt') {
      admitted.resolve();
      peer.send('{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"primary","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"progress"}}}}');
      peer.send('{"jsonrpc":"2.0","id":9007199254740993,"method":"session/request_permission","params":{"sessionId":"primary","toolCall":{"toolCallId":"tool"},"options":[{"optionId":"allow-日本語","name":"Allow","kind":"allow_once"}]}}');
      peer.prompt = frame;
    }
    if (frame.kind === 'response') { callbackRaw = frame.raw; assert.equal(frame.value.result.outcome.optionId, 'allow-日本語'); response(peer, peer.prompt, { stopReason: 'end_turn', _meta: { observed: true } }); }
  });
  let client, channel;
  try {
    ({ client, channel } = await connect(s, { onPermission(request, context) {
      assert.equal(request.value.id.raw, '9007199254740993'); assert.equal(context.signal.aborted, false);
      return { outcome: { outcome: 'selected', optionId: request.value.params.options[0].optionId } };
    } }));
    const initialized = await channel.initialize(); assert.equal(initialized.protocolVersion.asSafeInteger(), 1);
    const count = s.frames.length;
    const session = channel.attachExisting(); assert.equal(session.sessionId, 'primary'); assert.equal(s.frames.length, count);
    const updates = channel.updates(); const update = updates.next();
    const result = await timeout(session.prompt([{ type: 'text', text: 'hello' }]));
    await admitted.promise; assert.equal(result.stopReason, 'end_turn');
    assert.equal((await update).value.value.params.update.content.text, 'progress'); await updates.return();
    assert.match(callbackRaw, /"id":9007199254740993[,}]/);
    const req = s.requests[0]; assert.equal(req.headers.authorization, 'Bearer test-secret'); assert.equal(req.headers.cookie, undefined);
    assert.equal(req.headers['sec-websocket-protocol'], 'nexus-acp-v1');
    const url = new URL(req.url, s.url); assert.equal(url.pathname, '/api/v1/agents/a%2F%E6%97%A5%E6%9C%AC%E8%AA%9E/acp');
    assert.equal(url.searchParams.get('expectedSessionId'), 's exact'); assert.equal(url.searchParams.size, 1);
  } finally { await client?.close(); await s.close(); }
});

test('raw transport preserves exponent IDs and extension metadata without Number conversion', async () => {
  const s = await fixture((peer, frame) => peer.send(frame.raw.replace('"method":"initialize","params":{"protocolVersion":1}', '"result":{"large":9007199254740993,"huge":1e400,"__proto__":null}')));
  let client;
  try {
    const connected = await connect(s); client = connected.client;
    for (const id of ['1e0', '9007199254740993', 'null']) {
      const raw = rawRequest(id); const frame = await connected.channel.requestRaw(raw);
      assert.equal(s.frames.at(-1), raw); assert.equal(frame.value.result.huge.raw, '1e400');
      assert.equal(frame.value.result.large.raw, '9007199254740993');
    }
  } finally { await client?.close(); await s.close(); }
});

test('aborted emitted requests retain admission until their actual late responses', async () => {
  const received = deferred(); const held = [];
  const s = await fixture((peer, frame) => { held.push([peer, frame]); if (held.length === 8) received.resolve(); });
  let client;
  try {
    const connected = await connect(s); client = connected.client; const { channel } = connected;
    const controller = new AbortController();
    const waits = Array.from({ length: 8 }, (_, i) => channel.requestRaw(rawRequest(i), { signal: controller.signal }));
    const settled = Promise.allSettled(waits); await received.promise; controller.abort();
    assert.equal((await settled).every(result => result.status === 'rejected'), true);
    await assert.rejects(channel.requestRaw(rawRequest(9)), /capacity/i);
    assert.equal(s.frames.length, 8);
    for (const [peer, frame] of held) response(peer, frame, {});
    await tick(); await tick();
    const next = channel.requestRaw(rawRequest(10));
    while (held.length < 9) await tick(); response(...held[8], {}); await next;
    assert.equal(s.frames.some(raw => raw.includes('session/cancel')), false);
  } finally { await client?.close(); await s.close(); }
});

test('slow foreign permission handler cannot block explicit cancel or owned close', async () => {
  const called = deferred(), foreign = deferred(), cancelled = deferred(); let handlerSignal, peerClosed;
  const s = await fixture((peer, frame) => {
    if (frame.method === 'session/prompt') {
      peerClosed = once(peer, 'close');
      peer.send('{"jsonrpc":"2.0","id":1e0,"method":"session/request_permission","params":{"sessionId":"primary","toolCall":{"toolCallId":"t"},"options":[]}}');
    }
    if (frame.method === 'session/cancel') cancelled.resolve();
  });
  let client;
  try {
    const connected = await connect(s, { onPermission(_request, { signal }) { handlerSignal = signal; called.resolve(); return foreign.promise; } }); client = connected.client;
    const prompt = connected.channel.attachExisting().prompt([{ type: 'text', text: 'wait' }]); const rejected = assert.rejects(prompt);
    await called.promise; await connected.channel.attachExisting().cancel(); await timeout(cancelled.promise);
    await timeout(connected.channel.close()); await rejected; await peerClosed;
    assert.equal(handlerSignal.aborted, true);
    foreign.resolve({ outcome: { outcome: 'selected', optionId: 'unoffered' } }); await tick();
    assert.equal(s.frames.filter(raw => parseAcpMessage(raw).kind === 'response').length, 0);
    assert.equal(s.frames.filter(raw => raw.includes('session/cancel')).length, 1, 'close never emits another cancel');
  } finally { await client?.close(); await s.close(); }
});

test('missing or invalid permission selection never autoapproves', async () => {
  for (const onPermission of [undefined, () => ({ outcome: { outcome: 'selected', optionId: 'foreign' } }), () => { throw new Error('private handler error'); }]) {
    const answer = deferred();
    const s = await fixture((peer, frame) => {
      if (frame.method === 'initialize') peer.send('{"jsonrpc":"2.0","id":1,"method":"session/request_permission","params":{"sessionId":"primary","toolCall":{"toolCallId":"t"},"options":[{"optionId":"yes","kind":"allow_once","name":"Yes"}]}}');
      if (frame.kind === 'response') { answer.resolve(frame); response(peer, { value: { id: 'held' } }, {}); }
    });
    let client;
    try {
      const connected = await connect(s, { onPermission }); client = connected.client;
      const held = connected.channel.requestRaw(rawRequest('"held"')); const settled = Promise.allSettled([held]);
      const frame = await timeout(answer.promise); assert.equal(frame.value.result.outcome.outcome, 'cancelled');
      await settled;
    } finally { await client?.close(); await s.close(); }
  }
});

test('redirect refusal does not forward bearer credentials to another socket', async () => {
  let secondHits = 0;
  const second = await fixture(() => {}, (_req, socket) => { secondHits++; socket.destroy(); });
  const first = await fixture(() => {}, (_req, socket) => socket.end(`HTTP/1.1 302 Found\r\nLocation: ${second.url}/secret\r\nContent-Length: 0\r\n\r\n`));
  try { await assert.rejects(connect(first), /unavailable|HTTP 302/i); assert.equal(secondHits, 0); }
  finally { await first.close(); await second.close(); }
});

test('malformed/binary/UTF8 ingress closes owned transport with sanitized diagnostics', async () => {
  for (const send of [peer => peer.send('{"jsonrpc":"2.0","method":"x","params":{"secret":"test-secret","x":1,"x":2}}'), peer => peer.send('binary', { binary: true }), peer => peer.send(Buffer.from([0xff]), { binary: false })]) {
    const s = await fixture(peer => send(peer)); let client;
    try {
      const connected = await connect(s); client = connected.client;
      const wait = connected.channel.requestRaw(rawRequest(1));
      await assert.rejects(wait, error => !String(error).includes('test-secret'));
      await timeout(connected.channel.closed);
    } finally { await client?.close(); await s.close(); }
  }
});

test('client close aborts pending handshake, synchronously fences connect and has a safe ignored result', async () => {
  const entered = deferred(); const s = await fixture(() => {}, () => entered.resolve());
  const client = new Client(s.url, 'test-secret');
  try {
    assert.ok(client.agents, 'duplex API exists');
    const held = client.agents.bind('a', 's').acp.connect(); const rejection = assert.rejects(held);
    await entered.promise; const closed = client.close();
    await assert.rejects(client.agents.bind('a', 's').acp.connect(), /closed/);
    await timeout(closed); await rejection; client.close();
  } finally { await client.close(); await s.close(); }
});

test('direct exported connector validates origin, binding and bearer before any network effects', async () => {
  for (const url of ['file:///tmp/acp', 'http://user:test-secret@localhost', 'http://localhost/?token=test-secret']) {
    await assert.rejects(AcpChannel.connect(url, 'test-secret', 'a', 's'), TypeError);
  }
  await assert.rejects(AcpChannel.connect('http://localhost', 'test-secret\r\nInjected: yes', 'a', 's'), TypeError);
  await assert.rejects(AcpChannel.connect('http://localhost', 'test-secret', '', 's'), TypeError);
});

test('native error retains lossless explicit access but default diagnostics exclude body', async () => {
  const s = await fixture((peer, frame) => peer.send(`{"jsonrpc":"2.0","id":${JSON.stringify(frame.value.id)},"error":{"code":-32602,"message":"private-native-message","data":{"secret":"test-secret","large":9007199254740993}}}`));
  let client;
  try {
    const connected = await connect(s); client = connected.client;
    await assert.rejects(connected.channel.initialize(), error => {
      assert.ok(error instanceof AcpRemoteError); assert.equal(error.code, -32602);
      assert.equal(error.remoteMessage, 'private-native-message'); assert.equal(error.data.large.raw, '9007199254740993');
      assert.equal(error.hasData, true); assert.equal(inspect(error).includes('test-secret'), false);
      assert.equal(String(error).includes('private-native-message'), false); assert.equal(JSON.stringify(error).includes('test-secret'), false);
      return true;
    });
  } finally { await client?.close(); await s.close(); }
});

test('retained outgoing request bytes leave reserved service for cancel', async () => {
  const admitted = deferred(), cancelled = deferred(); let held;
  const s = await fixture((peer, frame) => {
    if (frame.kind === 'request') { held = [peer, frame]; admitted.resolve(); }
    if (frame.method === 'session/cancel') cancelled.resolve();
  });
  let client;
  try {
    const connected = await connect(s); client = connected.client; const { channel } = connected;
    const large = '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"padding":"' + 'a'.repeat(16 * 1024 * 1024 - 512) + '"}}';
    const pending = channel.requestRaw(large); const settled = Promise.allSettled([pending]); await timeout(admitted.promise, 5000);
    await assert.rejects(channel.requestRaw('{"jsonrpc":"2.0","id":2,"method":"initialize","params":{"padding":"' + 'a'.repeat(1024) + '"}}'), /capacity/);
    await channel.attachExisting().cancel(); await timeout(cancelled.promise);
    response(...held, {}); await settled;
    await assert.rejects(channel.notifyRaw('{"jsonrpc":"2.0","method":"_x","params":{"padding":"' + 'a'.repeat(16 * 1024 * 1024) + '"}}'), /invalid ACP/);
    assert.equal(s.frames.length, 2, 'over-limit frames and retained overflow have no wire effects');
  } finally { await client?.close(); await s.close(); }
});

test('currently yielded update remains charged and overflow closes instead of silently dropping', async () => {
  const first = deferred();
  const s = await fixture((peer, frame) => { response(peer, frame, { protocolVersion: 1 }); first.resolve(peer); }); let client;
  try {
    const connected = await connect(s); client = connected.client; const { channel } = connected;
    await channel.initialize(); const peer = await first.promise;
    const updates = channel.updates(); const firstRead = updates.next();
    const raw = '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"primary","update":{"sessionUpdate":"_fixture"}}}';
    peer.send(raw); await firstRead;
    for (let i = 0; i < 14; i++) peer.send(raw);
    await timeout(channel.closed);
    await assert.rejects(channel.initialize(), /capacity/);
    await updates.return();
  } finally { await client?.close(); await s.close(); }
});

test('foreign handlers stay bounded while live and late rejected promises are consumed on close', async () => {
  const received = deferred(), rejected = [];
  const s = await fixture((peer, frame) => {
    response(peer, frame, { protocolVersion: 1 }); received.resolve(peer);
  }); let client;
  try {
    const connected = await connect(s, { onPermission() { return new Promise((_resolve, reject) => rejected.push(reject)); } }); client = connected.client;
    await connected.channel.initialize(); const peer = await received.promise;
    for (let id = 1; id <= 8; id++) peer.send(`{"jsonrpc":"2.0","id":${id},"method":"session/request_permission","params":{"sessionId":"primary","toolCall":{"toolCallId":"t"},"options":[]}}`);
    while (rejected.length < 8) await tick();
    peer.send('{"jsonrpc":"2.0","id":9,"method":"session/request_permission","params":{"sessionId":"primary","toolCall":{"toolCallId":"t"},"options":[]}}');
    await timeout(connected.channel.closed); assert.equal(rejected.length, 8);
    for (const reject of rejected) reject(new Error('private late failure'));
    await tick(); assert.equal(s.frames.length, 1, 'no automatic callback approval or replay');
  } finally { await client?.close(); await s.close(); }
});

test('numeric-equivalent outstanding request IDs are rejected before a second send', async () => {
  const received = deferred(); const s = await fixture(() => received.resolve()); let client;
  try {
    const connected = await connect(s); client = connected.client;
    const first = connected.channel.requestRaw(rawRequest('1e0')); const settled = Promise.allSettled([first]);
    await received.promise; await assert.rejects(connected.channel.requestRaw(rawRequest('1.0')), /capacity/);
    assert.equal(s.frames.length, 1); await connected.channel.close(); await settled;
  } finally { await client?.close(); await s.close(); }
});

test('aborting an unsent queued cancel rejects its wait and never emits it', async () => {
  const s = await fixture(() => {}); let client;
  try {
    const connected = await connect(s); client = connected.client; const peer = [...s.peers][0]; peer.pause();
    const raw = '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"padding":"' + 'a'.repeat(16 * 1024 * 1024 - 512) + '"}}';
    const held = connected.channel.requestRaw(raw); const settled = Promise.allSettled([held]);
    const controller = new AbortController(); const cancel = connected.channel.attachExisting().cancel({ signal: controller.signal });
    const observed = cancel.then(() => 'fulfilled', () => 'rejected'); controller.abort();
    const state = await Promise.race([observed, new Promise(resolve => setTimeout(() => resolve('pending'), 30))]);
    peer.resume(); await connected.channel.close(); await settled; await observed;
    assert.equal(state, 'rejected', 'local wait must not remain attached to the blocked writer');
    assert.equal(s.frames.some(raw => raw.includes('session/cancel')), false);
  } finally { await client?.close(); await s.close(); }
});

test('permission callback retains progress when the ordinary update frame budget is full', async () => {
  const ready = deferred(), answered = deferred();
  const s = await fixture((peer, frame) => {
    if (frame.kind === 'request') { response(peer, frame, {}); ready.resolve(peer); }
    else if (frame.kind === 'response') answered.resolve(frame);
  }); let client;
  try {
    const connected = await connect(s); client = connected.client;
    await connected.channel.requestRaw(rawRequest(0)); const peer = await ready.promise;
    for (let i = 0; i < 14; i++) peer.send('{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"primary","update":{"sessionUpdate":"_fixture"}}}');
    peer.send('{"jsonrpc":"2.0","id":1e0,"method":"session/request_permission","params":{"sessionId":"primary","toolCall":{"toolCallId":"t"},"options":[]}}');
    assert.equal((await timeout(answered.promise)).value.result.outcome.outcome, 'cancelled');
    const updates = connected.channel.updates(); for (let i = 0; i < 14; i++) assert.equal((await updates.next()).done, false);
    await updates.return();
  } finally { await client?.close(); await s.close(); }
});

test('aggregate callback payload bytes include all held foreign handler tickets', async () => {
  const ready = deferred(); let called = 0;
  const s = await fixture((peer, frame) => { response(peer, frame, {}); ready.resolve(peer); }); let client;
  try {
    const connected = await connect(s, { onPermission() { called++; return new Promise(() => {}); } }); client = connected.client;
    await connected.channel.requestRaw(rawRequest(0)); const peer = await ready.promise;
    const prefix = id => `{"jsonrpc":"2.0","id":${id},"method":"session/request_permission","params":{"sessionId":"primary","toolCall":{"toolCallId":"t"},"options":[],"padding":"`;
    for (let id = 1; id <= 4; id++) { const head = prefix(id); peer.send(head + 'a'.repeat(8 * 1024 * 1024 - Buffer.byteLength(head) - 3) + '"}}'); }
    while (called < 4) await tick();
    peer.send(prefix(5) + '"}}'); await timeout(connected.channel.closed, 5000);
    assert.equal(called, 4, 'over-budget fifth callback never invokes foreign code');
    assert.equal(s.frames.length, 1);
  } finally { await client?.close(); await s.close(); }
});

test('bounded queued writes and active write are all settled by close', async () => {
  const s = await fixture(() => {}); let client;
  try {
    const connected = await connect(s); client = connected.client; [...s.peers][0].pause();
    const waits = [connected.channel.requestRaw('{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"padding":"' + 'a'.repeat(8 * 1024 * 1024) + '"}}')];
    for (let i = 0; i < 13; i++) waits.push(connected.channel.notifyRaw('{"jsonrpc":"2.0","method":"_fixture"}'));
    const settled = Promise.allSettled(waits);
    await assert.rejects(connected.channel.notifyRaw('{"jsonrpc":"2.0","method":"_overflow"}'), /capacity/);
    const control = connected.channel.attachExisting().cancel(); const controlSettled = Promise.allSettled([control]);
    await timeout(connected.channel.close());
    assert.equal((await settled).length, 14); await controlSettled;
    assert.equal(s.frames.length, 0, 'paused peer receives no operation replay');
  } finally { await client?.close(); await s.close(); }
});

test('opening deadline is not reused as a prompt result deadline', async () => {
  const admitted = deferred(); const s = await fixture((peer, frame) => admitted.resolve([peer, frame])); let client;
  try {
    const connected = await connect(s, { handshakeTimeoutMs: 100 }); client = connected.client;
    let done = false; const prompt = connected.channel.attachExisting().prompt([{ type: 'text', text: 'held turn' }]);
    void prompt.then(() => { done = true; }, () => { done = true; }); const held = await admitted.promise;
    await new Promise(resolve => setTimeout(resolve, 130)); assert.equal(done, false);
    response(...held, { stopReason: 'end_turn' }); assert.equal((await prompt).stopReason, 'end_turn');
  } finally { await client?.close(); await s.close(); }
});

for (const method of ['initialize', 'prompt']) test(`${method} helper rejects fabricated result rather than claim native success`, async () => {
  const s = await fixture((peer, frame) => response(peer, frame, { fabricated: true })); let client;
  try {
    const connected = await connect(s); client = connected.client;
    const call = method === 'initialize' ? connected.channel.initialize() : connected.channel.attachExisting().prompt([{ type: 'text', text: 'x' }]);
    await assert.rejects(call, /invalid ACP/);
  } finally { await client?.close(); await s.close(); }
});

test('WebSocket pong staging stays bounded behind a blocked owned writer', async () => {
  const s = await fixture(() => {}); let client;
  try {
    const connected = await connect(s); client = connected.client; const peer = [...s.peers][0]; peer.pause();
    const held = connected.channel.requestRaw('{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"padding":"' + 'a'.repeat(8 * 1024 * 1024) + '"}}');
    const settled = Promise.allSettled([held]);
    for (let i = 0; i < 20; i++) peer.ping('bounded');
    await timeout(connected.channel.closed); await settled;
  } finally { await client?.close(); await s.close(); }
});

test('duplex AbortSignal ownership does not require post-20.0 AbortSignal.any', async () => {
  const original = AbortSignal.any; const s = await fixture((peer, frame) => response(peer, frame, {})); let client;
  try {
    AbortSignal.any = undefined;
    const controller = new AbortController(); const connected = await connect(s, { signal: controller.signal }); client = connected.client;
    await connected.channel.requestRaw(rawRequest(1)); controller.abort(); await timeout(connected.channel.closed);
  } finally { AbortSignal.any = original; await client?.close(); await s.close(); }
});

test('callback registrations answer exactly once and unregistration gives method-not-found', async () => {
  const ready = deferred(), first = deferred(), second = deferred(); let replies = 0;
  const s = await fixture((peer, frame) => {
    if (frame.kind === 'request') { response(peer, frame, {}); ready.resolve(peer); }
    if (frame.kind === 'response') { replies++; (replies === 1 ? first : second).resolve(frame); }
  }); let client;
  try {
    const connected = await connect(s); client = connected.client; const { channel } = connected;
    const remove = channel.registerCallback('_fixture/callback', () => ({ exact: parseAcpMessage('{"jsonrpc":"2.0","id":1e0,"result":{}}').value.id }));
    await channel.requestRaw(rawRequest(0)); const peer = await ready.promise;
    const request = '{"jsonrpc":"2.0","id":9007199254740993,"method":"_fixture/callback","params":{}}';
    peer.send(request); const accepted = await timeout(first.promise); assert.equal(accepted.value.result.exact.raw, '1e0');
    assert.match(accepted.raw, /"id":9007199254740993[,}]/);
    remove(); peer.send(request); const refused = await timeout(second.promise);
    assert.equal(refused.value.error.code.asSafeInteger(), -32601); assert.equal(replies, 2);
  } finally { await client?.close(); await s.close(); }
});

test('raw API rejects wrong directions without writes and unknown peer responses close without replies', async () => {
  const s = await fixture(peer => peer.send('{"jsonrpc":"2.0","id":"unowned","result":{}}')); let client;
  try {
    const connected = await connect(s); client = connected.client; const { channel } = connected;
    await assert.rejects(channel.requestRaw('{"jsonrpc":"2.0","method":"_notification"}'), TypeError);
    await assert.rejects(channel.notifyRaw('{"jsonrpc":"2.0","id":1,"result":{}}'), TypeError);
    assert.equal(s.frames.length, 0);
    await assert.rejects(channel.requestRaw(rawRequest(0))); await timeout(channel.closed);
    assert.equal(s.frames.length, 1);
  } finally { await client?.close(); await s.close(); }
});

test('update iterator rejects a second held receive and return settles its owned first wait', async () => {
  const s = await fixture(() => {}); let client;
  try {
    const connected = await connect(s); client = connected.client;
    const updates = connected.channel.updates(), pending = updates.next();
    await assert.rejects(updates.next(), /one pending/);
    await updates.return(); assert.equal((await pending).done, true);
    const next = connected.channel.updates(), reading = next.next(), settled = assert.rejects(reading);
    await connected.channel.close(); await settled; await next.return();
  } finally { await client?.close(); await s.close(); }
});

test('prompt helper keeps ordered mixed content and exact metadata without text fallback', async () => {
  const s = await fixture((peer, frame) => response(peer, frame, { stopReason: 'end_turn' })); let client;
  try {
    const connected = await connect(s); client = connected.client;
    const exact = parseAcpMessage('{"jsonrpc":"2.0","id":0,"result":{"n":1e400}}').value.result.n;
    await connected.channel.attachExisting().prompt([
      { type: 'text', text: 'first' },
      { type: 'image', mimeType: 'image/png', data: 'AA==', _meta: { exact } },
      { type: 'audio', mimeType: 'audio/wav', data: 'AA==' },
      { type: 'resource_link', uri: 'https://invalid.example/unfetched', name: 'not fetched' },
      { type: 'text', text: 'last' },
    ]);
    const sent = parseAcpMessage(s.frames[0]); assert.equal(sent.value.params.sessionId, 'primary');
    assert.deepEqual(sent.value.params.prompt.map(block => block.type), ['text', 'image', 'audio', 'resource_link', 'text']);
    assert.equal(sent.value.params.prompt[1]._meta.exact.raw, '1e400'); assert.equal(s.frames.length, 1);
  } finally { await client?.close(); await s.close(); }
});

test('malformed permission options never enter user handler code', async () => {
  let called = 0;
  const s = await fixture(peer => peer.send('{"jsonrpc":"2.0","id":1,"method":"session/request_permission","params":{"sessionId":"primary","toolCall":{"toolCallId":"t"},"options":[null]}}')); let client;
  try {
    const connected = await connect(s, { onPermission() { called++; return { outcome: { outcome: 'cancelled' } }; } }); client = connected.client;
    const wait = connected.channel.requestRaw(rawRequest(0)); const rejected = assert.rejects(wait);
    await timeout(connected.channel.closed); await rejected; assert.equal(called, 0);
  } finally { await client?.close(); await s.close(); }
});

for (const location of ['options', 'callback-map']) test(`reentrant close during ${location} capture cannot orphan a new socket`, async () => {
  const s = await fixture(() => {}); const client = new Client(s.url, 'test-secret'); let acquired, closing;
  const getter = () => { closing = client.close(); return () => ({ outcome: { outcome: 'cancelled' } }); };
  const options = location === 'options'
    ? Object.defineProperty({}, 'onPermission', { enumerable: true, get: getter })
    : { callbacks: Object.defineProperty({}, '_fixture', { enumerable: true, get: getter }) };
  try {
    const outcome = await client.agents.bind('a', 's').acp.connect(options).then(channel => { acquired = channel; return 'open'; }, () => 'closed');
    await timeout(closing); await acquired?.close();
    assert.equal(outcome, 'closed'); assert.equal(s.requests.length, 0);
  } finally { await acquired?.close(); await client.close(); await s.close(); }
});

for (const trap of ['ownKeys', 'getOwnPropertyDescriptor']) test(`callback result Proxy ${trap} close joins without post-stop admission or late writes`, async () => {
  const closingStarted = deferred(); let channel, client, joined = false;
  const s = await fixture(peer => peer.send('{"jsonrpc":"2.0","id":9007199254740993,"method":"_fixture/callback","params":{}}'));
  try {
    ({ client, channel } = await connect(s, { callbacks: { '_fixture/callback': () => new Proxy({ answer: 'retained' }, {
      [trap](target, key) {
        const closing = channel.close(); closingStarted.resolve({ closing });
        return trap === 'ownKeys' ? Reflect.ownKeys(target) : Reflect.getOwnPropertyDescriptor(target, key);
      },
    }) } }));
    const wait = channel.requestRaw(rawRequest(0)); const settled = Promise.allSettled([wait]);
    const { closing } = await timeout(closingStarted.promise);
    await timeout(closing); joined = true;
    assert.equal((await settled)[0].status, 'rejected');
    assert.equal(s.frames.length, 1, 'no callback reply is enqueued or emitted after its serializer closes the channel');
    await assert.rejects(channel.requestRaw(rawRequest(1)), /closed/);
  } finally {
    // A RED must still clean the real peer/socket even if the broken SDK join is pending.
    if (joined) await client?.close(); else void client?.close();
    await s.close();
  }
});

for (const method of ['request', 'prompt']) test(`${method} serialization Proxy close rejects before dispatch and joins`, async () => {
  const s = await fixture(() => {}); let client, channel, closing;
  try {
    ({ client, channel } = await connect(s));
    const payload = new Proxy({ type: 'text', text: 'not emitted' }, {
      ownKeys(target) { closing = channel.close(); return Reflect.ownKeys(target); },
    });
    const wait = method === 'request' ? channel.request('initialize', payload) : channel.attachExisting().prompt([payload]);
    await assert.rejects(wait, /closed/); await timeout(closing);
    assert.equal(s.frames.length, 0);
  } finally { await client?.close(); await s.close(); }
});

test('non-closing callback result Proxy retains normal serialization and one-shot reply', async () => {
  const answered = deferred(); let request;
  const s = await fixture((peer, frame) => {
    if (frame.kind === 'request') { request = frame; peer.send('{"jsonrpc":"2.0","id":1e0,"method":"_fixture/callback","params":{}}'); }
    if (frame.kind === 'response') { answered.resolve(frame); response(peer, request, {}); }
  }); let client;
  try {
    const connected = await connect(s, { callbacks: { '_fixture/callback': () => new Proxy({ answer: 'retained' }, {}) } }); client = connected.client;
    await connected.channel.requestRaw(rawRequest(0));
    assert.equal((await answered.promise).value.result.answer, 'retained');
    assert.equal(s.frames.length, 2); await timeout(connected.channel.close());
  } finally { await client?.close(); await s.close(); }
});
