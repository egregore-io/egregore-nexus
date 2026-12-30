import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';

async function startFakeDaemon(dir, onRequest) {
  const home = path.join(dir, 'nexus-home');
  const runtimeDir = path.join(home, 'runtime');
  fs.mkdirSync(runtimeDir, { recursive: true, mode: 0o700 });
  const sockPath = path.join(runtimeDir, 'daemon.sock');
  const daemonBootId = 'boot-test-msg-q';
  const token = 'secret-ipc-token';
  fs.writeFileSync(
    path.join(runtimeDir, 'daemon-ipc.json'),
    JSON.stringify({ version: 1, daemonBootId, nodeId: 'node-local', path: sockPath, token, capabilities: [] }),
    { mode: 0o600 },
  );
  const server = net.createServer(socket => {
    let buf = Buffer.alloc(0);
    socket.on('data', chunk => {
      buf = Buffer.concat([buf, chunk]);
      while (buf.length >= 4) {
        const len = buf.readUInt32BE(0);
        if (buf.length < 4 + len) break;
        const body = buf.subarray(4, 4 + len);
        buf = buf.subarray(4 + len);
        const req = JSON.parse(body.toString('utf8'));
        const reply = onRequest(req, daemonBootId);
        const encoded = Buffer.from(JSON.stringify(reply));
        const header = Buffer.alloc(4);
        header.writeUInt32BE(encoded.length, 0);
        socket.write(Buffer.concat([header, encoded]));
      }
    });
  });
  await new Promise(resolve => server.listen(sockPath, resolve));
  return {
    home,
    daemonBootId,
    close: () => new Promise(resolve => server.close(resolve)),
  };
}

test('Message reads, searches, lists DM history/recency, sends DM/post, and marks seen over local transport', async t => {
  const { Nexus } = await import('../src/connection.mjs');
  const { Message, permits } = await import('../dist/objects.mjs');
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'nx-msg-'));
  const agent = { agentId: 'a_worker', sessionId: 's_worker', name: 'worker' };
  const thread = { threadId: 't_ops', name: 'ops' };
  const seen = [];
  let enforced = false;

  const daemon = await startFakeDaemon(dir, ({ requestId, call, caller }, boot) => {
    const ok = value => ({ version: 1, requestId, result: value });
    if (call.method === 'local.operator.session.status') return ok({ enforceOperatorLoginProof: enforced });
    if (call.method === 'local.operator.proof.register') {
      return ok({
        ok: true,
        daemonBootId: boot,
        attestation: { daemonBootId: boot, pubkey: call.params.pubkey, expiresAtMs: Date.now() + 60000, pid: process.pid },
      });
    }
    if (call.method === 'messages.read') {
      assert.equal(caller?.sessionId, 'local-operator');
      seen.push(['read', call.params]);
      return ok({ message: { id: call.params.id, from: 'worker', createdAt: 1000, body: 'hi', futureField: true } });
    }
    if (call.method === 'messages.search') {
      seen.push(['search', call.params]);
      return ok({
        daemonBootId: 'live-stream-epoch-1',
        livePosition: { bootId: 'live-stream-epoch-1', liveSeq: 9 },
        hits: [{ messageId: 'm_1', snippet: 'hi', extra: 1 }],
      });
    }
    if (call.method === 'dm.history') {
      seen.push(['dm.history', call.params]);
      if (call.params.peer === 'bad-epoch') {
        return ok({
          daemonBootId: 'live-stream-epoch-1',
          livePosition: { bootId: 'live-stream-epoch-2', liveSeq: 10 },
          items: [],
          hasMore: false,
        });
      }
      return ok({
        daemonBootId: 'live-stream-epoch-1',
        livePosition: { bootId: 'live-stream-epoch-1', liveSeq: 10 },
        items: [{ messageId: 'm_dm', from: 'operator', when: 2000, body: 'hello', extraField: 'ok' }],
        hasMore: false,
      });
    }
    if (call.method === 'dm.recency') {
      seen.push(['dm.recency', call.params]);
      return ok({
        daemonBootId: 'live-stream-epoch-1',
        livePosition: { bootId: 'live-stream-epoch-1', liveSeq: 11 },
        peers: [{ name: 'worker', when: 2000, extra: 42 }],
      });
    }
    if (call.method === 'live.command') {
      assert.ok(call.params.operatorProof?.sig);
      seen.push([call.params.method, call.params.params]);
      if (call.params.method === 'unread.seen') {
        return ok({ callId: call.params.callId, ok: true, status: 'done',
          result: { ok: true, scope: 'thread', target: 'ops', seenAt: 3000, extra: true } });
      }
      return ok({ callId: call.params.callId, ok: true, status: 'done', result: { messageId: 'm_sent', extra: 1 } });
    }
    throw new Error(`unexpected method: ${call.method}`);
  });
  t.after(async () => { await daemon.close(); fs.rmSync(dir, { recursive: true, force: true }); });

  const nexus = await Nexus.connect({ nexusHome: daemon.home });
  const binding = {
    ...nexus,
    signal: new AbortController().signal,
    current: () => true,
    observe: () => () => {},
    transport: {
      write: (bytes, options) => nexus.transport.write(bytes, {
        ...options,
        authorize: call => permits(call, {
          capabilities: nexus.capabilities,
          lookup: (kind, id) => kind === 'Agent' && id === agent.agentId ? agent
            : kind === 'Thread' && id === thread.threadId ? thread : undefined,
        }),
      }),
    },
  };

  const single = await new Message(binding, { messageId: 'm_1' }).read();
  assert.equal(single.state, 'done');
  assert.equal(single.value.messageId, 'm_1');
  assert.equal(single.value.body, 'hi');

  const found = await Message.search(binding, 'hello', { limit: 10, thread: 'ops' });
  assert.equal(found.state, 'done');
  assert.equal(found.value.hits.length, 1);

  const page = await Message.dmHistory(binding, 'worker', { me: 'operator', limit: 25 });
  assert.equal(page.state, 'done');
  assert.equal(page.value.items[0].body, 'hello');
  assert.equal(page.value.hasMore, false);

  const recency = await Message.dmRecency(binding, { me: 'operator', limit: 50 });
  assert.equal(recency.state, 'done');
  assert.equal(recency.value.peers[0].name, 'worker');

  const dmRes = await Message.dm(binding, { agentId: 'a_worker', name: 'worker' }, 'ping', { idempotencyKey: 'dm-1' });
  assert.equal(dmRes.state, 'done');
  assert.equal(dmRes.value.messageId, 'm_sent');

  const postRes = await Message.post(binding, 'ops', 'status update', { expectedThreadId: 't_ops', idempotencyKey: 'post-1' });
  assert.equal(postRes.state, 'done');
  assert.equal(postRes.value.messageId, 'm_sent');

  const seenRes = await Message.seen(binding, { scope: 'thread', target: 'ops', threadId: 't_ops', lastMessageId: 'm_sent', lastAt: 3000 });
  assert.equal(seenRes.state, 'done');
  assert.equal(seenRes.value.seenAt, 3000);

  // Unknown threadId or mismatched thread name is rejected by permits before leaving transport.
  const badPost = await Message.post(binding, 'other', 'bad', { expectedThreadId: 't_ops', idempotencyKey: 'post-bad' });
  assert.equal(badPost.state, 'not_reached');

  // Mismatched live stream epoch in reply yields unknown instead of trusting mixed rows.
  const badEpoch = await Message.dmHistory(binding, 'bad-epoch');
  assert.equal(badEpoch.state, 'unknown');

  // Enforced login proof refuses direct query reads.
  enforced = true;
  assert.equal((await Message.dmHistory(binding, 'worker')).state, 'refused');
  assert.deepEqual(seen.map(([m]) => m), ['read', 'search', 'dm.history', 'dm.recency', 'message.dm', 'message.post', 'unread.seen', 'dm.history']);
});

test('Question lists pending requests and sends signed answers bound to session and request identity', async t => {
  const { Nexus } = await import('../src/connection.mjs');
  const { Question, permits } = await import('../dist/objects.mjs');
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'nx-q-'));
  const pendingQuestion = { requestId: 'q_perm_1', sessionId: 's_worker', title: 'Allow command?' };
  const calls = [];

  const daemon = await startFakeDaemon(dir, ({ requestId, call, caller }, boot) => {
    const ok = value => ({ version: 1, requestId, result: value });
    if (call.method === 'local.operator.session.status') return ok({ enforceOperatorLoginProof: false });
    if (call.method === 'local.operator.proof.register') {
      return ok({
        ok: true,
        daemonBootId: boot,
        attestation: { daemonBootId: boot, pubkey: call.params.pubkey, expiresAtMs: Date.now() + 60000, pid: process.pid },
      });
    }
    if (call.method === 'questions.pending') {
      assert.equal(caller?.sessionId, 'local-operator');
      calls.push(['questions.pending', call.params]);
      return ok({ ok: true, items: [{ ...pendingQuestion, extraMeta: true }] });
    }
    if (call.method === 'live.command' && call.params.method === 'question.answer') {
      assert.ok(call.params.operatorProof?.sig);
      calls.push(['question.answer', call.params.params]);
      return ok({ callId: call.params.callId, ok: true, status: 'done', result: { settled: true } });
    }
    throw new Error(`unexpected method: ${call.method}`);
  });
  t.after(async () => { await daemon.close(); fs.rmSync(dir, { recursive: true, force: true }); });

  const nexus = await Nexus.connect({ nexusHome: daemon.home });
  const binding = {
    ...nexus,
    signal: new AbortController().signal,
    current: () => true,
    observe: () => () => {},
    transport: {
      write: (bytes, options) => nexus.transport.write(bytes, {
        ...options,
        authorize: call => permits(call, {
          capabilities: nexus.capabilities,
          lookup: (kind, id) => kind === 'Question' && id === pendingQuestion.requestId ? pendingQuestion : undefined,
        }),
      }),
    },
  };

  const listed = await Question.pending(binding, { sessionId: 's_worker' });
  assert.equal(listed.state, 'done');
  assert.equal(listed.value.items.length, 1);
  assert.equal(listed.value.items[0].requestId, 'q_perm_1');

  const q = new Question(binding, { requestId: listed.value.items[0].requestId, sessionId: 's_worker' });
  const answered = await q.answer({ kind: 'permission', optionId: 'allow_once' }, { reason: 'operator approved' });
  assert.equal(answered.state, 'done');
  assert.equal(answered.value.settled, true);

  // Stale/changed sessionId fails permits before touching the wire.
  pendingQuestion.sessionId = 's_other';
  const stale = await q.answer({ kind: 'permission', optionId: 'allow_once' });
  assert.equal(stale.state, 'not_reached');
  assert.deepEqual(calls.map(([m]) => m), ['questions.pending', 'question.answer']);
});

test('Message.notifyBoard sends durable notification.send with fixed source, classifies muted as refused, and stays blocked in window permits', async t => {
  const { Nexus } = await import('../src/connection.mjs');
  const { Message, Question, permits } = await import('../dist/objects.mjs');
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'nx-board-'));
  let mode = 'ok';
  let enforced = false;
  const commands = [];

  const daemon = await startFakeDaemon(dir, ({ requestId, call, caller }, boot) => {
    const ok = value => ({ version: 1, requestId, result: value });
    if (call.method === 'local.operator.session.status') return ok({ enforceOperatorLoginProof: enforced });
    if (call.method === 'local.operator.proof.register') {
      return ok({
        ok: true,
        daemonBootId: boot,
        attestation: { daemonBootId: boot, pubkey: call.params.pubkey, expiresAtMs: Date.now() + 60000, pid: process.pid },
      });
    }
    if (call.mode === 'command' && call.kind === 'notification.send') {
      assert.equal(caller?.sessionId, 'local-operator');
      commands.push(call);
      if (mode === 'muted') return ok({ delivered: false, status: 'muted_for_agent', source: 'lens.action-board' });
      if (mode === 'missing_id') return ok({ ok: true });
      if (mode === 'not_found') return { version: 1, requestId, error: { code: -32003, message: 'agent not found' } };
      return ok({ messageId: 'm_notice_1', fanout: 1 });
    }
    if (call.method === 'live.command' && call.params.method === 'question.answer') {
      return ok({ callId: call.params.callId, ok: false, status: 'already_settled', result: { settledBy: 'operator' } });
    }
    throw new Error(`unexpected call: ${JSON.stringify(call)}`);
  });
  t.after(async () => { await daemon.close(); fs.rmSync(dir, { recursive: true, force: true }); });

  const nexus = await Nexus.connect({ nexusHome: daemon.home });
  // Renderer window permits() MUST reject durable notification.send commands.
  assert.equal(
    permits(
      {
        mode: 'command',
        kind: 'notification.send',
        commandId: 'gate-board-1',
        idempotencyKey: 'gate-board-1',
        params: { target: { kind: 'agent', agentId: 'a_keeper' }, source: 'lens.action-board', body: 'hi', idempotencyKey: 'gate-board-1' },
      },
      { capabilities: nexus.capabilities, lookup: () => ({ agentId: 'a_keeper', name: 'keeper', sessionId: 's_keeper' }) },
    ),
    false,
  );

  // Trusted host binding permits Message.notifyBoard directly.
  const hostBinding = {
    ...nexus,
    signal: new AbortController().signal,
    current: () => true,
    observe: () => () => {},
    transport: {
      write: (bytes, options) => nexus.transport.write(bytes, {
        ...options,
        authorize: () => true,
      }),
    },
  };

  const sent = await Message.notifyBoard(hostBinding, {
    agentId: 'a_keeper',
    body: 'From the board',
    idempotencyKey: 'gate-board-1',
  });
  assert.equal(sent.state, 'done');
  assert.equal(sent.value.messageId, 'm_notice_1');
  assert.equal(commands[0].commandId, 'gate-board-1');
  assert.equal(commands[0].idempotencyKey, 'gate-board-1');
  assert.deepEqual(commands[0].params, {
    target: { kind: 'agent', agentId: 'a_keeper' },
    source: 'lens.action-board',
    body: 'From the board',
    idempotencyKey: 'gate-board-1',
  });

  mode = 'muted';
  const muted = await Message.notifyBoard(hostBinding, { agentId: 'a_keeper', body: 'Muted', idempotencyKey: 'gate-board-2' });
  assert.equal(muted.state, 'refused');
  assert.match(muted.reason, /muted/i);

  mode = 'not_found';
  const missing = await Message.notifyBoard(hostBinding, { agentId: 'a_gone', body: 'Missing', idempotencyKey: 'gate-board-3' });
  assert.equal(missing.state, 'refused');
  assert.match(missing.reason, /not found/i);

  mode = 'missing_id';
  const unconfirmed = await Message.notifyBoard(hostBinding, { agentId: 'a_keeper', body: 'No id', idempotencyKey: 'gate-board-4' });
  assert.equal(unconfirmed.state, 'unknown');

  enforced = true;
  const blocked = await Message.notifyBoard(hostBinding, { agentId: 'a_keeper', body: 'Enforced', idempotencyKey: 'gate-board-5' });
  assert.equal(blocked.state, 'refused');
  assert.equal(commands.length, 4);

  // Correlated already_settled on question.answer maps to refused (not unknown).
  enforced = false;
  const settled = await new Question(hostBinding, { requestId: 'q_1', sessionId: 's_1' }).answer({ kind: 'permission', optionId: 'allow' });
  assert.equal(settled.state, 'refused');
  assert.equal(settled.reason, 'already_settled');
  assert.equal(typeof Question.decodePending, 'function');
});
