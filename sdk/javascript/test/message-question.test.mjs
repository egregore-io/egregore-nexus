import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';

async function startFakeDaemon(dir, onRequest) {
  const home = path.join(dir, 'nexus-home');
  fs.mkdirSync(home, { recursive: true, mode: 0o700 });
  const sockPath = path.join(home, 'daemon.sock');
  const daemonBootId = 'boot-test-msg-q';
  const token = 'secret-ipc-token';
  fs.writeFileSync(
    path.join(home, 'daemon-ipc-endpoint.json'),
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

test('Message reads, searches, lists DM history/recency, sends pinned DM/post/seen, and rejects mismatched replies', async t => {
  const { Nexus } = await import('../src/connection.mjs');
  const { Message, permits } = await import('../dist/objects.mjs');
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'nx-msg-'));
  const agent = { agentId: 'a_worker', sessionId: 's_worker', name: 'worker' };
  const thread = { threadId: 't_ops', name: 'ops' };
  const seen = [];
  let enforced = false;
  let readMismatch = false;
  let seenMismatch = false;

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
      const id = readMismatch ? 'm_other' : call.params.id;
      return ok({ message: { id, from: 'worker', createdAt: 1000, body: 'hi', futureField: true } });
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
        if (seenMismatch) {
          return ok({ callId: call.params.callId, ok: true, status: 'done',
            result: { ok: true, scope: 'dm', target: 'other', seenAt: 3000 } });
        }
        return ok({ callId: call.params.callId, ok: true, status: 'done',
          result: { ok: true, scope: call.params.params.scope, target: call.params.params.target, seenAt: 3000, extra: true } });
      }
      return ok({ callId: call.params.callId, ok: true, status: 'done', result: { messageId: 'm_sent', extra: 1 } });
    }
    throw new Error(`unexpected method: ${call.method}`);
  });
  t.after(async () => { await daemon.close(); fs.rmSync(dir, { recursive: true, force: true }); });

  const nexus = await Nexus.connect({ nexusHome: daemon.home });
  const emptyScope = { capabilities: nexus.capabilities, lookup: () => undefined };
  const grantedScope = {
    capabilities: nexus.capabilities,
    lookup: (kind, id) => kind === 'Agent' && id === agent.agentId ? agent
      : kind === 'Thread' && id === thread.threadId ? thread : undefined,
  };
  const binding = {
    ...nexus,
    signal: new AbortController().signal,
    current: () => true,
    observe: () => () => {},
    transport: {
      write: (bytes, options) => nexus.transport.write(bytes, {
        ...options,
        authorize: call => permits(call, grantedScope),
      }),
    },
  };

  // Name-only DM/post and unpinned seen MUST fail window permits (even with empty grants).
  assert.equal(
    permits({
      mode: 'query', method: 'live.command',
      params: { callId: 'dm-name', method: 'message.dm', params: { name: 'worker', body: 'hi', mention: [], idempotencyKey: 'dm-name' } },
    }, emptyScope),
    false,
  );
  assert.equal(
    permits({
      mode: 'query', method: 'live.command',
      params: { callId: 'post-name', method: 'message.post', params: { thread: 'ops', body: 'hi', mention: [], idempotencyKey: 'post-name' } },
    }, emptyScope),
    false,
  );
  assert.equal(
    permits({
      mode: 'query', method: 'live.command',
      params: { callId: 'seen-no-tid', method: 'unread.seen', params: { scope: 'thread', target: 'ops' } },
    }, grantedScope),
    false,
  );
  assert.equal(
    permits({
      mode: 'query', method: 'live.command',
      params: { callId: 'seen-empty', method: 'unread.seen', params: { scope: 'thread', target: 'ops', threadId: 't_ops' } },
    }, emptyScope),
    false,
  );
  // Extra keys on live.command envelope are rejected.
  assert.equal(
    permits({
      mode: 'query', method: 'live.command',
      params: { callId: 'dm-1', method: 'message.dm', extra: 1, params: { agentId: 'a_worker', body: 'hi', mention: [], idempotencyKey: 'dm-1' } },
    }, grantedScope),
    false,
  );

  const single = await new Message(binding, { messageId: 'm_1' }).read();
  assert.equal(single.state, 'done');
  assert.equal(single.value.messageId, 'm_1');
  assert.equal(single.value.body, 'hi');

  // read(A) receiving message B settles unknown.
  readMismatch = true;
  assert.equal((await new Message(binding, { messageId: 'm_1' }).read()).state, 'unknown');
  readMismatch = false;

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

  // Name-only DM through window permits is blocked before touching the wire.
  assert.equal((await Message.dm(binding, { name: 'worker' }, 'unpinned', { idempotencyKey: 'dm-unpinned' })).state, 'not_reached');

  const postRes = await Message.post(binding, 'ops', 'status update', { expectedThreadId: 't_ops', idempotencyKey: 'post-1' });
  assert.equal(postRes.state, 'done');
  assert.equal(postRes.value.messageId, 'm_sent');

  // Name-only post and mismatched thread name are blocked by permits before leaving transport.
  assert.equal((await Message.post(binding, 'ops', 'unpinned', { idempotencyKey: 'post-unpinned' })).state, 'not_reached');
  assert.equal((await Message.post(binding, 'other', 'bad', { expectedThreadId: 't_ops', idempotencyKey: 'post-bad' })).state, 'not_reached');

  const seenRes = await Message.seen(binding, { scope: 'thread', target: 'ops', threadId: 't_ops', lastMessageId: 'm_sent', lastAt: 3000 });
  assert.equal(seenRes.state, 'done');
  assert.equal(seenRes.value.seenAt, 3000);

  // seen(thread A) receiving dm B settles unknown.
  seenMismatch = true;
  assert.equal((await Message.seen(binding, { scope: 'thread', target: 'ops', threadId: 't_ops' })).state, 'unknown');
  seenMismatch = false;

  // Mutating input.target while Message.seen is in flight cannot make a B reply pass for an A request.
  const mutableSeenBad = { scope: 'thread', target: 'ops', threadId: 't_ops' };
  seenMismatch = true;
  const badSeenPending = Message.seen(binding, mutableSeenBad);
  mutableSeenBad.target = 'other';
  mutableSeenBad.scope = 'dm';
  assert.equal((await badSeenPending).state, 'unknown');
  seenMismatch = false;

  // Valid A reply still settles done even when caller mutates input after dispatch.
  const mutableSeenGood = { scope: 'thread', target: 'ops', threadId: 't_ops' };
  const goodSeenPending = Message.seen(binding, mutableSeenGood);
  mutableSeenGood.target = 'other';
  mutableSeenGood.scope = 'dm';
  const goodSeen = await goodSeenPending;
  assert.equal(goodSeen.state, 'done');
  assert.equal(goodSeen.value.scope, 'thread');
  assert.equal(goodSeen.value.target, 'ops');

  // Mismatched live stream epoch in reply yields unknown instead of trusting mixed rows.
  assert.equal((await Message.dmHistory(binding, 'bad-epoch')).state, 'unknown');

  // Enforced login proof refuses direct query reads.
  enforced = true;
  assert.equal((await Message.dmHistory(binding, 'worker')).state, 'refused');
  assert.deepEqual(
    seen.map(([m]) => m),
    ['read', 'read', 'search', 'dm.history', 'dm.recency', 'message.dm', 'message.post', 'unread.seen', 'unread.seen', 'unread.seen', 'unread.seen', 'dm.history'],
  );
});

test('Question validates session filter, real DecisionReplyPayload/DecisionReplyOk, and snapshot method/runtimeId', async t => {
  const { Nexus } = await import('../src/connection.mjs');
  const { Question, permits } = await import('../dist/objects.mjs');
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'nx-q-'));
  const pendingPermission = {
    requestId: 'q_perm_1',
    sessionId: 's_worker',
    method: 'session/request_permission',
    runtimeId: 'rt_worker',
    title: 'Allow command?',
  };
  const pendingElicitation = {
    requestId: 'q_elic_1',
    sessionId: 's_worker',
    method: 'elicitation/create',
    runtimeId: 'rt_worker',
    title: 'Choose target',
  };
  const snapshots = new Map([
    [pendingPermission.requestId, pendingPermission],
    [pendingElicitation.requestId, pendingElicitation],
  ]);
  const calls = [];
  let pendingLeakOtherSession = false;
  let answerReplyMode = 'ok';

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
      if (pendingLeakOtherSession) {
        return ok({ ok: true, items: [{ requestId: 'q_other', sessionId: 's_other', method: 'session/request_permission', runtimeId: 'rt_other' }] });
      }
      return ok({ ok: true, items: [pendingPermission, pendingElicitation] });
    }
    if (call.method === 'live.command' && call.params.method === 'question.answer') {
      assert.ok(call.params.operatorProof?.sig);
      calls.push(['question.answer', call.params.params]);
      if (answerReplyMode === 'empty') {
        return ok({ callId: call.params.callId, ok: true, status: 'done', result: {} });
      }
      if (answerReplyMode === 'wrong_id') {
        return ok({
          callId: call.params.callId,
          ok: true,
          status: 'done',
          result: { requestId: 'q_other', state: 'answered', resolvedBy: 'lens', settledAtMs: 1700000000000 },
        });
      }
      const reqId = call.params.params.requestId;
      const isPerm = call.params.params.payload.method === 'session/request_permission';
      return ok({
        callId: call.params.callId,
        ok: true,
        status: 'done',
        result: {
          requestId: reqId,
          state: 'answered',
          resolvedBy: 'lens',
          ...(isPerm ? { selectedOptionId: 'allow_once' } : {}),
          settledAtMs: 1700000001000,
        },
      });
    }
    throw new Error(`unexpected method: ${call.method}`);
  });
  t.after(async () => { await daemon.close(); fs.rmSync(dir, { recursive: true, force: true }); });

  const nexus = await Nexus.connect({ nexusHome: daemon.home });
  const scope = {
    capabilities: nexus.capabilities,
    lookup: (kind, id) => kind === 'Question' ? snapshots.get(id) : undefined,
  };
  const binding = {
    ...nexus,
    signal: new AbortController().signal,
    current: () => true,
    observe: () => () => {},
    transport: {
      write: (bytes, options) => nexus.transport.write(bytes, {
        ...options,
        authorize: call => permits(call, scope),
      }),
    },
  };

  // Extra live.command envelope key rejected.
  assert.equal(
    permits({
      mode: 'query',
      method: 'live.command',
      params: {
        callId: 'c1',
        method: 'question.answer',
        extra: true,
        params: {
          sessionId: 's_worker',
          requestId: 'q_perm_1',
          payload: { method: 'session/request_permission', runtimeId: 'rt_worker', outcome: { outcome: 'selected', optionId: 'allow_once' } },
        },
      },
    }, scope),
    false,
  );

  const listed = await Question.pending(binding, { sessionId: 's_worker' });
  assert.equal(listed.state, 'done');
  assert.equal(listed.value.items.length, 2);

  // Session-filtered pending returning a foreign session settles unknown.
  pendingLeakOtherSession = true;
  assert.equal((await Question.pending(binding, { sessionId: 's_worker' })).state, 'unknown');

  // Mutating options.sessionId while Question.pending is in flight cannot make B pass for A.
  const mutablePendingBad = { sessionId: 's_worker' };
  const badPendingCall = Question.pending(binding, mutablePendingBad);
  mutablePendingBad.sessionId = 's_other';
  assert.equal((await badPendingCall).state, 'unknown');
  pendingLeakOtherSession = false;

  // Valid A reply stays done even when caller mutates options.sessionId after dispatch.
  const mutablePendingGood = { sessionId: 's_worker' };
  const goodPendingCall = Question.pending(binding, mutablePendingGood);
  mutablePendingGood.sessionId = 's_other';
  const goodPendingRes = await goodPendingCall;
  assert.equal(goodPendingRes.state, 'done');
  assert.equal(goodPendingRes.value.items.length, 2);

  // Incomplete question grant without method/runtimeId (e.g. job_proposal or partial row) cannot permit answers.
  snapshots.set('q_incomplete', { requestId: 'q_incomplete', sessionId: 's_worker' });
  assert.equal(
    permits({
      mode: 'query',
      method: 'live.command',
      params: {
        callId: 'c_inc',
        method: 'question.answer',
        params: {
          sessionId: 's_worker',
          requestId: 'q_incomplete',
          payload: { method: 'session/request_permission', runtimeId: 'rt_worker', outcome: { outcome: 'cancelled' } },
        },
      },
    }, scope),
    false,
  );

  // 1. Permission payload with real DecisionReplyOk receipt.
  const qPerm = new Question(binding, { requestId: 'q_perm_1', sessionId: 's_worker' });
  const permAnswered = await qPerm.answer(
    { method: 'session/request_permission', runtimeId: 'rt_worker', outcome: { outcome: 'selected', optionId: 'allow_once' } },
    { reason: 'operator approved' },
  );
  assert.equal(permAnswered.state, 'done');
  assert.equal(permAnswered.value.requestId, 'q_perm_1');
  assert.equal(permAnswered.value.state, 'answered');
  assert.equal(permAnswered.value.resolvedBy, 'lens');
  assert.equal(permAnswered.value.selectedOptionId, 'allow_once');
  assert.equal(permAnswered.value.settledAtMs, 1700000001000);

  // 2. Elicitation payload with real DecisionReplyOk receipt.
  const qElic = new Question(binding, { requestId: 'q_elic_1', sessionId: 's_worker' });
  const elicAnswered = await qElic.answer(
    { method: 'elicitation/create', runtimeId: 'rt_worker', action: 'accept', content: { env: 'prod' } },
  );
  assert.equal(elicAnswered.state, 'done');
  assert.equal(elicAnswered.value.requestId, 'q_elic_1');
  assert.equal(elicAnswered.value.settledAtMs, 1700000001000);

  // Empty {} or mismatched requestId receipt settles unknown (never done).
  answerReplyMode = 'empty';
  assert.equal(
    (await qPerm.answer({ method: 'session/request_permission', runtimeId: 'rt_worker', outcome: { outcome: 'cancelled' } })).state,
    'unknown',
  );
  answerReplyMode = 'wrong_id';
  assert.equal(
    (await qPerm.answer({ method: 'session/request_permission', runtimeId: 'rt_worker', outcome: { outcome: 'cancelled' } })).state,
    'unknown',
  );
  answerReplyMode = 'ok';

  // Mismatched method or runtimeId vs pending snapshot is rejected by permits before touching the wire.
  assert.equal(
    (await qPerm.answer({ method: 'elicitation/create', runtimeId: 'rt_worker', action: 'accept' })).state,
    'not_reached',
  );
  assert.equal(
    (await qPerm.answer({ method: 'session/request_permission', runtimeId: 'rt_wrong', outcome: { outcome: 'cancelled' } })).state,
    'not_reached',
  );

  // Stale/changed sessionId fails permits before touching the wire.
  pendingPermission.sessionId = 's_other';
  assert.equal(
    (await qPerm.answer({ method: 'session/request_permission', runtimeId: 'rt_worker', outcome: { outcome: 'cancelled' } })).state,
    'not_reached',
  );
  assert.deepEqual(
    calls.map(([m]) => m),
    ['questions.pending', 'questions.pending', 'questions.pending', 'questions.pending', 'question.answer', 'question.answer', 'question.answer', 'question.answer'],
  );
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
  const settled = await new Question(hostBinding, { requestId: 'q_1', sessionId: 's_1' }).answer(
    { method: 'session/request_permission', runtimeId: 'rt_1', outcome: { outcome: 'selected', optionId: 'allow_once' } },
  );
  assert.equal(settled.state, 'refused');
  assert.equal(settled.reason, 'already_settled');
  assert.equal(typeof Question.decodePending, 'function');
});
