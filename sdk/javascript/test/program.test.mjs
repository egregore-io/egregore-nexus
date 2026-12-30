import assert from 'node:assert/strict';
import { createHash, createPublicKey, verify } from 'node:crypto';
import fs from 'node:fs';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';

import {
  OperatorSessionLockedError,
  ProgramIdentityError,
  canonicalTargetDigest,
  clearProgramCache,
  connectProgram,
  signOperatorAction,
} from '../src/program.mjs';

function startFakeDaemon(dir, handler) {
  const home = path.join(dir, 'nexus-home');
  fs.mkdirSync(home, { recursive: true });
  const sockPath = path.join(dir, 'daemon.sock');
  let bootId = 'boot_js_1';
  let capabilities;
  const writeEndpoint = () => {
    fs.writeFileSync(
      path.join(home, 'daemon-ipc-endpoint.json'),
      JSON.stringify({
        version: 1,
        path: sockPath,
        capabilities, commandEvents: Array.isArray(capabilities),
        token: 'tok_js_test',
        daemonBootId: bootId,
        createdAt: Date.now(),
      }),
    );
  };
  writeEndpoint();
  const sockets = new Set();
  let connections = 0;
  const server = net.createServer(conn => {
    sockets.add(conn);
    connections++;
    conn.once('close', () => sockets.delete(conn));
    let buf = Buffer.alloc(0);
    conn.on('data', chunk => {
      buf = Buffer.concat([buf, chunk]);
      while (buf.length >= 4 && buf.length >= 4 + buf.readUInt32BE()) {
        const end = 4 + buf.readUInt32BE();
        const req = JSON.parse(buf.subarray(4, end));
        buf = buf.subarray(end);
        const resp = handler(req, bootId);
        if (resp === undefined) continue;
        if (Buffer.isBuffer(resp)) return conn.end(resp);
        const frames = (Array.isArray(resp) ? resp : [resp]).flatMap(item => {
          const out = Buffer.from(JSON.stringify(item));
          const hdr = Buffer.alloc(4);
          hdr.writeUInt32BE(out.length);
          return [hdr, out];
        });
        if (req.persistent && frames.length) conn.write(Buffer.concat(frames));
        else return conn.end(Buffer.concat(frames));
      }
    });
  });
  return new Promise((resolve) => {
    server.listen(sockPath, () => {
      resolve({
        home,
        advertise(next) { capabilities = next; writeEndpoint(); },
        rotateBoot(next) {
          bootId = next;
          writeEndpoint();
        },
        get connections() { return connections; },
        get active() { return sockets.size; },
        close() {
          for (const socket of sockets) socket.destroy();
          return new Promise(r => server.close(r));
        },
      });
    });
  });
}

test('connectProgram caches per boot, exchanges gateway token, and invalidates on restart', async () => {
  clearProgramCache();
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'nx-prog-js-'));
  let mintCalls = 0;
  let tokCalls = 0;
  const loginState = { unlocked: true, epoch: 'ope_1' };
  const daemon = await startFakeDaemon(dir, (req, bootId) => {
    const { method, params } = req.call;
    if (method === 'local.operator.session.status') {
      return {
        version: 1,
        requestId: req.requestId,
        result: { unlocked: loginState.unlocked, operatorLoginEpoch: loginState.epoch },
      };
    }
    if (method === 'local.system.mint') {
      mintCalls += 1;
      return {
        version: 1,
        requestId: req.requestId,
        result: {
          agentId: 'a_proxy',
          name: params.name || 'nexus-proxy',
          kind: 'system',
          tier: 'system',
          sessionId: `sys_s_${bootId}_${loginState.epoch}`,
          mintId: `mint_${mintCalls}`,
          mintHash: 'a'.repeat(64),
          clientKey: `nx_ck_${mintCalls}`,
          delegationScope: 'full_operator',
          delegatedFrom: 'local-operator',
          delegationChain: ['local-operator'],
          daemonBootId: bootId,
          operatorSessionUnlocked: loginState.unlocked,
          operatorLoginEpoch: loginState.epoch,
          contentChanged: false,
          registrationMode: 'manual',
        },
      };
    }
    if (method === 'local.system.gatewayToken') {
      tokCalls += 1;
      return {
        version: 1,
        requestId: req.requestId,
        result: {
          token: `nx_sys_tok_${tokCalls}.sig`,
          agentId: req.caller.agentId,
          name: req.caller.name,
          kind: 'system',
          tier: 'system',
          sessionId: req.caller.sessionId,
          delegationScope: 'full_operator',
          daemonBootId: bootId,
          operatorSessionUnlocked: true,
          operatorLoginEpoch: 'ope_1',
          contentChanged: false,
          origin: params.origin,
          expiresAt: Date.now() + 900_000,
        },
      };
    }
    throw new Error(`unexpected ${method}`);
  });
  try {
    const p1 = await connectProgram({ name: 'nexus-proxy', nexusHome: daemon.home });
    const p2 = await connectProgram({ name: 'nexus-proxy', nexusHome: daemon.home });
    assert.strictEqual(p1, p2);
    assert.equal(mintCalls, 1);

    const t1 = await p1.gatewayToken({ origin: 'http://127.0.0.1:4190/' });
    const t2 = await p1.gatewayToken({ origin: 'http://127.0.0.1:4190' });
    assert.equal(t1.token, t2.token);
    assert.equal(t1.origin, 'http://127.0.0.1:4190');
    assert.equal(tokCalls, 1);

    daemon.rotateBoot('boot_js_2');
    const p3 = await connectProgram({ name: 'nexus-proxy', nexusHome: daemon.home });
    assert.equal(mintCalls, 2);
    assert.equal(p3.daemonBootId, 'boot_js_2');
  } finally {
    await daemon.close();
    fs.rmSync(dir, { recursive: true, force: true });
    clearProgramCache();
  }
});

test('signOperatorAction fails closed when locked and encodes canonical base64url proof', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'nx-sign-js-'));
  await assert.rejects(
    () => signOperatorAction({
      action: 'human_send',
      daemonBootId: 'boot_1',
      carrierAgentId: 'a_lens',
      targetDigest: 'd'.repeat(64),
      bodySha256: 'e'.repeat(64),
      signerSocket: path.join(dir, 'missing.sock'),
    }),
    (err) => err instanceof OperatorSessionLockedError && err.code === 'operator_session_locked',
  );

  const td = canonicalTargetDigest({ verb: 'dm', name: 'worker' });
  assert.equal(td, createHash('sha256').update('{"name":"worker","verb":"dm"}').digest('hex'));

  const sockPath = path.join(dir, 'signer.sock');
  const srv = net.createServer((conn) => {
    let buf = '';
    conn.on('data', (chunk) => {
      buf += chunk.toString('utf8');
      if (!buf.includes('\n')) return;
      const req = JSON.parse(buf.split('\n')[0]);
      assert.equal(typeof req.nonce, 'string');
      assert.ok(req.nonce.length >= 16 && req.nonce.length <= 128);
      conn.end(`${JSON.stringify({
        ok: true,
        proof: {
          version: 1,
          operatorLoginEpoch: 'ope_1',
          operatorPubkey: 'pub_b64',
          daemonBootId: req.daemonBootId,
          action: req.action,
          carrierAgentId: req.carrierAgentId,
          targetDigest: req.targetDigest,
          bodySha256: req.bodySha256,
          nonce: req.nonce,
          issuedAtMs: Date.now(),
          signature: 'sig_b64',
        },
      })}\n`);
    });
  });
  await new Promise((r) => srv.listen(sockPath, r));
  try {
    const token = await signOperatorAction({
      action: 'human_send',
      daemonBootId: 'boot_1',
      carrierAgentId: 'a_lens',
      targetDigest: td,
      bodySha256: createHash('sha256').update('hello').digest('hex'),
      signerSocket: sockPath,
    });
    const decoded = JSON.parse(Buffer.from(token, 'base64url').toString('utf8'));
    assert.equal(decoded.action, 'human_send');
    assert.equal(decoded.targetDigest, td);
  } finally {
    await new Promise((r) => srv.close(r));
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test('connectProgram classifies revoked daemon error', async () => {
  clearProgramCache();
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'nx-rev-js-'));
  const daemon = await startFakeDaemon(dir, (req) => ({
    version: 1,
    requestId: req.requestId,
    error: { code: -32004, message: 'revoked: system identity is revoked' },
  }));
  try {
    await assert.rejects(
      () => connectProgram({ name: 'bad', nexusHome: daemon.home }),
      (err) => err instanceof ProgramIdentityError && err.code === 'revoked',
    );
  } finally {
    await daemon.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test('Lens store uses the minted program, preserves conflicts and stops at boot turnover', async t => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'nx-lens-js-'));
  const seen = [];
  const daemon = await startFakeDaemon(dir, (req, bootId) => {
    const response = { version: 1, requestId: req.requestId };
    if (req.call.method === 'local.system.mint') return { ...response, result: {
      agentId: 'a_lens', name: 'lens', kind: 'system', tier: 'system', sessionId: 's_lens',
      mintId: 'm', mintHash: 'a'.repeat(64), clientKey: 'test', delegationScope: 'full_operator',
      daemonBootId: bootId,
    } };
    seen.push(req);
    if (req.call.method === 'lens.store.batch') return { ...response,
      error: { code: -32012, message: 'stale', data: { kind: 'stale_revision', actual: 5 } } };
    return { ...response, result: { bootEpoch: bootId } };
  });
  t.after(async () => { await daemon.close(); fs.rmSync(dir, { recursive: true, force: true }); });
  const program = await connectProgram({ name: 'lens', nexusHome: daemon.home });
  for (const op of ['read', 'changes', 'receipt']) {
    const answer = await program.lensStoreQuery('lens.store.' + op, { subject: 'threads' });
    assert.equal(answer.bootEpoch, 'boot_js_1');
    assert.deepEqual(seen.at(-1).caller, program.daemonIpcCaller());
    assert.equal(seen.at(-1).call.method, 'lens.store.' + op);
  }
  await assert.rejects(program.lensStoreQuery('lens.store.batch', {}), {
    code: -32012, data: { kind: 'stale_revision', actual: 5 },
  });
  await assert.rejects(program.lensStoreQuery('local.system.mint', {}));
  daemon.rotateBoot('boot_js_2');
  await assert.rejects(program.lensStoreQuery('lens.store.read', {}), { code: 'wrong_boot' });
  assert.equal(seen.length, 4);
});

test('a local connection binds its boot, correlates replies and never replays an uncertain write', async t => {
  const { Nexus } = await import('@egregore/nexus-sdk');
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'nx-wire-'));
  const calls = [];
  const daemon = await startFakeDaemon(dir, req => {
    calls.push(req);
    return { version: 1, requestId: calls.length === 1 ? req.requestId : 'unrelated', result: { ok: true } };
  });
  t.after(async () => { await daemon.close(); fs.rmSync(dir, { recursive: true, force: true }); });
  const { transport } = await Nexus.connect({ nexusHome: daemon.home });
  const request = Buffer.from(JSON.stringify({ mode: 'query', method: 'whoami', params: {} }));
  const reply = await transport.write(request);
  assert.deepEqual(JSON.parse(Buffer.from(reply)), { ok: true });
  assert.deepEqual(calls[0].call, JSON.parse(request));
  assert.equal(calls[0].token, 'tok_js_test');
  await assert.rejects(transport.write(request), { state: 'unknown' });
  daemon.rotateBoot('another_boot');
  await assert.rejects(transport.write(request), { state: 'not_reached' });
  assert.equal(calls.length, 2);
});

test('a retired source cannot write after signing or consume buffered events from its old stream', async t => {
  const { Nexus } = await import('../src/connection.mjs');
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'nx-source-'));
  let calls = 0;
  const daemon = await startFakeDaemon(dir, req => {
    calls++;
    return [{ version: 1, requestId: req.requestId, result: { subscribed: true } }, { seq: 1 }, { seq: 2 }];
  });
  t.after(async () => { await daemon.close(); fs.rmSync(dir, { recursive: true, force: true }); });
  const { transport } = await Nexus.connect({ nexusHome: daemon.home });
  let generation = 1;
  const options = { current: () => generation === 1 };
  const stream = transport.listen(Buffer.from('{"mode":"query","method":"live.stream"}'), options);
  assert.deepEqual(JSON.parse((await stream.next()).value), { subscribed: true });
  assert.deepEqual(JSON.parse((await stream.next()).value), { seq: 1 });
  const pending = transport.write(Buffer.from('{"mode":"query","method":"whoami"}'), options);
  generation++;
  await assert.rejects(pending, { state: 'not_reached' });
  await assert.rejects(stream.next(), { state: 'unknown' });
  assert.equal(calls, 1);
});

test('thread operations bind the original identity and reject ambiguous answers', async t => {
  const { Nexus } = await import('../src/connection.mjs');
  const { Thread, permits } = await import('../dist/objects.mjs');
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'nx-object-'));
  const requests = [];
  let registrations = 0, retireOnRegistration = false;
  const daemon = await startFakeDaemon(dir, req => {
    if (req.call.method === 'local.operator.proof.register') {
      registrations++;
      if (retireOnRegistration) daemon.rotateBoot('new_boot');
      const daemonBootId = 'boot_js_1';
      return { version: 1, requestId: req.requestId, result: { ok: true, daemonBootId,
        attestation: { daemonBootId, pubkey: req.call.params.pubkey, expiresAtMs: Date.now() + 60000, pid: process.pid } } };
    }
    const command = req.call.params;
    requests.push(command);
    const result = { callId: command.callId, accepted: true, target: 'original', generation: 'boot_js_1' };
    if (requests.length === 2) result.callId = requests[0].callId;
    if (requests.length === 3) result.target = 'replacement';
    if (requests.length === 4) return [];
    return { version: 1, requestId: req.requestId, result };
  });
  t.after(async () => { await daemon.close(); fs.rmSync(dir, { recursive: true, force: true }); });
  let nexus = await Nexus.connect({ nexusHome: daemon.home });
  const scope = {
    lookup: () => ({ threadId: 'original', name: 'old' }) };
  const transport = { write: (bytes, options) => nexus.transport.write(bytes, {
    ...options, authorize: (call, capabilities) => options?.authorize?.(call, capabilities) && permits(call, { ...scope, capabilities }),
  }) };
  const pending = new Map();
  const binding = { transport, current: () => true, capabilities: [], daemonBootId: nexus.daemonBootId,
    signal: new AbortController().signal,
    observe(id, receive) { pending.set(id, receive); return () => pending.delete(id); } };
  const snapshot = { threadId: 'original', name: 'old' };

  await assert.rejects(transport.write(Buffer.from('{"mode":"query","method":"whoami"}')), { state: 'not_reached' });
  binding.capabilities.push(Thread.renameCapability);
  const thread = new Thread(binding, snapshot);
  assert.equal((await thread.rename('new')).state, 'not_reached');
  assert.equal(registrations, 0);
  daemon.advertise(binding.capabilities);
  nexus = await Nexus.connect({ nexusHome: daemon.home });
  assert.ok(Object.isFrozen(nexus.capabilities));
  snapshot.threadId = 'replacement';
  assert.equal((await thread.rename('')).state, 'refused');
  const replacement = new Thread(binding, snapshot);
  assert.equal((await replacement.rename('new')).state, 'not_reached');
  assert.equal((await thread.rename('x'.repeat(1025))).state, 'not_reached');
  assert.equal(requests.length, 0);
  const answer = await thread.rename('new');
  assert.equal(answer.state, 'accepted');
  const event = { callId: requests[0].callId, target: 'original', generation: 'boot_js_1', event: 'command.done', result: null };
  pending.get(answer.callId)({ ...event, generation: 'old', event: 'command.refused', error: { message: 'stale' } });
  pending.get(answer.callId)({ ...event, event: 'command.progress' });
  pending.get(answer.callId)(event);
  assert.deepEqual(await answer.completion, { state: 'done', callId: requests[0].callId, value: undefined });
  assert.equal(pending.size, 0);
  assert.deepEqual(requests[0].params, { expectedThreadId: 'original', name: 'old', newName: 'new' });
  const { operatorProof: proof, ...target } = requests[0];
  assert.equal(proof.targetDigest, canonicalTargetDigest(target));
  const key = createPublicKey({ type: 'spki', format: 'der', key: Buffer.concat([
    Buffer.from('302a300506032b6570032100', 'hex'), Buffer.from(proof.attestation.pubkey, 'base64')]) });
  const signed = ['nexus-operator-proof-v1', 'boot_js_1', 'live.command', proof.targetDigest, proof.nonce, proof.issuedAtMs].join('\n');
  assert.ok(verify(null, Buffer.from(signed), key, Buffer.from(proof.sig, 'base64')));
  assert.equal(thread.name, 'old');
  assert.ok(Object.isFrozen(thread));
  for (const name of ['late', 'malformed', 'lost']) assert.equal((await thread.rename(name)).state, 'unknown');
  const next = await thread.rename('taken');
  pending.get(next.callId)({ ...event, callId: next.callId, event: 'command.refused',
    error: { code: 'conflict', message: 'Name already used' } });
  assert.deepEqual(await next.completion, { state: 'refused', callId: next.callId, reason: 'Name already used' });
  const archived = await thread.rename('other');
  assert.equal(requests[5].method, 'thread.rename');
  assert.deepEqual(requests[5].params, { expectedThreadId: 'original', name: 'old', newName: 'other' });
  pending.get(archived.callId)({ ...event, callId: archived.callId, result: {} });
  assert.equal((await archived.completion).state, 'unknown');
  daemon.advertise([]);
  assert.equal((await thread.rename('revoked')).state, 'not_reached');
  daemon.advertise(binding.capabilities);
  nexus = await Nexus.connect({ nexusHome: daemon.home });
  retireOnRegistration = true;
  assert.equal((await thread.rename('delayed')).state, 'not_reached');
  assert.equal(registrations, 2);
  assert.equal(requests.length, 6);
  assert.equal(pending.size, 0);
});

test('a lost completion or a retired binding settles unknown and removes the listener', async () => {
  const { NexusObject, invoke } = await import('../src/object.mjs');
  for (const lost of [false, true]) {
    let current = true, receive;
    const target = new NexusObject({
      daemonBootId: 'boot', capabilities: ['guard'], signal: new AbortController().signal,
      current: () => current, completionTimeoutMs: 15,
      observe(_, callback) { receive = callback; return () => { receive = undefined; }; },
      transport: { async write(bytes) {
        const { callId } = JSON.parse(new TextDecoder().decode(bytes)).params;
        return Buffer.from(JSON.stringify({ accepted: true, callId, target: 'id', generation: 'boot' }));
      } },
    }, 'id');
    const answer = await invoke(target, { capability: 'guard', fields: {} }, {});
    assert.equal(answer.state, 'accepted');
    if (!lost) {
      current = false;
      receive({ event: 'command.done', callId: answer.callId, target: 'id', generation: 'boot', result: null });
    }
    assert.equal((await answer.completion).state, 'unknown');
    assert.equal(receive, undefined);
  }
});

test('parallel commands share one socket, correlate reversed replies and never replay a broken batch', async t => {
  const { Nexus } = await import('../src/connection.mjs');
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'nx-shared-'));
  const calls = [], batch = [];
  let registrations = 0;
  const daemon = await startFakeDaemon(dir, ({ requestId, call }, daemonBootId) => {
    if (call.method === 'local.operator.proof.register') {
      registrations++;
      return { version: 1, requestId, result: { ok: true, daemonBootId,
        attestation: { daemonBootId, pubkey: call.params.pubkey, expiresAtMs: Date.now() + 60000, pid: process.pid } } };
    }
    calls.push(call.params);
    batch.push({ version: 1, requestId, result: call.params.callId });
    if (calls.length === 50 || calls.length === 57) return batch.splice(0).reverse();
    if (calls.length > 50 && batch.length === 2) {
      batch.length = 0;
      if (calls.length === 52) return [];
      if (calls.length === 54) return Buffer.from([0, 0, 0]);
      return Buffer.from([0, 0, 0, 12, 123]);
    }
  });
  t.after(async () => { await daemon.close(); fs.rmSync(dir, { recursive: true, force: true }); });
  daemon.advertise(['thread.rename.guarded.v1']);
  const { transport } = await Nexus.connect({ nexusHome: daemon.home });
  const send = async id => JSON.parse(await transport.write(Buffer.from(JSON.stringify({
    mode: 'query', method: 'live.command', params: { callId: String(id), method: 'thread.rename', params: {} },
  })), { authorize: call => call.params.callId === String(id) }));
  const ids = Array.from({ length: 50 }, (_, i) => String(i));
  assert.deepEqual(await Promise.all(ids.map(send)), ids);
  assert.equal(daemon.connections, 1);
  assert.equal(registrations, 1);
  assert.equal(new Set(calls.map(c => c.operatorProof.nonce)).size, 50);
  for (const [round, first] of [50, 52, 54].entries()) {
    await Promise.all([first, first + 1].map(id => assert.rejects(send(id), { state: 'unknown' })));
    assert.equal(daemon.connections, round + 1);
  }
  assert.equal(await send(56), '56');
  assert.equal(daemon.connections, 4);
  assert.deepEqual(calls.map(c => c.callId), Array.from({ length: 57 }, (_, i) => String(i)));
});

test('losing one grant after write leaves its sibling intact and idle sockets retire', async t => {
  const { Nexus } = await import('../src/connection.mjs');
  const { setTimeout: delay } = await import('node:timers/promises');
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'nx-grants-'));
  let current = true;
  const daemon = await startFakeDaemon(dir, ({ requestId, call }, daemonBootId) => {
    if (call.method === 'local.operator.proof.register') return { version: 1, requestId,
      result: { ok: true, daemonBootId, attestation: {
        daemonBootId, pubkey: call.params.pubkey, expiresAtMs: Date.now() + 60000, pid: process.pid,
      } } };
    if (call.params.callId === 'stale') current = false;
    if (call.params.callId === 'bad') return { version: 1, requestId };
    return { version: 1, requestId, result: call.params.callId };
  });
  t.after(async () => { await daemon.close(); fs.rmSync(dir, { recursive: true, force: true }); });
  daemon.advertise(['thread.rename.guarded.v1']);
  const { transport } = await Nexus.connect({ nexusHome: daemon.home, timeoutMs: 300 });
  const send = async callId => JSON.parse(await transport.write(Buffer.from(JSON.stringify({
    mode: 'query', method: 'live.command', params: { callId, method: 'thread.rename', params: {} },
  })), { authorize: () => true, current: () => callId !== 'stale' || current }));
  await Promise.all([assert.rejects(send('stale'), { state: 'unknown' }),
    assert.rejects(send('bad'), { state: 'unknown' }), send('other').then(id => assert.equal(id, 'other'))]);
  for (let connections = 1; connections <= 3; connections++) {
    assert.equal(await send('next'), 'next');
    assert.equal(daemon.connections, connections);
    for (let n = 0; n < 100 && daemon.active; n++) await delay(20);
    assert.equal(daemon.active, 0);
  }
});

test('Agent exposes bounded health without leaking raw diagnostics or assuming old daemons are healthy', async () => {
  const { Agent } = await import('@egregore/nexus-sdk/objects');
  const reasons = ['delivery_stalled', 'external_holder', 'quota_exhausted', 'process_dead'];
  const health = { state: 'unhealthy', reasons, pendingDeliveries: 2, command: '/private/secret' };
  const agent = { agentId: 'a', name: 'worker', sessionId: 's' };
  const roster = Agent.decodeRoster({
    daemonBootId: 'live', livePosition: { bootId: 'live', liveSeq: 3 },
    agents: [{ ...agent, health }, { ...agent, agentId: 'b' }],
  });
  const copy = new Agent({ daemonBootId: 'live' }, roster.agents[0]);
  assert.deepEqual(copy.health, { state: 'unhealthy', reasons, pendingDeliveries: 2 });
  assert.deepEqual(copy.health, roster.agents[0].health);
  reasons.length = 0;
  assert.equal(copy.health.reasons.length, 4);
  const unknown = { state: 'unknown', reasons: [] };
  assert.deepEqual(roster.agents[1].health, unknown);
  for (const raw of [health, null, { state: 'healthy', reasons: ['delivery_stalled'] },
    { state: 'unhealthy', reasons: ['prompt_not_ready:/private/secret'] },
    { state: 'unhealthy', reasons: ['delivery_stalled'], pendingDeliveries: -1 }]) {
    assert.deepEqual(Agent.decodeHealth(raw), unknown);
  }
  const oldBuild = { state: 'healthy', reasons: [], previousBuild: true };
  assert.deepEqual(Agent.decodeHealth(oldBuild), oldBuild);
});

test('one-shot daemon receives no unguarded rename and accepts only signed, bound agent calls', async t => {
  const { Nexus } = await import('../src/connection.mjs');
  const { Thread, Agent, permits } = await import('../dist/objects.mjs');
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'nx-direct-'));
  const agent = { agentId: 'a', sessionId: 's', name: 'worker' };
  const thread = { threadId: 't', name: 'old' };
  const seen = [];
  let enforced = false, resumed = { sessionId: 's' };
  const daemon = await startFakeDaemon(dir, ({ requestId, call, persistent, caller }, boot) => {
    assert.equal(persistent, undefined);
    const result = value => ({ version: 1, requestId, result: value });
    if (call.method === 'local.operator.session.status') return result({ enforceOperatorLoginProof: enforced });
    if (call.method === 'agents.roster') {
      assert.equal(caller?.sessionId, 'local-operator');
      return result({ daemonBootId: 'live', livePosition: { bootId: 'live', liveSeq: 0 }, agents: [agent] });
    }
    if (call.method === 'local.operator.proof.register') return result({ ok: true, daemonBootId: boot,
      attestation: { daemonBootId: boot, pubkey: call.params.pubkey, expiresAtMs: Date.now()+60000, pid: process.pid } });
    assert.ok(call.params.operatorProof.sig);
    seen.push(call.params.method);
    if (call.params.method === 'agent.spawn') assert.equal(call.params.params.identityPolicy, 'freshName');
    return result({ callId: call.params.callId, ok: true, status: 'done',
      result: call.params.method === 'chat.prompt' ? { commandId: 'receipt' } :
        call.params.method === 'agent.spawn' ? { sessionId: 'new' } : call.params.method === 'agent.resume' ? resumed : null });
  });
  t.after(async () => { await daemon.close(); fs.rmSync(dir, { recursive: true, force: true }); });
  const nexus = await Nexus.connect({ nexusHome: daemon.home });
  const binding = { ...nexus, signal: new AbortController().signal, current: () => true,
    transport: { write: (bytes, options) => nexus.transport.write(bytes, { ...options,
      authorize: call => permits(call, { capabilities: nexus.capabilities,
        lookup: kind => kind === 'Thread' ? thread : kind === 'Program'
          ? { kind: 'codex', installed: true, launchable: { headed: false, headless: true } } : agent }) }) } };
  assert.equal((await new Thread(binding, thread).rename('next')).state, 'not_reached');
  const roster = await Agent.list(binding);
  const selected = new Agent(binding, roster.value.agents[0]);
  assert.equal((await selected.send('hello')).value.commandId, 'receipt');
  assert.equal((await selected.stop()).state, 'done');
  assert.equal((await selected.resume()).state, 'done');
  for (resumed of [null, { sessionId: 'replacement' }]) assert.equal((await selected.resume()).state, 'unknown');
  assert.equal((await Agent.start(binding, { kind: 'codex', name: 'fresh', headless: true })).value.sessionId, 'new');
  assert.equal((await Agent.start(binding, { kind: 'codex', name: 'a_existing', headless: true })).state, 'refused');
  for (const identityPolicy of [undefined, 'explicitName', 'explicitAgentId']) {
    const params = { kind: 'codex', name: 'worker', headless: true };
    if (identityPolicy) params.identityPolicy = identityPolicy;
    assert.equal(permits({mode: 'query', method: 'live.command', params: {callId: 'duplicate', method: 'agent.spawn', params}},
      {capabilities: [], lookup: () => ({kind: 'codex', installed: true, launchable: {headless: true}})}), false);
  }
  assert.equal((await Agent.start(binding, { kind: 'codex' })).state, 'not_reached');
  assert.equal((await Agent.start(binding, { kind: 'codex', headless: true, resume: 'other' })).state, 'refused');
  agent.sessionId = 'other';
  assert.equal((await selected.resume()).state, 'not_reached');
  assert.equal((await selected.stop()).state, 'not_reached');
  enforced = true;
  assert.equal((await Agent.list(binding)).state, 'refused');
  assert.deepEqual(seen, ['chat.prompt', 'agent.stop', 'agent.resume', 'agent.resume', 'agent.resume', 'agent.spawn']);
});

test('durable commands use the supplied delivery key and require verified local policy', async t => {
  const { Nexus } = await import('../src/connection.mjs');
  const { NexusObject } = await import('../src/object.mjs');
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'nx-command-'));
  let policy = false;
  const seen = [];
  const daemon = await startFakeDaemon(dir, ({ requestId, call, caller }) => {
    const result = value => ({ version: 1, requestId, result: value });
    if (call.method === 'local.operator.session.status') return result({ enforceOperatorLoginProof: policy });
    assert.equal(caller.sessionId, 'local-operator');
    seen.push(call);
    if (call.commandId === 'lost') return [];
    return result({ delivered: true });
  });
  t.after(async () => { await daemon.close(); fs.rmSync(dir, { recursive: true, force: true }); });
  const nexus = await Nexus.connect({ nexusHome: daemon.home });
  const target = new NexusObject({ ...nexus, current: () => true, signal: new AbortController().signal }, 'agent');
  const send = () => target.call('notification.send', { message: 'test' }, row => row.delivered,
    { command: true, callId: 'delivery-key' });
  assert.deepEqual(await send(), { state: 'done', value: true, callId: 'delivery-key' });
  for (policy of [true, undefined]) assert.equal((await send()).state, 'refused');
  assert.deepEqual(seen, [{ mode: 'command', kind: 'notification.send', params: { message: 'test' },
    commandId: 'delivery-key', idempotencyKey: 'delivery-key' }]);
  policy = false;
  const lost = await target.call('notification.send', { message: 'test' }, row => row.delivered,
    { command: true, callId: 'lost' });
  assert.deepEqual(lost, { state: 'unknown', callId: 'lost' });
  assert.deepEqual(seen.map(call => call.commandId), ['delivery-key', 'lost']);
});

test('a correlated negative answer is refused and a mismatched reply is unknown', async () => {
  const { NexusObject, Refusal } = await import('../dist/objects.mjs');
  let reply;
  const target = new NexusObject({ capabilities: [], current: () => true, signal: new AbortController().signal,
    transport: { write: async () => Buffer.from(JSON.stringify(reply)) } }, 'request');
  for (const status of ['already_settled', 'detached']) {
    reply = { ok: false, status, callId: 'answer' };
    const answer = () => target.call('question.answer', {}, value => value, { callId: 'answer' });
    assert.deepEqual(await answer(), { state: 'refused', reason: status, callId: 'answer' });
    reply.callId = 'another';
    assert.equal((await answer()).state, 'unknown');
  }
  reply = { delivered: false, status: 'muted_for_agent' };
  const delivery = await target.call('notification.send', {}, row => {
    if (row.delivered === false) throw new Refusal(row.status);
  }, { command: true, callId: 'notice' });
  assert.deepEqual(delivery, { state: 'refused', reason: 'muted_for_agent', callId: 'notice' });
});

test('an enrolled desktop signs exact calls without a second registration or status probe', async t => {
  const { Nexus } = await import('../src/connection.mjs');
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'nx-desktop-'));
  const calls = [];
  const daemon = await startFakeDaemon(dir, req => {
    calls.push(req);
    return { version: 1, requestId: req.requestId, result: { ok: true } };
  });
  t.after(async () => { await daemon.close(); fs.rmSync(dir, { recursive: true, force: true }); });
  const signed = [];
  const desktopProof = async (action, target, boot) => {
    signed.push({ action, target, boot });
    return { nonce: signed.length };
  };
  const { transport } = await Nexus.connect({ nexusHome: daemon.home, desktopProof });
  const send = (method, params, operator = false) => transport.write(
    Buffer.from(JSON.stringify({ mode: 'query', method, params })), { operator, authorize: () => true });
  await send('agents.roster', {}, true);
  await send('live.command', { callId: 'id', method: 'chat.send', params: {} });
  await send('live.command.status', { callId: 'id' });
  assert.equal(calls.length, 3);
  assert.equal(signed.length, 5);
  for (const [index, nonce] of [1, 3, 5].entries()) {
    const frame = calls[index];
    assert.equal(frame.caller, undefined);
    assert.deepEqual(frame.operatorProof, { nonce });
    assert.deepEqual(signed[nonce - 1], { action: 'daemon.ipc', target: frame.call, boot: 'boot_js_1' });
    if (index) {
      const { operatorProof, ...target } = frame.call.params;
      assert.deepEqual(operatorProof, { nonce: nonce - 1 });
      assert.deepEqual(signed[nonce - 2], { action: frame.call.method, target, boot: 'boot_js_1' });
    }
  }
});
