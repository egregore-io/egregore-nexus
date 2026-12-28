import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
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
  const writeEndpoint = () => {
    fs.writeFileSync(
      path.join(home, 'daemon-ipc-endpoint.json'),
      JSON.stringify({
        version: 1,
        path: sockPath,
        token: 'tok_js_test',
        daemonBootId: bootId,
        createdAt: Date.now(),
      }),
    );
  };
  writeEndpoint();
  const server = net.createServer((conn) => {
    const chunks = [];
    let total = 0;
    conn.on('data', (chunk) => {
      chunks.push(chunk);
      total += chunk.length;
      if (total < 4) return;
      const buf = Buffer.concat(chunks, total);
      const len = buf.readUInt32BE(0);
      if (total < 4 + len) return;
      const req = JSON.parse(buf.subarray(4, 4 + len).toString('utf8'));
      const resp = handler(req, bootId);
      const out = Buffer.from(JSON.stringify(resp), 'utf8');
      const hdr = Buffer.alloc(4);
      hdr.writeUInt32BE(out.length, 0);
      conn.end(Buffer.concat([hdr, out]));
    });
  });
  return new Promise((resolve) => {
    server.listen(sockPath, () => {
      resolve({
        home,
        rotateBoot(next) {
          bootId = next;
          writeEndpoint();
        },
        close: () => new Promise((r) => server.close(r)),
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
