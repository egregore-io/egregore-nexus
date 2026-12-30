import assert from 'node:assert/strict';
import fs from 'node:fs';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';

function startFakeDaemon(home, onRequest) {
  const sock = path.join(home, 'daemon.sock');
  const writeEndpoint = (bootId = 'boot_me_job_1') => {
    fs.writeFileSync(
      path.join(home, 'daemon-ipc-endpoint.json'),
      JSON.stringify({ version: 1, path: sock, token: 'tok_me_job', daemonBootId: bootId, capabilities: [] }),
    );
  };
  writeEndpoint();
  const server = net.createServer(socket => {
    let buffer = Buffer.alloc(0);
    socket.on('data', chunk => {
      buffer = Buffer.concat([buffer, chunk]);
      while (buffer.length >= 4) {
        const len = buffer.readUInt32BE(0);
        if (buffer.length < 4 + len) break;
        const req = JSON.parse(buffer.subarray(4, 4 + len).toString('utf8'));
        buffer = buffer.subarray(4 + len);
        const reply = onRequest(req);
        const payload = Buffer.from(JSON.stringify(reply), 'utf8');
        const header = Buffer.alloc(4);
        header.writeUInt32BE(payload.length, 0);
        socket.end(Buffer.concat([header, payload]));
      }
    });
  });
  return new Promise(resolve => {
    server.listen(sock, () => {
      resolve({
        home,
        rotateBoot: bootId => writeEndpoint(bootId),
        close: () => new Promise(done => server.close(() => done())),
      });
    });
  });
}

test('Me.read combines private owner.profile.get with h_* metadata.get and enforces operator proof + identity match', async t => {
  const { Nexus } = await import('../src/connection.mjs');
  const { Me, permits } = await import('../dist/objects.mjs');
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'nx-me-'));
  let enforced = false;
  let metaOwnerId = 'h_owner_1';
  const seen = [];
  const daemon = await startFakeDaemon(dir, ({ requestId, call, caller }) => {
    const ok = result => ({ version: 1, requestId, result });
    if (call.method === 'local.operator.session.status') {
      return ok({ enforceOperatorLoginProof: enforced });
    }
    seen.push({ method: call.method, params: call.params, caller });
    if (call.method === 'owner.profile.get') {
      assert.equal(caller?.sessionId, 'local-operator');
      assert.equal(caller?.kind, 'human');
      return ok({
        ownerId: 'h_owner_1',
        name: 'operator',
        email: 'private@example.com',
        shareEmailWithPeers: true,
        updatedAtMs: 1798500000000,
      });
    }
    if (call.method === 'metadata.get') {
      assert.equal(caller?.sessionId, 'local-operator');
      return ok({
        entity: 'agent',
        id: metaOwnerId,
        agentId: metaOwnerId,
        metadata: {
          displayName: 'Operator Name',
          avatar: { kind: 'preset', presetId: 'ember' },
          email: 'stale-public-leak@example.com',
        },
        revision: 4,
        etag: '"4"',
      });
    }
    return { version: 1, requestId, error: { code: -32601, message: 'unknown method' } };
  });
  t.after(async () => {
    await daemon.close();
    fs.rmSync(dir, { recursive: true, force: true });
  });

  const nexus = await Nexus.connect({ nexusHome: daemon.home });
  const scope = { capabilities: nexus.capabilities, lookup: () => undefined };
  const binding = {
    ...nexus,
    signal: new AbortController().signal,
    current: () => true,
    observe: () => () => {},
    transport: {
      write: (bytes, options) =>
        nexus.transport.write(bytes, {
          ...options,
          authorize: (call, caps) =>
            (options?.authorize?.(call, caps) ?? true) && permits(call, { ...scope, capabilities: caps }),
        }),
    },
  };

  // permitsMe refuses non-h_* metadata reads and extra params.
  assert.equal(permits({ mode: 'query', method: 'metadata.get', params: { entity: 'agent', id: 'a_agent_1' } }, scope), false);
  assert.equal(permits({ mode: 'query', method: 'owner.profile.get', params: { extra: true } }, scope), false);

  const answer = await Me.read(binding);
  assert.equal(answer.state, 'done');
  assert.deepEqual(answer.value, {
    ownerId: 'h_owner_1',
    name: 'operator',
    displayName: 'Operator Name',
    avatar: { kind: 'preset', presetId: 'ember' },
    email: 'private@example.com',
    shareEmailWithPeers: true,
    emailSupported: true,
    updatedAtMs: 1798500000000,
    revision: 4,
  });
  assert.deepEqual(
    seen.map(entry => entry.method),
    ['owner.profile.get', 'metadata.get'],
  );

  // Mismatched owner id in metadata.get fails closed as unknown (never publishes another identity).
  metaOwnerId = 'h_other_owner';
  const mismatched = await Me.read(binding);
  assert.equal(mismatched.state, 'unknown');

  // Enforced operator proof fails closed as refused without contacting owner.profile.get.
  metaOwnerId = 'h_owner_1';
  enforced = true;
  const refused = await Me.read(binding);
  assert.equal(refused.state, 'refused');
});

test('ScriptIdentity.list and show read local.system.list / local.system.show over local operator IPC', async t => {
  const { Nexus } = await import('../src/connection.mjs');
  const { ScriptIdentity, permits } = await import('../dist/objects.mjs');
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'nx-jobs-'));
  const seen = [];
  const longPath = '/opt/' + 'segment/'.repeat(160) + 'nightly-sync.sh';
  assert.ok(Buffer.byteLength(longPath, 'utf8') > 1024 && Buffer.byteLength(longPath, 'utf8') <= 4096);
  let showAgentId = 'a_script_1';
  const daemon = await startFakeDaemon(dir, ({ requestId, call, caller }) => {
    const ok = result => ({ version: 1, requestId, result });
    if (call.method === 'local.operator.session.status') {
      return ok({ enforceOperatorLoginProof: false });
    }
    seen.push({ method: call.method, params: call.params, caller });
    if (call.method === 'local.system.list') {
      assert.equal(caller?.sessionId, 'local-operator');
      return ok([
        {
          agentId: 'a_script_1',
          name: 'nightly-sync',
          owner: 'operator',
          state: 'active',
          fingerprint: { path: longPath, sha256: 'abc12345' },
          lastSeenAt: 1798500001000,
          createdAt: 1798400000000,
        },
      ]);
    }
    if (call.method === 'local.system.show') {
      assert.equal(caller?.sessionId, 'local-operator');
      assert.deepEqual(call.params, { name: 'nightly-sync' });
      return ok({
        agentId: showAgentId,
        name: 'nightly-sync',
        owner: 'operator',
        state: 'active',
        fingerprint: { path: longPath, sha256: 'abc12345' },
        lastSeenAt: 1798500001000,
        createdAt: 1798400000000,
        activity: [
          { event: 'created', at: 1798400000000 },
          { event: 'tier_set', at: 1798400001000, from: 'agent' },
          { event: 'fingerprint_changed', at: 1798400002000, from: { path: longPath, sha256: 'old999' } },
        ],
      });
    }
    return { version: 1, requestId, error: { code: -32601, message: 'unknown method' } };
  });
  t.after(async () => {
    await daemon.close();
    fs.rmSync(dir, { recursive: true, force: true });
  });

  const nexus = await Nexus.connect({ nexusHome: daemon.home });
  const scope = { capabilities: nexus.capabilities, lookup: () => undefined };
  const binding = {
    ...nexus,
    signal: new AbortController().signal,
    current: () => true,
    observe: () => () => {},
    transport: {
      write: (bytes, options) =>
        nexus.transport.write(bytes, {
          ...options,
          authorize: (call, caps) =>
            (options?.authorize?.(call, caps) ?? true) && permits(call, { ...scope, capabilities: caps }),
        }),
    },
  };

  assert.equal(permits({ mode: 'query', method: 'local.system.list', params: { extra: 1 } }, scope), false);
  assert.equal(permits({ mode: 'query', method: 'local.system.show', params: {} }, scope), false);
  assert.equal(permits({ mode: 'query', method: 'local.system.revoke', params: { name: 'nightly-sync' } }, scope), false);
  assert.equal(permits({ mode: 'query', method: 'local.system.show', params: { name: longPath } }, scope), true);
  assert.equal(permits({ mode: 'query', method: 'local.system.show', params: { name: '/' + 'x'.repeat(4096) } }, scope), false);

  const detailed = await ScriptIdentity.listDetailed(binding);
  assert.equal(detailed.state, 'done');
  assert.equal(detailed.value.length, 1);
  assert.equal(detailed.value[0].name, 'nightly-sync');
  assert.equal(detailed.value[0].fingerprint?.path, longPath);
  assert.deepEqual(detailed.value[0].activity, [
    { event: 'created', at: 1798400000000 },
    { event: 'tier_set', at: 1798400001000, from: 'agent' },
    { event: 'fingerprint_changed', at: 1798400002000, from: { path: longPath, sha256: 'old999' } },
  ]);
  assert.deepEqual(
    seen.map(entry => entry.method),
    ['local.system.list', 'local.system.show'],
  );

  // Pinned agentId mismatch on show() fails closed as unknown.
  showAgentId = 'a_script_replaced';
  const pinned = new ScriptIdentity(binding, { name: 'nightly-sync', agentId: 'a_script_1' });
  const mismatched = await pinned.show();
  assert.equal(mismatched.state, 'unknown');
});
