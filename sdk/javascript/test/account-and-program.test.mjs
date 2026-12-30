import assert from 'node:assert/strict';
import fs from 'node:fs';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';

function startFakeDaemon(home, onRequest) {
  const sock = path.join(home, 'daemon.sock');
  fs.writeFileSync(
    path.join(home, 'daemon-ipc-endpoint.json'),
    JSON.stringify({ version: 1, path: sock, token: 'tok_acct_prog', daemonBootId: 'boot_ap_1', capabilities: [] }),
  );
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
        close: () => new Promise(done => server.close(() => done())),
      });
    });
  });
}

test('Account reads and signed mutations work over local daemon IPC with strict permits', async t => {
  const { Nexus } = await import('../src/connection.mjs');
  const { Account, permits } = await import('../dist/objects.mjs');
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'nx-acct-'));
  const seenCommands = [];
  const daemon = await startFakeDaemon(dir, ({ requestId, call, caller }) => {
    const ok = result => ({ version: 1, requestId, result });
    if (call.method === 'local.operator.session.status') {
      return ok({ enforceOperatorLoginProof: false });
    }
    if (call.method === 'local.operator.proof.register') {
      return ok({
        ok: true,
        daemonBootId: 'boot_ap_1',
        attestation: {
          daemonBootId: 'boot_ap_1',
          pubkey: call.params.pubkey,
          expiresAtMs: Date.now() + 60000,
          pid: process.pid,
        },
      });
    }
    if (call.method === 'accounts.list') {
      assert.equal(caller?.sessionId, 'local-operator');
      return ok({
        accounts: [{ id: 'acct_1', label: 'Primary', harness: 'codex' }],
        providerAvailable: true,
        canRemove: true,
      });
    }
    if (call.method === 'accounts.proxy.get') {
      return ok({
        agentId: call.params.agentId,
        proxyUrl: null,
        effectiveProxyUrl: 'http://127.0.0.1:8080',
        inheritedFromAccountId: 'acct_1',
      });
    }
    if (call.method === 'live.command') {
      assert.ok(call.params.operatorProof?.sig);
      seenCommands.push({ method: call.params.method, params: call.params.params });
      const inner = call.params.method;
      if (inner === 'accounts.rename' || inner === 'accounts.pause' || inner === 'accounts.proxy.set') {
        return ok({
          callId: call.params.callId,
          ok: true,
          status: 'done',
          result: { account: { id: call.params.params.id, label: call.params.params.label ?? 'Primary' } },
        });
      }
      return ok({
        callId: call.params.callId,
        ok: true,
        status: 'done',
        result: { attachments: { byHarness: { codex: 'acct_1' } } },
      });
    }
    return { version: 1, requestId, error: { code: -32601, message: 'unknown' } };
  });
  t.after(async () => {
    await daemon.close();
    fs.rmSync(dir, { recursive: true, force: true });
  });

  const nexus = await Nexus.connect({ nexusHome: daemon.home });
  const rows = new Map([
    ['Account:acct_1', { id: 'acct_1' }],
    ['AccountRemoval:acct_1', { id: 'acct_1', revision: 'rev_1' }],
    ['Agent:a_builder', { agentId: 'a_builder' }],
    ['LoginHarness:codex', { harness: 'codex' }],
    ['AccountLogin:login_1', { loginId: 'login_1' }],
  ]);
  const emptyScope = { capabilities: nexus.capabilities, lookup: () => undefined };
  const scope = {
    capabilities: nexus.capabilities,
    lookup: (kind, id) => rows.get(`${kind}:${id}`),
  };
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

  // Unbound mutations and loginStatus queries are refused without bound rows in scope.
  assert.equal(
    permits({ mode: 'query', method: 'accounts.login.status', params: { loginId: 'login_1' } }, emptyScope),
    false,
  );
  assert.equal(
    permits({ mode: 'query', method: 'accounts.login.status', params: { loginId: 'login_1' } }, scope),
    true,
  );
  assert.equal(
    permits(
      {
        mode: 'query',
        method: 'live.command',
        params: { callId: 'c1', method: 'accounts.rename', params: { id: 'acct_1', label: 'New' } },
      },
      emptyScope,
    ),
    false,
  );
  assert.equal(
    permits(
      {
        mode: 'query',
        method: 'live.command',
        params: { callId: 'c2', method: 'accounts.remove', params: { id: 'acct_1', revision: 'wrong_rev' } },
      },
      scope,
    ),
    false,
  );
  assert.equal(
    permits(
      {
        mode: 'query',
        method: 'live.command',
        params: { callId: 'c2b', method: 'accounts.remove', params: { id: 'acct_1', revision: 'rev_1' } },
      },
      scope,
    ),
    true,
  );
  assert.equal(
    permits(
      {
        mode: 'query',
        method: 'live.command',
        params: { callId: 'c3', method: 'accounts.attach', params: { agentId: 'a_other', accountId: 'acct_1' } },
      },
      scope,
    ),
    false,
  );
  assert.equal(
    permits(
      {
        mode: 'query',
        method: 'live.command',
        params: { callId: 'c3b', method: 'accounts.attach', params: { agentId: 'a_builder', accountId: 'acct_other' } },
      },
      scope,
    ),
    false,
  );
  assert.equal(
    permits(
      {
        mode: 'query',
        method: 'live.command',
        params: { callId: 'c4', method: 'accounts.attach', params: { agentId: 'a_builder', own: true, accountId: 'acct_1' } },
      },
      scope,
    ),
    false,
  );
  assert.equal(
    permits(
      {
        mode: 'query',
        method: 'live.command',
        params: { callId: 'c5', method: 'accounts.login.start', params: { harness: 'claude' } },
      },
      scope,
    ),
    false,
  );
  assert.equal(
    permits(
      {
        mode: 'query',
        method: 'live.command',
        params: { callId: 'c5b', method: 'accounts.login.start', params: { harness: 'codex', accountId: 'acct_missing' } },
      },
      scope,
    ),
    false,
  );
  assert.equal(
    permits(
      {
        mode: 'query',
        method: 'live.command',
        params: { callId: 'c5c', method: 'accounts.login.start', params: { harness: 'codex', accountId: 'acct_1' } },
      },
      scope,
    ),
    true,
  );
  assert.equal(
    permits(
      {
        mode: 'query',
        method: 'live.command',
        params: { callId: 'c6', method: 'accounts.login.cancel', params: { loginId: 'login_other' } },
      },
      scope,
    ),
    false,
  );
  assert.equal(
    permits(
      {
        mode: 'query',
        method: 'live.command',
        params: { callId: 'c6b', method: 'accounts.login.cancel', params: { loginId: 'login_1' } },
      },
      scope,
    ),
    true,
  );

  const list = await Account.list(binding);
  assert.equal(list.state, 'done');
  assert.equal(list.value.accounts[0].id, 'acct_1');

  const acct = new Account(binding, list.value.accounts[0]);
  const renamed = await acct.rename('Work Codex');
  assert.equal(renamed.state, 'done');
  assert.equal(renamed.value.label, 'Work Codex');

  const clearedProxy = await acct.setProxy(null);
  assert.equal(clearedProxy.state, 'done');

  const attached = await acct.attachToAgent('a_builder', { replace: true });
  assert.equal(attached.state, 'done');

  const proxy = await Account.agentProxy(binding, 'a_builder');
  assert.equal(proxy.state, 'done');
  assert.equal(proxy.value.inheritedFromAccountId, 'acct_1');

  assert.deepEqual(
    seenCommands.map(c => c.method),
    ['accounts.rename', 'accounts.proxy.set', 'accounts.attach'],
  );
});

test('Program reads harness.availability and harness.models over local daemon IPC', async t => {
  const { Nexus } = await import('../src/connection.mjs');
  const { Program, permits } = await import('../dist/objects.mjs');
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'nx-prog-'));
  let nextAvailability = {
    checkedAtMs: 1798500000000,
    harnesses: [
      {
        kind: 'codex',
        installed: true,
        version: '0.1.0',
        launchable: { headed: true, headless: true },
        signedInState: 'signed_in',
      },
    ],
  };
  const daemon = await startFakeDaemon(dir, ({ requestId, call, caller }) => {
    const ok = result => ({ version: 1, requestId, result });
    if (call.method === 'local.operator.session.status') {
      return ok({ enforceOperatorLoginProof: false });
    }
    if (call.method === 'harness.availability') {
      assert.equal(caller?.sessionId, 'local-operator');
      return ok(nextAvailability);
    }
    if (call.method === 'harness.models') {
      return ok({
        kind: call.params.kind,
        status: 'ok',
        models: [{ id: 'gpt-5', name: 'GPT-5', provider: 'openai' }],
      });
    }
    return { version: 1, requestId, error: { code: -32601, message: 'unknown' } };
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

  assert.equal(permits({ mode: 'query', method: 'harness.availability', params: { extra: 1 } }, scope), false);
  assert.equal(permits({ mode: 'query', method: 'harness.models', params: { kind: 'codex', refresh: 'yes' } }, scope), false);

  const avail = await Program.list(binding);
  assert.equal(avail.state, 'done');
  assert.equal(avail.value.harnesses[0].kind, 'codex');
  assert.deepEqual(avail.value.harnesses[0].launchable, { headed: true, headless: true });

  // Non-object launchable (legacy string) is rejected instead of accepted as done.
  nextAvailability = {
    checkedAtMs: 1798500000000,
    harnesses: [
      {
        kind: 'codex',
        installed: true,
        version: '0.1.0',
        launchable: 'ready',
        signedInState: 'signed_in',
      },
    ],
  };
  assert.equal((await Program.list(binding)).state, 'unknown');

  const models = await new Program(binding, { kind: 'codex' }).models({ refresh: true });
  assert.equal(models.state, 'done');
  assert.equal(models.value.models[0].id, 'gpt-5');
});

test('Account loginStatus, startLogin, and cancelLogin strictly validate LoginSessionSnapshot identity and fields', async t => {
  const { Nexus } = await import('../src/connection.mjs');
  const { Account, permits } = await import('../dist/objects.mjs');
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'nx-login-'));
  let nextReply = {};
  const daemon = await startFakeDaemon(dir, ({ requestId, call }) => {
    const ok = result => ({ version: 1, requestId, result });
    if (call.method === 'local.operator.session.status') {
      return ok({ enforceOperatorLoginProof: false });
    }
    if (call.method === 'local.operator.proof.register') {
      return ok({
        ok: true,
        daemonBootId: 'boot_ap_1',
        attestation: {
          daemonBootId: 'boot_ap_1',
          pubkey: call.params.pubkey,
          expiresAtMs: Date.now() + 60000,
          pid: process.pid,
        },
      });
    }
    if (call.method === 'accounts.login.status') {
      return ok(nextReply);
    }
    if (call.method === 'live.command') {
      return ok({
        callId: call.params.callId,
        ok: true,
        status: 'done',
        result: nextReply,
      });
    }
    return { version: 1, requestId, error: { code: -32601, message: 'unknown' } };
  });
  t.after(async () => {
    await daemon.close();
    fs.rmSync(dir, { recursive: true, force: true });
  });

  const nexus = await Nexus.connect({ nexusHome: daemon.home });
  const rows = new Map([
    ['LoginHarness:codex', { harness: 'codex' }],
    ['Account:acct_1', { id: 'acct_1' }],
    ['AccountLogin:login_12345678', { loginId: 'login_12345678' }],
  ]);
  const scope = { capabilities: nexus.capabilities, lookup: (kind, id) => rows.get(`${kind}:${id}`) };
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

  const validSnapshot = {
    loginId: 'login_12345678',
    state: 'pending',
    harness: 'codex',
    mode: 'device_code',
    accountId: 'acct_1',
    url: 'https://auth.example.com/device',
    userCode: 'ABCD-1234',
    expiresAt: '2026-12-30T11:00:00Z',
  };

  // loginStatus rejects empty object, mismatched loginId, and malformed URLs (including https:example.org), accepts valid snapshot.
  nextReply = {};
  assert.equal((await Account.loginStatus(binding, 'login_12345678')).state, 'unknown');
  nextReply = { ...validSnapshot, loginId: 'login_other999' };
  assert.equal((await Account.loginStatus(binding, 'login_12345678')).state, 'unknown');
  nextReply = { ...validSnapshot, url: 'javascript:alert(1)' };
  assert.equal((await Account.loginStatus(binding, 'login_12345678')).state, 'unknown');
  nextReply = { ...validSnapshot, url: 'https://' };
  assert.equal((await Account.loginStatus(binding, 'login_12345678')).state, 'unknown');
  nextReply = { ...validSnapshot, url: 'https:example.org/device' };
  assert.equal((await Account.loginStatus(binding, 'login_12345678')).state, 'unknown');
  nextReply = validSnapshot;
  const statusOk = await Account.loginStatus(binding, 'login_12345678');
  assert.equal(statusOk.state, 'done');
  assert.equal(statusOk.value.loginId, 'login_12345678');
  assert.equal(statusOk.value.userCode, 'ABCD-1234');

  // cancelLogin rejects empty object and mismatched loginId, accepts valid cancelled snapshot.
  nextReply = {};
  assert.equal((await Account.cancelLogin(binding, 'login_12345678')).state, 'unknown');
  nextReply = { ...validSnapshot, loginId: 'login_other999', state: 'cancelled' };
  assert.equal((await Account.cancelLogin(binding, 'login_12345678')).state, 'unknown');
  nextReply = { ...validSnapshot, state: 'cancelled' };
  const cancelOk = await Account.cancelLogin(binding, 'login_12345678');
  assert.equal(cancelOk.state, 'done');
  assert.equal(cancelOk.value.state, 'cancelled');

  // startLogin rejects empty object, mismatched accountId, and mismatched harness; accepts valid snapshot.
  nextReply = {};
  assert.equal((await Account.startLogin(binding, { harness: 'codex', accountId: 'acct_1' })).state, 'unknown');
  nextReply = { ...validSnapshot, accountId: 'acct_other' };
  assert.equal((await Account.startLogin(binding, { harness: 'codex', accountId: 'acct_1' })).state, 'unknown');
  nextReply = { ...validSnapshot, harness: 'claude' };
  assert.equal((await Account.startLogin(binding, { harness: 'codex', accountId: 'acct_1' })).state, 'unknown');
  nextReply = { ok: true, ...validSnapshot };
  const startOk = await Account.startLogin(binding, { harness: 'codex', accountId: 'acct_1', preferDeviceCode: true });
  assert.equal(startOk.state, 'done');
  assert.equal(startOk.value.accountId, 'acct_1');
  assert.equal(startOk.value.url, 'https://auth.example.com/device');
});
