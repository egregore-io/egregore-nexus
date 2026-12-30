import { test } from 'node:test';
import assert from 'node:assert/strict';
import { Nexus, ProxyNotAvailable, UnsupportedStopError } from '../src/proxy/listen.mjs';
import { connectNexusRawStream, createRawStreamConsumer } from '../src/proxy/raw-stream.mjs';

test('same listener handles Claude, Hermes (Codex format), Google, and unknown programs', () => {
  const nexus = new Nexus();
  nexus.label('workspace', 'alpha');

  const toolCalls = [];
  const subagents = [];
  const stopped = [];
  const hermesText = [];
  const usages = [];
  const unknowns = [];

  nexus.on('toolCall', (call) => {
    toolCalls.push(`${call.caller.program}:${call.tool}`);
  });
  nexus.on('subagentStart', (call) => {
    subagents.push(`${call.caller.program}:${call.id}:${call.label('job') ?? 'missing'}`);
    if (!call.label('job')) call.stop('Say what this is for.');
  });
  nexus.for('hermes').on('text', (t) => {
    hermesText.push(`${t.value}@${t.label('workspace')}/${t.label('job')}`);
  });
  nexus.on('usage', (u) => {
    usages.push({
      agent: u.agent,
      session: u.session,
      program: u.caller.program,
      model: u.caller.model,
      login: u.caller.login,
      job: u.label('job'),
      total: u.input + u.output,
    });
  });
  nexus.on('unknown', (u) => {
    unknowns.push({ program: u.caller.program, original: u.original });
  });

  // 1. Claude with job label -> subagent allowed
  const claude1 = nexus.exchange({
    path: '/v1/messages',
    caller: { agent: 'a1', session: 's1', program: 'claude', model: 'opus', login: 'sub-1', labels: { job: 'build' } },
    stop: (r) => stopped.push(r),
  });
  claude1(0, { type: 'message_start', message: { usage: { input_tokens: 900 } } });
  claude1(1, { type: 'content_block_start', index: 0, content_block: { type: 'tool_use', id: 'tu_1', name: 'Agent' } });
  claude1(2, { type: 'content_block_delta', index: 0, delta: { type: 'input_json_delta', partial_json: '{"prompt":"go"}' } });
  claude1(3, { type: 'content_block_stop', index: 0 });
  claude1(4, { type: 'message_delta', usage: { output_tokens: 100 } });

  // 2. Claude without job label -> subagent stopped with Anthropic refusal
  const claude2 = nexus.exchange({
    path: '/v1/messages',
    caller: { agent: 'a1', session: 's1', program: 'claude', model: 'opus', login: 'sub-1' },
    stop: (r) => stopped.push(r),
  });
  claude2(0, { type: 'content_block_start', index: 0, content_block: { type: 'tool_use', id: 'tu_2', name: 'Agent' } });
  claude2(1, { type: 'content_block_stop', index: 0 });

  // 3. Hermes speaking OpenAI Responses format (no Hermes-specific format code!)
  const hermes = nexus.exchange({
    path: '/backend-api/codex/responses',
    caller: { agent: 'a2', session: 's2', program: 'hermes', model: 'gpt-5', login: 'codex-1', labels: { job: 'sync' } },
    stop: (r) => stopped.push(r),
  });
  hermes(0, { type: 'response.output_text.delta', delta: 'Hello' });
  hermes(1, { type: 'response.completed', response: { usage: { input_tokens: 40, output_tokens: 10 } } });

  // 4. Google format
  const googleEx = nexus.exchange({
    path: '/v1internal:streamGenerateContent',
    caller: { agent: 'a3', session: 's3', program: 'antigravity', model: 'gemini', login: 'google-1' },
    stop: (r) => stopped.push(r),
  });
  googleEx(0, { candidates: [{ content: { parts: [{ functionCall: { id: 'fc_1', name: 'invoke_subagent', args: {} } }] } }] });

  // 5. Unknown program & unknown format -> handed on unchanged, never throws
  const unknownEx = nexus.exchange({
    path: '/something/new',
    caller: { program: 'made-up' },
  });
  unknownEx(0, { custom: 123 });

  assert.deepEqual(toolCalls, ['claude:Agent', 'claude:Agent', 'antigravity:invoke_subagent']);
  assert.deepEqual(subagents, ['claude:tu_1:build', 'claude:tu_2:missing', 'antigravity:fc_1:missing']);
  assert.equal(stopped.length, 2);
  assert.deepEqual(stopped[0], {
    status: 403,
    body: { type: 'error', error: { type: 'permission_error', message: 'Say what this is for.' } },
  });
  assert.deepEqual(stopped[1], {
    status: 403,
    body: { error: { code: 403, status: 'PERMISSION_DENIED', message: 'Say what this is for.' } },
  });
  assert.deepEqual(hermesText, ['Hello@alpha/sync']);
  assert.deepEqual(usages, [
    { agent: 'a1', session: 's1', program: 'claude', model: 'opus', login: 'sub-1', job: 'build', total: 1000 },
    { agent: 'a2', session: 's2', program: 'hermes', model: 'gpt-5', login: 'codex-1', job: 'sync', total: 50 },
  ]);
  assert.deepEqual(unknowns, [{ program: 'made-up', original: { custom: 123 } }]);
});

test('raw numbered stream feed (begin, piece, end) handles UTF-8 splits, limits, and faulting listeners without throwing', () => {
  const nexus = new Nexus();
  const seen = [];
  nexus.on('text', () => { throw new Error('listener bug'); });
  nexus.on('text', (t) => seen.push(`text:${t.number}:${t.value}`));
  nexus.on('limit', (l) => seen.push(`limit:${l.number}:${l.windows[0]?.usedPercent}`));

  nexus.feed({
    kind: 'begin',
    exchangeId: 'ex_1',
    number: 1,
    path: '/v1/messages',
    caller: { agent: 'a1', session: 's1', program: 'claude' },
    headers: { 'anthropic-ratelimit-unified-5h-utilization': '0.5' },
  });

  const sse = 'data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"Grüße 🚀"}}\n\n';
  const raw = Buffer.from(sse, 'utf8');
  // Cut directly inside the 4-byte rocket emoji!
  const mid = raw.indexOf(0xf0) + 2;
  nexus.feed({ kind: 'piece', exchangeId: 'ex_1', number: 2, chunk: raw.subarray(0, mid) });
  nexus.feed({ kind: 'piece', exchangeId: 'ex_1', number: 3, chunk: raw.subarray(mid) });
  nexus.feed({ kind: 'end', exchangeId: 'ex_1', number: 4 });

  assert.deepEqual(seen, ['limit:1:50', 'text:3:Grüße 🚀']);
});

test('stop() refuses loudly with UnsupportedStopError when no stop hook is wired (live/read-only stream)', () => {
  const nexus = new Nexus();
  nexus.on('subagentStart', (call) => {
    call.stop('blocked');
  });

  assert.throws(() => {
    nexus.feed({
      kind: 'begin',
      exchangeId: 'live_1',
      number: 1,
      path: '/v1internal:streamGenerateContent',
      caller: { agent: 'a1', session: 's1', program: 'antigravity' },
    });
    nexus.feed({
      kind: 'piece',
      exchangeId: 'live_1',
      number: 2,
      payload: { candidates: [{ content: { parts: [{ functionCall: { id: 'fc_1', name: 'invoke_subagent', args: {} } }] } }] },
    });
  }, (err) => {
    assert.ok(err instanceof UnsupportedStopError);
    assert.match(err.message, /stop\(\) is not supported/);
    return true;
  });
});

test('on() and for().on() redirect to reported path without throwing; explicit nexus.proxy.* hooks raise ProxyNotAvailable for all four reasons', async () => {
  const cases = [
    {
      reason: 'not_installed',
      status: { installed: false, enabled: false, running: false },
      actionHint: /Install the nexus-proxy plugin/i,
    },
    {
      reason: 'switched_off',
      status: { installed: true, enabled: false, running: false },
      actionHint: /Enable the proxy/i,
    },
    {
      reason: 'not_running',
      status: { installed: true, enabled: true, running: false },
      actionHint: /restart Nexus/i,
    },
    {
      reason: 'unsupported_version',
      status: { installed: true, enabled: true, running: true, capabilities: { rawStream: false, bodyHooks: false } },
      actionHint: /Upgrade the nexus-proxy plugin/i,
    },
  ];

  for (const { reason, status, actionHint } of cases) {
    const nexus = new Nexus({ proxyStatus: status });
    const seenTexts = [];
    const scopedTexts = [];
    // General listeners never throw ProxyNotAvailable — they redirect to the reported path.
    nexus.on('text', (t) => seenTexts.push(t));
    nexus.for('claude').on('text', (t) => scopedTexts.push(t));
    assert.equal(nexus.path, 'reported', `on()/for().on() should select reported path for ${reason}`);

    nexus.emitReported({ kind: 'text', value: 'hi' }, { caller: { agent: 'a1', session: 's1', program: 'claude' } });
    assert.equal(seenTexts.length, 1);
    assert.equal(seenTexts[0].source, 'reported');
    assert.equal(scopedTexts.length, 1);
    assert.equal(scopedTexts[0].source, 'reported');

    // Explicit proxy hooks ALWAYS raise ProxyNotAvailable at registration with actionable reason.
    for (const register of [
      () => nexus.proxy.onRequest(() => {}),
      () => nexus.proxy.onResponse(() => {}),
      () => nexus.proxy.modify(() => {}),
      () => nexus.proxy.stop(() => {}),
    ]) {
      assert.throws(
        register,
        (err) => err instanceof ProxyNotAvailable && err.reason === reason && actionHint.test(err.message),
        `explicit nexus.proxy hook must throw ProxyNotAvailable(${reason})`,
      );
    }

    // Async connectNexusRawStream with requireProxy: true rejects immediately with no RPC calls.
    let rpcCalls = 0;
    const handle = connectNexusRawStream(new Nexus(), {
      requireProxy: true,
      checkProxy: async () => status,
      rpc: async () => { rpcCalls += 1; return { records: [] }; },
    });
    await assert.rejects(
      () => handle.done,
      (err) => err instanceof ProxyNotAvailable && err.reason === reason,
      `connectNexusRawStream(requireProxy) must reject ProxyNotAvailable(${reason})`,
    );
    assert.equal(rpcCalls, 0);
  }
});

test('proxy outage delivers ProxyNotAvailable as an error event, flips path to reported, names agents without proxy, and recovers when back', async () => {
  const transitions = [];
  const logs = [];
  const nexus = new Nexus({
    proxyStatus: { installed: true, enabled: true, running: true, capabilities: { rawStream: true } },
    onPathChange: (c) => transitions.push(c),
    onLog: (entry) => logs.push(entry),
  });
  const errors = [];
  const texts = [];
  const usages = [];
  nexus.on('error', (e) => errors.push(e));
  nexus.on('text', (t) => texts.push(t.value));
  nexus.on('usage', (u) => usages.push(u));

  const consumer = createRawStreamConsumer(nexus);

  // Proxy goes away mid-run: path MUST flip to reported and notify existing usage listener.
  await consumer.feedRecord({ kind: 'proxy_unavailable', reason: 'not_running' });
  assert.equal(nexus.path, 'reported', 'proxy_unavailable must flip nexus.path to reported');
  assert.deepEqual(transitions, [{ path: 'reported', reason: 'not_running' }]);
  assert.equal(errors[0].errorKind, 'not_running');
  assert.ok(errors[0].proxyError instanceof ProxyNotAvailable);
  assert.ok(
    errors.some((e) => e.errorKind === 'event_unavailable_without_proxy' && e.unavailableEvent === 'usage'),
    'existing usage listener must receive unavailable notice on proxy_unavailable transition',
  );
  assert.ok(logs.some((l) => l.event === 'sdk.listener.unavailable_without_proxy' && l.listenerEvent === 'usage'));

  // An agent running without the proxy is named explicitly.
  const beforeAgentErr = errors.length;
  await consumer.feedRecord({ kind: 'agent_without_proxy', agent: 'helper-1', reason: 'switched_off' });
  assert.equal(errors.length, beforeAgentErr + 1);
  assert.equal(errors[beforeAgentErr].agent, 'helper-1');
  assert.match(errors[beforeAgentErr].reason, /helper-1/);

  // When the proxy comes back, the same listener hears again, and a second outage flips path back to reported.
  nexus.setProxyStatus({ installed: true, enabled: true, running: true, capabilities: { rawStream: true } });
  assert.equal(nexus.path, 'seen');
  assert.deepEqual(transitions, [
    { path: 'reported', reason: 'not_running' },
    { path: 'seen', reason: null },
  ]);
  await consumer.feedRecord({
    kind: 'start',
    number: 1,
    exchangeId: 'back_1',
    path: '/v1/messages',
    caller: { agent: 'a1', session: 's1', program: 'claude' },
  });
  await consumer.feedRecord({ kind: 'response_head', number: 2, exchangeId: 'back_1', status: 200, headers: [] });
  await consumer.feedRecord({
    kind: 'response_piece',
    number: 3,
    exchangeId: 'back_1',
    data: Buffer.from('data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"Back online"}}\n\n').toString('base64'),
  });
  await consumer.feedRecord({ kind: 'end', number: 4, exchangeId: 'back_1', ok: true, status: 200 });

  assert.deepEqual(texts, ['Back online']);

  // Second outage after recovery must flip path back to reported again.
  await consumer.feedRecord({ kind: 'proxy_unavailable', reason: 'not_running' });
  assert.equal(nexus.path, 'reported', 'post-recovery proxy_unavailable must flip nexus.path back to reported');
  // Adding a new listener during an outage must NOT silently restore 'seen' from stale proxyStatus.
  nexus.on('thinking', () => {});
  assert.equal(nexus.path, 'reported', 'adding a listener during outage must not restore seen from stale status');
  assert.deepEqual(transitions, [
    { path: 'reported', reason: 'not_running' },
    { path: 'seen', reason: null },
    { path: 'reported', reason: 'not_running' },
  ]);
});

test('on("usage") and on("limit") without the proxy stay registered, emit one notice and log line, and hear when proxy returns', async () => {
  const notices = [];
  const logs = [];
  const usages = [];
  const limits = [];

  const nexus = new Nexus({
    proxyStatus: { installed: true, enabled: false, running: false },
    onLog: (entry) => logs.push(entry),
  });
  nexus.on('error', (e) => notices.push(e));
  nexus.on('usage', (u) => usages.push(u));
  nexus.on('usage', (u) => usages.push(u)); // duplicate registration must emit only one notice
  nexus.on('limit', (l) => limits.push(l));

  assert.equal(nexus.path, 'reported');
  assert.equal(notices.length, 2, 'one notice for usage and one for limit');
  assert.match(notices[0].reason, /usage.*not available.*without the proxy/i);
  assert.match(notices[1].reason, /limit.*not available.*without the proxy/i);
  assert.equal(logs.length, 2);
  assert.equal(logs[0].event, 'sdk.listener.unavailable_without_proxy');
  assert.equal(logs[0].listenerEvent, 'usage');
  assert.equal(logs[1].listenerEvent, 'limit');

  // Once the proxy is active, the same listeners hear immediately without re-registering.
  nexus.setProxyStatus({ installed: true, enabled: true, running: true, capabilities: { rawStream: true } });
  assert.equal(nexus.path, 'seen');

  const consumer = createRawStreamConsumer(nexus);
  await consumer.feedRecord({
    kind: 'start',
    number: 1,
    exchangeId: 'u_1',
    path: '/v1/messages',
    caller: { agent: 'a1', session: 's1', program: 'claude' },
  });
  await consumer.feedRecord({
    kind: 'response_head',
    number: 2,
    exchangeId: 'u_1',
    status: 200,
    headers: [['anthropic-ratelimit-unified-5h-utilization', '0.25']],
  });
  await consumer.feedRecord({
    kind: 'response_piece',
    number: 3,
    exchangeId: 'u_1',
    data: Buffer.from(
      'data: {"type":"message_start","message":{"usage":{"input_tokens":10}}}\n\n'
      + 'data: {"type":"message_delta","usage":{"output_tokens":5}}\n\n',
    ).toString('base64'),
  });
  await consumer.feedRecord({ kind: 'end', number: 4, exchangeId: 'u_1', ok: true, status: 200 });

  assert.equal(usages.length, 2);
  assert.equal(usages[0].source, 'seen');
  assert.equal(usages[0].input + usages[0].output, 15);
  assert.equal(limits.length, 1);
  assert.equal(limits[0].source, 'seen');
  assert.equal(limits[0].windows[0]?.usedPercent, 25);
});

test('missing bodyHooks or unattached hook transport refuses explicit hooks without downgrading rawStream path', async () => {
  const nexus = new Nexus({
    proxyStatus: { installed: true, enabled: true, running: true, capabilities: { rawStream: true, bodyHooks: false } },
  });
  assert.equal(nexus.path, 'seen');
  assert.throws(
    () => nexus.proxy.modify(() => {}),
    (err) => err instanceof ProxyNotAvailable && err.reason === 'unsupported_version',
  );
  assert.equal(nexus.path, 'seen', 'missing bodyHooks must NOT downgrade ordinary rawStream path to reported');

  // Even when bodyHooks is advertised, a connection without a live hook transport refuses inert hooks.
  nexus.setProxyStatus({ installed: true, enabled: true, running: true, capabilities: { rawStream: true, bodyHooks: true } });
  assert.throws(
    () => nexus.proxy.onRequest(() => {}),
    (err) => err instanceof ProxyNotAvailable && err.reason === 'unsupported_version',
    'must not accept inert hooks when no live hook transport is attached',
  );
  assert.equal(nexus.path, 'seen');

  // With an explicit live hookTransport wired, hooks register and execute via runProxyHooks.
  const registered = [];
  const hooked = new Nexus({
    proxyStatus: { installed: true, enabled: true, running: true, capabilities: { rawStream: true, bodyHooks: true } },
    hookTransport: (kind) => registered.push(kind),
  });
  const calls = [];
  hooked.proxy.onRequest((ctx) => {
    calls.push(`req:${ctx.path}`);
    return { ...ctx, tag: 'ok' };
  });
  hooked.proxy.modify((ctx) => {
    calls.push(`mod:${ctx.tag}`);
    return { ...ctx, modified: true };
  });
  assert.deepEqual(registered, ['request', 'modify']);
  const afterReq = await hooked.runProxyHooks('request', { path: '/v1/messages' });
  const afterMod = await hooked.runProxyHooks('modify', afterReq);
  assert.deepEqual(calls, ['req:/v1/messages', 'mod:ok']);
  assert.equal(afterMod.modified, true);
});
