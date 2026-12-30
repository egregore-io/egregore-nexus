import { test } from 'node:test';
import assert from 'node:assert/strict';
import { Nexus, UnsupportedStopError } from '../src/proxy/listen.mjs';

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
