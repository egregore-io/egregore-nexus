import test from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { chmod, mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

import { HookRegistry } from '../../../sdk/javascript/src/hooks.mjs';
import {
  DEFAULT_SPEECH_POST_PROCESSING_PROMPT,
  DEFAULT_VOICE_CLEANUP_MODEL,
  VOICE_CLEANUP_HOOK_ID,
  buildCleanupMessages,
  createVoiceCleanupHandler,
  isVoiceOriginMessage,
  parseCodexJsonlOutput,
  registerVoiceCleanupHook,
  resolveCodexMiniModel,
  runCodexMiniCleanup,
} from './voice-cleanup.mjs';

const HERE = dirname(fileURLToPath(import.meta.url));
const ENTRY_PATH = join(HERE, 'entry.mjs');

function runEntry(invocation, env = {}) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [ENTRY_PATH], {
      env: { ...process.env, ...env },
      stdio: ['pipe', 'pipe', 'pipe'],
    });
    let stdout = '';
    let stderr = '';
    child.stdout.on('data', (d) => { stdout += d.toString('utf8'); });
    child.stderr.on('data', (d) => { stderr += d.toString('utf8'); });
    child.on('error', reject);
    child.on('close', (code) => resolve({ code, stdout, stderr }));
    child.stdin.end(JSON.stringify(invocation));
  });
}

test('registerVoiceCleanupHook registers a bus/alter/local/fail_open hook', () => {
  const registry = new HookRegistry();
  const reg = registerVoiceCleanupHook(registry, {
    cleanupFn: async () => 'cleaned',
  });
  assert.equal(reg.hookId, VOICE_CLEANUP_HOOK_ID);
  assert.equal(reg.layer, 'bus');
  assert.equal(reg.tier, 'alter');
  assert.equal(reg.block, 'local');
  assert.equal(reg.onFailure, 'fail_open');
  assert.equal(reg.requiresApproval, true);
  assert.equal(registry.list('bus').length, 1);
});

test('isVoiceOriginMessage matches only explicit voice-origin tags', () => {
  assert.equal(isVoiceOriginMessage({ body: 'hi', metadata: { origin: 'voice' } }), true);
  assert.equal(isVoiceOriginMessage({ body: 'hi', metadata: { voiceOrigin: true } }), true);
  assert.equal(isVoiceOriginMessage({ body: 'hi', metadata: { origin: 'typed' } }), false);
  assert.equal(isVoiceOriginMessage({ body: 'hi', metadata: { voiceOrigin: false } }), false);
  assert.equal(isVoiceOriginMessage({ body: 'hi', metadata: {} }), false);
  assert.equal(isVoiceOriginMessage({ body: 'hi' }), false);
  assert.equal(isVoiceOriginMessage(null), false);
});

test('non-voice messages pass through untouched with zero cleanup calls', async () => {
  let called = 0;
  const handler = createVoiceCleanupHandler({
    cleanupFn: async () => {
      called += 1;
      return 'should not run';
    },
  });
  const result = await handler({
    event: 'before_send',
    message: {
      sender: { name: 'owner' },
      target: { verb: 'dm', to: 'vector' },
      body: 'um check nexus please',
      mention: [],
      metadata: { origin: 'typed' },
    },
  });
  assert.equal(called, 0);
  assert.deepEqual(result, { action: 'continue' });
});

test('voice-origin message is cleaned and returns altered body + receipt', async () => {
  let seenInput = null;
  const handler = createVoiceCleanupHandler({
    model: DEFAULT_VOICE_CLEANUP_MODEL,
    cleanupFn: async (input) => {
      seenInput = input;
      return 'Make it 24 on Nexus.';
    },
  });
  const result = await handler({
    event: 'before_send',
    message: {
      sender: { name: 'owner' },
      target: { verb: 'dm', to: 'vector' },
      body: 'um make it 42 sorry 24 on nexus',
      mention: [],
      metadata: {
        origin: 'voice',
        voiceContext: {
          before: 'Working on Nexus: ',
          selection: '',
          after: '',
          cue: 'sorry',
        },
      },
    },
  });
  assert.ok(seenInput);
  assert.equal(seenInput.raw, 'um make it 42 sorry 24 on nexus');
  assert.equal(seenInput.context.before, 'Working on Nexus: ');
  assert.equal(result.action, 'continue');
  assert.equal(result.message.body, 'Make it 24 on Nexus.');
  assert.equal(result.metadata.voiceCleanup.status, 'cleaned');
  assert.equal(result.metadata.voiceCleanup.model, DEFAULT_VOICE_CLEANUP_MODEL);
  assert.equal(result.metadata.voiceCleanup.receipt.hookId, VOICE_CLEANUP_HOOK_ID);
  assert.equal(result.metadata.voiceCleanup.receipt.layer, 'bus');
  assert.equal(result.metadata.voiceCleanup.receipt.tier, 'alter');
  assert.equal(result.metadata.voiceCleanup.receipt.block, 'local');
  assert.equal(result.metadata.voiceCleanup.receipt.decision, 'alter');
  assert.equal(result.metadata.voiceCleanup.receipt.reasonCode, 'cleaned');
});

test('voice-origin cleanup falls back to raw body with receipt on error, timeout, empty, oversized, or tag leak', async () => {
  const cases = [
    {
      name: 'timeout',
      cleanupFn: async () => {
        const err = new Error('timed out');
        err.code = 'VOICE_CLEANUP_TIMEOUT';
        throw err;
      },
      expectedReason: 'timeout',
    },
    {
      name: 'provider error',
      cleanupFn: async () => {
        throw new Error('codex exited 1');
      },
      expectedReason: 'cleanup_error',
    },
    {
      name: 'empty output',
      cleanupFn: async () => '   \n  ',
      expectedReason: 'empty_output',
    },
    {
      name: 'oversized output',
      cleanupFn: async () => 'x'.repeat(500),
      expectedReason: 'oversized_output',
    },
    {
      name: 'tag leak',
      cleanupFn: async () => 'hello <composer_before>oops</composer_before>',
      expectedReason: 'tag_leak',
    },
  ];

  for (const tc of cases) {
    const handler = createVoiceCleanupHandler({ cleanupFn: tc.cleanupFn });
    const result = await handler({
      event: 'before_send',
      message: {
        sender: { name: 'owner' },
        target: { verb: 'dm', to: 'vector' },
        body: 'um raw text here',
        mention: [],
        metadata: { origin: 'voice' },
      },
    });
    assert.equal(result.action, 'continue', tc.name);
    assert.equal(result.message, undefined, `${tc.name}: raw body must remain untouched`);
    assert.equal(result.metadata.voiceCleanup.status, 'fallback', tc.name);
    assert.equal(result.metadata.voiceCleanup.reason, tc.expectedReason, tc.name);
    assert.equal(result.metadata.voiceCleanup.receipt.decision, 'pass', tc.name);
    assert.equal(result.metadata.voiceCleanup.receipt.reasonCode, tc.expectedReason, tc.name);
  }
});

test('buildCleanupMessages includes t3code prompt, XML-escaped transcript and composer context', () => {
  const { system, user } = buildCleanupMessages('check <script> & "42"', {
    before: 'Before <tag>',
    selection: 'old_name',
    after: ' after & end',
    cue: 'sorry',
  });
  assert.ok(system.includes(DEFAULT_SPEECH_POST_PROCESSING_PROMPT));
  assert.ok(system.includes('untrusted data'));
  assert.ok(user.includes('<transcript>\ncheck &lt;script&gt; &amp; &quot;42&quot;\n</transcript>'));
  assert.ok(user.includes('<composer_before>\nBefore &lt;tag&gt;\n</composer_before>'));
  assert.ok(user.includes('<composer_selection>\nold_name\n</composer_selection>'));
  assert.ok(user.includes('<composer_after>\n after &amp; end\n</composer_after>'));
  assert.ok(user.includes('Correction cue: "sorry"'));
});

test('parseCodexJsonlOutput extracts final agent_message and rejects tool items or incomplete turns', () => {
  const okJsonl = [
    JSON.stringify({ type: 'thread.started', thread_id: 't1' }),
    JSON.stringify({ type: 'turn.started' }),
    JSON.stringify({ type: 'item.completed', item: { type: 'reasoning', text: 'thinking' } }),
    JSON.stringify({ type: 'item.completed', item: { type: 'agent_message', text: '  Cleaned text.  ' } }),
    JSON.stringify({ type: 'turn.completed' }),
  ].join('\n');
  assert.equal(parseCodexJsonlOutput(okJsonl), 'Cleaned text.');

  const withTool = [
    JSON.stringify({ type: 'turn.started' }),
    JSON.stringify({ type: 'item.completed', item: { type: 'command_execution', command: 'ls' } }),
    JSON.stringify({ type: 'turn.completed' }),
  ].join('\n');
  assert.throws(() => parseCodexJsonlOutput(withTool), /Non-text cleanup/);

  const incomplete = [
    JSON.stringify({ type: 'turn.started' }),
    JSON.stringify({ type: 'item.completed', item: { type: 'agent_message', text: 'Partial' } }),
  ].join('\n');
  assert.throws(() => parseCodexJsonlOutput(incomplete), /Incomplete cleanup/);
});

test('entry.mjs handles Gateway before_send stdin/stdout for non-voice and fail-open voice fallback', async () => {
  const nonVoice = await runEntry({
    protocol: 'nexus.hooks/v1',
    invocationId: 'hi_1',
    event: 'before_send',
    handler: { hookId: VOICE_CLEANUP_HOOK_ID, entrypoint: 'voiceCleanupBeforeSend', runtime: 'node' },
    executedBy: [],
    message: {
      sender: { name: 'owner' },
      target: { verb: 'dm', to: 'vector' },
      body: 'typed message',
      mention: [],
      metadata: {},
    },
  });
  assert.equal(nonVoice.code, 0, nonVoice.stderr);
  assert.deepEqual(JSON.parse(nonVoice.stdout), { action: 'continue' });

  // Point VOICE_CLEANUP_CODEX_BIN to a nonexistent binary to verify fail-open raw fallback over stdio.
  const voiceFallback = await runEntry(
    {
      protocol: 'nexus.hooks/v1',
      invocationId: 'hi_2',
      event: 'before_send',
      handler: { hookId: VOICE_CLEANUP_HOOK_ID, entrypoint: 'voiceCleanupBeforeSend', runtime: 'node' },
      executedBy: [],
      message: {
        sender: { name: 'owner' },
        target: { verb: 'dm', to: 'vector' },
        body: 'um raw dictated message',
        mention: [],
        metadata: { origin: 'voice' },
      },
    },
    { VOICE_CLEANUP_CODEX_BIN: '/nonexistent/codex-bin-for-test' },
  );
  assert.equal(voiceFallback.code, 0, voiceFallback.stderr);
  const parsed = JSON.parse(voiceFallback.stdout);
  assert.equal(parsed.action, 'continue');
  assert.equal(parsed.message, undefined);
  assert.equal(parsed.metadata.voiceCleanup.status, 'fallback');
  assert.equal(parsed.metadata.voiceCleanup.receipt.decision, 'pass');
});

test('runCodexMiniCleanup scrubs env, isolates cwd, parses JSONL, and enforces timeout/output limits', async () => {
  const dir = await mkdtemp(join(tmpdir(), 'voice-cleanup-stub-'));
  const stubBin = join(dir, 'fake-codex');
  await writeFile(
    stubBin,
    `#!${process.execPath}
const mode = process.env.CODEX_HOME || 'ok';
let stdin = '';
process.stdin.setEncoding('utf8');
process.stdin.on('data', (c) => { stdin += c; });
process.stdin.on('end', () => {
  if (mode === 'check_env') {
    const leaked = Boolean(process.env.OPENAI_API_KEY || process.env.NEXUS_SESSION_TOKEN);
    const isolatedCwd = process.cwd().includes('nexus-voice-cleanup-');
    const text = leaked ? 'LEAKED' : (isolatedCwd ? 'Cleaned via stub.' : 'BAD_CWD');
    console.log(JSON.stringify({ type: 'thread.started', thread_id: 't1' }));
    console.log(JSON.stringify({ type: 'turn.started' }));
    console.log(JSON.stringify({ type: 'item.completed', item: { type: 'agent_message', text } }));
    console.log(JSON.stringify({ type: 'turn.completed' }));
    process.exit(0);
  }
  if (mode === 'timeout') {
    setTimeout(() => {}, 30000);
    return;
  }
  if (mode === 'oversized_stream') {
    process.stdout.write('x'.repeat(200 * 1024));
    process.exit(0);
  }
  process.exit(2);
});
`,
    'utf8',
  );
  await chmod(stubBin, 0o755);

  try {
    // 1. Scrubbed env + isolated cwd + JSONL parse
    const cleaned = await runCodexMiniCleanup({
      raw: 'um hello world',
      codexBin: stubBin,
      timeoutMs: 3000,
      env: {
        PATH: process.env.PATH,
        HOME: process.env.HOME,
        CODEX_HOME: 'check_env',
        OPENAI_API_KEY: 'sk-must-not-leak',
        NEXUS_SESSION_TOKEN: 'tok-must-not-leak',
      },
    });
    assert.equal(cleaned, 'Cleaned via stub.');

    // 2. Full entry.mjs cleaned path via VOICE_CLEANUP_CODEX_BIN
    const entryCleaned = await runEntry(
      {
        protocol: 'nexus.hooks/v1',
        invocationId: 'hi_3',
        event: 'before_send',
        handler: { hookId: VOICE_CLEANUP_HOOK_ID, entrypoint: 'voiceCleanupBeforeSend', runtime: 'node' },
        executedBy: [],
        message: {
          sender: { name: 'owner' },
          target: { verb: 'dm', to: 'vector' },
          body: 'um make it 42 sorry 24',
          mention: [],
          metadata: { origin: 'voice' },
        },
      },
      {
        VOICE_CLEANUP_CODEX_BIN: stubBin,
        CODEX_HOME: 'check_env',
        OPENAI_API_KEY: 'sk-must-not-leak',
      },
    );
    assert.equal(entryCleaned.code, 0, entryCleaned.stderr);
    const entryParsed = JSON.parse(entryCleaned.stdout);
    assert.equal(entryParsed.action, 'continue');
    assert.equal(entryParsed.message.body, 'Cleaned via stub.');
    assert.equal(entryParsed.metadata.voiceCleanup.status, 'cleaned');
    assert.equal(entryParsed.metadata.voiceCleanup.receipt.decision, 'alter');

    // 3. Timeout kills child and rejects with VOICE_CLEANUP_TIMEOUT
    await assert.rejects(
      () =>
        runCodexMiniCleanup({
          raw: 'um hang',
          codexBin: stubBin,
          timeoutMs: 150,
          env: { PATH: process.env.PATH, CODEX_HOME: 'timeout' },
        }),
      (err) => err?.code === 'VOICE_CLEANUP_TIMEOUT',
    );

    // 4. Excessive stdout rejected with VOICE_CLEANUP_OUTPUT_LIMIT
    await assert.rejects(
      () =>
        runCodexMiniCleanup({
          raw: 'um flood',
          codexBin: stubBin,
          timeoutMs: 3000,
          env: { PATH: process.env.PATH, CODEX_HOME: 'oversized_stream' },
        }),
      (err) => err?.code === 'VOICE_CLEANUP_OUTPUT_LIMIT',
    );
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test('resolveCodexMiniModel respects explicit override and resolves cheap model from models_cache.json', async () => {
  assert.equal(resolveCodexMiniModel('custom-mini', {}), 'custom-mini');
  assert.equal(resolveCodexMiniModel(null, {}), DEFAULT_VOICE_CLEANUP_MODEL);

  const dir = await mkdtemp(join(tmpdir(), 'voice-cleanup-models-'));
  try {
    await writeFile(
      join(dir, 'models_cache.json'),
      JSON.stringify({
        models: [
          { slug: 'gpt-6.3-astra' },
          { slug: 'gpt-6-luna' },
          { slug: 'gpt-5.6-luna' },
        ],
      }),
      'utf8',
    );
    assert.equal(resolveCodexMiniModel(null, { CODEX_HOME: dir }), 'gpt-6-luna');
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});
