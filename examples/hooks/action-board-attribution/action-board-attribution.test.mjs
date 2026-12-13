import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, readFileSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { HookRegistry } from '../../../sdk/javascript/src/hooks.mjs';
import {
  R1_BRANCH_NAMING_TEXT,
  appendEnvelopeToSpool,
  evaluateR1BranchNaming,
  normalizeBusInvocation,
  normalizeToolCallEvent,
  parseGitCommand,
  redactSecrets,
  registerActionBoardAttributionHook,
} from './action-board-attribution.mjs';

test('redactSecrets strips headers, tokens, CLI flags, env vars, query params, PEM, and caps at 240 chars', () => {
  const dirty =
    'curl -H "Authorization: Bearer supersecret123456" --token sk-proj-abc123456789 ' +
    'API_KEY=ghp_0123456789abcdef "https://api.example.com/run?token=xyz999&ok=1"';
  const clean = redactSecrets(dirty);
  assert.doesNotMatch(clean, /supersecret123456/);
  assert.doesNotMatch(clean, /sk-proj-abc123456789/);
  assert.doesNotMatch(clean, /ghp_0123456789abcdef/);
  assert.doesNotMatch(clean, /xyz999/);
  assert.match(clean, /\[REDACTED\]/);

  const pem = 'before -----BEGIN PRIVATE KEY-----\nMIIEvgIBADANBgkqh\n-----END PRIVATE KEY----- after';
  assert.equal(redactSecrets(pem), 'before [REDACTED_PEM] after');

  const longCmd = 'a'.repeat(400);
  assert.equal(redactSecrets(longCmd).length, 240);
});

test('parseGitCommand + R1 branch naming trigger on non-conforming branch only', () => {
  const wt = parseGitCommand('git worktree add -b my-random-branch /tmp/wt-1');
  assert.equal(wt.kind, 'git.worktree');
  assert.equal(wt.branch, 'my-random-branch');
  assert.equal(wt.worktree, '/tmp/wt-1');

  const r1Bad = evaluateR1BranchNaming('my-random-branch');
  assert.equal(r1Bad?.trigger, 'R1');
  assert.equal(r1Bad?.text, R1_BRANCH_NAMING_TEXT);

  const r1Good = evaluateR1BranchNaming('fix/t1234-short-slug-vega');
  assert.equal(r1Good, null);

  const { envelope, reminder } = normalizeToolCallEvent({
    agentId: 'vega',
    sessionId: 's_1',
    cwd: '/tmp/repo',
    exitCode: 0,
    durationMs: 42,
    payload: { command: 'git checkout -b bad-name' },
  });
  assert.equal(envelope.kind, 'git.branch');
  assert.equal(envelope.payload.branch, 'bad-name');
  assert.equal(reminder?.trigger, 'R1');
});

test('normalizeBusInvocation converts build-queue receipt and spools atomically, rejecting symlinks', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'ab-attr-test-'));
  try {
    const registry = new HookRegistry();
    const reg = registerActionBoardAttributionHook(registry, { spoolDir: dir });

    const invocation = {
      message: {
        from: 'build-queue',
        to: 'vega',
        body: JSON.stringify({
          schemaVersion: 1,
          jobId: '12fb938362dbfc466398d8ce8a22bb08',
          state: 'succeeded',
          backend: 'colab',
          tickets: ['T-1234'],
          result: {
            sourceSha: '108021b797c7de9a9a93e3ceee94141ea3c27d76',
            testTotals: { passed: 4, failed: 0 },
          },
        }),
      },
    };
    const res = await reg.callback(invocation);
    assert.equal(res.action, 'continue');
    assert.equal(res.metadata.actionBoardAttribution.observed, true);
    assert.equal(res.metadata.actionBoardAttribution.kind, 'build.run');

    const lines = readFileSync(join(dir, 'events.jsonl'), 'utf8').trim().split('\n');
    assert.equal(lines.length, 1);
    const parsed = JSON.parse(lines[0]);
    assert.equal(parsed.source, 'ext.build_queue');
    assert.equal(parsed.kind, 'build.run');
    assert.equal(parsed.payload.runId, '12fb938362dbfc466398d8ce8a22bb08');
    assert.deepEqual(parsed.payload.testTotals, { passed: 4, failed: 0 });

    // Symlink spool directory must be refused (fail-open returns false)
    const linkDir = join(dir, 'symlinked-spool');
    symlinkSync(dir, linkDir);
    assert.equal(appendEnvelopeToSpool(parsed, linkDir), false);

    // Non-build-queue message is ignored cleanly
    assert.equal(normalizeBusInvocation({ message: { from: 'trisha', body: 'hi' } }), null);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});
