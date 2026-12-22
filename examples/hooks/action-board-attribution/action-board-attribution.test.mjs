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

  const r1Good = evaluateR1BranchNaming('fix/t42-short-slug-vector');
  assert.equal(r1Good, null);

  const { envelope, reminder } = normalizeToolCallEvent({
    agentId: 'vector',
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
        to: 'vector',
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
    assert.equal(normalizeBusInvocation({ message: { from: 'triage', body: 'hi' } }), null);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('entry.mjs handles Gateway tool_calls invocations for git commit, worktree, file write, and ignores reads', async () => {
  const { spawnSync } = await import('node:child_process');
  const { fileURLToPath } = await import('node:url');
  const { dirname } = await import('node:path');
  const dir = mkdtempSync(join(tmpdir(), 'nexus-attr-tc-'));
  const entryPath = join(dirname(fileURLToPath(import.meta.url)), 'entry.mjs');
  try {
    const runEntry = (payload) => {
      const r = spawnSync(process.execPath, [entryPath], {
        input: JSON.stringify(payload),
        env: { ...process.env, LENS_ATTRIBUTION_SPOOL_DIR: dir },
        encoding: 'utf8',
      });
      assert.equal(r.status, 0, r.stderr);
      return JSON.parse(r.stdout);
    };

    // 1. Git commit via Bash
    const r1 = runEntry({
      event: 'tool_calls',
      agentName: 'vector',
      sessionId: 's_1',
      harness: 'claude',
      cwd: '/repo',
      toolCallId: 'tc_commit',
      tool: 'Bash',
      exitCode: 0,
      durationMs: 120,
      input: { command: 'git commit -m "T-1202 fix" --token=sk-secret12345678' },
      output: { summary: '[feat/t1202-x-vector abc1234] T-1202 fix' },
    });
    assert.equal(r1.metadata.actionBoardAttribution.observed, true);
    assert.equal(r1.metadata.actionBoardAttribution.kind, 'git.commit');

    // 2. File write in internal-docs
    const r2 = runEntry({
      event: 'tool_calls',
      agentName: 'vector',
      sessionId: 's_1',
      harness: 'agy',
      cwd: '/repo',
      toolCallId: 'tc_write',
      tool: 'write_file',
      exitCode: 0,
      input: { path: '/repo/internal-docs/t1202-plan.md' },
      output: { summary: 'Created file' },
    });
    assert.equal(r2.metadata.actionBoardAttribution.observed, true);
    assert.equal(r2.metadata.actionBoardAttribution.kind, 'file.write');

    // 3. Read-only tool is ignored (not spooled)
    const r3 = runEntry({
      event: 'tool_calls',
      agentName: 'vector',
      sessionId: 's_1',
      harness: 'agy',
      cwd: '/repo',
      toolCallId: 'tc_read',
      tool: 'read_file',
      exitCode: 0,
      input: { path: '/repo/README.md' },
      output: { summary: 'ok' },
    });
    assert.equal(r3.metadata.actionBoardAttribution.observed, false);

    const lines = readFileSync(join(dir, 'events.jsonl'), 'utf8').trim().split('\n');
    assert.equal(lines.length, 2);
    const firstEvent = JSON.parse(lines[0]);
    assert.equal(firstEvent.kind, 'git.commit');
    assert.equal(firstEvent.payload.commitSha, 'abc1234');
    assert.ok(!firstEvent.payload.command.includes('sk-secret'));
    const secondEvent = JSON.parse(lines[1]);
    assert.equal(secondEvent.kind, 'file.write');
    assert.equal(secondEvent.payload.path, '/repo/internal-docs/t1202-plan.md');
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});
