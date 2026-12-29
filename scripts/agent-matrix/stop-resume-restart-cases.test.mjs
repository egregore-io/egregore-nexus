import test from 'node:test';
import assert from 'node:assert/strict';
import {
  cleanDiagnosticStderr,
  evaluateIncarnationTransition,
  evaluateTerminalAttachOutput,
  isPooledCodexAppServerArgv,
  parseRestartCliJson,
} from './stop-resume-restart-cases.mjs';

test('evaluateTerminalAttachOutput rejects silent timeout with zero output', () => {
  const res = evaluateTerminalAttachOutput({
    output: '',
    expectedTokens: ['tok_post_restart_123'],
    forbidClosed: true,
  });
  assert.equal(res.ok, false);
  assert.match(res.reason, /empty terminal output/i);
});

test('evaluateTerminalAttachOutput rejects whitespace-only output and daemon disconnect', () => {
  const ws = evaluateTerminalAttachOutput({
    output: '   \r\n  ',
    expectedTokens: ['tok_post_restart_123'],
    forbidClosed: true,
  });
  assert.equal(ws.ok, false);

  const closed = evaluateTerminalAttachOutput({
    output: '[attach] mux terminal s_1\nconnection closed by daemon\n',
    expectedTokens: ['tok_post_restart_123'],
    forbidClosed: true,
  });
  assert.equal(closed.ok, false);
  assert.match(closed.reason, /disconnected/i);
});

test('evaluateTerminalAttachOutput rejects output from old incarnation only', () => {
  const res = evaluateTerminalAttachOutput({
    output: '[standin-claude-headed] ready\ntok_old_incarnation\n',
    expectedTokens: ['tok_new_incarnation'],
    forbidClosed: true,
  });
  assert.equal(res.ok, false);
  assert.match(res.reason, /missing positive terminal output/i);
});

test('evaluateTerminalAttachOutput passes only when new incarnation token appears live', () => {
  const res = evaluateTerminalAttachOutput({
    output: '[attach] mux terminal s_1\nstandin-tui-ack:tok_new_incarnation\n',
    expectedTokens: ['tok_new_incarnation'],
    forbidClosed: true,
  });
  assert.equal(res.ok, true);
  assert.equal(res.matched, 'tok_new_incarnation');
});

test('evaluateIncarnationTransition rejects no-op restart with identical PIDs', () => {
  const res = evaluateIncarnationTransition({
    beforePids: [410],
    afterPids: [410],
    expectedCount: 1,
    elapsedMs: 120,
    maxMs: 5000,
  });
  assert.equal(res.ok, false);
  assert.match(res.reason, /survived/i);
});

test('evaluateIncarnationTransition rejects partial swap where old server PID stays alive', () => {
  const res = evaluateIncarnationTransition({
    beforePids: [100, 101],
    afterPids: [100, 102],
    expectedCount: 2,
    elapsedMs: 200,
    maxMs: 5000,
  });
  assert.equal(res.ok, false);
  assert.match(res.reason, /surviving=\[100\]/);
});

test('evaluateIncarnationTransition rejects duplicate or extra processes', () => {
  const dupSingle = evaluateIncarnationTransition({
    beforePids: [100],
    afterPids: [200, 201],
    expectedCount: 1,
    elapsedMs: 200,
    maxMs: 5000,
  });
  assert.equal(dupSingle.ok, false);
  assert.match(dupSingle.reason, /count mismatch/i);

  const dupPair = evaluateIncarnationTransition({
    beforePids: [100, 101],
    afterPids: [200, 201, 202],
    expectedCount: 2,
    elapsedMs: 200,
    maxMs: 5000,
  });
  assert.equal(dupPair.ok, false);
  assert.match(dupPair.reason, /count mismatch/i);
});

test('evaluateIncarnationTransition rejects slow restart exceeding 5s bound', () => {
  const res = evaluateIncarnationTransition({
    beforePids: [410],
    afterPids: [520],
    expectedCount: 1,
    elapsedMs: 5400,
    maxMs: 5000,
  });
  assert.equal(res.ok, false);
  assert.match(res.reason, /5000ms/);
});

test('evaluateIncarnationTransition passes full swap within 5s bound and explicit pooled server exception', () => {
  const fullSwap = evaluateIncarnationTransition({
    beforePids: [410, 415],
    afterPids: [521, 522],
    expectedCount: 2,
    elapsedMs: 850,
    maxMs: 5000,
  });
  assert.equal(fullSwap.ok, true);
  assert.deepEqual(fullSwap.newlySpawned, [521, 522]);

  const pooledCodex = evaluateIncarnationTransition({
    beforePids: [100, 101],
    afterPids: [100, 102],
    expectedCount: 2,
    elapsedMs: 400,
    maxMs: 5000,
    sharedServerPids: [100],
  });
  assert.equal(pooledCodex.ok, true);
  assert.deepEqual(pooledCodex.newlySpawned, [102]);
});

test('isPooledCodexAppServerArgv matches only app-server --listen with exact pooled URI and excludes --remote viewers', () => {
  const home = '/work/run/h';
  const uri = `unix://${home}/codex-app-server/codex.sock`;

  assert.equal(
    isPooledCodexAppServerArgv(['node', '/opt/matrix/standin-codex.mjs', 'app-server', '--listen', uri], home),
    true,
  );
  assert.equal(
    isPooledCodexAppServerArgv(['node', '/opt/matrix/standin-codex.mjs', 'app-server', `--listen=${uri}`], home),
    true,
  );
  // Viewers embed `codex-app-server` in the socket path; must NEVER classify as the pooled server.
  assert.equal(
    isPooledCodexAppServerArgv(['node', '/opt/matrix/standin-codex.mjs', '--remote', uri], home),
    false,
  );
  assert.equal(
    isPooledCodexAppServerArgv(['node', '/opt/matrix/standin-codex.mjs', 'resume', '--remote', uri], home),
    false,
  );
  assert.equal(
    isPooledCodexAppServerArgv(['node', '/opt/matrix/standin-codex.mjs', 'app-server', '--listen', 'unix:///other/h/codex-app-server/codex.sock'], home),
    false,
  );

  // When only server 100 is exempt (viewer 101 excluded), a stale viewer surviving restart fails.
  const staleViewer = evaluateIncarnationTransition({
    beforePids: [100, 101],
    afterPids: [102, 101],
    expectedCount: 2,
    elapsedMs: 400,
    maxMs: 5000,
    sharedServerPids: [100],
  });
  assert.equal(staleViewer.ok, false);
  assert.match(staleViewer.reason, /surviving=\[101\]/);
});

test('cleanDiagnosticStderr strips glibc weak-version loader noise while preserving real errors', () => {
  const noisy = [
    "/work/nexus-active/bin/nexus: /lib/x86_64-linux-gnu/libc.so.6: weak version `GLIBC_2.39' not found (required by /work/nexus-active/bin/nexus)",
    'Error: session has no persisted transcript to resume',
  ].join('\n');
  assert.equal(cleanDiagnosticStderr(noisy), 'Error: session has no persisted transcript to resume');
  assert.equal(cleanDiagnosticStderr(''), '');
});

test('parseRestartCliJson parses clean and prefixed JSON payloads from nexus restart --json', () => {
  assert.deepEqual(
    parseRestartCliJson('{"name":"demo","sessionId":"s_1","scheduled":true,"now":true}\n'),
    { name: 'demo', sessionId: 's_1', scheduled: true, now: true },
  );
  assert.deepEqual(
    parseRestartCliJson('notice line\n{"sessionId":"s_2","scheduled":false}\n'),
    { sessionId: 's_2', scheduled: false },
  );
  assert.equal(parseRestartCliJson('not json'), null);
});
