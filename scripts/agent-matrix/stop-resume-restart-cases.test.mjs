import test from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import {
  classifyPromptOutcome,
  cleanDiagnosticStderr,
  evaluateCase5MessageOutcome,
  evaluateIncarnationTransition,
  evaluateTerminalAttachOutput,
  isPooledCodexAppServerArgv,
  parseRestartCliJson,
  waitForRestartTeardownWindow,
} from './stop-resume-restart-cases.mjs';
import { assertSealedContainerRuntime } from './sealed-guard.mjs';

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

function validCase5Input(overrides = {}) {
  return {
    beforeOk: true,
    beforeCount: 1,
    restartOk: true,
    restartReason: '',
    sentWhileRestartInFlight: true,
    duringOutcome: 'accepted',
    duringReplyOk: true,
    duringCount: 1,
    stopOk: true,
    stopWaitTimedOut: false,
    durableStopped: true,
    stoppedOutcome: 'refused',
    stoppedErrorMessage: 'Message moved to dead-letter queue because the target runtime is offline',
    stoppedCount: 0,
    expectedStoppedPolicy: 'refused',
    resumeOk: true,
    afterOk: true,
    afterCount: 1,
    ...overrides,
  };
}

test('classifyPromptOutcome distinguishes transport errors, RPC refusals, and acceptances', () => {
  assert.equal(classifyPromptOutcome(null), 'transport_error');
  assert.equal(classifyPromptOutcome({ transportError: 'ECONNRESET' }), 'transport_error');
  assert.equal(classifyPromptOutcome({ error: { message: 'dead-letter' } }), 'refused');
  assert.equal(classifyPromptOutcome({ result: { ok: true } }), 'accepted');
});

test('evaluateCase5MessageOutcome passes consistent refused/0 and accepted/1 outcomes', () => {
  assert.equal(evaluateCase5MessageOutcome(validCase5Input()).ok, true);
  assert.equal(
    evaluateCase5MessageOutcome(
      validCase5Input({
        expectedStoppedPolicy: 'accepted',
        stoppedOutcome: 'accepted',
        stoppedErrorMessage: '',
        stoppedCount: 1,
      }),
    ).ok,
    true,
  );
});

test('evaluateCase5MessageOutcome rejects stop errors, stop timeouts, and non-stopped durable state', () => {
  const stopErr = evaluateCase5MessageOutcome(validCase5Input({ stopOk: false }));
  assert.equal(stopErr.ok, false);
  assert.match(stopErr.reason, /stop.*error/i);

  const stopTimeout = evaluateCase5MessageOutcome(validCase5Input({ stopWaitTimedOut: true }));
  assert.equal(stopTimeout.ok, false);
  assert.match(stopTimeout.reason, /timed out/i);

  const notDurable = evaluateCase5MessageOutcome(validCase5Input({ durableStopped: false }));
  assert.equal(notDurable.ok, false);
  assert.match(notDurable.reason, /durable/i);
});

test('evaluateCase5MessageOutcome rejects missed in-flight restart window and transport errors', () => {
  const missedWindow = evaluateCase5MessageOutcome(validCase5Input({ sentWhileRestartInFlight: false }));
  assert.equal(missedWindow.ok, false);
  assert.match(missedWindow.reason, /in flight/i);

  const duringTransport = evaluateCase5MessageOutcome(validCase5Input({ duringOutcome: 'transport_error' }));
  assert.equal(duringTransport.ok, false);
  assert.match(duringTransport.reason, /transport error/i);

  const stoppedTransport = evaluateCase5MessageOutcome(
    validCase5Input({ stoppedOutcome: 'transport_error', stoppedErrorMessage: 'EPIPE', stoppedCount: 0 }),
  );
  assert.equal(stoppedTransport.ok, false);
  assert.match(stoppedTransport.reason, /transport error/i);
});

test('evaluateCase5MessageOutcome rejects accepted-but-lost, refused-but-delivered, and doubled deliveries', () => {
  const acceptedButLost = evaluateCase5MessageOutcome(
    validCase5Input({
      expectedStoppedPolicy: 'accepted',
      stoppedOutcome: 'accepted',
      stoppedErrorMessage: '',
      stoppedCount: 0,
    }),
  );
  assert.equal(acceptedButLost.ok, false);
  assert.match(acceptedButLost.reason, /accepted but lost/i);

  const acceptedUnderRefusedPolicy = evaluateCase5MessageOutcome(
    validCase5Input({
      expectedStoppedPolicy: 'refused',
      stoppedOutcome: 'accepted',
      stoppedErrorMessage: '',
      stoppedCount: 0,
    }),
  );
  assert.equal(acceptedUnderRefusedPolicy.ok, false);
  assert.match(acceptedUnderRefusedPolicy.reason, /expected refusal/i);

  const refusedButDelivered = evaluateCase5MessageOutcome(
    validCase5Input({ stoppedOutcome: 'refused', stoppedCount: 1 }),
  );
  assert.equal(refusedButDelivered.ok, false);
  assert.match(refusedButDelivered.reason, /refused but still delivered/i);

  const doubledDuring = evaluateCase5MessageOutcome(validCase5Input({ duringCount: 2 }));
  assert.equal(doubledDuring.ok, false);

  const doubledStopped = evaluateCase5MessageOutcome(
    validCase5Input({
      expectedStoppedPolicy: 'accepted',
      stoppedOutcome: 'accepted',
      stoppedErrorMessage: '',
      stoppedCount: 2,
    }),
  );
  assert.equal(doubledStopped.ok, false);
  assert.match(doubledStopped.reason, /delivered 2 times/i);
});

test('waitForRestartTeardownWindow fails on deadline when old PID stays alive past timeout', async () => {
  let clock = 0;
  let sentCount = 0;
  const res = await waitForRestartTeardownWindow({
    nonSharedOldPids: [77],
    isRestartSettled: () => false,
    // PID 77 stays alive past the 6000ms deadline and only exits later at 7000ms.
    isPidAlive: (pid) => pid === 77 && clock < 7_000,
    timeoutMs: 6_000,
    pollMs: 500,
    nowFn: () => clock,
    sleepFn: async (ms) => {
      clock += ms;
    },
  });
  assert.equal(res.observedExit, false);
  assert.match(res.reason, /timed out after 6000ms/i);
  if (res.observedExit) sentCount += 1;
  assert.equal(sentCount, 0);

  const gate = evaluateCase5MessageOutcome(
    validCase5Input({
      sentWhileRestartInFlight: res.observedExit,
      teardownSyncReason: res.reason,
    }),
  );
  assert.equal(gate.ok, false);
  assert.match(gate.reason, /timed out after 6000ms/i);
});

test('waitForRestartTeardownWindow rejects settled restart and empty PID list, and passes on observed exit while pending', async () => {
  let clock = 0;
  const settled = await waitForRestartTeardownWindow({
    nonSharedOldPids: [77],
    isRestartSettled: () => clock >= 100,
    isPidAlive: () => true,
    timeoutMs: 6_000,
    pollMs: 50,
    nowFn: () => clock,
    sleepFn: async (ms) => {
      clock += ms;
    },
  });
  assert.equal(settled.observedExit, false);
  assert.match(settled.reason, /settled/i);

  const noPids = await waitForRestartTeardownWindow({
    nonSharedOldPids: [],
    isRestartSettled: () => false,
    isPidAlive: () => false,
  });
  assert.equal(noPids.observedExit, false);
  assert.match(noPids.reason, /no non-shared old/i);

  let okClock = 0;
  const observed = await waitForRestartTeardownWindow({
    nonSharedOldPids: [77],
    isRestartSettled: () => false,
    isPidAlive: (pid) => pid === 77 && okClock < 150,
    timeoutMs: 6_000,
    pollMs: 50,
    nowFn: () => okClock,
    sleepFn: async (ms) => {
      okClock += ms;
    },
  });
  assert.equal(observed.observedExit, true);
  assert.deepEqual(observed.exitedPids, [77]);
});

test('assertSealedContainerRuntime refuses non-container hosts, existing ~/.nexus, escaped NEXUS_HOME, and active nexus-daemon.service', () => {
  const containerFs = (extra = {}) => (p) => Boolean(p === '/.dockerenv' || extra[p]);
  const inactiveSystemd = () => ({ status: 3, stdout: 'inactive\n' });
  const activeSystemd = () => ({ status: 0, stdout: 'active\n' });

  // 1. Non-container host is refused immediately.
  const nonContainer = assertSealedContainerRuntime({
    env: { HOME: '/work', NEXUS_HOME: '/work/h' },
    nexusHome: '/work/h',
    existsSync: () => false,
    readFileSync: () => '0::/\n',
    homedirFn: () => '/work',
    userInfoFn: () => ({ homedir: '/work' }),
    runSync: inactiveSystemd,
  });
  assert.equal(nonContainer.ok, false);
  assert.match(nonContainer.reason, /throwaway container/i);

  // 2. Existing ~/.nexus directory is refused even inside a container.
  const realHomeNexus = assertSealedContainerRuntime({
    env: { HOME: '/home/operator', NEXUS_HOME: '/work/h' },
    nexusHome: '/work/h',
    existsSync: containerFs({ '/home/operator/.nexus': true }),
    readFileSync: () => '',
    homedirFn: () => '/home/operator',
    userInfoFn: () => ({ homedir: '/home/operator' }),
    runSync: inactiveSystemd,
  });
  assert.equal(realHomeNexus.ok, false);
  assert.match(realHomeNexus.reason, /real ~\/\.nexus/i);

  // 3. Inherited NEXUS_HOME outside /work/ is refused.
  const escapedHome = assertSealedContainerRuntime({
    env: { HOME: '/work', NEXUS_HOME: '/tmp/other-nexus' },
    existsSync: containerFs(),
    readFileSync: () => '',
    homedirFn: () => '/work',
    userInfoFn: () => ({ homedir: '/work' }),
    runSync: inactiveSystemd,
  });
  assert.equal(escapedHome.ok, false);
  assert.match(escapedHome.reason, /strictly inside \/work\//i);

  // 4. Active nexus-daemon.service is refused.
  const activeSvc = assertSealedContainerRuntime({
    env: { HOME: '/work', NEXUS_HOME: '/work/h' },
    nexusHome: '/work/h',
    existsSync: containerFs(),
    readFileSync: () => '',
    homedirFn: () => '/work',
    userInfoFn: () => ({ homedir: '/work' }),
    runSync: activeSystemd,
  });
  assert.equal(activeSvc.ok, false);
  assert.match(activeSvc.reason, /nexus-daemon\.service/i);

  // 5. Clean sealed container passes.
  const clean = assertSealedContainerRuntime({
    env: { HOME: '/work', NEXUS_HOME: '/work/h' },
    nexusHome: '/work/h',
    existsSync: containerFs(),
    readFileSync: () => '',
    homedirFn: () => '/work',
    userInfoFn: () => ({ homedir: '/work' }),
    runSync: inactiveSystemd,
  });
  assert.equal(clean.ok, true);
  assert.equal(clean.nexusHome, '/work/h');
});

test('interactive PTY shell exits with the command status immediately when attach returns', () => {
  const ok = spawnSync('script', ['-q', '-e', '-c', 'bash -i', '/dev/null'], {
    input: "sh -c 'echo tok_early; exit 0'; exit $?\n",
    encoding: 'utf8',
    timeout: 3000,
  });
  assert.equal(ok.status, 0);
  assert.match(`${ok.stdout}\n${ok.stderr}`, /tok_early/);

  const failed = spawnSync('script', ['-q', '-e', '-c', 'bash -i', '/dev/null'], {
    input: "sh -c 'exit 7'; exit $?\n",
    encoding: 'utf8',
    timeout: 3000,
  });
  assert.equal(failed.status, 7);
});
