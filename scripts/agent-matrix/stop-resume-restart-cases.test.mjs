import test from 'node:test';
import assert from 'node:assert/strict';
import {
  evaluateIncarnationTransition,
  evaluateTerminalAttachOutput,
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
    elapsedMs: 120,
    maxMs: 5000,
  });
  assert.equal(res.ok, false);
  assert.match(res.reason, /no-op/i);
});

test('evaluateIncarnationTransition rejects slow restart exceeding 5s bound', () => {
  const res = evaluateIncarnationTransition({
    beforePids: [410],
    afterPids: [520],
    elapsedMs: 5400,
    maxMs: 5000,
  });
  assert.equal(res.ok, false);
  assert.match(res.reason, /5000ms/);
});

test('evaluateIncarnationTransition passes swapped incarnation within 5s bound', () => {
  const res = evaluateIncarnationTransition({
    beforePids: [410, 415],
    afterPids: [410, 522],
    elapsedMs: 850,
    maxMs: 5000,
  });
  assert.equal(res.ok, true);
  assert.deepEqual(res.newlySpawned, [522]);
});
