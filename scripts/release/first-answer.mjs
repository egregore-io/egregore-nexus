// Runs only in the clean Ubuntu guest. Use the same prompt and stream as the
// release matrix so the stand-in cannot pass by logging its own response.
import { randomUUID } from 'node:crypto';
import { readFileSync, writeFileSync } from 'node:fs';
import { homedir } from 'node:os';
import { hubRpc, rpc, sleep, waitForSessionReply } from '../agent-matrix/rpc.mjs';

if (!['direct', 'standalone', 'systemd', 'supervised'].includes(readFileSync('/run/clean-guest', 'utf8'))) {
  throw new Error('Requires a disposable release guest');
}
const options = { nexusHome: homedir() + '/.nexus', timeoutMs: 15000 };
if (process.argv[2] === 'health') {
  const { result, error } = await hubRpc('health', {}, options);
  if (error) throw new Error(JSON.stringify(error));
  if (!result?.ready || !result.pid) throw new Error('hub health did not report a ready PID');
  process.exit(0);
}
if (process.argv[2] === 'ping') {
  const { result, error } = await rpc({ mode: 'query', method: 'members', params: {} }, options);
  if (error) throw new Error(JSON.stringify(error));
  if (!Array.isArray(result?.members ?? result)) throw new Error('invalid members response');
  process.exit(0);
}
const name = 'sample';
const deadline = Date.now() + 20000;
let member;
do {
  const { result, error } = await rpc({ mode: 'query', method: 'members', params: {} }, options);
  if (error) throw new Error(JSON.stringify(error));
  member = (result.members ?? result).find(m => m.name === name);
  if (member?.sessionId || process.argv[2] === 'again') break;
  await sleep(250);
} while (Date.now() < deadline);
const first = process.argv[2] === 'first';
if (first && !member?.sessionId) throw new Error('sample agent has no active session');
if (first) writeFileSync('first-agent', JSON.stringify({agentId: member.agentId, sessionId: member.sessionId}));
const { agentId, sessionId } = JSON.parse(readFileSync('first-agent', 'utf8'));
console.log('TARGET', Date.now(), process.argv[2], agentId, sessionId,
            member?.presence ?? 'absent', member?.sessionId ?? 'no-session');
if (member?.agentId && member.agentId !== agentId) throw new Error('agent identity changed after restart');
const text = randomUUID();
const reply = waitForSessionReply(sessionId, 'standin-ack:', text, options);
console.log('SEND', Date.now(), text);
const { error } = await rpc({
  mode: 'command', kind: 'harness.prompt', commandId: 'cmd_' + text,
  params: { name, agentId, expectedSessionId: sessionId, text, clientMessageId: 'msg_' + text },
}, options);
if (error) throw new Error(JSON.stringify(error));
const answer = await reply;
if (!answer.ok) {
  // A standalone daemon has no Gateway stream. Check the saved answer itself.
  const end = Date.now() + 15000;
  for (;;) {
    const history = await rpc({ mode: 'query', method: 'session.history',
      params: { agentId, sessionId, limitTurns: 5 } }, options);
    if (history.error && !history.error.message?.includes('recording_missing')) {
      throw new Error(JSON.stringify(history.error));
    }
    if (JSON.stringify(history.result ?? {}).includes('standin-ack:' + text)) break;
    if (Date.now() >= end) throw new Error(answer.error + '; no matching saved answer');
    await sleep(400);
  }
}
console.log('REPLY', process.argv[2], agentId, sessionId, text);
