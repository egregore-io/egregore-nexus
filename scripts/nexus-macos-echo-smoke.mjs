// Exercise the installed CLI with two headless, model-free bus clients.
import { execFile } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { isAbsolute } from 'node:path';
import { promisify } from 'node:util';

const execute = promisify(execFile);
const [nexus] = process.argv.slice(2);
const marker = `macos-echo-${randomUUID()}`;
const sender = 'ci-sender';
const echo = 'ci-echo';

function client(name) {
  const env = {
    ...process.env,
    NEXUS_NAME: name,
    NEXUS_AGENT: 'other',
    NEXUS_PROJECT: 'default',
    NEXUS_CLIENT_KEY: `ck_${randomUUID()}`,
    NEXUS_NO_AUTOSTART: '1',
  };
  return async (args, signal) => {
    const { stdout } = await execute(nexus, ['--json', ...args], {
      env, signal, timeout: 25_000, maxBuffer: 1024 * 1024,
    });
    return JSON.parse(stdout);
  };
}

function requireDm(batch, from, body) {
  const received = batch.dms?.filter((dm) => dm.from === from && dm.body === body && !dm.truncated);
  if (received?.length !== 1 || typeof received[0].id !== 'string') {
    throw new Error(`Expected one complete DM from ${from}`);
  }
  return received[0];
}

const sendAs = client(sender);
const echoAs = client(echo);
const listener = ['listen', '--once', '--timeout-ms', '15000'];
const cancellation = new AbortController();

try {
  const home = process.env.NEXUS_HOME;
  if (!nexus || !isAbsolute(nexus) || home !== process.env.HOME || !/^\/tmp\/nx-mac-[A-Za-z0-9]+$/.test(home ?? '')) {
    throw new Error('Echo smoke requires the isolated npm runtime home and installed CLI');
  }
  for (const [name, call] of [[sender, sendAs], [echo, echoAs]]) {
    await call(['register', '--name', name, '--kind', 'agent', '--agent', 'other']);
  }
  // Install the Echo listener first. The daemon retains the DM if delivery
  // races the subscription reaching the daemon.
  const [batch] = await Promise.all([
    echoAs(listener, cancellation.signal),
    sendAs(['dm', echo, '-m', marker], cancellation.signal),
  ]);
  const request = requireDm(batch, sender, marker);
  const response = `echo: ${request.body}`;
  await echoAs(['dm', sender, '-m', response]);
  const reply = requireDm(await sendAs(listener), echo, response);
  if (reply.id === request.id) throw new Error('Reply reused the request message ID');
  console.log(JSON.stringify({ harness: 'other', requestId: request.id, replyId: reply.id }));
} catch (error) {
  cancellation.abort();
  console.error(error.message);
  if (error.stderr) console.error(error.stderr.trim());
  process.exitCode = 1;
}
