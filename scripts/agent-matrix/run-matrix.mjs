#!/usr/bin/env node
// Full agent lifecycle matrix verifier (runs inside a sealed --network none container).
// Covers headless & headed agents across agy, claude, codex, opencode;
// actions: new, stop, resume, restart, comeback, install-over-running, switch-account;
// conditions: healthy, silent-tool-server, dying-tool-server, max-instructions, power-cut, slow-load.

import { spawn, spawnSync } from 'node:child_process';
import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import {
  rpc,
  rpcInOperatorPtyAsync,
  runCmdInOperatorPty,
  hubRpc,
  gatewayFetch,
  sleep,
  queryStructuredLogs,
  waitForSessionReply,
  listAgentSessions,
} from './rpc.mjs';
import { runBridgeChatNoGateway, runBridgeChatWithGateway } from './bridge-cases.mjs';
import {
  runBridgeTurnEdgesNoGateway,
  runBridgeTurnEdgesWithGateway,
  runHeadedStopAllHarnesses,
} from './turn-edge-cases.mjs';
import {
  runBridgeNextFeaturesNoGateway,
  runBridgeNextFeaturesWithGateway,
} from './bridge-feature-cases.mjs';
import {
  runLifecycleCase1Stop,
  runLifecycleCase2Resume,
  runLifecycleCase3Restart,
  runLifecycleCase4Soak20,
  runLifecycleCase5Messages,
  runLifecycleCase6DaemonRestart,
  runLifecycleCase8OpenTerminalReconnect,
  runLifecycleCase8RefusalAndTerminal,
  runLifecycleCase9GatewayOffEnforced,
} from './stop-resume-restart-cases.mjs';
import { assertSealedContainerRuntime } from './sealed-guard.mjs';

const NEXUS_HOME = process.env.NEXUS_HOME || '/work/h';
const NEXUS_STAGE_RO = process.env.NEXUS_STAGE || '/opt/nexus';
const NEXUS_BASELINE_STAGE_RO = process.env.NEXUS_BASELINE_STAGE || NEXUS_STAGE_RO;
const NEXUS_LINK = '/work/nexus-active';
const WORK_CWD = '/work/agent-cwd';
const STANDIN_BIN_DIR = '/work/standin-bin';
const STANDIN_JOURNAL = '/work/standin-journal.jsonl';
const SCRIPT_DIR = path.dirname(new URL(import.meta.url).pathname);

const FAST_START_LIMIT_MS = 5_000;
const MAX_INSTRUCTIONS_BYTES = 64 * 1024;

const HARNESS_SPECS = [
  { id: 'agy', accountHarness: 'antigravity', headless: true, headed: true },
  { id: 'claude', accountHarness: 'claude', headless: true, headed: true },
  { id: 'codex', accountHarness: 'codex', headless: true, headed: true },
  { id: 'opencode', accountHarness: 'opencode', headless: true, headed: true },
];

const argv = process.argv.slice(2);
let filter = '';
let lensPkgPath = '';
let includeNextFeatures = false;
for (let i = 0; i < argv.length; i++) {
  if (argv[i] === '--filter') {
    filter = argv[++i] || '';
  } else if (argv[i] === '--lens-pkg') {
    lensPkgPath = argv[++i] || '';
  } else if (argv[i] === '--include-next') {
    includeNextFeatures = true;
  }
}

const results = [];
let hubProc = null;
let gatewayProc = null;

function nexusBin() {
  return `${NEXUS_LINK}/bin/nexus`;
}

function hubBin() {
  return `${NEXUS_LINK}/bin/nexus-mcp-hub`;
}

function accountsBin() {
  return `${NEXUS_LINK}/plugins/accounts/bin/nexus-accounts`;
}

function pointActiveStage(stageDir = NEXUS_STAGE_RO) {
  try {
    fs.unlinkSync(NEXUS_LINK);
  } catch {}
  fs.symlinkSync(stageDir, NEXUS_LINK);
}

function runCmd(cmd, args, opts = {}) {
  const started = Date.now();
  const res = spawnSync(cmd, args, {
    encoding: 'utf8',
    timeout: opts.timeoutMs ?? 90_000,
    env: { ...process.env, ...(opts.env || {}) },
    cwd: opts.cwd || '/work',
  });
  return {
    status: res.status ?? (res.signal ? 128 : 1),
    signal: res.signal,
    stdout: res.stdout || '',
    stderr: res.stderr || '',
    elapsedMs: Date.now() - started,
    error: res.error ? String(res.error) : '',
  };
}

function logTail(filePath, maxChars = 1500) {
  if (!fs.existsSync(filePath)) return '';
  return fs.readFileSync(filePath, 'utf8').slice(-maxChars);
}

function daemonLogSize() {
  const p = `${NEXUS_HOME}/daemon.log`;
  return fs.existsSync(p) ? fs.statSync(p).size : 0;
}

function readDaemonLogSince(offset) {
  const p = `${NEXUS_HOME}/daemon.log`;
  if (!fs.existsSync(p)) return '';
  const buf = fs.readFileSync(p);
  return buf.subarray(Math.min(offset, buf.length)).toString('utf8');
}

function hubLogSize() {
  const p = '/work/mcp-hub.log';
  return fs.existsSync(p) ? fs.statSync(p).size : 0;
}

function readHubLogSince(offset) {
  const p = '/work/mcp-hub.log';
  if (!fs.existsSync(p)) return '';
  const buf = fs.readFileSync(p);
  return buf.subarray(Math.min(offset, buf.length)).toString('utf8');
}

function readJournalSince(tsMs) {
  if (!fs.existsSync(STANDIN_JOURNAL)) return [];
  return fs
    .readFileSync(STANDIN_JOURNAL, 'utf8')
    .split('\n')
    .filter(Boolean)
    .map((line) => {
      try {
        return JSON.parse(line);
      } catch {
        return null;
      }
    })
    .filter((entry) => entry && entry.ts >= tsMs);
}

function writeWrapper(name, body) {
  const target = `${STANDIN_BIN_DIR}/${name}`;
  fs.writeFileSync(target, body, { mode: 0o755 });
  return target;
}

function setupStandins({ loadDelayMs = 0, initDelayMs = 0, promptDelayMs = 0 } = {}) {
  fs.mkdirSync(STANDIN_BIN_DIR, { recursive: true });
  fs.mkdirSync(WORK_CWD, { recursive: true });
  fs.rmSync(STANDIN_JOURNAL, { force: true });

  const delayExport = `export STANDIN_LOAD_DELAY_MS=${loadDelayMs}\nexport STANDIN_INIT_DELAY_MS=${initDelayMs}\nexport STANDIN_PROMPT_DELAY_MS=${promptDelayMs}`;

  writeWrapper(
    'agy',
    `#!/bin/sh
export STANDIN_HARNESS=agy
export STANDIN_JOURNAL=${STANDIN_JOURNAL}
${delayExport}
if [ "$1" = "acp" ]; then
  exec /usr/local/bin/node ${SCRIPT_DIR}/standin-acp.mjs "$@"
fi
exec /usr/local/bin/node ${SCRIPT_DIR}/standin-tui.mjs "$@"
`,
  );

  const claudeBin = writeWrapper(
    'claude',
    `#!/bin/sh
export STANDIN_HARNESS=claude
export STANDIN_JOURNAL=${STANDIN_JOURNAL}
${delayExport}
exec /usr/local/bin/node ${SCRIPT_DIR}/standin-tui.mjs "$@"
`,
  );

  const claudeAcpBin = writeWrapper(
    'claude-agent-acp',
    `#!/bin/sh
export STANDIN_HARNESS=claude
export STANDIN_JOURNAL=${STANDIN_JOURNAL}
${delayExport}
exec /usr/local/bin/node ${SCRIPT_DIR}/standin-acp.mjs "$@"
`,
  );

  const codexBin = writeWrapper(
    'codex',
    `#!/bin/sh
export STANDIN_HARNESS=codex
export STANDIN_JOURNAL=${STANDIN_JOURNAL}
${delayExport}
exec /usr/local/bin/node ${SCRIPT_DIR}/standin-codex.mjs "$@"
`,
  );

  const codexAcpBin = writeWrapper(
    'codex-acp',
    `#!/bin/sh
export STANDIN_HARNESS=codex
export STANDIN_JOURNAL=${STANDIN_JOURNAL}
${delayExport}
exec /usr/local/bin/node ${SCRIPT_DIR}/standin-acp.mjs "$@"
`,
  );

  const opencodeBin = writeWrapper(
    'opencode',
    `#!/bin/sh
export STANDIN_HARNESS=opencode
export STANDIN_JOURNAL=${STANDIN_JOURNAL}
${delayExport}
exec /usr/local/bin/node ${SCRIPT_DIR}/standin-opencode.mjs "$@"
`,
  );

  writeWrapper('silent-provider', `#!/bin/sh\nexec sleep 600\n`);
  writeWrapper(
    'dying-provider',
    `#!/bin/sh\necho "simulated tool server crash at startup" >&2\nexit 1\n`,
  );

  // Non-secret desktop login-keyring readiness stub inside the throwaway container.
  fs.writeFileSync('/usr/bin/busctl', `#!/bin/sh\nprintf 'v b false\\n'\n`, { mode: 0o755 });

  process.env.PATH = `${STANDIN_BIN_DIR}:${NEXUS_LINK}/bin:/usr/local/bin:/usr/bin:/bin`;
  process.env.NEXUS_CLAUDE_BIN = claudeBin;
  process.env.NEXUS_CLAUDE_ACP_CMD = claudeAcpBin;
  process.env.NEXUS_CODEX_BIN = codexBin;
  process.env.NEXUS_CODEX_ACP_CMD = codexAcpBin;
  process.env.NEXUS_OPENCODE_BIN = opencodeBin;
  process.env.NEXUS_AGY_BIN = `${STANDIN_BIN_DIR}/agy`;
  process.env.NEXUS_GATEWAY_BIN = `${NEXUS_LINK}/gateway/scripts/nexus-gateway.mjs`;
  process.env.NEXUS_GATEWAY_NODE = '/usr/local/bin/node';
}

function killStandinProcesses() {
  for (const pat of [
    'standin-acp.mjs',
    'standin-tui.mjs',
    'standin-codex.mjs',
    'standin-opencode.mjs',
    'standin-browser-mcp.mjs',
    'nexus-opencode-serve.mjs',
    'nexus-proxy',
    'mux-host',
  ]) {
    spawnSync('pkill', ['-9', '-f', pat]);
  }
}

function stopGateway() {
  if (gatewayProc && gatewayProc.exitCode === null) {
    try {
      gatewayProc.kill('SIGTERM');
    } catch {}
  }
  gatewayProc = null;
  spawnSync('pkill', ['-f', 'nexus-gateway.mjs']);
  fs.rmSync(`${NEXUS_HOME}/gateway.json`, { force: true });
}

async function startGateway() {
  stopGateway();
  const gwLog = fs.openSync('/work/gw.log', 'a');
  gatewayProc = spawn('/usr/local/bin/node', [`${NEXUS_LINK}/gateway/scripts/nexus-gateway.mjs`], {
    env: {
      ...process.env,
      NEXUS_HOME,
      NEXUS_GATEWAY_DISCOVERY: 'write',
    },
    stdio: ['ignore', gwLog, gwLog],
  });
  fs.closeSync(gwLog);

  const deadline = Date.now() + 20_000;
  while (Date.now() < deadline) {
    if (fs.existsSync(`${NEXUS_HOME}/gateway.json`)) {
      try {
        const res = await fetch('http://127.0.0.1:4100/api/v1/health');
        if (res.ok) return;
      } catch {}
    }
    if (gatewayProc.exitCode !== null) {
      throw new Error(`gateway exited early (${gatewayProc.exitCode}): ${logTail('/work/gw.log')}`);
    }
    await sleep(250);
  }
  throw new Error(`gateway did not become healthy: ${logTail('/work/gw.log')}`);
}

function stopHub() {
  if (hubProc && hubProc.exitCode === null) {
    try {
      hubProc.kill('SIGTERM');
    } catch {}
  }
  hubProc = null;
  spawnSync('pkill', ['-f', 'nexus-mcp-hub']);
  spawnSync('pkill', ['-f', 'silent-provider']);
  for (let i = 0; i < 20; i++) {
    const chk = spawnSync('pgrep', ['-f', 'nexus-mcp-hub']);
    if (chk.status !== 0) break;
    Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 100);
  }
}

async function startHub(mode) {
  stopHub();
  const stateDir = `${NEXUS_HOME}/mcp-hub`;
  fs.mkdirSync(stateDir, { recursive: true, mode: 0o700 });
  const args = ['run', '--nexus-home', NEXUS_HOME, '--state-dir', stateDir, '--bind', '127.0.0.1:0'];
  if (mode === 'healthy') {
    args.push('--no-playwright');
  } else if (mode === 'default-browser') {
    // Use nexus-mcp-hub's real default browser pool resolution (no --no-playwright or --playwright-command).
  } else if (mode === 'silent-provider') {
    args.push('--playwright-command', `${STANDIN_BIN_DIR}/silent-provider`, '--playwright-arg=--isolated');
  } else if (mode === 'dying-provider') {
    args.push('--playwright-command', `${STANDIN_BIN_DIR}/dying-provider`, '--playwright-arg=--isolated');
  } else {
    throw new Error(`unknown hub mode: ${mode}`);
  }

  const hubLog = fs.openSync('/work/mcp-hub.log', 'a');
  hubProc = spawn(hubBin(), args, {
    env: { ...process.env, NEXUS_HOME },
    stdio: ['ignore', hubLog, hubLog],
  });
  fs.closeSync(hubLog);

  const deadline = Date.now() + 10_000;
  while (Date.now() < deadline) {
    if (fs.existsSync(`${stateDir}/hub.json`) && fs.existsSync(`${stateDir}/hub.sock`)) {
      return JSON.parse(fs.readFileSync(`${stateDir}/hub.json`, 'utf8'));
    }
    if (hubProc.exitCode !== null) {
      throw new Error(`nexus-mcp-hub exited early (${hubProc.exitCode}): ${logTail('/work/mcp-hub.log')}`);
    }
    await sleep(100);
  }
  throw new Error(`nexus-mcp-hub did not publish hub.json/hub.sock: ${logTail('/work/mcp-hub.log')}`);
}

function stopDaemon() {
  runCmdInOperatorPty(nexusBin(), ['daemon', 'stop'], { timeoutMs: 15_000 });
  for (let i = 0; i < 60; i++) {
    const chk = spawnSync('pgrep', ['-x', 'nexus']);
    if (chk.status !== 0) break;
    Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 150);
  }
  if (spawnSync('pgrep', ['-x', 'nexus']).status === 0) {
    spawnSync('pkill', ['-TERM', '-x', 'nexus']);
    for (let i = 0; i < 20; i++) {
      if (spawnSync('pgrep', ['-x', 'nexus']).status !== 0) break;
      Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 150);
    }
  }
  fs.rmSync(`${NEXUS_HOME}/daemon-ipc.sock`, { force: true });
}

function powerCutDaemonAndAgents() {
  spawnSync('pkill', ['-9', '-x', 'nexus']);
  spawnSync('pkill', ['-9', '-f', 'nexus-gateway.mjs']);
  spawnSync('pkill', ['-9', '-f', 'nexus-mcp-hub']);
  killStandinProcesses();
  for (let i = 0; i < 30; i++) {
    const chk = spawnSync('pgrep', ['-x', 'nexus']);
    if (chk.status !== 0) break;
    Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 100);
  }
}

async function startDaemon(extraEnv = {}) {
  const res = runCmdInOperatorPty(nexusBin(), ['daemon', 'start'], { env: extraEnv, timeoutMs: 25_000 });
  if (res.status !== 0) {
    throw new Error(`daemon start failed (rc=${res.status}): ${(res.stderr || res.stdout).trim()}`);
  }
  const deadline = Date.now() + 15_000;
  while (Date.now() < deadline) {
    if (fs.existsSync(`${NEXUS_HOME}/daemon-ipc-endpoint.json`) && fs.existsSync(`${NEXUS_HOME}/daemon-ipc.sock`)) {
      try {
        const ping = await rpcInOperatorPtyAsync(
          { mode: 'query', method: 'local.operator.token', params: null },
          { nexusHome: NEXUS_HOME, env: extraEnv, timeoutMs: 6_000 },
        );
        if (!ping.error) return;
      } catch {}
    }
    await sleep(200);
  }
  throw new Error(`daemon IPC did not become ready; daemon.log:\n${logTail(`${NEXUS_HOME}/daemon.log`)}`);
}

function ensureSyntheticAntigravityAccount() {
  if (!fs.existsSync(accountsBin())) return;
  const r = runCmd(
    accountsBin(),
    ['--nexus-home', NEXUS_HOME, 'add', '--harness', 'antigravity', '--label', 'standin-default', '--isolated', '--json'],
    { timeoutMs: 10_000 },
  );
  if (r.status === 0) {
    try {
      const acc = JSON.parse(r.stdout);
      if (acc?.id) {
        runCmd(accountsBin(), ['--nexus-home', NEXUS_HOME, 'resume', acc.id, '--json'], { timeoutMs: 10_000 });
      }
    } catch {}
  }
}

function installPlugins(names = ['mcp-hub']) {
  const alreadyEnabled = new Set();
  const listRes = runCmdInOperatorPty(nexusBin(), ['plugins', 'list', '--json'], { timeoutMs: 10_000 });
  if (listRes.status === 0 && listRes.stdout.trim()) {
    try {
      const parsed = JSON.parse(listRes.stdout);
      const list = Array.isArray(parsed) ? parsed : Array.isArray(parsed?.plugins) ? parsed.plugins : [];
      for (const p of list) {
        if (p?.id && p?.state === 'enabled') alreadyEnabled.add(p.id);
      }
    } catch {}
  }
  for (const name of names) {
    if (alreadyEnabled.has(name)) continue;
    const src = `${NEXUS_LINK}/plugins/${name}`;
    if (!fs.existsSync(src)) continue;
    let res = runCmdInOperatorPty(nexusBin(), ['plugins', 'add', src, '--yes'], { timeoutMs: 20_000 });
    if (res.status !== 0 && /is not installed|active proxy migration hook/i.test(`${res.stderr}\n${res.stdout}`)) {
      Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 800);
      res = runCmdInOperatorPty(nexusBin(), ['plugins', 'add', src, '--yes'], { timeoutMs: 20_000 });
    }
    if (res.status !== 0) {
      throw new Error(`plugins add ${name} failed (rc=${res.status}): ${(res.stderr || res.stdout).trim()}`);
    }
  }
  ensureSyntheticAntigravityAccount();
}

function resetHome(standinOpts = {}) {
  stopGateway();
  stopHub();
  stopDaemon();
  killStandinProcesses();
  pointActiveStage(NEXUS_STAGE_RO);
  fs.rmSync(NEXUS_HOME, { recursive: true, force: true });
  fs.rmSync('/work/mcp-hub.log', { force: true });
  fs.rmSync('/work/gw.log', { force: true });
  fs.rmSync('/work/state', { recursive: true, force: true });
  fs.rmSync('/work/.npm/_npx', { recursive: true, force: true });
  fs.mkdirSync(NEXUS_HOME, { recursive: true, mode: 0o700 });
  // Non-secret synthetic local store markers inside the throwaway container (never real logins).
  fs.mkdirSync('/work/.claude', { recursive: true, mode: 0o700 });
  fs.writeFileSync(
    '/work/.claude/.credentials.json',
    JSON.stringify({
      claudeAiOauth: {
        accessToken: 'standin-synthetic-access',
        refreshToken: 'standin-synthetic-refresh',
        expiresAt: 9_999_999_999_000,
      },
    }) + '\n',
    { mode: 0o600 },
  );
  fs.mkdirSync('/work/.codex', { recursive: true, mode: 0o700 });
  fs.writeFileSync(
    '/work/.codex/auth.json',
    JSON.stringify({
      tokens: {
        access_token: 'standin-synthetic-access',
        refresh_token: 'standin-synthetic-refresh',
      },
    }) + '\n',
    { mode: 0o600 },
  );
  fs.rmSync('/work/.gemini', { recursive: true, force: true });
  setupStandins(standinOpts);
}

async function listMembers() {
  const r = await rpcInOperatorPtyAsync(
    { mode: 'query', method: 'members', params: {} },
    { nexusHome: NEXUS_HOME, timeoutMs: 10_000 },
  );
  if (r.error) throw new Error(`members error: ${JSON.stringify(r.error)}`);
  return r.result?.members || r.result || [];
}

async function findMember(name) {
  const list = await listMembers();
  return list.find((m) => m.name === name) || null;
}

function listAllRegisteredAgents() {
  const rows = listAgentSessions(NEXUS_HOME);
  if (rows.length > 0) return rows;
  const res = runCmdInOperatorPty(nexusBin(), ['agents', 'list', '--json'], { timeoutMs: 10_000 });
  if (res.status !== 0) return [];
  try {
    const parsed = JSON.parse(res.stdout);
    return parsed?.agents || parsed?.data || (Array.isArray(parsed) ? parsed : []);
  } catch {
    return [];
  }
}

async function waitMemberPresence(name, wanted, timeoutMs) {
  const started = Date.now();
  const wantedSet = new Set(Array.isArray(wanted) ? wanted : [wanted]);
  while (Date.now() - started < timeoutMs) {
    const m = await findMember(name);
    if (m && wantedSet.has(m.presence)) {
      return { member: m, elapsedMs: Date.now() - started, timedOut: false };
    }
    await sleep(150);
  }
  return { member: await findMember(name), elapsedMs: Date.now() - started, timedOut: true };
}

async function waitMemberStopped(name, timeoutMs) {
  const started = Date.now();
  while (Date.now() - started < timeoutMs) {
    const m = await findMember(name);
    if (!m || m.presence === 'offline' || m.presence === 'stopped') {
      return { member: m, elapsedMs: Date.now() - started, timedOut: false };
    }
    await sleep(150);
  }
  return { member: await findMember(name), elapsedMs: Date.now() - started, timedOut: true };
}

function recordResult(caseName, action, pass, elapsedMs, detail) {
  results.push({ caseName, action, pass, elapsedMs, detail });
  console.log(`RESULT|${pass ? 'PASS' : 'FAIL'}|${caseName}:${action}|${elapsedMs}ms|${detail}`);
}

function launchArgsFor(harness, mode, name, extraArgs = []) {
  const modeFlag = mode === 'headless' ? '--headless' : '--tui';
  return ['launch', modeFlag, '--detach', '--json', '--name', name, '--cwd', WORK_CWD, ...extraArgs, harness];
}

function journalSawOpen(harness, mode, sinceMs, isResume = false) {
  const entries = readJournalSince(sinceMs).filter((e) => e.harness === harness);
  if (mode === 'headless') {
    if (isResume) {
      return entries.some((e) => e.event === 'rpc' && (e.method === 'session/resume' || e.method === 'session/load'));
    }
    return entries.some((e) => e.event === 'rpc' && e.method === 'session/new');
  }
  if (harness === 'codex') {
    return entries.some(
      (e) =>
        (e.event === 'app_server_rpc' && (e.method === 'thread/start' || e.method === 'thread/resume')) ||
        e.event === 'viewer_start',
    );
  }
  if (harness === 'opencode') {
    return entries.some((e) => e.event === 'serve_listen' || e.event === 'attach_start');
  }
  return entries.some((e) => e.event === 'start' || e.event === 'hook_session_start');
}

function expectedAckPrefix(harness, mode) {
  if (mode === 'headless') return 'standin-ack:';
  if (harness === 'codex') return 'standin-codex-ack:';
  if (harness === 'opencode') return 'standin-opencode-ack:';
  return 'standin-tui-ack:';
}

// Send a unique token prompt through Nexus (`harness.prompt`) and assert:
// 1. `harness.prompt` succeeds (no error swallowed),
// 2. the stand-in process itself recorded receiving that exact token in its journal, AND
// 3. Nexus daemon emitted the agent's matching ack reply (`<ackPrefix>...<token>`) + turn_end on its live stream socket.
async function verifyPromptRoundTrip(member, harness, mode, label, { timeoutMs = 15_000 } = {}) {
  // Give headed PTY hook forwarders one poll tick after boot/resume to bind SessionStart.
  if (mode === 'headed' && (harness === 'claude' || harness === 'agy')) {
    await sleep(600);
  }
  const token = `tok_${label.replace(/[^a-zA-Z0-9_-]/g, '_')}_${crypto.randomBytes(4).toString('hex')}`;
  const ackPrefix = expectedAckPrefix(harness, mode);
  const t0 = Date.now();
  const replyPromise = waitForSessionReply(member.sessionId, ackPrefix, token, {
    nexusHome: NEXUS_HOME,
    timeoutMs,
  });

  let promptRes;
  try {
    promptRes = await rpcInOperatorPtyAsync(
      {
        mode: 'command',
        commandId: `cmd_prompt_${label}_${Date.now()}_${crypto.randomBytes(2).toString('hex')}`,
        kind: 'harness.prompt',
        params: {
          name: member.name,
          agentId: member.agentId,
          expectedSessionId: member.sessionId,
          text: token,
          clientMessageId: `msg_${token}`,
        },
      },
      { nexusHome: NEXUS_HOME, timeoutMs },
    );
  } catch (err) {
    return {
      ok: false,
      token,
      elapsedMs: Date.now() - t0,
      detail: `prompt RPC threw: ${String(err?.message || err)}`,
    };
  }
  if (promptRes?.error) {
    return {
      ok: false,
      token,
      elapsedMs: Date.now() - t0,
      detail: `prompt error: ${JSON.stringify(promptRes.error)}`,
    };
  }

  const streamRes = await replyPromise;
  const entries = readJournalSince(t0 - 1_000);
  const receivedByStandin = entries.some(
    (e) => e.harness === harness && e.event === 'prompt' && typeof e.text === 'string' && e.text.includes(token),
  );

  if (receivedByStandin && streamRes.ok) {
    return {
      ok: true,
      token,
      elapsedMs: Date.now() - t0,
      detail: `replied(${token})`,
    };
  }

  return {
    ok: false,
    token,
    elapsedMs: Date.now() - t0,
    detail: `receivedByStandin=${receivedByStandin} repliedThroughNexus=${streamRes.ok} seen=${streamRes.seenTexts.length} err=${streamRes.error || ''} last=${(streamRes.seenTexts.slice(-1)[0] || '').slice(0, 120)}`,
  };
}

// Check that Nexus daemon or nexus-mcp-hub itself recorded a structured log reason
// (never matching raw stand-in stderr alone, and never matching unrelated auth/storage warnings).
function findNexusFailureReason(daemonText, hubText, sinceMs, { mcpOnly = false } = {}) {
  const mcpReasonRe =
    /mcp_hub\.provider\.(start_failed|list_tools_error|list_tools_timeout)|without its Nexus tools|playwright.*(fail|exit|crash|backoff|timeout)|provider.*(start_failed|backoff|exited|crash|timed out)/i;
  const daemonLines = daemonText.split('\n').filter((l) => {
    if (!/\b(ERROR|WARN)\b/.test(l)) return false;
    if (/auth\.shadow\.summary|plugin\.storage\.grant_denied/.test(l)) return false;
    if (mcpOnly) {
      return mcpReasonRe.test(l);
    }
    return /nexus::|agent\.launch\.fail|agent\.resume\.failed|binding|timeout|failed/i.test(l);
  });
  const hubLines = hubText.split('\n').filter((l) => {
    const trimmed = l.trim();
    if (!trimmed || /^simulated tool server crash/.test(trimmed)) return false;
    return mcpReasonRe.test(l);
  });
  const slog = queryStructuredLogs(NEXUS_HOME, sinceMs).filter((row) => {
    const s = JSON.stringify(row);
    if (/auth\.shadow\.summary|plugin\.storage\.grant_denied/.test(s)) return false;
    if (mcpOnly) {
      return mcpReasonRe.test(s);
    }
    return /agent\.launch\.fail|agent\.resume\.failed|mcp_hub\.provider\.|timeout/i.test(s);
  });
  return {
    found: daemonLines.length > 0 || hubLines.length > 0 || slog.length > 0,
    sample: (hubLines.slice(-1)[0] || daemonLines.slice(-1)[0] || (slog[0] ? JSON.stringify(slog[0]) : '')).slice(
      0,
      200,
    ),
    counts: { daemon: daemonLines.length, hub: hubLines.length, slog: slog.length },
  };
}

// ---------------------------------------------------------------------------
// Headless Antigravity with a tool server that never answers
// (Must fail when preflight/post-open MCP checks block or reload sessions; must pass when decoupled)
// ---------------------------------------------------------------------------
async function runHeadlessAgySilentToolServer() {
  const caseName = 'agy-headless-silent-hub';
  resetHome();

  await startDaemon();
  installPlugins(['mcp-hub']);
  const hubInfo = await startHub('silent-provider');
  console.log(`[setup] hub ready at ${hubInfo.mcpUrl} (silent playwright provider)`);

  const agentName = 'worker';

  // NEW
  {
    const logOff = daemonLogSize();
    const hOff = hubLogSize();
    const t0 = Date.now();
    const res = runCmd(nexusBin(), launchArgsFor('agy', 'headless', agentName), { timeoutMs: 85_000 });
    const elapsedMs = Date.now() - t0;
    const member = await findMember(agentName);
    const opened = journalSawOpen('agy', 'headless', t0, false);
    const baseOk = res.status === 0 && opened && member?.presence === 'online' && elapsedMs <= FAST_START_LIMIT_MS;
    let promptCheck = { ok: false, detail: 'skipped' };
    if (baseOk) {
      promptCheck = await verifyPromptRoundTrip(member, 'agy', 'headless', 'silent-new');
    }
    const ok = baseOk && promptCheck.ok;
    const msg = (res.stderr || res.stdout || res.error).trim().replace(/\s+/g, ' ').slice(0, 260);
    const reason = !ok
      ? findNexusFailureReason(readDaemonLogSince(logOff), readHubLogSince(hOff), t0 - 1_000)
      : { found: true, sample: '' };
    const reasonRecorded = ok ? true : reason.found || msg.length > 0;
    recordResult(
      caseName,
      'new',
      ok,
      elapsedMs,
      ok
        ? `online session=${member.sessionId} within ${FAST_START_LIMIT_MS}ms; ${promptCheck.detail}`
        : `rc=${res.status} presence=${member?.presence ?? 'missing'} opened=${opened} prompt=${promptCheck.detail} limit=${FAST_START_LIMIT_MS}ms msg=${msg} reasonRecorded=${reasonRecorded} nexusLog=${reason.sample}`,
    );
    if (!ok) {
      recordResult(
        caseName,
        'new:failure-reason-logged',
        reasonRecorded,
        0,
        reasonRecorded
          ? `failure reason present in Nexus log/stderr (${reason.sample || msg.slice(0, 140)})`
          : `failure left no reason in Nexus logs or stderr`,
      );
    }
  }

  // Ensure a seeded session exists so resume & comeback are always exercised even if `new` failed.
  let member = await findMember(agentName);
  const newSucceeded = results.find((r) => r.caseName === caseName && r.action === 'new')?.pass;
  if (!member?.sessionId || !newSucceeded) {
    if (member?.sessionId) {
      await rpc({ mode: 'command', commandId: `cmd_cln_${Date.now()}`, kind: 'harness.stop', params: { sessionId: member.sessionId } });
    }
    await startHub('healthy');
    const seedName = member ? `${agentName}-seed` : agentName;
    const seed = runCmd(nexusBin(), launchArgsFor('agy', 'headless', seedName), { timeoutMs: 30_000 });
    if (seed.status !== 0) {
      throw new Error(`clean seed launch failed (rc=${seed.status}): ${(seed.stderr || seed.stdout).trim()}`);
    }
    member = (await waitMemberPresence(seedName, 'online', 10_000)).member;
    if (!member || member.presence !== 'online') {
      throw new Error('clean seed agent did not come online');
    }
    await startHub('silent-provider');
  }
  const activeName = member.name;

  // STOP
  {
    const t0 = Date.now();
    const stopRes = await rpc({
      mode: 'command',
      commandId: `cmd_stop_${Date.now()}`,
      kind: 'harness.stop',
      params: { sessionId: member.sessionId },
    });
    const waitOff = await waitMemberStopped(activeName, 10_000);
    const elapsedMs = Date.now() - t0;
    const ok = !stopRes.error && !waitOff.timedOut;
    recordResult(
      caseName,
      'stop',
      ok,
      elapsedMs,
      ok
        ? `stopped presence=${waitOff.member?.presence ?? 'offline'}`
        : `err=${JSON.stringify(stopRes.error)} presence=${waitOff.member?.presence}`,
    );
  }

  // RESUME
  {
    const logOff = daemonLogSize();
    const hOff = hubLogSize();
    const t0 = Date.now();
    const res = runCmd(nexusBin(), ['resume', '--json', activeName], { timeoutMs: 85_000 });
    const elapsedMs = Date.now() - t0;
    const after = await findMember(activeName);
    const resumed = journalSawOpen('agy', 'headless', t0, true);
    const baseOk = res.status === 0 && resumed && after?.presence === 'online' && elapsedMs <= FAST_START_LIMIT_MS;
    let promptCheck = { ok: false, detail: 'skipped' };
    if (baseOk) {
      promptCheck = await verifyPromptRoundTrip(after, 'agy', 'headless', 'silent-resume');
    }
    const ok = baseOk && promptCheck.ok;
    const msg = (res.stderr || res.stdout || res.error).trim().replace(/\s+/g, ' ').slice(0, 260);
    const reason = !ok
      ? findNexusFailureReason(readDaemonLogSince(logOff), readHubLogSince(hOff), t0 - 1_000)
      : { found: true, sample: '' };
    recordResult(
      caseName,
      'resume',
      ok,
      elapsedMs,
      ok
        ? `resumed online within ${FAST_START_LIMIT_MS}ms; ${promptCheck.detail}`
        : `rc=${res.status} presence=${after?.presence ?? 'missing'} resumed=${resumed} prompt=${promptCheck.detail} limit=${FAST_START_LIMIT_MS}ms msg=${msg} nexusLog=${reason.sample}`,
    );
  }

  // Ensure live before daemon restart comeback test
  let beforeRestart = await findMember(activeName);
  const resumePassed = results.find((r) => r.caseName === caseName && r.action === 'resume')?.pass;
  if (!beforeRestart || beforeRestart.presence !== 'online' || !resumePassed) {
    if (beforeRestart?.sessionId && beforeRestart.presence === 'online') {
      await rpc({ mode: 'command', commandId: `cmd_pre_cb_${Date.now()}`, kind: 'harness.stop', params: { sessionId: beforeRestart.sessionId } });
      await waitMemberStopped(activeName, 8_000);
    }
    await startHub('healthy');
    const rev = runCmd(nexusBin(), ['resume', '--json', activeName], { timeoutMs: 30_000 });
    if (rev.status !== 0) {
      throw new Error(`clean resume before comeback failed: ${(rev.stderr || rev.stdout).trim()}`);
    }
    beforeRestart = (await waitMemberPresence(activeName, 'online', 10_000)).member;
    await startHub('silent-provider');
  }

  // COMEBACK after Nexus restarts
  {
    stopDaemon();
    const logOff = daemonLogSize();
    const hOff = hubLogSize();
    const t0 = Date.now();
    await startDaemon();
    let revived = false;
    let memberNow = null;
    let promptCheck = { ok: false, detail: 'never came online' };
    while (Date.now() - t0 < 45_000) {
      const hasResume = journalSawOpen('agy', 'headless', t0, true);
      memberNow = await findMember(activeName);
      if (hasResume && memberNow?.presence === 'online') {
        promptCheck = await verifyPromptRoundTrip(memberNow, 'agy', 'headless', 'silent-comeback', { timeoutMs: 10_000 });
        if (promptCheck.ok) {
          revived = true;
          break;
        }
      }
      await sleep(250);
    }
    const elapsedMs = Date.now() - t0;
    const ok = revived && elapsedMs <= FAST_START_LIMIT_MS + 3_000;
    const reason = !ok
      ? findNexusFailureReason(readDaemonLogSince(logOff), readHubLogSince(hOff), t0 - 1_000)
      : { found: true, sample: '' };
    recordResult(
      caseName,
      'comeback',
      ok,
      elapsedMs,
      ok
        ? `came back online and ${promptCheck.detail} in ${elapsedMs}ms`
        : `revived=${revived} presence=${memberNow?.presence ?? 'missing'} prompt=${promptCheck.detail} nexusLog=${reason.sample}`,
    );
  }
}

// ---------------------------------------------------------------------------
// All 4 harnesses x (headless + headed) under healthy hub
// Actions: new, restart, stop, resume, comeback — EVERY transition verified with a real token prompt!
// ---------------------------------------------------------------------------
async function runHealthyAllAgentsMatrix() {
  const caseName = 'healthy-matrix';
  resetHome();
  await startDaemon();
  installPlugins(['mcp-hub']);
  await startHub('healthy');

  const created = [];

  for (const spec of HARNESS_SPECS) {
    for (const mode of ['headless', 'headed']) {
      const name = `role-${spec.id}-${mode}`;
      const tag = `${spec.id}-${mode}`;

      // NEW + prompt round-trip (also establishes genuine VerifiedIdle on real turn!)
      const newLogOff = daemonLogSize();
      const tNew = Date.now();
      const newRes = runCmd(nexusBin(), launchArgsFor(spec.id, mode, name), { timeoutMs: 30_000 });
      const newMs = Date.now() - tNew;
      const mNew = (await waitMemberPresence(name, 'online', 5_000)).member;
      const opened = journalSawOpen(spec.id, mode, tNew, false);
      const newBaseOk = newRes.status === 0 && mNew?.presence === 'online' && opened && newMs <= FAST_START_LIMIT_MS;
      let newPrompt = { ok: false, detail: 'skipped' };
      if (newBaseOk) {
        newPrompt = await verifyPromptRoundTrip(mNew, spec.id, mode, `${tag}-new`);
      }
      const newOk = newBaseOk && newPrompt.ok;
      const newDetail = newOk
        ? `online sid=${mNew.sessionId}; ${newPrompt.detail}`
        : `rc=${newRes.status} presence=${mNew?.presence ?? 'missing'} opened=${opened} prompt=${newPrompt.detail} msg=${(newRes.stderr || newRes.stdout).trim().slice(0, 220)} log=${readDaemonLogSince(newLogOff).split('\n').filter((l) => /ERROR|WARN|codex|agy|turn|receipt/i.test(l)).slice(-3).join(' | ').slice(0, 400)}`;
      recordResult(caseName, `${tag}:new`, newOk, newMs, newDetail);
      if (!mNew?.sessionId) continue;
      created.push({ name, harness: spec.id, mode, agentId: mNew.agentId, sessionId: mNew.sessionId });

      // RESTART + prompt round-trip
      const tRst = Date.now();
      const rstRes = await rpc(
        {
          mode: 'command',
          commandId: `cmd_rst_${tag}_${Date.now()}`,
          kind: 'harness.restart',
          params: { sessionId: mNew.sessionId },
        },
        { timeoutMs: 30_000 },
      );
      const mRst = (await waitMemberPresence(name, 'online', 8_000)).member;
      const rstMs = Date.now() - tRst;
      const rstBaseOk = !rstRes.error && mRst?.presence === 'online' && rstMs <= FAST_START_LIMIT_MS;
      let rstPrompt = { ok: false, detail: 'skipped' };
      if (rstBaseOk) {
        rstPrompt = await verifyPromptRoundTrip(mRst, spec.id, mode, `${tag}-restart`);
      }
      const rstOk = rstBaseOk && rstPrompt.ok;
      recordResult(
        caseName,
        `${tag}:restart`,
        rstOk,
        rstMs,
        rstOk
          ? `restarted online sid=${mRst.sessionId}; ${rstPrompt.detail}`
          : `err=${JSON.stringify(rstRes.error)} presence=${mRst?.presence ?? 'missing'} prompt=${rstPrompt.detail}`,
      );

      // STOP
      const curSid = mRst?.sessionId || mNew.sessionId;
      const tStop = Date.now();
      const stopRes = await rpc({
        mode: 'command',
        commandId: `cmd_stop_${tag}_${Date.now()}`,
        kind: 'harness.stop',
        params: { sessionId: curSid },
      });
      const waitOff = await waitMemberStopped(name, 10_000);
      const stopMs = Date.now() - tStop;
      const stopOk = !stopRes.error && !waitOff.timedOut;
      recordResult(
        caseName,
        `${tag}:stop`,
        stopOk,
        stopMs,
        stopOk ? 'stopped' : `err=${JSON.stringify(stopRes.error)} presence=${waitOff.member?.presence}`,
      );

      // RESUME + prompt round-trip
      const tRes = Date.now();
      const resCmd = runCmd(nexusBin(), ['resume', '--json', name], { timeoutMs: 30_000 });
      const resMs = Date.now() - tRes;
      const mRes = (await waitMemberPresence(name, 'online', 5_000)).member;
      const resBaseOk = resCmd.status === 0 && mRes?.presence === 'online' && resMs <= FAST_START_LIMIT_MS;
      let resPrompt = { ok: false, detail: 'skipped' };
      if (resBaseOk) {
        resPrompt = await verifyPromptRoundTrip(mRes, spec.id, mode, `${tag}-resume`);
      }
      const resOk = resBaseOk && resPrompt.ok;
      recordResult(
        caseName,
        `${tag}:resume`,
        resOk,
        resMs,
        resOk
          ? `resumed online sid=${mRes.sessionId}; ${resPrompt.detail}`
          : `rc=${resCmd.status} presence=${mRes?.presence ?? 'missing'} prompt=${resPrompt.detail} msg=${(resCmd.stderr || resCmd.stdout).trim().slice(0, 200)}`,
      );
    }
  }

  // COMEBACK after Nexus restarts for ALL 8 agents together + prompt round-trip on EVERY agent!
  {
    stopDaemon();
    const t0 = Date.now();
    await startDaemon();
    const missing = [];
    const offline = [];
    const promptFailed = [];
    const deadline = Date.now() + 25_000;
    while (Date.now() < deadline) {
      let allRevived = true;
      for (const a of created) {
        const m = await findMember(a.name);
        if (!m || m.presence !== 'online' || !journalSawOpen(a.harness, a.mode, t0, true)) {
          allRevived = false;
          break;
        }
      }
      if (allRevived) break;
      await sleep(250);
    }
    const elapsedMs = Date.now() - t0;
    const registeredNames = new Set(listAllRegisteredAgents().map((a) => a.name));
    for (const a of created) {
      if (!registeredNames.has(a.name)) missing.push(a.name);
      const m = await findMember(a.name);
      if (!m || m.presence !== 'online') {
        offline.push(`${a.name}(${m?.presence ?? 'missing'})`);
      } else {
        const p = await verifyPromptRoundTrip(m, a.harness, a.mode, `cb-${a.name}`);
        if (!p.ok) promptFailed.push(`${a.name}(${p.detail})`);
      }
    }
    const ok = created.length === 8 && missing.length === 0 && offline.length === 0 && promptFailed.length === 0;
    recordResult(
      caseName,
      'comeback-all',
      ok,
      elapsedMs,
      ok
        ? `all ${created.length}/8 agents came back online and answered prompts; 0 missing`
        : `created=${created.length} missing=[${missing.join(',')}] offline=[${offline.join(',')}] promptFailed=[${promptFailed.join('; ')}]`,
    );
  }
}

// ---------------------------------------------------------------------------
// Silent tool server across all 4 headless harnesses
// ---------------------------------------------------------------------------
async function runSilentHubAllHeadless() {
  const caseName = 'silent-hub-all-headless';
  resetHome();
  await startDaemon();
  installPlugins(['mcp-hub']);
  await startHub('silent-provider');

  for (const spec of HARNESS_SPECS) {
    const name = `silent-${spec.id}`;
    const t0 = Date.now();
    const res = runCmd(nexusBin(), launchArgsFor(spec.id, 'headless', name), { timeoutMs: 65_000 });
    const ms = Date.now() - t0;
    const m = (await waitMemberPresence(name, 'online', 3_000)).member;
    const opened = journalSawOpen(spec.id, 'headless', t0, false);
    const baseOk = res.status === 0 && opened && m?.presence === 'online' && ms <= FAST_START_LIMIT_MS;
    let promptCheck = { ok: false, detail: 'skipped' };
    if (baseOk) {
      promptCheck = await verifyPromptRoundTrip(m, spec.id, 'headless', `silent-${spec.id}`);
    }
    const ok = baseOk && promptCheck.ok;
    recordResult(
      caseName,
      `${spec.id}:new`,
      ok,
      ms,
      ok
        ? `online within ${FAST_START_LIMIT_MS}ms; ${promptCheck.detail}`
        : `rc=${res.status} presence=${m?.presence ?? 'missing'} opened=${opened} prompt=${promptCheck.detail} msg=${(res.stderr || res.stdout).trim().slice(0, 200)}`,
    );
  }
}

// ---------------------------------------------------------------------------
// Tool server that dies at start (fast start + resume + comeback + prompts + Nexus log reason)
// ---------------------------------------------------------------------------
async function runDyingToolServer() {
  const caseName = 'dying-hub';
  resetHome();
  const caseStartMs = Date.now();
  await startDaemon();
  installPlugins(['mcp-hub']);
  const hOff = hubLogSize();
  const dOff = daemonLogSize();
  await startHub('dying-provider');

  let agyMember = null;
  for (const spec of HARNESS_SPECS) {
    const name = `dying-${spec.id}`;
    const t0 = Date.now();
    const res = runCmd(nexusBin(), launchArgsFor(spec.id, 'headless', name), { timeoutMs: 45_000 });
    const ms = Date.now() - t0;
    const m = (await waitMemberPresence(name, 'online', 3_000)).member;
    const baseOk = res.status === 0 && m?.presence === 'online' && ms <= FAST_START_LIMIT_MS;
    let promptCheck = { ok: false, detail: 'skipped' };
    if (baseOk) {
      promptCheck = await verifyPromptRoundTrip(m, spec.id, 'headless', `dying-${spec.id}`);
    }
    const ok = baseOk && promptCheck.ok;
    recordResult(
      caseName,
      `${spec.id}:new`,
      ok,
      ms,
      ok
        ? `online within ${FAST_START_LIMIT_MS}ms despite dying tool server; ${promptCheck.detail}`
        : `rc=${res.status} presence=${m?.presence ?? 'missing'} prompt=${promptCheck.detail} msg=${(res.stderr || res.stdout).trim().slice(0, 200)}`,
    );
    if (spec.id === 'agy' && m?.sessionId) agyMember = m;
  }

  // Ensure a seeded headless agy session exists so stop/resume/comeback are always tested under dying hub.
  if (!agyMember) {
    await startHub('healthy');
    const seedName = 'dying-agy-seed';
    const seed = runCmd(nexusBin(), launchArgsFor('agy', 'headless', seedName), { timeoutMs: 30_000 });
    if (seed.status === 0) {
      agyMember = (await waitMemberPresence(seedName, 'online', 10_000)).member;
    }
    await startHub('dying-provider');
  }

  if (agyMember) {
    const name = agyMember.name;
    const tStop = Date.now();
    const stopRes = await rpc({
      mode: 'command',
      commandId: `cmd_dying_stop_${Date.now()}`,
      kind: 'harness.stop',
      params: { sessionId: agyMember.sessionId },
    });
    const waitOff = await waitMemberStopped(name, 10_000);
    recordResult(
      caseName,
      'agy:stop',
      !stopRes.error && !waitOff.timedOut,
      Date.now() - tStop,
      !stopRes.error && !waitOff.timedOut ? 'stopped' : `err=${JSON.stringify(stopRes.error)}`,
    );

    const tRes = Date.now();
    const resCmd = runCmd(nexusBin(), ['resume', '--json', name], { timeoutMs: 45_000 });
    const resMs = Date.now() - tRes;
    const afterRes = (await waitMemberPresence(name, 'online', 5_000)).member;
    const resBaseOk = resCmd.status === 0 && afterRes?.presence === 'online' && resMs <= FAST_START_LIMIT_MS;
    let resPrompt = { ok: false, detail: 'skipped' };
    if (resBaseOk) {
      resPrompt = await verifyPromptRoundTrip(afterRes, 'agy', 'headless', 'dying-agy-resume');
    }
    const resOk = resBaseOk && resPrompt.ok;
    recordResult(
      caseName,
      'agy:resume',
      resOk,
      resMs,
      resOk
        ? `resumed online within ${FAST_START_LIMIT_MS}ms despite dying tool server; ${resPrompt.detail}`
        : `rc=${resCmd.status} presence=${afterRes?.presence ?? 'missing'} prompt=${resPrompt.detail} msg=${(resCmd.stderr || resCmd.stdout).trim().slice(0, 200)}`,
    );

    stopDaemon();
    const tCb = Date.now();
    await startDaemon();
    let revived = false;
    let cbMember = null;
    let cbPrompt = { ok: false, detail: 'never came online' };
    while (Date.now() - tCb < 30_000) {
      cbMember = await findMember(name);
      if (journalSawOpen('agy', 'headless', tCb, true) && cbMember?.presence === 'online') {
        cbPrompt = await verifyPromptRoundTrip(cbMember, 'agy', 'headless', 'dying-agy-comeback', { timeoutMs: 10_000 });
        if (cbPrompt.ok) {
          revived = true;
          break;
        }
      }
      await sleep(200);
    }
    const cbMs = Date.now() - tCb;
    const cbOk = revived && cbMs <= FAST_START_LIMIT_MS + 3_000;
    recordResult(
      caseName,
      'agy:comeback',
      cbOk,
      cbMs,
      cbOk
        ? `came back online and ${cbPrompt.detail} in ${cbMs}ms despite dying tool server`
        : `revived=${revived} presence=${cbMember?.presence ?? 'missing'} prompt=${cbPrompt.detail}`,
    );
  }

  // Verify Nexus / nexus-mcp-hub ITSELF logged a structured provider failure reason (excluding stand-in stderr).
  await sleep(1500);
  const reason = findNexusFailureReason(readDaemonLogSince(dOff), readHubLogSince(hOff), caseStartMs, { mcpOnly: true });
  recordResult(
    caseName,
    'failure-reason-logged',
    reason.found,
    0,
    reason.found
      ? `Nexus/hub structured failure logged (daemon=${reason.counts.daemon} hub=${reason.counts.hub} slog=${reason.counts.slog}): ${reason.sample}`
      : `no Nexus/hub structured failure log found (counts=${JSON.stringify(reason.counts)})`,
  );
}

// ---------------------------------------------------------------------------
// Largest permitted instructions (64 KiB delivered intact & verified; 64 KiB + 1 refused)
// ---------------------------------------------------------------------------
async function runMaxInstructions() {
  const caseName = 'max-instructions';
  resetHome();
  await startDaemon();
  installPlugins(['mcp-hub']);
  await startHub('healthy');

  const startMarker = `MAXINSTR_START_${crypto.randomBytes(4).toString('hex')}`;
  const endMarker = `MAXINSTR_END_${crypto.randomBytes(4).toString('hex')}`;
  const padLen = MAX_INSTRUCTIONS_BYTES - startMarker.length - endMarker.length;
  const maxText = `${startMarker}${'R'.repeat(padLen)}${endMarker}`;
  if (Buffer.byteLength(maxText, 'utf8') !== MAX_INSTRUCTIONS_BYTES) {
    throw new Error(`unexpected maxText length: ${Buffer.byteLength(maxText, 'utf8')}`);
  }

  const maxFile = '/work/launch-config-max.json';
  fs.writeFileSync(
    maxFile,
    JSON.stringify({
      version: 1,
      instructions: { text: maxText },
    }),
  );

  const overFile = '/work/launch-config-over.json';
  fs.writeFileSync(
    overFile,
    JSON.stringify({
      version: 1,
      instructions: { text: `${maxText}X` },
    }),
  );

  for (const [harness, mode] of [
    ['agy', 'headless'],
    ['claude', 'headless'],
    ['codex', 'headless'],
    ['opencode', 'headless'],
    ['claude', 'headed'],
  ]) {
    const name = `maxinstr-${harness}-${mode}`;
    const t0 = Date.now();
    const res = runCmd(
      nexusBin(),
      launchArgsFor(harness, mode, name, ['--launch-config-file', maxFile]),
      { timeoutMs: 30_000 },
    );
    const ms = Date.now() - t0;
    const m = (await waitMemberPresence(name, 'online', 5_000)).member;

    // Verify stand-in actually received all 65,536 bytes including BOTH start and end markers.
    const entries = readJournalSince(t0 - 1_000).filter((e) => e.harness === harness && e.mode === mode);
    const allEvidence = entries.flatMap((e) => (Array.isArray(e.instructions) ? e.instructions : []));
    const matched = allEvidence.find(
      (ev) =>
        ev &&
        ev.bytes >= MAX_INSTRUCTIONS_BYTES &&
        typeof ev.head === 'string' &&
        ev.head.includes(startMarker) &&
        typeof ev.tail === 'string' &&
        ev.tail.includes(endMarker),
    );

    const baseOk = res.status === 0 && m?.presence === 'online' && Boolean(matched) && ms <= FAST_START_LIMIT_MS;
    let promptCheck = { ok: false, detail: 'skipped' };
    if (baseOk) {
      promptCheck = await verifyPromptRoundTrip(m, harness, mode, `maxinstr-${harness}-${mode}`);
    }
    const ok = baseOk && promptCheck.ok;
    recordResult(
      caseName,
      `${harness}-${mode}:64k`,
      ok,
      ms,
      ok
        ? `started & received ${matched.bytes}B (${matched.source}) with start+end markers; ${promptCheck.detail}`
        : `rc=${res.status} presence=${m?.presence ?? 'missing'} receivedInstr=${matched ? `${matched.source}:${matched.bytes}B` : 'none'} evidence=${JSON.stringify(allEvidence.map((e) => ({ s: e.source, b: e.bytes })))} prompt=${promptCheck.detail} msg=${(res.stderr || res.stdout).trim().slice(0, 180)}`,
    );
  }

  // Oversized (64 KiB + 1) must fail cleanly and leave a reason
  {
    const logOff = daemonLogSize();
    const t0 = Date.now();
    const res = runCmd(
      nexusBin(),
      launchArgsFor('agy', 'headless', 'maxinstr-over', ['--launch-config-file', overFile]),
      { timeoutMs: 15_000 },
    );
    const ms = Date.now() - t0;
    const combined = `${res.stderr}\n${res.stdout}\n${readDaemonLogSince(logOff)}`;
    const refused = res.status !== 0 && /65536|limit|exceed|too large|instructions/i.test(combined);
    recordResult(
      caseName,
      'over-limit-refused',
      refused,
      ms,
      refused
        ? 'refused 65537B instructions with explicit reason'
        : `rc=${res.status} msg=${(res.stderr || res.stdout).trim().slice(0, 200)}`,
    );
  }
}

// ---------------------------------------------------------------------------
// First-start instructions on brand-new headless agents (no restart/resume)
// Proves every headless harness receives its standing instructions on its very
// first start (`session/new`) and answers a real prompt immediately.
// ---------------------------------------------------------------------------
async function runFirstStartInstructions() {
  const caseName = 'first-start-instructions';
  resetHome();
  await startDaemon();
  installPlugins(['mcp-hub']);
  await startHub('healthy');

  const startMarker = 'FIRST-START-INSTR-BEGIN-9F2C';
  const endMarker = 'FIRST-START-INSTR-END-4E8A';
  const instrText = `${startMarker}\nFollow workspace standing rules on initial launch.\n${endMarker}`;
  const cfgFile = '/work/first-start-instructions.json';
  fs.writeFileSync(
    cfgFile,
    JSON.stringify({
      instructions: { text: instrText },
    }),
  );

  for (const spec of HARNESS_SPECS) {
    const harness = spec.id;
    const name = `first-instr-${harness}`;
    const t0 = Date.now();
    const res = runCmd(
      nexusBin(),
      launchArgsFor(harness, 'headless', name, ['--launch-config-file', cfgFile]),
      { timeoutMs: 30_000 },
    );
    const ms = Date.now() - t0;
    const m = (await waitMemberPresence(name, 'online', 5_000)).member;

    const entries = readJournalSince(t0 - 1_000).filter(
      (e) => e.harness === harness && e.mode === 'headless',
    );
    const starts = entries.filter((e) => e.event === 'start');
    const sawSessionNew = entries.some((e) => e.event === 'rpc' && e.method === 'session/new');
    const allEvidence = entries.flatMap((e) => (Array.isArray(e.instructions) ? e.instructions : []));
    const matched = allEvidence.find(
      (ev) =>
        ev &&
        typeof ev.head === 'string' &&
        ev.head.includes(startMarker) &&
        typeof ev.tail === 'string' &&
        ev.tail.includes(endMarker),
    );

    const baseOk =
      res.status === 0 &&
      m?.presence === 'online' &&
      starts.length === 1 &&
      sawSessionNew &&
      Boolean(matched) &&
      ms <= FAST_START_LIMIT_MS;
    let promptCheck = { ok: false, detail: 'skipped' };
    if (baseOk) {
      promptCheck = await verifyPromptRoundTrip(m, harness, 'headless', `first-instr-${harness}`);
    }
    const ok = baseOk && promptCheck.ok;
    recordResult(
      caseName,
      `${harness}-headless:first-start`,
      ok,
      ms,
      ok
        ? `received ${matched.bytes}B (${matched.source}) on first start (starts=${starts.length}); ${promptCheck.detail}`
        : `rc=${res.status} presence=${m?.presence ?? 'missing'} starts=${starts.length} sessionNew=${sawSessionNew} receivedInstr=${matched ? `${matched.source}:${matched.bytes}B` : 'none'} evidence=${JSON.stringify(allEvidence.map((e) => ({ s: e.source, b: e.bytes })))} prompt=${promptCheck.detail} msg=${(res.stderr || res.stdout).trim().slice(0, 180)}`,
    );
  }
}

// ---------------------------------------------------------------------------
// Power cut (SIGKILL daemon + agents without marking sessions stopped)
// ---------------------------------------------------------------------------
async function runPowerCut() {
  const caseName = 'power-cut';
  resetHome();
  await startDaemon();
  installPlugins(['mcp-hub']);
  await startHub('healthy');

  const cohort = [
    { harness: 'agy', mode: 'headless', name: 'pwr-agy-hl' },
    { harness: 'claude', mode: 'headless', name: 'pwr-claude-hl' },
    { harness: 'codex', mode: 'headless', name: 'pwr-codex-hl' },
    { harness: 'opencode', mode: 'headless', name: 'pwr-opencode-hl' },
    { harness: 'claude', mode: 'headed', name: 'pwr-claude-hd' },
  ];

  for (const a of cohort) {
    const r = runCmd(nexusBin(), launchArgsFor(a.harness, a.mode, a.name), { timeoutMs: 30_000 });
    if (r.status !== 0) {
      recordResult(caseName, `${a.name}:seed`, false, r.elapsedMs, (r.stderr || r.stdout).trim().slice(0, 200));
      return;
    }
    const m = (await waitMemberPresence(a.name, 'online', 5_000)).member;
    if (!m || m.presence !== 'online') {
      recordResult(caseName, `${a.name}:seed`, false, 0, 'not online before power cut');
      return;
    }
  }
  await sleep(400);

  powerCutDaemonAndAgents();

  const t0 = Date.now();
  await startDaemon();
  await startHub('healthy');

  const deadline = Date.now() + 25_000;
  while (Date.now() < deadline) {
    let allRevived = true;
    for (const a of cohort) {
      const m = await findMember(a.name);
      if (!m || m.presence !== 'online' || !journalSawOpen(a.harness, a.mode, t0, true)) {
        allRevived = false;
        break;
      }
    }
    if (allRevived) break;
    await sleep(250);
  }
  const elapsedMs = Date.now() - t0;

  const registered = new Set(listAllRegisteredAgents().map((a) => a.name));
  const missing = cohort.filter((a) => !registered.has(a.name)).map((a) => a.name);
  const offline = [];
  const promptFailed = [];
  for (const a of cohort) {
    const m = await findMember(a.name);
    if (!m || m.presence !== 'online') {
      offline.push(`${a.name}(${m?.presence ?? 'missing'})`);
    } else {
      const p = await verifyPromptRoundTrip(m, a.harness, a.mode, `pwr-${a.name}`);
      if (!p.ok) promptFailed.push(`${a.name}(${p.detail})`);
    }
  }
  const ok = missing.length === 0 && offline.length === 0 && promptFailed.length === 0;
  recordResult(
    caseName,
    'recover-all',
    ok,
    elapsedMs,
    ok
      ? `all ${cohort.length} agents recovered after SIGKILL power cut and answered prompts; 0 missing`
      : `missing=[${missing.join(',')}] offline=[${offline.join(',')}] promptFailed=[${promptFailed.join('; ')}]`,
  );
}

// ---------------------------------------------------------------------------
// Program that needs 20s to load under silent hub
// ---------------------------------------------------------------------------
async function runSlowLoad20s() {
  const caseName = 'slow-20s-load';
  resetHome({ loadDelayMs: 20_000 });
  await startDaemon();
  installPlugins(['mcp-hub']);
  await startHub('silent-provider');

  const name = 'slow-agy';
  const t0 = Date.now();
  const newRes = runCmd(nexusBin(), launchArgsFor('agy', 'headless', name), { timeoutMs: 75_000 });
  const newMs = Date.now() - t0;
  const mNew = (await waitMemberPresence(name, 'online', 5_000)).member;
  const newBaseOk = newRes.status === 0 && mNew?.presence === 'online' && newMs >= 19_000 && newMs <= 40_000;
  let newPrompt = { ok: false, detail: 'skipped' };
  if (newBaseOk) {
    newPrompt = await verifyPromptRoundTrip(mNew, 'agy', 'headless', 'slow20-new');
  }
  const newOk = newBaseOk && newPrompt.ok;
  recordResult(
    caseName,
    'agy-headless:new',
    newOk,
    newMs,
    newOk
      ? `20s load succeeded under silent hub in ${newMs}ms; ${newPrompt.detail}`
      : `rc=${newRes.status} presence=${mNew?.presence ?? 'missing'} prompt=${newPrompt.detail} msg=${(newRes.stderr || newRes.stdout).trim().slice(0, 220)}`,
  );

  if (mNew?.sessionId) {
    await rpc({ mode: 'command', commandId: `cmd_stop_slow_${Date.now()}`, kind: 'harness.stop', params: { sessionId: mNew.sessionId } });
    await waitMemberStopped(name, 10_000);

    const tRes = Date.now();
    const resCmd = runCmd(nexusBin(), ['resume', '--json', name], { timeoutMs: 75_000 });
    const resMs = Date.now() - tRes;
    const mRes = (await waitMemberPresence(name, 'online', 5_000)).member;
    const resBaseOk = resCmd.status === 0 && mRes?.presence === 'online' && resMs >= 19_000 && resMs <= 40_000;
    let resPrompt = { ok: false, detail: 'skipped' };
    if (resBaseOk) {
      resPrompt = await verifyPromptRoundTrip(mRes, 'agy', 'headless', 'slow20-resume');
    }
    const resOk = resBaseOk && resPrompt.ok;
    recordResult(
      caseName,
      'agy-headless:resume',
      resOk,
      resMs,
      resOk
        ? `20s resume succeeded under silent hub in ${resMs}ms; ${resPrompt.detail}`
        : `rc=${resCmd.status} presence=${mRes?.presence ?? 'missing'} prompt=${resPrompt.detail} msg=${(resCmd.stderr || resCmd.stdout).trim().slice(0, 220)}`,
    );
  }
}

// ---------------------------------------------------------------------------
// Program that needs 70s to start (25s initialize + 45s session/new or session/resume)
// Proves the ~60s stale-runtime sweeper does not retire the agent while still starting.
// ---------------------------------------------------------------------------
async function runSlowStart70s() {
  const caseName = 'slow-70s-start';
  resetHome({ initDelayMs: 25_000, loadDelayMs: 45_000 });
  await startDaemon();
  installPlugins(['mcp-hub']);
  await startHub('healthy');

  const name = 'slow-boot-agy';
  const logOff = daemonLogSize();
  const tNew = Date.now();
  const newRes = runCmd(nexusBin(), launchArgsFor('agy', 'headless', name), { timeoutMs: 120_000 });
  const newMs = Date.now() - tNew;
  const mNew = (await waitMemberPresence(name, 'online', 5_000)).member;
  const newBaseOk = newRes.status === 0 && mNew?.presence === 'online' && newMs >= 69_000 && newMs <= 95_000;
  let newPrompt = { ok: false, detail: 'skipped' };
  if (newBaseOk) {
    newPrompt = await verifyPromptRoundTrip(mNew, 'agy', 'headless', 'slow70-new');
  }
  const newOk = newBaseOk && newPrompt.ok;
  const logSlice = readDaemonLogSince(logOff)
    .split('\n')
    .filter((l) => /ERROR|WARN|sweep|retire|binding|timeout/i.test(l))
    .slice(-4)
    .join(' | ');
  recordResult(
    caseName,
    'agy-headless:new',
    newOk,
    newMs,
    newOk
      ? `70s slow start survived sweeper and came online in ${newMs}ms; ${newPrompt.detail}`
      : `rc=${newRes.status} presence=${mNew?.presence ?? 'missing'} prompt=${newPrompt.detail} msg=${(newRes.stderr || newRes.stdout).trim().slice(0, 220)} log=${logSlice.slice(0, 240)}`,
  );

  // If 70s `new` failed (e.g. sweeper retired it), seed a clean session quickly so 70s `resume` and `comeback` are ALSO tested!
  let activeMember = mNew;
  if (!newOk || !activeMember?.sessionId) {
    setupStandins({ initDelayMs: 0, loadDelayMs: 0 });
    const seedName = `${name}-seed`;
    const seed = runCmd(nexusBin(), launchArgsFor('agy', 'headless', seedName), { timeoutMs: 30_000 });
    if (seed.status !== 0) {
      throw new Error(`clean seed for 70s resume failed: ${(seed.stderr || seed.stdout).trim()}`);
    }
    activeMember = (await waitMemberPresence(seedName, 'online', 10_000)).member;
    setupStandins({ initDelayMs: 25_000, loadDelayMs: 45_000 });
  }
  const activeName = activeMember.name;

  // STOP
  await rpc({ mode: 'command', commandId: `cmd_stop_70s_${Date.now()}`, kind: 'harness.stop', params: { sessionId: activeMember.sessionId } });
  await waitMemberStopped(activeName, 10_000);

  // RESUME (70s slow resume) + prompt round-trip
  const resLogOff = daemonLogSize();
  const tRes = Date.now();
  const resCmd = runCmd(nexusBin(), ['resume', '--json', activeName], { timeoutMs: 120_000 });
  const resMs = Date.now() - tRes;
  const mRes = (await waitMemberPresence(activeName, 'online', 5_000)).member;
  const resBaseOk = resCmd.status === 0 && mRes?.presence === 'online' && resMs >= 69_000 && resMs <= 95_000;
  let resPrompt = { ok: false, detail: 'skipped' };
  if (resBaseOk) {
    resPrompt = await verifyPromptRoundTrip(mRes, 'agy', 'headless', 'slow70-resume');
  }
  const resOk = resBaseOk && resPrompt.ok;
  const resLog = readDaemonLogSince(resLogOff)
    .split('\n')
    .filter((l) => /ERROR|WARN|sweep|retire|binding|timeout/i.test(l))
    .slice(-4)
    .join(' | ');
  recordResult(
    caseName,
    'agy-headless:resume',
    resOk,
    resMs,
    resOk
      ? `70s slow resume survived sweeper and came online in ${resMs}ms; ${resPrompt.detail}`
      : `rc=${resCmd.status} presence=${mRes?.presence ?? 'missing'} prompt=${resPrompt.detail} msg=${(resCmd.stderr || resCmd.stdout).trim().slice(0, 220)} log=${resLog.slice(0, 240)}`,
  );

  // Ensure live before 70s comeback test
  let beforeCb = mRes;
  if (!resOk || beforeCb?.presence !== 'online') {
    setupStandins({ initDelayMs: 0, loadDelayMs: 0 });
    runCmd(nexusBin(), ['resume', '--json', activeName], { timeoutMs: 30_000 });
    beforeCb = (await waitMemberPresence(activeName, 'online', 10_000)).member;
    setupStandins({ initDelayMs: 25_000, loadDelayMs: 45_000 });
  }

  // COMEBACK after Nexus restarts (70s slow startup revive) + prompt round-trip
  if (beforeCb?.presence === 'online') {
    stopDaemon();
    const cbLogOff = daemonLogSize();
    const tCb = Date.now();
    await startDaemon();
    let revived = false;
    let cbMember = null;
    let cbPrompt = { ok: false, detail: 'never came online' };
    while (Date.now() - tCb < 105_000) {
      cbMember = await findMember(activeName);
      if (journalSawOpen('agy', 'headless', tCb, true) && cbMember?.presence === 'online') {
        cbPrompt = await verifyPromptRoundTrip(cbMember, 'agy', 'headless', 'slow70-comeback', { timeoutMs: 10_000 });
        if (cbPrompt.ok) {
          revived = true;
          break;
        }
      }
      await sleep(500);
    }
    const cbMs = Date.now() - tCb;
    const cbOk = revived && cbMs >= 69_000 && cbMs <= 105_000;
    const cbLog = readDaemonLogSince(cbLogOff)
      .split('\n')
      .filter((l) => /ERROR|WARN|sweep|retire|binding|timeout/i.test(l))
      .slice(-4)
      .join(' | ');
    recordResult(
      caseName,
      'agy-headless:comeback',
      cbOk,
      cbMs,
      cbOk
        ? `70s slow comeback survived sweeper and came online in ${cbMs}ms; ${cbPrompt.detail}`
        : `revived=${revived} presence=${cbMember?.presence ?? 'missing'} prompt=${cbPrompt.detail} log=${cbLog.slice(0, 240)}`,
    );
  }
}

// ---------------------------------------------------------------------------
// Switch account (synthetic isolated accounts, zero real logins)
// Proves the restarted process actually boots under accB's isolated home (not accA or /work)
// AND answers a token prompt under the switched account.
// ---------------------------------------------------------------------------
function envRunsUnderAccount(startEntry, accountId) {
  if (!startEntry) return false;
  if (startEntry.proxyPlaceholderAccountId === accountId) return true;
  const expectedFragment = `/accounts/homes/${accountId}`;
  const paths = [
    startEntry.home || '',
    startEntry.claudeConfigDir || '',
    startEntry.codexHome || '',
    startEntry.xdgConfigHome || '',
    startEntry.xdgDataHome || '',
    startEntry.antigravityHome || '',
  ];
  return paths.some((p) => p.includes(expectedFragment));
}

async function runSwitchAccount() {
  const caseName = 'switch-account';
  resetHome();
  await startDaemon();
  installPlugins(['mcp-hub', 'proxy', 'accounts', 'identities']);
  await startHub('healthy');
  await startGateway();

  for (const spec of HARNESS_SPECS) {
    const name = `acct-${spec.id}`;
    const launchRes = runCmd(nexusBin(), launchArgsFor(spec.id, 'headless', name), { timeoutMs: 30_000 });
    const m = (await waitMemberPresence(name, 'online', 5_000)).member;
    if (launchRes.status !== 0 || !m?.agentId) {
      recordResult(caseName, `${spec.id}:seed`, false, launchRes.elapsedMs, (launchRes.stderr || launchRes.stdout).trim().slice(0, 200));
      continue;
    }

    const addAcct = (label) => {
      const r = runCmd(
        accountsBin(),
        ['--nexus-home', NEXUS_HOME, 'add', '--harness', spec.accountHarness, '--label', label, '--isolated', '--json'],
        { timeoutMs: 10_000 },
      );
      if (r.status !== 0) throw new Error(`accounts add ${spec.accountHarness}/${label} failed: ${r.stderr || r.stdout}`);
      const acc = JSON.parse(r.stdout);
      const acctHome = `${NEXUS_HOME}/accounts/homes/${acc.id}`;
      fs.mkdirSync(acctHome, { recursive: true, mode: 0o700 });
      if (spec.accountHarness === 'claude') {
        fs.writeFileSync(
          `${acctHome}/.credentials.json`,
          JSON.stringify({
            claudeAiOauth: {
              accessToken: `standin-${label}`,
              refreshToken: `standin-ref-${label}`,
              expiresAt: 9_999_999_999_000,
            },
          }) + '\n',
          { mode: 0o600 },
        );
      } else if (spec.accountHarness === 'codex') {
        fs.writeFileSync(
          `${acctHome}/auth.json`,
          JSON.stringify({
            tokens: { access_token: `standin-${label}`, refresh_token: `standin-ref-${label}` },
          }) + '\n',
          { mode: 0o600 },
        );
      } else if (spec.accountHarness === 'opencode') {
        fs.mkdirSync(`${acctHome}/.local/share/opencode`, { recursive: true, mode: 0o700 });
        fs.writeFileSync(
          `${acctHome}/.local/share/opencode/auth.json`,
          JSON.stringify({ openai: { type: 'api', key: `standin-${label}` } }) + '\n',
          { mode: 0o600 },
        );
      }
      const res = runCmd(accountsBin(), ['--nexus-home', NEXUS_HOME, 'resume', acc.id, '--json'], { timeoutMs: 10_000 });
      if (res.status !== 0) throw new Error(`accounts resume ${acc.id} failed: ${res.stderr || res.stdout}`);
      return acc;
    };

    const t0 = Date.now();
    try {
      const accA = addAcct(`${spec.id}-alpha`);
      const accB = addAcct(`${spec.id}-beta`);

      const attachFirst = await gatewayFetch(`/api/v1/identities/${m.agentId}/accounts/attach`, {
        method: 'POST',
        body: { accountId: accA.id, replace: true },
      });
      const attachSecond = await gatewayFetch(`/api/v1/identities/${m.agentId}/accounts/attach`, {
        method: 'POST',
        body: { accountId: accB.id, replace: true },
      });

      // Verify pre-switch prompt round-trip (establishes real VerifiedIdle without swallowing errors)
      const prePrompt = await verifyPromptRoundTrip(m, spec.id, 'headless', `acct-pre-${spec.id}`);
      if (!prePrompt.ok) {
        recordResult(caseName, `${spec.id}:switch`, false, Date.now() - t0, `pre-switch prompt failed: ${prePrompt.detail}`);
        continue;
      }

      // Restart agent so it boots under the switched account profile (accB)
      const tRestart = Date.now();
      const rstRes = await rpc(
        {
          mode: 'command',
          commandId: `cmd_acct_rst_${spec.id}_${Date.now()}`,
          kind: 'harness.restart',
          params: { sessionId: m.sessionId },
        },
        { timeoutMs: 30_000 },
      );
      const after = (await waitMemberPresence(name, 'online', 8_000)).member;
      const startEntries = readJournalSince(tRestart - 500).filter(
        (e) => e.harness === spec.id && e.mode === 'headless' && e.event === 'start',
      );
      const lastStart = startEntries[startEntries.length - 1] || null;
      const onAccB = envRunsUnderAccount(lastStart, accB.id) && !envRunsUnderAccount(lastStart, accA.id);

      let postPrompt = { ok: false, detail: 'skipped' };
      if (!rstRes.error && after?.presence === 'online' && onAccB) {
        postPrompt = await verifyPromptRoundTrip(after, spec.id, 'headless', `acct-post-${spec.id}`);
      }

      const ms = Date.now() - t0;
      const ok =
        attachFirst.status === 200 &&
        attachSecond.status === 200 &&
        !rstRes.error &&
        after?.presence === 'online' &&
        onAccB &&
        postPrompt.ok &&
        ms <= FAST_START_LIMIT_MS + 4_000;
      recordResult(
        caseName,
        `${spec.id}:switch`,
        ok,
        ms,
        ok
          ? `switched ${accA.id} -> ${accB.id}, verified isolated home in restarted process, ${postPrompt.detail}`
          : `attachFirst=${attachFirst.status} attachSecond=${attachSecond.status} rstErr=${JSON.stringify(rstRes.error)} presence=${after?.presence ?? 'missing'} onAccB=${onAccB} startEnv=${JSON.stringify(
              lastStart
                ? {
                    home: lastStart.home,
                    claudeConfigDir: lastStart.claudeConfigDir,
                    codexHome: lastStart.codexHome,
                    xdgConfigHome: lastStart.xdgConfigHome,
                    xdgDataHome: lastStart.xdgDataHome,
                  }
                : null,
            )} postPrompt=${postPrompt.detail}`,
      );
    } catch (err) {
      recordResult(caseName, `${spec.id}:switch`, false, Date.now() - t0, String(err?.message || err).slice(0, 220));
    }
  }
}

// ---------------------------------------------------------------------------
// Install over a running Nexus: executes the REAL installer (/opt/installer.sh --install --yes)
// inside the sealed container via a container-local systemctl shim over the live daemon + gateway,
// verifies symlink swap + pre-switch backup + new daemon exe + all 3 agents online & answering prompts!
// ---------------------------------------------------------------------------
function installContainerSystemctlShim(stateRoot) {
  const shimDir = '/work/svc-state';
  fs.mkdirSync(shimDir, { recursive: true });
  const envExports = [
    `export HOME=/work`,
    `export NEXUS_HOME=${NEXUS_HOME}`,
    `export PATH="${STANDIN_BIN_DIR}:${stateRoot}/current/runtime/bin:/usr/local/bin:/usr/bin:/bin"`,
    `export NEXUS_CLAUDE_BIN="${process.env.NEXUS_CLAUDE_BIN}"`,
    `export NEXUS_CLAUDE_ACP_CMD="${process.env.NEXUS_CLAUDE_ACP_CMD}"`,
    `export NEXUS_CODEX_BIN="${process.env.NEXUS_CODEX_BIN}"`,
    `export NEXUS_CODEX_ACP_CMD="${process.env.NEXUS_CODEX_ACP_CMD}"`,
    `export NEXUS_OPENCODE_BIN="${process.env.NEXUS_OPENCODE_BIN}"`,
    `export NEXUS_AGY_BIN="${process.env.NEXUS_AGY_BIN}"`,
    `export NEXUS_GATEWAY_NODE=/usr/local/bin/node`,
    `export NEXUS_GATEWAY_DISCOVERY=write`,
  ].join('\n');

  writeWrapper(
    'systemctl',
    `#!/usr/bin/env bash
set -euo pipefail
STATE_ROOT="${stateRoot}"
CURRENT_LINK="\${STATE_ROOT}/current"
SVC_DIR="${shimDir}"
mkdir -p "\${SVC_DIR}"
${envExports}

# Strip --user, --no-block, and --quiet flags
QUIET=0
ARGS=()
for a in "$@"; do
  case "$a" in
    --user|--no-block) ;;
    --quiet|-q) QUIET=1 ;;
    *) ARGS+=("$a") ;;
  esac
done
CMD="\${ARGS[0]:-}"

pid_file() { echo "\${SVC_DIR}/$1.pid"; }
is_running() {
  local pf; pf="$(pid_file "$1")"
  [[ -f "$pf" ]] || return 1
  local pid; pid="$(cat "$pf" 2>/dev/null || true)"
  [[ "$pid" =~ ^[1-9][0-9]*$ ]] && kill -0 "$pid" 2>/dev/null
}

case "$CMD" in
  daemon-reload)
    exit 0
    ;;
  show)
    SVC="\${ARGS[\${#ARGS[@]}-1]}"
    if is_running "$SVC"; then
      PID="$(cat "$(pid_file "$SVC")")"
      printf 'ActiveState=active\\nSubState=running\\nMainPID=%s\\n' "$PID"
    else
      printf 'ActiveState=inactive\\nSubState=dead\\nMainPID=0\\n'
    fi
    exit 0
    ;;
  is-active)
    ALL_OK=0
    for svc in "\${ARGS[@]:1}"; do
      if is_running "$svc"; then
        [[ "$QUIET" == "1" ]] || echo "active"
      else
        [[ "$QUIET" == "1" ]] || echo "inactive"
        ALL_OK=3
      fi
    done
    exit "$ALL_OK"
    ;;
  cat)
    for svc in "\${ARGS[@]:1}"; do
      case "$svc" in
        nexus-daemon.service|nexus-gateway.service|nexus-mcp-hub.service)
          echo "# container shim unit $svc"
          ;;
        *)
          exit 1
          ;;
      esac
    done
    exit 0
    ;;
  restart)
    "$0" --user stop "\${ARGS[@]:1}"
    "$0" --user start "\${ARGS[@]:1}"
    exit 0
    ;;
  start)
    for fd in /proc/$$/fd/*; do
      fd="\${fd##*/}"
      if [[ "$fd" =~ ^[0-9]+$ ]] && (( fd > 2 )); then
        eval "exec \${fd}>&-" 2>/dev/null || true
      fi
    done
    for svc in "\${ARGS[@]:1}"; do
      if is_running "$svc"; then continue; fi
      CUR_REAL="$(readlink -f -- "\${CURRENT_LINK}")"
      if [[ "$svc" == "nexus-daemon.service" ]]; then
        export NEXUS_GATEWAY_BIN="\${CUR_REAL}/runtime/gateway/scripts/nexus-gateway.mjs"
        nohup "\${CUR_REAL}/runtime/bin/nexus" daemon run >>"${NEXUS_HOME}/daemon.log" 2>&1 </dev/null &
        echo "$!" > "$(pid_file "$svc")"
      elif [[ "$svc" == "nexus-gateway.service" ]]; then
        nohup /usr/local/bin/node "\${CUR_REAL}/runtime/gateway/scripts/nexus-gateway.mjs" >>/work/gw.log 2>&1 </dev/null &
        echo "$!" > "$(pid_file "$svc")"
      elif [[ "$svc" == "nexus-mcp-hub.service" ]]; then
        mkdir -p "${NEXUS_HOME}/mcp-hub" && chmod 700 "${NEXUS_HOME}/mcp-hub"
        nohup "\${CUR_REAL}/runtime/bin/nexus-mcp-hub" run --nexus-home "${NEXUS_HOME}" --state-dir "${NEXUS_HOME}/mcp-hub" --bind 127.0.0.1:0 --no-playwright >>/work/mcp-hub.log 2>&1 </dev/null &
        echo "$!" > "$(pid_file "$svc")"
      else
        echo "unsupported service: $svc" >&2
        exit 1
      fi
    done
    exit 0
    ;;
  stop)
    for svc in "\${ARGS[@]:1}"; do
      pf="$(pid_file "$svc")"
      if is_running "$svc"; then
        pid="$(cat "$pf")"
        kill -TERM "$pid" 2>/dev/null || true
        for _ in $(seq 1 50); do
          kill -0 "$pid" 2>/dev/null || break
          sleep 0.1
        done
        if kill -0 "$pid" 2>/dev/null; then
          kill -KILL "$pid" 2>/dev/null || true
        fi
      fi
      rm -f "$pf"
      if [[ "$svc" == "nexus-gateway.service" ]]; then
        rm -f "${NEXUS_HOME}/gateway.json"
      elif [[ "$svc" == "nexus-daemon.service" ]]; then
        rm -f "${NEXUS_HOME}/daemon-ipc.sock"
      fi
    done
    exit 0
    ;;
  *)
    echo "unsupported systemctl command: $*" >&2
    exit 1
    ;;
esac
`,
  );
}

async function runInstallOverRunning() {
  const caseName = 'install-over-running';
  resetHome();

  if (!fs.existsSync('/opt/installer.sh')) {
    recordResult(
      caseName,
      'upgrade-in-place',
      false,
      0,
      'no installer mounted at /opt/installer.sh (pass --installer <install-nexus-*.sh>)',
    );
    return;
  }

  const installerSrc = fs.readFileSync('/opt/installer.sh', 'utf8');
  const relMatch = installerSrc.match(/^RELEASE_ID="([^"]+)"/m);
  const rbMatch = installerSrc.match(/^ROLLBACK_ID="([^"]+)"/m);
  if (!relMatch || !rbMatch) {
    recordResult(caseName, 'upgrade-in-place', false, 0, 'could not parse RELEASE_ID/ROLLBACK_ID from /opt/installer.sh');
    return;
  }
  const releaseId = relMatch[1];
  const rollbackId = rbMatch[1];

  const stateRoot = '/work/state';
  const rollbackDir = `${stateRoot}/${rollbackId}`;
  const releaseDir = `${stateRoot}/${releaseId}`;
  const currentLink = `${stateRoot}/current`;

  // Seed a live running baseline release at ROLLBACK_ID (from --baseline-stage if mounted, else NEXUS_STAGE_RO) and point `current` to it.
  fs.mkdirSync(rollbackDir, { recursive: true, mode: 0o700 });
  const cpBase = runCmd('cp', ['-a', NEXUS_BASELINE_STAGE_RO, `${rollbackDir}/runtime`], { timeoutMs: 30_000 });
  if (cpBase.status !== 0) {
    recordResult(caseName, 'upgrade-in-place', false, cpBase.elapsedMs, `seed baseline copy failed: ${cpBase.stderr.slice(0, 200)}`);
    return;
  }
  fs.symlinkSync(rollbackDir, currentLink);
  pointActiveStage(`${currentLink}/runtime`);
  installContainerSystemctlShim(stateRoot);

  // Start baseline daemon + gateway via systemctl shim (exact same lifecycle the real installer controls!)
  const startBaseDaemon = runCmd(`${STANDIN_BIN_DIR}/systemctl`, ['--user', 'start', 'nexus-daemon.service'], { timeoutMs: 15_000 });
  if (startBaseDaemon.status !== 0) {
    recordResult(caseName, 'upgrade-in-place', false, 0, `baseline daemon start failed: ${startBaseDaemon.stderr}`);
    return;
  }
  // Wait for baseline daemon IPC ready
  {
    const deadline = Date.now() + 15_000;
    let ready = false;
    while (Date.now() < deadline) {
      if (fs.existsSync(`${NEXUS_HOME}/daemon-ipc-endpoint.json`) && fs.existsSync(`${NEXUS_HOME}/daemon-ipc.sock`)) {
        try {
          const ping = await rpc({ mode: 'query', method: 'local.operator.token', params: null }, { timeoutMs: 3000 });
          if (!ping.error) {
            ready = true;
            break;
          }
        } catch {}
      }
      await sleep(200);
    }
    if (!ready) {
      recordResult(caseName, 'upgrade-in-place', false, 0, `baseline daemon did not become ready: ${logTail(`${NEXUS_HOME}/daemon.log`)}`);
      return;
    }
  }

  installPlugins(['mcp-hub', 'proxy', 'accounts', 'identities']);

  // Start baseline MCP Hub via systemctl shim so the installer sees nexus-mcp-hub.service active
  // and must restart it onto the newly installed binary.
  const startBaseHub = runCmd(`${STANDIN_BIN_DIR}/systemctl`, ['--user', 'start', 'nexus-mcp-hub.service'], { timeoutMs: 15_000 });
  if (startBaseHub.status !== 0) {
    recordResult(caseName, 'upgrade-in-place', false, 0, `baseline hub start failed: ${startBaseHub.stderr}`);
    return;
  }
  let preHubPid = 0;
  let preHubExe = '';
  {
    const deadline = Date.now() + 10_000;
    while (Date.now() < deadline) {
      try {
        const h = await hubRpc('health', {}, { timeoutMs: 2_000 });
        if (h?.result?.ready && h?.result?.pid) {
          preHubPid = Number(h.result.pid);
          try {
            preHubExe = fs.readlinkSync(`/proc/${preHubPid}/exe`);
          } catch {}
          break;
        }
      } catch {}
      await sleep(150);
    }
    if (!preHubPid) {
      recordResult(caseName, 'upgrade-in-place', false, 0, `baseline hub did not become healthy: ${logTail('/work/mcp-hub.log')}`);
      return;
    }
  }

  const startBaseGw = runCmd(`${STANDIN_BIN_DIR}/systemctl`, ['--user', 'start', 'nexus-gateway.service'], { timeoutMs: 15_000 });
  if (startBaseGw.status !== 0) {
    recordResult(caseName, 'upgrade-in-place', false, 0, `baseline gateway start failed: ${startBaseGw.stderr}`);
    return;
  }
  {
    const deadline = Date.now() + 20_000;
    let gwReady = false;
    while (Date.now() < deadline) {
      try {
        const res = await fetch('http://127.0.0.1:4100/api/v1/health');
        if (res.ok) {
          gwReady = true;
          break;
        }
      } catch {}
      await sleep(250);
    }
    if (!gwReady) {
      recordResult(caseName, 'upgrade-in-place', false, 0, `baseline gateway did not become healthy: ${logTail('/work/gw.log')}`);
      return;
    }
  }

  const cohort = [
    { harness: 'agy', mode: 'headless', name: 'upg-agy-hl' },
    { harness: 'claude', mode: 'headless', name: 'upg-claude-hl' },
    { harness: 'claude', mode: 'headed', name: 'upg-claude-hd' },
  ];

  for (const a of cohort) {
    const r = runCmd(nexusBin(), launchArgsFor(a.harness, a.mode, a.name), { timeoutMs: 30_000 });
    const m = (await waitMemberPresence(a.name, 'online', 5_000)).member;
    if (r.status !== 0 || m?.presence !== 'online') {
      recordResult(caseName, `${a.name}:seed`, false, r.elapsedMs, (r.stderr || r.stdout).trim().slice(0, 200));
      return;
    }
    const preP = await verifyPromptRoundTrip(m, a.harness, a.mode, `upg-pre-${a.name}`);
    if (!preP.ok) {
      recordResult(caseName, `${a.name}:seed`, false, preP.elapsedMs, `pre-upgrade prompt failed: ${preP.detail}`);
      return;
    }
  }

  // Execute the REAL installer script over the running Nexus!
  const t0 = Date.now();
  const instRes = runCmd('bash', ['/opt/installer.sh', '--install', '--yes'], {
    timeoutMs: 180_000,
    env: {
      ...process.env,
      NEXUS_STAGED_RUNTIME: NEXUS_STAGE_RO,
      NEXUS_STATE_ROOT: stateRoot,
      NEXUS_HOME,
      NEXUS_WAIT_TIMEOUT_SECS: '60',
      NEXUS_PROGRESS_INTERVAL_SECS: '5',
      PATH: `${STANDIN_BIN_DIR}:${currentLink}/runtime/bin:/usr/local/bin:/usr/bin:/bin`,
    },
  });

  if (instRes.status !== 0) {
    const outTail = `${instRes.stdout}\n${instRes.stderr}`.trim().slice(-600);
    recordResult(
      caseName,
      'upgrade-in-place',
      false,
      Date.now() - t0,
      `real installer failed (rc=${instRes.status}): ${outTail}`,
    );
    return;
  }

  // Verify symlink switched to RELEASE_ID and pre-switch backup was created
  const resolvedCurrent = fs.realpathSync(currentLink);
  const expectedRelease = fs.realpathSync(releaseDir);
  const switchedOk = resolvedCurrent === expectedRelease;
  const backups = fs.readdirSync(releaseDir).filter((f) => f.startsWith('pre-switch-backup-'));
  const backupOk = backups.length > 0;
  const targetStagePlugins = snapshotStagePlugins(NEXUS_STAGE_RO);
  const postUpgradePlugins = snapshotInstalledPlugins();
  const pluginUpgradeErrors = comparePluginsAgainstStage(postUpgradePlugins, targetStagePlugins);

  // Wait for all 3 agents to come back online and verify EVERY agent answers a fresh token prompt!
  const deadline = Date.now() + 25_000;
  while (Date.now() < deadline) {
    let allRevived = true;
    for (const a of cohort) {
      const m = await findMember(a.name);
      if (!m || m.presence !== 'online' || !journalSawOpen(a.harness, a.mode, t0, true)) {
        allRevived = false;
        break;
      }
    }
    if (allRevived) break;
    await sleep(250);
  }
  const elapsedMs = Date.now() - t0;

  const registered = new Set(listAllRegisteredAgents().map((a) => a.name));
  const missing = cohort.filter((a) => !registered.has(a.name)).map((a) => a.name);
  const offline = [];
  const promptFailed = [];
  for (const a of cohort) {
    const m = await findMember(a.name);
    if (!m || m.presence !== 'online') {
      offline.push(`${a.name}(${m?.presence ?? 'missing'})`);
    } else {
      const p = await verifyPromptRoundTrip(m, a.harness, a.mode, `upg-post-${a.name}`);
      if (!p.ok) promptFailed.push(`${a.name}(${p.detail})`);
    }
  }

  // Verify the Hub running after install is really the NEW release's binary (restarted PID + exe in releaseDir).
  {
    const tHub = Date.now();
    let postHubPid = 0;
    let postHubExe = '';
    let postHubReady = false;
    const hubDeadline = Date.now() + 10_000;
    while (Date.now() < hubDeadline) {
      try {
        const h = await hubRpc('health', {}, { timeoutMs: 2_000 });
        if (h?.result?.ready && h?.result?.pid) {
          postHubPid = Number(h.result.pid);
          postHubReady = true;
          try {
            postHubExe = fs.readlinkSync(`/proc/${postHubPid}/exe`);
          } catch {}
          if (postHubPid !== preHubPid && postHubExe.startsWith(`${releaseDir}/`)) {
            break;
          }
        }
      } catch {}
      await sleep(200);
    }
    const hubUpgradedOk =
      postHubReady &&
      postHubPid > 0 &&
      postHubPid !== preHubPid &&
      postHubExe.startsWith(`${releaseDir}/`);
    recordResult(
      caseName,
      'new-hub-running',
      hubUpgradedOk,
      Date.now() - tHub,
      hubUpgradedOk
        ? `hub restarted onto new binary (pid ${preHubPid} -> ${postHubPid}, exe=${postHubExe})`
        : `prePid=${preHubPid} preExe=${preHubExe} postPid=${postHubPid} postExe=${postHubExe} ready=${postHubReady} expectedPrefix=${releaseDir}/`,
    );
  }

  // Cleanly stop shim-managed services before leaving case
  runCmd(`${STANDIN_BIN_DIR}/systemctl`, ['--user', 'stop', 'nexus-gateway.service', 'nexus-daemon.service', 'nexus-mcp-hub.service'], { timeoutMs: 15_000 });

  const ok =
    switchedOk &&
    backupOk &&
    missing.length === 0 &&
    offline.length === 0 &&
    promptFailed.length === 0 &&
    pluginUpgradeErrors.length === 0;
  recordResult(
    caseName,
    'upgrade-in-place',
    ok,
    elapsedMs,
    ok
      ? `real installer (${releaseId}) upgraded over running Nexus in ${elapsedMs}ms (backup=${backups[0]}); all ${cohort.length} agents online and answered prompts, ${postUpgradePlugins.byId.size} plugins version+sha256 verified, 0 missing`
      : `switchedOk=${switchedOk} backupOk=${backupOk} missing=[${missing.join(',')}] offline=[${offline.join(',')}] promptFailed=[${promptFailed.join('; ')}] pluginErrors=[${pluginUpgradeErrors.join('; ')}]`,
  );
}

function sha256File(filePath) {
  return crypto.createHash('sha256').update(fs.readFileSync(filePath)).digest('hex');
}

function collectDirFileHashes(rootDir) {
  const out = {};
  const walk = (rel) => {
    const abs = rel ? path.join(rootDir, rel) : rootDir;
    let entries;
    try {
      entries = fs.readdirSync(abs, { withFileTypes: true });
    } catch {
      return;
    }
    for (const ent of entries) {
      const childRel = rel ? `${rel}/${ent.name}` : ent.name;
      const childAbs = path.join(rootDir, childRel);
      if (ent.isDirectory()) {
        walk(childRel);
      } else if (ent.isFile()) {
        out[childRel] = sha256File(childAbs);
      }
    }
  };
  walk('');
  return out;
}

function readPluginDirRecord(pluginDir) {
  const manifestPath = path.join(pluginDir, 'nexus-plugin.json');
  if (!fs.existsSync(manifestPath)) return null;
  const manifest = JSON.parse(fs.readFileSync(manifestPath, 'utf8'));
  const allFiles = collectDirFileHashes(pluginDir);
  const payloadFiles = {};
  for (const [relPath, hash] of Object.entries(allFiles)) {
    if (relPath === 'nexus-plugin.json') continue;
    payloadFiles[relPath] = hash;
  }
  return {
    id: String(manifest.id || path.basename(pluginDir)),
    version: String(manifest.version || ''),
    binary: manifest.binary ? String(manifest.binary) : null,
    manifestFiles: manifest.files && typeof manifest.files === 'object' ? manifest.files : {},
    files: payloadFiles,
  };
}

function snapshotStagePlugins(stageDir) {
  const pluginsRoot = path.join(stageDir, 'plugins');
  const map = new Map();
  if (!fs.existsSync(pluginsRoot)) return map;
  for (const ent of fs.readdirSync(pluginsRoot, { withFileTypes: true })) {
    if (!ent.isDirectory()) continue;
    const rec = readPluginDirRecord(path.join(pluginsRoot, ent.name));
    if (rec) map.set(rec.id, rec);
  }
  return map;
}

function snapshotInstalledPlugins() {
  const pluginsRoot = path.join(NEXUS_HOME, 'plugins');
  const byId = new Map();
  const issues = [];

  const cliRes = runCmd(nexusBin(), ['plugins', 'list', '--json'], { timeoutMs: 15_000 });
  const cliById = new Map();
  if (cliRes.status !== 0) {
    issues.push(`plugins list --json failed (rc=${cliRes.status}): ${(cliRes.stderr || cliRes.stdout).trim().slice(0, 160)}`);
  } else {
    try {
      const parsed = JSON.parse(cliRes.stdout || '{}');
      const arr = Array.isArray(parsed)
        ? parsed
        : Array.isArray(parsed?.plugins)
          ? parsed.plugins
          : Array.isArray(parsed?.items)
            ? parsed.items
            : [];
      for (const item of arr) {
        if (item && typeof item.id === 'string') {
          cliById.set(item.id, item);
        }
      }
    } catch (err) {
      issues.push(`plugins list --json parse failed: ${err?.message || err}`);
    }
  }

  if (fs.existsSync(pluginsRoot)) {
    for (const ent of fs.readdirSync(pluginsRoot, { withFileTypes: true })) {
      if (!ent.isDirectory()) continue;
      const rec = readPluginDirRecord(path.join(pluginsRoot, ent.name));
      if (!rec) continue;
      for (const [relPath, expectedHash] of Object.entries(rec.manifestFiles)) {
        if (relPath === 'nexus-plugin.json') continue;
        const actualHash = rec.files[relPath];
        if (!actualHash) {
          issues.push(`${rec.id}:missing-manifest-file(${relPath})`);
        } else if (actualHash !== expectedHash) {
          issues.push(`${rec.id}:manifest-file-corrupt(${relPath})`);
        }
      }
      byId.set(rec.id, rec);
    }
  }

  for (const [id, cliItem] of cliById.entries()) {
    const disk = byId.get(id);
    if (!disk) {
      // Built-in daemon services such as gateway appear in plugins list without a plugins/<id> directory.
      continue;
    }
    const cliVer = cliItem.manifest?.version ?? cliItem.version;
    if (cliVer && String(cliVer) !== disk.version) {
      issues.push(`${id}:cli-version(${cliVer})!=disk-version(${disk.version})`);
    }
  }

  return { byId, cliById, issues };
}

function comparePluginsAgainstStage(installedSnap, stageMap) {
  const errors = [...installedSnap.issues];
  for (const [id, disk] of installedSnap.byId.entries()) {
    const staged = stageMap.get(id);
    if (!staged) continue;
    if (disk.version !== staged.version) {
      errors.push(`${id}:version(${disk.version})!=stage(${staged.version})`);
    }
    for (const [relPath, stagedHash] of Object.entries(staged.files)) {
      const diskHash = disk.files[relPath];
      if (!diskHash) {
        errors.push(`${id}:missing-file(${relPath})`);
      } else if (diskHash !== stagedHash) {
        errors.push(`${id}:checksum-mismatch(${relPath}:${diskHash.slice(0, 12)}!=stage:${stagedHash.slice(0, 12)})`);
      }
    }
  }
  return errors;
}

function comparePluginsExactSnapshot(actualSnap, expectedSnap) {
  const errors = [...actualSnap.issues];
  const allIds = new Set([...actualSnap.byId.keys(), ...expectedSnap.byId.keys()]);
  for (const id of [...allIds].sort()) {
    const actual = actualSnap.byId.get(id);
    const expected = expectedSnap.byId.get(id);
    if (actual && !expected) {
      errors.push(`${id}:unexpected-plugin-present-after-rollback(version=${actual.version})`);
      continue;
    }
    if (!actual && expected) {
      errors.push(`${id}:missing-plugin-after-rollback(expected=${expected.version})`);
      continue;
    }
    if (actual.version !== expected.version) {
      errors.push(`${id}:rollback-version(${actual.version})!=pre(${expected.version})`);
    }
    const fileKeys = new Set([...Object.keys(actual.files), ...Object.keys(expected.files)]);
    for (const relPath of [...fileKeys].sort()) {
      const aHash = actual.files[relPath];
      const eHash = expected.files[relPath];
      if (aHash !== eHash) {
        errors.push(`${id}:rollback-file(${relPath}:${(aHash || 'missing').slice(0, 12)}!=pre:${(eHash || 'missing').slice(0, 12)})`);
      }
    }
  }
  // Also ensure no newly added plugin remains registered in CLI `nexus plugins list --json`.
  for (const [id, item] of actualSnap.cliById.entries()) {
    if (!expectedSnap.cliById.has(id)) {
      errors.push(`${id}:unexpected-cli-plugin-after-rollback(version=${item?.manifest?.version ?? item?.version ?? 'unknown'})`);
    }
  }
  for (const id of expectedSnap.cliById.keys()) {
    if (!actualSnap.cliById.has(id)) {
      errors.push(`${id}:missing-cli-plugin-after-rollback`);
    }
  }
  return errors;
}

async function readGatewayOperatorToken() {
  const res = await rpc({ mode: 'query', method: 'local.operator.token', params: null }, { timeoutMs: 3_000 });
  if (res?.error) {
    throw new Error(`local.operator.token failed: ${res.error.message || JSON.stringify(res.error)}`);
  }
  const tok = typeof res?.result === 'string' ? res.result : res?.result?.token;
  if (!tok || typeof tok !== 'string') {
    throw new Error(`unexpected local.operator.token payload: ${JSON.stringify(res?.result)}`);
  }
  return tok;
}

async function readGatewayRetainedReplay(member, opToken, { idleMs = 900, maxMs = 4_000 } = {}) {
  const url =
    `http://127.0.0.1:4100/api/v1/agent-sessions/${encodeURIComponent(member.sessionId)}/events` +
    `?replay=retained&view=agui&agentId=${encodeURIComponent(member.agentId)}&expectedSessionId=${encodeURIComponent(member.sessionId)}`;
  const ac = new AbortController();
  let text = '';
  let idleTimer = null;
  const maxTimer = setTimeout(() => ac.abort(), maxMs);
  const bumpIdle = () => {
    if (idleTimer) clearTimeout(idleTimer);
    idleTimer = setTimeout(() => ac.abort(), idleMs);
  };
  try {
    const res = await fetch(url, {
      headers: { Authorization: `Bearer ${opToken}`, Accept: 'text/event-stream' },
      signal: ac.signal,
    });
    if (!res.ok || !res.body) {
      return { ok: false, status: res.status, text: '' };
    }
    bumpIdle();
    const reader = res.body.getReader();
    const dec = new TextDecoder();
    while (true) {
      const { value, done } = await reader.read();
      if (done) break;
      if (value && value.byteLength > 0) {
        text += dec.decode(value, { stream: true });
        bumpIdle();
      }
    }
    return { ok: true, status: res.status, text };
  } catch (err) {
    if (ac.signal.aborted) {
      return { ok: true, status: 200, text };
    }
    return { ok: false, status: 0, text, error: String(err?.message || err) };
  } finally {
    if (idleTimer) clearTimeout(idleTimer);
    clearTimeout(maxTimer);
  }
}

async function readGatewayRecordedHistory(member, opToken) {
  const url =
    `http://127.0.0.1:4100/api/v1/agent-sessions/${encodeURIComponent(member.sessionId)}/history` +
    `?agentId=${encodeURIComponent(member.agentId)}&expectedSessionId=${encodeURIComponent(member.sessionId)}&direction=before&limit=80`;
  try {
    const res = await fetch(url, {
      headers: { Authorization: `Bearer ${opToken}` },
      signal: AbortSignal.timeout(5_000),
    });
    const text = await res.text();
    return { ok: res.ok, status: res.status, text };
  } catch (err) {
    return { ok: false, status: 0, text: '', error: String(err?.message || err) };
  }
}

async function readDaemonSessionHistory(member) {
  try {
    const res = await rpc(
      {
        mode: 'query',
        method: 'session.history',
        params: { sessionId: member.sessionId, agentId: member.agentId, limit: 50 },
      },
      { timeoutMs: 5_000 },
    );
    if (res?.error) {
      return { supported: false, ok: false, text: '', error: res.error.message || JSON.stringify(res.error) };
    }
    return { supported: true, ok: true, text: JSON.stringify(res?.result ?? {}) };
  } catch (err) {
    return { supported: false, ok: false, text: '', error: String(err?.message || err) };
  }
}

async function waitForReadableTokens(member, expectedTokens, { requireDaemonHistory = false, timeoutMs = 12_000 } = {}) {
  const deadline = Date.now() + timeoutMs;
  let lastDetail = '';
  while (Date.now() < deadline) {
    let opToken = '';
    try {
      opToken = await readGatewayOperatorToken();
    } catch (err) {
      lastDetail = `token err: ${String(err?.message || err)}`;
      await sleep(300);
      continue;
    }
    const [replay, recorded, daemonHist] = await Promise.all([
      readGatewayRetainedReplay(member, opToken),
      readGatewayRecordedHistory(member, opToken),
      requireDaemonHistory ? readDaemonSessionHistory(member) : Promise.resolve({ supported: false, ok: false, text: '' }),
    ]);
    const combinedGw = `${replay.text}\n${recorded.text}`;
    const missingGw = expectedTokens.filter((t) => !combinedGw.includes(t));
    const missingDaemon = requireDaemonHistory
      ? expectedTokens.filter((t) => !daemonHist.ok || !daemonHist.text.includes(t))
      : [];
    if (missingGw.length === 0 && missingDaemon.length === 0) {
      return {
        ok: true,
        replayStatus: replay.status,
        recordedStatus: recorded.status,
        daemonOk: daemonHist.ok,
      };
    }
    lastDetail =
      `missingGw=[${missingGw.join(',')}] (replay=${replay.status}/${replay.text.length}B, rec=${recorded.status}/${recorded.text.length}B)` +
      (requireDaemonHistory
        ? ` missingDaemon=[${missingDaemon.join(',')}] (ok=${daemonHist.ok}, err=${daemonHist.error || 'none'})`
        : '');
    await sleep(400);
  }
  return { ok: false, detail: lastDetail };
}

/**
 * Upgrade baseline -> target and roll back -> baseline while checking that chat turns
 * written before upgrade, during upgrade, and after rollback remain readable on both sides.
 */
async function runUpgradeRollbackChatHistory() {
  const caseName = 'upgrade-rollback-chat-history';
  resetHome();

  if (!fs.existsSync('/opt/installer.sh')) {
    recordResult(
      caseName,
      'before-on-baseline',
      false,
      0,
      'no installer mounted at /opt/installer.sh (pass --installer <install-nexus-*.sh>)',
    );
    return;
  }

  const installerSrc = fs.readFileSync('/opt/installer.sh', 'utf8');
  const relMatch = installerSrc.match(/^RELEASE_ID="([^"]+)"/m);
  const rbMatch = installerSrc.match(/^ROLLBACK_ID="([^"]+)"/m);
  if (!relMatch || !rbMatch) {
    recordResult(caseName, 'before-on-baseline', false, 0, 'could not parse RELEASE_ID/ROLLBACK_ID from /opt/installer.sh');
    return;
  }
  const releaseId = relMatch[1];
  const rollbackId = rbMatch[1];
  const stateRoot = '/work/state';
  const rollbackDir = `${stateRoot}/${rollbackId}`;
  const releaseDir = `${stateRoot}/${releaseId}`;
  const currentLink = `${stateRoot}/current`;

  fs.mkdirSync(rollbackDir, { recursive: true, mode: 0o700 });
  const cpBase = runCmd('cp', ['-a', NEXUS_BASELINE_STAGE_RO, `${rollbackDir}/runtime`], { timeoutMs: 30_000 });
  if (cpBase.status !== 0) {
    recordResult(caseName, 'before-on-baseline', false, cpBase.elapsedMs, `seed baseline copy failed: ${cpBase.stderr.slice(0, 200)}`);
    return;
  }
  fs.symlinkSync(rollbackDir, currentLink);
  pointActiveStage(`${currentLink}/runtime`);
  installContainerSystemctlShim(stateRoot);

  const waitStackReady = async (timeoutMs = 20_000) => {
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
      try {
        const ping = await rpc({ mode: 'query', method: 'local.operator.token', params: null }, { timeoutMs: 2_000 });
        const health = await fetch('http://127.0.0.1:4100/api/v1/health');
        if (!ping.error && health.ok) return true;
      } catch {}
      await sleep(250);
    }
    return false;
  };

  if (runCmd(`${STANDIN_BIN_DIR}/systemctl`, ['--user', 'start', 'nexus-daemon.service'], { timeoutMs: 15_000 }).status !== 0) {
    recordResult(caseName, 'before-on-baseline', false, 0, `baseline daemon start failed: ${logTail(`${NEXUS_HOME}/daemon.log`)}`);
    return;
  }
  {
    const deadline = Date.now() + 15_000;
    let ready = false;
    while (Date.now() < deadline) {
      try {
        const ping = await rpc({ mode: 'query', method: 'local.operator.token', params: null }, { timeoutMs: 2_000 });
        if (!ping.error) {
          ready = true;
          break;
        }
      } catch {}
      await sleep(200);
    }
    if (!ready) {
      recordResult(caseName, 'before-on-baseline', false, 0, `baseline daemon not ready: ${logTail(`${NEXUS_HOME}/daemon.log`)}`);
      return;
    }
  }

  // Wait for 0.3.5 post-IPC bundled-plugin boot reconciliation to settle so we don't race registry.json writes.
  {
    const deadline = Date.now() + 10_000;
    while (Date.now() < deadline) {
      const snap = snapshotInstalledPlugins();
      if (snap.byId.size >= 6 && [...snap.byId.keys()].every((id) => snap.cliById.has(id))) break;
      await sleep(250);
    }
  }
  const alreadyInstalled = snapshotInstalledPlugins().cliById;
  const missingBaseline = ['mcp-hub', 'proxy', 'accounts', 'identities', 'pact-recorder'].filter((id) => !alreadyInstalled.has(id));
  installPlugins(missingBaseline);
  runCmd(`${STANDIN_BIN_DIR}/systemctl`, ['--user', 'start', 'nexus-mcp-hub.service'], { timeoutMs: 15_000 });
  runCmd(`${STANDIN_BIN_DIR}/systemctl`, ['--user', 'start', 'nexus-gateway.service'], { timeoutMs: 15_000 });
  if (!(await waitStackReady(20_000))) {
    recordResult(caseName, 'before-on-baseline', false, 0, `baseline stack not healthy: ${logTail('/work/gw.log')}`);
    return;
  }

  const cohort = [
    { harness: 'claude', mode: 'headless', name: 'rb-claude-hl' },
    { harness: 'claude', mode: 'headed', name: 'rb-claude-hd' },
  ];
  const tokensByAgent = new Map();
  const membersByAgent = new Map();

  // 1. Write BEFORE turns on baseline (0.3.5) and verify readable on baseline.
  const tBefore = Date.now();
  const beforeErrors = [];
  for (const a of cohort) {
    const r = runCmd(nexusBin(), launchArgsFor(a.harness, a.mode, a.name), { timeoutMs: 30_000 });
    const m = (await waitMemberPresence(a.name, 'online', 5_000)).member;
    if (r.status !== 0 || m?.presence !== 'online') {
      beforeErrors.push(`${a.name}:start(${(r.stderr || r.stdout).trim().slice(0, 120)})`);
      continue;
    }
    membersByAgent.set(a.name, m);
    const p = await verifyPromptRoundTrip(m, a.harness, a.mode, `rb-before-${a.name}`);
    if (!p.ok) {
      beforeErrors.push(`${a.name}:prompt(${p.detail})`);
      continue;
    }
    tokensByAgent.set(a.name, [p.token]);
    const rd = await waitForReadableTokens(m, [p.token], { requireDaemonHistory: false });
    if (!rd.ok) {
      beforeErrors.push(`${a.name}:read(${rd.detail})`);
    }
  }
  const baselineStagePlugins = snapshotStagePlugins(NEXUS_BASELINE_STAGE_RO);
  let preUpgradePlugins = snapshotInstalledPlugins();
  for (let settle = 0; settle < 20; settle++) {
    const allDiskInCli = [...preUpgradePlugins.byId.keys()].every((id) => preUpgradePlugins.cliById.has(id));
    if (allDiskInCli) break;
    await sleep(250);
    preUpgradePlugins = snapshotInstalledPlugins();
  }
  const prePluginErrors = comparePluginsAgainstStage(preUpgradePlugins, baselineStagePlugins);
  if (prePluginErrors.length > 0) {
    beforeErrors.push(`baseline-plugins(${prePluginErrors.join(', ')})`);
  }

  recordResult(
    caseName,
    'before-on-baseline',
    beforeErrors.length === 0,
    Date.now() - tBefore,
    beforeErrors.length === 0
      ? `baseline (${rollbackId}) wrote and read back pre-upgrade turns for ${cohort.length} agents (${preUpgradePlugins.byId.size} plugins verified)`
      : beforeErrors.join('; '),
  );
  if (beforeErrors.length > 0) {
    runCmd(`${STANDIN_BIN_DIR}/systemctl`, ['--user', 'stop', 'nexus-gateway.service', 'nexus-daemon.service', 'nexus-mcp-hub.service'], { timeoutMs: 15_000 });
    return;
  }

  const installerEnv = {
    ...process.env,
    NEXUS_STAGED_RUNTIME: NEXUS_STAGE_RO,
    NEXUS_STATE_ROOT: stateRoot,
    NEXUS_HOME,
    NEXUS_WAIT_TIMEOUT_SECS: '60',
    NEXUS_PROGRESS_INTERVAL_SECS: '5',
    PATH: `${STANDIN_BIN_DIR}:${currentLink}/runtime/bin:/usr/local/bin:/usr/bin:/bin`,
  };

  // 2. Upgrade to target (0.3.6), verify BEFORE turns readable, write IN-BETWEEN turns, verify both readable.
  const tUpg = Date.now();
  const instRes = runCmd('bash', ['/opt/installer.sh', '--install', '--yes'], {
    timeoutMs: 180_000,
    env: installerEnv,
  });
  if (instRes.status !== 0) {
    recordResult(
      caseName,
      'upgrade-and-during-on-target',
      false,
      Date.now() - tUpg,
      `installer --install failed (rc=${instRes.status}): ${(instRes.stdout + '\n' + instRes.stderr).trim().slice(-500)}`,
    );
    runCmd(`${STANDIN_BIN_DIR}/systemctl`, ['--user', 'stop', 'nexus-gateway.service', 'nexus-daemon.service', 'nexus-mcp-hub.service'], { timeoutMs: 15_000 });
    return;
  }

  const targetHasSessionHistory = (await readDaemonSessionHistory(membersByAgent.get(cohort[0].name))).supported;
  const upgErrors = [];
  if (fs.realpathSync(currentLink) !== fs.realpathSync(releaseDir)) {
    upgErrors.push(`current=${fs.realpathSync(currentLink)} expected=${fs.realpathSync(releaseDir)}`);
  }
  const targetStagePlugins = snapshotStagePlugins(NEXUS_STAGE_RO);
  const upgradedPlugins = snapshotInstalledPlugins();
  const upgPluginErrors = comparePluginsAgainstStage(upgradedPlugins, targetStagePlugins);
  recordResult(
    caseName,
    'plugins-match-package-on-upgrade',
    upgPluginErrors.length === 0,
    0,
    upgPluginErrors.length === 0
      ? `all ${upgradedPlugins.byId.size} installed plugins match target package version+sha256`
      : upgPluginErrors.join('; '),
  );
  for (const a of cohort) {
    const online = await waitMemberPresence(a.name, 'online', 20_000);
    const m = online.member;
    if (!m || m.presence !== 'online') {
      upgErrors.push(`${a.name}:offline(${m?.presence ?? 'missing'})`);
      continue;
    }
    membersByAgent.set(a.name, m);
    const preTokens = tokensByAgent.get(a.name);
    const rdPre = await waitForReadableTokens(m, preTokens, { requireDaemonHistory: false });
    if (!rdPre.ok) {
      upgErrors.push(`${a.name}:read-before-after-upgrade(${rdPre.detail})`);
    }
    const pDuring = await verifyPromptRoundTrip(m, a.harness, a.mode, `rb-during-${a.name}`);
    if (!pDuring.ok) {
      upgErrors.push(`${a.name}:during-prompt(${pDuring.detail})`);
      continue;
    }
    const allSoFar = [...preTokens, pDuring.token];
    tokensByAgent.set(a.name, allSoFar);
    const rdDuring = await waitForReadableTokens(m, allSoFar, { requireDaemonHistory: false });
    if (!rdDuring.ok) {
      upgErrors.push(`${a.name}:read-during(${rdDuring.detail})`);
    }
    if (targetHasSessionHistory) {
      const rdDaemon = await waitForReadableTokens(m, [pDuring.token], { requireDaemonHistory: true });
      if (!rdDaemon.ok) {
        upgErrors.push(`${a.name}:daemon-history-during(${rdDaemon.detail})`);
      }
    }
  }
  recordResult(
    caseName,
    'upgrade-and-during-on-target',
    upgErrors.length === 0,
    Date.now() - tUpg,
    upgErrors.length === 0
      ? `upgraded to ${releaseId}; pre-upgrade and during-upgrade turns readable for ${cohort.length} agents (session.history=${targetHasSessionHistory})`
      : upgErrors.join('; '),
  );
  if (upgErrors.length > 0) {
    runCmd(`${STANDIN_BIN_DIR}/systemctl`, ['--user', 'stop', 'nexus-gateway.service', 'nexus-daemon.service', 'nexus-mcp-hub.service'], { timeoutMs: 15_000 });
    return;
  }

  // 3. Roll back to baseline (0.3.5), verify BEFORE + IN-BETWEEN turns are readable, write AFTER turns, verify ALL THREE readable.
  const tRb = Date.now();
  const rbRes = runCmd('bash', ['/opt/installer.sh', '--rollback', '--yes'], {
    timeoutMs: 180_000,
    env: installerEnv,
  });
  if (rbRes.status !== 0) {
    recordResult(
      caseName,
      'rollback-and-all-on-baseline',
      false,
      Date.now() - tRb,
      `installer --rollback failed (rc=${rbRes.status}): ${(rbRes.stdout + '\n' + rbRes.stderr).trim().slice(-500)}`,
    );
    runCmd(`${STANDIN_BIN_DIR}/systemctl`, ['--user', 'stop', 'nexus-gateway.service', 'nexus-daemon.service', 'nexus-mcp-hub.service'], { timeoutMs: 15_000 });
    return;
  }

  const rbErrors = [];
  if (fs.realpathSync(currentLink) !== fs.realpathSync(rollbackDir)) {
    rbErrors.push(`current=${fs.realpathSync(currentLink)} expected=${fs.realpathSync(rollbackDir)}`);
  }
  const rolledBackPlugins = snapshotInstalledPlugins();
  const rbPluginErrors = comparePluginsExactSnapshot(rolledBackPlugins, preUpgradePlugins);
  recordResult(
    caseName,
    'plugins-restored-on-rollback',
    rbPluginErrors.length === 0,
    0,
    rbPluginErrors.length === 0
      ? `all ${rolledBackPlugins.byId.size} plugins exactly match pre-upgrade snapshot (versions+sha256+absent-added)`
      : rbPluginErrors.join('; '),
  );
  if (rbPluginErrors.length > 0) {
    rbErrors.push(`plugins(${rbPluginErrors.join(', ')})`);
  }
  for (const a of cohort) {
    const online = await waitMemberPresence(a.name, 'online', 20_000);
    const m = online.member;
    if (!m || m.presence !== 'online') {
      rbErrors.push(`${a.name}:offline-after-rollback(${m?.presence ?? 'missing'})`);
      continue;
    }
    const prevTokens = tokensByAgent.get(a.name);
    const rdBack = await waitForReadableTokens(m, prevTokens, { requireDaemonHistory: false });
    if (!rdBack.ok) {
      rbErrors.push(`${a.name}:read-before-and-during-after-rollback(${rdBack.detail})`);
    }
    const pAfter = await verifyPromptRoundTrip(m, a.harness, a.mode, `rb-after-${a.name}`);
    if (!pAfter.ok) {
      rbErrors.push(`${a.name}:after-prompt(${pAfter.detail})`);
      continue;
    }
    const allThree = [...prevTokens, pAfter.token];
    const rdAll = await waitForReadableTokens(m, allThree, { requireDaemonHistory: false });
    if (!rdAll.ok) {
      rbErrors.push(`${a.name}:read-all-after-rollback(${rdAll.detail})`);
    }
  }

  runCmd(`${STANDIN_BIN_DIR}/systemctl`, ['--user', 'stop', 'nexus-gateway.service', 'nexus-daemon.service', 'nexus-mcp-hub.service'], { timeoutMs: 15_000 });

  recordResult(
    caseName,
    'rollback-and-all-on-baseline',
    rbErrors.length === 0,
    Date.now() - tRb,
    rbErrors.length === 0
      ? `rolled back to ${rollbackId}; before, during, and after turns all readable for ${cohort.length} agents`
      : rbErrors.join('; '),
  );
}

function dirSizeBytes(dirPath) {
  let total = 0;
  if (!fs.existsSync(dirPath)) return 0;
  const stack = [dirPath];
  while (stack.length > 0) {
    const cur = stack.pop();
    let entries;
    try {
      entries = fs.readdirSync(cur, { withFileTypes: true });
    } catch {
      continue;
    }
    for (const ent of entries) {
      const full = path.join(cur, ent.name);
      try {
        if (ent.isDirectory()) stack.push(full);
        else if (ent.isFile()) total += fs.statSync(full).size;
      } catch {}
    }
  }
  return total;
}

async function inflateSyntheticTransportDb(dbPath, targetMiB = 250) {
  const { DatabaseSync } = await import('node:sqlite');
  const db = new DatabaseSync(dbPath);
  try {
    const tables = new Set(
      db
        .prepare("SELECT name FROM sqlite_master WHERE type = 'table'")
        .all()
        .map((r) => String(r.name)),
    );
    const padChunk = 'a'.repeat(16 * 1024);
    const targetBytes = targetMiB * 1024 * 1024;
    const rowsNeeded = Math.ceil(targetBytes / (16 * 1024));
    const nowMs = Date.now();

    db.exec('PRAGMA synchronous = OFF; PRAGMA temp_store = MEMORY;');
    db.exec('BEGIN IMMEDIATE;');
    if (tables.has('settled_message_hook_metadata')) {
      const stmt = db.prepare(
        'INSERT OR REPLACE INTO settled_message_hook_metadata (message_id, metadata_json, settled_at, merged_at) VALUES (?, ?, ?, ?)',
      );
      for (let i = 0; i < rowsNeeded; i += 1) {
        stmt.run(
          `m_synth_large_${i}`,
          `{"synthetic":true,"idx":${i},"blob":"${padChunk}"}`,
          nowMs - i * 1000,
          nowMs - i * 1000 + 100,
        );
      }
    } else if (tables.has('agent_session_turns') && tables.has('agent_session_messages')) {
      const turnStmt = db.prepare(
        'INSERT OR REPLACE INTO agent_session_turns (id, session_id, status, first_stream_event_id, last_stream_event_id, started_at, updated_at, finalized_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)',
      );
      const msgStmt = db.prepare(
        'INSERT OR REPLACE INTO agent_session_messages (id, session_id, turn_id, ordinal, role, author, content_json, status, first_stream_event_id, last_stream_event_id, created_at, updated_at, finalized_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)',
      );
      for (let i = 0; i < rowsNeeded; i += 1) {
        const tid = `turn_synth_large_${i}`;
        turnStmt.run(tid, 's_synth_large', 'finalized', i * 2 + 1, i * 2 + 2, nowMs - i * 1000, nowMs - i * 1000, nowMs - i * 1000);
        msgStmt.run(
          `msg_synth_large_${i}`,
          's_synth_large',
          tid,
          0,
          'assistant',
          'synth-agent',
          `[{"type":"text","text":"${padChunk}"}]`,
          'finalized',
          i * 2 + 1,
          i * 2 + 2,
          nowMs - i * 1000,
          nowMs - i * 1000,
          nowMs - i * 1000,
        );
      }
    } else {
      db.exec('CREATE TABLE IF NOT EXISTS synthetic_load_padding (id INTEGER PRIMARY KEY, payload TEXT NOT NULL);');
      const stmt = db.prepare('INSERT INTO synthetic_load_padding (id, payload) VALUES (?, ?)');
      for (let i = 0; i < rowsNeeded; i += 1) {
        stmt.run(i, `{"synthetic":true,"idx":${i},"blob":"${padChunk}"}`);
      }
    }
    db.exec('COMMIT;');
    db.exec('PRAGMA synchronous = NORMAL; PRAGMA wal_checkpoint(TRUNCATE);');
  } finally {
    db.close();
  }
  return fs.existsSync(dbPath) ? fs.statSync(dbPath).size : 0;
}

function inflateSyntheticRecordings(recordingsDir, targetMiB = 350) {
  const synthDir = path.join(recordingsDir, 'hooks', 'synthetic-archive');
  fs.mkdirSync(synthDir, { recursive: true, mode: 0o700 });
  const fileCount = 4;
  const bytesPerFile = Math.ceil((targetMiB * 1024 * 1024) / fileCount);
  const linePayload = 'r'.repeat(64 * 1024);
  const chunk = Buffer.from(
    `${JSON.stringify({ kind: 'text', synthetic: true, text: linePayload })}\n`,
    'utf8',
  );
  for (let f = 0; f < fileCount; f += 1) {
    const filePath = path.join(synthDir, `synthetic-session-${f + 1}.pact`);
    const fd = fs.openSync(filePath, 'w', 0o600);
    try {
      let written = 0;
      while (written < bytesPerFile) {
        fs.writeSync(fd, chunk);
        written += chunk.length;
      }
    } finally {
      fs.closeSync(fd);
    }
  }
  return dirSizeBytes(recordingsDir);
}

/**
 * Measure upgrade + first-start latency on a realistic synthetic large store
 * (~250 MiB transport.db + ~350 MiB recordings) upgraded from baseline -> target -> rollback.
 */
async function runLargeStoreUpgradeFirstStart() {
  const caseName = 'large-store-upgrade-first-start';
  resetHome();

  if (!fs.existsSync('/opt/installer.sh')) {
    recordResult(
      caseName,
      'seed-large-store',
      false,
      0,
      'no installer mounted at /opt/installer.sh (pass --installer <install-nexus-*.sh>)',
    );
    return;
  }

  const installerSrc = fs.readFileSync('/opt/installer.sh', 'utf8');
  const relMatch = installerSrc.match(/^RELEASE_ID="([^"]+)"/m);
  const rbMatch = installerSrc.match(/^ROLLBACK_ID="([^"]+)"/m);
  if (!relMatch || !rbMatch) {
    recordResult(caseName, 'seed-large-store', false, 0, 'could not parse RELEASE_ID/ROLLBACK_ID from /opt/installer.sh');
    return;
  }
  const releaseId = relMatch[1];
  const rollbackId = rbMatch[1];
  const stateRoot = '/work/state';
  const rollbackDir = `${stateRoot}/${rollbackId}`;
  const releaseDir = `${stateRoot}/${releaseId}`;
  const currentLink = `${stateRoot}/current`;

  fs.mkdirSync(rollbackDir, { recursive: true, mode: 0o700 });
  const cpBase = runCmd('cp', ['-a', NEXUS_BASELINE_STAGE_RO, `${rollbackDir}/runtime`], { timeoutMs: 30_000 });
  if (cpBase.status !== 0) {
    recordResult(caseName, 'seed-large-store', false, cpBase.elapsedMs, `seed baseline copy failed: ${cpBase.stderr.slice(0, 200)}`);
    return;
  }
  fs.symlinkSync(rollbackDir, currentLink);
  pointActiveStage(`${currentLink}/runtime`);
  installContainerSystemctlShim(stateRoot);

  const waitDaemonIpcReady = async (timeoutMs = 60_000) => {
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
      try {
        const ping = await rpc({ mode: 'query', method: 'local.operator.token', params: null }, { timeoutMs: 2_000 });
        if (!ping.error) return true;
      } catch {}
      await sleep(150);
    }
    return false;
  };

  const waitStackReady = async (timeoutMs = 60_000) => {
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
      try {
        const ping = await rpc({ mode: 'query', method: 'local.operator.token', params: null }, { timeoutMs: 2_000 });
        const health = await fetch('http://127.0.0.1:4100/api/v1/health');
        if (!ping.error && health.ok) return true;
      } catch {}
      await sleep(200);
    }
    return false;
  };

  // 1. Start baseline, seed a real pre-upgrade chat turn, then inflate transport.db (~250 MiB) + recordings (~350 MiB).
  const tSeed = Date.now();
  if (
    runCmd(`${STANDIN_BIN_DIR}/systemctl`, ['--user', 'start', 'nexus-daemon.service'], { timeoutMs: 20_000 }).status !== 0 ||
    !(await waitDaemonIpcReady(20_000))
  ) {
    recordResult(caseName, 'seed-large-store', false, Date.now() - tSeed, `baseline daemon failed to start: ${logTail(`${NEXUS_HOME}/daemon.log`)}`);
    return;
  }
  // Wait for 0.3.5 post-IPC bundled-plugin boot reconciliation to settle so we don't race registry.json writes.
  {
    const deadline = Date.now() + 10_000;
    while (Date.now() < deadline) {
      const snap = snapshotInstalledPlugins();
      if (snap.byId.size >= 6 && [...snap.byId.keys()].every((id) => snap.cliById.has(id))) break;
      await sleep(250);
    }
  }
  const alreadyInstalled = snapshotInstalledPlugins().cliById;
  const missingBaseline = ['mcp-hub', 'proxy', 'accounts', 'identities', 'pact-recorder'].filter((id) => !alreadyInstalled.has(id));
  installPlugins(missingBaseline);
  runCmd(`${STANDIN_BIN_DIR}/systemctl`, ['--user', 'start', 'nexus-mcp-hub.service'], { timeoutMs: 15_000 });
  runCmd(`${STANDIN_BIN_DIR}/systemctl`, ['--user', 'start', 'nexus-gateway.service'], { timeoutMs: 15_000 });
  if (!(await waitStackReady(25_000))) {
    recordResult(caseName, 'seed-large-store', false, Date.now() - tSeed, `baseline stack not healthy: ${logTail('/work/gw.log')}`);
    return;
  }

  const agentName = 'ls-claude-hl';
  const launchRes = runCmd(nexusBin(), launchArgsFor('claude', 'headless', agentName), { timeoutMs: 30_000 });
  const baselineMember = (await waitMemberPresence(agentName, 'online', 5_000)).member;
  if (launchRes.status !== 0 || baselineMember?.presence !== 'online') {
    recordResult(caseName, 'seed-large-store', false, Date.now() - tSeed, `baseline agent start failed`);
    return;
  }
  const pBefore = await verifyPromptRoundTrip(baselineMember, 'claude', 'headless', 'ls-before');
  if (!pBefore.ok) {
    recordResult(caseName, 'seed-large-store', false, Date.now() - tSeed, `baseline prompt failed: ${pBefore.detail}`);
    return;
  }
  const rdBefore = await waitForReadableTokens(baselineMember, [pBefore.token], { requireDaemonHistory: false });
  if (!rdBefore.ok) {
    recordResult(caseName, 'seed-large-store', false, Date.now() - tSeed, `baseline readback failed: ${rdBefore.detail}`);
    return;
  }

  // Stop baseline services cleanly before inflating on-disk store.
  runCmd(`${STANDIN_BIN_DIR}/systemctl`, ['--user', 'stop', 'nexus-gateway.service', 'nexus-daemon.service', 'nexus-mcp-hub.service'], { timeoutMs: 20_000 });
  const transportPath = `${NEXUS_HOME}/transport.db`;
  const transportBytes = await inflateSyntheticTransportDb(transportPath, 250);
  const recordingsBytes = inflateSyntheticRecordings(`${NEXUS_HOME}/recordings`, 350);
  const nexusDbBytes = fs.existsSync(`${NEXUS_HOME}/nexus.db`) ? fs.statSync(`${NEXUS_HOME}/nexus.db`).size : 0;
  const transportMB = +(transportBytes / (1024 * 1024)).toFixed(1);
  const recordingsMB = +(recordingsBytes / (1024 * 1024)).toFixed(1);
  const nexusDbMB = +(nexusDbBytes / (1024 * 1024)).toFixed(1);

  // Measure baseline restart with the inflated store before running the upgrade.
  const tBaseStart = Date.now();
  runCmd(`${STANDIN_BIN_DIR}/systemctl`, ['--user', 'start', 'nexus-daemon.service'], { timeoutMs: 30_000 });
  const baseBack = await waitDaemonIpcReady(30_000);
  const baselineStartMs = Date.now() - tBaseStart;
  runCmd(`${STANDIN_BIN_DIR}/systemctl`, ['--user', 'start', 'nexus-mcp-hub.service', 'nexus-gateway.service'], { timeoutMs: 20_000 });
  const baseStackBack = baseBack && (await waitStackReady(30_000));
  recordResult(
    caseName,
    'seed-large-store',
    baseStackBack && transportMB >= 200 && recordingsMB >= 300,
    Date.now() - tSeed,
    `transportDb=${transportMB}MiB recordings=${recordingsMB}MiB nexusDb=${nexusDbMB}MiB baselineStartMs=${baselineStartMs}`,
  );
  if (!baseStackBack) {
    runCmd(`${STANDIN_BIN_DIR}/systemctl`, ['--user', 'stop', 'nexus-gateway.service', 'nexus-daemon.service', 'nexus-mcp-hub.service'], { timeoutMs: 15_000 });
    return;
  }

  const installerEnv = {
    ...process.env,
    NEXUS_STAGED_RUNTIME: NEXUS_STAGE_RO,
    NEXUS_STATE_ROOT: stateRoot,
    NEXUS_HOME,
    NEXUS_WAIT_TIMEOUT_SECS: '120',
    NEXUS_PROGRESS_INTERVAL_SECS: '5',
    PATH: `${STANDIN_BIN_DIR}:${currentLink}/runtime/bin:/usr/local/bin:/usr/bin:/bin`,
  };

  // 2. Upgrade to target and measure installer wall-clock + cold daemon start + first history read.
  const tUpg = Date.now();
  const instRes = runCmd('bash', ['/opt/installer.sh', '--install', '--yes'], {
    timeoutMs: 240_000,
    env: installerEnv,
  });
  const upgradeInstallMs = Date.now() - tUpg;
  if (instRes.status !== 0) {
    recordResult(
      caseName,
      'upgrade-and-first-start',
      false,
      upgradeInstallMs,
      `installer --install failed (rc=${instRes.status}): ${(instRes.stdout + '\n' + instRes.stderr).trim().slice(-500)}`,
    );
    runCmd(`${STANDIN_BIN_DIR}/systemctl`, ['--user', 'stop', 'nexus-gateway.service', 'nexus-daemon.service', 'nexus-mcp-hub.service'], { timeoutMs: 15_000 });
    return;
  }

  // Measure a fresh cold start of the upgraded daemon on the inflated store.
  runCmd(`${STANDIN_BIN_DIR}/systemctl`, ['--user', 'stop', 'nexus-daemon.service'], { timeoutMs: 20_000 });
  const tColdStart = Date.now();
  runCmd(`${STANDIN_BIN_DIR}/systemctl`, ['--user', 'start', 'nexus-daemon.service'], { timeoutMs: 60_000 });
  const coldReady = await waitDaemonIpcReady(60_000);
  const firstColdStartMs = Date.now() - tColdStart;

  const upgErrors = [];
  if (fs.realpathSync(currentLink) !== fs.realpathSync(releaseDir)) {
    upgErrors.push(`current=${fs.realpathSync(currentLink)} expected=${fs.realpathSync(releaseDir)}`);
  }
  if (!coldReady) {
    upgErrors.push(`upgraded daemon not ready after ${firstColdStartMs}ms`);
  }

  const online = await waitMemberPresence(agentName, 'online', 30_000);
  const targetMember = online.member;
  let firstHistoryReadMs = 0;
  let postUpgradePromptMs = 0;
  let duringToken = null;
  if (!targetMember || targetMember.presence !== 'online') {
    upgErrors.push(`${agentName}:offline(${targetMember?.presence ?? 'missing'})`);
  } else {
    const tHist = Date.now();
    const rdPre = await waitForReadableTokens(targetMember, [pBefore.token], { requireDaemonHistory: true });
    firstHistoryReadMs = Date.now() - tHist;
    if (!rdPre.ok) upgErrors.push(`pre-upgrade-read(${rdPre.detail})`);

    const tPrompt = Date.now();
    const pDuring = await verifyPromptRoundTrip(targetMember, 'claude', 'headless', 'ls-during');
    postUpgradePromptMs = Date.now() - tPrompt;
    if (!pDuring.ok) {
      upgErrors.push(`post-upgrade-prompt(${pDuring.detail})`);
    } else {
      duringToken = pDuring.token;
      const rdBoth = await waitForReadableTokens(targetMember, [pBefore.token, duringToken], { requireDaemonHistory: true });
      if (!rdBoth.ok) upgErrors.push(`both-read(${rdBoth.detail})`);
    }
  }

  recordResult(
    caseName,
    'upgrade-and-first-start',
    upgErrors.length === 0,
    upgradeInstallMs,
    upgErrors.length === 0
      ? `transportDb=${transportMB}MiB recordings=${recordingsMB}MiB upgradeInstallMs=${upgradeInstallMs} firstColdStartMs=${firstColdStartMs} firstHistoryReadMs=${firstHistoryReadMs} postUpgradePromptMs=${postUpgradePromptMs}`
      : `upgradeInstallMs=${upgradeInstallMs} firstColdStartMs=${firstColdStartMs} errors=${upgErrors.join('; ')}`,
  );
  if (upgErrors.length > 0) {
    runCmd(`${STANDIN_BIN_DIR}/systemctl`, ['--user', 'stop', 'nexus-gateway.service', 'nexus-daemon.service', 'nexus-mcp-hub.service'], { timeoutMs: 15_000 });
    return;
  }

  // 3. Roll back to baseline on the same large store and verify both turns remain readable.
  const tRb = Date.now();
  const rbRes = runCmd('bash', ['/opt/installer.sh', '--rollback', '--yes'], {
    timeoutMs: 240_000,
    env: installerEnv,
  });
  const rollbackMs = Date.now() - tRb;
  const rbErrors = [];
  if (rbRes.status !== 0) {
    rbErrors.push(`rollback failed (rc=${rbRes.status}): ${(rbRes.stdout + '\n' + rbRes.stderr).trim().slice(-400)}`);
  } else {
    const onlineBack = await waitMemberPresence(agentName, 'online', 30_000);
    const rbMember = onlineBack.member;
    if (!rbMember || rbMember.presence !== 'online') {
      rbErrors.push(`${agentName}:offline-after-rollback`);
    } else {
      const rdBack = await waitForReadableTokens(rbMember, [pBefore.token, duringToken], { requireDaemonHistory: false });
      if (!rdBack.ok) rbErrors.push(`read-after-rollback(${rdBack.detail})`);
    }
  }

  runCmd(`${STANDIN_BIN_DIR}/systemctl`, ['--user', 'stop', 'nexus-gateway.service', 'nexus-daemon.service', 'nexus-mcp-hub.service'], { timeoutMs: 15_000 });
  recordResult(
    caseName,
    'rollback-large-store',
    rbErrors.length === 0,
    rollbackMs,
    rbErrors.length === 0
      ? `rolled back ${transportMB}MiB+${recordingsMB}MiB store in ${rollbackMs}ms; before and during turns readable`
      : rbErrors.join('; '),
  );
}

// ---------------------------------------------------------------------------
// Proxy killed mid-answer: kill -9 nexus-proxy while a routed turn is streaming.
// The in-flight answer must still finish without being cancelled mid-turn.
// ---------------------------------------------------------------------------
async function runProxyKillMidTurn() {
  const caseName = 'proxy-kill-mid-turn';
  resetHome({ promptDelayMs: 3_000 });
  await startDaemon();
  installPlugins(['mcp-hub', 'proxy', 'accounts', 'identities']);
  await startHub('healthy');

  const name = 'proxy-midturn-claude';
  const launchRes = runCmd(nexusBin(), launchArgsFor('claude', 'headless', name), { timeoutMs: 30_000 });
  const m = (await waitMemberPresence(name, 'online', 5_000)).member;
  if (launchRes.status !== 0 || !m?.sessionId) {
    recordResult(caseName, 'finish-answer', false, launchRes.elapsedMs, `seed failed: ${(launchRes.stderr || launchRes.stdout).trim().slice(0, 220)}`);
    return;
  }

  // Confirm nexus-proxy is running before sending the prompt.
  const proxyCheck = spawnSync('pgrep', ['-f', 'nexus-proxy'], { encoding: 'utf8' });
  const proxyPids = (proxyCheck.stdout || '').trim().split(/\s+/).filter(Boolean);
  if (proxyPids.length === 0) {
    recordResult(caseName, 'finish-answer', false, 0, 'nexus-proxy process not running after launch');
    return;
  }

  const logOff = daemonLogSize();
  const t0 = Date.now();
  const promptPromise = verifyPromptRoundTrip(m, 'claude', 'headless', 'proxy-midturn', { timeoutMs: 12_000 });

  // Wait until the stand-in has actually received session/prompt and started answering.
  let turnStarted = false;
  const startDeadline = Date.now() + 5_000;
  while (Date.now() < startDeadline) {
    const entries = readJournalSince(t0 - 200);
    if (entries.some((e) => e.harness === 'claude' && e.event === 'prompt')) {
      turnStarted = true;
      break;
    }
    await sleep(50);
  }
  if (!turnStarted) {
    recordResult(caseName, 'finish-answer', false, Date.now() - t0, 'stand-in did not start answering before proxy kill');
    return;
  }

  await sleep(250);
  spawnSync('pkill', ['-9', '-f', 'nexus-proxy']);

  const promptCheck = await promptPromise;
  const ms = Date.now() - t0;
  const entries = readJournalSince(t0 - 200);
  const wasCancelled = entries.some((e) => e.harness === 'claude' && e.event === 'cancelled');
  const dLog = readDaemonLogSince(logOff);
  const stoppedLine =
    dLog
      .split('\n')
      .find((l) => /stop_active_turn|proxy exited mid-turn|interrupt/i.test(l))
      ?.slice(0, 200) || '';

  const ok = promptCheck.ok && !wasCancelled;
  recordResult(
    caseName,
    'finish-answer',
    ok,
    ms,
    ok
      ? `in-flight answer finished despite proxy SIGKILL (killed pids=[${proxyPids.join(',')}]); ${promptCheck.detail}`
      : `cancelled=${wasCancelled} prompt=${promptCheck.detail} killedPids=[${proxyPids.join(',')}] daemonLog=${stoppedLine}`,
  );
}

// ---------------------------------------------------------------------------
// Hard kill of daemon without a system service: kill -9 ONLY the nexus daemon
// (leaving nexus-proxy running/orphaned), then start nexus daemon start again
// and verify both headless and headed agents recover and answer prompts.
// ---------------------------------------------------------------------------
async function runDaemonHardKillNoService() {
  const caseName = 'daemon-hard-kill-no-service';
  resetHome();
  await startDaemon();
  installPlugins(['mcp-hub', 'proxy', 'accounts', 'identities']);
  await startHub('healthy');

  const cohort = [
    { harness: 'claude', mode: 'headless', name: 'hardkill-claude-hl' },
    { harness: 'claude', mode: 'headed', name: 'hardkill-claude-hd' },
  ];

  for (const a of cohort) {
    const r = runCmd(nexusBin(), launchArgsFor(a.harness, a.mode, a.name), { timeoutMs: 30_000 });
    const m = (await waitMemberPresence(a.name, 'online', 5_000)).member;
    if (r.status !== 0 || m?.presence !== 'online') {
      recordResult(caseName, `${a.name}:seed`, false, r.elapsedMs, (r.stderr || r.stdout).trim().slice(0, 220));
      return;
    }
    const pre = await verifyPromptRoundTrip(m, a.harness, a.mode, `hk-pre-${a.name}`);
    if (!pre.ok) {
      recordResult(caseName, `${a.name}:seed`, false, pre.elapsedMs, `pre-kill prompt failed: ${pre.detail}`);
      return;
    }
  }

  const proxyBefore = spawnSync('pgrep', ['-f', 'nexus-proxy'], { encoding: 'utf8' });
  const proxyPidsBefore = (proxyBefore.stdout || '').trim().split(/\s+/).filter(Boolean);

  // Hard-kill ONLY the daemon process (no service manager, leaving nexus-proxy alive!).
  spawnSync('pkill', ['-9', '-x', 'nexus']);
  for (let i = 0; i < 30; i++) {
    if (spawnSync('pgrep', ['-x', 'nexus']).status !== 0) break;
    Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 100);
  }

  const logOff = daemonLogSize();
  const t0 = Date.now();
  await startDaemon();

  const deadline = Date.now() + 25_000;
  while (Date.now() < deadline) {
    const hl = await findMember('hardkill-claude-hl');
    const hd = await findMember('hardkill-claude-hd');
    const hlRevived = journalSawOpen('claude', 'headless', t0, true);
    if (hl?.presence === 'online' && hlRevived && hd?.presence === 'online') {
      break;
    }
    await sleep(300);
  }
  const elapsedMs = Date.now() - t0;

  const offline = [];
  const promptFailed = [];
  for (const a of cohort) {
    const m = await findMember(a.name);
    if (!m || m.presence !== 'online') {
      offline.push(`${a.name}(${m?.presence ?? 'missing'})`);
    } else {
      const p = await verifyPromptRoundTrip(m, a.harness, a.mode, `hk-post-${a.name}`);
      if (!p.ok) promptFailed.push(`${a.name}(${p.detail})`);
    }
  }

  const dLog = readDaemonLogSince(logOff);
  const proxyErr =
    dLog
      .split('\n')
      .find((l) => /proxy\.supervisor\.start_unhealthy|proxy_unavailable|while the proxy is off/i.test(l))
      ?.slice(0, 220) || '';

  const ok = offline.length === 0 && promptFailed.length === 0;
  recordResult(
    caseName,
    'recover-headed-and-headless',
    ok,
    elapsedMs,
    ok
      ? `both headless and headed agents recovered and answered prompts after daemon SIGKILL (old proxy pids=[${proxyPidsBefore.join(',')}])`
      : `offline=[${offline.join(',')}] promptFailed=[${promptFailed.join('; ')}] oldProxyPids=[${proxyPidsBefore.join(',')}] daemonLog=${proxyErr}`,
  );
}

// ---------------------------------------------------------------------------
// Browser tool cached only in ~/.npm/_npx (not on PATH): verifies nexus-mcp-hub's
// default browser provider still discovers, launches, lists, and executes a browser
// tool from the npx cache offline without network access.
// ---------------------------------------------------------------------------
async function runNpxCachedBrowserTool() {
  const caseName = 'npx-cached-browser-tool';
  resetHome();

  // Populate ONLY ~/.npm/_npx/<hash>/node_modules/@playwright/mcp (not on PATH).
  const npxEntry = '/work/.npm/_npx/a1b2c3d4e5f60708';
  const pkgDir = `${npxEntry}/node_modules/@playwright/mcp`;
  const binDir = `${npxEntry}/node_modules/.bin`;
  fs.mkdirSync(pkgDir, { recursive: true });
  fs.mkdirSync(binDir, { recursive: true });
  fs.writeFileSync(
    `${npxEntry}/package.json`,
    JSON.stringify({ dependencies: { '@playwright/mcp': '^0.0.1' } }) + '\n',
  );
  fs.writeFileSync(
    `${pkgDir}/package.json`,
    JSON.stringify({
      name: '@playwright/mcp',
      version: '0.0.1',
      bin: {
        'playwright-mcp': './cli.js',
        'mcp-server-playwright': './cli.js',
      },
    }) + '\n',
  );
  fs.copyFileSync(`${SCRIPT_DIR}/standin-browser-mcp.mjs`, `${pkgDir}/cli.js`);
  fs.chmodSync(`${pkgDir}/cli.js`, 0o755);
  fs.symlinkSync('../@playwright/mcp/cli.js', `${binDir}/playwright-mcp`);
  fs.symlinkSync('../@playwright/mcp/cli.js', `${binDir}/mcp-server-playwright`);

  await startDaemon();
  installPlugins(['mcp-hub']);
  const hubInfo = await startHub('default-browser');

  const t0 = Date.now();
  try {
    const grantRes = await hubRpc('grants.set_global', {
      target: 'playwright',
      enabled: true,
      actor: 'operator',
    });
    if (grantRes?.error) {
      throw new Error(`grants.set_global failed: ${JSON.stringify(grantRes.error)}`);
    }

    const tokRes = await hubRpc('tokens.issue', {
      agentId: 'a_cache_browser_check',
      sessionId: 's_cache_browser_check',
      incarnationId: 'inc_cache_browser_check',
      name: 'cache-browser-check',
      project: 'default',
      role: 'agent',
      harness: 'agy',
    });
    const token = tokRes?.result?.token;
    const mcpUrl = tokRes?.result?.mcpUrl || hubInfo.mcpUrl;
    if (!token || !mcpUrl) {
      throw new Error(`tokens.issue did not return token/mcpUrl: ${JSON.stringify(tokRes?.error || 'empty')}`);
    }

    const postMcp = async (payload, mcpSid = null, timeoutMs = 15_000) => {
      const headers = {
        'content-type': 'application/json',
        accept: 'application/json, text/event-stream',
        authorization: `Bearer ${token}`,
        'mcp-protocol-version': '2025-03-26',
      };
      if (mcpSid) headers['mcp-session-id'] = mcpSid;
      const resp = await fetch(mcpUrl, {
        method: 'POST',
        headers,
        body: JSON.stringify(payload),
        signal: AbortSignal.timeout(timeoutMs),
      });
      const text = await resp.text();
      let json = null;
      try {
        json = JSON.parse(text);
      } catch {
        const dataLine = text.split('\n').find((l) => l.startsWith('data: '));
        if (dataLine) {
          try {
            json = JSON.parse(dataLine.slice(6));
          } catch {}
        }
      }
      return {
        status: resp.status,
        mcpSessionId: resp.headers.get('mcp-session-id'),
        json,
        text,
      };
    };

    const init = await postMcp({
      jsonrpc: '2.0',
      id: 1,
      method: 'initialize',
      params: {
        protocolVersion: '2025-03-26',
        capabilities: {},
        clientInfo: { name: 'matrix-browser-check', version: '1.0.0' },
      },
    });
    const mcpSid = init.mcpSessionId;
    if (init.status !== 200 || !mcpSid) {
      throw new Error(`hub MCP initialize failed: status=${init.status} body=${init.text.slice(0, 200)}`);
    }

    await postMcp({ jsonrpc: '2.0', method: 'notifications/initialized', params: {} }, mcpSid);

    // Poll tools/list briefly in case the Hub pre-warms external browser providers asynchronously.
    let tools = [];
    let navTool = null;
    const listDeadline = Date.now() + 8_000;
    let rpcId = 2;
    while (Date.now() < listDeadline) {
      const list = await postMcp({ jsonrpc: '2.0', id: rpcId++, method: 'tools/list', params: {} }, mcpSid);
      tools = Array.isArray(list.json?.result?.tools) ? list.json.result.tools : [];
      navTool = tools.find((t) => typeof t?.name === 'string' && t.name.includes('browser_navigate')) || null;
      if (navTool) break;
      await sleep(300);
    }
    if (!navTool) {
      const hubTail = logTail('/work/mcp-hub.log', 400).replace(/\s+/g, ' ');
      recordResult(
        caseName,
        'list-and-call',
        false,
        Date.now() - t0,
        `browser_navigate missing from tools/list (count=${tools.length}, names=[${tools.map((t) => t.name).slice(0, 8).join(',')}]) hubLog=${hubTail}`,
      );
      return;
    }

    const call = await postMcp(
      {
        jsonrpc: '2.0',
        id: rpcId++,
        method: 'tools/call',
        params: {
          name: navTool.name,
          arguments: { url: 'https://example.invalid/cache-check' },
        },
      },
      mcpSid,
    );
    const contentText = (call.json?.result?.content || []).map((c) => c?.text || '').join(' ');
    const callOk =
      call.status === 200 &&
      !call.json?.error &&
      !call.json?.result?.isError &&
      contentText.includes('npx-cache-browser-ok:https://example.invalid/cache-check');

    recordResult(
      caseName,
      'list-and-call',
      callOk,
      Date.now() - t0,
      callOk
        ? `cached npx browser tool (${navTool.name}) discovered and executed: ${contentText.slice(0, 120)}`
        : `tool=${navTool.name} status=${call.status} err=${JSON.stringify(call.json?.error)} text=${contentText.slice(0, 160)}`,
    );
  } catch (err) {
    recordResult(caseName, 'list-and-call', false, Date.now() - t0, String(err?.message || err).slice(0, 260));
  }
}

async function runBridgeChatWithGatewayCase() {
  await runBridgeChatWithGateway({
    nexusHome: NEXUS_HOME,
    lensPkgPath,
    nexusBin,
    resetHome,
    startDaemon,
    stopDaemon,
    startGateway,
    installPlugins,
    startHub,
    runCmd: runCmdInOperatorPty,
    launchArgsFor,
    waitMemberPresence,
    findMember,
    readJournalSince,
    recordResult,
  });
}

async function runBridgeChatNoGatewayCase() {
  await runBridgeChatNoGateway({
    nexusHome: NEXUS_HOME,
    lensPkgPath,
    nexusBin,
    resetHome,
    startDaemon,
    stopDaemon,
    startGateway,
    installPlugins,
    startHub,
    runCmd: runCmdInOperatorPty,
    launchArgsFor,
    waitMemberPresence,
    findMember,
    readJournalSince,
    recordResult,
  });
}

async function runBridgeTurnEdgesWithGatewayCase() {
  await runBridgeTurnEdgesWithGateway({
    nexusHome: NEXUS_HOME,
    lensPkgPath,
    nexusBin,
    resetHome,
    startDaemon,
    stopDaemon,
    startGateway,
    installPlugins,
    startHub,
    runCmd: runCmdInOperatorPty,
    launchArgsFor,
    waitMemberPresence,
    findMember,
    readJournalSince,
    recordResult,
  });
}

async function runBridgeTurnEdgesNoGatewayCase() {
  await runBridgeTurnEdgesNoGateway({
    nexusHome: NEXUS_HOME,
    lensPkgPath,
    nexusBin,
    resetHome,
    startDaemon,
    stopDaemon,
    startGateway,
    installPlugins,
    startHub,
    runCmd: runCmdInOperatorPty,
    launchArgsFor,
    waitMemberPresence,
    findMember,
    readJournalSince,
    recordResult,
  });
}

async function runHeadedStopAllHarnessesCase() {
  await runHeadedStopAllHarnesses({
    nexusHome: NEXUS_HOME,
    lensPkgPath,
    nexusBin,
    resetHome,
    startDaemon,
    stopDaemon,
    startGateway,
    installPlugins,
    startHub,
    runCmd: runCmdInOperatorPty,
    launchArgsFor,
    waitMemberPresence,
    findMember,
    readJournalSince,
    recordResult,
  });
}

async function runBridgeNextFeaturesWithGatewayCase() {
  await runBridgeNextFeaturesWithGateway({
    nexusHome: NEXUS_HOME,
    lensPkgPath,
    nexusBin,
    resetHome,
    startDaemon,
    stopDaemon,
    startGateway,
    installPlugins,
    startHub,
    runCmd: runCmdInOperatorPty,
    launchArgsFor,
    waitMemberPresence,
    findMember,
    readJournalSince,
    recordResult,
  });
}

async function runBridgeNextFeaturesNoGatewayCase() {
  await runBridgeNextFeaturesNoGateway({
    nexusHome: NEXUS_HOME,
    lensPkgPath,
    nexusBin,
    resetHome,
    startDaemon,
    stopDaemon,
    startGateway,
    installPlugins,
    startHub,
    runCmd: runCmdInOperatorPty,
    launchArgsFor,
    waitMemberPresence,
    findMember,
    readJournalSince,
    recordResult,
  });
}

function lifecycleCtx() {
  return {
    nexusHome: NEXUS_HOME,
    nexusBin,
    resetHome,
    startDaemon,
    stopDaemon,
    installPlugins,
    startHub,
    runCmd: runCmdInOperatorPty,
    launchArgsFor,
    waitMemberPresence,
    waitMemberStopped,
    findMember,
    verifyPromptRoundTrip,
    journalSawOpen,
    listAllRegisteredAgents,
    readDaemonLogSince,
    daemonLogSize,
    readJournalSince,
    recordResult,
  };
}

const CASES = [
  ['lifecycle-case1-stop', () => runLifecycleCase1Stop(lifecycleCtx())],
  ['lifecycle-case2-resume', () => runLifecycleCase2Resume(lifecycleCtx())],
  ['lifecycle-case3-restart', () => runLifecycleCase3Restart(lifecycleCtx())],
  ['lifecycle-case4-soak20', () => runLifecycleCase4Soak20(lifecycleCtx())],
  ['lifecycle-case5-messages', () => runLifecycleCase5Messages(lifecycleCtx())],
  ['lifecycle-case6-daemon-restart', () => runLifecycleCase6DaemonRestart(lifecycleCtx())],
  ['lifecycle-case7-account-switch', runSwitchAccount],
  ['lifecycle-case8-refusal-and-terminal', () => runLifecycleCase8RefusalAndTerminal(lifecycleCtx())],
  ['lifecycle-case8-open-terminal-reconnect', () => runLifecycleCase8OpenTerminalReconnect(lifecycleCtx())],
  ['lifecycle-case9-gateway-off', () => runLifecycleCase9GatewayOffEnforced(lifecycleCtx())],
  ['agy-headless-silent-hub', runHeadlessAgySilentToolServer],
  ['healthy-matrix', runHealthyAllAgentsMatrix],
  ['silent-hub-all-headless', runSilentHubAllHeadless],
  ['dying-hub', runDyingToolServer],
  ['first-start-instructions', runFirstStartInstructions],
  ['max-instructions', runMaxInstructions],
  ['power-cut', runPowerCut],
  ['slow-20s-load', runSlowLoad20s],
  ['slow-70s-start', runSlowStart70s],
  ['switch-account', runSwitchAccount],
  ['install-over-running', runInstallOverRunning],
  ['upgrade-rollback-chat-history', runUpgradeRollbackChatHistory],
  ['large-store-upgrade-first-start', runLargeStoreUpgradeFirstStart],
  ['npx-cached-browser-tool', runNpxCachedBrowserTool],
  ['proxy-kill-mid-turn', runProxyKillMidTurn],
  ['daemon-hard-kill-no-service', runDaemonHardKillNoService],
  ['bridge-chat-with-gateway', runBridgeChatWithGatewayCase],
  ['bridge-chat-no-gateway', runBridgeChatNoGatewayCase],
  ['bridge-turn-edges-with-gateway', runBridgeTurnEdgesWithGatewayCase],
  ['bridge-turn-edges-no-gateway', runBridgeTurnEdgesNoGatewayCase],
  ['headed-stop-all-harnesses', runHeadedStopAllHarnessesCase],
  ['bridge-next-features-with-gateway', runBridgeNextFeaturesWithGatewayCase],
  ['bridge-next-features-no-gateway', runBridgeNextFeaturesNoGatewayCase],
];

const LENS_BRIDGE_CASES = new Set([
  'bridge-chat-with-gateway',
  'bridge-chat-no-gateway',
  'bridge-turn-edges-with-gateway',
  'bridge-turn-edges-no-gateway',
  'headed-stop-all-harnesses',
  'bridge-next-features-with-gateway',
  'bridge-next-features-no-gateway',
]);

const NEXT_RELEASE_CASES = new Set([
  'bridge-next-features-with-gateway',
  'bridge-next-features-no-gateway',
]);

const GATEWAY_OFF_CASES = new Set([
  'bridge-chat-no-gateway',
  'bridge-turn-edges-no-gateway',
  'bridge-next-features-no-gateway',
]);

async function main() {
  const sealed = assertSealedContainerRuntime({ nexusHome: NEXUS_HOME });
  if (!sealed.ok) {
    console.error(`ERROR: ${sealed.reason}`);
    process.exit(2);
  }
  pointActiveStage(NEXUS_STAGE_RO);
  const version = runCmd(nexusBin(), ['--version']).stdout.trim();
  console.log(`=== Nexus Agent Matrix (binary: ${version}, filter: ${filter || 'all'}) ===`);

  const wanted = filter ? filter.split(',').map((s) => s.trim()).filter(Boolean) : [];
  const selected =
    wanted.length > 0
      ? CASES.filter(([name]) => wanted.some((w) => name === w || name.includes(w)))
      : CASES.filter(
          ([name]) =>
            (!LENS_BRIDGE_CASES.has(name) || Boolean(lensPkgPath)) &&
            (!NEXT_RELEASE_CASES.has(name) || includeNextFeatures),
        );
  if (selected.length === 0) {
    console.error(`Unknown --filter "${filter}". Available: ${CASES.map(([n]) => n).join(', ')}`);
    process.exit(2);
  }

  for (const [name, fn] of selected) {
    console.log(`\n--- Case: ${name} ---`);
    try {
      await fn();
    } catch (err) {
      recordResult(name, 'fatal', false, 0, String(err?.message || err).slice(0, 300));
    } finally {
      stopGateway();
      stopHub();
      stopDaemon();
      killStandinProcesses();
    }
  }

  const failed = results.filter((r) => !r.pass);
  const gwOffResults = results.filter((r) => GATEWAY_OFF_CASES.has(r.caseName));
  const primaryResults = results.filter((r) => !GATEWAY_OFF_CASES.has(r.caseName));
  console.log(`\n=== SUMMARY: ${results.length - failed.length}/${results.length} passed, ${failed.length} failed ===`);
  if (gwOffResults.length > 0 && primaryResults.length > 0) {
    const pFail = primaryResults.filter((r) => !r.pass).length;
    const gFail = gwOffResults.filter((r) => !r.pass).length;
    console.log(`  Primary (Gateway beside bridge): ${primaryResults.length - pFail}/${primaryResults.length} passed, ${pFail} failed`);
    console.log(`  Gateway-OFF (separate report):   ${gwOffResults.length - gFail}/${gwOffResults.length} passed, ${gFail} failed`);
  }
  for (const r of results) {
    console.log(`  [${r.pass ? 'PASS' : 'FAIL'}] ${r.caseName}:${r.action} (${r.elapsedMs}ms) — ${r.detail}`);
  }
  process.exit(failed.length === 0 ? 0 : 1);
}

main().catch((err) => {
  console.error('FATAL:', err);
  stopGateway();
  stopHub();
  stopDaemon();
  killStandinProcesses();
  process.exit(2);
});
