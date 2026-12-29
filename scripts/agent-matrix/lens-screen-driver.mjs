#!/usr/bin/env node
// Sealed-box driver for testing the real Lens UI with bridge switched ON and Gateway OFF.
// Exercises the full user journey against real packaged Nexus (Gateway OFF) + real nexus-lens
// bridge + headless/headed/offline Claude stand-ins + Xvfb + real Lens Electron app:
//   1. Open Lens with Gateway OFF and see the agents (headless, headed, offline)
//   2. Open yesterday's long chat (30 finalized turns seeded 24h ago)
//   3. Scroll up to paginate older history back to the first yesterday turn
//   4. Write a message in the UI composer -> live stream + completed tool output + answer
//      compared against what Claude actually wrote
//   5. Start a long turn and click Stop on screen mid-turn
//   6. Close Lens completely and open it again -> agents + yesterday's chat + new turn intact

import { spawn, spawnSync } from 'node:child_process';
import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import {
  OperatorProofSigner,
  PersistentBridgeReader,
  daemonIpcQuery,
  isPidAlive,
  isToolPiece,
  isTurnEndPiece,
  readBridgePid,
  sha256File,
  sleep,
  wakeBridge,
} from './bridge-cases.mjs';

const HOME_DIR = process.env.SEALED_HOME || '/work/run';
const NEXUS_HOME = path.join(HOME_DIR, 'h');
const LENS_DATA_HOME = path.join(HOME_DIR, 'lens-data');
const LENS_PROFILE = path.join(HOME_DIR, 'profile');
const STANDIN_BIN = path.join(HOME_DIR, 'standin-bin');
const STANDIN_JOURNAL = path.join(HOME_DIR, 'standin-journal.jsonl');
const AGENT_CWD = path.join(HOME_DIR, 'agent-cwd');
const OUT_DIR = '/out';
const STAGE_DIR = '/opt/stage';
const MATRIX_DIR = '/opt/matrix';
const LENS_PKG = '/opt/nexus-lens.tar.gz';
const NODE_BIN = '/usr/local/bin/node';
const PYTHON_BIN = '/runtime/python/bin/python3';
const YESTERDAY_TURN_COUNT = 30;

const extraStorageRaw = process.env.LENS_SCREEN_EXTRA_STORAGE || '';
const screenCase = (process.env.LENS_SCREEN_CASE || 'chat').trim().toLowerCase();
const gatewayMode = (process.env.LENS_SCREEN_GATEWAY_MODE || 'off').trim().toLowerCase();
const withGateway = gatewayMode === 'beside';
const defaultGroup = withGateway ? 'real-lens-bridge-with-gateway' : 'real-lens-bridge-no-gateway';
const runChatCase = screenCase === 'chat' || screenCase === 'all';
const runDailyCase = screenCase === 'daily-use' || screenCase === 'all';
const runSurfacesCase = screenCase === 'surfaces' || screenCase === 'all';
let extraStorageEntries = {};
if (extraStorageRaw) {
  try {
    extraStorageEntries = JSON.parse(extraStorageRaw);
  } catch (err) {
    console.error(`WARN: ignoring invalid LENS_SCREEN_EXTRA_STORAGE JSON: ${err}`);
  }
}

const results = [];
const report = {
  screenCase,
  gatewayMode,
  gatewayOff: false,
  bridgeLiveStatus: null,
  agents: {},
  initialScreen: null,
  afterBridgeEnableScreen: null,
  headless: {},
  headed: {},
  reopen: {},
  dailyUse: {},
  surfaces: {},
  diagnostics: {},
};

function recordResult(action, pass, elapsedMs, detail, group = defaultGroup) {
  results.push({ group, action, pass, elapsedMs, detail });
  console.log(`RESULT|${pass ? 'PASS' : 'FAIL'}|${group}:${action}|${elapsedMs}ms|${detail}`);
}

function runCmd(cmd, args, { env = {}, timeoutMs = 45_000, cwd = HOME_DIR } = {}) {
  const started = Date.now();
  const res = spawnSync(cmd, args, {
    encoding: 'utf8',
    timeout: timeoutMs,
    env: { ...process.env, ...env },
    cwd,
  });
  return {
    status: res.status ?? (res.signal ? 128 : 1),
    stdout: res.stdout || '',
    stderr: res.stderr || '',
    elapsedMs: Date.now() - started,
  };
}

function writeWrapper(name, body) {
  const target = path.join(STANDIN_BIN, name);
  fs.writeFileSync(target, body, { mode: 0o755 });
  return target;
}

function readJournal() {
  if (!fs.existsSync(STANDIN_JOURNAL)) return [];
  return fs
    .readFileSync(STANDIN_JOURNAL, 'utf8')
    .split('\n')
    .filter(Boolean)
    .map((l) => {
      try {
        return JSON.parse(l);
      } catch {
        return null;
      }
    })
    .filter(Boolean);
}

function readHeadedClaudeTranscripts() {
  const root = path.join(HOME_DIR, '.claude', 'projects');
  const rows = [];
  if (!fs.existsSync(root)) return rows;
  const walk = (dir) => {
    for (const ent of fs.readdirSync(dir, { withFileTypes: true })) {
      const p = path.join(dir, ent.name);
      if (ent.isDirectory()) walk(p);
      else if (ent.name.endsWith('.jsonl')) {
        for (const line of fs.readFileSync(p, 'utf8').split('\n').filter(Boolean)) {
          try {
            rows.push(JSON.parse(line));
          } catch {}
        }
      }
    }
  };
  walk(root);
  return rows;
}

function seedYesterdayLongChat(nexusHome, sessionId, agentName, mode, count = YESTERDAY_TURN_COUNT) {
  const transportDb = path.join(nexusHome, 'transport.db');
  const legacyDb = path.join(nexusHome, 'nexus.db');
  const dbPath = fs.existsSync(transportDb) ? transportDb : legacyDb;
  const pyCode = `
import json, sqlite3, sys, time
db_path, fallback_path, sid, agent_name, mode, count = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4], sys.argv[5], int(sys.argv[6])
def open_with_turns(path_a, path_b):
    for p in (path_a, path_b):
        c = sqlite3.connect(p)
        c.execute("PRAGMA busy_timeout = 5000")
        row = c.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='agent_session_turns'").fetchone()
        if row:
            return c
        c.close()
    raise RuntimeError(f"agent_session_turns table not found in {path_a} or {path_b}")
conn = open_with_turns(db_path, fallback_path)
base_ms = int(time.time() * 1000) - (24 * 3600 * 1000)
for idx in range(1, count + 1):
    tag = f"{idx:02d}"
    ev_u = idx * 2 - 1
    ev_a = idx * 2
    t_start = base_ms + idx * 60_000
    t_end = t_start + 5_000
    turn_id = f"turn_{sid}_yd_{tag}"
    step_u = 100 + idx * 2 - 1
    step_a = 100 + idx * 2
    conn.execute(
        """INSERT OR REPLACE INTO agent_session_turns
           (id, session_id, status, first_stream_event_id, last_stream_event_id, started_at, updated_at, finalized_at)
           VALUES (?, ?, 'finalized', ?, ?, ?, ?, ?)""",
        (turn_id, sid, ev_u, ev_a, t_start, t_end, t_end),
    )
    user_content = json.dumps({
        "schema": 1,
        "blocks": [{
            "type": "text",
            "text": f"yesterday prompt {mode} #{tag} [yd:{mode}:p{tag}]",
            "stepNumber": step_u,
            "stepId": f"st_yd_{mode}_{tag}_u",
            "turnId": turn_id,
        }],
    })
    asst_content = json.dumps({
        "schema": 1,
        "blocks": [{
            "type": "text",
            "text": f"yesterday reply {mode} #{tag} [yd:{mode}:a{tag}] — archived conversation line for scroll check.",
            "stepNumber": step_a,
            "stepId": f"st_yd_{mode}_{tag}_a",
            "turnId": turn_id,
        }],
    })
    conn.execute(
        """INSERT OR REPLACE INTO agent_session_messages
           (id, session_id, turn_id, ordinal, role, author, content_json, status,
            first_stream_event_id, last_stream_event_id, created_at, updated_at, finalized_at)
           VALUES (?, ?, ?, 0, 'user', 'operator', ?, 'finalized', ?, ?, ?, ?, ?)""",
        (f"msg_{sid}_yd_{tag}_u", sid, turn_id, user_content, ev_u, ev_u, t_start, t_start, t_start),
    )
    conn.execute(
        """INSERT OR REPLACE INTO agent_session_messages
           (id, session_id, turn_id, ordinal, role, author, content_json, status,
            first_stream_event_id, last_stream_event_id, created_at, updated_at, finalized_at)
           VALUES (?, ?, ?, 1, 'assistant', ?, ?, 'finalized', ?, ?, ?, ?, ?)""",
        (f"msg_{sid}_yd_{tag}_a", sid, turn_id, agent_name, asst_content, ev_a, ev_a, t_end, t_end, t_end),
    )
conn.commit()
conn.close()
`;
  const res = spawnSync(PYTHON_BIN, ['-c', pyCode, dbPath, legacyDb, sessionId, agentName, mode, String(count)], {
    encoding: 'utf8',
    timeout: 15_000,
  });
  if (res.status !== 0) {
    throw new Error(`failed to seed yesterday chat for ${agentName}: ${res.stderr || res.stdout}`);
  }
}

async function askLens(code, timeoutMs = 45_000) {
  const askDir = path.join(OUT_DIR, 'ask');
  fs.mkdirSync(askDir, { recursive: true });
  const name = `${Date.now()}_${crypto.randomBytes(4).toString('hex')}.js`;
  const part = path.join(askDir, `${name}.part`);
  const full = path.join(askDir, name);
  const said = `${full}.said`;
  fs.writeFileSync(part, code, 'utf8');
  fs.renameSync(part, full);

  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (fs.existsSync(said)) {
      const raw = fs.readFileSync(said, 'utf8');
      fs.rmSync(said, { force: true });
      const parsed = JSON.parse(raw);
      if (!parsed?.ok) throw new Error(parsed?.error || 'lens ask failed');
      return parsed.value;
    }
    await sleep(100);
  }
  throw new Error(`lens ask timed out after ${timeoutMs}ms`);
}

function readJsonlTail(filePath, maxRows = 40) {
  if (!fs.existsSync(filePath)) return [];
  return fs
    .readFileSync(filePath, 'utf8')
    .split('\n')
    .filter(Boolean)
    .slice(-maxRows)
    .map((l) => {
      try {
        return JSON.parse(l);
      } catch {
        return l;
      }
    });
}

async function main() {
  for (const d of [NEXUS_HOME, LENS_DATA_HOME, LENS_PROFILE, STANDIN_BIN, AGENT_CWD, path.join(HOME_DIR, '.claude')]) {
    fs.mkdirSync(d, { recursive: true, mode: 0o700 });
  }
  fs.writeFileSync(
    path.join(HOME_DIR, '.claude', '.credentials.json'),
    JSON.stringify({
      claudeAiOauth: {
        accessToken: 'standin-synthetic-access',
        refreshToken: 'standin-synthetic-refresh',
        expiresAt: 9_999_999_999_000,
      },
    }) + '\n',
    { mode: 0o600 },
  );

  const claudeBin = writeWrapper(
    'claude',
    `#!/bin/sh
export STANDIN_HARNESS=claude
export STANDIN_JOURNAL=${STANDIN_JOURNAL}
exec ${NODE_BIN} ${MATRIX_DIR}/standin-tui.mjs "$@"
`,
  );
  const claudeAcpBin = writeWrapper(
    'claude-agent-acp',
    `#!/bin/sh
export STANDIN_HARNESS=claude
export STANDIN_JOURNAL=${STANDIN_JOURNAL}
exec ${NODE_BIN} ${MATRIX_DIR}/standin-acp.mjs "$@"
`,
  );

  const nexusBin = path.join(STAGE_DIR, 'bin', 'nexus');
  const hubBin = path.join(STAGE_DIR, 'bin', 'nexus-mcp-hub');
  const gatewayScript = path.join(STAGE_DIR, 'gateway', 'scripts', 'nexus-gateway.mjs');

  // Strict Gateway OFF when gatewayMode === 'off'; real Gateway + pact-recorder beside bridge when gatewayMode === 'beside'.
  const baseEnv = {
    HOME: HOME_DIR,
    USER: 'run',
    LANG: 'C.UTF-8',
    SHELL: '/bin/bash',
    DISPLAY: ':7',
    XDG_RUNTIME_DIR: '/tmp',
    NODE_ENV: 'production',
    NODE_NO_WARNINGS: '1',
    NEXUS_HOME,
    NEXUS_GATEWAY_BIN: withGateway ? gatewayScript : '',
    NEXUS_GATEWAY_ENABLED: withGateway ? '1' : '0',
    ...(withGateway
      ? {
          NEXUS_GATEWAY_NODE: NODE_BIN,
          NEXUS_GATEWAY_DISCOVERY: 'write',
          LENS_NEXUS_GATEWAY_URL: 'http://127.0.0.1:4100',
        }
      : {}),
    NEXUS_CLAUDE_BIN: claudeBin,
    NEXUS_CLAUDE_ACP_CMD: claudeAcpBin,
    LENS_DATA_HOME,
    LENS_ELECTRON_USER_DATA_DIR: LENS_PROFILE,
    LENS_PYTHON: PYTHON_BIN,
    PYTHONPATH: '/runtime/packages:/app/src-tauri/src-python',
    PYTHONDONTWRITEBYTECODE: '1',
    PYTHON_DOTENV_DISABLED: '1',
    PATH: `${STANDIN_BIN}:${path.join(STAGE_DIR, 'bin')}:/usr/local/bin:/usr/bin:/bin`,
  };
  Object.assign(process.env, baseEnv);

  let hubProc = null;
  let gatewayProc = null;
  let xvfbProc = null;
  let electronProc = null;
  let reader = null;

  const stopElectron = async () => {
    if (!electronProc) return;
    const pid = electronProc.pid;
    if (electronProc.exitCode === null) {
      try {
        electronProc.kill('SIGTERM');
      } catch {}
      const deadline = Date.now() + 10_000;
      while (Date.now() < deadline && electronProc.exitCode === null && isPidAlive(pid)) {
        await sleep(150);
      }
      if (electronProc.exitCode === null && isPidAlive(pid)) {
        try {
          electronProc.kill('SIGKILL');
        } catch {}
      }
    }
    electronProc = null;
  };

  const startElectron = async () => {
    await stopElectron();
    fs.rmSync(path.join(OUT_DIR, 'ask'), { recursive: true, force: true });
    const lensLog = fs.openSync(path.join(OUT_DIR, 'lens.log'), 'a');
    electronProc = spawn(
      '/runtime/electron/electron',
      ['--no-first-run', '--no-sandbox', '--disable-gpu', path.join(MATRIX_DIR, 'lens-electron-harness.cjs')],
      { env: baseEnv, stdio: ['ignore', lensLog, lensLog] },
    );
    fs.closeSync(lensLog);

    for (let i = 0; i < 120; i++) {
      if (fs.existsSync(path.join(OUT_DIR, 'ask'))) break;
      if (electronProc.exitCode !== null) {
        throw new Error(`electron exited early (${electronProc.exitCode})`);
      }
      await sleep(250);
    }

    await askLens(
      `
      for (let i = 0; i < 150; i++) {
        if (h.main() && !h.main().webContents.isLoading()) break;
        await h.wait(200);
      }
      await h.wait(3000);
      return true;
      `,
      60_000,
    );
  };

  try {
    // -----------------------------------------------------------------------
    // 1. Start real Nexus daemon (Gateway OFF), mcp-hub, nexus-lens bridge,
    //    launch headless + headed + offline Claude stand-ins, seed yesterday's
    //    long chat (30 finalized turns, 24h old).
    // -----------------------------------------------------------------------
    const tSetup = Date.now();
    const startRes = runCmd(nexusBin, ['daemon', 'start'], { env: baseEnv });
    if (startRes.status !== 0) {
      throw new Error(`daemon start failed: ${startRes.stderr || startRes.stdout}`);
    }
    for (let i = 0; i < 80; i++) {
      if (fs.existsSync(path.join(NEXUS_HOME, 'daemon-ipc-endpoint.json'))) {
        try {
          const ping = await daemonIpcQuery(NEXUS_HOME, 'local.operator.token', null, 3_000);
          if (!ping?.error) break;
        } catch {}
      }
      await sleep(200);
    }
    const bootLogPath = path.join(NEXUS_HOME, 'daemon.log');
    for (let i = 0; i < 60; i++) {
      if (fs.existsSync(bootLogPath) && fs.readFileSync(bootLogPath, 'utf8').includes('post-IPC plugin boot reconciliation complete')) {
        break;
      }
      await sleep(150);
    }

    for (const pname of withGateway ? ['mcp-hub', 'identities', 'pact-recorder'] : ['mcp-hub', 'identities']) {
      const src = path.join(STAGE_DIR, 'plugins', pname);
      if (fs.existsSync(src)) {
        const r = runCmd(nexusBin, ['plugins', 'add', src, '--yes'], { env: baseEnv });
        if (r.status !== 0) throw new Error(`plugins add ${pname} failed: ${r.stderr || r.stdout}`);
      }
    }

    const hubStateDir = path.join(NEXUS_HOME, 'mcp-hub');
    fs.mkdirSync(hubStateDir, { recursive: true, mode: 0o700 });
    const hubLogFd = fs.openSync(path.join(OUT_DIR, 'hub.log'), 'a');
    hubProc = spawn(
      hubBin,
      ['run', '--nexus-home', NEXUS_HOME, '--state-dir', hubStateDir, '--bind', '127.0.0.1:0', '--no-playwright'],
      { env: baseEnv, stdio: ['ignore', hubLogFd, hubLogFd] },
    );
    fs.closeSync(hubLogFd);
    for (let i = 0; i < 60; i++) {
      if (fs.existsSync(path.join(hubStateDir, 'hub.sock'))) break;
      await sleep(150);
    }

    if (withGateway) {
      const gwLogFd = fs.openSync(path.join(OUT_DIR, 'gateway.log'), 'a');
      gatewayProc = spawn(NODE_BIN, [gatewayScript], {
        env: baseEnv,
        stdio: ['ignore', gwLogFd, gwLogFd],
      });
      fs.closeSync(gwLogFd);
      let gwOk = false;
      for (let i = 0; i < 80; i++) {
        try {
          const res = await fetch('http://127.0.0.1:4100/api/v1/health');
          if (res.ok) {
            gwOk = true;
            break;
          }
        } catch {}
        await sleep(250);
      }
      if (!gwOk) throw new Error('gateway beside bridge did not become healthy on port 4100');
    }

    const lensSha = sha256File(LENS_PKG);
    const addLens = runCmd(nexusBin, ['plugins', 'add', LENS_PKG, '--sha256', lensSha, '--no-enable'], { env: baseEnv });
    if (addLens.status !== 0) throw new Error(`plugins add lens failed: ${addLens.stderr || addLens.stdout}`);
    const enLens = runCmd(nexusBin, ['plugins', 'enable', 'lens', '--yes'], { env: baseEnv });
    if (enLens.status !== 0) throw new Error(`plugins enable lens failed: ${enLens.stderr || enLens.stdout}`);

    const woke = await wakeBridge(NEXUS_HOME, { timeoutMs: 25_000 });
    const gwFileExists = fs.existsSync(path.join(NEXUS_HOME, 'gateway.json'));
    report.gatewayOff = !gwFileExists;

    const hlName = 'lens-claude-hl';
    const hdName = 'lens-claude-hd';
    const offName = 'lens-claude-off';

    const lHl = runCmd(
      nexusBin,
      ['launch', '--headless', '--detach', '--json', '--name', hlName, '--cwd', AGENT_CWD, 'claude'],
      { env: baseEnv },
    );
    if (lHl.status !== 0) throw new Error(`launch headless failed: ${lHl.stderr || lHl.stdout}`);

    const lHd = runCmd(
      nexusBin,
      ['launch', '--tui', '--detach', '--json', '--name', hdName, '--cwd', AGENT_CWD, 'claude'],
      { env: baseEnv },
    );
    if (lHd.status !== 0) throw new Error(`launch headed failed: ${lHd.stderr || lHd.stdout}`);

    const lOff = runCmd(
      nexusBin,
      ['launch', '--headless', '--detach', '--json', '--name', offName, '--cwd', AGENT_CWD, 'claude'],
      { env: baseEnv },
    );
    if (lOff.status !== 0) throw new Error(`launch offline-candidate failed: ${lOff.stderr || lOff.stdout}`);

    const findMember = async (name) => {
      const roster = await daemonIpcQuery(NEXUS_HOME, 'agents.roster', {}, 10_000).catch(() => null);
      const rosterList = roster?.result?.agents || roster?.result?.members || [];
      const fromRoster = Array.isArray(rosterList) ? rosterList.find((m) => m.name === name) : null;
      if (fromRoster) return fromRoster;
      const r = await daemonIpcQuery(NEXUS_HOME, 'members', {}, 10_000);
      const list = r?.result?.members || r?.result || [];
      return list.find((m) => m.name === name) || null;
    };
    let hlMember = null;
    let hdMember = null;
    let offMember = null;
    for (let i = 0; i < 60; i++) {
      hlMember = await findMember(hlName);
      hdMember = await findMember(hdName);
      offMember = await findMember(offName);
      if (hlMember?.presence === 'online' && hdMember?.presence === 'online' && offMember?.presence === 'online') {
        break;
      }
      await sleep(250);
    }
    if (hlMember?.presence !== 'online' || hdMember?.presence !== 'online' || offMember?.presence !== 'online') {
      throw new Error(`agents not online: hl=${hlMember?.presence} hd=${hdMember?.presence} off=${offMember?.presence}`);
    }

    // Stop the third agent so offline agents are also exercised on screen.
    runCmd(nexusBin, ['agents', 'stop', offName], { env: baseEnv, timeoutMs: 15_000 });
    await sleep(700);

    const dailyChannel = 'daily-ops';
    if (runDailyCase) {
      runCmd(nexusBin, ['thread', 'new', dailyChannel, '--member', hlName], { env: baseEnv, timeoutMs: 10_000 });
    }

    // Seed yesterday's 30-turn long chat for both headless and headed agents.
    let seededYesterday = false;
    let seedYesterdayError = null;
    try {
      seedYesterdayLongChat(NEXUS_HOME, hlMember.sessionId, hlName, 'headless', YESTERDAY_TURN_COUNT);
      seedYesterdayLongChat(NEXUS_HOME, hdMember.sessionId, hdName, 'headed', YESTERDAY_TURN_COUNT);
      seededYesterday = true;
    } catch (err) {
      seedYesterdayError = String(err?.message || err);
      report.diagnostics.seedYesterdayError = seedYesterdayError;
      console.error(`WARN: seedYesterdayLongChat failed (split-store missing agent_session_turns?): ${seedYesterdayError}`);
    }

    report.agents = {
      headless: { name: hlMember.name, agentId: hlMember.agentId, sessionId: hlMember.sessionId },
      headed: { name: hdMember.name, agentId: hdMember.agentId, sessionId: hdMember.sessionId },
      offline: { name: offMember.name, agentId: offMember.agentId, sessionId: offMember.sessionId },
    };

    const signer = new OperatorProofSigner();
    await signer.register(NEXUS_HOME);
    reader = new PersistentBridgeReader(NEXUS_HOME, signer);
    await reader.connectAndSubscribe({ useFromOffsets: false });

    recordResult(
      'nexus-bridge-setup',
      withGateway ? gwFileExists : !gwFileExists,
      Date.now() - tSetup,
      `gatewayMode=${gatewayMode} gateway.json=${gwFileExists}; bridge pid=${woke.pid}; seededYesterday=${seededYesterday}${seedYesterdayError ? ` (${seedYesterdayError})` : ` (${YESTERDAY_TURN_COUNT} turns)`}; offline=${offName}`,
    );

    // -----------------------------------------------------------------------
    // 2. Start Xvfb :7 + real Lens Electron app (Gateway OFF), enable bridge
    //    localStorage switches, reload, and verify agents appear on screen.
    // -----------------------------------------------------------------------
    const tLens = Date.now();
    fs.mkdirSync('/tmp/.X11-unix', { recursive: true, mode: 0o1777 });
    const xvfbLog = fs.openSync(path.join(OUT_DIR, 'screen.log'), 'a');
    xvfbProc = spawn(
      '/usr/bin/Xvfb',
      [':7', '-screen', '0', '1500x950x24', '-nolisten', 'tcp', '-extension', 'GLX'],
      { env: baseEnv, stdio: ['ignore', xvfbLog, xvfbLog] },
    );
    fs.closeSync(xvfbLog);
    for (let i = 0; i < 50; i++) {
      if (fs.existsSync('/tmp/.X11-unix/X7')) break;
      await sleep(100);
    }

    await startElectron();
    const initText = await askLens(`await h.shot("01-initial"); return { text: await h.text(), buttons: await h.buttons(), bridgeStatus: await h.bridgeStatus() };`);
    report.initialScreen = {
      textSnippet: (initText.text || '').slice(0, 1200),
      buttons: (initText.buttons || []).slice(0, 50),
      bridgeStatus: initText.bridgeStatus,
    };

    const storageInitEntries = {
      'lens.bridgeChat.agents': JSON.stringify([hlMember.agentId]),
      'lens.bridgeChat.headedAgents': JSON.stringify([hdMember.agentId]),
      ...extraStorageEntries,
    };
    const afterEnable = await askLens(
      `
      const entries = ${JSON.stringify(storageInitEntries)};
      await h.js(\`
        const entries = \${JSON.stringify(entries)};
        for (const [k, v] of Object.entries(entries)) {
          localStorage.setItem(k, typeof v === "string" ? v : JSON.stringify(v));
        }
        return true;
      \`);
      await h.reload();
      const reloadedAt = Date.now();
      await h.wait(4000);
      const status = await h.bridgeStatus();
      await h.shot("02-after-bridge-enable");
      return {
        reloadedAt,
        bridgeStatus: status,
        text: await h.text(),
        buttons: await h.buttons(),
      };
      `,
      60_000,
    );
    const bridgeEnabledAt = Number(afterEnable.reloadedAt || Date.now());

    report.bridgeLiveStatus = afterEnable.bridgeStatus;
    report.afterBridgeEnableScreen = {
      textSnippet: (afterEnable.text || '').slice(0, 1500),
      buttons: (afterEnable.buttons || []).slice(0, 60),
    };

    const hasOnScreen = (snap, label) =>
      (snap.text || '').includes(label) || (snap.buttons || []).some((b) => b.includes(label));

    const seesHl = hasOnScreen(afterEnable, hlName);
    const seesHd = hasOnScreen(afterEnable, hdName);
    const seesOff = hasOnScreen(afterEnable, offName);
    const bridgeAvail = Boolean(afterEnable.bridgeStatus?.available);

    recordResult(
      'open-lens-and-see-agents',
      bridgeAvail && seesHl && seesHd && seesOff,
      Date.now() - tLens,
      `bridgeAvailable=${bridgeAvail}(${afterEnable.bridgeStatus?.reason || 'ok'}) seesHl=${seesHl} seesHd=${seesHd} seesOff=${seesOff} buttons=${(afterEnable.buttons || []).length}`,
    );

    // -----------------------------------------------------------------------
    // 3. Human chat journey for both headless and headed agents:
    //    open yesterday's long chat -> scroll up -> write -> answer + tool -> stop
    // -----------------------------------------------------------------------
    const runHumanChatJourney = async (mode, member, shotPrefix) => {
      const tok = `${mode}_${crypto.randomBytes(3).toString('hex')}`;
      const tokHold = `hold_${mode}_${crypto.randomBytes(3).toString('hex')}`;
      const promptText = `[bridge-stream-tool:${tok}]`;
      const expectedMarkers = [`live-chunk-a:${tok}`, `live-chunk-b:${tok}`, `answer:${tok}`];
      const expectedToolOut = `tool-out:${tok}`;
      const newestYesterday = `yd:${mode}:a${String(YESTERDAY_TURN_COUNT).padStart(2, '0')}`;
      const oldestYesterday = `yd:${mode}:a01`;

      const info = {
        agent: member.name,
        agentId: member.agentId,
        token: tok,
        newestYesterday,
        oldestYesterday,
        chatOpened: false,
        sawYesterdayNewest: false,
        sawYesterdayOldestAfterScroll: false,
        uiSendWorked: false,
        liveSeenOnScreen: {},
        claudeWrote: {},
        stopClicked: false,
        stopSettled: false,
        holdCompletedAnyway: false,
      };

      // (a) Open yesterday's long chat
      const tOpen = Date.now();
      try {
        info.chatOpened = await askLens(
          `const ok = await h.openChat(${JSON.stringify(member.name)}); await h.wait(1500); await h.shot(${JSON.stringify(`${shotPrefix}-yesterday`)}); return ok;`,
          30_000,
        );
      } catch (err) {
        info.openError = String(err?.message || err);
        await askLens(`await h.shot(${JSON.stringify(`${shotPrefix}-open-failed`)}); return true;`).catch(() => {});
      }
      if (info.chatOpened) {
        const openedText = await askLens('return await h.text();', 15_000);
        info.sawYesterdayNewest = (openedText || '').includes(newestYesterday);
      }
      recordResult(
        `${mode}-open-yesterdays-chat`,
        info.chatOpened && info.sawYesterdayNewest,
        Date.now() - tOpen,
        `opened=${info.chatOpened} sawNewest(${newestYesterday})=${info.sawYesterdayNewest}`,
      );

      // (b) Scroll up to load older turns from yesterday
      const tScroll = Date.now();
      if (info.chatOpened) {
        const scrollDeadline = Date.now() + 12_000;
        while (Date.now() < scrollDeadline) {
          await askLens('return await h.scrollChatToTop();', 10_000);
          await sleep(800);
          const txt = await askLens('return await h.text();', 10_000);
          if ((txt || '').includes(oldestYesterday)) {
            info.sawYesterdayOldestAfterScroll = true;
            break;
          }
        }
        await askLens(`await h.shot(${JSON.stringify(`${shotPrefix}-scrolled-up`)}); return true;`).catch(() => {});
      }
      recordResult(
        `${mode}-scroll-up-older-history`,
        info.chatOpened && info.sawYesterdayOldestAfterScroll,
        Date.now() - tScroll,
        `opened=${info.chatOpened} sawOldest(${oldestYesterday})=${info.sawYesterdayOldestAfterScroll}`,
      );

      // (c) Write in the Lens composer -> verify live text + tool output + answer vs what Claude wrote
      const tWrite = Date.now();
      const startIdx = reader.pieces.length;
      if (info.chatOpened) {
        try {
          await askLens(
            `
            await h.click("css:textarea,[contenteditable=true],[role=textbox]");
            await h.type(${JSON.stringify(promptText)});
            await h.key("Return");
            return true;
            `,
            20_000,
          );
          info.uiSendWorked = await reader.waitUntil(() => {
            const ps = reader.piecesForSession(member.sessionId, startIdx);
            return ps.some((p) => p.text.includes(`answer:${tok}`) || p.text.includes(`live-chunk-a:${tok}`));
          }, 8_000);
        } catch (err) {
          info.uiSendError = String(err?.message || err);
        }
      }

      if (info.uiSendWorked) {
        await reader.waitUntil(() => {
          const ps = reader.piecesForSession(member.sessionId, startIdx);
          return ps.some((p) => p.text.includes(`answer:${tok}`)) && ps.some((p) => isTurnEndPiece(p.raw));
        }, 15_000);
        await sleep(1_500);
      }

      if (info.chatOpened) {
        await askLens('return await h.expandToolOutputs();', 15_000).catch(() => {});
      }

      const liveScreenText = await askLens(
        `await h.shot(${JSON.stringify(`${shotPrefix}-live`)}); return await h.text();`,
        20_000,
      );
      info.liveScreenSnippet = (liveScreenText || '').slice(0, 1800);
      for (const m of [...expectedMarkers, expectedToolOut]) {
        info.liveSeenOnScreen[m] = (liveScreenText || '').includes(m);
      }

      const journal = readJournal();
      const promptLogged = journal.some((e) => e.mode === mode && String(e.text || '').includes(tok));
      const transcriptBlob =
        mode === 'headed'
          ? JSON.stringify(readHeadedClaudeTranscripts())
          : JSON.stringify(reader.piecesForSession(member.sessionId, startIdx));
      info.claudeWrote = {
        promptLogged,
        hasChunkA: transcriptBlob.includes(`live-chunk-a:${tok}`),
        hasChunkB: transcriptBlob.includes(`live-chunk-b:${tok}`),
        hasToolOut: transcriptBlob.includes(expectedToolOut),
        hasAnswer: transcriptBlob.includes(`answer:${tok}`),
      };

      const liveTextAll = expectedMarkers.every((m) => info.liveSeenOnScreen[m]);
      const claudeWroteAll =
        info.claudeWrote.hasChunkA &&
        info.claudeWrote.hasChunkB &&
        info.claudeWrote.hasToolOut &&
        info.claudeWrote.hasAnswer;

      recordResult(
        `${mode}-write-and-answer`,
        info.chatOpened && info.uiSendWorked && claudeWroteAll && liveTextAll && info.liveSeenOnScreen[expectedToolOut],
        Date.now() - tWrite,
        `opened=${info.chatOpened} uiSend=${info.uiSendWorked} claudeWroteAll=${claudeWroteAll} liveText=${liveTextAll} liveToolOut=${info.liveSeenOnScreen[expectedToolOut]} seen=${JSON.stringify(info.liveSeenOnScreen)}`,
      );

      // (d) Mid-turn Stop from the Lens screen
      const tStop = Date.now();
      const holdIdx = reader.pieces.length;
      if (info.chatOpened && info.uiSendWorked) {
        try {
          await askLens(
            `
            await h.click("css:textarea,[contenteditable=true],[role=textbox]");
            await h.type(${JSON.stringify(`[bridge-hold:${tokHold}]`)});
            await h.key("Return");
            return true;
            `,
            20_000,
          );
          const holdActive = await reader.waitUntil(() => {
            const ps = reader.piecesForSession(member.sessionId, holdIdx);
            return ps.some((p) => p.text.includes(`hold-start:${tokHold}`)) && ps.some((p) => isToolPiece(p.raw));
          }, 12_000);
          if (holdActive) {
            await sleep(500);
            const stopRes = await askLens('return await h.clickStopButton();', 15_000);
            info.stopClicked = Boolean(stopRes?.clicked);
            if (info.stopClicked) {
              info.stopSettled = await reader.waitUntil(() => {
                const ps = reader.piecesForSession(member.sessionId, holdIdx);
                return ps.some((p) => isTurnEndPiece(p.raw));
              }, 10_000);
              await sleep(600);
              const holdPieces = reader.piecesForSession(member.sessionId, holdIdx);
              info.holdCompletedAnyway = holdPieces.some((p) => p.text.includes(`hold-done:${tokHold}`));
            }
          }
        } catch (err) {
          info.stopError = String(err?.message || err);
        }
        await askLens(`await h.shot(${JSON.stringify(`${shotPrefix}-after-stop`)}); return true;`).catch(() => {});
      }
      recordResult(
        `${mode}-stop-mid-turn`,
        info.stopClicked && info.stopSettled && !info.holdCompletedAnyway,
        Date.now() - tStop,
        `stopClicked=${info.stopClicked} stopSettled=${info.stopSettled} holdCompletedAnyway=${info.holdCompletedAnyway}`,
      );

      return info;
    };

    if (runChatCase) {
      report.headless = await runHumanChatJourney('headless', hlMember, '03-headless');
      // Dismiss any modal left open by a failed send so the headed journey can click its own agent cleanly.
      await askLens(
        'await h.click("button:Cancel").catch(() => {}); await h.key("Escape").catch(() => {}); await h.wait(300); return true;',
        10_000,
      ).catch(() => {});
      report.headed = await runHumanChatJourney('headed', hdMember, '04-headed');

      // ---------------------------------------------------------------------
      // 4. Close Lens completely and open it again (real app quit + restart)
      //    Verify agents appear and both yesterday's chat + newly written turn
      //    are still seen on screen for headless and headed!
      // ---------------------------------------------------------------------
      {
        const tReopen = Date.now();
        await startElectron();
        await sleep(2_500);
        const reopenSnap = await askLens(
          `await h.shot("05-reopened-home"); return { text: await h.text(), buttons: await h.buttons(), bridgeStatus: await h.bridgeStatus() };`,
          45_000,
        );
        const reopenSeesAll =
          hasOnScreen(reopenSnap, hlName) && hasOnScreen(reopenSnap, hdName) && hasOnScreen(reopenSnap, offName);

        const checkReopenChat = async (mode, member, prevInfo, shotName) => {
          let opened = false;
          let hasYesterday = false;
          let hasNewAnswer = false;
          try {
            opened = await askLens(
              `const ok = await h.openChat(${JSON.stringify(member.name)}); await h.wait(1500); await h.shot(${JSON.stringify(shotName)}); return ok;`,
              30_000,
            );
            if (opened) {
              const txt = await askLens('return await h.text();', 15_000);
              hasYesterday = (txt || '').includes(prevInfo.newestYesterday);
              hasNewAnswer = (txt || '').includes(`answer:${prevInfo.token}`);
            }
          } catch {}
          return { opened, hasYesterday, hasNewAnswer };
        };

        const hlReopen = await checkReopenChat('headless', hlMember, report.headless, '06-reopened-headless');
        const hdReopen = await checkReopenChat('headed', hdMember, report.headed, '07-reopened-headed');
        report.reopen = {
          bridgeStatus: reopenSnap.bridgeStatus,
          reopenSeesAll,
          headless: hlReopen,
          headed: hdReopen,
        };

        const ok =
          Boolean(reopenSnap.bridgeStatus?.available) &&
          reopenSeesAll &&
          hlReopen.opened &&
          hlReopen.hasYesterday &&
          hlReopen.hasNewAnswer &&
          hdReopen.opened &&
          hdReopen.hasYesterday &&
          hdReopen.hasNewAnswer;

        recordResult(
          'close-and-open-again',
          ok,
          Date.now() - tReopen,
          `bridgeAvail=${Boolean(reopenSnap.bridgeStatus?.available)} seesAll=${reopenSeesAll} hl=${JSON.stringify(hlReopen)} hd=${JSON.stringify(hdReopen)}`,
        );
      }
    }

    // -----------------------------------------------------------------------
    // 5. "Lens in daily use without the Gateway":
    //    start a new agent, stop & resume it, choose the model, write into a
    //    channel, unread badge appears and goes, answer a permission question.
    // -----------------------------------------------------------------------
    if (runDailyCase) {
      const DAILY_GROUP = 'lens-daily-use-no-gateway';
      const newAgentName = 'daily-worker';

      // (1) Start a new agent from the Lens UI
      const tNew = Date.now();
      let newAgentMember = null;
      let createRes = { submitted: false };
      try {
        createRes = await askLens(`return await h.createNewAgent(${JSON.stringify(newAgentName)});`, 30_000);
        if (createRes?.submitted) {
          const deadline = Date.now() + 25_000;
          while (Date.now() < deadline) {
            newAgentMember = await findMember(newAgentName);
            if (newAgentMember?.presence === 'online') break;
            await sleep(400);
          }
        }
      } catch (err) {
        createRes = { submitted: false, error: String(err?.message || err) };
      }
      const afterNewText = await askLens('await h.shot("10-daily-new-agent"); return await h.text();', 15_000).catch(() => '');
      const seesNewAgent = (afterNewText || '').includes(newAgentName);
      report.dailyUse.startNewAgent = { createRes, presence: newAgentMember?.presence || null, seesNewAgent };
      recordResult(
        'start-new-agent',
        Boolean(createRes?.submitted && newAgentMember?.presence === 'online' && seesNewAgent),
        Date.now() - tNew,
        `submitted=${Boolean(createRes?.submitted)} presence=${newAgentMember?.presence || 'missing'} seesOnScreen=${seesNewAgent}`,
        DAILY_GROUP,
      );

      // (2) Stop and resume the agent from the Lens UI
      const tStopResume = Date.now();
      const targetLifecycleName = newAgentMember?.presence === 'online' ? newAgentName : hlName;
      let stoppedOffline = false;
      let resumedOnline = false;
      let stopMenuRes = null;
      let resumeMenuRes = null;
      try {
        const menu = await askLens(`return await h.openAgentMenu(${JSON.stringify(targetLifecycleName)});`, 15_000);
        if (menu?.opened) {
          stopMenuRes = await askLens('return await h.clickMenuItem("Stop agent");', 10_000);
        }
        if (stopMenuRes?.clicked) {
          const stopDeadline = Date.now() + 15_000;
          while (Date.now() < stopDeadline) {
            const m = await findMember(targetLifecycleName);
            if (m && m.presence !== 'online' && m.presence !== 'busy') {
              stoppedOffline = true;
              break;
            }
            await sleep(300);
          }
        }
        await askLens('await h.shot("11a-daily-agent-stopped"); return true;', 10_000).catch(() => {});

        if (stoppedOffline) {
          const rMenu = await askLens(`return await h.openAgentMenu(${JSON.stringify(targetLifecycleName)});`, 15_000);
          if (rMenu?.opened) {
            resumeMenuRes = await askLens('return await h.clickMenuItem("Resume agent");', 10_000);
          }
          if (!resumeMenuRes?.clicked) {
            await askLens(`await h.openChat(${JSON.stringify(targetLifecycleName)}); return true;`, 15_000).catch(() => {});
            resumeMenuRes = await askLens('return await h.clickMenuItem("Resume");', 10_000);
          }
          if (resumeMenuRes?.clicked) {
            const resumeDeadline = Date.now() + 20_000;
            while (Date.now() < resumeDeadline) {
              const m = await findMember(targetLifecycleName);
              if (m?.presence === 'online') {
                resumedOnline = true;
                break;
              }
              await sleep(350);
            }
          }
        }
      } catch (err) {
        report.dailyUse.stopResumeError = String(err?.message || err);
      }
      await askLens('await h.shot("11b-daily-agent-resumed"); return true;', 10_000).catch(() => {});
      report.dailyUse.stopAndResume = {
        target: targetLifecycleName,
        stopMenuRes,
        stoppedOffline,
        resumeMenuRes,
        resumedOnline,
      };
      recordResult(
        'stop-and-resume-agent',
        stoppedOffline && resumedOnline,
        Date.now() - tStopResume,
        `target=${targetLifecycleName} stoppedOffline=${stoppedOffline} resumedOnline=${resumedOnline}`,
        DAILY_GROUP,
      );

      // (3) Choose the model from the Lens UI composer picker
      const tModel = Date.now();
      let modelRes = { picked: false };
      let journalSawModelChange = false;
      try {
        const opened = await askLens(`return await h.openChat(${JSON.stringify(hlName)});`, 20_000);
        if (opened) {
          modelRes = await askLens('return await h.chooseModel("Stand-in Fast");', 20_000);
          const deadline = Date.now() + 8_000;
          while (Date.now() < deadline) {
            journalSawModelChange = readJournal().some(
              (e) => e.event === 'model_changed' && e.model === 'standin-fast',
            );
            if (journalSawModelChange) break;
            await sleep(250);
          }
        }
      } catch (err) {
        modelRes = { picked: false, error: String(err?.message || err) };
      }
      await askLens('await h.shot("12-daily-model-chosen"); return true;', 10_000).catch(() => {});
      const chipShowsFast = String(modelRes?.after || '').toLowerCase().includes('fast');
      report.dailyUse.chooseModel = { modelRes, chipShowsFast, journalSawModelChange };
      recordResult(
        'choose-model',
        Boolean(modelRes?.picked && (chipShowsFast || journalSawModelChange) && journalSawModelChange),
        Date.now() - tModel,
        `picked=${Boolean(modelRes?.picked)} after=${JSON.stringify(modelRes?.after || '')} journalChanged=${journalSawModelChange}`,
        DAILY_GROUP,
      );

      // (4) Write into a channel from the Lens UI
      const tChan = Date.now();
      const chanTok = `chan_${crypto.randomBytes(3).toString('hex')}`;
      const chanBody = `Daily check post ${chanTok}`;
      let chanOpened = false;
      let chanSeenOnScreen = false;
      let chanPersisted = false;
      try {
        chanOpened = await askLens(`return await h.openChannel(${JSON.stringify(dailyChannel)});`, 20_000);
        if (chanOpened) {
          await askLens(
            `
            await h.click("css:textarea,[contenteditable=true],[role=textbox]");
            await h.type(${JSON.stringify(chanBody)});
            await h.key("Return");
            return true;
            `,
            20_000,
          );
          const deadline = Date.now() + 10_000;
          while (Date.now() < deadline) {
            const txt = await askLens('return await h.text();', 10_000);
            if ((txt || '').includes(chanTok)) {
              chanSeenOnScreen = true;
              break;
            }
            await sleep(300);
          }
          const hist = await daemonIpcQuery(
            NEXUS_HOME,
            'thread.history',
            { thread: dailyChannel, limit: 20 },
            8_000,
          ).catch(() => null);
          chanPersisted = JSON.stringify(hist || {}).includes(chanTok);
        }
      } catch (err) {
        report.dailyUse.channelError = String(err?.message || err);
      }
      await askLens('await h.shot("13-daily-channel-write"); return true;', 10_000).catch(() => {});
      report.dailyUse.writeChannel = { channel: dailyChannel, chanOpened, chanSeenOnScreen, chanPersisted };
      recordResult(
        'write-into-channel',
        chanOpened && chanSeenOnScreen && chanPersisted,
        Date.now() - tChan,
        `channel=#${dailyChannel} opened=${chanOpened} seenOnScreen=${chanSeenOnScreen} persisted=${chanPersisted}`,
        DAILY_GROUP,
      );

      // (5) Unread badge appears when another agent posts to the channel, then goes when opened
      const tUnread = Date.now();
      const unreadTok = `unread_${crypto.randomBytes(3).toString('hex')}`;
      let badgeAppeared = false;
      let badgeCleared = false;
      let unreadPostVisible = false;
      try {
        // Navigate away from #daily-ops before the peer posts.
        await askLens(`return await h.openChat(${JSON.stringify(hdName)});`, 15_000);
        await sleep(500);
        // Ask the real headless peer agent to post into #daily-ops using its own agent credentials.
        await reader.sendLiveCommand('chat.prompt', {
          agentId: hlMember.agentId,
          expectedSessionId: hlMember.sessionId,
          name: hlName,
          text: `[bridge-post:${dailyChannel}:${unreadTok}]`,
        });
        let postStatus = 1;
        const postDeadline = Date.now() + 10_000;
        while (Date.now() < postDeadline) {
          const posted = readJournal().find((e) => e.event === 'channel_posted' && e.token === unreadTok);
          if (posted) {
            postStatus = posted.status;
            if (posted.stderr) report.dailyUse.unreadPostStderr = posted.stderr;
            break;
          }
          await sleep(200);
        }
        report.dailyUse.unreadPostStatus = postStatus;
        if (postStatus === 0) {
          const appearDeadline = Date.now() + 12_000;
          while (Date.now() < appearDeadline) {
            const st = await askLens(`return await h.hasChannelUnread(${JSON.stringify(dailyChannel)});`, 10_000);
            if (st?.unread) {
              badgeAppeared = true;
              break;
            }
            await sleep(300);
          }
          await askLens('await h.shot("14a-daily-unread-shown"); return true;', 10_000).catch(() => {});

          if (badgeAppeared) {
            await askLens(`return await h.openChannel(${JSON.stringify(dailyChannel)});`, 15_000);
            const clearDeadline = Date.now() + 10_000;
            while (Date.now() < clearDeadline) {
              const st = await askLens(`return await h.hasChannelUnread(${JSON.stringify(dailyChannel)});`, 10_000);
              const txt = await askLens('return await h.text();', 10_000);
              if ((txt || '').includes(unreadTok)) unreadPostVisible = true;
              if (st?.foundRow && !st.unread && unreadPostVisible) {
                badgeCleared = true;
                break;
              }
              await sleep(300);
            }
          }
        }
      } catch (err) {
        report.dailyUse.unreadError = String(err?.message || err);
      }
      await askLens('await h.shot("14b-daily-unread-cleared"); return true;', 10_000).catch(() => {});
      report.dailyUse.unreadBadge = { badgeAppeared, badgeCleared, unreadPostVisible };
      recordResult(
        'unread-badge-appears-and-goes',
        badgeAppeared && badgeCleared && unreadPostVisible,
        Date.now() - tUnread,
        `badgeAppeared=${badgeAppeared} badgeCleared=${badgeCleared} postVisible=${unreadPostVisible}`,
        DAILY_GROUP,
      );

      // (6) Answer a permission question from the Lens UI
      const tPerm = Date.now();
      const permTok = `perm_${crypto.randomBytes(3).toString('hex')}`;
      let permPromptSeen = false;
      let permClicked = false;
      let permResolvedOnScreen = false;
      let permResolvedInAgent = false;
      try {
        // Disable default auto-approve for this agent so Nexus holds session/request_permission
        // for the human operator in Lens instead of auto-approving unattended.
        const metaRes = await daemonIpcQuery(NEXUS_HOME, 'metadata.set', {
          entity: 'agent',
          id: hlMember.agentId,
          metadata: { autoApprovePermissions: false },
        }).catch((err) => ({ error: String(err?.message || err) }));
        report.dailyUse.permissionMetaSet = metaRes;
        const opened = await askLens(`return await h.openChat(${JSON.stringify(hlName)});`, 20_000);
        if (opened) {
          const permStartIdx = reader.pieces.length;
          await askLens(
            `
            await h.click("css:textarea,[contenteditable=true],[role=textbox]");
            await h.type(${JSON.stringify(`[bridge-perm:${permTok}]`)});
            await h.key("Return");
            return true;
            `,
            20_000,
          );
          const askDeadline = Date.now() + 15_000;
          while (Date.now() < askDeadline) {
            const ans = await askLens(
              `return await h.answerPermission(${JSON.stringify(`Run check ${permTok}`)}, "Allow once");`,
              10_000,
            );
            if (ans?.sawPrompt) {
              permPromptSeen = true;
              await askLens('await h.shot("15a-daily-perm-prompt"); return true;', 10_000).catch(() => {});
              if (ans.clicked) {
                permClicked = true;
                break;
              }
            }
            await sleep(300);
          }
          if (permClicked) {
            await reader.waitUntil(() => {
              const ps = reader.piecesForSession(hlMember.sessionId, permStartIdx);
              return ps.some((p) => p.text.includes(`perm-resolved:${permTok}:allow_once`));
            }, 15_000);
            const screenDeadline = Date.now() + 8_000;
            while (Date.now() < screenDeadline) {
              const txt = await askLens('return await h.text();', 10_000);
              if ((txt || '').includes(`perm-resolved:${permTok}:allow_once`)) {
                permResolvedOnScreen = true;
                break;
              }
              await sleep(250);
            }
            permResolvedInAgent = readJournal().some(
              (e) =>
                e.event === 'permission_resolved' &&
                e.token === permTok &&
                e.optionId === 'allow_once',
            );
          }
        }
      } catch (err) {
        report.dailyUse.permissionError = String(err?.message || err);
      }
      await askLens('await h.shot("15b-daily-perm-resolved"); return true;', 10_000).catch(() => {});
      report.dailyUse.permission = {
        permTok,
        permPromptSeen,
        permClicked,
        permResolvedOnScreen,
        permResolvedInAgent,
      };
      recordResult(
        'answer-permission-question',
        permPromptSeen && permClicked && permResolvedOnScreen && permResolvedInAgent,
        Date.now() - tPerm,
        `promptSeen=${permPromptSeen} clicked=${permClicked} resolvedOnScreen=${permResolvedOnScreen} resolvedInAgent=${permResolvedInAgent}`,
        DAILY_GROUP,
      );
    }

    // -----------------------------------------------------------------------
    // 6. Local bridge surface checks without the Gateway:
    //    Python nexus.status/nexus.members, agent.doctor, agent.runtime.list,
    //    local.runtime.subagentsRecent, live.command.status, dm.recency &
    //    dm.history, signed spawn/evict/delete, and zero Gateway fallback calls.
    // -----------------------------------------------------------------------
    if (runSurfacesCase) {
      const SURFACES_GROUP = 'lens-bridge-surfaces-no-gateway';

      // (1) Python nexus.status and nexus.members over daemon IPC (only after switches ON)
      const tPy = Date.now();
      let pyStatus = null;
      let pyMembers = null;
      try {
        const rawStatus = await askLens(
          'return await h.js(`return await window.lensElectron.invokeEnvelope("nexus.status", {});`);',
          15_000,
        );
        const rawMembers = await askLens(
          'return await h.js(`return await window.lensElectron.invokeEnvelope("nexus.members", {});`);',
          15_000,
        );
        pyStatus = rawStatus && rawStatus.__lensInvokeResult === true ? rawStatus.value : rawStatus;
        pyMembers = rawMembers && rawMembers.__lensInvokeResult === true ? rawMembers.value : rawMembers;
      } catch (err) {
        report.surfaces.pythonError = String(err?.message || err);
      }
      const pyMemberNames = Array.isArray(pyMembers?.members)
        ? pyMembers.members.map((m) => m.name)
        : [];
      const pyOk =
        pyStatus?.connected === true &&
        pyStatus?.gatewayUrl === 'bridge://local' &&
        pyStatus?.recordingMode === 'bridge' &&
        pyMemberNames.includes(hlName) &&
        pyMemberNames.includes(hdName);
      report.surfaces.python = { status: pyStatus, memberNames: pyMemberNames };
      recordResult(
        'python-status-and-members',
        pyOk,
        Date.now() - tPy,
        `connected=${pyStatus?.connected} mode=${pyStatus?.recordingMode} gw=${pyStatus?.gatewayUrl} members=${JSON.stringify(pyMemberNames)}`,
        SURFACES_GROUP,
      );

      // (2) Agent health check (core.query agent.doctor) + open chat lane
      const tDoc = Date.now();
      let doctorRes = null;
      try {
        await askLens(`return await h.click(${JSON.stringify(hlName)});`, 15_000);
        await sleep(500);
        doctorRes = await askLens(
          `return await h.js(\`return await window.lensElectron.bridgeLive.request("core.query", { method: "agent.doctor", params: { name: ${JSON.stringify(hlMember.sessionId)} } });\`);`,
          15_000,
        );
      } catch (err) {
        report.surfaces.doctorError = String(err?.message || err);
      }
      const doctorAgents = Array.isArray(doctorRes?.result?.agents) ? doctorRes.result.agents : [];
      const doctorMatched = doctorAgents.some((a) => a.sessionId === hlMember.sessionId);
      report.surfaces.doctor = { ok: doctorRes?.ok, healthy: doctorRes?.result?.healthy, matched: doctorMatched };
      recordResult(
        'agent-health-doctor',
        Boolean(doctorRes?.ok === true && doctorMatched),
        Date.now() - tDoc,
        `ok=${doctorRes?.ok} healthy=${doctorRes?.result?.healthy} matched=${doctorMatched} count=${doctorAgents.length}`,
        SURFACES_GROUP,
      );

      // (3) Runtimes & earlier sessions (core.query agent.runtime.list)
      const tRt = Date.now();
      let rtRes = null;
      try {
        rtRes = await askLens(
          `return await h.js(\`return await window.lensElectron.bridgeLive.request("core.query", { method: "agent.runtime.list", params: { agentId: ${JSON.stringify(hlMember.agentId)}, includeStopped: true } });\`);`,
          15_000,
        );
      } catch (err) {
        report.surfaces.runtimesError = String(err?.message || err);
      }
      const rtRows = Array.isArray(rtRes?.result?.runtimes) ? rtRes.result.runtimes : [];
      const rtMatched = rtRows.some((r) => r.runtimeId === hlMember.sessionId);
      report.surfaces.runtimes = { ok: rtRes?.ok, count: rtRows.length, matched: rtMatched };
      recordResult(
        'agent-runtimes-list',
        Boolean(rtRes?.ok === true && rtMatched),
        Date.now() - tRt,
        `ok=${rtRes?.ok} count=${rtRows.length} matched=${rtMatched}`,
        SURFACES_GROUP,
      );

      // (4) Recent subagents (core.query local.runtime.subagentsRecent)
      const tSub = Date.now();
      let subRes = null;
      try {
        subRes = await askLens(
          `return await h.js(\`return await window.lensElectron.bridgeLive.request("core.query", { method: "local.runtime.subagentsRecent", params: { runtimeId: ${JSON.stringify(hlMember.sessionId)}, limit: 20 } });\`);`,
          15_000,
        );
      } catch (err) {
        report.surfaces.subagentsError = String(err?.message || err);
      }
      const subOk = subRes?.ok === true && Array.isArray(subRes?.result?.subagents);
      report.surfaces.subagents = {
        ok: subRes?.ok,
        error: subRes?.error ?? null,
        count: Array.isArray(subRes?.result?.subagents) ? subRes.result.subagents.length : null,
      };
      recordResult(
        'recent-subagents',
        subOk,
        Date.now() - tSub,
        `ok=${subRes?.ok} count=${report.surfaces.subagents.count} err=${subRes?.error ?? 'none'}`,
        SURFACES_GROUP,
      );

      // (5) Compact / live command status (live.command.status)
      const tCmp = Date.now();
      let cmpStatusRes = null;
      try {
        cmpStatusRes = await askLens(
          `return await h.js(\`return await window.lensElectron.bridgeLive.request("live.command.status", { callId: "surface-probe-call" });\`);`,
          15_000,
        );
      } catch (err) {
        report.surfaces.compactStatusError = String(err?.message || err);
      }
      const cmpOk = cmpStatusRes?.ok === true && typeof cmpStatusRes?.result?.found === 'boolean';
      report.surfaces.compactStatus = { ok: cmpStatusRes?.ok, result: cmpStatusRes?.result ?? null };
      recordResult(
        'compact-command-status',
        cmpOk,
        Date.now() - tCmp,
        `ok=${cmpStatusRes?.ok} found=${cmpStatusRes?.result?.found}`,
        SURFACES_GROUP,
      );

      // (6) Recent DMs & DM preview (message.dm + dm.recency + dm.history)
      const tDm = Date.now();
      const dmTok = `dm-surface-${crypto.randomBytes(3).toString('hex')}`;
      let dmSendRes = null;
      let dmRecencyRes = null;
      let dmHistRes = null;
      try {
        dmSendRes = await askLens(
          `return await h.js(\`return await window.lensElectron.bridgeLive.request("live.command", { callId: ${JSON.stringify('dm-' + dmTok)}, method: "message.dm", params: { to: ${JSON.stringify(hlName)}, body: ${JSON.stringify('preview ' + dmTok)} } });\`);`,
          15_000,
        );
        dmRecencyRes = await askLens(
          `return await h.js(\`return await window.lensElectron.bridgeLive.request("core.query", { method: "dm.recency", params: { limit: 20 } });\`);`,
          15_000,
        );
        dmHistRes = await askLens(
          `return await h.js(\`return await window.lensElectron.bridgeLive.request("core.query", { method: "dm.history", params: { peer: ${JSON.stringify(hlName)}, limit: 6 } });\`);`,
          15_000,
        );
      } catch (err) {
        report.surfaces.dmError = String(err?.message || err);
      }
      const recencyPeers = Array.isArray(dmRecencyRes?.result?.peers) ? dmRecencyRes.result.peers : [];
      const recencyHasPeer = recencyPeers.some((p) => p.name === hlName && Number(p.when) > 0);
      const dmItems = Array.isArray(dmHistRes?.result?.items) ? dmHistRes.result.items : [];
      const dmHasTok = dmItems.some((item) => String(item.body || '').includes(dmTok));
      report.surfaces.dm = {
        sendOk: dmSendRes?.ok,
        recencyOk: dmRecencyRes?.ok,
        recencyHasPeer,
        histOk: dmHistRes?.ok,
        dmHasTok,
      };
      recordResult(
        'dm-recency-and-history',
        Boolean(dmSendRes?.ok && recencyHasPeer && dmHasTok),
        Date.now() - tDm,
        `sendOk=${dmSendRes?.ok} recencyHasPeer=${recencyHasPeer} dmHasTok=${dmHasTok}`,
        SURFACES_GROUP,
      );

      // (7) Signed spawn -> evict -> fail-closed unconfirmed delete -> confirmed delete
      const tLife = Date.now();
      const tempName = 'surface-temp';
      let spawnRes = null;
      let evictRes = null;
      let unconfirmedDelRes = null;
      let deleteRes = null;
      let purgedFromRoster = false;
      try {
        spawnRes = await askLens(
          `return await h.js(\`return await window.lensElectron.bridgeLive.request("live.command", { callId: "surface-spawn-1", method: "agent.spawn", params: { kind: "claude", name: ${JSON.stringify(tempName)}, cwd: ${JSON.stringify(AGENT_CWD)}, headless: true } });\`);`,
          45_000,
        );
        const tempMember = await findMember(tempName);
        if (tempMember?.agentId) {
          evictRes = await askLens(
            `return await h.js(\`return await window.lensElectron.bridgeLive.request("live.command", { callId: "surface-evict-1", method: "agent.evict", params: { name: ${JSON.stringify(tempName)}, agentId: ${JSON.stringify(tempMember.agentId)} } });\`);`,
            15_000,
          );
          unconfirmedDelRes = await askLens(
            `return await h.js(\`return await window.lensElectron.bridgeLive.request("live.command", { callId: "surface-del-no-confirm", method: "agent.delete", params: { name: ${JSON.stringify(tempName)}, agentId: ${JSON.stringify(tempMember.agentId)} } });\`);`,
            15_000,
          );
          deleteRes = await askLens(
            `return await h.js(\`return await window.lensElectron.bridgeLive.request("live.command", { callId: "surface-del-confirmed", method: "agent.delete", params: { name: ${JSON.stringify(tempName)}, agentId: ${JSON.stringify(tempMember.agentId)}, confirm: true, confirmName: ${JSON.stringify(tempName)} } });\`);`,
            15_000,
          );
          await sleep(500);
          purgedFromRoster = (await findMember(tempName)) == null;
        }
      } catch (err) {
        report.surfaces.lifecycleError = String(err?.message || err);
      }
      const unconfirmedRefused =
        unconfirmedDelRes?.ok === false || unconfirmedDelRes?.result?.status === 'rejected';
      const spawnOk = spawnRes?.ok === true && spawnRes?.result?.status === 'done';
      const evictOk = evictRes?.ok === true && evictRes?.result?.status === 'done';
      const deleteOk = deleteRes?.ok === true && deleteRes?.result?.status === 'done';
      report.surfaces.lifecycle = {
        spawnOk,
        evictOk,
        unconfirmedRefused,
        deleteOk,
        purgedFromRoster,
      };
      recordResult(
        'spawn-evict-and-delete',
        spawnOk && evictOk && unconfirmedRefused && deleteOk && purgedFromRoster,
        Date.now() - tLife,
        `spawnOk=${spawnOk} evictOk=${evictOk} unconfirmedRefused=${unconfirmedRefused} deleteOk=${deleteOk} purged=${purgedFromRoster}`,
        SURFACES_GROUP,
      );

      // (8) Zero forbidden Gateway invokes for any wired surface after bridge switch-on
      const tZero = Date.now();
      const bridgeCaps = Array.isArray(report.bridgeLiveStatus?.capabilities)
        ? report.bridgeLiveStatus.capabilities
        : [];
      const forbiddenCommands = new Set([
        'nexus.agent_launch',
        'nexus.delete_agent',
        'nexus.evict_agent',
        'nexus.agent_doctor',
        'nexus.agent_runtimes',
        'nexus.runtimes',
        'nexus.compact_status',
        'nexus.session_subagents',
        'nexus.dm_recency',
        'nexus.dm_history',
      ]);
      if (bridgeCaps.includes('messaging')) {
        forbiddenCommands.add('nexus.threads');
      }
      const askedAfter = readJsonlTail(path.join(OUT_DIR, 'asked.jsonl'), 500);
      const leaked = askedAfter
        .filter((r) => r && Number(r.at || 0) >= bridgeEnabledAt && forbiddenCommands.has(r.command))
        .map((r) => r.command);
      report.surfaces.leakedGatewayCommands = leaked;
      recordResult(
        'zero-gateway-surface-invokes',
        leaked.length === 0,
        Date.now() - tZero,
        `leaked=${JSON.stringify(leaked)}`,
        SURFACES_GROUP,
      );
    }
  } finally {
    if (reader) reader.disconnect();
    await stopElectron();
    if (xvfbProc && xvfbProc.exitCode === null) {
      try {
        xvfbProc.kill('SIGTERM');
      } catch {}
    }
    const bPid = readBridgePid(NEXUS_HOME);
    if (bPid > 0) {
      try {
        process.kill(bPid, 'SIGTERM');
      } catch {}
    }
    if (gatewayProc && gatewayProc.exitCode === null) {
      try {
        gatewayProc.kill('SIGTERM');
      } catch {}
    }
    if (hubProc && hubProc.exitCode === null) {
      try {
        hubProc.kill('SIGTERM');
      } catch {}
    }
    runCmd(nexusBin, ['daemon', 'stop'], { env: baseEnv, timeoutMs: 10_000 });
    for (const [src, dst] of [
      [path.join(NEXUS_HOME, 'daemon.log'), path.join(OUT_DIR, 'daemon.log')],
      [STANDIN_JOURNAL, path.join(OUT_DIR, 'standin-journal.jsonl')],
      [path.join(NEXUS_HOME, 'lens-bridge', 'bridge.log'), path.join(OUT_DIR, 'bridge.log')],
    ]) {
      try {
        if (fs.existsSync(src)) fs.copyFileSync(src, dst);
      } catch {}
    }

    report.diagnostics = {
      windowConsole: readJsonlTail(path.join(OUT_DIR, 'window.jsonl'), 60),
      mainErrors: readJsonlTail(path.join(OUT_DIR, 'main.jsonl'), 30),
      refusedInvokes: readJsonlTail(path.join(OUT_DIR, 'asked.jsonl'), 120).filter((r) => r && r.refused),
      totalInvokes: readJsonlTail(path.join(OUT_DIR, 'asked.jsonl'), 500).length,
    };
    fs.writeFileSync(path.join(OUT_DIR, 'screen-report.json'), JSON.stringify(report, null, 2) + '\n', 'utf8');
  }

  const passed = results.filter((r) => r.pass).length;
  const failed = results.filter((r) => !r.pass).length;
  console.log(`\nSUMMARY|${defaultGroup}|passed=${passed}|failed=${failed}|total=${results.length}`);
  process.exit(failed === 0 && results.length > 0 ? 0 : 1);
}

main().catch((err) => {
  console.error(`FATAL: ${err?.stack || err}`);
  process.exit(1);
});
