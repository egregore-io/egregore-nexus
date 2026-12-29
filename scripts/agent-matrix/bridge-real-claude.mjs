#!/usr/bin/env node
// Real-Claude Gateway-OFF bridge verification runner (Linux VM / host, no container, no stand-ins).
// Exercises all 7 bridge-chat-no-gateway cases against real `claude` (headless ACP + headed TUI):
//   1. setup-and-auth          (Gateway OFF, Ed25519 proof auth, forged proof refused, sql disabled)
//   2. headless-chat-and-stop  (real Bash tool output + live text + answer + mid-turn chat.stop + follow-up)
//   3. headed-chat-and-stop    (real Bash tool output + live text + answer + mid-turn chat.stop + follow-up)
//   4. midturn-reader-restart  (reader disconnect mid-turn -> WAL replay via fromOffsets, 0 missing/dups)
//   5. midturn-bridge-restart  (bridge SIGKILL mid-turn -> snapshot backfill into WAL, 0 missing/dups)
//   6. midturn-daemon-restart  (daemon-only restart mid-turn while headed Claude keeps running, 0 missing/dups)
//   7. midturn-kill-not-busy   (headed Claude SIGKILL mid-turn -> comeback presence=online + fresh chat)
//
// Strictly isolated to the supplied --nexus-home (never touches ~/.nexus or unrelated processes).

import { spawn, spawnSync } from 'node:child_process';
import crypto from 'node:crypto';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import {
  FramedSocketClient,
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

function usage() {
  console.error(`Usage: bridge-real-claude.mjs --stage <dir> --nexus-home <dir> [--lens-pkg <path>] [options]

Required:
  --stage <dir>        Path to packaged Nexus stage directory
  --nexus-home <dir>   Isolated NEXUS_HOME directory (refuses ~/.nexus)

Optional:
  --lens-pkg <path>    Path to nexus-lens-*.tar.gz (or unpacked plugin dir); auto-checked in <stage>/plugins/lens if omitted
  --work-dir <dir>     Parent directory for per-agent cwd folders (default: <nexus-home>/work)
  --model <name>       Model for headed Claude launch (default: haiku)
  --filter <subcase>   Run only one case after setup (e.g. headed-chat-and-stop)
  --clean              Stop any daemon in --nexus-home and reset --nexus-home before starting
  --keep-running       Leave daemon and agents running on exit for inspection
`);
}

function parseArgs(argv) {
  const opts = {
    stage: '',
    nexusHome: process.env.NEXUS_HOME || '',
    lensPkg: '',
    workDir: '',
    model: 'haiku',
    filter: '',
    clean: false,
    keepRunning: false,
  };
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a === '--stage') opts.stage = argv[++i] || '';
    else if (a === '--nexus-home') opts.nexusHome = argv[++i] || '';
    else if (a === '--lens-pkg') opts.lensPkg = argv[++i] || '';
    else if (a === '--work-dir') opts.workDir = argv[++i] || '';
    else if (a === '--model') opts.model = argv[++i] || 'haiku';
    else if (a === '--filter') opts.filter = argv[++i] || '';
    else if (a === '--clean') opts.clean = true;
    else if (a === '--keep-running') opts.keepRunning = true;
    else if (a === '-h' || a === '--help') {
      usage();
      process.exit(0);
    } else {
      console.error(`ERROR: unknown argument: ${a}`);
      usage();
      process.exit(2);
    }
  }
  return opts;
}

function assertSafeNexusHome(nexusHome) {
  const liveHome = path.resolve(os.homedir(), '.nexus');
  const resolved = path.resolve(nexusHome);
  if (
    resolved === liveHome ||
    resolved.startsWith(liveHome + path.sep) ||
    resolved.split(path.sep).includes('.nexus')
  ) {
    throw new Error(`refusing to use live .nexus path as --nexus-home: ${resolved}`);
  }
  if (resolved === '/' || resolved === os.homedir()) {
    throw new Error(`refusing unsafe --nexus-home: ${resolved}`);
  }
  return resolved;
}

function ensurePrivateDir(dirPath) {
  fs.mkdirSync(dirPath, { recursive: true, mode: 0o700 });
  fs.chmodSync(dirPath, 0o700);
  const res = spawnSync('chmod', ['go-w', dirPath], { encoding: 'utf8' });
  if (res.status !== 0) {
    throw new Error(`chmod go-w failed on ${dirPath}: ${res.stderr}`);
  }
  const mode = fs.statSync(dirPath).mode & 0o777;
  if ((mode & 0o022) !== 0) {
    throw new Error(`directory ${dirPath} is still group/world writable (mode=${mode.toString(8)})`);
  }
}

function discoverLensPkg(stageDir, explicitPath) {
  if (explicitPath) {
    const p = path.resolve(explicitPath);
    if (!fs.existsSync(p)) throw new Error(`--lens-pkg not found: ${p}`);
    return p;
  }
  const pluginsDir = path.join(stageDir, 'plugins');
  if (fs.existsSync(pluginsDir)) {
    for (const entry of fs.readdirSync(pluginsDir)) {
      if (entry.startsWith('nexus-lens') && entry.endsWith('.tar.gz')) {
        return path.join(pluginsDir, entry);
      }
    }
    const unpacked = path.join(pluginsDir, 'lens');
    if (fs.existsSync(unpacked)) return unpacked;
  }
  throw new Error('no --lens-pkg provided and none found under <stage>/plugins');
}

function readDaemonPid(nexusHome) {
  const pidPath = path.join(nexusHome, 'daemon.pid');
  if (!fs.existsSync(pidPath)) return 0;
  const raw = fs.readFileSync(pidPath, 'utf8').trim();
  const n = Number(raw);
  return Number.isInteger(n) && n > 0 ? n : 0;
}

function findProcessesByEnv(requiredPairs, { excludeSubstrings = [] } = {}) {
  const matches = [];
  let entries = [];
  try {
    entries = fs.readdirSync('/proc');
  } catch {
    return matches;
  }
  for (const name of entries) {
    if (!/^\d+$/.test(name)) continue;
    const pid = Number(name);
    if (pid === process.pid) continue;
    let envRaw;
    let cmdRaw;
    try {
      envRaw = fs.readFileSync(`/proc/${pid}/environ`, 'utf8');
      cmdRaw = fs.readFileSync(`/proc/${pid}/cmdline`, 'utf8');
    } catch {
      continue;
    }
    const envLines = envRaw.split('\0');
    let ok = true;
    for (const pair of requiredPairs) {
      if (!envLines.includes(pair)) {
        ok = false;
        break;
      }
    }
    if (!ok) continue;
    const cmdline = cmdRaw.replace(/\0/g, ' ').trim();
    if (excludeSubstrings.some((sub) => cmdline.includes(sub))) continue;
    matches.push({ pid, cmdline });
  }
  return matches;
}

function findDaemonChildProcesses(daemonPid) {
  if (!daemonPid || daemonPid <= 0) return [];
  const children = [];
  let entries = [];
  try {
    entries = fs.readdirSync('/proc');
  } catch {
    return children;
  }
  for (const name of entries) {
    if (!/^\d+$/.test(name)) continue;
    const pid = Number(name);
    try {
      const stat = fs.readFileSync(`/proc/${pid}/stat`, 'utf8');
      const rparen = stat.lastIndexOf(')');
      if (rparen === -1) continue;
      const fields = stat.slice(rparen + 2).split(' ');
      const ppid = Number(fields[1]);
      if (ppid === daemonPid) {
        const cmdline = fs.readFileSync(`/proc/${pid}/cmdline`, 'utf8').replace(/\0/g, ' ').trim();
        children.push({ pid, cmdline });
      }
    } catch {
      continue;
    }
  }
  return children;
}

function countOccurrences(haystack, needle) {
  if (!haystack || !needle) return 0;
  let count = 0;
  let pos = 0;
  while (true) {
    const idx = haystack.indexOf(needle, pos);
    if (idx === -1) break;
    count += 1;
    pos = idx + needle.length;
  }
  return count;
}

function assistantTextFromPieces(pieces) {
  // Concatenate committed assistant text pieces (excluding text_preview to avoid double-counting).
  return pieces
    .filter((p) => p.pieceKind === 'text')
    .map((p) => p.text || '')
    .join('');
}

function toolSerializedFromPieces(pieces) {
  return pieces
    .filter((p) => isToolPiece(p.raw))
    .map((p) => JSON.stringify(p.raw?.data?.payload || p.raw))
    .join('\n');
}

function logTail(filePath, maxChars = 1500) {
  if (!fs.existsSync(filePath)) return '';
  return fs.readFileSync(filePath, 'utf8').slice(-maxChars);
}

async function main() {
  const opts = parseArgs(process.argv.slice(2));
  if (!opts.stage || !opts.nexusHome) {
    usage();
    process.exit(2);
  }

  const stageDir = path.resolve(opts.stage);
  const nexusBin = path.join(stageDir, 'bin', 'nexus');
  const hubBin = path.join(stageDir, 'bin', 'nexus-mcp-hub');
  if (!fs.existsSync(nexusBin)) {
    throw new Error(`stage nexus binary not found: ${nexusBin}`);
  }
  const extraPathDirs = [
    path.join(stageDir, 'bin'),
    path.join(os.homedir(), '.npm-global', 'bin'),
    path.join(os.homedir(), '.local', 'bin'),
  ].filter((d) => fs.existsSync(d));
  const inheritedPath = process.env.PATH || '/usr/local/bin:/usr/bin:/bin';
  const mergedPath = [...new Set([...extraPathDirs, ...inheritedPath.split(':').filter(Boolean)])].join(':');

  const claudeWhich = spawnSync('which', ['claude'], {
    encoding: 'utf8',
    env: { ...process.env, PATH: mergedPath },
  });
  if (claudeWhich.status !== 0 || !claudeWhich.stdout.trim()) {
    throw new Error(`real \`claude\` binary not found on PATH (${mergedPath})`);
  }

  const nexusHome = assertSafeNexusHome(opts.nexusHome);
  const lensPkgPath = discoverLensPkg(stageDir, opts.lensPkg);
  const workDir = path.resolve(opts.workDir || path.join(nexusHome, 'work'));
  const lensDataHome = path.join(nexusHome, 'lens-data');
  const hlCwd = path.join(workDir, 'hl');
  const hdCwd = path.join(workDir, 'hd');

  const baseEnv = {
    ...process.env,
    NEXUS_HOME: nexusHome,
    NEXUS_GATEWAY_BIN: '',
    NEXUS_GATEWAY_ENABLED: '0',
    LENS_DATA_HOME: lensDataHome,
    NODE_NO_WARNINGS: '1',
    PATH: mergedPath,
  };
  // Never inherit stand-in overrides.
  delete baseEnv.NEXUS_CLAUDE_BIN;
  delete baseEnv.NEXUS_CLAUDE_ACP_CMD;

  const runCmd = (cmd, args, { timeoutMs = 60_000, cwd = workDir } = {}) => {
    const started = Date.now();
    const res = spawnSync(cmd, args, {
      encoding: 'utf8',
      timeout: timeoutMs,
      env: baseEnv,
      cwd: fs.existsSync(cwd) ? cwd : os.tmpdir(),
    });
    return {
      status: res.status ?? (res.signal ? 128 : 1),
      signal: res.signal,
      stdout: res.stdout || '',
      stderr: res.stderr || '',
      elapsedMs: Date.now() - started,
      error: res.error ? String(res.error) : '',
    };
  };

  let hubProc = null;
  let reader = null;
  const results = [];
  const caseGroup = 'bridge-chat-no-gateway-real';

  const recordResult = (subAction, pass, elapsedMs, detail) => {
    results.push({ subAction, pass, elapsedMs, detail });
    console.log(`RESULT|${pass ? 'PASS' : 'FAIL'}|${caseGroup}:${subAction}|${elapsedMs}ms|${detail}`);
  };

  const shouldRun = (subAction) => !opts.filter || opts.filter === subAction;

  const stopOwnDaemon = async () => {
    const pidBefore = readDaemonPid(nexusHome);
    runCmd(nexusBin, ['daemon', 'stop'], { timeoutMs: 20_000 });
    const deadline = Date.now() + 15_000;
    while (Date.now() < deadline) {
      const pid = readDaemonPid(nexusHome) || pidBefore;
      if (!pid || !isPidAlive(pid)) break;
      await sleep(150);
    }
    const lingering = readDaemonPid(nexusHome) || pidBefore;
    if (lingering && isPidAlive(lingering)) {
      try {
        process.kill(lingering, 'SIGTERM');
      } catch {}
      await sleep(500);
    }
    fs.rmSync(path.join(nexusHome, 'daemon-ipc.sock'), { force: true });
  };

  const stopOwnHub = () => {
    if (hubProc && hubProc.exitCode === null) {
      try {
        hubProc.kill('SIGTERM');
      } catch {}
    }
    hubProc = null;
  };

  const stopOwnBridge = () => {
    const pid = readBridgePid(nexusHome);
    if (pid > 0 && isPidAlive(pid)) {
      try {
        process.kill(pid, 'SIGTERM');
      } catch {}
    }
  };

  const cleanupOwnProcesses = async () => {
    if (reader) {
      reader.disconnect();
      reader = null;
    }
    stopOwnBridge();
    stopOwnHub();
    await stopOwnDaemon();
    // Terminate any remaining agent / mux-host processes strictly belonging to this NEXUS_HOME.
    const owned = findProcessesByEnv([`NEXUS_HOME=${nexusHome}`]);
    for (const proc of owned) {
      try {
        process.kill(proc.pid, 'SIGTERM');
      } catch {}
    }
    if (owned.length > 0) {
      await sleep(400);
      for (const proc of owned) {
        if (isPidAlive(proc.pid)) {
          try {
            process.kill(proc.pid, 'SIGKILL');
          } catch {}
        }
      }
    }
  };

  // Pre-flight check on existing NEXUS_HOME state.
  const hasExistingState =
    fs.existsSync(path.join(nexusHome, 'nexus.db')) ||
    fs.existsSync(path.join(nexusHome, 'daemon-ipc-endpoint.json'));
  if (hasExistingState) {
    if (!opts.clean) {
      throw new Error(`--nexus-home ${nexusHome} already contains Nexus state; pass a fresh path or --clean`);
    }
    await cleanupOwnProcesses();
    fs.rmSync(nexusHome, { recursive: true, force: true });
  }

  // Create own isolated directories with 0700 / go-w permissions.
  ensurePrivateDir(nexusHome);
  ensurePrivateDir(lensDataHome);
  ensurePrivateDir(workDir);
  ensurePrivateDir(hlCwd);
  ensurePrivateDir(hdCwd);

  const startOwnDaemon = async () => {
    const res = runCmd(nexusBin, ['daemon', 'start'], { timeoutMs: 30_000 });
    if (res.status !== 0) {
      throw new Error(`daemon start failed (rc=${res.status}): ${(res.stderr || res.stdout).trim()}`);
    }
    const deadline = Date.now() + 20_000;
    while (Date.now() < deadline) {
      if (
        fs.existsSync(path.join(nexusHome, 'daemon-ipc-endpoint.json')) &&
        fs.existsSync(path.join(nexusHome, 'daemon-ipc.sock'))
      ) {
        try {
          const ping = await daemonIpcQuery(nexusHome, 'local.operator.token', null, 3_000);
          if (!ping?.error) return;
        } catch {}
      }
      await sleep(200);
    }
    throw new Error(`daemon IPC did not become ready:\n${logTail(path.join(nexusHome, 'daemon.log'))}`);
  };

  const startOwnHub = async () => {
    if (!fs.existsSync(hubBin)) return null;
    stopOwnHub();
    const stateDir = path.join(nexusHome, 'mcp-hub');
    ensurePrivateDir(stateDir);
    const hubLogPath = path.join(nexusHome, 'mcp-hub.log');
    const fd = fs.openSync(hubLogPath, 'a');
    hubProc = spawn(
      hubBin,
      ['run', '--nexus-home', nexusHome, '--state-dir', stateDir, '--bind', '127.0.0.1:0', '--no-playwright'],
      { env: baseEnv, stdio: ['ignore', fd, fd] },
    );
    fs.closeSync(fd);
    const deadline = Date.now() + 12_000;
    while (Date.now() < deadline) {
      if (fs.existsSync(path.join(stateDir, 'hub.json')) && fs.existsSync(path.join(stateDir, 'hub.sock'))) {
        return JSON.parse(fs.readFileSync(path.join(stateDir, 'hub.json'), 'utf8'));
      }
      if (hubProc.exitCode !== null) {
        throw new Error(`nexus-mcp-hub exited early (${hubProc.exitCode}): ${logTail(hubLogPath)}`);
      }
      await sleep(150);
    }
    throw new Error(`nexus-mcp-hub did not become ready: ${logTail(hubLogPath)}`);
  };

  const checkOwnGatewayOff = () => {
    const gwFileExists = fs.existsSync(path.join(nexusHome, 'gateway.json'));
    const daemonPid = readDaemonPid(nexusHome);
    const gwChildRunning = findDaemonChildProcesses(daemonPid).some((c) => c.cmdline.includes('nexus-gateway'));
    const gwOwnedEnv = findProcessesByEnv([`NEXUS_HOME=${nexusHome}`]).some((p) =>
      p.cmdline.includes('nexus-gateway'),
    );
    return { gwFileExists, gwRunning: gwChildRunning || gwOwnedEnv };
  };

  const findMember = async (name) => {
    const r = await daemonIpcQuery(nexusHome, 'members', {}, 10_000);
    if (r?.error) throw new Error(`members error: ${JSON.stringify(r.error)}`);
    const list = r?.result?.members || r?.result || [];
    return list.find((m) => m.name === name) || null;
  };

  const waitMemberPresence = async (name, wanted, timeoutMs = 60_000) => {
    const wantedSet = new Set(Array.isArray(wanted) ? wanted : [wanted]);
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
      const m = await findMember(name);
      if (m && wantedSet.has(m.presence)) return m;
      await sleep(250);
    }
    return await findMember(name);
  };

  const signer = new OperatorProofSigner();
  const hlName = 'bridge-real-hl';
  const hdName = 'bridge-real-hd';

  try {
    let setupOk = true;
    // -----------------------------------------------------------------------
    // 1. setup-and-auth: Gateway OFF, install plugins, wake bridge, Ed25519 proof
    // -----------------------------------------------------------------------
    {
      const t0 = Date.now();
      await startOwnDaemon();
      // Wait for post-IPC plugin boot reconciliation so plugin enable doesn't race boot.
      const bootLogPath = path.join(nexusHome, 'daemon.log');
      const bootDeadline = Date.now() + 12_000;
      while (Date.now() < bootDeadline) {
        if (fs.existsSync(bootLogPath)) {
          const txt = fs.readFileSync(bootLogPath, 'utf8');
          if (txt.includes('post-IPC plugin boot reconciliation complete')) break;
        }
        await sleep(150);
      }

      for (const pname of ['mcp-hub', 'identities']) {
        const src = path.join(stageDir, 'plugins', pname);
        if (!fs.existsSync(src)) continue;
        const r = runCmd(nexusBin, ['plugins', 'add', src, '--yes'], { timeoutMs: 25_000 });
        if (r.status !== 0) {
          recordResult('setup-and-auth', false, Date.now() - t0, `plugins add ${pname} failed: ${(r.stderr || r.stdout).trim().slice(0, 220)}`);
          setupOk = false;
          break;
        }
      }
      if (setupOk) await startOwnHub();

      const { gwRunning, gwFileExists } = checkOwnGatewayOff();
      if (setupOk && (gwRunning || gwFileExists)) {
        recordResult('setup-and-auth', false, Date.now() - t0, `gateway is NOT off: gwRunning=${gwRunning} gwFileExists=${gwFileExists}`);
        setupOk = false;
      }

      if (setupOk) {
        const addArgs = ['plugins', 'add', lensPkgPath, '--no-enable'];
        if (fs.statSync(lensPkgPath).isFile()) {
          addArgs.push('--sha256', sha256File(lensPkgPath));
        }
        const addRes = runCmd(nexusBin, addArgs, { timeoutMs: 30_000 });
        if (addRes.status !== 0) {
          recordResult('setup-and-auth', false, Date.now() - t0, `plugins add lens failed: ${(addRes.stderr || addRes.stdout).trim().slice(0, 220)}`);
          setupOk = false;
        }
      }
      if (setupOk) {
        const enRes = runCmd(nexusBin, ['plugins', 'enable', 'lens', '--yes'], { timeoutMs: 25_000 });
        if (enRes.status !== 0) {
          recordResult('setup-and-auth', false, Date.now() - t0, `plugins enable lens failed: ${(enRes.stderr || enRes.stdout).trim().slice(0, 220)}`);
          setupOk = false;
        }
      }

      if (setupOk) {
        const woke = await wakeBridge(nexusHome, { timeoutMs: 25_000 });
        const att = await signer.register(nexusHome);

        const badClient = new FramedSocketClient(woke.path);
        await badClient.ready();
        const badTarget = { action: 'bridge.connect', nonce: crypto.randomUUID() };
        badClient.send({
          type: 'hello',
          version: 1,
          auth: {
            kind: 'operator',
            target: badTarget,
            operatorProof: { ...signer.sign('bridge.connect', badTarget), sig: 'Zm9yZ2Vk' },
          },
        });
        const badAck = await badClient.readFrame(5_000);
        badClient.close();
        const forgedRefused = badAck?.error?.kind === 'unauthorized';

        reader = new PersistentBridgeReader(nexusHome, signer);
        const { ack } = await reader.connectAndSubscribe({ useFromOffsets: false });
        const caps = Array.isArray(ack.capabilities) ? ack.capabilities : [];
        const capsOk =
          caps.includes('live_wal') &&
          caps.includes('operator_proof') &&
          caps.includes('session_facts') &&
          !caps.includes('sql_passthrough');

        const sqlResp = await reader.rpcCall('sql.open', { plugin: 'lens.check', store: 'items', mode: 'rw' });
        const sqlDisabled = sqlResp?.error?.kind === 'disabled';

        const ok = forgedRefused && capsOk && sqlDisabled;
        recordResult(
          'setup-and-auth',
          ok,
          Date.now() - t0,
          ok
            ? `gateway OFF verified; bridge pid=${woke.pid} bootId=${att.daemonBootId.slice(0, 12)}; forged proof refused; sql_passthrough disabled`
            : `forgedRefused=${forgedRefused} capsOk=${capsOk} caps=[${caps.join(',')}] sqlDisabled=${sqlDisabled}`,
        );
        if (!ok) setupOk = false;
      }
    }

    if (setupOk && opts.filter !== 'setup-and-auth') {
      const needHl =
        !opts.filter ||
        ['headless-chat-and-stop', 'midturn-reader-restart', 'midturn-bridge-restart', 'midturn-daemon-restart'].includes(
          opts.filter,
        );
      const needHd =
        !opts.filter ||
        ['headed-chat-and-stop', 'midturn-daemon-restart', 'midturn-kill-not-busy'].includes(opts.filter);

      // Launch real headless Claude and/or real headed Claude, each in its own go-w cwd.
      const launchMeta = JSON.stringify({ default_mode: 'skip-all' });
      let hlMember = null;
      let launchOk = true;
      if (needHl) {
        const launchHl = runCmd(
          nexusBin,
          ['launch', '--headless', '--detach', '--json', '--name', hlName, '--cwd', hlCwd, '--meta', launchMeta, 'claude'],
          { timeoutMs: 45_000 },
        );
        hlMember = await waitMemberPresence(hlName, 'online', 60_000);
        if (launchHl.status !== 0 || hlMember?.presence !== 'online') {
          recordResult(
            'headless-chat-and-stop',
            false,
            launchHl.elapsedMs,
            `failed to launch real headless claude: rc=${launchHl.status} presence=${hlMember?.presence} ${(launchHl.stderr || launchHl.stdout).trim().slice(0, 220)}`,
          );
          launchOk = false;
        }
      }

      let hdMember = null;
      if (launchOk && needHd) {
        const launchHd = runCmd(
          nexusBin,
          [
            'launch',
            '--tui',
            '--detach',
            '--json',
            '--name',
            hdName,
            '--cwd',
            hdCwd,
            '--meta',
            launchMeta,
            'claude',
            '--model',
            opts.model,
          ],
          { timeoutMs: 45_000 },
        );
        hdMember = await waitMemberPresence(hdName, 'online', 60_000);
        if (launchHd.status !== 0 || hdMember?.presence !== 'online') {
          recordResult(
            'headed-chat-and-stop',
            false,
            launchHd.elapsedMs,
            `failed to launch real headed claude: rc=${launchHd.status} presence=${hdMember?.presence} ${(launchHd.stderr || launchHd.stdout).trim().slice(0, 220)}`,
          );
          launchOk = false;
        } else {
          // Give headed Claude TUI time to finish SessionStart hook registration.
          await sleep(3_000);
        }
      }

      if (launchOk) {

    // Helper: run real Bash tool turn + mid-turn chat.stop + follow-up turn.
    const verifyRealChatAndStop = async (subAction, member, mode) => {
      const t0 = Date.now();
      const tokA = crypto.randomBytes(4).toString('hex');
      const expectedOutA = `TOOLOUT_${tokA}`;
      const expectedAnsA = `ANS_${tokA}`;
      const startIdx = reader.pieces.length;
      const dupWalBefore = reader.duplicateWalOffsets.length;
      const dupStreamBefore = reader.duplicateStreamKeys.length;

      const sendA = await reader.sendLiveCommand('chat.send', {
        name: member.name,
        text: [
          'Use the Bash tool to run this exact command:',
          `printf '%s%s\\n' TOOLOUT_ ${tokA}`,
          `After the Bash tool returns, reply with one short line containing only the concatenation of ANS_ and ${tokA}. Do not add extra words.`,
        ].join('\n'),
        clientMessageId: `cm_a_${tokA}`,
      });
      const statusA = await reader.waitCommandDone(sendA.callId, 20_000);

      const gotTurnA = await reader.waitUntil(() => {
        const list = reader.piecesForSession(member.sessionId, startIdx);
        const ans = assistantTextFromPieces(list);
        return ans.includes(expectedAnsA) && list.some((p) => isTurnEndPiece(p.raw));
      }, 90_000);

      const piecesA = reader.piecesForSession(member.sessionId, startIdx);
      const ansTextA = assistantTextFromPieces(piecesA);
      const ansCountA = countOccurrences(ansTextA, expectedAnsA);
      const sawToolA = piecesA.some((p) => isToolPiece(p.raw));
      const sawToolOutA = toolSerializedFromPieces(piecesA).includes(expectedOutA);

      // Mid-turn Stop while a foreground Bash sleep is running.
      const tokHold = crypto.randomBytes(4).toString('hex');
      const expectedHoldDone = `HOLDDONE_${tokHold}`;
      const holdIdx = reader.pieces.length;
      await reader.sendLiveCommand('chat.send', {
        name: member.name,
        text: [
          'Use the Bash tool to run this exact command in the foreground:',
          `printf '%s%s\\n' HOLDSTART_ ${tokHold}; sleep 35; printf '%s%s\\n' HOLDDONE_ ${tokHold}`,
          `After it finishes, reply with only the concatenation of HOLDFIN_ and ${tokHold}.`,
        ].join('\n'),
        clientMessageId: `cm_hold_${tokHold}`,
      });

      const holdActive = await reader.waitUntil(() => {
        const list = reader.piecesForSession(member.sessionId, holdIdx);
        return list.some((p) => isToolPiece(p.raw));
      }, 45_000);

      let stopResp = null;
      let stopSettled = false;
      let holdCompletedAnyway = false;
      let presenceAfterStop = '';

      if (holdActive) {
        await sleep(1_500);
        stopResp = await reader.sendLiveCommand('chat.stop', {
          sessionId: member.sessionId,
          agentId: member.agentId,
          name: member.name,
        });
        const settledTurnEnd = await reader.waitUntil(() => {
          const list = reader.piecesForSession(member.sessionId, holdIdx);
          return list.some((p) => isTurnEndPiece(p.raw));
        }, 25_000);
        const mAfterStop = await waitMemberPresence(member.name, 'online', 25_000);
        presenceAfterStop = mAfterStop?.presence || '';
        stopSettled = settledTurnEnd || presenceAfterStop === 'online';
        await sleep(1_500);
        const holdPieces = reader.piecesForSession(member.sessionId, holdIdx);
        holdCompletedAnyway =
          toolSerializedFromPieces(holdPieces).includes(expectedHoldDone) ||
          assistantTextFromPieces(holdPieces).includes(`HOLDFIN_${tokHold}`);
      }

      // Follow-up send after Stop to confirm agent remains healthy and responsive.
      const tokAfter = crypto.randomBytes(4).toString('hex');
      const expectedOutAfter = `AFTEROUT_${tokAfter}`;
      const expectedAnsAfter = `AFTERANS_${tokAfter}`;
      const afterIdx = reader.pieces.length;
      await reader.sendLiveCommand('chat.send', {
        name: member.name,
        text: [
          'Use the Bash tool to run this exact command:',
          `printf '%s%s\\n' AFTEROUT_ ${tokAfter}`,
          `After the Bash tool returns, reply with one short line containing only the concatenation of AFTERANS_ and ${tokAfter}.`,
        ].join('\n'),
        clientMessageId: `cm_after_${tokAfter}`,
      });
      const gotAfter = await reader.waitUntil(() => {
        const list = reader.piecesForSession(member.sessionId, afterIdx);
        return assistantTextFromPieces(list).includes(expectedAnsAfter) && list.some((p) => isTurnEndPiece(p.raw));
      }, 90_000);

      const piecesAfter = reader.piecesForSession(member.sessionId, afterIdx);
      const ansCountAfter = countOccurrences(assistantTextFromPieces(piecesAfter), expectedAnsAfter);
      const sawOutAfter = toolSerializedFromPieces(piecesAfter).includes(expectedOutAfter);

      const newWalDups = reader.duplicateWalOffsets.length - dupWalBefore;
      const newStreamDups = reader.duplicateStreamKeys.length - dupStreamBefore;
      const ok =
        statusA?.status === 'done' &&
        gotTurnA &&
        ansCountA === 1 &&
        sawToolA &&
        sawToolOutA &&
        holdActive &&
        !stopResp?.error &&
        stopSettled &&
        presenceAfterStop === 'online' &&
        !holdCompletedAnyway &&
        gotAfter &&
        ansCountAfter === 1 &&
        sawOutAfter &&
        newWalDups === 0 &&
        newStreamDups === 0;

      recordResult(
        subAction,
        ok,
        Date.now() - t0,
        ok
          ? `${mode} real Claude chat.send + live text + Bash tool_result + answer + chat.stop + follow-up all passed (0 missing, 0 duplicates)`
          : `cmdA=${statusA?.status} turnA=${gotTurnA} ansCountA=${ansCountA} toolA=${sawToolA}/${sawToolOutA} holdActive=${holdActive} stopSettled=${stopSettled} presenceAfterStop=${presenceAfterStop} holdDone=${holdCompletedAnyway} after=${gotAfter} ansAfter=${ansCountAfter} outAfter=${sawOutAfter} walDups=${newWalDups} streamDups=${newStreamDups}`,
      );
    };

    // -----------------------------------------------------------------------
    // 2. headless-chat-and-stop
    // -----------------------------------------------------------------------
    if (shouldRun('headless-chat-and-stop')) {
      await verifyRealChatAndStop('headless-chat-and-stop', hlMember, 'headless');
    }

    // -----------------------------------------------------------------------
    // 3. headed-chat-and-stop
    // -----------------------------------------------------------------------
    if (shouldRun('headed-chat-and-stop')) {
      await verifyRealChatAndStop('headed-chat-and-stop', hdMember, 'headed');
    }

    const buildPacedCommandsPrompt = (tok, sleepSecs) =>
      [
        'Execute these four commands strictly one at a time in order using four SEPARATE sequential Bash tool calls (do NOT combine them into a single Bash call):',
        `- printf '%s%s\\n' PARTA_ ${tok}`,
        `- sleep ${sleepSecs} && printf '%s%s\\n' PARTB_ ${tok}`,
        `- sleep ${sleepSecs} && printf '%s%s\\n' PARTC_ ${tok}`,
        `- printf '%s%s\\n' PARTD_ ${tok}`,
        `After the fourth command finishes, reply with one line containing only the concatenation of FINAL_ and ${tok}.`,
      ].join('\n');

    const countDistinctToolCalls = (pieces) => {
      const ids = new Set();
      for (const p of pieces) {
        if (!isToolPiece(p.raw)) continue;
        const pay = p.raw?.data?.payload || {};
        const tid = pay.toolCallId || pay.tool_call_id || pay.id || '';
        if (tid) ids.add(String(tid));
      }
      return ids.size;
    };

    // Wait until the first command has completed AND the second has begun (so the outage lands during the second sleep).
    const waitFirstCommandDoneAndSecondStarted = async (sessionId, startIdx, tok, timeoutMs = 60_000) => {
      const firstDone = await reader.waitUntil(() => {
        const list = reader.piecesForSession(sessionId, startIdx);
        return toolSerializedFromPieces(list).includes(`PARTA_${tok}`);
      }, timeoutMs);
      if (!firstDone) return false;
      await reader.waitUntil(() => {
        const list = reader.piecesForSession(sessionId, startIdx);
        return countDistinctToolCalls(list) >= 2;
      }, 20_000);
      return true;
    };

    // -----------------------------------------------------------------------
    // 4. midturn-reader-restart
    // -----------------------------------------------------------------------
    if (shouldRun('midturn-reader-restart')) {
      const t0 = Date.now();
      const tok = crypto.randomBytes(4).toString('hex');
      const expectedParts = [`PARTA_${tok}`, `PARTB_${tok}`, `PARTC_${tok}`, `PARTD_${tok}`];
      const expectedFinal = `FINAL_${tok}`;
      const startIdx = reader.pieces.length;
      const dupWalBefore = reader.duplicateWalOffsets.length;
      const dupStreamBefore = reader.duplicateStreamKeys.length;

      await reader.sendLiveCommand('chat.send', {
        name: hlMember.name,
        text: buildPacedCommandsPrompt(tok, 2),
        clientMessageId: `cm_rdr_${tok}`,
      });

      const firstCommandDone = await waitFirstCommandDoneAndSecondStarted(hlMember.sessionId, startIdx, tok);

      let replayedCount = 0;
      if (firstCommandDone) {
        reader.disconnect();
        await sleep(3_500);
        const reconn = await reader.connectAndSubscribe({ useFromOffsets: true });
        replayedCount = reconn.replayedCount;
      }

      const gotFinish = await reader.waitUntil(() => {
        const list = reader.piecesForSession(hlMember.sessionId, startIdx);
        return assistantTextFromPieces(list).includes(expectedFinal) && list.some((p) => isTurnEndPiece(p.raw));
      }, 120_000);

      const list = reader.piecesForSession(hlMember.sessionId, startIdx);
      const toolBlob = toolSerializedFromPieces(list);
      const missingParts = expectedParts.filter((s) => !toolBlob.includes(s));
      const finalCount = countOccurrences(assistantTextFromPieces(list), expectedFinal);
      const newWalDups = reader.duplicateWalOffsets.length - dupWalBefore;
      const newStreamDups = reader.duplicateStreamKeys.length - dupStreamBefore;

      const ok =
        firstCommandDone &&
        replayedCount > 0 &&
        gotFinish &&
        missingParts.length === 0 &&
        finalCount === 1 &&
        newWalDups === 0 &&
        newStreamDups === 0;

      recordResult(
        'midturn-reader-restart',
        ok,
        Date.now() - t0,
        ok
          ? `reader disconnected 3.5s mid-turn, resumed via fromOffsets (replayed=${replayedCount}); all 4 real Bash commands + final answer arrived once (0 missing, 0 duplicates)`
          : `firstDone=${firstCommandDone} replayed=${replayedCount} finish=${gotFinish} missingParts=[${missingParts.join(',')}] finalCount=${finalCount} walDups=${newWalDups} streamDups=${newStreamDups}`,
      );
    }

    // -----------------------------------------------------------------------
    // 5. midturn-bridge-restart
    // -----------------------------------------------------------------------
    if (shouldRun('midturn-bridge-restart')) {
      const t0 = Date.now();
      const tok = crypto.randomBytes(4).toString('hex');
      const expectedParts = [`PARTA_${tok}`, `PARTB_${tok}`, `PARTC_${tok}`, `PARTD_${tok}`];
      const expectedFinal = `FINAL_${tok}`;
      const startIdx = reader.pieces.length;
      const dupWalBefore = reader.duplicateWalOffsets.length;
      const dupStreamBefore = reader.duplicateStreamKeys.length;

      await reader.sendLiveCommand('chat.send', {
        name: hlMember.name,
        text: buildPacedCommandsPrompt(tok, 2),
        clientMessageId: `cm_brg_${tok}`,
      });

      const firstCommandDone = await waitFirstCommandDoneAndSecondStarted(hlMember.sessionId, startIdx, tok);

      const oldBridgePid = readBridgePid(nexusHome);
      let newBridgePid = 0;
      let replayedCount = 0;

      if (firstCommandDone && oldBridgePid > 0) {
        reader.disconnect();
        try {
          process.kill(oldBridgePid, 'SIGKILL');
        } catch {}
        await sleep(3_500);
        const woke = await wakeBridge(nexusHome, { excludePid: oldBridgePid, timeoutMs: 25_000 });
        newBridgePid = woke.pid;
        const reconn = await reader.connectAndSubscribe({ useFromOffsets: true });
        replayedCount = reconn.replayedCount;
      }

      const gotFinish = await reader.waitUntil(() => {
        const list = reader.piecesForSession(hlMember.sessionId, startIdx);
        return assistantTextFromPieces(list).includes(expectedFinal) && list.some((p) => isTurnEndPiece(p.raw));
      }, 120_000);

      const list = reader.piecesForSession(hlMember.sessionId, startIdx);
      const toolBlob = toolSerializedFromPieces(list);
      const missingParts = expectedParts.filter((s) => !toolBlob.includes(s));
      const finalCount = countOccurrences(assistantTextFromPieces(list), expectedFinal);
      const newWalDups = reader.duplicateWalOffsets.length - dupWalBefore;
      const newStreamDups = reader.duplicateStreamKeys.length - dupStreamBefore;

      const ok =
        firstCommandDone &&
        newBridgePid > 0 &&
        newBridgePid !== oldBridgePid &&
        gotFinish &&
        missingParts.length === 0 &&
        finalCount === 1 &&
        newWalDups === 0 &&
        newStreamDups === 0;

      recordResult(
        'midturn-bridge-restart',
        ok,
        Date.now() - t0,
        ok
          ? `bridge SIGKILL (${oldBridgePid} -> ${newBridgePid}) mid-turn; all 4 real Bash commands + final answer recovered (replayed=${replayedCount}, 0 missing, 0 duplicates)`
          : `firstDone=${firstCommandDone} pid=${oldBridgePid}->${newBridgePid} replayed=${replayedCount} finish=${gotFinish} missingParts=[${missingParts.join(',')}] finalCount=${finalCount} walDups=${newWalDups} streamDups=${newStreamDups}`,
      );
    }

    // -----------------------------------------------------------------------
    // 6. midturn-daemon-restart (headed Claude keeps running across daemon-only restart)
    // -----------------------------------------------------------------------
    if (shouldRun('midturn-daemon-restart')) {
      const t0 = Date.now();
      const tok = crypto.randomBytes(4).toString('hex');
      const expectedParts = [`PARTA_${tok}`, `PARTB_${tok}`, `PARTC_${tok}`, `PARTD_${tok}`];
      const expectedFinal = `FINAL_${tok}`;
      const startIdx = reader.pieces.length;
      const dupWalBefore = reader.duplicateWalOffsets.length;

      await reader.sendLiveCommand('chat.send', {
        name: hdName,
        text: buildPacedCommandsPrompt(tok, 3),
        clientMessageId: `cm_dmn_${tok}`,
      });

      const firstCommandDone = await waitFirstCommandDoneAndSecondStarted(hdMember.sessionId, startIdx, tok);

      const oldBootId = signer.attestation?.daemonBootId || '';
      let newBootId = '';
      let replayedCount = 0;
      let downMs = 0;

      if (firstCommandDone) {
        const downStart = Date.now();
        reader.disconnect();
        await stopOwnDaemon();
        await sleep(2_000);
        await startOwnDaemon();
        downMs = Date.now() - downStart;
        const { gwRunning, gwFileExists } = checkOwnGatewayOff();
        if (gwRunning || gwFileExists) {
          throw new Error(`gateway appeared after daemon restart: running=${gwRunning} file=${gwFileExists}`);
        }
        await wakeBridge(nexusHome, { timeoutMs: 25_000 });
        const att = await signer.register(nexusHome);
        newBootId = att.daemonBootId;
        const reconn = await reader.connectAndSubscribe({ useFromOffsets: true });
        replayedCount = reconn.replayedCount;
      }

      const gotFinish = await reader.waitUntil(() => {
        const list = reader.piecesForSession(hdMember.sessionId, startIdx);
        return assistantTextFromPieces(list).includes(expectedFinal) && list.some((p) => isTurnEndPiece(p.raw));
      }, 150_000);

      const list = reader.piecesForSession(hdMember.sessionId, startIdx);
      const toolBlob = toolSerializedFromPieces(list);
      const missingParts = expectedParts.filter((s) => !toolBlob.includes(s));
      const finalCount = countOccurrences(assistantTextFromPieces(list), expectedFinal);
      const newWalDups = reader.duplicateWalOffsets.length - dupWalBefore;

      // Verify both headed and headless real Claude agents are online and answer fresh chats.
      const hdAfter = await waitMemberPresence(hdName, 'online', 45_000);
      const hlAfter = await waitMemberPresence(hlName, 'online', 45_000);
      let postHdOk = false;
      let postHlOk = false;

      if (hdAfter?.presence === 'online') {
        const pTok = crypto.randomBytes(4).toString('hex');
        const idx = reader.pieces.length;
        await reader.sendLiveCommand('chat.send', {
          name: hdName,
          text: `Use Bash to run: printf '%s%s\\n' POSTHDOUT_ ${pTok} — then reply with only the concatenation of POSTHD_ and ${pTok}.`,
          clientMessageId: `cm_posthd_${pTok}`,
        });
        const done = await reader.waitUntil(() => {
          const ps = reader.piecesForSession(hdAfter.sessionId, idx);
          return assistantTextFromPieces(ps).includes(`POSTHD_${pTok}`) && ps.some((p) => isTurnEndPiece(p.raw));
        }, 90_000);
        const ps = reader.piecesForSession(hdAfter.sessionId, idx);
        postHdOk =
          done &&
          countOccurrences(assistantTextFromPieces(ps), `POSTHD_${pTok}`) === 1 &&
          toolSerializedFromPieces(ps).includes(`POSTHDOUT_${pTok}`);
      }

      if (hlAfter?.presence === 'online') {
        const pTok = crypto.randomBytes(4).toString('hex');
        const idx = reader.pieces.length;
        await reader.sendLiveCommand('chat.send', {
          name: hlName,
          text: `Use Bash to run: printf '%s%s\\n' POSTHLOUT_ ${pTok} — then reply with only the concatenation of POSTHL_ and ${pTok}.`,
          clientMessageId: `cm_posthl_${pTok}`,
        });
        const done = await reader.waitUntil(() => {
          const ps = reader.piecesForSession(hlAfter.sessionId, idx);
          return assistantTextFromPieces(ps).includes(`POSTHL_${pTok}`) && ps.some((p) => isTurnEndPiece(p.raw));
        }, 90_000);
        const ps = reader.piecesForSession(hlAfter.sessionId, idx);
        postHlOk =
          done &&
          countOccurrences(assistantTextFromPieces(ps), `POSTHL_${pTok}`) === 1 &&
          toolSerializedFromPieces(ps).includes(`POSTHLOUT_${pTok}`);
      }

      const ok =
        firstCommandDone &&
        Boolean(newBootId && newBootId !== oldBootId) &&
        gotFinish &&
        missingParts.length === 0 &&
        finalCount === 1 &&
        newWalDups === 0 &&
        postHdOk &&
        postHlOk;

      recordResult(
        'midturn-daemon-restart',
        ok,
        Date.now() - t0,
        ok
          ? `daemon restarted mid-turn (${oldBootId.slice(0, 8)}->${newBootId.slice(0, 8)}, down=${downMs}ms, replayed=${replayedCount}); all 4 real Bash commands + final answer arrived once; post-restart headed+headless chats passed`
          : `firstDone=${firstCommandDone} bootChanged=${Boolean(newBootId && newBootId !== oldBootId)} down=${downMs}ms finish=${gotFinish} missingParts=[${missingParts.join(',')}] finalCount=${finalCount} walDups=${newWalDups} postHd=${postHdOk}(${hdAfter?.presence}) postHl=${postHlOk}(${hlAfter?.presence})`,
      );
    }

    // -----------------------------------------------------------------------
    // 7. midturn-kill-not-busy: SIGKILL ONLY our headed Claude process mid-turn,
    //    restart daemon so it auto-revives, verify presence=online (not busy) + fresh chat.
    // -----------------------------------------------------------------------
    if (shouldRun('midturn-kill-not-busy')) {
      const t0 = Date.now();
      const tok = crypto.randomBytes(4).toString('hex');
      const holdIdx = reader.pieces.length;
      const hdPre = await findMember(hdName);

      await reader.sendLiveCommand('chat.send', {
        name: hdName,
        text: [
          'Use the Bash tool to run this exact command in the foreground:',
          `printf '%s%s\\n' KILLSTART_ ${tok}; sleep 40`,
          `After it finishes, reply with only KILLFIN_${tok}.`,
        ].join('\n'),
        clientMessageId: `cm_kill_${tok}`,
      });

      const activeMidTurn = await reader.waitUntil(() => {
        const ps = reader.piecesForSession(hdPre.sessionId, holdIdx);
        return ps.some((p) => isToolPiece(p.raw));
      }, 45_000);
      await sleep(1_500);
      const midMember = await findMember(hdName);

      let killedPids = [];
      let revivedMember = null;
      let postChatOk = false;

      if (activeMidTurn) {
        reader.disconnect();
        // Find ONLY our headed Claude processes matching BOTH our NEXUS_HOME and our headed sessionId.
        const targets = findProcessesByEnv(
          [`NEXUS_HOME=${nexusHome}`, `NEXUS_SESSION_ID=${hdPre.sessionId}`],
          { excludeSubstrings: ['mux-host'] },
        );
        for (const p of targets) {
          try {
            process.kill(p.pid, 'SIGKILL');
            killedPids.push(p.pid);
          } catch {}
        }
        await stopOwnDaemon();
        await startOwnDaemon();
        await wakeBridge(nexusHome, { timeoutMs: 25_000 });
        await signer.register(nexusHome);
        await reader.connectAndSubscribe({ useFromOffsets: false });

        // Wait for revived headed Claude to settle on online (must not stay stuck on busy).
        await sleep(3_000);
        revivedMember = await waitMemberPresence(hdName, 'online', 60_000);

        if (revivedMember?.presence === 'online') {
          const pTok = crypto.randomBytes(4).toString('hex');
          const afterIdx = reader.pieces.length;
          await reader.sendLiveCommand('chat.send', {
            name: hdName,
            text: [
              'Use the Bash tool to run this exact command:',
              `printf '%s%s\\n' REVOUT_ ${pTok}`,
              `After it returns, reply with only the concatenation of REVANS_ and ${pTok}.`,
            ].join('\n'),
            clientMessageId: `cm_rev_${pTok}`,
          });
          const done = await reader.waitUntil(() => {
            const ps = reader.piecesForSession(revivedMember.sessionId, afterIdx);
            return assistantTextFromPieces(ps).includes(`REVANS_${pTok}`) && ps.some((p) => isTurnEndPiece(p.raw));
          }, 90_000);
          const ps = reader.piecesForSession(revivedMember.sessionId, afterIdx);
          postChatOk =
            done &&
            countOccurrences(assistantTextFromPieces(ps), `REVANS_${pTok}`) === 1 &&
            toolSerializedFromPieces(ps).includes(`REVOUT_${pTok}`);
        }
      }

      const ok = activeMidTurn && killedPids.length > 0 && revivedMember?.presence === 'online' && postChatOk;
      recordResult(
        'midturn-kill-not-busy',
        ok,
        Date.now() - t0,
        ok
          ? `headed Claude killed mid-turn (pids=[${killedPids.join(',')}], was ${midMember?.presence}) came back online (not stuck busy) and answered fresh bridge chat + Bash tool_result`
          : `activeMidTurn=${activeMidTurn} killedPids=[${killedPids.join(',')}] preKillPresence=${midMember?.presence} revivedPresence=${revivedMember?.presence} postChatOk=${postChatOk}`,
      );
    }
      }
    }
  } finally {
    if (!opts.keepRunning) {
      await cleanupOwnProcesses();
    } else if (reader) {
      reader.disconnect();
    }
  }

  const passed = results.filter((r) => r.pass).length;
  const failed = results.filter((r) => !r.pass).length;
  console.log(`\nSUMMARY|${caseGroup}|passed=${passed}|failed=${failed}|total=${results.length}`);
  process.exit(failed === 0 && results.length > 0 ? 0 : 1);
}

main().catch((err) => {
  console.error(`FATAL: ${err?.stack || err}`);
  process.exit(1);
});
