// Bridge-only chat verification with Gateway OFF over nexus-lens (lens-bridge.sock):
// Covers Ed25519 operator proof auth, live text, tool steps, chat.send, chat.stop,
// answers for both headless and headed chats, and mid-turn restarts of reader, bridge,
// and Nexus daemon checking nothing is missing and nothing arrives twice.

import { spawnSync } from 'node:child_process';
import crypto from 'node:crypto';
import fs from 'node:fs';
import net from 'node:net';
import path from 'node:path';

export function sleep(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

export function sha256File(filePath) {
  const sidecar = `${filePath}.sha256`;
  if (fs.existsSync(sidecar)) {
    return fs.readFileSync(sidecar, 'utf8').trim().split(/\s+/)[0];
  }
  const h = crypto.createHash('sha256');
  h.update(fs.readFileSync(filePath));
  return h.digest('hex');
}

function canonicalJson(val) {
  if (val === null) return 'null';
  if (typeof val === 'boolean') return val ? 'true' : 'false';
  if (typeof val === 'number') return String(val);
  if (typeof val === 'string') return JSON.stringify(val);
  if (Array.isArray(val)) return `[${val.map(canonicalJson).join(',')}]`;
  const keys = Object.keys(val).sort();
  return `{${keys.map((k) => `${JSON.stringify(k)}:${canonicalJson(val[k])}`).join(',')}}`;
}

function canonicalTargetDigest(val) {
  return crypto.createHash('sha256').update(canonicalJson(val), 'utf8').digest('hex');
}

function encodeFrame(obj) {
  const body = Buffer.from(JSON.stringify(obj), 'utf8');
  const hdr = Buffer.allocUnsafe(4);
  hdr.writeUInt32BE(body.length, 0);
  return Buffer.concat([hdr, body]);
}

export class FramedSocketClient {
  constructor(socketPath) {
    this.sock = net.createConnection(socketPath);
    this.buf = Buffer.alloc(0);
    this.frames = [];
    this.waiters = [];
    this.listeners = new Set();
    this.closed = false;

    this.sock.on('data', (chunk) => {
      this.buf = Buffer.concat([this.buf, chunk]);
      while (this.buf.length >= 4) {
        const len = this.buf.readUInt32BE(0);
        if (this.buf.length < 4 + len) break;
        const payload = JSON.parse(this.buf.subarray(4, 4 + len).toString('utf8'));
        this.buf = this.buf.subarray(4 + len);
        for (const fn of this.listeners) {
          try {
            fn(payload);
          } catch {}
        }
        if (this.waiters.length > 0) {
          this.waiters.shift().resolve(payload);
        } else {
          this.frames.push(payload);
        }
      }
    });

    const onEnd = (err) => {
      this.closed = true;
      const reason = err || new Error('socket closed');
      while (this.waiters.length > 0) {
        this.waiters.shift().reject(reason);
      }
    };
    this.sock.on('close', () => onEnd());
    this.sock.on('error', (err) => onEnd(err));
  }

  async ready(timeoutMs = 5_000) {
    if (!this.sock.connecting) return;
    await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('socket connect timeout')), timeoutMs);
      this.sock.once('connect', () => {
        clearTimeout(timer);
        resolve();
      });
      this.sock.once('error', (err) => {
        clearTimeout(timer);
        reject(err);
      });
    });
  }

  send(obj) {
    this.sock.write(encodeFrame(obj));
  }

  onFrame(fn) {
    this.listeners.add(fn);
    return () => this.listeners.delete(fn);
  }

  readFrame(timeoutMs = 10_000) {
    if (this.frames.length > 0) return Promise.resolve(this.frames.shift());
    if (this.closed) return Promise.reject(new Error('socket closed'));
    return new Promise((resolve, reject) => {
      const entry = {
        resolve: (v) => {
          clearTimeout(timer);
          resolve(v);
        },
        reject: (e) => {
          clearTimeout(timer);
          reject(e);
        },
      };
      const timer = setTimeout(() => {
        const idx = this.waiters.indexOf(entry);
        if (idx >= 0) this.waiters.splice(idx, 1);
        reject(new Error('timed out waiting for frame'));
      }, timeoutMs);
      this.waiters.push(entry);
    });
  }

  close() {
    this.closed = true;
    this.sock.destroy();
  }
}

export async function daemonIpcQuery(nexusHome, method, params, timeoutMs = 15_000) {
  const ep = JSON.parse(fs.readFileSync(path.join(nexusHome, 'daemon-ipc-endpoint.json'), 'utf8'));
  const client = new FramedSocketClient(ep.path);
  await client.ready();
  try {
    client.send({
      version: 1,
      token: ep.token,
      requestId: crypto.randomUUID(),
      caller: {
        name: 'operator',
        project: 'default',
        sessionId: 'local-operator',
        runtimeId: 'local-operator',
        kind: 'human',
        locality: 'local',
        tier: 'admin',
      },
      call: { mode: 'query', method, params },
    });
    return await client.readFrame(timeoutMs);
  } finally {
    client.close();
  }
}

export class OperatorProofSigner {
  constructor() {
    const { publicKey, privateKey } = crypto.generateKeyPairSync('ed25519');
    const spki = publicKey.export({ type: 'spki', format: 'der' });
    this.pubkeyB64 = spki.subarray(spki.length - 32).toString('base64');
    this.privateKey = privateKey;
    this.attestation = null;
  }

  async register(nexusHome) {
    const resp = await daemonIpcQuery(nexusHome, 'local.operator.proof.register', {
      pubkey: this.pubkeyB64,
    });
    if (resp?.error || !resp?.result?.attestation?.daemonBootId) {
      throw new Error(`local.operator.proof.register failed: ${JSON.stringify(resp)}`);
    }
    this.attestation = resp.result.attestation;
    return this.attestation;
  }

  sign(action, target) {
    if (!this.attestation?.daemonBootId) {
      throw new Error('operator key not registered');
    }
    const daemonBootId = this.attestation.daemonBootId;
    const targetDigest = canonicalTargetDigest(target);
    const nonce = crypto.randomUUID();
    const issuedAtMs = Date.now();
    const signingBytes = Buffer.from(
      `nexus-operator-proof-v1\n${daemonBootId}\n${action}\n${targetDigest}\n${nonce}\n${issuedAtMs}`,
      'utf8',
    );
    const sig = crypto.sign(null, signingBytes, this.privateKey).toString('base64');
    return {
      daemonBootId,
      action,
      targetDigest,
      nonce,
      issuedAtMs,
      attestation: this.attestation,
      sig,
    };
  }
}

export async function waitForFile(filePath, timeoutMs = 15_000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (fs.existsSync(filePath)) return;
    await sleep(100);
  }
  throw new Error(`timed out waiting for ${filePath}`);
}

export function readBridgePid(nexusHome) {
  const pidPath = path.join(nexusHome, 'lens-bridge', 'bridge.pid.json');
  if (!fs.existsSync(pidPath)) return 0;
  try {
    const parsed = JSON.parse(fs.readFileSync(pidPath, 'utf8'));
    return Number(parsed?.pid || 0);
  } catch {
    return 0;
  }
}

export function isPidAlive(pid) {
  if (!pid || pid <= 0) return false;
  try {
    process.kill(pid, 0);
    return true;
  } catch {
    return false;
  }
}

export async function wakeBridge(nexusHome, { excludePid = 0, timeoutMs = 20_000 } = {}) {
  const epPath = path.join(nexusHome, 'lens-bridge', 'lens-bridge-endpoint.json');
  const deadline = Date.now() + timeoutMs;
  let lastErr = '';
  while (Date.now() < deadline) {
    try {
      const resp = await daemonIpcQuery(
        nexusHome,
        'plugin.mcp.call_tool',
        { tool: 'lens__changes', arguments: { afterSeq: 0 } },
        5_000,
      );
      if (resp?.error) {
        lastErr = JSON.stringify(resp.error);
      }
    } catch (err) {
      lastErr = String(err?.message || err);
    }

    if (fs.existsSync(epPath)) {
      const pid = readBridgePid(nexusHome);
      const pidOk = pid > 0 && pid !== excludePid && isPidAlive(pid);
      if (pidOk) {
        try {
          const ep = JSON.parse(fs.readFileSync(epPath, 'utf8'));
          const probe = new FramedSocketClient(ep.path);
          await probe.ready(1_500);
          probe.close();
          return { pid, path: ep.path };
        } catch (err) {
          lastErr = String(err?.message || err);
        }
      }
    }
    await sleep(200);
  }
  const logPath = path.join(nexusHome, 'daemon.log');
  if (fs.existsSync(logPath)) {
    const filtered = fs
      .readFileSync(logPath, 'utf8')
      .split('\n')
      .filter((l) => !l.includes("MCP tool 'lens__changes' not provided"))
      .slice(-40)
      .join('\n');
    console.error('=== daemon.log (filtered) ===\n' + filtered);
  }
  throw new Error(`bridge did not wake (excludePid=${excludePid}): ${lastErr}`);
}

export function extractFrameText(frame) {
  const parts = [];
  const data = frame?.data || {};
  const payload = data?.payload || {};
  if (typeof payload?.text === 'string') parts.push(payload.text);
  if (typeof payload?.delta === 'string') parts.push(payload.delta);
  if (typeof payload?.content === 'string') parts.push(payload.content);
  if (typeof payload?.output === 'string') parts.push(payload.output);
  if (typeof payload?.result === 'string') parts.push(payload.result);
  if (payload?.rawOutput && typeof payload.rawOutput.text === 'string') parts.push(payload.rawOutput.text);
  if (Array.isArray(payload?.content)) {
    for (const item of payload.content) {
      if (typeof item?.text === 'string') parts.push(item.text);
      if (typeof item?.content?.text === 'string') parts.push(item.content.text);
    }
  }
  if (typeof data?.text === 'string') parts.push(data.text);
  return parts.join('');
}

export function isToolPiece(frame) {
  const kind = frame?.data?.pieceKind || '';
  return kind === 'tool_call' || kind === 'toolCall';
}

export function isTurnEndPiece(frame) {
  const kind = frame?.data?.pieceKind || '';
  return kind === 'turn_end' || kind === 'turn_recorded' || frame?.event === 'live.turn_recorded';
}

export class PersistentBridgeReader {
  constructor(nexusHome, signer) {
    this.nexusHome = nexusHome;
    this.signer = signer;
    this.client = null;
    this.ack = null;
    this.nextReqId = 1;
    this.pendingRpc = new Map();
    this.fromOffsets = {};
    this.seenWalOffsets = new Set();
    this.seenStreamKeys = new Set();
    this.duplicateWalOffsets = [];
    this.duplicateStreamKeys = [];
    this.pieces = [];
    this.statusEvents = [];
    this.settledEvents = [];
    this.snapshots = [];
    this.replayBatches = [];
    this.extraEvents = [];
    this.lastBridgeSeq = 0;
    this.seqRegressions = [];
  }

  resetTracking({ preserveOffsets = false } = {}) {
    if (!preserveOffsets) {
      this.fromOffsets = {};
      this.seenWalOffsets.clear();
    }
    this.seenStreamKeys.clear();
    this.duplicateWalOffsets = [];
    this.duplicateStreamKeys = [];
    this.pieces = [];
    this.statusEvents = [];
    this.settledEvents = [];
    this.snapshots = [];
    this.replayBatches = [];
    this.extraEvents = [];
    this.seqRegressions = [];
  }

  disconnect() {
    if (this.client) {
      this.client.close();
      this.client = null;
    }
    for (const { reject } of this.pendingRpc.values()) {
      reject(new Error('bridge reader disconnected'));
    }
    this.pendingRpc.clear();
  }

  async connectAndSubscribe({ useFromOffsets = true, waitConnectedMs = 10_000 } = {}) {
    this.disconnect();
    const epPath = path.join(this.nexusHome, 'lens-bridge', 'lens-bridge-endpoint.json');
    await waitForFile(epPath, 10_000);
    const ep = JSON.parse(fs.readFileSync(epPath, 'utf8'));

    const deadline = Date.now() + waitConnectedMs;
    let lastAck = null;
    while (Date.now() < deadline) {
      const client = new FramedSocketClient(ep.path);
      try {
        await client.ready(3_000);
        const target = { action: 'bridge.connect', nonce: crypto.randomUUID() };
        const proof = this.signer.sign('bridge.connect', target);
        client.send({
          type: 'hello',
          version: 1,
          capabilities: ['live_wal', 'operator_proof', 'session_facts'],
          auth: { kind: 'operator', target, operatorProof: proof },
        });
        const ack = await client.readFrame(5_000);
        lastAck = ack;
        if (ack?.identity === 'operator' && ack?.liveStatus === 'connected') {
          this.client = client;
          this.ack = ack;
          break;
        }
        client.close();
      } catch (err) {
        lastAck = { error: String(err?.message || err) };
        client.close();
      }
      await sleep(200);
    }

    if (!this.client) {
      throw new Error(`bridge hello did not reach liveStatus=connected: ${JSON.stringify(lastAck)}`);
    }

    this.lastBridgeSeq = 0;
    const subId = this.nextReqId++;
    const params = useFromOffsets && Object.keys(this.fromOffsets).length > 0
      ? { fromOffsets: { ...this.fromOffsets } }
      : {};
    this.client.send({ id: subId, method: 'live.subscribe', params });
    const subResp = await this.client.readFrame(10_000);
    if (subResp?.id !== subId || !subResp?.result?.subscribed) {
      throw new Error(`live.subscribe failed or out-of-order: ${JSON.stringify(subResp)}`);
    }

    const result = subResp.result;
    if (result.snapshot) {
      this.snapshots.push(result.snapshot);
    }

    let replayedCount = 0;
    const replayTurns = Array.isArray(result.replay) ? result.replay : [];
    for (const turn of replayTurns) {
      const walKey = turn?.walKey;
      const frames = Array.isArray(turn?.frames) ? turn.frames : [];
      for (const frame of frames) {
        replayedCount += 1;
        this.recordLiveFrame(frame, 'replay');
      }
      if (walKey && typeof turn?.nextOffset === 'number') {
        this.fromOffsets[walKey] = Math.max(this.fromOffsets[walKey] || 0, turn.nextOffset);
      }
    }
    this.replayBatches.push({ ts: Date.now(), count: replayedCount, turns: replayTurns.length });

    this.client.onFrame((msg) => this.handleIncoming(msg));
    while (this.client.frames.length > 0) {
      this.handleIncoming(this.client.frames.shift());
    }

    return { ack: this.ack, sub: result, replayedCount };
  }

  handleIncoming(msg) {
    if (msg && msg.id !== undefined && msg.id !== null && this.pendingRpc.has(msg.id)) {
      const waiter = this.pendingRpc.get(msg.id);
      this.pendingRpc.delete(msg.id);
      waiter.resolve(msg);
      return;
    }

    if (!msg || typeof msg.event !== 'string') return;

    const frame = msg.data && typeof msg.data === 'object' ? msg.data : msg;
    if (typeof frame.bridgeSeq === 'number') {
      if (frame.bridgeSeq <= this.lastBridgeSeq) {
        this.seqRegressions.push({ prev: this.lastBridgeSeq, got: frame.bridgeSeq, event: msg.event });
      }
      this.lastBridgeSeq = frame.bridgeSeq;
    }

    if (msg.event === 'live.piece' || msg.event === 'live.turn_recorded') {
      this.recordLiveFrame(frame, 'live');
    } else if (msg.event === 'live.agent_status') {
      this.statusEvents.push({ ts: Date.now(), frame });
    } else if (msg.event === 'live.settled') {
      this.settledEvents.push({ ts: Date.now(), frame });
    } else if (msg.event === 'live.snapshot') {
      this.snapshots.push(frame);
    } else {
      this.extraEvents.push({ ts: Date.now(), event: msg.event, frame });
    }
  }

  recordLiveFrame(frame, source) {
    const walKey = frame?.walKey;
    const walOffset = frame?.walOffset;
    if (typeof walKey === 'string' && walKey.length > 0 && typeof walOffset === 'number') {
      const offsetKey = `${walKey}@${walOffset}`;
      if (this.seenWalOffsets.has(offsetKey)) {
        this.duplicateWalOffsets.push({ offsetKey, source, pieceKind: frame?.data?.pieceKind || '' });
      } else {
        this.seenWalOffsets.add(offsetKey);
      }
      this.fromOffsets[walKey] = Math.max(this.fromOffsets[walKey] || 0, walOffset);
    }

    const sid = frame?.sessionId || '';
    const bootId = frame?.bootId || '';
    const streamEventId = frame?.streamEventId;
    if (sid && typeof streamEventId === 'number') {
      const sKey = `${bootId}:${sid}:${streamEventId}`;
      if (this.seenStreamKeys.has(sKey)) {
        this.duplicateStreamKeys.push({ sKey, source, pieceKind: frame?.data?.pieceKind || '' });
      } else {
        this.seenStreamKeys.add(sKey);
      }
    }

    this.pieces.push({
      ts: Date.now(),
      source,
      sessionId: sid,
      pieceKind: frame?.data?.pieceKind || (frame?.event === 'live.turn_recorded' ? 'turn_recorded' : ''),
      turnId: frame?.data?.turnId || null,
      text: extractFrameText(frame),
      raw: frame,
    });
  }

  async rpcCall(method, params, timeoutMs = 10_000) {
    if (!this.client) throw new Error('bridge reader not connected');
    const id = this.nextReqId++;
    return await new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pendingRpc.delete(id);
        reject(new Error(`bridge RPC ${method} timed out`));
      }, timeoutMs);
      this.pendingRpc.set(id, {
        resolve: (msg) => {
          clearTimeout(timer);
          resolve(msg);
        },
        reject: (err) => {
          clearTimeout(timer);
          reject(err);
        },
      });
      this.client.send({ id, method, params });
    });
  }

  async sendLiveCommand(method, params) {
    const callId = crypto.randomUUID();
    const payload = { callId, method, params };
    const resp = await this.rpcCall('live.command', {
      ...payload,
      operatorProof: this.signer.sign('live.command', payload),
    });
    if (resp?.error) {
      throw new Error(`live.command ${method} error: ${JSON.stringify(resp.error)}`);
    }
    return { callId, result: resp.result };
  }

  async waitCommandDone(callId, timeoutMs = 10_000) {
    const deadline = Date.now() + timeoutMs;
    let last = null;
    while (Date.now() < deadline) {
      const payload = { callId };
      const resp = await this.rpcCall('live.command.status', {
        ...payload,
        operatorProof: this.signer.sign('live.command.status', payload),
      });
      if (resp?.error) {
        throw new Error(`live.command.status error: ${JSON.stringify(resp.error)}`);
      }
      last = resp?.result?.outcome ?? resp?.result;
      if (last?.status && last.status !== 'checking') {
        return last;
      }
      await sleep(100);
    }
    return last;
  }

  piecesForSession(sessionId, fromIndex = 0) {
    return this.pieces.slice(fromIndex).filter((p) => p.sessionId === sessionId);
  }

  async waitUntil(pred, timeoutMs = 15_000) {
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
      if (pred()) return true;
      await sleep(80);
    }
    return false;
  }
}

export function countMarkerOccurrences(pieces, marker) {
  let count = 0;
  for (const p of pieces) {
    if (!p.text) continue;
    let pos = 0;
    while (true) {
      const idx = p.text.indexOf(marker, pos);
      if (idx === -1) break;
      count += 1;
      pos = idx + marker.length;
    }
  }
  return count;
}

export function verifyMarkersExactOnce(pieces, markers) {
  const counts = {};
  const missing = [];
  const duplicates = [];
  for (const m of markers) {
    const c = countMarkerOccurrences(pieces, m);
    counts[m] = c;
    if (c === 0) missing.push(m);
    if (c > 1) duplicates.push(`${m}x${c}`);
  }
  return { counts, missing, duplicates };
}

function checkGatewayOff(nexusHome) {
  const gwProc = spawnSync('pgrep', ['-f', 'nexus-gateway'], { encoding: 'utf8' });
  const gwRunning = gwProc.status === 0 && (gwProc.stdout || '').trim().length > 0;
  const gwFileExists = fs.existsSync(path.join(nexusHome, 'gateway.json'));
  return { gwRunning, gwFileExists };
}

async function assertGatewayPortClosed() {
  try {
    await fetch('http://127.0.0.1:4100/api/v1/health', { signal: AbortSignal.timeout(1_000) });
    return false;
  } catch {
    return true;
  }
}

export async function runBridgeChatNoGateway(ctx) {
  return runBridgeChat(ctx, { withGateway: false });
}

export async function runBridgeChatWithGateway(ctx) {
  return runBridgeChat(ctx, { withGateway: true });
}

async function runBridgeChat(ctx, { withGateway = false } = {}) {
  const caseName = withGateway ? 'bridge-chat-with-gateway' : 'bridge-chat-no-gateway';
  const {
    nexusHome,
    lensPkgPath,
    nexusBin,
    resetHome,
    startDaemon,
    stopDaemon,
    startGateway,
    installPlugins,
    startHub,
    runCmd,
    launchArgsFor,
    waitMemberPresence,
    findMember,
    readJournalSince,
    recordResult,
  } = ctx;

  if (!lensPkgPath || !fs.existsSync(lensPkgPath)) {
    recordResult(
      caseName,
      'setup-and-auth',
      false,
      0,
      'no nexus-lens tarball mounted (pass --lens-pkg <path-to-nexus-lens.tar.gz>)',
    );
    return;
  }

  resetHome();
  const bridgeEnv = withGateway
    ? {
        LENS_DATA_HOME: path.join(nexusHome, 'lens-data'),
      }
    : {
        NEXUS_GATEWAY_BIN: '',
        NEXUS_GATEWAY_ENABLED: '0',
        LENS_DATA_HOME: path.join(nexusHome, 'lens-data'),
      };
  fs.mkdirSync(bridgeEnv.LENS_DATA_HOME, { recursive: true, mode: 0o700 });
  if (!withGateway) {
    process.env.NEXUS_GATEWAY_BIN = '';
    process.env.NEXUS_GATEWAY_ENABLED = '0';
  }
  process.env.LENS_DATA_HOME = bridgeEnv.LENS_DATA_HOME;
  const noGatewayEnv = bridgeEnv;

  let reader = null;
  const signer = new OperatorProofSigner();

  try {
    // -----------------------------------------------------------------------
    // 1. Setup (with Gateway beside bridge OR Gateway OFF), install nexus-lens, verify Ed25519 proof auth
    // -----------------------------------------------------------------------
    {
      const t0 = Date.now();
      await startDaemon(noGatewayEnv);
      // Wait for post-IPC plugin boot reconciliation so hot-enabled plugins aren't raced with boot.
      {
        const bootLogPath = path.join(nexusHome, 'daemon.log');
        const bootDeadline = Date.now() + 10_000;
        while (Date.now() < bootDeadline) {
          if (fs.existsSync(bootLogPath)) {
            const txt = fs.readFileSync(bootLogPath, 'utf8');
            if (txt.includes('post-IPC plugin boot reconciliation complete')) break;
          }
          await sleep(150);
        }
      }
      installPlugins(withGateway ? ['mcp-hub', 'identities', 'pact-recorder'] : ['mcp-hub', 'identities']);
      await startHub('healthy');

      if (withGateway) {
        if (typeof startGateway !== 'function') {
          recordResult(caseName, 'setup-and-auth', false, Date.now() - t0, 'startGateway helper not provided');
          return;
        }
        await startGateway();
        const healthRes = await fetch('http://127.0.0.1:4100/api/v1/health').catch(() => null);
        if (!healthRes || !healthRes.ok) {
          recordResult(caseName, 'setup-and-auth', false, Date.now() - t0, `gateway beside bridge unhealthy: status=${healthRes?.status ?? 0}`);
          return;
        }
      } else {
        const { gwRunning, gwFileExists } = checkGatewayOff(nexusHome);
        const portClosed = await assertGatewayPortClosed();
        if (gwRunning || gwFileExists || !portClosed) {
          recordResult(
            caseName,
            'setup-and-auth',
            false,
            Date.now() - t0,
            `gateway is NOT off: gwRunning=${gwRunning} gwFileExists=${gwFileExists} portClosed=${portClosed}`,
          );
          return;
        }
      }

      const sha = sha256File(lensPkgPath);
      const addRes = runCmd(nexusBin(), ['plugins', 'add', lensPkgPath, '--sha256', sha, '--no-enable'], {
        env: noGatewayEnv,
        timeoutMs: 30_000,
      });
      if (addRes.status !== 0) {
        recordResult(
          caseName,
          'setup-and-auth',
          false,
          Date.now() - t0,
          `plugins add lens failed: ${(addRes.stderr || addRes.stdout).trim().slice(0, 220)}`,
        );
        return;
      }
      const enRes = runCmd(nexusBin(), ['plugins', 'enable', 'lens', '--yes'], {
        env: noGatewayEnv,
        timeoutMs: 20_000,
      });
      if (enRes.status !== 0) {
        recordResult(
          caseName,
          'setup-and-auth',
          false,
          Date.now() - t0,
          `plugins enable lens failed: ${(enRes.stderr || enRes.stdout).trim().slice(0, 220)}`,
        );
        return;
      }

      const woke = await wakeBridge(nexusHome);
      const att = await signer.register(nexusHome);

      // Verify forged proof is refused cleanly.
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
        caseName,
        'setup-and-auth',
        ok,
        Date.now() - t0,
        ok
          ? `${withGateway ? 'gateway RUNNING beside bridge + pact-recorder' : 'gateway OFF verified'}; bridge pid=${woke.pid} bootId=${att.daemonBootId.slice(0, 12)}; forged proof refused; sql_passthrough disabled`
          : `forgedRefused=${forgedRefused} capsOk=${capsOk} caps=[${caps.join(',')}] sqlDisabled=${sqlDisabled}`,
      );
      if (!ok) return;
    }

    // Launch one headless and one headed Claude stand-in agent.
    const hlName = 'bridge-claude-hl';
    const hdName = 'bridge-claude-hd';

    const launchHl = runCmd(nexusBin(), launchArgsFor('claude', 'headless', hlName), {
      env: noGatewayEnv,
      timeoutMs: 30_000,
    });
    const hlMember = (await waitMemberPresence(hlName, 'online', 10_000)).member;
    if (launchHl.status !== 0 || !hlMember?.sessionId) {
      recordResult(
        caseName,
        'headless-chat-and-stop',
        false,
        launchHl.elapsedMs,
        `failed to launch headless agent: ${(launchHl.stderr || launchHl.stdout).trim().slice(0, 220)}`,
      );
      return;
    }

    const launchHd = runCmd(nexusBin(), launchArgsFor('claude', 'headed', hdName), {
      env: noGatewayEnv,
      timeoutMs: 30_000,
    });
    const hdMember = (await waitMemberPresence(hdName, 'online', 10_000)).member;
    if (launchHd.status !== 0 || !hdMember?.sessionId) {
      recordResult(
        caseName,
        'headed-chat-and-stop',
        false,
        launchHd.elapsedMs,
        `failed to launch headed agent: ${(launchHd.stderr || launchHd.stdout).trim().slice(0, 220)}`,
      );
      return;
    }
    // Give headed PTY forwarder one poll tick to bind SessionStart before sending prompts.
    await sleep(700);

    // Helper for running a stream+tool turn and a hold+Stop+follow-up turn over lens-bridge.sock.
    const verifyChatAndStop = async (subAction, member, mode) => {
      const t0 = Date.now();
      const tokA = `chat_${mode}_${crypto.randomBytes(3).toString('hex')}`;
      const startIdx = reader.pieces.length;
      const dupWalBefore = reader.duplicateWalOffsets.length;
      const dupStreamBefore = reader.duplicateStreamKeys.length;

      const sendA = await reader.sendLiveCommand('chat.send', {
        name: member.name,
        text: `[bridge-stream-tool:${tokA}]`,
        clientMessageId: `cm_${tokA}`,
      });
      const statusA = await reader.waitCommandDone(sendA.callId, 10_000);

      const gotTurnA = await reader.waitUntil(() => {
        const list = reader.piecesForSession(member.sessionId, startIdx);
        const hasAns = list.some((p) => p.text.includes(`answer:${tokA}`));
        const hasEnd = list.some((p) => isTurnEndPiece(p.raw));
        return hasAns && hasEnd;
      }, 15_000);

      const piecesA = reader.piecesForSession(member.sessionId, startIdx);
      const markersA = verifyMarkersExactOnce(piecesA, [
        `live-chunk-a:${tokA}`,
        `live-chunk-b:${tokA}`,
        `answer:${tokA}`,
      ]);
      const sawToolA = piecesA.some((p) => isToolPiece(p.raw));
      const sawToolOutA = piecesA.some((p) => JSON.stringify(p.raw).includes(`tool-out:${tokA}`));
      const toolPiecesSummary = piecesA
        .map((p) => `${p.pieceKind}:${JSON.stringify(p.raw?.data?.payload || {}).slice(0, 90)}`)
        .join(' | ')
        .slice(0, 420);

      // Now test mid-turn Stop (`chat.stop`) while a tool step is running.
      const tokHold = `hold_${mode}_${crypto.randomBytes(3).toString('hex')}`;
      const holdIdx = reader.pieces.length;
      const holdJournalStart = Date.now();
      await reader.sendLiveCommand('chat.send', {
        name: member.name,
        text: `[bridge-hold:${tokHold}]`,
        clientMessageId: `cm_${tokHold}`,
      });

      const holdActive = await reader.waitUntil(() => {
        const list = reader.piecesForSession(member.sessionId, holdIdx);
        return list.some((p) => p.text.includes(`hold-start:${tokHold}`)) && list.some((p) => isToolPiece(p.raw));
      }, 12_000);

      let stopResp = null;
      let stopSettled = false;
      let journalSawStop = false;
      let holdCompletedAnyway = false;

      if (holdActive) {
        stopResp = await reader.sendLiveCommand('chat.stop', {
          sessionId: member.sessionId,
          agentId: member.agentId,
          name: member.name,
        });
        stopSettled = await reader.waitUntil(() => {
          const list = reader.piecesForSession(member.sessionId, holdIdx);
          const hasEnd = list.some((p) => isTurnEndPiece(p.raw));
          const entries = readJournalSince(holdJournalStart).filter((e) => e.mode === mode);
          const stoppedInJournal = entries.some((e) => e.event === 'cancelled' || e.event === 'interrupted');
          if (stoppedInJournal) journalSawStop = true;
          return hasEnd && stoppedInJournal;
        }, 10_000);
        await sleep(300);
        const holdPieces = reader.piecesForSession(member.sessionId, holdIdx);
        holdCompletedAnyway = holdPieces.some((p) => p.text.includes(`hold-done:${tokHold}`));
      }

      // Follow-up send after Stop to prove chat stays responsive.
      const tokAfter = `after_${mode}_${crypto.randomBytes(3).toString('hex')}`;
      const afterIdx = reader.pieces.length;
      await reader.sendLiveCommand('chat.send', {
        name: member.name,
        text: `[bridge-stream-tool:${tokAfter}]`,
        clientMessageId: `cm_${tokAfter}`,
      });
      const gotAfter = await reader.waitUntil(() => {
        const list = reader.piecesForSession(member.sessionId, afterIdx);
        return list.some((p) => p.text.includes(`answer:${tokAfter}`)) && list.some((p) => isTurnEndPiece(p.raw));
      }, 15_000);
      const piecesAfter = reader.piecesForSession(member.sessionId, afterIdx);
      const markersAfter = verifyMarkersExactOnce(piecesAfter, [
        `live-chunk-a:${tokAfter}`,
        `live-chunk-b:${tokAfter}`,
        `answer:${tokAfter}`,
      ]);

      const newWalDups = reader.duplicateWalOffsets.length - dupWalBefore;
      const newStreamDups = reader.duplicateStreamKeys.length - dupStreamBefore;
      const ok =
        statusA?.status === 'done' &&
        gotTurnA &&
        markersA.missing.length === 0 &&
        markersA.duplicates.length === 0 &&
        sawToolA &&
        sawToolOutA &&
        holdActive &&
        !stopResp?.error &&
        stopSettled &&
        journalSawStop &&
        !holdCompletedAnyway &&
        gotAfter &&
        markersAfter.missing.length === 0 &&
        markersAfter.duplicates.length === 0 &&
        newWalDups === 0 &&
        newStreamDups === 0;

      recordResult(
        caseName,
        subAction,
        ok,
        Date.now() - t0,
        ok
          ? `${mode} chat.send + live text + tool step + answer + chat.stop + follow-up all passed (0 missing, 0 duplicates)`
          : `cmdA=${statusA?.status} turnA=${gotTurnA} missA=[${markersA.missing.join(',')}] dupA=[${markersA.duplicates.join(',')}] toolA=${sawToolA}/${sawToolOutA} tools=[${toolPiecesSummary}] holdActive=${holdActive} stopSettled=${stopSettled} journalStop=${journalSawStop} holdDone=${holdCompletedAnyway} after=${gotAfter} missAfter=[${markersAfter.missing.join(',')}] dupAfter=[${markersAfter.duplicates.join(',')}] walDups=${newWalDups} streamDups=${newStreamDups}`,
      );
    };

    // -----------------------------------------------------------------------
    // 2. Headless chat + tool step + Stop + follow-up answer
    // -----------------------------------------------------------------------
    await verifyChatAndStop('headless-chat-and-stop', hlMember, 'headless');

    // -----------------------------------------------------------------------
    // 3. Headed chat + tool step + Stop + follow-up answer
    // -----------------------------------------------------------------------
    await verifyChatAndStop('headed-chat-and-stop', hdMember, 'headed');

    // -----------------------------------------------------------------------
    // 4. Mid-turn Lens reader restart (disconnect -> buffer in WAL -> resume via fromOffsets)
    // -----------------------------------------------------------------------
    {
      const t0 = Date.now();
      const tok = `rdr_${crypto.randomBytes(3).toString('hex')}`;
      const startIdx = reader.pieces.length;
      const dupWalBefore = reader.duplicateWalOffsets.length;
      const dupStreamBefore = reader.duplicateStreamKeys.length;
      const expectedMarkers = [
        `piece-1:${tok}`,
        `piece-2:${tok}`,
        `piece-3:${tok}`,
        `piece-4:${tok}`,
        `piece-5:${tok}`,
        `piece-6:${tok}`,
        `answer:${tok}`,
      ];

      await reader.sendLiveCommand('chat.send', {
        name: hlMember.name,
        text: `[bridge-paced:6:420:${tok}]`,
        clientMessageId: `cm_${tok}`,
      });

      const sawFirstTwo = await reader.waitUntil(() => {
        const list = reader.piecesForSession(hlMember.sessionId, startIdx);
        return list.some((p) => p.text.includes(`piece-1:${tok}`)) && list.some((p) => p.text.includes(`piece-2:${tok}`));
      }, 10_000);

      let replayedCount = 0;
      if (sawFirstTwo) {
        reader.disconnect();
        await sleep(950);
        const reconn = await reader.connectAndSubscribe({ useFromOffsets: true });
        replayedCount = reconn.replayedCount;
      }

      const gotFinish = await reader.waitUntil(() => {
        const list = reader.piecesForSession(hlMember.sessionId, startIdx);
        return list.some((p) => p.text.includes(`answer:${tok}`)) && list.some((p) => isTurnEndPiece(p.raw));
      }, 15_000);

      const list = reader.piecesForSession(hlMember.sessionId, startIdx);
      const check = verifyMarkersExactOnce(list, expectedMarkers);
      const sawTool = list.some((p) => isToolPiece(p.raw));
      const newWalDups = reader.duplicateWalOffsets.length - dupWalBefore;
      const newStreamDups = reader.duplicateStreamKeys.length - dupStreamBefore;

      const ok =
        sawFirstTwo &&
        replayedCount > 0 &&
        gotFinish &&
        sawTool &&
        check.missing.length === 0 &&
        check.duplicates.length === 0 &&
        newWalDups === 0 &&
        newStreamDups === 0;

      recordResult(
        caseName,
        'midturn-reader-restart',
        ok,
        Date.now() - t0,
        ok
          ? `reader disconnected mid-turn, resumed via fromOffsets (replayed=${replayedCount} WAL frames); all 6 pieces + tool + answer delivered (0 missing, 0 duplicates)`
          : `firstTwo=${sawFirstTwo} replayed=${replayedCount} finish=${gotFinish} tool=${sawTool} missing=[${check.missing.join(',')}] dups=[${check.duplicates.join(',')}] walDups=${newWalDups} streamDups=${newStreamDups}`,
      );
    }

    // -----------------------------------------------------------------------
    // 5. Mid-turn bridge (nexus-lens) SIGKILL -> respawn -> reconnect with fromOffsets
    // -----------------------------------------------------------------------
    {
      const t0 = Date.now();
      const tok = `brg_${crypto.randomBytes(3).toString('hex')}`;
      const startIdx = reader.pieces.length;
      const dupWalBefore = reader.duplicateWalOffsets.length;
      const dupStreamBefore = reader.duplicateStreamKeys.length;
      const expectedMarkers = [
        `piece-1:${tok}`,
        `piece-2:${tok}`,
        `piece-3:${tok}`,
        `piece-4:${tok}`,
        `piece-5:${tok}`,
        `piece-6:${tok}`,
        `piece-7:${tok}`,
        `piece-8:${tok}`,
        `answer:${tok}`,
      ];

      await reader.sendLiveCommand('chat.send', {
        name: hlMember.name,
        text: `[bridge-paced:8:550:${tok}]`,
        clientMessageId: `cm_${tok}`,
      });

      const sawFirstTwo = await reader.waitUntil(() => {
        const list = reader.piecesForSession(hlMember.sessionId, startIdx);
        return list.some((p) => p.text.includes(`piece-1:${tok}`)) && list.some((p) => p.text.includes(`piece-2:${tok}`));
      }, 10_000);

      const oldBridgePid = readBridgePid(nexusHome);
      let newBridgePid = 0;
      let replayedCount = 0;
      let snapshotOpenTurns = 0;

      if (sawFirstTwo && oldBridgePid > 0) {
        reader.disconnect();
        try {
          process.kill(oldBridgePid, 'SIGKILL');
        } catch {}
        // Keep bridge down across at least 2 paced piece emissions so mid-downtime
        // pieces are genuinely exercised (not masked by instant respawn).
        await sleep(1_100);
        const woke = await wakeBridge(nexusHome, { excludePid: oldBridgePid });
        newBridgePid = woke.pid;
        const reconn = await reader.connectAndSubscribe({ useFromOffsets: true });
        replayedCount = reconn.replayedCount;
        snapshotOpenTurns = Array.isArray(reconn.sub?.snapshot?.data?.openTurns)
          ? reconn.sub.snapshot.data.openTurns.length
          : 0;
      }

      const gotFinish = await reader.waitUntil(() => {
        const list = reader.piecesForSession(hlMember.sessionId, startIdx);
        return list.some((p) => p.text.includes(`answer:${tok}`)) && list.some((p) => isTurnEndPiece(p.raw));
      }, 18_000);

      const list = reader.piecesForSession(hlMember.sessionId, startIdx);
      const check = verifyMarkersExactOnce(list, expectedMarkers);
      const sawTool = list.some((p) => isToolPiece(p.raw));
      const newWalDups = reader.duplicateWalOffsets.length - dupWalBefore;
      const newStreamDups = reader.duplicateStreamKeys.length - dupStreamBefore;

      // Also inspect the bridge's snapshot text/tool preview if any pieces were missed while bridge was dead.
      const lastSnap = reader.snapshots[reader.snapshots.length - 1];
      const snapPreview = JSON.stringify(lastSnap?.data?.openTurns || []);
      const missingInSnap = check.missing.filter((m) => !snapPreview.includes(m));
      const toolInSnap = snapPreview.includes(`paced_${tok}`) || snapPreview.includes(`tool-out:${tok}`);

      const ok =
        sawFirstTwo &&
        newBridgePid > 0 &&
        newBridgePid !== oldBridgePid &&
        gotFinish &&
        sawTool &&
        check.missing.length === 0 &&
        check.duplicates.length === 0 &&
        newWalDups === 0 &&
        newStreamDups === 0;

      recordResult(
        caseName,
        'midturn-bridge-restart',
        ok,
        Date.now() - t0,
        ok
          ? `bridge SIGKILL (${oldBridgePid} -> ${newBridgePid}) mid-turn; all 8 pieces + tool + answer delivered (replayed=${replayedCount}, openTurns=${snapshotOpenTurns}, 0 missing, 0 duplicates)`
          : `firstTwo=${sawFirstTwo} pid=${oldBridgePid}->${newBridgePid} finish=${gotFinish} toolInPieces=${sawTool} toolInSnapshot=${toolInSnap} replayed=${replayedCount} openTurns=${snapshotOpenTurns} missingInPieces=[${check.missing.join(',')}] missingEvenInSnapshot=[${missingInSnap.join(',')}] dups=[${check.duplicates.join(',')}] walDups=${newWalDups} streamDups=${newStreamDups}`,
      );
    }

    // -----------------------------------------------------------------------
    // 6. Mid-turn Nexus daemon restart (headed agent keeps running across restart)
    //    Verify 0 duplicates of pre-restart pieces, recovery of remaining pieces,
    //    and fresh headed + headless chats after restart with Gateway still OFF.
    // -----------------------------------------------------------------------
    {
      const t0 = Date.now();
      const tok = `dmn_${crypto.randomBytes(3).toString('hex')}`;
      const startIdx = reader.pieces.length;
      const dupWalBefore = reader.duplicateWalOffsets.length;
      const expectedMarkers = [
        `piece-1:${tok}`,
        `piece-2:${tok}`,
        `piece-3:${tok}`,
        `piece-4:${tok}`,
        `piece-5:${tok}`,
        `piece-6:${tok}`,
        `piece-7:${tok}`,
        `piece-8:${tok}`,
        `piece-9:${tok}`,
        `piece-10:${tok}`,
        `answer:${tok}`,
      ];

      const dmnJournalStart = Date.now();
      await reader.sendLiveCommand('chat.send', {
        name: hdMember.name,
        text: `[bridge-paced:10:1200:${tok}]`,
        clientMessageId: `cm_${tok}`,
      });

      const sawFirstTwo = await reader.waitUntil(() => {
        const list = reader.piecesForSession(hdMember.sessionId, startIdx);
        return list.some((p) => p.text.includes(`piece-1:${tok}`)) && list.some((p) => p.text.includes(`piece-2:${tok}`));
      }, 12_000);

      let newBootId = '';
      let replayedCount = 0;
      let downMs = 0;
      const oldBootId = signer.attestation?.daemonBootId || '';

      if (sawFirstTwo) {
        const downStart = Date.now();
        reader.disconnect();
        // Stop ONLY the nexus daemon (never killing mux-host / headed agent processes).
        runCmd(nexusBin(), ['daemon', 'stop'], { env: noGatewayEnv, timeoutMs: 15_000 });
        for (let i = 0; i < 40; i++) {
          const chk = spawnSync('pgrep', ['-f', 'nexus daemon (run|start)']);
          if (chk.status !== 0) break;
          await sleep(100);
        }
        fs.rmSync(path.join(nexusHome, 'daemon-ipc.sock'), { force: true });
        // Keep daemon down longer than one paced piece interval (1200ms) so pieces write
        // before, during, and after daemon downtime.
        await sleep(1_500);
        await startDaemon(noGatewayEnv);
        downMs = Date.now() - downStart;
        if (withGateway) {
          const healthRes = await fetch('http://127.0.0.1:4100/api/v1/health').catch(() => null);
          if (!healthRes || !healthRes.ok) {
            throw new Error(`gateway unhealthy after daemon restart: status=${healthRes?.status ?? 0}`);
          }
        } else {
          const { gwRunning, gwFileExists } = checkGatewayOff(nexusHome);
          if (gwRunning || gwFileExists) {
            throw new Error(`gateway appeared after daemon restart: running=${gwRunning} file=${gwFileExists}`);
          }
        }
        await wakeBridge(nexusHome);
        const att = await signer.register(nexusHome);
        newBootId = att.daemonBootId;
        const reconn = await reader.connectAndSubscribe({ useFromOffsets: true });
        replayedCount = reconn.replayedCount;
      }

      const gotFinish = await reader.waitUntil(() => {
        const list = reader.piecesForSession(hdMember.sessionId, startIdx);
        return list.some((p) => p.text.includes(`answer:${tok}`)) && list.some((p) => isTurnEndPiece(p.raw));
      }, 22_000);

      const list = reader.piecesForSession(hdMember.sessionId, startIdx);
      const check = verifyMarkersExactOnce(list, expectedMarkers);
      const sawTool = list.some((p) => isToolPiece(p.raw));
      const newWalDups = reader.duplicateWalOffsets.length - dupWalBefore;

      // Verify both headed and headless agents are online and answer fresh bridge chats post-restart.
      const hdAfter = (await waitMemberPresence(hdName, 'online', 15_000)).member;
      const hlAfter = (await waitMemberPresence(hlName, 'online', 15_000)).member;
      let postHdOk = false;
      let postHlOk = false;

      if (hdAfter?.presence === 'online') {
        const tokPostHd = `posthd_${crypto.randomBytes(3).toString('hex')}`;
        const idx = reader.pieces.length;
        await reader.sendLiveCommand('chat.send', {
          name: hdName,
          text: `[bridge-stream-tool:${tokPostHd}]`,
          clientMessageId: `cm_${tokPostHd}`,
        });
        const done = await reader.waitUntil(() => {
          const ps = reader.piecesForSession(hdAfter.sessionId, idx);
          return ps.some((p) => p.text.includes(`answer:${tokPostHd}`)) && ps.some((p) => isTurnEndPiece(p.raw));
        }, 15_000);
        const ps = reader.piecesForSession(hdAfter.sessionId, idx);
        const mk = verifyMarkersExactOnce(ps, [`live-chunk-a:${tokPostHd}`, `live-chunk-b:${tokPostHd}`, `answer:${tokPostHd}`]);
        postHdOk = done && mk.missing.length === 0 && mk.duplicates.length === 0 && ps.some((p) => isToolPiece(p.raw));
      }

      if (hlAfter?.presence === 'online') {
        const tokPostHl = `posthl_${crypto.randomBytes(3).toString('hex')}`;
        const idx = reader.pieces.length;
        await reader.sendLiveCommand('chat.send', {
          name: hlName,
          text: `[bridge-stream-tool:${tokPostHl}]`,
          clientMessageId: `cm_${tokPostHl}`,
        });
        const done = await reader.waitUntil(() => {
          const ps = reader.piecesForSession(hlAfter.sessionId, idx);
          return ps.some((p) => p.text.includes(`answer:${tokPostHl}`)) && ps.some((p) => isTurnEndPiece(p.raw));
        }, 15_000);
        const ps = reader.piecesForSession(hlAfter.sessionId, idx);
        const mk = verifyMarkersExactOnce(ps, [`live-chunk-a:${tokPostHl}`, `live-chunk-b:${tokPostHl}`, `answer:${tokPostHl}`]);
        postHlOk = done && mk.missing.length === 0 && mk.duplicates.length === 0 && ps.some((p) => isToolPiece(p.raw));
      }

      const ok =
        sawFirstTwo &&
        newBootId &&
        newBootId !== oldBootId &&
        gotFinish &&
        sawTool &&
        check.missing.length === 0 &&
        check.duplicates.length === 0 &&
        newWalDups === 0 &&
        postHdOk &&
        postHlOk;

      const dmnJournal = readJournalSince(dmnJournalStart)
        .filter((e) => e.mode === 'headed')
        .map((e) => `${e.event}@${e.pid}`)
        .join(',');

      recordResult(
        caseName,
        'midturn-daemon-restart',
        ok,
        Date.now() - t0,
        ok
          ? `daemon restarted mid-turn (${oldBootId.slice(0, 8)}->${newBootId.slice(0, 8)}, down=${downMs}ms, replayed=${replayedCount}); all 10 pieces + tool + answer arrived once; post-restart headed+headless bridge chats passed`
          : `firstTwo=${sawFirstTwo} bootChanged=${Boolean(newBootId && newBootId !== oldBootId)} down=${downMs}ms finish=${gotFinish} tool=${sawTool} replayed=${replayedCount} missing=[${check.missing.join(',')}] dups=[${check.duplicates.join(',')}] walDups=${newWalDups} postHd=${postHdOk}(${hdAfter?.presence}) postHl=${postHlOk}(${hlAfter?.presence}) hdJournal=[${dmnJournal}]`,
      );
    }

    // -----------------------------------------------------------------------
    // 7. Agent killed in the middle of a turn must NOT stay stuck on `busy`
    //    after its comeback, and must answer a fresh chat cleanly.
    // -----------------------------------------------------------------------
    {
      const t0 = Date.now();
      const tokHold = `killbusy_${crypto.randomBytes(3).toString('hex')}`;
      const holdIdx = reader.pieces.length;
      const journalStart = Date.now();

      const hdPre = await findMember(hdName);
      await reader.sendLiveCommand('chat.send', {
        name: hdName,
        text: `[bridge-hold:${tokHold}]`,
        clientMessageId: `cm_${tokHold}`,
      });

      const activeMidTurn = await reader.waitUntil(() => {
        const ps = reader.piecesForSession(hdPre.sessionId, holdIdx);
        return ps.some((p) => p.text.includes(`hold-start:${tokHold}`)) && ps.some((p) => isToolPiece(p.raw));
      }, 12_000);
      const midMember = await findMember(hdName);

      // Kill the headed agent mid-turn (before Stop) and restart the daemon so it auto-revives.
      let revivedMember = null;
      let postChatOk = false;
      if (activeMidTurn) {
        reader.disconnect();
        spawnSync('pkill', ['-9', '-f', 'standin-tui.mjs']);
        stopDaemon();
        await startDaemon(noGatewayEnv);
        await wakeBridge(nexusHome);
        await signer.register(nexusHome);
        await reader.connectAndSubscribe({ useFromOffsets: false });
        // Wait until the revived headed process has started and fired SessionStart.
        const preKillPid =
          readJournalSince(journalStart).find((e) => e.mode === 'headed' && e.event === 'prompt')?.pid || 0;
        const reviveDeadline = Date.now() + 15_000;
        while (Date.now() < reviveDeadline) {
          const sawRevive = readJournalSince(journalStart).some(
            (e) => e.mode === 'headed' && e.event === 'hook_sessionstart' && e.pid !== preKillPid,
          );
          if (sawRevive) break;
          await sleep(150);
        }
        // Let the forwarder process the replayed tail + fresh SessionStart before checking presence.
        await sleep(600);
        revivedMember = (await waitMemberPresence(hdName, 'online', 15_000)).member;
        if (revivedMember?.presence === 'online') {
          const tokAfter = `afterkill_${crypto.randomBytes(3).toString('hex')}`;
          const afterIdx = reader.pieces.length;
          await reader.sendLiveCommand('chat.send', {
            name: hdName,
            text: `[bridge-stream-tool:${tokAfter}]`,
            clientMessageId: `cm_${tokAfter}`,
          });
          const done = await reader.waitUntil(() => {
            const ps = reader.piecesForSession(revivedMember.sessionId, afterIdx);
            return ps.some((p) => p.text.includes(`answer:${tokAfter}`)) && ps.some((p) => isTurnEndPiece(p.raw));
          }, 25_000);
          const ps = reader.piecesForSession(revivedMember.sessionId, afterIdx);
          const mk = verifyMarkersExactOnce(ps, [
            `live-chunk-a:${tokAfter}`,
            `live-chunk-b:${tokAfter}`,
            `answer:${tokAfter}`,
          ]);
          const sawOut = ps.some((p) => JSON.stringify(p.raw).includes(`tool-out:${tokAfter}`));
          postChatOk = done && mk.missing.length === 0 && mk.duplicates.length === 0 && sawOut;
        }
      }

      const entries = readJournalSince(journalStart)
        .filter((e) => e.mode === 'headed')
        .map((e) => `${e.event}@${e.pid}`)
        .join(',');
      const ok = activeMidTurn && revivedMember?.presence === 'online' && postChatOk;
      recordResult(
        caseName,
        'midturn-kill-not-busy',
        ok,
        Date.now() - t0,
        ok
          ? `headed agent killed mid-turn (was ${midMember?.presence}) came back online (not stuck busy) and answered fresh bridge chat + tool result`
          : `activeMidTurn=${activeMidTurn} preKillPresence=${midMember?.presence} revivedPresence=${revivedMember?.presence} postChatOk=${postChatOk} hdJournal=[${entries}]`,
      );
    }
  } finally {
    if (reader) reader.disconnect();
    const pid = readBridgePid(nexusHome);
    if (pid > 0) {
      try {
        process.kill(pid, 'SIGTERM');
      } catch {}
    }
    spawnSync('pkill', ['-x', 'nexus-lens']);
  }
}
