/**
 * Verified OS-minted program identity and desktop operator proof client for Node.js.
 * Pure Node standard library (node:net, node:fs, node:crypto, node:os, node:path).
 */

import { createHash, randomBytes, randomUUID } from 'node:crypto';
import fs from 'node:fs';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';

const DAEMON_IPC_PROTOCOL_VERSION = 1;
const MAX_IPC_FRAME_BYTES = 16 * 1024 * 1024;
const MAX_SIGNER_LINE_BYTES = 64 * 1024;
const DEFAULT_TIMEOUT_MS = 3000;
const GATEWAY_TOKEN_REFRESH_MARGIN_MS = 60_000;
const ENDPOINT_FILENAME = 'daemon-ipc-endpoint.json';
const SIGNER_SOCK_ENV = 'NEXUS_OPERATOR_SIGNER_SOCK';

export class ProgramIdentityError extends Error {
  constructor(code = 'unavailable', message = undefined) {
    super(message || code);
    this.name = 'ProgramIdentityError';
    this.code = code;
    this.reason = code;
  }
}

export class OperatorSessionLockedError extends ProgramIdentityError {
  constructor(message = 'operator key not unlocked in this login session') {
    super('operator_session_locked', message);
    this.name = 'OperatorSessionLockedError';
  }
}

const mintCache = new Map();
const tokenCache = new Map();

export function clearProgramCache() {
  mintCache.clear();
  tokenCache.clear();
}

function nonemptyStr(v) {
  return typeof v === 'string' && v.length > 0 && v.trim() === v;
}

function resolveNexusHome(nexusHome) {
  const raw = nexusHome || process.env.NEXUS_HOME || path.join(os.homedir(), '.nexus');
  return path.resolve(raw);
}

function readEndpoint(home) {
  const filePath = path.join(home, ENDPOINT_FILENAME);
  let raw;
  try {
    raw = fs.readFileSync(filePath, 'utf8');
  } catch (err) {
    throw new ProgramIdentityError('unavailable', `cannot read daemon IPC endpoint at ${filePath}: ${err.message}`);
  }
  let data;
  try {
    data = JSON.parse(raw);
  } catch (err) {
    throw new ProgramIdentityError('invalid_response', `invalid endpoint JSON: ${err.message}`);
  }
  if (!data || typeof data !== 'object' || Array.isArray(data)) {
    throw new ProgramIdentityError('invalid_response', 'endpoint JSON is not an object');
  }
  if (!nonemptyStr(data.path) || !nonemptyStr(data.token) || !nonemptyStr(data.daemonBootId)) {
    throw new ProgramIdentityError('invalid_response', 'endpoint JSON missing required fields');
  }
  return data;
}

function normalizeOrigin(origin) {
  if (typeof origin !== 'string' || !origin || /\s/.test(origin) || origin.includes('\\')) {
    throw new ProgramIdentityError('invalid_response', 'invalid origin');
  }
  let parsed;
  try {
    parsed = new URL(origin);
  } catch {
    throw new ProgramIdentityError('invalid_response', `invalid origin: ${origin}`);
  }
  if (
    (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') ||
    !parsed.hostname ||
    parsed.username ||
    parsed.password ||
    (origin !== parsed.origin && origin !== `${parsed.origin}/`)
  ) {
    throw new ProgramIdentityError('invalid_response', `invalid origin: ${origin}`);
  }
  return parsed.origin;
}

function classifyDaemonError(errObj) {
  const msg = String(errObj?.message || '').trim();
  const lower = msg.toLowerCase();
  if (lower.includes('revoked')) return new ProgramIdentityError('revoked', msg || 'revoked');
  if (lower.includes('client key is not registered')) return new ProgramIdentityError('wrong_boot', msg || 'session_rotated');
  if (lower.includes('not registered')) return new ProgramIdentityError('not_registered', msg || 'not_registered');
  if (lower.includes('operator key not unlocked') || lower.includes('operator_session_locked')) {
    return new OperatorSessionLockedError(msg || 'operator key not unlocked in this login session');
  }
  if (lower.includes('wrong_boot') || (lower.includes('boot') && lower.includes('mismatch'))) {
    return new ProgramIdentityError('wrong_boot', msg || 'wrong_boot');
  }
  if (lower.includes('delegation')) return new ProgramIdentityError('delegation_missing', msg || 'delegation_missing');
  if (errObj?.code === -32004) return new ProgramIdentityError('delegation_missing', msg || 'forbidden');
  return new ProgramIdentityError('unavailable', msg || 'daemon IPC error');
}

function daemonIpcQuery(endpoint, method, params, { structuredErrors = false, caller = undefined, timeoutMs = DEFAULT_TIMEOUT_MS } = {}) {
  const frame = {
    version: DAEMON_IPC_PROTOCOL_VERSION,
    token: endpoint.token,
    requestId: `sdk-prog-${randomUUID().replace(/-/g, '')}`,
    call: { mode: 'query', method, params },
  };
  if (caller !== undefined) frame.caller = caller;
  const payload = Buffer.from(JSON.stringify(frame), 'utf8');
  if (payload.length > MAX_IPC_FRAME_BYTES) {
    return Promise.reject(new ProgramIdentityError('invalid_response', 'IPC request exceeds maximum frame size'));
  }
  const header = Buffer.alloc(4);
  header.writeUInt32BE(payload.length, 0);

  return new Promise((resolve, reject) => {
    let settled = false;
    const done = (err, val) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      socket.destroy();
      if (err) reject(err);
      else resolve(val);
    };

    const socket = net.createConnection({ path: endpoint.path });
    const timer = setTimeout(() => {
      done(new ProgramIdentityError('unavailable', 'daemon IPC request timed out'));
    }, timeoutMs);

    const chunks = [];
    let total = 0;
    let expectedLen = null;

    socket.on('connect', () => {
      socket.write(Buffer.concat([header, payload]));
    });
    socket.on('data', (chunk) => {
      chunks.push(chunk);
      total += chunk.length;
      if (expectedLen === null && total >= 4) {
        const merged = Buffer.concat(chunks, total);
        expectedLen = merged.readUInt32BE(0);
        if (expectedLen === 0 || expectedLen > MAX_IPC_FRAME_BYTES) {
          done(new ProgramIdentityError('invalid_response', 'invalid IPC response length'));
          return;
        }
      }
      if (expectedLen !== null && total >= 4 + expectedLen) {
        const merged = Buffer.concat(chunks, total);
        const body = merged.subarray(4, 4 + expectedLen).toString('utf8');
        let resp;
        try {
          resp = JSON.parse(body);
        } catch (err) {
          done(new ProgramIdentityError('invalid_response', `invalid IPC response JSON: ${err.message}`));
          return;
        }
        if (!resp || typeof resp !== 'object') {
          done(new ProgramIdentityError('invalid_response', 'IPC response is not an object'));
          return;
        }
        if (resp.error) {
          if (structuredErrors && Number.isInteger(resp.error.code) && typeof resp.error.message === 'string') {
            done(Object.assign(new Error(resp.error.message), { code: resp.error.code, data: resp.error.data }));
          } else {
            done(classifyDaemonError(resp.error));
          }
          return;
        }
        if (!resp.result || typeof resp.result !== 'object') {
          done(new ProgramIdentityError('invalid_response', 'IPC result is not an object'));
          return;
        }
        done(null, resp.result);
      }
    });
    socket.on('error', (err) => {
      done(new ProgramIdentityError('unavailable', `daemon IPC socket error: ${err.message}`));
    });
    socket.on('end', () => {
      if (!settled) {
        done(new ProgramIdentityError('unavailable', 'daemon IPC connection closed unexpectedly'));
      }
    });
  });
}

function canonicalJson(val) {
  if (val === null) return 'null';
  if (typeof val === 'boolean' || typeof val === 'number') return JSON.stringify(val);
  if (typeof val === 'string') return JSON.stringify(val);
  if (Array.isArray(val)) return `[${val.map((item) => canonicalJson(item)).join(',')}]`;
  if (typeof val === 'object') {
    const keys = Object.keys(val).sort();
    return `{${keys.map((k) => `${JSON.stringify(k)}:${canonicalJson(val[k])}`).join(',')}}`;
  }
  return 'null';
}

export function canonicalTargetDigest(target) {
  return createHash('sha256').update(canonicalJson(target), 'utf8').digest('hex');
}

export function encodeOperatorProof(proof) {
  return Buffer.from(canonicalJson(proof), 'utf8').toString('base64url');
}

export class ProgramIdentity {
  constructor(fields) {
    Object.assign(this, fields);
    Object.freeze(this);
  }

  daemonIpcCaller(project = undefined) {
    return {
      name: this.name,
      project: project || this.project || 'default',
      agentId: this.agentId,
      sessionId: this.sessionId,
      runtimeId: this.sessionId,
      kind: 'system',
      tier: 'system',
      locality: 'local',
      clientKey: this.clientKey,
    };
  }

  async lensStoreQuery(method, params) {
    if (!['lens.store.read', 'lens.store.batch', 'lens.store.receipt', 'lens.store.changes'].includes(method)) {
      throw new ProgramIdentityError('invalid_request', 'unknown Lens store method');
    }
    const endpoint = readEndpoint(this.nexusHome);
    if (endpoint.daemonBootId !== this.daemonBootId) {
      throw new ProgramIdentityError('wrong_boot', 'daemon restarted since program mint');
    }
    const answer = await daemonIpcQuery(endpoint, method, params, {
      caller: this.daemonIpcCaller(),
      structuredErrors: true,
      timeoutMs: method === 'lens.store.changes' ? 30_000 : DEFAULT_TIMEOUT_MS,
    });
    if (readEndpoint(this.nexusHome).daemonBootId !== this.daemonBootId) {
      throw new ProgramIdentityError('wrong_boot', 'daemon restarted during Lens store request');
    }
    return answer;
  }

  async gatewayToken({ origin = undefined, forceRefresh = false, ttlMs = undefined, timeoutMs = DEFAULT_TIMEOUT_MS } = {}) {
    const normalizedOrigin = origin !== undefined ? normalizeOrigin(origin) : null;
    const cacheKey = `${this.nexusHome}|${this.agentId}|${this.sessionId}|${this.daemonBootId}|${normalizedOrigin || ''}`;
    const nowMs = Date.now();
    if (!forceRefresh) {
      const cached = tokenCache.get(cacheKey);
      if (cached && cached.expiresAt - GATEWAY_TOKEN_REFRESH_MARGIN_MS > nowMs) {
        const ep = readEndpoint(this.nexusHome);
        if (ep.daemonBootId === this.daemonBootId) return cached;
      }
    }
    const endpoint = readEndpoint(this.nexusHome);
    if (endpoint.daemonBootId !== this.daemonBootId) {
      throw new ProgramIdentityError('wrong_boot', 'daemon restarted since program mint');
    }
    const params = {};
    if (normalizedOrigin !== null) params.origin = normalizedOrigin;
    if (ttlMs !== undefined) params.ttlMs = Number(ttlMs);
    const result = await daemonIpcQuery(endpoint, 'local.system.gatewayToken', params, {
      caller: this.daemonIpcCaller(),
      timeoutMs,
    });
    for (const k of ['token', 'agentId', 'name', 'kind', 'tier', 'sessionId', 'daemonBootId']) {
      if (!nonemptyStr(result[k])) {
        throw new ProgramIdentityError('invalid_response', `gatewayToken missing ${k}`);
      }
    }
    if (!Number.isSafeInteger(result.expiresAt)) {
      throw new ProgramIdentityError('invalid_response', 'gatewayToken missing integer expiresAt');
    }
    if (result.daemonBootId !== this.daemonBootId) {
      throw new ProgramIdentityError('wrong_boot', 'gatewayToken boot mismatch');
    }
    if (normalizedOrigin !== null && result.origin !== normalizedOrigin) {
      throw new ProgramIdentityError('invalid_response', 'gatewayToken origin mismatch');
    }
    const tokenObj = Object.freeze({
      token: result.token,
      origin: typeof result.origin === 'string' ? result.origin : null,
      name: result.name,
      agentId: result.agentId,
      sessionId: result.sessionId,
      kind: result.kind,
      tier: result.tier,
      daemonBootId: result.daemonBootId,
      delegationScope: typeof result.delegationScope === 'string' ? result.delegationScope : null,
      operatorSessionUnlocked: Boolean(result.operatorSessionUnlocked),
      operatorLoginEpoch: typeof result.operatorLoginEpoch === 'string' ? result.operatorLoginEpoch : null,
      enforceOperatorLoginProof: Boolean(result.enforceOperatorLoginProof),
      contentChanged: Boolean(result.contentChanged),
      expiresAt: result.expiresAt,
    });
    tokenCache.set(cacheKey, tokenObj);
    return tokenObj;
  }
}

async function readLiveLoginEpoch(endpoint, timeoutMs = DEFAULT_TIMEOUT_MS) {
  try {
    const res = await daemonIpcQuery(endpoint, 'local.operator.session.status', {}, { timeoutMs });
    if (typeof res?.unlocked !== 'boolean') return null;
    return {
      unlocked: res.unlocked,
      epoch: typeof res.operatorLoginEpoch === 'string' ? res.operatorLoginEpoch : null,
      enforceLoginProof: Boolean(res.enforceOperatorLoginProof),
    };
  } catch {
    return null;
  }
}

async function cachedMintMatchesLiveState(cached, endpoint, bootId, timeoutMs) {
  if (cached.daemonBootId !== bootId) return false;
  const live = await readLiveLoginEpoch(endpoint, timeoutMs);
  if (!live) return true;
  return (
    cached.operatorSessionUnlocked === live.unlocked &&
    cached.operatorLoginEpoch === live.epoch &&
    Boolean(cached.enforceOperatorLoginProof) === live.enforceLoginProof
  );
}

export async function connectProgram({
  name = undefined,
  child = undefined,
  nexusHome = undefined,
  project = 'default',
  forceRefresh = false,
  timeoutMs = DEFAULT_TIMEOUT_MS,
} = {}) {
  const home = resolveNexusHome(nexusHome);
  const endpoint = readEndpoint(home);
  const bootId = endpoint.daemonBootId;
  const cacheKey = `${home}|${name || ''}|${child || ''}|${project}`;
  if (!forceRefresh) {
    const cached = mintCache.get(cacheKey);
    if (cached && await cachedMintMatchesLiveState(cached, endpoint, bootId, timeoutMs)) {
      return cached;
    }
  }
  const params = { project };
  if (name !== undefined) params.name = name;
  if (child !== undefined) params.child = child;
  const result = await daemonIpcQuery(endpoint, 'local.system.mint', params, { timeoutMs });
  for (const k of ['agentId', 'name', 'kind', 'tier', 'sessionId', 'mintId', 'mintHash', 'clientKey', 'daemonBootId']) {
    if (!nonemptyStr(result[k])) {
      throw new ProgramIdentityError('invalid_response', `mint response missing ${k}`);
    }
  }
  if (result.kind !== 'system' || result.tier !== 'system') {
    throw new ProgramIdentityError('invalid_response', 'mint response must be kind=system, tier=system');
  }
  if (result.daemonBootId !== bootId) {
    throw new ProgramIdentityError('wrong_boot', 'mint daemonBootId mismatch');
  }
  const identity = new ProgramIdentity({
    agentId: result.agentId,
    name: result.name,
    kind: result.kind,
    tier: result.tier,
    sessionId: result.sessionId,
    mintId: result.mintId,
    mintHash: result.mintHash,
    clientKey: result.clientKey,
    daemonBootId: result.daemonBootId,
    delegationScope: typeof result.delegationScope === 'string' ? result.delegationScope : null,
    delegatedFrom: typeof result.delegatedFrom === 'string' ? result.delegatedFrom : null,
    delegationChain: Array.isArray(result.delegationChain) ? Object.freeze([...result.delegationChain]) : Object.freeze([]),
    parentName: typeof result.parentName === 'string' ? result.parentName : null,
    registeredBy: typeof result.registeredBy === 'string' ? result.registeredBy : null,
    delegationDropReason: typeof result.delegationDropReason === 'string' ? result.delegationDropReason : null,
    status: typeof result.status === 'string' ? result.status : (result.delegationScope ? 'registered' : 'plain'),
    operatorSessionUnlocked: Boolean(result.operatorSessionUnlocked),
    operatorLoginEpoch: typeof result.operatorLoginEpoch === 'string' ? result.operatorLoginEpoch : null,
    enforceOperatorLoginProof: Boolean(result.enforceOperatorLoginProof),
    contentChanged: Boolean(result.contentChanged),
    registrationMode: typeof result.registrationMode === 'string' ? result.registrationMode : 'auto',
    project,
    nexusHome: home,
  });
  const prev = mintCache.get(cacheKey);
  mintCache.set(cacheKey, identity);
  if (prev && prev.sessionId !== identity.sessionId) {
    for (const k of [...tokenCache.keys()]) {
      if (k.includes(`|${prev.sessionId}|`)) tokenCache.delete(k);
    }
  }
  return identity;
}

export function discoverOperatorSignerSocket(signerSocket = undefined) {
  if (signerSocket) return fs.existsSync(signerSocket) ? signerSocket : null;
  const envSock = process.env[SIGNER_SOCK_ENV];
  if (envSock) return fs.existsSync(envSock) ? envSock : null;
  const uid = typeof process.getuid === 'function' ? process.getuid() : 0;
  const rootSock = `/run/nexus-operator-signer/${uid}.sock`;
  if (fs.existsSync(rootSock)) return rootSock;
  const xdg = process.env.XDG_RUNTIME_DIR;
  if (xdg) {
    const userSock = path.join(xdg, 'nexus-operator-signer.sock');
    if (fs.existsSync(userSock)) return userSock;
  }
  const fallbackSock = `/run/user/${uid}/nexus-operator-signer.sock`;
  if (fs.existsSync(fallbackSock)) return fallbackSock;
  return null;
}

export async function signOperatorActionProof({
  action,
  daemonBootId,
  carrierAgentId,
  targetDigest,
  bodySha256,
  signerSocket = undefined,
  timeoutMs = DEFAULT_TIMEOUT_MS,
}) {
  for (const [label, val] of [
    ['action', action],
    ['daemonBootId', daemonBootId],
    ['carrierAgentId', carrierAgentId],
    ['targetDigest', targetDigest],
    ['bodySha256', bodySha256],
  ]) {
    if (!nonemptyStr(val)) {
      throw new ProgramIdentityError('invalid_response', `${label} must be a non-empty string`);
    }
  }
  const sockPath = discoverOperatorSignerSocket(signerSocket);
  if (!sockPath) throw new OperatorSessionLockedError();
  const nonce = randomBytes(16).toString('hex');
  const line = `${JSON.stringify({ version: 1, action, daemonBootId, carrierAgentId, targetDigest, bodySha256, nonce })}\n`;

  const resp = await new Promise((resolve, reject) => {
    let settled = false;
    const done = (err, val) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      sock.destroy();
      if (err) reject(err);
      else resolve(val);
    };
    const sock = net.createConnection({ path: sockPath });
    const timer = setTimeout(() => done(new OperatorSessionLockedError()), timeoutMs);
    let buf = '';
    sock.on('connect', () => sock.write(line));
    sock.on('data', (chunk) => {
      buf += chunk.toString('utf8');
      if (buf.length > MAX_SIGNER_LINE_BYTES) {
        done(new ProgramIdentityError('invalid_response', 'signer response exceeded limit'));
        return;
      }
      const nl = buf.indexOf('\n');
      if (nl !== -1) {
        try {
          done(null, JSON.parse(buf.slice(0, nl)));
        } catch (err) {
          done(new ProgramIdentityError('invalid_response', `invalid signer response: ${err.message}`));
        }
      }
    });
    sock.on('error', () => done(new OperatorSessionLockedError()));
    sock.on('end', () => {
      if (!settled) {
        const trimmed = buf.trim();
        if (!trimmed) done(new OperatorSessionLockedError());
        else {
          try {
            done(null, JSON.parse(trimmed));
          } catch (err) {
            done(new ProgramIdentityError('invalid_response', `invalid signer response: ${err.message}`));
          }
        }
      }
    });
  });

  if (!resp || typeof resp !== 'object' || resp.ok !== true) {
    const code = String(resp?.code || '').toLowerCase();
    const errMsg = String(resp?.error || resp?.message || '');
    if (code.includes('locked') || errMsg.toLowerCase().includes('locked') || code.includes('unavailable')) {
      throw new OperatorSessionLockedError(errMsg || 'operator key not unlocked in this login session');
    }
    throw new ProgramIdentityError(code || 'invalid_response', errMsg || 'signer refused request');
  }
  const proof = resp.proof;
  if (!proof || typeof proof !== 'object') {
    throw new ProgramIdentityError('invalid_response', 'signer response missing proof object');
  }
  const expected = {
    daemonBootId,
    action,
    carrierAgentId,
    targetDigest,
    bodySha256,
    nonce,
  };
  for (const [field, expectedVal] of Object.entries(expected)) {
    if (proof[field] !== expectedVal) {
      throw new ProgramIdentityError(
        'invalid_response',
        `signer proof field '${field}' mismatch`,
      );
    }
  }
  return proof;
}

export async function signOperatorAction(opts) {
  const proof = await signOperatorActionProof(opts);
  return encodeOperatorProof(proof);
}
