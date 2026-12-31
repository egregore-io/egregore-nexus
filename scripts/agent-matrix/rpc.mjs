// Daemon IPC, Gateway HTTP, and SQLite helpers for sealed container runs.

import net from 'node:net';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { spawn, spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { DatabaseSync } from 'node:sqlite';

const RPC_MODULE_PATH = fileURLToPath(import.meta.url);

export const DEFAULT_NEXUS_HOME = process.env.NEXUS_HOME || '/work/h';

export function rpc(
  call,
  {
    nexusHome = DEFAULT_NEXUS_HOME,
    timeoutMs = 75_000,
    caller = {
      name: 'operator',
      project: 'default',
      sessionId: 'local-operator',
      runtimeId: 'local-operator',
      kind: 'human',
      locality: 'local',
      tier: 'admin',
    },
  } = {},
) {
  return new Promise((resolve, reject) => {
    const endpoint = JSON.parse(fs.readFileSync(`${nexusHome}/daemon-ipc-endpoint.json`, 'utf8'));
    const sock = net.createConnection(endpoint.path);
    let buf = Buffer.alloc(0);
    const payload = Buffer.from(
      JSON.stringify({
        version: 1,
        token: endpoint.token,
        requestId: `req_${Date.now()}_${Math.random().toString(16).slice(2, 8)}`,
        caller,
        call,
      }),
    );
    const header = Buffer.alloc(4);
    header.writeUInt32BE(payload.length, 0);

    sock.setTimeout(timeoutMs, () => {
      sock.destroy();
      reject(new Error(`daemon IPC timeout after ${timeoutMs}ms`));
    });
    sock.on('error', reject);
    sock.on('connect', () => sock.write(Buffer.concat([header, payload])));
    sock.on('data', (chunk) => {
      buf = Buffer.concat([buf, chunk]);
      if (buf.length >= 4) {
        const len = buf.readUInt32BE(0);
        if (buf.length >= 4 + len) {
          sock.end();
          try {
            resolve(JSON.parse(buf.subarray(4, 4 + len).toString('utf8')));
          } catch (err) {
            reject(err);
          }
        }
      }
    });
  });
}

export async function operatorToken(nexusHome = DEFAULT_NEXUS_HOME) {
  const res = await rpc({ mode: 'query', method: 'local.operator.token', params: null }, { nexusHome });
  return res.result?.token;
}

export async function gatewayFetch(path, { method = 'GET', body, nexusHome = DEFAULT_NEXUS_HOME, port = 4100 } = {}) {
  const tok = await operatorToken(nexusHome);
  const res = await fetch(`http://127.0.0.1:${port}${path}`, {
    method,
    headers: {
      'content-type': 'application/json',
      authorization: `Bearer ${tok}`,
    },
    body: body !== undefined ? JSON.stringify(body) : undefined,
  });
  const text = await res.text();
  let json;
  try {
    json = JSON.parse(text);
  } catch {}
  return { status: res.status, json, text };
}

export function listAgentSessions(nexusHome = DEFAULT_NEXUS_HOME) {
  const byName = new Map();
  for (const file of ['transport.db', 'nexus.db']) {
    const dbPath = `${nexusHome}/${file}`;
    if (!fs.existsSync(dbPath)) continue;
    let db;
    try {
      db = new DatabaseSync(dbPath, { readOnly: true });
      for (const table of ['sessions', 'agent_identities']) {
        const exists = db
          .prepare(`SELECT 1 FROM sqlite_master WHERE type='table' AND name=?`)
          .get(table);
        if (!exists) continue;
        const rows = db.prepare(`SELECT * FROM ${table}`).all();
        for (const row of rows) {
          const name = row.name || row.display_name;
          if (name && !byName.has(name)) {
            byName.set(name, { name, session_id: row.session_id, agent_id: row.agent_id });
          }
        }
      }
    } catch {
    } finally {
      if (db) db.close();
    }
  }
  return Array.from(byName.values());
}

export function waitForSessionReply(
  sessionId,
  ackPrefix,
  token,
  { nexusHome = DEFAULT_NEXUS_HOME, timeoutMs = 15_000 } = {},
) {
  return new Promise((resolve) => {
    const epPath = `${nexusHome}/gateway-stream-endpoint.json`;
    if (!fs.existsSync(epPath)) {
      resolve({ ok: false, seenTexts: [], error: 'gateway-stream-endpoint.json missing' });
      return;
    }
    let endpoint;
    try {
      endpoint = JSON.parse(fs.readFileSync(epPath, 'utf8'));
    } catch (err) {
      resolve({ ok: false, seenTexts: [], error: `endpoint parse error: ${err.message}` });
      return;
    }

    const sock = net.createConnection(endpoint.path);
    let buf = Buffer.alloc(0);
    let settled = false;
    const seenTexts = [];
    let combined = '';
    let matchedText = null;
    let sawTurnEndAfterMatch = false;
    let turnEndGraceTimer = null;

    const finish = (result) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      if (turnEndGraceTimer) clearTimeout(turnEndGraceTimer);
      try {
        sock.destroy();
      } catch {}
      resolve(result);
    };

    const timer = setTimeout(() => {
      if (matchedText) {
        finish({ ok: true, seenTexts, matched: matchedText, turnEnd: sawTurnEndAfterMatch });
      } else {
        finish({ ok: false, seenTexts, error: `timeout waiting for reply (${token})` });
      }
    }, timeoutMs);

    sock.on('error', (err) => {
      finish({ ok: false, seenTexts, error: `stream socket error: ${err.message}` });
    });

    sock.on('connect', () => {
      const hello = Buffer.from(
        JSON.stringify({
          t: 'hello',
          version: 1,
          token: endpoint.token,
          subscriptions: [{ lane: 'agent', sessionId, afterId: 0 }],
        }),
      );
      const hdr = Buffer.alloc(4);
      hdr.writeUInt32BE(hello.length, 0);
      sock.write(Buffer.concat([hdr, hello]));
    });

    sock.on('data', (chunk) => {
      buf = Buffer.concat([buf, chunk]);
      while (buf.length >= 4) {
        const len = buf.readUInt32BE(0);
        if (buf.length < 4 + len) break;
        const raw = buf.subarray(4, 4 + len).toString('utf8');
        buf = buf.subarray(4 + len);
        let frame;
        try {
          frame = JSON.parse(raw);
        } catch {
          continue;
        }
        if (frame?.t === 'agent.update' && frame.sessionId === sessionId) {
          if (frame.kind === 'text') {
            const text = typeof frame.data?.text === 'string' ? frame.data.text : '';
            if (text) {
              seenTexts.push(text);
              combined += text;
              if (
                !matchedText &&
                ((text.includes(ackPrefix) && text.includes(token)) ||
                  (combined.includes(ackPrefix) && combined.includes(token)))
              ) {
                matchedText = text;
                // Wait briefly for turn_end so the next stop/restart does not race with an open
                // turn, without burning the full timeout if a harness omits turn_end.
                turnEndGraceTimer = setTimeout(() => {
                  finish({ ok: true, seenTexts, matched: matchedText, turnEnd: false });
                }, 2_000);
              }
            }
          } else if (frame.kind === 'turn_end' && matchedText) {
            sawTurnEndAfterMatch = true;
            finish({ ok: true, seenTexts, matched: matchedText, turnEnd: true });
            return;
          }
        }
      }
    });
  });
}

export function queryStructuredLogs(nexusHome = DEFAULT_NEXUS_HOME, sinceMs = 0) {
  const dbPath = `${nexusHome}/logs/logs.db`;
  if (!fs.existsSync(dbPath)) return [];
  const db = new DatabaseSync(dbPath, { readOnly: true });
  try {
    const tables = db
      .prepare(`SELECT name FROM sqlite_master WHERE type='table'`)
      .all()
      .map((r) => r.name);
    const table = tables.find((t) => t.includes('log')) || tables[0];
    if (!table) return [];
    const cols = db
      .prepare(`PRAGMA table_info(${table})`)
      .all()
      .map((c) => c.name);
    const tsCol = cols.find((c) => c === 'ts_ms' || c === 'timestamp_ms' || c === 'ts' || c === 'created_at');
    if (tsCol && sinceMs > 0) {
      return db.prepare(`SELECT * FROM ${table} WHERE ${tsCol} >= ? ORDER BY rowid DESC LIMIT 200`).all(sinceMs);
    }
    return db.prepare(`SELECT * FROM ${table} ORDER BY rowid DESC LIMIT 200`).all();
  } catch {
    return [];
  } finally {
    db.close();
  }
}

export function hubRpc(
  method,
  params = {},
  { nexusHome = DEFAULT_NEXUS_HOME, timeoutMs = 15_000 } = {},
) {
  return new Promise((resolve, reject) => {
    const sockPath = `${nexusHome}/mcp-hub/hub.sock`;
    if (!fs.existsSync(sockPath)) {
      reject(new Error(`hub.sock not found at ${sockPath}`));
      return;
    }
    const sock = net.createConnection(sockPath);
    let buf = '';
    const id = `hub_${Date.now()}_${Math.random().toString(16).slice(2, 8)}`;
    const req = JSON.stringify({ jsonrpc: '2.0', id, method, params }) + '\n';
    sock.setTimeout(timeoutMs, () => {
      sock.destroy();
      reject(new Error(`hub IPC timeout after ${timeoutMs}ms`));
    });
    sock.on('error', reject);
    sock.on('connect', () => sock.write(req));
    sock.on('data', (chunk) => {
      buf += chunk.toString('utf8');
      const nl = buf.indexOf('\n');
      if (nl !== -1) {
        sock.end();
        try {
          resolve(JSON.parse(buf.slice(0, nl)));
        } catch (err) {
          reject(err);
        }
      }
    });
  });
}

export const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

export function shellQuote(arg) {
  return `'${String(arg).replace(/'/g, `'\\''`)}'`;
}

function buildPtyCommandScript(cmdLine, outFile, errFile, rcFile) {
  return `${cmdLine} >${shellQuote(outFile)} 2>${shellQuote(errFile)}\nprintf '%s' "$?" >${shellQuote(rcFile)}\nexit\n`;
}

function readPtyResult(tmpDir, outFile, errFile, rcFile, fallbackStatus, signal, started, rawCombined = '') {
  let stdout = '';
  let stderr = '';
  let status = fallbackStatus ?? (signal ? 128 : 1);
  try {
    if (fs.existsSync(outFile)) stdout = fs.readFileSync(outFile, 'utf8');
  } catch {}
  try {
    if (fs.existsSync(errFile)) stderr = fs.readFileSync(errFile, 'utf8');
  } catch {}
  try {
    if (fs.existsSync(rcFile)) {
      const parsed = Number(fs.readFileSync(rcFile, 'utf8').trim());
      if (Number.isInteger(parsed)) status = parsed;
    }
  } catch {}
  try {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  } catch {}
  return {
    status,
    signal: signal ?? null,
    stdout,
    stderr,
    combined: rawCombined,
    elapsedMs: Date.now() - started,
  };
}

export function runInOperatorPty(cmdLine, env = {}, timeoutMs = 35_000, cwd = '/work') {
  const started = Date.now();
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'nexus-op-pty-'));
  const outFile = path.join(tmpDir, 'out');
  const errFile = path.join(tmpDir, 'err');
  const rcFile = path.join(tmpDir, 'rc');
  const res = spawnSync('script', ['-q', '-e', '-c', 'bash -i', '/dev/null'], {
    input: buildPtyCommandScript(cmdLine, outFile, errFile, rcFile),
    encoding: 'utf8',
    timeout: timeoutMs,
    env: { ...process.env, ...env },
    cwd,
  });
  const combined = `${res.stdout || ''}\n${res.stderr || ''}`;
  return readPtyResult(tmpDir, outFile, errFile, rcFile, res.status, res.signal, started, combined);
}

export function runInOperatorPtyAsync(cmdLine, env = {}, timeoutMs = 35_000, cwd = '/work') {
  const started = Date.now();
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'nexus-op-pty-'));
  const outFile = path.join(tmpDir, 'out');
  const errFile = path.join(tmpDir, 'err');
  const rcFile = path.join(tmpDir, 'rc');
  return new Promise((resolve) => {
    let settled = false;
    let combined = '';
    const child = spawn('script', ['-q', '-e', '-c', 'bash -i', '/dev/null'], {
      env: { ...process.env, ...env },
      cwd,
      stdio: ['pipe', 'pipe', 'pipe'],
    });
    const finish = (status, signal = null) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      resolve(readPtyResult(tmpDir, outFile, errFile, rcFile, status, signal, started, combined));
    };
    const timer = setTimeout(() => {
      try {
        child.kill('SIGKILL');
      } catch {}
      finish(124, 'SIGKILL');
    }, timeoutMs);
    child.stdout?.on('data', (chunk) => {
      combined += String(chunk);
    });
    child.stderr?.on('data', (chunk) => {
      combined += String(chunk);
    });
    child.on('error', (err) => {
      combined += String(err?.message || err);
      finish(1, null);
    });
    child.on('close', (code, signal) => finish(code, signal));
    try {
      child.stdin.end(buildPtyCommandScript(cmdLine, outFile, errFile, rcFile));
    } catch (err) {
      combined += String(err?.message || err);
      finish(1, null);
    }
  });
}

export function runCmdInOperatorPty(cmd, args = [], opts = {}) {
  const cmdLine = [shellQuote(cmd), ...args.map(shellQuote)].join(' ');
  return runInOperatorPty(cmdLine, opts.env || {}, opts.timeoutMs ?? 35_000, opts.cwd || '/work');
}

export function runCmdInOperatorPtyAsync(cmd, args = [], opts = {}) {
  const cmdLine = [shellQuote(cmd), ...args.map(shellQuote)].join(' ');
  return runInOperatorPtyAsync(cmdLine, opts.env || {}, opts.timeoutMs ?? 35_000, opts.cwd || '/work');
}

function buildRpcPtyScript(callObj, { nexusHome = DEFAULT_NEXUS_HOME, timeoutMs = 30_000, caller } = {}) {
  const opts = { nexusHome, timeoutMs: Math.max(1_000, timeoutMs - 3_000) };
  if (caller !== undefined) opts.caller = caller;
  return `import { rpc } from ${JSON.stringify(RPC_MODULE_PATH)};\nconst r = await rpc(${JSON.stringify(callObj)}, ${JSON.stringify(opts)});\nprocess.stdout.write(JSON.stringify(r));\n`;
}

function parseRpcPtyResult(r) {
  const trimmed = String(r.stdout || '').trim();
  if (trimmed) {
    try {
      return JSON.parse(trimmed);
    } catch {}
  }
  const detail = String(r.stderr || r.combined || '').trim().slice(-260);
  return { error: { code: -1, message: `pty rpc failed (rc=${r.status}): ${detail}` } };
}

export function rpcInOperatorPty(callObj, opts = {}) {
  const timeoutMs = opts.timeoutMs ?? 30_000;
  const env = { NEXUS_HOME: opts.nexusHome || DEFAULT_NEXUS_HOME, ...(opts.env || {}) };
  const scriptDir = fs.mkdtempSync(path.join(os.tmpdir(), 'nexus-op-rpc-'));
  const scriptFile = path.join(scriptDir, 'call.mjs');
  fs.writeFileSync(scriptFile, buildRpcPtyScript(callObj, opts));
  try {
    const r = runInOperatorPty(`node ${shellQuote(scriptFile)}`, env, timeoutMs);
    return parseRpcPtyResult(r);
  } finally {
    try {
      fs.rmSync(scriptDir, { recursive: true, force: true });
    } catch {}
  }
}

export async function rpcInOperatorPtyAsync(callObj, opts = {}) {
  const timeoutMs = opts.timeoutMs ?? 30_000;
  const env = { NEXUS_HOME: opts.nexusHome || DEFAULT_NEXUS_HOME, ...(opts.env || {}) };
  const scriptDir = fs.mkdtempSync(path.join(os.tmpdir(), 'nexus-op-rpc-'));
  const scriptFile = path.join(scriptDir, 'call.mjs');
  fs.writeFileSync(scriptFile, buildRpcPtyScript(callObj, opts));
  try {
    const r = await runInOperatorPtyAsync(`node ${shellQuote(scriptFile)}`, env, timeoutMs);
    return parseRpcPtyResult(r);
  } finally {
    try {
      fs.rmSync(scriptDir, { recursive: true, force: true });
    } catch {}
  }
}
