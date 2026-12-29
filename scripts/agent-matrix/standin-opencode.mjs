#!/usr/bin/env node
// Minimal OpenCode stand-in supporting:
// - `opencode --version` / `--help`
// - `opencode acp ...` (delegates to standin-acp.mjs)
// - `opencode serve --hostname 127.0.0.1 --port <port>` (HTTP server + real Nexus plugin bridge turn loop)
// - `opencode attach <url> ...` (interactive headed PTY viewer)
// Zero network, zero real logins.

import { spawn, spawnSync } from 'node:child_process';
import crypto from 'node:crypto';
import fs from 'node:fs';
import http from 'node:http';
import path from 'node:path';

const args = process.argv.slice(2);
const scriptDir = path.dirname(new URL(import.meta.url).pathname);
const journalPath = process.env.STANDIN_JOURNAL || '';
const loadDelayMs = Number(process.env.STANDIN_LOAD_DELAY_MS || '0');

if (args.includes('--version') || args.includes('-V') || args.includes('-v')) {
  process.stdout.write('2.4.1\n');
  process.exit(0);
}

if (args.includes('--help') || args.includes('-h')) {
  process.stdout.write(
    'Usage: opencode <acp|serve|attach> [options]\n  acp     Start ACP stdio server\n  serve   Start local OpenCode server\n  attach  Attach TUI to running server\n',
  );
  process.exit(0);
}

function record(event, detail = {}) {
  if (!journalPath) return;
  try {
    fs.appendFileSync(
      journalPath,
      JSON.stringify({
        ts: Date.now(),
        harness: 'opencode',
        mode: 'headed',
        pid: process.pid,
        event,
        home: process.env.HOME || '',
        xdgConfigHome: process.env.XDG_CONFIG_HOME || '',
        xdgDataHome: process.env.XDG_DATA_HOME || '',
        nexusSessionId: process.env.NEXUS_SESSION_ID || '',
        nexusName: process.env.NEXUS_NAME || '',
        ...detail,
      }) + '\n',
    );
  } catch {}
}

function readJsonBody(req) {
  return new Promise((resolve) => {
    let raw = '';
    req.on('data', (c) => {
      raw += c.toString('utf8');
    });
    req.on('end', () => {
      try {
        resolve(raw ? JSON.parse(raw) : {});
      } catch {
        resolve({});
      }
    });
  });
}

if (args[0] === 'acp') {
  const child = spawn(process.execPath, [path.join(scriptDir, 'standin-acp.mjs'), ...args], {
    env: { ...process.env, STANDIN_HARNESS: 'opencode' },
    stdio: 'inherit',
  });
  child.on('exit', (code, sig) => process.exit(code ?? (sig ? 1 : 0)));
} else if (args[0] === 'serve') {
  let port = 0;
  for (let i = 0; i < args.length; i++) {
    if (args[i] === '--port' && args[i + 1]) port = Number(args[i + 1]);
    else if (args[i].startsWith('--port=')) port = Number(args[i].slice('--port='.length));
  }
  const sessionId =
    (process.env.NEXUS_OPENCODE_SESSION_ID || '').trim() || `ses_${crypto.randomBytes(6).toString('hex')}`;
  const bridgeUrl = (process.env.NEXUS_OPENCODE_BRIDGE_URL || '').trim();
  const bridgeToken = (process.env.NEXUS_OPENCODE_BRIDGE_TOKEN || '').trim();
  let stopped = false;
  let activeBridgeTurn = null;

  async function bridgeCall(route, { method = 'GET', body, timeoutMs = 10_000 } = {}) {
    if (!bridgeUrl || !bridgeToken) return { status: 0, json: null };
    const res = await fetch(`${bridgeUrl}${route}`, {
      method,
      headers: {
        authorization: `Bearer ${bridgeToken}`,
        ...(body !== undefined ? { 'content-type': 'application/json' } : {}),
      },
      body: body !== undefined ? JSON.stringify(body) : undefined,
      signal: AbortSignal.timeout(timeoutMs),
    });
    if (res.status === 204) return { status: 204, json: null };
    const text = await res.text();
    let json = null;
    try {
      json = text ? JSON.parse(text) : null;
    } catch {}
    return { status: res.status, json };
  }

  function makeNativeMessageResponse(parentMessageId, promptText) {
    const reply = `standin-opencode-ack:${promptText.trim().slice(0, 120)}`;
    const assistantMsgId = `msg_${crypto.randomBytes(8).toString('hex')}`;
    return {
      reply,
      payload: {
        info: {
          id: assistantMsgId,
          sessionID: sessionId,
          parentID: parentMessageId,
          role: 'assistant',
          finish: 'stop',
          time: { created: Date.now(), completed: Date.now() },
        },
        parts: [
          {
            id: `prt_${crypto.randomBytes(6).toString('hex')}`,
            sessionID: sessionId,
            messageID: assistantMsgId,
            type: 'text',
            text: reply,
          },
        ],
      },
    };
  }

  async function runBridgeInterruptLoop() {
    if (!bridgeUrl || !bridgeToken) return;
    while (!stopped) {
      try {
        const next = await bridgeCall('/interrupt/next', { method: 'GET', timeoutMs: 25_000 });
        if (stopped) break;
        if (next.status !== 200 || !next.json || !next.json.id) {
          if (next.status !== 204) {
            await new Promise((r) => setTimeout(r, 250));
          }
          continue;
        }
        const intId = encodeURIComponent(next.json.id);
        const cur = activeBridgeTurn;
        if (cur && !cur.settled) {
          cur.settled = true;
          for (const t of cur.timers) clearTimeout(t);
          activeBridgeTurn = null;
          record('interrupted', { sessionId, turnId: cur.turnId });
          await bridgeCall('/event', { method: 'POST', body: { kind: 'turn_end', data: { cancelled: true } } });
          await bridgeCall('/status', { method: 'POST', body: { busy: false } });
          await bridgeCall(`/turn/${encodeURIComponent(cur.turnId)}/complete`, { method: 'POST', body: {} });
          if (typeof cur.resolve === 'function') cur.resolve();
        }
        await bridgeCall(`/interrupt/${intId}/ack`, { method: 'POST', body: { ok: true } });
      } catch {
        if (!stopped) await new Promise((r) => setTimeout(r, 300));
      }
    }
  }

  async function runBridgeTurnLoop() {
    if (!bridgeUrl || !bridgeToken) return;
    while (!stopped) {
      try {
        const next = await bridgeCall('/turn/next', { method: 'GET', timeoutMs: 25_000 });
        if (stopped) break;
        if (next.status !== 200 || !next.json || !next.json.id) {
          if (next.status !== 204) {
            await new Promise((r) => setTimeout(r, 250));
          }
          continue;
        }
        const turn = next.json;
        const turnId = encodeURIComponent(turn.id);
        const messageId =
          turn?.acp?.messageID || `msg_${Date.now().toString(16).padStart(12, '0')}${crypto.randomBytes(4).toString('hex')}`;
        const promptText =
          typeof turn.text === 'string'
            ? turn.text
            : Array.isArray(turn?.acp?.parts)
              ? turn.acp.parts
                  .filter((p) => p && typeof p.text === 'string')
                  .map((p) => p.text)
                  .join('')
              : '';
        const { reply, payload } = makeNativeMessageResponse(messageId, promptText);
        record('prompt', { sessionId, turnId: turn.id, text: promptText.slice(0, 200), reply });

        const binding = { sessionID: turn?.acp?.sessionID || sessionId, messageID: messageId };
        await bridgeCall(`/turn/${turnId}/bind`, { method: 'POST', body: binding });
        await bridgeCall('/status', { method: 'POST', body: { busy: true } });

        if (turn.acp) {
          await bridgeCall(`/turn/${turnId}/acp-result`, {
            method: 'POST',
            body: { binding, status: 200, rawHttpBody: JSON.stringify(payload) },
          });
          await bridgeCall('/status', { method: 'POST', body: { busy: false } });
        } else {
          await bridgeCall(`/turn/${turnId}/accepted`, {
            method: 'POST',
            body: { ...binding, text: promptText },
          });
          const holdMatch = promptText.match(/\[bridge-hold:([A-Za-z0-9_-]+)(?::(\d+))?\]/);
          const bgMatch = promptText.match(/\[spawn-bg:([A-Za-z0-9_-]+)\]/);
          const streamToolMatch = promptText.match(/\[bridge-stream-tool:([A-Za-z0-9_-]+)\]/);
          const selfStartMatch = promptText.match(/\[bridge-self-start:([A-Za-z0-9_-]+)\]/);
          const selfRestartMatch = promptText.match(/\[self-restart:([A-Za-z0-9_-]+)(?::(now))?\]/);
          if (selfRestartMatch) {
            const target = selfRestartMatch[1];
            const isNow = selfRestartMatch[2] === 'now';
            const cli = process.env.NEXUS_CLI || 'nexus';
            const args = ['restart', target];
            if (isNow) args.push('--now');
            args.push('--json');
            const res = spawnSync(cli, args, {
              encoding: 'utf8',
              timeout: 15_000,
              env: process.env,
            });
            record('self_restart_called', {
              target,
              now: isNow,
              status: res.status ?? 1,
              stdout: (res.stdout || '').trim().slice(0, 400),
              stderr: (res.stderr || '').trim().slice(0, 300),
              pid: process.pid,
            });
            await bridgeCall('/event', {
              method: 'POST',
              body: { kind: 'text', data: { itemId: `item_${turn.id}`, text: `self-restart-ack:${target}:${res.status ?? 1}` } },
            });
            await bridgeCall('/event', { method: 'POST', body: { kind: 'turn_end', data: {} } });
            await bridgeCall('/status', { method: 'POST', body: { busy: false } });
            await bridgeCall(`/turn/${turnId}/complete`, { method: 'POST', body: {} });
          } else if (bgMatch) {
            const tag = bgMatch[1];
            const bg = spawn('sleep', ['120'], {
              env: { ...process.env, NEXUS_BG_TAG: tag },
              stdio: 'ignore',
            });
            bg.unref();
            record('bg_spawned', { tag, childPid: bg.pid, pid: process.pid, sessionId });
            await bridgeCall('/event', {
              method: 'POST',
              body: { kind: 'text', data: { itemId: `item_${turn.id}`, text: `bg-ready:${tag}` } },
            });
            await bridgeCall('/event', { method: 'POST', body: { kind: 'turn_end', data: {} } });
            await bridgeCall('/status', { method: 'POST', body: { busy: false } });
            await bridgeCall(`/turn/${turnId}/complete`, { method: 'POST', body: {} });
          } else if (holdMatch) {
            const tok = holdMatch[1];
            const holdMs = Math.max(200, Number(holdMatch[2] || '30000'));
            const state = { turnId: turn.id, timers: [], settled: false };
            activeBridgeTurn = state;
            await bridgeCall('/event', {
              method: 'POST',
              body: { kind: 'text', data: { itemId: `item_${turn.id}`, text: `hold-start:${tok} ` } },
            });
            await new Promise((resolve) => {
              state.resolve = resolve;
              const t = setTimeout(async () => {
                if (state.settled) return resolve();
                state.settled = true;
                if (activeBridgeTurn === state) activeBridgeTurn = null;
                await bridgeCall('/event', {
                  method: 'POST',
                  body: { kind: 'text', data: { itemId: `item_${turn.id}`, text: `hold-done:${tok}` } },
                });
                await bridgeCall('/event', { method: 'POST', body: { kind: 'turn_end', data: {} } });
                await bridgeCall('/status', { method: 'POST', body: { busy: false } });
                await bridgeCall(`/turn/${turnId}/complete`, { method: 'POST', body: {} });
                resolve();
              }, holdMs);
              state.timers.push(t);
            });
          } else if (streamToolMatch) {
            const tok = streamToolMatch[1];
            const itemId = `item_${turn.id}`;
            await bridgeCall('/event', {
              method: 'POST',
              body: { kind: 'text', data: { itemId, text: `live-chunk-a:${tok} ` } },
            });
            await new Promise((r) => setTimeout(r, 80));
            await bridgeCall('/event', {
              method: 'POST',
              body: { kind: 'text', data: { itemId, text: `live-chunk-b:${tok} answer:${tok}` } },
            });
            await bridgeCall('/event', { method: 'POST', body: { kind: 'turn_end', data: {} } });
            await bridgeCall('/status', { method: 'POST', body: { busy: false } });
            await bridgeCall(`/turn/${turnId}/complete`, { method: 'POST', body: {} });
          } else if (selfStartMatch) {
            const tok = selfStartMatch[1];
            await bridgeCall('/event', {
              method: 'POST',
              body: { kind: 'text', data: { itemId: `item_${turn.id}`, text: `self-trigger-ack:${tok}` } },
            });
            await bridgeCall('/event', { method: 'POST', body: { kind: 'turn_end', data: {} } });
            await bridgeCall('/status', { method: 'POST', body: { busy: false } });
            await bridgeCall(`/turn/${turnId}/complete`, { method: 'POST', body: {} });
            setTimeout(async () => {
              record('self_started', { sessionId, token: tok });
              const selfId = `item_self_${tok}`;
              for (const part of [`self-piece-1:${tok} `, `self-piece-2:${tok} `, `self-piece-3:${tok} `, `self-answer:${tok}`]) {
                await bridgeCall('/event', { method: 'POST', body: { kind: 'text', data: { itemId: selfId, text: part } } });
              }
              await bridgeCall('/event', { method: 'POST', body: { kind: 'turn_end', data: {} } });
            }, 250);
          } else {
            await bridgeCall('/event', {
              method: 'POST',
              body: {
                kind: 'text',
                data: { itemId: `item_${turn.id}`, text: reply },
              },
            });
            await bridgeCall('/event', {
              method: 'POST',
              body: { kind: 'turn_end', data: {} },
            });
            await bridgeCall('/status', { method: 'POST', body: { busy: false } });
            await bridgeCall(`/turn/${turnId}/complete`, { method: 'POST', body: {} });
          }
        }
      } catch {
        if (!stopped) await new Promise((r) => setTimeout(r, 300));
      }
    }
  }

  const server = http.createServer(async (req, res) => {
    const url = req.url || '/';
    if (req.method === 'POST' && /^\/session\/[^/]+\/(message|prompt_async)/.test(url)) {
      const body = await readJsonBody(req);
      const parts = Array.isArray(body?.parts) ? body.parts : [];
      const promptText = parts
        .filter((p) => p && typeof p.text === 'string')
        .map((p) => p.text)
        .join('');
      const parentId = body?.messageID || `msg_${crypto.randomBytes(6).toString('hex')}`;
      const { reply, payload } = makeNativeMessageResponse(parentId, promptText);
      record('http_prompt', { sessionId, url, text: promptText.slice(0, 200), reply });
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify(payload));
      return;
    }
    res.writeHead(200, { 'content-type': 'application/json' });
    if (url.startsWith('/session')) {
      res.end(JSON.stringify([{ id: sessionId }]));
    } else {
      res.end(JSON.stringify({ ok: true }));
    }
  });

  server.listen(port, '127.0.0.1', async () => {
    record('serve_listen', { port, sessionId });
    if (loadDelayMs > 0) {
      await new Promise((r) => setTimeout(r, loadDelayMs));
    }
    if (bridgeUrl && bridgeToken) {
      await bridgeCall('/status', { method: 'POST', body: { busy: false } }).catch(() => {});
      void runBridgeTurnLoop();
      void runBridgeInterruptLoop();
    }
    process.stderr.write(`[nexus-opencode-session] ${sessionId}\n`);
  });

  const shutdown = () => {
    stopped = true;
    server.close();
    record('serve_stop', { sessionId });
    process.exit(0);
  };
  process.on('SIGTERM', shutdown);
  process.on('SIGINT', shutdown);
} else {
  // `opencode attach ...` or default headed viewer
  record('attach_start', { argv: args });
  process.stdout.write(`[standin-opencode-headed pid=${process.pid}] attached\r\n> `);
  let lineBuf = '';
  const timer = setInterval(() => {}, 30_000);
  const shutdown = () => {
    clearInterval(timer);
    record('attach_stop');
    process.exit(0);
  };
  process.on('SIGTERM', shutdown);
  process.on('SIGINT', shutdown);
  process.on('SIGHUP', shutdown);
  process.stdin.resume();
  process.stdin.on('data', (chunk) => {
    const cleaned = chunk
      .toString('utf8')
      .replace(/\x1b\[200~/g, '')
      .replace(/\x1b\[201~/g, '')
      .replace(/\x1b\[[0-9;?]*[ -/]*[@-~]/g, '');
    for (const ch of cleaned) {
      if (ch === '\r' || ch === '\n') {
        const text = lineBuf.trim();
        lineBuf = '';
        if (text) {
          const reply = `standin-opencode-viewer-ack:${text.slice(0, 120)}`;
          record('attach_prompt', { text: text.slice(0, 200), reply });
          process.stdout.write(`\r\n${reply}\r\n> `);
        }
      } else if (ch >= ' ' || ch === '\t') {
        lineBuf += ch;
      }
    }
  });
}
