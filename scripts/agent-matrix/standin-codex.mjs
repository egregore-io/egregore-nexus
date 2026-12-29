#!/usr/bin/env node
// Minimal Codex stand-in supporting:
// - `codex --version`
// - `codex app-server ... --listen unix://<sock>` (RFC 6455 WebSocket over UDS, JSON-RPC 2.0)
// - `codex --remote unix://<sock>` / interactive headed viewer in PTY
// Zero network, zero real logins.

import { spawn } from 'node:child_process';
import crypto from 'node:crypto';
import fs from 'node:fs';
import net from 'node:net';
import path from 'node:path';

const args = process.argv.slice(2);
const journalPath = process.env.STANDIN_JOURNAL || '';
const loadDelayMs = Number(process.env.STANDIN_LOAD_DELAY_MS || '0');

if (args.includes('--version') || args.includes('-V') || args.includes('-v')) {
  process.stdout.write('codex-cli 0.174.0\n');
  process.exit(0);
}

if (args.includes('--help') || args.includes('-h')) {
  process.stdout.write('Usage: codex [app-server|--remote <url>] [options]\n');
  process.exit(0);
}

if (args[0] === 'login') {
  process.stdout.write('Logged in as standin@example.invalid\n');
  process.exit(0);
}

function record(event, detail = {}) {
  if (!journalPath) return;
  try {
    fs.appendFileSync(
      journalPath,
      JSON.stringify({
        ts: Date.now(),
        harness: 'codex',
        mode: 'headed',
        pid: process.pid,
        event,
        home: process.env.HOME || '',
        codexHome: process.env.CODEX_HOME || '',
        nexusSessionId: process.env.NEXUS_SESSION_ID || '',
        nexusName: process.env.NEXUS_NAME || '',
        ...detail,
      }) + '\n',
    );
  } catch {}
}

function sleep(ms) {
  return ms > 0 ? new Promise((r) => setTimeout(r, ms)) : Promise.resolve();
}

// --- Minimal RFC 6455 server framing over a raw net.Socket ---
function wsEncodeFrame(opcode, payloadBuf) {
  const len = payloadBuf.length;
  let header;
  if (len < 126) {
    header = Buffer.alloc(2);
    header[0] = 0x80 | (opcode & 0x0f);
    header[1] = len;
  } else if (len < 65536) {
    header = Buffer.alloc(4);
    header[0] = 0x80 | (opcode & 0x0f);
    header[1] = 126;
    header.writeUInt16BE(len, 2);
  } else {
    header = Buffer.alloc(10);
    header[0] = 0x80 | (opcode & 0x0f);
    header[1] = 127;
    header.writeBigUInt64BE(BigInt(len), 2);
  }
  return Buffer.concat([header, payloadBuf]);
}

function wsSendText(sock, text) {
  if (sock.destroyed || !sock.writable) return;
  sock.write(wsEncodeFrame(0x1, Buffer.from(text, 'utf8')));
}

function wsDecodeFrames(buf) {
  const frames = [];
  let offset = 0;
  while (offset + 2 <= buf.length) {
    const b0 = buf[offset];
    const b1 = buf[offset + 1];
    const opcode = b0 & 0x0f;
    const masked = (b1 & 0x80) !== 0;
    let payloadLen = b1 & 0x7f;
    let pos = offset + 2;
    if (payloadLen === 126) {
      if (pos + 2 > buf.length) break;
      payloadLen = buf.readUInt16BE(pos);
      pos += 2;
    } else if (payloadLen === 127) {
      if (pos + 8 > buf.length) break;
      payloadLen = Number(buf.readBigUInt64BE(pos));
      pos += 8;
    }
    const maskLen = masked ? 4 : 0;
    if (pos + maskLen + payloadLen > buf.length) break;
    const mask = masked ? buf.subarray(pos, pos + 4) : null;
    pos += maskLen;
    const payload = Buffer.from(buf.subarray(pos, pos + payloadLen));
    if (mask) {
      for (let i = 0; i < payload.length; i++) payload[i] ^= mask[i & 3];
    }
    frames.push({ opcode, payload });
    offset = pos + payloadLen;
  }
  return { frames, remaining: buf.subarray(offset) };
}

function runAppServer() {
  let listenUri = '';
  for (let i = 0; i < args.length; i++) {
    if (args[i] === '--listen' && args[i + 1]) listenUri = args[i + 1];
    else if (args[i].startsWith('--listen=')) listenUri = args[i].slice('--listen='.length);
  }
  if (!listenUri.startsWith('unix://')) {
    process.stderr.write(`codex app-server stand-in requires --listen unix://<path>, got ${listenUri}\n`);
    process.exit(2);
  }
  const sockPath = listenUri.slice('unix://'.length);
  fs.mkdirSync(path.dirname(sockPath), { recursive: true });
  try {
    fs.unlinkSync(sockPath);
  } catch {}

  const threads = new Map();
  const activeTurns = new Map();
  const subscribers = new Set();

  function broadcast(threadId, method, params) {
    const frame = JSON.stringify({ jsonrpc: '2.0', method, params });
    for (const sub of subscribers) {
      if (sub.threads.has(threadId)) wsSendText(sub.sock, frame);
    }
  }

  function ensureRollout(threadId) {
    const codexHome = process.env.CODEX_HOME || path.join(process.env.HOME || '/work', '.codex');
    const sessDir = path.join(codexHome, 'sessions');
    fs.mkdirSync(sessDir, { recursive: true });
    const rolloutPath = path.join(sessDir, `rollout-${threadId}.jsonl`);
    if (!fs.existsSync(rolloutPath)) {
      fs.writeFileSync(
        rolloutPath,
        JSON.stringify({
          timestamp: new Date().toISOString(),
          type: 'session_meta',
          payload: { id: threadId, cwd: process.cwd(), model_provider: 'standin' },
        }) + '\n',
      );
    }
    return rolloutPath;
  }

  const server = net.createServer((sock) => {
    let upgraded = false;
    let buf = Buffer.alloc(0);
    const sub = { sock, threads: new Set() };
    subscribers.add(sub);

    sock.on('close', () => subscribers.delete(sub));
    sock.on('error', () => subscribers.delete(sub));

    sock.on('data', async (chunk) => {
      buf = Buffer.concat([buf, chunk]);
      if (!upgraded) {
        const hdrEnd = buf.indexOf('\r\n\r\n');
        if (hdrEnd === -1) return;
        const headers = buf.subarray(0, hdrEnd).toString('utf8');
        buf = buf.subarray(hdrEnd + 4);
        const keyMatch = headers.match(/Sec-WebSocket-Key:\s*([^\r\n]+)/i);
        if (!keyMatch) {
          sock.end('HTTP/1.1 400 Bad Request\r\n\r\n');
          return;
        }
        const accept = crypto
          .createHash('sha1')
          .update(keyMatch[1].trim() + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11')
          .digest('base64');
        sock.write(
          'HTTP/1.1 101 Switching Protocols\r\n' +
            'Upgrade: websocket\r\n' +
            'Connection: Upgrade\r\n' +
            `Sec-WebSocket-Accept: ${accept}\r\n\r\n`,
        );
        upgraded = true;
      }

      const { frames, remaining } = wsDecodeFrames(buf);
      buf = remaining;
      for (const frame of frames) {
        if (frame.opcode === 0x8) {
          sock.end();
          return;
        }
        if (frame.opcode === 0x9) {
          sock.write(wsEncodeFrame(0xA, frame.payload));
          continue;
        }
        if (frame.opcode !== 0x1) continue;

        let msg;
        try {
          msg = JSON.parse(frame.payload.toString('utf8'));
        } catch {
          continue;
        }
        const { id, method, params } = msg;
        if (method) record('app_server_rpc', { method });
        if (id === undefined || id === null) continue;

        const respond = (result) => wsSendText(sock, JSON.stringify({ jsonrpc: '2.0', id, result }));
        const respondError = (code, message) =>
          wsSendText(sock, JSON.stringify({ jsonrpc: '2.0', id, error: { code, message } }));

        if (method === 'initialize') {
          respond({ userAgent: 'codex-standin/0.174.0' });
        } else if (method === 'model/list') {
          respond({
            data: [
              { id: 'standin-codex', displayName: 'Stand-in Codex', isDefault: true, model: 'standin-codex' },
            ],
          });
        } else if (method === 'thread/start') {
          await sleep(loadDelayMs);
          const tid = `thr_${crypto.randomBytes(6).toString('hex')}`;
          const rollout = ensureRollout(tid);
          const threadObj = {
            id: tid,
            ephemeral: false,
            preview: '',
            modelProvider: 'standin',
            createdAt: Math.floor(Date.now() / 1000),
            path: rollout,
            cwd: params?.cwd || process.cwd(),
            turns: [],
          };
          threads.set(tid, threadObj);
          sub.threads.add(tid);
          respond({ thread: threadObj, model: 'standin-codex', modelProvider: 'standin' });
          broadcast(tid, 'thread/started', { thread: threadObj });
        } else if (method === 'thread/resume') {
          await sleep(loadDelayMs);
          const tid = params?.threadId || `thr_${crypto.randomBytes(6).toString('hex')}`;
          const rollout = ensureRollout(tid);
          const threadObj = threads.get(tid) || {
            id: tid,
            ephemeral: false,
            preview: '',
            modelProvider: 'standin',
            createdAt: Math.floor(Date.now() / 1000),
            path: rollout,
            cwd: params?.cwd || process.cwd(),
            turns: [],
          };
          threads.set(tid, threadObj);
          sub.threads.add(tid);
          respond({ thread: threadObj, model: 'standin-codex', modelProvider: 'standin' });
        } else if (method === 'thread/loaded/list') {
          respond({ data: Array.from(threads.keys()) });
        } else if (method === 'thread/read') {
          const tid = params?.threadId;
          respond({ thread: threads.get(tid) || { id: tid, turns: [] } });
        } else if (method === 'turn/interrupt') {
          const tid = params?.threadId || '';
          const reqTurnId = params?.turnId || '';
          const active = activeTurns.get(tid);
          if (!active || active.settled || (reqTurnId && active.turnId !== reqTurnId)) {
            record('interrupt_refused', { threadId: tid, turnId: reqTurnId, activeTurnId: active?.turnId || '' });
            respondError(-32000, 'no matching active turn to interrupt');
          } else {
            active.settled = true;
            for (const t of active.timers) clearTimeout(t);
            activeTurns.delete(tid);
            record('interrupted', { threadId: tid, turnId: active.turnId });
            respond({});
            setTimeout(() => {
              if (active.openCmd) {
                broadcast(tid, 'item/completed', {
                  threadId: tid,
                  turnId: active.turnId,
                  item: {
                    id: active.openCmd.id,
                    type: 'commandExecution',
                    command: active.openCmd.command,
                    cwd: process.cwd(),
                    status: 'failed',
                    aggregatedOutput: active.openCmd.partialOutput || '',
                  },
                });
              }
              broadcast(tid, 'turn/completed', {
                threadId: tid,
                turnId: active.turnId,
                turn: { id: active.turnId, status: 'interrupted' },
              });
            }, 30);
          }
        } else if (method === 'turn/steer') {
          const tid = params?.threadId || '';
          const active = activeTurns.get(tid);
          const inputContent = Array.isArray(params?.input) ? params.input : [];
          const inputText = inputContent
            .filter((item) => item && typeof item.text === 'string')
            .map((item) => item.text)
            .join('\n')
            .trim();
          const rolloutPath = ensureRollout(tid);
          const turnId = active?.turnId || `turn_steer_${crypto.randomBytes(4).toString('hex')}`;
          record('steered', { threadId: tid, turnId, text: inputText.slice(0, 200) });
          try {
            fs.appendFileSync(
              rolloutPath,
              JSON.stringify({
                timestamp: new Date().toISOString(),
                type: 'event_msg',
                payload: { type: 'user_message', thread_id: tid, turn_id: turnId, message: inputText },
              }) + '\n',
            );
          } catch {}
          respond({});
          broadcast(tid, 'item/completed', {
            threadId: tid,
            turnId,
            item: { id: `steer_user_${crypto.randomBytes(4).toString('hex')}`, type: 'userMessage', content: inputContent },
          });
          const steerTokMatch = inputText.match(/\[bridge-stream-tool:([A-Za-z0-9_-]+)\]/);
          if (steerTokMatch && active && !active.settled) {
            const sTok = steerTokMatch[1];
            const steerItemId = `item_steer_${sTok}`;
            const t = setTimeout(() => {
              if (active.settled) return;
              const steerReply = `live-chunk-a:${sTok} live-chunk-b:${sTok} answer:${sTok}`;
              broadcast(tid, 'item/agentMessage/delta', { threadId: tid, turnId, itemId: steerItemId, delta: steerReply });
              broadcast(tid, 'item/completed', {
                threadId: tid,
                turnId,
                item: { id: steerItemId, type: 'agentMessage', text: steerReply },
              });
            }, 80);
            active.timers.push(t);
          }
        } else if (method === 'turn/start') {
          const tid = params?.threadId;
          if (tid) sub.threads.add(tid);
          const turnId = `turn_${crypto.randomBytes(4).toString('hex')}`;
          const inputContent = Array.isArray(params?.input) ? params.input : [];
          const inputText = inputContent
            .filter((item) => item && typeof item.text === 'string')
            .map((item) => item.text)
            .join('\n')
            .trim();
          const reply = `standin-codex-ack:${inputText.slice(0, 120)}`;
          record('prompt', { threadId: tid, turnId, text: inputText.slice(0, 200), reply });

          const rolloutPath = ensureRollout(tid);
          const threadObj = threads.get(tid);
          if (threadObj) {
            threadObj.turns = threadObj.turns || [];
            threadObj.turns.push({
              id: turnId,
              status: 'completed',
              items: [
                { id: `user_${turnId}`, type: 'userMessage', content: inputContent },
                { id: `item_${turnId}`, type: 'agentMessage', text: reply },
              ],
            });
          }

          const turnState = { turnId, timers: [], settled: false };
          if (tid) activeTurns.set(tid, turnState);
          const schedule = (delayMs, fn) => {
            const t = setTimeout(() => {
              if (turnState.settled) return;
              fn();
            }, delayMs);
            turnState.timers.push(t);
          };
          const emitUserStart = () => {
            try {
              fs.appendFileSync(
                rolloutPath,
                JSON.stringify({
                  timestamp: new Date().toISOString(),
                  type: 'event_msg',
                  payload: {
                    type: 'user_message',
                    thread_id: tid,
                    turn_id: turnId,
                    message: inputText,
                  },
                }) + '\n',
              );
            } catch {}
            broadcast(tid, 'turn/started', { threadId: tid, turn: { id: turnId } });
            broadcast(tid, 'item/completed', {
              threadId: tid,
              turnId,
              item: { id: `user_${turnId}`, type: 'userMessage', content: inputContent },
            });
          };
          const finishTurn = () => {
            turnState.settled = true;
            if (activeTurns.get(tid) === turnState) activeTurns.delete(tid);
            broadcast(tid, 'turn/completed', {
              threadId: tid,
              turnId,
              turn: { id: turnId, status: 'completed' },
            });
          };

          respond({ turn: { id: turnId } });

          const holdMatch = inputText.match(/\[bridge-hold:([A-Za-z0-9_-]+)(?::(\d+))?\]/);
          const bgMatch = inputText.match(/\[spawn-bg:([A-Za-z0-9_-]+)\]/);
          const streamToolMatch = inputText.match(/\[bridge-stream-tool:([A-Za-z0-9_-]+)\]/);
          const pacedMatch = inputText.match(/\[bridge-paced:(\d+):(\d+):([A-Za-z0-9_-]+)\]/);
          const selfStartMatch = inputText.match(/\[bridge-self-start:([A-Za-z0-9_-]+)\]/);

          if (bgMatch) {
            const tag = bgMatch[1];
            const bg = spawn('sleep', ['120'], {
              env: { ...process.env, NEXUS_BG_TAG: tag },
              stdio: 'ignore',
            });
            bg.unref();
            record('bg_spawned', { tag, childPid: bg.pid, pid: process.pid, threadId: tid });
            const itemId = `item_bg_${tag}`;
            schedule(20, () => {
              emitUserStart();
              broadcast(tid, 'item/agentMessage/delta', {
                threadId: tid,
                turnId,
                itemId,
                delta: `bg-ready:${tag}`,
              });
              broadcast(tid, 'item/completed', {
                threadId: tid,
                turnId,
                item: { id: itemId, type: 'agentMessage', text: `bg-ready:${tag}` },
              });
              finishTurn();
            });
          } else if (holdMatch) {
            const tok = holdMatch[1];
            const holdMs = Math.max(200, Number(holdMatch[2] || '30000'));
            const itemId = `item_hold_${tok}`;
            const cmdId = `cmd_hold_${tok}`;
            const command = `printf hold-start:${tok}; sleep 30`;
            // Mirror real Codex app-server: a shell hold turn starts directly with
            // `item/started` (`commandExecution`, `inProgress`) before any agentMessage delta.
            schedule(30, () => {
              emitUserStart();
              turnState.openCmd = { id: cmdId, command, partialOutput: `hold-start:${tok}\n` };
              broadcast(tid, 'item/started', {
                threadId: tid,
                turnId,
                item: {
                  id: cmdId,
                  type: 'commandExecution',
                  command,
                  cwd: process.cwd(),
                  status: 'inProgress',
                },
              });
            });
            schedule(holdMs, () => {
              turnState.openCmd = null;
              broadcast(tid, 'item/completed', {
                threadId: tid,
                turnId,
                item: {
                  id: cmdId,
                  type: 'commandExecution',
                  command,
                  cwd: process.cwd(),
                  status: 'completed',
                  aggregatedOutput: `hold-timeout:${tok}`,
                },
              });
              broadcast(tid, 'item/agentMessage/delta', {
                threadId: tid,
                turnId,
                itemId,
                delta: `hold-done:${tok}`,
              });
              broadcast(tid, 'item/completed', {
                threadId: tid,
                turnId,
                item: { id: itemId, type: 'agentMessage', text: `hold-done:${tok}` },
              });
              finishTurn();
            });
          } else if (streamToolMatch) {
            const tok = streamToolMatch[1];
            const itemId = `item_${tok}`;
            const cmdId = `cmd_${tok}`;
            schedule(30, () => {
              emitUserStart();
              broadcast(tid, 'item/agentMessage/delta', {
                threadId: tid,
                turnId,
                itemId,
                delta: `live-chunk-a:${tok} `,
              });
            });
            schedule(120, () => {
              broadcast(tid, 'item/started', {
                threadId: tid,
                turnId,
                item: { id: cmdId, type: 'commandExecution', command: 'cat notes.txt', status: 'inProgress' },
              });
            });
            schedule(220, () => {
              broadcast(tid, 'item/completed', {
                threadId: tid,
                turnId,
                item: {
                  id: cmdId,
                  type: 'commandExecution',
                  command: 'cat notes.txt',
                  status: 'completed',
                  aggregatedOutput: `tool-out:${tok}`,
                },
              });
            });
            schedule(320, () => {
              broadcast(tid, 'item/agentMessage/delta', {
                threadId: tid,
                turnId,
                itemId,
                delta: `live-chunk-b:${tok} answer:${tok}`,
              });
              broadcast(tid, 'item/completed', {
                threadId: tid,
                turnId,
                item: { id: itemId, type: 'agentMessage', text: `live-chunk-a:${tok} live-chunk-b:${tok} answer:${tok}` },
              });
              finishTurn();
            });
          } else if (pacedMatch) {
            const count = Math.min(20, Math.max(2, Number(pacedMatch[1])));
            const intervalMs = Math.min(2_000, Math.max(50, Number(pacedMatch[2])));
            const tok = pacedMatch[3];
            const itemId = `item_paced_${tok}`;
            schedule(30, () => emitUserStart());
            let offset = 70;
            const allParts = [];
            for (let i = 1; i <= count; i++) {
              const part = `piece-${i}:${tok} `;
              allParts.push(part);
              schedule(offset, () => {
                broadcast(tid, 'item/agentMessage/delta', { threadId: tid, turnId, itemId, delta: part });
              });
              offset += intervalMs;
            }
            schedule(offset, () => {
              allParts.push(`answer:${tok}`);
              broadcast(tid, 'item/agentMessage/delta', { threadId: tid, turnId, itemId, delta: `answer:${tok}` });
              broadcast(tid, 'item/completed', {
                threadId: tid,
                turnId,
                item: { id: itemId, type: 'agentMessage', text: allParts.join('') },
              });
              finishTurn();
            });
          } else if (selfStartMatch) {
            const tok = selfStartMatch[1];
            const itemId = `item_trig_${tok}`;
            schedule(30, () => {
              emitUserStart();
              broadcast(tid, 'item/agentMessage/delta', {
                threadId: tid,
                turnId,
                itemId,
                delta: `self-trigger-ack:${tok}`,
              });
              broadcast(tid, 'item/completed', {
                threadId: tid,
                turnId,
                item: { id: itemId, type: 'agentMessage', text: `self-trigger-ack:${tok}` },
              });
              finishTurn();
              setTimeout(() => {
                const selfTurnId = `turn_self_${crypto.randomBytes(4).toString('hex')}`;
                const selfItemId = `item_self_${tok}`;
                record('self_started', { threadId: tid, turnId: selfTurnId, token: tok });
                broadcast(tid, 'turn/started', { threadId: tid, turn: { id: selfTurnId } });
                const parts = [`self-piece-1:${tok} `, `self-piece-2:${tok} `, `self-piece-3:${tok} `, `self-answer:${tok}`];
                parts.forEach((p, idx) => {
                  setTimeout(() => {
                    broadcast(tid, 'item/agentMessage/delta', {
                      threadId: tid,
                      turnId: selfTurnId,
                      itemId: selfItemId,
                      delta: p,
                    });
                    if (idx === parts.length - 1) {
                      broadcast(tid, 'item/completed', {
                        threadId: tid,
                        turnId: selfTurnId,
                        item: { id: selfItemId, type: 'agentMessage', text: parts.join('') },
                      });
                      broadcast(tid, 'turn/completed', {
                        threadId: tid,
                        turnId: selfTurnId,
                        turn: { id: selfTurnId, status: 'completed' },
                      });
                    }
                  }, idx * 40);
                });
              }, 250);
            });
          } else {
            schedule(30, () => {
              emitUserStart();
              broadcast(tid, 'item/agentMessage/delta', {
                threadId: tid,
                turnId,
                itemId: `item_${turnId}`,
                delta: reply,
              });
              broadcast(tid, 'item/completed', {
                threadId: tid,
                turnId,
                item: { id: `item_${turnId}`, type: 'agentMessage', text: reply },
              });
            });
            schedule(380, () => finishTurn());
          }
        } else {
          respond({});
        }
      }
    });
  });

  server.listen(sockPath, () => {
    record('app_server_listen', { sockPath });
  });

  const shutdown = () => {
    server.close();
    try {
      fs.unlinkSync(sockPath);
    } catch {}
    process.exit(0);
  };
  process.on('SIGTERM', shutdown);
  process.on('SIGINT', shutdown);
}

function runViewer() {
  record('viewer_start', { argv: args });
  process.stdout.write(`[standin-codex-headed pid=${process.pid}] attached\r\n> `);
  let lineBuf = '';
  const timer = setInterval(() => {}, 30_000);
  const shutdown = () => {
    clearInterval(timer);
    record('viewer_stop');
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
          const reply = `standin-codex-viewer-ack:${text.slice(0, 120)}`;
          record('viewer_prompt', { text: text.slice(0, 200), reply });
          process.stdout.write(`\r\n${reply}\r\n> `);
        }
      } else if (ch >= ' ' || ch === '\t') {
        lineBuf += ch;
      }
    }
  });
}

if (args[0] === 'app-server') {
  runAppServer();
} else {
  runViewer();
}
