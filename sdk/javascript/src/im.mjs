/**
 * 4-function IM adapter SDK helper speaking Nexus Gateway transport protocol v2
 * (newline-delimited JSON over stdin/stdout, 64 KiB max frame).
 *
 * Developers implement up to four handlers:
 *   - connect(ctx): authenticate and start inbound delivery (call ctx.emitMessage(...))
 *   - send(delivery, ctx): deliver an outbound Nexus message; return receipt/retry/uncertain/reject
 *   - rooms(ctx): list rooms on the external IM service
 *   - members(room, ctx): list members of a room
 *   - ensureRoom(threadName, ctx): optional room creation for mirrored threads
 *
 * Credentials arrive only in-memory via init.credentials (from operator env/0600 file);
 * they are never logged, persisted, or exposed in error messages.
 */
import { createInterface } from 'node:readline';

export const TRANSPORT_PROTOCOL_VERSION = 2;
export const TRANSPORT_MAX_FRAME_BYTES = 64 * 1024;

export function receipt(externalMessageId) {
  if (typeof externalMessageId !== 'string' || !externalMessageId.trim()) {
    throw new TypeError('externalMessageId must be a non-empty string');
  }
  return Object.freeze({ kind: 'receipt', externalMessageId: externalMessageId.trim() });
}

export function retry(reason, retryAfterMs) {
  if (typeof reason !== 'string' || !reason.trim()) {
    throw new TypeError('reason must be a non-empty string');
  }
  const out = { kind: 'retry', reason: reason.trim() };
  if (retryAfterMs !== undefined) {
    if (typeof retryAfterMs !== 'number' || !Number.isFinite(retryAfterMs) || retryAfterMs < 0) {
      throw new TypeError('retryAfterMs must be a non-negative finite number');
    }
    out.retryAfterMs = Math.trunc(retryAfterMs);
  }
  return Object.freeze(out);
}

export function uncertain(reason) {
  if (typeof reason !== 'string' || !reason.trim()) {
    throw new TypeError('reason must be a non-empty string');
  }
  return Object.freeze({ kind: 'uncertain', reason: reason.trim() });
}

export function reject(reason) {
  if (typeof reason !== 'string' || !reason.trim()) {
    throw new TypeError('reason must be a non-empty string');
  }
  return Object.freeze({ kind: 'reject', reason: reason.trim() });
}

function normalizeDeliverResult(result) {
  if (typeof result === 'string' && result.trim()) {
    return { kind: 'receipt', externalMessageId: result.trim() };
  }
  if (!result || typeof result !== 'object') {
    return { kind: 'uncertain', reason: 'invalid_adapter_result' };
  }
  if (result.kind === 'receipt' && typeof result.externalMessageId === 'string' && result.externalMessageId.trim()) {
    return { kind: 'receipt', externalMessageId: result.externalMessageId.trim() };
  }
  if (result.kind === 'retry' && typeof result.reason === 'string' && result.reason.trim()) {
    return result;
  }
  if (result.kind === 'uncertain' && typeof result.reason === 'string' && result.reason.trim()) {
    return result;
  }
  if (result.kind === 'reject' && typeof result.reason === 'string' && result.reason.trim()) {
    return result;
  }
  return { kind: 'uncertain', reason: 'invalid_adapter_result' };
}

function isPlainObject(v) {
  return Boolean(v) && typeof v === 'object' && !Array.isArray(v);
}

export class ImAdapter {
  #handlers;
  #input;
  #output;
  #initialized = false;
  #stopped = false;
  #ctx = null;
  #disconnect = null;

  constructor(handlers = {}, io = {}) {
    if (!isPlainObject(handlers)) {
      throw new TypeError('ImAdapter handlers must be an object');
    }
    for (const key of ['connect', 'send', 'rooms', 'members', 'ensureRoom']) {
      if (handlers[key] !== undefined && typeof handlers[key] !== 'function') {
        throw new TypeError(`ImAdapter.${key} must be a function`);
      }
    }
    this.#handlers = { ...handlers };
    this.#input = io.input ?? process.stdin;
    this.#output = io.output ?? process.stdout;
  }

  #writeFrame(frame) {
    if (this.#stopped) return;
    const line = `${JSON.stringify(frame)}\n`;
    if (Buffer.byteLength(line, 'utf8') > TRANSPORT_MAX_FRAME_BYTES) {
      throw new RangeError(`transport frame exceeds ${TRANSPORT_MAX_FRAME_BYTES} bytes`);
    }
    this.#output.write(line);
  }

  #buildContext(initFrame) {
    const credentials = Object.freeze({
      ...(isPlainObject(initFrame.credentials) ? initFrame.credentials : {}),
    });
    const config = Object.freeze({
      ...(isPlainObject(initFrame.config) ? initFrame.config : {}),
    });
    const account = initFrame.account ? Object.freeze({ ...initFrame.account }) : null;
    const since = Number.isFinite(Number(initFrame.since)) ? Number(initFrame.since) : 0;

    return Object.freeze({
      account,
      config,
      credentials,
      since,
      generation: initFrame.generation,
      setHealth: (state, opts = {}) => {
        const frame = { t: 'transport/health', state };
        if (opts.reason) frame.reason = String(opts.reason);
        if (opts.self) frame.self = opts.self;
        this.#writeFrame(frame);
      },
      emitMessage: (msg) => {
        if (!isPlainObject(msg)) throw new TypeError('message must be an object');
        if (typeof msg.ingressId !== 'string' || !msg.ingressId) throw new TypeError('ingressId is required');
        if (!isPlainObject(msg.external) || typeof msg.external.userId !== 'string' || !msg.external.userId) {
          throw new TypeError('external.userId is required');
        }
        if (typeof msg.chatId !== 'string' || !msg.chatId) throw new TypeError('chatId is required');
        if (typeof msg.text !== 'string') throw new TypeError('text must be a string');
        const frame = {
          t: 'transport/ingress',
          ingressId: msg.ingressId,
          external: {
            userId: msg.external.userId,
            ...(msg.external.displayName ? { displayName: String(msg.external.displayName) } : {}),
          },
          chatId: msg.chatId,
          text: msg.text,
          ...(msg.roomKind ? { roomKind: msg.roomKind } : {}),
          ...(msg.threadRef ? { threadRef: String(msg.threadRef) } : {}),
          ...(msg.sentAt !== undefined ? { sentAt: Number(msg.sentAt) } : {}),
          ...(msg.mentionsSelf !== undefined ? { mentionsSelf: Boolean(msg.mentionsSelf) } : {}),
        };
        this.#writeFrame(frame);
      },
      log: (level, message) => {
        this.#writeFrame({ t: 'transport/log', level: String(level), message: String(message) });
      },
    });
  }

  async #handleFrame(frame) {
    if (!isPlainObject(frame) || typeof frame.t !== 'string') return;
    if (frame.t === 'transport/init') {
      if (this.#initialized) return;
      this.#initialized = true;
      this.#ctx = this.#buildContext(frame);
      this.#ctx.setHealth('connecting');
      if (this.#handlers.connect) {
        try {
          const res = await this.#handlers.connect(this.#ctx);
          if (typeof res === 'function') this.#disconnect = res;
          else if (res && typeof res === 'object' && typeof res.close === 'function') {
            this.#disconnect = () => res.close();
          }
          if (!this.#stopped) {
            const selfInfo = res && typeof res === 'object' && res.self ? res.self : undefined;
            this.#ctx.setHealth('ready', selfInfo ? { self: selfInfo } : {});
          }
        } catch (err) {
          const reason = err && typeof err.code === 'string' ? err.code : 'connect_failed';
          this.#ctx.setHealth('degraded', { reason });
        }
      } else {
        this.#ctx.setHealth('ready');
      }
      return;
    }

    if (!this.#initialized || !this.#ctx) return;

    if (frame.t === 'transport/ping') {
      return;
    }

    if (frame.t === 'transport/shutdown') {
      await this.stop();
      return;
    }

    if (frame.t === 'transport/deliver') {
      const obligationId = String(frame.obligationId ?? '');
      if (!this.#handlers.send) {
        this.#writeFrame({ t: 'transport/reject', obligationId, reason: 'send_not_implemented' });
        return;
      }
      try {
        const rawResult = await this.#handlers.send(
          Object.freeze({
            obligationId,
            externalChatId: String(frame.externalChatId ?? ''),
            lane: frame.lane,
            text: String(frame.text ?? ''),
            idempotencyKey: frame.idempotencyKey,
            as: frame.as,
            threadRef: frame.threadRef,
          }),
          this.#ctx,
        );
        const norm = normalizeDeliverResult(rawResult);
        if (norm.kind === 'receipt') {
          this.#writeFrame({ t: 'transport/receipt', obligationId, externalMessageId: norm.externalMessageId });
        } else if (norm.kind === 'retry') {
          this.#writeFrame({
            t: 'transport/retry',
            obligationId,
            reason: norm.reason,
            ...(norm.retryAfterMs !== undefined ? { retryAfterMs: norm.retryAfterMs } : {}),
          });
        } else if (norm.kind === 'reject') {
          this.#writeFrame({ t: 'transport/reject', obligationId, reason: norm.reason });
        } else {
          this.#writeFrame({ t: 'transport/uncertain', obligationId, reason: norm.reason });
        }
      } catch {
        // An uncaught throw during send may have happened after the external API accepted it;
        // report uncertain so Gateway never silently duplicates an IM message.
        this.#writeFrame({ t: 'transport/uncertain', obligationId, reason: 'send_threw' });
      }
      return;
    }

    if (frame.t === 'transport/query') {
      const id = String(frame.id ?? '');
      try {
        if (frame.op === 'rooms') {
          if (!this.#handlers.rooms) {
            this.#writeFrame({ t: 'transport/result', id, ok: false, error: 'rooms_not_implemented' });
            return;
          }
          const rows = await this.#handlers.rooms(this.#ctx);
          this.#writeFrame({ t: 'transport/result', id, ok: true, rows: Array.isArray(rows) ? rows : [] });
          return;
        }
        if (frame.op === 'members') {
          if (!this.#handlers.members) {
            this.#writeFrame({ t: 'transport/result', id, ok: false, error: 'members_not_implemented' });
            return;
          }
          const rows = await this.#handlers.members(String(frame.room ?? ''), this.#ctx);
          this.#writeFrame({ t: 'transport/result', id, ok: true, rows: Array.isArray(rows) ? rows : [] });
          return;
        }
        if (frame.op === 'ensureRoom') {
          if (!this.#handlers.ensureRoom) {
            this.#writeFrame({ t: 'transport/result', id, ok: false, error: 'ensure_room_not_implemented' });
            return;
          }
          const roomId = await this.#handlers.ensureRoom(String(frame.threadName ?? ''), this.#ctx);
          this.#writeFrame({ t: 'transport/result', id, ok: true, roomId: String(roomId) });
          return;
        }
        this.#writeFrame({ t: 'transport/result', id, ok: false, error: 'unsupported_query' });
      } catch {
        this.#writeFrame({ t: 'transport/result', id, ok: false, error: 'query_failed' });
      }
    }
  }

  async run() {
    this.#writeFrame({ t: 'transport/hello', protocolVersion: TRANSPORT_PROTOCOL_VERSION });
    const rl = createInterface({ input: this.#input, crlfDelay: Infinity });
    try {
      for await (const line of rl) {
        if (this.#stopped) break;
        const trimmed = line.trim();
        if (!trimmed) continue;
        let frame;
        try {
          frame = JSON.parse(trimmed);
        } catch {
          continue;
        }
        await this.#handleFrame(frame);
      }
    } finally {
      rl.close();
      await this.stop();
    }
  }

  async stop() {
    if (this.#stopped) return;
    const disconnect = this.#disconnect;
    this.#disconnect = null;
    if (disconnect) {
      try {
        await disconnect();
      } catch {
        // Best-effort cleanup on shutdown.
      }
    }
    try {
      this.#writeFrame({ t: 'transport/health', state: 'stopped' });
    } catch {
      // Output may already be closed.
    }
    this.#stopped = true;
  }
}

export function createImAdapter(handlers, io) {
  return new ImAdapter(handlers, io);
}
