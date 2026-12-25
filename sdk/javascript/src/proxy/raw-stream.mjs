/**
 * Raw numbered stream consumer for pass-through proxy readers.
 *
 * Accepts the 5-kind NDJSON wire schema + `gap` marker:
 *  - `{ kind: "start", number, exchangeId, bindingId?, ts?, method?, path, query?, headers?, caller? }`
 *  - `{ kind: "request_piece", number, exchangeId, bindingId?, ts?, data }` (base64 or Uint8Array)
 *  - `{ kind: "response_head", number, exchangeId, bindingId?, ts?, status, headers? }`
 *  - `{ kind: "response_piece", number, exchangeId, bindingId?, ts?, data }` (base64 or Uint8Array)
 *  - `{ kind: "end", number, exchangeId, bindingId?, ts?, ok?, status?, reason? }`
 *  - `{ kind: "gap", oldestAvailable, requestedAfter }`
 *
 * Transparently streams `gzip`, `x-gzip`, `deflate`, `br`, and `zstd` for BOTH
 * requests and answers as pieces arrive. Unknown encodings are handed on unchanged.
 */

import { createHmac } from 'node:crypto';
import { existsSync } from 'node:fs';
import net from 'node:net';
import path from 'node:path';
import { headerValue } from '../formats/format.mjs';
import { createStreamDecoder } from '../shape/codec.mjs';

function toBytes(data) {
  if (data instanceof Uint8Array) return data;
  if (ArrayBuffer.isView(data)) return new Uint8Array(data.buffer, data.byteOffset, data.byteLength);
  if (typeof data === 'string') {
    try {
      return Buffer.from(data, 'base64');
    } catch {
      return Buffer.from(data, 'utf8');
    }
  }
  return new Uint8Array(0);
}

/**
 * Incremental NDJSON line parser (handles arbitrary chunk cuts, including UTF-8 splits).
 * Never throws; malformed lines are skipped safely.
 */
export function createNdjsonParser() {
  const decoder = new TextDecoder('utf-8', { fatal: false });
  let buf = '';

  function drain(out) {
    for (;;) {
      const nl = buf.indexOf('\n');
      if (nl === -1) break;
      let line = buf.slice(0, nl);
      buf = buf.slice(nl + 1);
      if (line.endsWith('\r')) line = line.slice(0, -1);
      const trimmed = line.trim();
      if (!trimmed) continue;
      try {
        out.push(JSON.parse(trimmed));
      } catch {
        // Ignore malformed NDJSON line; never throw.
      }
    }
  }

  return {
    push(chunk) {
      const out = [];
      if (chunk === null || chunk === undefined) return out;
      if (typeof chunk === 'string') {
        buf += chunk;
      } else if (chunk instanceof Uint8Array || ArrayBuffer.isView(chunk)) {
        const bytes = chunk instanceof Uint8Array
          ? chunk
          : new Uint8Array(chunk.buffer, chunk.byteOffset, chunk.byteLength);
        buf += decoder.decode(bytes, { stream: true });
      }
      drain(out);
      return out;
    },
    end() {
      const out = [];
      const tail = decoder.decode();
      if (tail) buf += tail;
      drain(out);
      const rem = buf.trim();
      buf = '';
      if (rem) {
        try {
          out.push(JSON.parse(rem));
        } catch {
          // Ignore trailing malformed line.
        }
      }
      return out;
    },
  };
}

/**
 * Attach a raw pass-through proxy stream consumer to a `Nexus` instance.
 * Tracks monotonic `lastNumber`, handles `start`/`request_piece`/`response_head`/`response_piece`/`end`/`gap`,
 * and decodes `gzip`/`deflate`/`br`/`zstd` for both requests and responses as pieces arrive.
 */
export function createRawStreamConsumer(nexus, options = {}) {
  const opts = options && typeof options === 'object' ? options : {};
  const resolveCaller = typeof opts.resolveCaller === 'function' ? opts.resolveCaller : undefined;
  const onGap = typeof opts.onGap === 'function' ? opts.onGap : undefined;
  const onStopForExchange = typeof opts.stop === 'function' ? opts.stop : undefined;

  const exchanges = new Map();
  let lastNumber = typeof opts.after === 'number' && Number.isFinite(opts.after) ? opts.after : 0;

  function bumpNumber(rec) {
    if (typeof rec.number === 'number' && Number.isFinite(rec.number) && rec.number > lastNumber) {
      lastNumber = rec.number;
    }
  }

  async function feedRecord(rec) {
    if (!rec || typeof rec !== 'object') return;
    if (rec.kind === 'gap') {
      if (onGap) {
        try {
          onGap({
            kind: 'gap',
            oldestAvailable: rec.oldestAvailable,
            requestedAfter: rec.requestedAfter,
          });
        } catch {
          // Never throw from gap callback.
        }
      }
      return;
    }

    bumpNumber(rec);
    const id = typeof rec.exchangeId === 'string' && rec.exchangeId ? rec.exchangeId : 'default';
    const num = typeof rec.number === 'number' && Number.isFinite(rec.number) ? rec.number : 0;

    switch (rec.kind) {
      case 'start': {
        let caller = rec.caller;
        if (!caller && resolveCaller) {
          try {
            caller = resolveCaller({
              exchangeId: id,
              bindingId: rec.bindingId,
              path: rec.path,
              headers: rec.headers,
            });
          } catch {
            caller = undefined;
          }
        }
        const path = typeof rec.path === 'string' ? rec.path : '';
        const handle = nexus.exchange({
          path,
          caller,
          stop: onStopForExchange ? (refusal) => onStopForExchange(id, refusal) : undefined,
        });
        const reqEnc = headerValue(rec.headers, 'content-encoding') ?? '';
        const reqParts = [];
        const reqDecoder = createStreamDecoder(reqEnc, (decoded) => {
          if (decoded.byteLength > 0) reqParts.push(decoded);
        });
        exchanges.set(id, {
          handle,
          reqDecoder,
          reqParts,
          respDecoder: createStreamDecoder('', (decoded, n) => {
            handle.piece(n, decoded);
          }),
        });
        break;
      }

      case 'request_piece': {
        const st = exchanges.get(id);
        if (!st) return;
        if (rec.caller) st.handle.setCaller?.(rec.caller);
        await st.reqDecoder.push(toBytes(rec.data), num);
        break;
      }

      case 'response_head': {
        const st = exchanges.get(id);
        if (!st) return;
        if (rec.caller) st.handle.setCaller?.(rec.caller);
        await st.reqDecoder.end(num);
        let requestBody;
        if (st.reqParts.length > 0) {
          const joined = Buffer.concat(st.reqParts);
          st.reqParts.length = 0;
          try {
            requestBody = JSON.parse(joined.toString('utf8'));
          } catch {
            requestBody = undefined;
          }
        }
        const respEnc = headerValue(rec.headers, 'content-encoding') ?? '';
        st.respDecoder = createStreamDecoder(respEnc, (decoded, n) => {
          st.handle.piece(n, decoded);
        });
        st.handle.begin(num, {
          status: rec.status,
          headers: rec.headers,
          requestBody,
        });
        break;
      }

      case 'response_piece': {
        const st = exchanges.get(id);
        if (!st) return;
        if (rec.caller) st.handle.setCaller?.(rec.caller);
        await st.respDecoder.push(toBytes(rec.data), num);
        break;
      }

      case 'end': {
        const st = exchanges.get(id);
        if (!st) return;
        if (rec.caller) st.handle.setCaller?.(rec.caller);
        await st.respDecoder.end(num);
        st.handle.end(num);
        exchanges.delete(id);
        break;
      }

      default:
        break;
    }
  }

  const ndjson = createNdjsonParser();

  return {
    get lastNumber() {
      return lastNumber;
    },
    feedRecord,
    async feedChunk(chunk) {
      for (const rec of ndjson.push(chunk)) {
        await feedRecord(rec);
      }
    },
    async end() {
      for (const rec of ndjson.end()) {
        await feedRecord(rec);
      }
    },
    /** Consume any async iterable of string/Uint8Array NDJSON chunks (e.g. HTTP/socket stream). */
    async consume(stream, signal) {
      try {
        for await (const chunk of stream) {
          if (signal?.aborted) break;
          for (const rec of ndjson.push(chunk)) {
            await feedRecord(rec);
          }
        }
        for (const rec of ndjson.end()) {
          await feedRecord(rec);
        }
      } catch {
        // Never throw from a broken reader stream.
      }
    },
  };
}

/**
 * Minimal NDJSON JSON-RPC caller over a Nexus daemon Unix socket (`<nexusHome>/daemon.sock`).
 */
export function createNexusIpcRpc(options = {}) {
  const socketPath =
    typeof options.socketPath === 'string' && options.socketPath
      ? options.socketPath
      : path.join(String(options.nexusHome || ''), 'daemon.sock');
  let nextId = 1;

  return function rpc(method, params = {}, signal) {
    return new Promise((resolve, reject) => {
      const id = nextId++;
      const sock = net.createConnection(socketPath);
      let buf = '';
      let settled = false;

      const finish = (err, val) => {
        if (settled) return;
        settled = true;
        if (signal) signal.removeEventListener('abort', onAbort);
        try { sock.destroy(); } catch {}
        if (err) reject(err);
        else resolve(val);
      };

      const onAbort = () => finish(new Error('aborted'));
      if (signal) {
        if (signal.aborted) return finish(new Error('aborted'));
        signal.addEventListener('abort', onAbort, { once: true });
      }

      sock.setEncoding('utf8');
      sock.on('error', (err) => finish(err));
      sock.on('connect', () => {
        const frame = JSON.stringify({ jsonrpc: '2.0', id, method, params }) + '\n';
        sock.write(frame);
      });
      sock.on('data', (chunk) => {
        buf += chunk;
        const nl = buf.indexOf('\n');
        if (nl === -1) return;
        const line = buf.slice(0, nl).trim();
        try {
          const parsed = JSON.parse(line);
          if (parsed && parsed.error) {
            finish(new Error(parsed.error.message || 'rpc error'));
          } else {
            finish(null, parsed?.result);
          }
        } catch (err) {
          finish(err);
        }
      });
      sock.on('end', () => {
        if (!settled) finish(new Error('socket closed'));
      });
    });
  };
}

/**
 * Connect a `Nexus` listener directly to Nexus's streaming Unix socket
 * (`<nexusHome>/runtime/proxy-raw-stream.sock`), sending `{"after": N}\n` and
 * consuming enriched NDJSON records as they stream with zero polling.
 */
export function connectNexusRawStreamSocket(nexus, options = {}) {
  const opts = options && typeof options === 'object' ? options : {};
  const socketPath =
    typeof opts.socketPath === 'string' && opts.socketPath
      ? opts.socketPath
      : path.join(String(opts.nexusHome || ''), 'runtime', 'proxy-raw-stream.sock');
  const after = typeof opts.after === 'number' && Number.isFinite(opts.after) ? opts.after : 0;
  const consumer = createRawStreamConsumer(nexus, opts);
  const controller = new AbortController();
  if (opts.signal) {
    if (opts.signal.aborted) controller.abort();
    else opts.signal.addEventListener('abort', () => controller.abort(), { once: true });
  }

  let sock = null;
  const done = new Promise((resolve) => {
    if (controller.signal.aborted) return resolve();
    sock = net.createConnection(socketPath);
    const onAbort = () => {
      try { sock?.destroy(); } catch {}
    };
    controller.signal.addEventListener('abort', onAbort, { once: true });

    let chain = Promise.resolve();
    sock.on('connect', () => {
      try {
        sock.write(JSON.stringify({ after }) + '\n');
      } catch {}
    });
    sock.on('data', (chunk) => {
      chain = chain.then(() => consumer.feedChunk(chunk)).catch(() => {});
    });
    const finish = () => {
      controller.signal.removeEventListener('abort', onAbort);
      chain.then(() => consumer.end()).catch(() => {}).finally(() => resolve());
    };
    sock.on('end', finish);
    sock.on('close', finish);
    sock.on('error', (err) => {
      if (typeof opts.onError === 'function' && !controller.signal.aborted) {
        try { opts.onError(err); } catch {}
      }
      finish();
    });
  });

  return {
    get lastNumber() {
      return consumer.lastNumber;
    },
    stop() {
      controller.abort();
      try { sock?.destroy(); } catch {}
    },
    done,
  };
}

/**
 * Connect a `Nexus` listener to a running Nexus daemon's numbered raw proxy stream.
 * Automatically uses `<nexusHome>/runtime/proxy-raw-stream.sock` when present (pure
 * push NDJSON stream), or falls back to `proxy.raw_stream.read` over IPC RPC.
 * Supports late readers catching up by `after` number. Never blocks model traffic and never throws.
 */
export function connectNexusRawStream(nexus, options = {}) {
  const opts = options && typeof options === 'object' ? options : {};
  if (!opts.rpc && !opts.socketPath && typeof opts.nexusHome === 'string' && opts.nexusHome) {
    const streamSock = path.join(opts.nexusHome, 'runtime', 'proxy-raw-stream.sock');
    if (existsSync(streamSock)) {
      return connectNexusRawStreamSocket(nexus, { ...opts, socketPath: streamSock });
    }
  }
  const rpc = typeof opts.rpc === 'function'
    ? opts.rpc
    : createNexusIpcRpc({ socketPath: opts.socketPath, nexusHome: opts.nexusHome });
  const waitMs = typeof opts.waitMs === 'number' && opts.waitMs >= 0 ? opts.waitMs : 2000;
  const limit = typeof opts.limit === 'number' && opts.limit > 0 ? opts.limit : 256;
  const retryDelayMs = typeof opts.retryDelayMs === 'number' && opts.retryDelayMs >= 0 ? opts.retryDelayMs : 150;
  const onError = typeof opts.onError === 'function' ? opts.onError : undefined;

  const consumer = createRawStreamConsumer(nexus, {
    after: opts.after,
    resolveCaller: opts.resolveCaller,
    onGap: opts.onGap,
    stop: opts.stop,
  });

  const controller = new AbortController();
  const externalSignal = opts.signal;
  if (externalSignal) {
    if (externalSignal.aborted) controller.abort();
    else externalSignal.addEventListener('abort', () => controller.abort(), { once: true });
  }

  let cursor = typeof opts.after === 'number' && Number.isFinite(opts.after) ? opts.after : 0;

  async function pullOnce(overrideWaitMs) {
    const res = await rpc(
      'proxy.raw_stream.read',
      {
        after: cursor,
        waitMs: overrideWaitMs ?? waitMs,
        limit,
      },
      controller.signal,
    );
    const records = Array.isArray(res?.records) ? res.records : [];
    for (const rec of records) {
      await consumer.feedRecord(rec);
      if (typeof rec?.number === 'number' && rec.number > cursor) {
        cursor = rec.number;
      }
    }
    if (typeof res?.lastNumber === 'number' && res.lastNumber > cursor && records.length === 0) {
      // Ring advanced past our cursor with no returned records only when empty; keep cursor monotonic.
      cursor = Math.max(cursor, consumer.lastNumber);
    }
    return records.length;
  }

  const loop = (async () => {
    while (!controller.signal.aborted) {
      try {
        await pullOnce();
      } catch (err) {
        if (controller.signal.aborted) break;
        if (onError) {
          try { onError(err); } catch {}
        }
        await new Promise((r) => setTimeout(r, retryDelayMs));
      }
    }
  })();

  return {
    get lastNumber() {
      return cursor;
    },
    pullOnce,
    stop() {
      controller.abort();
    },
    done: loop,
  };
}

/**
 * Connect a `Nexus` listener directly to a pass-through proxy's `GET /nexus/v1/stream`
 * NDJSON endpoint (authenticated with `x-nexus-stream-proof` when `controlKey` is provided).
 */
export function connectProxyRawStream(nexus, options = {}) {
  const opts = options && typeof options === 'object' ? options : {};
  const baseUrl = String(opts.url || '').replace(/\/+$/, '');
  const after = typeof opts.after === 'number' && Number.isFinite(opts.after) ? opts.after : 0;
  const controlKey = opts.controlKey;
  const consumer = createRawStreamConsumer(nexus, opts);
  const controller = new AbortController();
  if (opts.signal) {
    if (opts.signal.aborted) controller.abort();
    else opts.signal.addEventListener('abort', () => controller.abort(), { once: true });
  }

  const pathAndQuery = `/nexus/v1/stream?after=${after}`;
  const headers = {};
  if (controlKey) {
    const keyBuf = typeof controlKey === 'string'
      ? Buffer.from(controlKey, controlKey.length === 64 ? 'hex' : 'utf8')
      : Buffer.from(controlKey);
    const ts = String(Date.now());
    const material = `nexus-proxy-stream\n${pathAndQuery}\n${ts}\n`;
    const mac = createHmac('sha256', keyBuf).update(material).digest('hex');
    headers['x-nexus-stream-proof'] = `${ts}.${mac}`;
  }

  const done = (async () => {
    try {
      const res = await fetch(`${baseUrl}${pathAndQuery}`, {
        headers,
        signal: controller.signal,
      });
      if (!res.ok || !res.body) return;
      await consumer.consume(res.body, controller.signal);
    } catch {
      // Never throw on disconnect/abort.
    }
  })();

  return {
    get lastNumber() {
      return consumer.lastNumber;
    },
    stop() {
      controller.abort();
    },
    done,
  };
}
