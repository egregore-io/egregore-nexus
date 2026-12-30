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

import { createHmac, randomUUID } from 'node:crypto';
import { existsSync, readFileSync } from 'node:fs';
import net from 'node:net';
import path from 'node:path';
import { headerValue } from '../formats/format.mjs';
import { createStreamDecoder } from '../shape/codec.mjs';
import { classifyProxyAvailability, ProxyNotAvailable, UnsupportedStopError } from '../shape/events.mjs';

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
  const onProxyUnavailable = typeof opts.onProxyUnavailable === 'function' ? opts.onProxyUnavailable : undefined;
  const maxOutputLength =
    typeof opts.maxOutputLength === 'number' && opts.maxOutputLength > 0
      ? opts.maxOutputLength
      : undefined;
  const decoderOpts = maxOutputLength ? { maxOutputLength } : undefined;

  const exchanges = new Map();
  let lastNumber = typeof opts.after === 'number' && Number.isFinite(opts.after) ? opts.after : 0;

  function disposeExchange(st) {
    if (!st) return;
    try { st.reqDecoder?.destroy?.(); } catch {}
    try { st.respDecoder?.destroy?.(); } catch {}
    if (Array.isArray(st.reqParts)) st.reqParts.length = 0;
  }

  function resetAllExchanges() {
    for (const st of exchanges.values()) disposeExchange(st);
    exchanges.clear();
  }

  function bumpNumber(rec) {
    if (typeof rec.number === 'number' && Number.isFinite(rec.number) && rec.number > lastNumber) {
      lastNumber = rec.number;
    }
  }

  async function feedRecord(rec) {
    if (!rec || typeof rec !== 'object') return;
    if (rec.kind === 'proxy_unavailable') {
      resetAllExchanges();
      nexus.reportProxyUnavailable?.(rec.reason, {
        agent: rec.agent,
        detail: rec.detail,
      });
      if (onProxyUnavailable && !rec.agent) {
        try { onProxyUnavailable(rec); } catch {}
      }
      return;
    }
    if (rec.kind === 'agent_without_proxy') {
      nexus.reportProxyUnavailable?.(rec.reason ?? 'switched_off', {
        agent: rec.agent,
        detail: rec.detail,
      });
      return;
    }
    if (rec.kind === 'gap') {
      resetAllExchanges();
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
        const prev = exchanges.get(id);
        if (prev) {
          disposeExchange(prev);
          exchanges.delete(id);
        }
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
        let reqBytes = 0;
        const reqDecoder = createStreamDecoder(reqEnc, (decoded) => {
          if (decoded.byteLength <= 0) return;
          if (maxOutputLength && reqBytes + decoded.byteLength > maxOutputLength) {
            reqParts.length = 0;
            return;
          }
          reqBytes += decoded.byteLength;
          reqParts.push(decoded);
        }, decoderOpts);
        exchanges.set(id, {
          handle,
          reqDecoder,
          reqParts,
          respDecoder: createStreamDecoder('', (decoded, n) => {
            handle.piece(n, decoded);
          }, decoderOpts),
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
        }, decoderOpts);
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
      } catch (err) {
        if (err instanceof UnsupportedStopError) throw err;
        // Never throw from a broken reader stream.
      }
    },
  };
}

const MAX_IPC_FRAME_BYTES = 16 * 1024 * 1024;

function exchangeLengthPrefixed(endpointPath, bodyBuf, signal) {
  return new Promise((resolve, reject) => {
    const header = Buffer.alloc(4);
    header.writeUInt32BE(bodyBuf.length, 0);
    const sock = net.createConnection(endpointPath);
    let settled = false;
    const prefix = Buffer.alloc(4);
    let used = 0;
    let payload = null;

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

    sock.on('error', (err) => finish(err));
    sock.on('close', () => {
      if (!settled) finish(new Error('socket closed'));
    });
    sock.on('connect', () => {
      sock.write(Buffer.concat([header, bodyBuf]));
    });
    sock.on('data', (chunk) => {
      let buf = chunk;
      if (!payload) {
        const n = buf.copy(prefix, used);
        used += n;
        if (used < 4) return;
        const size = prefix.readUInt32BE(0);
        if (size === 0 || size > MAX_IPC_FRAME_BYTES) return finish(new Error('invalid IPC frame size'));
        payload = Buffer.allocUnsafe(size);
        used = 0;
        buf = buf.subarray(n);
      }
      if (used + buf.length > payload.length) return finish(new Error('IPC frame overflow'));
      used += buf.copy(payload, used);
      if (used !== payload.length) return;
      try {
        finish(null, JSON.parse(payload.toString('utf8')));
      } catch (err) {
        finish(err);
      }
    });
  });
}

/**
 * Local IPC RPC caller for a Nexus daemon.
 * Automatically speaks Nexus's length-prefixed JSON protocol via `<nexusHome>/daemon-ipc-endpoint.json`
 * (works on Linux Unix sockets and Windows named pipes `\\.\pipe\...`), with NDJSON fallback for
 * custom `<socketPath>` test servers.
 */
export function createNexusIpcRpc(options = {}) {
  const nexusHome = typeof options.nexusHome === 'string' ? options.nexusHome : '';
  const explicitSocket = typeof options.socketPath === 'string' && options.socketPath ? options.socketPath : '';
  const callerName = typeof options.callerName === 'string' && options.callerName ? options.callerName : 'operator';
  let nextId = 1;

  return function rpc(method, params = {}, signal) {
    const endpointFile = !explicitSocket && nexusHome ? path.join(nexusHome, 'daemon-ipc-endpoint.json') : '';
    if (endpointFile && existsSync(endpointFile)) {
      let ep;
      try {
        ep = JSON.parse(readFileSync(endpointFile, 'utf8'));
      } catch (err) {
        return Promise.reject(err);
      }
      const envelope = Buffer.from(JSON.stringify({
        version: 1,
        token: ep.token,
        requestId: randomUUID(),
        caller: {
          name: callerName,
          project: 'default',
          sessionId: 'local-operator',
          runtimeId: 'local-operator',
          kind: 'human',
          locality: 'local',
          tier: 'admin',
        },
        call: { mode: 'query', method, params },
      }), 'utf8');
      return exchangeLengthPrefixed(ep.path, envelope, signal).then((resp) => {
        if (resp && resp.error) {
          throw new Error(resp.error.message || 'nexus ipc error');
        }
        return resp?.result;
      });
    }

    const socketPath = explicitSocket || path.join(nexusHome, 'daemon.sock');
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
function resolveRawStreamAddress(nexusHome, explicitSocket) {
  if (typeof explicitSocket === 'string' && explicitSocket) return explicitSocket;
  if (!nexusHome) return '';
  const manifestPath = path.join(nexusHome, 'runtime', 'proxy-raw-stream-endpoint.json');
  if (existsSync(manifestPath)) {
    try {
      const m = JSON.parse(readFileSync(manifestPath, 'utf8'));
      if (typeof m?.address === 'string' && m.address) return m.address;
    } catch {}
  }
  const sockPath = path.join(nexusHome, 'runtime', 'proxy-raw-stream.sock');
  return existsSync(sockPath) ? sockPath : '';
}

export function connectNexusRawStreamSocket(nexus, options = {}) {
  const opts = options && typeof options === 'object' ? options : {};
  const nexusHome = typeof opts.nexusHome === 'string' ? opts.nexusHome : '';
  const socketPath =
    resolveRawStreamAddress(nexusHome, opts.socketPath)
    || path.join(nexusHome, 'runtime', 'proxy-raw-stream.sock');
  const after = typeof opts.after === 'number' && Number.isFinite(opts.after) ? opts.after : 0;
  let token = typeof opts.token === 'string' && opts.token ? opts.token : undefined;
  const pluginToken = typeof opts.pluginToken === 'string' && opts.pluginToken ? opts.pluginToken : undefined;
  if (!token && !pluginToken && nexusHome) {
    const endpointFile = path.join(nexusHome, 'daemon-ipc-endpoint.json');
    if (existsSync(endpointFile)) {
      try {
        const ep = JSON.parse(readFileSync(endpointFile, 'utf8'));
        if (typeof ep?.token === 'string' && ep.token) token = ep.token;
      } catch {}
    }
  }
  let sock = null;
  const controller = new AbortController();
  const consumer = createRawStreamConsumer(nexus, {
    ...opts,
    onProxyUnavailable: (rec) => {
      if (typeof opts.onProxyUnavailable === 'function') {
        try { opts.onProxyUnavailable(rec); } catch {}
      }
      // Close the socket so connectNexusRawStream re-enters reported fallback and recovery probing.
      try { sock?.destroy(); } catch {}
    },
  });
  if (opts.signal) {
    if (opts.signal.aborted) controller.abort();
    else opts.signal.addEventListener('abort', () => controller.abort(), { once: true });
  }

  const done = new Promise((resolve, reject) => {
    if (controller.signal.aborted) return resolve();
    sock = net.createConnection(socketPath);
    const onAbort = () => {
      try { sock?.destroy(); } catch {}
    };
    controller.signal.addEventListener('abort', onAbort, { once: true });

    let chain = Promise.resolve();
    let fatalError = null;
    const handleFatal = (err) => {
      if (fatalError) return;
      fatalError = err;
      if (typeof opts.onError === 'function') {
        try { opts.onError(err); } catch {}
      }
      controller.abort();
      try { sock?.destroy(); } catch {}
    };
    sock.on('connect', () => {
      try {
        const handshake = { after };
        if (pluginToken) handshake.pluginToken = pluginToken;
        else if (token) handshake.token = token;
        sock.write(JSON.stringify(handshake) + '\n');
      } catch {}
    });
    sock.on('data', (chunk) => {
      if (fatalError) return;
      chain = chain
        .then(() => (fatalError ? undefined : consumer.feedChunk(chunk)))
        .catch((err) => {
          if (err instanceof UnsupportedStopError) handleFatal(err);
        });
    });
    let finished = false;
    const finish = () => {
      if (finished) return;
      finished = true;
      controller.signal.removeEventListener('abort', onAbort);
      chain
        .then(() => (fatalError ? undefined : consumer.end()))
        .catch((err) => {
          if (err instanceof UnsupportedStopError) handleFatal(err);
        })
        .finally(() => {
          if (fatalError) reject(fatalError);
          else resolve();
        });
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
 * Query real Nexus 0.3.9 proxy availability over IPC (`plugin.list` + `proxy.mode.get`).
 * Note: Nexus 0.3.9 does not yet expose `capabilities.rawStream` / `capabilities.bodyHooks`
 * or a combined `proxy.status` RPC; if capabilities are returned they are passed through verbatim.
 */
export async function queryNexusProxyStatus(rpc, options = {}) {
  const opts = options && typeof options === 'object' ? options : {};
  const signal = opts.signal;
  const agentId = typeof opts.agentId === 'string' && opts.agentId.trim() ? opts.agentId.trim() : undefined;

  const listRes = await rpc('plugin.list', {}, signal);
  const plugins = Array.isArray(listRes?.plugins) ? listRes.plugins : [];
  const proxyPlugin = plugins.find((p) => {
    if (!p || typeof p !== 'object') return false;
    const id = String(p.pluginId ?? p.id ?? '').toLowerCase();
    if (id === 'nexus-proxy') return true;
    const caps = Array.isArray(p.capabilities)
      ? p.capabilities
      : (Array.isArray(p.manifest?.capabilities) ? p.manifest.capabilities : []);
    return caps.includes('proxy.routing') || caps.includes('model.proxy');
  });

  if (!proxyPlugin) {
    return { installed: false, enabled: false, running: false };
  }

  let enabled = proxyPlugin.enabled !== false
    && proxyPlugin.state !== 'disabled'
    && proxyPlugin.status !== 'disabled';
  let running = proxyPlugin.running === true
    || proxyPlugin.runtimeState === 'running'
    || proxyPlugin.state === 'running'
    || proxyPlugin.status === 'running';
  let capabilities = proxyPlugin.capabilities && !Array.isArray(proxyPlugin.capabilities) && typeof proxyPlugin.capabilities === 'object'
    ? { ...proxyPlugin.capabilities }
    : (proxyPlugin.runtimeCapabilities && typeof proxyPlugin.runtimeCapabilities === 'object'
      ? { ...proxyPlugin.runtimeCapabilities }
      : undefined);
  const version = typeof proxyPlugin.version === 'string' ? proxyPlugin.version : undefined;

  let agentsWithoutProxy;
  if (enabled) {
    const modeRes = await rpc('proxy.mode.get', agentId ? { agentId } : {}, signal);
    if (modeRes && typeof modeRes === 'object') {
      if (modeRes.globalEnabled === false) enabled = false;
      if (modeRes.proxyOn === false) running = false;
      if (modeRes.capabilities && typeof modeRes.capabilities === 'object') {
        capabilities = { ...(capabilities ?? {}), ...modeRes.capabilities };
      }
      if (agentId && modeRes.agentProxyEnabled === false) {
        agentsWithoutProxy = [agentId];
      }
    }
  }

  return {
    installed: true,
    enabled,
    running,
    ...(version ? { version } : {}),
    ...(capabilities ? { capabilities } : {}),
    ...(agentsWithoutProxy ? { agentsWithoutProxy } : {}),
  };
}

/**
 * Connect a `Nexus` listener to a running Nexus daemon's numbered raw proxy stream.
 * Automatically uses `<nexusHome>/runtime/proxy-raw-stream.sock` when present (pure
 * push NDJSON stream), or falls back to `proxy.raw_stream.read` over IPC RPC.
 * Supports late readers catching up by `after` number. Never blocks model traffic and never throws.
 */
async function resolveProxyStatus(opts, rpc, signal) {
  if (typeof opts.checkProxy === 'function') return opts.checkProxy();
  if (opts.proxyStatus !== undefined) {
    return typeof opts.proxyStatus === 'function' ? opts.proxyStatus() : opts.proxyStatus;
  }
  return queryNexusProxyStatus(rpc, { signal, agentId: opts.agentId });
}

function sleepWithAbort(ms, signal) {
  if (ms <= 0) return Promise.resolve();
  return new Promise((resolve) => {
    if (signal.aborted) return resolve();
    const timer = setTimeout(() => {
      signal.removeEventListener('abort', onAbort);
      resolve();
    }, ms);
    const onAbort = () => {
      clearTimeout(timer);
      resolve();
    };
    signal.addEventListener('abort', onAbort, { once: true });
  });
}

function resolveIpcEndpoint(opts) {
  let socketPath = typeof opts.socketPath === 'string' && opts.socketPath ? opts.socketPath : '';
  let token = typeof opts.token === 'string' && opts.token ? opts.token : '';
  const nexusHome = typeof opts.nexusHome === 'string' ? opts.nexusHome : '';
  if ((!socketPath || !token) && nexusHome) {
    const endpointFile = path.join(nexusHome, 'daemon-ipc-endpoint.json');
    if (existsSync(endpointFile)) {
      try {
        const ep = JSON.parse(readFileSync(endpointFile, 'utf8'));
        if (!socketPath && typeof ep?.path === 'string' && ep.path) socketPath = ep.path;
        if (!token && typeof ep?.token === 'string' && ep.token) token = ep.token;
      } catch {}
    }
  }
  return { socketPath, token };
}

function textFromPayload(p) {
  if (typeof p.text === 'string') return p.text;
  if (typeof p.value === 'string') return p.value;
  if (typeof p.delta === 'string') return p.delta;
  if (typeof p.content === 'string') return p.content;
  return '';
}

function mapLivePieceToReported(frame) {
  if (!frame || typeof frame !== 'object' || frame.event !== 'live.piece') return null;
  const data = frame.data && typeof frame.data === 'object' ? frame.data : {};
  const pieceKind = typeof data.pieceKind === 'string' ? data.pieceKind.toLowerCase() : '';
  const payload = data.payload && typeof data.payload === 'object' ? data.payload : {};
  const text = textFromPayload(payload);
  let bare = null;
  if (pieceKind === 'text') {
    bare = { kind: 'text', value: text };
  } else if (pieceKind === 'thinking') {
    bare = { kind: 'thinking', value: text };
  } else if (pieceKind === 'tool_call') {
    bare = {
      kind: 'toolCall',
      tool: typeof payload.tool === 'string'
        ? payload.tool
        : (typeof payload.name === 'string' ? payload.name : 'unknown'),
      input: payload.input ?? payload.args ?? null,
    };
  } else if (pieceKind === 'user_input') {
    bare = { kind: 'message', role: 'user', text };
  } else if (pieceKind === 'delivery_status' && payload.kind === 'turn_error') {
    const reason = typeof payload.message === 'string' && payload.message
      ? payload.message
      : (typeof payload.error === 'string' && payload.error
        ? payload.error
        : (typeof payload.reason === 'string' && payload.reason
          ? payload.reason
          : (typeof payload.detail === 'string' && payload.detail ? payload.detail : text)));
    if (reason) {
      bare = {
        kind: 'error',
        reason,
        ...(typeof payload.code === 'string' && payload.code ? { errorKind: payload.code } : {}),
      };
    }
  } else if (pieceKind === 'error' || (pieceKind === 'unknown' && typeof data.rawKind === 'string' && data.rawKind.toLowerCase() === 'error')) {
    bare = {
      kind: 'error',
      reason: typeof payload.reason === 'string'
        ? payload.reason
        : (typeof payload.message === 'string' ? payload.message : text),
    };
  }
  if (!bare) return null;
  const caller = {
    agent: typeof frame.agentId === 'string' && frame.agentId ? frame.agentId : undefined,
    session: typeof frame.sessionId === 'string' && frame.sessionId ? frame.sessionId : undefined,
    program: typeof data.program === 'string' && data.program ? data.program : undefined,
    model: typeof payload.model === 'string' && payload.model ? payload.model : undefined,
  };
  return {
    bare,
    meta: {
      number: typeof frame.liveSeq === 'number' ? frame.liveSeq : 0,
      caller,
      original: frame,
    },
  };
}

let liveSubSeq = 0;

function subscribeNexusLiveReported(nexus, options = {}) {
  const { socketPath, token } = resolveIpcEndpoint(options);
  if (!socketPath) return null;
  const signal = options.signal;
  const onError = typeof options.onError === 'function' ? options.onError : undefined;
  const onFatal = typeof options.onFatal === 'function' ? options.onFatal : undefined;
  const onClose = typeof options.onClose === 'function' ? options.onClose : undefined;
  const agentId = typeof options.agentId === 'string' && options.agentId.trim() ? options.agentId.trim() : undefined;
  const requestId = `live-reported-${++liveSubSeq}`;
  let sock = null;
  let closed = false;
  let acked = false;
  const finish = (err, fatal = false) => {
    if (closed) return;
    closed = true;
    signal?.removeEventListener('abort', onAbort);
    try { sock?.destroy(); } catch {}
    if (fatal && err) {
      if (onFatal) {
        try { onFatal(err); } catch {}
      } else if (onError) {
        try { onError(err); } catch {}
      }
    } else if (err && onError && !signal?.aborted) {
      try { onError(err); } catch {}
    }
    if (onClose) {
      try { onClose(); } catch {}
    }
  };
  const onAbort = () => finish();
  const stop = () => finish();
  if (signal?.aborted) return { stop, get closed() { return true; } };
  signal?.addEventListener('abort', onAbort, { once: true });

  sock = net.createConnection(socketPath);
  let buf = Buffer.alloc(0);
  sock.on('connect', () => {
    if (closed) return;
    const req = {
      version: 1,
      token,
      requestId,
      caller: options.caller ?? {
        name: 'nexus-sdk',
        project: 'default',
        sessionId: 'local-operator',
        runtimeId: 'local-operator',
        kind: 'human',
        locality: 'local',
        tier: 'admin',
      },
      call: {
        mode: 'query',
        method: 'live.subscribe',
        params: {
          events: ['live.piece', 'live.agent_status'],
          ...(agentId ? { agents: [agentId] } : {}),
        },
      },
    };
    const body = Buffer.from(JSON.stringify(req), 'utf8');
    const hdr = Buffer.alloc(4);
    hdr.writeUInt32BE(body.length, 0);
    try { sock.write(Buffer.concat([hdr, body])); } catch (err) { finish(err); }
  });
  sock.on('data', (chunk) => {
    if (closed) return;
    buf = buf.length === 0 ? Buffer.from(chunk) : Buffer.concat([buf, chunk]);
    while (buf.length >= 4 && !closed) {
      const len = buf.readUInt32BE(0);
      if (len === 0 || len > MAX_IPC_FRAME_BYTES) {
        finish(new Error('invalid live.subscribe frame size'));
        return;
      }
      if (buf.length < 4 + len) return;
      const raw = buf.subarray(4, 4 + len);
      buf = buf.subarray(4 + len);
      let frame;
      try {
        frame = JSON.parse(raw.toString('utf8'));
      } catch (err) {
        finish(err);
        return;
      }
      if (!acked) {
        if (frame?.requestId !== requestId) {
          finish(new Error('uncorrelated live.subscribe ACK'));
          return;
        }
        if (frame.error) {
          const msg = typeof frame.error.message === 'string' && frame.error.message
            ? frame.error.message
            : 'live.subscribe refused';
          const err = new Error(msg);
          if (frame.error.code !== undefined) err.code = frame.error.code;
          finish(err);
          return;
        }
        if (!frame.result || !Array.isArray(frame.result.events)) {
          finish(new Error('invalid live.subscribe ACK payload'));
          return;
        }
        acked = true;
        continue;
      }
      const mapped = mapLivePieceToReported(frame);
      if (mapped) {
        try {
          nexus.emitReported?.(mapped.bare, mapped.meta);
        } catch (err) {
          if (err instanceof UnsupportedStopError) {
            finish(err, true);
            return;
          }
          // Ordinary listener faults never break the fallback stream.
        }
      }
    }
  });
  sock.on('error', (err) => finish(err));
  sock.on('close', () => finish());
  return {
    stop,
    get closed() {
      return closed;
    },
  };
}

export function connectNexusRawStream(nexus, options = {}) {
  const opts = options && typeof options === 'object' ? options : {};
  const streamAddr = !opts.rpc && !opts.socketPath && typeof opts.nexusHome === 'string' && opts.nexusHome
    ? resolveRawStreamAddress(opts.nexusHome, '')
    : '';
  const rpcSocketPath = opts.rpcSocketPath ?? opts.socketPath;
  const rpc = typeof opts.rpc === 'function'
    ? opts.rpc
    : createNexusIpcRpc({ socketPath: rpcSocketPath, nexusHome: opts.nexusHome });
  const waitMs = typeof opts.waitMs === 'number' && opts.waitMs >= 0 ? opts.waitMs : 2000;
  const limit = typeof opts.limit === 'number' && opts.limit > 0 ? opts.limit : 256;
  const retryDelayMs = typeof opts.retryDelayMs === 'number' && opts.retryDelayMs >= 0 ? opts.retryDelayMs : 150;
  const probeIntervalMs = typeof opts.probeIntervalMs === 'number' && opts.probeIntervalMs >= 0 ? opts.probeIntervalMs : 500;
  const onError = typeof opts.onError === 'function' ? opts.onError : undefined;
  const requireProxy = opts.requireProxy === true;
  const pullReported = typeof opts.pullReported === 'function' ? opts.pullReported : undefined;
  const useDefaultReported = opts.reportedEvents !== false;

  const consumer = createRawStreamConsumer(nexus, {
    after: opts.after,
    resolveCaller: opts.resolveCaller,
    onGap: opts.onGap,
    stop: opts.stop,
    maxOutputLength: opts.maxOutputLength,
  });

  const controller = new AbortController();
  const externalSignal = opts.signal;
  if (externalSignal) {
    if (externalSignal.aborted) controller.abort();
    else externalSignal.addEventListener('abort', () => controller.abort(), { once: true });
  }

  let cursor = typeof opts.after === 'number' && Number.isFinite(opts.after) ? opts.after : 0;
  let activeSocket = null;
  let activeReportedSub = null;
  let fatalError = null;
  let fatalNotified = false;

  function triggerFatal(err) {
    if (fatalError) return;
    fatalError = err;
    if (!fatalNotified && onError) {
      fatalNotified = true;
      try { onError(err); } catch {}
    }
    controller.abort();
    stopReportedSub();
    activeSocket?.stop();
  }

  function stopReportedSub() {
    if (activeReportedSub) {
      activeReportedSub.stop();
      activeReportedSub = null;
    }
  }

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

  async function waitForProxyReady() {
    let reportedOutage = false;
    while (!controller.signal.aborted) {
      const status = await resolveProxyStatus(opts, rpc, controller.signal);
      nexus.setProxyStatus?.(status);
      const unavailable = classifyProxyAvailability(status, { rawStream: true, agent: opts.agentId });
      if (!unavailable) {
        stopReportedSub();
        return;
      }
      if (requireProxy) {
        stopReportedSub();
        if (onError) {
          try { onError(unavailable); } catch {}
        }
        throw unavailable;
      }
      if (!reportedOutage && onError) {
        reportedOutage = true;
        try { onError(unavailable); } catch {}
      }
      if (pullReported) {
        try {
          const items = await pullReported({ signal: controller.signal, agentId: opts.agentId });
          if (Array.isArray(items)) {
            for (const item of items) {
              if (item && typeof item === 'object') {
                nexus.emitReported?.(item.event ?? item, item.meta ?? { caller: item.caller });
              }
            }
          }
        } catch (err) {
          if (err instanceof UnsupportedStopError) {
            triggerFatal(err);
            throw err;
          }
          // Reported fallback poll errors never stop recovery probing.
        }
      } else if (useDefaultReported && (!activeReportedSub || activeReportedSub.closed)) {
        activeReportedSub = null;
        const sub = subscribeNexusLiveReported(nexus, {
          socketPath: rpcSocketPath,
          nexusHome: opts.nexusHome,
          token: opts.token,
          caller: opts.caller,
          agentId: opts.agentId,
          signal: controller.signal,
          onError,
          onFatal: triggerFatal,
          onClose: () => {
            if (activeReportedSub === sub) activeReportedSub = null;
          },
        });
        activeReportedSub = sub;
      }
      await sleepWithAbort(probeIntervalMs, controller.signal);
    }
    stopReportedSub();
  }

  const loop = (async () => {
    try {
      while (!controller.signal.aborted && !fatalError) {
        await waitForProxyReady();
        if (fatalError) throw fatalError;
        if (controller.signal.aborted) return;

        if (streamAddr) {
          activeSocket = connectNexusRawStreamSocket(nexus, {
            ...opts,
            socketPath: streamAddr,
            after: cursor,
            signal: controller.signal,
          });
          await activeSocket.done;
          cursor = Math.max(cursor, activeSocket.lastNumber);
          activeSocket = null;
          if (fatalError) throw fatalError;
          if (controller.signal.aborted) return;
          // Socket closed or proxy_unavailable arrived: re-enter fallback and re-probe until recovery.
          await sleepWithAbort(retryDelayMs, controller.signal);
          continue;
        }

        while (!controller.signal.aborted && !fatalError) {
          try {
            await pullOnce();
            if (fatalError) throw fatalError;
            if (nexus.path === 'reported') {
              // proxy_unavailable flipped path to reported: stop raw reads, re-enter fallback & recovery probe.
              break;
            }
          } catch (err) {
            if (err instanceof UnsupportedStopError) {
              triggerFatal(err);
              throw err;
            }
            if (fatalError) throw fatalError;
            if (controller.signal.aborted) return;
            if (onError) {
              try { onError(err); } catch {}
            }
            await sleepWithAbort(retryDelayMs, controller.signal);
            break;
          }
        }
      }
      if (fatalError) throw fatalError;
    } catch (err) {
      if (fatalError) throw fatalError;
      throw err;
    } finally {
      stopReportedSub();
      activeSocket?.stop();
      activeSocket = null;
    }
  })();

  return {
    get lastNumber() {
      return activeSocket ? Math.max(cursor, activeSocket.lastNumber) : cursor;
    },
    pullOnce,
    stop() {
      controller.abort();
      stopReportedSub();
      activeSocket?.stop();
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

  const run = typeof opts.run === 'string' && opts.run ? opts.run : '';
  const pathAndQuery = run
    ? `/nexus/v1/stream?after=${after}&run=${encodeURIComponent(run)}`
    : `/nexus/v1/stream?after=${after}`;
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

  let instanceId = null;
  const done = (async () => {
    try {
      const res = await fetch(`${baseUrl}${pathAndQuery}`, {
        headers,
        signal: controller.signal,
      });
      if (!res.ok || !res.body) return;
      const headerRun = res.headers.get('x-nexus-stream-instance');
      if (headerRun) instanceId = headerRun;
      await consumer.consume(res.body, controller.signal);
    } catch (err) {
      if (err instanceof UnsupportedStopError) {
        if (typeof opts.onError === 'function') {
          try { opts.onError(err); } catch {}
        }
        controller.abort();
        throw err;
      }
      // Never throw on disconnect/abort.
    }
  })();

  return {
    get lastNumber() {
      return consumer.lastNumber;
    },
    get instanceId() {
      return instanceId;
    },
    stop() {
      controller.abort();
    },
    done,
  };
}
