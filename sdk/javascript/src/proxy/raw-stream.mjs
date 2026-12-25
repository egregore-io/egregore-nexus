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
        await st.reqDecoder.push(toBytes(rec.data), num);
        break;
      }

      case 'response_head': {
        const st = exchanges.get(id);
        if (!st) return;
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
        await st.respDecoder.push(toBytes(rec.data), num);
        break;
      }

      case 'end': {
        const st = exchanges.get(id);
        if (!st) return;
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
