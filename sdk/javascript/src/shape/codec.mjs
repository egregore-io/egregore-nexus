/**
 * Streaming and one-shot body compression/decompression for gzip, deflate, br, and zstd.
 * Unknown encodings are handed on unchanged and never throw.
 */

import * as zlib from 'node:zlib';
import { headerValue } from '../formats/format.mjs';
import { UnsupportedStopError } from './events.mjs';

export const SUPPORTED_ENCODINGS = Object.freeze(['gzip', 'x-gzip', 'deflate', 'br', 'zstd']);
const DEFAULT_MAX_OUTPUT_BYTES = 16 * 1024 * 1024;

export function normalizeEncoding(contentEncoding) {
  if (typeof contentEncoding !== 'string') return '';
  const enc = contentEncoding.trim().toLowerCase();
  return enc === 'identity' ? '' : enc;
}

function toBuffer(input) {
  if (Buffer.isBuffer(input)) return input;
  if (input instanceof Uint8Array) return Buffer.from(input.buffer, input.byteOffset, input.byteLength);
  if (ArrayBuffer.isView(input)) return Buffer.from(input.buffer, input.byteOffset, input.byteLength);
  if (typeof input === 'string') return Buffer.from(input, 'utf8');
  return Buffer.from(JSON.stringify(input ?? ''), 'utf8');
}

function makeDecompressStream(enc, maxOutputLength) {
  const opts = { maxOutputLength };
  if (enc === 'gzip' || enc === 'x-gzip') return zlib.createGunzip(opts);
  if (enc === 'deflate') return zlib.createInflate(opts);
  if (enc === 'br') return zlib.createBrotliDecompress(opts);
  if (enc === 'zstd' && typeof zlib.createZstdDecompress === 'function') {
    return zlib.createZstdDecompress(opts);
  }
  return null;
}

/**
 * Create a streaming decoder that calls `onPiece(bytes, number)` as pieces arrive.
 * - Supports `gzip`, `x-gzip`, `deflate`, `br`, and `zstd`.
 * - Enforces cumulative `maxOutputLength` explicitly before emitting.
 * - Unknown encodings hand on the original bytes unchanged.
 * - Corrupt streams and ordinary listener errors fail quietly; `UnsupportedStopError` propagates.
 */
export function createStreamDecoder(contentEncoding, onPiece, options = {}) {
  const enc = normalizeEncoding(contentEncoding);
  const emit = typeof onPiece === 'function' ? onPiece : () => {};
  const maxOutputLength =
    typeof options?.maxOutputLength === 'number' && options.maxOutputLength > 0
      ? options.maxOutputLength
      : DEFAULT_MAX_OUTPUT_BYTES;

  let broken = false;
  let fatalError = null;
  let emittedBytes = 0;

  const emitChecked = (bytes, number) => {
    if (fatalError) throw fatalError;
    if (broken || !bytes || bytes.byteLength === 0) return;
    if (emittedBytes + bytes.byteLength > maxOutputLength) {
      broken = true;
      return;
    }
    emittedBytes += bytes.byteLength;
    try {
      emit(bytes, number);
    } catch (err) {
      if (err instanceof UnsupportedStopError) {
        fatalError = err;
        broken = true;
        throw err;
      }
      // Ordinary listener faults stay isolated.
    }
  };

  if (!enc || !SUPPORTED_ENCODINGS.includes(enc)) {
    return {
      encoding: enc,
      known: !enc,
      async push(bytes, number = 0) {
        if (fatalError) throw fatalError;
        if (broken || !bytes || bytes.byteLength === 0) return;
        emitChecked(bytes, number);
      },
      async end() {
        if (fatalError) throw fatalError;
      },
      destroy() {
        broken = true;
      },
    };
  }

  let stream = makeDecompressStream(enc, maxOutputLength);
  if (!stream) {
    return {
      encoding: enc,
      known: false,
      async push(bytes, number = 0) {
        if (fatalError) throw fatalError;
        if (broken || !bytes || bytes.byteLength === 0) return;
        emitChecked(bytes, number);
      },
      async end() {
        if (fatalError) throw fatalError;
      },
      destroy() {
        broken = true;
      },
    };
  }

  let currentNumber = 0;
  let activeSettle = null;

  const stopStream = () => {
    try {
      stream.destroy();
    } catch {
      // Ignore destroy errors.
    }
  };

  stream.on('data', (chunk) => {
    if (broken || fatalError || !chunk || chunk.length === 0) return;
    if (emittedBytes + chunk.byteLength > maxOutputLength) {
      broken = true;
      stopStream();
      if (activeSettle) activeSettle();
      return;
    }
    try {
      emitChecked(chunk, currentNumber);
    } catch (err) {
      if (err instanceof UnsupportedStopError) {
        fatalError = err;
        broken = true;
        stopStream();
        if (activeSettle) activeSettle();
      }
    }
  });
  stream.on('error', () => {
    broken = true;
    if (activeSettle) activeSettle();
  });

  return {
    encoding: enc,
    known: true,
    push(bytes, number = 0) {
      if (fatalError) return Promise.reject(fatalError);
      if (broken || !bytes || bytes.byteLength === 0) return Promise.resolve();
      currentNumber = number;
      return new Promise((resolve, reject) => {
        if (fatalError) { reject(fatalError); return; }
        if (broken) { resolve(); return; }
        let settled = false;
        const done = () => {
          if (settled) return;
          settled = true;
          if (activeSettle === done) activeSettle = null;
          stream.off('error', done);
          stream.off('close', done);
          if (fatalError) reject(fatalError);
          else resolve();
        };
        activeSettle = done;
        stream.once('error', done);
        stream.once('close', done);
        try {
          stream.write(bytes, () => {
            if (broken || fatalError) { done(); return; }
            try {
              stream.flush(done);
            } catch {
              done();
            }
          });
        } catch {
          broken = true;
          done();
        }
      });
    },
    end(number = currentNumber) {
      if (fatalError) return Promise.reject(fatalError);
      if (broken || !stream) return Promise.resolve();
      currentNumber = number;
      return new Promise((resolve, reject) => {
        if (fatalError) { reject(fatalError); return; }
        if (broken || stream.destroyed || stream.writableEnded) {
          resolve();
          return;
        }
        let settled = false;
        const done = () => {
          if (settled) return;
          settled = true;
          if (activeSettle === done) activeSettle = null;
          stream.off('error', done);
          stream.off('close', done);
          stream.off('end', done);
          if (fatalError) reject(fatalError);
          else resolve();
        };
        activeSettle = done;
        stream.once('end', done);
        stream.once('close', done);
        stream.once('error', done);
        try {
          stream.end();
        } catch {
          broken = true;
          done();
        }
      });
    },
    destroy() {
      broken = true;
      stopStream();
      if (activeSettle) activeSettle();
    },
  };
}

/** One-shot decode for gzip, deflate, br, and zstd. Unknown or corrupt bytes return original unchanged. */
export function decodeBody(body, contentEncoding, options = {}) {
  const buf = toBuffer(body);
  const enc = normalizeEncoding(contentEncoding);
  if (!enc) return buf;
  const maxOutputLength =
    typeof options?.maxOutputLength === 'number' && options.maxOutputLength > 0
      ? options.maxOutputLength
      : DEFAULT_MAX_OUTPUT_BYTES;
  const opts = { maxOutputLength };
  try {
    let out;
    if (enc === 'gzip' || enc === 'x-gzip') out = zlib.gunzipSync(buf, opts);
    else if (enc === 'deflate') out = zlib.inflateSync(buf, opts);
    else if (enc === 'br') out = zlib.brotliDecompressSync(buf, opts);
    else if (enc === 'zstd' && typeof zlib.zstdDecompressSync === 'function') {
      out = zlib.zstdDecompressSync(buf, opts);
    }
    if (out) return out.byteLength > maxOutputLength ? buf : out;
  } catch {
    return buf;
  }
  return buf;
}

/** One-shot re-encode back into the original encoding (gzip, deflate, br, zstd). Never throws. */
export function encodeBody(plain, contentEncoding) {
  const buf = toBuffer(plain);
  const enc = normalizeEncoding(contentEncoding);
  if (!enc) return buf;
  try {
    if (enc === 'gzip' || enc === 'x-gzip') return zlib.gzipSync(buf);
    if (enc === 'deflate') return zlib.deflateSync(buf);
    if (enc === 'br') return zlib.brotliCompressSync(buf);
    if (enc === 'zstd' && typeof zlib.zstdCompressSync === 'function') {
      return zlib.zstdCompressSync(buf);
    }
  } catch {
    return buf;
  }
  return buf;
}

function setHeader(headers, name, value) {
  const lower = name.toLowerCase();
  if (Array.isArray(headers)) {
    const next = headers.filter((pair) => !(Array.isArray(pair) && typeof pair[0] === 'string' && pair[0].toLowerCase() === lower));
    next.push([name, value]);
    return next;
  }
  if (headers && typeof headers === 'object') {
    const next = {};
    for (const [k, v] of Object.entries(headers)) {
      if (k.toLowerCase() !== lower) next[k] = v;
    }
    next[name] = value;
    return next;
  }
  return { [name]: value };
}

/**
 * Re-encode a modified request body into the encoding it arrived in,
 * updating `content-length` to match the encoded byte length.
 */
export function encodeModifiedRequest(plainBody, headers) {
  const enc = normalizeEncoding(headerValue(headers, 'content-encoding'));
  const body = encodeBody(plainBody, enc);
  const nextHeaders = setHeader(headers ?? {}, 'content-length', String(body.byteLength));
  return { body, headers: nextHeaders };
}
