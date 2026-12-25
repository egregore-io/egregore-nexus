/**
 * Streaming and one-shot body compression/decompression for gzip, deflate, br, and zstd.
 * Unknown encodings are handed on unchanged and never throw.
 */

import * as zlib from 'node:zlib';
import { headerValue } from '../formats/format.mjs';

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
 * - Unknown encodings hand on the original bytes unchanged.
 * - Corrupt streams fail quietly and never throw.
 */
export function createStreamDecoder(contentEncoding, onPiece, options = {}) {
  const enc = normalizeEncoding(contentEncoding);
  const emit = typeof onPiece === 'function' ? onPiece : () => {};
  const maxOutputLength =
    typeof options?.maxOutputLength === 'number' && options.maxOutputLength > 0
      ? options.maxOutputLength
      : DEFAULT_MAX_OUTPUT_BYTES;

  if (!enc || !SUPPORTED_ENCODINGS.includes(enc)) {
    return {
      encoding: enc,
      known: !enc,
      async push(bytes, number) {
        if (!bytes || bytes.byteLength === 0) return;
        try { emit(bytes, number); } catch { /* never throw */ }
      },
      async end() {},
    };
  }

  let stream = makeDecompressStream(enc, maxOutputLength);
  if (!stream) {
    return {
      encoding: enc,
      known: false,
      async push(bytes, number) {
        if (!bytes || bytes.byteLength === 0) return;
        try { emit(bytes, number); } catch { /* never throw */ }
      },
      async end() {},
    };
  }

  let broken = false;
  let currentNumber = 0;

  stream.on('data', (chunk) => {
    if (broken || !chunk || chunk.length === 0) return;
    try { emit(chunk, currentNumber); } catch { /* never throw */ }
  });
  stream.on('error', () => {
    broken = true;
  });

  return {
    encoding: enc,
    known: true,
    push(bytes, number = 0) {
      if (broken || !bytes || bytes.byteLength === 0) return Promise.resolve();
      currentNumber = number;
      return new Promise((resolve) => {
        if (broken) { resolve(); return; }
        let settled = false;
        const done = () => {
          if (settled) return;
          settled = true;
          stream.off('error', done);
          resolve();
        };
        stream.once('error', done);
        try {
          stream.write(bytes, () => {
            if (broken) { done(); return; }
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
      if (broken || !stream) return Promise.resolve();
      currentNumber = number;
      return new Promise((resolve) => {
        if (broken || stream.destroyed || stream.writableEnded) {
          resolve();
          return;
        }
        let settled = false;
        const done = () => {
          if (settled) return;
          settled = true;
          stream.off('error', done);
          resolve();
        };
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
    if (enc === 'gzip' || enc === 'x-gzip') return zlib.gunzipSync(buf, opts);
    if (enc === 'deflate') return zlib.inflateSync(buf, opts);
    if (enc === 'br') return zlib.brotliDecompressSync(buf, opts);
    if (enc === 'zstd' && typeof zlib.zstdDecompressSync === 'function') {
      return zlib.zstdDecompressSync(buf, opts);
    }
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
