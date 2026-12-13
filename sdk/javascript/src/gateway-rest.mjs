/** One bounded Gateway `/api/v1` exchange, shared by Messaging and Agents: argument checks that throw
 * TypeError before any request, strict JSON decoding with an 8 MiB cap, and response shape checks.
 * The request itself is the Client-private closure (bearer only, no cookies or redirects, 35 s deadline). */
import { ProtocolError } from './index.mjs';

export const MAX_RESPONSE_BYTES = 8 * 1024 * 1024;
export const DEADLINE_MS = 35_000;

export const CONTROL = /[\u0000-\u001f]/u;
export const plain = value => value !== null && typeof value === 'object' && !Array.isArray(value);

export function name(value, what) {
  if (typeof value !== 'string' || !value.trim() || Buffer.byteLength(value, 'utf8') > 4096 || CONTROL.test(value)) {
    throw new TypeError(`${what} must be a nonempty bounded string`);
  }
  return value;
}
export const segment = (value, what) => encodeURIComponent(name(value, what));
export function signalOf(options) {
  if (options === undefined) return undefined;
  if (!plain(options)) throw new TypeError('options must be an object');
  const { signal } = options;
  if (signal !== undefined && !(signal instanceof AbortSignal)) throw new TypeError('signal must be an AbortSignal');
  return signal;
}

/** Throws ProtocolError when a JSON text (already accepted by JSON.parse) repeats a key in one object. */
function rejectDuplicateKeys(text) {
  const stack = [];
  for (let i = 0; i < text.length; i++) {
    const char = text[i];
    if (char === '"') {
      let end = i + 1;
      while (text[end] !== '"') end += text[end] === '\\' ? 2 : 1;
      const top = stack.at(-1);
      if (top?.keys && top.expectKey) {
        const key = JSON.parse(text.slice(i, end + 1));
        if (top.keys.has(key)) throw new ProtocolError('duplicate JSON object key');
        top.keys.add(key); top.expectKey = false;
      }
      i = end;
    } else if (char === '{') stack.push({ keys: new Set(), expectKey: true });
    else if (char === '[') stack.push({ keys: null, expectKey: false });
    else if (char === '}' || char === ']') stack.pop();
    else if (char === ',') { const top = stack.at(-1); if (top?.keys) top.expectKey = true; }
  }
}

/** Strict UTF-8 JSON decode of one Gateway reply: empty is `null`; BOM, duplicate keys and malformed text are ProtocolError. */
export function parseGatewayJson(bytes) {
  if (!bytes.byteLength) return null;
  let text;
  try { text = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true }).decode(bytes); }
  catch { throw new ProtocolError('Gateway response is not UTF-8'); }
  let value;
  try { value = JSON.parse(text); } catch { throw new ProtocolError('malformed JSON frame'); }
  rejectDuplicateKeys(text);
  return value;
}

/** Reads a fetch Response body up to MAX_RESPONSE_BYTES and decodes it strictly. */
export async function readGatewayJson(response) {
  if (!response.body) return null;
  const reader = response.body.getReader(); const chunks = []; let bytes = 0;
  try {
    for (;;) {
      const { done, value } = await reader.read(); if (done) break;
      bytes += value.byteLength;
      if (bytes > MAX_RESPONSE_BYTES) throw new ProtocolError('Gateway response exceeds byte limit');
      chunks.push(value);
    }
  } finally {
    try { await reader.cancel(); } catch { /* already errored or closed */ } finally { reader.releaseLock(); }
  }
  const merged = new Uint8Array(bytes); let offset = 0;
  for (const chunk of chunks) { merged.set(chunk, offset); offset += chunk.byteLength; }
  return parseGatewayJson(merged);
}

export const list = value => {
  if (!Array.isArray(value) || value.some(item => !plain(item))) throw new ProtocolError('unexpected Gateway response shape');
  return value;
};
export const objectOf = (value, check) => {
  if (!plain(value) || (check && !check(value))) throw new ProtocolError('unexpected Gateway response shape');
  return value;
};
