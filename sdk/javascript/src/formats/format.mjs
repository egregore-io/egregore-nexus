/** Shared helpers and data-driven matching for provider formats. */

import { readFileSync } from 'node:fs';
import { safeJson, createStreamFramer } from '../shape/sse.mjs';

export { safeJson, createStreamFramer };

const MAX_RETRY_AFTER_MS = 3_600_000;

export const FORMAT_CONFIG = Object.freeze(
  JSON.parse(readFileSync(new URL('./formats.json', import.meta.url), 'utf8')),
);

function stripQuery(path) {
  if (typeof path !== 'string') return '';
  const q = path.indexOf('?');
  return (q === -1 ? path : path.slice(0, q)).trim();
}

/** Check whether a request path matches a format's data-driven rules. */
export function matchesFormatPath(formatName, path, config = FORMAT_CONFIG) {
  const clean = stripQuery(path);
  if (!clean) return false;
  const entry = config?.formats?.[formatName];
  if (!entry) return false;
  if (Array.isArray(entry.pathSuffixes)) {
    for (const suffix of entry.pathSuffixes) {
      if (typeof suffix === 'string' && clean.endsWith(suffix)) return true;
    }
  }
  if (Array.isArray(entry.pathPatterns)) {
    for (const pattern of entry.pathPatterns) {
      try {
        if (typeof pattern === 'string' && new RegExp(pattern, 'i').test(clean)) return true;
      } catch {
        // Ignore invalid user-supplied regex.
      }
    }
  }
  return false;
}

/** Case-insensitive header lookup across plain objects, Headers, or entry arrays. */
export function headerValue(headers, name) {
  if (!headers || typeof name !== 'string') return undefined;
  const target = name.toLowerCase();
  if (typeof headers.get === 'function') {
    const val = headers.get(target);
    return typeof val === 'string' ? val.trim() : undefined;
  }
  if (Array.isArray(headers)) {
    let found;
    for (const pair of headers) {
      if (Array.isArray(pair) && typeof pair[0] === 'string' && pair[0].toLowerCase() === target) {
        found = String(pair[1] ?? '').trim();
      }
    }
    return found;
  }
  if (typeof headers === 'object') {
    for (const [k, v] of Object.entries(headers)) {
      if (k.toLowerCase() === target) {
        if (Array.isArray(v)) return String(v[v.length - 1] ?? '').trim();
        return typeof v === 'string' || typeof v === 'number' ? String(v).trim() : undefined;
      }
    }
  }
  return undefined;
}

export function finiteNumber(raw) {
  if (typeof raw === 'number') return Number.isFinite(raw) ? raw : undefined;
  if (typeof raw !== 'string') return undefined;
  const trimmed = raw.trim();
  if (!trimmed) return undefined;
  const n = Number(trimmed);
  return Number.isFinite(n) ? n : undefined;
}

/** Parse Retry-After header (seconds or HTTP-date) into bounded milliseconds. */
export function parseRetryAfterMs(headers, nowMs = Date.now()) {
  const text = headerValue(headers, 'retry-after');
  if (!text) return undefined;
  if (/^\d+(\.\d+)?$/.test(text)) {
    const secs = Number(text);
    if (!Number.isFinite(secs)) return MAX_RETRY_AFTER_MS;
    return Math.max(0, Math.min(MAX_RETRY_AFTER_MS, Math.round(secs * 1000)));
  }
  const parsed = Date.parse(text);
  if (!Number.isFinite(parsed)) return undefined;
  return Math.max(0, Math.min(MAX_RETRY_AFTER_MS, parsed - nowMs));
}

/** Map an HTTP error status code to a normalized errorKind. */
export function errorKindFromStatus(status, config = FORMAT_CONFIG) {
  if (typeof status !== 'number' || !Number.isFinite(status)) return undefined;
  const mapped = config?.statusErrorKinds?.[String(status)];
  if (typeof mapped === 'string') return mapped;
  if (status >= 500 && status <= 599) return 'server_error';
  return undefined;
}
