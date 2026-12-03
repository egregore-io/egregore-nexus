/** Typed bus calls through the Gateway REST API: send, read, history, threads, membership, presence.
 *
 * Shapes only. Every call is one HTTP request with the caller's bearer token; nothing is
 * retried, cached or reordered. A send that times out may still have been accepted: pass an
 * `idempotencyKey` when the caller intends to retry it.
 *
 * Response shapes follow `/api/v1` exactly (see `sdk/fixtures/messaging.v1.json`): history,
 * thread and member listings are JSON arrays; a thread roster is an object; membership and
 * thread commands return whatever the Gateway acknowledges (usually `null`).
 */
import { ProtocolError } from './index.mjs';

export const MAX_RESPONSE_BYTES = 8 * 1024 * 1024;
export const MAX_WAIT_MS = 30_000;
export const DEADLINE_MS = 35_000;

const CONTROL = /[\u0000-\u001f]/u;
const plain = value => value !== null && typeof value === 'object' && !Array.isArray(value);

function name(value, what) {
  if (typeof value !== 'string' || !value.trim() || Buffer.byteLength(value, 'utf8') > 4096 || CONTROL.test(value)) {
    throw new TypeError(`${what} must be a nonempty bounded string`);
  }
  return value;
}
function cursor(value, what) {
  if (Number.isSafeInteger(value) && value >= 0) return String(value);
  if (typeof value === 'bigint' && value >= 0n) return value.toString();
  if (typeof value === 'string' && value && !CONTROL.test(value)) return value;
  throw new TypeError(`${what} must be a nonnegative integer or a nonempty cursor string`);
}
const segment = (value, what) => encodeURIComponent(name(value, what));
function signalOf(options) {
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

const list = value => {
  if (!Array.isArray(value) || value.some(item => !plain(item))) throw new ProtocolError('unexpected Gateway response shape');
  return value;
};
const objectOf = (value, check) => {
  if (!plain(value) || (check && !check(value))) throw new ProtocolError('unexpected Gateway response shape');
  return value;
};

/** The broker side of Nexus for one Gateway caller. Obtain it as `client.messaging`. */
export class Messaging {
  #request;
  /** @param request `(method, path, {query, body, signal}) => Promise<parsed JSON>`, bound by Client. */
  constructor(request) {
    if (typeof request !== 'function') throw new TypeError('Messaging requires a Gateway request function');
    this.#request = request;
  }

  // --- send ------------------------------------------------------------------------------

  async #send(to, body, options = {}) {
    const signal = signalOf(options);
    const { summary, mention, idempotencyKey } = options;
    if (typeof body !== 'string' || !body.trim()) throw new TypeError('body must be a nonempty string');
    const request = { to, body };
    if (summary != null) {
      if (typeof summary !== 'string') throw new TypeError('summary must be a string');
      request.summary = summary;
    }
    if (mention != null) {
      if (!Array.isArray(mention) || mention.some(item => typeof item !== 'string' || !item)) throw new TypeError('mention must be an array of nonempty strings');
      request.mention = [...mention];
    }
    if (idempotencyKey != null) request.idempotencyKey = name(idempotencyKey, 'idempotencyKey');
    return objectOf(await this.#request('POST', '/messages', { body: request, signal }),
      ack => typeof ack.messageId === 'string' && ack.messageId !== '');
  }
  /** Post to a thread. Returns `{messageId}`; Nexus expands the recipients. */
  async post(thread, body, options) { return this.#send({ verb: 'post', thread: name(thread, 'thread') }, body, options); }
  /** Direct-message one member by current name. */
  async dm(member, body, options) { return this.#send({ verb: 'dm', name: name(member, 'name') }, body, options); }
  /** Direct-message one agent by its stable `a_*` id, which survives renames. */
  async dmById(agentId, body, options) { return this.#send({ verb: 'dm', agentId: name(agentId, 'agentId') }, body, options); }
  /** Publish to a topic. */
  async publish(topic, body, options) { return this.#send({ verb: 'publish', topic: name(topic, 'topic') }, body, options); }
  /** Reply into the caller's current conversation; the Gateway refuses it when there is none. */
  async reply(body, options) { return this.#send({ verb: 'reply' }, body, options); }

  // --- read ------------------------------------------------------------------------------

  /** One full message by id. */
  async read(messageId, options) {
    const path = '/messages/' + segment(messageId, 'messageId');
    return objectOf(await this.#request('GET', path, { signal: signalOf(options) }));
  }
  async #history(path, options = {}) {
    const signal = signalOf(options);
    const { limit, before, after, afterRowid, waitMs } = options;
    const query = {};
    if (limit != null) {
      if (!Number.isSafeInteger(limit) || limit < 1) throw new TypeError('limit must be a positive integer');
      query.limit = String(limit);
    }
    if (before != null && after != null) throw new TypeError('give before (backward) or after (forward), not both');
    if (afterRowid != null && after == null) throw new TypeError('afterRowid requires after');
    if (waitMs != null && after == null) throw new TypeError('waitMs requires after');
    if (before != null) query.before = cursor(before, 'before');
    if (after != null) query.after = cursor(after, 'after');
    if (afterRowid != null) {
      if (!Number.isSafeInteger(afterRowid) || afterRowid < 0) throw new TypeError('afterRowid must be a nonnegative integer');
      query.afterRowid = String(afterRowid);
    }
    if (waitMs != null) {
      if (!Number.isSafeInteger(waitMs) || waitMs < 0 || waitMs > MAX_WAIT_MS) throw new TypeError(`waitMs must be an integer from 0 to ${MAX_WAIT_MS}`);
      query.waitMs = String(waitMs);
    }
    return list(await this.#request('GET', path, { query, signal }));
  }
  /** A thread's messages: the newest page, a page `before` a cursor, or the page `after` one.
   * `waitMs` (with `after`) long-polls up to 30 s for the next message. `afterRowid` breaks ties between
   * messages with the same timestamp. Both are passed through as given; a Gateway read path that does not
   * support one ignores it. */
  async threadHistory(thread, options) { return this.#history('/threads/' + segment(thread, 'thread') + '/history', options); }
  /** The caller's DM history with one member, paged like `threadHistory`. */
  async dmHistory(member, options) { return this.#history('/dms/' + segment(member, 'name') + '/history', options); }

  // --- threads and membership --------------------------------------------------------------

  /** Every thread the caller can see (DM threads excluded). */
  async threads(options) { return list(await this.#request('GET', '/threads', { signal: signalOf(options) })); }
  async createThread(threadName, options = {}) {
    const signal = signalOf(options);
    const body = { name: name(threadName, 'name') };
    if (options.members != null) {
      if (!Array.isArray(options.members)) throw new TypeError('members must be an array of names');
      body.members = options.members.map(member => name(member, 'member'));
    }
    return this.#request('POST', '/threads', { body, signal });
  }
  /** `{threadId, name, members: [...]}`. */
  async threadMembers(thread, options) {
    const path = '/threads/' + segment(thread, 'thread') + '/members';
    return objectOf(await this.#request('GET', path, { signal: signalOf(options) }), roster => Array.isArray(roster.members));
  }
  /** Add one member; Nexus backfills the thread's earlier posts to them. */
  async addMember(thread, member, options) {
    const path = '/threads/' + segment(thread, 'thread') + '/members';
    return this.#request('POST', path, { body: { member: name(member, 'member') }, signal: signalOf(options) });
  }
  async removeMember(thread, member, options) {
    const path = '/threads/' + segment(thread, 'thread') + '/members/' + segment(member, 'member');
    return this.#request('DELETE', path, { signal: signalOf(options) });
  }
  /** Join as the caller. */
  async join(thread, options) {
    return this.#request('POST', '/threads/' + segment(thread, 'thread') + '/join', { body: {}, signal: signalOf(options) });
  }
  async leave(thread, options) {
    return this.#request('POST', '/threads/' + segment(thread, 'thread') + '/leave', { body: {}, signal: signalOf(options) });
  }

  // --- presence ----------------------------------------------------------------------------

  /** The member directory with presence. Offline members are hidden unless asked for. */
  async members(options = {}) {
    const signal = signalOf(options);
    const { includeOffline = false } = options;
    if (typeof includeOffline !== 'boolean') throw new TypeError('includeOffline must be a boolean');
    return list(await this.#request('GET', '/members', { query: includeOffline ? { includeOffline: 'true' } : {}, signal }));
  }
  /** The caller's own identity as the Gateway sees it. */
  async whoami(options) { return objectOf(await this.#request('GET', '/whoami', { signal: signalOf(options) })); }
}
