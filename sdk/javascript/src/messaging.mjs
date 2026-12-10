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
import { name, segment, signalOf, list, objectOf, CONTROL } from './gateway-rest.mjs';
export { MAX_RESPONSE_BYTES, DEADLINE_MS, parseGatewayJson, readGatewayJson } from './gateway-rest.mjs';

export const MAX_WAIT_MS = 30_000;

function cursor(value, what) {
  if (Number.isSafeInteger(value) && value >= 0) return String(value);
  if (typeof value === 'bigint' && value >= 0n) return value.toString();
  if (typeof value === 'string' && value && !CONTROL.test(value)) return value;
  throw new TypeError(`${what} must be a nonnegative integer or a nonempty cursor string`);
}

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
