/**
 * Targeted notification delivery over `/api/v1/notifications`.
 *
 * Uses the Gateway's authenticated `notification.send` command path so automated
 * jobs send as their declared `source` (never impersonating an operator or agent)
 * and respect per-agent mute controls. Calls are never retried automatically;
 * pass a stable `idempotencyKey` when retrying a failed send.
 */
import { list, name, objectOf, plain, signalOf } from './gateway-rest.mjs';

const TARGET_FIELDS = Object.freeze({
  auto: 'value',
  agent: 'agentId',
  name: 'name',
  group: 'group',
  thread: 'thread',
});

const FEED_KINDS = new Set(['notification', 'delivery_failure']);

function positiveInt(value, what) {
  if (!Number.isSafeInteger(value) || value < 1) {
    throw new TypeError(`${what} must be a positive integer`);
  }
  return String(value);
}

function normalizeCursor(value, what) {
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new TypeError(`${what} must be a nonnegative safe integer`);
  }
  return String(value);
}

function normalizeTarget(target) {
  if (!plain(target)) {
    throw new TypeError('target must be an object with kind auto, agent, name, group, or thread');
  }
  const field = TARGET_FIELDS[target.kind];
  if (!field) {
    throw new TypeError('target.kind must be one of: auto, agent, name, group, thread');
  }
  return { kind: target.kind, [field]: name(target[field], `target.${field}`) };
}

export class Notifications {
  #request;

  constructor(request) {
    if (typeof request !== 'function') {
      throw new TypeError('Notifications requires a Gateway request function');
    }
    this.#request = request;
  }

  /**
   * Send one targeted notification via `POST /api/v1/notifications`.
   * Returns `{ messageId }` on delivery, or the Gateway's muted/empty ack object
   * when the recipient has muted the source.
   */
  async send(input, options) {
    const signal = signalOf(options);
    if (!plain(input)) {
      throw new TypeError('notification input must be an object');
    }
    const target = normalizeTarget(input.target);
    if (typeof input.body !== 'string' || !input.body.trim()) {
      throw new TypeError('body must be a nonempty string');
    }
    const body = { target, body: input.body };
    if (input.source !== undefined) {
      body.source = name(input.source, 'source');
    }
    if (input.idempotencyKey !== undefined) {
      body.idempotencyKey = name(input.idempotencyKey, 'idempotencyKey');
    }
    return objectOf(await this.#request('POST', '/notifications', { body, signal }));
  }

  /**
   * List recent notifications via `GET /api/v1/notifications`.
   */
  async list(options = {}) {
    const signal = signalOf(options);
    const query = {};
    if (options.limit !== undefined) query.limit = positiveInt(options.limit, 'limit');
    if (options.before !== undefined) query.before = normalizeCursor(options.before, 'before');
    return list(await this.#request('GET', '/notifications', { query, signal }));
  }

  /**
   * Query the unified notification and delivery-failure feed via `GET /api/v1/notifications/feed`.
   */
  async feed(options = {}) {
    const signal = signalOf(options);
    const query = {};
    if (options.limit !== undefined) query.limit = positiveInt(options.limit, 'limit');
    if (options.before !== undefined) query.before = normalizeCursor(options.before, 'before');
    if (options.agentId !== undefined) query.agentId = name(options.agentId, 'agentId');
    if (options.source !== undefined) query.source = name(options.source, 'source');
    if (options.kind !== undefined) {
      if (!FEED_KINDS.has(options.kind)) {
        throw new TypeError("kind must be 'notification' or 'delivery_failure'");
      }
      query.kind = options.kind;
    }
    if (options.needsAttention !== undefined) {
      if (typeof options.needsAttention !== 'boolean') {
        throw new TypeError('needsAttention must be a boolean');
      }
      query.needsAttention = options.needsAttention ? 'true' : 'false';
    }
    return objectOf(
      await this.#request('GET', '/notifications/feed', { query, signal }),
      (res) => Array.isArray(res.items) && typeof res.hasMore === 'boolean' && plain(res.counts),
    );
  }

  /**
   * Mark 1..200 notification feed entries read via `POST /api/v1/notifications/read`.
   */
  async markRead(ids, options) {
    const signal = signalOf(options);
    if (!Array.isArray(ids) || ids.length < 1 || ids.length > 200) {
      throw new TypeError('ids must be an array of 1 to 200 nonempty strings');
    }
    const normalized = ids.map((id) => {
      const value = name(id, 'id').trim();
      if (!value || value.length > 256) {
        throw new TypeError('each id must be 1 to 256 characters');
      }
      return value;
    });
    return objectOf(await this.#request('POST', '/notifications/read', {
      body: { ids: normalized },
      signal,
    }));
  }
}
