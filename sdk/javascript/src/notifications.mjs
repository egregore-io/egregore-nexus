/**
 * Targeted notification delivery over `/api/v1/notifications`.
 *
 * Uses the Gateway's authenticated `notification.send` command path so automated
 * jobs send as their declared `source` (never impersonating an operator or agent)
 * and respect per-agent mute controls. Calls are never retried automatically;
 * pass a stable `idempotencyKey` when retrying a failed send.
 */
import { name, objectOf, plain, signalOf } from './gateway-rest.mjs';

const TARGET_FIELDS = Object.freeze({
  auto: 'value',
  agent: 'agentId',
  name: 'name',
  group: 'group',
  thread: 'thread',
});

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
}
