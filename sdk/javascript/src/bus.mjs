/** Consumer bus. Send accepts Uint8Array; responses retain Gateway wire base64. */
import { list, name, objectOf, plain, signalOf } from './gateway-rest.mjs';

function deliveryIds(ids) {
  if (!Array.isArray(ids) || !ids.length) throw new TypeError('expected nonempty delivery IDs');
  return Array.from(ids, id => name(id, 'delivery ID'));
}

export class Bus {
  #request;
  constructor(request) { this.#request = request; }

  async #call(operation, body, options) {
    const signal = signalOf(options);
    for (const k of ['ttlMs', 'leaseMs', 'limit', 'cursor']) {
      const v = body[k];
      if (v !== undefined && (!Number.isSafeInteger(v) || v < (k === 'cursor' ? 0 : 1))) {
        throw new TypeError('invalid ' + k);
      }
    }
    for (const k of ['key', 'contentType', 'idempotencyKey', 'group']) {
      if (body[k] !== undefined) name(body[k], k);
    }
    return objectOf(await this.#request('POST', '/bus/' + operation, { body, signal }));
  }

  async register(consumer, options = {}) {
    return this.#call('register', { name: name(consumer, 'name'), ttlMs: options.ttlMs }, options);
  }

  async create(channel, channelType, options) {
    if (!['normal', 'ephemeral'].includes(channelType)) throw new TypeError('invalid channel type');
    return this.#call('create', { channel: name(channel, 'channel'), channelType }, options);
  }

  async subscribe(consumer, channel, options = {}) {
    return this.#call('subscribe', {
      name: name(consumer, 'name'), channel: name(channel, 'channel'), group: options.group,
    }, options);
  }

  async #send(destination, payload, options) {
    if (!(payload instanceof Uint8Array)) throw new TypeError('payload must be Uint8Array');
    const { ttlMs, headers, contentType, idempotencyKey, key } = options;
    if (headers !== undefined && !plain(headers)) throw new TypeError('headers must be an object');
    return this.#call('send', {
      ...destination, payload: Buffer.from(payload).toString('base64'), ttlMs, headers, contentType, idempotencyKey, key,
    }, options);
  }

  async send(to, payload, options = {}) {
    return this.#send({ to: name(to, 'to') }, payload, options);
  }

  async publish(channel, payload, options = {}) {
    return this.#send({ channel: name(channel, 'channel') }, payload, options);
  }

  async receive(consumer, options = {}) {
    const { channel, leaseMs, limit, cursor } = options;
    if (consumer === undefined && channel === undefined) throw new TypeError('consumer or channel required');
    const page = await this.#call('receive', {
      name: consumer === undefined ? undefined : name(consumer, 'name'),
      channel: channel === undefined ? undefined : name(channel, 'channel'), leaseMs, limit, cursor,
    }, options);
    list(page.deliveries);
    return page;
  }

  async ack(consumer, options) {
    const { ids, cursor } = options;
    if ((ids === undefined) === (cursor === undefined)) throw new TypeError('choose ids or cursor');
    return this.#call('ack', {
      name: name(consumer, 'name'), ids: ids === undefined ? undefined : deliveryIds(ids), cursor,
    }, options);
  }

  async nack(consumer, ids, options) {
    return this.#call('nack', { name: name(consumer, 'name'), ids: deliveryIds(ids) }, options);
  }

  async dlq(consumer, action, options = {}) {
    const { ids, all = false, limit, cursor } = options;
    if (!['list', 'peek', 'requeue', 'discard', 'expire'].includes(action) || typeof all !== 'boolean') {
      throw new TypeError('invalid dead-letter action or all flag');
    }
    const selected = ids === undefined ? undefined : deliveryIds(ids);
    if (action === 'list') {
      if (selected || all) throw new TypeError('list takes only cursor and limit');
    } else if (all === Boolean(selected) || (action === 'peek' && selected?.length !== 1)
        || limit !== undefined || cursor !== undefined) {
      throw new TypeError('select one ID for peek, or explicit IDs or all:true for mutations');
    }
    return this.#call('dlq', {
      name: name(consumer, 'name'), action, ids: selected, all: all || undefined, limit, cursor,
    }, options);
  }
}
