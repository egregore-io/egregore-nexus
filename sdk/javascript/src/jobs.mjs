/**
 * Scheduled reminder jobs client over `/api/v1/jobs`.
 */
function requireJobId(id) {
  if (typeof id !== 'string' || !id.trim()) {
    throw new TypeError('job id must be a nonempty string');
  }
  return encodeURIComponent(id.trim());
}

export class Jobs {
  #request;

  constructor(request) {
    this.#request = request;
  }

  async list(options) {
    const res = await this.#request('GET', '/jobs', options);
    return res?.jobs ?? [];
  }

  async get(id, options) {
    const res = await this.#request('GET', `/jobs/${requireJobId(id)}`, options);
    return res?.job ?? null;
  }

  async create(input, options) {
    const res = await this.#request('POST', '/jobs', { ...options, body: input });
    return res?.job;
  }

  async update(id, patch, options) {
    const res = await this.#request('PATCH', `/jobs/${requireJobId(id)}`, {
      ...options,
      body: patch,
    });
    return res?.job;
  }

  async delete(id, options) {
    return this.#request('DELETE', `/jobs/${requireJobId(id)}`, options);
  }

  async pause(id, options) {
    const res = await this.#request('POST', `/jobs/${requireJobId(id)}/pause`, {
      ...options,
      body: {},
    });
    return res?.job;
  }

  async resume(id, options) {
    const res = await this.#request('POST', `/jobs/${requireJobId(id)}/resume`, {
      ...options,
      body: {},
    });
    return res?.job;
  }

  async runNow(id, options) {
    return this.#request('POST', `/jobs/${requireJobId(id)}/run`, {
      ...options,
      body: {},
    });
  }

  async runs(id, { limit, signal } = {}) {
    const query = limit != null ? { limit: String(limit) } : undefined;
    const res = await this.#request('GET', `/jobs/${requireJobId(id)}/runs`, { query, signal });
    return res?.runs ?? [];
  }
}
