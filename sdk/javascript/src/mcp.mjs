/** MCP tools through the Gateway: call tools, and provide tools of your own.
 * Client half: one JSON-RPC 2.0 POST to /api/mcp per call with the caller's bearer token.
 * The Gateway resolves the token to the caller's verified Principal; nothing is retried.
 * Provider half: `mcp.tool(name, options, handler)` declares a tool and `mcp.serve(providerId)`
 * publishes the declared tools through /api/v1/mcp/providers and answers calls until stopped.
 * A handler is called as `handler(args, ctx)`; ctx carries the hub-verified caller, the
 * request id, the deadline and an AbortSignal.
 * Reached as `client.mcp`; wire cases live in sdk/fixtures/mcp.v1.json.
 */
// index.mjs imports this module and this module imports index.mjs's error classes. The cycle
// is safe: neither module touches the other's bindings while it is being evaluated.
import { GatewayError, McpProviderError, ProtocolError, TransportError } from './index.mjs';

const MAX_BYTES = 8 * 1024 * 1024;
const MAX_PAGES = 100;
// The hub caps one tool call at 60 s; leave headroom for the Gateway hop.
const DEADLINE_MS = 65_000;
const object = value => value !== null && typeof value === 'object' && !Array.isArray(value);
function name(value, what) {
  if (typeof value !== 'string' || !value.trim() || Buffer.byteLength(value, 'utf8') > 4096 || /[\u0000-\u001f]/u.test(value)) throw new TypeError(`${what} must be a nonempty bounded string`);
  return value;
}

// Provider half. Grammar and limits follow nexus-mcp-hub types.rs/dynamic.rs.
const PROVIDER_ID = /^[a-z][a-z0-9_]{0,31}$/u;
const TOOL_ID = /^[A-Za-z0-9_-]{1,64}$/u;
const REQUEST_ID = /^[A-Za-z0-9_.:-]{1,128}$/u;
const EFFECTS = ['read', 'write', 'destructive', 'admin'];
const MAX_TOOL_TIMEOUT_MS = 60_000;
const MAX_LEASE_TTL_SEC = 300;
const MAX_RESULT_BYTES = 2 * 1024 * 1024;
const MAX_ERROR_TEXT = 1000;
const POLL_WAIT_MS = 25_000;
// The Gateway allows 35 s for one hub long-poll; leave headroom.
const POLL_DEADLINE_MS = 40_000;
const UNREGISTER_DEADLINE_MS = 5_000;
const MAX_BACKOFF_MS = 30_000;

/** The Gateway answered with a JSON-RPC error (unknown tool, bad arguments, provider offline...). */
export class McpError extends Error {
  constructor(code, message, data) { super(`MCP returned error ${code}: ${message}`); this.name = 'McpError'; this.code = code; this.remoteMessage = message; this.data = data; }
}

export class Mcp {
  #gateway; #token; #fetch; #isClosed; #active; #provider; #nextId = 1; #tools = new Map(); #serving = false;
  /** @internal Constructed by Client; use `client.mcp`. */
  constructor({ gateway, token, fetch, isClosed, active, provider }) {
    this.#gateway = gateway; this.#token = token; this.#fetch = fetch; this.#isClosed = isClosed; this.#active = active; this.#provider = provider;
  }

  async #rpc(method, params, signal) {
    if (this.#isClosed()) throw new Error('client is closed');
    const id = this.#nextId++;
    const controller = new AbortController(); this.#active.add(controller);
    let timedOut = false;
    const timeout = setTimeout(() => { timedOut = true; controller.abort(); }, DEADLINE_MS); timeout.unref?.();
    const combined = signal ? AbortSignal.any([signal, controller.signal]) : controller.signal;
    let reader, reply;
    try {
      let response;
      try {
        response = await this.#fetch(`${this.#gateway}/api/mcp`, { method: 'POST', credentials: 'omit', redirect: 'manual', signal: combined,
          headers: { Authorization: `Bearer ${this.#token}`, Accept: 'application/json', 'Content-Type': 'application/json' },
          body: JSON.stringify({ jsonrpc: '2.0', id, method, params }) });
      } catch (error) {
        if (timedOut) throw new Error('Gateway deadline exceeded; a tool call may still have run; not retried', { cause: error });
        throw error;
      }
      if (response.status !== 200) { await response.body?.cancel(); throw new GatewayError(response.status); }
      if (!response.body) throw new ProtocolError('missing MCP response');
      reader = response.body.getReader(); const chunks = []; let bytes = 0;
      for (;;) {
        const { done, value } = await reader.read(); if (done) break;
        bytes += value.byteLength; if (bytes > MAX_BYTES) throw new ProtocolError('Gateway response exceeds byte limit');
        chunks.push(value);
      }
      const merged = new Uint8Array(bytes); let offset = 0;
      for (const chunk of chunks) { merged.set(chunk, offset); offset += chunk.byteLength; }
      try { reply = JSON.parse(new TextDecoder('utf-8', { fatal: true }).decode(merged)); }
      catch { throw new ProtocolError('invalid MCP JSON response'); }
    } finally {
      if (reader) { try { await reader.cancel(); } finally { reader.releaseLock(); } }
      clearTimeout(timeout); this.#active.delete(controller);
    }
    if (!object(reply) || reply.jsonrpc !== '2.0' || reply.id !== id) throw new ProtocolError('unexpected MCP response envelope');
    if (Object.hasOwn(reply, 'error')) {
      const error = reply.error;
      if (Object.hasOwn(reply, 'result') || !object(error) || !Number.isInteger(error.code) || typeof error.message !== 'string') throw new ProtocolError('unexpected MCP error shape');
      throw new McpError(error.code, error.message, error.data);
    }
    if (!object(reply.result)) throw new ProtocolError('unexpected MCP response envelope');
    return reply.result;
  }

  /** Every tool the caller may call, in MCP tools/list shape. Follows nextCursor. */
  async tools({ signal } = {}) {
    const tools = []; let params = {};
    for (let page = 0; page < MAX_PAGES; page += 1) {
      const result = await this.#rpc('tools/list', params, signal);
      if (!Array.isArray(result.tools) || result.tools.some(tool => !object(tool) || typeof tool.name !== 'string')) throw new ProtocolError('unexpected tools/list shape');
      tools.push(...result.tools);
      if (result.nextCursor === undefined || result.nextCursor === null) return tools;
      if (typeof result.nextCursor !== 'string' || !result.nextCursor) throw new ProtocolError('unexpected tools/list cursor');
      params = { cursor: result.nextCursor };
    }
    throw new ProtocolError(`tools/list did not finish within ${MAX_PAGES} pages`);
  }

  /** Call one tool by wire name. Returns the MCP CallToolResult; a tool that ran and failed has
   * `isError: true`, a call the Gateway refused throws McpError. */
  async call(toolName, args, { idempotencyKey, signal } = {}) {
    const params = { name: name(toolName, 'name'), arguments: {} };
    if (args !== undefined && args !== null) {
      if (!object(args)) throw new TypeError('arguments must be an object');
      params.arguments = args;
    }
    if (idempotencyKey !== undefined) params._meta = { idempotencyKey: name(idempotencyKey, 'idempotencyKey') };
    const result = await this.#rpc('tools/call', params, signal);
    if (!Array.isArray(result.content) || (Object.hasOwn(result, 'isError') && typeof result.isError !== 'boolean')) throw new ProtocolError('unexpected tools/call shape');
    return result;
  }

  /** Declare a tool for serve(): `tool(name, options?, handler)`. The handler is called as
   * `handler(args, ctx)` and may return a string (text content), a plain object
   * (structuredContent plus its JSON as text), an MCP-shaped `{content: [...], isError?,
   * structuredContent?}` (passed through), null/undefined (no content) or any other JSON value
   * (its JSON as text). A throw becomes an isError result carrying only the error's message.
   * `name` must match [A-Za-z0-9_-]{1,64} without `__`; inputSchema defaults to {type: 'object'}. */
  tool(toolName, options, handler) {
    if (typeof options === 'function' && handler === undefined) { handler = options; options = {}; }
    options ??= {};
    if (typeof toolName !== 'string' || !TOOL_ID.test(toolName) || toolName.includes('__')) throw new TypeError('tool name must match [A-Za-z0-9_-]{1,64} and must not contain "__"');
    if (!object(options)) throw new TypeError('options must be an object');
    if (typeof handler !== 'function') throw new TypeError('a tool handler must be a function');
    const { description = '', inputSchema = { type: 'object' }, outputSchema, effect = 'read', title, annotations, timeoutMs } = options;
    if (typeof description !== 'string') throw new TypeError('description must be a string');
    if (!EFFECTS.includes(effect)) throw new TypeError(`effect must be one of ${EFFECTS.join(', ')}`);
    if (title !== undefined) name(title, 'title');
    if (timeoutMs !== undefined && (!Number.isSafeInteger(timeoutMs) || timeoutMs < 1 || timeoutMs > MAX_TOOL_TIMEOUT_MS)) throw new TypeError(`timeoutMs must be an integer from 1 to ${MAX_TOOL_TIMEOUT_MS}`);
    const decl = { id: toolName, description, effect };
    if (title !== undefined) decl.title = title;
    for (const [key, value] of Object.entries({ inputSchema, outputSchema, annotations })) {
      if (value === undefined) continue;
      if (!object(value)) throw new TypeError(`${key} must be an object`);
      decl[key] = jsonCopy(value, key);
    }
    if (timeoutMs !== undefined) decl.timeoutMs = timeoutMs;
    if (this.#serving) throw new Error('declare tools before serve()');
    if (this.#tools.has(toolName)) throw new TypeError(`tool '${toolName}' is already declared`);
    this.#tools.set(toolName, { handler, decl });
    return this;
  }

  /** Publish the declared tools as provider `providerId` and answer calls until stopped.
   * Registers, renews the lease every leaseTtlSec / 3 seconds, long-polls for calls and runs at
   * most `concurrency` handlers at once, each bounded by the call's deadline. When the hub forgets
   * the registration (HTTP 410, or 404 after a Gateway restart) it registers again and continues.
   * Resolves when `signal` aborts or the client closes, after aborting handlers in flight and
   * deleting the registration best-effort; rejects with McpProviderError on a refusal that
   * registering again cannot fix. */
  async serve(providerId, { signal, displayName, version, leaseTtlSec = 30, concurrency = 8 } = {}) {
    if (typeof providerId !== 'string' || !PROVIDER_ID.test(providerId)) throw new TypeError('providerId must match ^[a-z][a-z0-9_]{0,31}$');
    displayName = displayName === undefined ? providerId : name(displayName, 'displayName');
    if (version !== undefined) name(version, 'version');
    if (!Number.isSafeInteger(leaseTtlSec) || leaseTtlSec < 1 || leaseTtlSec > MAX_LEASE_TTL_SEC) throw new TypeError(`leaseTtlSec must be an integer from 1 to ${MAX_LEASE_TTL_SEC}`);
    if (!Number.isSafeInteger(concurrency) || concurrency < 1) throw new TypeError('concurrency must be a positive integer');
    if (signal !== undefined && !(signal instanceof AbortSignal)) throw new TypeError('signal must be an AbortSignal');
    if (!this.#tools.size) throw new TypeError('declare at least one tool with mcp.tool() before serve()');
    if (this.#serving) throw new Error('this Mcp is already serving');
    const owned = this.#provider.own();
    const stop = signal ? AbortSignal.any([signal, owned.signal]) : owned.signal;
    const registerBody = { providerId, displayName, leaseTtlSec, invoke: { transport: 'pull' }, tools: [...this.#tools.values()].map(tool => tool.decl) };
    if (version !== undefined) registerBody.version = version;
    this.#serving = true;
    try {
      await new ProviderRun(this.#provider.request, providerId, registerBody, new Map(this.#tools), leaseTtlSec, concurrency).run(stop);
    } finally {
      this.#serving = false; owned.finish();
    }
  }
}

function jsonCopy(value, what) {
  let text;
  try { text = JSON.stringify(value); } catch { throw new TypeError(`${what} must be JSON`); }
  if (text === undefined) throw new TypeError(`${what} must be JSON`);
  return JSON.parse(text);
}
const textContent = text => [{ type: 'text', text }];
const pretty = value => { const text = JSON.stringify(value, null, 2); if (text === undefined) throw new TypeError('not JSON'); return text; };
const errorText = error => String((error instanceof Error ? error.message || error.name : String(error)) || 'tool failed').slice(0, MAX_ERROR_TEXT);
const refusal = (code, message) => ({ isError: true, error: { code, message } });
const transient = status => status === 408 || status === 429 || status >= 500;

/** Map a handler's return value to the result body (without registrationId). */
function toolResult(value) {
  if (typeof value === 'string') return { content: textContent(value), isError: false };
  if (value === null || value === undefined) return { content: [], isError: false };
  if (object(value) && Array.isArray(value.content)) {
    const result = { content: jsonCopy(value.content, 'content'), isError: value.isError === true };
    if (Object.hasOwn(value, 'structuredContent')) result.structuredContent = jsonCopy(value.structuredContent, 'structuredContent');
    return result;
  }
  if (object(value)) return { content: textContent(pretty(value)), isError: false, structuredContent: jsonCopy(value, 'result') };
  return { content: textContent(pretty(value)), isError: false };
}

/** Resolves true after `ms`, or false as soon as `signal` aborts. */
function sleep(ms, signal) {
  return new Promise(resolve => {
    if (signal.aborted) { resolve(false); return; }
    const done = ok => { clearTimeout(timer); signal.removeEventListener('abort', aborted); resolve(ok); };
    const aborted = () => done(false);
    const timer = setTimeout(() => done(true), ms);
    signal.addEventListener('abort', aborted, { once: true });
  });
}

class Slots {
  #free; #waiters = [];
  constructor(count) { this.#free = count; }
  /** Resolves true with a slot, or false when `signal` aborts first. */
  acquire(signal) {
    if (this.#free > 0) { this.#free -= 1; return Promise.resolve(true); }
    return new Promise(resolve => {
      const waiter = () => { signal.removeEventListener('abort', aborted); resolve(true); };
      const aborted = () => { this.#waiters.splice(this.#waiters.indexOf(waiter), 1); resolve(false); };
      this.#waiters.push(waiter); signal.addEventListener('abort', aborted, { once: true });
    });
  }
  release() { const next = this.#waiters.shift(); if (next) next(); else this.#free += 1; }
}

/** One serve() run: registration, lease renewal, polling and dispatch. */
class ProviderRun {
  constructor(request, providerId, registerBody, tools, leaseTtlSec, concurrency) {
    this.request = request; this.providerId = providerId; this.registerBody = registerBody; this.tools = tools;
    this.leaseTtlSec = leaseTtlSec; this.slots = new Slots(concurrency);
    this.base = `/mcp/providers/${providerId}`;
    this.registrationId = undefined;
    // True from a registration until the hub first answers a heartbeat or poll for it.
    this.unproven = false;
    this.reregistering = undefined;
    this.inflight = new Set();
  }

  static refused(status, body) {
    const error = object(body) && object(body.error) ? body.error : {};
    return new McpProviderError(status, typeof error.code === 'string' ? error.code : undefined, typeof error.message === 'string' ? error.message : undefined);
  }

  async run(stop) {
    try { await this.register(stop); } catch (error) { if (stop.aborted) return; throw error; }
    const halt = new AbortController();
    const signal = AbortSignal.any([stop, halt.signal]);
    let fatal;
    const fail = error => { if (!signal.aborted) { fatal = error; halt.abort(); } };
    await Promise.all([this.heartbeat(signal).catch(fail), this.poll(signal).catch(fail)]);
    // Handlers see the abort through ctx.signal; their runs settle without waiting for the handler.
    await Promise.allSettled([...this.inflight]);
    await this.unregister();
    if (fatal) throw fatal;
  }

  async register(signal) {
    const { status, body } = await this.request('POST', '/mcp/providers', { body: this.registerBody, signal });
    if (status !== 200) throw ProviderRun.refused(status, body);
    if (!object(body) || typeof body.registrationId !== 'string' || !body.registrationId) throw new ProtocolError('unexpected provider registration shape');
    this.registrationId = body.registrationId; this.unproven = true;
  }

  /** The hub no longer knows `stale`: register again, once per lost registration. */
  reregister(stale, signal) {
    this.reregistering = (this.reregistering ?? Promise.resolve()).catch(() => {}).then(async () => {
      if (this.registrationId !== stale || signal.aborted) return;
      if (this.unproven) throw new McpProviderError(410, 'provider_gone', 'the registration was lost before the hub ever answered for it');
      try { await this.register(signal); } catch (error) {
        if (!(error instanceof McpProviderError) || error.statusCode !== 409 || error.code !== 'provider_conflict') throw error;
        // After a Gateway restart the hub still holds the old lease, and the Gateway no longer
        // knows it is ours. Wait for that lease to lapse, then try once more.
        if (await sleep((this.leaseTtlSec + 1) * 1000, signal)) await this.register(signal);
      }
    });
    return this.reregistering;
  }

  async unregister() {
    if (this.registrationId === undefined) return;
    try {
      await this.request('DELETE', this.base, { query: { registrationId: this.registrationId }, deadlineMs: UNREGISTER_DEADLINE_MS, final: true });
    } catch { /* best-effort: the lease lapses on its own */ }
  }

  async heartbeat(signal) {
    const interval = this.leaseTtlSec * 1000 / 3;
    let delay = interval;
    while (await sleep(delay, signal)) {
      const stale = this.registrationId;
      delay = interval;
      let status, body;
      try {
        ({ status, body } = await this.request('POST', `${this.base}/heartbeat`, { body: { registrationId: stale, leaseTtlSec: this.leaseTtlSec }, signal }));
      } catch (error) {
        if (signal.aborted) return;
        if (error instanceof TransportError || error instanceof ProtocolError) { delay = Math.min(1000, interval); continue; }
        throw error;
      }
      if (status === 200) { if (this.registrationId === stale) this.unproven = false; }
      else if (status === 404 || status === 410) await this.reregister(stale, signal);
      else if (transient(status)) delay = Math.min(1000, interval);
      else throw ProviderRun.refused(status, body);
    }
  }

  async poll(signal) {
    let backoff = 0;
    while (await this.slots.acquire(signal)) {
      let handedOff = false;
      try {
        const stale = this.registrationId;
        let status, body;
        try {
          ({ status, body } = await this.request('POST', `${this.base}/invocations/poll`, { query: { waitMs: String(POLL_WAIT_MS) }, body: { registrationId: stale }, signal, deadlineMs: POLL_DEADLINE_MS }));
        } catch (error) {
          if (signal.aborted) return;
          if (!(error instanceof TransportError || error instanceof ProtocolError)) throw error;
        }
        if (status === 200 || status === 204) {
          backoff = 0;
          if (this.registrationId === stale) this.unproven = false;
          if (status === 200) { handedOff = true; this.dispatch(body, signal); }
        } else if (status === 404 || status === 410) await this.reregister(stale, signal);
        else if (status === undefined || transient(status)) {
          backoff = Math.min(MAX_BACKOFF_MS, backoff * 2 || 1000);
          await sleep(backoff, signal);
        } else throw ProviderRun.refused(status, body);
      } finally {
        if (!handedOff) this.slots.release();
      }
    }
  }

  /** Run one invocation; the run owns one concurrency slot until its result is posted. */
  dispatch(payload, signal) {
    const run = this.invoke(payload, signal).catch(() => {}).finally(() => { this.inflight.delete(run); this.slots.release(); });
    this.inflight.add(run);
  }

  async invoke(payload, stop) {
    const requestId = object(payload) ? payload.requestId : undefined;
    if (typeof requestId !== 'string' || !REQUEST_ID.test(requestId)) return;
    const registrationId = typeof payload.registrationId === 'string' && payload.registrationId ? payload.registrationId : this.registrationId;
    let result;
    try { result = await this.execute(payload, registrationId, stop); }
    catch (error) { result = { content: textContent(errorText(error)), isError: true }; }
    if (result === undefined || stop.aborted) return;
    await this.postResult(requestId, registrationId, result);
  }

  async execute(payload, registrationId, stop) {
    const toolId = payload.toolId;
    const tool = typeof toolId === 'string' ? this.tools.get(toolId) : undefined;
    if (!tool) return refusal('unknown_tool', typeof toolId === 'string' ? `unknown tool '${toolId}'` : 'unknown tool');
    const args = payload.arguments ?? {};
    if (!object(args)) return refusal('invalid_arguments', 'arguments must be a JSON object');
    const deadline = Number.isSafeInteger(payload.deadlineAtMs) ? payload.deadlineAtMs : undefined;
    const timedOut = { content: textContent(`tool '${toolId}' did not finish before its deadline`), isError: true };
    const remaining = deadline === undefined ? undefined : deadline - Date.now();
    if (remaining !== undefined && remaining <= 0) return timedOut;
    const controller = new AbortController();
    const ctx = Object.freeze({
      caller: object(payload.caller) ? payload.caller : {}, requestId: payload.requestId, toolId, providerId: this.providerId, registrationId,
      deadlineAtMs: deadline, timeoutMs: Number.isSafeInteger(payload.timeoutMs) ? payload.timeoutMs : undefined,
      idempotencyKey: typeof payload.idempotencyKey === 'string' ? payload.idempotencyKey : undefined,
      mcpSessionId: typeof payload.mcpSessionId === 'string' ? payload.mcpSessionId : undefined,
      signal: controller.signal,
    });
    const TIMEOUT = Symbol('timeout'), STOPPED = Symbol('stopped');
    let timer, onStop;
    const limits = [new Promise(resolve => { onStop = () => resolve(STOPPED); stop.addEventListener('abort', onStop, { once: true }); if (stop.aborted) onStop(); })];
    if (remaining !== undefined) limits.push(new Promise(resolve => { timer = setTimeout(() => resolve(TIMEOUT), remaining); }));
    try {
      const outcome = await Promise.race([
        Promise.resolve().then(() => tool.handler(args, ctx)).then(value => ({ value }), error => ({ error })),
        ...limits,
      ]);
      if (outcome === STOPPED) { controller.abort(stop.reason); return undefined; }
      if (outcome === TIMEOUT) { controller.abort(new Error('tool deadline passed')); return timedOut; }
      if (Object.hasOwn(outcome, 'error')) return { content: textContent(errorText(outcome.error)), isError: true };
      try { return toolResult(outcome.value); } catch { return { content: textContent(`tool '${toolId}' returned a value that is not JSON`), isError: true }; }
    } finally {
      clearTimeout(timer); stop.removeEventListener('abort', onStop);
    }
  }

  async postResult(requestId, registrationId, result) {
    let body = { registrationId, ...result };
    if (Buffer.byteLength(JSON.stringify(body), 'utf8') > MAX_RESULT_BYTES) body = { registrationId, isError: true, content: textContent(`tool result exceeds ${MAX_RESULT_BYTES} bytes`) };
    try {
      await this.request('POST', `${this.base}/invocations/${encodeURIComponent(requestId)}/result`, { body });
    } catch { /* an expired or undeliverable result never stops the provider */ }
  }
}
