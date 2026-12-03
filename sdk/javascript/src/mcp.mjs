/** MCP tools through the Gateway: list the tools the caller can see and call one.
 * Client half only: one JSON-RPC 2.0 POST to /api/mcp per call with the caller's bearer token.
 * The Gateway resolves the token to the caller's verified Principal; nothing is retried.
 * Providing tools is not here yet: the Gateway does not expose the hub's provider registry.
 * Reached as `client.mcp`; wire cases live in sdk/fixtures/mcp.v1.json.
 */
// index.mjs imports this module and this module imports index.mjs's error classes. The cycle
// is safe: neither module touches the other's bindings while it is being evaluated.
import { GatewayError, ProtocolError } from './index.mjs';

const MAX_BYTES = 8 * 1024 * 1024;
const MAX_PAGES = 100;
// The hub caps one tool call at 60 s; leave headroom for the Gateway hop.
const DEADLINE_MS = 65_000;
const object = value => value !== null && typeof value === 'object' && !Array.isArray(value);
function name(value, what) {
  if (typeof value !== 'string' || !value.trim() || Buffer.byteLength(value, 'utf8') > 4096 || /[\u0000-\u001f]/u.test(value)) throw new TypeError(`${what} must be a nonempty bounded string`);
  return value;
}

/** The Gateway answered with a JSON-RPC error (unknown tool, bad arguments, provider offline...). */
export class McpError extends Error {
  constructor(code, message, data) { super(`MCP returned error ${code}: ${message}`); this.name = 'McpError'; this.code = code; this.remoteMessage = message; this.data = data; }
}

export class Mcp {
  #gateway; #token; #fetch; #isClosed; #active; #nextId = 1;
  /** @internal Constructed by Client; use `client.mcp`. */
  constructor({ gateway, token, fetch, isClosed, active }) {
    this.#gateway = gateway; this.#token = token; this.#fetch = fetch; this.#isClosed = isClosed; this.#active = active;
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
}
