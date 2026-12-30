import { parseGatewayJson } from './gateway-rest.mjs';
/** Exact-session native ACP configuration over the Nexus Gateway.
 * No model inventory, credential bootstrap, alternate agent or mutation replay.
 */
import { randomUUID } from 'node:crypto';
import { AcpChannel } from './acp-channel.mjs';
import { Messaging, DEADLINE_MS, readGatewayJson } from './messaging.mjs';
export { Messaging } from './messaging.mjs';
import { Bus } from './bus.mjs';
export { Bus } from './bus.mjs';
import { Jobs } from './jobs.mjs';
export { Jobs } from './jobs.mjs';
import { Notifications } from './notifications.mjs';
export { Notifications } from './notifications.mjs';
import { Agents } from './agents.mjs';
export { Agents, AUTO_REPLY_MODES } from './agents.mjs';
import { bindIdentities } from './identities.mjs';
export { bindIdentities, Identities, IdentityError, IDENTITY_KINDS } from './identities.mjs';
import { Mcp } from './mcp.mjs';
export { AcpChannel, AcpChannelError, AcpRemoteError } from './acp-channel.mjs';
export { NEXUS_SESSION_METHODS, nexusExtensions, nexusSessionEvent } from './acp-extensions.mjs';
export { JsonNumber, AcpProtocolError, parseAcpJson, parseAcpMessage, stringifyAcpJson } from './acp-json.mjs';
export { Mcp, McpError } from './mcp.mjs';
export {
  ImAdapter,
  createImAdapter,
  receipt as imReceipt,
  retry as imRetry,
  uncertain as imUncertain,
  reject as imReject,
  TRANSPORT_PROTOCOL_VERSION,
  TRANSPORT_MAX_FRAME_BYTES,
} from './im.mjs';
export {
  HOOK_LAYERS,
  HOOK_TIERS,
  BLOCK_LEVELS,
  ON_FAILURE_MODES,
  KNOWN_HARNESSES,
  CAPABILITY_TABLE,
  UnsupportedHookCombinationError,
  getCapabilities,
  validateHookSpec,
  supportsHook,
  ModelTrafficDecision,
  createHookVerdictReceipt,
  HookRegistry,
  registerHook,
  busHook,
  toolHook,
  modelHook,
  exportHookManifest,
  ProxyHookClient,
} from './hooks.mjs';

/** A non-success Gateway answer. `code` and `remoteMessage` come from the Gateway's
 * `{"error": {"code", "message"}}` body when it has one, else they are undefined. */
export class GatewayError extends Error {
  constructor(statusCode, code, message) {
    super(message ? `Gateway returned HTTP ${statusCode} (${code}): ${message}; not retried` : `Gateway returned HTTP ${statusCode}; not retried`);
    this.name = 'GatewayError'; this.statusCode = statusCode; this.code = code; this.remoteMessage = message;
  }
  /** Build from a parsed error body; anything not shaped `{"error": {...}}` adds no detail. */
  static fromBody(statusCode, body) {
    const error = body && typeof body === 'object' && !Array.isArray(body) && body.error && typeof body.error === 'object' && !Array.isArray(body.error) ? body.error : {};
    return new this(statusCode, typeof error.code === 'string' ? error.code : undefined, typeof error.message === 'string' ? error.message : undefined);
  }
}
/** An error body is read only up to this many bytes, and for at most this long, for its code and message. */
const MAX_ERROR_BODY_BYTES = 64 * 1024;
const ERROR_BODY_DEADLINE_MS = 1000;
async function gatewayErrorFrom(response) {
  const reader = response.body?.getReader?.();
  if (!reader) return new GatewayError(response.status);
  const parts = []; let size = 0;
  let timer;
  const expired = new Promise(resolve => { timer = setTimeout(() => resolve(null), ERROR_BODY_DEADLINE_MS); });
  try {
    for (;;) {
      const next = await Promise.race([reader.read(), expired]);
      if (next === null) return new GatewayError(response.status);
      const { done, value } = next;
      if (done) break;
      size += value.byteLength;
      if (size > MAX_ERROR_BODY_BYTES) return new GatewayError(response.status);
      parts.push(value);
    }
    const bytes = new Uint8Array(size); let at = 0;
    for (const part of parts) { bytes.set(part, at); at += part.byteLength; }
    // The same strict decoder as success bodies: duplicate keys, bad UTF-8 or bad JSON add no detail.
    return GatewayError.fromBody(response.status, parseGatewayJson(bytes) ?? undefined);
  } catch {
    return new GatewayError(response.status);
  } finally {
    clearTimeout(timer);
    // The status is known: closing the body must not extend the error budget.
    reader.cancel().catch(() => {});
    try { reader.releaseLock(); } catch { /* a read is still pending; cancel settles it */ }
  }
}
export class ProtocolError extends Error { constructor(message) { super(message); this.name = 'ProtocolError'; } }
/** The Gateway refused a provider request in `mcp.serve()` (conflict, forbidden, bad declaration...). */
export class McpProviderError extends GatewayError {
  constructor(statusCode, code, message) { super(statusCode, code, message); this.name = 'McpProviderError'; }
}
/** The Gateway was not reached or did not answer in time; a send may still have been accepted. Not retried. */
export class TransportError extends Error { constructor(message, options) { super(message, options); this.name = 'TransportError'; } }
export class AcpError extends Error {
  constructor(code, message, data) { super(`ACP returned error ${code}: ${message}`); this.name = 'AcpError'; this.code = code; this.data = data; }
}
const MAX_BYTES = 8 * 1024 * 1024;
const MESSAGING_OK = [200, 201, 202];
const object = value => value !== null && typeof value === 'object' && !Array.isArray(value);
function identifier(value, name) {
  if (typeof value !== 'string' || !value.trim() || Buffer.byteLength(value, 'utf8') > 4096 || /[\u0000-\u001f]/u.test(value)) throw new TypeError(`${name} must be a nonempty bounded identifier`);
  return value;
}

export class Client {
  #gateway; #token; #fetch; #closed = false; #active = new Set(); #duplex = new Set(); #closing;
  constructor(gateway, token, { fetch: fetchImpl = globalThis.fetch } = {}) {
    const url = new URL(gateway);
    if (!['http:', 'https:'].includes(url.protocol) || url.username || url.password || gateway.includes('?') || gateway.includes('#')) throw new TypeError('Gateway requires HTTP(S) without credentials, query or fragment');
    if (typeof token !== 'string' || !token || /[\r\n]/u.test(token)) throw new TypeError('a nonempty bearer token is required');
    if (typeof fetchImpl !== 'function') throw new TypeError('fetch is required');
    this.#gateway = gateway.replace(/\/+$/u, ''); this.#token = token; this.#fetch = fetchImpl;
    this.sessions = Object.freeze({ bind: (agentId, sessionId) => {
      identifier(agentId, 'agentId'); identifier(sessionId, 'sessionId');
      return Object.freeze({ acp: new SessionAcp(this, agentId, sessionId) });
    } });
    // Harness side: agent/runtime reads, launch and lifecycle over the same request closure, plus the
    // existing exact duplex bind and SessionAcp for ACP.
    this.agents = new Agents({
      request: (method, path, options) => this.#request(method, path, options),
      bind: (agentId, sessionId) => {
        identifier(agentId, 'agentId'); identifier(sessionId, 'expectedSessionId');
        return Object.freeze({ acp: Object.freeze({ connect: options => this.#connect(agentId, sessionId, options) }) });
      },
      session: (agentId, sessionId) => this.sessions.bind(agentId, sessionId).acp,
    });
    // Provider requests and serve() lifetimes go through Client-private closures, as Messaging does.
    this.mcp = new Mcp({ gateway: this.#gateway, token: this.#token, fetch: this.#fetch, isClosed: () => this.#closed, active: this.#active,
      provider: Object.freeze({ request: (method, path, options) => this.#providerRequest(method, path, options), own: () => this.#own() }) });
    // Typed bus calls; the request closure keeps the token private to this Client.
    this.messaging = new Messaging((method, path, options) => this.#request(method, path, options));
    // Which identity a name means, and sending to exactly that one.
    const { identities, send, sendCommand } = bindIdentities((method, path, options) => this.#request(method, path, options));
    this.identities = identities; this.send = send; this.sendCommand = sendCommand;
    this.bus = new Bus((method, path, options) => this.#request(method, path, options));
    this.jobs = new Jobs((method, path, options) => this.#request(method, path, options));
    this.notifications = new Notifications((method, path, options) => this.#request(method, path, options));
  }
  /** One `/api/v1` request for Messaging and Agents: bearer only, no cookies or redirects, 8 MiB cap, 35 s deadline, never retried. */
  async #request(method, path, { query, body, headers, signal } = {}) {
    if (this.#closed) throw new Error('client is closed');
    const controller = new AbortController(); this.#active.add(controller);
    let timedOut = false;
    const timeout = setTimeout(() => { timedOut = true; controller.abort(); }, DEADLINE_MS); timeout.unref?.();
    const combined = signal ? AbortSignal.any([signal, controller.signal]) : controller.signal;
    const url = new URL(`${this.#gateway}/api/v1${path}`);
    for (const [key, value] of Object.entries(query ?? {})) url.searchParams.set(key, value);
    try {
      const response = await this.#fetch(url, { method, credentials: 'omit', redirect: 'manual', signal: combined,
        headers: { ...headers, Authorization: `Bearer ${this.#token}`, Accept: 'application/json', ...(body === undefined ? {} : { 'Content-Type': 'application/json' }) },
        ...(body === undefined ? {} : { body: JSON.stringify(body) }) });
      if (!MESSAGING_OK.includes(response.status)) throw await gatewayErrorFrom(response);
      return await readGatewayJson(response);
    } catch (error) {
      if (error instanceof GatewayError || error instanceof ProtocolError) throw error;
      if (signal?.aborted) throw signal.reason;
      if (timedOut) throw new TransportError('Gateway deadline exceeded; a send may still have been accepted; not retried', { cause: error });
      if (this.#closed) throw new Error('client is closed', { cause: error });
      throw new TransportError('Gateway transport failed; a send may still have been accepted; not retried', { cause: error });
    } finally {
      clearTimeout(timeout); this.#active.delete(controller);
    }
  }
  /** One `/api/v1/mcp/providers` request for `mcp.serve()`: resolves `{status, body}` for any
   * non-redirect status (204/404/410 steer the serve loop). Bearer only, no cookies or redirects,
   * 8 MiB cap, never retried. `final` is the best-effort DELETE sent while `close()` joins serve(). */
  async #providerRequest(method, path, { query, body, signal, deadlineMs = 15_000, final = false } = {}) {
    if (this.#closed && !final) throw new Error('client is closed');
    const controller = new AbortController(); if (!final) this.#active.add(controller);
    let timedOut = false;
    const timeout = setTimeout(() => { timedOut = true; controller.abort(); }, deadlineMs); timeout.unref?.();
    const combined = signal ? AbortSignal.any([signal, controller.signal]) : controller.signal;
    const url = new URL(`${this.#gateway}/api/v1${path}`);
    for (const [key, value] of Object.entries(query ?? {})) url.searchParams.set(key, value);
    try {
      const response = await this.#fetch(url, { method, credentials: 'omit', redirect: 'manual', signal: combined,
        headers: { Authorization: `Bearer ${this.#token}`, Accept: 'application/json', ...(body === undefined ? {} : { 'Content-Type': 'application/json' }) },
        ...(body === undefined ? {} : { body: JSON.stringify(body) }) });
      if (response.status >= 300 && response.status < 400) { await response.body?.cancel(); return { status: response.status, body: null }; }
      let parsed = null;
      try { parsed = await readGatewayJson(response); }
      catch (error) { if (response.status >= 200 && response.status < 300) throw error; }
      return { status: response.status, body: parsed };
    } catch (error) {
      if (error instanceof ProtocolError) throw error;
      if (signal?.aborted) throw signal.reason;
      if (timedOut) throw new TransportError('Gateway deadline exceeded; not retried', { cause: error });
      if (this.#closed && !final) throw new Error('client is closed', { cause: error });
      throw new TransportError('Gateway transport failed; not retried', { cause: error });
    } finally {
      clearTimeout(timeout); this.#active.delete(controller);
    }
  }
  /** Joins one `mcp.serve()` run to close(): close aborts `signal` and waits for `finish()`. */
  #own() {
    if (this.#closed) throw new Error('client is closed');
    const controller = new AbortController(); let finish;
    const owned = { controller, done: new Promise(resolve => { finish = resolve; }) };
    this.#duplex.add(owned);
    return { signal: controller.signal, finish: () => { this.#duplex.delete(owned); finish(); } };
  }
  async #connect(agentId, sessionId, options = {}) {
    if (this.#closed) throw new Error('client is closed');
    const controller = new AbortController();
    let finish, external;
    const abort = () => controller.abort();
    const owned = { controller, done: new Promise(resolve => { finish = resolve; }) };
    // Register cleanup before reading any caller-owned options/getters: reentrant close must
    // fence this acquisition and include it in its join snapshot, even before a socket exists.
    this.#duplex.add(owned);
    void owned.done.then(() => {
      try { external?.removeEventListener('abort', abort); } finally { this.#duplex.delete(owned); }
    }).catch(() => {});
    try {
      external = options.signal;
      external?.addEventListener('abort', abort, { once: true }); if (external?.aborted) abort();
      const opening = AcpChannel.connect(this.#gateway, this.#token, agentId, sessionId, { ...options, signal: controller.signal });
      void opening.then(channel => channel.closed).then(finish, finish);
      return await opening;
    } catch (error) { finish(); throw error; }
  }
  close() {
    this.#closed = true; for (const request of this.#active) request.abort();
    for (const channel of this.#duplex) channel.controller.abort();
    return this.#closing ??= Promise.allSettled([...this.#duplex].map(channel => channel.done)).then(() => undefined);
  }
  async exchange(agentId, sessionId, route, body, signal) {
    if (this.#closed) throw new Error('client is closed');
    const controller = new AbortController(); this.#active.add(controller);
    const timeout = setTimeout(() => controller.abort(), 35_000); timeout.unref?.();
    const combined = signal ? AbortSignal.any([signal, controller.signal]) : controller.signal;
    const url = new URL(`${this.#gateway}/api/v1/sessions/${encodeURIComponent(sessionId)}/${route}`);
    url.searchParams.set('agentId', agentId); url.searchParams.set('expectedSessionId', sessionId);
    let reader;
    try {
      const response = await this.#fetch(url, { method: body === undefined ? 'GET' : 'POST', credentials: 'omit', redirect: 'manual', signal: combined,
        headers: { Authorization: `Bearer ${this.#token}`, Accept: 'application/json', ...(body === undefined ? {} : { 'Content-Type': 'application/json' }) },
        ...(body === undefined ? {} : { body: JSON.stringify(body) }) });
      if (![200, 204].includes(response.status)) { await response.body?.cancel(); throw new GatewayError(response.status); }
      if (response.headers.get('x-nexus-agent-id') !== agentId || response.headers.get('x-nexus-session-id') !== sessionId) {
        await response.body?.cancel(); throw new ProtocolError('ACP exact binding headers mismatch');
      }
      if (response.status === 204) {
        if (body?.method !== 'session/cancel' || Object.hasOwn(body, 'id')) throw new ProtocolError('unexpected ACP notification response');
        return undefined;
      }
      if (!response.body) throw new ProtocolError('missing ACP response');
      reader = response.body.getReader(); const chunks = []; let bytes = 0;
      for (;;) {
        const { done, value } = await reader.read(); if (done) break;
        bytes += value.byteLength; if (bytes > MAX_BYTES) throw new ProtocolError('ACP response exceeds byte limit');
        chunks.push(value);
      }
      const merged = new Uint8Array(bytes); let offset = 0;
      for (const chunk of chunks) { merged.set(chunk, offset); offset += chunk.byteLength; }
      try { return JSON.parse(new TextDecoder('utf-8', { fatal: true }).decode(merged)); }
      catch { throw new ProtocolError('invalid ACP JSON response'); }
    } finally {
      if (reader) { try { await reader.cancel(); } finally { reader.releaseLock(); } }
      clearTimeout(timeout); this.#active.delete(controller);
    }
  }
}

export class SessionAcp {
  #client; #agentId; #sessionId;
  constructor(client, agentId, sessionId) { this.#client = client; this.#agentId = agentId; this.#sessionId = sessionId; }
  #bound(value) {
    if (!object(value) || value.version !== 1 || !object(value.binding) || value.binding.agentId !== this.#agentId || value.binding.sessionId !== this.#sessionId ||
        typeof value.binding.runtimeId !== 'string' || !value.binding.runtimeId) throw new ProtocolError('ACP state source binding mismatch');
    return value;
  }
  async state({ signal } = {}) {
    const value = this.#bound(await this.#client.exchange(this.#agentId, this.#sessionId, 'config', undefined, signal));
    if (!['acp', 'headed', 'unsupported'].includes(value.backend) || !Number.isSafeInteger(value.revision) || value.revision < 0 ||
        !Array.isArray(value.methods) || value.methods.some(method => typeof method !== 'string') ||
        !(value.initialize === null || object(value.initialize)) ||
        !(value.session === null || (object(value.session) && typeof value.session.sessionId === 'string' && value.session.sessionId))) throw new ProtocolError('invalid ACP configuration envelope');
    return value;
  }
  async models({ signal } = {}) { return this.#bound(await this.#client.exchange(this.#agentId, this.#sessionId, 'models', undefined, signal)); }
  async #call(method, params, { signal, notification = false } = {}) {
    const request = { jsonrpc: '2.0', ...(notification ? {} : { id: `sdk_${randomUUID()}` }), method, params };
    const value = await this.#client.exchange(this.#agentId, this.#sessionId, 'acp', request, signal);
    if (notification && value === undefined) return;
    if (!object(value) || value.jsonrpc !== '2.0' || value.id !== (notification ? null : request.id) || Object.hasOwn(value, 'result') === Object.hasOwn(value, 'error')) throw new ProtocolError('ACP result envelope mismatch');
    if (Object.hasOwn(value, 'error')) {
      const error = value.error;
      if (!object(error) || !Number.isSafeInteger(error.code) || typeof error.message !== 'string') throw new ProtocolError('invalid ACP error');
      throw new AcpError(error.code, error.message, error.data);
    }
    if (notification) throw new ProtocolError('ACP notification unexpectedly returned a result');
    return value.result;
  }
  async initialize(options) { return this.#call('initialize', { protocolVersion: 1, clientCapabilities: {} }, options); }
  async setConfigOption(configId, value, options) {
    const result = await this.#call('session/set_config_option', { sessionId: this.#sessionId, configId: identifier(configId, 'configId'),
      ...(typeof value === 'boolean' ? { type: 'boolean', value } : { value: identifier(value, 'value') }) }, options);
    if (!object(result) || !Array.isArray(result.configOptions)) throw new ProtocolError('ACP setter did not return complete configOptions');
    return result;
  }
  async setMode(modeId, options) { return this.#call('session/set_mode', { sessionId: this.#sessionId, modeId: identifier(modeId, 'modeId') }, options); }
  async cancel(options = {}) { await this.#call('session/cancel', { sessionId: this.#sessionId }, { ...options, notification: true }); }
}

export {
  OperatorSessionLockedError,
  ProgramIdentity,
  ProgramIdentityError,
  canonicalTargetDigest,
  clearProgramCache,
  connectProgram,
  discoverOperatorSignerSocket,
  encodeOperatorProof,
  signOperatorAction,
  signOperatorActionProof,
} from './program.mjs';
export {
  DEFAULT_BACKOFF_MS,
  DEFAULT_MAX_FAILURES,
  FileJobStateStore,
  JobRunner,
  MemoryJobStateStore,
  createJobRunner,
  defineJob,
  makeJobIdempotencyKey,
  verbatimErrorText,
} from './job-runner.mjs';
export {
  CONTINUATION_MESSAGE,
  CYCLE_BUCKET_MS,
  DEFAULT_CONFIRMATION_TIMEOUT_MS,
  DEFAULT_LIFECYCLE_POLL_INTERVAL_MS,
  DEFAULT_LIFECYCLE_POLL_TIMEOUT_MS,
  FIRST_RETRY_OFFSET_MS,
  FileLimitStateStore,
  MAX_RESET_DELAY_MS,
  MemoryLimitStateStore,
  PROVIDER_LIMIT_JOB_ID,
  ProviderLimitRecovery,
  SECOND_RETRY_OFFSET_MS,
  computeCycleId,
  createProviderLimitRecovery,
  formatRecipientAvailabilityNotice,
  normalizeProviderRefusalEvent,
  parseResetDelayMs,
} from './provider-limit-recovery.mjs';
import { Nexus as LocalConnection } from './connection.mjs';
import { Nexus as ProxyListener } from './proxy/listen.mjs';

export class Nexus extends ProxyListener {
  static connect = LocalConnection.connect;
}

export { NexusObject } from './object.mjs';

export {
  PROXY_UNAVAILABLE_REASONS,
  ProxyNotAvailable,
  UnsupportedStopError,
  classifyProxyAvailability,
  DEFAULT_FORMATS,
  DEFAULT_HARNESSES,
  EVENT_KINDS,
  UNKNOWN,
  makeEvent,
  normalizeCaller,
  createStreamFramer,
  safeJson,
  anthropic,
  openai,
  google,
  findHarnessTools,
  toolHasRole,
  createNdjsonParser,
  createRawStreamConsumer,
  SUPPORTED_ENCODINGS,
  normalizeEncoding,
  createStreamDecoder,
  decodeBody,
  encodeBody,
  encodeModifiedRequest,
} from './proxy/listen.mjs';
