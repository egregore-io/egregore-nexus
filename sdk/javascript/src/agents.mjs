/** The harness side of Nexus through the Gateway: read agents and runtimes, launch, stop,
 * restart and resume, and reach a running session over ACP.
 *
 * REST calls are shapes only: one HTTP request with the caller's bearer token, nothing retried.
 * A lifecycle request that times out may still have been accepted: pass an `idempotencyKey` when
 * the caller intends to retry it. Prompting, cancelling and permissions are ACP, through `acp()`
 * (the duplex channel) and `config()` (native session configuration); this adds no REST for them.
 *
 * Response shapes follow `/api/v1` exactly (see `sdk/fixtures/agents.v1.json`).
 */
import { name, segment, signalOf, list, objectOf, plain } from './gateway-rest.mjs';

/** `AutoReplyMode` in the Nexus contracts. */
export const AUTO_REPLY_MODES = Object.freeze(['off', 'humans', 'all']);
const HARNESS = /^[a-z][a-z0-9_-]{0,63}$/u;
const NOT_EXACT = /[\s/\\\u0000-\u001f\u007f-\u009f]/u;

/** The Gateway's exact lifecycle identifier: 1..256 characters, not `.`/`..`, no whitespace, slashes or controls. */
function exactId(value, what) {
  if (typeof value !== 'string' || !value || value.length > 256 || value === '.' || value === '..' || NOT_EXACT.test(value)) {
    throw new TypeError(`${what} must be an exact identifier: 1 to 256 characters, no spaces, slashes or controls`);
  }
  return value;
}
function bool(value, what) {
  if (typeof value !== 'boolean') throw new TypeError(`${what} must be a boolean`);
  return value;
}

/** Agents and their runtimes for one Gateway caller. Obtain it as `client.agents`. */
const LIFECYCLE_ACTIONS = ['stop', 'restart', 'resume'];
const LIFECYCLE_PHASES = ['queued', 'stopping', 'resuming', 'stopped', 'resumed', 'failed', 'cancelled', 'unknown'];
const nonEmpty = value => typeof value === 'string' && value !== '';
const count = value => Number.isSafeInteger(value) && value >= 0;

export class Agents {
  #request; #bind; #session;
  /** @param hooks `{request, bind, session}` bound by Client: the `/api/v1` request closure, the exact
   * existing-runtime duplex `bind` and the exact-session `SessionAcp` factory (`sessions.bind(...).acp`). */
  constructor(hooks) {
    if (!plain(hooks) || typeof hooks.request !== 'function' || typeof hooks.bind !== 'function' || typeof hooks.session !== 'function') {
      throw new TypeError('Agents requires Gateway request, bind and session functions');
    }
    this.#request = hooks.request; this.#bind = hooks.bind; this.#session = hooks.session;
    Object.freeze(this);
  }

  // --- read ------------------------------------------------------------------------------

  /** One agent by stable `a_*` id or name: `{agent: {...}, runtimes: [...]}` (stopped runtimes included). */
  async get(agentId, options) {
    const signal = signalOf(options);
    const value = objectOf(await this.#request('GET', '/agents/' + segment(agentId, 'agentId'), { signal }), v => plain(v.agent));
    list(value.runtimes);
    return value;
  }
  /** Runtime rows: `{agentId, runtimes}` for `options.agentId`, or `{runtimes}` across every agent the
   * caller may see. Stopped runtimes are left out unless `includeStopped` is true. */
  async runtimes(options = {}) {
    const signal = signalOf(options);
    const { agentId, includeStopped = false } = options;
    const path = agentId === undefined || agentId === null ? '/runtimes' : '/agents/' + segment(agentId, 'agentId') + '/runtimes';
    const query = bool(includeStopped, 'includeStopped') ? { includeStopped: 'true' } : {};
    const value = objectOf(await this.#request('GET', path, { query, signal }), v => Array.isArray(v.runtimes));
    list(value.runtimes);
    return value;
  }

  // --- launch ----------------------------------------------------------------------------

  /** Launch a new agent runtime of harness `kind`. Returns `{sessionId}`. `autoReply` is 'off', 'humans' or 'all'. */
  async launch(kind, options = {}) {
    const signal = signalOf(options);
    const { name: agentName, cwd, headless, initialPrompt, autoReply } = options;
    if (Object.hasOwn(options, 'launchConfig')) throw new TypeError('launchConfig is restricted to owner operators and not exposed');
    if (typeof kind !== 'string' || !HARNESS.test(kind)) throw new TypeError('kind must be a harness id: lower-case letter, then up to 63 of a-z 0-9 _ -');
    const body = { kind };
    if (agentName != null) body.name = name(agentName, 'name');
    if (cwd != null) body.cwd = name(cwd, 'cwd');
    if (headless != null) body.headless = bool(headless, 'headless');
    if (initialPrompt != null) {
      if (typeof initialPrompt !== 'string' || !initialPrompt.trim()) throw new TypeError('initialPrompt must be a nonempty string');
      body.initialPrompt = initialPrompt;
    }
    if (autoReply != null) {
      if (!AUTO_REPLY_MODES.includes(autoReply)) throw new TypeError("autoReply must be 'off', 'humans' or 'all'");
      body.autoReply = autoReply;
    }
    return objectOf(await this.#request('POST', '/agents', { body, signal }), ack => typeof ack.sessionId === 'string' && ack.sessionId !== '');
  }

  // --- lifecycle -------------------------------------------------------------------------

  async #lifecycle(action, agentId, sessionId, options = {}) {
    const signal = signalOf(options);
    const path = '/agents/' + segment(agentId, 'agentId') + '/lifecycle';
    const body = { sessionId: exactId(sessionId, 'sessionId'), action };
    const { idempotencyKey } = options;
    const headers = idempotencyKey == null ? undefined : { 'Idempotency-Key': exactId(idempotencyKey, 'idempotencyKey') };
    return objectOf(await this.#request('POST', path, { body, headers, signal }), receipt =>
      nonEmpty(receipt.commandId) && nonEmpty(receipt.status) && count(receipt.createdAt) && count(receipt.revision)
      && count(receipt.seq) && receipt.sessionId === body.sessionId);
  }
  /** Queue a stop of one runtime. Returns the durable command receipt
   * `{commandId, status, createdAt, revision, seq, sessionId}`; follow it with `lifecycleStatus`. */
  async stop(agentId, sessionId, options) { return this.#lifecycle('stop', agentId, sessionId, options); }
  /** Queue a restart of one runtime; returns the command receipt like `stop`. */
  async restart(agentId, sessionId, options) { return this.#lifecycle('restart', agentId, sessionId, options); }
  /** Queue a resume of one (stopped) runtime; returns the command receipt like `stop`. */
  async resume(agentId, sessionId, options) { return this.#lifecycle('resume', agentId, sessionId, options); }
  /** One lifecycle command: `{commandId, agentId, sessionId, action, phase, revision}` plus `reason` when a failure
   * has a typed one. `phase`: queued, stopping, resuming, stopped, resumed, failed, cancelled or unknown. */
  async lifecycleStatus(agentId, commandId, sessionId, options) {
    const signal = signalOf(options);
    const path = '/agents/' + segment(agentId, 'agentId') + '/lifecycle/' + segment(exactId(commandId, 'commandId'), 'commandId');
    const query = { sessionId: exactId(sessionId, 'sessionId') };
    return objectOf(await this.#request('GET', path, { query, signal }), status =>
      status.commandId === commandId && status.agentId === agentId && status.sessionId === query.sessionId
      && LIFECYCLE_ACTIONS.includes(status.action) && LIFECYCLE_PHASES.includes(status.phase) && count(status.revision)
      && (status.reason === undefined || nonEmpty(status.reason)));
  }

  // --- ACP -------------------------------------------------------------------------------

  /** Native ACP configuration of one exact session: the SDK's `SessionAcp` on this client. Sends nothing until called. */
  config(agentId, sessionId) { return this.#session(agentId, sessionId); }
  /** The owned ACP duplex channel to one exact running session: `bind(agentId, sessionId).acp.connect(options)`.
   * `client.close()` closes it. */
  async acp(agentId, sessionId, options) { return this.#bind(agentId, sessionId).acp.connect(options); }
  /** Exact existing-runtime duplex binding, unchanged: `bind(agentId, expectedSessionId).acp.connect(options)`.
   * Receiver-independent, as before: `const { bind } = client.agents` still works. */
  bind = (agentId, expectedSessionId) => this.#bind(agentId, expectedSessionId);
}
