/** Identities and routes: who exists, which one a name means, and sending to exactly that one.
 *
 * This module stands alone. `bindIdentities(request)` needs only a function that performs one
 * authenticated Gateway request; `Client` binds the same code to its own requests.
 *
 * A route is plain JSON `{id, kind, name, node: {id, name, local}}`. Keep it whole, store it if you
 * like, and hand it back to `send`: the ID decides, so a rename in between changes nothing.
 */

export const IDENTITY_KINDS = Object.freeze(['person', 'agent', 'thread', 'group', 'topic']);
const SUBJECT_ERRORS = ['operator_identity_missing', 'operator_identity_ambiguous', 'caller_identity_missing', 'caller_identity_ambiguous'];
/** Needs no quoting in sh, cmd or PowerShell and cannot be read as an option. */
const PLAIN_ARGUMENT = /^[A-Za-z0-9_][A-Za-z0-9_.-]*$/u;
const CONTROL = /[\u0000-\u001f]/u;

/** `code` is operator_identity_missing, operator_identity_ambiguous, caller_identity_missing,
 * caller_identity_ambiguous, unsupported or bad_response. */
export class IdentityError extends Error {
  constructor(code, message, options) { super(message, options); this.name = 'IdentityError'; this.code = code; }
}

const plain = value => value !== null && typeof value === 'object' && !Array.isArray(value);
const text = value => typeof value === 'string' && value !== '';
function required(value, what) {
  if (typeof value !== 'string' || !value.trim() || value.length > 256 || CONTROL.test(value)) {
    throw new TypeError(`${what} must be a nonempty string of at most 256 characters`);
  }
  return value;
}
function kindOf(kind) {
  if (!IDENTITY_KINDS.includes(kind)) throw new TypeError(`kind must be one of ${IDENTITY_KINDS.join(', ')}`);
  return kind;
}
/** A computer: its ID or label here, or the `node` of a route. */
const nodeOf = node => required(plain(node) ? node.id : node, 'node');
const isRoute = value => plain(value) && text(value.id) && text(value.name) && IDENTITY_KINDS.includes(value.kind)
  && plain(value.node) && text(value.node.name) && typeof value.node.local === 'boolean'
  && (value.node.id === undefined ? value.node.local : text(value.node.id));
function route(value, what = 'route') {
  if (!isRoute(value)) throw new TypeError(`${what} must be a route from identities.resolve, whoAmI, operator or list`);
  return value;
}
function answer(value, check) {
  if (!plain(value) || !Array.isArray(value.notChecked) || !check(value)) {
    throw new IdentityError('bad_response', 'unexpected Gateway response shape');
  }
  return value;
}

/** The identity directory for one Gateway caller. Obtain it as `client.identities`. */
export class Identities {
  #request;
  constructor(request) {
    if (typeof request !== 'function') throw new TypeError('Identities requires a Gateway request function');
    this.#request = request;
    Object.freeze(this);
  }

  /** Every identity the caller may see, here and as last shared by linked computers. */
  async list({ kind, node, signal } = {}) {
    const query = {};
    if (kind != null) query.kind = kindOf(kind);
    if (node != null) query.node = nodeOf(node);
    const value = answer(await this.#request('GET', '/identities', { query, signal }),
      found => Array.isArray(found.identities) && found.identities.every(isRoute));
    return value.identities;
  }
  async *[Symbol.asyncIterator]() { yield* await this.list(); }

  /** What a name (`review`, `review@computer`) or an exact `{id, node?}` stands for:
   * `{status: 'found', route, notChecked}`, `{status: 'ambiguous', choices, notChecked}` or
   * `{status: 'not_found', notChecked}`. `notChecked` lists linked computers that could not answer;
   * only when it is empty is "not found" certain. An ID is never looked up as a name. */
  async resolve(target, options = {}) {
    const byId = plain(target);
    const { kind, node, signal } = byId ? { ...target, ...options } : options;
    const query = byId ? { id: required(target.id, 'id') } : { name: required(target, 'name') };
    if (kind != null) query.kind = kindOf(kind);
    if (node != null) query.node = nodeOf(node);
    return answer(await this.#request('GET', '/identities/resolve', { query, signal }), found => {
      if (found.status === 'found') return isRoute(found.route);
      if (found.status === 'ambiguous') return Array.isArray(found.choices) && found.choices.length > 0 && found.choices.every(isRoute);
      return found.status === 'not_found';
    });
  }
  async #subject(subject, signal) {
    let found;
    try { found = await this.#request('GET', '/identities/resolve', { query: { subject }, signal }); }
    catch (error) {
      if (SUBJECT_ERRORS.includes(error?.code)) throw new IdentityError(error.code, error.remoteMessage ?? error.message, { cause: error });
      throw error;
    }
    return answer(found, value => isRoute(value.route)).route;
  }
  /** The route of the caller, as Nexus has verified its credential. */
  async whoAmI({ signal } = {}) { return this.#subject('caller', signal); }
  /** The route of the person who owns this computer. Never another computer's operator. */
  async operator({ signal } = {}) { return this.#subject('operator', signal); }
}

/** Bind the calls to `request(method, path, {query, body, signal})`, which sends one authenticated
 * request to `<gateway>/api/v1<path>` and resolves to its parsed JSON. For an error answer it must
 * reject with an error whose `code` is the Gateway's `error.code`. */
export function bindIdentities(request) {
  const identities = new Identities(request);

  /** Send to exactly this identity. Returns the normal receipt, `{messageId, ...}`. */
  async function send(target, body, { metadata, idempotencyKey, signal } = {}) {
    const { kind, id, node } = route(target);
    if (typeof body !== 'string' || !body.trim()) throw new TypeError('text must be a nonempty string');
    const message = { to: { verb: 'route', kind, id, ...(node.id ? { nodeId: node.id } : {}) }, body };
    if (metadata != null) {
      if (!plain(metadata)) throw new TypeError('metadata must be an object');
      message.metadata = metadata;
    }
    if (idempotencyKey != null) message.idempotencyKey = required(idempotencyKey, 'idempotencyKey');
    const receipt = await request('POST', '/messages', { body: message, signal });
    if (!plain(receipt) || !text(receipt.messageId)) throw new IdentityError('bad_response', 'unexpected Gateway response shape');
    return receipt;
  }

  /** The command an agent runs later to send its own message to this route, with the text on stdin.
   * It names no sender and holds no credential. No argument needs quoting in sh, cmd or PowerShell,
   * so `argv.join(' ')` is a safe command line. */
  async function sendCommand(target, { forAgent } = {}) {
    const { kind, id, node } = route(target);
    if (forAgent != null) {
      if (route(forAgent, 'forAgent').kind !== 'agent') throw new TypeError('forAgent must be the route of an agent');
      if (!forAgent.node.local) throw new IdentityError('unsupported', 'an agent on a linked computer cannot run this command yet');
    }
    const argv = ['nexus', 'msg', 'send-to', '--kind', kind];
    if (PLAIN_ARGUMENT.test(id)) argv.push('--id', id);
    else argv.push('--id-hex', Array.from(new TextEncoder().encode(id), byte => byte.toString(16).padStart(2, '0')).join(''));
    if (node.id) {
      if (!PLAIN_ARGUMENT.test(node.id)) throw new TypeError('route has an invalid node id');
      argv.push('--node', node.id);
    }
    return { argv, stdin: true };
  }

  return Object.freeze({ identities, send, sendCommand });
}
