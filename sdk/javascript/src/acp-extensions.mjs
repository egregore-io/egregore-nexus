/**
 * Typed wire helpers for the Nexus `_nexus/session/*` ACP extensions.
 *
 * Shapes only: no retry, no policy, no invented evidence. Every helper either returns what the
 * peer sent, validated, or throws. Unknown future fields are preserved untouched.
 */
import { AcpProtocolError, jsonObject } from './acp-json.mjs';

export const NEXUS_SESSION_METHODS = Object.freeze({
  sendQueuedNow: '_nexus/session/send_queued_now',
  backgroundTask: '_nexus/session/background_task',
  reception: '_nexus/session/reception',
  requestSettled: '_nexus/session/request_settled',
  queueSnapshot: '_nexus/session/queue/snapshot',
  queueMutate: '_nexus/session/queue/mutate',
});
const QUEUE_ACTIONS = ['cancel', 'edit', 'reorder', 'redirect_now'];
const QUEUE_FIELDS = ['action', 'clientMutationId', 'commandId', 'expectedRevision', 'text', 'commandIds', 'expectedRevisions'];
const own = (object, key) => Object.hasOwn(object, key);

/** Extension methods one `initialize` result advertises; an absent advertisement is `[]`. */
export function nexusExtensions(initializeResult) {
  if (!jsonObject(initializeResult)) throw new AcpProtocolError();
  const meta = initializeResult._meta, nexus = jsonObject(meta) ? meta.nexus : undefined;
  if (!jsonObject(nexus) || !own(nexus, 'extensions')) return Object.freeze([]);
  const extensions = nexus.extensions;
  if (!Array.isArray(extensions) || extensions.some(name => typeof name !== 'string')) throw new AcpProtocolError();
  return Object.freeze([...extensions]);
}

/** `{outcome:'sent'}` or `{outcome:'not_sent', reason}`; anything else is a protocol failure. */
export function controlOutcome(result) {
  if (!jsonObject(result) || !(result.outcome === 'sent' || (result.outcome === 'not_sent' && typeof result.reason === 'string'))) throw new AcpProtocolError();
  return result;
}

/** A queue snapshot or mutation result must at least be an object; its fields stay lossless. */
export function queueResult(result) {
  if (!jsonObject(result)) throw new AcpProtocolError();
  return result;
}

/** Build `_nexus/session/queue/mutate` params. Core rejects unknown fields, so they fail here first. */
export function queueMutateParams(mutation) {
  if (!jsonObject(mutation)) throw new TypeError('queue mutation must be an object');
  const unknown = Object.keys(mutation).find(key => !QUEUE_FIELDS.includes(key));
  if (unknown !== undefined) throw new TypeError(`unsupported queue mutation field: ${unknown}`);
  if (!QUEUE_ACTIONS.includes(mutation.action)) throw new TypeError(`queue mutation action must be one of ${QUEUE_ACTIONS.join(', ')}`);
  if (typeof mutation.clientMutationId !== 'string' || !mutation.clientMutationId.trim()) throw new TypeError('queue mutation requires a nonempty clientMutationId');
  const params = { sessionId: 'primary' };
  for (const key of QUEUE_FIELDS) if (own(mutation, key) && mutation[key] !== undefined) params[key] = mutation[key];
  return params;
}

/**
 * Classify one frame from `channel.updates()`. Returns a typed reception or settlement fact,
 * or `undefined` for every other frame (including `session/update`). A frame that names one of
 * these methods but has the wrong shape throws instead of being silently skipped.
 */
export function nexusSessionEvent(frame) {
  if (frame?.kind !== 'notification') return undefined;
  const params = frame.value.params;
  if (frame.method === NEXUS_SESSION_METHODS.reception) {
    if (!jsonObject(params) || typeof params.sessionId !== 'string' || typeof params.stage !== 'string' ||
        (own(params, 'admission') && typeof params.admission !== 'string')) throw new AcpProtocolError();
    return Object.freeze({ type: 'reception', sessionId: params.sessionId, stage: params.stage, admission: params.admission,
      hasRequestId: own(params, 'requestId'), requestId: params.requestId });
  }
  if (frame.method === NEXUS_SESSION_METHODS.requestSettled) {
    if (!jsonObject(params) || typeof params.sessionId !== 'string' || typeof params.requestId !== 'string' ||
        typeof params.state !== 'string' || typeof params.resolvedBy !== 'string') throw new AcpProtocolError();
    return Object.freeze({ type: 'request_settled', sessionId: params.sessionId, requestId: params.requestId,
      state: params.state, resolvedBy: params.resolvedBy });
  }
  return undefined;
}
