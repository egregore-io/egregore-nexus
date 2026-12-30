const encoder = new TextEncoder();
const decoder = new TextDecoder('utf-8', { fatal: true });
export class Refusal extends Error {}
const bindings = new WeakMap();
const unknown = callId => ({ state: 'unknown', callId });
const notReached = callId => ({ state: 'not_reached', callId });

/** A snapshot never follows a name to a replacement, or a connection to another boot.
 * The binding stays private even when an object is handed to untrusted UI code. */
export class NexusObject {
  call(wire, params, decode, options = {}) {
    return invoke(this, { wire, decode, ...options }, params);
  }
  isCurrent() { const b = bindings.get(this); return !b.signal.aborted && b.current(); }
  constructor(binding, id) {
    if (typeof id !== 'string' || !id.trim()) throw new TypeError('Missing object identity');
    Object.defineProperty(this, 'id', { value: id, enumerable: true });
    bindings.set(this, Object.freeze({ ...binding, capabilities: new Set(binding.capabilities) }));
  }
}

// Internal to the SDK.
export async function invoke(object, method, params) {
  const binding = bindings.get(object);
  if (!binding) throw new TypeError('Unbound Nexus object');
  const { transport, capabilities, signal, current } = binding;
  const callId = method.callId ?? crypto.randomUUID();
  if (signal?.aborted || !current()) return notReached(callId);
  const direct = method.query || method.command;
  if (method.command && (method.query || method.capability)) throw new TypeError("Conflicting command modes");
  if (method.capability && !capabilities.has(method.capability)) return notReached(callId);
  const allowedBlank = method.allowBlank ? new Set(method.allowBlank) : null;
  if (!callId.trim() || Object.entries(params).some(([k, v]) => typeof v === 'string' && !v.trim() && !allowedBlank?.has(k)))
    return { state: 'refused', callId, reason: 'Invalid command input' };
  const bytes = encoder.encode(JSON.stringify(method.command
    ? { mode: 'command', kind: method.wire, commandId: callId, idempotencyKey: callId, params }
    : method.query
    ? { mode: 'query', method: method.wire, params }
    : { mode: 'query', method: 'live.command', params: { callId, method: method.wire, params } }));
  if (!method.capability) {
    try {
      const reply = await transport.write(bytes, { signal, current, operator: !!direct,
        authorize: () => true });
      const outcome = JSON.parse(decoder.decode(reply));
      if (!object.isCurrent() || (!direct && outcome?.callId !== callId)) return unknown(callId);
      if (!direct && outcome.ok === false && typeof outcome.status === 'string' && outcome.status.trim())
        throw new Refusal(typeof outcome.message === 'string' && outcome.message.trim() || outcome.status);
      if (!direct && (outcome.ok !== true || outcome.status !== 'done')) return unknown(callId);
      return { state: 'done', callId, value: method.decode(direct ? outcome : outcome.result) };
    } catch (error) {
      if (error?.state === 'not_reached') return notReached(callId);
      if (object.isCurrent() && (error instanceof Refusal || error?.state === 'refused')) return { state: 'refused', callId, reason: error.message };
      return unknown(callId);
    }
  }
  const matches = event => event?.callId === callId && event.target === object.id &&
    event.generation === binding.daemonBootId;
  const refused = event => typeof event.error?.message === 'string'
    ? { state: 'refused', callId, reason: event.error.message } : null;
  let finish, unsubscribe, timer;
  const completion = new Promise(resolve => { finish = resolve; });
  const cancel = () => finish(unknown(callId));
  completion.then(() => { signal.removeEventListener('abort', cancel); unsubscribe?.(); });
  try {
    signal.addEventListener('abort', cancel, { once: true });
    unsubscribe = binding.observe(callId, event => {
      if (!matches(event) || !['command.done', 'command.refused'].includes(event.event)) return;
      try {
        if (!object.isCurrent() || event.result !== null) return cancel();
        if (event.event === 'command.refused') finish(refused(event) ?? unknown(callId));
        else if (event.error != null) cancel();
        else finish({ state: 'done', callId, value: undefined });
      } catch { cancel(); }
    });
  } catch { cancel(); return notReached(callId); }
  let accepted = false;
  try {
    const reply = await transport.write(bytes, { signal, current,
      authorize: (_, advertised) => advertised.includes(method.capability) });
    const outcome = JSON.parse(decoder.decode(reply));
    if (!matches(outcome) || !object.isCurrent()) return unknown(callId);
    if (outcome.accepted !== true || outcome.error != null) return unknown(callId);
    timer = setTimeout(cancel, binding.completionTimeoutMs ?? 30000);
    completion.then(() => clearTimeout(timer));
    accepted = true;
    return { state: 'accepted', callId, completion };
  } catch (error) {
    if (error?.state === 'not_reached') return notReached(callId);
    if (!signal.aborted && current() && error?.state === 'refused' && typeof error.message === 'string') {
      return { state: 'refused', callId, reason: error.message };
    }
    return unknown(callId);
  } finally { if (!accepted) cancel(); }
}
