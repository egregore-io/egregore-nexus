/** The one shape for every agent program. */

export const UNKNOWN = 'unknown';

export const EVENT_KINDS = Object.freeze([
  'message',
  'text',
  'thinking',
  'toolCall',
  'usage',
  'limit',
  'error',
  'unknown',
]);

function cleanString(value) {
  if (typeof value !== 'string') return UNKNOWN;
  const trimmed = value.trim();
  return trimmed.length > 0 ? trimmed : UNKNOWN;
}

function cleanLabels(raw) {
  const out = {};
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) return out;
  for (const [key, value] of Object.entries(raw)) {
    if (typeof key === 'string' && key.length > 0 && typeof value === 'string') {
      out[key] = value;
    }
  }
  return out;
}

/** Normalize caller metadata, filling "unknown" for any field Nexus does not know. */
export function normalizeCaller(caller, extraLabels) {
  const src = caller && typeof caller === 'object' ? caller : {};
  const labels = { ...cleanLabels(src.labels), ...cleanLabels(extraLabels) };
  return {
    agent: cleanString(src.agent),
    session: cleanString(src.session),
    program: cleanString(src.program),
    model: cleanString(src.model),
    login: cleanString(src.login),
    labels,
  };
}

/**
 * Wrap a bare format-adapter event into the one shape.
 * Always attaches agent, session, number, caller, original, and label().
 * Never throws.
 */
export class UnsupportedStopError extends Error {
  constructor(message = 'stop() is not supported on a live or read-only stream without a stop hook') {
    super(message);
    this.name = 'UnsupportedStopError';
  }
}

export function makeEvent(bare, meta) {
  const info = meta && typeof meta === 'object' ? meta : {};
  const caller = normalizeCaller(info.caller, info.extraLabels);
  const number = typeof info.number === 'number' && Number.isFinite(info.number) ? info.number : 0;
  const original = info.original;
  const base = bare && typeof bare === 'object' && typeof bare.kind === 'string'
    ? bare
    : { kind: 'unknown' };

  const event = {
    ...base,
    agent: caller.agent,
    session: caller.session,
    number,
    caller,
    original,
    label(name) {
      return typeof name === 'string' ? caller.labels[name] : undefined;
    },
  };

  if (event.kind === 'toolCall') {
    const hasStop = typeof info.stop === 'function';
    const onStop = hasStop ? info.stop : undefined;
    event.stop = (reason) => {
      if (!hasStop) {
        throw new UnsupportedStopError();
      }
      try {
        onStop(typeof reason === 'string' ? reason : String(reason ?? ''));
      } catch (err) {
        if (err instanceof UnsupportedStopError) throw err;
        // Never throw from a stop callback when a stop hook is attached.
      }
    };
  }

  return event;
}
