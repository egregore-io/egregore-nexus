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

export const PROXY_UNAVAILABLE_REASONS = Object.freeze([
  'not_installed',
  'switched_off',
  'not_running',
  'unsupported_version',
]);

const PROXY_REASON_MESSAGES = Object.freeze({
  not_installed:
    'Proxy plugin is not installed for Nexus. Install the nexus-proxy plugin and restart Nexus to use proxy listeners or hooks.',
  switched_off:
    'Proxy plugin is switched off in Nexus. Enable the proxy in Nexus settings (or run `nexus proxy on`) to use proxy listeners or hooks.',
  not_running:
    'Proxy plugin is installed and enabled, but not running. Check Nexus proxy status and logs, or restart Nexus to start it.',
  unsupported_version:
    'The installed Nexus proxy version does not support this feature. Upgrade the nexus-proxy plugin and restart Nexus.',
});

export class ProxyNotAvailable extends Error {
  constructor(reason, options = {}) {
    const code = PROXY_UNAVAILABLE_REASONS.includes(reason) ? reason : 'not_running';
    const agent = typeof options?.agent === 'string' && options.agent.trim() ? options.agent.trim() : undefined;
    const detail = typeof options?.detail === 'string' && options.detail.trim() ? options.detail.trim() : undefined;
    const base = PROXY_REASON_MESSAGES[code];
    const parts = [];
    if (agent) parts.push(`Agent '${agent}' is running without the proxy.`);
    parts.push(base);
    if (detail) parts.push(`(${detail})`);
    super(parts.join(' '), options?.cause !== undefined ? { cause: options.cause } : undefined);
    this.name = 'ProxyNotAvailable';
    this.reason = code;
    if (agent) this.agent = agent;
    if (detail) this.detail = detail;
  }
}

export function classifyProxyAvailability(status, requirements = {}) {
  if (!status || typeof status !== 'object') {
    return new ProxyNotAvailable('not_installed');
  }
  const req = requirements && typeof requirements === 'object' ? requirements : {};
  const agent = typeof req.agent === 'string' && req.agent.trim() ? req.agent.trim() : undefined;
  const opts = agent ? { agent } : {};
  if (status.installed === false) {
    return new ProxyNotAvailable('not_installed', opts);
  }
  if (status.enabled === false) {
    return new ProxyNotAvailable('switched_off', opts);
  }
  if (status.running === false) {
    return new ProxyNotAvailable('not_running', opts);
  }
  const caps = status.capabilities && typeof status.capabilities === 'object' ? status.capabilities : undefined;
  if (req.bodyHooks && caps && caps.bodyHooks === false) {
    return new ProxyNotAvailable('unsupported_version', { ...opts, detail: 'missing bodyHooks support' });
  }
  if (req.rawStream && caps && caps.rawStream === false) {
    return new ProxyNotAvailable('unsupported_version', { ...opts, detail: 'missing rawStream support' });
  }
  if (Array.isArray(req.requireCapabilities) && caps) {
    for (const cap of req.requireCapabilities) {
      if (caps[cap] === false) {
        return new ProxyNotAvailable('unsupported_version', { ...opts, detail: `missing ${cap} support` });
      }
    }
  }
  return null;
}

export function makeEvent(bare, meta) {
  const info = meta && typeof meta === 'object' ? meta : {};
  const caller = normalizeCaller(info.caller, info.extraLabels);
  const number = typeof info.number === 'number' && Number.isFinite(info.number) ? info.number : 0;
  const original = info.original;
  const source = info.source === 'reported' ? 'reported' : 'seen';
  const base = bare && typeof bare === 'object' && typeof bare.kind === 'string'
    ? bare
    : { kind: 'unknown' };

  const event = {
    ...base,
    source,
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
