/** Proxy stream listener: one shape across all formats and programs. Never throws. */

import {
  makeEvent,
  normalizeCaller,
  classifyProxyAvailability,
  PROXY_UNAVAILABLE_REASONS,
  ProxyNotAvailable,
  UNKNOWN,
  UnsupportedStopError,
} from '../shape/events.mjs';
import { errorKindFromStatus } from '../formats/format.mjs';
import { anthropic } from '../formats/anthropic/index.mjs';
import { openai } from '../formats/openai/index.mjs';
import { google } from '../formats/google/index.mjs';
import { DEFAULT_HARNESSES, toolHasRole } from '../harnesses/index.mjs';

export const DEFAULT_FORMATS = Object.freeze([anthropic, openai, google]);

const TOOL_ROLE_EVENTS = Object.freeze([
  ['subagent', 'subagentStart'],
  ['shell', 'shellCall'],
  ['edit', 'editCall'],
]);

function genericRefusal(reason, status = 403) {
  return {
    status,
    body: { error: { message: typeof reason === 'string' ? reason : String(reason ?? '') } },
  };
}

const PROXY_ONLY_EVENT_KINDS = new Set(['usage', 'limit']);

export class Nexus {
  #listeners = [];
  #formats;
  #harnesses;
  #labels = {};
  #activeExchanges = new Map();
  #proxyStatusSource = undefined;
  #checkProxy = undefined;
  #lastProxyUnavailable = false;
  #availabilitySeq = 0;
  #proxyHooks = [];
  #path = 'seen';
  #onPathChange = undefined;
  #onLog = undefined;
  #eventSource = 'seen';
  #reportedMissingEventNotices = new Set();
  #hookTransport = undefined;
  #outageOverride = null;

  constructor(options = {}) {
    const opts = options && typeof options === 'object' ? options : {};
    this.#formats = Array.isArray(opts.formats) ? [...opts.formats] : [...DEFAULT_FORMATS];
    this.#harnesses = opts.harnesses && typeof opts.harnesses === 'object'
      ? { ...DEFAULT_HARNESSES, ...opts.harnesses }
      : { ...DEFAULT_HARNESSES };
    if (opts.proxyStatus !== undefined) this.#proxyStatusSource = opts.proxyStatus;
    if (typeof opts.checkProxy === 'function') this.#checkProxy = opts.checkProxy;
    if (typeof opts.onPathChange === 'function') this.#onPathChange = opts.onPathChange;
    if (typeof opts.onLog === 'function') this.#onLog = opts.onLog;
    if (typeof opts.hookTransport === 'function') this.#hookTransport = opts.hookTransport;
    if (opts.labels && typeof opts.labels === 'object') {
      for (const [k, v] of Object.entries(opts.labels)) {
        if (typeof k === 'string' && k && typeof v === 'string') this.#labels[k] = v;
      }
    }
    this.#syncPathFromStatus(false);

    const registerProxyHook = (hookKind, run, requirements) => {
      this.assertProxyAvailable(requirements);
      if (typeof this.#hookTransport !== 'function') {
        throw new ProxyNotAvailable('unsupported_version', {
          detail: 'Live proxy body-hook forwarding is not wired on this connection; explicit proxy hooks require a live hook transport.',
        });
      }
      if (typeof run === 'function') {
        this.#proxyHooks.push({ kind: hookKind, run });
        this.#hookTransport(hookKind, run);
      }
      return this.proxy;
    };

    /** Explicit proxy hooks that require the proxy plugin and raise ProxyNotAvailable if absent. */
    this.proxy = Object.freeze({
      assertAvailable: (requirements = { rawStream: true, bodyHooks: true }) =>
        this.assertProxyAvailable(requirements),
      checkAvailability: (requirements = { rawStream: true, bodyHooks: true }) =>
        this.checkProxyAvailability(requirements),
      onRequest: (run) => registerProxyHook('request', run, { rawStream: true, bodyHooks: true }),
      onResponse: (run) => registerProxyHook('response', run, { rawStream: true, bodyHooks: true }),
      modify: (run) => registerProxyHook('modify', run, { rawStream: true, bodyHooks: true }),
      stop: (run) => registerProxyHook('stop', run, { rawStream: true, bodyHooks: true }),
    });
  }

  /** Active event path selected by Nexus availability: `'seen'` (proxy) or `'reported'` (program events). */
  get path() {
    return this.#path;
  }

  #notifyExistingUnavailableListeners() {
    if (this.#path !== 'reported') return;
    for (const listener of this.#listeners) {
      this.#noticeUnavailableEventWithoutProxy(listener.name, listener.program ?? '');
    }
  }

  #applyPath(nextPath, reason = null, emitTransition = true) {
    const changed = nextPath !== this.#path;
    this.#path = nextPath;
    this.#eventSource = nextPath;
    this.#lastProxyUnavailable = nextPath === 'reported';
    if (nextPath === 'seen') {
      this.#reportedMissingEventNotices.clear();
    }
    if (emitTransition && changed && this.#onPathChange) {
      try {
        this.#onPathChange({ path: nextPath, reason: reason ?? null });
      } catch {
        // Never break path sync on observer error.
      }
    }
    if (emitTransition && nextPath === 'reported') {
      this.#notifyExistingUnavailableListeners();
    }
    return changed;
  }

  #syncPathFromStatus(emitTransition = true) {
    if (this.#outageOverride) {
      this.#applyPath('reported', this.#outageOverride.reason, emitTransition);
      return;
    }
    if (this.#proxyStatusSource === undefined) return;
    const resolved = typeof this.#proxyStatusSource === 'function'
      ? this.#proxyStatusSource()
      : this.#proxyStatusSource;
    const err = classifyProxyAvailability(resolved, { rawStream: true });
    const nextPath = err ? 'reported' : 'seen';
    this.#applyPath(nextPath, err?.reason ?? null, emitTransition);
    if (emitTransition && err && this.#proxyHooks.length > 0) {
      this.reportProxyUnavailable(err);
    }
  }

  /** Update the proxy status source (object or sync callback). Redirects `on()` between `seen` and `reported`. */
  setProxyStatus(status) {
    this.#proxyStatusSource = status;
    this.#outageOverride = null;
    if (status === undefined) {
      this.#applyPath('seen', null, false);
      return;
    }
    const resolved = typeof status === 'function' ? status() : status;
    this.#syncPathFromStatus(true);
    if (resolved && Array.isArray(resolved.agentsWithoutProxy)) {
      for (const agent of resolved.agentsWithoutProxy) {
        if (typeof agent === 'string' && agent.trim()) {
          this.reportProxyUnavailable('switched_off', { agent });
        }
      }
    }
  }

  /** Synchronously check the configured proxy status and throw ProxyNotAvailable if unavailable. */
  assertProxyAvailable(requirements = { rawStream: true }) {
    if (this.#outageOverride) {
      throw this.#outageOverride;
    }
    if (this.#proxyStatusSource === undefined) return;
    const resolved = typeof this.#proxyStatusSource === 'function'
      ? this.#proxyStatusSource()
      : this.#proxyStatusSource;
    const err = classifyProxyAvailability(resolved, requirements);
    if (err) {
      // Only rawStream unavailability flips the ordinary listener path to 'reported';
      // missing bodyHooks must NOT downgrade an otherwise working rawStream path.
      const streamErr = requirements?.rawStream
        ? classifyProxyAvailability(resolved, { rawStream: true })
        : null;
      if (streamErr) {
        this.#applyPath('reported', streamErr.reason, true);
      }
      throw err;
    }
    if (requirements?.rawStream) {
      this.#applyPath('seen', null, true);
    }
  }

  /** Asynchronously query Nexus proxy status (via configured `checkProxy` or `proxyStatus`) and throw ProxyNotAvailable if unavailable. */
  async checkProxyAvailability(requirements = { rawStream: true }) {
    if (this.#checkProxy) {
      const status = await this.#checkProxy();
      const err = classifyProxyAvailability(status, requirements);
      if (err) {
        const streamErr = requirements?.rawStream
          ? classifyProxyAvailability(status, { rawStream: true })
          : null;
        if (streamErr) {
          this.#applyPath('reported', streamErr.reason, true);
        }
        throw err;
      }
      if (requirements?.rawStream) {
        this.#outageOverride = null;
        this.#applyPath('seen', null, true);
      }
      return;
    }
    this.assertProxyAvailable(requirements);
  }

  /** Invoke registered explicit proxy hooks for `kind` (`request` | `response` | `modify` | `stop`). */
  async runProxyHooks(kind, ctx) {
    let current = ctx;
    for (const hook of this.#proxyHooks) {
      if (hook.kind !== kind) continue;
      const result = await hook.run(current);
      if (result !== undefined) current = result;
    }
    return current;
  }

  /** Emit a ProxyNotAvailable failure as a one-shape `error` event to active listeners. */
  reportProxyUnavailable(errorOrReason, options = {}) {
    const err = errorOrReason instanceof ProxyNotAvailable
      ? errorOrReason
      : new ProxyNotAvailable(errorOrReason, options);
    const shouldFlipGlobal = !err.agent;
    const changedGlobal = shouldFlipGlobal && this.#path !== 'reported';
    if (shouldFlipGlobal) {
      this.#outageOverride = err;
      this.#applyPath('reported', err.reason, false);
    }
    this.#availabilitySeq += 1;
    const caller = normalizeCaller(
      err.agent ? { agent: err.agent } : undefined,
      this.#labels,
    );
    const event = makeEvent(
      {
        kind: 'error',
        reason: err.message,
        errorKind: err.reason,
        proxyError: err,
      },
      {
        number: this.#availabilitySeq,
        caller,
        source: 'reported',
        original: { reason: err.reason, agent: err.agent, detail: err.detail },
      },
    );
    this.#tell('error', event);
    if (shouldFlipGlobal) {
      if (changedGlobal && this.#onPathChange) {
        try {
          this.#onPathChange({ path: 'reported', reason: err.reason });
        } catch {
          // Never break error delivery on observer fault.
        }
      }
      this.#notifyExistingUnavailableListeners();
    }
    return event;
  }

  #logEvent(entry) {
    if (!this.#onLog) return;
    try {
      this.#onLog(entry);
    } catch {
      // Logging must never block or fail registration or delivery.
    }
  }

  #noticeUnavailableEventWithoutProxy(name, scope = '') {
    if (this.#path !== 'reported' || !PROXY_ONLY_EVENT_KINDS.has(name)) return;
    const key = `${scope}:${name}`;
    if (this.#reportedMissingEventNotices.has(key)) return;
    this.#reportedMissingEventNotices.add(key);
    const subject = scope ? `program '${scope}'` : 'this agent';
    const message = `Event '${name}' is not available for ${subject} without the proxy; listener stays registered and will receive events once the proxy is active.`;
    this.#logEvent({
      event: 'sdk.listener.unavailable_without_proxy',
      listenerEvent: name,
      program: scope || null,
      path: 'reported',
      reason: message,
    });
    this.#availabilitySeq += 1;
    const ev = makeEvent(
      {
        kind: 'error',
        reason: message,
        errorKind: 'event_unavailable_without_proxy',
        unavailableEvent: name,
      },
      {
        number: this.#availabilitySeq,
        caller: normalizeCaller(scope ? { program: scope } : undefined, this.#labels),
        source: 'reported',
        original: { event: name, program: scope || null, path: 'reported' },
      },
    );
    this.#tell('error', ev);
  }

  /** Register a listener for any one-shape event or tool-role event. Never throws ProxyNotAvailable. */
  on(name, run) {
    if (typeof name === 'string' && typeof run === 'function') {
      this.#syncPathFromStatus(false);
      this.#listeners.push({ name, run });
      this.#noticeUnavailableEventWithoutProxy(name);
    }
    return this;
  }

  /** Scope listeners to a single agent program (case-insensitive). Never throws ProxyNotAvailable. */
  for(program) {
    const target = typeof program === 'string' ? program.trim().toLowerCase() : '';
    const scope = {
      on: (name, run) => {
        if (typeof name === 'string' && typeof run === 'function') {
          this.#syncPathFromStatus(false);
          this.#listeners.push({ name, program: target, run });
          this.#noticeUnavailableEventWithoutProxy(name, target);
        }
        return scope;
      },
    };
    return scope;
  }

  /** Emit a program-reported event (no proxy required); omits fields the source cannot supply. */
  emitReported(bare, meta = {}) {
    const event = makeEvent(bare, {
      ...meta,
      source: 'reported',
      extraLabels: { ...this.#labels, ...(meta.extraLabels ?? {}) },
    });
    this.#tell(event.kind, event);
    if (event.kind === 'toolCall') {
      for (const [role, derivedName] of TOOL_ROLE_EVENTS) {
        if (toolHasRole(event.caller.program, event.tool, role, this.#harnesses)) {
          this.#tell(derivedName, event);
        }
      }
    }
    return event;
  }

  /** Attach a caller-defined label to every event emitted by this listener. */
  label(name, value) {
    if (typeof name === 'string' && name.length > 0 && typeof value === 'string') {
      this.#labels[name] = value;
    }
    return this;
  }

  /**
   * Open one request/answer exchange.
   * Returns a callable `next(number, chunk)` with `.begin()`, `.piece()`, `.end()`, and `.label()`.
   */
  exchange(ex) {
    const info = ex && typeof ex === 'object' ? ex : {};
    const path = typeof info.path === 'string' ? info.path : '';
    const exchangeLabels = {};
    const format = this.#formats.find((f) => {
      try { return Boolean(f && typeof f.speaks === 'function' && f.speaks(path)); } catch { return false; }
    });
    const read = format ? format.reader() : () => [{ kind: 'unknown' }];
    const hasStop = typeof info.stop === 'function';
    const onStop = hasStop ? info.stop : undefined;

    let callerState = info.caller && typeof info.caller === 'object' ? { ...info.caller } : {};

    const currentCaller = () => normalizeCaller(
      callerState,
      { ...this.#labels, ...(callerState.labels ?? {}), ...exchangeLabels },
    );

    const stopWith = (reason) => {
      if (!hasStop) {
        throw new UnsupportedStopError();
      }
      try {
        const refusal = format && typeof format.refuse === 'function'
          ? format.refuse(reason)
          : genericRefusal(reason);
        onStop(refusal);
      } catch {
        // Never throw from stop() when a stop hook is attached.
      }
    };

    const source = info.source === 'reported' ? 'reported' : 'seen';
    const emitBareList = (list, number, original) => {
      const caller = currentCaller();
      for (const bare of list) {
        const event = makeEvent(bare, {
          number,
          caller,
          original,
          source,
          stop: stopWith,
        });
        this.#tell(event.kind, event);
        if (event.kind === 'toolCall') {
          for (const [role, derivedName] of TOOL_ROLE_EVENTS) {
            if (toolHasRole(caller.program, event.tool, role, this.#harnesses)) {
              this.#tell(derivedName, event);
            }
          }
        }
      }
    };

    const feedPiece = (number, payload) => {
      let found;
      try {
        found = read(payload);
      } catch {
        found = [{ kind: 'unknown' }];
      }
      if (!Array.isArray(found)) found = [{ kind: 'unknown' }];
      emitBareList(found, number, payload);
    };

    feedPiece.begin = (number, meta = {}) => {
      const m = meta && typeof meta === 'object' ? meta : {};
      if (m.headers && format && typeof format.limitsFromHeaders === 'function') {
        try {
          const limits = format.limitsFromHeaders(m.headers);
          if (Array.isArray(limits) && limits.length > 0) {
            emitBareList(limits, number, m.headers);
          }
        } catch {
          // Never throw on header parsing.
        }
      }
      if (typeof m.status === 'number' && m.status >= 400) {
        const errorKind = errorKindFromStatus(m.status);
        emitBareList(
          [{ kind: 'error', reason: `HTTP ${m.status}`, status: m.status, ...(errorKind ? { errorKind } : {}) }],
          number,
          m,
        );
      }
      if (m.requestBody !== undefined) {
        feedPiece(number, m.requestBody);
      }
    };

    feedPiece.piece = (number, chunk) => {
      feedPiece(number, chunk);
    };

    feedPiece.end = (number) => {
      if (typeof read.end !== 'function') return;
      let tail;
      try {
        tail = read.end();
      } catch {
        tail = [];
      }
      if (Array.isArray(tail) && tail.length > 0) {
        emitBareList(tail, number, null);
      }
    };

    feedPiece.setCaller = (next) => {
      if (!next || typeof next !== 'object') return feedPiece;
      for (const field of ['agent', 'session', 'program', 'model', 'login']) {
        const val = next[field];
        if (typeof val === 'string' && val.trim() && val !== UNKNOWN) {
          callerState[field] = val;
        }
      }
      if (next.labels && typeof next.labels === 'object') {
        callerState.labels = { ...(callerState.labels ?? {}), ...next.labels };
      }
      return feedPiece;
    };

    feedPiece.label = (name, value) => {
      if (typeof name === 'string' && name.length > 0 && typeof value === 'string') {
        exchangeLabels[name] = value;
      }
      return feedPiece;
    };

    return feedPiece;
  }

  /**
   * Feed a raw numbered proxy stream frame:
   * - `{ kind: "begin", exchangeId, path, caller, number, status?, headers?, requestBody?, stop? }`
   * - `{ kind: "piece", exchangeId, number, chunk }`
   * - `{ kind: "end", exchangeId, number }`
   */
  feed(frame) {
    if (!frame || typeof frame !== 'object') return;
    const id = typeof frame.exchangeId === 'string' && frame.exchangeId ? frame.exchangeId : 'default';
    const num = typeof frame.number === 'number' ? frame.number : 0;
    if (frame.kind === 'begin') {
      const ex = this.exchange({ path: frame.path, caller: frame.caller, stop: frame.stop });
      this.#activeExchanges.set(id, ex);
      ex.begin(num, frame);
      return;
    }
    if (frame.kind === 'piece') {
      let ex = this.#activeExchanges.get(id);
      if (!ex) {
        ex = this.exchange({ path: frame.path, caller: frame.caller, stop: frame.stop });
        this.#activeExchanges.set(id, ex);
      }
      ex.piece(num, frame.chunk ?? frame.payload);
      return;
    }
    if (frame.kind === 'end') {
      const ex = this.#activeExchanges.get(id);
      if (ex) {
        ex.end(num);
        this.#activeExchanges.delete(id);
      }
    }
  }

  #tell(name, event) {
    const prog = event.caller.program.toLowerCase();
    for (const listener of this.#listeners) {
      if (listener.name !== name) continue;
      if (listener.program && listener.program !== prog) continue;
      try {
        listener.run(event);
      } catch (err) {
        if (err instanceof UnsupportedStopError) throw err;
        // A listener fault never breaks the stream or other listeners.
      }
    }
  }
}

export {
  EVENT_KINDS,
  PROXY_UNAVAILABLE_REASONS,
  ProxyNotAvailable,
  UNKNOWN,
  UnsupportedStopError,
  classifyProxyAvailability,
  makeEvent,
  normalizeCaller,
} from '../shape/events.mjs';
export { createStreamFramer, safeJson } from '../shape/sse.mjs';
export { anthropic } from '../formats/anthropic/index.mjs';
export { openai } from '../formats/openai/index.mjs';
export { google } from '../formats/google/index.mjs';
export { DEFAULT_HARNESSES, findHarnessTools, toolHasRole } from '../harnesses/index.mjs';
export {
  createNdjsonParser,
  createRawStreamConsumer,
  connectNexusRawStream,
  connectNexusRawStreamSocket,
  connectProxyRawStream,
  createNexusIpcRpc,
  queryNexusProxyStatus,
} from './raw-stream.mjs';
export {
  SUPPORTED_ENCODINGS,
  normalizeEncoding,
  createStreamDecoder,
  decodeBody,
  encodeBody,
  encodeModifiedRequest,
} from '../shape/codec.mjs';
