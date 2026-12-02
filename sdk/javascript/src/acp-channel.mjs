/** Owned custom Gateway WebSocket; current native-primary access, not full ACP lifecycle. */
import { randomUUID } from 'node:crypto';
import { inspect } from 'node:util';
import WebSocket from 'ws';
import { FRAME_BYTES, JsonNumber, AcpProtocolError, parseAcpMessage, stringifyAcpJson, jsonObject } from './acp-json.mjs';
import { NEXUS_SESSION_METHODS, controlOutcome, queueMutateParams, queueResult } from './acp-extensions.mjs';

const BYTES = 32 * 1024 * 1024, FRAMES = 16, REQUESTS = 8, CALLBACKS = 8;
export class AcpChannelError extends Error {
  constructor(reason = 'closed') { super(`ACP channel ${reason}; emitted operation outcome may be unknown; not retried`); this.name = 'AcpChannelError'; }
}
export class AcpRemoteError extends Error {
  #response;
  constructor(response) {
    super('ACP peer returned an error; inspect response explicitly'); this.name = 'AcpRemoteError'; this.#response = response;
    this.code = response.value.error.code.asSafeInteger();
  }
  get response() { return this.#response; }
  get remoteMessage() { return this.#response.value.error.message; }
  get data() { return this.#response.value.error.data; }
  get hasData() { return Object.hasOwn(this.#response.value.error, 'data'); }
  [inspect.custom]() { return `${this.name}: ACP peer returned error ${this.code}`; }
}
const deferred = () => {
  let resolve, reject; const promise = new Promise((yes, no) => { resolve = yes; reject = no; });
  return { promise, resolve, reject };
};
const aborted = () => new AcpChannelError('aborted');
/** Consume foreign completion without retaining a channel/ticket in its late continuations. */
function foreignOutcome(promise, signal) {
  return new Promise(resolve => {
    const cell = { resolve };
    const finish = result => {
      const complete = cell.resolve; cell.resolve = undefined;
      signal.removeEventListener('abort', cancel); complete?.(result);
    };
    const cancel = () => finish({ ok: false, aborted: true });
    Promise.resolve(promise).then(value => finish({ ok: true, value }), () => finish({ ok: false }));
    signal.addEventListener('abort', cancel, { once: true }); if (signal.aborted) cancel();
  });
}

export class AcpChannel {
  #intent;
  #ws; #stopped = false; #opened = false; #failure; #opening = deferred(); #closed = deferred(); #socketClosed = deferred();
  #pending = new Map(); #callbacks = new Map(); #handlers = new Map(); #tasks = new Set();
  #normal = []; #control = []; #pumping = false; #pongs = 0;
  #in = { bytes: 0, frames: 0, normalBytes: 0, normalFrames: 0 };
  #out = { bytes: 0, frames: 0, normalBytes: 0, normalFrames: 0 };
  #updates = []; #heldUpdates = new Set(); #updateWake; #iterator = false; #connectSignal; #connectAbort;

  static async connect(gateway, token, agentId, sessionId, options = {}) {
    const channel = new AcpChannel(gateway, token, agentId, sessionId, options);
    await channel.#opening.promise; return channel;
  }
  constructor(gateway, token, agentId, sessionId, { signal, onPermission, callbacks = {}, handshakeTimeoutMs = 10_000, intent } = {}) {
    if (intent !== undefined && intent !== 'initial-launch-authentication') throw new TypeError('invalid ACP channel intent');
    this.#intent = intent;
    let origin;
    try { origin = new URL(gateway); } catch { throw new TypeError('invalid Gateway origin'); }
    if (typeof gateway !== 'string' || !['http:', 'https:'].includes(origin.protocol) || origin.username || origin.password || gateway.includes('?') || gateway.includes('#')) throw new TypeError('invalid Gateway origin');
    if (typeof token !== 'string' || !token || /[\r\n]/u.test(token)) throw new TypeError('invalid bearer token');
    for (const id of [agentId, sessionId]) if (typeof id !== 'string' || !id.trim() || Buffer.byteLength(id) > 4096 || /[\p{Cc}]/u.test(id)) throw new TypeError('invalid exact binding');
    if (signal?.aborted) throw aborted();
    if (!Number.isSafeInteger(handshakeTimeoutMs) || handshakeTimeoutMs < 1 || handshakeTimeoutMs > 60_000) throw new TypeError('invalid opening deadline');
    if (onPermission !== undefined && typeof onPermission !== 'function') throw new TypeError('invalid permission handler');
    if (!jsonObject(callbacks)) throw new TypeError('invalid callback handlers');
    const registrations = Object.entries(callbacks);
    if (registrations.some(([method, handler]) => !method || typeof handler !== 'function')) throw new TypeError('invalid callback handlers');
    for (const [method, handler] of registrations) this.#handlers.set(method, handler);
    if (onPermission) this.#handlers.set('session/request_permission', onPermission);
    // All failure/close joins resolve. Only caller-facing operations reject.
    this.#opening.promise.catch(() => {});
    const url = new URL(`${gateway.replace(/\/+$/u, '')}/api/v1/agents/${encodeURIComponent(agentId)}/acp`);
    url.searchParams.set('expectedSessionId', sessionId); url.protocol = url.protocol === 'https:' ? 'wss:' : 'ws:';
    if (intent !== undefined) url.searchParams.set('intent', 'initial-launch-authentication');
    if (signal?.aborted) throw aborted();
    const ws = this.#ws = new WebSocket(url, 'nexus-acp-v1', {
      headers: { Authorization: `Bearer ${token}` }, followRedirects: false,
      perMessageDeflate: false, skipUTF8Validation: false, maxPayload: FRAME_BYTES, autoPong: false,
      maxFragments: 1024, maxBufferedChunks: 1024, handshakeTimeout: handshakeTimeoutMs,
      agent: false,
    });
    ws.on('error', () => this.#stop(new AcpChannelError('unavailable')));
    ws.once('unexpected-response', (_request, response) => {
      response.destroy(); this.#stop(new AcpChannelError(`unavailable (HTTP ${response.statusCode})`));
    });
    ws.once('close', () => { this.#socketClosed.resolve(); this.#stop(new AcpChannelError('closed')); });
    ws.once('open', () => {
      if (this.#stopped) return;
      if (ws.protocol !== 'nexus-acp-v1') { this.#stop(new AcpChannelError('protocol failure')); return; }
      this.#opened = true; this.#opening.resolve();
    });
    ws.on('ping', data => {
      if (this.#stopped) return;
      // Library control frames are outside ACP admission. Bound their separate staging too:
      // at most 16 x 125 payload bytes, rather than unbounded automatic pong writes.
      if (this.#pongs >= 16) { this.#stop(new AcpChannelError('control capacity exceeded')); return; }
      this.#pongs++;
      this.#task(new Promise((resolve, reject) => ws.pong(data, true, error => error ? reject(error) : resolve()))
        .finally(() => { this.#pongs--; }));
    });
    ws.on('message', (data, binary) => {
      if (this.#stopped) return;
      let lease;
      try {
        if (binary) throw new AcpChannelError('protocol failure');
        // ws assembles at most one separately bounded frame before SDK admission. Charge it
        // before decoding, then classify ordinary notification traffic against the reserve.
        lease = this.#reserve(this.#in, data.byteLength, true);
        const frame = parseAcpMessage(data);
        if (frame.kind === 'notification') lease.asNormal();
        this.#receive(frame, lease);
      } catch { lease?.release(); this.#stop(new AcpChannelError('protocol or capacity failure')); }
    });
    if (signal) {
      this.#connectSignal = signal; this.#connectAbort = () => this.#stop(aborted());
      signal.addEventListener('abort', this.#connectAbort, { once: true });
      if (signal.aborted) this.#connectAbort();
    }
  }
  get closed() { return this.#closed.promise; }
  get limits() { return Object.freeze({ maxFrameBytes: FRAME_BYTES, retainedBytesPerDirection: BYTES, retainedFramesPerDirection: FRAMES, maxOutstandingRequests: REQUESTS, maxCallbacks: CALLBACKS }); }
  #check() { if (this.#stopped || !this.#opened) throw this.#failure ?? new AcpChannelError('closed'); }
  #task(promise) {
    this.#tasks.add(promise);
    void promise.then(() => this.#tasks.delete(promise), () => { this.#tasks.delete(promise); this.#stop(new AcpChannelError('unavailable')); });
  }
  #reserve(ledger, bytes, control) {
    this.#check();
    if (bytes > FRAME_BYTES || ledger.bytes + bytes > BYTES || ledger.frames >= FRAMES ||
        (!control && (ledger.normalBytes + bytes > BYTES - FRAME_BYTES || ledger.normalFrames >= FRAMES - 2))) throw new AcpChannelError('capacity exceeded');
    let normal = !control;
    ledger.bytes += bytes; ledger.frames++; if (normal) { ledger.normalBytes += bytes; ledger.normalFrames++; }
    let refs = 1;
    return {
      retain() { if (refs <= 0) throw new AcpChannelError('released admission'); refs++; },
      asNormal() {
        if (normal) return;
        if (ledger.normalBytes + bytes > BYTES - FRAME_BYTES || ledger.normalFrames >= FRAMES - 2) throw new AcpChannelError('capacity exceeded');
        normal = true; ledger.normalBytes += bytes; ledger.normalFrames++;
      },
      release() {
        if (refs <= 0 || --refs !== 0) return;
        ledger.bytes -= bytes; ledger.frames--; if (normal) { ledger.normalBytes -= bytes; ledger.normalFrames--; }
      },
    };
  }
  #enqueue(raw, lease, control, pending, dependency) {
    // Serialization and other caller-owned code may synchronously close this channel.
    // Never resurrect a drained queue or take another lease reference after that fence.
    this.#check();
    const wait = deferred(), item = { raw, lease, wait, pending, dependency,
      prompt: pending?.promptContext === undefined ? undefined : { state: 'queued' } };
    lease.retain(); (control ? this.#control : this.#normal).push(item);
    if (pending) pending.item = item;
    this.#pump(); return wait.promise;
  }
  #withdraw(item, queue) {
    const index = queue.indexOf(item); if (index < 0) return;
    queue.splice(index, 1); item.wait.reject(aborted()); item.lease.release();
    if (!item.prompt) return;
    item.prompt.state = 'withdrawn';
    for (let i = this.#control.length - 1; i >= 0; i--) {
      const cancel = this.#control[i]; if (cancel.dependency !== item.prompt) continue;
      this.#control.splice(i, 1);
      cancel.wait.reject(new AcpChannelError('dependent prompt withdrawn')); cancel.lease.release();
    }
  }
  #pump() {
    if (this.#pumping || this.#stopped) return;
    this.#pumping = true;
    const task = (async () => {
      try {
        while (!this.#stopped) {
          // A dependent cancel cannot overtake its exact queued prompt. Ready
          // callback replies still bypass it; otherwise drain ordinary FIFO so
          // initialize/config work preceding that prompt keeps its order.
          const ready = this.#control.findIndex(item => item.dependency?.state !== 'queued');
          const item = ready < 0 ? this.#normal.shift() : this.#control.splice(ready, 1)[0]; if (!item) break;
          if (item.dependency?.state === 'withdrawn') {
            item.wait.reject(new AcpChannelError('dependent prompt withdrawn')); item.lease.release(); continue;
          }
          if (item.prompt) item.prompt.state = 'writing';
          if (item.pending) item.pending.emitted = true;
          try {
            await new Promise((resolve, reject) => this.#ws.send(item.raw, { binary: false, compress: false }, error => error ? reject(error) : resolve()));
            if (item.prompt) item.prompt.state = 'sent'; item.wait.resolve();
          } catch { item.wait.reject(new AcpChannelError('write unavailable')); this.#stop(new AcpChannelError('write unavailable')); }
          finally { item.lease.release(); }
        }
      } finally { this.#pumping = false; }
    })(); this.#task(task);
  }
  async requestRaw(raw, { signal } = {}) {
    this.#check(); if (signal?.aborted) throw aborted();
    const frame = parseAcpMessage(raw);
    if (frame.kind !== 'request') throw new TypeError('requestRaw requires one ACP request');
    if (this.#pending.has(frame.idKey) || this.#pending.size >= REQUESTS) throw new AcpChannelError('request capacity exceeded');
    const lease = this.#reserve(this.#out, Buffer.byteLength(frame.raw), false);
    const wait = deferred(), pending = { wait, lease, emitted: false, raw: frame.raw, signal, abort: undefined, item: undefined,
      promptContext: frame.method === 'session/prompt' && typeof frame.value.params?.sessionId === 'string' ? frame.value.params.sessionId : undefined };
    let retired = false;
    const retire = () => {
      if (retired) return; retired = true;
      try { signal?.removeEventListener('abort', pending.abort); }
      finally { if (this.#pending.get(frame.idKey) === pending) this.#pending.delete(frame.idKey); lease.release(); }
    };
    pending.retire = retire;
    pending.abort = () => {
      pending.wait?.reject(aborted()); pending.wait = undefined;
      if (!pending.emitted) {
        this.#withdraw(pending.item, this.#normal);
        retire();
      }
    };
    this.#pending.set(frame.idKey, pending);
    try { void this.#enqueue(frame.raw, lease, false, pending).catch(() => {}); }
    catch (error) { retire(); wait.reject(error); return wait.promise; }
    signal?.addEventListener('abort', pending.abort, { once: true }); if (signal?.aborted) pending.abort();
    return wait.promise;
  }
  async notifyRaw(raw, { signal } = {}) {
    this.#check(); if (signal?.aborted) throw aborted();
    const frame = parseAcpMessage(raw);
    if (frame.kind !== 'notification') throw new TypeError('notifyRaw requires one ACP notification');
    const control = frame.method === 'session/cancel';
    // Capture only preceding queued work, while its ordinary frame lease is
    // owned. The dependency retains only a constant-size lifecycle token, never
    // the prompt/raw/pending record or its potentially large context string.
    const context = frame.value.params?.sessionId;
    const dependency = control && typeof context === 'string'
      ? this.#normal.findLast(item => item.prompt && item.pending.promptContext === context)?.prompt : undefined;
    const lease = this.#reserve(this.#out, Buffer.byteLength(frame.raw), control);
    const wait = deferred(), submission = { emitted: false, item: undefined };
    const abort = () => {
      wait.reject(aborted());
      if (!submission.emitted) {
        this.#withdraw(submission.item, control ? this.#control : this.#normal);
      }
    };
    try {
      void this.#enqueue(frame.raw, lease, control, submission, dependency).then(wait.resolve, wait.reject);
      signal?.addEventListener('abort', abort, { once: true }); if (signal?.aborted) abort();
      await wait.promise;
    }
    finally { signal?.removeEventListener('abort', abort); lease.release(); }
  }
  async request(method, params, options) {
    const frame = await this.requestRaw(stringifyAcpJson({ jsonrpc: '2.0', id: `sdk_${randomUUID()}`, method, params }), options);
    if (Object.hasOwn(frame.value, 'error')) throw new AcpRemoteError(frame);
    return frame.value.result;
  }
  // Default only when omitted. Explicit empty/null/nested opt-outs remain caller-owned;
  // this negotiates the public scope, never reruns/upgrades native initialization.
  async initialize({ clientCapabilities = { session: { configOptions: { boolean: {} } } }, clientInfo, signal } = {}) {
    const result = await this.request('initialize', { protocolVersion: 1, clientCapabilities, ...(clientInfo === undefined ? {} : { clientInfo }) }, { signal });
    if (!jsonObject(result) || !(result.protocolVersion instanceof JsonNumber) || result.protocolVersion.asSafeInteger() !== 1) throw new AcpProtocolError();
    return result;
  }
  get intent() { return this.#intent; }
  attachExisting() {
    if (this.#intent !== undefined) throw new TypeError('bootstrap channel has no primary session; reconnect after promotion');
    this.#check(); const channel = this;
    return Object.freeze({ sessionId: 'primary',
      async prompt(content, options) {
        const result = await channel.request('session/prompt', { sessionId: 'primary', prompt: content }, options);
        if (!jsonObject(result) || !['end_turn', 'max_tokens', 'max_turn_requests', 'refusal', 'cancelled'].includes(result.stopReason)) throw new AcpProtocolError();
        return result;
      },
      cancel(options) { return channel.notifyRaw('{"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":"primary"}}', options); },
      // Nexus extensions. Each is one request with no retry; an unadvertised or refused method
      // surfaces as AcpRemoteError, exactly as the peer answered it.
      async sendQueuedNow(options) { return controlOutcome(await channel.request(NEXUS_SESSION_METHODS.sendQueuedNow, { sessionId: 'primary' }, options)); },
      async backgroundTask(options) { return controlOutcome(await channel.request(NEXUS_SESSION_METHODS.backgroundTask, { sessionId: 'primary' }, options)); },
      async queueSnapshot(options) { return queueResult(await channel.request(NEXUS_SESSION_METHODS.queueSnapshot, { sessionId: 'primary' }, options)); },
      async queueMutate(mutation, options) { return queueResult(await channel.request(NEXUS_SESSION_METHODS.queueMutate, queueMutateParams(mutation), options)); },
    });
  }
  registerCallback(method, handler) {
    this.#check(); if (typeof method !== 'string' || !method || typeof handler !== 'function' || this.#handlers.has(method)) throw new TypeError('invalid or duplicate callback handler');
    this.#handlers.set(method, handler); return () => { if (this.#handlers.get(method) === handler) this.#handlers.delete(method); };
  }
  #receive(frame, lease) {
    if (frame.kind === 'response') {
      try {
        const pending = this.#pending.get(frame.idKey); if (!pending) throw new AcpChannelError('unowned response');
        pending.retire(); pending.wait?.resolve(frame); pending.wait = undefined;
      } finally { lease.release(); }
    } else if (frame.kind === 'request') {
      if (this.#callbacks.has(frame.idKey) || this.#callbacks.size >= CALLBACKS) { lease.release(); throw new AcpChannelError('callback capacity exceeded'); }
      const ticket = { controller: new AbortController(), used: false };
      this.#callbacks.set(frame.idKey, ticket);
      this.#task(this.#callback(frame, lease, ticket));
    } else {
      this.#updates.push({ frame, lease }); const wake = this.#updateWake; this.#updateWake = undefined; wake?.();
    }
  }
  async #callback(frame, lease, ticket) {
    try {
      const permission = frame.method === 'session/request_permission', handler = this.#handlers.get(frame.method);
      const options = permission ? frame.value.params?.options : undefined;
      if (permission && (!jsonObject(frame.value.params) || typeof frame.value.params.sessionId !== 'string' ||
          !jsonObject(frame.value.params.toolCall) || typeof frame.value.params.toolCall.toolCallId !== 'string' ||
          !Array.isArray(options) || options.some(option => !jsonObject(option) || typeof option.optionId !== 'string' ||
            typeof option.name !== 'string' || !['allow_once', 'allow_always', 'reject_once', 'reject_always'].includes(option.kind)))) throw new AcpChannelError('invalid permission request');
      let result, error;
      if (handler) {
        // Enter foreign code outside the receive dispatcher. Closing aborts this SDK wait, not it.
        const foreign = Promise.resolve().then(() => handler(frame, { signal: ticket.controller.signal }));
        const outcome = await foreignOutcome(foreign, ticket.controller.signal);
        if (this.#stopped || outcome.aborted) return;
        if (outcome.ok) result = outcome.value;
      }
      if (permission) {
        const outcome = result?.outcome;
        if (!jsonObject(outcome) || (outcome.outcome !== 'cancelled' && !(outcome.outcome === 'selected' && typeof outcome.optionId === 'string' && options.some(option => option.optionId === outcome.optionId)))) result = { outcome: { outcome: 'cancelled' } };
      } else if (!handler) error = { code: -32601, message: 'client method unsupported' };
      else if (result === undefined) error = { code: -32603, message: 'client handler unavailable' };
      if (this.#stopped || ticket.used) return;
      const raw = stringifyAcpJson({ jsonrpc: '2.0', id: frame.value.id, ...(error ? { error } : { result }) });
      // Encoding can run Proxy traps even though ordinary accessors are refused. Refresh
      // authority after it, in addition to the central reserve/enqueue closed fences.
      if (this.#stopped || ticket.used) return;
      const outbound = this.#reserve(this.#out, Buffer.byteLength(raw), true);
      ticket.used = true;
      try { await this.#enqueue(raw, outbound, true); } finally { outbound.release(); }
    } finally {
      ticket.controller.abort(); this.#callbacks.delete(frame.idKey); lease.release();
    }
  }
  updates() {
    this.#check(); if (this.#iterator) throw new TypeError('ACP updates already has a consumer');
    this.#iterator = true; let held, done = false, reading = false; const channel = this;
    return {
      [Symbol.asyncIterator]() { return this; },
      async next() {
        if (reading) throw new TypeError('only one pending update receive is supported');
        if (held) { held.release(); channel.#heldUpdates.delete(held); held = undefined; }
        if (done) return { done: true, value: undefined };
        reading = true;
        try {
          while (!channel.#updates.length) {
            channel.#check(); await new Promise(resolve => { channel.#updateWake = resolve; });
            if (done) return { done: true, value: undefined };
          }
          channel.#check(); const item = channel.#updates.shift(); held = item.lease; channel.#heldUpdates.add(held);
          return { done: false, value: item.frame };
        } finally { reading = false; }
      },
      async return() { done = true; if (held) { held.release(); channel.#heldUpdates.delete(held); held = undefined; } channel.#iterator = false; const wake = channel.#updateWake; channel.#updateWake = undefined; wake?.(); return { done: true, value: undefined }; },
    };
  }
  #stop(reason) {
    if (this.#stopped) return;
    this.#stopped = true; this.#failure = reason; this.#opening.reject(reason);
    this.#connectSignal?.removeEventListener('abort', this.#connectAbort);
    for (const pending of [...this.#pending.values()]) { pending.wait?.reject(reason); pending.wait = undefined; pending.retire(); }
    for (const ticket of this.#callbacks.values()) ticket.controller.abort();
    for (const item of [...this.#normal, ...this.#control]) { item.wait.reject(reason); item.lease.release(); }
    this.#normal.length = 0; this.#control.length = 0;
    for (const item of this.#updates.splice(0)) item.lease.release();
    for (const lease of this.#heldUpdates) lease.release(); this.#heldUpdates.clear();
    this.#handlers.clear(); const wake = this.#updateWake; this.#updateWake = undefined; wake?.();
    this.#ws.terminate();
    void (async () => {
      await this.#socketClosed.promise;
      while (this.#tasks.size) await Promise.allSettled([...this.#tasks]);
      this.#closed.resolve();
    })();
  }
  close() { this.#stop(new AcpChannelError('closed')); return this.closed; }
}
