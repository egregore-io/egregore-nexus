// Daemon hook-decisions relay client (T-118).
//
// Plain-Node ESM module (.mjs + .d.mts, same convention as ws.mjs and
// daemonPushRelay.mjs): zero TypeScript syntax, zero path aliases, Node
// built-ins only, and zero synchronous filesystem/SQLite I/O.
//
// Speaks single-line NDJSON over the daemon's Unix domain socket or Windows named pipe advertised in
// `<nexus_home>/hook-decisions/endpoint.json`. Multiplexes all WebSocket
// session subscribers onto a single unfiltered daemon `subscribe` connection.

import { randomBytes } from "node:crypto";
import { readFile } from "node:fs/promises";
import { createConnection } from "node:net";
import { homedir } from "node:os";
import { join } from "node:path";

const MAX_INBOUND_LINE_BYTES = 1024 * 1024; // 1 MiB
const MAX_OUTBOUND_RESPOND_LINE_BYTES = 64 * 1024; // 64 KiB
const DEFAULT_TIMEOUT_MS = 10_000;
const DEFAULT_RECONNECT_BASE_MS = 100;
const DEFAULT_RECONNECT_MAX_MS = 5_000;

// Same bounds as `connectLocalIpcSocket` in daemon/pipeConnect.ts, which this plain-Node module cannot import.
const PIPE_RETRY_BUDGET_MS = 2_000;
const PIPE_RETRY_INTERVAL_MS = 20;

/** One error for every route that cannot read permission requests. Never an empty list. */
export const HOOK_DECISIONS_UNAVAILABLE = Object.freeze({
  status: 503,
  error: Object.freeze({
    code: "hook_decisions_unavailable",
    message: "Permission requests cannot be read because the Nexus daemon service is not reachable.",
  }),
});

const ACTION_DIGEST_RE = /^[0-9a-f]{64}$/;
const ALLOWED_PROVENANCE = new Set(["native_hook", "native_acp"]);
const ALLOWED_RULE_CONTEXT_KEYS = new Set([
  "projectId",
  "toolId",
  "actionDigest",
  "provenance",
  "mcpServer",
  "mcpTool",
]);

export class HookDecisionsUnavailableError extends Error {
  constructor(message = "hook decisions daemon is unavailable", options) {
    super(message);
    this.name = "HookDecisionsUnavailableError";
    if (options?.code !== undefined) this.code = options.code;
    if (options?.cause !== undefined) this.cause = options.cause;
  }
}

function isPlainObject(value) {
  if (!value || typeof value !== "object" || Array.isArray(value)) return false;
  const proto = Object.getPrototypeOf(value);
  return proto === Object.prototype || proto === null;
}

function isNonBlankString(value) {
  return typeof value === "string" && value.trim().length > 0;
}

function nonEmptyString(value) {
  return typeof value === "string" && value.trim().length > 0
    ? value.trim()
    : undefined;
}

export function sanitizeRuleContext(value) {
  if (!isPlainObject(value)) return undefined;
  for (const key of Object.keys(value)) {
    if (!ALLOWED_RULE_CONTEXT_KEYS.has(key)) return undefined;
  }
  if (!isNonBlankString(value.projectId)) return undefined;
  if (!isNonBlankString(value.toolId)) return undefined;
  if (
    typeof value.actionDigest !== "string" ||
    !ACTION_DIGEST_RE.test(value.actionDigest)
  ) {
    return undefined;
  }
  if (
    typeof value.provenance !== "string" ||
    !ALLOWED_PROVENANCE.has(value.provenance)
  ) {
    return undefined;
  }
  if (value.mcpServer !== undefined && !isNonBlankString(value.mcpServer)) {
    return undefined;
  }
  if (value.mcpTool !== undefined && !isNonBlankString(value.mcpTool)) {
    return undefined;
  }
  const clean = {
    projectId: value.projectId,
    toolId: value.toolId,
    actionDigest: value.actionDigest,
    provenance: value.provenance,
  };
  if (value.mcpServer !== undefined) clean.mcpServer = value.mcpServer;
  if (value.mcpTool !== undefined) clean.mcpTool = value.mcpTool;
  return clean;
}

export function sanitizeHookRequestItem(item) {
  if (!isPlainObject(item)) return item;
  const { ruleContext, ...rest } = item;
  if (item.method === "session/request_permission") {
    const clean = sanitizeRuleContext(ruleContext);
    if (clean !== undefined) {
      return { ...rest, ruleContext: clean };
    }
  }
  return rest;
}

/**
 * Buffer-level NDJSON line splitter. Splits on raw 0x0a (`\n`) bytes BEFORE
 * decoding UTF-8 so multi-byte characters split across socket chunks never
 * corrupt, and enforces an exact byte cap per line.
 */
function createNdjsonLineParser(onLine, maxBytes = MAX_INBOUND_LINE_BYTES) {
  let chunks = [];
  let bufferedBytes = 0;

  return {
    push(chunk) {
      const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
      let offset = 0;
      while (offset < buf.length) {
        const nl = buf.indexOf(0x0a, offset);
        if (nl === -1) {
          const rem = buf.subarray(offset);
          if (bufferedBytes + rem.length > maxBytes) {
            chunks = [];
            bufferedBytes = 0;
            return new Error(`NDJSON line exceeds ${maxBytes} bytes`);
          }
          chunks.push(rem);
          bufferedBytes += rem.length;
          return null;
        }
        const segment = buf.subarray(offset, nl);
        const lineLen = bufferedBytes + segment.length;
        if (lineLen > maxBytes) {
          chunks = [];
          bufferedBytes = 0;
          return new Error(`NDJSON line exceeds ${maxBytes} bytes`);
        }
        let lineBuf;
        if (chunks.length === 0) {
          lineBuf = segment;
        } else {
          chunks.push(segment);
          lineBuf = Buffer.concat(chunks, lineLen);
          chunks = [];
          bufferedBytes = 0;
        }
        if (lineBuf.length > 0 && lineBuf[lineBuf.length - 1] === 0x0d) {
          lineBuf = lineBuf.subarray(0, lineBuf.length - 1);
        }
        if (lineBuf.length > 0) {
          onLine(lineBuf.toString("utf8"));
        }
        offset = nl + 1;
      }
      return null;
    },
    reset() {
      chunks = [];
      bufferedBytes = 0;
    },
  };
}

function isPreConnectRetryableCode(code) {
  return code === "ENOENT" || code === "ECONNREFUSED";
}

function isBusyPipe(address, code) {
  return (
    address.startsWith("\\\\.\\pipe\\") &&
    (code === "EBUSY" || code === "ENOENT" || code === "EPIPE")
  );
}

// Request IDs are scoped to the runtime that opened them.
function offerKey(item) {
  return JSON.stringify([item.agentId, item.runtimeId, item.requestId]);
}

function matchesAgent(sub, item) {
  return !sub.currentAgentId || sub.currentAgentId === item.agentId;
}

function positiveNumber(value, fallback) {
  return typeof value === "number" && Number.isFinite(value) && value > 0
    ? value
    : fallback;
}

class HookDecisionsClientImpl {
  #nexusHomeOption;
  #timeoutMs;
  #reconnectBaseMs;
  #reconnectMaxMs;
  #manifestCache = null;
  #closed = false;
  #clientId = randomBytes(6).toString("hex");
  #incarnationCounter = 0;

  // Single multiplexed subscribe connection state.
  #subscribers = new Map(); // sessionId -> Set<Subscriber>
  #globalSubscribers = new Set(); // Set<GlobalSubscriber>
  #onGlobalChange = null;
  #openItemsBySession = new Map(); // sessionId -> Map<offerKey, sanitizedItem>
  #subscribeSocket = null;
  #connecting = false;
  #daemonConnected = false;
  #lastConnectFailed = false;
  #lastDaemonIncarnation = null;
  #reconnectTimer = null;
  #reconnectAttempt = 0;

  // In-flight one-shot request sockets (list / respond) for prompt abort on close().
  #inFlight = new Set();

  constructor(options = {}) {
    this.#nexusHomeOption = nonEmptyString(options.nexusHome);
    this.#timeoutMs = positiveNumber(options.timeoutMs, DEFAULT_TIMEOUT_MS);
    this.#reconnectBaseMs = positiveNumber(
      options.reconnectBaseMs,
      DEFAULT_RECONNECT_BASE_MS,
    );
    this.#reconnectMaxMs = Math.max(
      this.#reconnectBaseMs,
      positiveNumber(options.reconnectMaxMs, DEFAULT_RECONNECT_MAX_MS),
    );
    this.#onGlobalChange =
      typeof options.onGlobalChange === "function" ? options.onGlobalChange : null;
  }

  setOnGlobalChange(cb) {
    this.#onGlobalChange = typeof cb === "function" ? cb : null;
  }

  #notifyGlobalChange() {
    if (!this.#onGlobalChange) return;
    try {
      this.#onGlobalChange();
    } catch {
      // Isolate callback errors.
    }
  }

  #resolveManifestPath() {
    const home =
      this.#nexusHomeOption ??
      nonEmptyString(process.env.NEXUS_HOME) ??
      join(homedir(), ".nexus");
    return join(home, "hook-decisions", "endpoint.json");
  }

  #invalidateManifest() {
    this.#manifestCache = null;
  }

  async #getManifest(forceRefresh = false) {
    if (!forceRefresh && this.#manifestCache) {
      return { manifest: this.#manifestCache, fromCache: true };
    }
    const manifestPath = this.#resolveManifestPath();
    let raw;
    try {
      raw = await readFile(manifestPath, "utf8");
    } catch (error) {
      this.#manifestCache = null;
      throw new HookDecisionsUnavailableError(
        "hook decisions endpoint manifest unavailable",
        { code: error?.code ?? "ENOENT", cause: error },
      );
    }
    let parsed;
    try {
      parsed = JSON.parse(raw);
    } catch (error) {
      this.#manifestCache = null;
      throw new HookDecisionsUnavailableError(
        "hook decisions endpoint manifest is malformed",
        { code: "INVALID_MANIFEST", cause: error },
      );
    }
    if (
      !isPlainObject(parsed) ||
      parsed.version !== 1 ||
      !isNonBlankString(parsed.socketPath) ||
      !isNonBlankString(parsed.token)
    ) {
      this.#manifestCache = null;
      throw new HookDecisionsUnavailableError(
        "hook decisions endpoint manifest has invalid schema",
        { code: "INVALID_MANIFEST" },
      );
    }
    const manifest = {
      version: 1,
      socketPath: parsed.socketPath,
      token: parsed.token,
      streamIncarnation: nonEmptyString(parsed.streamIncarnation) ?? "",
    };
    this.#manifestCache = manifest;
    return { manifest, fromCache: false };
  }

  #mintStreamIncarnation(daemonIncarnation) {
    this.#incarnationCounter += 1;
    const prefix = nonEmptyString(daemonIncarnation) ?? "offline";
    return `${prefix}:${this.#clientId}:${this.#incarnationCounter}`;
  }

  #totalSubscribers() {
    let total = this.#globalSubscribers.size;
    for (const set of this.#subscribers.values()) {
      total += set.size;
    }
    return total;
  }

  /** True while the live subscription holds the daemon's current open requests. */
  isLive() {
    return this.#daemonConnected;
  }

  listAllOpen() {
    const out = [];
    for (const sessionMap of this.#openItemsBySession.values()) {
      for (const item of sessionMap.values()) {
        out.push(item);
      }
    }
    out.sort((a, b) => (a.createdAtMs ?? 0) - (b.createdAtMs ?? 0));
    return out;
  }

  subscribeGlobal(handlers = {}) {
    if (this.#closed) {
      return { close: () => {} };
    }
    const sub = {
      handlers,
      seq: 0,
      snapshotSent: false,
      closed: false,
    };
    this.#globalSubscribers.add(sub);

    if (this.#daemonConnected) {
      queueMicrotask(() => {
        if (sub.closed || this.#closed || sub.snapshotSent || !this.#daemonConnected) return;
        sub.snapshotSent = true;
        sub.seq = 0;
        try {
          sub.handlers.onSnapshot?.({
            t: "permissions.snapshot",
            seq: 0,
            items: this.listAllOpen(),
          });
        } catch {
          // Isolate subscriber callback errors.
        }
      });
    } else {
      if (this.#lastConnectFailed) {
        queueMicrotask(() => {
          if (sub.closed || this.#closed || sub.snapshotSent) return;
          sub.snapshotSent = true;
          try {
            sub.handlers.onUnavailable?.({
              t: "permissions.unavailable",
              reason: "hook decisions daemon is unavailable",
            });
          } catch {
            // Isolate subscriber callback errors.
          }
        });
      }
      this.#ensureSubscribeConnection();
    }

    return {
      close: () => {
        if (sub.closed) return;
        sub.closed = true;
        this.#globalSubscribers.delete(sub);
        if (this.#totalSubscribers() === 0) {
          this.#teardownSubscribeConnection();
        }
      },
    };
  }

  ingestDaemonFrameForTest(frame) {
    if (!frame || typeof frame !== "object") return;
    if (frame.t === "acp.requests.snapshot") {
      this.#handleDaemonSnapshot(frame, frame.streamIncarnation ?? "test");
    } else if (frame.t === "acp.request") {
      this.#handleDaemonOpen(frame);
    } else if (frame.t === "acp.request.settled") {
      this.#handleDaemonSettled(frame);
    }
  }

  subscribe(sessionId, handlers = {}, defaults = {}) {
    if (this.#closed || !isNonBlankString(sessionId)) {
      return () => {};
    }
    const defaultAgentId = nonEmptyString(defaults?.agentId) ?? "";
    const defaultRuntimeId = nonEmptyString(defaults?.runtimeId);
    const existing = [...(this.#subscribers.get(sessionId) ?? [])].find(
      (other) => other.currentAgentId === defaultAgentId && other.currentRuntimeId,
    );
    const sub = {
      sessionId,
      handlers,
      defaultAgentId,
      resolveRuntime: defaults?.resolveRuntime,
      bindingRead: null,
      currentAgentId: defaultAgentId,
      currentRuntimeId: defaultRuntimeId ?? existing?.currentRuntimeId,
      streamIncarnation: null,
      seq: 0,
      snapshotSent: false,
      offline: false,
      closed: false,
    };
    let set = this.#subscribers.get(sessionId);
    if (!set) {
      set = new Set();
      this.#subscribers.set(sessionId, set);
    }
    set.add(sub);

    if (this.#daemonConnected) {
      queueMicrotask(() => {
        if (sub.closed || this.#closed || sub.snapshotSent || !this.#daemonConnected) return;
        this.#emitSnapshotForSubscriber(sub, this.#lastDaemonIncarnation);
      });
    } else {
      if (this.#lastConnectFailed) {
        queueMicrotask(() => {
          if (sub.closed || this.#closed || sub.snapshotSent) return;
          this.#emitUnavailableForSubscriber(sub);
        });
      }
      this.#ensureSubscribeConnection();
    }

    return () => {
      if (sub.closed) return;
      sub.closed = true;
      const bucket = this.#subscribers.get(sessionId);
      if (bucket) {
        bucket.delete(sub);
        if (bucket.size === 0) this.#subscribers.delete(sessionId);
      }
      if (this.#totalSubscribers() === 0) {
        this.#teardownSubscribeConnection();
      }
    };
  }

  #teardownSubscribeConnection() {
    if (this.#reconnectTimer) {
      clearTimeout(this.#reconnectTimer);
      this.#reconnectTimer = null;
    }
    const sock = this.#subscribeSocket;
    this.#subscribeSocket = null;
    if (sock && !sock.destroyed) {
      sock.destroy();
    }
    this.#connecting = false;
    this.#daemonConnected = false;
    this.#lastConnectFailed = false;
    this.#lastDaemonIncarnation = null;
    this.#reconnectAttempt = 0;
    this.#openItemsBySession.clear();
  }

  #ensureSubscribeConnection() {
    if (
      this.#closed ||
      this.#daemonConnected ||
      this.#connecting ||
      this.#subscribeSocket ||
      this.#reconnectTimer ||
      this.#totalSubscribers() === 0
    ) {
      return;
    }
    void this.#connectSubscribe();
  }

  async #connectSubscribe() {
    if (
      this.#closed ||
      this.#connecting ||
      this.#daemonConnected ||
      this.#totalSubscribers() === 0
    ) {
      return;
    }
    this.#connecting = true;
    let manifest;
    try {
      ({ manifest } = await this.#getManifest(true));
    } catch {
      this.#connecting = false;
      this.#onSubscribeUnavailable();
      return;
    }
    if (this.#closed || this.#totalSubscribers() === 0) {
      this.#connecting = false;
      return;
    }

    const sock = createConnection({ path: manifest.socketPath });
    this.#subscribeSocket = sock;
    let gotInitialSnapshot = false;

    const parser = createNdjsonLineParser((line) => {
      if (this.#subscribeSocket !== sock || this.#closed) return;
      let frame;
      try {
        frame = JSON.parse(line);
      } catch {
        return;
      }
      if (!isPlainObject(frame)) return;
      if (typeof frame.error === "string") {
        this.#invalidateManifest();
        if (!sock.destroyed) sock.destroy();
        return;
      }
      if (frame.t === "acp.requests.snapshot") {
        if (!Array.isArray(frame.items)) return;
        gotInitialSnapshot = true;
        this.#connecting = false;
        this.#handleDaemonSnapshot(frame, manifest.streamIncarnation);
        return;
      }
      if (!gotInitialSnapshot) return;
      if (frame.t === "acp.request") {
        this.#handleDaemonOpen(frame);
        return;
      }
      if (frame.t === "acp.request.settled") {
        this.#handleDaemonSettled(frame);
      }
    }, MAX_INBOUND_LINE_BYTES);

    sock.once("connect", () => {
      if (this.#subscribeSocket !== sock || this.#closed) {
        sock.destroy();
        return;
      }
      const line = `${JSON.stringify({ token: manifest.token, op: "subscribe" })}\n`;
      sock.write(line);
    });

    sock.on("data", (chunk) => {
      if (this.#subscribeSocket !== sock || this.#closed) return;
      const err = parser.push(chunk);
      if (err) {
        this.#invalidateManifest();
        sock.destroy();
      }
    });

    sock.on("error", () => {
      this.#invalidateManifest();
    });

    sock.on("close", () => {
      if (this.#subscribeSocket !== sock) return;
      this.#subscribeSocket = null;
      this.#daemonConnected = false;
      this.#connecting = false;
      this.#invalidateManifest();
      this.#openItemsBySession.clear();
      parser.reset();
      if (this.#closed || this.#totalSubscribers() === 0) return;
      this.#onSubscribeUnavailable();
    });
  }

  #onSubscribeUnavailable() {
    this.#lastConnectFailed = true;
    if (this.#closed || this.#totalSubscribers() === 0) return;
    for (const bucket of this.#subscribers.values()) {
      for (const sub of [...bucket]) {
        if (!sub.closed && !sub.offline) {
          this.#emitUnavailableForSubscriber(sub);
        }
      }
    }
    for (const sub of [...this.#globalSubscribers]) {
      if (sub.closed) continue;
      sub.snapshotSent = true;
      try {
        sub.handlers.onUnavailable?.({
          t: "permissions.unavailable",
          reason: "hook decisions daemon is unavailable",
        });
      } catch {
        // Isolate subscriber callback errors.
      }
    }
    this.#scheduleReconnect();
  }

  #scheduleReconnect() {
    if (
      this.#closed ||
      this.#daemonConnected ||
      this.#connecting ||
      this.#subscribeSocket ||
      this.#reconnectTimer ||
      this.#totalSubscribers() === 0
    ) {
      return;
    }
    const exp = Math.min(this.#reconnectAttempt, 10);
    const delay = Math.min(
      this.#reconnectBaseMs * 2 ** exp,
      this.#reconnectMaxMs,
    );
    this.#reconnectAttempt += 1;
    this.#reconnectTimer = setTimeout(() => {
      this.#reconnectTimer = null;
      this.#ensureSubscribeConnection();
    }, delay);
    this.#reconnectTimer.unref?.();
  }

  #emitUnavailableForSubscriber(sub) {
    const agentId = sub.currentAgentId || sub.defaultAgentId;
    const runtimeId = sub.currentRuntimeId || sub.sessionId;
    sub.currentAgentId = agentId;
    sub.bindingRead = null;
    sub.offline = true;
    sub.seq = 0;
    sub.snapshotSent = true;
    try {
      sub.handlers.onUnavailable?.({
        t: "acp.requests.unavailable",
        agentId,
        sessionId: sub.sessionId,
        runtimeId,
        ...HOOK_DECISIONS_UNAVAILABLE,
      });
    } catch {
      // Subscriber callback errors must not break fanout for other subscribers.
    }
  }

  #emitSnapshotForSubscriber(sub, daemonIncarnation, override = {}) {
    const sessionItemsMap = this.#openItemsBySession.get(sub.sessionId);
    const candidates = [...(sessionItemsMap?.values() ?? [])].filter(
      (item) => matchesAgent(sub, item),
    );
    const runtimes = new Set(candidates.map((item) => item.runtimeId));
    // A multiplexed daemon snapshot takes its header from its first item. It
    // cannot select between two runtimes for the same session and agent.
    const soleRuntime = runtimes.size === 1 ? candidates[0].runtimeId : undefined;
    const emptyRuntime = runtimes.size === 0 ? override.runtimeId : undefined;
    const runtimeId = sub.currentRuntimeId ?? soleRuntime ?? emptyRuntime;
    const items = candidates.filter((item) => item.runtimeId === runtimeId);
    const agentId = sub.currentAgentId || items[0]?.agentId || override.agentId || "";
    const streamIncarnation = this.#mintStreamIncarnation(daemonIncarnation);
    sub.streamIncarnation = streamIncarnation;
    sub.currentAgentId = agentId;
    sub.currentRuntimeId = runtimeId;
    sub.seq = 0;
    sub.snapshotSent = true;
    sub.offline = false;
    try {
      sub.handlers.onSnapshot?.({
        t: "acp.requests.snapshot",
        agentId,
        sessionId: sub.sessionId,
        runtimeId: runtimeId ?? sub.sessionId,
        streamIncarnation,
        seq: 0,
        items,
      });
    } catch {
      // Subscriber callback errors must not break fanout for other subscribers.
    }
  }

  async #refreshRuntime(sub) {
    if (!sub.resolveRuntime || sub.closed || sub.offline) return;
    if (sub.bindingRead) {
      sub.bindingRead.again = true;
      return;
    }
    // Only an external source snapshot or an outage invalidates this read.
    // Publishing our own confirmed binding may advance the viewer's stream
    // while another offer is already waiting for an authoritative read.
    const read = { again: false };
    sub.bindingRead = read;
    try {
      do {
        read.again = false;
        let confirmed;
        try {
          confirmed = await sub.resolveRuntime();
        } catch {
          // Keep the current binding if the authenticated read is unavailable.
        }
        if (sub.closed || sub.bindingRead !== read) return;
        if (isNonBlankString(confirmed) && confirmed !== sub.currentRuntimeId) {
          sub.currentRuntimeId = confirmed;
          this.#emitSnapshotForSubscriber(sub, this.#lastDaemonIncarnation);
        }
      } while (read.again && !sub.closed && sub.bindingRead === read);
    } finally {
      if (sub.bindingRead === read) sub.bindingRead = null;
    }
  }

  #handleDaemonSnapshot(frame, manifestIncarnation) {
    this.#openItemsBySession.clear();
    for (const raw of frame.items) {
      const item = sanitizeHookRequestItem(raw);
      if (
        !isPlainObject(item) ||
        !isNonBlankString(item.sessionId) ||
        !isNonBlankString(item.runtimeId) ||
        !isNonBlankString(item.requestId)
      ) {
        continue;
      }
      let sessionMap = this.#openItemsBySession.get(item.sessionId);
      if (!sessionMap) {
        sessionMap = new Map();
        this.#openItemsBySession.set(item.sessionId, sessionMap);
      }
      sessionMap.set(offerKey(item), item);
    }
    const daemonInc =
      nonEmptyString(frame.streamIncarnation) ??
      nonEmptyString(manifestIncarnation) ??
      "daemon";
    this.#daemonConnected = true;
    this.#lastConnectFailed = false;
    this.#reconnectAttempt = 0;
    this.#lastDaemonIncarnation = daemonInc;

    for (const sub of [...this.#globalSubscribers]) {
      if (sub.closed) continue;
      sub.snapshotSent = true;
      sub.seq = 0;
      try {
        sub.handlers.onSnapshot?.({
          t: "permissions.snapshot",
          seq: 0,
          items: this.listAllOpen(),
        });
      } catch {
        // Isolate subscriber callback errors.
      }
    }
    this.#notifyGlobalChange();

    for (const bucket of this.#subscribers.values()) {
      for (const sub of [...bucket]) {
        if (sub.closed) continue;
        const matchingFrameMeta =
          frame.sessionId === sub.sessionId && matchesAgent(sub, frame)
            ? {
                agentId: nonEmptyString(frame.agentId),
                runtimeId: nonEmptyString(frame.runtimeId),
              }
            : {};
        sub.bindingRead = null;
        this.#emitSnapshotForSubscriber(sub, daemonInc, matchingFrameMeta);
        const sessionItems = this.#openItemsBySession.get(sub.sessionId);
        if (sessionItems) {
          const other = [...sessionItems.values()].find(
            (item) => matchesAgent(sub, item) && item.runtimeId !== sub.currentRuntimeId,
          );
          if (other) void this.#refreshRuntime(sub);
        }
      }
    }
  }

  #handleDaemonOpen(frame) {
    const {
      t: _t,
      streamIncarnation: frameInc,
      seq: _seq,
      ...rawItem
    } = frame;
    const item = sanitizeHookRequestItem(rawItem);
    if (
      !isPlainObject(item) ||
      !isNonBlankString(item.sessionId) ||
      !isNonBlankString(item.requestId)
    ) {
      return;
    }
    if (!isNonBlankString(item.runtimeId)) return;
    const bucket = this.#subscribers.get(item.sessionId);
    let sessionMap = this.#openItemsBySession.get(item.sessionId);
    if (!sessionMap) {
      sessionMap = new Map();
      this.#openItemsBySession.set(item.sessionId, sessionMap);
    }
    sessionMap.set(offerKey(item), item);

    for (const sub of [...this.#globalSubscribers]) {
      if (sub.closed) continue;
      sub.seq += 1;
      try {
        sub.handlers.onOpen?.({
          t: "permissions.open",
          seq: sub.seq,
          item,
        });
      } catch {
        // Isolate subscriber callback errors.
      }
    }
    this.#notifyGlobalChange();

    if (!bucket || bucket.size === 0) return;

    const itemRuntimeId = nonEmptyString(item.runtimeId);
    const itemAgentId = nonEmptyString(item.agentId);
    const daemonInc = nonEmptyString(frameInc) ?? this.#lastDaemonIncarnation;

    for (const sub of [...bucket]) {
      if (sub.closed || !sub.snapshotSent || !matchesAgent(sub, item)) continue;
      const runtimeChanged = sub.currentRuntimeId && sub.currentRuntimeId !== itemRuntimeId;
      if (runtimeChanged || sub.bindingRead) void this.#refreshRuntime(sub);
      if (runtimeChanged) continue;
      if (!sub.currentRuntimeId) {
        this.#emitSnapshotForSubscriber(sub, daemonInc, {
          agentId: itemAgentId,
          runtimeId: itemRuntimeId,
        });
        continue;
      }
      sub.seq += 1;
      try {
        sub.handlers.onOpen?.({
          t: "acp.request",
          streamIncarnation: sub.streamIncarnation,
          seq: sub.seq,
          ...item,
        });
      } catch {
        // Isolate subscriber callback errors.
      }
    }
  }

  #handleDaemonSettled(frame) {
    if (!isNonBlankString(frame.sessionId) || !isNonBlankString(frame.requestId)) {
      return;
    }
    const sessionMap = this.#openItemsBySession.get(frame.sessionId);
    // A late settlement has no authority to change a binding, or to remove a
    // different runtime's offer with the same ID.
    if (!sessionMap?.delete(offerKey(frame))) return;
    if (sessionMap.size === 0) this.#openItemsBySession.delete(frame.sessionId);

    const {
      t: _t,
      streamIncarnation: _frameInc,
      seq: _seq,
      ...rest
    } = frame;
    for (const sub of [...this.#globalSubscribers]) {
      if (sub.closed) continue;
      sub.seq += 1;
      try {
        sub.handlers.onSettled?.({
          t: "permissions.settled",
          seq: sub.seq,
          ...rest,
        });
      } catch {
        // Isolate subscriber callback errors.
      }
    }
    this.#notifyGlobalChange();

    const bucket = this.#subscribers.get(frame.sessionId);
    if (!bucket || bucket.size === 0) return;

    for (const sub of [...bucket]) {
      if (sub.closed || !sub.snapshotSent || !matchesAgent(sub, frame) ||
          frame.runtimeId !== sub.currentRuntimeId) continue;
      sub.seq += 1;
      try {
        sub.handlers.onSettled?.({
          t: "acp.request.settled",
          streamIncarnation: sub.streamIncarnation,
          seq: sub.seq,
          ...rest,
        });
      } catch {
        // Isolate subscriber callback errors.
      }
    }
  }

  async #oneShotRequest(payloadBuilder, options = {}) {
    if (this.#closed) {
      throw new HookDecisionsUnavailableError("hook decisions client closed");
    }
    const maxOutboundBytes = options.maxOutboundBytes;

    const executeAttempt = async (forceRefresh) => {
      const { manifest, fromCache } = await this.#getManifest(forceRefresh);
      if (this.#closed) {
        throw new HookDecisionsUnavailableError("hook decisions client closed");
      }
      const line = `${JSON.stringify(payloadBuilder(manifest.token))}\n`;
      if (
        maxOutboundBytes !== undefined &&
        Buffer.byteLength(line, "utf8") > maxOutboundBytes
      ) {
        throw new RangeError(
          `hook decisions payload exceeds ${maxOutboundBytes} bytes`,
        );
      }

      return new Promise((resolve, reject) => {
        if (this.#closed) {
          reject(
            new HookDecisionsUnavailableError("hook decisions client closed"),
          );
          return;
        }
        const sock = createConnection({ path: manifest.socketPath });
        let settled = false;
        let connected = false;
        let timer = null;

        const finish = (err, value) => {
          if (settled) return;
          settled = true;
          if (timer) {
            clearTimeout(timer);
            timer = null;
          }
          this.#inFlight.delete(entry);
          if (!sock.destroyed) sock.destroy();
          if (err) reject(err);
          else resolve({ value, fromCache });
        };

        const entry = {
          socket: sock,
          abort: (err) => finish(err),
        };
        this.#inFlight.add(entry);

        timer = setTimeout(() => {
          this.#invalidateManifest();
          finish(
            new HookDecisionsUnavailableError(
              "hook decisions request timed out",
              { code: "ETIMEDOUT" },
            ),
          );
        }, this.#timeoutMs);
        timer.unref?.();

        const parser = createNdjsonLineParser((responseLine) => {
          let parsed;
          try {
            parsed = JSON.parse(responseLine);
          } catch (error) {
            finish(
              new HookDecisionsUnavailableError(
                "hook decisions daemon returned malformed JSON",
                { cause: error },
              ),
            );
            return;
          }
          finish(null, parsed);
        }, MAX_INBOUND_LINE_BYTES);

        sock.once("connect", () => {
          if (settled) return;
          connected = true;
          sock.write(line);
        });

        sock.on("data", (chunk) => {
          if (settled) return;
          const parseErr = parser.push(chunk);
          if (parseErr) {
            this.#invalidateManifest();
            finish(
              new HookDecisionsUnavailableError(parseErr.message, {
                cause: parseErr,
              }),
            );
          }
        });

        sock.on("error", (error) => {
          this.#invalidateManifest();
          const retryable = !connected && isPreConnectRetryableCode(error?.code);
          const wrapped = new HookDecisionsUnavailableError(
            error?.message || "hook decisions socket error",
            { code: error?.code, cause: error },
          );
          wrapped.retryableWithFreshManifest = retryable;
          wrapped.busyPipe = !connected && isBusyPipe(manifest.socketPath, error?.code);
          finish(wrapped);
        });

        sock.on("close", () => {
          if (!settled) {
            this.#invalidateManifest();
            finish(
              new HookDecisionsUnavailableError(
                "hook decisions daemon closed connection before responding",
              ),
            );
          }
        });
      });
    };

    let attempt;
    const pipeDeadline = Date.now() + Math.min(PIPE_RETRY_BUDGET_MS, this.#timeoutMs);
    const executeWhenPipeIsFree = async (forceRefresh) => {
      while (true) {
        try {
          return await executeAttempt(forceRefresh);
        } catch (error) {
          if (!error?.busyPipe || this.#closed || Date.now() >= pipeDeadline) throw error;
          await new Promise((resolve) => setTimeout(resolve, PIPE_RETRY_INTERVAL_MS));
        }
      }
    };
    try {
      attempt = await executeWhenPipeIsFree(false);
    } catch (error) {
      if (
        error instanceof HookDecisionsUnavailableError &&
        error.retryableWithFreshManifest &&
        !this.#closed
      ) {
        this.#invalidateManifest();
        attempt = await executeAttempt(true);
      } else {
        throw error;
      }
    }

    if (
      isPlainObject(attempt.value) &&
      attempt.value.error === "unauthorized"
    ) {
      this.#invalidateManifest();
      if (attempt.fromCache && !this.#closed) {
        attempt = await executeAttempt(true);
      }
      if (
        isPlainObject(attempt.value) &&
        attempt.value.error === "unauthorized"
      ) {
        this.#invalidateManifest();
        throw new HookDecisionsUnavailableError(
          "hook decisions daemon rejected token",
          { code: "UNAUTHORIZED" },
        );
      }
    }

    return attempt.value;
  }

  async list(sessionId) {
    const response = await this.#oneShotRequest((token) => ({
      token,
      op: "list",
      ...(isNonBlankString(sessionId) ? { sessionId } : {}),
    }));
    if (!isPlainObject(response) || !Array.isArray(response.items)) {
      throw new HookDecisionsUnavailableError(
        typeof response?.error === "string"
          ? `hook decisions list failed: ${response.error}`
          : "hook decisions daemon returned invalid list response",
      );
    }
    return response.items.map((item) => sanitizeHookRequestItem(item));
  }

  async respond(sessionId, requestId, body) {
    const response = await this.#oneShotRequest(
      (token) => ({
        token,
        op: "respond",
        sessionId,
        requestId,
        body,
      }),
      { maxOutboundBytes: MAX_OUTBOUND_RESPOND_LINE_BYTES },
    );
    if (!isPlainObject(response) || typeof response.status !== "number") {
      throw new HookDecisionsUnavailableError(
        typeof response?.error === "string"
          ? `hook decisions respond failed: ${response.error}`
          : "hook decisions daemon returned invalid respond response",
      );
    }
    return {
      status: response.status,
      body: response.body,
    };
  }

  close() {
    if (this.#closed) return;
    this.#closed = true;
    this.#teardownSubscribeConnection();
    const closeErr = new HookDecisionsUnavailableError(
      "hook decisions client closed",
    );
    for (const entry of [...this.#inFlight]) {
      entry.abort(closeErr);
    }
    this.#inFlight.clear();
    for (const bucket of this.#subscribers.values()) {
      for (const sub of bucket) {
        sub.closed = true;
      }
    }
    this.#subscribers.clear();
    for (const sub of this.#globalSubscribers) {
      sub.closed = true;
    }
    this.#globalSubscribers.clear();
    this.#manifestCache = null;
  }
}

export { HookDecisionsClientImpl as HookDecisionsClient };

export function createHookDecisionsClient(options = {}) {
  return new HookDecisionsClientImpl(options);
}

let sharedClient;

export function getSharedHookDecisionsClient() {
  if (!sharedClient) {
    sharedClient = createHookDecisionsClient();
  }
  return sharedClient;
}

export const sharedHookDecisionsClient = getSharedHookDecisionsClient;

export function closeSharedHookDecisionsClient() {
  sharedClient?.close();
  sharedClient = undefined;
}
