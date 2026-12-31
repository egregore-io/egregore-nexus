// Plain-JS process-local push event hub for T-1161 additive Gateway WebSocket frames:
//   1. `agent.lifecycle` (and `sys.agent.lifecycle` developer events)
//   2. `session.transcript.updated` (strictly post-commit, coalesced, monotonic latestSeq)
//   3. `session.model` (fingerprint-deduplicated model catalog / switch / active state)
//
// Plain-Node ESM loadable (.mjs + .d.mts) so ws.mjs and daemonPushRelay.mjs can import
// it without TypeScript transforms or path aliases.

const LIFECYCLE_RING_LIMIT = 512;
const ACTIVE_COMMAND_TTL_MS = 10 * 60_000;
const SESSION_MAP_LIMIT = 1024;

export function canonicalJsonFingerprint(value) {
  if (Array.isArray(value)) {
    return `[${value.map((item) => (item === undefined ? "null" : canonicalJsonFingerprint(item))).join(",")}]`;
  }
  if (value && typeof value === "object") {
    const keys = Object.keys(value).sort();
    const parts = [];
    for (const key of keys) {
      if (value[key] === undefined) continue;
      parts.push(`${JSON.stringify(key)}:${canonicalJsonFingerprint(value[key])}`);
    }
    return `{${parts.join(",")}}`;
  }
  return JSON.stringify(value);
}

export function sessionModelContentFingerprint(frame) {
  if (!frame || typeof frame !== "object") return "";
  const { ts: _ts, t: _t, ...rest } = frame;
  return canonicalJsonFingerprint(rest);
}

export function normalizeLifecycleIncarnation(incarnation) {
  if (!incarnation || typeof incarnation !== "object" || Array.isArray(incarnation)) {
    return null;
  }
  const id = typeof incarnation.id === "string" && incarnation.id.trim()
    ? incarnation.id.trim()
    : undefined;
  const startedAt = typeof incarnation.startedAt === "number"
    && Number.isFinite(incarnation.startedAt)
    && incarnation.startedAt > 0
    ? incarnation.startedAt
    : undefined;
  if (!id || startedAt === undefined) return null;
  return { id, startedAt };
}

export function createGatewayPushEvents() {
  const lifecycleListeners = new Set();
  const transcriptListeners = new Set();
  const sessionModelListeners = new Set();
  const sessionModelInvalidationListeners = new Set();
  const daemonModelStateHandlers = new Set();
  const mcpHubChangedHandlers = new Set();
  const pluginChangedHandlers = new Set();
  const logSettingsChangedHandlers = new Set();

  const lifecycleRevisionByAgent = new Map();
  const activeCommandByAgent = new Map();
  const agentBySession = new Map();
  const agentByName = new Map();
  const lifecycleRing = [];
  let lifecycleSeq = 0;

  const transcriptStates = new Map();
  const latestModelBySession = new Map();

  function rememberMapping(map, key, value) {
    if (!key || !value) return;
    if (map.has(key)) map.delete(key);
    else if (map.size >= SESSION_MAP_LIMIT) {
      const oldest = map.keys().next().value;
      if (oldest !== undefined) map.delete(oldest);
    }
    map.set(key, value);
  }

  function nextLifecycleRevision(agentId) {
    const prev = lifecycleRevisionByAgent.get(agentId) ?? 0;
    const next = prev + 1;
    if (lifecycleRevisionByAgent.has(agentId)) lifecycleRevisionByAgent.delete(agentId);
    else if (lifecycleRevisionByAgent.size >= SESSION_MAP_LIMIT) {
      const oldest = lifecycleRevisionByAgent.keys().next().value;
      if (oldest !== undefined) lifecycleRevisionByAgent.delete(oldest);
    }
    lifecycleRevisionByAgent.set(agentId, next);
    return next;
  }

  function rememberLifecycleCommand({ commandId, agentId, sessionId, name, action }) {
    if (!commandId || !action) return;
    const entry = {
      commandId,
      agentId: agentId ?? null,
      sessionId: sessionId ?? null,
      name: name ?? null,
      action,
      at: Date.now(),
    };
    if (agentId) activeCommandByAgent.set(agentId, entry);
    if (agentId && sessionId) rememberMapping(agentBySession, sessionId, agentId);
    if (agentId && name) rememberMapping(agentByName, name, agentId);
  }

  function resolveAgentId({ agentId, sessionId, name }) {
    if (typeof agentId === "string" && agentId.trim()) return agentId.trim();
    if (typeof sessionId === "string" && agentBySession.has(sessionId)) {
      return agentBySession.get(sessionId);
    }
    if (typeof name === "string" && agentByName.has(name)) {
      return agentByName.get(name);
    }
    return undefined;
  }

  function activeLifecycleCommandFor(agentId) {
    if (!agentId) return undefined;
    const entry = activeCommandByAgent.get(agentId);
    if (!entry) return undefined;
    if (Date.now() - entry.at > ACTIVE_COMMAND_TTL_MS) {
      activeCommandByAgent.delete(agentId);
      return undefined;
    }
    return entry;
  }

  function emitAgentLifecycle(input) {
    const agentId = typeof input?.agentId === "string" ? input.agentId.trim() : "";
    if (!agentId) return undefined;
    const sessionId = typeof input.sessionId === "string" && input.sessionId.trim()
      ? input.sessionId.trim()
      : null;
    if (sessionId) rememberMapping(agentBySession, sessionId, agentId);
    const active = activeLifecycleCommandFor(agentId);
    const commandId = input.commandId !== undefined
      ? (input.commandId ?? null)
      : (active?.commandId ?? null);
    const action = input.action ?? active?.action ?? "start";
    const phase = input.phase;
    const revision = nextLifecycleRevision(agentId);
    const incarnation = normalizeLifecycleIncarnation(input.incarnation);
    const incarnationRevision = incarnation
      && Number.isSafeInteger(input.incarnationRevision)
      && input.incarnationRevision > 0
      ? input.incarnationRevision
      : null;
    const ts = typeof input.ts === "string" && input.ts.trim()
      ? input.ts
      : new Date().toISOString();

    const frame = {
      t: "agent.lifecycle",
      commandId,
      agentId,
      sessionId,
      action,
      phase,
      revision,
      detail: input.detail ?? null,
      error: input.error ?? null,
      incarnation,
      incarnationRevision,
      ...(input.member !== undefined ? { member: input.member ?? null } : {}),
      ts,
    };

    if (["ready", "stopped", "completed", "failed"].includes(phase) && commandId && active?.commandId === commandId) {
      activeCommandByAgent.delete(agentId);
    }

    const seq = ++lifecycleSeq;
    const envelope = {
      kind: "agent_lifecycle",
      topic: "sys.agent.lifecycle",
      seq,
      ts: Date.parse(ts) || Date.now(),
      ...(sessionId ? { sessionId } : {}),
      lifecycle: phase,
      data: frame,
    };
    lifecycleRing.push(envelope);
    if (lifecycleRing.length > LIFECYCLE_RING_LIMIT) {
      lifecycleRing.splice(0, lifecycleRing.length - LIFECYCLE_RING_LIMIT);
    }
    for (const listener of [...lifecycleListeners]) {
      try {
        listener(frame, envelope);
      } catch {
        // Isolate subscriber errors.
      }
    }
    return frame;
  }

  function replayAgentLifecycleSince(afterSeq) {
    return lifecycleRing.filter((entry) => entry.seq > afterSeq);
  }

  function latestLifecycleSeq() {
    return lifecycleSeq;
  }

  function subscribeAgentLifecycle(listener) {
    lifecycleListeners.add(listener);
    return () => lifecycleListeners.delete(listener);
  }

  function publishTranscriptUpdated({ agentId, sessionId, seq }) {
    const cleanAgent = typeof agentId === "string" ? agentId.trim() : "";
    const cleanSession = typeof sessionId === "string" ? sessionId.trim() : "";
    if (!cleanAgent || !cleanSession) return;
    rememberMapping(agentBySession, cleanSession, cleanAgent);
    let entry = transcriptStates.get(cleanSession);
    if (!entry) {
      if (transcriptStates.size >= SESSION_MAP_LIMIT) {
        const oldest = transcriptStates.keys().next().value;
        if (oldest !== undefined) transcriptStates.delete(oldest);
      }
      entry = {
        agentId: cleanAgent,
        sessionId: cleanSession,
        latestSeq: 0,
        lastEmittedSeq: 0,
        pending: false,
        ts: "",
      };
      transcriptStates.set(cleanSession, entry);
    }
    const nextSeq = Number.isSafeInteger(seq) && seq > entry.latestSeq
      ? seq
      : entry.latestSeq + 1;
    entry.agentId = cleanAgent;
    entry.latestSeq = nextSeq;
    entry.ts = new Date().toISOString();
    if (entry.pending) return;
    entry.pending = true;
    queueMicrotask(() => {
      entry.pending = false;
      if (entry.latestSeq <= 0 || entry.latestSeq <= entry.lastEmittedSeq) return;
      entry.lastEmittedSeq = entry.latestSeq;
      const frame = {
        t: "session.transcript.updated",
        agentId: entry.agentId,
        sessionId: entry.sessionId,
        latestSeq: entry.latestSeq,
        ts: entry.ts,
      };
      for (const listener of [...transcriptListeners]) {
        try {
          listener(frame);
        } catch {
          // Isolate subscriber errors.
        }
      }
    });
  }

  function latestTranscriptState(sessionId) {
    const entry = transcriptStates.get(sessionId);
    if (!entry || entry.latestSeq <= 0) return undefined;
    return {
      t: "session.transcript.updated",
      agentId: entry.agentId,
      sessionId: entry.sessionId,
      latestSeq: entry.latestSeq,
      ts: entry.ts || new Date().toISOString(),
    };
  }

  function subscribeTranscriptUpdated(listener) {
    transcriptListeners.add(listener);
    return () => transcriptListeners.delete(listener);
  }

  function publishSessionModel(frame) {
    if (!frame || typeof frame !== "object") return false;
    const agentId = typeof frame.agentId === "string" ? frame.agentId.trim() : "";
    const sessionId = typeof frame.sessionId === "string" ? frame.sessionId.trim() : "";
    if (!agentId || !sessionId) return false;
    rememberMapping(agentBySession, sessionId, agentId);
    const normalized = {
      ...frame,
      t: "session.model",
      agentId,
      sessionId,
      runtimeId: frame.runtimeId ?? frame.binding?.runtimeId ?? null,
      ts: typeof frame.ts === "string" && frame.ts.trim() ? frame.ts : new Date().toISOString(),
    };
    const fp = sessionModelContentFingerprint(normalized);
    const key = `${agentId}\u0000${sessionId}`;
    const prev = latestModelBySession.get(key);
    if (prev?.fp === fp) return false;
    if (latestModelBySession.has(key)) latestModelBySession.delete(key);
    else if (latestModelBySession.size >= SESSION_MAP_LIMIT) {
      const oldest = latestModelBySession.keys().next().value;
      if (oldest !== undefined) latestModelBySession.delete(oldest);
    }
    latestModelBySession.set(key, { frame: normalized, fp });
    for (const listener of [...sessionModelListeners]) {
      try {
        listener(normalized, fp);
      } catch {
        // Isolate subscriber errors.
      }
    }
    return true;
  }

  function subscribeSessionModel(listener) {
    sessionModelListeners.add(listener);
    return () => sessionModelListeners.delete(listener);
  }

  function invalidateSessionModel({ agentId, sessionId, runtimeId }) {
    if (!agentId && !sessionId) return;
    for (const listener of [...sessionModelInvalidationListeners]) {
      try {
        listener({ agentId: agentId ?? null, sessionId: sessionId ?? null, runtimeId: runtimeId ?? null });
      } catch {
        // Isolate subscriber errors.
      }
    }
  }

  function subscribeSessionModelInvalidations(listener) {
    sessionModelInvalidationListeners.add(listener);
    return () => sessionModelInvalidationListeners.delete(listener);
  }

  function registerDaemonModelStateHandler(handler) {
    daemonModelStateHandlers.add(handler);
    return () => daemonModelStateHandlers.delete(handler);
  }

  function notifyDaemonModelState(payload) {
    for (const handler of [...daemonModelStateHandlers]) {
      try {
        void Promise.resolve(handler(payload)).catch(() => {});
      } catch {
        // Isolate handler errors.
      }
    }
  }

  function registerMcpHubChangedHandler(handler) {
    mcpHubChangedHandlers.add(handler);
    return () => mcpHubChangedHandlers.delete(handler);
  }

  function notifyMcpHubChanged(payload) {
    for (const handler of [...mcpHubChangedHandlers]) {
      try {
        void Promise.resolve(handler(payload)).catch(() => {});
      } catch {
        // Isolate handler errors.
      }
    }
  }

  function registerPluginChangedHandler(handler) {
    pluginChangedHandlers.add(handler);
    return () => pluginChangedHandlers.delete(handler);
  }

  function notifyPluginChanged(payload) {
    for (const handler of [...pluginChangedHandlers]) {
      try {
        void Promise.resolve(handler(payload)).catch(() => {});
      } catch {
        // Isolate handler errors.
      }
    }
  }

  function registerLogSettingsChangedHandler(handler) {
    logSettingsChangedHandlers.add(handler);
    return () => logSettingsChangedHandlers.delete(handler);
  }

  function notifyLogSettingsChanged(payload) {
    for (const handler of [...logSettingsChangedHandlers]) {
      try {
        void Promise.resolve(handler(payload)).catch(() => {});
      } catch {
        // Isolate handler errors.
      }
    }
  }

  return {
    rememberLifecycleCommand,
    resolveAgentId,
    activeLifecycleCommandFor,
    emitAgentLifecycle,
    latestLifecycleSeq,
    replayAgentLifecycleSince,
    subscribeAgentLifecycle,
    publishTranscriptUpdated,
    latestTranscriptState,
    subscribeTranscriptUpdated,
    publishSessionModel,
    subscribeSessionModel,
    invalidateSessionModel,
    subscribeSessionModelInvalidations,
    registerDaemonModelStateHandler,
    notifyDaemonModelState,
    registerMcpHubChangedHandler,
    notifyMcpHubChanged,
    registerPluginChangedHandler,
    notifyPluginChanged,
    registerLogSettingsChangedHandler,
    notifyLogSettingsChanged,
  };
}

export const gatewayPushEvents = createGatewayPushEvents();
