// Gateway-primary RAM "Now" state store + bounded 2,048-delta / 4 MB resume ring (T-1160 r2.1).
//
// Plain-JS ESM module (.mjs + .d.mts) so ws.mjs and daemonPushRelay.mjs can load it under
// plain Node without TypeScript transforms or path aliases.

import { randomUUID } from "node:crypto";
import { agentAccessCaller, canAccessAgent, matchingGrants } from "../permissions/agentAccess";

export const NOW_TOPICS = Object.freeze([
  "now.agent.status",
  "now.session.turn",
  "now.agent.lifecycle",
  "now.session.model",
  "now.thread.head",
  "now.session.transcript_head",
]);

const NOW_TOPIC_SET = new Set(NOW_TOPICS);

export const CLASS_A_PROJECTION_KINDS = new Set([
  "identity.upserted",
  "runtime.upserted",
  "runtime.stopped",
  "presence.changed",
  "runtime.subagents.changed",
  "runtime.supervision.changed",
]);

export const CLASS_B_PROJECTION_KINDS = new Set([
  "message.accepted",
  "delivery.settled",
  "notification.emitted",
  "identity.removed",
  "identity.metadata.updated",
  "identity.lifecycle",
  "thread.declared",
  "thread.membership.changed",
  "topic.declared",
  "topic.subscription.changed",
  "grant.audit",
]);

export const DEFAULT_NOW_RING_MAX_DELTAS = 2048;
export const DEFAULT_NOW_RING_MAX_BYTES = 4 * 1024 * 1024;
export const ACTIVE_LIFECYCLE_TTL_MS = 10 * 60_000;
export const POST_TERMINAL_LIFECYCLE_TTL_MS = 5 * 60_000;

const TERMINAL_LIFECYCLE_PHASES = new Set(["ready", "stopped", "completed", "failed"]);

export function isNowTopic(topic) {
  return typeof topic === "string" && NOW_TOPIC_SET.has(topic);
}

export function isClassAProjectionKind(kind) {
  return typeof kind === "string" && CLASS_A_PROJECTION_KINDS.has(kind);
}

export function isClassBProjectionKind(kind) {
  return typeof kind === "string" && CLASS_B_PROJECTION_KINDS.has(kind);
}

function str(value) {
  return typeof value === "string" && value.trim() ? value.trim() : undefined;
}

function num(value) {
  return typeof value === "number" && Number.isFinite(value) ? value : undefined;
}

function posNum(value) {
  const parsed = num(value);
  return parsed !== undefined && parsed > 0 ? parsed : undefined;
}

function obj(value) {
  if (value && typeof value === "object" && !Array.isArray(value)) return value;
  if (typeof value === "string" && value.trim()) {
    try {
      const parsed = JSON.parse(value);
      if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) return parsed;
    } catch {
      return {};
    }
  }
  return {};
}

function canonicalPresence(status) {
  const value = str(status)?.toLowerCase();
  return !value || value === "stopped" || value === "offline" ? "offline" : value;
}

function canonicalRuntimeTransport(mode, transport, backend) {
  const chosen = str(transport) ?? str(backend);
  if (!chosen) return undefined;
  if (str(mode) === "headed" && (chosen === "mux" || chosen === "tmux")) return "pty";
  return chosen;
}

function normalizeModelReport(raw) {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) return undefined;
  const rev = Number(raw.reportRevision);
  if (!Number.isInteger(rev) || rev < 0) return undefined;
  return raw;
}

function normalizeSupervisionReport(raw) {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) return undefined;
  const rev = Number(raw.revision);
  if (!Number.isInteger(rev) || rev < 0) return undefined;
  return raw;
}

function parseGrants(raw, agentId) {
  if (!Array.isArray(raw)) return [];
  const grants = [];
  for (const item of raw) {
    const grant = obj(item);
    const role = str(grant.role);
    const principalAgentId = str(grant.principalAgentId ?? grant.principal_agent_id);
    const principalSessionId = str(grant.principalSessionId ?? grant.principal_session_id);
    const principalName = str(grant.principalName ?? grant.principal_name) ?? principalAgentId;
    if (!role || !principalName) continue;
    grants.push({
      agentId,
      principalProject: str(grant.principalProject ?? grant.principal_project) ?? "default",
      principalName,
      ...(principalSessionId ? { principalSessionId } : {}),
      ...(principalAgentId ? { principalAgentId } : {}),
      role,
    });
  }
  return grants;
}


export function hasDeviceReadScope(dp) {
  if (!dp || !dp.scopes) return false;
  if (typeof dp.scopes.has === "function") return dp.scopes.has("read");
  if (Array.isArray(dp.scopes)) return dp.scopes.includes("read");
  return false;
}

export function isDeviceResourceAllowedSync(dp, kind, id) {
  const clean = str(id);
  if (!clean) return false;
  const resources = dp?.resources;
  if (!resources || typeof resources !== "object") return false;
  if (kind === "agent") {
    if (Array.isArray(resources.denyAgentIds) && resources.denyAgentIds.includes(clean)) return false;
    return Array.isArray(resources.agentIds) && resources.agentIds.includes(clean);
  }
  if (kind === "thread") {
    if (Array.isArray(resources.denyThreadIds) && resources.denyThreadIds.includes(clean)) return false;
    return Array.isArray(resources.threadIds) && resources.threadIds.includes(clean);
  }
  if (kind === "project") {
    const projectIds = Array.isArray(resources.projectIds) ? resources.projectIds : [];
    if (projectIds.length === 0) return true;
    return projectIds.includes(clean);
  }
  return false;
}


/** T-1234 2(b): observation goes through the one shared agent-access rule (permissions/agentAccess). */
export function canObserveOwnerSync(owner, caller, permittedGrants = []) {
  if (!caller) return false;
  if (caller.devicePrincipal && !hasDeviceReadScope(caller.devicePrincipal)) return false;
  return canAccessAgent(caller, owner, permittedGrants, "observe");
}

function filterBoundObserveGrants(grants, caller) {
  if (!caller || !Array.isArray(grants)) return [];
  return matchingGrants(grants, agentAccessCaller(caller), "observe");
}

function isAgentMemberKind(kind) {
  const normalized = str(kind)?.toLowerCase() ?? "agent";
  return normalized === "agent" || normalized.endsWith(".agent");
}

function canonicalJsonHash(value) {
  if (Array.isArray(value)) return `[${value.map((v) => (v === undefined ? "null" : canonicalJsonHash(v))).join(",")}]`;
  if (value && typeof value === "object") {
    const keys = Object.keys(value).sort();
    return `{${keys.filter((k) => value[k] !== undefined).map((k) => `${JSON.stringify(k)}:${canonicalJsonHash(value[k])}`).join(",")}}`;
  }
  return JSON.stringify(value);
}

export function createGatewayNowStore(options = {}) {
  const gatewayBootId = str(options.gatewayBootId) ?? `gw_${randomUUID()}`;
  const maxRingDeltas = Math.max(1, Math.floor(options.maxRingDeltas ?? DEFAULT_NOW_RING_MAX_DELTAS));
  const maxRingBytes = Math.max(1024, Math.floor(options.maxRingBytes ?? DEFAULT_NOW_RING_MAX_BYTES));
  const nowFn = options.now ?? Date.now;

  let liveSeq = 0;
  let ringFloorSeq = 0;
  let ringBytes = 0;
  let hydrated = false;
  let bootstrapping = false;
  let daemonBootId = null;
  let authRevision = 1;

  const ring = [];
  const topicHeadSeq = new Map();
  const sharedCatalogCache = new Map();
  const sharedCatalogRefCounts = new Map();
  const hydratedWaiters = new Set();

  // Entity state maps
  const identities = new Map(); // agentId -> { agentId, name, owner, role, tier, metadata, accessGrants, updatedAt }
  const runtimes = new Map(); // runtimeId -> runtime record
  const remoteAgents = new Map(); // `${node}:${agentId}` -> ProjectedRemoteAgentRow
  const sessionTurns = new Map(); // sessionId -> turn & nativeQueue record
  const agentLifecycles = new Map(); // `${agentId}:${commandId}` -> { frame, updatedAt, terminalAt }
  const sessionModels = new Map(); // sessionId -> model frame (with shared immutable catalog refs)
  const threadHeads = new Map(); // key -> head record
  const threadMembers = new Map(); // threadIdOrName -> Set<string>
  const threadIdByName = new Map(); // threadName -> threadId
  const transcriptHeads = new Map(); // sessionId -> { agentId, sessionId, latestSeq, ts }

  const deltaListeners = new Set();
  const authInvalidationListeners = new Set();

  function notifyHydratedWaiters() {
    for (const resolve of [...hydratedWaiters]) {
      hydratedWaiters.delete(resolve);
      resolve(true);
    }
  }

  function markHydrated(value = true) {
    hydrated = Boolean(value);
    if (hydrated) {
      bootstrapping = false;
      notifyHydratedWaiters();
    }
  }

  function setBootstrapping(value = true) {
    if (!hydrated) bootstrapping = Boolean(value);
  }

  function waitUntilHydrated(timeoutMs = 2_000) {
    if (hydrated) return Promise.resolve(true);
    return new Promise((resolve) => {
      const done = (result) => {
        clearTimeout(timer);
        hydratedWaiters.delete(done);
        resolve(result);
      };
      const timer = setTimeout(() => done(hydrated), Math.max(1, timeoutMs));
      timer.unref?.();
      hydratedWaiters.add(done);
    });
  }

  function bumpAuthRevision(reason = "acl_change") {
    authRevision += 1;
    for (const listener of [...authInvalidationListeners]) {
      try {
        listener({ authRevision, reason });
      } catch {
        // Isolate subscriber errors.
      }
    }
  }

  function internImmutableCatalogPart(value) {
    if (value === undefined || value === null) return value;
    const hash = canonicalJsonHash(value);
    const existing = sharedCatalogCache.get(hash);
    if (existing) return existing;
    const frozen = Object.freeze(structuredClone(value));
    const byteSize = Buffer.byteLength(hash, "utf8");
    const entry = { hash, value: frozen, byteSize };
    if (sharedCatalogCache.size >= 512) {
      const oldest = sharedCatalogCache.keys().next().value;
      if (oldest !== undefined && !sharedCatalogRefCounts.has(oldest)) {
        sharedCatalogCache.delete(oldest);
      }
    }
    sharedCatalogCache.set(hash, entry);
    return entry;
  }

  function measureDeltaBytes(topic, data) {
    const sharedRefs = [];
    if (topic === "now.session.model" && data && typeof data === "object") {
      // Account shared immutable catalog/configOptions/selectors once while resident in the ring.
      const { configOptions, selectors, configured, modelCatalog, ...volatilePart } = data;
      let bytes = Buffer.byteLength(JSON.stringify(volatilePart), "utf8");
      for (const part of [configOptions, selectors, configured, modelCatalog]) {
        if (part === undefined) continue;
        const interned = internImmutableCatalogPart(part);
        sharedRefs.push(interned);
        const count = sharedCatalogRefCounts.get(interned.hash) ?? 0;
        if (count === 0) bytes += interned.byteSize;
        sharedCatalogRefCounts.set(interned.hash, count + 1);
      }
      return { bytes, sharedRefs };
    }
    return {
      bytes: Buffer.byteLength(JSON.stringify(data), "utf8"),
      sharedRefs,
    };
  }

  function releaseSharedRefs(entry) {
    if (!entry?.sharedRefs) return;
    for (const ref of entry.sharedRefs) {
      const next = (sharedCatalogRefCounts.get(ref.hash) ?? 1) - 1;
      if (next <= 0) {
        sharedCatalogRefCounts.delete(ref.hash);
      } else {
        sharedCatalogRefCounts.set(ref.hash, next);
      }
    }
  }

  function appendDelta(topic, entityKey, data, ts = nowFn()) {
    liveSeq += 1;
    const seq = liveSeq;
    const { bytes, sharedRefs } = measureDeltaBytes(topic, data);
    const entry = {
      liveSeq: seq,
      topic,
      entityKey,
      ts,
      data,
      byteSize: bytes,
      sharedRefs,
    };
    ring.push(entry);
    ringBytes += bytes;
    topicHeadSeq.set(topic, seq);

    while (ring.length > maxRingDeltas || (ring.length > 1 && ringBytes > maxRingBytes)) {
      const evicted = ring.shift();
      if (!evicted) break;
      ringBytes = Math.max(0, ringBytes - evicted.byteSize);
      releaseSharedRefs(evicted);
      ringFloorSeq = Math.max(ringFloorSeq, evicted.liveSeq);
    }
    if (ring.length === 1 && ringBytes > maxRingBytes) {
      const evicted = ring.shift();
      if (evicted) {
        ringBytes = Math.max(0, ringBytes - evicted.byteSize);
        releaseSharedRefs(evicted);
        ringFloorSeq = Math.max(ringFloorSeq, evicted.liveSeq);
      }
    }

    for (const listener of [...deltaListeners]) {
      try {
        listener(entry);
      } catch {
        // Isolate listener errors.
      }
    }
    return entry;
  }

  function runtimesForAgent(agentId) {
    const list = [];
    for (const rt of runtimes.values()) {
      if (rt.agentId === agentId) list.push(rt);
    }
    list.sort((a, b) => {
      const rank = (rt) => {
        const s = canonicalPresence(rt.presence);
        if (rt.active && (s === "online" || s === "busy" || s === "active")) return 0;
        if (rt.active && s !== "offline") return 1;
        return 2;
      };
      const diff = rank(a) - rank(b);
      if (diff !== 0) return diff;
      return (b.updatedAt ?? 0) - (a.updatedAt ?? 0);
    });
    return list;
  }

  function splitBackgroundWork(entries) {
    const subagents = [];
    let count = 0;
    for (const entry of entries ?? []) {
      if (!entry) continue;
      if (entry.kind === "background_process" || entry.kind === "codex_exec") {
        if (entry.live) count += 1;
      } else {
        subagents.push(entry);
      }
    }
    return { subagents: subagents.length ? subagents : undefined, backgroundTasks: count || undefined };
  }

  function effectivePresenceWithBackgroundWork(presence, subagents) {
    if (presence === "online" && Array.isArray(subagents) && subagents.some((entry) => entry && entry.live === true)) {
      return "busy";
    }
    return presence;
  }

  function buildMemberRow(identity, preferredRuntime, subagentsByRuntimeId) {
    const rt = preferredRuntime ?? runtimesForAgent(identity.agentId)[0];
    const metadata = identity.metadata ?? {};
    const status = rt ? canonicalPresence(rt.presence) : "offline";
    const kind = str(metadata.kind) ?? "agent";
    const harness = str(rt?.harness) ?? str(metadata.defaultHarness);
    const runtimeId = rt?.runtimeId ?? rt?.sessionId;
    const sessionId = rt?.sessionId ?? rt?.runtimeId ?? "";
    const rawSubagents = status !== "offline"
      ? (subagentsByRuntimeId ? subagentsByRuntimeId[runtimeId] : rt?.subagents)
      : undefined;
    const work = Array.isArray(rawSubagents) && rawSubagents.length > 0 ? rawSubagents : undefined;
    const { subagents, backgroundTasks } = splitBackgroundWork(work);
    const presence = effectivePresenceWithBackgroundWork(status, work);
    const turnActive = status !== "offline" && typeof rt?.turnActive === "boolean" ? rt.turnActive : undefined;
    const currentWork = str(rt?.currentWork) ?? str(metadata.currentWork);
    return {
      name: identity.name ?? identity.agentId,
      sessionId,
      agentId: identity.agentId,
      ...(isAgentMemberKind(kind) && harness ? { agent: harness } : {}),
      kind,
      ...(identity.tier ? { tier: identity.tier } : {}),
      presence,
      ...(currentWork ? { currentWork } : {}),
      ...(subagents ? { subagents } : {}),
      ...(turnActive !== undefined ? { turnActive } : {}),
      ...(backgroundTasks !== undefined ? { backgroundTasks } : {}),
    };
  }

  function buildRuntimeRow(rt, identity, subagentsByRuntimeId) {
    const active = Boolean(rt.active) && canonicalPresence(rt.presence) !== "offline";
    const rawSubagents = active
      ? (subagentsByRuntimeId ? subagentsByRuntimeId[rt.runtimeId] : rt.subagents)
      : undefined;
    const work = Array.isArray(rawSubagents) && rawSubagents.length > 0 ? rawSubagents : undefined;
    const { subagents, backgroundTasks } = splitBackgroundWork(work);
    const presence = effectivePresenceWithBackgroundWork(canonicalPresence(rt.presence), work);
    const turnActive = active && typeof rt.turnActive === "boolean" ? rt.turnActive : undefined;
    const accountLoginHandle = active
      && String(rt.presence ?? "").toLowerCase() !== "stale"
      && typeof rt.accountLoginHandle === "string"
      && rt.accountLoginHandle.trim().length > 0
      ? rt.accountLoginHandle.trim()
      : undefined;
    const accountLoginName = active
      && String(rt.presence ?? "").toLowerCase() !== "stale"
      ? (typeof rt.accountLoginName === "string" && rt.accountLoginName.trim().length > 0
        ? rt.accountLoginName.trim()
        : accountLoginHandle)
      : undefined;
    return {
      runtimeId: rt.runtimeId,
      agentId: rt.agentId,
      ...(rt.modelReport ? { modelReport: rt.modelReport } : {}),
      ...(rt.supervisionReport ? { supervisionReport: rt.supervisionReport } : {}),
      ...(subagents ? { subagents } : {}),
      ...(turnActive !== undefined ? { turnActive } : {}),
      ...(backgroundTasks !== undefined ? { backgroundTasks } : {}),
      ...(accountLoginHandle ? { accountLoginHandle } : {}),
      ...(accountLoginName ? { accountLoginName } : {}),
      ...(identity?.name ? { name: identity.name } : {}),
      harness: rt.harness ?? "unknown",
      ...(rt.cwd ? { cwd: rt.cwd } : {}),
      ...(rt.transport ? { transport: rt.transport } : {}),
      presence,
      active,
      startedAt: rt.startedAt ?? 0,
      ...(active ? {} : { stoppedAt: rt.stoppedAt ?? rt.updatedAt ?? 0 }),
      ...(active ? { lastHeartbeat: rt.lastHeartbeat ?? rt.updatedAt ?? 0 } : {}),
    };
  }

  function buildAgentStatusPayload(agentId) {
    const identity = identities.get(agentId);
    if (!identity) return undefined;
    const rt = runtimesForAgent(agentId)[0];
    const member = buildMemberRow(identity, rt);
    const runtime = rt ? buildRuntimeRow(rt, identity) : undefined;
    return {
      agentId,
      name: member.name,
      sessionId: member.sessionId,
      activeRuntimeId: rt?.active ? rt.runtimeId : null,
      presence: member.presence,
      paused: rt?.paused ?? (identity.metadata?.paused === true),
      currentWork: rt?.currentWork ?? member.currentWork ?? null,
      harness: member.agent ?? runtime?.harness ?? null,
      kind: member.kind,
      tier: member.tier ?? null,
      active: runtime?.active ?? false,
      startedAt: runtime?.startedAt ?? null,
      stoppedAt: runtime?.stoppedAt ?? null,
      lastHeartbeat: runtime?.lastHeartbeat ?? null,
      supervisionReport: runtime?.supervisionReport ?? null,
      subagents: runtime?.subagents ?? null,
      ...(runtime?.turnActive !== undefined ? { turnActive: runtime.turnActive } : {}),
      ...(runtime?.backgroundTasks !== undefined ? { backgroundTasks: runtime.backgroundTasks } : {}),
      member,
      ...(runtime ? { runtime } : {}),
    };
  }

  function upsertIdentity(payload, occurredAt = nowFn(), emitDelta = true) {
    const agentId = str(payload?.agentId ?? payload?.agent_id);
    if (!agentId) return undefined;
    const prev = identities.get(agentId);
    const rawMeta = obj(payload.agentMetadata ?? payload.agent_metadata ?? payload.metadata ?? payload);
    const mergedMeta = {
      ...(prev?.metadata ?? {}),
      ...rawMeta,
    };
    // Preserve top-level canonical identity fields emitted alongside `agentMetadata: {}`
    // in Phase 1 `bootstrap.snapshot` and `identity.upserted`.
    for (const [key, altKey] of [
      ["project", "project"],
      ["kind", "kind"],
      ["defaultHarness", "default_harness"],
      ["ownerProject", "owner_project"],
      ["ownerSessionId", "owner_session_id"],
      ["ownerAgentId", "owner_agent_id"],
      ["createdAt", "created_at"],
      ["metadataRevision", "metadata_revision"],
    ]) {
      const val = payload[key] !== undefined ? payload[key] : payload[altKey];
      if (val !== undefined && val !== null) mergedMeta[key] = val;
    }
    if (payload.disabledAt !== undefined || payload.disabled_at !== undefined) {
      mergedMeta.disabledAt = payload.disabledAt !== undefined ? payload.disabledAt : payload.disabled_at;
    }
    const grantsSpecified = payload.accessGrants !== undefined || payload.access_grants !== undefined;
    const nextGrants = grantsSpecified
      ? parseGrants(payload.accessGrants ?? payload.access_grants, agentId)
      : prev?.accessGrants ?? parseGrants(mergedMeta.accessGrants, agentId);
    if (grantsSpecified || nextGrants.length > 0) mergedMeta.accessGrants = nextGrants;
    const next = {
      agentId,
      name: str(payload.name) ?? prev?.name ?? agentId,
      owner: str(payload.owner) ?? str(payload.ownerName ?? payload.owner_name) ?? prev?.owner,
      role: str(payload.role) ?? prev?.role,
      tier: str(payload.tier) ?? prev?.tier,
      metadata: mergedMeta,
      accessGrants: nextGrants,
      updatedAt: Math.max(prev?.updatedAt ?? 0, num(occurredAt) ?? nowFn()),
    };
    identities.set(agentId, next);
    if (
      !prev
      || prev.owner !== next.owner
      || prev.tier !== next.tier
      || prev.name !== next.name
      || canonicalJsonHash(prev.accessGrants) !== canonicalJsonHash(next.accessGrants)
    ) {
      bumpAuthRevision("identity_upserted");
    }
    if (emitDelta) {
      const statusPayload = buildAgentStatusPayload(agentId);
      if (statusPayload) appendDelta("now.agent.status", agentId, statusPayload, next.updatedAt);
    }
    return next;
  }

  function upsertRuntime(payload, occurredAt = nowFn(), emitDelta = true) {
    const runtimeId = str(payload?.runtimeId ?? payload?.runtime_id);
    const agentId = str(payload?.agentId ?? payload?.agent_id);
    if (!runtimeId || !agentId) return { applied: false };
    const previous = runtimes.get(runtimeId);
    const incomingModel = normalizeModelReport(payload.modelReport ?? payload.model_report);
    const incomingSupervision = normalizeSupervisionReport(payload.supervisionReport ?? payload.supervision_report);

    if (previous) {
      if (
        previous.supervisionReport
        && incomingSupervision
        && incomingSupervision.revision < previous.supervisionReport.revision
      ) {
        return { applied: false };
      }
      if (
        previous.supervisionReport
        && previous.agentId !== agentId
        && (!incomingSupervision || incomingSupervision.revision <= previous.supervisionReport.revision)
      ) {
        return { applied: false };
      }
      if (
        previous.modelReport
        && incomingModel
        && incomingModel.reportRevision < previous.modelReport.reportRevision
      ) {
        return { applied: false };
      }
      if (
        previous.modelReport
        && previous.agentId !== agentId
        && (!incomingModel || incomingModel.reportRevision <= previous.modelReport.reportRevision)
      ) {
        return { applied: false };
      }
    }

    const sessionId = str(payload.sessionId ?? payload.session_id) ?? runtimeId;
    const explicitStarted = payload.startedAt !== undefined ? payload.startedAt : payload.started_at;
    const explicitStartedAt = posNum(explicitStarted);
    const sameOwnerSession =
      previous !== undefined
      && previous.agentId === agentId
      && (previous.sessionId ?? runtimeId) === sessionId;
    const startedAt =
      explicitStartedAt !== undefined
        ? explicitStartedAt
        : explicitStarted === null
          ? 0
          : sameOwnerSession
            ? (previous.startedAt ?? 0)
            : (posNum(occurredAt) ?? 0);

    const transport = str(payload.transport);
    const backend = str(payload.backend);
    const mode = str(payload.mode)
      ?? (transport === "pty" || transport === "codex-appserver" || transport === "opencode-plugin"
        ? "headed"
        : "headless");
    const rawPresence = str(payload.presence ?? payload.status);
    const active = payload.active === false
      || rawPresence?.toLowerCase() === "stopped"
      || rawPresence?.toLowerCase() === "offline"
      ? false
      : true;
    const presence = active ? (rawPresence ?? "online") : "stopped";
    const ts = num(payload.updatedAt ?? payload.updated_at ?? occurredAt) ?? nowFn();

    const nextModel =
      incomingModel
      && (!previous?.modelReport || previous.agentId !== agentId || incomingModel.reportRevision >= previous.modelReport.reportRevision)
        ? incomingModel
        : previous?.agentId === agentId
          ? previous.modelReport
          : undefined;
    const nextSupervision =
      incomingSupervision
      && (!previous?.supervisionReport || previous.agentId !== agentId || incomingSupervision.revision >= previous.supervisionReport.revision)
        ? incomingSupervision
        : previous?.agentId === agentId
          ? previous.supervisionReport
          : undefined;
    const nextSubagents = Array.isArray(payload.subagents)
      ? payload.subagents
      : previous?.agentId === agentId
        ? previous.subagents
        : undefined;

    const paused = typeof payload.paused === "boolean" ? payload.paused : (previous?.paused ?? false);
    const turnActive = typeof payload.turnActive === "boolean"
      ? payload.turnActive
      : typeof payload.turn_active === "boolean"
        ? payload.turn_active
        : (active && previous?.agentId === agentId ? previous.turnActive : undefined);
    const currentWork = payload.currentWork === null
      ? undefined
      : (str(payload.currentWork ?? payload.current_work) ?? previous?.currentWork);
    const hasExplicitAccountLogin =
      Object.prototype.hasOwnProperty.call(payload, "accountLoginHandle")
      || Object.prototype.hasOwnProperty.call(payload, "account_login_handle");
    const accountLoginHandle = !active || presence.toLowerCase() === "stale"
      ? undefined
      : hasExplicitAccountLogin
        ? str(payload.accountLoginHandle ?? payload.account_login_handle)
        : (previous?.agentId === agentId ? previous.accountLoginHandle : undefined);
    const hasExplicitAccountLoginName =
      Object.prototype.hasOwnProperty.call(payload, "accountLoginName")
      || Object.prototype.hasOwnProperty.call(payload, "account_login_name");
    const accountLoginName = !active || presence.toLowerCase() === "stale"
      ? undefined
      : hasExplicitAccountLoginName
        ? (str(payload.accountLoginName ?? payload.account_login_name) ?? accountLoginHandle)
        : hasExplicitAccountLogin
          ? accountLoginHandle
          : (previous?.agentId === agentId ? (previous.accountLoginName ?? previous.accountLoginHandle) : undefined);
    const record = {
      runtimeId,
      agentId,
      sessionId,
      harness: str(payload.harness) ?? previous?.harness ?? "unknown",
      mode,
      transport: canonicalRuntimeTransport(mode, transport, backend) ?? previous?.transport,
      backend: backend ?? previous?.backend,
      cwd: str(payload.cwd) ?? previous?.cwd,
      nativeResumeKey: str(payload.nativeResumeKey ?? payload.native_resume_key) ?? previous?.nativeResumeKey,
      presence,
      active,
      paused,
      ...(active && typeof turnActive === "boolean" ? { turnActive } : {}),
      ...(accountLoginHandle ? { accountLoginHandle } : {}),
      ...(accountLoginName ? { accountLoginName } : {}),
      ...(currentWork ? { currentWork } : {}),
      startedAt,
      stoppedAt: active ? undefined : (posNum(payload.stoppedAt ?? payload.stopped_at) ?? ts),
      lastHeartbeat: active ? (posNum(payload.lastHeartbeat ?? payload.last_heartbeat) ?? ts) : undefined,
      updatedAt: ts,
      daemonBootId: str(payload.daemonBootId) ?? daemonBootId ?? previous?.daemonBootId,
      ...(nextModel ? { modelReport: nextModel } : {}),
      ...(nextSupervision ? { supervisionReport: nextSupervision } : {}),
      ...(active && nextSubagents ? { subagents: nextSubagents } : {}),
    };
    runtimes.set(runtimeId, record);

    if (emitDelta) {
      const statusPayload = buildAgentStatusPayload(agentId);
      if (statusPayload) appendDelta("now.agent.status", agentId, statusPayload, ts);
    }
    return { applied: true, runtime: record };
  }

  function stopRuntime(payload, occurredAt = nowFn(), emitDelta = true) {
    const runtimeId = str(payload?.runtimeId ?? payload?.runtime_id);
    if (!runtimeId) return undefined;
    const previous = runtimes.get(runtimeId);
    if (!previous) return undefined;
    const ts = num(occurredAt) ?? nowFn();
    const updated = {
      ...previous,
      active: false,
      presence: "stopped",
      stoppedAt: ts,
      lastHeartbeat: undefined,
      updatedAt: ts,
      subagents: undefined,
      turnActive: undefined,
      accountLoginHandle: undefined,
      accountLoginName: undefined,
    };
    runtimes.set(runtimeId, updated);
    if (emitDelta) {
      const statusPayload = buildAgentStatusPayload(updated.agentId);
      if (statusPayload) appendDelta("now.agent.status", updated.agentId, statusPayload, ts);
    }
    return updated;
  }

  function updatePresence(payload, occurredAt = nowFn(), emitDelta = true) {
    const runtimeId = str(payload?.runtimeId ?? payload?.runtime_id);
    if (!runtimeId) return undefined;
    const previous = runtimes.get(runtimeId);
    if (!previous) return undefined;
    const presence = str(payload?.presence ?? payload?.status) ?? "unknown";
    const active = presence.toLowerCase() !== "stopped" && presence.toLowerCase() !== "offline";
    const ts = num(occurredAt) ?? nowFn();
    const incomingTurnActive = typeof payload?.turnActive === "boolean"
      ? payload.turnActive
      : typeof payload?.turn_active === "boolean"
        ? payload.turn_active
        : undefined;
    const updated = {
      ...previous,
      presence,
      active,
      ...(!active || presence.toLowerCase() === "stale" ? { accountLoginHandle: undefined, accountLoginName: undefined } : {}),
      ...(typeof payload?.paused === "boolean" ? { paused: payload.paused } : {}),
      ...(active && incomingTurnActive !== undefined ? { turnActive: incomingTurnActive } : {}),
      ...(active ? { lastHeartbeat: ts } : { stoppedAt: ts, subagents: undefined, turnActive: undefined }),
      updatedAt: ts,
    };
    runtimes.set(runtimeId, updated);
    if (emitDelta) {
      const statusPayload = buildAgentStatusPayload(updated.agentId);
      if (statusPayload) appendDelta("now.agent.status", updated.agentId, statusPayload, ts);
    }
    return updated;
  }

  function updateSupervisionReport(payload, occurredAt = nowFn(), emitDelta = true) {
    const runtimeId = str(payload?.runtimeId ?? payload?.runtime_id);
    const agentId = str(payload?.agentId ?? payload?.agent_id);
    const report = normalizeSupervisionReport(payload?.supervisionReport ?? payload?.supervision_report);
    if (!runtimeId || !agentId || !report) return false;
    const previous = runtimes.get(runtimeId);
    if (!previous || previous.agentId !== agentId) return false;
    if (previous.supervisionReport && report.revision <= previous.supervisionReport.revision) {
      return false;
    }
    const ts = num(occurredAt) ?? nowFn();
    runtimes.set(runtimeId, { ...previous, supervisionReport: report, updatedAt: ts });
    if (emitDelta) {
      const statusPayload = buildAgentStatusPayload(agentId);
      if (statusPayload) appendDelta("now.agent.status", agentId, statusPayload, ts);
    }
    return true;
  }

  function updateRuntimeSubagents(payload, occurredAt = nowFn(), emitDelta = true) {
    const runtimeId = str(payload?.runtimeId ?? payload?.runtime_id);
    const agentId = str(payload?.agentId ?? payload?.agent_id);
    if (!runtimeId || !agentId) return false;
    const previous = runtimes.get(runtimeId);
    if (!previous || previous.agentId !== agentId) return false;
    const subagents = Array.isArray(payload.subagents) ? payload.subagents : previous.subagents;
    const ts = num(occurredAt) ?? nowFn();
    runtimes.set(runtimeId, { ...previous, ...(subagents !== undefined ? { subagents } : {}), updatedAt: ts });
    if (emitDelta) {
      const statusPayload = buildAgentStatusPayload(agentId);
      if (statusPayload) appendDelta("now.agent.status", agentId, statusPayload, ts);
    }
    return true;
  }

  function removeIdentity(agentId, occurredAt = nowFn(), emitDelta = true) {
    if (!agentId) return false;
    const existed = identities.delete(agentId);
    for (const [runtimeId, rt] of runtimes.entries()) {
      if (rt.agentId === agentId) runtimes.delete(runtimeId);
    }
    if (existed) bumpAuthRevision("identity_removed");
    if (emitDelta && existed) {
      appendDelta("now.agent.status", agentId, { agentId, removed: true, member: null }, num(occurredAt) ?? nowFn());
    }
    return existed;
  }

  function updateIdentityMetadata(agentId, metadata, revision, occurredAt = nowFn(), emitDelta = true) {
    if (!agentId) return false;
    const prev = identities.get(agentId);
    if (!prev) return false;
    const prevRev = num(prev.metadata?.metadataRevision) ?? 0;
    if (num(revision) !== undefined && revision < prevRev) return false;
    const mergedMeta = {
      ...prev.metadata,
      ...obj(metadata),
      ...(num(revision) !== undefined ? { metadataRevision: revision } : {}),
    };
    const nextGrants = parseGrants(mergedMeta.accessGrants, agentId);
    identities.set(agentId, {
      ...prev,
      metadata: mergedMeta,
      accessGrants: nextGrants,
      updatedAt: Math.max(prev.updatedAt, num(occurredAt) ?? nowFn()),
    });
    bumpAuthRevision("identity_metadata_updated");
    if (emitDelta) {
      const statusPayload = buildAgentStatusPayload(agentId);
      if (statusPayload) appendDelta("now.agent.status", agentId, statusPayload, num(occurredAt) ?? nowFn());
    }
    return true;
  }

  /**
   * Apply a Phase 1 on-connect `BootstrapSnapshot`.
   * On initial cold boot, hydrates RAM state without flooding the ring.
   * On daemon restart (`daemonBootId` changed while `gatewayBootId` stayed unchanged),
   * diffs against prior state, marks absent prior-boot active runtimes `stopped`, and emits
   * `now.agent.status` + `now.agent.lifecycle` deltas into the live ring!
   */
  function applyBootstrapSnapshot(snapshot) {
    if (!snapshot || typeof snapshot !== "object") return { epochChanged: false };
    const nextDaemonBootId = str(snapshot.daemonBootId ?? snapshot.daemon_boot_id);
    const capturedAt = num(snapshot.capturedAt ?? snapshot.captured_at) ?? nowFn();
    const incomingAgents = Array.isArray(snapshot.agents) ? snapshot.agents : [];
    const incomingRuntimes = Array.isArray(snapshot.runtimes) ? snapshot.runtimes : [];

    const isRestartDiff = Boolean(hydrated && daemonBootId && nextDaemonBootId && daemonBootId !== nextDaemonBootId);
    const emitDeltas = hydrated;

    const incomingAgentIds = new Set();
    const incomingActiveRuntimeIds = new Set();
    for (const rawRuntime of incomingRuntimes) {
      const rtId = str(rawRuntime?.runtimeId ?? rawRuntime?.runtime_id);
      const rawPresence = str(rawRuntime?.presence ?? rawRuntime?.status);
      const active = rawRuntime?.active !== false && rawPresence?.toLowerCase() !== "stopped";
      if (rtId && active) incomingActiveRuntimeIds.add(rtId);
    }

    const stoppedFromPriorBoot = [];
    if (isRestartDiff) {
      for (const [rtId, rt] of runtimes.entries()) {
        if (rt.active && !incomingActiveRuntimeIds.has(rtId)) {
          const stopped = {
            ...rt,
            active: false,
            presence: "stopped",
            stoppedAt: capturedAt,
            lastHeartbeat: undefined,
            updatedAt: capturedAt,
            subagents: undefined,
          };
          runtimes.set(rtId, stopped);
          stoppedFromPriorBoot.push(stopped);
        }
      }
    }

    if (nextDaemonBootId) daemonBootId = nextDaemonBootId;

    for (const rawAgent of incomingAgents) {
      const id = str(rawAgent?.agentId ?? rawAgent?.agent_id);
      if (!id) continue;
      incomingAgentIds.add(id);
      upsertIdentity(rawAgent, capturedAt, false);
    }

    for (const rawRuntime of incomingRuntimes) {
      upsertRuntime({ ...rawRuntime, daemonBootId: nextDaemonBootId }, capturedAt, false);
    }

    if (isRestartDiff) {
      for (const existingId of [...identities.keys()]) {
        if (!incomingAgentIds.has(existingId)) {
          removeIdentity(existingId, capturedAt, true);
        }
      }
      for (const stopped of stoppedFromPriorBoot) {
        const statusPayload = buildAgentStatusPayload(stopped.agentId);
        if (statusPayload) {
          appendDelta("now.agent.status", stopped.agentId, statusPayload, capturedAt);
        }
        const member = getMemberByTarget({ agentId: stopped.agentId, sessionId: stopped.sessionId, includeOffline: true });
        recordAgentLifecycle({
          commandId: null,
          agentId: stopped.agentId,
          sessionId: stopped.sessionId,
          action: "stop",
          phase: "stopped",
          revision: 1,
          detail: "daemon_restarted",
          error: null,
          incarnation: { id: stopped.runtimeId, startedAt: stopped.startedAt ?? capturedAt },
          incarnationRevision: null,
          member: member ?? null,
          ts: new Date(capturedAt).toISOString(),
        });
      }
    }

    if (emitDeltas) {
      for (const agentId of incomingAgentIds) {
        const statusPayload = buildAgentStatusPayload(agentId);
        if (statusPayload) appendDelta("now.agent.status", agentId, statusPayload, capturedAt);
      }
    }

    markHydrated(true);
    return { epochChanged: isRestartDiff, stoppedRuntimeIds: stoppedFromPriorBoot.map((r) => r.runtimeId) };
  }

  function applyClassAProjectionEvent(event, context = {}) {
    if (!event || typeof event !== "object") return false;
    const payload = obj(event.payload);
    const occurredAt = num(event.occurredAt) ?? nowFn();
    const incomingBoot = str(event.daemonEpoch);
    if (context.epochChanged || (daemonBootId && incomingBoot && daemonBootId !== incomingBoot)) {
      for (const [rtId, rt] of runtimes.entries()) {
        if (rt.active && rt.daemonBootId !== incomingBoot) {
          stopRuntime({ runtimeId: rtId }, occurredAt, true);
        }
      }
    }
    if (incomingBoot) daemonBootId = incomingBoot;

    switch (event.kind) {
      case "identity.upserted":
        upsertIdentity(payload, occurredAt, true);
        return true;
      case "runtime.upserted":
        return upsertRuntime({ ...payload, daemonBootId: incomingBoot }, occurredAt, true).applied;
      case "runtime.stopped":
        return Boolean(stopRuntime(payload, occurredAt, true));
      case "presence.changed":
        return Boolean(updatePresence(payload, occurredAt, true));
      case "runtime.supervision.changed":
        return updateSupervisionReport(payload, occurredAt, true);
      case "runtime.subagents.changed":
        return updateRuntimeSubagents(payload, occurredAt, true);
      default:
        return false;
    }
  }

  function sweepExpiredLifecycles(now = nowFn()) {
    for (const [key, entry] of agentLifecycles.entries()) {
      if (entry.terminalAt !== null) {
        if (now - entry.terminalAt > POST_TERMINAL_LIFECYCLE_TTL_MS) agentLifecycles.delete(key);
      } else if (now - entry.updatedAt > ACTIVE_LIFECYCLE_TTL_MS) {
        agentLifecycles.delete(key);
      }
    }
  }

  function recordAgentLifecycle(frame) {
    if (!frame || typeof frame !== "object") return undefined;
    const agentId = str(frame.agentId);
    if (!agentId) return undefined;
    const now = nowFn();
    sweepExpiredLifecycles(now);
    const commandId = str(frame.commandId) ?? "none";
    const entityKey = `${agentId}:${commandId}`;
    const isTerminal = TERMINAL_LIFECYCLE_PHASES.has(frame.phase);
    agentLifecycles.set(entityKey, {
      frame,
      updatedAt: now,
      terminalAt: isTerminal ? now : null,
    });
    return appendDelta("now.agent.lifecycle", entityKey, frame, Date.parse(frame.ts) || now);
  }

  function recordTranscriptHead(frame) {
    if (!frame || typeof frame !== "object") return undefined;
    const agentId = str(frame.agentId);
    const sessionId = str(frame.sessionId);
    const latestSeq = num(frame.latestSeq);
    if (!agentId || !sessionId || latestSeq === undefined) return undefined;
    const payload = {
      agentId,
      sessionId,
      latestSeq,
      ts: str(frame.ts) ?? new Date().toISOString(),
    };
    transcriptHeads.set(sessionId, payload);
    return appendDelta("now.session.transcript_head", sessionId, payload, Date.parse(payload.ts) || nowFn());
  }

  function recordSessionModel(frame) {
    if (!frame || typeof frame !== "object") return undefined;
    const agentId = str(frame.agentId);
    const sessionId = str(frame.sessionId);
    if (!agentId || !sessionId) return undefined;
    // Share frozen catalog/configOptions/selectors references across RAM map & ring.
    const normalized = { ...frame };
    for (const key of ["configOptions", "selectors", "configured", "modelCatalog"]) {
      if (normalized[key] !== undefined) {
        normalized[key] = internImmutableCatalogPart(normalized[key]).value;
      }
    }
    sessionModels.set(sessionId, normalized);
    return appendDelta("now.session.model", sessionId, normalized, Date.parse(normalized.ts) || nowFn());
  }

  function recordTurnObservation(payload) {
    if (!payload || typeof payload !== "object") return undefined;
    const sessionId = str(payload.sessionId ?? payload.session_id);
    if (!sessionId) return undefined;
    const prev = sessionTurns.get(sessionId);
    const rt = findRuntimeBySession(sessionId);
    const ts = nowFn();
    const next = {
      sessionId,
      agentId: str(payload.agentId ?? payload.agent_id) ?? prev?.agentId ?? rt?.agentId ?? null,
      observation: payload.observation ?? prev?.observation ?? null,
      stopId: str(payload.stopId ?? payload.stop_id) ?? prev?.stopId ?? null,
      nativeQueue: payload.nativeQueue ?? payload.native_queue ?? prev?.nativeQueue ?? null,
      updatedAt: ts,
    };
    sessionTurns.set(sessionId, next);
    return appendDelta("now.session.turn", sessionId, next, ts);
  }

  function recordThreadHeadFromMessage(payload, occurredAt = nowFn()) {
    if (!payload || typeof payload !== "object") return undefined;
    const scope = str(payload.scope);
    const messageId = str(payload.messageId);
    if (!scope || !messageId) return undefined;
    const lastAt = num(payload.createdAt) ?? num(occurredAt) ?? nowFn();
    const from = str(payload.fromName) ?? str(payload.fromAgentId) ?? "unknown";
    const fromAgentId = str(payload.fromAgentId);
    const toName = str(payload.toName);
    const toAgentId = str(payload.toAgentId);
    const threadId = str(payload.threadId);
    const threadName = str(payload.threadName ?? payload.thread ?? (scope === "thread" ? toName : undefined));
    const topic = str(payload.topic);

    let entityKey;
    let target;
    if (scope === "thread") {
      target = threadName ?? threadId ?? toName ?? "unknown";
      entityKey = `thread:${threadId ?? target}`;
    } else if (scope === "dm") {
      const a = fromAgentId ?? from;
      const b = toAgentId ?? toName ?? "unknown";
      const sorted = [a, b].sort();
      target = toName ?? from;
      entityKey = `dm:${sorted[0]}:${sorted[1]}`;
    } else {
      target = topic ?? toName ?? "topic";
      entityKey = `topic:${target}`;
    }

    const head = {
      scope,
      target,
      ...(threadId ? { threadId } : {}),
      ...(threadName ? { threadName } : {}),
      lastMessageId: messageId,
      lastAt,
      from,
      ...(fromAgentId ? { fromAgentId } : {}),
      ...(toName ? { toName } : {}),
      ...(toAgentId ? { toAgentId } : {}),
    };
    if (threadId && threadName) {
      threadIdByName.set(threadName, threadId);
    }
    threadHeads.set(entityKey, head);
    return appendDelta("now.thread.head", entityKey, head, lastAt);
  }

  function setThreadAlias(threadName, threadId) {
    const cleanName = str(threadName);
    const cleanId = str(threadId);
    if (cleanName && cleanId) {
      threadIdByName.set(cleanName, cleanId);
    }
  }

  function setThreadMembers(threadKey, memberKeys) {
    if (!threadKey) return;
    const set = new Set();
    for (const key of memberKeys) {
      const clean = str(key);
      if (clean) set.add(clean);
    }
    threadMembers.set(threadKey, set);
  }

  function syncRemoteAgents(rows) {
    const nextKeys = new Set();
    const changed = [];
    for (const row of rows) {
      const key = `remote:${row.node}:${row.agentId}`;
      nextKeys.add(key);
      const prev = remoteAgents.get(key);
      remoteAgents.set(key, row);
      if (!prev || canonicalJsonHash(prev) !== canonicalJsonHash(row)) {
        changed.push({ key, row });
      }
    }
    for (const key of [...remoteAgents.keys()]) {
      if (!nextKeys.has(key)) {
        const old = remoteAgents.get(key);
        remoteAgents.delete(key);
        if (hydrated && old) {
          appendDelta("now.agent.status", key, {
            agentId: old.agentId,
            remote: true,
            node: old.node,
            removed: true,
            member: null,
          });
        }
      }
    }
    if (hydrated) {
      for (const { key, row } of changed) {
        appendDelta("now.agent.status", key, {
          agentId: row.agentId,
          name: row.qualifiedName,
          remote: true,
          node: row.node,
          remoteName: row.remoteName,
          presence: row.presence,
          active: row.active,
          member: remoteToMemberRow(row),
        });
      }
    }
  }

  function remoteToMemberRow(remote) {
    return {
      name: remote.qualifiedName,
      sessionId: remote.sessionId ?? remote.runtimeId ?? "",
      agentId: remote.agentId,
      agent: remote.harness,
      kind: "trusted.agent",
      tier: remote.tier ?? "agent",
      presence: remote.presence,
      ...(remote.currentWork ? { currentWork: remote.currentWork } : {}),
      remote: true,
      node: remote.node,
      remoteName: remote.remoteName,
    };
  }

  function remoteToRuntimeRow(remote) {
    return {
      runtimeId: remote.runtimeId ?? remote.sessionId ?? remote.agentId,
      agentId: remote.agentId,
      ...(remote.modelReport ? { modelReport: remote.modelReport } : {}),
      name: remote.qualifiedName,
      harness: remote.harness,
      ...(remote.cwd ? { cwd: remote.cwd } : {}),
      ...(remote.transport ? { transport: remote.transport } : {}),
      presence: remote.presence,
      active: remote.active,
      startedAt: remote.startedAt,
      ...(remote.active ? {} : { stoppedAt: remote.stoppedAt }),
      ...(remote.active ? { lastHeartbeat: remote.lastHeartbeat ?? remote.updatedAt } : {}),
      remote: true,
      node: remote.node,
    };
  }

  function findIdentity(id) {
    if (!id) return undefined;
    const exact = identities.get(id);
    if (exact) return exact;
    const matches = [];
    for (const identity of identities.values()) {
      if (identity.name === id) matches.push(identity);
    }
    if (matches.length > 1) {
      throw new Error(`ambiguous agent name ${JSON.stringify(id)}; address it by stable agent id`);
    }
    return matches[0];
  }

  function findRuntimeBySession(sessionId, agentId, exact = false) {
    const matches = [];
    for (const rt of runtimes.values()) {
      if (agentId && rt.agentId !== agentId) continue;
      if (rt.sessionId === sessionId) matches.push(rt);
    }
    if (matches.length === 0 && !exact) {
      for (const rt of runtimes.values()) {
        if (agentId && rt.agentId !== agentId) continue;
        if (rt.runtimeId === sessionId) matches.push(rt);
      }
    }
    matches.sort((a, b) => {
      const rank = (rt) => {
        const s = canonicalPresence(rt.presence);
        if (s === "online" || s === "active" || s === "busy" || s === "idle") return 0;
        if (s === "offline") return 2;
        return 1;
      };
      const diff = rank(a) - rank(b);
      return diff !== 0 ? diff : (b.updatedAt ?? 0) - (a.updatedAt ?? 0);
    });
    return matches[0];
  }

  function isHumanIdentity(identity) {
    return Boolean(identity && typeof identity.agentId === "string" && identity.agentId.startsWith("h_"));
  }

  function getMembers(opts = {}) {
    const members = [];
    const sorted = [...identities.values()].sort((a, b) => (a.name ?? a.agentId).localeCompare(b.name ?? b.agentId));
    for (const identity of sorted) {
      if (isHumanIdentity(identity)) continue;
      const project = str(identity.metadata?.project) ?? "default";
      if (opts.project && project !== opts.project) continue;
      const member = buildMemberRow(identity, undefined, opts.subagentsByRuntimeId);
      if (opts.includeOffline !== true && member.presence === "offline") continue;
      members.push(member);
    }
    if (!opts.project) {
      for (const remote of remoteAgents.values()) {
        if (opts.includeOffline !== true && remote.presence === "offline") continue;
        members.push(remoteToMemberRow(remote));
      }
    }
    return members;
  }

  function getMemberByTarget(opts = {}) {
    const agentId = str(opts.agentId);
    const sessionId = str(opts.sessionId);
    if (!agentId && !sessionId) return undefined;
    if (agentId) {
      const identity = identities.get(agentId);
      if (identity && !isHumanIdentity(identity)) {
        const member = buildMemberRow(identity, undefined, opts.subagentsByRuntimeId);
        return opts.includeOffline !== true && member.presence === "offline" ? undefined : member;
      }
    } else if (sessionId) {
      const rt = findRuntimeBySession(sessionId, undefined, false);
      if (rt) {
        const identity = identities.get(rt.agentId);
        if (identity && !isHumanIdentity(identity)) {
          const member = buildMemberRow(identity, rt, opts.subagentsByRuntimeId);
          return opts.includeOffline !== true && member.presence === "offline" ? undefined : member;
        }
      }
    }
    for (const remote of remoteAgents.values()) {
      const matches = agentId ? remote.agentId === agentId : (remote.sessionId === sessionId || remote.runtimeId === sessionId);
      if (!matches) continue;
      if (opts.includeOffline !== true && remote.presence === "offline") return undefined;
      return remoteToMemberRow(remote);
    }
    return undefined;
  }

  function getRuntimes(opts = {}) {
    const rows = [];
    for (const rt of runtimes.values()) {
      const identity = identities.get(rt.agentId);
      const project = str(identity?.metadata?.project) ?? "default";
      if (opts.project && project !== opts.project) continue;
      const active = Boolean(rt.active) && canonicalPresence(rt.presence) !== "offline";
      if (opts.includeStopped !== true && !active) continue;
      rows.push(buildRuntimeRow(rt, identity, opts.subagentsByRuntimeId));
    }
    rows.sort((a, b) => {
      const rank = (r) => {
        if (r.active) return 0;
        if (r.supervisionReport && r.supervisionReport.revision > 0 && r.supervisionReport.state !== "disabled") return 1;
        return 2;
      };
      const diff = rank(a) - rank(b);
      if (diff !== 0) return diff;
      return (b.lastHeartbeat ?? b.stoppedAt ?? 0) - (a.lastHeartbeat ?? a.stoppedAt ?? 0);
    });
    if (!opts.project) {
      for (const remote of remoteAgents.values()) {
        if (opts.includeStopped !== true && !remote.active && remote.presence !== "unreachable") continue;
        rows.push(remoteToRuntimeRow(remote));
      }
    }
    return rows;
  }

  function getAgentRuntimesFor(id, opts = {}) {
    const identity = findIdentity(id);
    if (identity) {
      const all = getRuntimes({ includeStopped: opts.includeStopped, subagentsByRuntimeId: opts.subagentsByRuntimeId });
      return {
        agentId: identity.agentId,
        runtimes: all.filter((row) => !row.remote && row.agentId === identity.agentId),
      };
    }
    for (const remote of remoteAgents.values()) {
      if (remote.qualifiedName === id || remote.agentId === id) {
        const row = remoteToRuntimeRow(remote);
        const include = opts.includeStopped === true || row.active || row.presence === "unreachable";
        return { agentId: remote.agentId, runtimes: include ? [row] : [] };
      }
    }
    return undefined;
  }

  function getAgentShow(id, opts = {}) {
    const identity = findIdentity(id);
    if (identity) {
      const runtimeRows = getAgentRuntimesFor(id, opts);
      const list = runtimeRows?.runtimes ?? [];
      const activeRuntime = list.find((r) => r.active);
      const effectiveTransport = activeRuntime?.transport ?? list[0]?.transport;
      const rawAutoReply = identity.metadata?.auto_reply ?? identity.metadata?.autoReply;
      const autoReply = typeof rawAutoReply === "string" && ["off", "humans", "all"].includes(rawAutoReply.trim().toLowerCase())
        ? rawAutoReply.trim().toLowerCase()
        : (effectiveTransport === "acp" ? "humans" : "off");
      // T-1234: the stored default approval mode, when the operator set one.
      const rawMode = identity.metadata?.default_mode ?? identity.metadata?.defaultMode;
      const modeToken = typeof rawMode === "string" ? rawMode.trim().toLowerCase().replace(/_/g, "-") : undefined;
      const defaultMode = ["auto", "accept-edits", "ask", "skip-all"].includes(modeToken) ? modeToken : undefined;
      const rawProxyEnabled = identity.metadata?.proxyEnabled ?? identity.metadata?.proxy_enabled;
      const proxyEnabled = typeof rawProxyEnabled === "boolean" ? rawProxyEnabled : undefined;
      return {
        agent: {
          agentId: identity.agentId,
          name: identity.name,
          defaultHarness: str(identity.metadata?.defaultHarness) ?? list[0]?.harness,
          tier: identity.tier,
          disabled: identity.metadata?.disabledAt !== undefined && identity.metadata?.disabledAt !== null,
          autoReply,
          ...(defaultMode ? { defaultMode } : {}),
          ...(proxyEnabled !== undefined ? { proxyEnabled } : {}),
          activeRuntime,
        },
        runtimes: list,
      };
    }
    for (const remote of remoteAgents.values()) {
      if (remote.qualifiedName === id || remote.agentId === id) {
        const row = remoteToRuntimeRow(remote);
        const list = opts.includeStopped === true || row.active || row.presence === "unreachable" ? [row] : [];
        return {
          agent: {
            agentId: remote.agentId,
            name: remote.qualifiedName,
            defaultHarness: remote.harness,
            tier: remote.tier ?? "agent",
            disabled: false,
            activeRuntime: row.active ? row : undefined,
            remote: true,
            node: remote.node,
            remoteName: remote.remoteName,
          },
          runtimes: list,
        };
      }
    }
    return undefined;
  }

  function ownerRowForIdentity(identity) {
    const meta = identity.metadata ?? {};
    return {
      agentId: identity.agentId,
      name: identity.name,
      tier: identity.tier,
      ownerName: identity.owner,
      ownerProject: str(meta.ownerProject),
      ownerSessionId: str(meta.ownerSessionId),
      ownerAgentId: str(meta.ownerAgentId),
      sessionKind: str(meta.kind),
      sessionTier: str(meta.sessionTier),
    };
  }

  function getAgentSessionTarget(lookup) {
    const exactAgentId = typeof lookup === "string" ? undefined : str(lookup?.agentId);
    const exactSessionId = typeof lookup === "string" ? undefined : str(lookup?.sessionId);
    const strict = typeof lookup !== "string" && lookup?.exact === true;
    if (strict && (!exactAgentId || !exactSessionId)) return undefined;
    const displayLookup = typeof lookup === "string" ? lookup : str(lookup?.name);
    if (!exactAgentId && !exactSessionId && !displayLookup) return undefined;

    let identity;
    let rt;
    if (exactSessionId) {
      rt = findRuntimeBySession(exactSessionId, exactAgentId, strict);
      if (!rt) return undefined;
      identity = identities.get(rt.agentId);
      if (!identity) return undefined;
      if (exactAgentId && identity.agentId !== exactAgentId) return undefined;
    } else {
      identity = exactAgentId ? identities.get(exactAgentId) : findIdentity(displayLookup);
      if (!identity) return undefined;
      rt = runtimesForAgent(identity.agentId)[0];
    }
    return {
      ...(rt?.sessionId ?? rt?.runtimeId ? { sessionId: rt?.sessionId ?? rt?.runtimeId } : {}),
      ...(rt?.runtimeId ? { runtimeId: rt.runtimeId } : {}),
      owner: ownerRowForIdentity(identity),
    };
  }

  function getAccessGrantsByAgentId(agentId) {
    return identities.get(agentId)?.accessGrants ?? [];
  }

  function getSessionModelReport(binding) {
    const rt = runtimes.get(binding.runtimeId);
    const effectiveSessionId = rt?.sessionId || rt?.runtimeId;
    if (!rt || rt.agentId !== binding.agentId || effectiveSessionId !== binding.sessionId) return undefined;
    return { report: rt.modelReport };
  }

  function findUniqueAgentIdByName(name) {
    const clean = str(name);
    if (!clean) return undefined;
    if (identities.has(clean)) return clean;
    let match;
    for (const identity of identities.values()) {
      if (identity.name === clean) {
        if (match) return undefined;
        match = identity.agentId;
      }
    }
    return match;
  }

  function canObserveSync(caller, target = {}) {
    if (!caller) return false;
    const agentId = str(target.agentId);
    const sessionId = str(target.sessionId);
    if (caller.devicePrincipal) {
      if (!hasDeviceReadScope(caller.devicePrincipal)) return false;
      if (!agentId && !sessionId) return true;
      const resolved = getAgentSessionTarget({
        ...(sessionId ? { sessionId } : {}),
        ...(agentId ? { agentId } : {}),
        ...(sessionId && agentId ? { exact: true } : {}),
      });
      if (!resolved) {
        if (sessionId || !agentId) return false;
        return isDeviceResourceAllowedSync(caller.devicePrincipal, "agent", agentId);
      }
      if (!isDeviceResourceAllowedSync(caller.devicePrincipal, "agent", resolved.owner.agentId)) {
        return false;
      }
      if (!resolved.owner || (!resolved.owner.ownerAgentId && !resolved.owner.ownerName)) return true;
      if (
        resolved.owner.ownerSessionId === "local-operator"
        || resolved.owner.ownerAgentId === "local:default:local-operator"
        || (caller.agentId && resolved.owner.ownerAgentId === caller.agentId)
      ) {
        return true;
      }
      if (caller.tier === "admin" && caller.kind !== "agent") {
        return true;
      }
      const grants = getAccessGrantsByAgentId(resolved.owner.agentId);
      const permitted = filterBoundObserveGrants(grants, caller);
      return canObserveOwnerSync(resolved.owner, caller, permitted);
    }
    if (!agentId && !sessionId) return true;
    const resolved = getAgentSessionTarget({
      ...(sessionId ? { sessionId } : {}),
      ...(agentId ? { agentId } : {}),
      ...(sessionId && agentId ? { exact: true } : {}),
    });
    if (!resolved) {
      return Boolean(!sessionId && agentId && caller.agentId && caller.agentId === agentId);
    }
    if (caller.agentId && resolved.owner.agentId === caller.agentId) return true;
    const grants = getAccessGrantsByAgentId(resolved.owner.agentId);
    const permitted = filterBoundObserveGrants(grants, caller);
    return canObserveOwnerSync(resolved.owner, caller, permitted);
  }

  function canObserveThreadHeadSync(caller, head) {
    if (!caller || !head || typeof head !== "object") return false;
    const dp = caller.devicePrincipal;
    if (dp) {
      if (!hasDeviceReadScope(dp)) return false;
      if (head.scope === "thread") {
        const threadId = str(head.threadId)
          ?? (str(head.threadName) ? threadIdByName.get(str(head.threadName)) : undefined)
          ?? (str(head.target) ? threadIdByName.get(str(head.target)) : undefined);
        if (!threadId) return false;
        return isDeviceResourceAllowedSync(dp, "thread", threadId);
      }
      if (head.scope === "dm") {
        const fromAgentId = str(head.fromAgentId) ?? findUniqueAgentIdByName(head.from);
        const toAgentId = str(head.toAgentId) ?? findUniqueAgentIdByName(head.toName);
        const participants = [fromAgentId, toAgentId].filter(Boolean);
        if (participants.length === 0) return false;
        const denyAgentIds = Array.isArray(dp.resources?.denyAgentIds) ? dp.resources.denyAgentIds : [];
        if (participants.some((id) => denyAgentIds.includes(id))) return false;
        return participants.some((id) => isDeviceResourceAllowedSync(dp, "agent", id));
      }
      return false;
    }
    const isHumanAdmin = caller.tier === "admin" && caller.kind !== "agent";
    if (head.scope === "dm") {
      if (isHumanAdmin) return true;
      if (caller.name && (head.from === caller.name || head.toName === caller.name)) return true;
      if (caller.agentId && (head.fromAgentId === caller.agentId || head.toAgentId === caller.agentId)) return true;
      return false;
    }
    if (head.scope === "thread") {
      // A system identity sees every thread (list A) but never other agents' DMs (list B).
      if (isHumanAdmin || caller.tier === "system") return true;
      const byId = head.threadId ? threadMembers.get(head.threadId) : undefined;
      const byName = head.threadName ? threadMembers.get(head.threadName) : undefined;
      const byTarget = head.target ? threadMembers.get(head.target) : undefined;
      const members = byId ?? byName ?? byTarget;
      if (!members) return false;
      return Boolean(
        (caller.agentId && members.has(caller.agentId))
        || (caller.name && members.has(caller.name)),
      );
    }
    return true;
  }

  function canObserveTopicPayloadSync(caller, topic, payload) {
    if (!caller) return false;
    if (caller.devicePrincipal && !hasDeviceReadScope(caller.devicePrincipal)) return false;
    if (topic === "now.agent.status") {
      const agentId = str(payload?.agentId);
      if (!agentId) return false;
      if (caller.devicePrincipal) {
        return payload?.remote === true
          ? isDeviceResourceAllowedSync(caller.devicePrincipal, "agent", agentId)
          : canObserveSync(caller, { agentId });
      }
      if (caller.tier === "admin" && caller.kind !== "agent") return true;
      if (payload?.remote === true) {
        return Boolean(caller.agentId && caller.agentId === agentId);
      }
      return canObserveSync(caller, { agentId });
    }
    if (topic === "now.thread.head") return canObserveThreadHeadSync(caller, payload);
    if (topic === "now.agent.lifecycle" || topic === "now.session.turn" || topic === "now.session.model" || topic === "now.session.transcript_head") {
      const agentId = str(payload?.agentId);
      const sessionId = str(payload?.sessionId);
      if (!agentId && !sessionId) return false;
      return canObserveSync(caller, { ...(agentId ? { agentId } : {}), ...(sessionId ? { sessionId } : {}) });
    }
    return false;
  }

  function snapshotForTopic(topic, caller) {
    if (topic === "now.agent.status") {
      const items = [];
      for (const agentId of identities.keys()) {
        const item = buildAgentStatusPayload(agentId);
        if (item && canObserveTopicPayloadSync(caller, topic, item)) items.push(item);
      }
      for (const remote of remoteAgents.values()) {
        const item = {
          agentId: remote.agentId,
          name: remote.qualifiedName,
          remote: true,
          node: remote.node,
          remoteName: remote.remoteName,
          presence: remote.presence,
          active: remote.active,
          member: remoteToMemberRow(remote),
        };
        if (canObserveTopicPayloadSync(caller, topic, item)) items.push(item);
      }
      return items;
    }
    if (topic === "now.session.turn") {
      return [...sessionTurns.values()].filter((item) => canObserveTopicPayloadSync(caller, topic, item));
    }
    if (topic === "now.agent.lifecycle") {
      sweepExpiredLifecycles();
      return [...agentLifecycles.values()]
        .map((entry) => entry.frame)
        .filter((frame) => canObserveTopicPayloadSync(caller, topic, frame));
    }
    if (topic === "now.session.model") {
      return [...sessionModels.values()].filter((item) => canObserveTopicPayloadSync(caller, topic, item));
    }
    if (topic === "now.thread.head") {
      return [...threadHeads.values()].filter((item) => canObserveTopicPayloadSync(caller, topic, item));
    }
    if (topic === "now.session.transcript_head") {
      return [...transcriptHeads.values()].filter((item) => canObserveTopicPayloadSync(caller, topic, item));
    }
    return [];
  }

  function resolveSubscription(topic, streamEpoch, afterSeq, caller) {
    if (!isNowTopic(topic)) {
      throw new Error(`unsupported now topic: ${String(topic)}`);
    }
    const requestedEpoch = streamEpoch ?? null;
    if (requestedEpoch !== null && requestedEpoch !== gatewayBootId) {
      return {
        kind: "gap",
        reason: "epoch_changed",
        streamEpoch: gatewayBootId,
        afterSeq,
        currentSeq: liveSeq,
        snapshotItems: snapshotForTopic(topic, caller),
      };
    }
    if (afterSeq > liveSeq) {
      return {
        kind: "gap",
        reason: "ahead_of_head",
        streamEpoch: gatewayBootId,
        afterSeq,
        currentSeq: liveSeq,
        snapshotItems: snapshotForTopic(topic, caller),
      };
    }
    if (requestedEpoch === null && afterSeq === 0) {
      return {
        kind: "snapshot",
        resumed: false,
        streamEpoch: gatewayBootId,
        afterSeq: 0,
        currentSeq: liveSeq,
        snapshotItems: snapshotForTopic(topic, caller),
      };
    }
    // Section 10 #7: check per-topic head before ring floor so quiet topics already at
    // their own head resume cleanly with catchup.end and zero false ring_evicted gaps!
    const tHead = topicHeadSeq.get(topic) ?? 0;
    if (afterSeq >= tHead) {
      return {
        kind: "deltas",
        resumed: true,
        streamEpoch: gatewayBootId,
        afterSeq,
        currentSeq: liveSeq,
        deltas: [],
      };
    }
    if (afterSeq < ringFloorSeq) {
      return {
        kind: "gap",
        reason: "ring_evicted",
        streamEpoch: gatewayBootId,
        afterSeq,
        currentSeq: liveSeq,
        snapshotItems: snapshotForTopic(topic, caller),
      };
    }
    const deltas = [];
    for (const entry of ring) {
      if (entry.topic !== topic || entry.liveSeq <= afterSeq) continue;
      if (!canObserveTopicPayloadSync(caller, topic, entry.data)) continue;
      deltas.push(entry);
    }
    return {
      kind: "deltas",
      resumed: true,
      streamEpoch: gatewayBootId,
      afterSeq,
      currentSeq: liveSeq,
      deltas,
    };
  }

  function subscribeDeltas(listener) {
    deltaListeners.add(listener);
    return () => deltaListeners.delete(listener);
  }

  function subscribeAuthInvalidations(listener) {
    authInvalidationListeners.add(listener);
    return () => authInvalidationListeners.delete(listener);
  }

  function attachPushEvents(pushEvents) {
    if (!pushEvents) return () => {};
    const offs = [];
    if (typeof pushEvents.subscribeAgentLifecycle === "function") {
      offs.push(pushEvents.subscribeAgentLifecycle((frame) => {
        recordAgentLifecycle(frame);
      }));
    }
    if (typeof pushEvents.subscribeTranscriptUpdated === "function") {
      offs.push(pushEvents.subscribeTranscriptUpdated((frame) => {
        recordTranscriptHead(frame);
      }));
    }
    if (typeof pushEvents.subscribeSessionModel === "function") {
      offs.push(pushEvents.subscribeSessionModel((frame) => {
        recordSessionModel(frame);
      }));
    }
    return () => {
      for (const off of offs) {
        try {
          off();
        } catch (err) {
          process.stderr.write(
            `[gateway:now] push unsubscribe failed: ${err instanceof Error ? err.message : String(err)}\n`,
          );
        }
      }
    };
  }

  function recordRawLiveSignal(frame, occurredAt = nowFn()) {
    if (!frame || typeof frame !== "object") return false;
    switch (frame.t) {
      case "turn.observation":
      case "queue.state":
        return Boolean(recordTurnObservation(frame));
      case "identity.upserted":
        return Boolean(upsertIdentity(frame.payload ?? frame, occurredAt, true));
      case "runtime.upserted":
        return upsertRuntime(frame.payload ?? frame, occurredAt, true).applied;
      case "runtime.stopped":
        return Boolean(stopRuntime(frame.payload ?? frame, occurredAt, true));
      case "presence.changed":
        return Boolean(updatePresence(frame.payload ?? frame, occurredAt, true));
      case "runtime.supervision.changed":
        return updateSupervisionReport(frame.payload ?? frame, occurredAt, true);
      case "runtime.subagents.changed":
        return updateRuntimeSubagents(frame.payload ?? frame, occurredAt, true);
      case "now.live":
      case "live.signal":
      case "raw.live": {
        const innerKind = str(frame.kind ?? frame.topic);
        const payload = frame.payload ?? frame.data ?? frame;
        if (innerKind === "turn.observation" || innerKind === "queue.state" || innerKind === "now.session.turn") {
          return Boolean(recordTurnObservation(payload));
        }
        if (innerKind === "identity.upserted") return Boolean(upsertIdentity(payload, occurredAt, true));
        if (innerKind === "runtime.upserted") return upsertRuntime(payload, occurredAt, true).applied;
        if (innerKind === "runtime.stopped") return Boolean(stopRuntime(payload, occurredAt, true));
        if (innerKind === "presence.changed") return Boolean(updatePresence(payload, occurredAt, true));
        if (innerKind === "runtime.supervision.changed") return updateSupervisionReport(payload, occurredAt, true);
        if (innerKind === "runtime.subagents.changed") return updateRuntimeSubagents(payload, occurredAt, true);
        return false;
      }
      default:
        return false;
    }
  }

  function stats() {
    return {
      gatewayBootId,
      daemonBootId,
      hydrated,
      bootstrapping,
      liveSeq,
      ringFloorSeq,
      ringSize: ring.length,
      ringBytes,
      maxRingDeltas,
      maxRingBytes,
      authRevision,
      identityCount: identities.size,
      runtimeCount: runtimes.size,
      remoteCount: remoteAgents.size,
      topicHeads: Object.fromEntries(topicHeadSeq.entries()),
    };
  }

  function reset() {
    liveSeq = 0;
    ringFloorSeq = 0;
    ringBytes = 0;
    hydrated = false;
    bootstrapping = false;
    daemonBootId = null;
    authRevision += 1;
    ring.length = 0;
    topicHeadSeq.clear();
    sharedCatalogCache.clear();
    sharedCatalogRefCounts.clear();
    identities.clear();
    runtimes.clear();
    remoteAgents.clear();
    sessionTurns.clear();
    agentLifecycles.clear();
    sessionModels.clear();
    threadHeads.clear();
    threadMembers.clear();
    threadIdByName.clear();
    transcriptHeads.clear();
  }

  return {
    get gatewayBootId() { return gatewayBootId; },
    get daemonBootId() { return daemonBootId; },
    get hydrated() { return hydrated; },
    get bootstrapping() { return bootstrapping; },
    get liveSeq() { return liveSeq; },
    get ringFloorSeq() { return ringFloorSeq; },
    get authRevision() { return authRevision; },
    markHydrated,
    setBootstrapping,
    waitUntilHydrated,
    bumpAuthRevision,
    upsertIdentity,
    upsertRuntime,
    stopRuntime,
    updatePresence,
    updateSupervisionReport,
    updateRuntimeSubagents,
    removeIdentity,
    updateIdentityMetadata,
    applyBootstrapSnapshot,
    applyClassAProjectionEvent,
    recordAgentLifecycle,
    recordTranscriptHead,
    recordSessionModel,
    recordTurnObservation,
    recordThreadHeadFromMessage,
    recordRawLiveSignal,
    setThreadMembers,
    setThreadAlias,
    syncRemoteAgents,
    getMembers,
    getMemberByTarget,
    getRuntimes,
    getAgentRuntimesFor,
    getAgentShow,
    getAgentSessionTarget,
    getAccessGrantsByAgentId,
    getSessionModelReport,
    canObserveSync,
    canObserveThreadHeadSync,
    canObserveTopicPayloadSync,
    resolveSubscription,
    subscribeDeltas,
    subscribeAuthInvalidations,
    attachPushEvents,
    topicHeadSeq: (topic) => topicHeadSeq.get(topic) ?? 0,
    stats,
    reset,
  };
}

export const gatewayNowStore = createGatewayNowStore();

const durableEventListeners = new Set();
const durableTopicGenerations = new Map();

export function getDurableTopicGeneration(topic) {
  return durableTopicGenerations.get(topic) ?? 0;
}

export function subscribeDurableEventsCommitted(listener) {
  durableEventListeners.add(listener);
  return () => durableEventListeners.delete(listener);
}

export function notifyDurableEventCommitted(notice) {
  if (notice?.topic) {
    durableTopicGenerations.set(
      notice.topic,
      (durableTopicGenerations.get(notice.topic) ?? 0) + 1,
    );
  }
  for (const listener of [...durableEventListeners]) {
    try {
      listener(notice);
    } catch {
      // Isolate subscriber errors.
    }
  }
}
