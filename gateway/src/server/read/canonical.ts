import type { Client, Row } from "@libsql/client";
import type { GatewayNowStore } from "../now/nowStore.mjs";
import { readStoredModelReport } from "../projection/modelReport";
import { readStoredSupervisionReport } from "../projection/supervisionReport";
import { GatewayError } from "../api/http";
import {
  findProjectedRemoteAgent,
  listProjectedRemoteAgents,
  type ProjectedRemoteAgentRow,
} from "../peer/store";
import { agentRoleChangeAuditStatement } from "../mcp/acl";

import {
  pageCanonicalMessages,
  type CanonicalGatewayMessage,
  type MessagePageOptions,
} from "../store/repos/messages";
import {
  ApprovalMode,
  AutoReplyMode,
  Kind,
  Scope,
  type Message,
  type Provenance,
  type RuntimeSubagentSummary,
} from "@shared/types";
import { EntityKindError, parseEntityKind } from "@server/identity/entityKind";
import type {
  AgentAccessGrantRow,
  AgentOwnerRow,
  AgentRuntimeRow,
  AgentShowRow,
  MemberRow,
  ProjectRow,
  RouteRuleRow,
  ThreadHeaderRow,
  ThreadRow,
  WhoamiRow,
} from "./queries";
import type { MetadataEntityKind, MetadataReadResult } from "./metadata";

export interface CanonicalSearchRow {
  messageId: string;
  from: string;
  when: number;
  snippet: string;
  score: number;
}

export type MessageDeliveryStatus = "delivered" | "waiting_for_peer" | "not_delivered";

export interface MessageDeliveryState {
  deliveryStatus?: MessageDeliveryStatus;
  waitingReason?: string;
  deliveryError?: string;
}

export interface CanonicalHistoryRow extends MessageDeliveryState {
  messageId: string;
  clientMessageId?: string;
  from: string;
  fromAgentId?: string;
  fromSelf?: boolean;
  fromKind?: string;
  when: number;
  summary?: string;
  body: string;
  autoReply?: boolean;
  cursor: { createdAt: number; rowid: 0; opaque: string };
}

export interface CanonicalHistoryPage {
  rows: CanonicalHistoryRow[];
  before?: string;
  after?: string;
  rebased: boolean;
}

export interface CanonicalAgentSessionTarget {
  sessionId?: string;
  runtimeId?: string;
  owner: AgentOwnerRow;
}

export interface CanonicalAgentSessionLookup {
  agentId?: string;
  sessionId?: string;
  name?: string;
  /** Strict retained pair: no runtime-id alias or current-runtime fallback. */
  exact?: boolean;
}

interface CanonicalRuntimeRow extends AgentRuntimeRow {
  name?: string;
}

function liveSubagentsFor(
  subagentsByRuntimeId: Record<string, RuntimeSubagentSummary[]> | undefined,
  runtimeId: string | undefined,
  live: boolean,
): RuntimeSubagentSummary[] | undefined {
  if (!live || !runtimeId || !subagentsByRuntimeId) return undefined;
  const rows = subagentsByRuntimeId[runtimeId];
  return Array.isArray(rows) && rows.length > 0 ? rows : undefined;
}

function backgroundTasksCountFor(subagents: RuntimeSubagentSummary[] | undefined): number | undefined {
  if (!subagents || subagents.length === 0) return undefined;
  let count = 0;
  for (const entry of subagents) {
    if (entry.live && (entry.kind === "background_process" || entry.kind === "codex_exec")) {
      count += 1;
    }
  }
  return count > 0 ? count : undefined;
}

function effectivePresenceWithBackgroundWork(
  presence: string,
  subagents: RuntimeSubagentSummary[] | undefined,
): string {
  if (presence === "online" && subagents?.some((entry) => entry.live)) {
    return "busy";
  }
  return presence;
}

function buildMemberRowFromDb(
  row: Row,
  subagentsByRuntimeId: Record<string, RuntimeSubagentSummary[]> | undefined,
): MemberRow {
  const agentId = String(row.agent_id);
  const metadata = parseObject(row.metadata_json);
  const status = canonicalPresence(row.status);
  const kind = optionalString(metadata.kind) ?? "agent";
  const harness = optionalString(row.harness) ?? optionalString(metadata.defaultHarness);
  const runtimeId = optionalString(row.runtime_id) ?? optionalString(row.session_id);
  const subagents = liveSubagentsFor(subagentsByRuntimeId, runtimeId, status !== "offline");
  const backgroundTasks = backgroundTasksCountFor(subagents);
  const presence = effectivePresenceWithBackgroundWork(status, subagents);
  return {
    name: optionalString(row.name) ?? agentId,
    sessionId: optionalString(row.session_id) ?? optionalString(row.runtime_id) ?? "",
    agentId,
    ...(isAgentMemberKind(kind) && harness ? { agent: harness } : {}),
    kind,
    tier: optionalString(row.tier),
    presence,
    currentWork: optionalString(metadata.currentWork),
    ...(subagents ? { subagents } : {}),
    ...(backgroundTasks !== undefined ? { backgroundTasks } : {}),
  };
}

/** Project one single `/api/v1/members` row by agentId or sessionId for fine-grained fleet patching. */
export async function canonicalMemberByTarget(
  db: Client,
  options: {
    agentId?: string;
    sessionId?: string;
    includeOffline?: boolean;
    subagentsByRuntimeId?: Record<string, RuntimeSubagentSummary[]>;
    nowStore?: GatewayNowStore;
  },
): Promise<MemberRow | undefined> {
  if (options.nowStore?.hydrated) {
    return options.nowStore.getMemberByTarget(options);
  }
  const agentId = optionalString(options.agentId);
  const sessionId = optionalString(options.sessionId);
  if (!agentId && !sessionId) return undefined;
  const where = agentId
    ? "WHERE i.agent_id = ?"
    : "WHERE r.session_id = ? OR r.runtime_id = ?";
  const result = await db.execute({
    sql: `SELECT i.agent_id, i.name, i.tier, i.metadata_json,
                 r.runtime_id, r.session_id, r.harness, r.status, r.updated_at
          FROM identities i
          LEFT JOIN runtime_descriptors r ON r.agent_id = i.agent_id
          ${where}
          ORDER BY CASE WHEN lower(COALESCE(r.status, 'stopped')) = 'stopped' THEN 1 ELSE 0 END ASC,
            r.updated_at DESC
          LIMIT 1`,
    args: agentId ? [agentId] : [sessionId!, sessionId!],
  });
  const row = result.rows[0];
  if (row) {
    const rowAgentId = String(row.agent_id);
    const rowMeta = parseObject(row.metadata_json);
    if (!isHumanIdentityRecord(rowAgentId, rowMeta)) {
      const member = buildMemberRowFromDb(row, options.subagentsByRuntimeId);
      if (options.includeOffline !== true && member.presence === "offline") return undefined;
      return member;
    }
  }
  const remoteAgents = await listProjectedRemoteAgents(db).catch(() => []);
  const remote = remoteAgents.find((r) =>
    (agentId ? r.agentId === agentId : (r.sessionId === sessionId || r.runtimeId === sessionId)),
  );
  if (!remote) return undefined;
  if (options.includeOffline !== true && remote.presence === "offline") return undefined;
  return {
    name: remote.qualifiedName,
    sessionId: remote.sessionId ?? remote.runtimeId ?? "",
    agentId: remote.agentId,
    agent: remote.harness,
    kind: "trusted.agent",
    tier: remote.tier ?? "agent",
    presence: remote.presence,
    currentWork: remote.currentWork,
    remote: true,
    node: remote.node,
    remoteName: remote.remoteName,
  };
}

/** Project the roster from Gateway-owned identity and latest-runtime state. */
export async function canonicalMembers(
  db: Client,
  options: {
    includeOffline?: boolean;
    project?: string;
    subagentsByRuntimeId?: Record<string, RuntimeSubagentSummary[]>;
    nowStore?: GatewayNowStore;
  } = {},
): Promise<MemberRow[]> {
  if (options.nowStore?.hydrated) {
    return options.nowStore.getMembers(options);
  }
  const result = await db.execute(`
    SELECT i.agent_id, i.name, i.tier, i.metadata_json,
           r.runtime_id, r.session_id, r.harness, r.status, r.updated_at
    FROM identities i
    LEFT JOIN runtime_descriptors r ON r.agent_id = i.agent_id
    ORDER BY i.name ASC,
      CASE WHEN lower(COALESCE(r.status, 'stopped')) = 'stopped' THEN 1 ELSE 0 END ASC,
      r.updated_at DESC
  `);
  const members = new Map<string, MemberRow>();
  for (const row of result.rows) {
    const agentId = String(row.agent_id);
    if (members.has(agentId)) continue;
    const metadata = parseObject(row.metadata_json);
    if (isHumanIdentityRecord(agentId, metadata)) continue;
    if (options.project && identityProject(metadata) !== options.project) continue;
    const member = buildMemberRowFromDb(row, options.subagentsByRuntimeId);
    if (options.includeOffline !== true && member.presence === "offline") continue;
    members.set(agentId, member);
  }
  if (!options.project) {
    const remoteAgents = await listProjectedRemoteAgents(db);
    for (const remote of remoteAgents) {
      if (options.includeOffline !== true && remote.presence === "offline") continue;
      const key = `remote:${remote.node}:${remote.agentId}`;
      if (members.has(key)) continue;
      members.set(key, {
        name: remote.qualifiedName,
        sessionId: remote.sessionId ?? remote.runtimeId ?? "",
        agentId: remote.agentId,
        agent: remote.harness,
        kind: "trusted.agent",
        tier: remote.tier ?? "agent",
        presence: remote.presence,
        currentWork: remote.currentWork,
        remote: true,
        node: remote.node,
        remoteName: remote.remoteName,
      });
    }
  }
  return [...members.values()];
}

function isHumanIdentityRecord(agentId: string, _metadata: Record<string, unknown>): boolean {
  return agentId.startsWith("h_");
}

/** Look up the node's durable human owner identity (`h_*`, `role = 'owner'`) from projected identities. */
export async function canonicalOwnerIdentity(db: Client): Promise<CanonicalIdentity | undefined> {
  const result = await db.execute(`
    SELECT agent_id, name, owner, tier, metadata_json
    FROM identities
    WHERE agent_id LIKE 'h_%' AND lower(COALESCE(role, '')) = 'owner'
    ORDER BY updated_at DESC, agent_id ASC
    LIMIT 1
  `);
  const row = result.rows[0];
  return row ? canonicalIdentityFromRow(row) : undefined;
}

function isAgentMemberKind(kind: string): boolean {
  try {
    return parseEntityKind(kind).kind === Kind.Agent;
  } catch (error) {
    // Preserve unknown roster kinds without assigning them an agent harness.
    if (error instanceof EntityKindError) return false;
    throw error;
  }
}

/** Only a positively identified other transport can keep typed model input on the text queue. */
export async function usesLegacyModelPrompt(db: Client, agentId: string, sessionId: string): Promise<boolean> {
  const { rows } = await db.execute({
    sql: "SELECT mode, harness FROM runtime_descriptors WHERE agent_id=? AND session_id=? LIMIT 2",
    args: [agentId, sessionId],
  });
  if (rows.length !== 1) return false;
  const { mode, harness } = rows[0]!;
  return mode === "headless" || (mode === "headed" && typeof harness === "string" && harness.length > 0 &&
    harness !== "codex" && harness !== "claude");
}

/** Last daemon observation for the exact runtime certified by the configuration read. */
export async function canonicalSessionModelReport(
  db: Client,
  binding: { agentId: string; runtimeId: string; sessionId: string },
  nowStore?: GatewayNowStore,
) {
  if (nowStore?.hydrated) {
    const cached = nowStore.getSessionModelReport(binding);
    if (!cached) throw new Error("model report binding mismatch");
    return cached;
  }
  const { rows } = await db.execute({
    sql: "SELECT model_report_revision, model_report_json FROM runtime_descriptors WHERE agent_id=? AND runtime_id=? AND session_id=?",
    args: [binding.agentId, binding.runtimeId, binding.sessionId],
  });
  const row = rows[0];
  if (!row) throw new Error("model report binding mismatch");
  try {
    return { report: readStoredModelReport(row.model_report_revision, row.model_report_json) };
  } catch {
    return { reason: "invalid_stored_model_report" };
  }
}

/** Project runtime fleet rows from Gateway-owned resurrection descriptors. */
export async function canonicalRuntimes(
  db: Client,
  options: {
    includeStopped?: boolean;
    project?: string;
    subagentsByRuntimeId?: Record<string, RuntimeSubagentSummary[]>;
    nowStore?: GatewayNowStore;
  } = {},
): Promise<CanonicalRuntimeRow[]> {
  if (options.nowStore?.hydrated) {
    return options.nowStore.getRuntimes(options);
  }
  const result = await db.execute(`
    SELECT r.*, i.name, i.metadata_json
    FROM runtime_descriptors r
    LEFT JOIN identities i ON i.agent_id = r.agent_id
    ORDER BY CASE
      WHEN lower(r.status) <> 'stopped' THEN 0
      WHEN r.supervision_revision > 0 AND json_extract(r.supervision_report_json, '$.state') <> 'disabled' THEN 1
      ELSE 2 END ASC, r.updated_at DESC
  `);
  return result.rows.flatMap((row): CanonicalRuntimeRow[] => {
    const metadata = parseObject(row.metadata_json);
    if (options.project && identityProject(metadata) !== options.project) return [];
    const active = String(row.status).toLowerCase() !== "stopped";
    if (options.includeStopped !== true && !active) return [];
    const updatedAt = Number(row.updated_at);
    const rawStartedAt = optionalNumber(row.started_at);
    const startedAt =
      rawStartedAt !== undefined && Number.isFinite(rawStartedAt) && rawStartedAt > 0
        ? rawStartedAt
        : 0;
    const runtimeId = String(row.runtime_id);
    const subagents = liveSubagentsFor(options.subagentsByRuntimeId, runtimeId, active);
    const backgroundTasks = backgroundTasksCountFor(subagents);
    const presence = effectivePresenceWithBackgroundWork(canonicalPresence(row.status), subagents);
    return [{
      runtimeId,
      agentId: String(row.agent_id),
      modelReport: readStoredModelReport(row.model_report_revision, row.model_report_json),
      supervisionReport: readStoredSupervisionReport(row.supervision_revision, row.supervision_report_json),
      ...(subagents ? { subagents } : {}),
      ...(backgroundTasks !== undefined ? { backgroundTasks } : {}),
      name: optionalString(row.name),
      harness: String(row.harness),
      cwd: optionalString(row.cwd),
      transport: canonicalRuntimeTransport(row.mode, row.backend),
      presence,
      active,
      startedAt,
      stoppedAt: active ? undefined : updatedAt,
      lastHeartbeat: active ? updatedAt : undefined,
    }];
  }).concat(
    options.project
      ? []
      : (await listProjectedRemoteAgents(db)).flatMap((remote) => {
          if (options.includeStopped !== true && !remote.active && remote.presence !== "unreachable") {
            return [];
          }
          return [projectedRemoteToRuntimeRow(remote)];
        }),
  );
}

export async function canonicalAgentRuntimesFor(
  db: Client,
  id: string,
  options: {
    includeStopped?: boolean;
    project?: string;
    subagentsByRuntimeId?: Record<string, RuntimeSubagentSummary[]>;
    nowStore?: GatewayNowStore;
  } = {},
): Promise<{ agentId: string; runtimes: CanonicalRuntimeRow[] } | undefined> {
  if (options.nowStore?.hydrated) {
    return options.nowStore.getAgentRuntimesFor(id, options);
  }
  const identity = await canonicalIdentity(db, id);
  if (identity) {
    const runtimes = await canonicalRuntimes(db, {
      includeStopped: options.includeStopped,
      subagentsByRuntimeId: options.subagentsByRuntimeId,
    });
    return {
      agentId: identity.agentId,
      runtimes: runtimes.filter((row) => !row.remote && row.agentId === identity.agentId),
    };
  }
  const remote = await findProjectedRemoteAgent(db, id);
  if (!remote) return undefined;
  const runtime = projectedRemoteToRuntimeRow(remote);
  const include = options.includeStopped === true || runtime.active || runtime.presence === "unreachable";
  return {
    agentId: remote.agentId,
    runtimes: include ? [runtime] : [],
  };
}

export async function canonicalAgentShow(
  db: Client,
  id: string,
  options: {
    includeStopped?: boolean;
    project?: string;
    subagentsByRuntimeId?: Record<string, RuntimeSubagentSummary[]>;
    nowStore?: GatewayNowStore;
  } = {},
): Promise<AgentShowRow | undefined> {
  if (options.nowStore?.hydrated) {
    return options.nowStore.getAgentShow(id, options) as AgentShowRow | undefined;
  }
  const identity = await canonicalIdentity(db, id);
  if (identity) {
    const runtimeRows = await canonicalAgentRuntimesFor(db, id, options);
    const runtimes = runtimeRows?.runtimes ?? [];
    const activeRuntime = runtimes.find((runtime) => runtime.active);
    const effectiveTransport = activeRuntime?.transport ?? runtimes[0]?.transport;
    // T-1234: per-agent settings live in the agent metadata bag. agent_metadata holds the latest
    // revision (identity.upserted and identity.metadata.updated both write it); the identity row
    // keeps the whole identity.upserted payload, with the bag under agentMetadata.
    const settings = await canonicalAgentSettings(db, identity);
    const explicitAutoReply = parseAutoReplyMode(settings.auto_reply ?? settings.autoReply);
    const defaultMode = parseApprovalMode(settings.default_mode ?? settings.defaultMode);
    const autoReply =
      explicitAutoReply ?? (effectiveTransport === "acp" ? AutoReplyMode.Humans : AutoReplyMode.Off);
    return {
      agent: {
        agentId: identity.agentId,
        name: identity.name,
        defaultHarness: optionalString(identity.metadata.defaultHarness) ?? runtimes[0]?.harness,
        tier: identity.tier,
        disabled: identity.metadata.disabledAt !== undefined && identity.metadata.disabledAt !== null,
        autoReply,
        ...(defaultMode ? { defaultMode } : {}),
        activeRuntime,
      },
      runtimes,
    };
  }
  const remote = await findProjectedRemoteAgent(db, id);
  if (!remote) return undefined;
  const runtime = projectedRemoteToRuntimeRow(remote);
  const runtimes = options.includeStopped === true || runtime.active || runtime.presence === "unreachable"
    ? [runtime]
    : [];
  return {
    agent: {
      agentId: remote.agentId,
      name: remote.qualifiedName,
      defaultHarness: remote.harness,
      tier: remote.tier ?? "agent",
      disabled: false,
      activeRuntime: runtime.active ? runtime : undefined,
      remote: true,
      node: remote.node,
      remoteName: remote.remoteName,
    },
    runtimes,
  };
}

function projectedRemoteToRuntimeRow(remote: ProjectedRemoteAgentRow): CanonicalRuntimeRow {
  let modelReport: CanonicalRuntimeRow["modelReport"];
  if (remote.modelReportJson && remote.modelReportRevision !== undefined) {
    try {
      modelReport = readStoredModelReport(remote.modelReportRevision, remote.modelReportJson);
    } catch {
      modelReport = undefined;
    }
  }
  return {
    runtimeId: remote.runtimeId ?? remote.sessionId ?? remote.agentId,
    agentId: remote.agentId,
    ...(modelReport ? { modelReport } : {}),
    name: remote.qualifiedName,
    harness: remote.harness,
    cwd: remote.cwd,
    transport: remote.transport,
    presence: remote.presence,
    active: remote.active,
    startedAt: remote.startedAt,
    stoppedAt: remote.active ? undefined : remote.stoppedAt,
    lastHeartbeat: remote.active ? remote.lastHeartbeat ?? remote.updatedAt : undefined,
    remote: true,
    node: remote.node,
  };
}

export async function canonicalProjects(db: Client): Promise<ProjectRow[]> {
  const result = await db.execute("SELECT agent_id, owner, metadata_json, updated_at FROM identities ORDER BY updated_at ASC");
  const projects = new Map<string, ProjectRow>();
  for (const row of result.rows) {
    const metadata = parseObject(row.metadata_json);
    const name = identityProject(metadata);
    if (!projects.has(name)) {
      projects.set(name, {
        projectId: name,
        name,
        createdBy: optionalString(row.owner) ?? String(row.agent_id),
        rootPath: optionalString(metadata.rootPath),
        createdAt: Number(row.updated_at),
      });
    }
  }
  return [...projects.values()].sort((a, b) => a.name.localeCompare(b.name));
}

export async function canonicalRoutingRules(db: Client): Promise<RouteRuleRow[]> {
  const result = await db.execute(`
    SELECT s.topic, s.group_name, i.name, s.agent_id
    FROM topic_subscriptions s
    LEFT JOIN identities i ON i.agent_id = s.agent_id
    ORDER BY s.topic ASC, COALESCE(i.name, s.group_name, s.agent_id) ASC
  `);
  return result.rows.map((row) => ({
    topic: String(row.topic),
    to: optionalString(row.name) ?? optionalString(row.group_name) ?? optionalString(row.agent_id) ?? "",
  })).filter((row) => row.to.length > 0);
}

export async function canonicalWhoami(db: Client, name: string): Promise<WhoamiRow | undefined> {
  const identity = await canonicalIdentity(db, name);
  if (!identity) return undefined;
  const member = (await canonicalMembers(db, { includeOffline: true }))
    .find((row) => row.agentId === identity.agentId);
  return {
    agentId: identity.agentId,
    name: identity.name,
    sessionId: member?.sessionId ?? "",
    tier: identity.tier ?? "Agent",
    presence: member?.presence ?? "offline",
  };
}

export async function canonicalThreadMembers(
  db: Client,
  name: string,
): Promise<ThreadRow | undefined> {
  const result = await db.execute({
    sql: `SELECT t.thread_id, t.name,
                 COALESCE(
                   i.name,
                   CASE
                     WHEN tm.agent_id LIKE 'legacy-name:%'
                     THEN substr(tm.agent_id, 13)
                   END
                 ) AS member_name
          FROM threads t
          LEFT JOIN thread_members tm ON tm.thread_id = t.thread_id AND tm.left_at IS NULL
          LEFT JOIN identities i ON i.agent_id = tm.agent_id
          WHERE t.name = ? AND t.archived_at IS NULL
          ORDER BY tm.joined_at ASC, i.name ASC`,
    args: [name],
  });
  if (result.rows.length === 0) return undefined;
  return {
    threadId: String(result.rows[0]!.thread_id),
    name: String(result.rows[0]!.name),
    members: result.rows.flatMap((row) => optionalString(row.member_name) ?? []),
  };
}

export async function canonicalThreadHeader(
  db: Client,
  name: string,
): Promise<ThreadHeaderRow | undefined> {
  const thread = await canonicalThreadMembers(db, name);
  if (!thread) return undefined;
  const roster = await canonicalMembers(db, { includeOffline: true });
  const members = thread.members.map((memberName) => {
    const member = roster.find((row) => row.name === memberName);
    return {
      name: memberName,
      kind: member?.kind,
      agent: member?.agent,
      presence: member?.presence ?? "offline",
      sessionId: member?.sessionId ?? "",
      currentWork: member?.currentWork,
    };
  });
  const latest = await db.execute({
    sql: `SELECT MAX(m.created_at) AS last_at
          FROM bus_messages m JOIN threads t ON t.thread_id = m.thread_id
          WHERE t.name = ?`,
    args: [name],
  });
  return {
    name,
    lastAt: optionalNumber(latest.rows[0]?.last_at),
    members,
    memberCount: members.length,
    activeSessions: members.filter((member) => member.presence !== "offline").length,
  };
}

export function formatMetadataEtag(revision: number): string {
  return `"${revision}"`;
}

export function parseIfMatchRevision(header: string): number | null {
  const trimmed = header.trim();
  if (!trimmed) return null;
  let inner = trimmed;
  if (inner.startsWith("W/")) {
    inner = inner.slice(2).trim();
  }
  if (inner.startsWith('"') && inner.endsWith('"') && inner.length >= 2) {
    inner = inner.slice(1, -1);
  } else if (inner.includes('"')) {
    return null;
  }
  if (!/^(0|[1-9][0-9]*)$/.test(inner)) return null;
  const revision = Number(inner);
  return Number.isSafeInteger(revision) && revision >= 0 ? revision : null;
}

/**
 * Upsert the Gateway's copy of an agent's metadata (newer-or-equal revision wins). A role change
 * is audited in the same batch (see agentRoleChangeAuditStatement); `actor` is the request's
 * caller, used only when the daemon's own role event is absent.
 */
export async function upsertCanonicalAgentMetadata(
  db: Client,
  agentId: string,
  metadata: unknown,
  revision: number,
  updatedAt = Date.now(),
  actor?: string,
): Promise<void> {
  const normalized: Record<string, unknown> =
    metadata && typeof metadata === "object" && !Array.isArray(metadata)
      ? (metadata as Record<string, unknown>)
      : {};
  const upsert = {
    sql: `INSERT INTO agent_metadata (agent_id, metadata_json, revision, updated_at)
          VALUES (?, ?, ?, ?)
          ON CONFLICT(agent_id) DO UPDATE SET
            metadata_json = excluded.metadata_json,
            revision = excluded.revision,
            updated_at = excluded.updated_at
          WHERE excluded.revision >= agent_metadata.revision`,
    args: [agentId, JSON.stringify(normalized), revision, updatedAt],
  };
  const roleAudit = await agentRoleChangeAuditStatement(db, agentId, normalized, revision, updatedAt, actor);
  if (roleAudit) await db.batch([roleAudit, upsert], "write");
  else await db.execute(upsert);
}

/** Read the metadata represented in the canonical Gateway projection. */
export async function canonicalMetadata(
  db: Client,
  entity: MetadataEntityKind,
  id: string,
): Promise<MetadataReadResult | undefined> {
  if (entity === "agent") {
    const resolved = await resolveCanonicalAgentIdForMetadata(db, id);
    if (!resolved) return undefined;
    if (resolved.row) {
      const revision = Number(resolved.row.revision ?? 0);
      return {
        entity: "agent",
        id,
        agentId: resolved.agentId,
        metadata: parseObject(resolved.row.metadata_json),
        revision,
        etag: formatMetadataEtag(revision),
        hasAuthoritativeRow: true,
      };
    }
    const metaResult = await db.execute({
      sql: "SELECT metadata_json, revision FROM agent_metadata WHERE agent_id = ? LIMIT 1",
      args: [resolved.agentId],
    });
    const metaRow = metaResult.rows[0];
    if (metaRow) {
      const revision = Number(metaRow.revision ?? 0);
      return {
        entity: "agent",
        id,
        agentId: resolved.agentId,
        metadata: parseObject(metaRow.metadata_json),
        revision,
        etag: formatMetadataEtag(revision),
        hasAuthoritativeRow: true,
      };
    }
    return {
      entity: "agent",
      id,
      agentId: resolved.agentId,
      metadata: {},
      revision: 0,
      etag: formatMetadataEtag(0),
      hasAuthoritativeRow: false,
    };
  }
  let result;
  switch (entity) {
    case "message":
      result = await db.execute({
        sql: "SELECT provenance_json AS metadata_json FROM bus_messages WHERE message_id = ? LIMIT 1",
        args: [id],
      });
      break;
    case "session":
      result = await db.execute({
        sql: `SELECT '{}' AS metadata_json FROM runtime_descriptors
              WHERE session_id = ? OR runtime_id = ? LIMIT 1`,
        args: [id, id],
      });
      break;
    case "thread":
      result = await db.execute({
        sql: "SELECT '{}' AS metadata_json FROM threads WHERE name = ? OR thread_id = ? LIMIT 1",
        args: [id, id],
      });
      break;
  }
  const row = result.rows[0];
  if (!row) return undefined;
  const stored = parseObject(row.metadata_json);
  return {
    entity,
    id,
    metadata: entity === "message" && stored.metadata !== undefined ? stored.metadata : stored,
  };
}

async function resolveCanonicalAgentIdForMetadata(
  db: Client,
  id: string,
): Promise<{ agentId: string; row?: Row } | undefined> {
  const byIdentityId = await db.execute({
    sql: "SELECT agent_id FROM identities WHERE agent_id = ? LIMIT 1",
    args: [id],
  });
  if (byIdentityId.rows[0]) {
    return { agentId: String(byIdentityId.rows[0].agent_id) };
  }
  const byMetadataId = await db.execute({
    sql: "SELECT agent_id, metadata_json, revision FROM agent_metadata WHERE agent_id = ? LIMIT 1",
    args: [id],
  });
  if (byMetadataId.rows[0]) {
    return {
      agentId: String(byMetadataId.rows[0].agent_id),
      row: byMetadataId.rows[0],
    };
  }
  const byName = await db.execute({
    sql: "SELECT agent_id FROM identities WHERE name = ? ORDER BY agent_id LIMIT 2",
    args: [id],
  });
  if (byName.rows.length > 1) {
    throw new GatewayError(400, `ambiguous agent name ${JSON.stringify(id)}; address it by stable agent id`);
  }
  if (byName.rows[0]) {
    return { agentId: String(byName.rows[0].agent_id) };
  }
  return undefined;
}

/** Resolve the canonical runtimeId for an exact (agentId, sessionId) pair, preferring live over stopped/offline. */
export async function canonicalSessionRuntimeId(
  db: Client,
  agentId: string,
  sessionId: string,
): Promise<string | undefined> {
  const result = await db.execute({
    sql: `SELECT runtime_id
          FROM runtime_descriptors
          WHERE agent_id = ? AND session_id = ?
          ORDER BY CASE
            WHEN lower(COALESCE(status, '')) IN ('online', 'active', 'busy', 'idle') THEN 0
            WHEN lower(COALESCE(status, '')) IN ('stopped', 'offline') THEN 2
            ELSE 1
          END ASC,
          updated_at DESC
          LIMIT 1`,
    args: [agentId, sessionId],
  });
  return optionalString(result.rows[0]?.runtime_id);
}

/** Security binding for outbound policy: exact session_id only, never display/runtime-id aliases. */
export async function canonicalExactSessionBinding(
  db: Client,
  sessionId: string,
): Promise<{ agentId: string; sessionId: string }> {
  const result = await db.execute({
    sql: `SELECT DISTINCT agent_id FROM runtime_descriptors WHERE session_id = ? LIMIT 2`,
    args: [sessionId],
  });
  if (result.rows.length !== 1) throw new Error("outbound_gate_binding_unavailable");
  const agentId = result.rows[0]?.agent_id;
  if (typeof agentId !== "string" || !/^[A-Za-z0-9._:-]{1,128}$/.test(agentId)) {
    throw new Error("outbound_gate_binding_unavailable");
  }
  return { agentId, sessionId };
}

/** Resolve a display name to the newest live runtime using Gateway-owned projection state. */
export async function canonicalAgentSessionTarget(
  db: Client,
  lookup: string | CanonicalAgentSessionLookup,
  nowStore?: GatewayNowStore,
): Promise<CanonicalAgentSessionTarget | undefined> {
  if (nowStore?.hydrated) {
    return nowStore.getAgentSessionTarget(lookup);
  }
  const exactAgentId = typeof lookup === "string" ? undefined : optionalString(lookup.agentId);
  const exactSessionId = typeof lookup === "string" ? undefined : optionalString(lookup.sessionId);
  const strict = typeof lookup !== "string" && lookup.exact === true;
  if (strict && (!exactAgentId || !exactSessionId)) return undefined;
  const displayLookup = typeof lookup === "string"
    ? lookup
    : optionalString(lookup.name);
  const target = exactAgentId ?? exactSessionId ?? displayLookup;
  if (!target) return undefined;
  let identity: CanonicalIdentity | undefined;
  let sessionId: string | undefined;
  let runtimeId: string | undefined;
  const statusRank = `CASE
              WHEN lower(COALESCE(r.status, '')) IN ('online', 'active', 'busy', 'idle') THEN 0
              WHEN lower(COALESCE(r.status, '')) IN ('stopped', 'offline') THEN 2
              ELSE 1
            END ASC`;
  if (exactSessionId) {
    const runtimeColumns = `SELECT i.agent_id, i.name, i.owner, i.tier, i.metadata_json,
                   r.session_id, r.runtime_id
            FROM runtime_descriptors r
            JOIN identities i ON i.agent_id = r.agent_id`;
    const runtimeOrder = `ORDER BY ${statusRank},
            r.updated_at DESC
            LIMIT 1`;
    let result = await db.execute({
      sql: `${runtimeColumns}
            WHERE r.session_id = ?${exactAgentId ? " AND r.agent_id = ?" : ""}
            ${runtimeOrder}`,
      args: exactAgentId ? [exactSessionId, exactAgentId] : [exactSessionId],
    });
    if (!result.rows[0] && !strict) {
      result = await db.execute({
        sql: `${runtimeColumns}
              WHERE r.runtime_id = ?${exactAgentId ? " AND r.agent_id = ?" : ""}
              ${runtimeOrder}`,
        args: exactAgentId ? [exactSessionId, exactAgentId] : [exactSessionId],
      });
    }
    const row = result.rows[0];
    if (!row) return undefined;
    identity = canonicalIdentityFromRow(row);
    if (exactAgentId && identity.agentId !== exactAgentId) return undefined;
    sessionId = optionalString(row.session_id) ?? optionalString(row.runtime_id);
    runtimeId = optionalString(row.runtime_id);
  } else {
    identity = exactAgentId
      ? await canonicalIdentityByAgentId(db, exactAgentId)
      : await canonicalIdentity(db, displayLookup!);
    if (!identity) return undefined;
    const runtime = await db.execute({
      sql: `SELECT session_id, runtime_id
            FROM runtime_descriptors
            WHERE agent_id = ?
            ORDER BY CASE
              WHEN lower(COALESCE(status, '')) IN ('online', 'active', 'busy', 'idle') THEN 0
              WHEN lower(COALESCE(status, '')) IN ('stopped', 'offline') THEN 2
              ELSE 1
            END ASC,
            updated_at DESC
            LIMIT 1`,
      args: [identity.agentId],
    });
    sessionId = optionalString(runtime.rows[0]?.session_id)
      ?? optionalString(runtime.rows[0]?.runtime_id);
    runtimeId = optionalString(runtime.rows[0]?.runtime_id);
  }
  return {
    ...(sessionId ? { sessionId } : {}),
    ...(runtimeId ? { runtimeId } : {}),
    owner: {
      agentId: identity.agentId,
      name: identity.name,
      tier: identity.tier,
      ownerName: identity.owner,
      ownerProject: optionalString(identity.metadata.ownerProject),
      ownerSessionId: optionalString(identity.metadata.ownerSessionId),
      ownerAgentId: optionalString(identity.metadata.ownerAgentId),
      sessionKind: optionalString(identity.metadata.kind),
      sessionTier: optionalString(identity.metadata.sessionTier),
    },
  };
}

/** Read the delegated ACL snapshot carried by the canonical identity projection. */
export async function canonicalAgentAccessGrantsByAgentId(
  db: Client,
  agentId: string,
  nowStore?: GatewayNowStore,
): Promise<AgentAccessGrantRow[]> {
  if (nowStore?.hydrated) {
    return nowStore.getAccessGrantsByAgentId(agentId);
  }
  const identity = await canonicalIdentityByAgentId(db, agentId);
  const raw = identity?.metadata.accessGrants;
  if (!Array.isArray(raw)) return [];
  const grants: AgentAccessGrantRow[] = [];
  for (const value of raw) {
    const grant = parseObject(value);
    const role = optionalString(grant.role);
    const principalSessionId = optionalString(grant.principalSessionId);
    const principalAgentId = optionalString(grant.principalAgentId);
    const principalName = optionalString(grant.principalName) ?? principalAgentId;
    if (!role || !principalName) continue;
    grants.push({
      agentId,
      principalProject: optionalString(grant.principalProject) ?? "default",
      principalName,
      ...(principalSessionId ? { principalSessionId } : {}),
      ...(principalAgentId ? { principalAgentId } : {}),
      role,
    });
  }
  return grants;
}

export async function canonicalThreads(db: Client): Promise<Array<{
  threadId: string;
  name: string;
  members: string[];
  lastAt?: number;
  latestSeq: number;
}>> {
  const result = await db.execute(`
    SELECT t.thread_id, t.name,
           COALESCE(
             i.name,
             CASE
               WHEN tm.agent_id LIKE 'legacy-name:%'
               THEN substr(tm.agent_id, 13)
             END
           ) AS member_name,
           (SELECT MAX(created_at) FROM bus_messages m WHERE m.thread_id = t.thread_id) AS last_at
    FROM threads t
    LEFT JOIN thread_members tm ON tm.thread_id = t.thread_id AND tm.left_at IS NULL
    LEFT JOIN identities i ON i.agent_id = tm.agent_id
    WHERE t.archived_at IS NULL
    ORDER BY COALESCE(last_at, t.updated_at) DESC, t.name ASC
  `);
  const byId = new Map<string, { threadId: string; name: string; members: string[]; lastAt?: number; latestSeq: number }>();
  for (const row of result.rows) {
    const id = String(row.thread_id);
    const item = byId.get(id) ?? {
      threadId: id,
      name: String(row.name),
      members: [],
      lastAt: optionalNumber(row.last_at),
      latestSeq: 0,
    };
    const member = optionalString(row.member_name);
    if (member && !item.members.includes(member)) item.members.push(member);
    byId.set(id, item);
  }
  return [...byId.values()];
}

export async function canonicalThreadHistory(
  db: Client,
  name: string,
  options: MessagePageOptions & { callerAgentId?: string },
): Promise<CanonicalHistoryPage> {
  const thread = await db.execute({
    sql: "SELECT thread_id FROM threads WHERE name = ? LIMIT 1",
    args: [name],
  });
  const threadId = thread.rows[0]?.thread_id;
  const target = threadId === undefined || threadId === null
    ? { threadName: name }
    : { threadId: String(threadId) };
  return mapHistory(
    await pageCanonicalMessages(db, target, options),
    options.callerAgentId,
  );
}

export async function canonicalDmChangeKeys(
  db: Client,
  nameOrAgentId: string,
): Promise<string[]> {
  const keys = new Set<string>([
    `dm:${nameOrAgentId}`,
    `dm-name:${nameOrAgentId}`,
  ]);
  const identity = await canonicalIdentity(db, nameOrAgentId);
  if (identity) {
    keys.add(`dm:${identity.agentId}`);
    keys.add(`dm-name:${identity.name}`);
  }
  const remote = await findProjectedRemoteAgent(db, nameOrAgentId);
  if (remote) {
    keys.add(`dm:${remote.agentId}`);
    keys.add(`dm-name:${remote.qualifiedName}`);
  }
  return [...keys];
}

export async function canonicalDmHistory(
  db: Client,
  nameOrAgentId: string,
  callerName: string,
  options: MessagePageOptions & { includeOperatorFailureNotices?: boolean; callerAgentId?: string },
): Promise<CanonicalHistoryPage> {
  let identity = await canonicalIdentity(db, nameOrAgentId);
  if (!identity && nameOrAgentId.trim().toLowerCase() === "operator") {
    identity = await canonicalOwnerIdentity(db);
  }
  if (identity) {
    return mapHistory(
      await pageCanonicalMessages(
        db,
        {
          dmAgentId: identity.agentId,
          callerName,
          ...(options.callerAgentId ? { callerAgentId: options.callerAgentId } : {}),
        },
        options,
      ),
      options.callerAgentId,
    );
  }
  const remote = await findProjectedRemoteAgent(db, nameOrAgentId);
  const dmName = remote ? remote.qualifiedName : nameOrAgentId;
  const operatorFailureTarget = options.includeOperatorFailureNotices
    ? remote
      ? { agentId: remote.agentId }
      : { agentId: nameOrAgentId, qualifiedName: dmName }
    : undefined;
  return mapHistory(
    await pageCanonicalMessages(
      db,
      {
        dmName,
        callerName,
        ...(options.callerAgentId ? { callerAgentId: options.callerAgentId } : {}),
        ...(operatorFailureTarget ? { operatorFailureTarget } : {}),
      },
      options,
    ),
    options.callerAgentId,
  );
}

export async function canonicalHistory(
  db: Client,
  options: {
    caller?: string;
    callerAgentId?: string;
    thread?: string;
    with?: string;
    topic?: string;
    limit: number;
    before?: number;
    beforeId?: string;
    since?: number;
    until?: number;
  },
): Promise<CanonicalHistoryRow[]> {
  const limit = Math.max(1, Math.min(200, Math.trunc(options.limit)));
  const filters: string[] = [];
  const args: Array<string | number> = [];
  if (options.thread) {
    filters.push("kind = 'thread' AND (to_name = ? OR thread_id = ?)");
    args.push(options.thread, options.thread);
  } else if (options.with) {
    if (!options.caller && !options.callerAgentId) return [];
    let targetId = (await canonicalIdentity(db, options.with))?.agentId;
    if (!targetId && options.with.trim().toLowerCase() === "operator") {
      targetId = (await canonicalOwnerIdentity(db))?.agentId;
    }
    if (options.callerAgentId && targetId) {
      filters.push(
        `kind = 'dm' AND (
          (to_agent_id = ? AND (from_agent_id = ? OR (from_agent_id IS NULL AND from_name = ?)))
          OR (from_agent_id = ? AND (to_agent_id = ? OR (to_agent_id IS NULL AND to_name = ?)))
        )`,
      );
      const callerName = options.caller ?? "";
      args.push(targetId, options.callerAgentId, callerName, targetId, options.callerAgentId, callerName);
    } else if (options.callerAgentId) {
      filters.push(
        `kind = 'dm' AND (
          (to_name = ? AND (from_agent_id = ? OR (from_agent_id IS NULL AND from_name = ?)))
          OR (from_name = ? AND (to_agent_id = ? OR (to_agent_id IS NULL AND to_name = ?)))
        )`,
      );
      const callerName = options.caller ?? "";
      args.push(options.with, options.callerAgentId, callerName, options.with, options.callerAgentId, callerName);
    } else {
      filters.push("kind = 'dm' AND ((from_name = ? AND to_name = ?) OR (from_name = ? AND to_name = ?))");
      args.push(options.caller!, options.with, options.with, options.caller!);
    }
  } else if (options.topic) {
    filters.push("kind = 'topic' AND topic = ?");
    args.push(options.topic);
  } else if (options.callerAgentId) {
    const callerName = options.caller ?? "";
    filters.push(
      "(kind != 'dm' OR from_agent_id = ? OR to_agent_id = ? OR (from_agent_id IS NULL AND from_name = ?) OR (to_agent_id IS NULL AND to_name = ?))",
    );
    args.push(options.callerAgentId, options.callerAgentId, callerName, callerName);
  } else if (options.caller) {
    filters.push("(kind != 'dm' OR from_name = ? OR to_name = ?)");
    args.push(options.caller, options.caller);
  } else {
    filters.push("kind != 'dm'");
  }
  if (options.since !== undefined) {
    filters.push("created_at >= ?");
    args.push(options.since);
  }
  if (options.until !== undefined) {
    filters.push("created_at <= ?");
    args.push(options.until);
  }
  if (options.before !== undefined) {
    if (options.beforeId) {
      filters.push("(created_at < ? OR (created_at = ? AND message_id < ?))");
      args.push(options.before, options.before, options.beforeId);
    } else {
      filters.push("created_at < ?");
      args.push(options.before);
    }
  }
  const result = await db.execute({
    sql: `SELECT message_id, from_name, from_agent_id, created_at, summary, body, metadata_json
          FROM bus_messages WHERE ${filters.join(" AND ")}
          ORDER BY created_at DESC, message_id DESC LIMIT ?`,
    args: [...args, limit],
  });
  return result.rows.reverse().map((row) => {
    const metadata = parseObject(row.metadata_json);
    const autoReply = metadata.auto_reply === true || metadata.autoReply === true;
    const delivery = extractMessageDeliveryState(metadata);
    return {
      messageId: String(row.message_id),
      from: optionalString(row.from_name) ?? optionalString(row.from_agent_id) ?? "unknown",
      when: Number(row.created_at),
      summary: optionalString(row.summary),
      body: String(row.body),
      ...(autoReply ? { autoReply: true } : {}),
      ...delivery,
      cursor: { createdAt: Number(row.created_at), rowid: 0, opaque: "" },
    };
  });
}

export async function canonicalSearch(
  db: Client,
  options: {
    query: string;
    mode?: string;
    caller?: string;
    callerAgentId?: string;
    thread?: string;
    topic?: string;
    with?: string;
    since?: number;
    limit: number;
  },
): Promise<CanonicalSearchRow[]> {
  if (options.mode === "semantic") return [];
  const filters = ["instr(lower(COALESCE(summary, '') || ' ' || body), lower(?)) > 0"];
  const args: Array<string | number> = [options.query];
  if (options.thread) {
    filters.push("kind = 'thread' AND (to_name = ? OR thread_id = ?)");
    args.push(options.thread, options.thread);
  }
  if (options.topic) {
    filters.push("kind = 'topic' AND topic = ?");
    args.push(options.topic);
  }
  if (options.with) {
    if (!options.caller && !options.callerAgentId) return [];
    let targetId = (await canonicalIdentity(db, options.with))?.agentId;
    if (!targetId && options.with.trim().toLowerCase() === "operator") {
      targetId = (await canonicalOwnerIdentity(db))?.agentId;
    }
    if (options.callerAgentId && targetId) {
      filters.push(
        `kind = 'dm' AND (
          (to_agent_id = ? AND (from_agent_id = ? OR (from_agent_id IS NULL AND from_name = ?)))
          OR (from_agent_id = ? AND (to_agent_id = ? OR (to_agent_id IS NULL AND to_name = ?)))
        )`,
      );
      const callerName = options.caller ?? "";
      args.push(targetId, options.callerAgentId, callerName, targetId, options.callerAgentId, callerName);
    } else if (options.callerAgentId) {
      filters.push(
        `kind = 'dm' AND (
          (to_name = ? AND (from_agent_id = ? OR (from_agent_id IS NULL AND from_name = ?)))
          OR (from_name = ? AND (to_agent_id = ? OR (to_agent_id IS NULL AND to_name = ?)))
        )`,
      );
      const callerName = options.caller ?? "";
      args.push(options.with, options.callerAgentId, callerName, options.with, options.callerAgentId, callerName);
    } else {
      filters.push("kind = 'dm' AND ((from_name = ? AND to_name = ?) OR (from_name = ? AND to_name = ?))");
      args.push(options.caller!, options.with, options.with, options.caller!);
    }
  } else if (options.callerAgentId) {
    const callerName = options.caller ?? "";
    filters.push(
      "(kind != 'dm' OR from_agent_id = ? OR to_agent_id = ? OR (from_agent_id IS NULL AND from_name = ?) OR (to_agent_id IS NULL AND to_name = ?))",
    );
    args.push(options.callerAgentId, options.callerAgentId, callerName, callerName);
  } else if (options.caller) {
    filters.push("(kind != 'dm' OR from_name = ? OR to_name = ?)");
    args.push(options.caller, options.caller);
  } else {
    filters.push("kind != 'dm'");
  }
  if (options.since !== undefined) {
    filters.push("created_at >= ?");
    args.push(options.since);
  }
  const limit = Math.max(1, Math.min(200, Math.trunc(options.limit)));
  const result = await db.execute({
    sql: `SELECT message_id, from_name, from_agent_id, created_at, body
          FROM bus_messages WHERE ${filters.join(" AND ")}
          ORDER BY created_at DESC, message_id DESC LIMIT ?`,
    args: [...args, limit],
  });
  return result.rows.map((row) => {
    const body = String(row.body);
    return {
      messageId: String(row.message_id),
      from: optionalString(row.from_name) ?? optionalString(row.from_agent_id) ?? "unknown",
      when: Number(row.created_at),
      snippet: body.length > 160 ? `${body.slice(0, 157)}...` : body,
      score: 1,
    };
  });
}

export async function canonicalMessageById(
  db: Client,
  id: string,
  caller?: string,
  callerAgentId?: string,
): Promise<(Message & MessageDeliveryState) | null> {
  const result = await db.execute({
    sql: "SELECT * FROM bus_messages WHERE message_id = ? LIMIT 1",
    args: [id],
  });
  const row = result.rows[0];
  if (!row) return null;
  const kind = String(row.kind);
  const matchesById =
    Boolean(callerAgentId)
    && (optionalString(row.from_agent_id) === callerAgentId || optionalString(row.to_agent_id) === callerAgentId);
  const matchesByName =
    Boolean(caller)
    && (optionalString(row.from_name) === caller || optionalString(row.to_name) === caller);
  if (kind === "dm" && !matchesById && !matchesByName) {
    return null;
  }
  const raw = parseObject(row.provenance_json);
  const metadata = parseObject(row.metadata_json);
  const autoReply = metadata.auto_reply === true || metadata.autoReply === true;
  const from = optionalString(row.from_name) ?? optionalString(row.from_agent_id) ?? "unknown";
  const entityKind = parseEntityKind(raw.kind ?? Kind.Agent, raw.locality);
  const provenance: Provenance = {
    from: typeof raw.from === "string" ? raw.from : from,
    kind: entityKind.kind,
    locality: entityKind.locality,
    access: optionalString(raw.access),
    thread: typeof raw.thread === "string" ? raw.thread : undefined,
    topic: typeof raw.topic === "string" ? raw.topic : undefined,
    stamp: isStamp(raw.stamp) ? raw.stamp : undefined,
  };
  const delivery = extractMessageDeliveryState(metadata);
  return {
    id: String(row.message_id),
    project: typeof raw.project === "string" ? raw.project : "default",
    from,
    scope: kind === "thread" ? Scope.Thread : kind === "topic" ? Scope.Topic : Scope.Dm,
    thread: optionalString(row.thread_id),
    topic: optionalString(row.topic),
    body: String(row.body),
    summary: optionalString(row.summary),
    provenance,
    createdAt: Number(row.created_at),
    ...(autoReply ? { autoReply: true } : {}),
    ...delivery,
  };
}

export async function canonicalTopics(db: Client): Promise<Array<{
  topic: string;
  subscribers: number;
}>> {
  const result = await db.execute(`
    SELECT t.topic, COUNT(s.rowid) AS subscribers
    FROM topics t LEFT JOIN topic_subscriptions s ON s.topic = t.topic
    GROUP BY t.topic ORDER BY t.topic ASC
  `);
  return result.rows.map((row) => ({
    topic: String(row.topic),
    subscribers: Number(row.subscribers),
  }));
}

export async function canonicalNotifications(
  db: Client,
  options: { limit: number; before?: number },
): Promise<Array<{
  notifId: string;
  messageId: string;
  source?: string;
  topic?: string;
  hmacOk: boolean;
  routedTo: string[];
  summary?: string;
  body: string;
  when: number;
}>> {
  const limit = Math.max(1, Math.min(200, Math.trunc(options.limit)));
  const result = await db.execute({
    sql: `SELECT * FROM notifications
          ${options.before === undefined ? "" : "WHERE created_at < ?"}
          ORDER BY created_at DESC, notification_id DESC LIMIT ?`,
    args: options.before === undefined ? [limit] : [options.before, limit],
  });
  return result.rows.map(mapNotification).reverse();
}

function resolveRowFromSelf(
  message: CanonicalGatewayMessage,
  callerAgentId?: string,
): boolean | undefined {
  const fromKind = optionalString(message.provenance.kind);
  if (fromKind === "notification") return false;
  if (!callerAgentId) return undefined;
  if (message.fromAgentId) {
    return message.fromAgentId === callerAgentId;
  }
  if (fromKind && fromKind !== "human") return false;
  return undefined;
}

function extractMessageDeliveryState(
  metadata: Record<string, unknown> | undefined,
): MessageDeliveryState {
  if (!metadata) return {};
  const rawStatus = metadata.deliveryStatus;
  const deliveryStatus: MessageDeliveryStatus | undefined =
    rawStatus === "delivered" || rawStatus === "waiting_for_peer" || rawStatus === "not_delivered"
      ? rawStatus
      : undefined;
  const waitingReason =
    typeof metadata.waitingReason === "string" && metadata.waitingReason.trim().length > 0
      ? metadata.waitingReason
      : undefined;
  const deliveryError =
    typeof metadata.deliveryError === "string" && metadata.deliveryError.trim().length > 0
      ? metadata.deliveryError
      : undefined;
  return {
    ...(deliveryStatus ? { deliveryStatus } : {}),
    ...(waitingReason ? { waitingReason } : {}),
    ...(deliveryError ? { deliveryError } : {}),
  };
}

function mapHistory(
  page: {
    messages: CanonicalGatewayMessage[];
    before?: string;
    after?: string;
    rebased: boolean;
  },
  callerAgentId?: string,
): CanonicalHistoryPage {
  return {
    rows: page.messages.map((message) => {
      const fromSelf = resolveRowFromSelf(message, callerAgentId);
      const delivery = extractMessageDeliveryState(message.metadata);
      return {
        messageId: message.messageId,
        ...(fromSelf === true && message.clientMessageId ? { clientMessageId: message.clientMessageId } : {}),
        from: message.fromName ?? message.fromAgentId ?? "unknown",
        ...(message.fromAgentId ? { fromAgentId: message.fromAgentId } : {}),
        ...(fromSelf !== undefined ? { fromSelf } : {}),
        fromKind: optionalString(message.provenance.kind),
        when: message.createdAt,
        summary: message.summary,
        body: message.body,
        ...(message.autoReply ? { autoReply: true } : {}),
        ...delivery,
        cursor: {
          createdAt: message.createdAt,
          rowid: 0,
          opaque: page.messages.length === 1
            ? (page.after ?? page.before ?? "")
            : encodeRowCursor(message),
        },
      };
    }),
    before: page.before,
    after: page.after,
    rebased: page.rebased,
  };
}

function encodeRowCursor(message: CanonicalGatewayMessage): string {
  return Buffer.from(JSON.stringify({ v: 1, at: message.createdAt, id: message.messageId }))
    .toString("base64url");
}

function mapNotification(row: Row) {
  const target = JSON.parse(String(row.target_json)) as unknown;
  return {
    notifId: String(row.notification_id),
    messageId: String(row.message_id),
    source: optionalString(row.source),
    topic: notificationTopic(target),
    hmacOk: true,
    routedTo: notificationTargets(target),
    summary: optionalString(row.summary),
    body: String(row.body),
    when: Number(row.created_at),
  };
}

function notificationTopic(target: unknown): string | undefined {
  if (!target || typeof target !== "object" || Array.isArray(target)) return undefined;
  const topic = (target as Record<string, unknown>).topic;
  return typeof topic === "string" && topic.length > 0 ? topic : undefined;
}

function notificationTargets(target: unknown): string[] {
  if (typeof target === "string") return [target];
  if (Array.isArray(target)) return target.flatMap(notificationTargets);
  if (!target || typeof target !== "object") return [];
  const record = target as Record<string, unknown>;
  return [record.agentId, record.name, record.thread, record.topic, record.group]
    .filter((value): value is string => typeof value === "string" && value.length > 0);
}

function optionalString(value: unknown): string | undefined {
  return value === null || value === undefined ? undefined : String(value);
}

function optionalNumber(value: unknown): number | undefined {
  return value === null || value === undefined ? undefined : Number(value);
}

function parseObject(value: unknown): Record<string, unknown> {
  if (value && typeof value === "object" && !Array.isArray(value)) {
    return value as Record<string, unknown>;
  }
  try {
    const parsed = JSON.parse(String(value)) as unknown;
    return parsed && typeof parsed === "object" && !Array.isArray(parsed)
      ? ( parsed as Record<string, unknown>)
      : {};
  } catch {
    return {};
  }
}

function identityProject(metadata: Record<string, unknown>): string {
  return optionalString(metadata.project) ?? "default";
}

function canonicalPresence(status: unknown): string {
  const value = optionalString(status)?.toLowerCase();
  return !value || value === "stopped" || value === "offline" ? "offline" : value;
}

interface CanonicalIdentity {
  agentId: string;
  name: string;
  tier?: string;
  owner?: string;
  metadata: Record<string, unknown>;
}

function canonicalIdentityFromRow(row: Row): CanonicalIdentity {
  const metadata = parseObject(row.metadata_json);
  return {
    agentId: String(row.agent_id),
    name: optionalString(row.name) ?? String(row.agent_id),
    tier: optionalString(row.tier),
    owner: optionalString(row.owner),
    metadata,
  };
}

async function canonicalIdentityByAgentId(
  db: Client,
  agentId: string,
): Promise<CanonicalIdentity | undefined> {
  const result = await db.execute({
    sql: `SELECT agent_id, name, owner, tier, metadata_json
          FROM identities WHERE agent_id = ? LIMIT 1`,
    args: [agentId],
  });
  const row = result.rows[0];
  return row ? canonicalIdentityFromRow(row) : undefined;
}

async function canonicalIdentity(db: Client, id: string): Promise<CanonicalIdentity | undefined> {
  const exact = await canonicalIdentityByAgentId(db, id);
  if (exact) return exact;
  const result = await db.execute({
    sql: `SELECT agent_id, name, owner, tier, metadata_json
          FROM identities WHERE name = ? ORDER BY agent_id LIMIT 2`,
    args: [id],
  });
  if (result.rows.length > 1) {
    throw new Error(`ambiguous agent name ${JSON.stringify(id)}; address it by stable agent id`);
  }
  const row = result.rows[0];
  return row ? canonicalIdentityFromRow(row) : undefined;
}

function canonicalRuntimeTransport(mode: unknown, backend: unknown): string | undefined {
  const value = optionalString(backend);
  if (!value) return undefined;
  if (optionalString(mode) === "headed" && (value === "mux" || value === "tmux")) {
    return "pty";
  }
  return value;
}

async function canonicalAgentSettings(
  db: Client,
  identity: CanonicalIdentity,
): Promise<Record<string, unknown>> {
  const live = await db.execute({
    sql: "SELECT metadata_json FROM agent_metadata WHERE agent_id = ? LIMIT 1",
    args: [identity.agentId],
  });
  if (live.rows[0]) return parseObject(live.rows[0].metadata_json);
  const payloadBag = identity.metadata.agentMetadata ?? identity.metadata.agent_metadata;
  if (payloadBag && typeof payloadBag === "object" && !Array.isArray(payloadBag)) {
    return payloadBag as Record<string, unknown>;
  }
  return identity.metadata;
}

function parseApprovalMode(value: unknown): ApprovalMode | undefined {
  if (typeof value !== "string") return undefined;
  const token = value.trim().toLowerCase().replace(/_/g, "-");
  return (Object.values(ApprovalMode) as string[]).includes(token)
    ? (token as ApprovalMode)
    : undefined;
}

function parseAutoReplyMode(value: unknown): AutoReplyMode | undefined {
  if (typeof value !== "string") return undefined;
  switch (value.trim().toLowerCase()) {
    case "off":
      return AutoReplyMode.Off;
    case "humans":
      return AutoReplyMode.Humans;
    case "all":
      return AutoReplyMode.All;
    default:
      return undefined;
  }
}

function isStamp(value: unknown): value is Provenance["stamp"] & object {
  if (!value || typeof value !== "object" || Array.isArray(value)) return false;
  const stamp = value as Record<string, unknown>;
  return ( typeof stamp.algo === "string" && typeof stamp.signature === "string" &&
    typeof stamp.signedAt === "number"
  );
}
