import type { Client, Row } from "@libsql/client";
import type { GatewayNowStore } from "../now/nowStore.mjs";
import { callDaemonQuery, GATEWAY_SERVICE_IPC_CALLER } from "../daemon/ipc";
import { readStoredModelReport } from "../projection/modelReport";
import { readStoredSupervisionReport } from "../projection/supervisionReport";
import { GatewayError } from "../api/http";
import {
  findProjectedRemoteAgent,
  listProjectedRemoteAgents,
  type ProjectedRemoteAgentRow,
} from "../peer/store";
import { isIdentitiesPluginActive } from "./identitiesPluginPresence";
import {
  extractShortDeliveryError,
  loadNotificationLookups,
  loadPrimaryDeliveryByMessageIds,
  resolveNotificationTargetEnrichment,
  type NotificationDeliveryState,
  type NotificationTargetKind,
} from "./notificationsFeed";
import { isClientMessageId } from "@server/messagePost/validate";

import {
  encodeMessageCursor,
  pageCanonicalMessages,
  type CanonicalGatewayMessage,
  type CanonicalMessagePage,
  type CanonicalMessageTarget,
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

export interface MessageRelayMetadata {
  source: string;
  thread: string;
  author: string;
}

export interface MessageVoiceContextMetadata {
  before: string;
  selection: string;
  after: string;
  cue: "sorry";
}

export interface PublicMessageMetadata {
  relay?: MessageRelayMetadata;
  origin?: "voice";
  voiceContext?: MessageVoiceContextMetadata;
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
  metadata?: PublicMessageMetadata;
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

function splitBackgroundWork(entries: RuntimeSubagentSummary[] | undefined) {
  const subagents = [] as RuntimeSubagentSummary[];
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
  const work = liveSubagentsFor(subagentsByRuntimeId, runtimeId, status !== "offline");
  const { subagents, backgroundTasks } = splitBackgroundWork(work);
  const presence = effectivePresenceWithBackgroundWork(status, work);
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

/**
 * Authoritative session ID expression for `core_shared_runtime_status_v1 r` joined with
 * `identities_directory_v1 d ON d.agent_id = r.agent_id` (used ONLY when the `identities`
 * plugin is active). Preserves distinct `runtime_id != session_id` when the core runtime
 * view leaves `r.session_id` NULL, and NEVER silently falls back to `r.runtime_id`.
 */
const EFFECTIVE_SESSION_ID_SQL = `COALESCE(
  r.session_id,
  CASE WHEN lower(COALESCE(r.status, 'stopped')) NOT IN ('stopped', 'offline')
       THEN d.active_session_id
       ELSE NULL END
)`;

/**
 * Core-only session ID expression for `core_shared_runtime_status_v1 r` when the optional
 * `identities` plugin is absent or disabled.
 */
const CORE_ONLY_SESSION_ID_SQL = `COALESCE(
  NULLIF(trim(COALESCE(r.session_id, '')), ''),
  NULLIF(trim(COALESCE(r.runtime_id, '')), '')
)`;

function isMissingTableOrViewError(err: unknown): boolean {
  const message = err instanceof Error ? err.message : String(err);
  return /no such table/i.test(message);
}

const runtimeAccountLoginNameColumnCache = new WeakMap<Client, boolean>();

/**
 * Detect whether `core_shared_runtime_status_v1` exposes `account_login_name` so a newer Gateway
 * can safely read an older daemon DB during mixed rollback without failing with `no such column`.
 */
export async function hasRuntimeAccountLoginNameColumn(db: Client): Promise<boolean> {
  const cached = runtimeAccountLoginNameColumnCache.get(db);
  if (cached !== undefined) return cached;
  try {
    const info = await db.execute("PRAGMA table_info(core_shared_runtime_status_v1)");
    const present = info.rows.some((row) => String(row.name ?? "") === "account_login_name");
    runtimeAccountLoginNameColumnCache.set(db, present);
    return present;
  } catch {
    return false;
  }
}

async function listProjectedRemoteAgentsSafe(db: Client): Promise<ProjectedRemoteAgentRow[]> {
  try {
    return await listProjectedRemoteAgents(db);
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    if (/no such table/i.test(message)) return [];
    throw err;
  }
}

async function findProjectedRemoteAgentSafe(
  db: Client,
  idOrName: string,
): Promise<ProjectedRemoteAgentRow | undefined> {
  try {
    return await findProjectedRemoteAgent(db, idOrName);
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    if (/no such table/i.test(message)) return undefined;
    throw err;
  }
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
  const useIdentitiesPlugin = await isIdentitiesPluginActive(db);
  const where = agentId
    ? (useIdentitiesPlugin ? "WHERE d.agent_id = ?" : "WHERE r.agent_id = ?")
    : useIdentitiesPlugin
      ? `WHERE ${EFFECTIVE_SESSION_ID_SQL} = ? OR r.runtime_id = ?`
      : `WHERE ${CORE_ONLY_SESSION_ID_SQL} = ? OR r.runtime_id = ?`;
  const result = useIdentitiesPlugin
    ? await db.execute({
      sql: `SELECT d.agent_id, d.name, d.tier, m.metadata_json,
                   r.runtime_id, ${EFFECTIVE_SESSION_ID_SQL} AS session_id,
                   r.harness, r.status, r.updated_at
            FROM identities_directory_v1 d
            LEFT JOIN identities_metadata_v1 m ON m.agent_id = d.agent_id
            LEFT JOIN core_shared_runtime_status_v1 r ON r.agent_id = d.agent_id
            ${where}
            ORDER BY CASE
              WHEN lower(COALESCE(r.status, 'stopped')) IN ('online', 'busy', 'active') THEN 0
              WHEN lower(COALESCE(r.status, 'stopped')) IN ('needs_setup', 'not_responding', 'quota_exhausted') THEN 1
              ELSE 2
            END ASC,
              r.updated_at DESC
            LIMIT 1`,
      args: agentId ? [agentId] : [sessionId!, sessionId!],
    })
    : await (async () => {
      const args = agentId ? [agentId] : [sessionId!, sessionId!];
      const orderSql = `ORDER BY CASE
              WHEN lower(COALESCE(r.status, 'stopped')) IN ('online', 'busy', 'active') THEN 0
              WHEN lower(COALESCE(r.status, 'stopped')) IN ('needs_setup', 'not_responding', 'quota_exhausted') THEN 1
              ELSE 2
            END ASC,
              r.updated_at DESC
            LIMIT 1`;
      try {
        return await db.execute({
          sql: `SELECT r.agent_id,
                       COALESCE(NULLIF(trim(COALESCE(s.name, '')), ''), r.agent_id) AS name,
                       'agent' AS tier,
                       NULL AS metadata_json,
                       r.runtime_id, ${CORE_ONLY_SESSION_ID_SQL} AS session_id,
                       r.harness, r.status, r.updated_at
                FROM core_shared_runtime_status_v1 r
                LEFT JOIN core_shared_sessions_v1 s ON s.session_id = r.runtime_id
                ${where}
                ${orderSql}`,
          args,
        });
      } catch (err) {
        if (!isMissingTableOrViewError(err)) throw err;
        return await db.execute({
          sql: `SELECT r.agent_id,
                       r.agent_id AS name,
                       'agent' AS tier,
                       NULL AS metadata_json,
                       r.runtime_id, ${CORE_ONLY_SESSION_ID_SQL} AS session_id,
                       r.harness, r.status, r.updated_at
                FROM core_shared_runtime_status_v1 r
                ${where}
                ${orderSql}`,
          args,
        });
      }
    })();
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
  const remoteAgents = await listProjectedRemoteAgentsSafe(db);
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

/** Project the roster from authoritative shared views and projected remote peers. */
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
  const useIdentitiesPlugin = await isIdentitiesPluginActive(db);
  const result = useIdentitiesPlugin
    ? await db.execute(`
      SELECT d.agent_id, d.name, d.tier, m.metadata_json,
             r.runtime_id, ${EFFECTIVE_SESSION_ID_SQL} AS session_id,
             r.harness, r.status, r.updated_at
      FROM identities_directory_v1 d
      LEFT JOIN identities_metadata_v1 m ON m.agent_id = d.agent_id
      LEFT JOIN core_shared_runtime_status_v1 r ON r.agent_id = d.agent_id
      ORDER BY d.name ASC,
        CASE
          WHEN lower(COALESCE(r.status, 'stopped')) IN ('online', 'busy', 'active') THEN 0
          WHEN lower(COALESCE(r.status, 'stopped')) IN ('needs_setup', 'not_responding', 'quota_exhausted') THEN 1
          ELSE 2
        END ASC,
        r.updated_at DESC
    `)
    : await (async () => {
      try {
        return await db.execute(`
          SELECT r.agent_id,
                 COALESCE(NULLIF(trim(COALESCE(s.name, '')), ''), r.agent_id) AS name,
                 'agent' AS tier,
                 NULL AS metadata_json,
                 r.runtime_id, ${CORE_ONLY_SESSION_ID_SQL} AS session_id,
                 r.harness, r.status, r.updated_at
          FROM core_shared_runtime_status_v1 r
          LEFT JOIN core_shared_sessions_v1 s ON s.session_id = r.runtime_id
          ORDER BY name ASC,
            CASE
              WHEN lower(COALESCE(r.status, 'stopped')) IN ('online', 'busy', 'active') THEN 0
              WHEN lower(COALESCE(r.status, 'stopped')) IN ('needs_setup', 'not_responding', 'quota_exhausted') THEN 1
              ELSE 2
            END ASC,
            r.updated_at DESC
        `);
      } catch (err) {
        if (!isMissingTableOrViewError(err)) throw err;
        return await db.execute(`
          SELECT r.agent_id,
                 r.agent_id AS name,
                 'agent' AS tier,
                 NULL AS metadata_json,
                 r.runtime_id, ${CORE_ONLY_SESSION_ID_SQL} AS session_id,
                 r.harness, r.status, r.updated_at
          FROM core_shared_runtime_status_v1 r
          ORDER BY r.agent_id ASC,
            CASE
              WHEN lower(COALESCE(r.status, 'stopped')) IN ('online', 'busy', 'active') THEN 0
              WHEN lower(COALESCE(r.status, 'stopped')) IN ('needs_setup', 'not_responding', 'quota_exhausted') THEN 1
              ELSE 2
            END ASC,
            r.updated_at DESC
        `);
      }
    })();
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
    const remoteAgents = await listProjectedRemoteAgentsSafe(db);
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

/** Look up the node's durable human owner identity (`h_*`) from authoritative identity views.
 *
 * Strictly scoped to active human identities (`h_*`): agents and system programs (`a_*`) never
 * qualify regardless of tier. Prefers an explicit `metadata.role === "owner"` row when present,
 * and recognizes the active local-operator human row (`h_*`, `tier === "admin"`, no explicit
 * non-owner `metadata.role`) seeded into `identities_directory_v1` on clean and upgraded homes
 * where `identities_metadata_v1` has no custom role entry.
 */
export interface AuthoritativeOwnerCandidate {
  [key: string]: unknown;
  agent_id?: unknown;
  name?: unknown;
  tier?: unknown;
  status?: unknown;
  metadata_json?: unknown;
}

/**
 * Select the single authoritative durable human owner row (`h_*`) from directory rows joined
 * with `identities_metadata_v1`. Ignores disabled/revoked rows and non-owner humans; prefers
 * explicit `metadata.role === "owner"`, then an active `tier === "admin"` human without an
 * explicit non-owner role.
 */
export function selectAuthoritativeOwnerRow<T extends AuthoritativeOwnerCandidate>(
  rows: readonly T[],
): T | undefined {
  let fallbackAdminHuman: T | undefined;
  for (const row of rows) {
    const agentId = optionalString(row.agent_id);
    if (!agentId || !agentId.startsWith("h_")) continue;
    const status = (optionalString(row.status) ?? "active").toLowerCase();
    if (status === "disabled" || status === "revoked") continue;
    const metadata = parseObject(row.metadata_json);
    const explicitRole = optionalString(metadata.role)?.toLowerCase();
    const tier = optionalString(row.tier)?.toLowerCase();
    if (explicitRole === "owner") {
      return row;
    }
    if (explicitRole === undefined && tier === "admin" && !fallbackAdminHuman) {
      fallbackAdminHuman = row;
    }
  }
  return fallbackAdminHuman;
}

export async function canonicalOwnerIdentity(db: Client): Promise<CanonicalIdentity | undefined> {
  let result: { rows: Row[] };
  try {
    result = await db.execute(`
      SELECT d.agent_id, d.name, d.tier, d.status, m.metadata_json
      FROM identities_directory_v1 d
      LEFT JOIN identities_metadata_v1 m ON m.agent_id = d.agent_id
      WHERE d.agent_id LIKE 'h_%'
      ORDER BY d.updated_at DESC, d.agent_id ASC
    `);
  } catch (err) {
    if (isMissingTableOrViewError(err)) return undefined;
    const msg = err instanceof Error ? err.message : String(err);
    if (!/no such column:\s*(?:[a-z_][a-z0-9_]*\.)?status\b/i.test(msg)) throw err;
    result = await db.execute(`
      SELECT d.agent_id, d.name, d.tier, m.metadata_json
      FROM identities_directory_v1 d
      LEFT JOIN identities_metadata_v1 m ON m.agent_id = d.agent_id
      WHERE d.agent_id LIKE 'h_%'
      ORDER BY d.updated_at DESC, d.agent_id ASC
    `);
  }
  const selected = selectAuthoritativeOwnerRow(result.rows);
  return selected ? canonicalIdentityFromRow(selected) : undefined;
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
  const useIdentitiesPlugin = await isIdentitiesPluginActive(db);
  const { rows } = useIdentitiesPlugin
    ? await db.execute({
      sql: `SELECT r.mode, r.harness
            FROM core_shared_runtime_status_v1 r
            LEFT JOIN identities_directory_v1 d ON d.agent_id = r.agent_id
            WHERE r.agent_id = ? AND ${EFFECTIVE_SESSION_ID_SQL} = ?
            LIMIT 2`,
      args: [agentId, sessionId],
    })
    : await db.execute({
      sql: `SELECT r.mode, r.harness
            FROM core_shared_runtime_status_v1 r
            WHERE r.agent_id = ? AND ${CORE_ONLY_SESSION_ID_SQL} = ?
            LIMIT 2`,
      args: [agentId, sessionId],
    });
  if (rows.length !== 1) return false;
  const { mode, harness } = rows[0]!;
  return mode === "headless" || (mode === "headed" && typeof harness === "string" && harness.length > 0 &&
    harness !== "codex" && harness !== "claude");
}

export interface LocalMessagesPageParams {
  messageId?: string;
  kind?: "dm" | "topic" | "thread" | "notification";
  topic?: string;
  threadId?: string;
  project?: string;
  participant?: string;
  peer?: string;
  visibilityParticipant?: string;
  excludeDms?: boolean;
  search?: string;
  since?: number;
  beforeCreatedAt?: number;
  beforeMessageId?: string;
  afterCreatedAt?: number;
  afterMessageId?: string;
  ascending?: boolean;
  limit?: number;
}

export interface LocalMessageIpcRow {
  messageId: string;
  kind: string;
  fromName: string | null;
  fromAgentId: string | null;
  toName: string | null;
  toAgentId: string | null;
  threadId: string | null;
  topic: string | null;
  summary: string | null;
  body: string;
  provenanceJson: string;
  createdAt: number;
  metadataJson: string;
  mentionJson: string;
  project: string | null;
}

export type LocalMessagesPageReader = (
  params: LocalMessagesPageParams,
) => Promise<LocalMessageIpcRow[]>;

const localMessagesReaders = new WeakMap<object, LocalMessagesPageReader>();

function unwrapReadClient(db: Client): object {
  const sym = Symbol.for("nexus.gateway.projectionRawClient");
  let current: unknown = db;
  const seen = new Set<unknown>();
  while (current && typeof current === "object" && sym in current && !seen.has(current)) {
    seen.add(current);
    const inner = (current as Record<symbol, unknown>)[sym];
    if (!inner || typeof inner !== "object") break;
    current = inner;
  }
  return current as object;
}

/** Bind an explicit `local.messages.page` reader for a store client (test seam for DM/topic reads). */
export function bindLocalMessagesPageReader(db: Client, reader: LocalMessagesPageReader): void {
  localMessagesReaders.set(unwrapReadClient(db), reader);
}

export interface ScanLocalMessagesPagesOptions {
  /** Page size per daemon IPC call (clamped 1..500). Default 500. */
  pageSize?: number;
  /** Maximum pages scanned so queries remain bounded. Default 200 (100,000 rows). */
  maxPages?: number;
  /** Stop scanning descending pages once rows fall strictly below this epoch-ms floor. */
  minCreatedAt?: number;
  /** Optional predicate applied per row; return false to skip row. */
  filter?: (row: LocalMessageIpcRow) => boolean;
  /** Stop scanning once at least this many matching rows have been collected. */
  targetMatches?: number;
  /** Swallow daemon IPC unavailability as empty result for optional fallback merges. */
  ignoreErrors?: boolean;
}

/**
 * Keyset-paginated descending scan over `local.messages.page` so filtering, recency,
 * search, and activity aggregation never drop older matches past the 500-row IPC page cap.
 */
export async function scanLocalMessagesPages(
  db: Client,
  baseParams: Omit<LocalMessagesPageParams, "ascending" | "limit">,
  options: ScanLocalMessagesPagesOptions = {},
): Promise<LocalMessageIpcRow[]> {
  const pageSize = Math.max(1, Math.min(500, Math.trunc(options.pageSize ?? 500)));
  const maxPages = Math.max(1, Math.trunc(options.maxPages ?? 200));
  const minCreatedAt = options.minCreatedAt;
  const targetMatches = options.targetMatches !== undefined
    ? Math.max(1, Math.trunc(options.targetMatches))
    : undefined;
  const seenIds = new Set<string>();
  const matches: LocalMessageIpcRow[] = [];
  let beforeCreatedAt = baseParams.beforeCreatedAt;
  let beforeMessageId = baseParams.beforeMessageId;

  for (let page = 0; page < maxPages; page += 1) {
    let batch: LocalMessageIpcRow[];
    try {
      batch = await queryLocalMessagesPage(db, {
        ...baseParams,
        ...(beforeCreatedAt !== undefined ? { beforeCreatedAt } : {}),
        ...(beforeMessageId ? { beforeMessageId } : {}),
        ascending: false,
        limit: pageSize,
      });
    } catch (err) {
      if (options.ignoreErrors) break;
      throw err;
    }
    if (batch.length === 0) break;

    let hitFloor = false;
    let oldest = batch[0]!;
    for (const row of batch) {
      const createdAt = Number(row.createdAt);
      if (
        createdAt < Number(oldest.createdAt)
        || (createdAt === Number(oldest.createdAt) && row.messageId < oldest.messageId)
      ) {
        oldest = row;
      }
      if (seenIds.has(row.messageId)) continue;
      seenIds.add(row.messageId);
      if (minCreatedAt !== undefined && createdAt < minCreatedAt) {
        hitFloor = true;
        continue;
      }
      if (!options.filter || options.filter(row)) {
        matches.push(row);
        if (targetMatches !== undefined && matches.length >= targetMatches) {
          return matches;
        }
      }
    }

    if (hitFloor || batch.length < pageSize) break;
    const nextCreatedAt = Number(oldest.createdAt);
    const nextMessageId = oldest.messageId;
    if (nextCreatedAt === beforeCreatedAt && nextMessageId === beforeMessageId) break;
    beforeCreatedAt = nextCreatedAt;
    beforeMessageId = nextMessageId;
  }

  return matches;
}

/** Query DM/topic messages via authoritative daemon IPC `local.messages.page` (or bound test seam). */
export async function queryLocalMessagesPage(
  db: Client,
  params: LocalMessagesPageParams,
): Promise<LocalMessageIpcRow[]> {
  const bound = localMessagesReaders.get(unwrapReadClient(db));
  if (bound) {
    return bound(params);
  }
  const raw = await callDaemonQuery<{ items?: LocalMessageIpcRow[] }>(
    "local.messages.page",
    params,
    GATEWAY_SERVICE_IPC_CALLER,
  );
  return Array.isArray(raw?.items) ? raw.items : [];
}

function localMessageToGatewayMessage(row: LocalMessageIpcRow): CanonicalGatewayMessage {
  return mapSharedMessageRow(localMessageToRow(row));
}

function localMessageToRow(row: LocalMessageIpcRow): Row {
  return {
    message_id: row.messageId,
    kind: row.kind,
    from_name: row.fromName,
    from_agent_id: row.fromAgentId,
    to_name: row.toName,
    to_agent_id: row.toAgentId,
    thread_id: row.threadId,
    topic: row.topic,
    summary: row.summary,
    body: row.body,
    provenance_json: row.provenanceJson,
    created_at: row.createdAt,
    metadata_json: row.metadataJson,
    mention_json: row.mentionJson,
    project: row.project,
  } as unknown as Row;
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
  const useIdentitiesPlugin = await isIdentitiesPluginActive(db);
  const { rows } = useIdentitiesPlugin
    ? await db.execute({
      sql: `SELECT r.model_report_revision, r.model_report_json
            FROM core_shared_runtime_status_v1 r
            JOIN identities_directory_v1 d ON d.agent_id = r.agent_id
            WHERE r.agent_id = ? AND r.runtime_id = ? AND COALESCE(${EFFECTIVE_SESSION_ID_SQL}, r.runtime_id) = ?`,
      args: [binding.agentId, binding.runtimeId, binding.sessionId],
    })
    : await db.execute({
      sql: `SELECT r.model_report_revision, r.model_report_json
            FROM core_shared_runtime_status_v1 r
            WHERE r.agent_id = ? AND r.runtime_id = ? AND ${CORE_ONLY_SESSION_ID_SQL} = ?`,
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

/** Project runtime fleet rows from authoritative core runtime and identity views. */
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
  const [useIdentitiesPlugin, hasLoginNameColumn] = await Promise.all([
    isIdentitiesPluginActive(db),
    hasRuntimeAccountLoginNameColumn(db),
  ]);
  const accountLoginNameSql = hasLoginNameColumn
    ? "r.account_login_name"
    : "NULL AS account_login_name";
  const result = useIdentitiesPlugin
    ? await db.execute(`
      SELECT r.runtime_id,
             ${EFFECTIVE_SESSION_ID_SQL} AS session_id,
             r.agent_id, r.harness, r.mode, r.backend, r.status,
             r.started_at, r.updated_at, r.account_ref, r.account_login_handle,
             ${accountLoginNameSql},
             r.model_report_revision, r.model_report_json,
             r.supervision_revision, r.supervision_report_json,
             d.name, m.metadata_json, s.cwd
      FROM core_shared_runtime_status_v1 r
      LEFT JOIN identities_directory_v1 d ON d.agent_id = r.agent_id
      LEFT JOIN identities_metadata_v1 m ON m.agent_id = r.agent_id
      LEFT JOIN core_shared_sessions_v1 s ON s.session_id = r.runtime_id
      ORDER BY CASE
        WHEN lower(COALESCE(r.status, 'stopped')) NOT IN ('stopped', 'offline') THEN 0
        WHEN COALESCE(r.supervision_revision, 0) > 0 THEN 1
        ELSE 2 END ASC,
        r.updated_at DESC
    `)
    : await db.execute(`
      SELECT r.runtime_id,
             ${CORE_ONLY_SESSION_ID_SQL} AS session_id,
             r.agent_id, r.harness, r.mode, r.backend, r.status,
             r.started_at, r.updated_at, r.account_ref, r.account_login_handle,
             ${accountLoginNameSql},
             r.model_report_revision, r.model_report_json,
             r.supervision_revision, r.supervision_report_json,
             COALESCE(NULLIF(trim(COALESCE(s.name, '')), ''), r.agent_id) AS name,
             NULL AS metadata_json, s.cwd
      FROM core_shared_runtime_status_v1 r
      LEFT JOIN core_shared_sessions_v1 s ON s.session_id = r.runtime_id
      ORDER BY CASE
        WHEN lower(COALESCE(r.status, 'stopped')) NOT IN ('stopped', 'offline') THEN 0
        WHEN COALESCE(r.supervision_revision, 0) > 0 THEN 1
        ELSE 2 END ASC,
        r.updated_at DESC
    `);
  return result.rows.flatMap((row): CanonicalRuntimeRow[] => {
    const metadata = parseObject(row.metadata_json);
    if (options.project && identityProject(metadata) !== options.project) return [];
    const normalizedStatus = String(row.status ?? "stopped").toLowerCase();
    const active = normalizedStatus !== "stopped" && normalizedStatus !== "offline";
    if (options.includeStopped !== true && !active) return [];
    const updatedAt = Number(row.updated_at ?? 0);
    const rawStartedAt = optionalNumber(row.started_at);
    const startedAt =
      rawStartedAt !== undefined && Number.isFinite(rawStartedAt) && rawStartedAt > 0
        ? rawStartedAt
        : 0;
    const runtimeId = String(row.runtime_id);
    const work = liveSubagentsFor(options.subagentsByRuntimeId, runtimeId, active);
    const { subagents, backgroundTasks } = splitBackgroundWork(work);
    const presence = effectivePresenceWithBackgroundWork(canonicalPresence(row.status), work);
    const accountLoginHandle = active && normalizedStatus !== "stale"
      ? optionalString(row.account_login_handle)
      : undefined;
    const accountLoginName = active && normalizedStatus !== "stale"
      ? (optionalString(row.account_login_name) ?? accountLoginHandle)
      : undefined;
    return [{
      runtimeId,
      agentId: String(row.agent_id),
      modelReport: readStoredModelReport(row.model_report_revision, row.model_report_json),
      supervisionReport: readStoredSupervisionReport(row.supervision_revision, row.supervision_report_json),
      ...(subagents ? { subagents } : {}),
      ...(backgroundTasks !== undefined ? { backgroundTasks } : {}),
      ...(accountLoginHandle ? { accountLoginHandle } : {}),
      ...(accountLoginName ? { accountLoginName } : {}),
      name: optionalString(row.name),
      harness: String(row.harness ?? ""),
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
      : (await listProjectedRemoteAgentsSafe(db)).flatMap((remote) => {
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
  const remote = await findProjectedRemoteAgentSafe(db, id);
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
    const rawProxyEnabled = settings.proxyEnabled ?? settings.proxy_enabled;
    const proxyEnabled = typeof rawProxyEnabled === "boolean" ? rawProxyEnabled : undefined;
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
        ...(proxyEnabled !== undefined ? { proxyEnabled } : {}),
        activeRuntime,
      },
      runtimes,
    };
  }
  const remote = await findProjectedRemoteAgentSafe(db, id);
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
  const result = await db.execute(`
    SELECT d.agent_id, m.metadata_json, d.updated_at
    FROM identities_directory_v1 d
    LEFT JOIN identities_metadata_v1 m ON m.agent_id = d.agent_id
    ORDER BY d.updated_at ASC
  `);
  const projects = new Map<string, ProjectRow>();
  for (const row of result.rows) {
    const metadata = parseObject(row.metadata_json);
    const name = identityProject(metadata);
    if (!projects.has(name)) {
      const numericUpdated = Number(row.updated_at);
      const parsedUpdated = Number.isFinite(numericUpdated)
        ? numericUpdated
        : Date.parse(String(row.updated_at ?? "")) || 0;
      projects.set(name, {
        projectId: name,
        name,
        createdBy: optionalString(metadata.owner) ?? String(row.agent_id),
        rootPath: optionalString(metadata.rootPath),
        createdAt: parsedUpdated,
      });
    }
  }
  return [...projects.values()].sort((a, b) => a.name.localeCompare(b.name));
}

export async function canonicalRoutingRules(db: Client): Promise<RouteRuleRow[]> {
  const result = await db.execute(`
    SELECT s.topic, s.group_name, d.name, s.agent_id
    FROM core_shared_topic_subscriptions_v1 s
    LEFT JOIN identities_directory_v1 d ON d.agent_id = s.agent_id
    ORDER BY s.topic ASC, COALESCE(d.name, s.group_name, s.agent_id) ASC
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
                   d.name,
                   tm.session_name,
                   CASE
                     WHEN tm.agent_id LIKE 'legacy-name:%'
                     THEN substr(tm.agent_id, 13)
                   END
                 ) AS member_name
          FROM core_shared_threads_v1 t
          LEFT JOIN core_shared_thread_members_v1 tm ON tm.thread_id = t.thread_id AND tm.left_at IS NULL
          LEFT JOIN identities_directory_v1 d ON d.agent_id = tm.agent_id
          WHERE t.name = ? AND t.archived_at IS NULL
          ORDER BY tm.joined_at ASC, d.name ASC`,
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
          FROM core_shared_thread_messages_v1 m
          JOIN core_shared_threads_v1 t ON t.thread_id = m.thread_id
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

/** Read metadata from authoritative declared shared views. */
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
      sql: "SELECT metadata_json, revision FROM identities_metadata_v1 WHERE agent_id = ? LIMIT 1",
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
    case "message": {
      result = await db.execute({
        sql: "SELECT provenance_json AS metadata_json FROM core_shared_thread_messages_v1 WHERE message_id = ? LIMIT 1",
        args: [id],
      });
      if (result.rows.length === 0) {
        const local = await queryLocalMessagesPage(db, { messageId: id, limit: 1 }).catch(() => []);
        if (local[0]) {
          result = { rows: [{ metadata_json: local[0].provenanceJson }] };
        }
      }
      break;
    }
    case "session": {
      const useIdentitiesPlugin = await isIdentitiesPluginActive(db);
      result = useIdentitiesPlugin
        ? await db.execute({
          sql: `SELECT '{}' AS metadata_json
                FROM core_shared_runtime_status_v1 r
                LEFT JOIN identities_directory_v1 d ON d.agent_id = r.agent_id
                WHERE ${EFFECTIVE_SESSION_ID_SQL} = ? OR r.runtime_id = ?
                LIMIT 1`,
          args: [id, id],
        })
        : await db.execute({
          sql: `SELECT '{}' AS metadata_json
                FROM core_shared_runtime_status_v1 r
                WHERE ${CORE_ONLY_SESSION_ID_SQL} = ? OR r.runtime_id = ?
                LIMIT 1`,
          args: [id, id],
        });
      break;
    }
    case "thread":
      result = await db.execute({
        sql: "SELECT '{}' AS metadata_json FROM core_shared_threads_v1 WHERE name = ? OR thread_id = ? LIMIT 1",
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
    sql: "SELECT agent_id FROM identities_directory_v1 WHERE agent_id = ? LIMIT 1",
    args: [id],
  });
  if (byIdentityId.rows[0]) {
    return { agentId: String(byIdentityId.rows[0].agent_id) };
  }
  const byMetadataId = await db.execute({
    sql: "SELECT agent_id, metadata_json, revision FROM identities_metadata_v1 WHERE agent_id = ? LIMIT 1",
    args: [id],
  });
  if (byMetadataId.rows[0]) {
    return {
      agentId: String(byMetadataId.rows[0].agent_id),
      row: byMetadataId.rows[0],
    };
  }
  const byName = await db.execute({
    sql: "SELECT agent_id FROM identities_directory_v1 WHERE name = ? ORDER BY agent_id LIMIT 2",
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
  const useIdentitiesPlugin = await isIdentitiesPluginActive(db);
  const result = useIdentitiesPlugin
    ? await db.execute({
      sql: `SELECT r.runtime_id
            FROM core_shared_runtime_status_v1 r
            LEFT JOIN identities_directory_v1 d ON d.agent_id = r.agent_id
            WHERE r.agent_id = ? AND ${EFFECTIVE_SESSION_ID_SQL} = ?
            ORDER BY CASE
              WHEN lower(COALESCE(r.status, '')) IN ('online', 'active', 'busy', 'idle') THEN 0
              WHEN lower(COALESCE(r.status, '')) IN ('stopped', 'offline') THEN 2
              ELSE 1
            END ASC,
            r.updated_at DESC
            LIMIT 1`,
      args: [agentId, sessionId],
    })
    : await db.execute({
      sql: `SELECT r.runtime_id
            FROM core_shared_runtime_status_v1 r
            WHERE r.agent_id = ? AND ${CORE_ONLY_SESSION_ID_SQL} = ?
            ORDER BY CASE
              WHEN lower(COALESCE(r.status, '')) IN ('online', 'active', 'busy', 'idle') THEN 0
              WHEN lower(COALESCE(r.status, '')) IN ('stopped', 'offline') THEN 2
              ELSE 1
            END ASC,
            r.updated_at DESC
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
  const useIdentitiesPlugin = await isIdentitiesPluginActive(db);
  const result = useIdentitiesPlugin
    ? await db.execute({
      sql: `SELECT DISTINCT r.agent_id
            FROM core_shared_runtime_status_v1 r
            LEFT JOIN identities_directory_v1 d ON d.agent_id = r.agent_id
            WHERE ${EFFECTIVE_SESSION_ID_SQL} = ?
            LIMIT 2`,
      args: [sessionId],
    })
    : await db.execute({
      sql: `SELECT DISTINCT r.agent_id
            FROM core_shared_runtime_status_v1 r
            WHERE ${CORE_ONLY_SESSION_ID_SQL} = ?
            LIMIT 2`,
      args: [sessionId],
    });
  if (result.rows.length !== 1) throw new Error("outbound_gate_binding_unavailable");
  const agentId = result.rows[0]?.agent_id;
  if (typeof agentId !== "string" || !/^[A-Za-z0-9._:-]{1,128}$/.test(agentId)) {
    throw new Error("outbound_gate_binding_unavailable");
  }
  return { agentId, sessionId };
}

/** Resolve a display name to the newest live runtime using authoritative shared views. */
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
  const useIdentitiesPlugin = await isIdentitiesPluginActive(db);
  let identity: CanonicalIdentity | undefined;
  let sessionId: string | undefined;
  let runtimeId: string | undefined;
  const statusRank = `CASE
              WHEN lower(COALESCE(r.status, '')) IN ('online', 'active', 'busy', 'idle') THEN 0
              WHEN lower(COALESCE(r.status, '')) IN ('stopped', 'offline') THEN 2
              ELSE 1
            END ASC`;
  if (exactSessionId) {
    if (useIdentitiesPlugin) {
      const runtimeColumns = `SELECT d.agent_id, d.name, d.tier, m.metadata_json,
                     ${EFFECTIVE_SESSION_ID_SQL} AS session_id, r.runtime_id
              FROM core_shared_runtime_status_v1 r
              JOIN identities_directory_v1 d ON d.agent_id = r.agent_id
              LEFT JOIN identities_metadata_v1 m ON m.agent_id = d.agent_id`;
      const runtimeOrder = `ORDER BY ${statusRank},
              r.updated_at DESC
              LIMIT 1`;
      let result = await db.execute({
        sql: `${runtimeColumns}
              WHERE COALESCE(${EFFECTIVE_SESSION_ID_SQL}, r.runtime_id) = ?${exactAgentId ? " AND r.agent_id = ?" : ""}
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
      const coreOrder = `ORDER BY ${statusRank},
              r.updated_at DESC
              LIMIT 1`;
      const queryCore = async (whereSql: string, args: string[]) => {
        try {
          return await db.execute({
            sql: `SELECT r.agent_id,
                         COALESCE(NULLIF(trim(COALESCE(s.name, '')), ''), r.agent_id) AS name,
                         'agent' AS tier,
                         NULL AS metadata_json,
                         ${CORE_ONLY_SESSION_ID_SQL} AS session_id,
                         r.runtime_id
                  FROM core_shared_runtime_status_v1 r
                  LEFT JOIN core_shared_sessions_v1 s ON s.session_id = r.runtime_id
                  ${whereSql}
                  ${coreOrder}`,
            args,
          });
        } catch (err) {
          if (!isMissingTableOrViewError(err)) throw err;
          return await db.execute({
            sql: `SELECT r.agent_id,
                         r.agent_id AS name,
                         'agent' AS tier,
                         NULL AS metadata_json,
                         ${CORE_ONLY_SESSION_ID_SQL} AS session_id,
                         r.runtime_id
                  FROM core_shared_runtime_status_v1 r
                  ${whereSql}
                  ${coreOrder}`,
            args,
          });
        }
      };
      let result = await queryCore(
        `WHERE ${CORE_ONLY_SESSION_ID_SQL} = ?${exactAgentId ? " AND r.agent_id = ?" : ""}`,
        exactAgentId ? [exactSessionId, exactAgentId] : [exactSessionId],
      );
      if (!result.rows[0] && !strict) {
        result = await queryCore(
          `WHERE r.runtime_id = ?${exactAgentId ? " AND r.agent_id = ?" : ""}`,
          exactAgentId ? [exactSessionId, exactAgentId] : [exactSessionId],
        );
      }
      const row = result.rows[0];
      if (!row) return undefined;
      identity = canonicalIdentityFromRow(row);
      if (exactAgentId && identity.agentId !== exactAgentId) return undefined;
      sessionId = optionalString(row.session_id) ?? optionalString(row.runtime_id);
      runtimeId = optionalString(row.runtime_id);
    }
  } else {
    identity = exactAgentId
      ? await canonicalIdentityByAgentId(db, exactAgentId)
      : await canonicalIdentity(db, displayLookup!);
    if (!identity) return undefined;
    const runtime = useIdentitiesPlugin
      ? await db.execute({
        sql: `SELECT ${EFFECTIVE_SESSION_ID_SQL} AS session_id, r.runtime_id
              FROM core_shared_runtime_status_v1 r
              LEFT JOIN identities_directory_v1 d ON d.agent_id = r.agent_id
              WHERE r.agent_id = ?
              ORDER BY ${statusRank},
              r.updated_at DESC
              LIMIT 1`,
        args: [identity.agentId],
      })
      : await db.execute({
        sql: `SELECT ${CORE_ONLY_SESSION_ID_SQL} AS session_id, r.runtime_id
              FROM core_shared_runtime_status_v1 r
              WHERE r.agent_id = ?
              ORDER BY ${statusRank},
              r.updated_at DESC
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
             d.name,
             tm.session_name,
             CASE
               WHEN tm.agent_id LIKE 'legacy-name:%'
               THEN substr(tm.agent_id, 13)
             END
           ) AS member_name,
           (SELECT MAX(created_at) FROM core_shared_thread_messages_v1 m WHERE m.thread_id = t.thread_id) AS last_at
    FROM core_shared_threads_v1 t
    LEFT JOIN core_shared_thread_members_v1 tm ON tm.thread_id = t.thread_id AND tm.left_at IS NULL
    LEFT JOIN identities_directory_v1 d ON d.agent_id = tm.agent_id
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
    sql: "SELECT thread_id FROM core_shared_threads_v1 WHERE name = ? LIMIT 1",
    args: [name],
  });
  const threadId = thread.rows[0]?.thread_id;
  const target = threadId === undefined || threadId === null
    ? { threadName: name }
    : { threadId: String(threadId) };
  return mapHistory(
    await pageSharedMessages(db, target, options),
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
  const remote = await findProjectedRemoteAgentSafe(db, nameOrAgentId);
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
      await pageSharedMessages(
        db,
        {
          dmAgentId: identity.agentId,
          ...(identity.name ? { dmName: identity.name } : {}),
          callerName,
          ...(options.callerAgentId ? { callerAgentId: options.callerAgentId } : {}),
        },
        options,
      ),
      options.callerAgentId,
    );
  }
  const remote = await findProjectedRemoteAgentSafe(db, nameOrAgentId);
  const dmName = remote ? remote.qualifiedName : nameOrAgentId;
  const operatorFailureTarget = options.includeOperatorFailureNotices
    ? remote
      ? { agentId: remote.agentId }
      : { agentId: nameOrAgentId, qualifiedName: dmName }
    : undefined;
  const target: CanonicalMessageTarget = {
    dmName,
    callerName,
    ...(options.callerAgentId ? { callerAgentId: options.callerAgentId } : {}),
    ...(operatorFailureTarget ? { operatorFailureTarget } : {}),
  };
  if (remote || dmName.includes("@")) {
    return mapHistory(
      await pageCanonicalMessages(db, target, options),
      options.callerAgentId,
    );
  }
  return mapHistory(
    await pageSharedMessages(db, target, options),
    options.callerAgentId,
  );
}

function matchesDmConversationRow(
  row: LocalMessageIpcRow,
  callerName: string | undefined,
  callerAgentId: string | undefined,
  targetName: string,
  targetId: string | undefined,
): boolean {
  if (row.kind !== "dm") return false;
  const fromId = optionalString(row.fromAgentId);
  const toId = optionalString(row.toAgentId);
  const fromName = optionalString(row.fromName);
  const toName = optionalString(row.toName);
  const matchesCaller = (aid: string | undefined, nm: string | undefined): boolean => {
    if (callerAgentId) {
      return aid === callerAgentId || (aid === undefined && callerName !== undefined && nm === callerName);
    }
    return callerName !== undefined && nm === callerName;
  };
  const matchesTarget = (aid: string | undefined, nm: string | undefined): boolean => {
    if (targetId) {
      return aid === targetId || (aid === undefined && nm === targetName);
    }
    return nm === targetName;
  };
  return (
    (matchesTarget(toId, toName) && matchesCaller(fromId, fromName))
    || (matchesTarget(fromId, fromName) && matchesCaller(toId, toName))
  );
}

function isDmTarget(
  target: CanonicalMessageTarget,
): target is Extract<CanonicalMessageTarget, { dmName: string } | { dmAgentId: string }> {
  return "dmName" in target || "dmAgentId" in target;
}

function matchesDmTargetMessage(
  msg: CanonicalGatewayMessage,
  target: Extract<CanonicalMessageTarget, { dmName: string } | { dmAgentId: string }>,
): boolean {
  if (msg.kind !== "dm") return false;
  if ("operatorFailureTarget" in target && target.operatorFailureTarget && msg.fromName === "peer.delivery.failure") {
    return matchesOperatorFailureNotice(msg, target);
  }
  const callerMatches = (aid: string | undefined, nm: string | undefined): boolean => {
    if (target.callerAgentId) {
      return aid === target.callerAgentId || (aid === undefined && nm === target.callerName);
    }
    return nm === target.callerName;
  };
  const dmAgentId = "dmAgentId" in target ? target.dmAgentId : undefined;
  const dmName = "dmName" in target ? target.dmName : undefined;
  const dmMatches = (aid: string | undefined, nm: string | undefined): boolean => {
    if (dmAgentId) {
      return aid === dmAgentId || (aid === undefined && dmName !== undefined && nm === dmName);
    }
    return dmName !== undefined && nm === dmName;
  };
  return (
    (dmMatches(msg.toAgentId, msg.toName) && callerMatches(msg.fromAgentId, msg.fromName))
    || (dmMatches(msg.fromAgentId, msg.fromName) && callerMatches(msg.toAgentId, msg.toName))
  );
}

/** Timestamp and stable tie-breaker only. No transcript hydration or receipt. */
export async function canonicalDmRecency(db: Client, name: string, id?: string) {
  const queries: Array<Promise<LocalMessageIpcRow[]>> = [];
  if (id) {
    queries.push(scanLocalMessagesPages(db, { kind: "dm", participant: id }));
  }
  if (name && name !== id) {
    queries.push(scanLocalMessagesPages(db, { kind: "dm", participant: name }));
  }
  const batches = await Promise.all(queries);
  const byMessageId = new Map<string, LocalMessageIpcRow>();
  for (const batch of batches) {
    for (const row of batch) {
      if (row.kind !== "dm") continue;
      byMessageId.set(row.messageId, row);
    }
  }

  type Exchange = {
    peerId: string | null;
    peerName: string | null;
    createdAt: number;
    messageId: string;
    outgoing: boolean;
  };
  const bestByPeer = new Map<string, Exchange>();
  const matchesSelf = (agentId: string | null, displayName: string | null): boolean => {
    if (id && agentId === id) return true;
    if (displayName === name && (!id || agentId === null)) return true;
    return false;
  };
  for (const row of byMessageId.values()) {
    const fromId = optionalString(row.fromAgentId) ?? null;
    const toId = optionalString(row.toAgentId) ?? null;
    const fromName = optionalString(row.fromName) ?? null;
    const toName = optionalString(row.toName) ?? null;
    const exchanges: Exchange[] = [];
    if (matchesSelf(fromId, fromName)) {
      exchanges.push({
        peerId: toId,
        peerName: toName,
        createdAt: Number(row.createdAt),
        messageId: String(row.messageId),
        outgoing: true,
      });
    }
    if (matchesSelf(toId, toName)) {
      exchanges.push({
        peerId: fromId,
        peerName: fromName,
        createdAt: Number(row.createdAt),
        messageId: String(row.messageId),
        outgoing: false,
      });
    }
    for (const ex of exchanges) {
      const peerKey = ex.peerId ? `id:${ex.peerId}` : `name:${ex.peerName ?? ""}`;
      const existing = bestByPeer.get(peerKey);
      if (
        !existing
        || ex.createdAt > existing.createdAt
        || (ex.createdAt === existing.createdAt && ex.messageId > existing.messageId)
      ) {
        bestByPeer.set(peerKey, ex);
      }
    }
  }

  const peerIds = [...new Set([...bestByPeer.values()].map((ex) => ex.peerId).filter((v): v is string => Boolean(v)))];
  const nameByAgentId = new Map<string, string>();
  if (peerIds.length > 0) {
    const placeholders = peerIds.map(() => "?").join(", ");
    const idRows = await db.execute({
      sql: `SELECT agent_id, name FROM identities_directory_v1 WHERE agent_id IN (${placeholders})`,
      args: peerIds,
    });
    for (const row of idRows.rows) {
      const aid = optionalString(row.agent_id);
      const nm = optionalString(row.name);
      if (aid && nm) nameByAgentId.set(aid, nm);
    }
  }

  const peers = [...bestByPeer.values()]
    .map((ex) => {
      const resolvedName = (ex.peerId ? nameByAgentId.get(ex.peerId) : undefined) ?? ex.peerName ?? "";
      return {
        name: resolvedName,
        agentId: ex.peerId,
        when: ex.createdAt,
        messageId: ex.messageId,
        fromMe: ex.outgoing,
      };
    })
    .filter((entry) => entry.name.length > 0)
    .sort((a, b) => (b.when - a.when) || (b.messageId < a.messageId ? -1 : b.messageId > a.messageId ? 1 : 0));
  return { peers };
}

function mapHistoryRow(row: {
  messageId: string;
  fromName?: string | null;
  fromAgentId?: string | null;
  createdAt: number;
  summary?: string | null;
  body: string;
  metadataJson?: string | null;
}): CanonicalHistoryRow {
  const metadata = parseObject(row.metadataJson);
  const autoReply = metadata.auto_reply === true || metadata.autoReply === true;
  const delivery = extractMessageDeliveryState(metadata);
  const publicMetadata = extractPublicMessageMetadata(metadata);
  return {
    messageId: String(row.messageId),
    from: optionalString(row.fromName) ?? optionalString(row.fromAgentId) ?? "unknown",
    when: Number(row.createdAt),
    summary: optionalString(row.summary),
    body: String(row.body),
    ...(autoReply ? { autoReply: true } : {}),
    ...(publicMetadata ? { metadata: publicMetadata } : {}),
    ...delivery,
    cursor: { createdAt: Number(row.createdAt), rowid: 0, opaque: "" },
  };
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

  const filterTimeBounds = (createdAt: number, messageId: string): boolean => {
    if (options.since !== undefined && createdAt < options.since) return false;
    if (options.until !== undefined && createdAt > options.until) return false;
    if (options.before !== undefined) {
      if (options.beforeId) {
        if (!(createdAt < options.before || (createdAt === options.before && messageId < options.beforeId))) {
          return false;
        }
      } else if (createdAt >= options.before) {
        return false;
      }
    }
    return true;
  };

  if (options.with) {
    if (!options.caller && !options.callerAgentId) return [];
    const targetIdentity = await canonicalIdentity(db, options.with);
    let targetId = targetIdentity?.agentId;
    const targetName = targetIdentity?.name ?? options.with;
    if (!targetId && options.with.trim().toLowerCase() === "operator") {
      targetId = (await canonicalOwnerIdentity(db))?.agentId;
    }
    const basePage: Omit<LocalMessagesPageParams, "ascending" | "limit"> = {
      kind: "dm",
      ...(options.since !== undefined ? { since: options.since } : {}),
      ...(options.before !== undefined ? { beforeCreatedAt: options.before } : {}),
      ...(options.before !== undefined && options.beforeId ? { beforeMessageId: options.beforeId } : {}),
    };
    const scanOpts: ScanLocalMessagesPagesOptions = {
      minCreatedAt: options.since,
      targetMatches: limit,
      filter: (row) =>
        matchesDmConversationRow(row, options.caller, options.callerAgentId, targetName, targetId)
        && filterTimeBounds(Number(row.createdAt), row.messageId),
    };
    const queries: Array<Promise<LocalMessageIpcRow[]>> = [];
    if (options.callerAgentId) {
      queries.push(scanLocalMessagesPages(db, { ...basePage, participant: options.callerAgentId, peer: targetId ?? options.with }, scanOpts));
    }
    if (options.caller && options.caller !== options.callerAgentId) {
      queries.push(scanLocalMessagesPages(db, { ...basePage, participant: options.caller, peer: targetName }, scanOpts));
    }
    if (queries.length === 0) {
      queries.push(scanLocalMessagesPages(db, { ...basePage, peer: targetId ?? options.with }, scanOpts));
    }
    const batches = await Promise.all(queries);
    const dedup = new Map<string, LocalMessageIpcRow>();
    for (const batch of batches) {
      for (const row of batch) {
        dedup.set(row.messageId, row);
      }
    }
    const sorted = [...dedup.values()]
      .sort((a, b) => (b.createdAt - a.createdAt) || (b.messageId < a.messageId ? -1 : b.messageId > a.messageId ? 1 : 0))
      .slice(0, limit)
      .reverse();
    return sorted.map(mapHistoryRow);
  }

  if (options.topic) {
    const items = await scanLocalMessagesPages(
      db,
      {
        kind: "topic",
        topic: options.topic,
        ...(options.since !== undefined ? { since: options.since } : {}),
        ...(options.before !== undefined ? { beforeCreatedAt: options.before } : {}),
        ...(options.before !== undefined && options.beforeId ? { beforeMessageId: options.beforeId } : {}),
      },
      {
        minCreatedAt: options.since,
        targetMatches: limit,
        filter: (row) =>
          row.kind === "topic"
          && row.topic === options.topic
          && filterTimeBounds(Number(row.createdAt), row.messageId),
      },
    );
    return items
      .sort((a, b) => (b.createdAt - a.createdAt) || (b.messageId < a.messageId ? -1 : b.messageId > a.messageId ? 1 : 0))
      .slice(0, limit)
      .reverse()
      .map(mapHistoryRow);
  }

  // Thread-scoped or unfiltered history reads durable threads from `core_shared_thread_messages_v1`.
  const filters: string[] = ["kind = 'thread'"];
  const args: Array<string | number> = [];
  if (options.thread) {
    filters.push("(to_name = ? OR thread_id = ?)");
    args.push(options.thread, options.thread);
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
          FROM core_shared_thread_messages_v1 WHERE ${filters.join(" AND ")}
          ORDER BY created_at DESC, message_id DESC LIMIT ?`,
    args: [...args, limit],
  });
  const combined = new Map<string, CanonicalHistoryRow>();
  for (const row of result.rows) {
    const mapped = mapHistoryRow({
      messageId: String(row.message_id),
      fromName: optionalString(row.from_name),
      fromAgentId: optionalString(row.from_agent_id),
      createdAt: Number(row.created_at),
      summary: optionalString(row.summary),
      body: String(row.body),
      metadataJson: optionalString(row.metadata_json),
    });
    combined.set(mapped.messageId, mapped);
  }

  // For unfiltered history, also merge visible DM/topic/notification rows from `local.messages.page`.
  if (!options.thread) {
    const vis = options.callerAgentId ?? options.caller;
    const extra = await scanLocalMessagesPages(
      db,
      {
        ...(vis ? { visibilityParticipant: vis } : { excludeDms: true }),
        ...(options.since !== undefined ? { since: options.since } : {}),
        ...(options.before !== undefined ? { beforeCreatedAt: options.before } : {}),
        ...(options.before !== undefined && options.beforeId ? { beforeMessageId: options.beforeId } : {}),
      },
      {
        minCreatedAt: options.since,
        targetMatches: limit,
        ignoreErrors: true,
        filter: (row) => {
          if (!filterTimeBounds(Number(row.createdAt), row.messageId)) return false;
          if (row.kind === "dm") {
            return (
              (Boolean(options.callerAgentId)
                && (row.fromAgentId === options.callerAgentId || row.toAgentId === options.callerAgentId))
              || (Boolean(options.caller)
                && ((row.fromAgentId == null && row.fromName === options.caller)
                  || (row.toAgentId == null && row.toName === options.caller)
                  || (!options.callerAgentId && (row.fromName === options.caller || row.toName === options.caller))))
            );
          }
          return true;
        },
      },
    );
    for (const row of extra) {
      if (!combined.has(row.messageId)) {
        combined.set(row.messageId, mapHistoryRow(row));
      }
    }
  }

  return [...combined.values()]
    .sort((a, b) => (b.when - a.when) || (b.messageId < a.messageId ? -1 : b.messageId > a.messageId ? 1 : 0))
    .slice(0, limit)
    .reverse();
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
  const limit = Math.max(1, Math.min(200, Math.trunc(options.limit)));
  const lowerQuery = options.query.toLowerCase();
  const matchesQuery = (summary: string | null | undefined, body: string): boolean =>
    `${summary ?? ""} ${body}`.toLowerCase().includes(lowerQuery);
  const toSearchRow = (row: {
    messageId: string;
    fromName?: string | null;
    fromAgentId?: string | null;
    createdAt: number;
    body: string;
  }): CanonicalSearchRow => ({
    messageId: String(row.messageId),
    from: optionalString(row.fromName) ?? optionalString(row.fromAgentId) ?? "unknown",
    when: Number(row.createdAt),
    snippet: row.body.length > 160 ? `${row.body.slice(0, 157)}...` : row.body,
    score: 1,
  });

  if (options.with) {
    if (!options.caller && !options.callerAgentId) return [];
    const targetIdentity = await canonicalIdentity(db, options.with);
    let targetId = targetIdentity?.agentId;
    const targetName = targetIdentity?.name ?? options.with;
    if (!targetId && options.with.trim().toLowerCase() === "operator") {
      targetId = (await canonicalOwnerIdentity(db))?.agentId;
    }
    const scanOpts: ScanLocalMessagesPagesOptions = {
      minCreatedAt: options.since,
      targetMatches: limit,
      filter: (row) =>
        matchesDmConversationRow(row, options.caller, options.callerAgentId, targetName, targetId)
        && (options.since === undefined || row.createdAt >= options.since)
        && matchesQuery(row.summary, row.body),
    };
    const queries: Array<Promise<LocalMessageIpcRow[]>> = [];
    if (options.callerAgentId) {
      queries.push(scanLocalMessagesPages(db, {
        kind: "dm",
        participant: options.callerAgentId,
        peer: targetId ?? options.with,
        search: options.query,
        ...(options.since !== undefined ? { since: options.since } : {}),
      }, scanOpts));
    }
    if (options.caller && options.caller !== options.callerAgentId) {
      queries.push(scanLocalMessagesPages(db, {
        kind: "dm",
        participant: options.caller,
        peer: targetName,
        search: options.query,
        ...(options.since !== undefined ? { since: options.since } : {}),
      }, scanOpts));
    }
    if (queries.length === 0) {
      queries.push(scanLocalMessagesPages(db, {
        kind: "dm",
        peer: targetId ?? options.with,
        search: options.query,
        ...(options.since !== undefined ? { since: options.since } : {}),
      }, scanOpts));
    }
    const dedup = new Map<string, LocalMessageIpcRow>();
    for (const batch of await Promise.all(queries)) {
      for (const row of batch) dedup.set(row.messageId, row);
    }
    return [...dedup.values()]
      .sort((a, b) => (b.createdAt - a.createdAt) || (b.messageId < a.messageId ? -1 : b.messageId > a.messageId ? 1 : 0))
      .slice(0, limit)
      .map(toSearchRow);
  }

  if (options.topic) {
    const items = await scanLocalMessagesPages(
      db,
      {
        kind: "topic",
        topic: options.topic,
        search: options.query,
        ...(options.since !== undefined ? { since: options.since } : {}),
      },
      {
        minCreatedAt: options.since,
        targetMatches: limit,
        filter: (row) =>
          row.kind === "topic"
          && row.topic === options.topic
          && (options.since === undefined || row.createdAt >= options.since)
          && matchesQuery(row.summary, row.body),
      },
    );
    return items
      .sort((a, b) => (b.createdAt - a.createdAt) || (b.messageId < a.messageId ? -1 : b.messageId > a.messageId ? 1 : 0))
      .slice(0, limit)
      .map(toSearchRow);
  }

  const escapedQuery = lowerQuery.replace(/[\\%_]/g, "\\$&");
  const filters = ["kind = 'thread'", "lower(COALESCE(summary, '') || ' ' || body) LIKE ? ESCAPE '\\'"];
  const args: Array<string | number> = [`%${escapedQuery}%`];
  if (options.thread) {
    filters.push("(to_name = ? OR thread_id = ?)");
    args.push(options.thread, options.thread);
  }
  if (options.since !== undefined) {
    filters.push("created_at >= ?");
    args.push(options.since);
  }
  const result = await db.execute({
    sql: `SELECT message_id, from_name, from_agent_id, created_at, body
          FROM core_shared_thread_messages_v1 WHERE ${filters.join(" AND ")}
          ORDER BY created_at DESC, message_id DESC LIMIT ?`,
    args: [...args, limit],
  });
  const combined = new Map<string, CanonicalSearchRow>();
  for (const row of result.rows) {
    const mapped = toSearchRow({
      messageId: String(row.message_id),
      fromName: optionalString(row.from_name),
      fromAgentId: optionalString(row.from_agent_id),
      createdAt: Number(row.created_at),
      body: String(row.body),
    });
    combined.set(mapped.messageId, mapped);
  }

  if (!options.thread) {
    const vis = options.callerAgentId ?? options.caller;
    const extra = await scanLocalMessagesPages(
      db,
      {
        ...(vis ? { visibilityParticipant: vis } : { excludeDms: true }),
        search: options.query,
        ...(options.since !== undefined ? { since: options.since } : {}),
      },
      {
        minCreatedAt: options.since,
        targetMatches: limit,
        ignoreErrors: true,
        filter: (row) => {
          if (options.since !== undefined && row.createdAt < options.since) return false;
          if (!matchesQuery(row.summary, row.body)) return false;
          if (row.kind === "dm") {
            return (
              (Boolean(options.callerAgentId)
                && (row.fromAgentId === options.callerAgentId || row.toAgentId === options.callerAgentId))
              || (Boolean(options.caller)
                && ((row.fromAgentId == null && row.fromName === options.caller)
                  || (row.toAgentId == null && row.toName === options.caller)
                  || (!options.callerAgentId && (row.fromName === options.caller || row.toName === options.caller))))
            );
          }
          return true;
        },
      },
    );
    for (const row of extra) {
      if (!combined.has(row.messageId)) {
        combined.set(row.messageId, toSearchRow(row));
      }
    }
  }

  return [...combined.values()]
    .sort((a, b) => (b.when - a.when) || (b.messageId < a.messageId ? -1 : b.messageId > a.messageId ? 1 : 0))
    .slice(0, limit);
}

export async function lookupLocalMessageRowById(
  db: Client,
  id: string,
): Promise<Row | undefined> {
  const local = await queryLocalMessagesPage(db, { messageId: id, limit: 1 }).catch(() => []);
  return local[0] ? localMessageToRow(local[0]) : undefined;
}

export async function canonicalMessageById(
  db: Client,
  id: string,
  caller?: string,
  callerAgentId?: string,
): Promise<(Message & MessageDeliveryState & { metadata?: PublicMessageMetadata }) | null> {
  const result = await db.execute({
    sql: "SELECT * FROM core_shared_thread_messages_v1 WHERE message_id = ? LIMIT 1",
    args: [id],
  });
  let row: Row | undefined = result.rows[0];
  if (!row) {
    const peerRes = await db.execute({
      sql: "SELECT * FROM gateway_peer_messages WHERE message_id = ? LIMIT 1",
      args: [id],
    });
    row = peerRes.rows[0];
  }
  if (!row) {
    row = await lookupLocalMessageRowById(db, id);
  }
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
    via: optionalString(raw.via),
    node: optionalString(raw.node),
    thread: typeof raw.thread === "string" ? raw.thread : undefined,
    topic: typeof raw.topic === "string" ? raw.topic : undefined,
    stamp: isStamp(raw.stamp) ? raw.stamp : undefined,
  };
  const delivery = extractMessageDeliveryState(metadata);
  const publicMetadata = extractPublicMessageMetadata(metadata);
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
    ...(publicMetadata?.relay ? { relay: publicMetadata.relay } : {}),
    ...(publicMetadata ? { metadata: publicMetadata } : {}),
    ...delivery,
  };
}

export async function canonicalTopics(db: Client): Promise<Array<{
  topic: string;
  subscribers: number;
}>> {
  const result = await db.execute(`
    SELECT t.topic, COUNT(s.agent_id) AS subscribers
    FROM core_shared_topics_v1 t
    LEFT JOIN core_shared_topic_subscriptions_v1 s ON s.topic = t.topic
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
  targetKind?: NotificationTargetKind;
  agentId?: string;
  agentName?: string;
  sessionId?: string;
  threadId?: string;
  node?: string;
  deliveryState?: NotificationDeliveryState;
  deliveryError?: string;
}>> {
  const limit = Math.max(1, Math.min(200, Math.trunc(options.limit)));
  const lookups = await loadNotificationLookups(db);
  const result = await db.execute({
    sql: `SELECT n.notification_id, n.message_id, n.source, n.target_json, n.summary, n.body, n.created_at
          FROM gateway_notifications n
          ${options.before === undefined ? "" : "WHERE n.created_at < ?"}
          ORDER BY n.created_at DESC, n.notification_id DESC LIMIT ?`,
    args: options.before === undefined ? [limit] : [options.before, limit],
  });
  const messageIds = result.rows
    .map((row) => optionalString(row.message_id))
    .filter((id): id is string => Boolean(id));
  const deliveryByMessage = await loadPrimaryDeliveryByMessageIds(db, messageIds);
  return result.rows
    .map((row) => {
      const msgId = optionalString(row.message_id);
      const outcome = msgId ? deliveryByMessage.get(msgId) : undefined;
      return mapNotification(row, lookups, outcome);
    })
    .reverse();
}

function resolveRowFromSelf(
  message: CanonicalGatewayMessage,
  callerAgentId?: string,
): boolean | undefined {
  const fromKind = optionalString(message.provenance.kind);
  if (fromKind === "notification" || fromKind === "system") return false;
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

function extractPublicMessageMetadata(
  metadata: Record<string, unknown> | undefined,
): PublicMessageMetadata | undefined {
  if (!metadata) return undefined;
  let relay: MessageRelayMetadata | undefined;
  if (metadata.relay && typeof metadata.relay === "object" && !Array.isArray(metadata.relay)) {
    const r = metadata.relay as Record<string, unknown>;
    const source = typeof r.source === "string" ? r.source.trim() : "";
    const thread = typeof r.thread === "string" ? r.thread.trim() : "";
    const author = typeof r.author === "string" ? r.author.trim() : "";
    if (source && thread && author) {
      relay = { source, thread, author };
    }
  }
  let origin: "voice" | undefined;
  let voiceContext: MessageVoiceContextMetadata | undefined;
  if (
    metadata.origin === "voice" &&
    metadata.voiceContext &&
    typeof metadata.voiceContext === "object" &&
    !Array.isArray(metadata.voiceContext)
  ) {
    const vc = metadata.voiceContext as Record<string, unknown>;
    if (
      typeof vc.before === "string" &&
      typeof vc.selection === "string" &&
      typeof vc.after === "string" &&
      vc.cue === "sorry"
    ) {
      origin = "voice";
      voiceContext = {
        before: vc.before,
        selection: vc.selection,
        after: vc.after,
        cue: "sorry",
      };
    }
  }
  if (!relay && !origin) return undefined;
  return {
    ...(relay ? { relay } : {}),
    ...(origin && voiceContext ? { origin, voiceContext } : {}),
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
      const publicMetadata = extractPublicMessageMetadata(message.metadata);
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
        ...(publicMetadata ? { metadata: publicMetadata } : {}),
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

function mapNotification(
  row: Row,
  lookups: Awaited<ReturnType<typeof loadNotificationLookups>>,
  delivery?: {
    recipientAgentId: string | null;
    recipientSessionId: string | null;
    state: NotificationDeliveryState;
    error: string | null;
  },
) {
  const target = JSON.parse(String(row.target_json)) as unknown;
  const enriched = resolveNotificationTargetEnrichment(
    target,
    lookups,
    delivery
      ? {
        recipientAgentId: delivery.recipientAgentId,
        recipientSessionId: delivery.recipientSessionId,
        state: delivery.state,
        error: delivery.error ?? extractShortDeliveryError(row.error_json),
      }
      : undefined,
  );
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
    ...enriched,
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
  return [record.agentId, record.threadId, record.name, record.thread, record.topic, record.group]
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
    owner: optionalString(row.owner) ?? optionalString(metadata.owner),
    metadata,
  };
}

async function canonicalIdentityByAgentId(
  db: Client,
  agentId: string,
): Promise<CanonicalIdentity | undefined> {
  const useIdentitiesPlugin = await isIdentitiesPluginActive(db);
  if (useIdentitiesPlugin) {
    const result = await db.execute({
      sql: `SELECT d.agent_id, d.name, d.tier, m.metadata_json
            FROM identities_directory_v1 d
            LEFT JOIN identities_metadata_v1 m ON m.agent_id = d.agent_id
            WHERE d.agent_id = ?
            LIMIT 1`,
      args: [agentId],
    });
    const row = result.rows[0];
    return row ? canonicalIdentityFromRow(row) : undefined;
  }
  try {
    const sessionRow = await db.execute({
      sql: `SELECT r.agent_id,
                   COALESCE(NULLIF(trim(COALESCE(s.name, '')), ''), r.agent_id) AS name,
                   'agent' AS tier,
                   NULL AS metadata_json
            FROM core_shared_runtime_status_v1 r
            LEFT JOIN core_shared_sessions_v1 s ON s.session_id = r.runtime_id
            WHERE r.agent_id = ?
            ORDER BY r.updated_at DESC
            LIMIT 1`,
      args: [agentId],
    });
    if (sessionRow.rows[0]) return canonicalIdentityFromRow(sessionRow.rows[0]);
  } catch (err) {
    if (!isMissingTableOrViewError(err)) throw err;
    const runtimeRow = await db.execute({
      sql: `SELECT r.agent_id, r.agent_id AS name, 'agent' AS tier, NULL AS metadata_json
            FROM core_shared_runtime_status_v1 r
            WHERE r.agent_id = ?
            ORDER BY r.updated_at DESC
            LIMIT 1`,
      args: [agentId],
    });
    if (runtimeRow.rows[0]) return canonicalIdentityFromRow(runtimeRow.rows[0]);
  }
  return undefined;
}

async function canonicalIdentity(db: Client, id: string): Promise<CanonicalIdentity | undefined> {
  const exact = await canonicalIdentityByAgentId(db, id);
  if (exact) return exact;
  const useIdentitiesPlugin = await isIdentitiesPluginActive(db);
  if (useIdentitiesPlugin) {
    const result = await db.execute({
      sql: `SELECT d.agent_id, d.name, d.tier, m.metadata_json
            FROM identities_directory_v1 d
            LEFT JOIN identities_metadata_v1 m ON m.agent_id = d.agent_id
            WHERE d.name = ?
            ORDER BY d.agent_id
            LIMIT 2`,
      args: [id],
    });
    if (result.rows.length > 1) {
      throw new Error(`ambiguous agent name ${JSON.stringify(id)}; address it by stable agent id`);
    }
    const row = result.rows[0];
    return row ? canonicalIdentityFromRow(row) : undefined;
  }
  try {
    const result = await db.execute({
      sql: `SELECT DISTINCT r.agent_id, s.name, 'agent' AS tier, NULL AS metadata_json
            FROM core_shared_runtime_status_v1 r
            JOIN core_shared_sessions_v1 s ON s.session_id = r.runtime_id
            WHERE s.name = ?
            ORDER BY r.agent_id
            LIMIT 2`,
      args: [id],
    });
    if (result.rows.length > 1) {
      throw new Error(`ambiguous agent name ${JSON.stringify(id)}; address it by stable agent id`);
    }
    const row = result.rows[0];
    return row ? canonicalIdentityFromRow(row) : undefined;
  } catch (err) {
    if (isMissingTableOrViewError(err)) return undefined;
    throw err;
  }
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
    sql: "SELECT metadata_json FROM identities_metadata_v1 WHERE agent_id = ? LIMIT 1",
    args: [identity.agentId],
  });
  if (live.rows[0]) {
    const bag = parseObject(live.rows[0].metadata_json);
    const nested = bag.agentMetadata ?? bag.agent_metadata;
    if (
      bag.auto_reply === undefined
      && bag.autoReply === undefined
      && bag.default_mode === undefined
      && bag.defaultMode === undefined
      && bag.proxy_enabled === undefined
      && bag.proxyEnabled === undefined
      && nested
      && typeof nested === "object"
      && !Array.isArray(nested)
    ) {
      return nested as Record<string, unknown>;
    }
    return bag;
  }
  const payloadBag = identity.metadata.agentMetadata ?? identity.metadata.agent_metadata;
  if (payloadBag && typeof payloadBag === "object" && !Array.isArray(payloadBag)) {
    return payloadBag as Record<string, unknown>;
  }
  return identity.metadata;
}

interface SharedMessageCursor {
  v: 1;
  at: number;
  id: string;
}

function decodeSharedMessageCursor(value: string): SharedMessageCursor | null {
  try {
    const decoded = JSON.parse(Buffer.from(value, "base64url").toString("utf8")) as Partial<SharedMessageCursor>;
    if (
      decoded.v !== 1
      || typeof decoded.at !== "number"
      || !Number.isFinite(decoded.at)
      || typeof decoded.id !== "string"
      || decoded.id.length === 0
    ) {
      return null;
    }
    return decoded as SharedMessageCursor;
  } catch {
    return null;
  }
}

function mapSharedMessageRow(row: Row): CanonicalGatewayMessage {
  const metadata = parseObject(row.metadata_json);
  const autoReply = metadata.auto_reply === true || metadata.autoReply === true;
  const rawClientMessageId =
    typeof metadata.clientMessageId === "string"
      ? metadata.clientMessageId
      : typeof metadata.client_message_id === "string"
        ? metadata.client_message_id
        : undefined;
  const clientMessageId = rawClientMessageId && isClientMessageId(rawClientMessageId)
    ? rawClientMessageId
    : undefined;
  return {
    messageId: String(row.message_id),
    kind: String(row.kind),
    fromName: optionalString(row.from_name),
    fromAgentId: optionalString(row.from_agent_id),
    toName: optionalString(row.to_name),
    toAgentId: optionalString(row.to_agent_id),
    threadId: optionalString(row.thread_id),
    topic: optionalString(row.topic),
    summary: optionalString(row.summary),
    body: String(row.body),
    provenance: parseObject(row.provenance_json),
    createdAt: Number(row.created_at),
    ...(autoReply ? { autoReply: true } : {}),
    ...(clientMessageId ? { clientMessageId } : {}),
    ...(Object.keys(metadata).length > 0 ? { metadata } : {}),
  };
}

function matchesOperatorFailureNotice(
  message: CanonicalGatewayMessage,
  target: Extract<CanonicalMessageTarget, { dmName: string }>,
): boolean {
  const failure = target.operatorFailureTarget;
  if (!failure?.agentId && !failure?.qualifiedName) return false;
  if (message.kind !== "dm" || message.fromName !== "peer.delivery.failure" || message.fromAgentId) {
    return false;
  }
  const recipientMatches = target.callerAgentId
    ? message.toAgentId === target.callerAgentId || (!message.toAgentId && message.toName === target.callerName)
    : !message.toAgentId && message.toName === target.callerName;
  if (!recipientMatches) return false;
  if (message.provenance.kind !== "notification" || message.provenance.locality !== "trusted") {
    return false;
  }
  const pdf = message.metadata?.peerDeliveryFailure;
  const pdfRecord = pdf && typeof pdf === "object" && !Array.isArray(pdf)
    ? (pdf as Record<string, unknown>)
    : undefined;
  const metaFailedAgentId = optionalString(pdfRecord?.failedRecipientAgentId);
  const metaFailedName = optionalString(pdfRecord?.failedRecipientName);
  let bodyFailedAgentId: string | undefined;
  if (!metaFailedAgentId) {
    try {
      const parsedBody = JSON.parse(message.body) as Record<string, unknown>;
      bodyFailedAgentId = optionalString(parsedBody?.failedRecipientAgentId);
    } catch {
      bodyFailedAgentId = undefined;
    }
  }
  if (failure.agentId && !failure.qualifiedName) {
    return metaFailedAgentId === failure.agentId || (!metaFailedAgentId && bodyFailedAgentId === failure.agentId);
  }
  const matchAgentId = failure.agentId ?? failure.qualifiedName!;
  const matchName = failure.qualifiedName ?? failure.agentId!;
  return metaFailedAgentId === matchAgentId
    || metaFailedName === matchName
    || (!metaFailedAgentId && bodyFailedAgentId === matchAgentId);
}

function buildSharedTargetClause(target: CanonicalMessageTarget): {
  sql: string;
  args: string[];
  postFilter?: (message: CanonicalGatewayMessage) => boolean;
} {
  if ("threadId" in target) {
    return { sql: "thread_id = ?", args: [target.threadId] };
  }
  if ("threadName" in target) {
    return { sql: "kind = 'thread' AND to_name = ?", args: [target.threadName] };
  }
  if ("toAgentId" in target) {
    return { sql: "to_agent_id = ?", args: [target.toAgentId] };
  }
  if ("dmAgentId" in target) {
    if (target.callerAgentId) {
      return {
        sql: `kind = 'dm' AND (
          (to_agent_id = ? AND (from_agent_id = ? OR (from_agent_id IS NULL AND from_name = ?)))
          OR (from_agent_id = ? AND (to_agent_id = ? OR (to_agent_id IS NULL AND to_name = ?)))
        )`,
        args: [
          target.dmAgentId, target.callerAgentId, target.callerName,
          target.dmAgentId, target.callerAgentId, target.callerName,
        ],
      };
    }
    return {
      sql: `kind = 'dm' AND ((from_name = ? AND to_agent_id = ?) OR (from_agent_id = ? AND to_name = ?))`,
      args: [target.callerName, target.dmAgentId, target.dmAgentId, target.callerName],
    };
  }
  if ("dmName" in target) {
    const baseSql = target.callerAgentId
      ? `((to_name = ? AND (from_agent_id = ? OR (from_agent_id IS NULL AND from_name = ?)))
         OR (from_name = ? AND (to_agent_id = ? OR (to_agent_id IS NULL AND to_name = ?))))`
      : `((from_name = ? AND to_name = ?) OR (from_name = ? AND to_name = ?))`;
    const baseArgs = target.callerAgentId
      ? [
        target.dmName, target.callerAgentId, target.callerName,
        target.dmName, target.callerAgentId, target.callerName,
      ]
      : [target.callerName, target.dmName, target.dmName, target.callerName];
    const failure = target.operatorFailureTarget;
    if (failure?.agentId || failure?.qualifiedName) {
      const failureSql = target.callerAgentId
        ? `(from_name = 'peer.delivery.failure' AND from_agent_id IS NULL
            AND (to_agent_id = ? OR (to_agent_id IS NULL AND to_name = ?)))`
        : `(from_name = 'peer.delivery.failure' AND from_agent_id IS NULL
            AND to_name = ? AND to_agent_id IS NULL)`;
      const failureArgs = target.callerAgentId
        ? [target.callerAgentId, target.callerName]
        : [target.callerName];
      return {
        sql: `kind = 'dm' AND (${baseSql} OR ${failureSql})`,
        args: [...baseArgs, ...failureArgs],
        postFilter: (msg) =>
          msg.fromName !== "peer.delivery.failure" || matchesOperatorFailureNotice(msg, target),
      };
    }
    return { sql: `kind = 'dm' AND ${baseSql}`, args: baseArgs };
  }
  return { sql: "topic = ?", args: [target.topic] };
}

function toSharedMessagePage(messages: CanonicalGatewayMessage[], rebased: boolean): CanonicalMessagePage {
  const first = messages[0];
  const last = messages[messages.length - 1];
  return {
    messages,
    before: first ? encodeMessageCursor(first.createdAt, first.messageId) : undefined,
    after: last ? encodeMessageCursor(last.createdAt, last.messageId) : undefined,
    rebased,
  };
}

/** Authoritative keyset pagination over `local.messages.page` for DM and topic lanes. */
async function pageLocalDmOrTopicMessages(
  db: Client,
  target: Exclude<CanonicalMessageTarget, { threadId: string } | { threadName: string }>,
  options: MessagePageOptions,
): Promise<CanonicalMessagePage> {
  const limit = Math.max(1, Math.min(200, Math.trunc(options.limit)));
  const fetchLimit = Math.min(500, Math.max(limit * 4, 100));
  const matchesTarget = (msg: CanonicalGatewayMessage): boolean => {
    if ("topic" in target) {
      return msg.kind === "topic" && msg.topic === target.topic;
    }
    if ("toAgentId" in target) {
      return msg.kind === "dm" && msg.toAgentId === target.toAgentId;
    }
    return matchesDmTargetMessage(msg, target);
  };

  const baseParams = (): LocalMessagesPageParams => {
    if ("topic" in target) {
      return { kind: "topic", topic: target.topic };
    }
    if ("toAgentId" in target) {
      return { kind: "dm", participant: target.toAgentId };
    }
    return { kind: "dm" };
  };

  const fetchFiltered = async (extra: LocalMessagesPageParams): Promise<CanonicalGatewayMessage[]> => {
    if (isDmTarget(target)) {
      const dmAgentId = "dmAgentId" in target ? target.dmAgentId : undefined;
      const dmName = "dmName" in target ? target.dmName : undefined;
      const requests: Array<Promise<LocalMessageIpcRow[]>> = [];
      const seenReq = new Set<string>();
      const pushReq = (participant?: string, peer?: string) => {
        const key = `${participant ?? ""}\0${peer ?? ""}`;
        if (seenReq.has(key)) return;
        seenReq.add(key);
        requests.push(
          queryLocalMessagesPage(db, {
            ...baseParams(),
            ...extra,
            ...(participant ? { participant } : {}),
            ...(peer ? { peer } : {}),
            limit: fetchLimit,
          }),
        );
      };
      if (target.callerAgentId) {
        if (dmAgentId) pushReq(target.callerAgentId, dmAgentId);
        if (dmName && dmName !== dmAgentId) pushReq(target.callerAgentId, dmName);
        if (!dmAgentId && !dmName) pushReq(target.callerAgentId, undefined);
      }
      if (target.callerName) {
        if (dmAgentId) pushReq(target.callerName, dmAgentId);
        if (dmName) pushReq(target.callerName, dmName);
      }
      if ("operatorFailureTarget" in target && target.operatorFailureTarget) {
        pushReq(target.callerName, "peer.delivery.failure");
      }
      if (requests.length === 0) pushReq();
      const batches = await Promise.all(requests);
      const dedup = new Map<string, CanonicalGatewayMessage>();
      for (const batch of batches) {
        for (const row of batch) {
          const msg = localMessageToGatewayMessage(row);
          if (matchesTarget(msg)) dedup.set(msg.messageId, msg);
        }
      }
      return [...dedup.values()];
    }
    const items = await queryLocalMessagesPage(db, {
      ...baseParams(),
      ...extra,
      limit: fetchLimit,
    });
    return items.map(localMessageToGatewayMessage).filter(matchesTarget);
  };

  const sortAsc = (rows: CanonicalGatewayMessage[]) =>
    rows.sort((a, b) => (a.createdAt - b.createdAt) || (a.messageId < b.messageId ? -1 : a.messageId > b.messageId ? 1 : 0));
  const sortDesc = (rows: CanonicalGatewayMessage[]) =>
    rows.sort((a, b) => (b.createdAt - a.createdAt) || (b.messageId < a.messageId ? -1 : b.messageId > a.messageId ? 1 : 0));

  const suppliedCursor = options.before ?? options.after;
  const fromOrigin = options.after === "origin";
  let cursor = suppliedCursor && !fromOrigin ? decodeSharedMessageCursor(suppliedCursor) : null;

  if (suppliedCursor && !fromOrigin && cursor) {
    const anchorRows = await queryLocalMessagesPage(db, {
      messageId: cursor.id,
      limit: 1,
    });
    const anchor = anchorRows[0] ? localMessageToGatewayMessage(anchorRows[0]) : undefined;
    if (!anchor || anchor.createdAt !== cursor.at || !matchesTarget(anchor)) {
      cursor = null;
    }
  }

  const latest = async (): Promise<CanonicalGatewayMessage[]> => {
    const rows = await fetchFiltered({ ascending: false });
    return sortDesc(rows).slice(0, limit).reverse();
  };

  if (suppliedCursor && !fromOrigin && !cursor) {
    return toSharedMessagePage(await latest(), true);
  }
  if (options.before && cursor) {
    const rows = await fetchFiltered({
      beforeCreatedAt: cursor.at,
      beforeMessageId: cursor.id,
      ascending: false,
    });
    return toSharedMessagePage(sortDesc(rows).slice(0, limit).reverse(), false);
  }
  if (options.after && cursor) {
    const rows = await fetchFiltered({
      afterCreatedAt: cursor.at,
      afterMessageId: cursor.id,
      ascending: true,
    });
    return toSharedMessagePage(sortAsc(rows).slice(0, limit), false);
  }
  if (fromOrigin) {
    const rows = await fetchFiltered({ ascending: true });
    return toSharedMessagePage(sortAsc(rows).slice(0, limit), false);
  }
  return toSharedMessagePage(await latest(), false);
}

/** Portable keyset pagination: threads via `core_shared_thread_messages_v1`, DMs/topics via `local.messages.page`. */
async function pageSharedMessages(
  db: Client,
  target: CanonicalMessageTarget,
  options: MessagePageOptions,
): Promise<CanonicalMessagePage> {
  if (!("threadId" in target) && !("threadName" in target)) {
    return pageLocalDmOrTopicMessages(db, target, options);
  }
  const limit = Math.max(1, Math.min(200, Math.trunc(options.limit)));
  const clause = buildSharedTargetClause(target);
  const fetchLimit = clause.postFilter ? Math.min(1000, limit * 4) : limit;
  const filterAndSliceDesc = (rows: Row[]): CanonicalGatewayMessage[] => {
    const mapped = rows.map(mapSharedMessageRow);
    const filtered = clause.postFilter ? mapped.filter(clause.postFilter) : mapped;
    return filtered.slice(0, limit).reverse();
  };
  const filterAndSliceAsc = (rows: Row[]): CanonicalGatewayMessage[] => {
    const mapped = rows.map(mapSharedMessageRow);
    const filtered = clause.postFilter ? mapped.filter(clause.postFilter) : mapped;
    return filtered.slice(0, limit);
  };

  const suppliedCursor = options.before ?? options.after;
  const fromOrigin = options.after === "origin";
  let cursor = suppliedCursor && !fromOrigin ? decodeSharedMessageCursor(suppliedCursor) : null;

  if (suppliedCursor && !fromOrigin && cursor) {
    const anchor = await db.execute({
      sql: `SELECT * FROM core_shared_thread_messages_v1
            WHERE ${clause.sql} AND created_at = ? AND message_id = ? LIMIT 1`,
      args: [...clause.args, cursor.at, cursor.id],
    });
    const anchorRow = anchor.rows[0];
    if (!anchorRow || (clause.postFilter && !clause.postFilter(mapSharedMessageRow(anchorRow)))) {
      cursor = null;
    }
  }

  const latest = async (): Promise<CanonicalGatewayMessage[]> => {
    const result = await db.execute({
      sql: `SELECT * FROM core_shared_thread_messages_v1
            WHERE ${clause.sql}
            ORDER BY created_at DESC, message_id DESC LIMIT ?`,
      args: [...clause.args, fetchLimit],
    });
    return filterAndSliceDesc(result.rows);
  };

  if (suppliedCursor && !fromOrigin && !cursor) {
    return toSharedMessagePage(await latest(), true);
  }
  if (options.before && cursor) {
    const result = await db.execute({
      sql: `SELECT * FROM core_shared_thread_messages_v1
            WHERE ${clause.sql}
              AND (created_at < ? OR (created_at = ? AND message_id < ?))
            ORDER BY created_at DESC, message_id DESC LIMIT ?`,
      args: [...clause.args, cursor.at, cursor.at, cursor.id, fetchLimit],
    });
    return toSharedMessagePage(filterAndSliceDesc(result.rows), false);
  }
  if (options.after && cursor) {
    const result = await db.execute({
      sql: `SELECT * FROM core_shared_thread_messages_v1
            WHERE ${clause.sql}
              AND (created_at > ? OR (created_at = ? AND message_id > ?))
            ORDER BY created_at ASC, message_id ASC LIMIT ?`,
      args: [...clause.args, cursor.at, cursor.at, cursor.id, fetchLimit],
    });
    return toSharedMessagePage(filterAndSliceAsc(result.rows), false);
  }
  if (fromOrigin) {
    const result = await db.execute({
      sql: `SELECT * FROM core_shared_thread_messages_v1
            WHERE ${clause.sql}
            ORDER BY created_at ASC, message_id ASC LIMIT ?`,
      args: [...clause.args, fetchLimit],
    });
    return toSharedMessagePage(filterAndSliceAsc(result.rows), false);
  }
  return toSharedMessagePage(await latest(), false);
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
