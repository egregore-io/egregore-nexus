import { createHash, randomBytes, randomInt, randomUUID, timingSafeEqual } from "node:crypto";
import type { Client, InStatement, Row } from "@libsql/client";
import {
  insertCanonicalMessage,
  updateCanonicalMessageOriginMeta,
} from "@server/store/repos/messages";

import {
  LINK_PROTOCOL_VERSION,
  MIN_LINK_PROTOCOL_VERSION,
  DEFAULT_TALK_AGENT_CAPABILITIES,
  DEFAULT_TALK_THREAD_CAPABILITIES,
  canonicalPeerRelayRotateStatement,
  formatQualifiedRemoteName,
  isValidNodeName,
  isValidNodeUuid,
  parseQualifiedRemoteAddress,
  redactPeerText,
  redactPeerUrl,
  type PeerAgentCapability,
  type PeerAgentSnapshot,
  type PeerGrantCapability,
  type PeerLinkApprovalState,
  type PeerLinkMode,
  type PeerThreadCapability,
} from "./protocol";
import { verifyNodeStatement } from "./nodeIdentity";

export type PeerLinkDirection = "inbound" | "outbound";
export type PeerLinkStatus = "connecting" | "connected" | "disconnected" | "error";
export type PeerGrantSubjectKind = "agent" | "thread";

/** Local agents advertised to this peer; selected values are immutable local agent IDs. */
export interface PeerVisibility {
  mode: "all" | "none" | "selected";
  agentIds: string[];
  /** Existing Nexus admin group names; membership is resolved at export time. */
  groups?: string[];
}

export const LEGACY_PEER_LINK_RENEWAL_ERROR = "Peer link needs renewal: update both nodes to Nexus 0.2.3, remove this link and re-link with a new invite.";

/** Bound durable selectors; callers resolve exact local identities and existing admin groups. */
export function normalizePeerVisibility(value: unknown): PeerVisibility {
  if (!value || typeof value !== "object" || Array.isArray(value)) {
    throw new Error("invalid peer visibility");
  }
  const visibility = value as Record<string, unknown>;
  if (visibility.mode !== "all" && visibility.mode !== "none" && visibility.mode !== "selected") {
    throw new Error("peer visibility mode must be all, none or selected");
  }
  const groups = visibility.groups ?? [];
  if (!Array.isArray(visibility.agentIds) || !Array.isArray(groups)
    || visibility.agentIds.length + groups.length > 512) {
    throw new Error("peer visibility requires at most 512 agent or group selectors");
  }
  const validSelector = (id: unknown, maxLength: number): id is string =>
    typeof id === "string" && id.trim().length > 0 && id.length <= maxLength && !/[\u0000-\u001f\u007f-\u009f]/.test(id);
  if (visibility.agentIds.some((id) => !validSelector(id, 256))) {
    throw new Error("peer visibility requires bounded immutable agent IDs without control characters");
  }
  if (groups.some((group) => !validSelector(group, 128))) {
    throw new Error("peer visibility requires bounded group names without control characters");
  }
  return visibility.mode === "selected"
    ? {
        mode: "selected",
        agentIds: [...new Set(visibility.agentIds as string[])].sort(),
        groups: [...new Set(groups as string[])].sort(),
      }
    : { mode: visibility.mode, agentIds: [] };
}

function readPeerVisibility(value: unknown): PeerVisibility {
  if (value === null || value === undefined) return { mode: "all", agentIds: [] };
  try {
    return normalizePeerVisibility(JSON.parse(String(value)));
  } catch {
    // Malformed durable policy must never widen what a peer can see.
    return { mode: "none", agentIds: [] };
  }
}

export interface PeerLinkRow {
  node: string;
  linkId: string;
  wireNodeName: string;
  url?: string;
  direction: PeerLinkDirection;
  mode: PeerLinkMode;
  approvalState: PeerLinkApprovalState;
  ownerName?: string;
  fingerprint?: string;
  generation: number;
  protocolVersion: number;
  visibility: PeerVisibility;
  status: PeerLinkStatus;
  rosterSynced: boolean;
  rosterRevision: number;
  remoteNodeId?: string;
  remoteNexusVersion?: string;
  remoteAgentCount: number;
  queuedDmCount: number;
  lastConnectedAt?: number;
  lastDisconnectedAt?: number;
  lastError?: string;
  createdAt: number;
  updatedAt: number;
}

export interface PeerLinkSecretRecord {
  node: string;
  linkId: string;
  wireNodeName: string;
  url?: string;
  direction: PeerLinkDirection;
  mode: PeerLinkMode;
  approvalState: PeerLinkApprovalState;
  ownerName?: string;
  fingerprint?: string;
  generation: number;
  protocolVersion: number;
  visibility: PeerVisibility;
  tokenHash: string;
  tokenSecret?: string;
  status: PeerLinkStatus;
  rosterSynced: boolean;
  rosterRevision: number;
  remoteNodeId?: string;
}

export interface PeerRetiredLabelRow {
  label: string;
  linkId: string;
  remoteNodeId?: string;
  retiredAt: number;
}

export interface ProjectedRemoteAgentRow {
  node: string;
  agentId: string;
  remoteName: string;
  qualifiedName: string;
  sessionId?: string;
  runtimeId?: string;
  harness: string;
  mode: string;
  transport?: string;
  cwd?: string;
  tier?: string;
  homePresence: string;
  /** Effective presence projected to local callers: `"unreachable"` until link is live & synced. */
  presence: string;
  linkStatus: PeerLinkStatus;
  rosterSynced: boolean;
  active: boolean;
  currentWork?: string;
  modelReportRevision?: number;
  modelReportJson?: string;
  startedAt: number;
  stoppedAt?: number;
  lastHeartbeat?: number;
  updatedAt: number;
}

export interface PeerSharedThreadRow {
  threadName: string;
  node: string;
  threadId?: string;
  remoteThreadId?: string;
  createdAt: number;
}

export interface PeerThreadDeliveryRecord {
  peerNode: string;
  messageId: string;
  threadName: string;
  originThreadId: string;
  remoteThreadId: string;
  remoteMessageId?: string;
  createdAt: number;
}

export interface PeerDmDeliveryRecord {
  originNode: string;
  deliveryId: string;
  callerKey: string;
  peerNode: string;
  targetName: string;
  targetAgentId?: string;
  remoteMessageId?: string;
  localMessageId: string;
  peerLinkId?: string;
  peerNodeId?: string;
  peerLinkGeneration?: number;
  senderAgentId?: string;
  senderName?: string;
  senderKind?: string;
  senderLocality?: string;
  senderAccess?: string;
  createdAt: number;
}

export interface PeerGrantRow {
  node: string;
  subjectKind: PeerGrantSubjectKind;
  subjectId: string;
  threadId?: string;
  capabilities: PeerGrantCapability[];
  createdAt: number;
  revokedAt?: number;
}

export interface PeerInviteGrantSpec {
  subjectKind: PeerGrantSubjectKind;
  subjectId: string;
  threadId?: string;
  capabilities?: PeerGrantCapability[];
}

export interface PeerInviteRow {
  protocolVersion: number;
  visibility: PeerVisibility;
  inviteId: string;
  node: string;
  mode: PeerLinkMode;
  ownerName?: string;
  expiresAt: number;
  consumedAt?: number;
  revokedAt?: number;
  grants: PeerInviteGrantSpec[];
  createdAt: number;
}

export interface PeerInviteInspection {
  status: "valid" | "expired" | "used" | "refused" | "invalid";
  inviteId?: string;
  mode?: PeerLinkMode;
  ownerName?: string;
  expiresAt?: number;
  timeLeftMs?: number;
}

export interface PeerRelayMemberRow {
  memberId: string;
  label: string;
  createdAt: number;
  revokedAt?: number;
}

export const PEER_TOKEN_PREFIX = "nxlink_";
export const PEER_INVITE_TOKEN_PREFIX = "nxinv_";
export const PEER_RELAY_TOKEN_PREFIX = "nxrelay_";
export const PEER_RELAY_NODE_MEMBER_PREFIX = "node:";
export const DEFAULT_PEER_INVITE_TTL_MS = 24 * 60 * 60 * 1000;

export type PeerRelaySettingSource = "catalog" | "user" | "disabled";

export interface PeerRelayStateRow {
  slotId: string;
  relayUrl: string | null;
  relaySource: PeerRelaySettingSource | null;
  createdAt: number;
}

export interface PeerRelayNodeRow {
  nodeId: string;
  publicKeyFingerprint: string;
  keyEpoch: number;
  revokedAt?: number;
}

export function hashPeerToken(token: string): string {
  return createHash("sha256").update(token, "utf8").digest("hex");
}

/** Raw 32-byte SHA-256 digest of a pairing/invite token, used as the E2E handshake PSK. */
export function hashPeerTokenRaw(token: string): Buffer {
  return createHash("sha256").update(token, "utf8").digest();
}

/** Deterministic non-secret key mark shown in Lens for machine verification. */
export function computePeerFingerprint(seed: string): string {
  const hex = createHash("sha256").update(`nexus-peer-fp:${seed}`, "utf8").digest("hex").slice(0, 12);
  return `nxk_${hex}`;
}

export function generatePeerToken(prefix = PEER_TOKEN_PREFIX): string {
  return `${prefix}${randomBytes(32).toString("base64url")}`;
}

export function verifyPeerTokenHash(token: string, expectedHexHash: string): boolean {
  if (!token || !/^[0-9a-f]{64}$/i.test(expectedHexHash)) return false;
  const actual = Buffer.from(hashPeerToken(token), "hex");
  const expected = Buffer.from(expectedHexHash, "hex");
  return actual.length === expected.length && timingSafeEqual(actual, expected);
}

export class PeerNodeNameConflictError extends Error {
  constructor(
    readonly node: string,
    readonly reason: "local_node" | "existing_link",
    readonly suggestedAlias: string,
  ) {
    super(
      reason === "local_node"
        ? `peer node name "${node}" conflicts with this node's own name (suggested alias: "${suggestedAlias}")`
        : `peer link already exists for node "${node}" (suggested alias: "${suggestedAlias}")`,
    );
    this.name = "PeerNodeNameConflictError";
  }
}

export class PeerNodeIdConflictError extends Error {
  constructor(
    readonly remoteNodeId: string,
    readonly reason: "local_node" | "existing_link",
    readonly existingNode?: string,
  ) {
    super(
      reason === "local_node"
        ? `peer remoteNodeId "${remoteNodeId}" conflicts with this node's own nodeId`
        : existingNode
          ? `peer remoteNodeId "${remoteNodeId}" is already pinned to link "${existingNode}"`
          : `peer remoteNodeId "${remoteNodeId}" is already pinned to another link`,
    );
    this.name = "PeerNodeIdConflictError";
  }
}

export class PeerNodeIdMismatchError extends Error {
  constructor(
    readonly node: string,
    readonly expectedNodeId: string,
    readonly actualNodeId?: string,
  ) {
    super(
      actualNodeId
        ? `peer "${node}" presented nodeId "${actualNodeId}", expected pinned "${expectedNodeId}"`
        : `peer "${node}" omitted nodeId, expected pinned "${expectedNodeId}"`,
    );
    this.name = "PeerNodeIdMismatchError";
  }
}

export class PeerLinkRemovedError extends Error {
  readonly code = "peer_removed" as const;
  readonly status = 403 as const;

  constructor(
    readonly reason: "link_removed" | "invite_predates_removal",
    readonly linkId?: string,
    readonly remoteNodeId?: string,
  ) {
    super(
      reason === "invite_predates_removal"
        ? "peer invite was created before this peer link was removed; create a brand-new invite to re-link"
        : "peer link has been removed; create a brand-new invite to re-link",
    );
    this.name = "PeerLinkRemovedError";
  }
}

export interface RemovedPeerLinkRecord {
  linkId: string;
  tokenHash: string;
  remoteNodeId?: string;
  nodeLabel: string;
  originNodeId?: string;
  removedBy?: string;
  reason?: string;
  removedAt: number;
}

export interface RemovePeerLinkResult {
  removed: boolean;
  tombstoned: boolean;
  node: string;
  linkId?: string;
  remoteNodeId?: string;
  removedAt?: number;
  removedBy?: string;
  reason?: string;
}

export async function suggestAvailableNodeAlias(
  db: Pick<Client, "execute">,
  baseNode: string,
  localNodeName?: string,
): Promise<string> {
  const taken = new Set<string>();
  const cleanLocal = localNodeName?.trim().toLowerCase();
  if (cleanLocal) taken.add(cleanLocal);
  if (await peerTablesExist(db)) {
    const res = await db.execute("SELECT node_name FROM gateway_peer_links");
    for (const row of res.rows) {
      const name = optionalString(row.node_name)?.toLowerCase();
      if (name) taken.add(name);
    }
    if (await peerRetiredLabelsTableExists(db)) {
      const retiredRes = await db.execute("SELECT label FROM gateway_peer_retired_labels");
      for (const row of retiredRes.rows) {
        const label = optionalString(row.label)?.toLowerCase();
        if (label) taken.add(label);
      }
    }
  }
  const cleanBase = baseNode.trim().toLowerCase() || "node";
  for (let suffixNum = 2; suffixNum < 10_000; suffixNum += 1) {
    const suffix = `-${suffixNum}`;
    const maxPrefixLen = Math.max(1, 64 - suffix.length);
    const prefix = cleanBase.slice(0, maxPrefixLen).replace(/[-._]+$/, "") || "node";
    const candidate = `${prefix}${suffix}`;
    if (!taken.has(candidate) && isValidNodeName(candidate)) {
      return candidate;
    }
  }
  return `${cleanBase.slice(0, 56)}-alt`;
}

function isPeerLinkUniqueConstraintError(error: unknown): boolean {
  const visited = new Set<unknown>();
  let cur: unknown = error;
  while (cur && typeof cur === "object" && !visited.has(cur)) {
    visited.add(cur);
    const rec = cur as { code?: unknown; rawCode?: unknown; message?: unknown; cause?: unknown };
    for (const rawCode of [rec.code, rec.rawCode]) {
      if (typeof rawCode === "string") {
        const upper = rawCode.toUpperCase();
        if (
          upper === "SQLITE_CONSTRAINT_PRIMARYKEY" ||
          upper === "SQLITE_CONSTRAINT_UNIQUE" ||
          upper === "SQLITE_CONSTRAINT"
        ) {
          return true;
        }
      }
    }
    if (typeof rec.message === "string") {
      const msg = rec.message.toUpperCase();
      if (
        msg.includes("UNIQUE CONSTRAINT FAILED") ||
        msg.includes("PRIMARY KEY CONSTRAINT FAILED") ||
        msg.includes("SQLITE_CONSTRAINT_PRIMARYKEY") ||
        msg.includes("SQLITE_CONSTRAINT_UNIQUE")
      ) {
        return true;
      }
    }
    cur = rec.cause;
  }
  return false;
}

function isRemoteNodeIdUniqueConstraintError(error: unknown): boolean {
  const visited = new Set<unknown>();
  let cur: unknown = error;
  while (cur && typeof cur === "object" && !visited.has(cur)) {
    visited.add(cur);
    const rec = cur as { message?: unknown; cause?: unknown };
    if (typeof rec.message === "string") {
      const msg = rec.message.toUpperCase();
      if (
        msg.includes("REMOTE_NODE_ID") ||
        msg.includes("IDX_PEER_LINKS_REMOTE_NODE_ID")
      ) {
        return true;
      }
    }
    cur = rec.cause;
  }
  return false;
}

const PEER_LINK_SELECT_PREFIX = `SELECT l.node_name, l.link_id, l.wire_node_name, l.url, l.direction, l.mode, l.approval_state, l.owner_name, l.fingerprint,
       l.generation, l.protocol_version, l.visibility_json, l.status, l.roster_synced, l.roster_revision, l.remote_node_id,
       l.remote_nexus_version,
       l.last_connected_at, l.last_disconnected_at, l.last_error,
       l.created_at, l.updated_at,
       (SELECT COUNT(*) FROM gateway_peer_remote_agents r WHERE r.node_name = l.node_name) AS remote_agent_count,`;

const PEER_LINK_SELECT_SQL = `${PEER_LINK_SELECT_PREFIX}
       (SELECT COUNT(*) FROM gateway_peer_dm_outbox q WHERE q.peer_node = l.node_name AND q.status = 'queued') AS queued_dm_count
FROM gateway_peer_links l`;

const PEER_LINK_SELECT_SQL_NO_OUTBOX = `${PEER_LINK_SELECT_PREFIX}
       0 AS queued_dm_count
FROM gateway_peer_links l`;

async function peerLinkSelectSql(
  executor: Pick<Client, "execute">,
  hasDmOutbox?: boolean,
): Promise<string> {
  const exists = hasDmOutbox ?? (await peerDmOutboxTableExists(executor));
  return exists ? PEER_LINK_SELECT_SQL : PEER_LINK_SELECT_SQL_NO_OUTBOX;
}

async function readPeerLinkRow(
  executor: Pick<Client, "execute">,
  node: string,
  hasDmOutbox?: boolean,
): Promise<PeerLinkRow | undefined> {
  const selectSql = await peerLinkSelectSql(executor, hasDmOutbox);
  const result = await executor.execute({
    sql: `${selectSql}
          WHERE l.node_name = ?
          LIMIT 1`,
    args: [node],
  });
  const row = result.rows[0];
  return row ? toPeerLinkRow(row) : undefined;
}

async function readPeerLinkRowByLinkId(
  executor: Pick<Client, "execute">,
  linkId: string,
  hasDmOutbox?: boolean,
): Promise<PeerLinkRow | undefined> {
  const selectSql = await peerLinkSelectSql(executor, hasDmOutbox);
  const result = await executor.execute({
    sql: `${selectSql}
          WHERE l.link_id = ?
          LIMIT 1`,
    args: [linkId],
  });
  const row = result.rows[0];
  return row ? toPeerLinkRow(row) : undefined;
}

async function readPeerLinkRowByRemoteNodeId(
  executor: Pick<Client, "execute">,
  remoteNodeId: string,
  hasDmOutbox?: boolean,
): Promise<PeerLinkRow | undefined> {
  const selectSql = await peerLinkSelectSql(executor, hasDmOutbox);
  const result = await executor.execute({
    sql: `${selectSql}
          WHERE l.remote_node_id = ?
          LIMIT 1`,
    args: [remoteNodeId],
  });
  const row = result.rows[0];
  return row ? toPeerLinkRow(row) : undefined;
}

async function readRetiredPeerLabel(
  executor: Pick<Client, "execute">,
  label: string,
): Promise<PeerRetiredLabelRow | undefined> {
  if (!(await peerRetiredLabelsTableExists(executor))) return undefined;
  const res = await executor.execute({
    sql: `SELECT label, link_id, remote_node_id, retired_at
          FROM gateway_peer_retired_labels
          WHERE label = ?
          LIMIT 1`,
    args: [label],
  });
  const row = res.rows[0];
  if (!row) return undefined;
  return {
    label: String(row.label),
    linkId: String(row.link_id),
    remoteNodeId: optionalString(row.remote_node_id),
    retiredAt: Number(row.retired_at),
  };
}

async function checkRetiredLabelClaim(
  executor: Pick<Client, "execute">,
  label: string,
  opts: { forLinkId?: string; forRemoteNodeId?: string | null },
): Promise<{ conflict: boolean; reclaim: boolean }> {
  const retired = await readRetiredPeerLabel(executor, label);
  if (!retired) return { conflict: false, reclaim: false };
  if (opts.forLinkId && retired.linkId === opts.forLinkId) {
    return { conflict: false, reclaim: true };
  }
  const cleanRemoteId = opts.forRemoteNodeId?.trim().toLowerCase() || undefined;
  if (cleanRemoteId && retired.remoteNodeId === cleanRemoteId) {
    const activeHolder = await executor.execute({
      sql: "SELECT 1 FROM gateway_peer_links WHERE link_id = ? LIMIT 1",
      args: [retired.linkId],
    });
    if (activeHolder.rows.length === 0) {
      return { conflict: false, reclaim: true };
    }
  }
  return { conflict: true, reclaim: false };
}

export async function insertPeerLink(
  db: Client,
  input: {
    node: string;
    wireNodeName?: string;
    autoDisambiguate?: boolean;
    url?: string;
    direction: PeerLinkDirection;
    mode?: PeerLinkMode;
    approvalState?: PeerLinkApprovalState;
    ownerName?: string;
    fingerprint?: string;
    remoteNodeId?: string | null;
    token: string;
    now?: number;
    ownerAgentId?: string | null;
    localNodeName?: string;
    localNodeId?: string;
    visibility?: PeerVisibility;
  },
): Promise<PeerLinkRow> {
  const cleanRequestedNode = input.node.trim().toLowerCase();
  if (!isValidNodeName(cleanRequestedNode)) {
    throw new Error(`invalid peer node name: ${input.node}`);
  }
  const cleanWireNodeName = (input.wireNodeName ?? cleanRequestedNode).trim().toLowerCase();
  if (!isValidNodeName(cleanWireNodeName)) {
    throw new Error(`invalid peer wireNodeName: ${input.wireNodeName ?? input.node}`);
  }
  if (!input.token || input.token.trim().length < 16) {
    throw new Error("peer pairing token must be at least 16 characters");
  }
  const cleanRemoteNodeId = input.remoteNodeId?.trim().toLowerCase() || null;
  if (cleanRemoteNodeId !== null && !isValidNodeUuid(cleanRemoteNodeId)) {
    throw new Error(`invalid peer remoteNodeId: ${input.remoteNodeId}`);
  }
  const cleanLocalNodeId = input.localNodeId?.trim().toLowerCase();
  if (cleanRemoteNodeId !== null && cleanLocalNodeId && cleanRemoteNodeId === cleanLocalNodeId) {
    throw new PeerNodeIdConflictError(cleanRemoteNodeId, "local_node");
  }
  const cleanLocal = input.localNodeName?.trim().toLowerCase();
  if (!input.autoDisambiguate && cleanLocal && cleanRequestedNode === cleanLocal) {
    const suggestedAlias = await suggestAvailableNodeAlias(db, cleanWireNodeName, cleanLocal);
    throw new PeerNodeNameConflictError(cleanRequestedNode, "local_node", suggestedAlias);
  }
  const ts = input.now ?? Date.now();
  const mode: PeerLinkMode = input.mode === "owner" ? "owner" : "talk";
  const approvalState: PeerLinkApprovalState =
    input.approvalState ?? (mode === "owner" ? "approved" : "approved");
  const visibility = normalizePeerVisibility(input.visibility ?? { mode: "all", agentIds: [] });
  const tokenHash = hashPeerToken(input.token);
  const tokenSecret = input.direction === "outbound" ? input.token : null;

  const tx = await db.transaction("write");
  let targetNode = cleanRequestedNode;
  try {
    if (await isPeerTokenHashRemoved(tx, tokenHash)) {
      await tx.rollback();
      throw new PeerLinkRemovedError("link_removed");
    }
    if (cleanRemoteNodeId !== null) {
      const existingById = await readPeerLinkRowByRemoteNodeId(tx, cleanRemoteNodeId);
      if (existingById) {
        await tx.rollback();
        throw new PeerNodeIdConflictError(cleanRemoteNodeId, "existing_link", existingById.node);
      }
    }

    const collidesLocal = Boolean(cleanLocal && targetNode === cleanLocal);
    const existingByName = collidesLocal
      ? undefined
      : await tx.execute({
          sql: "SELECT 1 FROM gateway_peer_links WHERE node_name = ? LIMIT 1",
          args: [targetNode],
        });
    const retiredCheck = collidesLocal
      ? { conflict: false, reclaim: false }
      : await checkRetiredLabelClaim(tx, targetNode, { forRemoteNodeId: cleanRemoteNodeId });
    if (collidesLocal || (existingByName && existingByName.rows.length > 0) || retiredCheck.conflict) {
      const suggestedAlias = await suggestAvailableNodeAlias(tx, cleanWireNodeName, cleanLocal);
      if (!input.autoDisambiguate) {
        await tx.rollback();
        throw new PeerNodeNameConflictError(
          targetNode,
          collidesLocal ? "local_node" : "existing_link",
          suggestedAlias,
        );
      }
      targetNode = suggestedAlias;
    } else if (retiredCheck.reclaim) {
      await tx.execute({
        sql: "DELETE FROM gateway_peer_retired_labels WHERE label = ?",
        args: [targetNode],
      });
    }

    const linkId = `lnk_${randomUUID()}`;
    const fingerprint = input.fingerprint?.trim() || computePeerFingerprint(`${targetNode}:${tokenHash}`);
    await tx.execute({
      sql: `INSERT INTO gateway_peer_links
            (node_name, link_id, wire_node_name, url, direction, mode, approval_state, owner_agent_id, owner_name, fingerprint, generation,
             token_hash, token_secret, status, roster_synced, roster_revision, remote_node_id,
             created_at, updated_at, protocol_version, visibility_json)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?, 'disconnected', 0, 0, ?, ?, ?, ${LINK_PROTOCOL_VERSION}, ?)`,
      args: [
        targetNode,
        linkId,
        cleanWireNodeName,
        input.url ?? null,
        input.direction,
        mode,
        approvalState,
        input.ownerAgentId?.trim() || null,
        input.ownerName?.trim() || null,
        fingerprint,
        tokenHash,
        tokenSecret,
        cleanRemoteNodeId,
        ts,
        ts,
        JSON.stringify(visibility),
      ],
    });
    await tx.commit();
    const row = await readPeerLinkRow(db, targetNode);
    if (!row) {
      throw new Error(`failed to load peer link after insert: ${targetNode}`);
    }
    return row;
  } catch (error) {
    if (
      error instanceof PeerLinkRemovedError ||
      error instanceof PeerNodeIdConflictError ||
      error instanceof PeerNodeNameConflictError
    ) {
      throw error;
    }
    await tx.rollback().catch(() => undefined);
    if (isPeerLinkUniqueConstraintError(error)) {
      if (cleanRemoteNodeId !== null) {
        const existingById = await readPeerLinkRowByRemoteNodeId(db, cleanRemoteNodeId).catch(
          () => undefined,
        );
        if (isRemoteNodeIdUniqueConstraintError(error) || (existingById && existingById.node !== targetNode)) {
          throw new PeerNodeIdConflictError(
            cleanRemoteNodeId,
            "existing_link",
            existingById?.node,
          );
        }
      }
      const suggestedAlias = await suggestAvailableNodeAlias(db, cleanWireNodeName, cleanLocal);
      throw new PeerNodeNameConflictError(targetNode, "existing_link", suggestedAlias);
    }
    throw error;
  }
}

export type RotateInboundPeerLinkResult =
  | { ok: true; link: PeerLinkRow }
  | { ok: false; reason: "not_found" | "not_inbound" | "mode_mismatch" | "generation_mismatch" | "needs_renewal"; currentGeneration?: number };

export async function rotateInboundPeerLink(
  db: Client,
  input: {
    node: string;
    expectedGeneration: number;
    mode?: PeerLinkMode;
    approvalState?: PeerLinkApprovalState;
    ownerName?: string;
    fingerprint?: string;
    token: string;
    now?: number;
  },
): Promise<RotateInboundPeerLinkResult> {
  if (!isValidNodeName(input.node)) {
    throw new Error(`invalid peer node name: ${input.node}`);
  }
  if (!input.token || input.token.trim().length < 16) {
    throw new Error("peer pairing token must be at least 16 characters");
  }
  const ts = input.now ?? Date.now();
  const tokenHash = hashPeerToken(input.token);
  const fingerprint = input.fingerprint?.trim() || computePeerFingerprint(`${input.node}:${tokenHash}`);

  const existingRes = await db.execute({
    sql: "SELECT direction, mode, approval_state, generation, protocol_version FROM gateway_peer_links WHERE node_name = ? LIMIT 1",
    args: [input.node],
  });
  const existing = existingRes.rows[0];
  if (!existing) {
    return { ok: false, reason: "not_found" };
  }
  if (Number(existing.protocol_version ?? 1) < MIN_LINK_PROTOCOL_VERSION) {
    return { ok: false, reason: "needs_renewal" };
  }
  if (String(existing.direction) !== "inbound") {
    return { ok: false, reason: "not_inbound" };
  }
  const existingMode = parsePeerLinkMode(existing.mode);
  if (input.mode && existingMode !== input.mode) {
    return { ok: false, reason: "mode_mismatch" };
  }
  const currentGeneration = Number(existing.generation ?? 1);
  if (currentGeneration !== input.expectedGeneration) {
    return { ok: false, reason: "generation_mismatch", currentGeneration };
  }
  const approvalState = input.approvalState ?? parsePeerLinkApprovalState(existing.approval_state);
  const updateRes = await db.execute({
    sql: `UPDATE gateway_peer_links
          SET url = NULL,
              approval_state = ?,
              owner_name = COALESCE(?, owner_name),
              fingerprint = ?,
              generation = generation + 1,
              token_hash = ?,
              token_secret = NULL,
              status = 'disconnected',
              roster_synced = 0,
              roster_revision = 0,
              last_error = NULL,
              updated_at = ?
          WHERE node_name = ? AND direction = 'inbound' AND mode = ? AND generation = ?
            AND typeof(protocol_version) = 'integer' AND protocol_version >= ${MIN_LINK_PROTOCOL_VERSION}`,
    args: [
      approvalState,
      input.ownerName?.trim() || null,
      fingerprint,
      tokenHash,
      ts,
      input.node,
      existingMode,
      input.expectedGeneration,
    ],
  });
  if (Number(updateRes.rowsAffected ?? 0) === 0) {
    return { ok: false, reason: "generation_mismatch" };
  }
  const row = await readPeerLinkRow(db, input.node);
  if (!row) {
    throw new Error(`failed to load peer link after rotate: ${input.node}`);
  }
  return { ok: true, link: row };
}

/** Retain obsolete links for renewal UX while permanently excluding their credentials. */
export async function expireLegacyPeerLinks(db: Client, now = Date.now()): Promise<void> {
  if (!(await peerTablesExist(db))) return;
  const tx = await db.transaction("write");
  try {
    await tx.execute({
      sql: `UPDATE gateway_peer_links
            SET generation = CASE WHEN last_error = ? THEN generation ELSE generation + 1 END,
                status = 'error', roster_synced = 0, roster_revision = 0,
                last_error = ?, last_disconnected_at = ?, updated_at = ?
            WHERE NOT (typeof(protocol_version) = 'integer' AND protocol_version >= ${MIN_LINK_PROTOCOL_VERSION})
              AND (last_error IS NOT ? OR status <> 'error' OR roster_synced <> 0 OR roster_revision <> 0)`,
      args: [LEGACY_PEER_LINK_RENEWAL_ERROR, LEGACY_PEER_LINK_RENEWAL_ERROR, now, now, LEGACY_PEER_LINK_RENEWAL_ERROR],
    });
    await tx.execute({
      sql: `UPDATE gateway_peer_invites SET revoked_at = ?
            WHERE NOT (typeof(protocol_version) = 'integer' AND protocol_version >= ${MIN_LINK_PROTOCOL_VERSION}) AND revoked_at IS NULL`,
      args: [now],
    });
    await tx.commit();
  } catch (error) {
    await tx.rollback().catch(() => undefined);
    throw error;
  }
}

export async function getPeerVisibility(db: Client, node: string): Promise<PeerVisibility> {
  if (!(await peerTablesExist(db))) return { mode: "none", agentIds: [] };
  const result = await db.execute({
    sql: "SELECT visibility_json FROM gateway_peer_links WHERE node_name = ? LIMIT 1",
    args: [node],
  });
  // Default all applies to an existing configured link, never a missing/retired alias.
  return result.rows[0] ? readPeerVisibility(result.rows[0].visibility_json) : { mode: "none", agentIds: [] };
}

export async function setPeerVisibility(
  db: Client,
  node: string,
  visibility: PeerVisibility,
  now = Date.now(),
): Promise<PeerLinkRow | null> {
  const canonical = normalizePeerVisibility(visibility);
  if (!(await peerTablesExist(db))) return null;
  const result = await db.execute({
    sql: "UPDATE gateway_peer_links SET visibility_json = ?, updated_at = ? WHERE node_name = ?",
    args: [JSON.stringify(canonical), now, node],
  });
  if (Number(result.rowsAffected ?? 0) === 0) return null;
  return (await readPeerLinkRow(db, node)) ?? null;
}

/**
 * Optimistic compare-and-swap visibility update so concurrent read-modify-write updates
 * (including over buffered `PluginDbClientAdapter` transactions) never lose an update.
 * `change` must be pure; if it throws, nothing is written.
 */
const MAX_VISIBILITY_CAS_ATTEMPTS = 32;

export async function updatePeerVisibility<T extends { next: PeerVisibility }>(
  db: Client,
  node: string,
  change: (current: PeerVisibility) => T,
  now = Date.now(),
): Promise<{ link: PeerLinkRow; result: T } | null> {
  if (!(await peerTablesExist(db))) return null;
  for (let attempt = 0; attempt < MAX_VISIBILITY_CAS_ATTEMPTS; attempt += 1) {
    const current = await db.execute({
      sql: "SELECT visibility_json FROM gateway_peer_links WHERE node_name = ? LIMIT 1",
      args: [node],
    });
    const row = current.rows[0];
    if (!row) return null;
    const rawBefore = typeof row.visibility_json === "string" ? row.visibility_json : null;
    const before = readPeerVisibility(rawBefore);
    const result = change(before);
    if (result.next === before) {
      const link = await readPeerLinkRow(db, node);
      return link ? { link, result } : null;
    }
    const nextJson = JSON.stringify(normalizePeerVisibility(result.next));
    const upd = await db.execute({
      sql: `UPDATE gateway_peer_links
            SET visibility_json = ?, updated_at = ?
            WHERE node_name = ?
              AND ((? IS NULL AND visibility_json IS NULL) OR visibility_json = ?)`,
      args: [nextJson, now, node, rawBefore, rawBefore],
    });
    if (Number(upd.rowsAffected ?? 0) === 1) {
      const link = await readPeerLinkRow(db, node);
      return link ? { link, result } : null;
    }
    // Concurrent modification (or link removed) between SELECT and UPDATE — retry against fresh state.
  }
  throw new Error(`concurrent visibility update conflict on peer link "${node}"`);
}

export async function listPeerLinks(db: Client): Promise<PeerLinkRow[]> {
  if (!(await peerTablesExist(db))) return [];
  const selectSql = await peerLinkSelectSql(db);
  const result = await db.execute(`${selectSql}
    ORDER BY l.node_name ASC
  `);
  return result.rows.map(toPeerLinkRow);
}

export async function getPeerLink(db: Client, node: string): Promise<PeerLinkRow | undefined> {
  if (!(await peerTablesExist(db))) return undefined;
  return readPeerLinkRow(db, node);
}

export async function getPeerLinkByLinkId(
  db: Client,
  linkId: string,
): Promise<PeerLinkRow | undefined> {
  if (!(await peerTablesExist(db))) return undefined;
  const clean = linkId.trim();
  if (!clean) return undefined;
  return readPeerLinkRowByLinkId(db, clean);
}

export async function getRetiredPeerLabel(
  db: Client,
  label: string,
): Promise<PeerRetiredLabelRow | undefined> {
  const clean = label.trim().toLowerCase();
  if (!clean) return undefined;
  return readRetiredPeerLabel(db, clean);
}

export async function getPeerLinkByRemoteNodeId(
  db: Client,
  remoteNodeId: string,
): Promise<PeerLinkRow | undefined> {
  if (!(await peerTablesExist(db))) return undefined;
  const clean = remoteNodeId.trim().toLowerCase();
  if (!isValidNodeUuid(clean)) return undefined;
  return readPeerLinkRowByRemoteNodeId(db, clean);
}

/**
 * Atomically pin `remote_node_id` onto an existing `peer_links` row fenced by
 * `expectedGeneration`. Succeeds idempotently if already pinned to the exact same UUID;
 * fails closed with `PeerNodeIdMismatchError` if already pinned to a different UUID, and
 * `PeerNodeIdConflictError` if another link already owns `remoteNodeId`.
 */
export async function pinPeerRemoteNodeId(
  db: Client,
  input: {
    node: string;
    remoteNodeId: string;
    expectedGeneration?: number;
    now?: number;
  },
): Promise<boolean> {
  if (!(await peerTablesExist(db))) return false;
  const cleanNodeId = input.remoteNodeId.trim().toLowerCase();
  if (!isValidNodeUuid(cleanNodeId)) {
    throw new Error(`invalid peer remoteNodeId: ${input.remoteNodeId}`);
  }
  const ts = input.now ?? Date.now();
  try {
    const existingRes = await db.execute({
      sql: "SELECT generation, remote_node_id FROM gateway_peer_links WHERE node_name = ? LIMIT 1",
      args: [input.node],
    });
    const existing = existingRes.rows[0];
    if (!existing) {
      return false;
    }
    const currentGen = Number(existing.generation ?? 1);
    if (input.expectedGeneration !== undefined && currentGen !== input.expectedGeneration) {
      return false;
    }
    const currentNodeId = optionalString(existing.remote_node_id)?.toLowerCase();
    if (currentNodeId !== undefined) {
      if (currentNodeId !== cleanNodeId) {
        throw new PeerNodeIdMismatchError(input.node, currentNodeId, cleanNodeId);
      }
      return true;
    }
    const genClause = input.expectedGeneration !== undefined ? " AND generation = ?" : "";
    const args: Array<string | number> = [cleanNodeId, ts, input.node];
    if (input.expectedGeneration !== undefined) {
      args.push(input.expectedGeneration);
    }
    const updateRes = await db.execute({
      sql: `UPDATE gateway_peer_links
            SET remote_node_id = ?, updated_at = ?
            WHERE node_name = ? AND remote_node_id IS NULL${genClause}`,
      args,
    });
    if (Number(updateRes.rowsAffected ?? 0) === 0) {
      const recheckRes = await db.execute({
        sql: "SELECT generation, remote_node_id FROM gateway_peer_links WHERE node_name = ? LIMIT 1",
        args: [input.node],
      });
      const recheck = recheckRes.rows[0];
      if (!recheck) return false;
      if (
        input.expectedGeneration !== undefined &&
        Number(recheck.generation ?? 1) !== input.expectedGeneration
      ) {
        return false;
      }
      const racedId = optionalString(recheck.remote_node_id)?.toLowerCase();
      if (racedId !== undefined && racedId !== cleanNodeId) {
        throw new PeerNodeIdMismatchError(input.node, racedId, cleanNodeId);
      }
      return racedId === cleanNodeId;
    }
    return true;
  } catch (error) {
    if (error instanceof PeerNodeIdMismatchError) {
      throw error;
    }
    if (isPeerLinkUniqueConstraintError(error)) {
      const owner = await readPeerLinkRowByRemoteNodeId(db, cleanNodeId).catch(() => undefined);
      throw new PeerNodeIdConflictError(cleanNodeId, "existing_link", owner?.node);
    }
    throw error;
  }
}

export type RenamePeerLinkResult =
  | { ok: true; link: PeerLinkRow }
  | { ok: false; reason: "not_found" };

/**
 * Atomically rename a peer link's local label (`peer_links.node_name`) and cascade the new label
 * across `peer_remote_agents`, `peer_grants`, `peer_shared_threads`, `peer_thread_deliveries`,
 * and `peer_dm_deliveries` in ONE SQLite write transaction while preserving `wire_node_name`,
 * `remote_node_id`, and `generation`.
 */
export async function renamePeerLink(
  db: Client,
  input: {
    fromLabel: string;
    toLabel: string;
    localNodeName?: string;
    now?: number;
  },
): Promise<RenamePeerLinkResult> {
  const fromLabel = input.fromLabel.trim().toLowerCase();
  const toLabel = input.toLabel.trim().toLowerCase();
  if (!isValidNodeName(fromLabel)) {
    throw new Error(`invalid peer node name: ${input.fromLabel}`);
  }
  if (!isValidNodeName(toLabel)) {
    throw new Error(`invalid peer node label: ${input.toLabel}`);
  }
  if (!(await peerTablesExist(db))) {
    return { ok: false, reason: "not_found" };
  }
  const hasRetiredLabels = await peerRetiredLabelsTableExists(db);
  const hasDmOutbox = await peerDmOutboxTableExists(db);
  const cleanLocal = input.localNodeName?.trim().toLowerCase();
  const ts = input.now ?? Date.now();

  const tx = await db.transaction("write");
  try {
    const existingRes = await tx.execute({
      sql: "SELECT node_name, link_id, wire_node_name, remote_node_id FROM gateway_peer_links WHERE node_name = ? LIMIT 1",
      args: [fromLabel],
    });
    const existing = existingRes.rows[0];
    if (!existing) {
      await tx.rollback();
      return { ok: false, reason: "not_found" };
    }
    if (cleanLocal && toLabel === cleanLocal) {
      const suggestedAlias = await suggestAvailableNodeAlias(tx, toLabel, cleanLocal);
      await tx.rollback();
      throw new PeerNodeNameConflictError(toLabel, "local_node", suggestedAlias);
    }
    if (toLabel === fromLabel) {
      const row = await readPeerLinkRow(tx, fromLabel, hasDmOutbox);
      await tx.commit();
      return row ? { ok: true, link: row } : { ok: false, reason: "not_found" };
    }
    const existingLinkId = optionalString(existing.link_id) ?? fromLabel;
    const existingRemoteNodeId = optionalString(existing.remote_node_id)?.toLowerCase() ?? null;
    const conflictRes = await tx.execute({
      sql: "SELECT 1 FROM gateway_peer_links WHERE node_name = ? LIMIT 1",
      args: [toLabel],
    });
    const retiredTarget = hasRetiredLabels
      ? await checkRetiredLabelClaim(tx, toLabel, {
          forLinkId: existingLinkId,
          forRemoteNodeId: existingRemoteNodeId,
        })
      : { conflict: false, reclaim: false };
    if (conflictRes.rows.length > 0 || retiredTarget.conflict) {
      const suggestedAlias = await suggestAvailableNodeAlias(tx, toLabel, cleanLocal);
      await tx.rollback();
      throw new PeerNodeNameConflictError(toLabel, "existing_link", suggestedAlias);
    }
    if (retiredTarget.reclaim && hasRetiredLabels) {
      await tx.execute({
        sql: "DELETE FROM gateway_peer_retired_labels WHERE label = ?",
        args: [toLabel],
      });
    }

    const preservedWireName = optionalString(existing.wire_node_name) ?? fromLabel;
    if (hasRetiredLabels) {
      await tx.execute({
        sql: `INSERT INTO gateway_peer_retired_labels (label, link_id, remote_node_id, retired_at)
              VALUES (?, ?, ?, ?)
              ON CONFLICT(label) DO UPDATE SET
                link_id = excluded.link_id,
                remote_node_id = COALESCE(excluded.remote_node_id, gateway_peer_retired_labels.remote_node_id),
                retired_at = excluded.retired_at`,
        args: [fromLabel, existingLinkId, existingRemoteNodeId, ts],
      });
    }
    await tx.execute({
      sql: `UPDATE gateway_peer_links
            SET node_name = ?,
                link_id = COALESCE(NULLIF(trim(link_id), ''), ?),
                wire_node_name = COALESCE(wire_node_name, ?),
                updated_at = ?
            WHERE node_name = ?`,
      args: [toLabel, existingLinkId, preservedWireName, ts, fromLabel],
    });
    await tx.execute({
      sql: "UPDATE gateway_peer_remote_agents SET node_name = ? WHERE node_name = ?",
      args: [toLabel, fromLabel],
    });
    await tx.execute({
      sql: "UPDATE gateway_peer_grants SET node_name = ? WHERE node_name = ?",
      args: [toLabel, fromLabel],
    });
    await tx.execute({
      sql: "UPDATE gateway_peer_shared_threads SET node_name = ? WHERE node_name = ?",
      args: [toLabel, fromLabel],
    });
    await tx.execute({
      sql: "UPDATE gateway_peer_thread_deliveries SET peer_node = ? WHERE peer_node = ?",
      args: [toLabel, fromLabel],
    });
    await tx.execute({
      sql: "UPDATE gateway_peer_dm_deliveries SET peer_node = ? WHERE peer_node = ?",
      args: [toLabel, fromLabel],
    });
    if (hasDmOutbox) {
      await tx.execute({
        sql: "UPDATE gateway_peer_dm_outbox SET peer_node = ? WHERE peer_node = ?",
        args: [toLabel, fromLabel],
      });
    }

    await tx.commit();
  } catch (error) {
    if (error instanceof PeerNodeNameConflictError) {
      throw error;
    }
    await tx.rollback().catch(() => undefined);
    if (isPeerLinkUniqueConstraintError(error)) {
      const suggestedAlias = await suggestAvailableNodeAlias(db, toLabel, cleanLocal);
      throw new PeerNodeNameConflictError(toLabel, "existing_link", suggestedAlias);
    }
    throw error;
  }

  const updated = await readPeerLinkRow(db, toLabel, hasDmOutbox);
  if (!updated) {
    throw new Error(`failed to load peer link after rename: ${toLabel}`);
  }
  return { ok: true, link: updated };
}

export async function listPeerLinkSecrets(db: Client): Promise<PeerLinkSecretRecord[]> {
  if (!(await peerTablesExist(db))) return [];
  const result = await db.execute(`
    SELECT node_name, link_id, wire_node_name, url, direction, mode, approval_state, owner_name, fingerprint, generation,
           protocol_version, visibility_json, token_hash, token_secret, status, roster_synced, roster_revision, remote_node_id
    FROM gateway_peer_links
    WHERE typeof(protocol_version) = 'integer' AND protocol_version >= ${MIN_LINK_PROTOCOL_VERSION}
    ORDER BY node_name ASC
  `);
  return result.rows.map((row) => ({
    node: String(row.node_name),
    linkId: optionalString(row.link_id) ?? String(row.node_name),
    wireNodeName: optionalString(row.wire_node_name) ?? String(row.node_name),
    url: optionalString(row.url),
    direction: String(row.direction) === "outbound" ? "outbound" : "inbound",
    mode: parsePeerLinkMode(row.mode),
    approvalState: parsePeerLinkApprovalState(row.approval_state),
    ownerName: optionalString(row.owner_name),
    fingerprint: optionalString(row.fingerprint),
    generation: Number(row.generation ?? 1),
    protocolVersion: Number(row.protocol_version ?? 1),
    visibility: readPeerVisibility(row.visibility_json),
    tokenHash: String(row.token_hash),
    tokenSecret: optionalString(row.token_secret),
    status: parsePeerLinkStatus(row.status),
    rosterSynced: Number(row.roster_synced ?? 0) !== 0,
    rosterRevision: Number(row.roster_revision ?? 0),
    remoteNodeId: optionalString(row.remote_node_id),
  }));
}

export async function setPeerLinkApproval(
  db: Client,
  node: string,
  approvalState: PeerLinkApprovalState,
  options: { expectedGeneration?: number; now?: number } = {},
): Promise<PeerLinkRow | undefined> {
  if (!(await peerTablesExist(db))) return undefined;
  const ts = options.now ?? Date.now();
  const genClause = options.expectedGeneration !== undefined ? " AND generation = ?" : "";
  const args: Array<string | number> = [approvalState, ts, node];
  if (options.expectedGeneration !== undefined) {
    args.push(options.expectedGeneration);
  }
  const res = await db.execute({
    sql: `UPDATE gateway_peer_links
          SET approval_state = ?, updated_at = ?
          WHERE node_name = ? AND typeof(protocol_version) = 'integer' AND protocol_version >= ${MIN_LINK_PROTOCOL_VERSION}${genClause}`,
    args,
  });
  if (Number(res.rowsAffected ?? 0) === 0) return undefined;
  return getPeerLink(db, node);
}

export async function setPeerLinkMetadata(
  db: Client,
  node: string,
  input: {
    ownerName?: string;
    fingerprint?: string;
    remoteNexusVersion?: string;
    wireNodeName?: string;
    approvalState?: PeerLinkApprovalState;
    mode?: PeerLinkMode;
    expectedGeneration?: number;
    now?: number;
  },
): Promise<boolean> {
  if (!(await peerTablesExist(db))) return false;
  const ts = input.now ?? Date.now();
  const sets: string[] = ["updated_at = ?"];
  const args: Array<string | number | null> = [ts];
  if (input.ownerName !== undefined) {
    sets.push("owner_name = ?");
    args.push(input.ownerName.trim() || null);
  }
  if (input.fingerprint !== undefined) {
    sets.push("fingerprint = ?");
    args.push(input.fingerprint.trim() || null);
  }
  if (input.remoteNexusVersion !== undefined) {
    sets.push("remote_nexus_version = ?");
    args.push(input.remoteNexusVersion.trim() || null);
  }
  if (input.wireNodeName !== undefined && input.wireNodeName.trim()) {
    sets.push("wire_node_name = ?");
    args.push(input.wireNodeName.trim());
  }
  if (input.approvalState !== undefined) {
    sets.push("approval_state = ?");
    args.push(input.approvalState);
  }
  if (input.mode !== undefined) {
    sets.push("mode = ?");
    args.push(input.mode);
  }
  const genClause = input.expectedGeneration !== undefined ? " AND generation = ?" : "";
  args.push(node);
  if (input.expectedGeneration !== undefined) {
    args.push(input.expectedGeneration);
  }
  const res = await db.execute({
    sql: `UPDATE gateway_peer_links SET ${sets.join(", ")} WHERE node_name = ? AND typeof(protocol_version) = 'integer' AND protocol_version >= ${MIN_LINK_PROTOCOL_VERSION}${genClause}`,
    args,
  });
  return Number(res.rowsAffected ?? 0) > 0;
}

/** Upgrade only pending inbound rows proven to have been created by a consumed invite.
 * Token, mode and creation timestamp bind the old row to that exact consumption; refused rows,
 * revoked invites, rotated tokens and unrelated manually pending links remain unchanged.
 */
export async function approveConsumedPeerInviteLinks(db: Client, now = Date.now()): Promise<void> {
  if (!(await peerTablesExist(db))) return;
  await db.execute({
    sql: `UPDATE gateway_peer_links SET approval_state = 'approved', updated_at = ?
          WHERE direction = 'inbound' AND approval_state = 'pending' AND typeof(protocol_version) = 'integer' AND protocol_version >= ${MIN_LINK_PROTOCOL_VERSION}
            AND EXISTS (
              SELECT 1 FROM gateway_peer_invites AS invite
              WHERE invite.token_hash = gateway_peer_links.token_hash
                AND invite.mode = gateway_peer_links.mode
                AND invite.consumed_at = gateway_peer_links.created_at
                AND invite.revoked_at IS NULL
                AND typeof(invite.protocol_version) = 'integer' AND invite.protocol_version >= ${MIN_LINK_PROTOCOL_VERSION}
            )`,
    args: [now],
  });
}

/**
 * Authenticate an inbound peer bearer token against either:
 * 1. An existing `peer_links` slot (strictly matching `claimedNode` when supplied), OR
 * 2. A valid, unrevoked, unexpired single-use `peer_invites` slot, which is atomically
 *    consumed and promoted into an approved durable `peer_links` row.
 */
export async function authenticateInboundPeerToken(
  db: Client,
  token: string,
  claimedNode?: string,
  now = Date.now(),
  localNodeName?: string,
  options: { claimedNodeId?: string; localNodeId?: string } = {},
): Promise<PeerLinkSecretRecord | null> {
  const removed = await findRemovedPeerLinkByToken(db, token);
  if (removed) {
    throw new PeerLinkRemovedError("link_removed", removed.linkId, removed.remoteNodeId);
  }
  await approveConsumedPeerInviteLinks(db, now);
  const candidates = await listPeerLinkSecrets(db);
  for (const link of candidates) {
    if (!verifyPeerTokenHash(token, link.tokenHash)) continue;
    // Strict configured peer identity binding: compare against the peer's wire node name
    // (falling back to local label for legacy rows) so locally aliased/renamed links keep
    // authenticating seamlessly across reconnects.
    if (claimedNode && link.wireNodeName !== claimedNode) {
      const pinnedNodeId = link.remoteNodeId?.trim().toLowerCase();
      const claimedId = options.claimedNodeId?.trim().toLowerCase();
      if (!pinnedNodeId || !claimedId || claimedId !== pinnedNodeId) {
        return null;
      }
    }
    return link;
  }

  // Fallback: single-use expiring invite redemption.
  return consumeInboundPeerInvite(db, token, claimedNode, now, localNodeName, options);
}

/**
 * Update link status ONLY when the stored link generation matches `expectedGeneration`.
 * Reconnect/disconnect always resets `roster_synced = 0` and `roster_revision = 0` so
 * cached remote rows stay `unreachable` until a fresh snapshot commits on the live link.
 */
export async function setPeerLinkStatus(
  db: Client,
  node: string,
  status: PeerLinkStatus,
  options: {
    expectedGeneration?: number;
    remoteNodeId?: string;
    lastError?: string | null;
    resetRosterSync?: boolean;
    now?: number;
  } = {},
): Promise<boolean> {
  const ts = options.now ?? Date.now();
  const connectedAt = status === "connected" ? ts : null;
  const disconnectedAt = status === "disconnected" || status === "error" ? ts : null;
  const resetSync =
    options.resetRosterSync !== undefined
      ? options.resetRosterSync
      : status !== "connected";
  const genClause = options.expectedGeneration !== undefined ? " AND generation = ?" : "";
  const args: Array<string | number | null> = [
    status,
    resetSync ? 0 : 1,
    resetSync ? 0 : 1,
    options.remoteNodeId ?? null,
    connectedAt,
    disconnectedAt,
    status === "connected" || options.lastError === null ? 1 : 0,
    options.lastError ?? null,
    ts,
    node,
  ];
  if (options.expectedGeneration !== undefined) {
    args.push(options.expectedGeneration);
  }
  const res = await db.execute({
    sql: `UPDATE gateway_peer_links
          SET status = ?,
              roster_synced = CASE WHEN ? = 0 THEN 0 ELSE roster_synced END,
              roster_revision = CASE WHEN ? = 0 THEN 0 ELSE roster_revision END,
              remote_node_id = COALESCE(?, remote_node_id),
              last_connected_at = COALESCE(?, last_connected_at),
              last_disconnected_at = COALESCE(?, last_disconnected_at),
              last_error = CASE WHEN ? THEN NULL ELSE COALESCE(?, last_error) END,
              updated_at = ?
          WHERE node_name = ? AND typeof(protocol_version) = 'integer' AND protocol_version >= ${MIN_LINK_PROTOCOL_VERSION}${genClause}`,
    args,
  });
  return Number(res.rowsAffected ?? 0) > 0;
}

/** Record a replacement disconnect timestamp without altering the successor connection's status. */
export async function recordPeerLinkDisconnectedAt(
  db: Client,
  node: string,
  options: { expectedGeneration?: number; now?: number } = {},
): Promise<boolean> {
  const ts = options.now ?? Date.now();
  const genClause = options.expectedGeneration !== undefined ? " AND generation = ?" : "";
  const args: Array<string | number> = [ts, ts, node];
  if (options.expectedGeneration !== undefined) {
    args.push(options.expectedGeneration);
  }
  const res = await db.execute({
    sql: `UPDATE gateway_peer_links
          SET last_disconnected_at = MAX(COALESCE(last_disconnected_at, 0), ?),
              updated_at = MAX(updated_at, ?)
          WHERE node_name = ? AND typeof(protocol_version) = 'integer' AND protocol_version >= ${MIN_LINK_PROTOCOL_VERSION}${genClause}`,
    args,
  });
  return Number(res.rowsAffected ?? 0) > 0;
}

export async function markAllPeerLinksDisconnected(db: Client, now = Date.now()): Promise<void> {
  if (!(await peerTablesExist(db))) return;
  await db.execute({
    sql: `UPDATE gateway_peer_links
          SET status = 'disconnected',
              roster_synced = 0,
              roster_revision = 0,
              last_disconnected_at = CASE
                WHEN status = 'connected'
                  OR last_disconnected_at IS NULL
                  OR (last_connected_at IS NOT NULL AND last_disconnected_at < last_connected_at)
                THEN ?
                ELSE last_disconnected_at
              END,
              updated_at = ?
          WHERE typeof(protocol_version) = 'integer' AND protocol_version >= ${MIN_LINK_PROTOCOL_VERSION}
            AND (status <> 'disconnected' OR roster_synced <> 0 OR roster_revision <> 0)`,
    args: [now, now],
  });
}

export async function isPeerTokenHashRemoved(
  db: Pick<Client, "execute">,
  tokenHash: string,
): Promise<boolean> {
  if (!(await peerRemovedLinksTableExists(db))) return false;
  const clean = tokenHash.trim().toLowerCase();
  if (!clean) return false;
  const res = await db.execute({
    sql: "SELECT 1 FROM gateway_peer_removed_links WHERE token_hash = ? LIMIT 1",
    args: [clean],
  });
  return res.rows.length > 0;
}

export async function findRemovedPeerLinkByToken(
  db: Pick<Client, "execute">,
  token: string,
): Promise<RemovedPeerLinkRecord | null> {
  if (!(await peerRemovedLinksTableExists(db))) return null;
  const candidates = await db.execute({
    sql: `SELECT link_id, token_hash, remote_node_id, node_label, origin_node_id, removed_by, reason, removed_at
          FROM gateway_peer_removed_links
          ORDER BY removed_at DESC`,
  });
  for (const row of candidates.rows) {
    if (verifyPeerTokenHash(token, String(row.token_hash))) {
      return toRemovedPeerLinkRecord(row);
    }
  }
  return null;
}

export async function getLatestRemovedPeerByRemoteNodeId(
  db: Pick<Client, "execute">,
  remoteNodeId: string,
): Promise<RemovedPeerLinkRecord | null> {
  if (!(await peerRemovedLinksTableExists(db))) return null;
  const clean = remoteNodeId.trim().toLowerCase();
  if (!isValidNodeUuid(clean)) return null;
  const res = await db.execute({
    sql: `SELECT link_id, token_hash, remote_node_id, node_label, origin_node_id, removed_by, reason, removed_at
          FROM gateway_peer_removed_links
          WHERE remote_node_id = ?
          ORDER BY removed_at DESC, link_id ASC
          LIMIT 1`,
    args: [clean],
  });
  const row = res.rows[0];
  return row ? toRemovedPeerLinkRecord(row) : null;
}

function toRemovedPeerLinkRecord(row: Row): RemovedPeerLinkRecord {
  return {
    linkId: String(row.link_id),
    tokenHash: String(row.token_hash),
    remoteNodeId: optionalString(row.remote_node_id)?.toLowerCase(),
    nodeLabel: String(row.node_label),
    originNodeId: optionalString(row.origin_node_id)?.toLowerCase(),
    removedBy: optionalString(row.removed_by),
    reason: optionalString(row.reason),
    removedAt: Number(row.removed_at ?? 0),
  };
}

export async function removePeerLinkPermanently(
  db: Client,
  node: string,
  options: {
    actorKind?: "local_admin" | "peer_notice" | "owner_sync";
    actorId?: string | null;
    reason?: string | null;
    originNodeId?: string | null;
    expectedGeneration?: number;
    expectedLinkId?: string | null;
    now?: number;
  } = {},
): Promise<RemovePeerLinkResult> {
  const normalized = node.trim().toLowerCase();
  if (!(await peerTablesExist(db))) {
    return { removed: false, tombstoned: false, node: normalized };
  }
  const hasRetiredLabels = await peerRetiredLabelsTableExists(db);
  const hasRemovedLinks = await peerRemovedLinksTableExists(db);
  const hasDmOutbox = await peerDmOutboxTableExists(db);
  const now = options.now ?? Date.now();
  const actorKind = options.actorKind ?? "local_admin";
  const actorId = options.actorId?.trim() || null;
  const removedBy = actorId ? `${actorKind}:${actorId}` : actorKind;
  const reason = options.reason?.trim().slice(0, 256) || null;
  const originNodeId =
    options.originNodeId && isValidNodeUuid(options.originNodeId)
      ? options.originNodeId.trim().toLowerCase()
      : null;

  const tx = await db.transaction("write");
  try {
    const existingRes = await tx.execute({
      sql: "SELECT link_id, generation, token_hash, remote_node_id FROM gateway_peer_links WHERE node_name = ? LIMIT 1",
      args: [normalized],
    });
    const existing = existingRes.rows[0];
    if (!existing) {
      await tx.rollback();
      return { removed: false, tombstoned: false, node: normalized };
    }
    const existingLinkId = optionalString(existing.link_id) ?? normalized;
    const existingGeneration = Number(existing.generation);
    if (
      (options.expectedGeneration !== undefined && existingGeneration !== options.expectedGeneration) ||
      (options.expectedLinkId && existingLinkId !== options.expectedLinkId)
    ) {
      await tx.rollback();
      return { removed: false, tombstoned: false, node: normalized };
    }
    const existingTokenHash = String(existing.token_hash ?? "").trim().toLowerCase();
    const existingRemoteNodeId = optionalString(existing.remote_node_id)?.toLowerCase() ?? null;

    let tombstoned = false;
    if (hasRemovedLinks && existingTokenHash) {
      await tx.execute({
        sql: `INSERT INTO gateway_peer_removed_links
                (link_id, token_hash, remote_node_id, node_label, origin_node_id, removed_by, reason, removed_at)
              VALUES (?, ?, ?, ?, ?, ?, ?, ?)
              ON CONFLICT(link_id) DO NOTHING`,
        args: [
          existingLinkId,
          existingTokenHash,
          existingRemoteNodeId,
          normalized,
          originNodeId,
          removedBy,
          reason,
          now,
        ],
      });
      tombstoned = true;
    }

    if (hasRetiredLabels) {
      await tx.execute({
        sql: `INSERT INTO gateway_peer_retired_labels (label, link_id, remote_node_id, retired_at)
              VALUES (?, ?, ?, ?)
              ON CONFLICT(label) DO UPDATE SET
                link_id = excluded.link_id,
                remote_node_id = COALESCE(excluded.remote_node_id, gateway_peer_retired_labels.remote_node_id),
                retired_at = excluded.retired_at`,
        args: [normalized, existingLinkId, existingRemoteNodeId, now],
      });
    }
    await tx.execute({
      sql: "DELETE FROM gateway_peer_remote_agents WHERE node_name = ?",
      args: [normalized],
    });
    await tx.execute({
      sql: "DELETE FROM gateway_peer_shared_threads WHERE node_name = ?",
      args: [normalized],
    });
    await tx.execute({
      sql: "DELETE FROM gateway_peer_thread_deliveries WHERE peer_node = ?",
      args: [normalized],
    });
    await tx.execute({
      sql: "DELETE FROM gateway_peer_dm_deliveries WHERE peer_node = ?",
      args: [normalized],
    });
    if (hasDmOutbox) {
      await tx.execute({
        sql: "DELETE FROM gateway_peer_dm_outbox WHERE peer_node = ?",
        args: [normalized],
      });
    }
    await tx.execute({
      sql: "DELETE FROM gateway_peer_grants WHERE node_name = ?",
      args: [normalized],
    });
    const res = await tx.execute({
      sql: "DELETE FROM gateway_peer_links WHERE node_name = ?",
      args: [normalized],
    });
    await tx.commit();
    const removed = Number(res.rowsAffected ?? 0) > 0;
    return {
      removed,
      tombstoned: removed && tombstoned,
      node: normalized,
      linkId: existingLinkId,
      remoteNodeId: existingRemoteNodeId ?? undefined,
      removedAt: now,
      removedBy,
      reason: reason ?? undefined,
    };
  } catch (error) {
    await tx.rollback().catch(() => undefined);
    throw error;
  }
}

export async function deletePeerLink(db: Client, node: string): Promise<boolean> {
  const result = await removePeerLinkPermanently(db, node);
  return result.removed;
}

/**
 * Replace the projected agent roster for one connected peer node atomically, fenced by
 * both the current link generation AND strictly monotonic snapshot revision ordering.
 * Returns `false` if the link was rotated/deleted or the snapshot revision is stale.
 */
const MAX_ROSTER_CAS_ATTEMPTS = 16;

export async function replacePeerRemoteAgents(
  db: Client,
  node: string,
  agents: readonly PeerAgentSnapshot[],
  options: {
    expectedGeneration?: number;
    revision?: number;
    now?: number;
  } = {},
): Promise<boolean> {
  const now = options.now ?? Date.now();
  const maxAttempts = options.revision !== undefined ? 1 : MAX_ROSTER_CAS_ATTEMPTS;

  for (let attempt = 0; attempt < maxAttempts; attempt += 1) {
    const linkRes = await db.execute({
      sql: `SELECT generation, status, roster_synced, roster_revision
            FROM gateway_peer_links
            WHERE node_name = ?
              AND typeof(protocol_version) = 'integer'
              AND protocol_version >= ${MIN_LINK_PROTOCOL_VERSION}
            LIMIT 1`,
      args: [node],
    });
    const linkRow = linkRes.rows[0];
    if (!linkRow) return false;
    const currentGen = Number(linkRow.generation ?? 1);
    if (options.expectedGeneration !== undefined && currentGen !== options.expectedGeneration) {
      return false;
    }
    const alreadySynced = Number(linkRow.roster_synced ?? 0) !== 0;
    const currentRev = Number(linkRow.roster_revision ?? 0);
    const nextRev = options.revision ?? currentRev + 1;
    if (alreadySynced && nextRev <= currentRev) {
      return false;
    }

    // Fence every statement inside one atomic write batch using a negative sentinel nonce on
    // `roster_revision`. If a concurrent newer/equal revision or generation change won first,
    // Statement 0 matches 0 rows, so every upsert, delete, and finalization becomes a strict
    // SQL no-op (never retaining stale agents or regressing `roster_revision`).
    const fenceNonce = -randomInt(1, 0x7fffffff);
    const stmts: InStatement[] = [
      {
        sql: `UPDATE gateway_peer_links
              SET roster_synced = 1,
                  roster_revision = ?,
                  updated_at = ?
              WHERE node_name = ?
                AND typeof(protocol_version) = 'integer'
                AND protocol_version >= ${MIN_LINK_PROTOCOL_VERSION}
                AND generation = ?
                AND (roster_synced = 0 OR (roster_revision >= 0 AND roster_revision < ?))`,
        args: [fenceNonce, now, node, currentGen, nextRev],
      },
    ];

    const keepIds: string[] = [];
    for (const agent of agents) {
      keepIds.push(agent.agentId);
      const modelReportJson = agent.modelReport === undefined ? null : JSON.stringify(agent.modelReport);
      const modelReportRevision =
        agent.modelReport === undefined
          ? null
          : (agent.modelReportRevision ?? 1);
      stmts.push({
        sql: `INSERT INTO gateway_peer_remote_agents
              (node_name, agent_id, remote_name, session_id, runtime_id, harness, mode,
               transport, cwd, tier, presence, active, current_work,
               model_report_revision, model_report_json,
               started_at, stopped_at, last_heartbeat, updated_at)
              SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
              WHERE EXISTS (
                SELECT 1 FROM gateway_peer_links
                WHERE node_name = ?
                  AND generation = ?
                  AND roster_revision = ?
              )
              ON CONFLICT(node_name, agent_id) DO UPDATE SET
                remote_name = excluded.remote_name,
                session_id = excluded.session_id,
                runtime_id = excluded.runtime_id,
                harness = excluded.harness,
                mode = excluded.mode,
                transport = excluded.transport,
                cwd = excluded.cwd,
                tier = excluded.tier,
                presence = excluded.presence,
                active = excluded.active,
                current_work = excluded.current_work,
                model_report_revision = excluded.model_report_revision,
                model_report_json = excluded.model_report_json,
                started_at = CASE
                  WHEN gateway_peer_remote_agents.session_id IS NOT NULL
                   AND excluded.session_id IS NOT NULL
                   AND gateway_peer_remote_agents.session_id = excluded.session_id
                   AND gateway_peer_remote_agents.started_at > 0
                  THEN gateway_peer_remote_agents.started_at
                  ELSE excluded.started_at
                END,
                stopped_at = excluded.stopped_at,
                last_heartbeat = excluded.last_heartbeat,
                updated_at = excluded.updated_at`,
        args: [
          node,
          agent.agentId,
          agent.name,
          agent.sessionId ?? null,
          agent.runtimeId ?? null,
          agent.harness,
          agent.mode,
          agent.transport ?? null,
          agent.cwd ?? null,
          agent.tier ?? "agent",
          agent.presence,
          agent.active ? 1 : 0,
          agent.currentWork ?? null,
          modelReportRevision,
          modelReportJson,
          agent.startedAt,
          agent.stoppedAt ?? null,
          agent.lastHeartbeat ?? null,
          agent.updatedAt || now,
          node,
          currentGen,
          fenceNonce,
        ],
      });
    }

    if (keepIds.length === 0) {
      stmts.push({
        sql: `DELETE FROM gateway_peer_remote_agents
              WHERE node_name = ?
                AND EXISTS (
                  SELECT 1 FROM gateway_peer_links
                  WHERE node_name = ?
                    AND generation = ?
                    AND roster_revision = ?
                )`,
        args: [node, node, currentGen, fenceNonce],
      });
    } else {
      const placeholders = keepIds.map(() => "?").join(", ");
      stmts.push({
        sql: `DELETE FROM gateway_peer_remote_agents
              WHERE node_name = ?
                AND agent_id NOT IN (${placeholders})
                AND EXISTS (
                  SELECT 1 FROM gateway_peer_links
                  WHERE node_name = ?
                    AND generation = ?
                    AND roster_revision = ?
                )`,
        args: [node, ...keepIds, node, currentGen, fenceNonce],
      });
    }

    stmts.push({
      sql: `UPDATE gateway_peer_links
            SET roster_revision = ?
            WHERE node_name = ?
              AND generation = ?
              AND roster_revision = ?`,
      args: [nextRev, node, currentGen, fenceNonce],
    });

    const results = await db.batch(stmts, "write");
    if (Number(results[0]?.rowsAffected ?? 0) > 0) {
      return true;
    }
    // Fence rejected (stale revision or generation conflict). Explicit revision callers reject
    // immediately; implicit revision callers retry against the updated revision.
  }
  return false;
}

export async function listProjectedRemoteAgents(
  db: Client,
  options: { node?: string } = {},
): Promise<ProjectedRemoteAgentRow[]> {
  if (!(await peerTablesExist(db))) return [];
  const result = options.node
    ? await db.execute({
        sql: `SELECT r.*, l.status AS link_status, l.roster_synced AS link_roster_synced
              FROM gateway_peer_remote_agents r
              INNER JOIN gateway_peer_links l ON l.node_name = r.node_name
              WHERE r.node_name = ?
              ORDER BY r.remote_name ASC, r.node_name ASC, r.agent_id ASC`,
        args: [options.node],
      })
    : await db.execute(`
        SELECT r.*, l.status AS link_status, l.roster_synced AS link_roster_synced
        FROM gateway_peer_remote_agents r
        INNER JOIN gateway_peer_links l ON l.node_name = r.node_name
        ORDER BY r.remote_name ASC, r.node_name ASC, r.agent_id ASC
      `);
  return result.rows.map(toProjectedRemoteAgentRow);
}

/** Resolve a projected remote agent by exact home-minted `agentId` or qualified `name@node`. */
export async function findProjectedRemoteAgent(
  db: Client,
  idOrQualifiedName: string,
  node?: string,
): Promise<ProjectedRemoteAgentRow | undefined> {
  if (!(await peerTablesExist(db))) return undefined;
  const normalizedNode = node?.trim().toLowerCase() || undefined;
  const qualified = parseQualifiedRemoteAddress(idOrQualifiedName);
  if (qualified) {
    if (normalizedNode && qualified.node !== normalizedNode) {
      return undefined;
    }
    const result = await db.execute({
      sql: `SELECT r.*, l.status AS link_status, l.roster_synced AS link_roster_synced
            FROM gateway_peer_remote_agents r
            INNER JOIN gateway_peer_links l ON l.node_name = r.node_name
            WHERE r.node_name = ? AND lower(r.remote_name) = lower(?)
            ORDER BY r.updated_at DESC
            LIMIT 2`,
      args: [qualified.node, qualified.name],
    });
    if (result.rows.length > 1) {
      throw new Error(`ambiguous remote agent ${JSON.stringify(idOrQualifiedName)}; address by agentId`);
    }
    return result.rows[0] ? toProjectedRemoteAgentRow(result.rows[0]) : undefined;
  }
  const byId = normalizedNode
    ? await db.execute({
        sql: `SELECT r.*, l.status AS link_status, l.roster_synced AS link_roster_synced
              FROM gateway_peer_remote_agents r
              INNER JOIN gateway_peer_links l ON l.node_name = r.node_name
              WHERE r.node_name = ? AND r.agent_id = ?
              LIMIT 1`,
        args: [normalizedNode, idOrQualifiedName],
      })
    : await db.execute({
        sql: `SELECT r.*, l.status AS link_status, l.roster_synced AS link_roster_synced
              FROM gateway_peer_remote_agents r
              INNER JOIN gateway_peer_links l ON l.node_name = r.node_name
              WHERE r.agent_id = ?
              LIMIT 2`,
        args: [idOrQualifiedName],
      });
  if (byId.rows.length > 1) {
    throw new Error(`ambiguous remote agent id ${JSON.stringify(idOrQualifiedName)}`);
  }
  return byId.rows[0] ? toProjectedRemoteAgentRow(byId.rows[0]) : undefined;
}

export async function findProjectedRemoteAgentBySession(
  db: Client,
  sessionId: string,
  node?: string,
): Promise<ProjectedRemoteAgentRow | undefined> {
  if (!(await peerTablesExist(db))) return undefined;
  const result = node
    ? await db.execute({
        sql: `SELECT r.*, l.status AS link_status, l.roster_synced AS link_roster_synced
              FROM gateway_peer_remote_agents r
              INNER JOIN gateway_peer_links l ON l.node_name = r.node_name
              WHERE r.node_name = ? AND (r.session_id = ? OR r.runtime_id = ?)
              LIMIT 1`,
        args: [node, sessionId, sessionId],
      })
    : await db.execute({
        sql: `SELECT r.*, l.status AS link_status, l.roster_synced AS link_roster_synced
              FROM gateway_peer_remote_agents r
              INNER JOIN gateway_peer_links l ON l.node_name = r.node_name
              WHERE r.session_id = ? OR r.runtime_id = ?
              LIMIT 2`,
        args: [sessionId, sessionId],
      });
  if (result.rows.length > 1) {
    throw new Error(`ambiguous remote session ${JSON.stringify(sessionId)}; specify node`);
  }
  return result.rows[0] ? toProjectedRemoteAgentRow(result.rows[0]) : undefined;
}

// ── shared threads ─────────────────────────────────────────────────────────────

export async function listPeerSharedThreads(
  db: Client,
  node?: string,
): Promise<PeerSharedThreadRow[]> {
  if (!(await peerTablesExist(db))) return [];
  const result = node
    ? await db.execute({
        sql: "SELECT thread_name, node_name, thread_id, remote_thread_id, created_at FROM gateway_peer_shared_threads WHERE node_name = ? AND unshared_at IS NULL ORDER BY thread_name ASC",
        args: [node],
      })
    : await db.execute(
        "SELECT thread_name, node_name, thread_id, remote_thread_id, created_at FROM gateway_peer_shared_threads WHERE unshared_at IS NULL ORDER BY thread_name ASC, node_name ASC",
      );
  return result.rows.map((row) => ({
    threadName: String(row.thread_name),
    node: String(row.node_name),
    threadId: optionalString(row.thread_id),
    remoteThreadId: optionalString(row.remote_thread_id),
    createdAt: Number(row.created_at),
  }));
}

export async function getPeerSharedThread(
  db: Client,
  threadName: string,
  node: string,
): Promise<PeerSharedThreadRow | undefined> {
  if (!(await peerTablesExist(db))) return undefined;
  const res = await db.execute({
    sql: "SELECT thread_name, node_name, thread_id, remote_thread_id, created_at FROM gateway_peer_shared_threads WHERE thread_name = ? AND node_name = ? AND unshared_at IS NULL LIMIT 1",
    args: [threadName, node],
  });
  const row = res.rows[0];
  if (!row) return undefined;
  return {
    threadName: String(row.thread_name),
    node: String(row.node_name),
    threadId: optionalString(row.thread_id),
    remoteThreadId: optionalString(row.remote_thread_id),
    createdAt: Number(row.created_at),
  };
}

/**
 * Look up a permanently unshared tombstone for `(threadName, node)`.
 * Once a thread is unshared on a link, it can never be re-shared under the same name on that link
 * (both sides refuse `409 thread_unshared` and direct callers to share a new thread instead).
 */
export async function getPriorSharedThread(
  db: Client,
  threadName: string,
  node: string,
): Promise<(PeerSharedThreadRow & { unsharedAt: number }) | undefined> {
  if (!(await peerTablesExist(db))) return undefined;
  const res = await db.execute({
    sql: "SELECT thread_name, node_name, thread_id, remote_thread_id, unshared_at, created_at FROM gateway_peer_shared_threads WHERE thread_name = ? AND node_name = ? AND unshared_at IS NOT NULL LIMIT 1",
    args: [threadName, node],
  });
  const row = res.rows[0];
  if (!row) return undefined;
  return {
    threadName: String(row.thread_name),
    node: String(row.node_name),
    threadId: optionalString(row.thread_id),
    remoteThreadId: optionalString(row.remote_thread_id),
    unsharedAt: Number(row.unshared_at),
    createdAt: Number(row.created_at),
  };
}

export async function listPriorSharedThreadsForPeer(
  db: Client,
  node: string,
): Promise<string[]> {
  if (!(await peerTablesExist(db))) return [];
  const res = await db.execute({
    sql: "SELECT thread_name FROM gateway_peer_shared_threads WHERE node_name = ? AND unshared_at IS NOT NULL ORDER BY thread_name ASC",
    args: [node],
  });
  return res.rows.map((row) => String(row.thread_name));
}

export async function shareThreadWithPeer(
  db: Client,
  threadName: string,
  node: string,
  now = Date.now(),
  threadId?: string,
  remoteThreadId?: string,
  options: { updateRemoteThreadId?: boolean } = {},
): Promise<void> {
  const remoteUpdateExpr = options.updateRemoteThreadId
    ? "COALESCE(excluded.remote_thread_id, gateway_peer_shared_threads.remote_thread_id)"
    : "COALESCE(gateway_peer_shared_threads.remote_thread_id, excluded.remote_thread_id)";
  await db.execute({
    sql: `INSERT INTO gateway_peer_shared_threads (thread_name, node_name, thread_id, remote_thread_id, unshared_at, created_at)
          VALUES (?, ?, ?, ?, NULL, ?)
          ON CONFLICT(thread_name, node_name) DO UPDATE SET
            thread_id = COALESCE(gateway_peer_shared_threads.thread_id, excluded.thread_id),
            remote_thread_id = ${remoteUpdateExpr}
          WHERE gateway_peer_shared_threads.unshared_at IS NULL`,
    args: [threadName, node, threadId ?? null, remoteThreadId ?? null, now],
  });
}

export interface CommitFencedPeerThreadShareInput {
  node: string;
  threadName: string;
  expectedGeneration: number;
  expectedLocalThreadId: string;
  daemonVerifiedThreadId?: string;
  remoteThreadId: string;
  /** @deprecated Ignored; grants no longer authorize messaging. */
  requireActiveGrant?: boolean;
  /** @deprecated Ignored; grants no longer authorize messaging. */
  hadExistingGrant?: boolean;
  expectedLinkMode?: PeerLinkMode;
  now?: number;
}

/**
 * Atomically fence and commit a shared-thread binding. Link rotation, refusal, unsharing,
 * mode changes, and thread replacement cannot race validation and persistence.
 */
export async function commitFencedPeerThreadShare(
  db: Client,
  input: CommitFencedPeerThreadShareInput,
): Promise<{ ok: true } | { ok: false; reason: string }> {
  const ts = input.now ?? Date.now();
  const tx = await db.transaction("write");
  try {
    const linkRes = await tx.execute({
      sql: "SELECT mode, approval_state, generation FROM gateway_peer_links WHERE node_name = ? LIMIT 1",
      args: [input.node],
    });
    const linkRow = linkRes.rows[0];
    if (
      !linkRow ||
      parsePeerLinkApprovalState(linkRow.approval_state) !== "approved" ||
      Number(linkRow.generation ?? 1) !== input.expectedGeneration
    ) {
      await tx.rollback();
      return { ok: false, reason: "link_invalidated" };
    }
    const linkMode = parsePeerLinkMode(linkRow.mode);
    if (input.expectedLinkMode !== undefined && linkMode !== input.expectedLinkMode) {
      await tx.rollback();
      return { ok: false, reason: "link_invalidated" };
    }

    const tombRes = await tx.execute({
      sql: "SELECT 1 FROM gateway_peer_shared_threads WHERE thread_name = ? AND node_name = ? AND unshared_at IS NOT NULL LIMIT 1",
      args: [input.threadName, input.node],
    });
    if (tombRes.rows.length > 0) {
      await tx.rollback();
      return { ok: false, reason: "thread_unshared" };
    }

    const threadRes = await tx.execute({
      sql: "SELECT thread_id FROM core_shared_threads_v1 WHERE name = ? AND archived_at IS NULL LIMIT 1",
      args: [input.threadName],
    });
    const liveThreadId = optionalString(threadRes.rows[0]?.thread_id);
    const effectiveThreadId =
      liveThreadId ??
      (input.daemonVerifiedThreadId === input.expectedLocalThreadId
        ? input.daemonVerifiedThreadId
        : undefined);
    if (!effectiveThreadId || effectiveThreadId !== input.expectedLocalThreadId) {
      await tx.rollback();
      return { ok: false, reason: "thread_identity_mismatch" };
    }

    const existingShareRes = await tx.execute({
      sql: `SELECT thread_id, remote_thread_id
            FROM gateway_peer_shared_threads
            WHERE thread_name = ? AND node_name = ? AND unshared_at IS NULL
            LIMIT 1`,
      args: [input.threadName, input.node],
    });
    const existingShare = existingShareRes.rows[0];
    if (existingShare) {
      const existingLocalId = optionalString(existingShare.thread_id);
      const existingRemoteId = optionalString(existingShare.remote_thread_id);
      if (
        (existingLocalId !== undefined && existingLocalId !== input.expectedLocalThreadId) ||
        (existingRemoteId !== undefined && existingRemoteId !== input.remoteThreadId)
      ) {
        await tx.rollback();
        return { ok: false, reason: "share_identity_mismatch" };
      }
    }

    await tx.execute({
      sql: `INSERT INTO gateway_peer_shared_threads (thread_name, node_name, thread_id, remote_thread_id, unshared_at, created_at)
            VALUES (?, ?, ?, ?, NULL, ?)
            ON CONFLICT(thread_name, node_name) DO UPDATE SET
              thread_id = COALESCE(gateway_peer_shared_threads.thread_id, excluded.thread_id),
              remote_thread_id = COALESCE(excluded.remote_thread_id, gateway_peer_shared_threads.remote_thread_id)
            WHERE gateway_peer_shared_threads.unshared_at IS NULL`,
      args: [input.threadName, input.node, input.expectedLocalThreadId, input.remoteThreadId, ts],
    });

    await tx.commit();
    return { ok: true };
  } catch (error) {
    await tx.rollback().catch(() => undefined);
    throw error;
  }
}

// ── immutable per-message peer-share delivery evidence (not an outbox) ────────

export async function getPeerThreadDelivery(
  db: Client,
  peerNode: string,
  messageId: string,
): Promise<PeerThreadDeliveryRecord | undefined> {
  if (!(await peerTablesExist(db))) return undefined;
  const res = await db.execute({
    sql: `SELECT peer_node, message_id, thread_name, origin_thread_id, remote_thread_id,
                 remote_message_id, created_at
          FROM gateway_peer_thread_deliveries
          WHERE peer_node = ? AND message_id = ?
          LIMIT 1`,
    args: [peerNode, messageId],
  });
  const row = res.rows[0];
  if (!row) return undefined;
  return {
    peerNode: String(row.peer_node),
    messageId: String(row.message_id),
    threadName: String(row.thread_name),
    originThreadId: String(row.origin_thread_id),
    remoteThreadId: String(row.remote_thread_id),
    remoteMessageId: optionalString(row.remote_message_id),
    createdAt: Number(row.created_at),
  };
}

/**
 * Atomically bind a committed message to its exact `(originThreadId, remoteThreadId)` peer
 * incarnation on first mirroring attempt and return the immutable bound record. Subsequent
 * retries ALWAYS observe the original bound pair and can never adopt a replacement share.
 */
export async function bindPeerThreadDelivery(
  db: Client,
  input: {
    peerNode: string;
    messageId: string;
    threadName: string;
    originThreadId: string;
    remoteThreadId: string;
    now?: number;
  },
): Promise<PeerThreadDeliveryRecord> {
  const ts = input.now ?? Date.now();
  await db.execute({
    sql: `INSERT OR IGNORE INTO gateway_peer_thread_deliveries
          (peer_node, message_id, thread_name, origin_thread_id, remote_thread_id, remote_message_id, created_at)
          VALUES (?, ?, ?, ?, ?, NULL, ?)`,
    args: [
      input.peerNode,
      input.messageId,
      input.threadName,
      input.originThreadId,
      input.remoteThreadId,
      ts,
    ],
  });
  const bound = await getPeerThreadDelivery(db, input.peerNode, input.messageId);
  if (!bound) {
    throw new Error(`failed to load peer_thread_deliveries binding for ${input.peerNode}:${input.messageId}`);
  }
  return bound;
}

export async function recordPeerThreadDeliveryReceipt(
  db: Client,
  input: {
    peerNode: string;
    messageId: string;
    originThreadId: string;
    remoteThreadId: string;
    remoteMessageId: string;
  },
): Promise<void> {
  await db.execute({
    sql: `UPDATE gateway_peer_thread_deliveries
          SET remote_message_id = COALESCE(remote_message_id, ?)
          WHERE peer_node = ? AND message_id = ? AND origin_thread_id = ? AND remote_thread_id = ?`,
    args: [
      input.remoteMessageId,
      input.peerNode,
      input.messageId,
      input.originThreadId,
      input.remoteThreadId,
    ],
  });
}

/**
 * List pending outbound shared-thread deliveries for `peerNode` in FIFO order,
 * restricted to shares that are still active on the exact same thread incarnation.
 */
export async function listPendingPeerThreadDeliveries(
  db: Client,
  peerNode: string,
  limit = 100,
): Promise<PeerThreadDeliveryRecord[]> {
  if (!(await peerTablesExist(db))) return [];
  const bounded = Math.max(1, Math.min(500, Math.trunc(limit)));
  const res = await db.execute({
    sql: `SELECT d.peer_node, d.message_id, d.thread_name, d.origin_thread_id,
                 d.remote_thread_id, d.remote_message_id, d.created_at
          FROM gateway_peer_thread_deliveries d
          WHERE d.peer_node = ?
            AND d.remote_message_id IS NULL
            AND EXISTS (
              SELECT 1 FROM gateway_peer_shared_threads s
              WHERE s.thread_name = d.thread_name
                AND s.node_name = d.peer_node
                AND s.thread_id = d.origin_thread_id
                AND s.remote_thread_id = d.remote_thread_id
                AND s.unshared_at IS NULL
            )
          ORDER BY d.created_at ASC, d.rowid ASC
          LIMIT ?`,
    args: [peerNode, bounded],
  });
  return res.rows.map((row) => ({
    peerNode: String(row.peer_node),
    messageId: String(row.message_id),
    threadName: String(row.thread_name),
    originThreadId: String(row.origin_thread_id),
    remoteThreadId: String(row.remote_thread_id),
    ...(row.remote_message_id !== null && row.remote_message_id !== undefined
      ? { remoteMessageId: String(row.remote_message_id) }
      : {}),
    createdAt: Number(row.created_at),
  }));
}

// ── immutable per-DM peer delivery evidence (freezes recipient on idempotent retry) ──

export async function getPeerDmDelivery(
  db: Client,
  originNode: string,
  deliveryId: string,
): Promise<PeerDmDeliveryRecord | undefined> {
  if (!(await peerTablesExist(db))) return undefined;
  const res = await db.execute({
    sql: `SELECT origin_node, delivery_id, caller_key, peer_node, target_name, target_agent_id,
                 remote_message_id, local_message_id, peer_link_id, peer_node_id,
                 peer_link_generation, sender_agent_id, sender_name, sender_kind,
                 sender_locality, sender_access, created_at
          FROM gateway_peer_dm_deliveries
          WHERE origin_node = ? AND delivery_id = ?
          LIMIT 1`,
    args: [originNode, deliveryId],
  });
  const row = res.rows[0];
  if (!row) return undefined;
  return {
    originNode: String(row.origin_node),
    deliveryId: String(row.delivery_id),
    callerKey: String(row.caller_key),
    peerNode: String(row.peer_node),
    targetName: String(row.target_name),
    targetAgentId: optionalString(row.target_agent_id),
    remoteMessageId: optionalString(row.remote_message_id),
    localMessageId: String(row.local_message_id),
    peerLinkId: optionalString(row.peer_link_id),
    peerNodeId: optionalString(row.peer_node_id),
    peerLinkGeneration: optionalNumber(row.peer_link_generation),
    senderAgentId: optionalString(row.sender_agent_id),
    senderName: optionalString(row.sender_name),
    senderKind: optionalString(row.sender_kind),
    senderLocality: optionalString(row.sender_locality),
    senderAccess: optionalString(row.sender_access),
    createdAt: Number(row.created_at),
  };
}

/**
 * Atomically bind an outbound peer DM delivery to its resolved `(peerNode, targetName, targetAgentId)`
 * before network send so retries never re-resolve onto a replacement agent with the same name.
 */
export async function bindPeerDmDelivery(
  db: Client,
  input: {
    originNode: string;
    deliveryId: string;
    callerKey: string;
    peerNode: string;
    targetName: string;
    targetAgentId?: string;
    localMessageId: string;
    peerLinkId?: string;
    peerNodeId?: string;
    peerLinkGeneration?: number;
    senderAgentId?: string;
    senderName?: string;
    senderKind?: string;
    senderLocality?: string;
    senderAccess?: string;
    now?: number;
  },
): Promise<PeerDmDeliveryRecord> {
  const ts = input.now ?? Date.now();
  await db.execute({
    sql: `INSERT OR IGNORE INTO gateway_peer_dm_deliveries
          (origin_node, delivery_id, caller_key, peer_node, target_name, target_agent_id,
           remote_message_id, local_message_id, peer_link_id, peer_node_id,
           peer_link_generation, sender_agent_id, sender_name, sender_kind,
           sender_locality, sender_access, created_at)
          VALUES (?, ?, ?, ?, ?, ?, NULL, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
    args: [
      input.originNode,
      input.deliveryId,
      input.callerKey,
      input.peerNode,
      input.targetName,
      input.targetAgentId ?? null,
      input.localMessageId,
      input.peerLinkId ?? null,
      input.peerNodeId ?? null,
      input.peerLinkGeneration ?? null,
      input.senderAgentId ?? null,
      input.senderName ?? null,
      input.senderKind ?? null,
      input.senderLocality ?? null,
      input.senderAccess ?? null,
      ts,
    ],
  });
  const bound = await getPeerDmDelivery(db, input.originNode, input.deliveryId);
  if (!bound) {
    throw new Error(`failed to load peer_dm_deliveries binding for ${input.originNode}:${input.deliveryId}`);
  }
  return bound;
}

export async function recordPeerDmDeliveryReceipt(
  db: Client,
  input: {
    originNode: string;
    deliveryId: string;
    remoteMessageId: string;
  },
): Promise<void> {
  await db.execute({
    sql: `UPDATE gateway_peer_dm_deliveries
          SET remote_message_id = COALESCE(remote_message_id, ?)
          WHERE origin_node = ? AND delivery_id = ?`,
    args: [input.remoteMessageId, input.originNode, input.deliveryId],
  });
}

/**
 * Atomically commit the origin canonical `bus_messages` row and the peer delivery receipt in a
 * single SQLite write transaction so a confirmed receipt can never outrun its origin history row.
 */
export async function commitPeerDmDeliveryReceipt(
  db: Client,
  input: {
    originNode: string;
    deliveryId: string;
    remoteMessageId: string;
    message: {
      messageId: string;
      kind: string;
      fromName?: string;
      fromAgentId?: string;
      toName?: string;
      toAgentId?: string;
      summary?: string;
      body: string;
      provenance: Record<string, unknown>;
      createdAt: number;
      autoReply?: boolean;
    };
  },
): Promise<"inserted" | "duplicate"> {
  const tx = await db.transaction("write");
  try {
    const insertStatus = await insertCanonicalMessage(tx, {
      messageId: input.message.messageId,
      kind: input.message.kind as "dm",
      fromName: input.message.fromName,
      fromAgentId: input.message.fromAgentId,
      toName: input.message.toName,
      toAgentId: input.message.toAgentId,
      summary: input.message.summary,
      body: input.message.body,
      provenance: input.message.provenance,
      metadata: input.message.autoReply ? { auto_reply: true } : {},
      createdAt: input.message.createdAt,
    });
    await tx.execute({
      sql: `UPDATE gateway_peer_dm_deliveries
            SET remote_message_id = COALESCE(remote_message_id, ?)
            WHERE origin_node = ? AND delivery_id = ?`,
      args: [input.remoteMessageId, input.originNode, input.deliveryId],
    });
    await tx.commit();
    return insertStatus;
  } catch (error) {
    await tx.rollback().catch(() => undefined);
    throw error;
  }
}

export type PeerDmOutboxStatus = "queued" | "delivered" | "failed";

export interface PeerDmOutboxRecord {
  deliveryId: string;
  originNode: string;
  peerNode: string;
  peerLinkId: string;
  peerNodeId?: string;
  peerLinkGeneration: number;
  localMessageId: string;
  targetName: string;
  targetAgentId?: string;
  payloadJson: string;
  status: PeerDmOutboxStatus;
  attempts: number;
  lastError?: string;
  createdAt: number;
  updatedAt: number;
  deliveredAt?: number;
}

/**
 * Atomically persist a queued outbound peer DM in `peer_dm_outbox` and its origin canonical
 * `bus_messages` row (stamped with `waiting_for_peer` metadata) so disconnected sends never
 * vanish and survive Gateway restarts. Idempotent on `deliveryId`.
 */
export async function enqueuePeerDmOutbox(
  db: Client,
  input: {
    deliveryId: string;
    originNode: string;
    peerNode: string;
    peerLinkId: string;
    peerNodeId?: string;
    peerLinkGeneration: number;
    localMessageId: string;
    targetName: string;
    targetAgentId?: string;
    payloadJson: string;
    message: {
      messageId: string;
      kind: string;
      fromName?: string;
      fromAgentId?: string;
      toName?: string;
      toAgentId?: string;
      summary?: string;
      body: string;
      provenance: Record<string, unknown>;
      metadata: Record<string, unknown>;
      createdAt: number;
    };
    now?: number;
  },
): Promise<"queued" | "duplicate"> {
  const ts = input.now ?? Date.now();
  const tx = await db.transaction("write");
  try {
    await insertCanonicalMessage(tx, {
      messageId: input.message.messageId,
      kind: input.message.kind as "dm",
      fromName: input.message.fromName,
      fromAgentId: input.message.fromAgentId,
      toName: input.message.toName,
      toAgentId: input.message.toAgentId,
      summary: input.message.summary,
      body: input.message.body,
      provenance: input.message.provenance,
      metadata: input.message.metadata,
      createdAt: input.message.createdAt,
    });
    const outboxRes = await tx.execute({
      sql: `INSERT OR IGNORE INTO gateway_peer_dm_outbox
            (delivery_id, origin_node, peer_node, peer_link_id, peer_node_id, peer_link_generation,
             local_message_id, target_name, target_agent_id, payload_json,
             status, attempts, last_error, created_at, updated_at, delivered_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'queued', 0, NULL, ?, ?, NULL)`,
      args: [
        input.deliveryId,
        input.originNode,
        input.peerNode,
        input.peerLinkId,
        input.peerNodeId ?? null,
        input.peerLinkGeneration,
        input.localMessageId,
        input.targetName,
        input.targetAgentId ?? null,
        input.payloadJson,
        input.message.createdAt,
        ts,
      ],
    });
    await tx.commit();
    return Number(outboxRes.rowsAffected ?? 0) > 0 ? "queued" : "duplicate";
  } catch (error) {
    await tx.rollback().catch(() => undefined);
    throw error;
  }
}

export async function getPeerDmOutbox(
  db: Client,
  deliveryId: string,
): Promise<PeerDmOutboxRecord | undefined> {
  if (!(await peerDmOutboxTableExists(db))) return undefined;
  const res = await db.execute({
    sql: `SELECT delivery_id, origin_node, peer_node, peer_link_id, peer_node_id,
                 peer_link_generation, local_message_id, target_name, target_agent_id,
                 payload_json, status, attempts, last_error, created_at, updated_at, delivered_at
          FROM gateway_peer_dm_outbox
          WHERE delivery_id = ?
          LIMIT 1`,
    args: [deliveryId],
  });
  const row = res.rows[0];
  return row ? toPeerDmOutboxRecord(row) : undefined;
}

export async function listQueuedPeerDmOutbox(
  db: Client,
  peerNode: string,
  limit = 100,
): Promise<PeerDmOutboxRecord[]> {
  if (!(await peerDmOutboxTableExists(db))) return [];
  const bounded = Math.max(1, Math.min(500, Math.trunc(limit)));
  const res = await db.execute({
    sql: `SELECT delivery_id, origin_node, peer_node, peer_link_id, peer_node_id,
                 peer_link_generation, local_message_id, target_name, target_agent_id,
                 payload_json, status, attempts, last_error, created_at, updated_at, delivered_at
          FROM gateway_peer_dm_outbox
          WHERE peer_node = ? AND status = 'queued'
          ORDER BY created_at ASC, rowid ASC
          LIMIT ?`,
    args: [peerNode, bounded],
  });
  return res.rows.map(toPeerDmOutboxRecord);
}

export async function listQueuedPeerDmNodes(db: Client): Promise<string[]> {
  if (!(await peerDmOutboxTableExists(db))) return [];
  const res = await db.execute(
    "SELECT DISTINCT peer_node FROM gateway_peer_dm_outbox WHERE status = 'queued'",
  );
  return res.rows.map((row) => String(row.peer_node));
}

export async function countQueuedPeerDmOutbox(db: Client, peerNode: string): Promise<number> {
  if (!(await peerDmOutboxTableExists(db))) return 0;
  const res = await db.execute({
    sql: "SELECT COUNT(*) AS cnt FROM gateway_peer_dm_outbox WHERE peer_node = ? AND status = 'queued'",
    args: [peerNode],
  });
  return Number(res.rows[0]?.cnt ?? 0);
}

export async function recordPeerDmOutboxAttempt(
  db: Client,
  deliveryId: string,
  lastError: string,
  now = Date.now(),
): Promise<void> {
  if (!(await peerDmOutboxTableExists(db))) return;
  await db.execute({
    sql: `UPDATE gateway_peer_dm_outbox
          SET attempts = attempts + 1, last_error = ?, updated_at = ?
          WHERE delivery_id = ? AND status = 'queued'`,
    args: [redactPeerText(lastError), now, deliveryId],
  });
}

export async function markPeerDmOutboxDelivered(
  db: Client,
  input: {
    originNode: string;
    deliveryId: string;
    localMessageId: string;
    remoteMessageId: string;
    provenance: Record<string, unknown>;
    metadata: Record<string, unknown>;
    now?: number;
  },
): Promise<boolean> {
  const ts = input.now ?? Date.now();
  const tx = await db.transaction("write");
  try {
    const outboxRes = await tx.execute({
      sql: `UPDATE gateway_peer_dm_outbox
            SET status = 'delivered', attempts = attempts + 1, last_error = NULL, updated_at = ?, delivered_at = ?
            WHERE delivery_id = ? AND status = 'queued'`,
      args: [ts, ts, input.deliveryId],
    });
    await tx.execute({
      sql: `UPDATE gateway_peer_dm_deliveries
            SET remote_message_id = COALESCE(remote_message_id, ?)
            WHERE origin_node = ? AND delivery_id = ?`,
      args: [input.remoteMessageId, input.originNode, input.deliveryId],
    });
    await updateCanonicalMessageOriginMeta(tx, {
      messageId: input.localMessageId,
      provenance: input.provenance,
      metadata: input.metadata,
    });
    await tx.commit();
    return Number(outboxRes.rowsAffected ?? 0) > 0;
  } catch (error) {
    await tx.rollback().catch(() => undefined);
    throw error;
  }
}

export async function markPeerDmOutboxFailed(
  db: Client,
  input: {
    deliveryId: string;
    localMessageId: string;
    error: string;
    metadata: Record<string, unknown>;
    provenance?: Record<string, unknown>;
    now?: number;
  },
): Promise<boolean> {
  const ts = input.now ?? Date.now();
  const tx = await db.transaction("write");
  try {
    const outboxRes = await tx.execute({
      sql: `UPDATE gateway_peer_dm_outbox
            SET status = 'failed', attempts = attempts + 1, last_error = ?, updated_at = ?
            WHERE delivery_id = ? AND status = 'queued'`,
      args: [redactPeerText(input.error), ts, input.deliveryId],
    });
    await updateCanonicalMessageOriginMeta(tx, {
      messageId: input.localMessageId,
      metadata: input.metadata,
      ...(input.provenance ? { provenance: input.provenance } : {}),
    });
    await tx.commit();
    return Number(outboxRes.rowsAffected ?? 0) > 0;
  } catch (error) {
    await tx.rollback().catch(() => undefined);
    throw error;
  }
}

export async function unshareThreadWithPeer(
  db: Client,
  threadName: string,
  node: string,
  options: { preservePriorApproval?: boolean; now?: number; threadId?: string } = {},
): Promise<boolean> {
  if (!(await peerTablesExist(db))) return false;
  const ts = options.now ?? Date.now();
  if (options.preservePriorApproval) {
    const tx = await db.transaction("write");
    try {
      const active = await tx.execute({
        sql: "SELECT 1 FROM gateway_peer_shared_threads WHERE thread_name = ? AND node_name = ? AND unshared_at IS NULL LIMIT 1",
        args: [threadName, node],
      });
      const removed = active.rows.length > 0;
      await tx.execute({
        sql: `INSERT INTO gateway_peer_shared_threads
              (thread_name, node_name, thread_id, remote_thread_id, unshared_at, created_at)
              VALUES (?, ?, ?, NULL, ?, ?)
              ON CONFLICT(thread_name, node_name) DO UPDATE SET
                thread_id = COALESCE(gateway_peer_shared_threads.thread_id, excluded.thread_id),
                unshared_at = COALESCE(gateway_peer_shared_threads.unshared_at, excluded.unshared_at),
                remote_thread_id = NULL`,
        args: [threadName, node, options.threadId ?? null, ts, ts],
      });
      await tx.commit();
      return removed;
    } catch (error) {
      await tx.rollback().catch(() => undefined);
      throw error;
    }
  }
  const res = await db.execute({
    sql: "DELETE FROM gateway_peer_shared_threads WHERE thread_name = ? AND node_name = ? AND unshared_at IS NULL",
    args: [threadName, node],
  });
  return Number(res.rowsAffected ?? 0) > 0;
}

export async function listPeersForSharedThread(
  db: Client,
  threadName: string,
): Promise<string[]> {
  if (!(await peerTablesExist(db))) return [];
  const res = await db.execute({
    sql: "SELECT node_name FROM gateway_peer_shared_threads WHERE thread_name = ? AND unshared_at IS NULL ORDER BY node_name ASC",
    args: [threadName],
  });
  return res.rows.map((row) => String(row.node_name));
}

export async function isThreadSharedWithPeer(
  db: Client,
  threadName: string,
  node: string,
): Promise<boolean> {
  if (!(await peerTablesExist(db))) return false;
  const res = await db.execute({
    sql: "SELECT 1 FROM gateway_peer_shared_threads WHERE thread_name = ? AND node_name = ? AND unshared_at IS NULL LIMIT 1",
    args: [threadName, node],
  });
  return res.rows.length > 0;
}

// ── symmetric per-agent & per-thread grants ────────────────────────────────────

export async function upsertPeerGrant(
  db: Client,
  input: {
    node: string;
    subjectKind: PeerGrantSubjectKind;
    subjectId: string;
    threadId?: string;
    capabilities?: readonly PeerGrantCapability[];
    now?: number;
  },
): Promise<PeerGrantRow> {
  const now = input.now ?? Date.now();
  const caps =
    input.capabilities && input.capabilities.length > 0
      ? [...new Set(input.capabilities)]
      : input.subjectKind === "agent"
        ? [...DEFAULT_TALK_AGENT_CAPABILITIES]
        : [...DEFAULT_TALK_THREAD_CAPABILITIES];
  if (caps.includes("session.hitl")) {
    throw new Error("session.hitl is owner-only and cannot be granted via peer_grants");
  }
  if (caps.includes("thread.manage")) {
    throw new Error("thread.manage is owner-only and cannot be granted via peer_grants");
  }
  let pinnedThreadId: string | undefined;
  if (input.subjectKind === "thread") {
    const priorUnshared = await getPriorSharedThread(db, input.subjectId, input.node);
    if (priorUnshared) {
      throw new Error(
        `thread ${input.subjectId} was unshared on link ${input.node} and cannot be re-granted`,
      );
    }
    pinnedThreadId = input.threadId?.trim() || (await lookupActiveLocalThreadId(db, input.subjectId));
    if (!pinnedThreadId) {
      throw new Error(`thread not found: ${input.subjectId}`);
    }
  }
  await db.execute({
    sql: `INSERT INTO gateway_peer_grants
          (node_name, subject_kind, subject_id, thread_id, capabilities_json, created_at, revoked_at)
          VALUES (?, ?, ?, ?, ?, ?, NULL)
          ON CONFLICT(node_name, subject_kind, subject_id) DO UPDATE SET
            thread_id = CASE
              WHEN gateway_peer_grants.revoked_at IS NULL THEN COALESCE(gateway_peer_grants.thread_id, excluded.thread_id)
              ELSE excluded.thread_id
            END,
            capabilities_json = excluded.capabilities_json,
            revoked_at = NULL,
            created_at = excluded.created_at`,
    args: [
      input.node,
      input.subjectKind,
      input.subjectId,
      pinnedThreadId ?? null,
      JSON.stringify(caps),
      now,
    ],
  });
  const saved = await getPeerGrant(db, input.node, input.subjectKind, input.subjectId);
  return (
    saved ?? {
      node: input.node,
      subjectKind: input.subjectKind,
      subjectId: input.subjectId,
      ...(pinnedThreadId ? { threadId: pinnedThreadId } : {}),
      capabilities: caps,
      createdAt: now,
    }
  );
}

export async function revokePeerGrant(
  db: Client,
  node: string,
  subjectKind: PeerGrantSubjectKind,
  subjectId: string,
  now = Date.now(),
): Promise<boolean> {
  if (!(await peerTablesExist(db))) return false;
  let grantThreadId: string | undefined;
  if (subjectKind === "thread") {
    const existing = await getPeerGrant(db, node, "thread", subjectId, { includeRevoked: true });
    grantThreadId = existing?.threadId;
  }
  const res = await db.execute({
    sql: `UPDATE gateway_peer_grants
          SET revoked_at = ?
          WHERE node_name = ? AND subject_kind = ? AND subject_id = ? AND revoked_at IS NULL`,
    args: [now, node, subjectKind, subjectId],
  });
  if (subjectKind === "thread") {
    await unshareThreadWithPeer(db, subjectId, node, {
      preservePriorApproval: true,
      now,
      threadId: grantThreadId,
    });
  }
  return Number(res.rowsAffected ?? 0) > 0;
}

/** Revoke every active agent and thread grant for `node`, keeping the link intact. */
export async function revokeAllPeerGrants(
  db: Client,
  node: string,
  now = Date.now(),
): Promise<Array<{ subjectKind: PeerGrantSubjectKind; subjectId: string }>> {
  if (!(await peerTablesExist(db))) return [];
  const tx = await db.transaction("write");
  try {
    const activeRes = await tx.execute({
      sql: `SELECT node_name, subject_kind, subject_id, thread_id, capabilities_json, created_at, revoked_at
            FROM gateway_peer_grants
            WHERE node_name = ? AND revoked_at IS NULL
            ORDER BY subject_kind ASC, subject_id ASC`,
      args: [node],
    });
    const active = activeRes.rows.map(toPeerGrantRow);
    const allThreadGrantsRes = await tx.execute({
      sql: `SELECT subject_id, thread_id
            FROM gateway_peer_grants
            WHERE node_name = ? AND subject_kind = 'thread'`,
      args: [node],
    });
    if (active.length === 0 && allThreadGrantsRes.rows.length === 0) {
      await tx.rollback();
      return [];
    }
    await tx.execute({
      sql: "UPDATE gateway_peer_grants SET revoked_at = ? WHERE node_name = ? AND revoked_at IS NULL",
      args: [now, node],
    });
    for (const row of allThreadGrantsRes.rows) {
      await tx.execute({
        sql: `INSERT INTO gateway_peer_shared_threads
              (thread_name, node_name, thread_id, remote_thread_id, unshared_at, created_at)
              VALUES (?, ?, ?, NULL, ?, ?)
              ON CONFLICT(thread_name, node_name) DO UPDATE SET
                thread_id = COALESCE(gateway_peer_shared_threads.thread_id, excluded.thread_id),
                unshared_at = COALESCE(gateway_peer_shared_threads.unshared_at, excluded.unshared_at),
                remote_thread_id = NULL`,
        args: [String(row.subject_id), node, optionalString(row.thread_id) ?? null, now, now],
      });
    }
    await tx.execute({
      sql: "UPDATE gateway_peer_shared_threads SET unshared_at = ?, remote_thread_id = NULL WHERE node_name = ? AND unshared_at IS NULL",
      args: [now, node],
    });
    await tx.commit();
    return active.map((grant) => ({
      subjectKind: grant.subjectKind,
      subjectId: grant.subjectId,
    }));
  } catch (error) {
    await tx.rollback().catch(() => undefined);
    throw error;
  }
}

export async function getPeerGrant(
  db: Client,
  node: string,
  subjectKind: PeerGrantSubjectKind,
  subjectId: string,
  options: { includeRevoked?: boolean } = {},
): Promise<PeerGrantRow | undefined> {
  if (!(await peerTablesExist(db))) return undefined;
  const revokedClause = options.includeRevoked ? "" : " AND revoked_at IS NULL";
  const res = await db.execute({
    sql: `SELECT node_name, subject_kind, subject_id, thread_id, capabilities_json, created_at, revoked_at
          FROM gateway_peer_grants
          WHERE node_name = ? AND subject_kind = ? AND subject_id = ?${revokedClause}
          LIMIT 1`,
    args: [node, subjectKind, subjectId],
  });
  const row = res.rows[0];
  return row ? toPeerGrantRow(row) : undefined;
}

export async function listPeerGrants(
  db: Client,
  node?: string,
  options: { includeRevoked?: boolean } = {},
): Promise<PeerGrantRow[]> {
  if (!(await peerTablesExist(db))) return [];
  const revokedClause = options.includeRevoked ? "" : " AND revoked_at IS NULL";
  const result = node
    ? await db.execute({
        sql: `SELECT node_name, subject_kind, subject_id, thread_id, capabilities_json, created_at, revoked_at
              FROM gateway_peer_grants
              WHERE node_name = ?${revokedClause}
              ORDER BY subject_kind ASC, subject_id ASC`,
        args: [node],
      })
    : await db.execute(`
        SELECT node_name, subject_kind, subject_id, thread_id, capabilities_json, created_at, revoked_at
        FROM gateway_peer_grants
        WHERE 1 = 1${revokedClause}
        ORDER BY node_name ASC, subject_kind ASC, subject_id ASC
      `);
  return result.rows.map(toPeerGrantRow);
}

/** Return active granted agentIds for a `"talk"` peer (used to filter roster export). */
export async function listGrantedAgentIdsForPeer(db: Client, node: string): Promise<Set<string>> {
  const grants = await listPeerGrants(db, node);
  const ids = new Set<string>();
  for (const grant of grants) {
    if (grant.subjectKind === "agent" && !grant.revokedAt && grant.capabilities.length > 0) {
      ids.add(grant.subjectId);
    }
  }
  return ids;
}

/**
 * Authoritative home-side check for whether `peerNode` is permitted to perform `capability`
 * against local `agentId`.
 * - Links must exist, match `expectedGeneration` (if supplied), and be `approvalState === "approved"`.
 * - `"owner"` links are authorized for all agent capabilities including `session.hitl`.
 * - `"talk"` links ALWAYS deny `session.hitl` (owner-only invariant, immune even to DB tamper)
 *   and retain legacy session capability policy. Messaging (`dm`) needs only an approved link.
 */
export async function isPeerAuthorizedForAgent(
  db: Client,
  input: {
    peerNode: string;
    agentId: string;
    capability: PeerAgentCapability;
    expectedGeneration?: number;
  },
): Promise<boolean> {
  const link = await getPeerLink(db, input.peerNode);
  if (!link) return false;
  if (input.expectedGeneration !== undefined && link.generation !== input.expectedGeneration) {
    return false;
  }
  if (link.approvalState !== "approved") return false;
  if (link.mode === "owner") return true;
  if (input.capability === "dm") return true;
  if (
    input.capability === "session.hitl" ||
    input.capability === "session.switchMode" ||
    input.capability === "session.control" ||
    input.capability === "session.terminal" ||
    input.capability === "agent.lifecycle"
  ) {
    return false;
  }
  let res;
  try {
    res = await db.execute({
      sql: `SELECT capabilities_json
            FROM gateway_peer_grants
            WHERE node_name = ? AND subject_kind = 'agent' AND subject_id = ? AND revoked_at IS NULL
            LIMIT 1`,
      args: [input.peerNode, input.agentId],
    });
  } catch (error) {
    if (/no such table/i.test(error instanceof Error ? error.message : String(error))) {
      return false;
    }
    throw error;
  }
  const row = res.rows[0];
  if (!row) return false;
  const caps = parseCapabilities(row.capabilities_json);
  return caps.includes(input.capability);
}

/**
 * Authoritative home-side check for whether `peerNode` is permitted to access `threadName`.
 * - Links must exist, match `expectedGeneration` (if supplied), and be `approvalState === "approved"`.
 * - `"owner"` links are authorized for all thread capabilities including `thread.manage`.
 * - `"talk"` links deny `thread.manage`; read/post require no per-thread grant.
 * Immutable thread and share identities are checked separately by the operation.
 */
export async function isPeerAuthorizedForThread(
  db: Client,
  input: {
    peerNode: string;
    threadName: string;
    capability: PeerThreadCapability;
    expectedGeneration?: number;
  },
): Promise<boolean> {
  const link = await getPeerLink(db, input.peerNode);
  if (!link) return false;
  if (input.expectedGeneration !== undefined && link.generation !== input.expectedGeneration) {
    return false;
  }
  if (link.approvalState !== "approved") return false;
  if (link.mode === "owner") return true;
  if (input.capability === "thread.manage") return false;
  return input.capability === "thread.read" || input.capability === "thread.post";
}

// ── single-use expiring invites ────────────────────────────────────────────────

export async function createPeerInvite(
  db: Client,
  input: {
    node?: string;
    mode?: PeerLinkMode;
    ownerAgentId?: string | null;
    ownerName?: string;
    expiresInMs?: number;
    grants?: readonly PeerInviteGrantSpec[];
    visibility?: PeerVisibility;
    now?: number;
  },
): Promise<{ invite: PeerInviteRow; token: string }> {
  const mode: PeerLinkMode = input.mode === "owner" ? "owner" : "talk";
  const node = input.node?.trim().toLowerCase() || (mode === "talk" ? "*" : "");
  if (node !== "*" && !isValidNodeName(node)) {
    throw new Error(`invalid peer node name: ${input.node ?? ""}`);
  }
  const now = input.now ?? Date.now();
  const ttl = Math.max(
    1_000,
    Math.min(7 * 24 * 60 * 60 * 1000, input.expiresInMs ?? DEFAULT_PEER_INVITE_TTL_MS),
  );
  const expiresAt = now + ttl;
  const inviteId = `inv_${randomUUID()}`;
  const token = generatePeerToken(PEER_INVITE_TOKEN_PREFIX);
  const tokenHash = hashPeerToken(token);
  const grants: PeerInviteGrantSpec[] = [];
  for (const grant of input.grants ?? []) {
    if (grant.capabilities?.includes("session.hitl")) {
      throw new Error("session.hitl is owner-only and cannot be bundled in a peer invite grant");
    }
    if (grant.capabilities?.includes("thread.manage")) {
      throw new Error("thread.manage is owner-only and cannot be bundled in a peer invite grant");
    }
    if (grant.subjectKind === "thread") {
      const localThreadId = await lookupActiveLocalThreadId(db, grant.subjectId);
      if (!localThreadId) {
        throw new Error(`thread not found: ${grant.subjectId}`);
      }
      grants.push({ ...grant, threadId: localThreadId });
    } else {
      grants.push({ ...grant });
    }
  }
  const ownerAgentId = input.ownerAgentId?.trim() || null;
  const ownerName = input.ownerName?.trim() || undefined;
  const visibility = normalizePeerVisibility(input.visibility ?? { mode: "all", agentIds: [] });
  await db.execute({
    sql: `INSERT INTO gateway_peer_invites
          (invite_id, node_name, mode, owner_agent_id, owner_name, token_hash, expires_at, consumed_at, revoked_at, grants_json, created_at, protocol_version, visibility_json)
          VALUES (?, ?, ?, ?, ?, ?, ?, NULL, NULL, ?, ?, ${LINK_PROTOCOL_VERSION}, ?)`,
    args: [inviteId, node, mode, ownerAgentId, ownerName ?? null, tokenHash, expiresAt, JSON.stringify(grants), now, JSON.stringify(visibility)],
  });
  return {
    invite: {
      protocolVersion: LINK_PROTOCOL_VERSION,
      visibility,
      inviteId,
      node,
      mode,
      ...(ownerName ? { ownerName } : {}),
      expiresAt,
      grants,
      createdAt: now,
    },
    token,
  };
}

export async function listPeerInvites(db: Client): Promise<PeerInviteRow[]> {
  if (!(await peerTablesExist(db))) return [];
  const res = await db.execute(
    `SELECT invite_id, node_name, mode, owner_name, expires_at, consumed_at, revoked_at, grants_json, created_at, protocol_version, visibility_json
     FROM gateway_peer_invites
     ORDER BY created_at DESC`,
  );
  return res.rows.map(toPeerInviteRow);
}

/**
 * Read-only inspection of a single-use invite token for pre-accept preview.
 * NEVER consumes the invite; returns distinct status (`valid | expired | used | refused | invalid`).
 */
export async function inspectInboundPeerInvite(
  db: Client,
  token: string,
  now = Date.now(),
): Promise<PeerInviteInspection> {
  if (!(await peerTablesExist(db)) || !token || token.trim().length < 16) {
    return { status: "invalid" };
  }
  const res = await db.execute(
    `SELECT invite_id, node_name, mode, owner_name, token_hash, expires_at, consumed_at, revoked_at, protocol_version
     FROM gateway_peer_invites`,
  );
  let matched: Row | undefined;
  for (const row of res.rows) {
    if (verifyPeerTokenHash(token.trim(), String(row.token_hash))) {
      matched = row;
      break;
    }
  }
  if (!matched) {
    return { status: "invalid" };
  }
  const inviteId = String(matched.invite_id);
  const mode = parsePeerLinkMode(matched.mode);
  const ownerName = optionalString(matched.owner_name);
  const expiresAt = Number(matched.expires_at);
  const revokedAt = optionalNumber(matched.revoked_at);
  const consumedAt = optionalNumber(matched.consumed_at);
  if (Number(matched.protocol_version ?? 1) < MIN_LINK_PROTOCOL_VERSION || revokedAt !== undefined) {
    return { status: "refused", inviteId, mode, ownerName, expiresAt, timeLeftMs: 0 };
  }
  if (consumedAt !== undefined) {
    // Check if the promoted link was explicitly refused by the inviter.
    const linkRes = await db.execute({
      sql: "SELECT approval_state FROM gateway_peer_links WHERE token_hash = ? LIMIT 1",
      args: [String(matched.token_hash)],
    });
    const approval = parsePeerLinkApprovalState(linkRes.rows[0]?.approval_state);
    if (approval === "refused") {
      return { status: "refused", inviteId, mode, ownerName, expiresAt, timeLeftMs: 0 };
    }
    return { status: "used", inviteId, mode, ownerName, expiresAt, timeLeftMs: 0 };
  }
  if (expiresAt <= now) {
    return { status: "expired", inviteId, mode, ownerName, expiresAt, timeLeftMs: 0 };
  }
  return {
    status: "valid",
    inviteId,
    mode,
    ownerName,
    expiresAt,
    timeLeftMs: Math.max(0, expiresAt - now),
  };
}

export async function revokePeerInvite(db: Client, inviteId: string, now = Date.now()): Promise<boolean> {
  if (!(await peerTablesExist(db))) return false;
  const res = await db.execute({
    sql: `UPDATE gateway_peer_invites
          SET revoked_at = ?
          WHERE invite_id = ? AND revoked_at IS NULL AND consumed_at IS NULL`,
    args: [now, inviteId],
  });
  return Number(res.rowsAffected ?? 0) > 0;
}

/**
 * Atomically verify & consume a single-use expiring invite token on inbound WS upgrade,
 * promoting it to an approved durable `peer_links` row. Creating the invite is the host's
 * approval; consuming it requires no second approval. Historical bundled grants are inert.
 */
export async function consumeInboundPeerInvite(
  db: Client,
  token: string,
  claimedNode?: string,
  now = Date.now(),
  localNodeName?: string,
  options: { claimedNodeId?: string; localNodeId?: string } = {},
): Promise<PeerLinkSecretRecord | null> {
  if (!(await peerTablesExist(db))) return null;
  const rawClaimedNodeId = options.claimedNodeId?.trim().toLowerCase() || null;
  if (rawClaimedNodeId !== null && !isValidNodeUuid(rawClaimedNodeId)) {
    return null;
  }
  const cleanLocalNodeId = options.localNodeId?.trim().toLowerCase();
  if (rawClaimedNodeId !== null && cleanLocalNodeId && rawClaimedNodeId === cleanLocalNodeId) {
    throw new PeerNodeIdConflictError(rawClaimedNodeId, "local_node");
  }
  const candidates = await db.execute({
    sql: `SELECT invite_id, node_name, mode, owner_agent_id, owner_name, token_hash, created_at, expires_at, grants_json, visibility_json
          FROM gateway_peer_invites
          WHERE typeof(protocol_version) = 'integer' AND protocol_version >= ${MIN_LINK_PROTOCOL_VERSION} AND consumed_at IS NULL AND revoked_at IS NULL AND expires_at > ?`,
    args: [now],
  });
  let matched: Row | undefined;
  for (const row of candidates.rows) {
    if (verifyPeerTokenHash(token, String(row.token_hash))) {
      matched = row;
      break;
    }
  }
  if (!matched) return null;

  const inviteId = String(matched.invite_id);
  const inviteCreatedAt = Number(matched.created_at ?? 0);
  const rawInviteNode = String(matched.node_name);
  let wireNode: string;
  let isWildcard = false;
  if (rawInviteNode === "*") {
    const cleanClaimed = claimedNode?.trim().toLowerCase();
    if (!cleanClaimed || !isValidNodeName(cleanClaimed)) {
      return null;
    }
    wireNode = cleanClaimed;
    isWildcard = true;
  } else {
    if (claimedNode && claimedNode !== rawInviteNode) {
      return null;
    }
    wireNode = rawInviteNode;
  }
  const cleanLocalNode = localNodeName?.trim().toLowerCase();
  if (!isWildcard && cleanLocalNode && wireNode === cleanLocalNode) {
    const suggestedAlias = await suggestAvailableNodeAlias(db, wireNode, cleanLocalNode);
    throw new PeerNodeNameConflictError(wireNode, "local_node", suggestedAlias);
  }
  const mode = parsePeerLinkMode(matched.mode);
  const approvalState: PeerLinkApprovalState = "approved";
  const tokenHash = String(matched.token_hash);

  const tx = await db.transaction("write");
  let node = wireNode;
  try {
    if (await isPeerTokenHashRemoved(tx, tokenHash)) {
      await tx.rollback();
      throw new PeerLinkRemovedError("link_removed");
    }
    if (rawClaimedNodeId !== null) {
      // Compare both timestamps on this host's own clock to prevent cross-host clock skew
      // and ensure an invite created before a peer removal can never re-admit that node.
      const latestRemoval = await getLatestRemovedPeerByRemoteNodeId(tx, rawClaimedNodeId);
      if (latestRemoval && inviteCreatedAt <= latestRemoval.removedAt) {
        await tx.rollback();
        throw new PeerLinkRemovedError(
          "invite_predates_removal",
          latestRemoval.linkId,
          rawClaimedNodeId,
        );
      }
      const existingById = await readPeerLinkRowByRemoteNodeId(tx, rawClaimedNodeId);
      if (existingById) {
        await tx.rollback();
        throw new PeerNodeIdConflictError(rawClaimedNodeId, "existing_link", existingById.node);
      }
    }

    const collidesLocal = Boolean(cleanLocalNode && wireNode === cleanLocalNode);
    const existingLink = collidesLocal
      ? undefined
      : await tx.execute({
          sql: "SELECT 1 FROM gateway_peer_links WHERE node_name = ? LIMIT 1",
          args: [wireNode],
        });
    const retiredCheck = collidesLocal
      ? { conflict: false, reclaim: false }
      : await checkRetiredLabelClaim(tx, wireNode, { forRemoteNodeId: rawClaimedNodeId });
    let shouldReclaimRetiredLabel = false;
    if (collidesLocal || (existingLink && existingLink.rows.length > 0) || retiredCheck.conflict) {
      if (!isWildcard) {
        await tx.rollback();
        const suggestedAlias = await suggestAvailableNodeAlias(db, wireNode, cleanLocalNode);
        throw new PeerNodeNameConflictError(
          wireNode,
          collidesLocal ? "local_node" : "existing_link",
          suggestedAlias,
        );
      }
      node = await suggestAvailableNodeAlias(tx, wireNode, cleanLocalNode);
    } else if (retiredCheck.reclaim) {
      shouldReclaimRetiredLabel = true;
    }

    const linkId = `lnk_${randomUUID()}`;
    const fingerprint = computePeerFingerprint(`${node}:${tokenHash}`);
    // Enforce single-use invite consumption atomically inside SQLite itself (independent of
    // adapter rowsAffected placeholders): Statement 1 claims the unconsumed invite, Statement 2
    // inserts the peer link ONLY when changes() = 1 from Statement 1, and Statement 3 reclaims
    // any retired label ONLY when this call's unique link_id was inserted.
    await tx.execute({
      sql: `UPDATE gateway_peer_invites
            SET consumed_at = ?, node_name = ?
            WHERE invite_id = ? AND typeof(protocol_version) = 'integer' AND protocol_version >= ${MIN_LINK_PROTOCOL_VERSION} AND consumed_at IS NULL AND revoked_at IS NULL AND expires_at > ?`,
      args: [now, node, inviteId, now],
    });
    await tx.execute({
      sql: `INSERT INTO gateway_peer_links
            (node_name, link_id, wire_node_name, url, direction, mode, approval_state, owner_agent_id, owner_name, fingerprint, generation,
             token_hash, token_secret, status, roster_synced, roster_revision, remote_node_id, created_at, updated_at, protocol_version, visibility_json)
            SELECT ?, ?, ?, NULL, 'inbound', ?, ?, ?, NULL, ?, 1, ?, NULL, 'disconnected', 0, 0, ?, ?, ?, ${LINK_PROTOCOL_VERSION}, ?
            WHERE changes() = 1
              AND EXISTS (
                SELECT 1 FROM gateway_peer_invites
                WHERE invite_id = ?
                  AND typeof(protocol_version) = 'integer'
                  AND protocol_version >= ${MIN_LINK_PROTOCOL_VERSION}
                  AND consumed_at = ?
                  AND node_name = ?
                  AND revoked_at IS NULL
                  AND expires_at > ?
              )`,
      args: [
        node,
        linkId,
        wireNode,
        mode,
        approvalState,
        matched.owner_agent_id ? String(matched.owner_agent_id) : null,
        fingerprint,
        tokenHash,
        rawClaimedNodeId,
        now,
        now,
        JSON.stringify(readPeerVisibility(matched.visibility_json)),
        inviteId,
        now,
        node,
        now,
      ],
    });
    if (shouldReclaimRetiredLabel) {
      await tx.execute({
        sql: `DELETE FROM gateway_peer_retired_labels
              WHERE label = ?
                AND EXISTS (SELECT 1 FROM gateway_peer_links WHERE link_id = ?)`,
        args: [wireNode, linkId],
      });
    }
    await tx.commit();
    const created = await db.execute({
      sql: `SELECT node_name, link_id, wire_node_name, url, direction, mode, approval_state, owner_name, fingerprint,
                   generation, protocol_version, visibility_json, token_hash, token_secret, status, roster_synced, roster_revision,
                   remote_node_id
            FROM gateway_peer_links WHERE link_id = ? LIMIT 1`,
      args: [linkId],
    });
    const row = created.rows[0];
    if (!row) return null;
    return {
      node: String(row.node_name),
      linkId: optionalString(row.link_id) ?? String(row.node_name),
      wireNodeName: optionalString(row.wire_node_name) ?? String(row.node_name),
      url: optionalString(row.url),
      direction: "inbound",
      mode: parsePeerLinkMode(row.mode),
      approvalState: parsePeerLinkApprovalState(row.approval_state),
      ownerName: optionalString(row.owner_name),
      fingerprint: optionalString(row.fingerprint),
      generation: Number(row.generation ?? 1),
      protocolVersion: Number(row.protocol_version ?? 1),
      visibility: readPeerVisibility(row.visibility_json),
      tokenHash: String(row.token_hash),
      tokenSecret: undefined,
      status: parsePeerLinkStatus(row.status),
      rosterSynced: Number(row.roster_synced ?? 0) !== 0,
      rosterRevision: Number(row.roster_revision ?? 0),
      remoteNodeId: optionalString(row.remote_node_id),
    };
  } catch (error) {
    if (
      error instanceof PeerLinkRemovedError ||
      error instanceof PeerNodeIdConflictError ||
      error instanceof PeerNodeNameConflictError
    ) {
      throw error;
    }
    await tx.rollback().catch(() => undefined);
    if (isPeerLinkUniqueConstraintError(error)) {
      if (rawClaimedNodeId !== null) {
        const existingById = await readPeerLinkRowByRemoteNodeId(db, rawClaimedNodeId).catch(
          () => undefined,
        );
        if (isRemoteNodeIdUniqueConstraintError(error) || (existingById && existingById.node !== node)) {
          throw new PeerNodeIdConflictError(
            rawClaimedNodeId,
            "existing_link",
            existingById?.node,
          );
        }
      }
      const suggestedAlias = await suggestAvailableNodeAlias(db, wireNode, cleanLocalNode);
      throw new PeerNodeNameConflictError(node, "existing_link", suggestedAlias);
    }
    throw error;
  }
}

async function lookupActiveLocalThreadId(
  db: Pick<Client, "execute">,
  threadName: string,
): Promise<string | undefined> {
  try {
    const res = await db.execute({
      sql: "SELECT thread_id FROM core_shared_threads_v1 WHERE name = ? AND archived_at IS NULL LIMIT 1",
      args: [threadName],
    });
    return optionalString(res.rows[0]?.thread_id);
  } catch {
    return undefined;
  }
}

// Plugin connections can read their own tables but cannot inspect sqlite_master.
async function probePeerTable(db: Pick<Client, "execute">, sql: string): Promise<boolean> {
  try {
    await db.execute(sql);
    return true;
  } catch (error) {
    if (error instanceof Error && /no such table: (?:main\.)?gateway_peer_/.test(error.message)) return false;
    throw error;
  }
}

async function peerTablesExist(db: Pick<Client, "execute">): Promise<boolean> {
  return probePeerTable(db, "SELECT 1 FROM gateway_peer_links LIMIT 0");
}

async function peerRetiredLabelsTableExists(db: Pick<Client, "execute">): Promise<boolean> {
  return probePeerTable(db, "SELECT 1 FROM gateway_peer_retired_labels LIMIT 0");
}

async function peerRemovedLinksTableExists(db: Pick<Client, "execute">): Promise<boolean> {
  return probePeerTable(db, "SELECT 1 FROM gateway_peer_removed_links LIMIT 0");
}

async function peerRelayMembersTableExists(db: Pick<Client, "execute">): Promise<boolean> {
  return probePeerTable(db, "SELECT 1 FROM gateway_peer_relay_members LIMIT 0");
}

async function peerDmOutboxTableExists(db: Pick<Client, "execute">): Promise<boolean> {
  return probePeerTable(db, "SELECT 1 FROM gateway_peer_dm_outbox LIMIT 0");
}

/**
 * Load or once-generate this node's persistent secret relay slot ID (32 random bytes, base64url).
 * Stable across Gateway restarts so previously issued relay invites remain valid.
 */
export async function getOrCreatePeerRelaySlot(
  db: Client,
  now = Date.now(),
): Promise<string> {
  const existing = await db.execute(
    "SELECT slot_id FROM gateway_peer_relay_state WHERE id = 1 LIMIT 1",
  );
  const existingSlot = optionalString(existing.rows[0]?.slot_id);
  if (existingSlot) return existingSlot;

  const generated = randomBytes(32).toString("base64url");
  await db.execute({
    sql: "INSERT OR IGNORE INTO gateway_peer_relay_state (id, slot_id, created_at) VALUES (1, ?, ?)",
    args: [generated, now],
  });
  const loaded = await db.execute(
    "SELECT slot_id FROM gateway_peer_relay_state WHERE id = 1 LIMIT 1",
  );
  const slot = optionalString(loaded.rows[0]?.slot_id);
  if (!slot) {
    throw new Error("failed to persist peer relay slot id");
  }
  return slot;
}

async function peerRelayStateColumnsExist(db: Pick<Client, "execute">): Promise<boolean> {
  try {
    await db.execute("SELECT relay_url, relay_source FROM gateway_peer_relay_state LIMIT 0");
    return true;
  } catch (error) {
    if (
      error instanceof Error &&
      /no such (?:table: (?:main\.)?gateway_peer_relay_state|column: (?:relay_url|relay_source))/i.test(
        error.message,
      )
    ) {
      return false;
    }
    throw error;
  }
}

async function peerRelayNodesTableExists(db: Pick<Client, "execute">): Promise<boolean> {
  return probePeerTable(db, "SELECT 1 FROM gateway_peer_relay_nodes LIMIT 0");
}

/** Read the persisted peer relay slot + onboarded/user-configured relay URL setting. */
export async function getPeerRelayState(db: Client): Promise<PeerRelayStateRow | null> {
  if (!(await peerRelayStateColumnsExist(db))) return null;
  const res = await db.execute(
    "SELECT slot_id, relay_url, relay_source, created_at FROM gateway_peer_relay_state WHERE id = 1 LIMIT 1",
  );
  const row = res.rows[0];
  if (!row) return null;
  const slotId = optionalString(row.slot_id);
  if (!slotId) return null;
  const rawUrl = typeof row.relay_url === "string" ? row.relay_url.trim() : null;
  const rawSource = optionalString(row.relay_source);
  const relaySource: PeerRelaySettingSource | null =
    rawSource === "catalog" || rawSource === "user" || rawSource === "disabled"
      ? rawSource
      : null;
  return {
    slotId,
    relayUrl: rawUrl && rawUrl.length > 0 ? rawUrl : null,
    relaySource,
    createdAt: Number(row.created_at ?? 0),
  };
}

/** Persist this node's peer relay URL setting (picked once at onboarding or explicitly overridden). */
export async function setPeerRelaySetting(
  db: Client,
  input: {
    relayUrl: string | null;
    relaySource: PeerRelaySettingSource;
    now?: number;
  },
): Promise<PeerRelayStateRow> {
  const now = input.now ?? Date.now();
  const slotId = await getOrCreatePeerRelaySlot(db, now);
  if (await peerRelayStateColumnsExist(db)) {
    const storedUrl = input.relayUrl?.trim() ? input.relayUrl.trim() : null;
    await db.execute({
      sql: "UPDATE gateway_peer_relay_state SET relay_url = ?, relay_source = ? WHERE id = 1",
      args: [storedUrl, input.relaySource],
    });
  }
  return {
    slotId,
    relayUrl: input.relayUrl?.trim() ? input.relayUrl.trim() : null,
    relaySource: input.relaySource,
    createdAt: now,
  };
}

/** Clear any persisted peer relay URL setting while preserving the persistent slot ID. */
export async function clearPeerRelaySetting(db: Client): Promise<void> {
  if (!(await peerRelayStateColumnsExist(db))) return;
  await db.execute(
    "UPDATE gateway_peer_relay_state SET relay_url = NULL, relay_source = NULL WHERE id = 1",
  );
}

/** True when this node has an active inbound link or unexpired invite that needs the relay listener. */
export async function hasActivePeerRelayNeeds(db: Client, now = Date.now()): Promise<boolean> {
  if (!(await peerTablesExist(db))) return false;
  const [linkRes, inviteRes] = await Promise.all([
    db.execute(
      `SELECT 1 FROM gateway_peer_links
       WHERE direction = 'inbound' AND approval_state <> 'refused'
       LIMIT 1`,
    ),
    db.execute({
      sql: `SELECT 1 FROM gateway_peer_invites
            WHERE consumed_at IS NULL AND revoked_at IS NULL AND expires_at > ?
            LIMIT 1`,
      args: [now],
    }),
  ]);
  return linkRes.rows.length > 0 || inviteRes.rows.length > 0;
}

/**
 * Verify and TOFU-enroll a node identity on the PeerRelay (`peer_relay_nodes`).
 * Zero per-node timestamps are persisted (`first_seen_at = 0, last_seen_at = 0`).
 */
export async function verifyAndEnrollPeerRelayNode(
  db: Client,
  params: {
    nodeId: string;
    fingerprint: string;
    publicKeySpkiB64: string;
    keyEpoch: number;
    ts: number;
    nonce: string;
    previousKeySignatureB64?: string;
  },
): Promise<
  | { ok: true; member: PeerRelayMemberRow }
  | { ok: false; status: 401 | 403; reason: string }
> {
  if (!(await peerRelayNodesTableExists(db))) {
    return { ok: false, status: 401, reason: "peer relay node registry unavailable" };
  }
  const nodeId = params.nodeId.trim().toLowerCase();
  if (!isValidNodeUuid(nodeId)) {
    return { ok: false, status: 401, reason: "invalid nodeId" };
  }
  const tx = await db.transaction("write");
  let committed = false;
  try {
    const existing = await tx.execute({
      sql: `SELECT public_key_fingerprint, public_key_spki_b64, key_epoch, revoked_at
            FROM gateway_peer_relay_nodes
            WHERE node_id = ?
            LIMIT 1`,
      args: [nodeId],
    });
    const row = existing.rows[0];
    if (!row) {
      await tx.execute({
        sql: `INSERT INTO gateway_peer_relay_nodes
                (node_id, public_key_fingerprint, public_key_spki_b64, key_epoch, revoked_at, first_seen_at, last_seen_at)
              VALUES (?, ?, ?, ?, NULL, 0, 0)`,
        args: [nodeId, params.fingerprint, params.publicKeySpkiB64, params.keyEpoch],
      });
    } else {
      if (row.revoked_at !== null && row.revoked_at !== undefined) {
        await tx.rollback().catch(() => undefined);
        return { ok: false, status: 403, reason: "relay node revoked" };
      }
      const pinnedFingerprint = String(row.public_key_fingerprint);
      const pinnedSpkiB64 =
        typeof row.public_key_spki_b64 === "string" ? row.public_key_spki_b64 : "";
      const pinnedEpoch = Number(row.key_epoch);
      if (pinnedFingerprint !== params.fingerprint) {
        const rotateStatement = canonicalPeerRelayRotateStatement({
          nodeId,
          keyEpoch: params.keyEpoch,
          newPublicKeyFingerprint: params.fingerprint,
          ts: params.ts,
          nonce: params.nonce,
        });
        const validRotation =
          params.keyEpoch > pinnedEpoch &&
          Boolean(params.previousKeySignatureB64) &&
          Boolean(pinnedSpkiB64) &&
          verifyNodeStatement(rotateStatement, params.previousKeySignatureB64!, pinnedSpkiB64);
        if (!validRotation) {
          await tx.rollback().catch(() => undefined);
          return { ok: false, status: 401, reason: "node public key mismatch" };
        }
        await tx.execute({
          sql: `UPDATE gateway_peer_relay_nodes
                SET public_key_fingerprint = ?, public_key_spki_b64 = ?, key_epoch = ?, last_seen_at = 0
                WHERE node_id = ?`,
          args: [params.fingerprint, params.publicKeySpkiB64, params.keyEpoch, nodeId],
        });
      } else {
        if (params.keyEpoch < pinnedEpoch) {
          await tx.rollback().catch(() => undefined);
          return { ok: false, status: 401, reason: "node key epoch rollback rejected" };
        }
        if (params.keyEpoch > pinnedEpoch) {
          await tx.execute({
            sql: `UPDATE gateway_peer_relay_nodes
                  SET key_epoch = ?, last_seen_at = 0
                  WHERE node_id = ?`,
            args: [params.keyEpoch, nodeId],
          });
        }
      }
    }
    await tx.commit();
    committed = true;
    return {
      ok: true,
      member: {
        memberId: `${PEER_RELAY_NODE_MEMBER_PREFIX}${nodeId}`,
        label: nodeId,
        createdAt: 0,
      },
    };
  } finally {
    if (!committed) await tx.rollback().catch(() => undefined);
  }
}

export async function revokePeerRelayNode(
  db: Client,
  nodeId: string,
  now = Date.now(),
): Promise<PeerRelayMemberRow | undefined> {
  if (!(await peerRelayNodesTableExists(db))) return undefined;
  const clean = nodeId.trim().toLowerCase();
  if (!clean) return undefined;
  const existing = await db.execute({
    sql: "SELECT node_id, revoked_at FROM gateway_peer_relay_nodes WHERE node_id = ? LIMIT 1",
    args: [clean],
  });
  if (existing.rows.length === 0) return undefined;
  await db.execute({
    sql: "UPDATE gateway_peer_relay_nodes SET revoked_at = COALESCE(revoked_at, ?) WHERE node_id = ?",
    args: [now, clean],
  });
  const updated = await db.execute({
    sql: "SELECT node_id, revoked_at FROM gateway_peer_relay_nodes WHERE node_id = ? LIMIT 1",
    args: [clean],
  });
  const row = updated.rows[0];
  if (!row) return undefined;
  return {
    memberId: `${PEER_RELAY_NODE_MEMBER_PREFIX}${String(row.node_id)}`,
    label: String(row.node_id),
    createdAt: 0,
    revokedAt: optionalNumber(row.revoked_at),
  };
}

export async function listPeerRelayNodes(db: Client): Promise<PeerRelayNodeRow[]> {
  if (!(await peerRelayNodesTableExists(db))) return [];
  const res = await db.execute(
    `SELECT node_id, public_key_fingerprint, key_epoch, revoked_at
     FROM gateway_peer_relay_nodes
     ORDER BY node_id ASC`,
  );
  return res.rows.map((row) => ({
    nodeId: String(row.node_id),
    publicKeyFingerprint: String(row.public_key_fingerprint),
    keyEpoch: Number(row.key_epoch ?? 1),
    revokedAt: optionalNumber(row.revoked_at),
  }));
}

/**
 * Return the candidate 32-byte PSKs (SHA-256 token hashes) for inbound E2E responder
 * authentication: active (non-refused) inbound links plus active unconsumed invites.
 */
export async function listRemovedPeerRejectionPsks(
  db: Pick<Client, "execute">,
): Promise<Buffer[]> {
  if (!(await peerRemovedLinksTableExists(db))) return [];
  const res = await db.execute("SELECT token_hash FROM gateway_peer_removed_links");
  const seen = new Set<string>();
  const psks: Buffer[] = [];
  for (const row of res.rows) {
    const hex = typeof row.token_hash === "string" ? row.token_hash.trim().toLowerCase() : "";
    if (!/^[0-9a-f]{64}$/.test(hex) || seen.has(hex)) continue;
    seen.add(hex);
    psks.push(Buffer.from(hex, "hex"));
  }
  return psks;
}

export async function listInboundPeerCandidatePsks(
  db: Client,
  now = Date.now(),
): Promise<Buffer[]> {
  if (!(await peerTablesExist(db))) return [];
  const [linkRes, inviteRes] = await Promise.all([
    db.execute(
      `SELECT token_hash
       FROM gateway_peer_links
       WHERE direction = 'inbound' AND approval_state <> 'refused' AND typeof(protocol_version) = 'integer' AND protocol_version >= ${MIN_LINK_PROTOCOL_VERSION}`,
    ),
    db.execute({
      sql: `SELECT token_hash
            FROM gateway_peer_invites
            WHERE typeof(protocol_version) = 'integer' AND protocol_version >= ${MIN_LINK_PROTOCOL_VERSION} AND consumed_at IS NULL AND revoked_at IS NULL AND expires_at > ?`,
      args: [now],
    }),
  ]);
  const seen = new Set<string>();
  const psks: Buffer[] = [];
  for (const row of [...linkRes.rows, ...inviteRes.rows]) {
    const hex = typeof row.token_hash === "string" ? row.token_hash.trim().toLowerCase() : "";
    if (!/^[0-9a-f]{64}$/.test(hex) || seen.has(hex)) continue;
    seen.add(hex);
    psks.push(Buffer.from(hex, "hex"));
  }
  return psks;
}

/**
 * Legacy PSKs may decrypt only enough of an E2E handshake to deliver a protocol
 * rejection. They are never application authentication or invite credentials.
 * Refused links and all invites are excluded; excess legacy rows fail closed.
 */
export async function listInactiveInviteRejectionPsks(
  db: Client,
  now = Date.now(),
): Promise<Buffer[]> {
  if (!(await peerTablesExist(db))) return [];
  const result = await db.execute({
    sql: `SELECT token_hash FROM gateway_peer_invites
          WHERE typeof(protocol_version) = 'integer' AND protocol_version >= ${MIN_LINK_PROTOCOL_VERSION}
            AND (consumed_at IS NOT NULL OR revoked_at IS NOT NULL OR expires_at <= ?)
          ORDER BY expires_at DESC
          LIMIT 513`,
    args: [now],
  });
  if (result.rows.length > 512) return [];
  const hashes = new Set<string>();
  for (const row of result.rows) {
    const hex = typeof row.token_hash === "string" ? row.token_hash.trim().toLowerCase() : "";
    if (/^[0-9a-f]{64}$/.test(hex)) hashes.add(hex);
  }
  return [...hashes].map((hex) => Buffer.from(hex, "hex"));
}

export async function listLegacyPeerRejectionPsks(db: Client): Promise<Buffer[]> {
  if (!(await peerTablesExist(db))) return [];
  const result = await db.execute(`
    SELECT token_hash FROM gateway_peer_links
    WHERE direction = 'inbound' AND approval_state <> 'refused'
      AND NOT (typeof(protocol_version) = 'integer' AND protocol_version >= ${MIN_LINK_PROTOCOL_VERSION})
    ORDER BY node_name ASC
    LIMIT 513
  `);
  if (result.rows.length > 512) return [];
  const hashes = new Set<string>();
  for (const row of result.rows) {
    const hex = typeof row.token_hash === "string" ? row.token_hash.trim().toLowerCase() : "";
    if (/^[0-9a-f]{64}$/.test(hex)) hashes.add(hex);
  }
  return [...hashes].map((hex) => Buffer.from(hex, "hex"));
}

export async function createPeerRelayMember(
  db: Client,
  input: { label: string; now?: number },
): Promise<{ member: PeerRelayMemberRow; token: string }> {
  const label = input.label.trim();
  if (!label) {
    throw new Error("relay member label is required");
  }
  const memberId = `rlm_${randomUUID()}`;
  const token = generatePeerToken(PEER_RELAY_TOKEN_PREFIX);
  const tokenHash = hashPeerToken(token);
  const createdAt = input.now ?? Date.now();
  await db.execute({
    sql: `INSERT INTO gateway_peer_relay_members
          (member_id, label, token_hash, created_at, revoked_at)
          VALUES (?, ?, ?, ?, NULL)`,
    args: [memberId, label, tokenHash, createdAt],
  });
  return {
    member: { memberId, label, createdAt },
    token,
  };
}

export async function listPeerRelayMembers(db: Client): Promise<PeerRelayMemberRow[]> {
  if (!(await peerRelayMembersTableExists(db))) return [];
  const result = await db.execute(
    `SELECT member_id, label, created_at, revoked_at
     FROM gateway_peer_relay_members
     ORDER BY created_at ASC, member_id ASC`,
  );
  return result.rows.map(toPeerRelayMemberRow);
}

export async function revokePeerRelayMember(
  db: Client,
  memberId: string,
  now = Date.now(),
): Promise<PeerRelayMemberRow | undefined> {
  if (!(await peerRelayMembersTableExists(db))) return undefined;
  const trimmed = memberId.trim();
  if (!trimmed) return undefined;
  const res = await db.execute({
    sql: `UPDATE gateway_peer_relay_members
          SET revoked_at = COALESCE(revoked_at, ?)
          WHERE member_id = ?`,
    args: [now, trimmed],
  });
  if (Number(res.rowsAffected) === 0) {
    const existing = await db.execute({
      sql: `SELECT member_id, label, created_at, revoked_at
            FROM gateway_peer_relay_members
            WHERE member_id = ?
            LIMIT 1`,
      args: [trimmed],
    });
    const row = existing.rows[0];
    return row ? toPeerRelayMemberRow(row) : undefined;
  }
  const updated = await db.execute({
    sql: `SELECT member_id, label, created_at, revoked_at
          FROM gateway_peer_relay_members
          WHERE member_id = ?
          LIMIT 1`,
    args: [trimmed],
  });
  const row = updated.rows[0];
  return row ? toPeerRelayMemberRow(row) : undefined;
}

export async function authenticatePeerRelayMember(
  db: Client,
  token: string,
): Promise<PeerRelayMemberRow | null> {
  if (!token || !token.startsWith(PEER_RELAY_TOKEN_PREFIX)) return null;
  if (!(await peerRelayMembersTableExists(db))) return null;
  const result = await db.execute(
    `SELECT member_id, label, token_hash, created_at, revoked_at
     FROM gateway_peer_relay_members
     WHERE revoked_at IS NULL`,
  );
  let matched: PeerRelayMemberRow | null = null;
  for (const row of result.rows) {
    if (verifyPeerTokenHash(token, String(row.token_hash))) {
      matched = toPeerRelayMemberRow(row);
    }
  }
  return matched;
}

function toPeerRelayMemberRow(row: Row): PeerRelayMemberRow {
  return {
    memberId: String(row.member_id),
    label: String(row.label),
    createdAt: Number(row.created_at),
    revokedAt: optionalNumber(row.revoked_at),
  };
}

function toPeerLinkRow(row: Row): PeerLinkRow {
  const rawUrl = optionalString(row.url);
  const rawLastError = optionalString(row.last_error);
  const node = String(row.node_name);
  return {
    node,
    linkId: optionalString(row.link_id) ?? node,
    wireNodeName: optionalString(row.wire_node_name) ?? node,
    url: rawUrl !== undefined ? redactPeerUrl(rawUrl) : undefined,
    direction: String(row.direction) === "outbound" ? "outbound" : "inbound",
    mode: parsePeerLinkMode(row.mode),
    approvalState: parsePeerLinkApprovalState(row.approval_state),
    ownerName: optionalString(row.owner_name),
    fingerprint: optionalString(row.fingerprint),
    generation: Number(row.generation ?? 1),
    protocolVersion: Number(row.protocol_version ?? 1),
    visibility: readPeerVisibility(row.visibility_json),
    status: parsePeerLinkStatus(row.status),
    rosterSynced: Number(row.roster_synced ?? 0) !== 0,
    rosterRevision: Number(row.roster_revision ?? 0),
    remoteNodeId: optionalString(row.remote_node_id),
    remoteNexusVersion: optionalString(row.remote_nexus_version),
    remoteAgentCount: Number(row.remote_agent_count ?? 0),
    queuedDmCount: Number(row.queued_dm_count ?? 0),
    lastConnectedAt: optionalNumber(row.last_connected_at),
    lastDisconnectedAt: optionalNumber(row.last_disconnected_at),
    lastError: rawLastError !== undefined ? redactPeerText(rawLastError) : undefined,
    createdAt: Number(row.created_at),
    updatedAt: Number(row.updated_at),
  };
}

function toPeerDmOutboxRecord(row: Row): PeerDmOutboxRecord {
  const rawStatus = String(row.status ?? "queued");
  const status: PeerDmOutboxStatus =
    rawStatus === "delivered" || rawStatus === "failed" ? rawStatus : "queued";
  return {
    deliveryId: String(row.delivery_id),
    originNode: String(row.origin_node),
    peerNode: String(row.peer_node),
    peerLinkId: String(row.peer_link_id),
    peerNodeId: optionalString(row.peer_node_id),
    peerLinkGeneration: Number(row.peer_link_generation ?? 1),
    localMessageId: String(row.local_message_id),
    targetName: String(row.target_name),
    targetAgentId: optionalString(row.target_agent_id),
    payloadJson: String(row.payload_json),
    status,
    attempts: Number(row.attempts ?? 0),
    lastError: optionalString(row.last_error),
    createdAt: Number(row.created_at),
    updatedAt: Number(row.updated_at),
    deliveredAt: optionalNumber(row.delivered_at),
  };
}

function toProjectedRemoteAgentRow(row: Row): ProjectedRemoteAgentRow {
  const node = String(row.node_name);
  const remoteName = String(row.remote_name);
  const linkStatus = parsePeerLinkStatus(row.link_status);
  const rosterSynced = Number(row.link_roster_synced ?? 0) !== 0;
  const homePresence = optionalString(row.presence) ?? "offline";
  // Cached remote rows stay `unreachable` across disconnect AND reconnect until the
  // current link connection commits a fresh monotonic `roster.snapshot`.
  const linkLive = linkStatus === "connected" && rosterSynced;
  const presence = linkLive ? homePresence : "unreachable";
  return {
    node,
    agentId: String(row.agent_id),
    remoteName,
    qualifiedName: formatQualifiedRemoteName(remoteName, node),
    sessionId: optionalString(row.session_id),
    runtimeId: optionalString(row.runtime_id),
    harness: String(row.harness),
    mode: String(row.mode),
    transport: optionalString(row.transport),
    cwd: optionalString(row.cwd),
    tier: optionalString(row.tier),
    homePresence,
    presence,
    linkStatus,
    rosterSynced,
    active: linkLive && Number(row.active) !== 0,
    currentWork: optionalString(row.current_work),
    modelReportRevision: optionalNumber(row.model_report_revision),
    modelReportJson: optionalString(row.model_report_json),
    startedAt: Number(row.started_at),
    stoppedAt: optionalNumber(row.stopped_at),
    lastHeartbeat: optionalNumber(row.last_heartbeat),
    updatedAt: Number(row.updated_at),
  };
}

function toPeerGrantRow(row: Row): PeerGrantRow {
  return {
    node: String(row.node_name),
    subjectKind: String(row.subject_kind) === "thread" ? "thread" : "agent",
    subjectId: String(row.subject_id),
    threadId: optionalString(row.thread_id),
    capabilities: parseCapabilities(row.capabilities_json),
    createdAt: Number(row.created_at),
    revokedAt: optionalNumber(row.revoked_at),
  };
}

function toPeerInviteRow(row: Row): PeerInviteRow {
  return {
    protocolVersion: Number(row.protocol_version ?? 1),
    visibility: readPeerVisibility(row.visibility_json),
    inviteId: String(row.invite_id),
    node: String(row.node_name),
    mode: parsePeerLinkMode(row.mode),
    ownerName: optionalString(row.owner_name),
    expiresAt: Number(row.expires_at),
    consumedAt: optionalNumber(row.consumed_at),
    revokedAt: optionalNumber(row.revoked_at),
    grants: parseInviteGrants(row.grants_json),
    createdAt: Number(row.created_at),
  };
}

function parsePeerLinkMode(value: unknown): PeerLinkMode {
  return String(value ?? "") === "owner" ? "owner" : "talk";
}

function parsePeerLinkApprovalState(value: unknown): PeerLinkApprovalState {
  const s = String(value ?? "");
  if (s === "pending" || s === "refused" || s === "approved") return s;
  return "approved";
}

function parsePeerLinkStatus(value: unknown): PeerLinkStatus {
  const s = String(value ?? "");
  if (s === "connecting" || s === "connected" || s === "disconnected" || s === "error") {
    return s;
  }
  return "disconnected";
}

function parseCapabilities(raw: unknown): PeerGrantCapability[] {
  if (typeof raw !== "string" || !raw) return [];
  try {
    const parsed = JSON.parse(raw) as unknown;
    if (!Array.isArray(parsed)) return [];
    return parsed.filter((c): c is PeerGrantCapability => typeof c === "string" && c.length > 0);
  } catch {
    return [];
  }
}

function parseInviteGrants(raw: unknown): PeerInviteGrantSpec[] {
  if (typeof raw !== "string" || !raw) return [];
  try {
    const parsed = JSON.parse(raw) as unknown;
    if (!Array.isArray(parsed)) return [];
    return parsed
      .filter(
        (g): g is PeerInviteGrantSpec =>
          Boolean(g) &&
          typeof g === "object" &&
          ((g as PeerInviteGrantSpec).subjectKind === "agent" ||
            (g as PeerInviteGrantSpec).subjectKind === "thread") &&
          typeof (g as PeerInviteGrantSpec).subjectId === "string" &&
          (g as PeerInviteGrantSpec).subjectId.length > 0,
      )
      .map((g) => ({
        subjectKind: g.subjectKind,
        subjectId: g.subjectId,
        ...(typeof g.threadId === "string" && g.threadId.trim().length > 0
          ? { threadId: g.threadId.trim() }
          : {}),
        ...(Array.isArray(g.capabilities) ? { capabilities: g.capabilities } : {}),
      }));
  } catch {
    return [];
  }
}

function optionalString(value: unknown): string | undefined {
  return typeof value === "string" && value.length > 0 ? value : undefined;
}

function optionalNumber(value: unknown): number | undefined {
  return typeof value === "number" && Number.isFinite(value) ? value : undefined;
}
