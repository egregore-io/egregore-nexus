/**
 * T-1868 `.70 -> .71` idempotent legacy Gateway durable data importer.
 *
 * Runs strictly inside Gateway's `onEnable` / `onUpgrade` lifecycle hook (with daemon-minted
 * `NEXUS_PLUGIN_DB_TOKEN` where `in_migration_hook = true`).
 *
 * Invariants:
 * - Reads pre-cutover `.70` data exclusively via the strictly-gated read-only daemon RPC
 *   `plugin.legacy.export_gateway_store` (zero direct legacy DB opens, zero mutation/deletion of
 *   legacy `.70` files so `.71 -> .70` rollback remains 100% intact).
 * - Checks the durable `keep`-retained marker row (`gateway_id_sequences.name =
 *   'legacy_gateway_db_import_v1'`) BEFORE importing and writes it ONLY AFTER full import
 *   completion, so deleted `.71` rows can never be resurrected on subsequent restarts or upgrades.
 * - Normalizes `.70` confirmed `owner_devices` (`core_sync_pending = 0` & `last_synced_grant_revision < 1`)
 *   and `remote_access_policy` (`core_sync_pending = 0` & `last_synced_policy_revision < 1`) so
 *   existing `.70` paired phones remain immediately valid on `.71` while preserving genuinely
 *   pending (`core_sync_pending = 1`) rows fail-closed for Core recovery.
 * - Advances `gateway_id_sequences` high-water marks for numeric-ID tables after import so
 *   subsequent `.71` writes never collide on primary keys.
 */
import { callDaemonQuery, type DaemonIpcCallOptions } from "../daemon/ipc";
import { GATEWAY_SERVICE_IPC_CALLER } from "../daemon/ipcQuery.mjs";
import type { GatewayPluginDbClient, PluginSqlParam, PluginSqlStatement } from "./pluginDbClient";

export const LEGACY_GATEWAY_IMPORT_MARKER = "legacy_gateway_db_import_v1";
export const LEGACY_GATEWAY_INGRESS_CALLER_PRINCIPAL_MARKER =
  "legacy_gateway_ingress_caller_principal_v1";
const LEGACY_IMPORT_CURSOR_PREFIX = "legacy_import_cursor:";

const IMPORT_PAGE_SIZE = 500;
const IMPORT_BATCH_MAX_STATEMENTS = 400;
const IMPORT_BATCH_MAX_BYTES = 3 * 1024 * 1024;
const LEGACY_EXPORT_TIMEOUT_MS = 60_000;

export interface LegacyTableVerification {
  legacyTable: string;
  targetTable: `gateway_${string}`;
  sourceRows: number;
  prefixedShadowRows?: number;
  targetRows: number;
  sourceDigest: string | null;
  prefixedShadowDigest?: string | null;
  targetDigest: string | null;
  digestVerified: boolean;
}

export interface LegacyGatewayImportResult {
  imported: boolean;
  alreadyImported: boolean;
  legacyPresent: boolean;
  tablesImported: number;
  rowsImported: number;
  verifications: LegacyTableVerification[];
}

interface LegacyTableMapping {
  legacyName: string;
  renamedColumns?: Readonly<Record<string, string>>;
  targetTable: `gateway_${string}`;
  columns: readonly string[];
  /** Optional sequence name in `gateway_id_sequences` to advance to `MAX(id)` after import. */
  numericIdSequence?: string;
  /** Replace existing singleton row on conflict (e.g. `gateway_durable_queue_meta` seeded before import). */
  replaceSingleton?: boolean;
  /** Optional per-row normalizer for `.70 -> .71` schema parity. */
  normalizeRow?: (row: Record<string, PluginSqlParam>) => void;
}

function normalizeLegacyOwnerDeviceRow(row: Record<string, PluginSqlParam>): void {
  const pending = Number(row.core_sync_pending ?? 0);
  const lastSynced = Number(row.last_synced_grant_revision ?? 0);
  const grantRev = Math.max(1, Number(row.grant_revision ?? 1) || 1);
  // `.70` `approveDeviceEnrollment` synced `grantRevision = 1` to Core and committed
  // `core_sync_pending = 0, last_synced_grant_revision = 0`. `.71` D1-D9 requires
  // `last_synced_grant_revision >= 1` for confirmed devices while keeping genuinely pending
  // approvals (`core_sync_pending === 1 && last_synced_grant_revision === 0`) fail-closed.
  if (pending === 0 && (!Number.isFinite(lastSynced) || lastSynced < 1)) {
    row.last_synced_grant_revision = grantRev;
  }
}

function normalizeLegacyRemoteAccessPolicyRow(row: Record<string, PluginSqlParam>): void {
  const pending = Number(row.core_sync_pending ?? 0);
  const lastSynced = Number(row.last_synced_policy_revision ?? 0);
  const policyRev = Math.max(1, Number(row.policy_revision ?? 1) || 1);
  if (pending === 0 && (!Number.isFinite(lastSynced) || lastSynced < 1)) {
    row.last_synced_policy_revision = policyRev;
  }
}

const LEGACY_TABLE_MAPPINGS: readonly LegacyTableMapping[] = Object.freeze([
  // Parents first (principals before aliases/subject_bindings, owner_devices before grants/sessions).
  {
    legacyName: "principals",
    targetTable: "gateway_principals",
    columns: ["principal_id", "kind", "access", "created_at"],
  },
  {
    legacyName: "principal_aliases",
    targetTable: "gateway_principal_aliases",
    columns: ["principal_id", "alias"],
  },
  {
    legacyName: "subject_bindings",
    targetTable: "gateway_subject_bindings",
    columns: ["provider", "external_user_id", "principal_id", "display_name", "created_at"],
  },
  {
    legacyName: "credentials",
    targetTable: "gateway_credentials",
    columns: [
      "credential_id",
      "principal_id",
      "kind",
      "secret_hash",
      "scopes_json",
      "expires_at",
      "revoked_at",
      "created_at",
      "last_used_at",
      "metadata_json",
    ],
  },
  {
    legacyName: "human_user",
    targetTable: "gateway_human_user",
    columns: [
      "name_key",
      "name",
      "password_hash",
      "client_key",
      "project",
      "daemon_session_id",
      "human_user_id",
      "created_at",
      "updated_at",
    ],
  },
  {
    legacyName: "human_session",
    targetTable: "gateway_human_session",
    columns: [
      "cookie_token",
      "name",
      "client_key",
      "project",
      "daemon_session_id",
      "human_user_id",
      "principal_id",
      "session_locality",
      "created_at",
    ],
  },
  {
    legacyName: "rest_bearer_token",
    targetTable: "gateway_rest_bearer_token",
    columns: [
      "token_id",
      "family_id",
      "actor_name",
      "actor_project",
      "actor_kind",
      "actor_tier",
      "scopes_json",
      "access_hash",
      "refresh_hash",
      "expires_at",
      "refresh_expires_at",
      "revoked_at",
      "last_used_at",
      "created_at",
      "actor_session_id",
      "actor_agent_id",
      "actor_runtime_id",
      "actor_client_key",
    ],
  },
  {
    legacyName: "owner_devices",
    targetTable: "gateway_owner_devices",
    columns: [
      "device_id",
      "label",
      "device_kind",
      "auth_kind",
      "public_key_spki_b64",
      "credential_id",
      "key_epoch",
      "role",
      "owner_name",
      "status",
      "grant_revision",
      "resources_json",
      "operate_expires_at",
      "core_sync_pending",
      "last_synced_grant_revision",
      "created_at",
      "approved_at",
      "last_seen_at",
      "revoked_at",
      "revoked_reason",
    ],
    normalizeRow: normalizeLegacyOwnerDeviceRow,
  },
  {
    legacyName: "device_enrollments",
    targetTable: "gateway_device_enrollments",
    columns: [
      "enrollment_id",
      "code_hash",
      "confirmation_code",
      "label",
      "device_kind",
      "auth_kind",
      "public_key_spki_b64",
      "credential_id",
      "status",
      "expires_at",
      "created_at",
      "claimed_at",
      "resolved_at",
      "approved_device_id",
    ],
  },
  {
    legacyName: "device_grants",
    targetTable: "gateway_device_grants",
    columns: ["device_id", "scope", "granted_at", "updated_at"],
  },
  {
    legacyName: "device_challenges",
    targetTable: "gateway_device_challenges",
    columns: ["challenge_id", "device_id", "challenge_b64", "expires_at", "used_at", "created_at"],
  },
  {
    legacyName: "device_sessions",
    targetTable: "gateway_device_sessions",
    columns: [
      "session_id",
      "token_hash",
      "device_id",
      "key_epoch",
      "policy_revision",
      "expires_at",
      "revoked_at",
      "created_at",
      "last_seen_at",
      "last_activity_at",
    ],
  },
  {
    legacyName: "access_audit",
    targetTable: "gateway_access_audit",
    columns: [
      "id",
      "occurred_at",
      "event_type",
      "actor_kind",
      "actor_id",
      "device_id",
      "target_scope",
      "outcome",
      "reason",
    ],
    numericIdSequence: "gateway_access_audit",
  },
  {
    legacyName: "remote_access_policy",
    targetTable: "gateway_remote_access_policy",
    columns: [
      "id",
      "enabled",
      "carrier_mode",
      "public_url",
      "relay_url",
      "relay_consent_at",
      "relay_consent_host",
      "policy_revision",
      "core_sync_pending",
      "last_synced_policy_revision",
      "updated_at",
    ],
    normalizeRow: normalizeLegacyRemoteAccessPolicyRow,
  },
  {
    legacyName: "gateway_ingress",
    targetTable: "gateway_ingress",
    columns: [
      "idempotency_key",
      "command_id",
      "status",
      "request_json",
      "result_json",
      "error_json",
      "created_at",
      "updated_at",
      "caller_principal_id",
    ],
  },
  {
    legacyName: "notifications",
    targetTable: "gateway_notifications",
    columns: ["notification_id", "message_id", "source", "target_json", "summary", "body", "created_at"],
  },
  {
    legacyName: "notification_reads",
    targetTable: "gateway_notification_reads",
    columns: ["item_id", "reader_scope", "read_at"],
  },
  {
    legacyName: "peer_links",
    targetTable: "gateway_peer_links",
    columns: [
      "node_name",
      "link_id",
      "wire_node_name",
      "url",
      "direction",
      "mode",
      "approval_state",
      "owner_name",
      "fingerprint",
      "generation",
      "protocol_version",
      "visibility_json",
      "token_hash",
      "token_secret",
      "status",
      "roster_synced",
      "roster_revision",
      "last_connected_at",
      "last_disconnected_at",
      "last_error",
      "remote_node_id",
      "remote_nexus_version",
      "created_at",
      "updated_at",
    ],
  },
  {
    legacyName: "peer_retired_labels",
    targetTable: "gateway_peer_retired_labels",
    columns: ["label", "link_id", "remote_node_id", "retired_at"],
  },
  {
    legacyName: "peer_remote_agents",
    targetTable: "gateway_peer_remote_agents",
    columns: [
      "node_name",
      "agent_id",
      "remote_name",
      "session_id",
      "runtime_id",
      "harness",
      "mode",
      "transport",
      "cwd",
      "tier",
      "presence",
      "active",
      "current_work",
      "model_report_revision",
      "model_report_json",
      "started_at",
      "stopped_at",
      "last_heartbeat",
      "updated_at",
    ],
  },
  {
    legacyName: "peer_shared_threads",
    targetTable: "gateway_peer_shared_threads",
    columns: ["thread_name", "node_name", "thread_id", "remote_thread_id", "unshared_at", "created_at"],
  },
  {
    legacyName: "peer_grants",
    targetTable: "gateway_peer_grants",
    columns: ["node_name", "subject_kind", "subject_id", "thread_id", "capabilities_json", "created_at", "revoked_at"],
  },
  {
    legacyName: "peer_invites",
    targetTable: "gateway_peer_invites",
    columns: [
      "invite_id",
      "node_name",
      "mode",
      "owner_name",
      "token_hash",
      "expires_at",
      "consumed_at",
      "revoked_at",
      "grants_json",
      "protocol_version",
      "visibility_json",
      "created_at",
    ],
  },
  {
    legacyName: "peer_relay_members",
    targetTable: "gateway_peer_relay_members",
    columns: ["member_id", "label", "token_hash", "created_at", "revoked_at"],
  },
  {
    legacyName: "peer_relay_state",
    targetTable: "gateway_peer_relay_state",
    columns: ["id", "slot_id", "relay_url", "relay_source", "created_at"],
  },
  {
    legacyName: "peer_relay_nodes",
    targetTable: "gateway_peer_relay_nodes",
    columns: [
      "node_id",
      "public_key_fingerprint",
      "public_key_spki_b64",
      "key_epoch",
      "revoked_at",
      "first_seen_at",
      "last_seen_at",
    ],
  },
  {
    legacyName: "remote_tunnel_nodes",
    targetTable: "gateway_remote_tunnel_nodes",
    columns: [
      "node_id",
      "public_key_fingerprint",
      "public_key_spki_b64",
      "key_epoch",
      "first_seen_at",
      "last_seen_at",
    ],
  },
  {
    legacyName: "peer_thread_deliveries",
    targetTable: "gateway_peer_thread_deliveries",
    columns: [
      "peer_node",
      "message_id",
      "thread_name",
      "origin_thread_id",
      "remote_thread_id",
      "remote_message_id",
      "created_at",
    ],
  },
  {
    legacyName: "peer_dm_deliveries",
    targetTable: "gateway_peer_dm_deliveries",
    columns: [
      "origin_node",
      "delivery_id",
      "caller_key",
      "peer_node",
      "target_name",
      "target_agent_id",
      "remote_message_id",
      "local_message_id",
      "peer_link_id",
      "peer_node_id",
      "peer_link_generation",
      "sender_agent_id",
      "sender_name",
      "sender_kind",
      "sender_locality",
      "sender_access",
      "created_at",
    ],
  },
  {
    legacyName: "peer_dm_outbox",
    targetTable: "gateway_peer_dm_outbox",
    columns: [
      "delivery_id",
      "origin_node",
      "peer_node",
      "peer_link_id",
      "peer_node_id",
      "peer_link_generation",
      "local_message_id",
      "target_name",
      "target_agent_id",
      "payload_json",
      "status",
      "attempts",
      "last_error",
      "created_at",
      "updated_at",
      "delivered_at",
    ],
  },
  {
    legacyName: "peer_delivery_failures",
    targetTable: "gateway_peer_delivery_failures",
    columns: ["report_id", "link_id", "node_id", "generation", "report_json", "state", "last_attempt_at", "created_at"],
  },
  {
    legacyName: "im_accounts",
    targetTable: "gateway_im_accounts",
    columns: [
      "account_id",
      "adapter",
      "provider",
      "workspace",
      "agent_id",
      "agent_name",
      "mode",
      "im_user_id",
      "secret_key",
      "config_json",
      "enabled",
      "enabled_at",
      "state",
      "state_reason",
      "created_at",
      "updated_at",
    ],
  },
  {
    legacyName: "im_rooms",
    targetTable: "gateway_im_rooms",
    columns: ["provider", "workspace", "room_id", "thread_name", "direction", "created_by", "created_at"],
  },
  {
    legacyName: "im_identity_links",
    targetTable: "gateway_im_identity_links",
    columns: ["provider", "im_user_id", "principal_id", "linked_by", "created_at"],
  },
  {
    legacyName: "im_policy",
    targetTable: "gateway_im_policy",
    columns: ["rule_id", "account_id", "subject", "resource", "action", "effect", "created_at"],
  },
  {
    legacyName: "transport_lane_bindings",
    targetTable: "gateway_transport_lane_bindings",
    columns: ["provider", "external_chat_id", "lane_kind", "lane_name", "created_at", "account_id"],
  },
  {
    legacyName: "transport_secrets",
    targetTable: "gateway_transport_secrets",
    columns: ["key", "value", "updated_at"],
  },
  {
    legacyName: "transport_ingress",
    targetTable: "gateway_transport_ingress",
    columns: ["provider", "ingress_id", "received_at"],
  },
  {
    legacyName: "transport_outbox",
    targetTable: "gateway_transport_outbox",
    columns: [
      "obligation_id",
      "message_id",
      "provider",
      "external_chat_id",
      "lane_kind",
      "lane_name",
      "text",
      "state",
      "external_message_id",
      "created_at",
      "settled_at",
      "attempted_at",
      "account_id",
      "thread_ref",
      "attachments_json",
    ],
  },
  {
    legacyName: "hook_verdicts",
    targetTable: "gateway_hook_verdicts",
    columns: [
      "id",
      "lane_key",
      "seq",
      "invocation_id",
      "hook_id",
      "verdict",
      "reason",
      "timed_out",
      "duration_ms",
      "raw_sha256",
      "modified_sha256",
      "diff_summary_json",
      "created_ms",
    ],
    numericIdSequence: "gateway_hook_verdicts",
  },
  {
    legacyName: "hook_pipeline_evaluations",
    targetTable: "gateway_hook_pipeline_evaluations",
    columns: [
      "evaluation_id",
      "message_id",
      "event",
      "registry_generation",
      "original_message_json",
      "state",
      "started_at",
      "completed_at",
      "result_json",
    ],
  },
  {
    legacyName: "hook_handler_executions",
    targetTable: "gateway_hook_handler_executions",
    columns: [
      "invocation_id",
      "evaluation_id",
      "hook_id",
      "event",
      "artifact_digest",
      "started_at",
      "completed_at",
      "outcome",
      "executed_by_json",
      "result_json",
    ],
  },
  {
    legacyName: "hook_receipt_completion",
    targetTable: "gateway_hook_receipt_completion",
    columns: [
      "message_id",
      "invocation_id",
      "state",
      "claimed_at",
      "completed_at",
      "metadata_patch_json",
      "executed_by_json",
      "merge_acked_at",
      "last_error",
      "attempts",
      "merge_attempts",
    ],
  },
  {
    legacyName: "hotcache_cursors",
    targetTable: "gateway_hotcache_cursors",
    columns: ["consumer_id", "epoch", "chunk_id", "last_seq", "updated_ms"],
  },
  {
    legacyName: "hotcache_gaps",
    targetTable: "gateway_hotcache_gaps",
    columns: ["id", "consumer_id", "from_seq", "to_seq", "missed_count", "from_ms", "to_ms", "reason"],
    numericIdSequence: "gateway_hotcache_gaps",
  },
  {
    legacyName: "mcp_acl_audit",
    targetTable: "gateway_mcp_acl_audit",
    columns: ["id", "revision", "actor", "at", "doc_json", "changes_json"],
    numericIdSequence: "gateway_mcp_acl_audit",
  },
  {
    legacyName: "mcp_access_denials",
    targetTable: "gateway_mcp_access_denials",
    columns: ["id", "at", "subject", "resource", "action", "reason", "decided_by_json"],
    numericIdSequence: "gateway_mcp_access_denials",
  },
  {
    legacyName: "processing_jobs",
    targetTable: "gateway_processing_jobs",
    columns: ["sequence", "invocation_id", "lane", "record_json", "record_digest", "byte_count"],
  },
  {
    legacyName: "processing_handoffs",
    targetTable: "gateway_processing_handoffs",
    columns: ["sequence", "handoff_id", "lane", "record_json", "record_digest", "byte_count"],
  },
  {
    legacyName: "projection_cursors",
    renamedColumns: { source: "consumer_id", through_seq: "last_seq" },
    targetTable: "gateway_projection_cursors",
    columns: ["consumer_id", "daemon_epoch", "last_seq", "updated_at"],
  },
  {
    legacyName: "projection_after_commit_obligations",
    targetTable: "gateway_after_commit_obligations",
    columns: [
      "event_id",
      "daemon_epoch",
      "seq",
      "kind",
      "message_id",
      "event_json",
      "state",
      "attempts",
      "last_error",
      "created_at",
      "updated_at",
    ],
  },
  {
    legacyName: "durable_queue_meta",
    targetTable: "gateway_durable_queue_meta",
    columns: ["id", "durable_epoch", "durable_floor_seq", "updated_at"],
    replaceSingleton: true,
  },
  {
    legacyName: "durable_events",
    targetTable: "gateway_durable_events",
    columns: [
      "seq",
      "event_id",
      "daemon_epoch",
      "daemon_seq",
      "topic",
      "kind",
      "occurred_at",
      "payload_json",
      "payload_bytes",
    ],
  },
]);

function decodeWireParam(raw: unknown): PluginSqlParam {
  if (raw === null || raw === undefined) return null;
  if (typeof raw === "string" || typeof raw === "number" || typeof raw === "boolean") {
    return raw;
  }
  if (typeof raw === "object" && !Array.isArray(raw)) {
    const obj = raw as Record<string, unknown>;
    if (typeof obj.$blobBase64 === "string" && Object.keys(obj).length === 1) {
      return new Uint8Array(Buffer.from(obj.$blobBase64, "base64url"));
    }
  }
  return JSON.stringify(raw);
}

interface LegacyExportDiscoveryResponse {
  present?: boolean;
  availableTables?: string[];
}

interface LegacyExportPageResponse {
  present?: boolean;
  columns?: string[];
  rows?: unknown[][];
  nextAfterRowid?: number | null;
  hasMore?: boolean;
}

interface LegacyExportStatsResponse {
  present?: boolean;
  rowCount?: number;
  digest?: string | null;
}

function estimateStatementBytes(stmt: PluginSqlStatement): number {
  let bytes = Buffer.byteLength(stmt.sql, "utf8") + 32;
  for (const param of stmt.params ?? []) {
    if (param === null || param === undefined) {
      bytes += 4;
    } else if (typeof param === "string") {
      bytes += Buffer.byteLength(param, "utf8") + 8;
    } else if (param instanceof Uint8Array) {
      bytes += Math.ceil((param.byteLength * 4) / 3) + 24;
    } else {
      bytes += 16;
    }
  }
  return bytes;
}

function splitMigrationChunks(
  stmts: readonly PluginSqlStatement[],
): PluginSqlStatement[][] {
  const chunks: PluginSqlStatement[][] = [];
  let current: PluginSqlStatement[] = [];
  let currentBytes = 0;
  for (const stmt of stmts) {
    const stmtBytes = estimateStatementBytes(stmt);
    if (
      current.length > 0 &&
      (current.length >= IMPORT_BATCH_MAX_STATEMENTS ||
        currentBytes + stmtBytes > IMPORT_BATCH_MAX_BYTES)
    ) {
      chunks.push(current);
      current = [];
      currentBytes = 0;
    }
    current.push(stmt);
    currentBytes += stmtBytes;
  }
  if (current.length > 0) {
    chunks.push(current);
  }
  return chunks;
}

const U64_MASK = (1n << 64n) - 1n;

/**
 * Combines two 256-bit additive multiset digests produced by Rust
 * `compute_sqlite_table_digest_sync` (4 little-endian wrapping u64 lanes).
 * For any two disjoint row sets A and B over identical columns,
 * `addMultisetDigests(digest(A), digest(B)) === digest(A ∪ B)`.
 */
export function addMultisetDigests(a: string, b: string): string | null {
  if (!/^[0-9a-f]{64}$/i.test(a) || !/^[0-9a-f]{64}$/i.test(b)) return null;
  const bufA = Buffer.from(a, "hex");
  const bufB = Buffer.from(b, "hex");
  const out = Buffer.alloc(32);
  for (let lane = 0; lane < 4; lane += 1) {
    const offset = lane * 8;
    const sum = (bufA.readBigUInt64LE(offset) + bufB.readBigUInt64LE(offset)) & U64_MASK;
    out.writeBigUInt64LE(sum, offset);
  }
  return out.toString("hex");
}

function sameStringArray(a: readonly string[], b: readonly string[]): boolean {
  if (a.length !== b.length) return false;
  for (let i = 0; i < a.length; i += 1) {
    if (a[i] !== b[i]) return false;
  }
  return true;
}

/**
 * Idempotently and resumaby import durable `.70` Gateway data — plus any `.71`-window `gateway_*`
 * shadow rows written into legacy `gateway.db` while a stale `NEXUS_GATEWAY_DB` override pointed
 * `.71` at the legacy file — into `.71` `gateway_*` tables inside `nexus.db` via the strictly-gated
 * `plugin.legacy.export_gateway_store` daemon RPC.
 *
 * - Persists a resumable `rowid` cursor per source table inside `gateway_id_sequences` atomically
 *   with every migration batch so interrupted imports pick up cleanly without duplicating rows.
 * - Imports `.70` legacy rows first (preserving `.70` normalizers and singletons), then imports
 *   `.71`-window `gateway_*` shadow rows with `ON CONFLICT DO NOTHING` (preserving native `.71`
 *   fields such as `last_synced_grant_revision` and never overwriting `.70` singletons with
 *   auto-seeded startup rows).
 * - Verifies per-table row counts AND deterministic SHA-256 multiset digests (including combined
 *   disjoint-union digests when both legacy and `.71`-window shadow rows are present) BEFORE
 *   clearing temporary cursors and stamping the one-time `legacy_gateway_db_import_v1` marker.
 */
export async function importLegacyGatewayStoreIfPresent(
  pluginDb: GatewayPluginDbClient,
  opts?: DaemonIpcCallOptions,
): Promise<LegacyGatewayImportResult> {
  const ipcOpts: DaemonIpcCallOptions = {
    nexusHome: opts?.nexusHome ?? pluginDb.configuredNexusHome,
    timeoutMs: opts?.timeoutMs ?? LEGACY_EXPORT_TIMEOUT_MS,
    requestId: opts?.requestId,
    signal: opts?.signal,
  };

  // Check one-time durable completion marker first: once stamped, NEVER re-import so deleted
  // `.71` rows cannot be resurrected on subsequent restarts or upgrades.
  const markerCheck = await pluginDb.query(
    "SELECT next_id FROM gateway_id_sequences WHERE name = ? LIMIT 1",
    [LEGACY_GATEWAY_IMPORT_MARKER],
    ipcOpts,
  );
  if (markerCheck.rows.length > 0) {
    return {
      imported: false,
      alreadyImported: true,
      legacyPresent: false,
      tablesImported: 0,
      rowsImported: 0,
      verifications: [],
    };
  }

  const discovery = (await callDaemonQuery(
    "plugin.legacy.export_gateway_store",
    { pluginToken: pluginDb.currentPluginToken },
    GATEWAY_SERVICE_IPC_CALLER,
    ipcOpts,
  )) as LegacyExportDiscoveryResponse;

  const legacyPresent = discovery?.present === true;
  const available = new Set(Array.isArray(discovery?.availableTables) ? discovery.availableTables : []);

  let tablesImported = 0;
  let rowsImported = 0;
  const importedColumnsBySource = new Map<
    string,
    { sourceCols: string[]; targetCols: string[] }
  >();
  const verifications: LegacyTableVerification[] = [];

  if (legacyPresent && available.size > 0) {
    // Load any persisted per-source resume cursors from an interrupted earlier attempt.
    const cursorRows = await pluginDb.queryObjects<{ name: string; next_id: number }>(
      "SELECT name, next_id FROM gateway_id_sequences WHERE name LIKE ?",
      [`${LEGACY_IMPORT_CURSOR_PREFIX}%`],
      ipcOpts,
    );
    const savedCursors = new Map<string, number>();
    for (const row of cursorRows.rows) {
      if (typeof row.name === "string" && row.name.startsWith(LEGACY_IMPORT_CURSOR_PREFIX)) {
        const tbl = row.name.slice(LEGACY_IMPORT_CURSOR_PREFIX.length);
        const val = Number(row.next_id ?? 0);
        if (Number.isSafeInteger(val) && val > 0) {
          savedCursors.set(tbl, val);
        }
      }
    }

    const importSourceTable = async (
      mapping: LegacyTableMapping,
      sourceTable: string,
      isPrefixedShadow: boolean,
    ): Promise<{ rowsAdded: number; maxNumericId: number }> => {
      const cursorKey = `${LEGACY_IMPORT_CURSOR_PREFIX}${sourceTable}`;
      let afterRowid = savedCursors.get(sourceTable) ?? 0;
      let rowsAdded = 0;
      let maxNumericId = 0;
      let discoveredSourceCols: string[] | null = null;
      let discoveredTargetCols: string[] | null = null;
      const renamedColumns = isPrefixedShadow ? undefined : mapping.renamedColumns;
      const normalizeRow = isPrefixedShadow ? undefined : mapping.normalizeRow;
      const replaceSingleton = isPrefixedShadow ? false : Boolean(mapping.replaceSingleton);

      while (true) {
        const page = (await callDaemonQuery(
          "plugin.legacy.export_gateway_store",
          {
            pluginToken: pluginDb.currentPluginToken,
            table: sourceTable,
            afterRowid,
            limit: IMPORT_PAGE_SIZE,
          },
          GATEWAY_SERVICE_IPC_CALLER,
          ipcOpts,
        )) as LegacyExportPageResponse;

        const exportedCols = Array.isArray(page?.columns) ? page.columns : [];
        const rawRows = Array.isArray(page?.rows) ? page.rows : [];
        const allowedSet = new Set(mapping.columns);
        const colIndices: Array<{ sourceCol: string; col: string; idx: number }> = [];
        for (let i = 0; i < exportedCols.length; i += 1) {
          const sourceCol = exportedCols[i]!;
          const col = renamedColumns?.[sourceCol] ?? sourceCol;
          if (allowedSet.has(col)) {
            colIndices.push({ sourceCol, col, idx: i });
          }
        }
        if (colIndices.length > 0 && !discoveredSourceCols) {
          discoveredSourceCols = colIndices.map((c) => c.sourceCol);
          discoveredTargetCols = colIndices.map((c) => c.col);
        }
        if (rawRows.length === 0 || colIndices.length === 0) break;

        const stmts: PluginSqlStatement[] = [];
        for (const rawRow of rawRows) {
          const obj: Record<string, PluginSqlParam> = {};
          for (const { col, idx } of colIndices) {
            obj[col] = decodeWireParam(rawRow[idx]);
          }
          if (normalizeRow) {
            normalizeRow(obj);
          }
          const insertCols = colIndices.map((c) => c.col);
          if (insertCols.length === 0) continue;

          if (mapping.numericIdSequence) {
            const idNum = Number(obj.id ?? 0);
            if (Number.isSafeInteger(idNum) && idNum > maxNumericId) {
              maxNumericId = idNum;
            }
          }

          const placeholders = insertCols.map(() => "?").join(", ");
          const conflictClause = replaceSingleton
            ? `ON CONFLICT(id) DO UPDATE SET ${insertCols
                .filter((c) => c !== "id")
                .map((c) => `${c} = excluded.${c}`)
                .join(", ")}`
            : "ON CONFLICT DO NOTHING";
          stmts.push({
            sql: `INSERT INTO ${mapping.targetTable} (${insertCols.join(", ")}) VALUES (${placeholders}) ${conflictClause}`,
            params: insertCols.map((c) => obj[c]!),
          });
        }

        const chunks = splitMigrationChunks(stmts);
        for (let ci = 0; ci < chunks.length; ci += 1) {
          const chunk = chunks[ci]!;
          const isFinalChunkOfPage = ci === chunks.length - 1;
          const batchStatements: PluginSqlStatement[] =
            isFinalChunkOfPage && typeof page.nextAfterRowid === "number"
              ? [
                  ...chunk,
                  {
                    sql: `INSERT INTO gateway_id_sequences (name, next_id)
                          VALUES (?, ?)
                          ON CONFLICT(name) DO UPDATE SET next_id = MAX(gateway_id_sequences.next_id, excluded.next_id)`,
                    params: [cursorKey, page.nextAfterRowid],
                  },
                ]
              : chunk;
          const batchRes = await pluginDb.batch(batchStatements, "migration", ipcOpts);
          // Exclude the 1 cursor upsert change when reporting imported data rows.
          const dataChanges =
            isFinalChunkOfPage && typeof page.nextAfterRowid === "number"
              ? Math.max(0, batchRes.totalChanges - 1)
              : batchRes.totalChanges;
          rowsAdded += dataChanges;
        }

        if (page?.hasMore !== true || typeof page.nextAfterRowid !== "number") {
          break;
        }
        afterRowid = page.nextAfterRowid;
      }

      if (discoveredSourceCols && discoveredTargetCols) {
        importedColumnsBySource.set(sourceTable, {
          sourceCols: discoveredSourceCols,
          targetCols: discoveredTargetCols,
        });
      }
      return { rowsAdded, maxNumericId };
    };

    for (const mapping of LEGACY_TABLE_MAPPINGS) {
      const hasLegacy = available.has(mapping.legacyName);
      const hasPrefixedShadow =
        mapping.targetTable !== mapping.legacyName && available.has(mapping.targetTable);
      if (!hasLegacy && !hasPrefixedShadow) continue;

      let tableRows = 0;
      let maxNumericId = 0;
      if (hasLegacy) {
        const res = await importSourceTable(mapping, mapping.legacyName, false);
        tableRows += res.rowsAdded;
        maxNumericId = Math.max(maxNumericId, res.maxNumericId);
      }
      if (hasPrefixedShadow) {
        const res = await importSourceTable(mapping, mapping.targetTable, true);
        tableRows += res.rowsAdded;
        maxNumericId = Math.max(maxNumericId, res.maxNumericId);
      }

      if (mapping.numericIdSequence) {
        // Compute high-water MAX(id) from the target table so resumed imports never under-advance
        // numeric ID sequences even when earlier rows were imported in a prior attempt.
        const maxRow = await pluginDb.queryObjects<{ max_id: number | null }>(
          `SELECT MAX(id) AS max_id FROM ${mapping.targetTable}`,
          [],
          ipcOpts,
        );
        const persistedMax = Number(maxRow.rows[0]?.max_id ?? 0);
        const effectiveMax = Math.max(maxNumericId, Number.isSafeInteger(persistedMax) ? persistedMax : 0);
        if (effectiveMax > 0) {
          await pluginDb.batch(
            [
              {
                sql: `INSERT INTO gateway_id_sequences (name, next_id)
                      VALUES (?, ?)
                      ON CONFLICT(name) DO UPDATE SET next_id = MAX(gateway_id_sequences.next_id, excluded.next_id)`,
                params: [mapping.numericIdSequence, effectiveMax],
              },
            ],
            "migration",
            ipcOpts,
          );
        }
      }

      if (tableRows > 0) {
        tablesImported += 1;
        rowsImported += tableRows;
      }
    }

    const resolveSourceColumns = async (
      mapping: LegacyTableMapping,
      sourceTable: string,
      isPrefixedShadow: boolean,
    ): Promise<{ sourceCols: string[]; targetCols: string[] } | null> => {
      const cached = importedColumnsBySource.get(sourceTable);
      if (cached) return cached;
      const probe = (await callDaemonQuery(
        "plugin.legacy.export_gateway_store",
        {
          pluginToken: pluginDb.currentPluginToken,
          table: sourceTable,
          afterRowid: 0,
          limit: 1,
        },
        GATEWAY_SERVICE_IPC_CALLER,
        ipcOpts,
      )) as LegacyExportPageResponse;
      const exportedCols = Array.isArray(probe?.columns) ? probe.columns : [];
      const allowedSet = new Set(mapping.columns);
      const renamedColumns = isPrefixedShadow ? undefined : mapping.renamedColumns;
      const srcCols: string[] = [];
      const dstCols: string[] = [];
      for (const sourceCol of exportedCols) {
        const targetCol = renamedColumns?.[sourceCol] ?? sourceCol;
        if (allowedSet.has(targetCol)) {
          srcCols.push(sourceCol);
          dstCols.push(targetCol);
        }
      }
      if (srcCols.length === 0) return null;
      return { sourceCols: srcCols, targetCols: dstCols };
    };

    const querySourceStats = async (
      sourceTable: string,
      sourceCols: string[],
    ): Promise<{ rowCount: number; digest: string | null }> => {
      const stats = (await callDaemonQuery(
        "plugin.legacy.export_gateway_store",
        {
          pluginToken: pluginDb.currentPluginToken,
          table: sourceTable,
          mode: "stats",
          columns: sourceCols,
        },
        GATEWAY_SERVICE_IPC_CALLER,
        ipcOpts,
      )) as LegacyExportStatsResponse;
      return {
        rowCount: Number(stats?.rowCount ?? 0),
        digest: typeof stats?.digest === "string" ? stats.digest : null,
      };
    };

    // Verify per-table row counts AND deterministic SHA-256 multiset digests across BOTH legacy
    // `.70` tables and `.71`-window `gateway_*` shadow tables before stamping
    // `legacy_gateway_db_import_v1`. Fails closed on any missing row or content mismatch.
    for (const mapping of LEGACY_TABLE_MAPPINGS) {
      const hasLegacy = available.has(mapping.legacyName);
      const hasPrefixedShadow =
        mapping.targetTable !== mapping.legacyName && available.has(mapping.targetTable);
      if (!hasLegacy && !hasPrefixedShadow) continue;

      const legacyCols = hasLegacy
        ? await resolveSourceColumns(mapping, mapping.legacyName, false)
        : null;
      const prefixedCols = hasPrefixedShadow
        ? await resolveSourceColumns(mapping, mapping.targetTable, true)
        : null;
      if (!legacyCols && !prefixedCols) continue;

      const legacyStats = legacyCols
        ? await querySourceStats(mapping.legacyName, legacyCols.sourceCols)
        : { rowCount: 0, digest: null };
      const prefixedStats = prefixedCols
        ? await querySourceStats(mapping.targetTable, prefixedCols.sourceCols)
        : { rowCount: 0, digest: null };

      const sourceRows = legacyStats.rowCount;
      const sourceDigest = legacyStats.digest;
      const prefixedRows = prefixedStats.rowCount;
      const prefixedDigest = prefixedStats.digest;

      const digestCols =
        sourceRows === 0 && prefixedRows > 0 && prefixedCols
          ? prefixedCols.targetCols
          : (legacyCols ?? prefixedCols)!.targetCols;

      let targetRows: number;
      let targetDigest: string | null = null;
      if (
        (sourceDigest !== null || prefixedDigest !== null) &&
        typeof pluginDb.tableDigest === "function"
      ) {
        const targetStats = await pluginDb.tableDigest(
          mapping.targetTable,
          digestCols,
          ipcOpts,
        );
        targetRows = targetStats.rowCount;
        targetDigest = targetStats.digest;
      } else {
        const countRes = await pluginDb.queryObjects<{ cnt: number }>(
          `SELECT COUNT(*) AS cnt FROM ${mapping.targetTable}`,
          [],
          ipcOpts,
        );
        targetRows = Number(countRes.rows[0]?.cnt ?? 0);
      }

      const minRequiredRows = Math.max(sourceRows, prefixedRows);
      if (targetRows < minRequiredRows) {
        throw new Error(
          `legacy gateway import verification failed for ${mapping.legacyName} -> ${mapping.targetTable}: legacy=${sourceRows} prefixed=${prefixedRows} target=${targetRows}`,
        );
      }

      const sameColsForUnion = Boolean(
        legacyCols && prefixedCols && sameStringArray(legacyCols.targetCols, prefixedCols.targetCols),
      );
      let expectedDigest: string | null = null;
      if (prefixedRows === 0) {
        if (
          !mapping.normalizeRow &&
          !mapping.replaceSingleton &&
          sourceDigest !== null &&
          targetDigest !== null &&
          targetRows === sourceRows
        ) {
          expectedDigest = sourceDigest;
        }
      } else if (sourceRows === 0) {
        if (
          prefixedDigest !== null &&
          targetDigest !== null &&
          targetRows === prefixedRows
        ) {
          expectedDigest = prefixedDigest;
        }
      } else if (targetRows === sourceRows + prefixedRows) {
        // Exact disjoint union of legacy `.70` rows and `.71`-window `gateway_*` shadow rows
        // (e.g. `credentials` + `gateway_credentials`): verify combined 256-bit multiset digest.
        if (
          !mapping.normalizeRow &&
          !mapping.replaceSingleton &&
          sameColsForUnion &&
          sourceDigest !== null &&
          prefixedDigest !== null &&
          targetDigest !== null
        ) {
          expectedDigest = addMultisetDigests(sourceDigest, prefixedDigest);
        }
      } else if (targetRows === sourceRows) {
        // All `.71`-window shadow rows overlapped existing legacy `.70` PKs (e.g. `hook_*` or
        // `peer_relay_state`): verify target matches legacy digest bit-for-bit.
        if (
          !mapping.normalizeRow &&
          !mapping.replaceSingleton &&
          sourceDigest !== null &&
          targetDigest !== null
        ) {
          expectedDigest = sourceDigest;
        }
      }

      if (expectedDigest !== null && targetDigest !== null && targetDigest !== expectedDigest) {
        throw new Error(
          `legacy gateway import digest mismatch for ${mapping.legacyName} -> ${mapping.targetTable}: expected=${expectedDigest} target=${targetDigest}`,
        );
      }

      const record: LegacyTableVerification = {
        legacyTable: mapping.legacyName,
        targetTable: mapping.targetTable,
        sourceRows,
        ...(prefixedRows > 0 ? { prefixedShadowRows: prefixedRows } : {}),
        targetRows,
        sourceDigest,
        ...(prefixedRows > 0 ? { prefixedShadowDigest: prefixedDigest } : {}),
        targetDigest,
        digestVerified: Boolean(
          targetDigest &&
            (expectedDigest !== null ? targetDigest === expectedDigest : targetRows >= minRequiredRows),
        ),
      };
      verifications.push(record);
      if (sourceRows > 0 || prefixedRows > 0) {
        process.stderr.write(
          `[gateway:migration] verified ${mapping.legacyName}${prefixedRows > 0 ? `+${mapping.targetTable}` : ""} -> ${mapping.targetTable}: legacy=${sourceRows}${prefixedRows > 0 ? ` prefixed=${prefixedRows}` : ""} target=${targetRows} digest=${targetDigest ? targetDigest.slice(0, 12) : "n/a"}\n`,
        );
      }
    }
  }

  // Clear temporary resume cursors and stamp the one-time completion marker atomically ONLY
  // after every table passes row-count and digest verification.
  await pluginDb.batch(
    [
      {
        sql: "DELETE FROM gateway_id_sequences WHERE name LIKE ?",
        params: [`${LEGACY_IMPORT_CURSOR_PREFIX}%`],
      },
      {
        sql: `INSERT INTO gateway_id_sequences (name, next_id)
              VALUES (?, ?)
              ON CONFLICT(name) DO NOTHING`,
        params: [LEGACY_GATEWAY_IMPORT_MARKER, Date.now()],
      },
    ],
    "migration",
    ipcOpts,
  );

  return {
    imported: legacyPresent,
    alreadyImported: false,
    legacyPresent,
    tablesImported,
    rowsImported,
    verifications,
  };
}

export interface LegacyIngressCallerPrincipalBackfillResult {
  alreadyBackfilled: boolean;
  legacyPresent: boolean;
  sourceNonNullRows: number;
  rowsUpdated: number;
}

/**
 * One-time, idempotent, resumable additive backfill for `gateway_ingress.caller_principal_id`.
 *
 * Existing `8.3.71.1` databases already stamped `legacy_gateway_db_import_v1` before the 9th
 * `caller_principal_id` column was added to `gateway_ingress`. This backfill updates only
 * existing `gateway_ingress` rows whose `caller_principal_id IS NULL` (never resurrecting
 * deleted rows or overwriting newer values) and stamps its own durable completion marker.
 */
export async function backfillLegacyGatewayIngressCallerPrincipalIfPresent(
  pluginDb: GatewayPluginDbClient,
  opts?: DaemonIpcCallOptions,
): Promise<LegacyIngressCallerPrincipalBackfillResult> {
  const ipcOpts: DaemonIpcCallOptions = {
    nexusHome: opts?.nexusHome ?? pluginDb.configuredNexusHome,
    timeoutMs: opts?.timeoutMs ?? LEGACY_EXPORT_TIMEOUT_MS,
    requestId: opts?.requestId,
    signal: opts?.signal,
  };

  const markerCheck = await pluginDb.query(
    "SELECT next_id FROM gateway_id_sequences WHERE name = ? LIMIT 1",
    [LEGACY_GATEWAY_INGRESS_CALLER_PRINCIPAL_MARKER],
    ipcOpts,
  );
  if (markerCheck.rows.length > 0) {
    return {
      alreadyBackfilled: true,
      legacyPresent: false,
      sourceNonNullRows: 0,
      rowsUpdated: 0,
    };
  }

  const discovery = (await callDaemonQuery(
    "plugin.legacy.export_gateway_store",
    { pluginToken: pluginDb.currentPluginToken },
    GATEWAY_SERVICE_IPC_CALLER,
    ipcOpts,
  )) as LegacyExportDiscoveryResponse;

  const legacyPresent = discovery?.present === true;
  const available = new Set(
    Array.isArray(discovery?.availableTables) ? discovery.availableTables : [],
  );

  const cursorKey = `${LEGACY_IMPORT_CURSOR_PREFIX}gateway_ingress_caller_principal`;
  let sourceNonNullRows = 0;
  let rowsUpdated = 0;

  if (legacyPresent && available.has("gateway_ingress")) {
    const cursorRow = await pluginDb.queryObjects<{ next_id: number }>(
      "SELECT next_id FROM gateway_id_sequences WHERE name = ? LIMIT 1",
      [cursorKey],
      ipcOpts,
    );
    let afterRowid = Number(cursorRow.rows[0]?.next_id ?? 0);
    if (!Number.isSafeInteger(afterRowid) || afterRowid < 0) afterRowid = 0;

    while (true) {
      const page = (await callDaemonQuery(
        "plugin.legacy.export_gateway_store",
        {
          pluginToken: pluginDb.currentPluginToken,
          table: "gateway_ingress",
          afterRowid,
          limit: IMPORT_PAGE_SIZE,
        },
        GATEWAY_SERVICE_IPC_CALLER,
        ipcOpts,
      )) as LegacyExportPageResponse;

      const cols = Array.isArray(page?.columns) ? page.columns : [];
      const rawRows = Array.isArray(page?.rows) ? page.rows : [];
      const keyIdx = cols.indexOf("idempotency_key");
      const principalIdx = cols.indexOf("caller_principal_id");
      if (keyIdx < 0 || principalIdx < 0 || rawRows.length === 0) {
        break;
      }

      const stmts: PluginSqlStatement[] = [];
      for (const rawRow of rawRows) {
        const key = decodeWireParam(rawRow[keyIdx]);
        const principal = decodeWireParam(rawRow[principalIdx]);
        if (
          typeof key === "string" &&
          key.length > 0 &&
          typeof principal === "string" &&
          principal.length > 0
        ) {
          sourceNonNullRows += 1;
          stmts.push({
            sql: `UPDATE gateway_ingress
                  SET caller_principal_id = ?
                  WHERE idempotency_key = ? AND caller_principal_id IS NULL`,
            params: [principal, key],
          });
        }
      }

      if (stmts.length > 0) {
        const chunks = splitMigrationChunks(stmts);
        for (let ci = 0; ci < chunks.length; ci += 1) {
          const chunk = chunks[ci]!;
          const isFinalChunk = ci === chunks.length - 1;
          const batchStatements: PluginSqlStatement[] =
            isFinalChunk && typeof page.nextAfterRowid === "number"
              ? [
                  ...chunk,
                  {
                    sql: `INSERT INTO gateway_id_sequences (name, next_id)
                          VALUES (?, ?)
                          ON CONFLICT(name) DO UPDATE SET next_id = MAX(gateway_id_sequences.next_id, excluded.next_id)`,
                    params: [cursorKey, page.nextAfterRowid],
                  },
                ]
              : chunk;
          const batchRes = await pluginDb.batch(batchStatements, "migration", ipcOpts);
          const dataChanges =
            isFinalChunk && typeof page.nextAfterRowid === "number"
              ? Math.max(0, batchRes.totalChanges - 1)
              : batchRes.totalChanges;
          rowsUpdated += dataChanges;
        }
      } else if (typeof page.nextAfterRowid === "number") {
        await pluginDb.batch(
          [
            {
              sql: `INSERT INTO gateway_id_sequences (name, next_id)
                    VALUES (?, ?)
                    ON CONFLICT(name) DO UPDATE SET next_id = MAX(gateway_id_sequences.next_id, excluded.next_id)`,
              params: [cursorKey, page.nextAfterRowid],
            },
          ],
          "migration",
          ipcOpts,
        );
      }

      if (page?.hasMore !== true || typeof page.nextAfterRowid !== "number") {
        break;
      }
      afterRowid = page.nextAfterRowid;
    }

    if (sourceNonNullRows > 0) {
      process.stderr.write(
        `[gateway:migration] backfilled gateway_ingress.caller_principal_id: source_non_null=${sourceNonNullRows} updated=${rowsUpdated}\n`,
      );
    }
  }

  await pluginDb.batch(
    [
      {
        sql: "DELETE FROM gateway_id_sequences WHERE name = ?",
        params: [cursorKey],
      },
      {
        sql: `INSERT INTO gateway_id_sequences (name, next_id)
              VALUES (?, ?)
              ON CONFLICT(name) DO NOTHING`,
        params: [LEGACY_GATEWAY_INGRESS_CALLER_PRINCIPAL_MARKER, Date.now()],
      },
    ],
    "migration",
    ipcOpts,
  );

  return {
    alreadyBackfilled: false,
    legacyPresent,
    sourceNonNullRows,
    rowsUpdated,
  };
}
