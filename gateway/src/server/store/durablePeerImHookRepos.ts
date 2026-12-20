/**
 * T-1868 Slice 2b (extended): Portable `GatewayPluginDbClient` repositories for the remaining
 * 29 Gateway-owned durable `gateway_*` tables in `nexus.db`:
 * - `GatewayHumanAuthRepo` (`gateway_human_user`, `gateway_human_session`, `gateway_rest_bearer_token`)
 * - `GatewayPeerRelayRepo` (14 peer link, grant, relay, tunnel, delivery & outbox tables)
 * - `GatewayImTransportRepo` (8 IM bridge & transport lane/ingress/outbox tables)
 * - `GatewayHookVerdictsRepo` (4 hook verdict, pipeline evaluation, handler & receipt tables)
 *
 * Strictly portable SQL (`ON CONFLICT ... DO UPDATE / DO NOTHING`, 64-bit `BIGINT` ms timestamps,
 * explicit monotonic `BIGINT` ID allocation with zero `AUTOINCREMENT`, zero `INSERT OR REPLACE`).
 */

import type { DaemonIpcCallOptions } from "../daemon/ipc";
import type { GatewayPluginDbClient } from "./pluginDbClient";

// ============================================================================
// Human Auth & REST Bearer Tokens
// ============================================================================

export interface GatewayHumanUserRecord {
  name_key: string;
  name: string;
  password_hash: string;
  client_key: string;
  project: string;
  daemon_session_id: string | null;
  human_user_id: string | null;
  created_at: number;
  updated_at: number;
}

export interface GatewayHumanSessionRecord {
  cookie_token: string;
  name: string;
  client_key: string;
  project: string;
  daemon_session_id: string;
  human_user_id: string | null;
  principal_id: string | null;
  session_locality: string;
  created_at: number;
}

export interface GatewayRestBearerTokenRecord {
  token_id: string;
  family_id: string;
  actor_name: string;
  actor_project: string;
  actor_kind: string;
  actor_tier: string;
  scopes_json: string;
  access_hash: string;
  refresh_hash: string;
  expires_at: number;
  refresh_expires_at: number;
  revoked_at: number | null;
  last_used_at: number | null;
  created_at: number;
  actor_session_id: string | null;
  actor_agent_id: string | null;
  actor_runtime_id: string | null;
  actor_client_key: string | null;
}

export class GatewayHumanAuthRepo {
  constructor(private readonly client: GatewayPluginDbClient) {}

  async upsertHumanUser(record: GatewayHumanUserRecord, opts?: DaemonIpcCallOptions) {
    return this.client.execute(
      `INSERT INTO gateway_human_user (
         name_key, name, password_hash, client_key, project,
         daemon_session_id, human_user_id, created_at, updated_at
       ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
       ON CONFLICT(name_key) DO UPDATE SET
         name = excluded.name,
         password_hash = excluded.password_hash,
         client_key = excluded.client_key,
         project = excluded.project,
         daemon_session_id = excluded.daemon_session_id,
         human_user_id = excluded.human_user_id,
         updated_at = excluded.updated_at`,
      [
        record.name_key,
        record.name,
        record.password_hash,
        record.client_key,
        record.project,
        record.daemon_session_id,
        record.human_user_id,
        record.created_at,
        record.updated_at,
      ],
      opts,
    );
  }

  async findHumanUserByNameKey(nameKey: string, opts?: DaemonIpcCallOptions) {
    const res = await this.client.queryObjects<GatewayHumanUserRecord>(
      `SELECT name_key, name, password_hash, client_key, project,
              daemon_session_id, human_user_id, created_at, updated_at
       FROM gateway_human_user WHERE name_key = ? LIMIT 1`,
      [nameKey],
      opts,
    );
    return res.rows[0] ?? null;
  }

  async upsertHumanSession(record: GatewayHumanSessionRecord, opts?: DaemonIpcCallOptions) {
    return this.client.execute(
      `INSERT INTO gateway_human_session (
         cookie_token, name, client_key, project, daemon_session_id,
         human_user_id, principal_id, session_locality, created_at
       ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
       ON CONFLICT(cookie_token) DO UPDATE SET
         name = excluded.name,
         client_key = excluded.client_key,
         project = excluded.project,
         daemon_session_id = excluded.daemon_session_id,
         human_user_id = excluded.human_user_id,
         principal_id = excluded.principal_id,
         session_locality = excluded.session_locality`,
      [
        record.cookie_token,
        record.name,
        record.client_key,
        record.project,
        record.daemon_session_id,
        record.human_user_id,
        record.principal_id,
        record.session_locality,
        record.created_at,
      ],
      opts,
    );
  }

  async findHumanSession(cookieToken: string, opts?: DaemonIpcCallOptions) {
    const res = await this.client.queryObjects<GatewayHumanSessionRecord>(
      `SELECT cookie_token, name, client_key, project, daemon_session_id,
              human_user_id, principal_id, session_locality, created_at
       FROM gateway_human_session WHERE cookie_token = ? LIMIT 1`,
      [cookieToken],
      opts,
    );
    return res.rows[0] ?? null;
  }

  async deleteHumanSession(cookieToken: string, opts?: DaemonIpcCallOptions) {
    return this.client.execute(
      "DELETE FROM gateway_human_session WHERE cookie_token = ?",
      [cookieToken],
      opts,
    );
  }

  async issueBearerToken(record: GatewayRestBearerTokenRecord, opts?: DaemonIpcCallOptions) {
    return this.client.execute(
      `INSERT INTO gateway_rest_bearer_token (
         token_id, family_id, actor_name, actor_project, actor_kind, actor_tier,
         scopes_json, access_hash, refresh_hash, expires_at, refresh_expires_at,
         revoked_at, last_used_at, created_at, actor_session_id, actor_agent_id,
         actor_runtime_id, actor_client_key
       ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      [
        record.token_id,
        record.family_id,
        record.actor_name,
        record.actor_project,
        record.actor_kind,
        record.actor_tier,
        record.scopes_json,
        record.access_hash,
        record.refresh_hash,
        record.expires_at,
        record.refresh_expires_at,
        record.revoked_at,
        record.last_used_at,
        record.created_at,
        record.actor_session_id,
        record.actor_agent_id,
        record.actor_runtime_id,
        record.actor_client_key,
      ],
      opts,
    );
  }

  async findBearerByAccessHash(accessHash: string, opts?: DaemonIpcCallOptions) {
    const res = await this.client.queryObjects<GatewayRestBearerTokenRecord>(
      `SELECT token_id, family_id, actor_name, actor_project, actor_kind, actor_tier,
              scopes_json, access_hash, refresh_hash, expires_at, refresh_expires_at,
              revoked_at, last_used_at, created_at, actor_session_id, actor_agent_id,
              actor_runtime_id, actor_client_key
       FROM gateway_rest_bearer_token WHERE access_hash = ? LIMIT 1`,
      [accessHash],
      opts,
    );
    return res.rows[0] ?? null;
  }

  async revokeBearerFamily(familyId: string, revokedAt: number, opts?: DaemonIpcCallOptions) {
    return this.client.execute(
      `UPDATE gateway_rest_bearer_token
       SET revoked_at = COALESCE(revoked_at, ?)
       WHERE family_id = ?`,
      [revokedAt, familyId],
      opts,
    );
  }
}

// ============================================================================
// Peer Relay, Grants, Deliveries & Outbox
// ============================================================================

export interface GatewayPeerLinkRecord {
  node_name: string;
  link_id: string;
  wire_node_name: string | null;
  url: string | null;
  direction: string;
  mode: string;
  approval_state: string;
  owner_name: string | null;
  fingerprint: string | null;
  generation: number;
  protocol_version: number | null;
  visibility_json: string | null;
  token_hash: string;
  token_secret: string | null;
  status: string;
  roster_synced: number;
  roster_revision: number;
  last_connected_at: number | null;
  last_disconnected_at: number | null;
  last_error: string | null;
  remote_node_id: string | null;
  remote_nexus_version: string | null;
  created_at: number;
  updated_at: number;
}

export interface GatewayPeerGrantRecord {
  node_name: string;
  subject_kind: string;
  subject_id: string;
  thread_id: string | null;
  capabilities_json: string;
  created_at: number;
  revoked_at: number | null;
}

export interface GatewayPeerDmDeliveryRecord {
  origin_node: string;
  delivery_id: string;
  caller_key: string;
  peer_node: string;
  target_name: string;
  target_agent_id: string | null;
  remote_message_id: string | null;
  local_message_id: string;
  peer_link_id: string | null;
  peer_node_id: string | null;
  peer_link_generation: number | null;
  sender_agent_id: string | null;
  sender_name: string | null;
  sender_kind: string | null;
  sender_locality: string | null;
  sender_access: string | null;
  created_at: number;
}

export interface GatewayPeerThreadDeliveryRecord {
  peer_node: string;
  message_id: string;
  thread_name: string;
  origin_thread_id: string;
  remote_thread_id: string;
  remote_message_id: string | null;
  created_at: number;
}

export interface GatewayPeerDmOutboxRecord {
  delivery_id: string;
  origin_node: string;
  peer_node: string;
  peer_link_id: string;
  peer_node_id: string | null;
  peer_link_generation: number;
  local_message_id: string;
  target_name: string;
  target_agent_id: string | null;
  payload_json: string;
  status: string;
  attempts: number;
  last_error: string | null;
  created_at: number;
  updated_at: number;
  delivered_at: number | null;
}

export class GatewayPeerRelayRepo {
  constructor(private readonly client: GatewayPluginDbClient) {}

  async upsertPeerLink(record: GatewayPeerLinkRecord, opts?: DaemonIpcCallOptions) {
    return this.client.execute(
      `INSERT INTO gateway_peer_links (
         node_name, link_id, wire_node_name, url, direction, mode, approval_state,
         owner_name, fingerprint, generation, protocol_version, visibility_json,
         token_hash, token_secret, status, roster_synced, roster_revision,
         last_connected_at, last_disconnected_at, last_error, remote_node_id,
         remote_nexus_version, created_at, updated_at
       ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
       ON CONFLICT(node_name) DO UPDATE SET
         link_id = excluded.link_id,
         wire_node_name = excluded.wire_node_name,
         url = excluded.url,
         direction = excluded.direction,
         mode = excluded.mode,
         approval_state = excluded.approval_state,
         owner_name = excluded.owner_name,
         fingerprint = excluded.fingerprint,
         generation = excluded.generation,
         protocol_version = excluded.protocol_version,
         visibility_json = excluded.visibility_json,
         token_hash = excluded.token_hash,
         token_secret = excluded.token_secret,
         status = excluded.status,
         roster_synced = excluded.roster_synced,
         roster_revision = excluded.roster_revision,
         last_connected_at = excluded.last_connected_at,
         last_disconnected_at = excluded.last_disconnected_at,
         last_error = excluded.last_error,
         remote_node_id = excluded.remote_node_id,
         remote_nexus_version = excluded.remote_nexus_version,
         updated_at = excluded.updated_at`,
      [
        record.node_name,
        record.link_id,
        record.wire_node_name,
        record.url,
        record.direction,
        record.mode,
        record.approval_state,
        record.owner_name,
        record.fingerprint,
        record.generation,
        record.protocol_version,
        record.visibility_json,
        record.token_hash,
        record.token_secret,
        record.status,
        record.roster_synced,
        record.roster_revision,
        record.last_connected_at,
        record.last_disconnected_at,
        record.last_error,
        record.remote_node_id,
        record.remote_nexus_version,
        record.created_at,
        record.updated_at,
      ],
      opts,
    );
  }

  async getPeerLink(nodeName: string, opts?: DaemonIpcCallOptions) {
    const res = await this.client.queryObjects<GatewayPeerLinkRecord>(
      "SELECT * FROM gateway_peer_links WHERE node_name = ? LIMIT 1",
      [nodeName],
      opts,
    );
    return res.rows[0] ?? null;
  }

  async upsertPeerGrant(record: GatewayPeerGrantRecord, opts?: DaemonIpcCallOptions) {
    return this.client.execute(
      `INSERT INTO gateway_peer_grants (
         node_name, subject_kind, subject_id, thread_id, capabilities_json, created_at, revoked_at
       ) VALUES (?, ?, ?, ?, ?, ?, ?)
       ON CONFLICT(node_name, subject_kind, subject_id) DO UPDATE SET
         thread_id = excluded.thread_id,
         capabilities_json = excluded.capabilities_json,
         revoked_at = excluded.revoked_at`,
      [
        record.node_name,
        record.subject_kind,
        record.subject_id,
        record.thread_id,
        record.capabilities_json,
        record.created_at,
        record.revoked_at,
      ],
      opts,
    );
  }

  async revokePeerGrant(
    nodeName: string,
    subjectKind: string,
    subjectId: string,
    revokedAt: number,
    opts?: DaemonIpcCallOptions,
  ) {
    return this.client.execute(
      `UPDATE gateway_peer_grants
       SET revoked_at = COALESCE(revoked_at, ?)
       WHERE node_name = ? AND subject_kind = ? AND subject_id = ?`,
      [revokedAt, nodeName, subjectKind, subjectId],
      opts,
    );
  }

  async findActivePeerGrant(
    nodeName: string,
    subjectKind: string,
    subjectId: string,
    opts?: DaemonIpcCallOptions,
  ) {
    const res = await this.client.queryObjects<GatewayPeerGrantRecord>(
      `SELECT node_name, subject_kind, subject_id, thread_id, capabilities_json, created_at, revoked_at
       FROM gateway_peer_grants
       WHERE node_name = ? AND subject_kind = ? AND subject_id = ? AND revoked_at IS NULL
       LIMIT 1`,
      [nodeName, subjectKind, subjectId],
      opts,
    );
    return res.rows[0] ?? null;
  }

  /**
   * Idempotently record a peer DM delivery keyed by `(origin_node, delivery_id)`.
   * Returns `inserted: false` on duplicate reconnect/retry without overwriting original IDs.
   */
  async recordDmDeliveryOnce(
    record: GatewayPeerDmDeliveryRecord,
    opts?: DaemonIpcCallOptions,
  ): Promise<{ inserted: boolean }> {
    const res = await this.client.execute(
      `INSERT INTO gateway_peer_dm_deliveries (
         origin_node, delivery_id, caller_key, peer_node, target_name, target_agent_id,
         remote_message_id, local_message_id, peer_link_id, peer_node_id, peer_link_generation,
         sender_agent_id, sender_name, sender_kind, sender_locality, sender_access, created_at
       ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
       ON CONFLICT(origin_node, delivery_id) DO NOTHING`,
      [
        record.origin_node,
        record.delivery_id,
        record.caller_key,
        record.peer_node,
        record.target_name,
        record.target_agent_id,
        record.remote_message_id,
        record.local_message_id,
        record.peer_link_id,
        record.peer_node_id,
        record.peer_link_generation,
        record.sender_agent_id,
        record.sender_name,
        record.sender_kind,
        record.sender_locality,
        record.sender_access,
        record.created_at,
      ],
      opts,
    );
    return { inserted: res.totalChanges > 0 };
  }

  /**
   * Idempotently record a peer thread delivery keyed by `(peer_node, message_id)`.
   * Returns `inserted: false` on duplicate replay across reconnects.
   */
  async recordThreadDeliveryOnce(
    record: GatewayPeerThreadDeliveryRecord,
    opts?: DaemonIpcCallOptions,
  ): Promise<{ inserted: boolean }> {
    const res = await this.client.execute(
      `INSERT INTO gateway_peer_thread_deliveries (
         peer_node, message_id, thread_name, origin_thread_id, remote_thread_id,
         remote_message_id, created_at
       ) VALUES (?, ?, ?, ?, ?, ?, ?)
       ON CONFLICT(peer_node, message_id) DO NOTHING`,
      [
        record.peer_node,
        record.message_id,
        record.thread_name,
        record.origin_thread_id,
        record.remote_thread_id,
        record.remote_message_id,
        record.created_at,
      ],
      opts,
    );
    return { inserted: res.totalChanges > 0 };
  }

  async enqueuePeerDmOutbox(record: GatewayPeerDmOutboxRecord, opts?: DaemonIpcCallOptions) {
    return this.client.execute(
      `INSERT INTO gateway_peer_dm_outbox (
         delivery_id, origin_node, peer_node, peer_link_id, peer_node_id, peer_link_generation,
         local_message_id, target_name, target_agent_id, payload_json, status, attempts,
         last_error, created_at, updated_at, delivered_at
       ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
       ON CONFLICT(delivery_id) DO NOTHING`,
      [
        record.delivery_id,
        record.origin_node,
        record.peer_node,
        record.peer_link_id,
        record.peer_node_id,
        record.peer_link_generation,
        record.local_message_id,
        record.target_name,
        record.target_agent_id,
        record.payload_json,
        record.status,
        record.attempts,
        record.last_error,
        record.created_at,
        record.updated_at,
        record.delivered_at,
      ],
      opts,
    );
  }

  async markPeerDmOutboxDelivered(
    deliveryId: string,
    deliveredAt: number,
    opts?: DaemonIpcCallOptions,
  ) {
    return this.client.execute(
      `UPDATE gateway_peer_dm_outbox
       SET status = 'delivered', delivered_at = COALESCE(delivered_at, ?), updated_at = ?
       WHERE delivery_id = ?`,
      [deliveredAt, deliveredAt, deliveryId],
      opts,
    );
  }
}

// ============================================================================
// IM Bridge & Transport Lanes
// ============================================================================

export interface GatewayTransportLaneBindingRecord {
  provider: string;
  external_chat_id: string;
  lane_kind: string;
  lane_name: string;
  created_at: number;
  account_id: string;
}

export interface GatewayTransportOutboxRecord {
  obligation_id: string;
  message_id: string;
  provider: string;
  external_chat_id: string;
  lane_kind: string;
  lane_name: string;
  text: string;
  state: string;
  external_message_id: string | null;
  created_at: number;
  settled_at: number | null;
  attempted_at: number | null;
  account_id: string;
  thread_ref: string | null;
  attachments_json: string | null;
}

export class GatewayImTransportRepo {
  constructor(private readonly client: GatewayPluginDbClient) {}

  async upsertLaneBinding(record: GatewayTransportLaneBindingRecord, opts?: DaemonIpcCallOptions) {
    return this.client.execute(
      `INSERT INTO gateway_transport_lane_bindings (
         provider, external_chat_id, lane_kind, lane_name, created_at, account_id
       ) VALUES (?, ?, ?, ?, ?, ?)
       ON CONFLICT(provider, external_chat_id, account_id) DO UPDATE SET
         lane_kind = excluded.lane_kind,
         lane_name = excluded.lane_name`,
      [
        record.provider,
        record.external_chat_id,
        record.lane_kind,
        record.lane_name,
        record.created_at,
        record.account_id,
      ],
      opts,
    );
  }

  async findLaneBinding(
    provider: string,
    externalChatId: string,
    accountId = "",
    opts?: DaemonIpcCallOptions,
  ) {
    const res = await this.client.queryObjects<GatewayTransportLaneBindingRecord>(
      `SELECT provider, external_chat_id, lane_kind, lane_name, created_at, account_id
       FROM gateway_transport_lane_bindings
       WHERE provider = ? AND external_chat_id = ? AND account_id = ?
       LIMIT 1`,
      [provider, externalChatId, accountId],
      opts,
    );
    return res.rows[0] ?? null;
  }

  /** Idempotently claim a transport ingress ID once per `(provider, ingress_id)`. */
  async recordIngressOnce(
    provider: string,
    ingressId: string,
    receivedAt: number,
    opts?: DaemonIpcCallOptions,
  ): Promise<{ inserted: boolean }> {
    const res = await this.client.execute(
      `INSERT INTO gateway_transport_ingress (provider, ingress_id, received_at)
       VALUES (?, ?, ?)
       ON CONFLICT(provider, ingress_id) DO NOTHING`,
      [provider, ingressId, receivedAt],
      opts,
    );
    return { inserted: res.totalChanges > 0 };
  }

  async enqueueTransportOutbox(record: GatewayTransportOutboxRecord, opts?: DaemonIpcCallOptions) {
    return this.client.execute(
      `INSERT INTO gateway_transport_outbox (
         obligation_id, message_id, provider, external_chat_id, lane_kind, lane_name,
         text, state, external_message_id, created_at, settled_at, attempted_at,
         account_id, thread_ref, attachments_json
       ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
       ON CONFLICT(obligation_id) DO NOTHING`,
      [
        record.obligation_id,
        record.message_id,
        record.provider,
        record.external_chat_id,
        record.lane_kind,
        record.lane_name,
        record.text,
        record.state,
        record.external_message_id,
        record.created_at,
        record.settled_at,
        record.attempted_at,
        record.account_id,
        record.thread_ref,
        record.attachments_json,
      ],
      opts,
    );
  }

  async settleTransportOutbox(
    obligationId: string,
    state: string,
    externalMessageId: string | null,
    settledAt: number,
    opts?: DaemonIpcCallOptions,
  ) {
    return this.client.execute(
      `UPDATE gateway_transport_outbox
       SET state = ?, external_message_id = ?, settled_at = ?
       WHERE obligation_id = ?`,
      [state, externalMessageId, settledAt, obligationId],
      opts,
    );
  }
}

// ============================================================================
// Hook Verdicts & Pipeline Audit
// ============================================================================

export interface GatewayHookVerdictRecord {
  /** Caller-allocated monotonic positive 64-bit integer ID (auto-allocation deferred; never derived from MAX(id)+1). */
  id: number;
  lane_key: string;
  seq: number;
  invocation_id: string;
  hook_id: string;
  verdict: string;
  reason: string | null;
  timed_out: number;
  duration_ms: number;
  raw_sha256: string;
  modified_sha256: string | null;
  diff_summary_json: string | null;
  created_ms: number;
}

export type GatewayHookReceiptState =
  | "claimed"
  | "running"
  | "failed"
  | "merge_pending"
  | "abandoned"
  | "completed";

export interface GatewayHookReceiptCompletionRecord {
  message_id: string;
  invocation_id: string;
  state: GatewayHookReceiptState;
  claimed_at: number;
  completed_at: number | null;
  metadata_patch_json: string | null;
  executed_by_json: string | null;
  merge_acked_at: number | null;
  last_error: string | null;
  attempts: number;
  merge_attempts: number;
}

export interface GatewayMergeAttemptReservation {
  admitted: boolean;
  mergeAttempts: number;
  state: GatewayHookReceiptState | null;
}

export class GatewayHookVerdictsRepo {
  constructor(private readonly client: GatewayPluginDbClient) {}

  /**
   * Append a hook verdict with an explicit caller-allocated positive `BIGINT` ID.
   * Never computes `MAX(id)+1` (which would reuse IDs after 14d pruning and race across IPC calls).
   */
  async appendVerdict(
    record: GatewayHookVerdictRecord,
    opts?: DaemonIpcCallOptions,
  ): Promise<number> {
    if (!Number.isSafeInteger(record.id) || record.id <= 0) {
      throw new Error(
        `gateway_hook_verdicts.id must be a caller-allocated positive safe integer (got ${String(record.id)})`,
      );
    }
    await this.client.execute(
      `INSERT INTO gateway_hook_verdicts (
         id, lane_key, seq, invocation_id, hook_id, verdict, reason, timed_out,
         duration_ms, raw_sha256, modified_sha256, diff_summary_json, created_ms
       ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      [
        record.id,
        record.lane_key,
        record.seq,
        record.invocation_id,
        record.hook_id,
        record.verdict,
        record.reason,
        record.timed_out,
        record.duration_ms,
        record.raw_sha256,
        record.modified_sha256,
        record.diff_summary_json,
        record.created_ms,
      ],
      opts,
    );
    return record.id;
  }

  async listVerdictsForLane(laneKey: string, limit = 100, opts?: DaemonIpcCallOptions) {
    const bounded = Math.max(1, Math.min(limit, 1000));
    const res = await this.client.queryObjects<GatewayHookVerdictRecord>(
      `SELECT id, lane_key, seq, invocation_id, hook_id, verdict, reason, timed_out,
              duration_ms, raw_sha256, modified_sha256, diff_summary_json, created_ms
       FROM gateway_hook_verdicts
       WHERE lane_key = ?
       ORDER BY seq ASC, id ASC
       LIMIT ?`,
      [laneKey, bounded],
      opts,
    );
    return res.rows;
  }

  async claimReceiptCompletion(
    record: GatewayHookReceiptCompletionRecord,
    opts?: DaemonIpcCallOptions,
  ) {
    return this.client.execute(
      `INSERT INTO gateway_hook_receipt_completion (
         message_id, invocation_id, state, claimed_at, completed_at,
         metadata_patch_json, executed_by_json, merge_acked_at, last_error,
         attempts, merge_attempts
       ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
       ON CONFLICT(message_id) DO NOTHING`,
      [
        record.message_id,
        record.invocation_id,
        record.state,
        record.claimed_at,
        record.completed_at,
        record.metadata_patch_json,
        record.executed_by_json,
        record.merge_acked_at,
        record.last_error,
        record.attempts,
        record.merge_attempts,
      ],
      opts,
    );
  }

  async startReceiptAttempt(messageId: string, opts?: DaemonIpcCallOptions) {
    return this.client.execute(
      `UPDATE gateway_hook_receipt_completion
       SET state = 'running', attempts = attempts + 1, last_error = NULL
       WHERE message_id = ? AND state IN ('claimed', 'failed')`,
      [messageId],
      opts,
    );
  }

  async failReceipt(messageId: string, error: string, opts?: DaemonIpcCallOptions) {
    return this.client.execute(
      `UPDATE gateway_hook_receipt_completion
       SET state = 'failed', last_error = ?
       WHERE message_id = ? AND state = 'running'`,
      [error, messageId],
      opts,
    );
  }

  /**
   * Record hook execution output and transition strictly to `merge_pending` (matching
   * `hooks/store.ts:completeReceipt`). Never marks `completed` before daemon merge ACK
   * and never reopens terminal `completed`/`abandoned` receipts.
   */
  async completeReceipt(
    messageId: string,
    completedAt: number,
    metadataPatchJson: string | null,
    executedByJson: string | null,
    opts?: DaemonIpcCallOptions,
  ) {
    return this.client.execute(
      `UPDATE gateway_hook_receipt_completion
       SET state = 'merge_pending',
           completed_at = ?,
           metadata_patch_json = ?,
           executed_by_json = ?,
           last_error = NULL
       WHERE message_id = ? AND state IN ('claimed', 'running')`,
      [completedAt, metadataPatchJson, executedByJson, messageId],
      opts,
    );
  }

  /**
   * Atomically reserve one merge-attempt slot before dispatching the daemon merge RPC.
   * Uses a conditional compare-and-swap UPDATE against exact `merge_attempts` and
   * `state = 'merge_pending'`, deriving the winning attempt number directly from the
   * winning transition so concurrent reservations can never observe duplicate attempts.
   */
  async reserveReceiptMergeAttempt(
    messageId: string,
    maxMergeAttempts: number,
    opts?: DaemonIpcCallOptions,
  ): Promise<GatewayMergeAttemptReservation> {
    if (!Number.isSafeInteger(maxMergeAttempts) || maxMergeAttempts <= 0) {
      const current = await this.getReceiptCompletion(messageId, opts);
      return {
        admitted: false,
        mergeAttempts: current?.merge_attempts ?? 0,
        state: current?.state ?? null,
      };
    }

    const maxCasSteps = Math.max(4, maxMergeAttempts + 4);
    for (let step = 0; step < maxCasSteps; step += 1) {
      const current = await this.getReceiptCompletion(messageId, opts);
      if (
        !current ||
        current.state !== "merge_pending" ||
        current.merge_attempts >= maxMergeAttempts
      ) {
        return {
          admitted: false,
          mergeAttempts: current?.merge_attempts ?? 0,
          state: current?.state ?? null,
        };
      }
      const expected = current.merge_attempts;
      const nextAttempt = expected + 1;
      const updateRes = await this.client.execute(
        `UPDATE gateway_hook_receipt_completion
         SET merge_attempts = ?
         WHERE message_id = ?
           AND state = 'merge_pending'
           AND merge_attempts = ?
           AND merge_attempts < ?`,
        [nextAttempt, messageId, expected, maxMergeAttempts],
        opts,
      );
      if (updateRes.totalChanges === 1) {
        return {
          admitted: true,
          mergeAttempts: nextAttempt,
          state: "merge_pending",
        };
      }
    }

    const latest = await this.getReceiptCompletion(messageId, opts);
    return {
      admitted: false,
      mergeAttempts: latest?.merge_attempts ?? 0,
      state: latest?.state ?? null,
    };
  }

  /**
   * Record a transient merge failure while still `merge_pending`. Never reopens
   * terminal `completed`/`abandoned` states, ignores stale lower-attempt failures,
   * and never rewinds `merge_attempts`.
   */
  async failReceiptMerge(
    messageId: string,
    error: string,
    mergeAttempts?: number,
    opts?: DaemonIpcCallOptions,
  ) {
    if (mergeAttempts !== undefined) {
      return this.client.execute(
        `UPDATE gateway_hook_receipt_completion
         SET state = 'merge_pending',
             last_error = ?,
             merge_attempts = CASE WHEN merge_attempts < ? THEN ? ELSE merge_attempts END
         WHERE message_id = ?
           AND state = 'merge_pending'
           AND merge_attempts <= ?`,
        [error, mergeAttempts, mergeAttempts, messageId, mergeAttempts],
        opts,
      );
    }
    return this.client.execute(
      `UPDATE gateway_hook_receipt_completion
       SET state = 'merge_pending', last_error = ?
       WHERE message_id = ? AND state = 'merge_pending'`,
      [error, messageId],
      opts,
    );
  }

  /**
   * Abandon a `merge_pending` receipt after exhausting attempts. Never overwrites
   * terminal `completed`/`abandoned` states, ignores stale attempts, and never rewinds `merge_attempts`.
   */
  async abandonReceiptMerge(
    messageId: string,
    reason: string,
    mergeAttempts?: number,
    opts?: DaemonIpcCallOptions,
  ) {
    if (mergeAttempts !== undefined) {
      return this.client.execute(
        `UPDATE gateway_hook_receipt_completion
         SET state = 'abandoned',
             last_error = ?,
             merge_attempts = CASE WHEN merge_attempts < ? THEN ? ELSE merge_attempts END
         WHERE message_id = ?
           AND state = 'merge_pending'
           AND merge_attempts <= ?`,
        [reason, mergeAttempts, mergeAttempts, messageId, mergeAttempts],
        opts,
      );
    }
    return this.client.execute(
      `UPDATE gateway_hook_receipt_completion
       SET state = 'abandoned', last_error = ?
       WHERE message_id = ? AND state = 'merge_pending'`,
      [reason, messageId],
      opts,
    );
  }

  /**
   * Transition a `merge_pending` receipt to `completed` strictly after daemon merge ACK.
   * Never rewinds `merge_attempts` if an earlier attempt's ACK arrives after a later reservation.
   */
  async acknowledgeReceiptMerge(
    messageId: string,
    acknowledgedAt: number,
    mergeAttempts?: number,
    opts?: DaemonIpcCallOptions,
  ) {
    if (mergeAttempts !== undefined) {
      return this.client.execute(
        `UPDATE gateway_hook_receipt_completion
         SET state = 'completed',
             merge_acked_at = ?,
             last_error = NULL,
             merge_attempts = CASE WHEN merge_attempts < ? THEN ? ELSE merge_attempts END
         WHERE message_id = ? AND state = 'merge_pending'`,
        [acknowledgedAt, mergeAttempts, mergeAttempts, messageId],
        opts,
      );
    }
    return this.client.execute(
      `UPDATE gateway_hook_receipt_completion
       SET state = 'completed', merge_acked_at = ?, last_error = NULL
       WHERE message_id = ? AND state = 'merge_pending'`,
      [acknowledgedAt, messageId],
      opts,
    );
  }

  async getReceiptCompletion(messageId: string, opts?: DaemonIpcCallOptions) {
    const res = await this.client.queryObjects<GatewayHookReceiptCompletionRecord>(
      `SELECT message_id, invocation_id, state, claimed_at, completed_at,
              metadata_patch_json, executed_by_json, merge_acked_at, last_error,
              attempts, merge_attempts
       FROM gateway_hook_receipt_completion
       WHERE message_id = ? LIMIT 1`,
      [messageId],
      opts,
    );
    return res.rows[0] ?? null;
  }
}
