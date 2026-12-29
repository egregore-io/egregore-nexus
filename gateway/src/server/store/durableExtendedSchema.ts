/**
 * T-1868 Slice 2b (extended): Portable DDL for the remaining 29 of 43 Gateway-owned durable
 * `gateway_*` tables in `nexus.db` (human auth, peer relay/tunnels/deliveries, IM/transport
 * lanes, and hook verdicts/pipeline audit).
 *
 * Together with `durableSchema.ts` (14 tables: schema_migrations, credentials, principals*,
 * 6 device/pairing/remote_access tables, ingress, access_audit, notifications*), this covers
 * all 43 durable `gateway_*` tables declared in `gateway/nexus-plugin.json.template`.
 *
 * Portable SQL contract:
 * - Zero SQLite-only `AUTOINCREMENT` (explicit `BIGINT` primary keys where numeric).
 * - All millisecond timestamps and counters use 64-bit `BIGINT`.
 * - Zero `PRAGMA`, `ATTACH`, `DETACH`, or cross-plugin foreign keys.
 * - Applied atomically via `plugin.db.batch(stmts, "migration")`.
 */

import type { DaemonIpcCallOptions } from "../daemon/ipc";
import type { GatewayPluginDbClient, PluginSqlStatement } from "./pluginDbClient";

export const GATEWAY_EXTENDED_DURABLE_TABLE_NAMES = Object.freeze([
  // Human auth & REST bearer tokens (3)
  "gateway_human_user",
  "gateway_human_session",
  "gateway_rest_bearer_token",
  // Peer relay, tunnels & peer delivery ledgers (14)
  "gateway_peer_links",
  "gateway_peer_retired_labels",
  "gateway_peer_removed_links",
  "gateway_peer_remote_agents",
  "gateway_peer_shared_threads",
  "gateway_peer_grants",
  "gateway_peer_invites",
  "gateway_peer_relay_members",
  "gateway_peer_relay_state",
  "gateway_peer_relay_nodes",
  "gateway_remote_tunnel_nodes",
  "gateway_peer_thread_deliveries",
  "gateway_peer_dm_deliveries",
  "gateway_peer_dm_outbox",
  "gateway_peer_delivery_failures",
  "gateway_peer_messages",
  // IM bridge & transport lanes (8)
  "gateway_im_accounts",
  "gateway_im_rooms",
  "gateway_im_identity_links",
  "gateway_im_policy",
  "gateway_transport_lane_bindings",
  "gateway_transport_secrets",
  "gateway_transport_ingress",
  "gateway_transport_outbox",
  // Hook verdicts & pipeline audit (5)
  "gateway_hook_verdicts",
  "gateway_hook_pipeline_evaluations",
  "gateway_hook_handler_executions",
  "gateway_hook_receipt_completion",
  "gateway_hook_receipt_merge_inflight",
  // Durable sequences, hot-cache cursors/gaps, subject bindings, MCP ACL, processing queues (9)
  "gateway_id_sequences",
  "gateway_hotcache_cursors",
  "gateway_hotcache_gaps",
  "gateway_subject_bindings",
  "gateway_mcp_acl_audit",
  "gateway_mcp_access_denials",
  "gateway_processing_jobs",
  "gateway_processing_handoffs",
  "gateway_projection_cursors",
  "gateway_durable_queue_meta",
  "gateway_after_commit_obligations",
  "gateway_durable_events",
] as const);

export const GATEWAY_EXTENDED_DURABLE_SCHEMA_STATEMENTS: readonly string[] = Object.freeze([
  // --- Human auth & REST bearer tokens (3 `keep` tables) ---
  `CREATE TABLE IF NOT EXISTS gateway_human_user (
    name_key TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    password_hash TEXT NOT NULL,
    client_key TEXT NOT NULL UNIQUE,
    project TEXT NOT NULL,
    daemon_session_id TEXT,
    human_user_id TEXT,
    created_at BIGINT NOT NULL,
    updated_at BIGINT NOT NULL
  )`,
  `CREATE UNIQUE INDEX IF NOT EXISTS idx_gateway_human_user_id
    ON gateway_human_user(human_user_id)`,

  `CREATE TABLE IF NOT EXISTS gateway_human_session (
    cookie_token TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    client_key TEXT NOT NULL,
    project TEXT NOT NULL,
    daemon_session_id TEXT NOT NULL,
    human_user_id TEXT,
    principal_id TEXT,
    session_locality TEXT NOT NULL DEFAULT 'remote',
    created_at BIGINT NOT NULL
  )`,
  `CREATE INDEX IF NOT EXISTS idx_gateway_human_session_principal
    ON gateway_human_session(principal_id, created_at)`,

  `CREATE TABLE IF NOT EXISTS gateway_rest_bearer_token (
    token_id TEXT PRIMARY KEY,
    family_id TEXT NOT NULL,
    actor_name TEXT NOT NULL,
    actor_project TEXT NOT NULL,
    actor_kind TEXT NOT NULL,
    actor_tier TEXT NOT NULL,
    scopes_json TEXT NOT NULL,
    access_hash TEXT NOT NULL UNIQUE,
    refresh_hash TEXT NOT NULL UNIQUE,
    expires_at BIGINT NOT NULL,
    refresh_expires_at BIGINT NOT NULL,
    revoked_at BIGINT,
    last_used_at BIGINT,
    created_at BIGINT NOT NULL,
    actor_session_id TEXT,
    actor_agent_id TEXT,
    actor_runtime_id TEXT,
    actor_client_key TEXT
  )`,
  `CREATE INDEX IF NOT EXISTS idx_gateway_rest_bearer_access
    ON gateway_rest_bearer_token(access_hash)`,
  `CREATE INDEX IF NOT EXISTS idx_gateway_rest_bearer_refresh
    ON gateway_rest_bearer_token(refresh_hash)`,
  `CREATE INDEX IF NOT EXISTS idx_gateway_rest_bearer_family
    ON gateway_rest_bearer_token(family_id)`,

  // --- Peer links, grants, relay & tunnels (10 `keep` tables) ---
  `CREATE TABLE IF NOT EXISTS gateway_peer_links (
    node_name TEXT PRIMARY KEY,
    link_id TEXT NOT NULL,
    wire_node_name TEXT,
    url TEXT,
    direction TEXT NOT NULL,
    mode TEXT NOT NULL DEFAULT 'talk',
    approval_state TEXT NOT NULL DEFAULT 'approved',
    owner_agent_id TEXT,
    owner_name TEXT,
    fingerprint TEXT,
    generation BIGINT NOT NULL DEFAULT 1,
    protocol_version BIGINT DEFAULT 1,
    visibility_json TEXT DEFAULT '{"mode":"all","agentIds":[]}',
    token_hash TEXT NOT NULL,
    token_secret TEXT,
    status TEXT NOT NULL DEFAULT 'disconnected',
    roster_synced BIGINT NOT NULL DEFAULT 0,
    roster_revision BIGINT NOT NULL DEFAULT 0,
    last_connected_at BIGINT,
    last_disconnected_at BIGINT,
    last_error TEXT,
    remote_node_id TEXT,
    remote_nexus_version TEXT,
    created_at BIGINT NOT NULL,
    updated_at BIGINT NOT NULL
  )`,
  `CREATE UNIQUE INDEX IF NOT EXISTS idx_gateway_peer_links_link_id
    ON gateway_peer_links(link_id)`,
  `CREATE UNIQUE INDEX IF NOT EXISTS idx_gateway_peer_links_remote_node_id
    ON gateway_peer_links(remote_node_id)
    WHERE remote_node_id IS NOT NULL`,

  `CREATE TABLE IF NOT EXISTS gateway_peer_retired_labels (
    label TEXT PRIMARY KEY,
    link_id TEXT NOT NULL,
    remote_node_id TEXT,
    retired_at BIGINT NOT NULL
  )`,

  `CREATE TABLE IF NOT EXISTS gateway_peer_removed_links (
    link_id TEXT PRIMARY KEY,
    token_hash TEXT NOT NULL,
    remote_node_id TEXT,
    node_label TEXT NOT NULL,
    origin_node_id TEXT,
    removed_by TEXT,
    reason TEXT,
    removed_at BIGINT NOT NULL
  )`,
  `CREATE INDEX IF NOT EXISTS idx_gateway_peer_removed_links_token_hash
    ON gateway_peer_removed_links(token_hash)`,
  `CREATE INDEX IF NOT EXISTS idx_gateway_peer_removed_links_remote_node_id
    ON gateway_peer_removed_links(remote_node_id)`,

  `CREATE TABLE IF NOT EXISTS gateway_peer_remote_agents (
    node_name TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    remote_name TEXT NOT NULL,
    session_id TEXT,
    runtime_id TEXT,
    harness TEXT NOT NULL,
    mode TEXT NOT NULL,
    transport TEXT,
    cwd TEXT,
    tier TEXT,
    presence TEXT NOT NULL,
    active BIGINT NOT NULL DEFAULT 1,
    current_work TEXT,
    model_report_revision BIGINT,
    model_report_json TEXT,
    started_at BIGINT NOT NULL,
    stopped_at BIGINT,
    last_heartbeat BIGINT,
    updated_at BIGINT NOT NULL,
    PRIMARY KEY (node_name, agent_id)
  )`,

  `CREATE TABLE IF NOT EXISTS gateway_peer_shared_threads (
    thread_name TEXT NOT NULL,
    node_name TEXT NOT NULL,
    thread_id TEXT,
    remote_thread_id TEXT,
    unshared_at BIGINT,
    created_at BIGINT NOT NULL,
    PRIMARY KEY (thread_name, node_name)
  )`,

  `CREATE TABLE IF NOT EXISTS gateway_peer_grants (
    node_name TEXT NOT NULL,
    subject_kind TEXT NOT NULL,
    subject_id TEXT NOT NULL,
    thread_id TEXT,
    capabilities_json TEXT NOT NULL,
    created_at BIGINT NOT NULL,
    revoked_at BIGINT,
    PRIMARY KEY (node_name, subject_kind, subject_id)
  )`,

  `CREATE TABLE IF NOT EXISTS gateway_peer_invites (
    invite_id TEXT PRIMARY KEY,
    node_name TEXT NOT NULL,
    mode TEXT NOT NULL DEFAULT 'talk',
    owner_agent_id TEXT,
    owner_name TEXT,
    token_hash TEXT NOT NULL,
    expires_at BIGINT NOT NULL,
    consumed_at BIGINT,
    revoked_at BIGINT,
    grants_json TEXT,
    protocol_version BIGINT DEFAULT 1,
    visibility_json TEXT DEFAULT '{"mode":"all","agentIds":[]}',
    created_at BIGINT NOT NULL
  )`,

  `CREATE TABLE IF NOT EXISTS gateway_peer_relay_members (
    member_id TEXT PRIMARY KEY,
    label TEXT NOT NULL,
    token_hash TEXT NOT NULL,
    created_at BIGINT NOT NULL,
    revoked_at BIGINT
  )`,

  `CREATE TABLE IF NOT EXISTS gateway_peer_relay_state (
    id BIGINT PRIMARY KEY CHECK (id = 1),
    slot_id TEXT NOT NULL,
    relay_url TEXT,
    relay_source TEXT,
    created_at BIGINT NOT NULL
  )`,

  `CREATE TABLE IF NOT EXISTS gateway_peer_relay_nodes (
    node_id TEXT PRIMARY KEY,
    public_key_fingerprint TEXT NOT NULL,
    public_key_spki_b64 TEXT NOT NULL,
    key_epoch BIGINT NOT NULL DEFAULT 1,
    revoked_at BIGINT,
    first_seen_at BIGINT NOT NULL DEFAULT 0,
    last_seen_at BIGINT NOT NULL DEFAULT 0
  )`,

  `CREATE TABLE IF NOT EXISTS gateway_remote_tunnel_nodes (
    node_id TEXT PRIMARY KEY,
    public_key_fingerprint TEXT NOT NULL,
    public_key_spki_b64 TEXT NOT NULL,
    key_epoch BIGINT NOT NULL,
    first_seen_at BIGINT NOT NULL,
    last_seen_at BIGINT NOT NULL
  )`,

  // --- Peer deliveries & outbox (4 `14d` tables) ---
  `CREATE TABLE IF NOT EXISTS gateway_peer_thread_deliveries (
    peer_node TEXT NOT NULL,
    message_id TEXT NOT NULL,
    thread_name TEXT NOT NULL,
    origin_thread_id TEXT NOT NULL,
    remote_thread_id TEXT NOT NULL,
    remote_message_id TEXT,
    created_at BIGINT NOT NULL,
    PRIMARY KEY (peer_node, message_id)
  )`,
  `CREATE INDEX IF NOT EXISTS idx_gateway_peer_thread_deliveries_created
    ON gateway_peer_thread_deliveries(created_at)`,

  `CREATE TABLE IF NOT EXISTS gateway_peer_dm_deliveries (
    origin_node TEXT NOT NULL,
    delivery_id TEXT NOT NULL,
    caller_key TEXT NOT NULL,
    peer_node TEXT NOT NULL,
    target_name TEXT NOT NULL,
    target_agent_id TEXT,
    remote_message_id TEXT,
    local_message_id TEXT NOT NULL,
    peer_link_id TEXT,
    peer_node_id TEXT,
    peer_link_generation BIGINT,
    sender_agent_id TEXT,
    sender_name TEXT,
    sender_kind TEXT,
    sender_locality TEXT,
    sender_access TEXT,
    created_at BIGINT NOT NULL,
    PRIMARY KEY (origin_node, delivery_id)
  )`,
  `CREATE INDEX IF NOT EXISTS idx_gateway_peer_dm_deliveries_created
    ON gateway_peer_dm_deliveries(created_at)`,

  `CREATE TABLE IF NOT EXISTS gateway_peer_dm_outbox (
    delivery_id TEXT PRIMARY KEY,
    origin_node TEXT NOT NULL,
    peer_node TEXT NOT NULL,
    peer_link_id TEXT NOT NULL,
    peer_node_id TEXT,
    peer_link_generation BIGINT NOT NULL,
    local_message_id TEXT NOT NULL,
    target_name TEXT NOT NULL,
    target_agent_id TEXT,
    payload_json TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'queued',
    attempts BIGINT NOT NULL DEFAULT 0,
    last_error TEXT,
    created_at BIGINT NOT NULL,
    updated_at BIGINT NOT NULL,
    delivered_at BIGINT
  )`,
  `CREATE INDEX IF NOT EXISTS idx_gateway_peer_dm_outbox_status
    ON gateway_peer_dm_outbox(peer_node, status, created_at)`,

  `CREATE TABLE IF NOT EXISTS gateway_peer_delivery_failures (
    report_id TEXT PRIMARY KEY,
    link_id TEXT NOT NULL,
    node_id TEXT NOT NULL,
    generation BIGINT NOT NULL,
    report_json TEXT NOT NULL,
    state TEXT NOT NULL,
    last_attempt_at BIGINT NOT NULL DEFAULT 0,
    created_at BIGINT NOT NULL
  )`,
  `CREATE INDEX IF NOT EXISTS idx_gateway_peer_delivery_failures_created
    ON gateway_peer_delivery_failures(created_at)`,

  // --- IM bridge & transport lanes (6 `keep` + 2 `14d` tables) ---
  `CREATE TABLE IF NOT EXISTS gateway_im_accounts (
    account_id TEXT PRIMARY KEY,
    adapter TEXT NOT NULL,
    provider TEXT NOT NULL,
    workspace TEXT NOT NULL DEFAULT '',
    agent_id TEXT NOT NULL,
    agent_name TEXT NOT NULL,
    mode TEXT NOT NULL DEFAULT 'personal' CHECK (mode IN ('personal', 'relay')),
    im_user_id TEXT,
    secret_key TEXT NOT NULL,
    config_json TEXT NOT NULL DEFAULT '{}',
    enabled BIGINT NOT NULL DEFAULT 0 CHECK (enabled IN (0, 1)),
    enabled_at BIGINT,
    state TEXT NOT NULL DEFAULT 'stopped',
    state_reason TEXT,
    created_at BIGINT NOT NULL,
    updated_at BIGINT NOT NULL,
    UNIQUE (provider, workspace, agent_id)
  )`,
  `CREATE INDEX IF NOT EXISTS idx_gateway_im_accounts_user
    ON gateway_im_accounts(provider, im_user_id)`,

  `CREATE TABLE IF NOT EXISTS gateway_im_rooms (
    provider TEXT NOT NULL,
    workspace TEXT NOT NULL DEFAULT '',
    room_id TEXT NOT NULL,
    thread_name TEXT NOT NULL,
    direction TEXT NOT NULL DEFAULT 'both' CHECK (direction IN ('both', 'in', 'out')),
    created_by TEXT NOT NULL,
    created_at BIGINT NOT NULL,
    PRIMARY KEY (provider, room_id)
  )`,

  `CREATE TABLE IF NOT EXISTS gateway_im_identity_links (
    provider TEXT NOT NULL,
    im_user_id TEXT NOT NULL,
    principal_id TEXT NOT NULL,
    linked_by TEXT NOT NULL,
    created_at BIGINT NOT NULL,
    PRIMARY KEY (provider, im_user_id)
  )`,

  `CREATE TABLE IF NOT EXISTS gateway_im_policy (
    rule_id TEXT PRIMARY KEY,
    account_id TEXT,
    subject TEXT NOT NULL,
    resource TEXT NOT NULL,
    action TEXT NOT NULL CHECK (action IN ('deliver', 'send')),
    effect TEXT NOT NULL CHECK (effect IN ('allow', 'deny')),
    created_at BIGINT NOT NULL
  )`,
  `CREATE INDEX IF NOT EXISTS idx_gateway_im_policy_action_resource
    ON gateway_im_policy(action, resource)`,

  `CREATE TABLE IF NOT EXISTS gateway_transport_lane_bindings (
    provider TEXT NOT NULL,
    external_chat_id TEXT NOT NULL,
    lane_kind TEXT NOT NULL,
    lane_name TEXT NOT NULL,
    created_at BIGINT NOT NULL,
    account_id TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (provider, external_chat_id, account_id)
  )`,
  `CREATE INDEX IF NOT EXISTS idx_gateway_transport_lane
    ON gateway_transport_lane_bindings(lane_kind, lane_name, provider, external_chat_id)`,

  `CREATE TABLE IF NOT EXISTS gateway_transport_secrets (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL,
    updated_at BIGINT NOT NULL
  )`,

  `CREATE TABLE IF NOT EXISTS gateway_transport_ingress (
    provider TEXT NOT NULL,
    ingress_id TEXT NOT NULL,
    received_at BIGINT NOT NULL,
    PRIMARY KEY (provider, ingress_id)
  )`,
  `CREATE INDEX IF NOT EXISTS idx_gateway_transport_ingress_received
    ON gateway_transport_ingress(received_at)`,

  `CREATE TABLE IF NOT EXISTS gateway_transport_outbox (
    obligation_id TEXT PRIMARY KEY,
    message_id TEXT NOT NULL,
    provider TEXT NOT NULL,
    external_chat_id TEXT NOT NULL,
    lane_kind TEXT NOT NULL,
    lane_name TEXT NOT NULL,
    text TEXT NOT NULL,
    state TEXT NOT NULL,
    external_message_id TEXT,
    created_at BIGINT NOT NULL,
    settled_at BIGINT,
    attempted_at BIGINT,
    account_id TEXT NOT NULL DEFAULT '',
    thread_ref TEXT,
    attachments_json TEXT
  )`,
  `CREATE INDEX IF NOT EXISTS idx_gateway_transport_outbox_pending
    ON gateway_transport_outbox(provider, state, created_at, obligation_id)`,

  // --- Hook verdicts & pipeline audit (4 `14d` tables) ---
  `CREATE TABLE IF NOT EXISTS gateway_hook_verdicts (
    id BIGINT PRIMARY KEY NOT NULL,
    lane_key TEXT NOT NULL,
    seq BIGINT NOT NULL,
    invocation_id TEXT NOT NULL,
    hook_id TEXT NOT NULL,
    verdict TEXT NOT NULL,
    reason TEXT,
    timed_out BIGINT NOT NULL,
    duration_ms BIGINT NOT NULL,
    raw_sha256 TEXT NOT NULL,
    modified_sha256 TEXT,
    diff_summary_json TEXT,
    created_ms BIGINT NOT NULL
  )`,
  `CREATE INDEX IF NOT EXISTS idx_gateway_hook_verdicts_created
    ON gateway_hook_verdicts(created_ms)`,
  `CREATE INDEX IF NOT EXISTS idx_gateway_hook_verdicts_lane_seq
    ON gateway_hook_verdicts(lane_key, seq)`,

  `CREATE TABLE IF NOT EXISTS gateway_hook_pipeline_evaluations (
    evaluation_id TEXT PRIMARY KEY,
    message_id TEXT NOT NULL,
    event TEXT NOT NULL,
    registry_generation TEXT NOT NULL,
    original_message_json TEXT NOT NULL,
    state TEXT NOT NULL,
    started_at BIGINT NOT NULL,
    completed_at BIGINT,
    result_json TEXT
  )`,
  `CREATE UNIQUE INDEX IF NOT EXISTS idx_gateway_hook_pipeline_message_event
    ON gateway_hook_pipeline_evaluations(message_id, event)`,
  `CREATE INDEX IF NOT EXISTS idx_gateway_hook_pipeline_started
    ON gateway_hook_pipeline_evaluations(started_at)`,

  `CREATE TABLE IF NOT EXISTS gateway_hook_handler_executions (
    invocation_id TEXT PRIMARY KEY,
    evaluation_id TEXT NOT NULL,
    hook_id TEXT NOT NULL,
    event TEXT NOT NULL,
    artifact_digest TEXT NOT NULL,
    started_at BIGINT NOT NULL,
    completed_at BIGINT NOT NULL,
    outcome TEXT NOT NULL,
    executed_by_json TEXT NOT NULL,
    result_json TEXT
  )`,
  `CREATE INDEX IF NOT EXISTS idx_gateway_hook_handler_eval
    ON gateway_hook_handler_executions(evaluation_id, started_at)`,

  `CREATE TABLE IF NOT EXISTS gateway_hook_receipt_completion (
    message_id TEXT PRIMARY KEY,
    invocation_id TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT 'claimed',
    claimed_at BIGINT NOT NULL,
    completed_at BIGINT,
    metadata_patch_json TEXT,
    executed_by_json TEXT,
    merge_acked_at BIGINT,
    last_error TEXT,
    attempts BIGINT NOT NULL DEFAULT 0,
    merge_attempts BIGINT NOT NULL DEFAULT 0
  )`,
  `CREATE INDEX IF NOT EXISTS idx_gateway_hook_receipt_claimed
    ON gateway_hook_receipt_completion(claimed_at)`,

  `CREATE TABLE IF NOT EXISTS gateway_hook_receipt_merge_inflight (
    message_id TEXT PRIMARY KEY,
    owner_id TEXT NOT NULL,
    pid BIGINT NOT NULL,
    acquired_at BIGINT NOT NULL
  )`,
  `CREATE INDEX IF NOT EXISTS idx_gateway_hook_receipt_merge_inflight_at
    ON gateway_hook_receipt_merge_inflight(acquired_at)`,

  // --- Durable sequence high-water marks (`keep`) ---
  `CREATE TABLE IF NOT EXISTS gateway_id_sequences (
    name TEXT PRIMARY KEY,
    next_id BIGINT NOT NULL
  )`,

  // --- Hot-cache cursors & gaps (`14d`) ---
  `CREATE TABLE IF NOT EXISTS gateway_hotcache_cursors (
    consumer_id TEXT PRIMARY KEY,
    epoch TEXT NOT NULL,
    chunk_id TEXT NOT NULL,
    last_seq BIGINT NOT NULL,
    updated_ms BIGINT NOT NULL
  )`,
  `CREATE INDEX IF NOT EXISTS idx_gateway_hotcache_cursors_updated
    ON gateway_hotcache_cursors(updated_ms)`,

  `CREATE TABLE IF NOT EXISTS gateway_hotcache_gaps (
    id BIGINT PRIMARY KEY NOT NULL,
    consumer_id TEXT NOT NULL,
    from_seq BIGINT NOT NULL,
    to_seq BIGINT NOT NULL,
    missed_count BIGINT NOT NULL,
    from_ms BIGINT NOT NULL,
    to_ms BIGINT NOT NULL,
    reason TEXT NOT NULL
  )`,
  `CREATE INDEX IF NOT EXISTS idx_gateway_hotcache_gaps_consumer
    ON gateway_hotcache_gaps(consumer_id, id)`,
  `CREATE INDEX IF NOT EXISTS idx_gateway_hotcache_gaps_to_ms
    ON gateway_hotcache_gaps(to_ms)`,

  // --- External provider subject bindings (`keep`) ---
  `CREATE TABLE IF NOT EXISTS gateway_subject_bindings (
    provider TEXT NOT NULL,
    external_user_id TEXT NOT NULL,
    principal_id TEXT NOT NULL REFERENCES gateway_principals(principal_id),
    display_name TEXT,
    created_at BIGINT NOT NULL,
    UNIQUE(provider, external_user_id)
  )`,
  `CREATE INDEX IF NOT EXISTS idx_gateway_subject_bindings_principal
    ON gateway_subject_bindings(principal_id)`,

  // --- MCP role audit & access denials (`14d`; duplicate `gateway_mcp_acl` policy table retired) ---
  `CREATE TABLE IF NOT EXISTS gateway_mcp_acl_audit (
    id BIGINT PRIMARY KEY NOT NULL,
    revision BIGINT NOT NULL,
    actor TEXT NOT NULL,
    at BIGINT NOT NULL,
    doc_json TEXT NOT NULL,
    changes_json TEXT NOT NULL
  )`,
  `CREATE INDEX IF NOT EXISTS idx_gateway_mcp_acl_audit_at
    ON gateway_mcp_acl_audit(at)`,
  `CREATE TABLE IF NOT EXISTS gateway_mcp_access_denials (
    id BIGINT PRIMARY KEY NOT NULL,
    at BIGINT NOT NULL,
    subject TEXT NOT NULL,
    resource TEXT NOT NULL,
    action TEXT NOT NULL,
    reason TEXT NOT NULL,
    decided_by_json TEXT
  )`,
  `CREATE INDEX IF NOT EXISTS idx_gateway_mcp_access_denials_at
    ON gateway_mcp_access_denials(at)`,

  // --- Hook processing queues (`keep`) ---
  `CREATE TABLE IF NOT EXISTS gateway_processing_jobs (
    sequence INTEGER PRIMARY KEY,
    invocation_id TEXT NOT NULL UNIQUE,
    lane TEXT NOT NULL,
    record_json TEXT NOT NULL,
    record_digest TEXT NOT NULL,
    byte_count BIGINT NOT NULL CHECK(byte_count > 0)
  )`,
  `CREATE INDEX IF NOT EXISTS idx_gateway_processing_jobs_lane
    ON gateway_processing_jobs(lane, sequence)`,
  `CREATE TABLE IF NOT EXISTS gateway_processing_handoffs (
    sequence INTEGER PRIMARY KEY,
    handoff_id TEXT NOT NULL UNIQUE,
    lane TEXT NOT NULL,
    record_json TEXT NOT NULL,
    record_digest TEXT NOT NULL,
    byte_count BIGINT NOT NULL CHECK(byte_count > 0)
  )`,
  `CREATE INDEX IF NOT EXISTS idx_gateway_processing_handoffs_lane
    ON gateway_processing_handoffs(lane, sequence)`,

  // --- Durable projection cursors (`keep`) ---
  `CREATE TABLE IF NOT EXISTS gateway_projection_cursors (
    consumer_id TEXT PRIMARY KEY,
    daemon_epoch TEXT NOT NULL,
    last_seq BIGINT NOT NULL,
    updated_at BIGINT NOT NULL
  )`,

  // --- Peer mirrored messages & delivery failure notices (`14d`) ---
  `CREATE TABLE IF NOT EXISTS gateway_peer_messages (
    message_id TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    from_name TEXT,
    from_agent_id TEXT,
    to_name TEXT,
    to_agent_id TEXT,
    thread_id TEXT,
    topic TEXT,
    summary TEXT,
    body TEXT NOT NULL,
    provenance_json TEXT NOT NULL,
    metadata_json TEXT NOT NULL DEFAULT '{}',
    created_at BIGINT NOT NULL
  )`,
  `CREATE INDEX IF NOT EXISTS idx_gateway_peer_messages_created
    ON gateway_peer_messages(created_at, message_id)`,
  `CREATE INDEX IF NOT EXISTS idx_gateway_peer_messages_thread
    ON gateway_peer_messages(thread_id, created_at, message_id)`,
  `CREATE INDEX IF NOT EXISTS idx_gateway_peer_messages_dm_to
    ON gateway_peer_messages(kind, to_agent_id, created_at, message_id)`,
  `CREATE INDEX IF NOT EXISTS idx_gateway_peer_messages_dm_from
    ON gateway_peer_messages(kind, from_agent_id, created_at, message_id)`,

  // --- After-commit obligations & durable event replay (`keep` + `14d`) ---
  `CREATE TABLE IF NOT EXISTS gateway_after_commit_obligations (
    event_id TEXT PRIMARY KEY,
    daemon_epoch TEXT NOT NULL,
    seq BIGINT NOT NULL,
    kind TEXT NOT NULL,
    message_id TEXT,
    event_json TEXT NOT NULL,
    state TEXT NOT NULL,
    attempts BIGINT NOT NULL DEFAULT 0,
    last_error TEXT,
    created_at BIGINT NOT NULL,
    updated_at BIGINT NOT NULL
  )`,
  `CREATE INDEX IF NOT EXISTS idx_gateway_after_commit_obligations_order
    ON gateway_after_commit_obligations(created_at, seq, event_id)`,
  `CREATE INDEX IF NOT EXISTS idx_gateway_after_commit_obligations_msg
    ON gateway_after_commit_obligations(message_id)`,

  `CREATE TABLE IF NOT EXISTS gateway_durable_queue_meta (
    id BIGINT PRIMARY KEY CHECK (id = 1),
    durable_epoch TEXT NOT NULL,
    durable_floor_seq BIGINT NOT NULL DEFAULT 0,
    updated_at BIGINT NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS gateway_durable_events (
    seq INTEGER PRIMARY KEY,
    event_id TEXT NOT NULL UNIQUE,
    daemon_epoch TEXT NOT NULL,
    daemon_seq BIGINT NOT NULL,
    topic TEXT NOT NULL,
    kind TEXT NOT NULL,
    occurred_at BIGINT NOT NULL,
    payload_json TEXT NOT NULL,
    payload_bytes BIGINT NOT NULL
  )`,
  `CREATE INDEX IF NOT EXISTS idx_gateway_durable_events_topic_seq
    ON gateway_durable_events(topic, seq)`,
  `CREATE INDEX IF NOT EXISTS idx_gateway_durable_events_occurred
    ON gateway_durable_events(occurred_at, seq)`,
]);

export async function applyGatewayExtendedDurableSchema(
  client: GatewayPluginDbClient,
  opts?: DaemonIpcCallOptions,
) {
  const statements: PluginSqlStatement[] = GATEWAY_EXTENDED_DURABLE_SCHEMA_STATEMENTS.map((sql) => ({
    sql,
  }));
  return client.batch(statements, "migration", opts);
}
