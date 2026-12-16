import { randomUUID } from "node:crypto";
import type { Client, InStatement } from "@libsql/client";

import { GATEWAY_CANONICAL_TABLES } from "./schema";
import {
  CREDENTIALS_SCHEMA,
  DEVICE_SESSION_REVOKE_TRIGGER,
  migrateLegacyCredentials,
} from "../identity/credentials";
import { readStoredModelReport } from "../projection/modelReport";
import { readStoredSupervisionReport } from "../projection/supervisionReport";

const GATEWAY_V1_SCHEMA_VERSION = 1;
const GATEWAY_V1_SCHEMA_NAME = "v0.1.0_baseline";
const GATEWAY_V2_SCHEMA_VERSION = 2;
const GATEWAY_V2_SCHEMA_NAME = "v0.1.5_message_hooks";
const GATEWAY_V3_SCHEMA_VERSION = 3;
const GATEWAY_V3_SCHEMA_NAME = "v0.1.5_message_hook_receipts";
const GATEWAY_V4_SCHEMA_VERSION = 4;
const GATEWAY_V4_SCHEMA_NAME = "v0.1.5_resumable_message_hooks";
const GATEWAY_V5_SCHEMA_VERSION = 5;
const GATEWAY_V5_SCHEMA_NAME = "v0.1.5_bearer_authority";
const GATEWAY_V6_SCHEMA_VERSION = 6;
const GATEWAY_V6_SCHEMA_NAME = "v0.1.6_principals_and_transport_bindings";
const GATEWAY_V7_SCHEMA_VERSION = 7;
const GATEWAY_V7_SCHEMA_NAME = "v0.1.6_transport_host";
const GATEWAY_V8_SCHEMA_VERSION = 8;
const GATEWAY_V8_SCHEMA_NAME = "v0.1.6_runtime_model_reports";
const GATEWAY_V9_SCHEMA_VERSION = 9;
const GATEWAY_V9_SCHEMA_NAME = "local_processing_state_v1";
const GATEWAY_V10_SCHEMA_VERSION = 10;
const GATEWAY_V10_SCHEMA_NAME = "hotcache_cursors_v1";
const GATEWAY_V11_SCHEMA_VERSION = 11;
const GATEWAY_V11_SCHEMA_NAME = "hook_verdicts_v1";
const GATEWAY_V12_SCHEMA_VERSION = 12;
const GATEWAY_V12_SCHEMA_NAME = "runtime_supervision_reports_v1";
export const CURRENT_GATEWAY_SCHEMA_VERSION = 13;
export const CURRENT_GATEWAY_SCHEMA_NAME = "im_messaging_core_v1";

const HOOK_VERDICTS_COLUMNS = [
  ["id", "INTEGER", false, true],
  ["lane_key", "TEXT", true, false],
  ["seq", "INTEGER", true, false],
  ["invocation_id", "TEXT", true, false],
  ["hook_id", "TEXT", true, false],
  ["verdict", "TEXT", true, false],
  ["reason", "TEXT", false, false],
  ["timed_out", "INTEGER", true, false],
  ["duration_ms", "INTEGER", true, false],
  ["raw_sha256", "TEXT", true, false],
  ["modified_sha256", "TEXT", false, false],
  ["diff_summary_json", "TEXT", false, false],
  ["created_ms", "INTEGER", true, false],
] as const;

const PEER_LINK_SCHEMA: InStatement[] = [
  `CREATE TABLE IF NOT EXISTS peer_links (
    node_name TEXT PRIMARY KEY,
    link_id TEXT NOT NULL,
    wire_node_name TEXT,
    url TEXT,
    direction TEXT NOT NULL,
    mode TEXT NOT NULL DEFAULT 'talk',
    approval_state TEXT NOT NULL DEFAULT 'approved',
    owner_name TEXT,
    fingerprint TEXT,
    generation INTEGER NOT NULL DEFAULT 1,
    protocol_version INTEGER DEFAULT 1,
    visibility_json TEXT DEFAULT '{"mode":"all","agentIds":[]}',
    token_hash TEXT NOT NULL,
    token_secret TEXT,
    status TEXT NOT NULL DEFAULT 'disconnected',
    roster_synced INTEGER NOT NULL DEFAULT 0,
    roster_revision INTEGER NOT NULL DEFAULT 0,
    last_connected_at INTEGER,
    last_disconnected_at INTEGER,
    last_error TEXT,
    remote_node_id TEXT,
    remote_nexus_version TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS peer_retired_labels (
    label TEXT PRIMARY KEY,
    link_id TEXT NOT NULL,
    remote_node_id TEXT,
    retired_at INTEGER NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS peer_remote_agents (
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
    active INTEGER NOT NULL DEFAULT 1,
    current_work TEXT,
    model_report_revision INTEGER,
    model_report_json TEXT,
    started_at INTEGER NOT NULL,
    stopped_at INTEGER,
    last_heartbeat INTEGER,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (node_name, agent_id)
  )`,
  `CREATE INDEX IF NOT EXISTS idx_peer_remote_agents_agent_id
    ON peer_remote_agents(agent_id)`,
  `CREATE TABLE IF NOT EXISTS peer_shared_threads (
    thread_name TEXT NOT NULL,
    node_name TEXT NOT NULL,
    thread_id TEXT,
    remote_thread_id TEXT,
    unshared_at INTEGER,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (thread_name, node_name)
  )`,
  `CREATE TABLE IF NOT EXISTS peer_thread_deliveries (
    peer_node TEXT NOT NULL,
    message_id TEXT NOT NULL,
    thread_name TEXT NOT NULL,
    origin_thread_id TEXT NOT NULL,
    remote_thread_id TEXT NOT NULL,
    remote_message_id TEXT,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (peer_node, message_id)
  )`,
  `CREATE TABLE IF NOT EXISTS peer_dm_deliveries (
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
    peer_link_generation INTEGER,
    sender_agent_id TEXT,
    sender_name TEXT,
    sender_kind TEXT,
    sender_locality TEXT,
    sender_access TEXT,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (origin_node, delivery_id)
  )`,
  `CREATE TABLE IF NOT EXISTS peer_dm_outbox (
    delivery_id TEXT PRIMARY KEY,
    origin_node TEXT NOT NULL,
    peer_node TEXT NOT NULL,
    peer_link_id TEXT NOT NULL,
    peer_node_id TEXT,
    peer_link_generation INTEGER NOT NULL,
    local_message_id TEXT NOT NULL,
    target_name TEXT NOT NULL,
    target_agent_id TEXT,
    payload_json TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'queued',
    attempts INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    delivered_at INTEGER
  )`,
  `CREATE INDEX IF NOT EXISTS idx_peer_dm_outbox_peer_status
    ON peer_dm_outbox(peer_node, status, created_at)`,
  `CREATE TABLE IF NOT EXISTS peer_delivery_failures (
    report_id TEXT PRIMARY KEY,
    link_id TEXT NOT NULL,
    node_id TEXT NOT NULL,
    generation INTEGER NOT NULL,
    report_json TEXT NOT NULL,
    state TEXT NOT NULL,
    last_attempt_at INTEGER NOT NULL DEFAULT 0,
    created_at INTEGER NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS peer_grants (
    node_name TEXT NOT NULL,
    subject_kind TEXT NOT NULL,
    subject_id TEXT NOT NULL,
    thread_id TEXT,
    capabilities_json TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    revoked_at INTEGER,
    PRIMARY KEY (node_name, subject_kind, subject_id)
  )`,
  `CREATE TABLE IF NOT EXISTS peer_invites (
    invite_id TEXT PRIMARY KEY,
    node_name TEXT NOT NULL,
    mode TEXT NOT NULL DEFAULT 'talk',
    owner_name TEXT,
    token_hash TEXT NOT NULL,
    expires_at INTEGER NOT NULL,
    consumed_at INTEGER,
    revoked_at INTEGER,
    grants_json TEXT,
    protocol_version INTEGER DEFAULT 1,
    visibility_json TEXT DEFAULT '{"mode":"all","agentIds":[]}',
    created_at INTEGER NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS peer_relay_members (
    member_id TEXT PRIMARY KEY,
    label TEXT NOT NULL,
    token_hash TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    revoked_at INTEGER
  )`,
  `CREATE TABLE IF NOT EXISTS peer_relay_state (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    slot_id TEXT NOT NULL,
    relay_url TEXT,
    relay_source TEXT,
    created_at INTEGER NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS peer_relay_nodes (
    node_id TEXT PRIMARY KEY,
    public_key_fingerprint TEXT NOT NULL,
    public_key_spki_b64 TEXT NOT NULL,
    key_epoch INTEGER NOT NULL DEFAULT 1,
    revoked_at INTEGER,
    first_seen_at INTEGER NOT NULL DEFAULT 0,
    last_seen_at INTEGER NOT NULL DEFAULT 0
  )`,
];

const HOOK_VERDICTS_SCHEMA: InStatement[] = [
  `CREATE TABLE IF NOT EXISTS hook_verdicts (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    lane_key TEXT NOT NULL,
    seq INTEGER NOT NULL,
    invocation_id TEXT NOT NULL,
    hook_id TEXT NOT NULL,
    verdict TEXT NOT NULL,
    reason TEXT,
    timed_out INTEGER NOT NULL,
    duration_ms INTEGER NOT NULL,
    raw_sha256 TEXT NOT NULL,
    modified_sha256 TEXT,
    diff_summary_json TEXT,
    created_ms INTEGER NOT NULL
  )`,
  `CREATE INDEX IF NOT EXISTS idx_hook_verdicts_lane_seq ON hook_verdicts(lane_key, seq, id)`,
  `CREATE INDEX IF NOT EXISTS idx_hook_verdicts_hook_created ON hook_verdicts(hook_id, created_ms)`,
];

const HOTCACHE_CURSOR_SCHEMA: InStatement[] = [
  `CREATE TABLE IF NOT EXISTS hotcache_cursors (
    consumer_id TEXT PRIMARY KEY,
    epoch TEXT NOT NULL,
    chunk_id TEXT NOT NULL,
    last_seq INTEGER NOT NULL,
    updated_ms INTEGER NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS hotcache_gaps (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    consumer_id TEXT NOT NULL,
    from_seq INTEGER NOT NULL,
    to_seq INTEGER NOT NULL,
    missed_count INTEGER NOT NULL,
    from_ms INTEGER NOT NULL,
    to_ms INTEGER NOT NULL,
    reason TEXT NOT NULL
  )`,
  `CREATE INDEX IF NOT EXISTS idx_hotcache_gaps_consumer ON hotcache_gaps(consumer_id, id)`,
];

const PROCESSING_SCHEMA: InStatement[] = [
  `CREATE TABLE IF NOT EXISTS processing_jobs (
    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
    invocation_id TEXT NOT NULL UNIQUE,
    lane TEXT NOT NULL,
    record_json TEXT NOT NULL,
    record_digest TEXT NOT NULL,
    byte_count INTEGER NOT NULL CHECK(byte_count > 0)
  )`,
  `CREATE INDEX IF NOT EXISTS idx_processing_jobs_lane ON processing_jobs(lane, sequence)`,
  `CREATE TABLE IF NOT EXISTS processing_handoffs (
    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
    handoff_id TEXT NOT NULL UNIQUE,
    lane TEXT NOT NULL,
    record_json TEXT NOT NULL,
    record_digest TEXT NOT NULL,
    byte_count INTEGER NOT NULL CHECK(byte_count > 0)
  )`,
  `CREATE INDEX IF NOT EXISTS idx_processing_handoffs_lane ON processing_handoffs(lane, sequence)`,
];

const MODEL_REPORT_COLUMNS = [
  "ALTER TABLE runtime_descriptors ADD COLUMN model_report_revision INTEGER NOT NULL DEFAULT 0",
  "ALTER TABLE runtime_descriptors ADD COLUMN model_report_json TEXT",
];

const SUPERVISION_REPORT_COLUMNS = [
  "ALTER TABLE runtime_descriptors ADD COLUMN supervision_revision INTEGER NOT NULL DEFAULT 0",
  "ALTER TABLE runtime_descriptors ADD COLUMN supervision_report_json TEXT",
];

const INITIAL_SCHEMA: InStatement[] = [
  `CREATE TABLE IF NOT EXISTS projection_events (
    event_id TEXT PRIMARY KEY,
    daemon_epoch TEXT NOT NULL,
    seq INTEGER NOT NULL,
    kind TEXT NOT NULL,
    occurred_at INTEGER NOT NULL,
    payload_json TEXT NOT NULL
  )`,
  `CREATE UNIQUE INDEX IF NOT EXISTS idx_projection_epoch_seq
    ON projection_events(daemon_epoch, seq)`,
  `CREATE TABLE IF NOT EXISTS projection_cursors (
    source TEXT PRIMARY KEY,
    daemon_epoch TEXT NOT NULL,
    through_seq INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS projection_gaps (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    daemon_epoch TEXT NOT NULL,
    after_seq INTEGER,
    through_seq INTEGER,
    reason TEXT NOT NULL,
    recorded_at INTEGER NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS gateway_ingress (
    idempotency_key TEXT PRIMARY KEY,
    command_id TEXT,
    status TEXT NOT NULL,
    request_json TEXT NOT NULL,
    result_json TEXT,
    error_json TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS identities (
    agent_id TEXT PRIMARY KEY,
    name TEXT,
    owner TEXT,
    role TEXT,
    tier TEXT,
    metadata_json TEXT NOT NULL,
    updated_at INTEGER NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS runtime_descriptors (
    runtime_id TEXT PRIMARY KEY,
    agent_id TEXT NOT NULL,
    session_id TEXT,
    harness TEXT NOT NULL,
    mode TEXT NOT NULL,
    backend TEXT,
    cwd TEXT,
    native_resume_key TEXT,
    status TEXT NOT NULL,
    updated_at INTEGER NOT NULL
  )`,
  `CREATE INDEX IF NOT EXISTS idx_runtime_agent ON runtime_descriptors(agent_id)`,
  `CREATE TABLE IF NOT EXISTS threads (
    thread_id TEXT PRIMARY KEY,
    name TEXT NOT NULL UNIQUE,
    archived_at INTEGER,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS thread_members (
    thread_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    joined_at INTEGER NOT NULL,
    left_at INTEGER,
    PRIMARY KEY(thread_id, agent_id)
  )`,
  `CREATE TABLE IF NOT EXISTS topics (
    topic TEXT PRIMARY KEY,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS topic_subscriptions (
    topic TEXT NOT NULL,
    agent_id TEXT,
    group_name TEXT,
    cursor TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    UNIQUE(topic, agent_id, group_name)
  )`,
  `CREATE TABLE IF NOT EXISTS bus_messages (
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
    created_at INTEGER NOT NULL
  )`,
  `CREATE INDEX IF NOT EXISTS idx_bus_messages_thread
    ON bus_messages(thread_id, created_at, message_id)`,
  `CREATE INDEX IF NOT EXISTS idx_bus_messages_recipient
    ON bus_messages(to_agent_id, created_at, message_id)`,
  `CREATE INDEX IF NOT EXISTS idx_bus_messages_topic
    ON bus_messages(topic, created_at, message_id)`,
  `CREATE TABLE IF NOT EXISTS delivery_outcomes (
    message_id TEXT NOT NULL,
    recipient_agent_id TEXT NOT NULL,
    recipient_session_id TEXT,
    state TEXT NOT NULL,
    error_json TEXT,
    attempted_at INTEGER,
    settled_at INTEGER,
    last_event_id TEXT,
    PRIMARY KEY(message_id, recipient_agent_id)
  )`,
  `CREATE TABLE IF NOT EXISTS notifications (
    notification_id TEXT PRIMARY KEY,
    message_id TEXT NOT NULL,
    source TEXT,
    target_json TEXT NOT NULL,
    summary TEXT,
    body TEXT NOT NULL,
    created_at INTEGER NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS human_user (
    name_key TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    password_hash TEXT NOT NULL,
    client_key TEXT NOT NULL UNIQUE,
    project TEXT NOT NULL,
    daemon_session_id TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS human_session (
    cookie_token TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    client_key TEXT NOT NULL,
    project TEXT NOT NULL,
    daemon_session_id TEXT NOT NULL,
    created_at INTEGER NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS rest_bearer_token (
    token_id TEXT PRIMARY KEY,
    family_id TEXT NOT NULL,
    actor_name TEXT NOT NULL,
    actor_project TEXT NOT NULL,
    actor_kind TEXT NOT NULL,
    actor_tier TEXT NOT NULL,
    scopes_json TEXT NOT NULL,
    access_hash TEXT NOT NULL UNIQUE,
    refresh_hash TEXT NOT NULL UNIQUE,
    expires_at INTEGER NOT NULL,
    refresh_expires_at INTEGER NOT NULL,
    revoked_at INTEGER,
    last_used_at INTEGER,
    created_at INTEGER NOT NULL
  )`,
  `CREATE INDEX IF NOT EXISTS idx_rest_bearer_access ON rest_bearer_token(access_hash)`,
  `CREATE INDEX IF NOT EXISTS idx_rest_bearer_refresh ON rest_bearer_token(refresh_hash)`,
  `CREATE INDEX IF NOT EXISTS idx_rest_bearer_family ON rest_bearer_token(family_id)`,
  `CREATE TABLE IF NOT EXISTS logs (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    ts INTEGER NOT NULL,
    level TEXT NOT NULL,
    scope TEXT NOT NULL,
    conversation_id TEXT,
    message TEXT NOT NULL,
    data TEXT
  )`,
  `CREATE INDEX IF NOT EXISTS idx_logs_seq ON logs(seq)`,
  `CREATE TABLE IF NOT EXISTS rendered_conversations (
    id TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    title TEXT,
    updated_at INTEGER NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS rendered_messages (
    id TEXT PRIMARY KEY,
    conversation_id TEXT NOT NULL,
    role TEXT NOT NULL,
    author TEXT NOT NULL,
    content TEXT NOT NULL,
    status TEXT NOT NULL,
    created_at INTEGER NOT NULL
  )`,
  `CREATE INDEX IF NOT EXISTS idx_rendered_messages_conv
    ON rendered_messages(conversation_id, created_at)`,
];

const PROJECTION_QUARANTINE_SCHEMA: InStatement[] = [
  `CREATE TABLE IF NOT EXISTS projection_quarantine (
    event_id TEXT PRIMARY KEY,
    daemon_epoch TEXT,
    seq INTEGER,
    frame_json TEXT NOT NULL,
    error TEXT NOT NULL,
    quarantined_at INTEGER NOT NULL
  )`,
];

const PROJECTION_AFTER_COMMIT_OBLIGATIONS_SCHEMA: InStatement[] = [
  `CREATE TABLE IF NOT EXISTS projection_after_commit_obligations (
    event_id TEXT PRIMARY KEY,
    daemon_epoch TEXT NOT NULL,
    seq INTEGER NOT NULL,
    kind TEXT NOT NULL,
    message_id TEXT,
    event_json TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT 'pending',
    attempts INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
  )`,
  `CREATE INDEX IF NOT EXISTS idx_projection_after_commit_obligations_state
    ON projection_after_commit_obligations(state, created_at, seq, event_id)`,
];

const PROJECTION_EPOCH_WATERMARKS_SCHEMA: InStatement[] = [
  `CREATE TABLE IF NOT EXISTS projection_epoch_watermarks (
    source TEXT NOT NULL,
    daemon_epoch TEXT NOT NULL,
    max_seq INTEGER NOT NULL,
    retired_at INTEGER,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (source, daemon_epoch)
  )`,
];

const PROJECTION_EVENTS_STATS_SCHEMA: InStatement[] = [
  `CREATE TABLE IF NOT EXISTS projection_events_stats (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    row_count INTEGER NOT NULL CHECK (row_count >= 0)
  )`,
];

const PROJECTION_EVENTS_STATS_TRIGGERS: InStatement[] = [
  `CREATE TRIGGER IF NOT EXISTS trg_projection_events_stats_insert
   AFTER INSERT ON projection_events
   BEGIN
     INSERT INTO projection_events_stats (id, row_count)
     VALUES (1, 1)
     ON CONFLICT(id) DO UPDATE SET
       row_count = projection_events_stats.row_count + 1;
   END`,
  `CREATE TRIGGER IF NOT EXISTS trg_projection_events_stats_delete
   AFTER DELETE ON projection_events
   BEGIN
     INSERT INTO projection_events_stats (id, row_count)
     VALUES (1, 0)
     ON CONFLICT(id) DO UPDATE SET
       row_count = MAX(0, projection_events_stats.row_count - 1);
   END`,
];

const DURABLE_EVENTS_SCHEMA: InStatement[] = [
  `CREATE TABLE IF NOT EXISTS durable_queue_meta (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    durable_epoch TEXT NOT NULL,
    durable_floor_seq INTEGER NOT NULL DEFAULT 0 CHECK (durable_floor_seq >= 0),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS durable_events (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT NOT NULL UNIQUE,
    daemon_epoch TEXT NOT NULL,
    daemon_seq INTEGER NOT NULL,
    topic TEXT NOT NULL,
    kind TEXT NOT NULL,
    occurred_at INTEGER NOT NULL,
    payload_json TEXT NOT NULL,
    payload_bytes INTEGER NOT NULL CHECK (payload_bytes >= 0)
  )`,
  `CREATE INDEX IF NOT EXISTS idx_durable_events_occurred_at
    ON durable_events(occurred_at, seq)`,
  `CREATE INDEX IF NOT EXISTS idx_durable_events_topic_seq
    ON durable_events(topic, seq)`,
  `CREATE INDEX IF NOT EXISTS idx_durable_events_daemon_seq
    ON durable_events(daemon_epoch, daemon_seq)`,
  `CREATE TABLE IF NOT EXISTS durable_events_stats (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    row_count INTEGER NOT NULL DEFAULT 0 CHECK (row_count >= 0),
    payload_bytes INTEGER NOT NULL DEFAULT 0 CHECK (payload_bytes >= 0)
  )`,
];

const DURABLE_EVENTS_STATS_TRIGGERS: InStatement[] = [
  `CREATE TRIGGER IF NOT EXISTS trg_durable_events_stats_insert
   AFTER INSERT ON durable_events
   BEGIN
     INSERT INTO durable_events_stats (id, row_count, payload_bytes)
     VALUES (1, 1, NEW.payload_bytes)
     ON CONFLICT(id) DO UPDATE SET
       row_count = durable_events_stats.row_count + 1,
       payload_bytes = durable_events_stats.payload_bytes + NEW.payload_bytes;
   END`,
  `CREATE TRIGGER IF NOT EXISTS trg_durable_events_stats_delete
   AFTER DELETE ON durable_events
   BEGIN
     INSERT INTO durable_events_stats (id, row_count, payload_bytes)
     VALUES (1, 0, 0)
     ON CONFLICT(id) DO UPDATE SET
       row_count = MAX(0, durable_events_stats.row_count - 1),
       payload_bytes = MAX(0, durable_events_stats.payload_bytes - OLD.payload_bytes);
   END`,
];

const AGENT_METADATA_SCHEMA: InStatement[] = [
  `CREATE TABLE IF NOT EXISTS agent_metadata (
    agent_id      TEXT PRIMARY KEY,
    metadata_json TEXT NOT NULL,
    revision      INTEGER NOT NULL DEFAULT 0,
    updated_at    INTEGER NOT NULL
  )`,
];

/**
 * MCP hub access control (server/mcp/acl.ts): the single-row ACL document (absent row = the
 * seeded default), the audit trail of edits, and the bounded refused-access log. Additive
 * tables created after the versioned ladder, like agent_metadata.
 */
const MCP_ACL_SCHEMA: InStatement[] = [
  `CREATE TABLE IF NOT EXISTS mcp_acl (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    revision INTEGER NOT NULL,
    doc_json TEXT NOT NULL,
    updated_at INTEGER NOT NULL,
    updated_by TEXT NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS mcp_acl_audit (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    revision INTEGER NOT NULL,
    actor TEXT NOT NULL,
    at INTEGER NOT NULL,
    doc_json TEXT NOT NULL,
    changes_json TEXT NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS mcp_access_denials (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    at INTEGER NOT NULL,
    subject TEXT NOT NULL,
    resource TEXT NOT NULL,
    action TEXT NOT NULL,
    reason TEXT NOT NULL,
    decided_by_json TEXT
  )`,
  `CREATE INDEX IF NOT EXISTS idx_mcp_access_denials_subject ON mcp_access_denials(subject, id)`,
];

const MCP_ACL_COLUMNS: ReadonlyArray<readonly [string, ReadonlyArray<readonly [string, string, boolean, boolean]>]> = [
  ["mcp_acl", [
    ["id", "INTEGER", false, true],
    ["revision", "INTEGER", true, false],
    ["doc_json", "TEXT", true, false],
    ["updated_at", "INTEGER", true, false],
    ["updated_by", "TEXT", true, false],
  ]],
  ["mcp_acl_audit", [
    ["id", "INTEGER", false, true],
    ["revision", "INTEGER", true, false],
    ["actor", "TEXT", true, false],
    ["at", "INTEGER", true, false],
    ["doc_json", "TEXT", true, false],
    ["changes_json", "TEXT", true, false],
  ]],
  ["mcp_access_denials", [
    ["id", "INTEGER", false, true],
    ["at", "INTEGER", true, false],
    ["subject", "TEXT", true, false],
    ["resource", "TEXT", true, false],
    ["action", "TEXT", true, false],
    ["reason", "TEXT", true, false],
    ["decided_by_json", "TEXT", false, false],
  ]],
];

/** Tables created additively after the versioned ladder (never required by its validators). */
const DEVICE_ACCESS_SCHEMA: InStatement[] = [
  `CREATE TABLE IF NOT EXISTS owner_devices (
    device_id TEXT PRIMARY KEY,
    label TEXT NOT NULL,
    device_kind TEXT NOT NULL CHECK (device_kind IN ('phone','browser','desktop')),
    auth_kind TEXT NOT NULL CHECK (auth_kind IN ('ed25519','webauthn_es256')),
    public_key_spki_b64 TEXT NOT NULL,
    credential_id TEXT,
    key_epoch INTEGER NOT NULL,
    role TEXT NOT NULL DEFAULT 'device' CHECK (role IN ('device', 'owner')),
    owner_name TEXT,
    status TEXT NOT NULL CHECK (status IN ('active','revoked')),
    grant_revision INTEGER NOT NULL DEFAULT 1,
    resources_json TEXT NOT NULL DEFAULT '{}',
    operate_expires_at INTEGER,
    core_sync_pending INTEGER NOT NULL DEFAULT 0,
    last_synced_grant_revision INTEGER NOT NULL DEFAULT 0,
    created_at INTEGER NOT NULL,
    approved_at INTEGER NOT NULL,
    last_seen_at INTEGER,
    revoked_at INTEGER,
    revoked_reason TEXT
  )`,
  `CREATE TABLE IF NOT EXISTS device_enrollments (
    enrollment_id TEXT PRIMARY KEY,
    code_hash TEXT NOT NULL UNIQUE,
    confirmation_code TEXT NOT NULL,
    label TEXT,
    device_kind TEXT CHECK (device_kind IS NULL OR device_kind IN ('phone','browser','desktop')),
    auth_kind TEXT CHECK (auth_kind IS NULL OR auth_kind IN ('ed25519','webauthn_es256')),
    public_key_spki_b64 TEXT,
    credential_id TEXT,
    status TEXT NOT NULL CHECK (status IN ('issued','claimed','approved','refused','expired')),
    expires_at INTEGER NOT NULL,
    created_at INTEGER NOT NULL,
    claimed_at INTEGER,
    resolved_at INTEGER,
    approved_device_id TEXT
  )`,
  `CREATE TABLE IF NOT EXISTS device_grants (
    device_id TEXT NOT NULL,
    scope TEXT NOT NULL CHECK (scope IN ('read','message','operate')),
    granted_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (device_id, scope)
  )`,
  `CREATE TABLE IF NOT EXISTS device_challenges (
    challenge_id TEXT PRIMARY KEY,
    device_id TEXT NOT NULL,
    challenge_b64 TEXT NOT NULL,
    expires_at INTEGER NOT NULL,
    used_at INTEGER,
    created_at INTEGER NOT NULL
  )`,
  `CREATE INDEX IF NOT EXISTS idx_device_challenges_device
    ON device_challenges(device_id, expires_at)`,
  `CREATE TABLE IF NOT EXISTS device_sessions (
    session_id TEXT PRIMARY KEY,
    token_hash TEXT NOT NULL UNIQUE,
    device_id TEXT NOT NULL,
    key_epoch INTEGER NOT NULL,
    policy_revision INTEGER NOT NULL,
    expires_at INTEGER NOT NULL,
    revoked_at INTEGER,
    created_at INTEGER NOT NULL,
    last_seen_at INTEGER,
    last_activity_at INTEGER
  )`,
  `CREATE INDEX IF NOT EXISTS idx_device_sessions_device
    ON device_sessions(device_id, revoked_at)`,
  `CREATE TABLE IF NOT EXISTS access_audit (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    occurred_at INTEGER NOT NULL,
    event_type TEXT NOT NULL,
    actor_kind TEXT NOT NULL,
    actor_id TEXT,
    device_id TEXT,
    target_scope TEXT,
    outcome TEXT NOT NULL,
    reason TEXT
  )`,
  `CREATE INDEX IF NOT EXISTS idx_access_audit_device
    ON access_audit(device_id, id)`,
  `CREATE TABLE IF NOT EXISTS remote_access_policy (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    enabled INTEGER NOT NULL DEFAULT 0 CHECK (enabled IN (0, 1)),
    carrier_mode TEXT NOT NULL DEFAULT 'none' CHECK (carrier_mode IN ('none','direct','proxy','relay')),
    public_url TEXT,
    relay_url TEXT,
    relay_consent_at INTEGER,
    relay_consent_host TEXT,
    policy_revision INTEGER NOT NULL DEFAULT 1,
    core_sync_pending INTEGER NOT NULL DEFAULT 0,
    last_synced_policy_revision INTEGER NOT NULL DEFAULT 0,
    updated_at INTEGER NOT NULL
  )`,
];

const DEVICE_ACCESS_COLUMNS: ReadonlyArray<readonly [string, ReadonlyArray<readonly [string, string, boolean, boolean]>]> = [
  ["owner_devices", [
    ["device_id", "TEXT", false, true],
    ["label", "TEXT", true, false],
    ["device_kind", "TEXT", true, false],
    ["auth_kind", "TEXT", true, false],
    ["public_key_spki_b64", "TEXT", true, false],
    ["credential_id", "TEXT", false, false],
    ["key_epoch", "INTEGER", true, false],
    ["role", "TEXT", true, false],
    ["owner_name", "TEXT", false, false],
    ["status", "TEXT", true, false],
    ["grant_revision", "INTEGER", true, false],
    ["resources_json", "TEXT", true, false],
    ["operate_expires_at", "INTEGER", false, false],
    ["core_sync_pending", "INTEGER", true, false],
    ["last_synced_grant_revision", "INTEGER", true, false],
    ["created_at", "INTEGER", true, false],
    ["approved_at", "INTEGER", true, false],
    ["last_seen_at", "INTEGER", false, false],
    ["revoked_at", "INTEGER", false, false],
    ["revoked_reason", "TEXT", false, false],
  ]],
  ["device_enrollments", [
    ["enrollment_id", "TEXT", false, true],
    ["code_hash", "TEXT", true, false],
    ["confirmation_code", "TEXT", true, false],
    ["label", "TEXT", false, false],
    ["device_kind", "TEXT", false, false],
    ["auth_kind", "TEXT", false, false],
    ["public_key_spki_b64", "TEXT", false, false],
    ["credential_id", "TEXT", false, false],
    ["status", "TEXT", true, false],
    ["expires_at", "INTEGER", true, false],
    ["created_at", "INTEGER", true, false],
    ["claimed_at", "INTEGER", false, false],
    ["resolved_at", "INTEGER", false, false],
    ["approved_device_id", "TEXT", false, false],
  ]],
  ["device_grants", [
    ["device_id", "TEXT", true, true],
    ["scope", "TEXT", true, true],
    ["granted_at", "INTEGER", true, false],
    ["updated_at", "INTEGER", true, false],
  ]],
  ["device_challenges", [
    ["challenge_id", "TEXT", false, true],
    ["device_id", "TEXT", true, false],
    ["challenge_b64", "TEXT", true, false],
    ["expires_at", "INTEGER", true, false],
    ["used_at", "INTEGER", false, false],
    ["created_at", "INTEGER", true, false],
  ]],
  ["device_sessions", [
    ["session_id", "TEXT", false, true],
    ["token_hash", "TEXT", true, false],
    ["device_id", "TEXT", true, false],
    ["key_epoch", "INTEGER", true, false],
    ["policy_revision", "INTEGER", true, false],
    ["expires_at", "INTEGER", true, false],
    ["revoked_at", "INTEGER", false, false],
    ["created_at", "INTEGER", true, false],
    ["last_seen_at", "INTEGER", false, false],
    ["last_activity_at", "INTEGER", false, false],
  ]],
  ["access_audit", [
    ["id", "INTEGER", false, true],
    ["occurred_at", "INTEGER", true, false],
    ["event_type", "TEXT", true, false],
    ["actor_kind", "TEXT", true, false],
    ["actor_id", "TEXT", false, false],
    ["device_id", "TEXT", false, false],
    ["target_scope", "TEXT", false, false],
    ["outcome", "TEXT", true, false],
    ["reason", "TEXT", false, false],
  ]],
  ["remote_access_policy", [
    ["id", "INTEGER", false, true],
    ["enabled", "INTEGER", true, false],
    ["carrier_mode", "TEXT", true, false],
    ["public_url", "TEXT", false, false],
    ["relay_url", "TEXT", false, false],
    ["relay_consent_at", "INTEGER", false, false],
    ["relay_consent_host", "TEXT", false, false],
    ["policy_revision", "INTEGER", true, false],
    ["core_sync_pending", "INTEGER", true, false],
    ["last_synced_policy_revision", "INTEGER", true, false],
    ["updated_at", "INTEGER", true, false],
  ]],
];

const ADDITIVE_TABLES = new Set([
  "projection_after_commit_obligations",
  "projection_epoch_watermarks",
  "projection_events_stats",
  "durable_queue_meta",
  "durable_events",
  "durable_events_stats",
  "agent_metadata",
  "mcp_acl",
  "mcp_acl_audit",
  "mcp_access_denials",
  "owner_devices",
  "device_enrollments",
  "device_grants",
  "device_challenges",
  "device_sessions",
  "access_audit",
  "remote_access_policy",
  "remote_tunnel_nodes",
]);

function isAdditiveTable(table: string): boolean {
  return table.startsWith("peer_") || ADDITIVE_TABLES.has(table);
}

const HOOK_AUDIT_SCHEMA: InStatement[] = [
  `CREATE TABLE IF NOT EXISTS hook_pipeline_evaluations (
    evaluation_id TEXT PRIMARY KEY,
    message_id TEXT NOT NULL,
    event TEXT NOT NULL,
    registry_generation TEXT NOT NULL,
    original_message_json TEXT NOT NULL,
    state TEXT NOT NULL,
    started_at INTEGER NOT NULL,
    completed_at INTEGER,
    result_json TEXT
  )`,
  `CREATE UNIQUE INDEX IF NOT EXISTS idx_hook_pipeline_message_event
    ON hook_pipeline_evaluations(message_id, event)`,
  `CREATE TABLE IF NOT EXISTS hook_handler_executions (
    invocation_id TEXT PRIMARY KEY,
    evaluation_id TEXT NOT NULL,
    hook_id TEXT NOT NULL,
    event TEXT NOT NULL,
    artifact_digest TEXT NOT NULL,
    started_at INTEGER NOT NULL,
    completed_at INTEGER NOT NULL,
    outcome TEXT NOT NULL,
    executed_by_json TEXT NOT NULL,
    result_json TEXT
  )`,
  `CREATE INDEX IF NOT EXISTS idx_hook_execution_evaluation
    ON hook_handler_executions(evaluation_id, started_at, invocation_id)`,
  `CREATE TABLE IF NOT EXISTS hook_receipt_completion (
    message_id TEXT PRIMARY KEY,
    invocation_id TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT 'claimed',
    claimed_at INTEGER NOT NULL,
    completed_at INTEGER,
    metadata_patch_json TEXT,
    executed_by_json TEXT,
    merge_acked_at INTEGER,
    last_error TEXT,
    attempts INTEGER NOT NULL DEFAULT 0,
    merge_attempts INTEGER NOT NULL DEFAULT 0
  )`,
];

const MESSAGE_HOOK_PROJECTION_SCHEMA: InStatement[] = [
  "ALTER TABLE bus_messages ADD COLUMN metadata_json TEXT NOT NULL DEFAULT '{}'",
  "ALTER TABLE bus_messages ADD COLUMN mention_json TEXT NOT NULL DEFAULT '[]'",
];

const V2_RECEIPT_UPGRADE_SCHEMA: InStatement[] = [
  "ALTER TABLE hook_receipt_completion ADD COLUMN state TEXT NOT NULL DEFAULT 'claimed'",
  "ALTER TABLE hook_receipt_completion ADD COLUMN completed_at INTEGER",
  "ALTER TABLE hook_receipt_completion ADD COLUMN metadata_patch_json TEXT",
  "ALTER TABLE hook_receipt_completion ADD COLUMN executed_by_json TEXT",
  "ALTER TABLE hook_receipt_completion ADD COLUMN merge_acked_at INTEGER",
  "ALTER TABLE hook_receipt_completion ADD COLUMN last_error TEXT",
  "ALTER TABLE hook_receipt_completion ADD COLUMN attempts INTEGER NOT NULL DEFAULT 0",
  "ALTER TABLE hook_receipt_completion ADD COLUMN merge_attempts INTEGER NOT NULL DEFAULT 0",
];

const RESUMABLE_HOOK_UPGRADE_SCHEMA: InStatement[] = [
  "ALTER TABLE hook_pipeline_evaluations ADD COLUMN result_json TEXT",
  "ALTER TABLE hook_handler_executions ADD COLUMN result_json TEXT",
];

const BEARER_AUTHORITY_UPGRADE_SCHEMA: InStatement[] = [
  "ALTER TABLE rest_bearer_token ADD COLUMN actor_session_id TEXT",
  "ALTER TABLE rest_bearer_token ADD COLUMN actor_agent_id TEXT",
  "ALTER TABLE rest_bearer_token ADD COLUMN actor_runtime_id TEXT",
  "ALTER TABLE rest_bearer_token ADD COLUMN actor_client_key TEXT",
];

const V016_IDENTITY_COLUMNS: InStatement[] = [
  "ALTER TABLE human_user ADD COLUMN human_user_id TEXT",
  "ALTER TABLE human_session ADD COLUMN human_user_id TEXT",
  "ALTER TABLE human_session ADD COLUMN principal_id TEXT",
  "ALTER TABLE gateway_ingress ADD COLUMN caller_principal_id TEXT",
];

const V016_PRINCIPAL_TRANSPORT_SCHEMA: InStatement[] = [
  "CREATE UNIQUE INDEX IF NOT EXISTS idx_human_user_id ON human_user(human_user_id)",
  `CREATE TABLE IF NOT EXISTS principals (
    principal_id TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    access TEXT NOT NULL,
    created_at INTEGER NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS principal_aliases (
    principal_id TEXT NOT NULL REFERENCES principals(principal_id),
    alias TEXT NOT NULL,
    UNIQUE(alias)
  )`,
  `CREATE TABLE IF NOT EXISTS subject_bindings (
    provider TEXT NOT NULL,
    external_user_id TEXT NOT NULL,
    principal_id TEXT NOT NULL REFERENCES principals(principal_id),
    display_name TEXT,
    created_at INTEGER NOT NULL,
    UNIQUE(provider, external_user_id)
  )`,
  `CREATE TABLE IF NOT EXISTS transport_lane_bindings (
    provider TEXT NOT NULL,
    external_chat_id TEXT NOT NULL,
    lane_kind TEXT NOT NULL,
    lane_name TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    UNIQUE(provider, external_chat_id)
  )`,
  `CREATE INDEX IF NOT EXISTS idx_transport_lane
    ON transport_lane_bindings(lane_kind, lane_name, provider, external_chat_id)`,
  `CREATE TABLE IF NOT EXISTS transport_secrets (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL,
    updated_at INTEGER NOT NULL
  )`,
];

const V016_TRANSPORT_HOST_SCHEMA: InStatement[] = [
  `CREATE TABLE IF NOT EXISTS transport_ingress (
    provider TEXT NOT NULL,
    ingress_id TEXT NOT NULL,
    received_at INTEGER NOT NULL,
    PRIMARY KEY(provider, ingress_id)
  )`,
  `CREATE TABLE IF NOT EXISTS transport_outbox (
    obligation_id TEXT PRIMARY KEY,
    message_id TEXT NOT NULL,
    provider TEXT NOT NULL,
    external_chat_id TEXT NOT NULL,
    lane_kind TEXT NOT NULL,
    lane_name TEXT NOT NULL,
    text TEXT NOT NULL,
    state TEXT NOT NULL,
    external_message_id TEXT,
    created_at INTEGER NOT NULL,
    settled_at INTEGER
  )`,
  `CREATE INDEX IF NOT EXISTS idx_transport_outbox_pending
    ON transport_outbox(provider, state, created_at, obligation_id)`,
];

const V1_REQUIRED_INDEXES = [
  "idx_projection_epoch_seq",
  "idx_runtime_agent",
  "idx_bus_messages_thread",
  "idx_bus_messages_recipient",
  "idx_bus_messages_topic",
  "idx_rest_bearer_access",
  "idx_rest_bearer_refresh",
  "idx_rest_bearer_family",
  "idx_logs_seq",
  "idx_rendered_messages_conv",
] as const;
const HOOK_REQUIRED_INDEXES = [
  "idx_hook_pipeline_message_event",
  "idx_hook_execution_evaluation",
] as const;
const V016_REQUIRED_INDEXES = ["idx_human_user_id", "idx_transport_lane"] as const;
const V016_HOST_REQUIRED_INDEXES = ["idx_transport_outbox_pending"] as const;
const REQUIRED_INDEXES = [
  ...V1_REQUIRED_INDEXES,
  ...HOOK_REQUIRED_INDEXES,
  ...V016_REQUIRED_INDEXES,
  ...V016_HOST_REQUIRED_INDEXES,
] as const;
const V016_TABLES = new Set([
  "principals",
  "principal_aliases",
  "subject_bindings",
  "transport_lane_bindings",
  "transport_secrets",
  "transport_ingress",
  "transport_outbox",
]);

/** Bootstrap or validate the single local-only Gateway v0.1.0 schema baseline. */
export async function migrateGatewayStore(db: Client): Promise<void> {
  if (!(await tableExists(db, "gateway_schema_migrations"))) {
    if (!(await userSchemaIsEmpty(db))) {
      throw new Error(
        "unrecognized non-empty Gateway database; refusing to modify it. Back it up and start with a fresh v0.1.0 Gateway store",
      );
    }
    await db.batch(
      [
        `CREATE TABLE gateway_schema_migrations (
          version INTEGER PRIMARY KEY,
          name TEXT NOT NULL,
          applied_at INTEGER NOT NULL
        )`,
        ...INITIAL_SCHEMA,
        ...AGENT_METADATA_SCHEMA,
        ...MCP_ACL_SCHEMA,
        ...PROJECTION_QUARANTINE_SCHEMA,
        ...PROJECTION_AFTER_COMMIT_OBLIGATIONS_SCHEMA,
        ...PROJECTION_EPOCH_WATERMARKS_SCHEMA,
        ...PROJECTION_EVENTS_STATS_SCHEMA,
        ...DURABLE_EVENTS_SCHEMA,
        ...HOOK_AUDIT_SCHEMA,
        ...MESSAGE_HOOK_PROJECTION_SCHEMA,
        ...BEARER_AUTHORITY_UPGRADE_SCHEMA,
        ...V016_IDENTITY_COLUMNS,
        ...V016_PRINCIPAL_TRANSPORT_SCHEMA,
        ...V016_TRANSPORT_HOST_SCHEMA,
        ...MODEL_REPORT_COLUMNS,
        ...SUPERVISION_REPORT_COLUMNS,
        ...PROCESSING_SCHEMA,
        ...HOTCACHE_CURSOR_SCHEMA,
        ...HOOK_VERDICTS_SCHEMA,
        ...PEER_LINK_SCHEMA,
        ...IM_MESSAGING_UPGRADE,
        {
          sql: `INSERT INTO gateway_schema_migrations (version, name, applied_at)
                VALUES (?, ?, ?)`,
          args: [
            CURRENT_GATEWAY_SCHEMA_VERSION,
            CURRENT_GATEWAY_SCHEMA_NAME,
            Date.now(),
          ],
        },
      ],
      "write",
    );
  } else {
    await upgradeOrValidateBaseline(db);
  }

  await ensureProjectionAfterCommitObligationsTable(db);
  await ensureProjectionEpochWatermarksTable(db);
  await ensureProjectionEventsRetentionIndex(db);
  await ensureProjectionEventsStatsTable(db);
  await ensureDurableEventsTables(db);
  await ensureAgentMetadataTable(db);
  await ensurePeerLinkTables(db);
  await ensureMcpAclTables(db);
  await ensureDeviceAccessTables(db);
  await ensureRemoteTunnelNodesTable(db);
  await validateRequiredObjects(db);
  await ensureDeliveryOutcomesLastEventIdColumn(db);
  await ensureHookReceiptMergeAttemptsColumn(db);
  await ensureHumanSessionLocalityColumn(db);
  await ensureCredentialsTable(db);
  await ensureRuntimeDescriptorStartedAtColumn(db);
  await validateModelReportColumns(db);
  await validateProcessingColumns(db);
  await validateHotCacheColumns(db);
  await validateHookVerdictsColumns(db);
  await validateSupervisionReportColumns(db);
  await ensureOutboxAttemptedAtColumn(db);
  await validateImMessagingSchema(db);
}

async function ensureOutboxAttemptedAtColumn(db: Client): Promise<void> {
  if (!(await tableExists(db, "transport_outbox"))) return;
  if (await columnExists(db, "transport_outbox", "attempted_at")) return;
  await db.execute("ALTER TABLE transport_outbox ADD COLUMN attempted_at INTEGER");
}

async function upgradeOrValidateBaseline(db: Client): Promise<void> {
  const rows = await db.execute(
    "SELECT version, name FROM gateway_schema_migrations ORDER BY version",
  );
  if (rows.rows.length !== 1) {
    throw unsupportedSchema("pre-release migration ladder");
  }
  const marker = rows.rows[0]!;
  const version = Number(marker.version);
  const name = String(marker.name);
  if (version === CURRENT_GATEWAY_SCHEMA_VERSION && name === CURRENT_GATEWAY_SCHEMA_NAME) {
    return;
  }
  if (version === GATEWAY_V12_SCHEMA_VERSION && name === GATEWAY_V12_SCHEMA_NAME) {
    return upgradeImMessagingCore(db);
  }
  if (version === GATEWAY_V11_SCHEMA_VERSION && name === GATEWAY_V11_SCHEMA_NAME) {
    return upgradeSupervisionReports(db);
  }
  if (version === GATEWAY_V10_SCHEMA_VERSION && name === GATEWAY_V10_SCHEMA_NAME) {
    return upgradeHookVerdicts(db);
  }
  if (version === GATEWAY_V9_SCHEMA_VERSION && name === GATEWAY_V9_SCHEMA_NAME) {
    return upgradeHotCacheCursors(db);
  }
  if (version === GATEWAY_V8_SCHEMA_VERSION && name === GATEWAY_V8_SCHEMA_NAME) {
    return upgradeProcessing(db);
  }
  if (version === GATEWAY_V7_SCHEMA_VERSION && name === GATEWAY_V7_SCHEMA_NAME) {
    return upgradeModelReports(db);
  }
  if (version === GATEWAY_V6_SCHEMA_VERSION && name === GATEWAY_V6_SCHEMA_NAME) {
    await validateV6Objects(db);
    return upgradeTransportHost(db);
  }
  if (version === GATEWAY_V1_SCHEMA_VERSION && name === GATEWAY_V1_SCHEMA_NAME) {
    await validateV1Objects(db);
    await db.batch(
      [
        ...HOOK_AUDIT_SCHEMA,
        ...MESSAGE_HOOK_PROJECTION_SCHEMA,
        ...BEARER_AUTHORITY_UPGRADE_SCHEMA,
        migrationMarkerUpdate(
          version,
          name,
          GATEWAY_V5_SCHEMA_VERSION,
          GATEWAY_V5_SCHEMA_NAME,
        ),
      ],
      "write",
    );
    return upgradePrincipalIdentity(db);
  }
  if (version === GATEWAY_V2_SCHEMA_VERSION && name === GATEWAY_V2_SCHEMA_NAME) {
    await validateV2Objects(db);
    await db.batch(
      [
        ...MESSAGE_HOOK_PROJECTION_SCHEMA,
        ...V2_RECEIPT_UPGRADE_SCHEMA,
        ...RESUMABLE_HOOK_UPGRADE_SCHEMA,
        ...BEARER_AUTHORITY_UPGRADE_SCHEMA,
        migrationMarkerUpdate(
          version,
          name,
          GATEWAY_V5_SCHEMA_VERSION,
          GATEWAY_V5_SCHEMA_NAME,
        ),
      ],
      "write",
    );
    return upgradePrincipalIdentity(db);
  }
  if (version === GATEWAY_V3_SCHEMA_VERSION && name === GATEWAY_V3_SCHEMA_NAME) {
    await validateV2Objects(db);
    await db.batch(
      [
        ...RESUMABLE_HOOK_UPGRADE_SCHEMA,
        ...BEARER_AUTHORITY_UPGRADE_SCHEMA,
        migrationMarkerUpdate(
          version,
          name,
          GATEWAY_V5_SCHEMA_VERSION,
          GATEWAY_V5_SCHEMA_NAME,
        ),
      ],
      "write",
    );
    return upgradePrincipalIdentity(db);
  }
  if (version === GATEWAY_V4_SCHEMA_VERSION && name === GATEWAY_V4_SCHEMA_NAME) {
    await validateV2Objects(db);
    await db.batch(
      [
        ...BEARER_AUTHORITY_UPGRADE_SCHEMA,
        migrationMarkerUpdate(
          version,
          name,
          GATEWAY_V5_SCHEMA_VERSION,
          GATEWAY_V5_SCHEMA_NAME,
        ),
      ],
      "write",
    );
    return upgradePrincipalIdentity(db);
  }
  if (version === GATEWAY_V5_SCHEMA_VERSION && name === GATEWAY_V5_SCHEMA_NAME) {
    await validateV2Objects(db);
    return upgradePrincipalIdentity(db);
  }
  throw unsupportedSchema(`${name}@${version}`);
}

function migrationMarkerUpdate(
  version: number,
  name: string,
  targetVersion = CURRENT_GATEWAY_SCHEMA_VERSION,
  targetName = CURRENT_GATEWAY_SCHEMA_NAME,
): InStatement {
  return {
    sql: `UPDATE gateway_schema_migrations
          SET version = ?, name = ?, applied_at = ?
          WHERE version = ? AND name = ?`,
    args: [targetVersion, targetName, Date.now(), version, name],
  };
}

async function upgradePrincipalIdentity(db: Client): Promise<void> {
  const statements: InStatement[] = [];
  if (!(await columnExists(db, "human_user", "human_user_id"))) {
    statements.push(V016_IDENTITY_COLUMNS[0]!);
  }
  if (!(await columnExists(db, "human_session", "human_user_id"))) {
    statements.push(V016_IDENTITY_COLUMNS[1]!);
  }
  if (!(await columnExists(db, "human_session", "principal_id"))) {
    statements.push(V016_IDENTITY_COLUMNS[2]!);
  }
  if (!(await columnExists(db, "gateway_ingress", "caller_principal_id"))) {
    statements.push(V016_IDENTITY_COLUMNS[3]!);
  }
  statements.push(
    ...V016_PRINCIPAL_TRANSPORT_SCHEMA,
    `UPDATE human_user
       SET human_user_id = 'hu_' || lower(hex(randomblob(12)))
       WHERE human_user_id IS NULL`,
    `INSERT OR IGNORE INTO principals (principal_id, kind, access, created_at)
       SELECT 'h_' || substr(human_user_id, 4), 'local.human', 'admin', ${Date.now()}
       FROM human_user`,
    `INSERT OR IGNORE INTO principal_aliases (principal_id, alias)
       SELECT 'h_' || substr(human_user_id, 4), 'human:' || human_user_id
       FROM human_user`,
    `UPDATE human_session
       SET human_user_id = (
             SELECT u.human_user_id FROM human_user AS u
             WHERE u.client_key = human_session.client_key
           ),
           principal_id = (
             SELECT 'h_' || substr(u.human_user_id, 4) FROM human_user AS u
             WHERE u.client_key = human_session.client_key
           )`,
    migrationMarkerUpdate(
      GATEWAY_V5_SCHEMA_VERSION,
      GATEWAY_V5_SCHEMA_NAME,
      GATEWAY_V6_SCHEMA_VERSION,
      GATEWAY_V6_SCHEMA_NAME,
    ),
  );
  await db.batch(statements, "write");
  await upgradeTransportHost(db);
}

async function upgradeTransportHost(db: Client): Promise<void> {
  await db.batch([
    ...V016_TRANSPORT_HOST_SCHEMA,
    migrationMarkerUpdate(
      GATEWAY_V6_SCHEMA_VERSION,
      GATEWAY_V6_SCHEMA_NAME,
      GATEWAY_V7_SCHEMA_VERSION,
      GATEWAY_V7_SCHEMA_NAME,
    ),
  ], "write");
  await upgradeModelReports(db);
}

async function upgradeModelReports(db: Client): Promise<void> {
  await validateRequiredObjects(db, true);
  // Keep the existing batch transaction convention, including anonymous-memory compatibility.
  // The temporary CHECK makes post-marker validation part of that SAME transaction: ignored
  // marker writes cannot commit columns under the old version. All existing rows start 0/NULL.
  await db.batch([
    ...MODEL_REPORT_COLUMNS,
    migrationMarkerUpdate(GATEWAY_V7_SCHEMA_VERSION, GATEWAY_V7_SCHEMA_NAME, GATEWAY_V8_SCHEMA_VERSION, GATEWAY_V8_SCHEMA_NAME),
    "CREATE TEMP TABLE model_report_migration_guard (valid INTEGER NOT NULL CHECK(valid = 1))",
    { sql: `INSERT INTO model_report_migration_guard VALUES (
        (SELECT COUNT(*) = 1 FROM gateway_schema_migrations WHERE version = ? AND name = ?)
        AND NOT EXISTS (SELECT 1 FROM runtime_descriptors WHERE model_report_revision != 0 OR model_report_json IS NOT NULL))`,
      args: [GATEWAY_V8_SCHEMA_VERSION, GATEWAY_V8_SCHEMA_NAME] },
    "DROP TABLE model_report_migration_guard",
  ], "write");
  await upgradeProcessing(db);
}

async function upgradeProcessing(db: Client): Promise<void> {
  await validateRequiredObjects(db, true);
  await validateModelReportColumns(db);
  await db.batch([
    ...PROCESSING_SCHEMA,
    migrationMarkerUpdate(
      GATEWAY_V8_SCHEMA_VERSION,
      GATEWAY_V8_SCHEMA_NAME,
      GATEWAY_V9_SCHEMA_VERSION,
      GATEWAY_V9_SCHEMA_NAME,
    ),
    "CREATE TEMP TABLE processing_migration_guard (valid INTEGER NOT NULL CHECK(valid = 1))",
    { sql: `INSERT INTO processing_migration_guard VALUES (
      (SELECT COUNT(*) = 1 FROM gateway_schema_migrations WHERE version = ? AND name = ?))`,
      args: [GATEWAY_V9_SCHEMA_VERSION, GATEWAY_V9_SCHEMA_NAME] },
    "DROP TABLE processing_migration_guard",
  ], "write");
  await upgradeHotCacheCursors(db);
}

async function upgradeHotCacheCursors(db: Client): Promise<void> {
  await validateRequiredObjects(db, false, true);
  await validateModelReportColumns(db);
  await validateProcessingColumns(db);
  await db.batch([
    ...HOTCACHE_CURSOR_SCHEMA,
    migrationMarkerUpdate(
      GATEWAY_V9_SCHEMA_VERSION,
      GATEWAY_V9_SCHEMA_NAME,
      GATEWAY_V10_SCHEMA_VERSION,
      GATEWAY_V10_SCHEMA_NAME,
    ),
    "CREATE TEMP TABLE hotcache_migration_guard (valid INTEGER NOT NULL CHECK(valid = 1))",
    { sql: `INSERT INTO hotcache_migration_guard VALUES (
      (SELECT COUNT(*) = 1 FROM gateway_schema_migrations WHERE version = ? AND name = ?))`,
      args: [GATEWAY_V10_SCHEMA_VERSION, GATEWAY_V10_SCHEMA_NAME] },
    "DROP TABLE hotcache_migration_guard",
  ], "write");
  await upgradeHookVerdicts(db);
}

async function upgradeHookVerdicts(db: Client): Promise<void> {
  await validateRequiredObjects(db, false, false, true);
  await validateModelReportColumns(db);
  await validateProcessingColumns(db);
  await validateHotCacheColumns(db);
  // SQL guards keep schema inspection, DDL and marker advancement in the same
  // batch transaction (including anonymous in-memory clients). IF NOT EXISTS
  // alone must never bless a conflicting pre-existing v11 table or index.
  const expectedColumns = HOOK_VERDICTS_COLUMNS.map(([name, type, notnull, pk]) =>
    `('${name}', '${type}', ${Number(notnull)}, ${Number(pk)})`,
  ).join(", ");
  await db.batch([
    ...HOOK_VERDICTS_SCHEMA,
    "CREATE TEMP TABLE hook_verdicts_schema_guard (valid INTEGER NOT NULL CHECK(valid = 1))",
    `WITH expected(name, type, required, pk) AS (VALUES ${expectedColumns})
      INSERT INTO hook_verdicts_schema_guard SELECT
        NOT EXISTS (
          SELECT 1 FROM expected AS e WHERE NOT EXISTS (
            SELECT 1 FROM pragma_table_info('hook_verdicts') AS actual
            WHERE actual.name = e.name AND actual.type = e.type
              AND actual."notnull" = e.required AND actual.pk = e.pk
          )
        )
        AND (SELECT COUNT(*) FROM pragma_index_list('hook_verdicts')
          WHERE name IN ('idx_hook_verdicts_lane_seq', 'idx_hook_verdicts_hook_created')
            AND partial = 0) = 2
        AND (SELECT group_concat(name, ',') FROM (
          SELECT name FROM pragma_index_info('idx_hook_verdicts_lane_seq') ORDER BY seqno
        )) = 'lane_key,seq,id'
        AND (SELECT group_concat(name, ',') FROM (
          SELECT name FROM pragma_index_info('idx_hook_verdicts_hook_created') ORDER BY seqno
        )) = 'hook_id,created_ms'`,
    "DROP TABLE hook_verdicts_schema_guard",
    migrationMarkerUpdate(
      GATEWAY_V10_SCHEMA_VERSION,
      GATEWAY_V10_SCHEMA_NAME,
      GATEWAY_V11_SCHEMA_VERSION,
      GATEWAY_V11_SCHEMA_NAME,
    ),
    "CREATE TEMP TABLE hook_verdicts_migration_guard (valid INTEGER NOT NULL CHECK(valid = 1))",
    { sql: `INSERT INTO hook_verdicts_migration_guard VALUES (
      (SELECT COUNT(*) = 1 FROM gateway_schema_migrations WHERE version = ? AND name = ?))`,
      args: [GATEWAY_V11_SCHEMA_VERSION, GATEWAY_V11_SCHEMA_NAME] },
    "DROP TABLE hook_verdicts_migration_guard",
  ], "write");
  await upgradeSupervisionReports(db);
}

async function upgradeSupervisionReports(db: Client): Promise<void> {
  // Older supported baselines may receive the additive after-commit table in
  // migrateGatewayStore after the versioned ladder has completed.
  await validateRequiredObjects(db, false, false, true);
  await validateModelReportColumns(db);
  await validateProcessingColumns(db);
  await validateHotCacheColumns(db);
  await validateHookVerdictsColumns(db);
  const columns = (await db.execute("PRAGMA table_info(runtime_descriptors)")).rows;
  const preexisting = columns.some(row => row.name === "supervision_revision" || row.name === "supervision_report_json");
  // Refuse malformed partial collisions before mutation. Compatible pre-existing
  // pairs are checked again inside the marker transaction below.
  if (preexisting) await validateSupervisionReportColumns(db);
  await db.batch([
    ...(preexisting ? [] : SUPERVISION_REPORT_COLUMNS),
    "CREATE TEMP TABLE supervision_schema_guard (valid INTEGER NOT NULL CHECK(valid = 1))",
    `INSERT INTO supervision_schema_guard SELECT
      EXISTS (SELECT 1 FROM pragma_table_info('runtime_descriptors')
        WHERE name = 'supervision_revision' AND type = 'INTEGER' AND "notnull" = 1 AND dflt_value = '0' AND pk = 0)
      AND EXISTS (SELECT 1 FROM pragma_table_info('runtime_descriptors')
        WHERE name = 'supervision_report_json' AND type = 'TEXT' AND "notnull" = 0 AND pk = 0)`,
    "DROP TABLE supervision_schema_guard",
    migrationMarkerUpdate(
      GATEWAY_V11_SCHEMA_VERSION, GATEWAY_V11_SCHEMA_NAME,
      GATEWAY_V12_SCHEMA_VERSION, GATEWAY_V12_SCHEMA_NAME,
    ),
    "CREATE TEMP TABLE supervision_marker_guard (valid INTEGER NOT NULL CHECK(valid = 1))",
    { sql: `INSERT INTO supervision_marker_guard SELECT COUNT(*) = 1
        FROM gateway_schema_migrations WHERE version = ? AND name = ?`,
      args: [GATEWAY_V12_SCHEMA_VERSION, GATEWAY_V12_SCHEMA_NAME] },
    "DROP TABLE supervision_marker_guard",
  ], "write");
  await upgradeImMessagingCore(db);
}

const IM_TABLE_COLUMNS: ReadonlyArray<readonly [string, ReadonlyArray<readonly [string, string, boolean, boolean]>]> = [
  ["im_accounts", [
    ["account_id", "TEXT", false, true],
    ["adapter", "TEXT", true, false],
    ["provider", "TEXT", true, false],
    ["workspace", "TEXT", true, false],
    ["agent_id", "TEXT", true, false],
    ["agent_name", "TEXT", true, false],
    ["mode", "TEXT", true, false],
    ["im_user_id", "TEXT", false, false],
    ["secret_key", "TEXT", true, false],
    ["config_json", "TEXT", true, false],
    ["enabled", "INTEGER", true, false],
    ["enabled_at", "INTEGER", false, false],
    ["state", "TEXT", true, false],
    ["state_reason", "TEXT", false, false],
    ["created_at", "INTEGER", true, false],
    ["updated_at", "INTEGER", true, false],
  ]],
  ["im_rooms", [
    ["provider", "TEXT", true, true],
    ["workspace", "TEXT", true, false],
    ["room_id", "TEXT", true, true],
    ["thread_name", "TEXT", true, false],
    ["direction", "TEXT", true, false],
    ["created_by", "TEXT", true, false],
    ["created_at", "INTEGER", true, false],
  ]],
  ["im_identity_links", [
    ["provider", "TEXT", true, true],
    ["im_user_id", "TEXT", true, true],
    ["principal_id", "TEXT", true, false],
    ["linked_by", "TEXT", true, false],
    ["created_at", "INTEGER", true, false],
  ]],
  ["im_policy", [
    ["rule_id", "TEXT", false, true],
    ["account_id", "TEXT", false, false],
    ["subject", "TEXT", true, false],
    ["resource", "TEXT", true, false],
    ["action", "TEXT", true, false],
    ["effect", "TEXT", true, false],
    ["created_at", "INTEGER", true, false],
  ]],
  ["transport_lane_bindings", [
    ["provider", "TEXT", true, false],
    ["external_chat_id", "TEXT", true, false],
    ["lane_kind", "TEXT", true, false],
    ["lane_name", "TEXT", true, false],
    ["created_at", "INTEGER", true, false],
    ["account_id", "TEXT", true, false],
  ]],
  ["transport_outbox", [
    ["account_id", "TEXT", true, false],
    ["thread_ref", "TEXT", false, false],
    ["attachments_json", "TEXT", false, false],
    ["attempted_at", "INTEGER", false, false],
  ]],
];

const IM_INDEX_COLUMNS: ReadonlyArray<readonly [string, string, string]> = [
  ["im_accounts", "idx_im_accounts_user", "provider,im_user_id"],
  ["im_policy", "idx_im_policy_action_resource", "action,resource"],
  ["transport_lane_bindings", "idx_transport_lane", "lane_kind,lane_name,provider,external_chat_id"],
  ["transport_outbox", "idx_transport_outbox_account_pending", "provider,account_id,state,created_at,obligation_id"],
  ["transport_outbox", "idx_transport_outbox_external", "provider,external_message_id"],
  ["transport_ingress", "idx_transport_ingress_received", "received_at"],
];

const IM_MESSAGING_TABLES_SCHEMA: InStatement[] = [
  `CREATE TABLE IF NOT EXISTS im_accounts (
    account_id TEXT PRIMARY KEY,
    adapter TEXT NOT NULL,
    provider TEXT NOT NULL,
    workspace TEXT NOT NULL DEFAULT '',
    agent_id TEXT NOT NULL,
    agent_name TEXT NOT NULL,
    mode TEXT NOT NULL DEFAULT 'personal' CHECK(mode IN ('personal', 'relay')),
    im_user_id TEXT,
    secret_key TEXT NOT NULL,
    config_json TEXT NOT NULL DEFAULT '{}',
    enabled INTEGER NOT NULL DEFAULT 0 CHECK(enabled IN (0, 1)),
    enabled_at INTEGER,
    state TEXT NOT NULL DEFAULT 'stopped',
    state_reason TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    UNIQUE(provider, workspace, agent_id)
  )`,
  `CREATE INDEX IF NOT EXISTS idx_im_accounts_user ON im_accounts(provider, im_user_id)`,
  `CREATE TABLE IF NOT EXISTS im_rooms (
    provider TEXT NOT NULL,
    workspace TEXT NOT NULL DEFAULT '',
    room_id TEXT NOT NULL,
    thread_name TEXT NOT NULL,
    direction TEXT NOT NULL DEFAULT 'both' CHECK(direction IN ('both', 'in', 'out')),
    created_by TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    PRIMARY KEY(provider, room_id)
  )`,
  `CREATE TABLE IF NOT EXISTS im_identity_links (
    provider TEXT NOT NULL,
    im_user_id TEXT NOT NULL,
    principal_id TEXT NOT NULL REFERENCES principals(principal_id),
    linked_by TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    PRIMARY KEY(provider, im_user_id)
  )`,
  `CREATE TABLE IF NOT EXISTS im_policy (
    rule_id TEXT PRIMARY KEY,
    account_id TEXT,
    subject TEXT NOT NULL,
    resource TEXT NOT NULL,
    action TEXT NOT NULL CHECK(action IN ('deliver', 'send')),
    effect TEXT NOT NULL CHECK(effect IN ('allow', 'deny')),
    created_at INTEGER NOT NULL
  )`,
  `CREATE INDEX IF NOT EXISTS idx_im_policy_action_resource ON im_policy(action, resource)`,
];

const TRANSPORT_LANE_BINDINGS_REBUILD_TABLE = "transport_lane_bindings_v12_rebuild";

const TRANSPORT_LANE_BINDINGS_REBUILD: InStatement[] = [
  "DROP INDEX IF EXISTS idx_transport_lane",
  `ALTER TABLE transport_lane_bindings RENAME TO ${TRANSPORT_LANE_BINDINGS_REBUILD_TABLE}`,
  `CREATE TABLE transport_lane_bindings (
    provider TEXT NOT NULL,
    external_chat_id TEXT NOT NULL,
    lane_kind TEXT NOT NULL,
    lane_name TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    account_id TEXT NOT NULL DEFAULT '',
    UNIQUE(provider, external_chat_id, account_id)
  )`,
  `INSERT INTO transport_lane_bindings
     (provider, external_chat_id, lane_kind, lane_name, created_at, account_id)
   SELECT provider, external_chat_id, lane_kind, lane_name, created_at, ''
   FROM ${TRANSPORT_LANE_BINDINGS_REBUILD_TABLE}`,
  "CREATE TEMP TABLE lane_bindings_rebuild_guard (valid INTEGER NOT NULL CHECK(valid = 1))",
  `INSERT INTO lane_bindings_rebuild_guard SELECT
     (SELECT COUNT(*) FROM transport_lane_bindings)
       = (SELECT COUNT(*) FROM ${TRANSPORT_LANE_BINDINGS_REBUILD_TABLE})
     AND (SELECT group_concat(name, ',') FROM (
       SELECT name FROM pragma_table_info('${TRANSPORT_LANE_BINDINGS_REBUILD_TABLE}') ORDER BY cid
     )) = 'provider,external_chat_id,lane_kind,lane_name,created_at'`,
  "DROP TABLE lane_bindings_rebuild_guard",
  `DROP TABLE ${TRANSPORT_LANE_BINDINGS_REBUILD_TABLE}`,
  `CREATE INDEX IF NOT EXISTS idx_transport_lane
    ON transport_lane_bindings(lane_kind, lane_name, provider, external_chat_id)`,
];

const IM_TRANSPORT_COLUMNS: InStatement[] = [
  "ALTER TABLE transport_outbox ADD COLUMN account_id TEXT NOT NULL DEFAULT ''",
  "ALTER TABLE transport_outbox ADD COLUMN thread_ref TEXT",
  "ALTER TABLE transport_outbox ADD COLUMN attachments_json TEXT",
  "ALTER TABLE transport_outbox ADD COLUMN attempted_at INTEGER",
  `CREATE INDEX IF NOT EXISTS idx_transport_outbox_account_pending
    ON transport_outbox(provider, account_id, state, created_at, obligation_id)`,
  `CREATE INDEX IF NOT EXISTS idx_transport_outbox_external
    ON transport_outbox(provider, external_message_id)`,
  `CREATE INDEX IF NOT EXISTS idx_transport_ingress_received
    ON transport_ingress(received_at)`,
];

const IM_MESSAGING_UPGRADE: InStatement[] = [
  ...IM_MESSAGING_TABLES_SCHEMA,
  ...TRANSPORT_LANE_BINDINGS_REBUILD,
  ...IM_TRANSPORT_COLUMNS,
];

async function upgradeImMessagingCore(db: Client): Promise<void> {
  await validateRequiredObjects(db, false, false, false, true);
  await validateModelReportColumns(db);
  await validateProcessingColumns(db);
  await validateHotCacheColumns(db);
  await validateHookVerdictsColumns(db);
  await validateSupervisionReportColumns(db);
  const laneRebuilt = await columnExists(db, "transport_lane_bindings", "account_id");
  const outboxColumns = IM_TRANSPORT_COLUMNS.filter((statement) => {
    const match = /ADD COLUMN (\w+)/.exec(String(statement));
    return match !== null;
  });
  const missingOutboxColumns: InStatement[] = [];
  for (const statement of outboxColumns) {
    const column = /ADD COLUMN (\w+)/.exec(String(statement))![1]!;
    if (!(await columnExists(db, "transport_outbox", column))) missingOutboxColumns.push(statement);
  }
  const transportIndexes = IM_TRANSPORT_COLUMNS.filter((statement) => !outboxColumns.includes(statement));
  await db.batch([
    ...IM_MESSAGING_TABLES_SCHEMA,
    ...(laneRebuilt ? [] : TRANSPORT_LANE_BINDINGS_REBUILD),
    ...missingOutboxColumns,
    ...transportIndexes,
    "CREATE TEMP TABLE im_messaging_schema_guard (valid INTEGER NOT NULL CHECK(valid = 1))",
    `INSERT INTO im_messaging_schema_guard SELECT ${imMessagingShapeSql()}`,
    "DROP TABLE im_messaging_schema_guard",
    migrationMarkerUpdate(
      GATEWAY_V12_SCHEMA_VERSION, GATEWAY_V12_SCHEMA_NAME,
      CURRENT_GATEWAY_SCHEMA_VERSION, CURRENT_GATEWAY_SCHEMA_NAME,
    ),
    "CREATE TEMP TABLE im_messaging_marker_guard (valid INTEGER NOT NULL CHECK(valid = 1))",
    { sql: `INSERT INTO im_messaging_marker_guard SELECT COUNT(*) = 1
        FROM gateway_schema_migrations WHERE version = ? AND name = ?`,
      args: [CURRENT_GATEWAY_SCHEMA_VERSION, CURRENT_GATEWAY_SCHEMA_NAME] },
    "DROP TABLE im_messaging_marker_guard",
  ], "write");
}

function imMessagingShapeSql(): string {
  const columns = IM_TABLE_COLUMNS.flatMap(([table, cols]) => cols.map(([name, type, notnull, pk]) =>
    `EXISTS (SELECT 1 FROM pragma_table_info('${table}') WHERE name = '${name}' AND type = '${type}'`
    + `${notnull ? ' AND "notnull" = 1' : ""}${pk ? " AND pk > 0" : ""})`));
  const indexes = IM_INDEX_COLUMNS.map(([, index, cols]) =>
    `(SELECT group_concat(name, ',') FROM (SELECT name FROM pragma_index_info('${index}') ORDER BY seqno)) = '${cols}'`);
  const unique = `EXISTS (SELECT 1 FROM pragma_index_list('transport_lane_bindings') AS l
      WHERE l."unique" = 1 AND (SELECT group_concat(name, ',') FROM (
        SELECT name FROM pragma_index_info(l.name) ORDER BY seqno)) = 'provider,external_chat_id,account_id')
    AND NOT EXISTS (SELECT 1 FROM pragma_index_list('transport_lane_bindings') AS l
      WHERE l."unique" = 1 AND (SELECT group_concat(name, ',') FROM (
        SELECT name FROM pragma_index_info(l.name) ORDER BY seqno)) = 'provider,external_chat_id')`;
  return [...columns, ...indexes, unique].join("\n    AND ");
}

async function validateImMessagingSchema(db: Pick<Client, "execute">): Promise<void> {
  for (const [table, cols] of IM_TABLE_COLUMNS) {
    const info = await db.execute(`PRAGMA table_info(${table})`);
    for (const [name, type, notnull, pk] of cols) {
      const found = info.rows.some(row => row.name === name && row.type === type
        && (!notnull || row.notnull === 1) && (!pk || Number(row.pk) > 0));
      if (!found) throw new Error(`invalid IM messaging schema column ${table}.${name}`);
    }
  }
  for (const [, index, cols] of IM_INDEX_COLUMNS) {
    if (!(await objectExists(db, "index", index))) throw new Error(`invalid IM messaging schema index ${index}`);
    const actual = (await db.execute(`PRAGMA index_info(${index})`)).rows.map(row => row.name).join(",");
    if (actual !== cols) throw new Error(`invalid IM messaging schema index ${index}`);
  }
  const shape = await db.execute(`SELECT ${imMessagingShapeSql()} AS ok`);
  if (Number(shape.rows[0]?.ok) !== 1) {
    throw new Error("invalid IM messaging schema: transport_lane_bindings must be UNIQUE(provider, external_chat_id, account_id)");
  }
}

export interface GatewayV12DowngradeResult {
  droppedLaneBindings: number;
  recreatedTransportSecrets: boolean;
}

export async function downgradeGatewayStoreToV12(db: Client): Promise<GatewayV12DowngradeResult> {
  const marker = await db.execute("SELECT version, name FROM gateway_schema_migrations");
  if (marker.rows.length !== 1 || Number(marker.rows[0]?.version) !== CURRENT_GATEWAY_SCHEMA_VERSION
    || String(marker.rows[0]?.name) !== CURRENT_GATEWAY_SCHEMA_NAME) {
    throw new Error("downgrade to v12 requires a v13 im_messaging_core_v1 Gateway store");
  }
  await validateImMessagingSchema(db);
  const pendingAccountRows = Number((await db.execute(
    "SELECT COUNT(*) AS n FROM transport_outbox WHERE account_id != '' AND settled_at IS NULL",
  )).rows[0]?.n ?? 0);
  if (pendingAccountRows > 0) {
    throw new Error(`downgrade to v12 refused: ${pendingAccountRows} unsettled account-routed transport_outbox `
      + "row(s) would be drained across accounts by the v12 Gateway; let them settle or cancel them first");
  }
  const collisions = await db.execute(`SELECT COUNT(*) AS n FROM transport_lane_bindings AS b
    WHERE b.rowid != (SELECT k.rowid FROM transport_lane_bindings AS k
      WHERE k.provider = b.provider AND k.external_chat_id = b.external_chat_id
      ORDER BY k.account_id != '', k.created_at, k.rowid LIMIT 1)`);
  const droppedLaneBindings = Number(collisions.rows[0]?.n ?? 0);
  const recreatedTransportSecrets = !(await objectExists(db, "table", "transport_secrets"));
  const v12LaneTable = V016_PRINCIPAL_TRANSPORT_SCHEMA.find(
    statement => typeof statement === "string" && statement.includes("CREATE TABLE IF NOT EXISTS transport_lane_bindings"),
  )!;
  const v12LaneIndex = V016_PRINCIPAL_TRANSPORT_SCHEMA.find(
    statement => typeof statement === "string" && statement.includes("INDEX IF NOT EXISTS idx_transport_lane"),
  )!;
  const v12SecretsTable = V016_PRINCIPAL_TRANSPORT_SCHEMA.find(
    statement => typeof statement === "string" && statement.includes("CREATE TABLE IF NOT EXISTS transport_secrets"),
  )!;
  await db.batch([
    "CREATE TEMP TABLE outbox_downgrade_guard (valid INTEGER NOT NULL CHECK(valid = 1))",
    `INSERT INTO outbox_downgrade_guard SELECT COUNT(*) = 0
       FROM transport_outbox WHERE account_id != '' AND settled_at IS NULL`,
    "DROP TABLE outbox_downgrade_guard",
    "DROP INDEX IF EXISTS idx_transport_lane",
    `ALTER TABLE transport_lane_bindings RENAME TO transport_lane_bindings_v13_downgrade`,
    v12LaneTable,
    `INSERT INTO transport_lane_bindings (provider, external_chat_id, lane_kind, lane_name, created_at)
     SELECT b.provider, b.external_chat_id, b.lane_kind, b.lane_name, b.created_at
     FROM transport_lane_bindings_v13_downgrade AS b
     WHERE b.rowid = (SELECT k.rowid FROM transport_lane_bindings_v13_downgrade AS k
       WHERE k.provider = b.provider AND k.external_chat_id = b.external_chat_id
       ORDER BY k.account_id != '', k.created_at, k.rowid LIMIT 1)`,
    "CREATE TEMP TABLE lane_bindings_downgrade_guard (valid INTEGER NOT NULL CHECK(valid = 1))",
    { sql: `INSERT INTO lane_bindings_downgrade_guard SELECT
        (SELECT COUNT(*) FROM transport_lane_bindings) + ?
          = (SELECT COUNT(*) FROM transport_lane_bindings_v13_downgrade)`,
      args: [droppedLaneBindings] },
    "DROP TABLE lane_bindings_downgrade_guard",
    "DROP TABLE transport_lane_bindings_v13_downgrade",
    v12LaneIndex,
    "DROP INDEX IF EXISTS idx_transport_outbox_account_pending",
    "DROP INDEX IF EXISTS idx_transport_outbox_external",
    "DROP INDEX IF EXISTS idx_transport_ingress_received",
    "ALTER TABLE transport_outbox DROP COLUMN attempted_at",
    "ALTER TABLE transport_outbox DROP COLUMN attachments_json",
    "ALTER TABLE transport_outbox DROP COLUMN thread_ref",
    "ALTER TABLE transport_outbox DROP COLUMN account_id",
    v12SecretsTable,
    migrationMarkerUpdate(
      CURRENT_GATEWAY_SCHEMA_VERSION, CURRENT_GATEWAY_SCHEMA_NAME,
      GATEWAY_V12_SCHEMA_VERSION, GATEWAY_V12_SCHEMA_NAME,
    ),
    "CREATE TEMP TABLE im_downgrade_marker_guard (valid INTEGER NOT NULL CHECK(valid = 1))",
    { sql: `INSERT INTO im_downgrade_marker_guard SELECT COUNT(*) = 1
        FROM gateway_schema_migrations WHERE version = ? AND name = ?`,
      args: [GATEWAY_V12_SCHEMA_VERSION, GATEWAY_V12_SCHEMA_NAME] },
    "DROP TABLE im_downgrade_marker_guard",
  ], "write");
  return { droppedLaneBindings, recreatedTransportSecrets };
}

async function validateSupervisionReportColumns(db: Pick<Client, "execute">): Promise<void> {
  const columns = (await db.execute("PRAGMA table_info(runtime_descriptors)")).rows;
  if (!columns.some(row => row.name === "supervision_revision" && row.type === "INTEGER"
    && row.notnull === 1 && row.dflt_value === "0" && row.pk === 0)) {
    throw new Error("invalid runtime supervision schema column supervision_revision");
  }
  if (!columns.some(row => row.name === "supervision_report_json" && row.type === "TEXT"
    && row.notnull === 0 && row.pk === 0)) {
    throw new Error("invalid runtime supervision schema column supervision_report_json");
  }
  const rows = await db.execute("SELECT supervision_revision, supervision_report_json FROM runtime_descriptors");
  for (const row of rows.rows) readStoredSupervisionReport(row.supervision_revision, row.supervision_report_json);
}

async function validateHookVerdictsColumns(db: Pick<Client, "execute">): Promise<void> {
  for (const [index, expectedCols] of [
    ["idx_hook_verdicts_lane_seq", "lane_key,seq,id"],
    ["idx_hook_verdicts_hook_created", "hook_id,created_ms"],
  ] as const) {
    if (!(await objectExists(db, "index", index))) {
      throw new Error(`invalid hook_verdicts schema index ${index}`);
    }
    const cols = (await db.execute(`PRAGMA index_info(${index})`)).rows.map(row => row.name);
    if (cols.join(",") !== expectedCols) {
      throw new Error(`invalid hook_verdicts schema index ${index}`);
    }
  }
  const info = await db.execute("PRAGMA table_info(hook_verdicts)");
  for (const [name, type, notnull, pk] of HOOK_VERDICTS_COLUMNS) {
    const found = info.rows.some(row =>
      row.name === name
      && row.type === type
      && row.notnull === Number(notnull)
      && row.pk === Number(pk),
    );
    if (!found) throw new Error(`invalid hook_verdicts schema column hook_verdicts.${name}`);
  }
}

async function validateHotCacheColumns(db: Pick<Client, "execute">): Promise<void> {
  if (!(await objectExists(db, "index", "idx_hotcache_gaps_consumer"))) {
    throw new Error("invalid hotcache schema index idx_hotcache_gaps_consumer");
  }
  const indexCols = (await db.execute("PRAGMA index_info(idx_hotcache_gaps_consumer)")).rows.map(row => row.name);
  if (indexCols.join(",") !== "consumer_id,id") {
    throw new Error("invalid hotcache schema index idx_hotcache_gaps_consumer");
  }
  const cursorInfo = await db.execute("PRAGMA table_info(hotcache_cursors)");
  for (const [name, type, pk] of [
    ["consumer_id", "TEXT", true],
    ["epoch", "TEXT", false],
    ["chunk_id", "TEXT", false],
    ["last_seq", "INTEGER", false],
    ["updated_ms", "INTEGER", false],
  ] as const) {
    const found = cursorInfo.rows.some(row =>
      row.name === name && row.type === type && (pk ? row.pk === 1 : row.notnull === 1),
    );
    if (!found) throw new Error(`invalid hotcache schema column hotcache_cursors.${name}`);
  }
  const gapInfo = await db.execute("PRAGMA table_info(hotcache_gaps)");
  for (const [name, type, pk] of [
    ["id", "INTEGER", true],
    ["consumer_id", "TEXT", false],
    ["from_seq", "INTEGER", false],
    ["to_seq", "INTEGER", false],
    ["missed_count", "INTEGER", false],
    ["from_ms", "INTEGER", false],
    ["to_ms", "INTEGER", false],
    ["reason", "TEXT", false],
  ] as const) {
    const found = gapInfo.rows.some(row =>
      row.name === name && row.type === type && (pk ? row.pk === 1 : row.notnull === 1),
    );
    if (!found) throw new Error(`invalid hotcache schema column hotcache_gaps.${name}`);
  }
}

async function validateModelReportColumns(db: Pick<Client, "execute">): Promise<void> {
  const info = await db.execute("PRAGMA table_info(runtime_descriptors)");
  for (const [name, type] of [["model_report_revision", "INTEGER"], ["model_report_json", "TEXT"]]) {
    if (!info.rows.some((row) => row.name === name && row.type === type)) {
      throw new Error(`invalid runtime model schema column ${name}`);
    }
  }
  const rows = await db.execute("SELECT model_report_revision, model_report_json FROM runtime_descriptors");
  for (const row of rows.rows) readStoredModelReport(row.model_report_revision, row.model_report_json);
}

async function validateProcessingColumns(db: Pick<Client, "execute">): Promise<void> {
  for (const [table, identity, index] of [["processing_jobs", "invocation_id", "idx_processing_jobs_lane"],
    ["processing_handoffs", "handoff_id", "idx_processing_handoffs_lane"]]) {
    if (!(await objectExists(db, "index", index!))) throw new Error(`invalid processing schema index ${index}`);
    const info = await db.execute(`PRAGMA table_info(${table})`);
    for (const [name, type] of [["sequence", "INTEGER"], [identity, "TEXT"], ["lane", "TEXT"], ["record_json", "TEXT"], ["record_digest", "TEXT"], ["byte_count", "INTEGER"]]) {
      if (!info.rows.some(row => row.name === name && row.type === type
        && (name === "sequence" ? row.pk === 1 : row.notnull === 1))) throw new Error(`invalid processing schema column ${table}.${name}`);
    }
    const columns = (await db.execute(`PRAGMA index_info(${index})`)).rows.map(row => row.name);
    if (columns.join(",") !== "lane,sequence") throw new Error(`invalid processing schema index ${index}`);
    const indexes = await db.execute(`PRAGMA index_list(${table})`); let unique = false;
    for (const row of indexes.rows) {
      if (row.unique !== 1 || typeof row.name !== "string") continue;
      const escaped = row.name.replaceAll('"', '""');
      const fields = (await db.execute(`PRAGMA index_info("${escaped}")`)).rows;
      if (fields.length === 1 && fields[0]?.name === identity) unique = true;
    }
    if (!unique) throw new Error(`invalid processing schema identity ${table}.${identity}`);
  }
}

/**
 * Idempotent additive index enabling O(log N) `MIN(occurred_at)` probes and
 * cursor-ordered bounded retention pruning on `projection_events`.
 */
export async function ensureProjectionEventsRetentionIndex(
  db: Pick<Client, "execute">,
): Promise<void> {
  await db.execute(
    `CREATE INDEX IF NOT EXISTS idx_projection_events_occurred_at
     ON projection_events(occurred_at, daemon_epoch, seq)`,
  );
}

async function ensureProjectionAfterCommitObligationsTable(db: Client): Promise<void> {
  for (const statement of PROJECTION_AFTER_COMMIT_OBLIGATIONS_SCHEMA) {
    await db.execute(statement);
  }
  const index = "idx_projection_after_commit_obligations_state";
  if (!(await objectExists(db, "index", index))) {
    throw new Error(`invalid projection after-commit schema index ${index}`);
  }
  const indexColumns = (await db.execute(`PRAGMA index_info(${index})`)).rows.map((row) => row.name);
  if (indexColumns.join(",") !== "state,created_at,seq,event_id") {
    throw new Error(`invalid projection after-commit schema index ${index}`);
  }
  const info = await db.execute("PRAGMA table_info(projection_after_commit_obligations)");
  const expected: ReadonlyArray<readonly [string, string, boolean, boolean]> = [
    ["event_id", "TEXT", false, true],
    ["daemon_epoch", "TEXT", true, false],
    ["seq", "INTEGER", true, false],
    ["kind", "TEXT", true, false],
    ["message_id", "TEXT", false, false],
    ["event_json", "TEXT", true, false],
    ["state", "TEXT", true, false],
    ["attempts", "INTEGER", true, false],
    ["last_error", "TEXT", false, false],
    ["created_at", "INTEGER", true, false],
    ["updated_at", "INTEGER", true, false],
  ];
  for (const [name, type, notnull, pk] of expected) {
    const found = info.rows.some(
      (row) =>
        row.name === name
        && row.type === type
        && (!notnull || row.notnull === 1)
        && (!pk || row.pk === 1),
    );
    if (!found) {
      throw new Error(
        `invalid projection after-commit schema column projection_after_commit_obligations.${name}`,
      );
    }
  }
}

async function ensureProjectionEpochWatermarksTable(db: Client): Promise<void> {
  for (const statement of PROJECTION_EPOCH_WATERMARKS_SCHEMA) {
    await db.execute(statement);
  }
  const info = await db.execute("PRAGMA table_info(projection_epoch_watermarks)");
  const expected: ReadonlyArray<readonly [string, string, boolean, boolean]> = [
    ["source", "TEXT", true, true],
    ["daemon_epoch", "TEXT", true, true],
    ["max_seq", "INTEGER", true, false],
    ["retired_at", "INTEGER", false, false],
    ["updated_at", "INTEGER", true, false],
  ];
  for (const [name, type, notnull, pk] of expected) {
    const found = info.rows.some(
      (row) =>
        row.name === name
        && row.type === type
        && (!notnull || row.notnull === 1)
        && (!pk || Number(row.pk) > 0),
    );
    if (!found) {
      throw new Error(
        `invalid projection epoch watermarks schema column projection_epoch_watermarks.${name}`,
      );
    }
  }
  // Seed legacy stores that already hold cursor / prior-epoch projection state before
  // `projection_epoch_watermarks` existed. Guarded on an empty watermarks table and uses a
  // recursive index skip-scan over `UNIQUE(daemon_epoch, seq)` (O(distinct_epochs * log N))
  // so multi-gigabyte legacy databases never perform a full-table scan at startup.
  const existingWatermarks = await db.execute(
    "SELECT 1 FROM projection_epoch_watermarks LIMIT 1",
  );
  if (existingWatermarks.rows.length === 0) {
    await db.execute(
      `WITH RECURSIVE epochs(e) AS (
         SELECT MIN(daemon_epoch) FROM projection_events
         UNION ALL
         SELECT (SELECT MIN(daemon_epoch) FROM projection_events WHERE daemon_epoch > e)
         FROM epochs WHERE e IS NOT NULL
       )
       INSERT OR IGNORE INTO projection_epoch_watermarks
         (source, daemon_epoch, max_seq, retired_at, updated_at)
       SELECT 'daemon', epochs.e,
              COALESCE((SELECT MAX(seq) FROM projection_events WHERE daemon_epoch = epochs.e), 0),
              pc.updated_at, pc.updated_at
       FROM epochs
       INNER JOIN projection_cursors AS pc ON pc.source = 'daemon'
       WHERE epochs.e IS NOT NULL AND epochs.e != pc.daemon_epoch`,
    );
    await db.execute(
      `INSERT OR IGNORE INTO projection_epoch_watermarks
         (source, daemon_epoch, max_seq, retired_at, updated_at)
       SELECT source, daemon_epoch, through_seq, NULL, updated_at
       FROM projection_cursors`,
    );
  }
}

async function ensureProjectionEventsStatsTable(db: Client): Promise<void> {
  for (const statement of PROJECTION_EVENTS_STATS_SCHEMA) {
    await db.execute(statement);
  }
  const info = await db.execute("PRAGMA table_info(projection_events_stats)");
  const expected: ReadonlyArray<readonly [string, string, boolean, boolean]> = [
    ["id", "INTEGER", false, true],
    ["row_count", "INTEGER", true, false],
  ];
  for (const [name, type, notnull, pk] of expected) {
    const found = info.rows.some(
      (row) =>
        row.name === name
        && row.type === type
        && (!notnull || row.notnull === 1)
        && (!pk || row.pk === 1),
    );
    if (!found) {
      throw new Error(
        `invalid projection events stats schema column projection_events_stats.${name}`,
      );
    }
  }
  const [statsRow, insertTriggerExists, deleteTriggerExists] = await Promise.all([
    db.execute("SELECT 1 FROM projection_events_stats WHERE id = 1 LIMIT 1"),
    objectExists(db, "trigger", "trg_projection_events_stats_insert"),
    objectExists(db, "trigger", "trg_projection_events_stats_delete"),
  ]);
  if (statsRow.rows.length > 0 && insertTriggerExists && deleteTriggerExists) {
    return;
  }
  // Atomically seed row_count from projection_events and activate both triggers in one
  // serialized write transaction so concurrent inserts/deletes cannot skew the count.
  await db.batch(
    [
      `INSERT OR REPLACE INTO projection_events_stats (id, row_count)
       SELECT 1, COUNT(*) FROM projection_events`,
      ...PROJECTION_EVENTS_STATS_TRIGGERS,
    ],
    "write",
  );
}

async function ensureDurableEventsTables(db: Client): Promise<void> {
  for (const statement of DURABLE_EVENTS_SCHEMA) {
    await db.execute(statement);
  }
  const expectedMeta: ReadonlyArray<readonly [string, string, boolean, boolean]> = [
    ["id", "INTEGER", false, true],
    ["durable_epoch", "TEXT", true, false],
    ["durable_floor_seq", "INTEGER", true, false],
    ["created_at", "INTEGER", true, false],
    ["updated_at", "INTEGER", true, false],
  ];
  const metaInfo = await db.execute("PRAGMA table_info(durable_queue_meta)");
  for (const [name, type, notnull, pk] of expectedMeta) {
    const found = metaInfo.rows.some(
      (row) =>
        row.name === name
        && row.type === type
        && (!notnull || row.notnull === 1)
        && (!pk || row.pk === 1),
    );
    if (!found) {
      throw new Error(`invalid durable queue meta schema column durable_queue_meta.${name}`);
    }
  }
  const expectedEvents: ReadonlyArray<readonly [string, string, boolean, boolean]> = [
    ["seq", "INTEGER", false, true],
    ["event_id", "TEXT", true, false],
    ["daemon_epoch", "TEXT", true, false],
    ["daemon_seq", "INTEGER", true, false],
    ["topic", "TEXT", true, false],
    ["kind", "TEXT", true, false],
    ["occurred_at", "INTEGER", true, false],
    ["payload_json", "TEXT", true, false],
    ["payload_bytes", "INTEGER", true, false],
  ];
  const eventsInfo = await db.execute("PRAGMA table_info(durable_events)");
  for (const [name, type, notnull, pk] of expectedEvents) {
    const found = eventsInfo.rows.some(
      (row) =>
        row.name === name
        && row.type === type
        && (!notnull || row.notnull === 1)
        && (!pk || row.pk === 1),
    );
    if (!found) {
      throw new Error(`invalid durable events schema column durable_events.${name}`);
    }
  }
  const expectedStats: ReadonlyArray<readonly [string, string, boolean, boolean]> = [
    ["id", "INTEGER", false, true],
    ["row_count", "INTEGER", true, false],
    ["payload_bytes", "INTEGER", true, false],
  ];
  const statsInfo = await db.execute("PRAGMA table_info(durable_events_stats)");
  for (const [name, type, notnull, pk] of expectedStats) {
    const found = statsInfo.rows.some(
      (row) =>
        row.name === name
        && row.type === type
        && (!notnull || row.notnull === 1)
        && (!pk || row.pk === 1),
    );
    if (!found) {
      throw new Error(`invalid durable events stats schema column durable_events_stats.${name}`);
    }
  }
  const [metaRow, statsRow, insertTriggerExists, deleteTriggerExists] = await Promise.all([
    db.execute("SELECT 1 FROM durable_queue_meta WHERE id = 1 LIMIT 1"),
    db.execute("SELECT 1 FROM durable_events_stats WHERE id = 1 LIMIT 1"),
    objectExists(db, "trigger", "trg_durable_events_stats_insert"),
    objectExists(db, "trigger", "trg_durable_events_stats_delete"),
  ]);
  const now = Date.now();
  const statements: InStatement[] = [];
  if (metaRow.rows.length === 0) {
    statements.push({
      sql: `INSERT OR IGNORE INTO durable_queue_meta
            (id, durable_epoch, durable_floor_seq, created_at, updated_at)
            VALUES (1, ?, 0, ?, ?)`,
      args: [randomUUID(), now, now],
    });
  }
  if (statsRow.rows.length === 0 || !insertTriggerExists || !deleteTriggerExists) {
    statements.push(
      `INSERT OR REPLACE INTO durable_events_stats (id, row_count, payload_bytes)
       SELECT 1, COUNT(*), COALESCE(SUM(payload_bytes), 0) FROM durable_events`,
      ...DURABLE_EVENTS_STATS_TRIGGERS,
    );
  }
  if (statements.length > 0) {
    await db.batch(statements, "write");
  }
}

async function ensureDeliveryOutcomesLastEventIdColumn(db: Client): Promise<void> {
  if (!(await columnExists(db, "delivery_outcomes", "last_event_id"))) {
    await db.execute("ALTER TABLE delivery_outcomes ADD COLUMN last_event_id TEXT");
  }
  const info = await db.execute("PRAGMA table_info(delivery_outcomes)");
  const column = info.rows.find(
    (row) => row.name === "last_event_id" && row.type === "TEXT" && row.notnull === 0,
  );
  if (!column) {
    throw new Error("invalid delivery outcomes schema column delivery_outcomes.last_event_id");
  }
}

async function ensureAgentMetadataTable(db: Client): Promise<void> {
  for (const statement of AGENT_METADATA_SCHEMA) {
    await db.execute(statement);
  }
  const info = await db.execute("PRAGMA table_info(agent_metadata)");
  const expected: ReadonlyArray<readonly [string, string, boolean, boolean]> = [
    ["agent_id", "TEXT", false, true],
    ["metadata_json", "TEXT", true, false],
    ["revision", "INTEGER", true, false],
    ["updated_at", "INTEGER", true, false],
  ];
  for (const [name, type, notnull, pk] of expected) {
    const found = info.rows.some(
      (row) =>
        row.name === name
        && row.type === type
        && (!notnull || row.notnull === 1)
        && (!pk || row.pk === 1),
    );
    if (!found) {
      throw new Error(`invalid agent_metadata schema column agent_metadata.${name}`);
    }
  }
}

async function ensurePeerLinkTables(db: Client): Promise<void> {
  for (const statement of PEER_LINK_SCHEMA) {
    await db.execute(statement);
  }
  const additiveColumns: ReadonlyArray<readonly [string, string, string]> = [
    ["peer_links", "mode", "TEXT NOT NULL DEFAULT 'talk'"],
    ["peer_links", "approval_state", "TEXT NOT NULL DEFAULT 'approved'"],
    ["peer_links", "owner_name", "TEXT"],
    ["peer_links", "fingerprint", "TEXT"],
    ["peer_links", "generation", "INTEGER NOT NULL DEFAULT 1"],
    ["peer_links", "protocol_version", "INTEGER DEFAULT 1"],
    ["peer_links", "visibility_json", `TEXT DEFAULT '{"mode":"all","agentIds":[]}'`],
    ["peer_links", "roster_synced", "INTEGER NOT NULL DEFAULT 0"],
    ["peer_links", "roster_revision", "INTEGER NOT NULL DEFAULT 0"],
    ["peer_links", "remote_node_id", "TEXT"],
    ["peer_links", "remote_nexus_version", "TEXT"],
    ["peer_links", "wire_node_name", "TEXT"],
    ["peer_links", "link_id", "TEXT"],
    ["peer_remote_agents", "model_report_revision", "INTEGER"],
    ["peer_shared_threads", "thread_id", "TEXT"],
    ["peer_shared_threads", "remote_thread_id", "TEXT"],
    ["peer_shared_threads", "unshared_at", "INTEGER"],
    ["peer_grants", "thread_id", "TEXT"],
    ["peer_invites", "owner_name", "TEXT"],
    ["peer_invites", "protocol_version", "INTEGER DEFAULT 1"],
    ["peer_invites", "visibility_json", `TEXT DEFAULT '{"mode":"all","agentIds":[]}'`],
    ["peer_dm_deliveries", "peer_link_id", "TEXT"],
    ["peer_dm_deliveries", "peer_node_id", "TEXT"],
    ["peer_dm_deliveries", "peer_link_generation", "INTEGER"],
    ["peer_dm_deliveries", "sender_agent_id", "TEXT"],
    ["peer_dm_deliveries", "sender_name", "TEXT"],
    ["peer_dm_deliveries", "sender_kind", "TEXT"],
    ["peer_dm_deliveries", "sender_locality", "TEXT"],
    ["peer_dm_deliveries", "sender_access", "TEXT"],
    ["peer_relay_state", "relay_url", "TEXT"],
    ["peer_relay_state", "relay_source", "TEXT"],
  ];
  for (const [table, column, ddl] of additiveColumns) {
    if (!(await columnExists(db, table, column))) {
      await db.execute(`ALTER TABLE ${table} ADD COLUMN ${column} ${ddl}`);
    }
  }
  const requiredTables: ReadonlyArray<readonly [string, ReadonlyArray<string>]> = [
    [
      "peer_links",
      [
        "node_name",
        "link_id",
        "direction",
        "mode",
        "approval_state",
        "owner_name",
        "fingerprint",
        "generation",
        "protocol_version",
        "visibility_json",
        "token_hash",
        "status",
        "roster_synced",
        "roster_revision",
        "remote_node_id",
        "remote_nexus_version",
        "wire_node_name",
        "created_at",
        "updated_at",
      ],
    ],
    ["peer_retired_labels", ["label", "link_id", "remote_node_id", "retired_at"]],
    [
      "peer_remote_agents",
      [
        "node_name",
        "agent_id",
        "remote_name",
        "harness",
        "mode",
        "presence",
        "active",
        "model_report_revision",
        "started_at",
        "updated_at",
      ],
    ],
    ["peer_shared_threads", ["thread_name", "node_name", "thread_id", "remote_thread_id", "unshared_at", "created_at"]],
    [
      "peer_thread_deliveries",
      [
        "peer_node",
        "message_id",
        "thread_name",
        "origin_thread_id",
        "remote_thread_id",
        "remote_message_id",
        "created_at",
      ],
    ],
    [
      "peer_dm_deliveries",
      [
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
    ],
    [
      "peer_dm_outbox",
      [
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
    ],
    ["peer_grants", ["node_name", "subject_kind", "subject_id", "thread_id", "capabilities_json", "created_at"]],
    ["peer_invites", ["invite_id", "node_name", "mode", "token_hash", "expires_at", "created_at", "protocol_version", "visibility_json"]],
    ["peer_relay_members", ["member_id", "label", "token_hash", "created_at", "revoked_at"]],
    ["peer_relay_state", ["id", "slot_id", "relay_url", "relay_source", "created_at"]],
    [
      "peer_relay_nodes",
      [
        "node_id",
        "public_key_fingerprint",
        "public_key_spki_b64",
        "key_epoch",
        "revoked_at",
        "first_seen_at",
        "last_seen_at",
      ],
    ],
  ];
  for (const [table, columns] of requiredTables) {
    const info = await db.execute(`PRAGMA table_info(${table})`);
    for (const column of columns) {
      if (!info.rows.some((row) => row.name === column)) {
        throw new Error(`invalid ${table} schema column ${table}.${column}`);
      }
    }
  }
  if (!(await objectExists(db, "index", "idx_peer_remote_agents_agent_id"))) {
    throw new Error("invalid peer_remote_agents schema index idx_peer_remote_agents_agent_id");
  }
  await db.execute(
    `UPDATE peer_links
     SET remote_node_id = NULL
     WHERE remote_node_id IS NOT NULL
       AND (
         length(remote_node_id) <> 36
         OR lower(remote_node_id) NOT GLOB '[0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f]-[0-9a-f][0-9a-f][0-9a-f][0-9a-f]-[0-9a-f][0-9a-f][0-9a-f][0-9a-f]-[0-9a-f][0-9a-f][0-9a-f][0-9a-f]-[0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f]'
       )`,
  );
  await db.execute(
    `UPDATE peer_links
     SET link_id = node_name
     WHERE link_id IS NULL OR trim(link_id) = ''`,
  );
  await db.execute(
    `CREATE UNIQUE INDEX IF NOT EXISTS idx_peer_links_link_id
     ON peer_links(link_id)`,
  );
  if (!(await objectExists(db, "index", "idx_peer_links_link_id"))) {
    throw new Error("invalid peer_links schema index idx_peer_links_link_id");
  }
  await db.execute(
    `CREATE UNIQUE INDEX IF NOT EXISTS idx_peer_links_remote_node_id
     ON peer_links(remote_node_id)
     WHERE remote_node_id IS NOT NULL`,
  );
  if (!(await objectExists(db, "index", "idx_peer_links_remote_node_id"))) {
    throw new Error("invalid peer_links schema index idx_peer_links_remote_node_id");
  }
}

async function ensureMcpAclTables(db: Client): Promise<void> {
  for (const statement of MCP_ACL_SCHEMA) {
    await db.execute(statement);
  }
  for (const [table, expected] of MCP_ACL_COLUMNS) {
    const info = await db.execute(`PRAGMA table_info(${table})`);
    for (const [name, type, notnull, pk] of expected) {
      const found = info.rows.some(
        (row) =>
          row.name === name
          && row.type === type
          && (!notnull || row.notnull === 1)
          && (!pk || row.pk === 1),
      );
      if (!found) throw new Error(`invalid MCP ACL schema column ${table}.${name}`);
    }
  }
  const indexColumns = (await db.execute("PRAGMA index_info(idx_mcp_access_denials_subject)")).rows.map((row) => row.name);
  if (indexColumns.join(",") !== "subject,id") {
    throw new Error("invalid MCP ACL schema index idx_mcp_access_denials_subject");
  }
}

async function ensureDeviceAccessTables(db: Client): Promise<void> {
  for (const statement of DEVICE_ACCESS_SCHEMA) {
    await db.execute(statement);
  }
  if (!(await columnExists(db, "owner_devices", "grant_revision"))) {
    await db.execute(
      "ALTER TABLE owner_devices ADD COLUMN grant_revision INTEGER NOT NULL DEFAULT 1",
    );
  }
  if (!(await columnExists(db, "owner_devices", "resources_json"))) {
    await db.execute(
      "ALTER TABLE owner_devices ADD COLUMN resources_json TEXT NOT NULL DEFAULT '{}'",
    );
  }
  if (!(await columnExists(db, "owner_devices", "operate_expires_at"))) {
    await db.execute(
      "ALTER TABLE owner_devices ADD COLUMN operate_expires_at INTEGER",
    );
  }
  if (!(await columnExists(db, "owner_devices", "core_sync_pending"))) {
    await db.execute(
      "ALTER TABLE owner_devices ADD COLUMN core_sync_pending INTEGER NOT NULL DEFAULT 0",
    );
  }
  if (!(await columnExists(db, "owner_devices", "last_synced_grant_revision"))) {
    await db.execute(
      "ALTER TABLE owner_devices ADD COLUMN last_synced_grant_revision INTEGER NOT NULL DEFAULT 0",
    );
  }
  if (!(await columnExists(db, "owner_devices", "role"))) {
    await db.execute(
      "ALTER TABLE owner_devices ADD COLUMN role TEXT NOT NULL DEFAULT 'device' CHECK (role IN ('device', 'owner'))",
    );
  }
  if (!(await columnExists(db, "owner_devices", "owner_name"))) {
    await db.execute(
      "ALTER TABLE owner_devices ADD COLUMN owner_name TEXT",
    );
  }
  if (!(await columnExists(db, "remote_access_policy", "core_sync_pending"))) {
    await db.execute(
      "ALTER TABLE remote_access_policy ADD COLUMN core_sync_pending INTEGER NOT NULL DEFAULT 0",
    );
  }
  if (!(await columnExists(db, "remote_access_policy", "last_synced_policy_revision"))) {
    await db.execute(
      "ALTER TABLE remote_access_policy ADD COLUMN last_synced_policy_revision INTEGER NOT NULL DEFAULT 0",
    );
  }
  if (!(await columnExists(db, "remote_access_policy", "relay_consent_at"))) {
    await db.execute(
      "ALTER TABLE remote_access_policy ADD COLUMN relay_consent_at INTEGER",
    );
  }
  if (!(await columnExists(db, "remote_access_policy", "relay_consent_host"))) {
    await db.execute(
      "ALTER TABLE remote_access_policy ADD COLUMN relay_consent_host TEXT",
    );
  }
  await db.execute(
    `UPDATE remote_access_policy
     SET carrier_mode = 'direct',
         relay_url = NULL
     WHERE carrier_mode = 'relay'
       AND (relay_consent_at IS NULL OR relay_consent_host IS NULL OR trim(relay_consent_host) = '')`,
  );
  if (!(await columnExists(db, "device_sessions", "last_activity_at"))) {
    await db.execute(
      "ALTER TABLE device_sessions ADD COLUMN last_activity_at INTEGER",
    );
  }
  for (const [table, expected] of DEVICE_ACCESS_COLUMNS) {
    const info = await db.execute(`PRAGMA table_info(${table})`);
    for (const [name, type, notnull, pk] of expected) {
      const found = info.rows.some(
        (row) =>
          row.name === name
          && row.type === type
          && (!notnull || row.notnull === 1)
          && (!pk || Number(row.pk) > 0),
      );
      if (!found) throw new Error(`invalid device access schema column ${table}.${name}`);
    }
  }
  await db.execute({
    sql: `INSERT OR IGNORE INTO remote_access_policy
            (id, enabled, carrier_mode, public_url, relay_url, policy_revision, updated_at)
          VALUES (1, 0, 'direct', NULL, NULL, 1, 0)`,
    args: [],
  });
}

async function ensureRemoteTunnelNodesTable(db: Client): Promise<void> {
  await db.execute(
    `CREATE TABLE IF NOT EXISTS remote_tunnel_nodes (
      node_id TEXT PRIMARY KEY,
      public_key_fingerprint TEXT NOT NULL,
      public_key_spki_b64 TEXT NOT NULL,
      key_epoch INTEGER NOT NULL,
      first_seen_at INTEGER NOT NULL,
      last_seen_at INTEGER NOT NULL
    )`,
  );
  const info = await db.execute("PRAGMA table_info(remote_tunnel_nodes)");
  const expected: ReadonlyArray<readonly [string, string, boolean, boolean]> = [
    ["node_id", "TEXT", false, true],
    ["public_key_fingerprint", "TEXT", true, false],
    ["public_key_spki_b64", "TEXT", true, false],
    ["key_epoch", "INTEGER", true, false],
    ["first_seen_at", "INTEGER", true, false],
    ["last_seen_at", "INTEGER", true, false],
  ];
  for (const [name, type, notnull, pk] of expected) {
    const found = info.rows.some(
      (row) =>
        row.name === name
        && row.type === type
        && (!notnull || row.notnull === 1)
        && (!pk || Number(row.pk) > 0),
    );
    if (!found) {
      throw new Error(`invalid remote tunnel nodes schema column remote_tunnel_nodes.${name}`);
    }
  }
}

async function ensureHookReceiptMergeAttemptsColumn(db: Client): Promise<void> {
  if (!(await columnExists(db, "hook_receipt_completion", "merge_attempts"))) {
    await db.execute(
      "ALTER TABLE hook_receipt_completion ADD COLUMN merge_attempts INTEGER NOT NULL DEFAULT 0",
    );
  }
  const info = await db.execute("PRAGMA table_info(hook_receipt_completion)");
  const column = info.rows.find(
    (row) => row.name === "merge_attempts" && row.type === "INTEGER" && row.notnull === 1,
  );
  if (!column) {
    throw new Error("invalid hook receipt schema column hook_receipt_completion.merge_attempts");
  }
}

/**
 * T-1234: one credential type. Creates `credentials`, copies every pre-existing bearer, device and
 * human-cookie row into it (hashing plaintext cookies, scrubbing human_session), and installs the
 * trigger that mirrors device-session revocation. Idempotent; runs on every open.
 */
async function ensureCredentialsTable(db: Client): Promise<void> {
  for (const statement of CREDENTIALS_SCHEMA) {
    await db.execute(statement);
  }
  await db.execute(DEVICE_SESSION_REVOKE_TRIGGER);
  await migrateLegacyCredentials(db, Date.now());
}

async function ensureHumanSessionLocalityColumn(db: Client): Promise<void> {
  if (!(await columnExists(db, "human_session", "session_locality"))) {
    await db.execute(
      "ALTER TABLE human_session ADD COLUMN session_locality TEXT NOT NULL DEFAULT 'remote'",
    );
  }
  const info = await db.execute("PRAGMA table_info(human_session)");
  const column = info.rows.find(
    (row) => row.name === "session_locality" && row.type === "TEXT" && row.notnull === 1,
  );
  if (!column) {
    throw new Error("invalid human session schema column human_session.session_locality");
  }
}

async function ensureRuntimeDescriptorStartedAtColumn(db: Client): Promise<void> {
  if (!(await columnExists(db, "runtime_descriptors", "started_at"))) {
    await db.execute("ALTER TABLE runtime_descriptors ADD COLUMN started_at INTEGER");
  }
  const info = await db.execute("PRAGMA table_info(runtime_descriptors)");
  const column = info.rows.find(
    (row) => row.name === "started_at" && row.type === "INTEGER" && row.notnull === 0,
  );
  if (!column) {
    throw new Error("invalid runtime descriptors schema column runtime_descriptors.started_at");
  }
}

async function columnExists(
  db: Client,
  table: string,
  column: string,
): Promise<boolean> {
  const result = await db.execute(`PRAGMA table_info(${table})`);
  return result.rows.some((row) => String(row.name) === column);
}

async function validateV1Objects(db: Client): Promise<void> {
  for (const table of GATEWAY_CANONICAL_TABLES) {
    if (table.startsWith("processing_") || table.startsWith("hotcache_")) continue;
    if (isAdditiveTable(table)) continue;
    if (V016_TABLES.has(table)) continue;
    if (table.startsWith("hook_") || table.startsWith("im_")) continue;
    if (!(await objectExists(db, "table", table))) {
      throw new Error(`incomplete v0.1.0 Gateway schema: missing table ${table}`);
    }
  }
  for (const index of V1_REQUIRED_INDEXES) {
    if (!(await objectExists(db, "index", index))) {
      throw new Error(`incomplete v0.1.0 Gateway schema: missing index ${index}`);
    }
  }
}

async function validateV2Objects(db: Client): Promise<void> {
  for (const table of GATEWAY_CANONICAL_TABLES) {
    if (table.startsWith("processing_") || table.startsWith("hotcache_") || table === "hook_verdicts" || table.startsWith("im_")) continue;
    if (isAdditiveTable(table)) continue;
    if (V016_TABLES.has(table)) continue;
    if (!(await objectExists(db, "table", table))) {
      throw new Error(`incomplete v0.1.5 Gateway hook schema: missing table ${table}`);
    }
  }
  for (const index of [...V1_REQUIRED_INDEXES, ...HOOK_REQUIRED_INDEXES]) {
    if (!(await objectExists(db, "index", index))) {
      throw new Error(`incomplete v0.1.5 Gateway hook schema: missing index ${index}`);
    }
  }
}

async function validateV6Objects(db: Client): Promise<void> {
  for (const table of GATEWAY_CANONICAL_TABLES) {
    if (table.startsWith("processing_") || table.startsWith("hotcache_") || table === "hook_verdicts" || table.startsWith("im_")) continue;
    if (isAdditiveTable(table)) continue;
    if (table === "transport_ingress" || table === "transport_outbox") continue;
    if (!(await objectExists(db, "table", table))) {
      throw new Error(`incomplete v0.1.6 Gateway principal schema: missing table ${table}`);
    }
  }
  for (const index of [...V1_REQUIRED_INDEXES, ...HOOK_REQUIRED_INDEXES, ...V016_REQUIRED_INDEXES]) {
    if (!(await objectExists(db, "index", index))) {
      throw new Error(`incomplete v0.1.6 Gateway principal schema: missing index ${index}`);
    }
  }
}

async function validateRequiredObjects(
  db: Pick<Client, "execute">,
  beforeProcessing = false,
  beforeHotCache = false,
  beforeHookVerdicts = false,
  beforeImMessaging = false,
): Promise<void> {
  const skipIm = beforeProcessing || beforeHotCache || beforeHookVerdicts || beforeImMessaging;
  for (const table of GATEWAY_CANONICAL_TABLES) {
    if (skipIm && (table.startsWith("im_") || isAdditiveTable(table))) continue;
    if (beforeProcessing && (table.startsWith("processing_") || table.startsWith("hotcache_")
      || table === "hook_verdicts" || isAdditiveTable(table))) {
      continue;
    }
    if (beforeHotCache && (table.startsWith("hotcache_") || table === "hook_verdicts"
      || isAdditiveTable(table))) {
      continue;
    }
    if (beforeHookVerdicts && (table === "hook_verdicts" || isAdditiveTable(table))) {
      continue;
    }
    if (!(await objectExists(db, "table", table))) {
      throw new Error(`incomplete v0.1.0 Gateway schema: missing table ${table}`);
    }
  }
  for (const index of REQUIRED_INDEXES) {
    if (!(await objectExists(db, "index", index))) {
      throw new Error(`incomplete v0.1.0 Gateway schema: missing index ${index}`);
    }
  }
}

async function userSchemaIsEmpty(db: Client): Promise<boolean> {
  const result = await db.execute(
    `SELECT COUNT(*) AS count FROM sqlite_master
     WHERE type IN ('table', 'view', 'trigger', 'index')
       AND name NOT LIKE 'sqlite_%'`,
  );
  return Number(result.rows[0]?.count ?? 0) === 0;
}

function unsupportedSchema(marker: string): Error {
  return new Error(
    `unsupported pre-release Gateway database schema (${marker}); v0.1.0 does not perform silent upgrades. Back it up and start with a fresh v0.1.0 Gateway store`,
  );
}

async function tableExists(db: Client, table: string): Promise<boolean> {
  return objectExists(db, "table", table);
}

async function objectExists(db: Pick<Client, "execute">, kind: string, name: string): Promise<boolean> {
  const result = await db.execute({
    sql: "SELECT 1 FROM sqlite_master WHERE type = ? AND name = ? LIMIT 1",
    args: [kind, name],
  });
  return result.rows.length > 0;
}

/** @internal Test support for proving the one supported additive upgrade. */
export async function createGatewayV1StoreForTest(db: Client): Promise<void> {
  await db.batch(
    [
      `CREATE TABLE gateway_schema_migrations (
        version INTEGER PRIMARY KEY,
        name TEXT NOT NULL,
        applied_at INTEGER NOT NULL
      )`,
      ...INITIAL_SCHEMA,
      ...PROJECTION_QUARANTINE_SCHEMA,
      {
        sql: `INSERT INTO gateway_schema_migrations (version, name, applied_at)
              VALUES (?, ?, ?)`,
        args: [GATEWAY_V1_SCHEMA_VERSION, GATEWAY_V1_SCHEMA_NAME, Date.now()],
      },
    ],
    "write",
  );
}
