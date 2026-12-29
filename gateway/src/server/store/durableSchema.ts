/**
 * T-1868 Slice 2b: Portable DDL for 14 Gateway-owned durable `gateway_*` tables in `nexus.db`,
 * matching legacy v13 `migrations.ts` and `credentials.ts` 1:1 for 9A2 binary-tuple parity.
 *
 * Portable SQL contract:
 * - Zero SQLite-only `INTEGER PRIMARY KEY AUTOINCREMENT` (explicit `BIGINT` IDs where numeric).
 * - All millisecond timestamps & integer/revision columns use 64-bit `BIGINT`.
 * - Zero `PRAGMA`, `ATTACH`, `DETACH`, or cross-plugin foreign keys.
 * - Applied atomically via `plugin.db.batch(stmts, "migration")`.
 */

import type { DaemonIpcCallOptions } from "../daemon/ipc";
import type { GatewayPluginDbClient, PluginSqlStatement } from "./pluginDbClient";

export const GATEWAY_DURABLE_SCHEMA_STATEMENTS: readonly string[] = Object.freeze([
  `CREATE TABLE IF NOT EXISTS gateway_schema_migrations (
    version BIGINT PRIMARY KEY,
    name TEXT NOT NULL,
    applied_at BIGINT NOT NULL
  )`,

  // Transport-local credentials (stays 100% Gateway-local; zero identities hop).
  `CREATE TABLE IF NOT EXISTS gateway_credentials (
    credential_id TEXT PRIMARY KEY,
    principal_id TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('bearer', 'refresh', 'human', 'device', 'script')),
    secret_hash TEXT NOT NULL UNIQUE,
    scopes_json TEXT NOT NULL DEFAULT '[]',
    expires_at BIGINT,
    revoked_at BIGINT,
    created_at BIGINT NOT NULL,
    last_used_at BIGINT,
    metadata_json TEXT NOT NULL DEFAULT '{}'
  )`,
  `CREATE INDEX IF NOT EXISTS idx_gateway_credentials_principal
    ON gateway_credentials(principal_id, kind)`,

  // Principals & aliases (Gateway-owned remote/human principal directory).
  `CREATE TABLE IF NOT EXISTS gateway_principals (
    principal_id TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    access TEXT NOT NULL,
    created_at BIGINT NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS gateway_principal_aliases (
    principal_id TEXT NOT NULL,
    alias TEXT NOT NULL,
    UNIQUE(alias)
  )`,
  `CREATE INDEX IF NOT EXISTS idx_gateway_principal_aliases_principal
    ON gateway_principal_aliases(principal_id)`,

  // 6 device / pairing / remote-access tables (1:1 v13 parity).
  `CREATE TABLE IF NOT EXISTS gateway_owner_devices (
    device_id TEXT PRIMARY KEY,
    label TEXT NOT NULL,
    device_kind TEXT NOT NULL CHECK (device_kind IN ('phone','browser','desktop')),
    auth_kind TEXT NOT NULL CHECK (auth_kind IN ('ed25519','webauthn_es256')),
    public_key_spki_b64 TEXT NOT NULL,
    credential_id TEXT,
    key_epoch BIGINT NOT NULL,
    role TEXT NOT NULL DEFAULT 'device' CHECK (role IN ('device', 'owner')),
    owner_agent_id TEXT,
    owner_name TEXT,
    status TEXT NOT NULL CHECK (status IN ('active','revoked')),
    grant_revision BIGINT NOT NULL DEFAULT 1,
    resources_json TEXT NOT NULL DEFAULT '{}',
    operate_expires_at BIGINT,
    core_sync_pending BIGINT NOT NULL DEFAULT 0,
    last_synced_grant_revision BIGINT NOT NULL DEFAULT 0,
    created_at BIGINT NOT NULL,
    approved_at BIGINT NOT NULL,
    last_seen_at BIGINT,
    revoked_at BIGINT,
    revoked_reason TEXT
  )`,
  `CREATE TABLE IF NOT EXISTS gateway_device_enrollments (
    enrollment_id TEXT PRIMARY KEY,
    code_hash TEXT NOT NULL UNIQUE,
    confirmation_code TEXT NOT NULL,
    label TEXT,
    device_kind TEXT CHECK (device_kind IS NULL OR device_kind IN ('phone','browser','desktop')),
    auth_kind TEXT CHECK (auth_kind IS NULL OR auth_kind IN ('ed25519','webauthn_es256')),
    public_key_spki_b64 TEXT,
    credential_id TEXT,
    status TEXT NOT NULL CHECK (status IN ('issued','claimed','approved','refused','expired')),
    expires_at BIGINT NOT NULL,
    created_at BIGINT NOT NULL,
    claimed_at BIGINT,
    resolved_at BIGINT,
    approved_device_id TEXT
  )`,
  `CREATE TABLE IF NOT EXISTS gateway_device_grants (
    device_id TEXT NOT NULL,
    scope TEXT NOT NULL CHECK (scope IN ('read','message','operate')),
    granted_at BIGINT NOT NULL,
    updated_at BIGINT NOT NULL,
    PRIMARY KEY (device_id, scope)
  )`,
  `CREATE TABLE IF NOT EXISTS gateway_device_challenges (
    challenge_id TEXT PRIMARY KEY,
    device_id TEXT NOT NULL,
    challenge_b64 TEXT NOT NULL,
    expires_at BIGINT NOT NULL,
    used_at BIGINT,
    created_at BIGINT NOT NULL
  )`,
  `CREATE INDEX IF NOT EXISTS idx_gateway_device_challenges_device
    ON gateway_device_challenges(device_id, expires_at)`,
  `CREATE TABLE IF NOT EXISTS gateway_device_sessions (
    session_id TEXT PRIMARY KEY,
    token_hash TEXT NOT NULL UNIQUE,
    device_id TEXT NOT NULL,
    key_epoch BIGINT NOT NULL,
    policy_revision BIGINT NOT NULL,
    expires_at BIGINT NOT NULL,
    revoked_at BIGINT,
    created_at BIGINT NOT NULL,
    last_seen_at BIGINT,
    last_activity_at BIGINT
  )`,
  `CREATE INDEX IF NOT EXISTS idx_gateway_device_sessions_device
    ON gateway_device_sessions(device_id, revoked_at)`,
  `CREATE TABLE IF NOT EXISTS gateway_remote_access_policy (
    id BIGINT PRIMARY KEY CHECK (id = 1),
    enabled BIGINT NOT NULL DEFAULT 0 CHECK (enabled IN (0, 1)),
    carrier_mode TEXT NOT NULL DEFAULT 'none' CHECK (carrier_mode IN ('none','direct','proxy','relay')),
    public_url TEXT,
    relay_url TEXT,
    relay_consent_at BIGINT,
    relay_consent_host TEXT,
    chosen_at BIGINT,
    policy_revision BIGINT NOT NULL DEFAULT 1,
    core_sync_pending BIGINT NOT NULL DEFAULT 0,
    last_synced_policy_revision BIGINT NOT NULL DEFAULT 0,
    updated_at BIGINT NOT NULL
  )`,

  // Ingress idempotency, access audit, and notifications (14d history retention).
  `CREATE TABLE IF NOT EXISTS gateway_ingress (
    idempotency_key TEXT PRIMARY KEY,
    command_id TEXT,
    status TEXT NOT NULL,
    request_json TEXT NOT NULL,
    result_json TEXT,
    error_json TEXT,
    created_at BIGINT NOT NULL,
    updated_at BIGINT NOT NULL,
    caller_principal_id TEXT
  )`,
  `CREATE INDEX IF NOT EXISTS idx_gateway_ingress_created_at
    ON gateway_ingress(created_at)`,
  `CREATE TABLE IF NOT EXISTS gateway_access_audit (
    id BIGINT PRIMARY KEY NOT NULL,
    occurred_at BIGINT NOT NULL,
    event_type TEXT NOT NULL,
    actor_kind TEXT NOT NULL,
    actor_id TEXT,
    device_id TEXT,
    target_scope TEXT,
    outcome TEXT NOT NULL,
    reason TEXT
  )`,
  `CREATE INDEX IF NOT EXISTS idx_gateway_access_audit_device
    ON gateway_access_audit(device_id, id)`,
  `CREATE INDEX IF NOT EXISTS idx_gateway_access_audit_occurred
    ON gateway_access_audit(occurred_at)`,
  `CREATE TABLE IF NOT EXISTS gateway_notifications (
    notification_id TEXT PRIMARY KEY,
    message_id TEXT NOT NULL,
    source TEXT,
    target_json TEXT NOT NULL,
    summary TEXT,
    body TEXT NOT NULL,
    created_at BIGINT NOT NULL
  )`,
  `CREATE INDEX IF NOT EXISTS idx_gateway_notifications_created_at
    ON gateway_notifications(created_at DESC, notification_id DESC)`,
  `CREATE TABLE IF NOT EXISTS gateway_notification_reads (
    item_id TEXT NOT NULL,
    reader_scope TEXT NOT NULL,
    read_at BIGINT NOT NULL,
    PRIMARY KEY (item_id, reader_scope)
  )`,
  `CREATE INDEX IF NOT EXISTS idx_gateway_notification_reads_scope
    ON gateway_notification_reads(reader_scope, read_at DESC)`,
]);

export async function applyGatewayDurableSchema(
  client: GatewayPluginDbClient,
  opts?: DaemonIpcCallOptions,
) {
  const statements: PluginSqlStatement[] = GATEWAY_DURABLE_SCHEMA_STATEMENTS.map((sql) => ({
    sql,
  }));
  return client.batch(statements, "migration", opts);
}
