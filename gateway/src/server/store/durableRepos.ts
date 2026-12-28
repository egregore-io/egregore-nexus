/**
 * T-1868 Slice 2b: Gateway-owned durable repositories routed strictly through `GatewayPluginDbClient`
 * (`plugin.db.{query,execute,batch}` over `daemon-ipc-endpoint.json`), 1:1 aligned with v13
 * `migrations.ts` and `credentials.ts`.
 *
 * Uses standard portable SQL (`ON CONFLICT ... DO UPDATE / DO NOTHING`, 64-bit `BIGINT` ms
 * timestamps, zero `INSERT OR REPLACE`/`INSERT OR IGNORE`, zero direct `nexus.db` opens).
 */

import type { DaemonIpcCallOptions } from "../daemon/ipc";
import type { GatewayPluginDbClient } from "./pluginDbClient";

export interface GatewayCredentialRecord {
  credential_id: string;
  principal_id: string;
  kind: "bearer" | "refresh" | "human" | "device" | "script";
  secret_hash: string;
  scopes_json: string;
  expires_at: number | null;
  revoked_at: number | null;
  created_at: number;
  last_used_at: number | null;
  metadata_json: string;
}

export interface GatewayPrincipalRecord {
  principal_id: string;
  kind: string;
  access: string;
  created_at: number;
}

export interface GatewayOwnerDeviceRecord {
  device_id: string;
  label: string;
  device_kind: "phone" | "browser" | "desktop";
  auth_kind: "ed25519" | "webauthn_es256";
  public_key_spki_b64: string;
  credential_id: string | null;
  key_epoch: number;
  role: "device" | "owner";
  owner_name: string | null;
  status: "active" | "revoked";
  grant_revision: number;
  resources_json: string;
  operate_expires_at: number | null;
  core_sync_pending: number;
  last_synced_grant_revision: number;
  created_at: number;
  approved_at: number;
  last_seen_at: number | null;
  revoked_at: number | null;
  revoked_reason: string | null;
}

export interface GatewayDeviceSessionRecord {
  session_id: string;
  token_hash: string;
  device_id: string;
  key_epoch: number;
  policy_revision: number;
  expires_at: number;
  revoked_at: number | null;
  created_at: number;
  last_seen_at: number | null;
  last_activity_at: number | null;
}

export interface GatewayRemoteAccessPolicyRecord {
  id: number;
  enabled: number;
  carrier_mode: "none" | "direct" | "proxy" | "relay";
  public_url: string | null;
  relay_url: string | null;
  relay_consent_at: number | null;
  relay_consent_host: string | null;
  chosen_at?: number | null;
  policy_revision: number;
  core_sync_pending: number;
  last_synced_policy_revision: number;
  updated_at: number;
}

export interface GatewayIngressRecord {
  idempotency_key: string;
  command_id: string | null;
  status: string;
  request_json: string;
  result_json: string | null;
  error_json: string | null;
  created_at: number;
  updated_at: number;
}

export interface GatewayNotificationRecord {
  notification_id: string;
  message_id: string;
  source: string | null;
  target_json: string;
  summary: string | null;
  body: string;
  created_at: number;
}

/** Transport-local credential store (`gateway_credentials` — zero identities hop). */
export class GatewayCredentialsRepo {
  constructor(private readonly client: GatewayPluginDbClient) {}

  async findBySecretHash(secretHash: string, opts?: DaemonIpcCallOptions) {
    const res = await this.client.queryObjects<GatewayCredentialRecord>(
      "SELECT credential_id, principal_id, kind, secret_hash, scopes_json, expires_at, revoked_at, " +
        "created_at, last_used_at, metadata_json " +
        "FROM gateway_credentials WHERE secret_hash = ? LIMIT 1",
      [secretHash],
      { ...opts, maxRows: 1 },
    );
    return res.rows[0] ?? null;
  }

  async upsert(record: GatewayCredentialRecord, opts?: DaemonIpcCallOptions) {
    return this.client.execute(
      "INSERT INTO gateway_credentials " +
        "(credential_id, principal_id, kind, secret_hash, scopes_json, expires_at, revoked_at, created_at, last_used_at, metadata_json) " +
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) " +
        "ON CONFLICT(credential_id) DO UPDATE SET " +
        "principal_id = excluded.principal_id, kind = excluded.kind, secret_hash = excluded.secret_hash, " +
        "scopes_json = excluded.scopes_json, expires_at = excluded.expires_at, revoked_at = excluded.revoked_at, " +
        "last_used_at = excluded.last_used_at, metadata_json = excluded.metadata_json",
      [
        record.credential_id,
        record.principal_id,
        record.kind,
        record.secret_hash,
        record.scopes_json,
        record.expires_at,
        record.revoked_at,
        record.created_at,
        record.last_used_at,
        record.metadata_json,
      ],
      opts,
    );
  }

  async revoke(credentialId: string, revokedAtMs: number, opts?: DaemonIpcCallOptions) {
    return this.client.execute(
      "UPDATE gateway_credentials SET revoked_at = ? WHERE credential_id = ? AND revoked_at IS NULL",
      [revokedAtMs, credentialId],
      opts,
    );
  }
}

/** Gateway-owned remote/human principal directory (`gateway_principals` + `gateway_principal_aliases`). */
export class GatewayPrincipalsRepo {
  constructor(private readonly client: GatewayPluginDbClient) {}

  async upsertPrincipal(record: GatewayPrincipalRecord, opts?: DaemonIpcCallOptions) {
    return this.client.execute(
      "INSERT INTO gateway_principals (principal_id, kind, access, created_at) " +
        "VALUES (?, ?, ?, ?) " +
        "ON CONFLICT(principal_id) DO UPDATE SET kind = excluded.kind, access = excluded.access",
      [record.principal_id, record.kind, record.access, record.created_at],
      opts,
    );
  }

  async bindAlias(alias: string, principalId: string, opts?: DaemonIpcCallOptions) {
    return this.client.execute(
      "INSERT INTO gateway_principal_aliases (principal_id, alias) VALUES (?, ?) " +
        "ON CONFLICT(alias) DO UPDATE SET principal_id = excluded.principal_id",
      [principalId, alias],
      opts,
    );
  }

  async resolveAlias(alias: string, opts?: DaemonIpcCallOptions): Promise<string | null> {
    const res = await this.client.queryObjects<{ principal_id: string }>(
      "SELECT principal_id FROM gateway_principal_aliases WHERE alias = ? LIMIT 1",
      [alias],
      { ...opts, maxRows: 1 },
    );
    return res.rows[0]?.principal_id ?? null;
  }
}

/** Gateway-owned device pairing, sessions, and remote access policy (`gateway_*` 6-table group). */
export class GatewayDeviceAccessRepo {
  constructor(private readonly client: GatewayPluginDbClient) {}

  async upsertOwnerDevice(device: GatewayOwnerDeviceRecord, opts?: DaemonIpcCallOptions) {
    return this.client.execute(
      "INSERT INTO gateway_owner_devices " +
        "(device_id, label, device_kind, auth_kind, public_key_spki_b64, credential_id, key_epoch, role, owner_name, " +
        "status, grant_revision, resources_json, operate_expires_at, core_sync_pending, last_synced_grant_revision, " +
        "created_at, approved_at, last_seen_at, revoked_at, revoked_reason) " +
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) " +
        "ON CONFLICT(device_id) DO UPDATE SET " +
        "label = excluded.label, device_kind = excluded.device_kind, auth_kind = excluded.auth_kind, " +
        "public_key_spki_b64 = excluded.public_key_spki_b64, credential_id = excluded.credential_id, " +
        "key_epoch = excluded.key_epoch, role = excluded.role, owner_name = excluded.owner_name, " +
        "status = excluded.status, grant_revision = excluded.grant_revision, resources_json = excluded.resources_json, " +
        "operate_expires_at = excluded.operate_expires_at, core_sync_pending = excluded.core_sync_pending, " +
        "last_synced_grant_revision = excluded.last_synced_grant_revision, last_seen_at = excluded.last_seen_at, " +
        "revoked_at = excluded.revoked_at, revoked_reason = excluded.revoked_reason",
      [
        device.device_id,
        device.label,
        device.device_kind,
        device.auth_kind,
        device.public_key_spki_b64,
        device.credential_id,
        device.key_epoch,
        device.role,
        device.owner_name,
        device.status,
        device.grant_revision,
        device.resources_json,
        device.operate_expires_at,
        device.core_sync_pending,
        device.last_synced_grant_revision,
        device.created_at,
        device.approved_at,
        device.last_seen_at,
        device.revoked_at,
        device.revoked_reason,
      ],
      opts,
    );
  }

  async findDeviceSessionByTokenHash(tokenHash: string, opts?: DaemonIpcCallOptions) {
    const res = await this.client.queryObjects<GatewayDeviceSessionRecord>(
      "SELECT session_id, token_hash, device_id, key_epoch, policy_revision, expires_at, revoked_at, " +
        "created_at, last_seen_at, last_activity_at " +
        "FROM gateway_device_sessions WHERE token_hash = ? LIMIT 1",
      [tokenHash],
      { ...opts, maxRows: 1 },
    );
    return res.rows[0] ?? null;
  }

  async getRemoteAccessPolicy(opts?: DaemonIpcCallOptions) {
    const res = await this.client.queryObjects<GatewayRemoteAccessPolicyRecord>(
      "SELECT id, enabled, carrier_mode, public_url, relay_url, relay_consent_at, relay_consent_host, " +
        "chosen_at, policy_revision, core_sync_pending, last_synced_policy_revision, updated_at " +
        "FROM gateway_remote_access_policy WHERE id = 1 LIMIT 1",
      [],
      { ...opts, maxRows: 1 },
    );
    return res.rows[0] ?? null;
  }

  async putRemoteAccessPolicy(
    policy: Omit<GatewayRemoteAccessPolicyRecord, "id">,
    opts?: DaemonIpcCallOptions,
  ) {
    return this.client.execute(
      "INSERT INTO gateway_remote_access_policy " +
        "(id, enabled, carrier_mode, public_url, relay_url, relay_consent_at, relay_consent_host, " +
        "chosen_at, policy_revision, core_sync_pending, last_synced_policy_revision, updated_at) " +
        "VALUES (1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) " +
        "ON CONFLICT(id) DO UPDATE SET " +
        "enabled = excluded.enabled, carrier_mode = excluded.carrier_mode, public_url = excluded.public_url, " +
        "relay_url = excluded.relay_url, relay_consent_at = excluded.relay_consent_at, " +
        "relay_consent_host = excluded.relay_consent_host, chosen_at = excluded.chosen_at, " +
        "policy_revision = excluded.policy_revision, core_sync_pending = excluded.core_sync_pending, " +
        "last_synced_policy_revision = excluded.last_synced_policy_revision, updated_at = excluded.updated_at",
      [
        policy.enabled,
        policy.carrier_mode,
        policy.public_url,
        policy.relay_url,
        policy.relay_consent_at,
        policy.relay_consent_host,
        policy.chosen_at ?? null,
        policy.policy_revision,
        policy.core_sync_pending,
        policy.last_synced_policy_revision,
        policy.updated_at,
      ],
      opts,
    );
  }
}

/** Gateway ingress idempotency + notifications + notification read markers (14d retention). */
export class GatewayIngressNotificationsRepo {
  constructor(private readonly client: GatewayPluginDbClient) {}

  async recordIngress(record: GatewayIngressRecord, opts?: DaemonIpcCallOptions) {
    return this.client.execute(
      "INSERT INTO gateway_ingress " +
        "(idempotency_key, command_id, status, request_json, result_json, error_json, created_at, updated_at) " +
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?) " +
        "ON CONFLICT(idempotency_key) DO NOTHING",
      [
        record.idempotency_key,
        record.command_id,
        record.status,
        record.request_json,
        record.result_json,
        record.error_json,
        record.created_at,
        record.updated_at,
      ],
      opts,
    );
  }

  async recordNotification(record: GatewayNotificationRecord, opts?: DaemonIpcCallOptions) {
    return this.client.execute(
      "INSERT INTO gateway_notifications " +
        "(notification_id, message_id, source, target_json, summary, body, created_at) " +
        "VALUES (?, ?, ?, ?, ?, ?, ?) " +
        "ON CONFLICT(notification_id) DO NOTHING",
      [
        record.notification_id,
        record.message_id,
        record.source,
        record.target_json,
        record.summary,
        record.body,
        record.created_at,
      ],
      opts,
    );
  }

  async markNotificationRead(
    itemId: string,
    readerScope: string,
    readAtMs: number,
    opts?: DaemonIpcCallOptions,
  ) {
    return this.client.execute(
      "INSERT INTO gateway_notification_reads (item_id, reader_scope, read_at) VALUES (?, ?, ?) " +
        "ON CONFLICT(item_id, reader_scope) DO UPDATE SET read_at = excluded.read_at",
      [itemId, readerScope, readAtMs],
      opts,
    );
  }
}
