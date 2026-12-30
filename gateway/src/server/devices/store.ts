import { randomBytes, randomInt, randomUUID } from "node:crypto";
import type { Client, InStatement, Row } from "@libsql/client";

import type { DevicePrincipal } from "../api/http";
import type { DeviceAuthoritySync } from "./coreSync";
import {
  classifyCoreSyncError,
  notifyCoreDeviceSyncPending,
  runWithSharedDeviceSyncFlight,
} from "./coreSyncRecovery";
import {
  lookupCredential,
  mintCredential,
  revokeCredential,
  touchCredential,
} from "../identity/credentials";
import {
  isRelayDisableSentinel,
  loadRelayCatalog,
  pickDefaultRelayFromCatalog,
} from "../peer/relayConfig";
import {
  ALLOWED_DEVICE_SCOPES,
  DEVICE_AUTH_KINDS,
  DEVICE_KINDS,
  DeviceCryptoError,
  emptyDeviceResources,
  normalizeAndValidateDevicePublicKey,
  normalizeDeviceResources,
  sha256Hex,
  timingSafeEqualString,
  verifyDeviceAuthProof,
  verifyEnrollmentProof,
  verifyWebAuthnAssertion,
  type DeviceAuthKind,
  type DeviceKind,
  type DeviceResourceSelection,
  type DeviceScope,
  type WebAuthnAssertionInput,
} from "./crypto";

import {
  DEFAULT_REVOKE_SCOPE,
  FIRST_PASSKEY_DEFAULT,
  MULTI_PASSKEY_OWNER,
  REQUIRE_SIGNUP_BEFORE_PAIRING,
  type DeviceRole,
} from "../../shared/devicePolicy";

export const DEFAULT_ENROLLMENT_TTL_MS = 10 * 60_000;
export const MIN_ENROLLMENT_TTL_MS = 30_000;
export const MAX_ENROLLMENT_TTL_MS = 30 * 60_000;
export const DEFAULT_CHALLENGE_TTL_MS = 2 * 60_000;
export const DEFAULT_DEVICE_SESSION_TTL_MS = 30 * 24 * 60 * 60_000;
export const DEFAULT_DEVICE_IDLE_TIMEOUT_MS = 30 * 24 * 60 * 60_000;
export const MAX_OPERATE_GRANT_TTL_MS = 24 * 60 * 60_000;

export {
  DEFAULT_REVOKE_SCOPE,
  FIRST_PASSKEY_DEFAULT,
  MULTI_PASSKEY_OWNER,
  REQUIRE_SIGNUP_BEFORE_PAIRING,
  type DeviceRole,
};
export const OWNER_DISCOVERABLE_CHALLENGE_SENTINEL = "__owner_discoverable__";
export const OWNER_REGISTER_CHALLENGE_SENTINEL = "__owner_register__";

export class DeviceStoreError extends Error {
  readonly status: number;
  readonly code: string;

  constructor(status: number, code: string, message: string) {
    super(message);
    this.name = "DeviceStoreError";
    this.status = status;
    this.code = code;
  }
}

export interface OwnerDeviceRecord {
  deviceId: string;
  label: string;
  role: DeviceRole;
  ownerName: string | null;
  deviceKind: DeviceKind;
  authKind: DeviceAuthKind;
  publicKeySpkiB64: string;
  publicKeyFingerprint: string;
  credentialId: string | null;
  keyEpoch: number;
  grantRevision: number;
  status: "active" | "revoked";
  scopes: DeviceScope[];
  resources: DeviceResourceSelection;
  operateExpiresAt: number | null;
  createdAt: number;
  approvedAt: number;
  lastSeenAt: number | null;
  revokedAt: number | null;
  revokedReason: string | null;
}

export interface DeviceEnrollmentRecord {
  enrollmentId: string;
  confirmationCode: string;
  label: string | null;
  deviceKind: DeviceKind | null;
  authKind: DeviceAuthKind | null;
  publicKeyFingerprint: string | null;
  credentialId: string | null;
  status: "issued" | "claimed" | "approved" | "refused" | "expired";
  expiresAt: number;
  createdAt: number;
  claimedAt: number | null;
  resolvedAt: number | null;
  approvedDeviceId: string | null;
}

export interface AccessAuditRecord {
  id: number;
  occurredAt: number;
  eventType: string;
  actorKind: string;
  actorId: string | null;
  deviceId: string | null;
  targetScope: string | null;
  outcome: string;
  reason: string | null;
}

export interface RemoteAccessPolicyState {
  enabled: boolean;
  carrierMode: "none" | "direct" | "proxy" | "relay";
  publicUrl: string | null;
  relayUrl: string | null;
  relayConsentAt: number | null;
  relayConsentHost: string | null;
  /** Epoch ms when the operator explicitly saved a policy choice, or `null` if untouched. */
  chosenAt: number | null;
  policyRevision: number;
  updatedAt: number;
}

export interface RemoteAccessPolicyMutationResult extends RemoteAccessPolicyState {
  synced?: boolean;
  coreSyncWarning?: string;
}

export interface UpdateDeviceGrantsResult {
  deviceId: string;
  scopes: DeviceScope[];
  grantRevision: number;
  keyEpoch: number;
  policyRevision: number;
  resources: DeviceResourceSelection;
  operateExpiresAt: number | null;
  synced?: boolean;
  coreSyncWarning?: string;
}

export interface RevokeDeviceResult {
  deviceId: string;
  status: "revoked";
  revokedSessions: number;
  policyRevision: number;
  grantRevision: number;
  synced?: boolean;
  coreSyncWarning?: string;
}

export interface ResolvedDeviceSession {
  sessionId: string;
  deviceId: string;
  role: DeviceRole;
  ownerName: string | null;
  label: string;
  deviceKind: DeviceKind;
  authKind: DeviceAuthKind;
  keyEpoch: number;
  policyRevision: number;
  grantRevision: number;
  expiresAt: number;
  idleTimeoutMs: number;
  scopes: DeviceScope[];
  resources: DeviceResourceSelection;
  operateExpiresAt: number | null;
}

export type DevicePrincipalContext = DevicePrincipal;

const SPECIFIC_WEBAUTHN_FAILURE_CODES = new Set([
  "missing_webauthn_assertion",
  "invalid_backup_state_flags",
  "backup_eligible_credential_rejected",
  "backed_up_credential_rejected",
  "user_verification_required",
  "user_presence_required",
]);

function parseResourcesJson(raw: unknown): DeviceResourceSelection {
  if (typeof raw !== "string" || !raw.trim() || raw.trim() === "{}") {
    return emptyDeviceResources();
  }
  try {
    return normalizeDeviceResources(JSON.parse(raw));
  } catch {
    return emptyDeviceResources();
  }
}

function requireFiniteSyncColumn(
  row: Record<string, unknown>,
  field: "core_sync_pending" | "last_synced_grant_revision",
): number {
  const raw = row[field];
  if (raw === null || raw === undefined || raw === "") {
    throw new DeviceStoreError(
      500,
      "device_sync_state_invalid",
      `missing required column ${field} on gateway_owner_devices`,
    );
  }
  const num = Number(raw);
  if (!Number.isFinite(num)) {
    throw new DeviceStoreError(
      500,
      "device_sync_state_invalid",
      `invalid required column ${field} on gateway_owner_devices`,
    );
  }
  return num;
}

/**
 * Fail-closed check for initial Core approval sync confirmation (D4, D5, D6):
 * - Owner passkeys do not use Core device authority sync.
 * - Any missing/null/non-finite sync column throws 500 (fail closed).
 * - Returns `true` when initial approval is still pending Core confirmation
 *   (`core_sync_pending === 1 && last_synced_grant_revision === 0`, OR `last_synced_grant_revision < 1`).
 */
function assertDeviceSyncStateAndCheckPending(row: Record<string, unknown>): boolean {
  if (String(row.role ?? "device") === "owner") return false;
  const pending = requireFiniteSyncColumn(row, "core_sync_pending");
  const lastSynced = requireFiniteSyncColumn(row, "last_synced_grant_revision");
  if ((pending === 1 && lastSynced === 0) || lastSynced < 1) {
    return true;
  }
  return false;
}

function isSessionDeviceSyncStateBlocked(row: Record<string, unknown>): boolean {
  if (String(row.role ?? "device") === "owner") return false;
  const rawPending = row.core_sync_pending;
  const rawLastSynced = row.last_synced_grant_revision;
  if (
    rawPending === null ||
    rawPending === undefined ||
    rawPending === "" ||
    rawLastSynced === null ||
    rawLastSynced === undefined ||
    rawLastSynced === ""
  ) {
    return true;
  }
  const pending = Number(rawPending);
  const lastSynced = Number(rawLastSynced);
  if (!Number.isFinite(pending) || !Number.isFinite(lastSynced)) {
    return true;
  }
  return (pending === 1 && lastSynced === 0) || lastSynced < 1;
}

function wrapSyncError(error: unknown): DeviceStoreError {
  if (error instanceof DeviceStoreError) return error;
  const { permanent, httpStatus } = classifyCoreSyncError(error);
  return new DeviceStoreError(
    httpStatus,
    permanent ? "device_authority_sync_rejected" : "device_authority_sync_failed",
    error instanceof Error ? error.message : "daemon device authority sync failed",
  );
}

export function validateRequestedDeviceScopes(raw: unknown): DeviceScope[] {
  if (!Array.isArray(raw)) {
    throw new DeviceStoreError(400, "invalid_device_scope", "scopes must be an array");
  }
  const seen = new Set<DeviceScope>();
  for (const item of raw) {
    if (typeof item !== "string" || !ALLOWED_DEVICE_SCOPES.includes(item as DeviceScope)) {
      throw new DeviceStoreError(
        400,
        "invalid_device_scope",
        `unsupported device scope: ${String(item)} (allowed: ${ALLOWED_DEVICE_SCOPES.join(", ")})`,
      );
    }
    seen.add(item as DeviceScope);
  }
  return ALLOWED_DEVICE_SCOPES.filter((scope) => seen.has(scope));
}

/** Single toggle controlling whether brand-new untouched computers start with remote access enabled. */
export const DEFAULT_REMOTE_ACCESS_ENABLED = false;

export const REMOTE_ACCESS_CARRIER_MODES = ["none", "direct", "proxy", "relay"] as const;
export type RemoteAccessCarrierMode = (typeof REMOTE_ACCESS_CARRIER_MODES)[number];

export function resolveDefaultRemoteRelayUrl(
  env: NodeJS.ProcessEnv = process.env,
  options: { nexusHome?: string } = {},
): string | null {
  const rawRemote = env.NEXUS_REMOTE_RELAY_URL?.trim();
  if (rawRemote) {
    if (isRelayDisableSentinel(rawRemote)) return null;
    return validateOptionalEndpointUrl(rawRemote, ["http:", "https:", "ws:", "wss:"], "relayUrl");
  }
  const rawPeer = env.NEXUS_PEER_RELAY_URL?.trim();
  if (rawPeer) {
    if (isRelayDisableSentinel(rawPeer)) return null;
    return validateOptionalEndpointUrl(rawPeer, ["http:", "https:", "ws:", "wss:"], "relayUrl");
  }
  const catalog = loadRelayCatalog({ env, nexusHome: options.nexusHome });
  const picked = pickDefaultRelayFromCatalog(catalog);
  if (!picked?.url) return null;
  return validateOptionalEndpointUrl(picked.url, ["http:", "https:", "ws:", "wss:"], "relayUrl");
}

export function tryResolveDefaultRemoteRelayUrl(
  env: NodeJS.ProcessEnv = process.env,
  options: { nexusHome?: string } = {},
): string | null {
  try {
    return resolveDefaultRemoteRelayUrl(env, options);
  } catch {
    return null;
  }
}

function validateOptionalEndpointUrl(
  raw: string | null | undefined,
  allowedProtocols: readonly string[],
  field: string,
): string | null {
  if (raw === null || raw === undefined) return null;
  const trimmed = raw.trim();
  if (!trimmed) return null;
  let parsed: URL;
  try {
    parsed = new URL(trimmed);
  } catch {
    throw new DeviceStoreError(400, "invalid_remote_access_url", `${field} must be a valid URL`);
  }
  if (!allowedProtocols.includes(parsed.protocol)) {
    throw new DeviceStoreError(
      400,
      "invalid_remote_access_url",
      `${field} must use one of ${allowedProtocols.join(", ")}`,
    );
  }
  if (parsed.username || parsed.password) {
    throw new DeviceStoreError(
      400,
      "invalid_remote_access_url",
      `${field} cannot contain embedded credentials`,
    );
  }
  return parsed.toString().replace(/\/+$/, "");
}

/**
 * Conditional durable acknowledgement for a confirmed Core `syncDevice` RPC (D5, D9):
 * - Only clears `core_sync_pending = 0` when `(device_id, status, key_epoch, grant_revision)`
 *   still matches the exact synced state AND `core_sync_pending = 1`.
 * - On `rowsAffected === 0`, rechecks durable state:
 *   - Already confirmed at the exact same `(status, key_epoch, grant_revision)` -> `"confirmed"` (duplicate no-op).
 *   - Newer revision or status (e.g. concurrent revocation) still pending -> `"more_work"` (never clears newer pending work!).
 *   - Missing linked device -> fail closed.
 */
async function acknowledgeConfirmedDeviceSync(
  db: Client,
  synced: {
    deviceId: string;
    status: "active" | "revoked";
    keyEpoch: number;
    grantRevision: number;
  },
): Promise<"confirmed" | "more_work"> {
  const upd = await db.execute({
    sql: `UPDATE gateway_owner_devices
          SET core_sync_pending = 0,
              last_synced_grant_revision = MAX(last_synced_grant_revision, ?)
          WHERE device_id = ?
            AND status = ?
            AND key_epoch = ?
            AND grant_revision = ?
            AND core_sync_pending = 1`,
    args: [
      synced.grantRevision,
      synced.deviceId,
      synced.status,
      synced.keyEpoch,
      synced.grantRevision,
    ],
  });
  if ((upd.rowsAffected ?? 0) === 1) {
    return "confirmed";
  }

  // Zero affected rows: recheck durable state before deciding outcome (D5 / D9).
  const check = await db.execute({
    sql: `SELECT status, key_epoch, grant_revision, core_sync_pending, last_synced_grant_revision
          FROM gateway_owner_devices
          WHERE device_id = ?
          LIMIT 1`,
    args: [synced.deviceId],
  });
  const current = check.rows[0];
  if (!current) {
    throw new DeviceStoreError(
      500,
      "device_missing_during_sync_ack",
      `device ${synced.deviceId} missing during Core sync acknowledgement`,
    );
  }
  const curStatus = String(current.status);
  const curKeyEpoch = Number(current.key_epoch);
  const curGrantRevision = Number(current.grant_revision);
  const curPending = requireFiniteSyncColumn(current as Record<string, unknown>, "core_sync_pending");
  const curLastSynced = requireFiniteSyncColumn(
    current as Record<string, unknown>,
    "last_synced_grant_revision",
  );

  if (
    curStatus === synced.status &&
    curKeyEpoch === synced.keyEpoch &&
    curGrantRevision === synced.grantRevision &&
    curPending === 0 &&
    curLastSynced >= synced.grantRevision
  ) {
    return "confirmed";
  }
  return "more_work";
}

export async function reconcilePendingRemoteAccessPolicy(
  db: Client,
  sync: DeviceAuthoritySync | undefined,
): Promise<void> {
  if (!sync) return;
  const policyRes = await db.execute({
    sql: `SELECT enabled, policy_revision, updated_at, core_sync_pending
          FROM gateway_remote_access_policy
          WHERE id = 1
          LIMIT 1`,
    args: [],
  });
  const policyRow = policyRes.rows[0];
  if (policyRow && Number(policyRow.core_sync_pending ?? 0) === 1) {
    const policyRevision = Number(policyRow.policy_revision ?? 1);
    const updatedAt = Number(policyRow.updated_at ?? 0);
    try {
      await sync.syncPolicy({
        enabled: Number(policyRow.enabled) === 1,
        policyRevision,
        updatedAt,
      });
    } catch (error) {
      throw wrapSyncError(error);
    }
    await db.execute({
      sql: `UPDATE gateway_remote_access_policy
            SET core_sync_pending = CASE WHEN policy_revision = ? THEN 0 ELSE core_sync_pending END,
                last_synced_policy_revision = MAX(last_synced_policy_revision, ?)
            WHERE id = 1`,
      args: [policyRevision, policyRevision],
    });
  }
}

export async function reconcileSinglePendingDevice(
  db: Client,
  sync: DeviceAuthoritySync,
  deviceId: string,
): Promise<"confirmed" | "more_work" | "idle"> {
  return runWithSharedDeviceSyncFlight(deviceId, async () => {
    const devRes = await db.execute({
      sql: `SELECT device_id, label, status, key_epoch, grant_revision, resources_json,
                   operate_expires_at, approved_at, revoked_at, core_sync_pending
            FROM gateway_owner_devices
            WHERE device_id = ?
              AND core_sync_pending = 1
              AND COALESCE(role, 'device') = 'device'
            LIMIT 1`,
      args: [deviceId],
    });
    const row = devRes.rows[0];
    if (!row) return "idle";

    const status: "active" | "revoked" = String(row.status) === "revoked" ? "revoked" : "active";
    const keyEpoch = Number(row.key_epoch);
    const grantRevision = Number(row.grant_revision ?? 1);
    const grantRows = await db.execute({
      sql: "SELECT scope FROM gateway_device_grants WHERE device_id = ?",
      args: [deviceId],
    });
    const scopes = validateRequestedDeviceScopes(grantRows.rows.map((r) => String(r.scope)));
    const resources = parseResourcesJson(row.resources_json);
    const operateExpiresAt =
      typeof row.operate_expires_at === "number" ? row.operate_expires_at : null;
    const updatedAt =
      typeof row.revoked_at === "number"
        ? row.revoked_at
        : Number(row.approved_at ?? 0);
    try {
      await sync.syncDevice({
        deviceId,
        label: String(row.label),
        status,
        keyEpoch,
        grantRevision,
        scopes,
        resources,
        operateExpiresAt,
        updatedAt,
      });
    } catch (error) {
      throw wrapSyncError(error);
    }
    return acknowledgeConfirmedDeviceSync(db, {
      deviceId,
      status,
      keyEpoch,
      grantRevision,
    });
  });
}

export async function reconcilePendingCoreDeviceAuthoritySync(
  db: Client,
  sync: DeviceAuthoritySync | undefined,
): Promise<void> {
  if (!sync) return;
  await reconcilePendingRemoteAccessPolicy(db, sync);

  const devRes = await db.execute({
    sql: `SELECT device_id
          FROM gateway_owner_devices
          WHERE core_sync_pending = 1
            AND COALESCE(role, 'device') = 'device'
          ORDER BY approved_at ASC, device_id ASC`,
    args: [],
  });
  for (const row of devRes.rows) {
    const deviceId = String(row.device_id);
    await reconcileSinglePendingDevice(db, sync, deviceId);
  }
}

export async function updateRemoteAccessPolicy(
  db: Client,
  params: {
    enabled: boolean;
    carrierMode?: RemoteAccessCarrierMode;
    publicUrl?: string | null;
    relayUrl?: string | null;
    relayConsentAccepted?: boolean;
    actorId?: string;
    nexusHome?: string;
    now?: number;
    sync?: DeviceAuthoritySync;
    onLocalCommit?: (state: RemoteAccessPolicyState) => void;
  },
): Promise<RemoteAccessPolicyMutationResult> {
  const now = params.now ?? Date.now();
  if (params.carrierMode !== undefined && !REMOTE_ACCESS_CARRIER_MODES.includes(params.carrierMode)) {
    throw new DeviceStoreError(400, "invalid_carrier_mode", "invalid carrierMode");
  }
  const readOptions = params.nexusHome ? { nexusHome: params.nexusHome } : undefined;

  // Authority reductions (enabled: false) MUST commit locally and retire live streams BEFORE Core sync,
  // and MUST NEVER roll back if Core sync fails or hangs.
  if (!params.enabled) {
    const syncCols = true;
    const tx = await db.transaction("write");
    let committed = false;
    let nextState: RemoteAccessPolicyState | undefined;
    try {
      const current = await readRemoteAccessPolicy(tx, readOptions);
      const nextCarrier = params.carrierMode ?? current.carrierMode;
      const nextPublicUrl =
        params.publicUrl !== undefined
          ? validateOptionalEndpointUrl(params.publicUrl, ["http:", "https:"], "publicUrl")
          : current.publicUrl;
      const explicitRelay =
        params.relayUrl !== undefined
          ? validateOptionalEndpointUrl(params.relayUrl, ["http:", "https:", "ws:", "wss:"], "relayUrl")
          : nextCarrier === "relay"
            ? current.relayUrl
            : null;
      const nextRelayUrl = explicitRelay;
      const canRecordConsent =
        nextCarrier === "relay" && params.relayConsentAccepted === true && nextRelayUrl !== null;
      const nextConsentAt = canRecordConsent ? now : current.relayConsentAt;
      const nextConsentHost = canRecordConsent
        ? new URL(nextRelayUrl).host
        : current.relayConsentHost;
      const nextRevision = current.policyRevision + 1;

      if (syncCols) {
        await tx.execute({
          sql: `INSERT INTO gateway_remote_access_policy
                  (id, enabled, carrier_mode, public_url, relay_url, relay_consent_at, relay_consent_host, chosen_at, policy_revision, core_sync_pending, updated_at)
                VALUES (1, 0, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(id) DO UPDATE SET
                  enabled = excluded.enabled,
                  carrier_mode = excluded.carrier_mode,
                  public_url = excluded.public_url,
                  relay_url = excluded.relay_url,
                  relay_consent_at = excluded.relay_consent_at,
                  relay_consent_host = excluded.relay_consent_host,
                  chosen_at = excluded.chosen_at,
                  policy_revision = excluded.policy_revision,
                  core_sync_pending = excluded.core_sync_pending,
                  updated_at = excluded.updated_at`,
          args: [
            nextCarrier,
            nextPublicUrl,
            nextRelayUrl,
            nextConsentAt,
            nextConsentHost,
            now,
            nextRevision,
            params.sync ? 1 : 0,
            now,
          ],
        });
      } else {
        await tx.execute({
          sql: `INSERT INTO gateway_remote_access_policy
                  (id, enabled, carrier_mode, public_url, relay_url, chosen_at, policy_revision, updated_at)
                VALUES (1, 0, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(id) DO UPDATE SET
                  enabled = excluded.enabled,
                  carrier_mode = excluded.carrier_mode,
                  public_url = excluded.public_url,
                  relay_url = excluded.relay_url,
                  chosen_at = excluded.chosen_at,
                  policy_revision = excluded.policy_revision,
                  updated_at = excluded.updated_at`,
          args: [
            nextCarrier,
            nextPublicUrl,
            nextRelayUrl,
            now,
            nextRevision,
            now,
          ],
        });
      }

      await tx.execute({
        sql: `UPDATE gateway_device_sessions
              SET revoked_at = COALESCE(revoked_at, ?)
              WHERE revoked_at IS NULL`,
        args: [now],
      });
      await tx.execute({
        sql: `UPDATE gateway_credentials
              SET revoked_at = COALESCE(revoked_at, ?)
              WHERE kind = 'device' AND revoked_at IS NULL`,
        args: [now],
      });

      await recordAccessAudit(tx, {
        occurredAt: now,
        eventType: "remote_access.disabled",
        actorKind: "local_admin",
        actorId: params.actorId ?? "local-operator",
        outcome: "ok",
        reason: `carrier=${nextCarrier};rev=${nextRevision}`,
      });

      await tx.commit();
      committed = true;
      nextState = {
        enabled: false,
        carrierMode: nextCarrier,
        publicUrl: nextPublicUrl,
        relayUrl: nextRelayUrl,
        relayConsentAt: nextConsentAt,
        relayConsentHost: nextConsentHost,
        chosenAt: now,
        policyRevision: nextRevision,
        updatedAt: now,
      };
    } finally {
      if (!committed) await tx.rollback().catch(() => undefined);
    }

    const committedState = nextState!;
    params.onLocalCommit?.(committedState);

    if (!params.sync) {
      return committedState;
    }

    try {
      await params.sync.syncPolicy({
        enabled: false,
        policyRevision: committedState.policyRevision,
        updatedAt: now,
      });
      if (syncCols) {
        await db.execute({
          sql: `UPDATE gateway_remote_access_policy
                SET core_sync_pending = CASE WHEN policy_revision = ? THEN 0 ELSE core_sync_pending END,
                    last_synced_policy_revision = MAX(last_synced_policy_revision, ?)
                WHERE id = 1`,
          args: [committedState.policyRevision, committedState.policyRevision],
        });
      }
      await reconcilePendingCoreDeviceAuthoritySync(db, params.sync);
      return { ...committedState, synced: true };
    } catch (error) {
      const warning = error instanceof Error ? error.message : "daemon device authority sync failed";
      await recordAccessAudit(db, {
        occurredAt: now,
        eventType: "remote_access.core_sync_pending",
        actorKind: "local_admin",
        actorId: params.actorId ?? "local-operator",
        outcome: "warn",
        reason: `rev=${committedState.policyRevision};err=${warning.slice(0, 160)}`,
      }).catch(() => undefined);
      notifyCoreDeviceSyncPending(db);
      return { ...committedState, synced: false, coreSyncWarning: warning };
    }
  }

  // Expansion (enabled: true): reconcile pending reductions and fail closed if Core sync rejects.
  await reconcilePendingCoreDeviceAuthoritySync(db, params.sync);
  const syncCols = true;
  const tx = await db.transaction("write");
  let committed = false;
  let nextState: RemoteAccessPolicyState | undefined;
  try {
    const current = await readRemoteAccessPolicy(tx, readOptions);
    const nextCarrier = params.carrierMode ?? (current.carrierMode === "none" ? "direct" : current.carrierMode);
    const nextPublicUrl =
      params.publicUrl !== undefined
        ? validateOptionalEndpointUrl(params.publicUrl, ["http:", "https:"], "publicUrl")
        : current.publicUrl;
    const explicitRelay =
      params.relayUrl !== undefined
        ? validateOptionalEndpointUrl(params.relayUrl, ["http:", "https:", "ws:", "wss:"], "relayUrl")
        : nextCarrier === "relay"
          ? current.relayUrl
          : null;
    const nextRelayUrl =
      params.relayUrl !== undefined
        ? explicitRelay
        : explicitRelay ?? (nextCarrier === "relay" ? resolveDefaultRemoteRelayUrl(process.env, readOptions) : null);

    let nextConsentAt = current.relayConsentAt;
    let nextConsentHost = current.relayConsentHost;
    if (nextCarrier === "relay") {
      if (!nextRelayUrl) {
        throw new DeviceStoreError(400, "relay_url_required", "relayUrl is required when carrierMode is relay");
      }
      const relayHost = new URL(nextRelayUrl).host;
      const hasValidConsentForHost =
        current.relayConsentAt !== null && current.relayConsentHost === relayHost;
      if (params.relayConsentAccepted === true) {
        nextConsentAt = now;
        nextConsentHost = relayHost;
      } else if (!hasValidConsentForHost) {
        throw new DeviceStoreError(
          400,
          "relay_consent_required",
          "explicit relayConsentAccepted=true is required to enable relay mode",
        );
      }
    }
    const nextRevision = current.policyRevision;

    if (syncCols) {
      await tx.execute({
        sql: `INSERT INTO gateway_remote_access_policy
                (id, enabled, carrier_mode, public_url, relay_url, relay_consent_at, relay_consent_host, chosen_at, policy_revision, core_sync_pending, last_synced_policy_revision, updated_at)
              VALUES (1, 1, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?)
              ON CONFLICT(id) DO UPDATE SET
                enabled = excluded.enabled,
                carrier_mode = excluded.carrier_mode,
                public_url = excluded.public_url,
                relay_url = excluded.relay_url,
                relay_consent_at = excluded.relay_consent_at,
                relay_consent_host = excluded.relay_consent_host,
                chosen_at = excluded.chosen_at,
                policy_revision = excluded.policy_revision,
                core_sync_pending = 0,
                last_synced_policy_revision = CASE
                  WHEN ? = 1 THEN MAX(gateway_remote_access_policy.last_synced_policy_revision, excluded.policy_revision)
                  ELSE gateway_remote_access_policy.last_synced_policy_revision
                END,
                updated_at = excluded.updated_at`,
        args: [
          nextCarrier,
          nextPublicUrl,
          nextRelayUrl,
          nextConsentAt,
          nextConsentHost,
          now,
          nextRevision,
          params.sync ? nextRevision : 0,
          now,
          params.sync ? 1 : 0,
        ],
      });
    } else {
      await tx.execute({
        sql: `INSERT INTO gateway_remote_access_policy
                (id, enabled, carrier_mode, public_url, relay_url, chosen_at, policy_revision, updated_at)
              VALUES (1, 1, ?, ?, ?, ?, ?, ?)
              ON CONFLICT(id) DO UPDATE SET
                enabled = excluded.enabled,
                carrier_mode = excluded.carrier_mode,
                public_url = excluded.public_url,
                relay_url = excluded.relay_url,
                chosen_at = excluded.chosen_at,
                policy_revision = excluded.policy_revision,
                updated_at = excluded.updated_at`,
        args: [
          nextCarrier,
          nextPublicUrl,
          nextRelayUrl,
          now,
          nextRevision,
          now,
        ],
      });
    }

    await recordAccessAudit(tx, {
      occurredAt: now,
      eventType: "remote_access.enabled",
      actorKind: "local_admin",
      actorId: params.actorId ?? "local-operator",
      outcome: "ok",
      reason: `carrier=${nextCarrier};rev=${nextRevision}`,
    });

    if (params.sync) {
      try {
        await params.sync.syncPolicy({
          enabled: true,
          policyRevision: nextRevision,
          updatedAt: now,
        });
      } catch (error) {
        throw wrapSyncError(error);
      }
    }

    await tx.commit();
    committed = true;
    nextState = {
      enabled: true,
      carrierMode: nextCarrier,
      publicUrl: nextPublicUrl,
      relayUrl: nextRelayUrl,
      relayConsentAt: nextConsentAt,
      relayConsentHost: nextConsentHost,
      chosenAt: now,
      policyRevision: nextRevision,
      updatedAt: now,
    };
  } finally {
    if (!committed) await tx.rollback().catch(() => undefined);
  }
  params.onLocalCommit?.(nextState!);
  return params.sync ? { ...nextState!, synced: true } : nextState!;
}

async function hasAnyPairedDevice(db: Pick<Client, "execute">): Promise<boolean> {
  try {
    const res = await db.execute(
      "SELECT 1 FROM gateway_owner_devices WHERE COALESCE(role, 'device') = 'device' LIMIT 1",
    );
    return res.rows.length > 0;
  } catch {
    return false;
  }
}

export async function readRemoteAccessPolicy(
  db: Pick<Client, "execute">,
  options: { env?: NodeJS.ProcessEnv; nexusHome?: string } = {},
): Promise<RemoteAccessPolicyState> {
  // Resolve the default relay lazily ONLY when returning an untouched default policy so an
  // unused invalid env/catalog default never blocks reading a saved or paired-device policy.
  const untouchedDefault = (policyRevision = 1, updatedAt = 0): RemoteAccessPolicyState => ({
    enabled: DEFAULT_REMOTE_ACCESS_ENABLED,
    carrierMode: "relay",
    publicUrl: null,
    relayUrl: tryResolveDefaultRemoteRelayUrl(options.env ?? process.env, options),
    relayConsentAt: null,
    relayConsentHost: null,
    chosenAt: null,
    policyRevision,
    updatedAt,
  });

  try {
    let row: Row | undefined;
    try {
      const res = await db.execute(
        "SELECT enabled, carrier_mode, public_url, relay_url, relay_consent_at, relay_consent_host, chosen_at, policy_revision, updated_at FROM gateway_remote_access_policy WHERE id = 1 LIMIT 1",
      );
      row = res.rows[0];
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      if (!/no such column:\s*(?:[a-z_][a-z0-9_]*\.)?chosen_at\b/i.test(msg)) {
        throw err;
      }
      const fallback = await db.execute(
        "SELECT enabled, carrier_mode, public_url, relay_url, relay_consent_at, relay_consent_host, policy_revision, updated_at FROM gateway_remote_access_policy WHERE id = 1 LIMIT 1",
      );
      row = fallback.rows[0];
    }
    if (!row) {
      if (await hasAnyPairedDevice(db)) {
        return {
          enabled: DEFAULT_REMOTE_ACCESS_ENABLED,
          carrierMode: "direct",
          publicUrl: null,
          relayUrl: null,
          relayConsentAt: null,
          relayConsentHost: null,
          chosenAt: 1,
          policyRevision: 1,
          updatedAt: 0,
        };
      }
      return untouchedDefault();
    }
    const enabled = Number(row.enabled) === 1;
    const carrierRaw = String(row.carrier_mode ?? "none");
    const carrierMode: RemoteAccessCarrierMode =
      carrierRaw === "direct" || carrierRaw === "proxy" || carrierRaw === "relay" || carrierRaw === "none"
        ? carrierRaw
        : "direct";
    const publicUrl = typeof row.public_url === "string" && row.public_url.trim() ? row.public_url : null;
    const relayUrl = typeof row.relay_url === "string" && row.relay_url.trim() ? row.relay_url : null;
    const relayConsentAt = typeof row.relay_consent_at === "number" ? row.relay_consent_at : null;
    const relayConsentHost = typeof row.relay_consent_host === "string" ? row.relay_consent_host : null;
    const policyRevision = Number(row.policy_revision ?? 1);
    const updatedAt = Number(row.updated_at ?? 0);
    const rawChosenAt = typeof row.chosen_at === "number" ? row.chosen_at : null;

    if (rawChosenAt !== null) {
      return {
        enabled,
        carrierMode,
        publicUrl,
        relayUrl,
        relayConsentAt,
        relayConsentHost,
        chosenAt: rawChosenAt,
        policyRevision,
        updatedAt,
      };
    }

    const existingConfigured =
      enabled ||
      publicUrl !== null ||
      relayUrl !== null ||
      relayConsentAt !== null ||
      carrierMode !== "none" ||
      (await hasAnyPairedDevice(db));
    if (existingConfigured) {
      return {
        enabled,
        carrierMode,
        publicUrl,
        relayUrl,
        relayConsentAt,
        relayConsentHost,
        chosenAt: updatedAt > 0 ? updatedAt : 1,
        policyRevision,
        updatedAt,
      };
    }

    return untouchedDefault(policyRevision, updatedAt);
  } catch {
    // Fail closed if policy storage cannot be read.
    return {
      enabled: false,
      carrierMode: "direct",
      publicUrl: null,
      relayUrl: null,
      relayConsentAt: null,
      relayConsentHost: null,
      chosenAt: null,
      policyRevision: 1,
      updatedAt: 0,
    };
  }
}

export async function recordAccessAudit(
  db: Pick<Client, "execute">,
  entry: {
    occurredAt: number;
    eventType: string;
    actorKind: string;
    actorId?: string | null;
    deviceId?: string | null;
    targetScope?: string | null;
    outcome: string;
    reason?: string | null;
  },
): Promise<void> {
  await db.execute({
    sql: `INSERT INTO gateway_access_audit
            (id, occurred_at, event_type, actor_kind, actor_id, device_id, target_scope, outcome, reason)
          VALUES (COALESCE((SELECT MAX(id) FROM gateway_access_audit), 0) + 1, ?, ?, ?, ?, ?, ?, ?, ?)`,
    args: [
      entry.occurredAt,
      entry.eventType,
      entry.actorKind,
      entry.actorId ?? null,
      entry.deviceId ?? null,
      entry.targetScope ?? null,
      entry.outcome,
      entry.reason ?? null,
    ],
  });
}

function generateConfirmationCode(): string {
  const digits = String(randomInt(0, 1_000_000)).padStart(6, "0");
  return `${digits.slice(0, 3)}-${digits.slice(3, 6)}`;
}

export async function issueDeviceEnrollment(
  db: Client,
  options: {
    actorId?: string;
    ttlMs?: number;
    now?: number;
    pairingCode?: string;
    confirmationCode?: string;
  } = {},
): Promise<{
  enrollmentId: string;
  pairingCode: string;
  confirmationCode: string;
  expiresAt: number;
  createdAt: number;
}> {
  const now = options.now ?? Date.now();
  const rawTtl = options.ttlMs ?? DEFAULT_ENROLLMENT_TTL_MS;
  if (!Number.isFinite(rawTtl) || rawTtl < MIN_ENROLLMENT_TTL_MS || rawTtl > MAX_ENROLLMENT_TTL_MS) {
    throw new DeviceStoreError(
      400,
      "invalid_enrollment_ttl",
      `ttlMs must be between ${MIN_ENROLLMENT_TTL_MS} and ${MAX_ENROLLMENT_TTL_MS}`,
    );
  }
  const enrollmentId = `denr_${randomUUID()}`;
  const pairingCode = options.pairingCode ?? `nx_pair_${randomBytes(24).toString("base64url")}`;
  const codeHash = sha256Hex(pairingCode);
  const confirmationCode = options.confirmationCode ?? generateConfirmationCode();
  const expiresAt = now + Math.floor(rawTtl);

  const tx = await db.transaction("write");
  let committed = false;
  try {
    await tx.execute({
      sql: `INSERT INTO gateway_device_enrollments
              (enrollment_id, code_hash, confirmation_code, status, expires_at, created_at)
            VALUES (?, ?, ?, 'issued', ?, ?)`,
      args: [enrollmentId, codeHash, confirmationCode, expiresAt, now],
    });
    await recordAccessAudit(tx, {
      occurredAt: now,
      eventType: "enrollment.issued",
      actorKind: "local_admin",
      actorId: options.actorId ?? "local-operator",
      targetScope: "read",
      outcome: "ok",
      reason: enrollmentId,
    });
    await tx.commit();
    committed = true;
  } finally {
    if (!committed) await tx.rollback().catch(() => undefined);
  }

  return {
    enrollmentId,
    pairingCode,
    confirmationCode,
    expiresAt,
    createdAt: now,
  };
}

export async function claimDeviceEnrollment(
  db: Client,
  params: {
    pairingCode: string;
    label: string;
    deviceKind: DeviceKind;
    authKind: DeviceAuthKind;
    publicKeySpkiB64: string;
    credentialId?: string;
    nodeId: string;
    proofSignatureB64?: string;
    proofAssertion?: WebAuthnAssertionInput;
    allowedOrigins: readonly string[];
    allowedRpIds?: readonly string[];
    now?: number;
  },
): Promise<{
  status: "pending_approval";
  enrollmentId: string;
  confirmationCode: string;
  expiresAt: number;
}> {
  const now = params.now ?? Date.now();
  const label = params.label.trim();
  if (!label || label.length > 80) {
    throw new DeviceStoreError(400, "invalid_device_label", "label must be 1..80 characters");
  }
  if (!DEVICE_KINDS.includes(params.deviceKind)) {
    throw new DeviceStoreError(400, "invalid_device_kind", "invalid deviceKind");
  }
  if (!DEVICE_AUTH_KINDS.includes(params.authKind)) {
    throw new DeviceStoreError(400, "invalid_auth_kind", "invalid authKind");
  }
  if ((params.deviceKind === "browser" || params.deviceKind === "phone") && params.authKind === "ed25519") {
    await recordAccessAudit(db, {
      occurredAt: now,
      eventType: "enrollment.claim_denied",
      actorKind: "remote_device_candidate",
      outcome: "denied",
      reason: "browser_webauthn_required",
    });
    throw new DeviceStoreError(
      400,
      "browser_webauthn_required",
      `${params.deviceKind} devices require hardware-backed WebAuthn (webauthn_es256); ed25519 is only allowed for desktop devices`,
    );
  }
  const pairingCode = params.pairingCode.trim();
  if (!pairingCode) {
    throw new DeviceStoreError(400, "invalid_pairing_code", "pairingCode is required");
  }

  let normalizedPublicKey: string;
  try {
    normalizedPublicKey = normalizeAndValidateDevicePublicKey(
      params.authKind,
      params.publicKeySpkiB64,
    ).spkiB64;
  } catch (error) {
    await recordAccessAudit(db, {
      occurredAt: now,
      eventType: "enrollment.claim_denied",
      actorKind: "remote_device_candidate",
      outcome: "denied",
      reason: error instanceof Error ? error.message : "invalid_public_key",
    });
    throw new DeviceStoreError(
      400,
      "invalid_public_key",
      error instanceof Error ? error.message : "invalid device public key",
    );
  }

  const codeHash = sha256Hex(pairingCode);
  const existing = await db.execute({
    sql: `SELECT enrollment_id, confirmation_code, status, expires_at
          FROM gateway_device_enrollments
          WHERE code_hash = ?
          LIMIT 1`,
    args: [codeHash],
  });
  const row = existing.rows[0];
  if (!row) {
    await recordAccessAudit(db, {
      occurredAt: now,
      eventType: "enrollment.claim_denied",
      actorKind: "remote_device_candidate",
      outcome: "denied",
      reason: "invalid_pairing_code",
    });
    throw new DeviceStoreError(401, "invalid_pairing_code", "invalid pairing code");
  }

  const enrollmentId = String(row.enrollment_id);
  const status = String(row.status);
  const expiresAt = Number(row.expires_at);
  const confirmationCode = String(row.confirmation_code);

  if (status !== "issued") {
    await recordAccessAudit(db, {
      occurredAt: now,
      eventType: "enrollment.claim_denied",
      actorKind: "remote_device_candidate",
      outcome: "denied",
      reason: `enrollment_status_${status}`,
    });
    throw new DeviceStoreError(409, "pairing_code_already_used", "pairing code has already been used");
  }

  if (expiresAt <= now) {
    await db.execute({
      sql: "UPDATE gateway_device_enrollments SET status = 'expired', resolved_at = ? WHERE enrollment_id = ? AND status = 'issued'",
      args: [now, enrollmentId],
    });
    await recordAccessAudit(db, {
      occurredAt: now,
      eventType: "enrollment.claim_denied",
      actorKind: "remote_device_candidate",
      outcome: "denied",
      reason: "pairing_code_expired",
    });
    throw new DeviceStoreError(410, "pairing_code_expired", "pairing code has expired");
  }

  const pop = verifyEnrollmentProof({
    authKind: params.authKind,
    publicKeySpkiB64: normalizedPublicKey,
    nodeId: params.nodeId,
    enrollmentCode: pairingCode,
    proofSignatureB64: params.proofSignatureB64,
    proofAssertion: params.proofAssertion,
    allowedOrigins: params.allowedOrigins,
    allowedRpIds: params.allowedRpIds,
  });
  if (!pop.ok) {
    await recordAccessAudit(db, {
      occurredAt: now,
      eventType: "enrollment.claim_denied",
      actorKind: "remote_device_candidate",
      outcome: "denied",
      reason: pop.reason,
    });
    const code = SPECIFIC_WEBAUTHN_FAILURE_CODES.has(pop.reason)
      ? pop.reason
      : "invalid_proof_of_possession";
    throw new DeviceStoreError(401, code, `proof of possession failed: ${pop.reason}`);
  }

  const claimRes = await db.execute({
    sql: `UPDATE gateway_device_enrollments
          SET status = 'claimed',
              label = ?,
              device_kind = ?,
              auth_kind = ?,
              public_key_spki_b64 = ?,
              credential_id = ?,
              claimed_at = ?
          WHERE enrollment_id = ?
            AND status = 'issued'
            AND expires_at > ?`,
    args: [
      label,
      params.deviceKind,
      params.authKind,
      normalizedPublicKey,
      params.credentialId?.trim() || null,
      now,
      enrollmentId,
      now,
    ],
  });
  if (claimRes.rowsAffected !== 1) {
    throw new DeviceStoreError(409, "pairing_code_already_used", "pairing code is no longer available");
  }
  await recordAccessAudit(db, {
    occurredAt: now,
    eventType: "enrollment.claimed",
    actorKind: "remote_device_candidate",
    outcome: "ok",
    reason: enrollmentId,
  });

  return {
    status: "pending_approval",
    enrollmentId,
    confirmationCode,
    expiresAt,
  };
}

export async function approveDeviceEnrollment(
  db: Client,
  params: {
    enrollmentId: string;
    confirmationCode: string;
    keyEpoch: number;
    role?: DeviceRole;
    ownerAgentId?: string | null;
    ownerName?: string;
    scopes?: unknown;
    resources?: unknown;
    operateTtlMs?: number;
    actorId?: string;
    now?: number;
    sync?: DeviceAuthoritySync;
  },
): Promise<{ device: OwnerDeviceRecord; grants: DeviceScope[] }> {
  const role: DeviceRole = params.role === "owner" ? "owner" : "device";
  const ownerName =
    role === "owner" ? (params.ownerName?.trim().slice(0, 80) || "Owner") : null;
  const ownerAgentId = role === "owner" ? (params.ownerAgentId?.trim() || null) : null;
  const now = params.now ?? Date.now();
  const confirmationCode = params.confirmationCode.trim();
  if (!confirmationCode) {
    throw new DeviceStoreError(400, "confirmation_code_required", "confirmationCode is required");
  }

  const hasExplicitGrantParams =
    params.scopes !== undefined ||
    params.resources !== undefined ||
    params.operateTtlMs !== undefined;
  if (role === "owner" && hasExplicitGrantParams) {
    throw new DeviceStoreError(
      400,
      "owner_grants_immutable",
      "cannot specify or restrict grants when approving an owner passkey",
    );
  }

  let initialGrants: DeviceScope[];
  let initialResources: DeviceResourceSelection;
  let initialOperateExpiresAt: number | null;
  if (role === "owner") {
    initialGrants = ["read", "message", "operate"];
    initialResources = emptyDeviceResources();
    initialOperateExpiresAt = null;
  } else {
    initialGrants =
      params.scopes !== undefined ? validateRequestedDeviceScopes(params.scopes) : [];
    if (params.resources !== undefined) {
      try {
        initialResources = normalizeDeviceResources(params.resources);
      } catch (error) {
        if (error instanceof DeviceCryptoError) {
          throw new DeviceStoreError(400, error.code, error.message);
        }
        throw new DeviceStoreError(400, "invalid_device_resources", "invalid device resources");
      }
    } else {
      initialResources = emptyDeviceResources();
    }
    initialOperateExpiresAt = null;
    if (initialGrants.includes("operate")) {
      const ttl = params.operateTtlMs ?? MAX_OPERATE_GRANT_TTL_MS;
      if (!Number.isFinite(ttl) || ttl <= 0 || ttl > MAX_OPERATE_GRANT_TTL_MS) {
        throw new DeviceStoreError(
          400,
          "invalid_operate_ttl",
          `operateTtlMs must be between 1ms and ${MAX_OPERATE_GRANT_TTL_MS}ms (24h)`,
        );
      }
      initialOperateExpiresAt = now + Math.floor(ttl);
    } else if (
      params.operateTtlMs !== undefined &&
      (!Number.isFinite(params.operateTtlMs) ||
        params.operateTtlMs <= 0 ||
        params.operateTtlMs > MAX_OPERATE_GRANT_TTL_MS)
    ) {
      throw new DeviceStoreError(
        400,
        "invalid_operate_ttl",
        `operateTtlMs must be between 1ms and ${MAX_OPERATE_GRANT_TTL_MS}ms (24h)`,
      );
    }
  }
  const res = await db.execute({
    sql: `SELECT enrollment_id, confirmation_code, label, device_kind, auth_kind,
                 public_key_spki_b64, credential_id, status, expires_at
          FROM gateway_device_enrollments
          WHERE enrollment_id = ?
          LIMIT 1`,
    args: [params.enrollmentId],
  });
  const row = res.rows[0];
  if (!row) {
    throw new DeviceStoreError(404, "enrollment_not_found", "enrollment not found");
  }
  const status = String(row.status);
  if (status !== "claimed") {
    throw new DeviceStoreError(
      409,
      "enrollment_not_claimed",
      `enrollment cannot be approved in status ${status}`,
    );
  }
  if (Number(row.expires_at) <= now) {
    await db.execute({
      sql: "UPDATE gateway_device_enrollments SET status = 'expired', resolved_at = ? WHERE enrollment_id = ? AND status = 'claimed'",
      args: [now, params.enrollmentId],
    });
    throw new DeviceStoreError(410, "enrollment_expired", "enrollment has expired");
  }
  if (!timingSafeEqualString(String(row.confirmation_code), confirmationCode)) {
    await recordAccessAudit(db, {
      occurredAt: now,
      eventType: "enrollment.approve_denied",
      actorKind: "local_admin",
      actorId: params.actorId ?? "local-operator",
      outcome: "denied",
      reason: "confirmation_code_mismatch",
    });
    throw new DeviceStoreError(403, "confirmation_code_mismatch", "confirmation code does not match");
  }

  // Sign-up before pairing: with no owner, the Gateway cannot know whose device this is. The
  // owner's own first passkey (phone QR, approved as role "owner") is the sign-up and stays open.
  if (REQUIRE_SIGNUP_BEFORE_PAIRING && role === "device" && !(await getOwnerEnrollmentSummary(db)).ownerEnrolled) {
    throw new DeviceStoreError(
      409,
      "owner_signup_required",
      "sign up as the owner before pairing a device",
    );
  }

  const label = String(row.label ?? "");
  const deviceKind = String(row.device_kind ?? "") as DeviceKind;
  const authKind = String(row.auth_kind ?? "") as DeviceAuthKind;
  const publicKeySpkiB64 = String(row.public_key_spki_b64 ?? "");
  const credentialId = typeof row.credential_id === "string" ? row.credential_id : null;
  if (role === "owner" && (authKind !== "webauthn_es256" || !credentialId?.trim())) {
    throw new DeviceStoreError(
      400,
      "owner_webauthn_required",
      "owner approval requires a WebAuthn passkey credential",
    );
  }
  const fingerprint = normalizeAndValidateDevicePublicKey(authKind, publicKeySpkiB64).fingerprint;

  const deviceId = `dev_${randomUUID()}`;
  const needsInitialCoreSync = Boolean(params.sync && role === "device");

  // Atomic dependent batch FIRST (before Core sync): every child INSERT (device, grants, audit)
  // is gated on our exact enrollment CAS winning (`status = 'approved' AND approved_device_id = ?`),
  // and `db.batch` returns real `rowsAffected` on BOTH `PluginDbClientAdapter` and libSQL.
  // Always writes required production columns `core_sync_pending` and `last_synced_grant_revision`
  // unconditionally (never infers an older schema on probe error).
  const approvalGuardSql =
    "EXISTS (SELECT 1 FROM gateway_device_enrollments WHERE enrollment_id = ? AND status = 'approved' AND approved_device_id = ?)";
  const insertDeviceStatement: InStatement = {
    sql: `INSERT INTO gateway_owner_devices
            (device_id, label, role, owner_agent_id, owner_name, device_kind, auth_kind, public_key_spki_b64, credential_id,
             key_epoch, status, grant_revision, resources_json, operate_expires_at, created_at, approved_at,
             core_sync_pending, last_synced_grant_revision)
          SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'active', 1, ?, ?, ?, ?, ?, ?
          WHERE ${approvalGuardSql}`,
    args: [
      deviceId,
      label,
      role,
      ownerAgentId,
      ownerName,
      deviceKind,
      authKind,
      publicKeySpkiB64,
      credentialId,
      params.keyEpoch,
      JSON.stringify(initialResources),
      initialOperateExpiresAt,
      now,
      now,
      needsInitialCoreSync ? 1 : 0,
      needsInitialCoreSync ? 0 : 1,
      params.enrollmentId,
      deviceId,
    ],
  };
  const statements: InStatement[] = [
    {
      sql: `UPDATE gateway_device_enrollments
            SET status = 'approved',
                resolved_at = ?,
                approved_device_id = ?
            WHERE enrollment_id = ?
              AND status = 'claimed'
              AND expires_at > ?`,
      args: [now, deviceId, params.enrollmentId, now],
    },
    insertDeviceStatement,
    ...initialGrants.map(
      (scope): InStatement => ({
        sql: `INSERT INTO gateway_device_grants (device_id, scope, granted_at, updated_at)
              SELECT ?, ?, ?, ?
              WHERE ${approvalGuardSql}`,
        args: [deviceId, scope, now, now, params.enrollmentId, deviceId],
      }),
    ),
    {
      sql: `INSERT INTO gateway_access_audit
              (id, occurred_at, event_type, actor_kind, actor_id, device_id, target_scope, outcome, reason)
            SELECT COALESCE((SELECT MAX(id) FROM gateway_access_audit), 0) + 1,
                   ?, 'enrollment.approved', 'local_admin', ?, ?, ?, 'ok', ?
            WHERE ${approvalGuardSql}`,
      args: [
        now,
        params.actorId ?? "local-operator",
        deviceId,
        initialGrants.join(","),
        params.enrollmentId,
        params.enrollmentId,
        deviceId,
      ],
    },
  ];
  let batchRes;
  try {
    batchRes = await db.batch(statements, "write");
  } catch (error) {
    // D6/D7: Route ANY uncertain commit unconditionally through automatic durable reread/retry,
    // even if an immediate reread would fail with SQLITE_BUSY or precede a late commit.
    if (needsInitialCoreSync) {
      notifyCoreDeviceSyncPending(db, deviceId);
    }
    throw error;
  }
  if ((batchRes[0]?.rowsAffected ?? 0) !== 1) {
    throw new DeviceStoreError(409, "enrollment_not_claimed", "enrollment state changed concurrently");
  }

  // Only the winning CAS publishes active authority to Core, under shared per-device in-flight
  // ownership so concurrent recovery/reconcile coalesces instead of duplicating the RPC.
  if (needsInitialCoreSync) {
    let ackOutcome: "confirmed" | "more_work";
    try {
      ackOutcome = await runWithSharedDeviceSyncFlight(deviceId, async () => {
        // Reread current durable state under shared ownership before calling Core:
        // if automatic recovery already won and confirmed rev=1 (or revocation superseded it),
        // avoid issuing a duplicate or stale Core `syncDevice` RPC.
        const currentRes = await db.execute({
          sql: `SELECT status, key_epoch, grant_revision, core_sync_pending, last_synced_grant_revision
                FROM gateway_owner_devices
                WHERE device_id = ?
                LIMIT 1`,
          args: [deviceId],
        });
        const cur = currentRes.rows[0];
        if (!cur) {
          throw new DeviceStoreError(
            500,
            "device_missing_during_sync_ack",
            `device ${deviceId} missing before Core sync`,
          );
        }
        const curStatus = String(cur.status);
        const curKeyEpoch = Number(cur.key_epoch);
        const curRev = Number(cur.grant_revision);
        const curPending = requireFiniteSyncColumn(cur as Record<string, unknown>, "core_sync_pending");
        const curSynced = requireFiniteSyncColumn(
          cur as Record<string, unknown>,
          "last_synced_grant_revision",
        );
        if (
          curStatus === "active" &&
          curKeyEpoch === params.keyEpoch &&
          curRev === 1 &&
          curPending === 0 &&
          curSynced >= 1
        ) {
          return "confirmed";
        }
        if (curStatus !== "active" || curKeyEpoch !== params.keyEpoch || curRev !== 1) {
          return "more_work";
        }
        await params.sync!.syncDevice({
          deviceId,
          label,
          status: "active",
          keyEpoch: params.keyEpoch,
          grantRevision: 1,
          scopes: initialGrants,
          resources: initialResources,
          operateExpiresAt: initialOperateExpiresAt,
          updatedAt: now,
        });
        return acknowledgeConfirmedDeviceSync(db, {
          deviceId,
          status: "active",
          keyEpoch: params.keyEpoch,
          grantRevision: 1,
        });
      });
    } catch (error) {
      await recordAccessAudit(db, {
        occurredAt: now,
        eventType: "device.core_sync_pending",
        actorKind: "local_admin",
        actorId: params.actorId ?? "local-operator",
        deviceId,
        targetScope: initialGrants.join(","),
        outcome: "denied",
        reason: error instanceof Error ? error.message : "device_authority_sync_failed",
      }).catch(() => undefined);
      notifyCoreDeviceSyncPending(db, deviceId);
      throw wrapSyncError(error);
    }
    if (ackOutcome !== "confirmed") {
      // D9: Concurrent revocation or newer pending revision won while initial sync was in flight.
      notifyCoreDeviceSyncPending(db, deviceId);
      throw new DeviceStoreError(
        409,
        "device_state_changed_during_approval",
        "device state changed concurrently before approval confirmation",
      );
    }
  }

  const createdDevice: OwnerDeviceRecord = {
    deviceId,
    label,
    role,
    ownerName,
    deviceKind,
    authKind,
    publicKeySpkiB64,
    publicKeyFingerprint: fingerprint,
    credentialId,
    keyEpoch: params.keyEpoch,
    grantRevision: 1,
    status: "active",
    scopes: initialGrants,
    resources: initialResources,
    operateExpiresAt: initialOperateExpiresAt,
    createdAt: now,
    approvedAt: now,
    lastSeenAt: null,
    revokedAt: null,
    revokedReason: null,
  };

  return { device: createdDevice, grants: [...initialGrants] };
}

export async function refuseDeviceEnrollment(
  db: Client,
  params: {
    enrollmentId: string;
    actorId?: string;
    reason?: string;
    now?: number;
  },
): Promise<{ enrollmentId: string; status: "refused" }> {
  const now = params.now ?? Date.now();
  const res = await db.execute({
    sql: `UPDATE gateway_device_enrollments
          SET status = 'refused', resolved_at = ?
          WHERE enrollment_id = ?
            AND status IN ('issued', 'claimed')`,
    args: [now, params.enrollmentId],
  });
  if (res.rowsAffected !== 1) {
    const check = await db.execute({
      sql: "SELECT status FROM gateway_device_enrollments WHERE enrollment_id = ? LIMIT 1",
      args: [params.enrollmentId],
    });
    if (check.rows.length === 0) {
      throw new DeviceStoreError(404, "enrollment_not_found", "enrollment not found");
    }
    throw new DeviceStoreError(
      409,
      "enrollment_already_resolved",
      `enrollment already in status ${String(check.rows[0]!.status)}`,
    );
  }
  await recordAccessAudit(db, {
    occurredAt: now,
    eventType: "enrollment.refused",
    actorKind: "local_admin",
    actorId: params.actorId ?? "local-operator",
    outcome: "ok",
    reason: params.reason ?? params.enrollmentId,
  });
  return { enrollmentId: params.enrollmentId, status: "refused" };
}

export type DeviceEnrollmentStatusResult =
  | { status: "pending_approval" | "refused" | "expired"; enrollmentId: string; expiresAt: number }
  | {
      status: "approved";
      enrollmentId: string;
      expiresAt: number;
      deviceId: string;
      keyEpoch: number;
      nodeId: string;
    };

export async function getDeviceEnrollmentStatus(
  db: Client,
  params: {
    enrollmentId: string;
    publicKeyFingerprint: string;
    nodeId: string;
    keyEpoch: number;
    now?: number;
  },
): Promise<DeviceEnrollmentStatusResult> {
  const now = params.now ?? Date.now();
  const enrollmentId = params.enrollmentId.trim();
  const candidateFingerprint = params.publicKeyFingerprint.trim().toLowerCase();
  if (!enrollmentId || !candidateFingerprint) {
    throw new DeviceStoreError(404, "enrollment_not_found", "enrollment not found");
  }

  const res = await db.execute({
    sql: `SELECT enrollment_id, auth_kind, public_key_spki_b64, status, expires_at, approved_device_id
          FROM gateway_device_enrollments
          WHERE enrollment_id = ?
          LIMIT 1`,
    args: [enrollmentId],
  });
  const row = res.rows[0];
  if (!row || typeof row.auth_kind !== "string" || typeof row.public_key_spki_b64 !== "string") {
    throw new DeviceStoreError(404, "enrollment_not_found", "enrollment not found");
  }

  let actualFingerprint: string;
  try {
    actualFingerprint = normalizeAndValidateDevicePublicKey(
      row.auth_kind as DeviceAuthKind,
      row.public_key_spki_b64,
    ).fingerprint;
  } catch {
    throw new DeviceStoreError(404, "enrollment_not_found", "enrollment not found");
  }

  if (!timingSafeEqualString(actualFingerprint, candidateFingerprint)) {
    throw new DeviceStoreError(404, "enrollment_not_found", "enrollment not found");
  }

  let status = String(row.status);
  const expiresAt = Number(row.expires_at);
  if (status === "claimed" && expiresAt <= now) {
    await db.execute({
      sql: "UPDATE gateway_device_enrollments SET status = 'expired', resolved_at = ? WHERE enrollment_id = ? AND status = 'claimed'",
      args: [now, enrollmentId],
    });
    status = "expired";
  }

  if (status === "approved") {
    if (typeof row.approved_device_id !== "string" || !row.approved_device_id) {
      throw new DeviceStoreError(
        500,
        "approved_device_missing",
        "approved enrollment is missing linked device_id",
      );
    }
    const devSyncRes = await db.execute({
      sql: `SELECT device_id, COALESCE(role, 'device') AS role, status, core_sync_pending, last_synced_grant_revision
            FROM gateway_owner_devices
            WHERE device_id = ?
            LIMIT 1`,
      args: [row.approved_device_id],
    });
    const devRow = devSyncRes.rows[0] as Record<string, unknown> | undefined;
    if (!devRow) {
      throw new DeviceStoreError(
        500,
        "approved_device_missing",
        "approved enrollment linked device not found",
      );
    }
    if (String(devRow.status) !== "active") {
      throw new DeviceStoreError(403, "device_not_active", "device is not active");
    }
    if (assertDeviceSyncStateAndCheckPending(devRow)) {
      return { status: "pending_approval", enrollmentId, expiresAt };
    }
    return {
      status: "approved",
      enrollmentId,
      expiresAt,
      deviceId: row.approved_device_id,
      keyEpoch: params.keyEpoch,
      nodeId: params.nodeId,
    };
  }
  if (status === "claimed") {
    return { status: "pending_approval", enrollmentId, expiresAt };
  }
  if (status === "refused") {
    return { status: "refused", enrollmentId, expiresAt };
  }
  return { status: "expired", enrollmentId, expiresAt };
}

interface GrantSnapshot {
  scopes: DeviceScope[];
  resources: DeviceResourceSelection;
  operateExpiresAt: number | null;
}

function analyzeGrantDiff(prev: GrantSnapshot, next: GrantSnapshot) {
  const prevScopeSet = new Set(prev.scopes);
  const nextScopeSet = new Set(next.scopes);
  const prevAgents = new Set(prev.resources.agentIds);
  const nextAgents = new Set(next.resources.agentIds);
  const prevThreads = new Set(prev.resources.threadIds);
  const nextThreads = new Set(next.resources.threadIds);
  const prevProjects = new Set(prev.resources.projectIds);
  const nextProjects = new Set(next.resources.projectIds);
  const prevActions = new Set(prev.resources.operateActions);
  const nextActions = new Set(next.resources.operateActions);
  const prevDenyAgents = new Set(prev.resources.denyAgentIds);
  const nextDenyAgents = new Set(next.resources.denyAgentIds);
  const prevDenyThreads = new Set(prev.resources.denyThreadIds);
  const nextDenyThreads = new Set(next.resources.denyThreadIds);

  const projectIdsReduced =
    (prev.resources.projectIds.length === 0 && next.resources.projectIds.length > 0) ||
    prev.resources.projectIds.some((id) => !nextProjects.has(id));
  const projectIdsExpanded =
    (prev.resources.projectIds.length > 0 && next.resources.projectIds.length === 0) ||
    (prev.resources.projectIds.length > 0 &&
      next.resources.projectIds.some((id) => !prevProjects.has(id)));

  const operateShortened =
    prevScopeSet.has("operate") &&
    nextScopeSet.has("operate") &&
    prev.operateExpiresAt !== null &&
    (next.operateExpiresAt === null || next.operateExpiresAt < prev.operateExpiresAt);
  const operateExtended =
    nextScopeSet.has("operate") &&
    (!prevScopeSet.has("operate") ||
      (prev.operateExpiresAt !== null &&
        next.operateExpiresAt !== null &&
        next.operateExpiresAt > prev.operateExpiresAt) ||
      (prev.operateExpiresAt === null && next.operateExpiresAt !== null));

  const hasReduction =
    prev.scopes.some((s) => !nextScopeSet.has(s)) ||
    prev.resources.agentIds.some((id) => !nextAgents.has(id)) ||
    prev.resources.threadIds.some((id) => !nextThreads.has(id)) ||
    prev.resources.operateActions.some((a) => !nextActions.has(a)) ||
    next.resources.denyAgentIds.some((id) => !prevDenyAgents.has(id)) ||
    next.resources.denyThreadIds.some((id) => !prevDenyThreads.has(id)) ||
    projectIdsReduced ||
    operateShortened;

  const hasExpansion =
    next.scopes.some((s) => !prevScopeSet.has(s)) ||
    next.resources.agentIds.some((id) => !prevAgents.has(id)) ||
    next.resources.threadIds.some((id) => !prevThreads.has(id)) ||
    next.resources.operateActions.some((a) => !prevActions.has(a)) ||
    prev.resources.denyAgentIds.some((id) => !nextDenyAgents.has(id)) ||
    prev.resources.denyThreadIds.some((id) => !nextDenyThreads.has(id)) ||
    projectIdsExpanded ||
    operateExtended;

  const rawReducedProjectIds =
    prev.resources.projectIds.length === 0
      ? [...next.resources.projectIds]
      : next.resources.projectIds.length === 0
        ? [...prev.resources.projectIds]
        : prev.resources.projectIds.filter((id) => nextProjects.has(id));
  // Empty projectIds means "all projects", so disjoint non-empty project sets must clear scopes
  // in Phase 1 rather than committing an empty projectIds list that widens access.
  const disjointProjects =
    prev.resources.projectIds.length > 0 &&
    next.resources.projectIds.length > 0 &&
    rawReducedProjectIds.length === 0;
  const reducedScopes = disjointProjects
    ? []
    : ALLOWED_DEVICE_SCOPES.filter(
        (s) => prevScopeSet.has(s) && nextScopeSet.has(s),
      );
  const reducedResources: DeviceResourceSelection = {
    agentIds: prev.resources.agentIds.filter((id) => nextAgents.has(id)),
    threadIds: prev.resources.threadIds.filter((id) => nextThreads.has(id)),
    projectIds: disjointProjects ? [...prev.resources.projectIds] : rawReducedProjectIds,
    operateActions: prev.resources.operateActions.filter((a) => nextActions.has(a)),
    denyAgentIds: [...new Set([...prev.resources.denyAgentIds, ...next.resources.denyAgentIds])],
    denyThreadIds: [...new Set([...prev.resources.denyThreadIds, ...next.resources.denyThreadIds])],
  };
  let reducedOperateExpiresAt: number | null = null;
  if (reducedScopes.includes("operate")) {
    if (prev.operateExpiresAt !== null && next.operateExpiresAt !== null) {
      reducedOperateExpiresAt = Math.min(prev.operateExpiresAt, next.operateExpiresAt);
    } else {
      reducedOperateExpiresAt = prev.operateExpiresAt;
    }
  }

  return {
    hasReduction,
    hasExpansion,
    reducedOnly: {
      scopes: reducedScopes,
      resources: reducedResources,
      operateExpiresAt: reducedOperateExpiresAt,
    } satisfies GrantSnapshot,
  };
}

async function applyDeviceGrantSnapshotTx(
  db: Client,
  params: {
    deviceId: string;
    snapshot: GrantSnapshot;
    actorId?: string;
    now: number;
    markCoreSyncPending: boolean;
    syncBeforeCommit?: DeviceAuthoritySync;
    syncCols: boolean;
  },
): Promise<{
  label: string;
  keyEpoch: number;
  grantRevision: number;
  policyRevision: number;
  snapshot: GrantSnapshot;
}> {
  const tx = await db.transaction("write");
  let committed = false;
  let label = "";
  let keyEpoch = 1;
  let nextGrantRevision = 1;
  let policyRevision = 1;
  try {
    const existing = await tx.execute({
      sql: "SELECT label, status, key_epoch, grant_revision FROM gateway_owner_devices WHERE device_id = ? LIMIT 1",
      args: [params.deviceId],
    });
    if (existing.rows.length === 0) {
      throw new DeviceStoreError(404, "device_not_found", "device not found");
    }
    const devRow = existing.rows[0]!;
    if (String(devRow.status) !== "active") {
      throw new DeviceStoreError(409, "device_revoked", "cannot update grants on a revoked device");
    }
    label = String(devRow.label);
    keyEpoch = Number(devRow.key_epoch);
    nextGrantRevision = Number(devRow.grant_revision ?? 1) + 1;

    const currentRows = await tx.execute({
      sql: "SELECT scope FROM gateway_device_grants WHERE device_id = ?",
      args: [params.deviceId],
    });
    const currentSet = new Set(currentRows.rows.map((r) => String(r.scope)));
    const desiredSet = new Set<string>(params.snapshot.scopes);

    const policy = await readRemoteAccessPolicy(tx);
    policyRevision = policy.policyRevision;

    if (params.syncCols) {
      await tx.execute({
        sql: `UPDATE gateway_owner_devices
              SET grant_revision = ?,
                  resources_json = ?,
                  operate_expires_at = ?,
                  core_sync_pending = ?,
                  last_synced_grant_revision = CASE
                    WHEN ? = 1 THEN MAX(last_synced_grant_revision, ?)
                    ELSE last_synced_grant_revision
                  END
              WHERE device_id = ?`,
        args: [
          nextGrantRevision,
          JSON.stringify(params.snapshot.resources),
          params.snapshot.operateExpiresAt,
          params.markCoreSyncPending ? 1 : 0,
          params.syncBeforeCommit ? 1 : 0,
          nextGrantRevision,
          params.deviceId,
        ],
      });
    } else {
      await tx.execute({
        sql: `UPDATE gateway_owner_devices
              SET grant_revision = ?,
                  resources_json = ?,
                  operate_expires_at = ?
              WHERE device_id = ?`,
        args: [
          nextGrantRevision,
          JSON.stringify(params.snapshot.resources),
          params.snapshot.operateExpiresAt,
          params.deviceId,
        ],
      });
    }

    for (const current of currentSet) {
      if (!desiredSet.has(current)) {
        await tx.execute({
          sql: "DELETE FROM gateway_device_grants WHERE device_id = ? AND scope = ?",
          args: [params.deviceId, current],
        });
      }
    }
    for (const scope of params.snapshot.scopes) {
      if (currentSet.has(scope)) {
        await tx.execute({
          sql: "UPDATE gateway_device_grants SET updated_at = ? WHERE device_id = ? AND scope = ?",
          args: [params.now, params.deviceId, scope],
        });
      } else {
        await tx.execute({
          sql: "INSERT INTO gateway_device_grants (device_id, scope, granted_at, updated_at) VALUES (?, ?, ?, ?)",
          args: [params.deviceId, scope, params.now, params.now],
        });
      }
    }

    await recordAccessAudit(tx, {
      occurredAt: params.now,
      eventType: "device.grants_updated",
      actorKind: "local_admin",
      actorId: params.actorId ?? "local-operator",
      deviceId: params.deviceId,
      targetScope: params.snapshot.scopes.join(",") || "none",
      outcome: "ok",
      reason: `grant_rev=${nextGrantRevision}`,
    });

    if (params.syncBeforeCommit) {
      try {
        await params.syncBeforeCommit.syncDevice({
          deviceId: params.deviceId,
          label,
          status: "active",
          keyEpoch,
          grantRevision: nextGrantRevision,
          scopes: params.snapshot.scopes,
          resources: params.snapshot.resources,
          operateExpiresAt: params.snapshot.operateExpiresAt,
          updatedAt: params.now,
        });
      } catch (error) {
        throw wrapSyncError(error);
      }
    }

    try {
      await tx.commit();
      committed = true;
    } catch (commitError) {
      if (params.markCoreSyncPending) {
        notifyCoreDeviceSyncPending(db, params.deviceId);
      }
      throw commitError;
    }
  } finally {
    if (!committed) await tx.rollback().catch(() => undefined);
  }

  return {
    label,
    keyEpoch,
    grantRevision: nextGrantRevision,
    policyRevision,
    snapshot: params.snapshot,
  };
}

export async function updateDeviceGrants(
  db: Client,
  params: {
    deviceId: string;
    scopes: unknown;
    resources?: unknown;
    operateTtlMs?: number;
    actorId?: string;
    now?: number;
    sync?: DeviceAuthoritySync;
    onLocalCommit?: (result: UpdateDeviceGrantsResult) => void;
  },
): Promise<UpdateDeviceGrantsResult> {
  const scopes = validateRequestedDeviceScopes(params.scopes);
  const now = params.now ?? Date.now();
  let explicitResources: DeviceResourceSelection | undefined;
  if (params.resources !== undefined) {
    try {
      explicitResources = normalizeDeviceResources(params.resources);
    } catch (error) {
      if (error instanceof DeviceCryptoError) {
        throw new DeviceStoreError(400, error.code, error.message);
      }
      throw new DeviceStoreError(400, "invalid_device_resources", "invalid device resources");
    }
  }

  let operateExpiresAt: number | null = null;
  if (scopes.includes("operate")) {
    const ttl = params.operateTtlMs ?? MAX_OPERATE_GRANT_TTL_MS;
    if (!Number.isFinite(ttl) || ttl <= 0 || ttl > MAX_OPERATE_GRANT_TTL_MS) {
      throw new DeviceStoreError(
        400,
        "invalid_operate_ttl",
        `operateTtlMs must be between 1ms and ${MAX_OPERATE_GRANT_TTL_MS}ms (24h)`,
      );
    }
    operateExpiresAt = now + Math.floor(ttl);
  }

  const existing = await db.execute({
    sql: "SELECT COALESCE(role, 'device') AS role, status, resources_json, operate_expires_at FROM gateway_owner_devices WHERE device_id = ? LIMIT 1",
    args: [params.deviceId],
  });
  if (existing.rows.length === 0) {
    throw new DeviceStoreError(404, "device_not_found", "device not found");
  }
  const devRow = existing.rows[0]!;
  if (String(devRow.role ?? "device") === "owner") {
    throw new DeviceStoreError(403, "owner_grants_immutable", "cannot restrict or modify grants on an owner passkey");
  }
  if (String(devRow.status) !== "active") {
    throw new DeviceStoreError(409, "device_revoked", "cannot update grants on a revoked device");
  }
  const prevResources = parseResourcesJson(devRow.resources_json);
  const nextResources = explicitResources ?? prevResources;
  const prevOperateExpiresAt =
    typeof devRow.operate_expires_at === "number" ? devRow.operate_expires_at : null;
  const currentGrantRows = await db.execute({
    sql: "SELECT scope FROM gateway_device_grants WHERE device_id = ?",
    args: [params.deviceId],
  });
  const prevScopes = validateRequestedDeviceScopes(currentGrantRows.rows.map((r) => String(r.scope)));

  const prevSnapshot: GrantSnapshot = {
    scopes: prevScopes,
    resources: prevResources,
    operateExpiresAt: prevOperateExpiresAt,
  };
  const nextSnapshot: GrantSnapshot = {
    scopes,
    resources: nextResources,
    operateExpiresAt,
  };
  const diff = analyzeGrantDiff(prevSnapshot, nextSnapshot);
  const syncCols = true;

  // Case 1: Reduction (pure or mixed) commits the reduction FIRST and notifies live streams BEFORE awaiting Core sync.
  if (diff.hasReduction) {
    const reductionSnapshot = diff.hasExpansion ? diff.reducedOnly : nextSnapshot;
    const reductionCommit = await applyDeviceGrantSnapshotTx(db, {
      deviceId: params.deviceId,
      snapshot: reductionSnapshot,
      actorId: params.actorId,
      now,
      markCoreSyncPending: Boolean(params.sync),
      syncCols,
    });
    const reductionResult: UpdateDeviceGrantsResult = {
      deviceId: params.deviceId,
      scopes: reductionCommit.snapshot.scopes,
      grantRevision: reductionCommit.grantRevision,
      keyEpoch: reductionCommit.keyEpoch,
      policyRevision: reductionCommit.policyRevision,
      resources: reductionCommit.snapshot.resources,
      operateExpiresAt: reductionCommit.snapshot.operateExpiresAt,
    };
    params.onLocalCommit?.(reductionResult);

    if (!diff.hasExpansion) {
      if (!params.sync) return reductionResult;
      try {
        await params.sync.syncDevice({
          deviceId: params.deviceId,
          label: reductionCommit.label,
          status: "active",
          keyEpoch: reductionCommit.keyEpoch,
          grantRevision: reductionCommit.grantRevision,
          scopes: reductionCommit.snapshot.scopes,
          resources: reductionCommit.snapshot.resources,
          operateExpiresAt: reductionCommit.snapshot.operateExpiresAt,
          updatedAt: now,
        });
        if (syncCols) {
          await db.execute({
            sql: `UPDATE gateway_owner_devices
                  SET core_sync_pending = CASE WHEN grant_revision = ? THEN 0 ELSE core_sync_pending END,
                      last_synced_grant_revision = MAX(last_synced_grant_revision, ?)
                  WHERE device_id = ?`,
            args: [reductionCommit.grantRevision, reductionCommit.grantRevision, params.deviceId],
          });
        }
        await reconcilePendingCoreDeviceAuthoritySync(db, params.sync);
        return { ...reductionResult, synced: true };
      } catch (error) {
        const warning = error instanceof Error ? error.message : "daemon device authority sync failed";
        await recordAccessAudit(db, {
          occurredAt: now,
          eventType: "device.core_sync_pending",
          actorKind: "local_admin",
          actorId: params.actorId ?? "local-operator",
          deviceId: params.deviceId,
          outcome: "warn",
          reason: `grant_rev=${reductionCommit.grantRevision};err=${warning.slice(0, 160)}`,
        }).catch(() => undefined);
        return { ...reductionResult, synced: false, coreSyncWarning: warning };
      }
    }

    // Mixed reduction + expansion: keep reduction committed/notified, then apply expansion fail-closed.
    if (params.sync) {
      try {
        await params.sync.syncDevice({
          deviceId: params.deviceId,
          label: reductionCommit.label,
          status: "active",
          keyEpoch: reductionCommit.keyEpoch,
          grantRevision: reductionCommit.grantRevision,
          scopes: reductionCommit.snapshot.scopes,
          resources: reductionCommit.snapshot.resources,
          operateExpiresAt: reductionCommit.snapshot.operateExpiresAt,
          updatedAt: now,
        });
        if (syncCols) {
          await db.execute({
            sql: `UPDATE gateway_owner_devices
                  SET core_sync_pending = CASE WHEN grant_revision = ? THEN 0 ELSE core_sync_pending END,
                      last_synced_grant_revision = MAX(last_synced_grant_revision, ?)
                  WHERE device_id = ?`,
            args: [reductionCommit.grantRevision, reductionCommit.grantRevision, params.deviceId],
          });
        }
      } catch (error) {
        throw wrapSyncError(error);
      }
    }
  }

  // Pure expansion (or Phase 2 of mixed): reconcile pending syncs and fail closed if Core rejects.
  await reconcilePendingCoreDeviceAuthoritySync(db, params.sync);
  const committed = await applyDeviceGrantSnapshotTx(db, {
    deviceId: params.deviceId,
    snapshot: nextSnapshot,
    actorId: params.actorId,
    now,
    markCoreSyncPending: false,
    syncBeforeCommit: params.sync,
    syncCols,
  });
  const result: UpdateDeviceGrantsResult = {
    deviceId: params.deviceId,
    scopes: committed.snapshot.scopes,
    grantRevision: committed.grantRevision,
    keyEpoch: committed.keyEpoch,
    policyRevision: committed.policyRevision,
    resources: committed.snapshot.resources,
    operateExpiresAt: committed.snapshot.operateExpiresAt,
    ...(params.sync ? { synced: true } : {}),
  };
  params.onLocalCommit?.(result);
  return result;
}

export async function revokeDevice(
  db: Client,
  params: {
    deviceId: string;
    reason?: string;
    actorId?: string;
    now?: number;
    sync?: DeviceAuthoritySync;
    onLocalCommit?: (result: RevokeDeviceResult) => void;
  },
): Promise<RevokeDeviceResult> {
  const now = params.now ?? Date.now();
  const reason = params.reason?.trim() || "operator_revoked";
  const syncCols = true;
  const tx = await db.transaction("write");
  let committed = false;
  let revokedSessions = 0;
  let policyRevision = 1;
  let nextGrantRevision = 1;
  let label = "";
  let keyEpoch = 1;
  let resources = emptyDeviceResources();
  let operateExpiresAt: number | null = null;
  let scopes: DeviceScope[] = [];
  let role: DeviceRole = "device";
  let policyEnabled = false;
  try {
    const existing = await tx.execute({
      sql: "SELECT COALESCE(role, 'device') AS role, label, status, key_epoch, grant_revision, resources_json, operate_expires_at FROM gateway_owner_devices WHERE device_id = ? LIMIT 1",
      args: [params.deviceId],
    });
    if (existing.rows.length === 0) {
      throw new DeviceStoreError(404, "device_not_found", "device not found");
    }
    const devRow = existing.rows[0]!;
    role = String(devRow.role ?? "device") === "owner" ? "owner" : "device";
    label = String(devRow.label);
    keyEpoch = Number(devRow.key_epoch);
    nextGrantRevision = Number(devRow.grant_revision ?? 1) + 1;
    resources = parseResourcesJson(devRow.resources_json);
    operateExpiresAt =
      typeof devRow.operate_expires_at === "number" ? devRow.operate_expires_at : null;

    const priorPolicy = await readRemoteAccessPolicy(tx);
    policyEnabled = priorPolicy.enabled;
    const policyProbe = await probePolicyRevisionRow(tx);
    policyRevision = policyProbe.tableExists
      ? policyProbe.rowExists
        ? policyProbe.currentRevision + 1
        : 1
      : 1;

    const grantRows = await tx.execute({
      sql: "SELECT scope FROM gateway_device_grants WHERE device_id = ?",
      args: [params.deviceId],
    });
    scopes = validateRequestedDeviceScopes(grantRows.rows.map((r) => String(r.scope)));

    const activeSessionsRes = await tx.execute({
      sql: `SELECT COUNT(*) AS cnt
            FROM gateway_device_sessions
            WHERE device_id = ? AND revoked_at IS NULL`,
      args: [params.deviceId],
    });
    revokedSessions = Number(activeSessionsRes.rows[0]?.cnt ?? 0);

    const markPending = params.sync && role === "device" ? 1 : 0;
    if (syncCols) {
      await tx.execute({
        sql: `UPDATE gateway_owner_devices
              SET status = 'revoked',
                  grant_revision = ?,
                  revoked_at = COALESCE(revoked_at, ?),
                  revoked_reason = COALESCE(?, revoked_reason),
                  core_sync_pending = ?
              WHERE device_id = ?`,
        args: [nextGrantRevision, now, reason, markPending, params.deviceId],
      });
    } else {
      await tx.execute({
        sql: `UPDATE gateway_owner_devices
              SET status = 'revoked',
                  grant_revision = ?,
                  revoked_at = COALESCE(revoked_at, ?),
                  revoked_reason = COALESCE(?, revoked_reason)
              WHERE device_id = ?`,
        args: [nextGrantRevision, now, reason, params.deviceId],
      });
    }

    await tx.execute({
      sql: `UPDATE gateway_device_sessions
            SET revoked_at = COALESCE(revoked_at, ?)
            WHERE device_id = ? AND revoked_at IS NULL`,
      args: [now, params.deviceId],
    });
    await tx.execute({
      sql: `UPDATE gateway_credentials
            SET revoked_at = COALESCE(revoked_at, ?)
            WHERE kind = 'device'
              AND credential_id IN (
                SELECT session_id FROM gateway_device_sessions WHERE device_id = ?
              )`,
      args: [now, params.deviceId],
    });

    if (policyProbe.tableExists) {
      await writePolicyRevisionBumpInTx(tx, now, Boolean(params.sync && syncCols));
    }
    // T-1229: Revoking a device bumps the global policy revision to invalidate
    // unrelated device sessions, but currently-active unrevoked owner sessions
    // must remain signed in. Only sessions already at priorPolicy.policyRevision
    // advance so sessions invalidated by an earlier policy cutover are never resurrected.
    await tx.execute({
      sql: `UPDATE gateway_device_sessions
            SET policy_revision = ?
            WHERE revoked_at IS NULL
              AND expires_at > ?
              AND policy_revision = ?
              AND device_id != ?
              AND EXISTS (
                SELECT 1 FROM gateway_owner_devices d
                WHERE d.device_id = gateway_device_sessions.device_id
                  AND COALESCE(d.role, 'device') = 'owner'
                  AND d.status = 'active'
                  AND d.key_epoch = gateway_device_sessions.key_epoch
              )`,
      args: [policyRevision, now, priorPolicy.policyRevision, params.deviceId],
    });

    await recordAccessAudit(tx, {
      occurredAt: now,
      eventType: "device.revoked",
      actorKind: "local_admin",
      actorId: params.actorId ?? "local-operator",
      deviceId: params.deviceId,
      outcome: "ok",
      reason,
    });

    try {
      await tx.commit();
      committed = true;
    } catch (commitError) {
      // D9: Lost commit reply on revoke must unconditionally wake automatic durable recovery.
      if (params.sync) {
        notifyCoreDeviceSyncPending(db, params.deviceId, {
          expectedStatus: "revoked",
          minRevision: nextGrantRevision,
        });
      }
      throw commitError;
    }
  } finally {
    if (!committed) await tx.rollback().catch(() => undefined);
  }

  const baseResult: RevokeDeviceResult = {
    deviceId: params.deviceId,
    status: "revoked",
    revokedSessions,
    policyRevision,
    grantRevision: nextGrantRevision,
  };
  params.onLocalCommit?.(baseResult);

  if (!params.sync) {
    return baseResult;
  }

  let syncFailure: string | undefined;
  if (role === "device") {
    try {
      await params.sync.syncDevice({
        deviceId: params.deviceId,
        label,
        status: "revoked",
        keyEpoch,
        grantRevision: nextGrantRevision,
        scopes,
        resources,
        operateExpiresAt,
        updatedAt: now,
      });
      if (syncCols) {
        await db.execute({
          sql: `UPDATE gateway_owner_devices
                SET core_sync_pending = CASE WHEN grant_revision = ? THEN 0 ELSE core_sync_pending END,
                    last_synced_grant_revision = MAX(last_synced_grant_revision, ?)
                WHERE device_id = ?`,
          args: [nextGrantRevision, nextGrantRevision, params.deviceId],
        });
      }
    } catch (error) {
      syncFailure = error instanceof Error ? error.message : "daemon device authority sync failed";
    }
  }

  try {
    await params.sync.syncPolicy({
      enabled: policyEnabled,
      policyRevision,
      updatedAt: now,
    });
    if (syncCols) {
      await db.execute({
        sql: `UPDATE gateway_remote_access_policy
              SET core_sync_pending = CASE WHEN policy_revision = ? THEN 0 ELSE core_sync_pending END,
                  last_synced_policy_revision = MAX(last_synced_policy_revision, ?)
              WHERE id = 1`,
        args: [policyRevision, policyRevision],
      });
    }
  } catch (error) {
    if (!syncFailure) {
      syncFailure = error instanceof Error ? error.message : "daemon device authority sync failed";
    }
  }

  if (syncFailure) {
    await recordAccessAudit(db, {
      occurredAt: now,
      eventType: "device.core_sync_pending",
      actorKind: "local_admin",
      actorId: params.actorId ?? "local-operator",
      deviceId: params.deviceId,
      outcome: "warn",
      reason: `grant_rev=${nextGrantRevision};policy_rev=${policyRevision};err=${syncFailure.slice(0, 140)}`,
    }).catch(() => undefined);
    notifyCoreDeviceSyncPending(db, params.deviceId);
    return { ...baseResult, synced: false, coreSyncWarning: syncFailure };
  }

  await reconcilePendingCoreDeviceAuthoritySync(db, params.sync).catch(() => undefined);
  return { ...baseResult, synced: true };
}

export interface RevokeOwnerPasskeysResult {
  revokedDeviceIds: string[];
  revokedCount: number;
  revokedSessions: number;
  policyRevision: number;
}

export async function revokeAllOwnerPasskeys(
  db: Client,
  params: {
    reason?: string;
    actorId?: string;
    now?: number;
    onLocalCommit?: (result: RevokeOwnerPasskeysResult) => void;
  } = {},
): Promise<RevokeOwnerPasskeysResult> {
  const now = params.now ?? Date.now();
  const reason = params.reason?.trim() || "owner_revoked";
  const syncCols = true;
  const tx = await db.transaction("write");
  let committed = false;
  let revokedDeviceIds: string[] = [];
  let revokedSessions = 0;
  let policyRevision = 1;
  try {
    const activeOwners = await tx.execute({
      sql: `SELECT device_id
            FROM gateway_owner_devices
            WHERE COALESCE(role, 'device') = 'owner'
              AND status = 'active'
            ORDER BY device_id ASC`,
      args: [],
    });
    revokedDeviceIds = activeOwners.rows.map((r) => String(r.device_id));

    if (revokedDeviceIds.length > 0) {
      const policyProbe = await probePolicyRevisionRow(tx);
      policyRevision = policyProbe.tableExists
        ? policyProbe.rowExists
          ? policyProbe.currentRevision + 1
          : 1
        : 1;
      const activeOwnerSessions = await tx.execute({
        sql: `SELECT COUNT(*) AS cnt
              FROM gateway_device_sessions
              WHERE revoked_at IS NULL
                AND device_id IN (
                  SELECT device_id FROM gateway_owner_devices WHERE COALESCE(role, 'device') = 'owner'
                )`,
        args: [],
      });
      revokedSessions = Number(activeOwnerSessions.rows[0]?.cnt ?? 0);

      if (syncCols) {
        await tx.execute({
          sql: `UPDATE gateway_owner_devices
                SET status = 'revoked',
                    grant_revision = grant_revision + 1,
                    revoked_at = COALESCE(revoked_at, ?),
                    revoked_reason = COALESCE(?, revoked_reason),
                    core_sync_pending = 0
                WHERE COALESCE(role, 'device') = 'owner'
                  AND status = 'active'`,
          args: [now, reason],
        });
      } else {
        await tx.execute({
          sql: `UPDATE gateway_owner_devices
                SET status = 'revoked',
                    grant_revision = grant_revision + 1,
                    revoked_at = COALESCE(revoked_at, ?),
                    revoked_reason = COALESCE(?, revoked_reason)
                WHERE COALESCE(role, 'device') = 'owner'
                  AND status = 'active'`,
          args: [now, reason],
        });
      }

      await tx.execute({
        sql: `UPDATE gateway_device_sessions
              SET revoked_at = COALESCE(revoked_at, ?)
              WHERE revoked_at IS NULL
                AND device_id IN (
                  SELECT device_id FROM gateway_owner_devices WHERE COALESCE(role, 'device') = 'owner'
                )`,
        args: [now],
      });
      await tx.execute({
        sql: `UPDATE gateway_credentials
              SET revoked_at = COALESCE(revoked_at, ?)
              WHERE kind = 'device'
                AND revoked_at IS NULL
                AND credential_id IN (
                  SELECT s.session_id
                  FROM gateway_device_sessions s
                  JOIN gateway_owner_devices d ON d.device_id = s.device_id
                  WHERE COALESCE(d.role, 'device') = 'owner'
                )`,
        args: [now],
      });

      if (policyProbe.tableExists) {
        await writePolicyRevisionBumpInTx(tx, now, false);
      }
      for (const deviceId of revokedDeviceIds) {
        await recordAccessAudit(tx, {
          occurredAt: now,
          eventType: "owner.passkeys_revoked",
          actorKind: "local_admin",
          actorId: params.actorId ?? "local-operator",
          deviceId,
          targetScope: "owner",
          outcome: "ok",
          reason,
        });
      }
    } else {
      const policy = await readRemoteAccessPolicy(tx);
      policyRevision = policy.policyRevision;
    }

    await tx.commit();
    committed = true;
  } finally {
    if (!committed) await tx.rollback().catch(() => undefined);
  }

  const result: RevokeOwnerPasskeysResult = {
    revokedDeviceIds,
    revokedCount: revokedDeviceIds.length,
    revokedSessions,
    policyRevision,
  };
  params.onLocalCommit?.(result);
  return result;
}

async function probePolicyRevisionRow(
  tx: { execute(stmt: InStatement): Promise<{ rows: Row[]; rowsAffected: number }> },
): Promise<{ tableExists: boolean; rowExists: boolean; currentRevision: number }> {
  try {
    const revRes = await tx.execute({
      sql: "SELECT policy_revision FROM gateway_remote_access_policy WHERE id = 1 LIMIT 1",
      args: [],
    });
    if (revRes.rows.length === 0) {
      return { tableExists: true, rowExists: false, currentRevision: 1 };
    }
    return {
      tableExists: true,
      rowExists: true,
      currentRevision: Number(revRes.rows[0]?.policy_revision ?? 1),
    };
  } catch {
    return { tableExists: false, rowExists: false, currentRevision: 1 };
  }
}

async function writePolicyRevisionBumpInTx(
  tx: { execute(stmt: InStatement): Promise<{ rows: Row[]; rowsAffected: number }> },
  now: number,
  markCoreSyncPending = false,
): Promise<void> {
  if (markCoreSyncPending) {
    await tx.execute({
      sql: `INSERT INTO gateway_remote_access_policy (id, enabled, carrier_mode, policy_revision, core_sync_pending, updated_at)
            VALUES (1, 0, 'none', 1, 1, ?)
            ON CONFLICT(id) DO UPDATE SET
              policy_revision = gateway_remote_access_policy.policy_revision + 1,
              core_sync_pending = 1,
              updated_at = excluded.updated_at`,
      args: [now],
    });
  } else {
    await tx.execute({
      sql: `INSERT INTO gateway_remote_access_policy (id, enabled, carrier_mode, policy_revision, updated_at)
            VALUES (1, 0, 'none', 1, ?)
            ON CONFLICT(id) DO UPDATE SET
              policy_revision = gateway_remote_access_policy.policy_revision + 1,
              updated_at = excluded.updated_at`,
      args: [now],
    });
  }
}

export async function getOwnerEnrollmentSummary(
  db: Pick<Client, "execute">,
): Promise<{ ownerEnrolled: boolean; ownerName: string | null }> {
  try {
    const res = await db.execute(
      `SELECT owner_name, label
       FROM gateway_owner_devices
       WHERE COALESCE(role, 'device') = 'owner'
         AND status = 'active'
       ORDER BY approved_at ASC, device_id ASC
       LIMIT 1`,
    );
    const row = res.rows[0];
    if (!row) return { ownerEnrolled: false, ownerName: null };
    const name =
      typeof row.owner_name === "string" && row.owner_name.trim()
        ? row.owner_name.trim()
        : typeof row.label === "string" && row.label.trim()
          ? row.label.trim()
          : "Owner";
    return { ownerEnrolled: true, ownerName: name };
  } catch {
    return { ownerEnrolled: false, ownerName: null };
  }
}

export async function issueOwnerRegistrationChallenge(
  db: Client,
  params: {
    nodeId: string;
    keyEpoch: number;
    ttlMs?: number;
    now?: number;
  },
): Promise<{
  challengeId: string;
  challengeB64: string;
  nodeId: string;
  keyEpoch: number;
  expiresAt: number;
}> {
  const now = params.now ?? Date.now();
  const challengeId = `ochg_${randomUUID()}`;
  const challengeB64 = randomBytes(32).toString("base64url");
  const expiresAt = now + (params.ttlMs ?? DEFAULT_CHALLENGE_TTL_MS);

  await db.execute({
    sql: `INSERT INTO gateway_device_challenges
            (challenge_id, device_id, challenge_b64, expires_at, created_at)
          VALUES (?, ?, ?, ?, ?)`,
    args: [challengeId, OWNER_REGISTER_CHALLENGE_SENTINEL, challengeB64, expiresAt, now],
  });

  return {
    challengeId,
    challengeB64,
    nodeId: params.nodeId,
    keyEpoch: params.keyEpoch,
    expiresAt,
  };
}

export async function registerOwnerPasskey(
  db: Client,
  params: {
    challengeId: string;
    ownerAgentId?: string | null;
    ownerName: string;
    label: string;
    deviceKind?: DeviceKind;
    authKind?: DeviceAuthKind;
    publicKeySpkiB64: string;
    credentialId: string;
    keyEpoch: number;
    proofAssertion?: WebAuthnAssertionInput;
    allowedOrigins: readonly string[];
    allowedRpIds?: readonly string[];
    sessionTtlMs?: number;
    actorId?: string;
    now?: number;
    genToken?: () => string;
  },
): Promise<{
  device: OwnerDeviceRecord;
  sessionId: string;
  token: string;
  expiresAt: number;
}> {
  const now = params.now ?? Date.now();
  const ownerAgentId = params.ownerAgentId?.trim() || null;
  const ownerName = params.ownerName.trim().slice(0, 80);
  const label = params.label.trim().slice(0, 80) || "Owner Passkey";
  const credentialId = params.credentialId.trim().slice(0, 512);
  const deviceKind: DeviceKind = params.deviceKind ?? "browser";
  const authKind: DeviceAuthKind = params.authKind ?? "webauthn_es256";
  if (!ownerName) {
    throw new DeviceStoreError(400, "owner_name_required", "ownerName is required");
  }
  if (!credentialId) {
    throw new DeviceStoreError(400, "credential_id_required", "credentialId is required for owner passkey");
  }

  let normalizedPublicKey: string;
  let fingerprint: string;
  try {
    const normalized = normalizeAndValidateDevicePublicKey(authKind, params.publicKeySpkiB64);
    normalizedPublicKey = normalized.spkiB64;
    fingerprint = normalized.fingerprint;
  } catch (error) {
    throw new DeviceStoreError(
      400,
      "invalid_public_key",
      error instanceof Error ? error.message : "invalid passkey public key",
    );
  }

  if (!MULTI_PASSKEY_OWNER) {
    const existingOwner = await getOwnerEnrollmentSummary(db);
    if (existingOwner.ownerEnrolled) {
      throw new DeviceStoreError(409, "owner_already_enrolled", "an owner passkey is already enrolled");
    }
  }

  const chgRes = await db.execute({
    sql: `SELECT challenge_id, device_id, challenge_b64, expires_at, used_at
          FROM gateway_device_challenges
          WHERE challenge_id = ?
          LIMIT 1`,
    args: [params.challengeId],
  });
  const chg = chgRes.rows[0];
  if (!chg || String(chg.device_id) !== OWNER_REGISTER_CHALLENGE_SENTINEL) {
    throw new DeviceStoreError(401, "invalid_challenge", "invalid owner registration challenge");
  }
  if (chg.used_at !== null && chg.used_at !== undefined) {
    throw new DeviceStoreError(401, "challenge_already_used", "owner registration challenge already used");
  }
  if (Number(chg.expires_at) <= now) {
    throw new DeviceStoreError(401, "challenge_expired", "owner registration challenge expired");
  }

  if (authKind !== "webauthn_es256") {
    throw new DeviceStoreError(400, "invalid_auth_kind", "owner registration requires a WebAuthn passkey");
  }
  if (!params.proofAssertion) {
    throw new DeviceStoreError(401, "missing_webauthn_assertion", "WebAuthn attestation assertion is required");
  }
  const proofExpectedType =
    params.proofAssertion.type === "webauthn.create" ? "webauthn.create" : "webauthn.get";
  const proof = verifyWebAuthnAssertion({
    publicKeySpkiB64: normalizedPublicKey,
    expectedChallengeB64: String(chg.challenge_b64),
    allowedOrigins: params.allowedOrigins,
    allowedRpIds: params.allowedRpIds,
    expectedType: proofExpectedType,
    assertion: params.proofAssertion,
  });
  if (!proof.ok) {
    const code = SPECIFIC_WEBAUTHN_FAILURE_CODES.has(proof.reason)
      ? proof.reason
      : "invalid_proof_of_possession";
    throw new DeviceStoreError(401, code, `owner passkey proof failed: ${proof.reason}`);
  }

  const deviceId = `dev_${randomUUID()}`;
  const token = params.genToken?.() ?? `nx_dev_${randomBytes(32).toString("base64url")}`;
  const tokenHash = sha256Hex(token);
  const sessionId = `dvs_${randomUUID()}`;
  const effectiveTtl = Math.min(
    params.sessionTtlMs ?? DEFAULT_DEVICE_SESSION_TTL_MS,
    DEFAULT_DEVICE_SESSION_TTL_MS,
  );
  const expiresAt = now + Math.max(1, Math.floor(effectiveTtl));
  const initialResources = emptyDeviceResources();

  const consumeRes = await db.execute({
    sql: `UPDATE gateway_device_challenges
          SET used_at = ?
          WHERE challenge_id = ?
            AND device_id = ?
            AND used_at IS NULL
            AND expires_at > ?`,
    args: [now, params.challengeId, OWNER_REGISTER_CHALLENGE_SENTINEL, now],
  });
  if (consumeRes.rowsAffected !== 1) {
    throw new DeviceStoreError(401, "challenge_already_used", "owner registration challenge already used or expired");
  }

  const policy = await readRemoteAccessPolicy(db);
  const tx = await db.transaction("write");
  let committed = false;
  let createdDevice: OwnerDeviceRecord | undefined;
  try {
    await tx.execute({
      sql: `INSERT INTO gateway_owner_devices
              (device_id, label, role, owner_agent_id, owner_name, device_kind, auth_kind, public_key_spki_b64, credential_id,
               key_epoch, status, grant_revision, resources_json, operate_expires_at, created_at, approved_at)
            VALUES (?, ?, 'owner', ?, ?, ?, ?, ?, ?, ?, 'active', 1, ?, NULL, ?, ?)`,
      args: [
        deviceId,
        label,
        ownerAgentId,
        ownerName,
        deviceKind,
        authKind,
        normalizedPublicKey,
        credentialId,
        params.keyEpoch,
        JSON.stringify(initialResources),
        now,
        now,
      ],
    });
    for (const scope of ALLOWED_DEVICE_SCOPES) {
      await tx.execute({
        sql: `INSERT INTO gateway_device_grants (device_id, scope, granted_at, updated_at)
              VALUES (?, ?, ?, ?)`,
        args: [deviceId, scope, now, now],
      });
    }

    await tx.execute({
      sql: `INSERT INTO gateway_device_sessions
              (session_id, token_hash, device_id, key_epoch, policy_revision, expires_at, created_at, last_seen_at, last_activity_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      args: [sessionId, tokenHash, deviceId, params.keyEpoch, policy.policyRevision, expiresAt, now, now, now],
    });
    await mintCredential(tx, {
      kind: "device",
      principalId: deviceId,
      ttlMs: expiresAt - now,
      now,
      credentialId: sessionId,
      metadata: { device_id: deviceId },
      token,
    });

    await recordAccessAudit(tx, {
      occurredAt: now,
      eventType: "owner.passkey_registered",
      actorKind: "local_admin",
      actorId: params.actorId ?? "local-operator",
      deviceId,
      targetScope: "owner",
      outcome: "ok",
      reason: ownerName,
    });

    await tx.commit();
    committed = true;
    createdDevice = {
      deviceId,
      label,
      role: "owner",
      ownerName,
      deviceKind,
      authKind,
      publicKeySpkiB64: normalizedPublicKey,
      publicKeyFingerprint: fingerprint,
      credentialId,
      keyEpoch: params.keyEpoch,
      grantRevision: 1,
      status: "active",
      scopes: [...ALLOWED_DEVICE_SCOPES],
      resources: initialResources,
      operateExpiresAt: null,
      createdAt: now,
      approvedAt: now,
      lastSeenAt: null,
      revokedAt: null,
      revokedReason: null,
    };
  } finally {
    if (!committed) await tx.rollback().catch(() => undefined);
  }

  return { device: createdDevice!, sessionId, token, expiresAt };
}

export async function issueDeviceAuthChallenge(
  db: Client,
  params: {
    androidBindingId?: string;
    deviceId?: string;
    role?: DeviceRole;
    nodeId: string;
    keyEpoch: number;
    ttlMs?: number;
    now?: number;
  },
): Promise<{
  challengeId: string;
  challengeB64: string;
  deviceId: string;
  role?: DeviceRole;
  nodeId: string;
  keyEpoch: number;
  expiresAt: number;
}> {
  const now = params.now ?? Date.now();
  const isOwnerDiscoverable = params.role === "owner" && !params.deviceId?.trim();
  const targetDeviceId = isOwnerDiscoverable
    ? OWNER_DISCOVERABLE_CHALLENGE_SENTINEL
    : (params.deviceId?.trim() ?? "");

  if (isOwnerDiscoverable) {
    const ownerSummary = await getOwnerEnrollmentSummary(db);
    if (!ownerSummary.ownerEnrolled) {
      throw new DeviceStoreError(404, "owner_not_enrolled", "no active owner passkey is enrolled on this node");
    }
  } else {
    if (!targetDeviceId) {
      throw new DeviceStoreError(400, "device_id_required", "deviceId is required");
    }
    const deviceRes = await db.execute({
      sql: "SELECT device_id, COALESCE(role, 'device') AS role, status, key_epoch, core_sync_pending, last_synced_grant_revision FROM gateway_owner_devices WHERE device_id = ? LIMIT 1",
      args: [targetDeviceId],
    });
    const device = deviceRes.rows[0];
    if (!device || String(device.status) !== "active") {
      await recordAccessAudit(db, {
        occurredAt: now,
        eventType: "device.challenge_denied",
        actorKind: "remote_device",
        deviceId: targetDeviceId,
        outcome: "denied",
        reason: !device ? "device_not_found" : "device_revoked",
      });
      throw new DeviceStoreError(403, "device_not_active", "device is not active");
    }
    if (assertDeviceSyncStateAndCheckPending(device as Record<string, unknown>)) {
      await recordAccessAudit(db, {
        occurredAt: now,
        eventType: "device.challenge_denied",
        actorKind: "remote_device",
        deviceId: targetDeviceId,
        outcome: "denied",
        reason: "device_approval_sync_pending",
      });
      throw new DeviceStoreError(
        403,
        "device_approval_sync_pending",
        "device approval is pending core authority sync",
      );
    }
    if (String(device.role ?? "device") !== "owner" && Number(device.key_epoch) !== params.keyEpoch) {
      await recordAccessAudit(db, {
        occurredAt: now,
        eventType: "device.challenge_denied",
        actorKind: "remote_device",
        deviceId: targetDeviceId,
        outcome: "denied",
        reason: "key_epoch_mismatch",
      });
      throw new DeviceStoreError(409, "key_epoch_mismatch", "device key epoch does not match node signing epoch");
    }
  }

  const challengeId = params.androidBindingId
    ? `dchg_android_${params.androidBindingId}_${randomUUID()}`
    : `dchg_${randomUUID()}`;
  const challengeB64 = randomBytes(32).toString("base64url");
  const expiresAt = now + (params.ttlMs ?? DEFAULT_CHALLENGE_TTL_MS);

  await db.execute({
    sql: `INSERT INTO gateway_device_challenges
            (challenge_id, device_id, challenge_b64, expires_at, created_at)
          VALUES (?, ?, ?, ?, ?)`,
    args: [challengeId, targetDeviceId, challengeB64, expiresAt, now],
  });
  await recordAccessAudit(db, {
    occurredAt: now,
    eventType: "device.challenge_issued",
    actorKind: "remote_device",
    deviceId: targetDeviceId,
    outcome: "ok",
    reason: challengeId,
  });

  return {
    challengeId,
    challengeB64,
    deviceId: targetDeviceId,
    ...(isOwnerDiscoverable ? { role: "owner" as const } : {}),
    nodeId: params.nodeId,
    keyEpoch: params.keyEpoch,
    expiresAt,
  };
}

export async function verifyDeviceAuthChallenge(
  db: Client,
  params: {
    deviceId?: string;
    credentialId?: string;
    challengeId: string;
    nodeId: string;
    expectedNodeKeyEpoch: number;
    keyEpoch: number;
    signatureB64?: string;
    assertion?: WebAuthnAssertionInput;
    allowedOrigins: readonly string[];
    allowedRpIds?: readonly string[];
    sessionTtlMs?: number;
    now?: number;
    genToken?: () => string;
  },
): Promise<{
  sessionId: string;
  token: string;
  deviceId: string;
  role: DeviceRole;
  ownerName: string | null;
  keyEpoch: number;
  policyRevision: number;
  grantRevision: number;
  expiresAt: number;
  scopes: DeviceScope[];
  resources: DeviceResourceSelection;
  operateExpiresAt: number | null;
}> {
  const now = params.now ?? Date.now();
  const chgRes = await db.execute({
    sql: `SELECT challenge_id, device_id, challenge_b64, expires_at, used_at
          FROM gateway_device_challenges
          WHERE challenge_id = ?
          LIMIT 1`,
    args: [params.challengeId],
  });
  const chg = chgRes.rows[0];
  if (!chg) {
    await recordAccessAudit(db, {
      occurredAt: now,
      eventType: "device.auth_denied",
      actorKind: "remote_device",
      deviceId: params.deviceId ?? null,
      outcome: "denied",
      reason: "invalid_challenge",
    });
    throw new DeviceStoreError(401, "invalid_challenge", "invalid authentication challenge");
  }
  const challengeDeviceId = String(chg.device_id);
  const isDiscoverableOwnerChallenge = challengeDeviceId === OWNER_DISCOVERABLE_CHALLENGE_SENTINEL;
  if (!isDiscoverableOwnerChallenge && params.deviceId && challengeDeviceId !== params.deviceId) {
    await recordAccessAudit(db, {
      occurredAt: now,
      eventType: "device.auth_denied",
      actorKind: "remote_device",
      deviceId: params.deviceId,
      outcome: "denied",
      reason: "challenge_device_mismatch",
    });
    throw new DeviceStoreError(401, "challenge_device_mismatch", "challenge does not belong to device");
  }
  if (!isDiscoverableOwnerChallenge && !params.deviceId) {
    throw new DeviceStoreError(400, "device_id_required", "deviceId is required for non-discoverable challenge");
  }
  if (chg.used_at !== null && chg.used_at !== undefined) {
    await recordAccessAudit(db, {
      occurredAt: now,
      eventType: "device.auth_denied",
      actorKind: "remote_device",
      deviceId: params.deviceId ?? null,
      outcome: "denied",
      reason: "challenge_already_used",
    });
    throw new DeviceStoreError(401, "challenge_already_used", "challenge has already been used");
  }
  if (Number(chg.expires_at) <= now) {
    await recordAccessAudit(db, {
      occurredAt: now,
      eventType: "device.auth_denied",
      actorKind: "remote_device",
      deviceId: params.deviceId ?? null,
      outcome: "denied",
      reason: "challenge_expired",
    });
    throw new DeviceStoreError(401, "challenge_expired", "challenge has expired");
  }

  let dev: Row | undefined;
  if (isDiscoverableOwnerChallenge) {
    const cred = params.credentialId?.trim();
    if (cred) {
      const devRes = await db.execute({
        sql: `SELECT device_id, COALESCE(role, 'device') AS role, owner_name, auth_kind, public_key_spki_b64, key_epoch, status,
                     grant_revision, resources_json, operate_expires_at
              FROM gateway_owner_devices
              WHERE COALESCE(role, 'device') = 'owner'
                AND credential_id = ?
              ORDER BY CASE WHEN status = 'active' THEN 0 ELSE 1 END, approved_at DESC
              LIMIT 1`,
        args: [cred],
      });
      dev = devRes.rows[0];
    } else if (params.deviceId?.trim()) {
      const devRes = await db.execute({
        sql: `SELECT device_id, COALESCE(role, 'device') AS role, owner_name, auth_kind, public_key_spki_b64, key_epoch, status,
                     grant_revision, resources_json, operate_expires_at
              FROM gateway_owner_devices
              WHERE COALESCE(role, 'device') = 'owner'
                AND device_id = ?
              LIMIT 1`,
        args: [params.deviceId.trim()],
      });
      dev = devRes.rows[0];
    } else {
      throw new DeviceStoreError(400, "credential_id_required", "credentialId is required for discoverable owner sign-in");
    }
  } else {
    const devRes = await db.execute({
      sql: `SELECT device_id, COALESCE(role, 'device') AS role, owner_name, auth_kind, public_key_spki_b64, key_epoch, status,
                  grant_revision, resources_json, operate_expires_at, core_sync_pending, last_synced_grant_revision
           FROM gateway_owner_devices
           WHERE device_id = ?
           LIMIT 1`,
      args: [challengeDeviceId],
    });
    dev = devRes.rows[0];
  }

  if (!dev || String(dev.status) !== "active") {
    await recordAccessAudit(db, {
      occurredAt: now,
      eventType: "device.auth_denied",
      actorKind: "remote_device",
      deviceId: dev ? String(dev.device_id) : (params.deviceId ?? null),
      outcome: "denied",
      reason: !dev ? "device_not_found" : "device_revoked",
    });
    throw new DeviceStoreError(403, "device_not_active", "device is not active");
  }
  if (assertDeviceSyncStateAndCheckPending(dev as Record<string, unknown>)) {
    await recordAccessAudit(db, {
      occurredAt: now,
      eventType: "device.auth_denied",
      actorKind: "remote_device",
      deviceId: String(dev.device_id),
      outcome: "denied",
      reason: "device_approval_sync_pending",
    });
    throw new DeviceStoreError(
      403,
      "device_approval_sync_pending",
      "device approval is pending core authority sync",
    );
  }

  const resolvedDeviceId = String(dev.device_id);
  const devRole: DeviceRole = String(dev.role ?? "device") === "owner" ? "owner" : "device";
  const devOwnerName =
    typeof dev.owner_name === "string" && dev.owner_name.trim() ? dev.owner_name.trim() : null;
  const deviceKeyEpoch = Number(dev.key_epoch);
  if (devRole === "owner") {
    if (params.keyEpoch !== params.expectedNodeKeyEpoch) {
      await recordAccessAudit(db, {
        occurredAt: now,
        eventType: "device.auth_denied",
        actorKind: "remote_device",
        deviceId: resolvedDeviceId,
        outcome: "denied",
        reason: "key_epoch_mismatch",
      });
      throw new DeviceStoreError(401, "key_epoch_mismatch", "keyEpoch does not match active node epoch");
    }
  } else if (params.keyEpoch !== deviceKeyEpoch || params.keyEpoch !== params.expectedNodeKeyEpoch) {
    await recordAccessAudit(db, {
      occurredAt: now,
      eventType: "device.auth_denied",
      actorKind: "remote_device",
      deviceId: resolvedDeviceId,
      outcome: "denied",
      reason: "key_epoch_mismatch",
    });
    throw new DeviceStoreError(401, "key_epoch_mismatch", "keyEpoch does not match active node/device epoch");
  }

  const proof = verifyDeviceAuthProof({
    authKind: String(dev.auth_kind) as DeviceAuthKind,
    publicKeySpkiB64: String(dev.public_key_spki_b64),
    nodeId: params.nodeId,
    deviceId: resolvedDeviceId,
    keyEpoch: params.keyEpoch,
    challengeB64: String(chg.challenge_b64),
    signatureB64: params.signatureB64,
    assertion: params.assertion,
    allowedOrigins: params.allowedOrigins,
    allowedRpIds: params.allowedRpIds,
  });
  if (!proof.ok) {
    await recordAccessAudit(db, {
      occurredAt: now,
      eventType: "device.auth_denied",
      actorKind: "remote_device",
      deviceId: resolvedDeviceId,
      outcome: "denied",
      reason: proof.reason,
    });
    const code = SPECIFIC_WEBAUTHN_FAILURE_CODES.has(proof.reason)
      ? proof.reason
      : "invalid_signature";
    throw new DeviceStoreError(401, code, `device verification failed: ${proof.reason}`);
  }

  const token = params.genToken?.() ?? `nx_dev_${randomBytes(32).toString("base64url")}`;
  const tokenHash = sha256Hex(token);
  const sessionId = `dvs_${randomUUID()}`;
  const effectiveTtl = Math.min(
    params.sessionTtlMs ?? DEFAULT_DEVICE_SESSION_TTL_MS,
    DEFAULT_DEVICE_SESSION_TTL_MS,
  );
  const expiresAt = now + Math.max(1, Math.floor(effectiveTtl));
  const grantRevision = Number(dev.grant_revision ?? 1);
  const resources = parseResourcesJson(dev.resources_json);
  const operateExpiresAt =
    typeof dev.operate_expires_at === "number" ? dev.operate_expires_at : null;

  const consumeRes = await db.execute({
    sql: `UPDATE gateway_device_challenges
          SET used_at = ?
          WHERE challenge_id = ?
            AND device_id = ?
            AND used_at IS NULL
            AND expires_at > ?`,
    args: [now, params.challengeId, challengeDeviceId, now],
  });
  if (consumeRes.rowsAffected !== 1) {
    throw new DeviceStoreError(401, "challenge_already_used", "challenge has already been used or expired");
  }

  const policy = await readRemoteAccessPolicy(db);
  const policyRevision = policy.policyRevision;
  let scopes: DeviceScope[] = [];
  if (devRole === "owner") {
    scopes = [...ALLOWED_DEVICE_SCOPES];
  } else {
    const grantRows = await db.execute({
      sql: "SELECT scope FROM gateway_device_grants WHERE device_id = ?",
      args: [resolvedDeviceId],
    });
    scopes = validateRequestedDeviceScopes(grantRows.rows.map((r) => String(r.scope)));
  }

  const tx = await db.transaction("write");
  let committed = false;
  try {
    await tx.execute({
      sql: `INSERT INTO gateway_device_sessions
              (session_id, token_hash, device_id, key_epoch, policy_revision, expires_at, created_at, last_seen_at, last_activity_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      args: [
        sessionId,
        tokenHash,
        resolvedDeviceId,
        deviceKeyEpoch,
        policyRevision,
        expiresAt,
        now,
        now,
        now,
      ],
    });
    await mintCredential(tx, {
      kind: "device",
      principalId: resolvedDeviceId,
      ttlMs: expiresAt - now,
      now,
      credentialId: sessionId,
      metadata: { device_id: resolvedDeviceId },
      token,
    });
    await tx.execute({
      sql: "UPDATE gateway_owner_devices SET last_seen_at = ? WHERE device_id = ?",
      args: [now, resolvedDeviceId],
    });

    await recordAccessAudit(tx, {
      occurredAt: now,
      eventType: "device.session_created",
      actorKind: "remote_device",
      actorId: sessionId,
      deviceId: resolvedDeviceId,
      targetScope: devRole === "owner" ? "owner" : scopes.join(",") || "none",
      outcome: "ok",
    });

    await tx.commit();
    committed = true;
  } finally {
    if (!committed) await tx.rollback().catch(() => undefined);
  }

  return {
    sessionId,
    token,
    deviceId: resolvedDeviceId,
    role: devRole,
    ownerName: devOwnerName,
    keyEpoch: deviceKeyEpoch,
    policyRevision,
    grantRevision,
    expiresAt,
    scopes,
    resources,
    operateExpiresAt,
  };
}

export type ResolveDeviceSessionResult =
  | { ok: true; session: ResolvedDeviceSession }
  | { ok: false; reason: "remote_access_disabled" | "invalid_session" | "device_session_idle_timeout" | "device_session_expired" };

export async function resolveActiveDeviceSession(
  db: Client,
  params: {
    token: string;
    now?: number;
    idleTimeoutMs?: number;
    slideTtlMs?: number;
    enforceRemoteAccessEnabled?: boolean;
  },
): Promise<ResolveDeviceSessionResult> {
  const now = params.now ?? Date.now();
  const idleTimeoutMs = params.idleTimeoutMs ?? DEFAULT_DEVICE_IDLE_TIMEOUT_MS;
  const slideTtlMs = params.slideTtlMs ?? DEFAULT_DEVICE_SESSION_TTL_MS;
  const token = params.token.trim();
  const validTokenShape = token.startsWith("nx_dev_") && token.length >= 16;

  // T-1234 one verifier: the credential row says whether this token is a live device credential;
  // the device-only columns (key epoch, policy revision, idle clock) stay in gateway_device_sessions.
  let credential: Awaited<ReturnType<typeof lookupCredential>> = null;
  let res;
  try {
    credential = validTokenShape ? await lookupCredential(db, token) : null;
    const credentialId = credential?.kind === "device" ? credential.credentialId : "";
    // 8.3.3: read gateway_remote_access_policy, gateway_device_sessions, and gateway_owner_devices in one atomic statement
    // so an overlapping unrelated device revoke (which bumps policy_revision and carries active
    // owner sessions forward in one write transaction) can never produce a torn policy/session read.
    // The session is the verified credential's, never one found by the raw token.
    res = await db.execute({
      sql: `SELECT COALESCE((SELECT enabled FROM gateway_remote_access_policy WHERE id = 1 LIMIT 1), 0) AS policy_enabled,
                  COALESCE((SELECT policy_revision FROM gateway_remote_access_policy WHERE id = 1 LIMIT 1), 1) AS current_policy_revision,
                  s.session_id, s.device_id, s.key_epoch AS session_key_epoch,
                  s.policy_revision, s.expires_at, s.revoked_at, s.created_at, s.last_seen_at, s.last_activity_at,
                  COALESCE(d.role, 'device') AS role, d.owner_name,
                  d.label, d.device_kind, d.auth_kind, d.key_epoch AS device_key_epoch, d.status,
                  d.grant_revision, d.resources_json, d.operate_expires_at,
                  d.core_sync_pending, d.last_synced_grant_revision
           FROM (SELECT 1 AS anchor) _anchor
           LEFT JOIN gateway_device_sessions s ON s.session_id = ? AND ? = 1
           LEFT JOIN gateway_owner_devices d ON d.device_id = s.device_id
           LIMIT 1`,
      args: [credentialId, credentialId ? 1 : 0],
    });
  } catch {
    if (params.enforceRemoteAccessEnabled !== false) {
      return { ok: false, reason: "remote_access_disabled" };
    }
    return { ok: false, reason: "invalid_session" };
  }
  const row = res.rows[0];
  const policyEnabled = Number(row?.policy_enabled ?? 0) === 1;
  const currentPolicyRevision = Number(row?.current_policy_revision ?? 1);
  if (params.enforceRemoteAccessEnabled !== false && !policyEnabled) {
    return { ok: false, reason: "remote_access_disabled" };
  }
  if (!validTokenShape || !credential || credential.kind !== "device") {
    return { ok: false, reason: "invalid_session" };
  }
  if (
    !row ||
    row.session_id === null ||
    row.session_id === undefined ||
    row.device_key_epoch === null ||
    row.device_key_epoch === undefined
  ) {
    return { ok: false, reason: "invalid_session" };
  }
  if (
    credential.revokedAt !== null ||
    (row.revoked_at !== null && row.revoked_at !== undefined) ||
    String(row.status) !== "active" ||
    isSessionDeviceSyncStateBlocked(row as Record<string, unknown>) ||
    Number(row.session_key_epoch) !== Number(row.device_key_epoch) ||
    Number(row.policy_revision) !== currentPolicyRevision
  ) {
    return { ok: false, reason: "invalid_session" };
  }
  const lastActivity =
    row.last_activity_at !== null && row.last_activity_at !== undefined
      ? Number(row.last_activity_at)
      : Number(row.last_seen_at ?? row.created_at ?? 0);
  if (now - lastActivity >= idleTimeoutMs) {
    return { ok: false, reason: "device_session_idle_timeout" };
  }
  if (Number(row.expires_at) <= now || (credential.expiresAt !== null && credential.expiresAt <= now)) {
    return { ok: false, reason: "device_session_expired" };
  }

  const deviceId = String(row.device_id);
  const sessionId = String(row.session_id);
  const role: DeviceRole = String(row.role ?? "device") === "owner" ? "owner" : "device";
  const ownerName =
    typeof row.owner_name === "string" && row.owner_name.trim() ? row.owner_name.trim() : null;
  let scopes: DeviceScope[];
  if (role === "owner") {
    scopes = [...ALLOWED_DEVICE_SCOPES];
  } else {
    const grantRows = await db.execute({
      sql: "SELECT scope FROM gateway_device_grants WHERE device_id = ?",
      args: [deviceId],
    });
    scopes = validateRequestedDeviceScopes(grantRows.rows.map((r) => String(r.scope)));
  }
  const grantRevision = Number(row.grant_revision ?? 1);
  const resources = parseResourcesJson(row.resources_json);
  const operateExpiresAt =
    typeof row.operate_expires_at === "number" ? row.operate_expires_at : null;

  const nextExpiresAt =
    slideTtlMs > 0
      ? Math.max(Number(row.expires_at), now + slideTtlMs)
      : Number(row.expires_at);

  await Promise.all([
    db.execute({
      sql: "UPDATE gateway_device_sessions SET last_seen_at = ?, last_activity_at = ?, expires_at = ? WHERE session_id = ?",
      args: [now, now, nextExpiresAt, sessionId],
    }).catch(() => undefined),
    db.execute({
      sql: "UPDATE gateway_owner_devices SET last_seen_at = ? WHERE device_id = ?",
      args: [now, deviceId],
    }).catch(() => undefined),
    touchCredential(db, credential.credentialId, now, nextExpiresAt).catch(() => undefined),
  ]);

  return {
    ok: true,
    session: {
      sessionId,
      deviceId,
      role,
      ownerName,
      label: String(row.label),
      deviceKind: String(row.device_kind) as DeviceKind,
      authKind: String(row.auth_kind) as DeviceAuthKind,
      keyEpoch: Number(row.session_key_epoch),
      policyRevision: Number(row.policy_revision),
      grantRevision,
      expiresAt: nextExpiresAt,
      idleTimeoutMs,
      scopes,
      resources,
      operateExpiresAt,
    },
  };
}

export const verifyDeviceSessionToken = resolveActiveDeviceSession;

/**
 * Re-verify an already-resolved device session directly against durable DB state,
 * closing the held-auth revocation race window immediately after `DeviceSessionHub.register`.
 */
export async function isDeviceSessionStillActive(
  db: Pick<Client, "execute">,
  sessionId: string,
  deviceId: string,
  expectedPolicyRevision?: number,
  expectedGrantRevision?: number,
  options: { now?: number; idleTimeoutMs?: number } = {},
): Promise<{ active: boolean; reason?: string; principal?: DevicePrincipalContext }> {
  const now = options.now ?? Date.now();
  const idleTimeoutMs = options.idleTimeoutMs ?? DEFAULT_DEVICE_IDLE_TIMEOUT_MS;

  let res;
  try {
    // Atomic single-statement read of policy + session + device to prevent torn policy/session
    // reads when an unrelated device revoke commits concurrently.
    res = await db.execute({
      sql: `SELECT COALESCE((SELECT enabled FROM gateway_remote_access_policy WHERE id = 1 LIMIT 1), 0) AS policy_enabled,
                   COALESCE((SELECT policy_revision FROM gateway_remote_access_policy WHERE id = 1 LIMIT 1), 1) AS current_policy_revision,
                   s.session_id, s.device_id, s.key_epoch AS session_key_epoch,
                   s.policy_revision, s.expires_at, s.revoked_at, s.created_at, s.last_seen_at, s.last_activity_at,
                   COALESCE(d.role, 'device') AS role,
                   d.key_epoch AS device_key_epoch, d.status, d.grant_revision, d.resources_json, d.operate_expires_at
            FROM (SELECT 1 AS anchor) _anchor
            LEFT JOIN gateway_device_sessions s ON s.session_id = ? AND s.device_id = ?
            LEFT JOIN gateway_owner_devices d ON d.device_id = s.device_id
            LIMIT 1`,
      args: [sessionId, deviceId],
    });
  } catch {
    return { active: false, reason: "remote_access_disabled" };
  }
  const row = res.rows[0];
  const policyEnabled = Number(row?.policy_enabled ?? 0) === 1;
  const currentPolicyRevision = Number(row?.current_policy_revision ?? 1);
  if (!policyEnabled) {
    return { active: false, reason: "remote_access_disabled" };
  }
  if (
    !row ||
    row.session_id === null ||
    row.session_id === undefined ||
    row.device_key_epoch === null ||
    row.device_key_epoch === undefined
  ) {
    return { active: false, reason: "device_revoked" };
  }
  if (
    (row.revoked_at !== null && row.revoked_at !== undefined) ||
    String(row.status) !== "active"
  ) {
    return { active: false, reason: "device_revoked" };
  }
  if (Number(row.session_key_epoch) !== Number(row.device_key_epoch)) {
    return { active: false, reason: "key_epoch_mismatch" };
  }
  if (Number(row.policy_revision) !== currentPolicyRevision) {
    return { active: false, reason: "policy_revision_mismatch" };
  }
  const role: DeviceRole = String(row.role ?? "device") === "owner" ? "owner" : "device";
  if (
    expectedPolicyRevision !== undefined &&
    (role === "owner"
      ? currentPolicyRevision < expectedPolicyRevision
      : currentPolicyRevision !== expectedPolicyRevision)
  ) {
    return { active: false, reason: "policy_revision_mismatch" };
  }
  const expiresAt = Number(row.expires_at);
  if (expiresAt <= now) {
    return { active: false, reason: "device_session_expired" };
  }
  const lastActivity =
    row.last_activity_at !== null && row.last_activity_at !== undefined
      ? Number(row.last_activity_at)
      : Number(row.last_seen_at ?? row.created_at ?? 0);
  if (now - lastActivity >= idleTimeoutMs) {
    return { active: false, reason: "device_session_idle_timeout" };
  }

  const grantRevision = Number(row.grant_revision ?? 1);
  if (
    role !== "owner" &&
    expectedGrantRevision !== undefined &&
    grantRevision !== expectedGrantRevision
  ) {
    return { active: false, reason: "device_grants_changed" };
  }

  const grantRows = await db.execute({
    sql: "SELECT scope FROM gateway_device_grants WHERE device_id = ?",
    args: [deviceId],
  });
  const scopes = validateRequestedDeviceScopes(grantRows.rows.map((r) => String(r.scope)));
  const principal: DevicePrincipalContext = {
    deviceId,
    sessionId,
    keyEpoch: Number(row.session_key_epoch),
    policyRevision: currentPolicyRevision,
    grantRevision,
    scopes: new Set(scopes),
    resources: parseResourcesJson(row.resources_json),
    operateExpiresAt:
      typeof row.operate_expires_at === "number" ? row.operate_expires_at : null,
    expiresAt,
    idleTimeoutMs,
  };
  return { active: true, principal };
}

export async function logoutDeviceSession(
  db: Client,
  params: { token: string; now?: number },
): Promise<{ revoked: boolean; sessionId?: string; deviceId?: string }> {
  const now = params.now ?? Date.now();
  const token = params.token.trim();
  if (!token.startsWith("nx_dev_")) return { revoked: false };
  const credential = await lookupCredential(db, token);
  if (!credential || credential.kind !== "device") return { revoked: false };
  const existing = await db.execute({
    sql: "SELECT session_id, device_id, revoked_at FROM gateway_device_sessions WHERE session_id = ? LIMIT 1",
    args: [credential.credentialId],
  });
  const row = existing.rows[0];
  if (!row) return { revoked: false };
  const sessionId = String(row.session_id);
  const deviceId = String(row.device_id);

  await db.batch(
    [
      {
        sql: "UPDATE gateway_device_sessions SET revoked_at = COALESCE(revoked_at, ?) WHERE session_id = ?",
        args: [now, sessionId],
      },
      {
        sql: "UPDATE gateway_credentials SET revoked_at = COALESCE(revoked_at, ?) WHERE kind = 'device' AND credential_id = ?",
        args: [now, sessionId],
      },
    ],
    "write",
  );
  await recordAccessAudit(db, {
    occurredAt: now,
    eventType: "device.session_logout",
    actorKind: "remote_device",
    actorId: sessionId,
    deviceId,
    outcome: "ok",
  });
  return { revoked: true, sessionId, deviceId };
}

export async function listOwnerDevices(db: Pick<Client, "execute">): Promise<OwnerDeviceRecord[]> {
  const [devRes, grantRes] = await Promise.all([
    db.execute(
      `SELECT device_id, label, COALESCE(role, 'device') AS role, owner_name,
              device_kind, auth_kind, public_key_spki_b64, credential_id,
              key_epoch, status, grant_revision, resources_json, operate_expires_at,
              created_at, approved_at, last_seen_at, revoked_at, revoked_reason
       FROM gateway_owner_devices
       ORDER BY created_at DESC, device_id ASC`,
    ),
    db.execute("SELECT device_id, scope FROM gateway_device_grants"),
  ]);
  const grantsByDevice = new Map<string, DeviceScope[]>();
  for (const row of grantRes.rows) {
    const devId = String(row.device_id);
    const scope = String(row.scope) as DeviceScope;
    if (!ALLOWED_DEVICE_SCOPES.includes(scope)) continue;
    const list = grantsByDevice.get(devId) ?? [];
    list.push(scope);
    grantsByDevice.set(devId, list);
  }
  return devRes.rows.map((row) => {
    const deviceId = String(row.device_id);
    const authKind = String(row.auth_kind) as DeviceAuthKind;
    const publicKeySpkiB64 = String(row.public_key_spki_b64);
    const role: DeviceRole = String(row.role ?? "device") === "owner" ? "owner" : "device";
    let fingerprint = "";
    try {
      fingerprint = normalizeAndValidateDevicePublicKey(authKind, publicKeySpkiB64).fingerprint;
    } catch {
      fingerprint = "";
    }
    const rawScopes = role === "owner" ? [...ALLOWED_DEVICE_SCOPES] : (grantsByDevice.get(deviceId) ?? []);
    return {
      deviceId,
      label: String(row.label),
      role,
      ownerName: typeof row.owner_name === "string" && row.owner_name.trim() ? row.owner_name.trim() : null,
      deviceKind: String(row.device_kind) as DeviceKind,
      authKind,
      publicKeySpkiB64,
      publicKeyFingerprint: fingerprint,
      credentialId: typeof row.credential_id === "string" ? row.credential_id : null,
      keyEpoch: Number(row.key_epoch),
      grantRevision: Number(row.grant_revision ?? 1),
      status: String(row.status) as "active" | "revoked",
      scopes: ALLOWED_DEVICE_SCOPES.filter((s) => rawScopes.includes(s)),
      resources: parseResourcesJson(row.resources_json),
      operateExpiresAt:
        typeof row.operate_expires_at === "number" ? row.operate_expires_at : null,
      createdAt: Number(row.created_at),
      approvedAt: Number(row.approved_at),
      lastSeenAt: typeof row.last_seen_at === "number" ? row.last_seen_at : null,
      revokedAt: typeof row.revoked_at === "number" ? row.revoked_at : null,
      revokedReason: typeof row.revoked_reason === "string" ? row.revoked_reason : null,
    };
  });
}

export async function listDeviceEnrollments(
  db: Pick<Client, "execute">,
): Promise<DeviceEnrollmentRecord[]> {
  const res = await db.execute(
    `SELECT enrollment_id, confirmation_code, label, device_kind, auth_kind,
            public_key_spki_b64, credential_id, status, expires_at, created_at,
            claimed_at, resolved_at, approved_device_id
     FROM gateway_device_enrollments
     ORDER BY created_at DESC, enrollment_id ASC`,
  );
  return res.rows.map((row) => {
    const authKind = typeof row.auth_kind === "string" ? (row.auth_kind as DeviceAuthKind) : null;
    const pub = typeof row.public_key_spki_b64 === "string" ? row.public_key_spki_b64 : null;
    let publicKeyFingerprint: string | null = null;
    if (authKind && pub) {
      try {
        publicKeyFingerprint = normalizeAndValidateDevicePublicKey(authKind, pub).fingerprint;
      } catch {
        publicKeyFingerprint = null;
      }
    }
    return {
      enrollmentId: String(row.enrollment_id),
      confirmationCode: String(row.confirmation_code),
      label: typeof row.label === "string" ? row.label : null,
      deviceKind: typeof row.device_kind === "string" ? (row.device_kind as DeviceKind) : null,
      authKind,
      publicKeyFingerprint,
      credentialId: typeof row.credential_id === "string" ? row.credential_id : null,
      status: String(row.status) as DeviceEnrollmentRecord["status"],
      expiresAt: Number(row.expires_at),
      createdAt: Number(row.created_at),
      claimedAt: typeof row.claimed_at === "number" ? row.claimed_at : null,
      resolvedAt: typeof row.resolved_at === "number" ? row.resolved_at : null,
      approvedDeviceId:
        typeof row.approved_device_id === "string" ? row.approved_device_id : null,
    };
  });
}

export async function listAccessAudit(
  db: Pick<Client, "execute">,
  limit = 100,
): Promise<AccessAuditRecord[]> {
  const bounded = Math.max(1, Math.min(500, Math.floor(limit)));
  const res = await db.execute({
    sql: `SELECT id, occurred_at, event_type, actor_kind, actor_id, device_id, target_scope, outcome, reason
          FROM gateway_access_audit
          ORDER BY id DESC
          LIMIT ?`,
    args: [bounded],
  });
  return res.rows.map((row) => ({
    id: Number(row.id),
    occurredAt: Number(row.occurred_at),
    eventType: String(row.event_type),
    actorKind: String(row.actor_kind),
    actorId: typeof row.actor_id === "string" ? row.actor_id : null,
    deviceId: typeof row.device_id === "string" ? row.device_id : null,
    targetScope: typeof row.target_scope === "string" ? row.target_scope : null,
    outcome: String(row.outcome),
    reason: typeof row.reason === "string" ? row.reason : null,
  }));
}
