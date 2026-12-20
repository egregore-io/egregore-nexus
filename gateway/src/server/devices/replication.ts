import type { Client } from "@libsql/client";

import {
  ALLOWED_DEVICE_SCOPES,
  DEVICE_AUTH_KINDS,
  DEVICE_KINDS,
  normalizeAndValidateDevicePublicKey,
  normalizeDeviceResources,
  type DeviceAuthKind,
  type DeviceKind,
  type DeviceScope,
} from "./crypto";
import {
  listOwnerDevices,
  type DeviceRole,
  type OwnerDeviceRecord,
} from "./store";
import type { DeviceSessionHub } from "./sessionHub";

export interface ReplicatedOwnerDeviceMergeResult {
  applied: number;
  revokedSessions: number;
}

function validScopeList(raw: unknown): DeviceScope[] {
  if (!Array.isArray(raw)) return [];
  const allowed = new Set<string>(ALLOWED_DEVICE_SCOPES);
  const out: DeviceScope[] = [];
  for (const entry of raw) {
    if (typeof entry === "string" && allowed.has(entry) && !out.includes(entry as DeviceScope)) {
      out.push(entry as DeviceScope);
    }
  }
  return out;
}

function isRecord(v: unknown): v is Record<string, unknown> {
  return typeof v === "object" && v !== null && !Array.isArray(v);
}

/**
 * Validate and normalize an inbound replicated owner device record received over an authenticated
 * Owner Peer Link. Corrupt or tampered SPKI keys fail closed (`null`).
 */
export function parseReplicatedOwnerDevice(raw: unknown): OwnerDeviceRecord | null {
  if (!isRecord(raw)) return null;
  const deviceId = typeof raw.deviceId === "string" ? raw.deviceId.trim() : "";
  const label = typeof raw.label === "string" ? raw.label.trim() : "";
  const deviceKind = raw.deviceKind;
  const authKind = raw.authKind;
  const publicKeySpkiB64 = typeof raw.publicKeySpkiB64 === "string" ? raw.publicKeySpkiB64.trim() : "";
  const status = raw.status;
  if (
    !deviceId ||
    deviceId.length > 128 ||
    !label ||
    label.length > 128 ||
    !DEVICE_KINDS.includes(deviceKind as DeviceKind) ||
    !DEVICE_AUTH_KINDS.includes(authKind as DeviceAuthKind) ||
    !publicKeySpkiB64 ||
    (status !== "active" && status !== "revoked")
  ) {
    return null;
  }
  let normalizedKey: { spkiB64: string; fingerprint: string };
  try {
    normalizedKey = normalizeAndValidateDevicePublicKey(authKind as DeviceAuthKind, publicKeySpkiB64);
  } catch {
    return null;
  }
  if (
    typeof raw.publicKeyFingerprint === "string" &&
    raw.publicKeyFingerprint.trim() &&
    raw.publicKeyFingerprint.trim() !== normalizedKey.fingerprint
  ) {
    return null;
  }
  const keyEpoch =
    typeof raw.keyEpoch === "number" && Number.isInteger(raw.keyEpoch) && raw.keyEpoch >= 1
      ? raw.keyEpoch
      : 1;
  const grantRevision =
    typeof raw.grantRevision === "number" && Number.isInteger(raw.grantRevision) && raw.grantRevision >= 1
      ? raw.grantRevision
      : 1;
  const createdAt =
    typeof raw.createdAt === "number" && Number.isFinite(raw.createdAt) ? Math.trunc(raw.createdAt) : Date.now();
  const approvedAt =
    typeof raw.approvedAt === "number" && Number.isFinite(raw.approvedAt) ? Math.trunc(raw.approvedAt) : createdAt;
  const revokedAt =
    status === "revoked"
      ? typeof raw.revokedAt === "number" && Number.isFinite(raw.revokedAt)
        ? Math.trunc(raw.revokedAt)
        : Date.now()
      : null;
  const revokedReason =
    status === "revoked" && typeof raw.revokedReason === "string"
      ? raw.revokedReason.slice(0, 256)
      : null;
  const operateExpiresAt =
    typeof raw.operateExpiresAt === "number" && Number.isFinite(raw.operateExpiresAt)
      ? Math.trunc(raw.operateExpiresAt)
      : null;
  const credentialId =
    typeof raw.credentialId === "string" && raw.credentialId.trim()
      ? raw.credentialId.trim().slice(0, 512)
      : null;
  const role: DeviceRole = raw.role === "owner" ? "owner" : "device";
  const ownerName =
    role === "owner" && typeof raw.ownerName === "string" && raw.ownerName.trim()
      ? raw.ownerName.trim().slice(0, 80)
      : null;

  return {
    deviceId,
    label,
    role,
    ownerName,
    deviceKind: deviceKind as DeviceKind,
    authKind: authKind as DeviceAuthKind,
    publicKeySpkiB64: normalizedKey.spkiB64,
    publicKeyFingerprint: normalizedKey.fingerprint,
    credentialId,
    keyEpoch,
    grantRevision,
    status,
    scopes: role === "owner" ? ["read", "message", "operate"] : validScopeList(raw.scopes),
    resources: normalizeDeviceResources(raw.resources),
    operateExpiresAt,
    createdAt,
    approvedAt,
    lastSeenAt: null,
    revokedAt,
    revokedReason,
  };
}

/** Export local owner passkey/device credentials for peer-to-peer Owner-link replication. */
export async function exportOwnerDevicesSnapshot(db: Client): Promise<OwnerDeviceRecord[]> {
  return listOwnerDevices(db);
}

/**
 * Monotonic CRDT merge of replicated owner credentials & revocations from an Owner-linked Gateway:
 * - New `deviceId`: inserts verbatim so Owner's single passkey enrolment works across all owned Gateways.
 * - Existing `deviceId`: higher `(keyEpoch, grantRevision)` wins; `"revoked"` is strictly sticky
 *   against equal or lower revisions and immediately revokes all active local `gateway_device_sessions`.
 */
export async function mergeReplicatedOwnerDevices(
  db: Client,
  incoming: readonly unknown[],
  options: { now?: () => number; deviceSessionHub?: DeviceSessionHub } = {},
): Promise<ReplicatedOwnerDeviceMergeResult> {
  const nowMs = options.now?.() ?? Date.now();
  const existingRows = await listOwnerDevices(db);
  const byId = new Map(existingRows.map((row) => [row.deviceId, row]));

  let applied = 0;
  let revokedSessions = 0;

  for (const raw of incoming) {
    const rec = parseReplicatedOwnerDevice(raw);
    if (!rec) continue;
    const current = byId.get(rec.deviceId);
    if (!current) {
      await db.batch(
        [
          {
            sql: `INSERT OR IGNORE INTO gateway_owner_devices (
              device_id, label, role, owner_name, device_kind, auth_kind, public_key_spki_b64,
              credential_id, key_epoch, grant_revision,
              status, resources_json, operate_expires_at,
              created_at, approved_at, last_seen_at, revoked_at, revoked_reason
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
            args: [
              rec.deviceId,
              rec.label,
              rec.role,
              rec.ownerName,
              rec.deviceKind,
              rec.authKind,
              rec.publicKeySpkiB64,
              rec.credentialId,
              rec.keyEpoch,
              rec.grantRevision,
              rec.status,
              JSON.stringify(rec.resources),
              rec.operateExpiresAt,
              rec.createdAt,
              rec.approvedAt,
              rec.lastSeenAt,
              rec.revokedAt,
              rec.revokedReason,
            ],
          },
          ...rec.scopes.map((scope) => ({
            sql: `INSERT OR REPLACE INTO gateway_device_grants (device_id, scope, granted_at, updated_at) VALUES (?, ?, ?, ?)`,
            args: [rec.deviceId, scope, rec.approvedAt, nowMs] as Array<string | number | null>,
          })),
        ],
        "write",
      );
      byId.set(rec.deviceId, rec);
      applied += 1;
      continue;
    }

    // Revocation is a permanent monotonic tombstone: once revoked, a deviceId can NEVER be
    // resurrected to active (even at a higher keyEpoch); conversely, an incoming revocation
    // unconditionally wins at any rec.keyEpoch >= current.keyEpoch regardless of grantRevision.
    const incomingNewerEpoch = rec.keyEpoch > current.keyEpoch;
    const sameEpoch = rec.keyEpoch === current.keyEpoch;
    const incomingNewerGrant = sameEpoch && rec.grantRevision > current.grantRevision;
    const incomingRevokesCurrent =
      rec.status === "revoked" &&
      current.status !== "revoked" &&
      rec.keyEpoch >= current.keyEpoch;

    if (current.status === "revoked" && rec.status === "active") {
      continue;
    }
    if (!incomingNewerEpoch && !incomingNewerGrant && !incomingRevokesCurrent) {
      continue;
    }

    const nextStatus =
      current.status === "revoked" || incomingRevokesCurrent || rec.status === "revoked"
        ? "revoked"
        : rec.status;
    const nextKeyEpoch = Math.max(current.keyEpoch, rec.keyEpoch);
    const nextGrantRevision = Math.max(current.grantRevision, rec.grantRevision);
    const nextRevokedAt = nextStatus === "revoked" ? rec.revokedAt ?? current.revokedAt ?? nowMs : null;
    const nextRevokedReason =
      nextStatus === "revoked" ? rec.revokedReason ?? current.revokedReason ?? "replicated_revocation" : null;

    const batchStatements: Array<{ sql: string; args: Array<string | number | null> }> = [
      {
        sql: `UPDATE gateway_owner_devices
              SET label = ?,
                  role = ?,
                  owner_name = ?,
                  public_key_spki_b64 = ?,
                  credential_id = COALESCE(?, credential_id),
                  key_epoch = ?,
                  grant_revision = ?,
                  status = ?,
                  resources_json = ?,
                  operate_expires_at = ?,
                  revoked_at = ?,
                  revoked_reason = ?
              WHERE device_id = ?`,
        args: [
          rec.label,
          rec.role,
          rec.ownerName,
          rec.publicKeySpkiB64,
          rec.credentialId,
          nextKeyEpoch,
          nextGrantRevision,
          nextStatus,
          JSON.stringify(rec.resources),
          rec.operateExpiresAt,
          nextRevokedAt,
          nextRevokedReason,
          rec.deviceId,
        ],
      },
      {
        sql: `DELETE FROM gateway_device_grants WHERE device_id = ?`,
        args: [rec.deviceId],
      },
      ...rec.scopes.map((scope) => ({
        sql: `INSERT OR REPLACE INTO gateway_device_grants (device_id, scope, granted_at, updated_at) VALUES (?, ?, ?, ?)`,
        args: [rec.deviceId, scope, rec.approvedAt, nowMs] as Array<string | number | null>,
      })),
    ];
    if (nextStatus === "revoked") {
      batchStatements.push({
        sql: `UPDATE gateway_device_sessions
              SET revoked_at = COALESCE(revoked_at, ?)
              WHERE device_id = ? AND revoked_at IS NULL`,
        args: [nowMs, rec.deviceId],
      });
      batchStatements.push({
        sql: `UPDATE gateway_credentials
              SET revoked_at = COALESCE(revoked_at, ?)
              WHERE kind = 'device'
                AND credential_id IN (
                  SELECT session_id FROM gateway_device_sessions WHERE device_id = ?
                )`,
        args: [nowMs, rec.deviceId],
      });
    }
    const results = await db.batch(batchStatements, "write");
    byId.set(rec.deviceId, {
      ...rec,
      keyEpoch: nextKeyEpoch,
      grantRevision: nextGrantRevision,
      status: nextStatus,
      revokedAt: nextRevokedAt,
      revokedReason: nextRevokedReason,
    });
    applied += 1;

    if (nextStatus === "revoked") {
      const revokedRes = results[results.length - 1];
      revokedSessions += Number(revokedRes?.rowsAffected ?? 0);
      options.deviceSessionHub?.closeDevice(rec.deviceId, nextRevokedReason ?? "replicated_revocation");
    }
  }

  return { applied, revokedSessions };
}
