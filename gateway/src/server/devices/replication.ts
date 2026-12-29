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
import {
  OWNER_NAME_UPDATED_AT_PREFIX,
  ownerNameUpdatedAtKey,
} from "../store/ownerIdBackfill";
import type { DeviceSessionHub } from "./sessionHub";
import { listPeerLinks } from "../peer/store";

export const PENDING_REVOCATION_PREFIX = "pending_device_revocation:";

export interface PendingDeviceRevocation {
  deviceId: string;
  linkId: string;
  node: string;
  queuedAt: number;
}

function pendingRevocationKey(deviceId: string, linkId: string): string {
  return `${PENDING_REVOCATION_PREFIX}${deviceId}:${linkId}`;
}

function parsePendingRevocationKey(raw: string): { deviceId: string; linkId: string } | null {
  if (!raw.startsWith(PENDING_REVOCATION_PREFIX)) return null;
  const rest = raw.slice(PENDING_REVOCATION_PREFIX.length);
  const sep = rest.lastIndexOf(":");
  if (sep <= 0 || sep >= rest.length - 1) return null;
  return { deviceId: rest.slice(0, sep), linkId: rest.slice(sep + 1) };
}

/**
 * Durably record pending device revocations for every approved owner-mode peer link so
 * revocations survive restarts and remain visible until each peer confirms receipt.
 */
export async function recordPendingRevocations(
  db: Client,
  deviceIds: readonly string[],
  nowMs: number = Date.now(),
): Promise<void> {
  const uniqueIds = [...new Set(deviceIds.map((id) => id.trim()).filter(Boolean))];
  if (uniqueIds.length === 0) return;
  const links = await listPeerLinks(db);
  const ownerLinks = links.filter(
    (link) => link.mode === "owner" && link.approvalState === "approved" && link.linkId,
  );
  if (ownerLinks.length === 0) return;
  const stmts = uniqueIds.flatMap((deviceId) =>
    ownerLinks.map((link) => ({
      sql: `INSERT INTO gateway_id_sequences (name, next_id)
            VALUES (?, ?)
            ON CONFLICT(name) DO NOTHING`,
      args: [pendingRevocationKey(deviceId, link.linkId), Math.trunc(nowMs)],
    })),
  );
  await db.batch(stmts, "write");
}

/** Clear pending revocations for a peer link once it acknowledges a snapshot containing them. */
export async function clearConfirmedRevocationsForPeer(
  db: Client,
  linkId: string,
  confirmedRevokedDeviceIds: readonly string[],
): Promise<void> {
  const cleanLinkId = linkId.trim();
  if (!cleanLinkId || confirmedRevokedDeviceIds.length === 0) return;
  const stmts = [...new Set(confirmedRevokedDeviceIds)]
    .map((id) => id.trim())
    .filter(Boolean)
    .map((deviceId) => ({
      sql: `DELETE FROM gateway_id_sequences WHERE name = ?`,
      args: [pendingRevocationKey(deviceId, cleanLinkId)],
    }));
  if (stmts.length === 0) return;
  await db.batch(stmts, "write");
}

/** List pending device revocations joined to active approved owner-mode peer links. */
export async function listPendingRevocations(db: Client): Promise<PendingDeviceRevocation[]> {
  const [res, links] = await Promise.all([
    db.execute({
      sql: `SELECT name, next_id FROM gateway_id_sequences WHERE name LIKE ?`,
      args: [`${PENDING_REVOCATION_PREFIX}%`],
    }),
    listPeerLinks(db),
  ]);
  const nodeByLinkId = new Map<string, string>();
  for (const link of links) {
    if (link.mode === "owner" && link.approvalState === "approved" && link.linkId) {
      nodeByLinkId.set(link.linkId, link.node);
    }
  }
  const out: PendingDeviceRevocation[] = [];
  for (const row of res.rows) {
    const key = typeof row.name === "string" ? row.name : "";
    const parsed = parsePendingRevocationKey(key);
    if (!parsed) continue;
    const node = nodeByLinkId.get(parsed.linkId);
    if (!node) continue;
    const queuedAt = Number(row.next_id ?? 0);
    out.push({
      deviceId: parsed.deviceId,
      linkId: parsed.linkId,
      node,
      queuedAt: Number.isFinite(queuedAt) ? Math.trunc(queuedAt) : 0,
    });
  }
  return out;
}

export type ReplicatedOwnerDeviceSnapshot = OwnerDeviceRecord & {
  ownerNameUpdatedAt?: number;
};

export interface ReplicatedOwnerDeviceMergeResult {
  applied: number;
  revokedSessions: number;
}

async function loadOwnerNameUpdatedAtMap(db: Pick<Client, "execute">): Promise<Map<string, number>> {
  const map = new Map<string, number>();
  const res = await db.execute({
    sql: `SELECT name, next_id FROM gateway_id_sequences WHERE name LIKE ?`,
    args: [`${OWNER_NAME_UPDATED_AT_PREFIX}%`],
  });
  for (const row of res.rows) {
    const key = typeof row.name === "string" ? row.name : "";
    if (!key.startsWith(OWNER_NAME_UPDATED_AT_PREFIX)) continue;
    const deviceId = key.slice(OWNER_NAME_UPDATED_AT_PREFIX.length).trim();
    const version = Number(row.next_id ?? 0);
    if (deviceId && Number.isFinite(version) && version > 0) {
      map.set(deviceId, Math.trunc(version));
    }
  }
  return map;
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
export function parseReplicatedOwnerDevice(raw: unknown): ReplicatedOwnerDeviceSnapshot | null {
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

  const ownerNameUpdatedAt =
    typeof raw.ownerNameUpdatedAt === "number" && Number.isFinite(raw.ownerNameUpdatedAt) && raw.ownerNameUpdatedAt > 0
      ? Math.trunc(raw.ownerNameUpdatedAt)
      : undefined;

  return {
    deviceId,
    label,
    role,
    ownerName,
    ...(ownerNameUpdatedAt !== undefined ? { ownerNameUpdatedAt } : {}),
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
export async function exportOwnerDevicesSnapshot(db: Client): Promise<ReplicatedOwnerDeviceSnapshot[]> {
  const tx = await db.transaction("read");
  try {
    const devices = await listOwnerDevices(tx);
    // Read owner_name and its monotonic marker in one SQL statement so concurrent updates never
    // produce a torn (ownerName, ownerNameUpdatedAt) pair even over non-locking IPC adapters.
    const pairedRes = await tx.execute({
      sql: `SELECT d.device_id, d.owner_name, seq.next_id AS owner_name_updated_at
            FROM gateway_owner_devices d
            LEFT JOIN gateway_id_sequences seq
              ON seq.name = ? || d.device_id`,
      args: [OWNER_NAME_UPDATED_AT_PREFIX],
    });
    await tx.commit();
    const pairedByDevice = new Map<string, { ownerName: string | null; ownerNameUpdatedAt?: number }>();
    for (const row of pairedRes.rows) {
      const deviceId = typeof row.device_id === "string" ? row.device_id : "";
      if (!deviceId) continue;
      const ownerName =
        typeof row.owner_name === "string" && row.owner_name.trim() ? row.owner_name.trim() : null;
      const version = Number(row.owner_name_updated_at ?? 0);
      const ownerNameUpdatedAt =
        Number.isFinite(version) && version > 0 ? Math.trunc(version) : undefined;
      pairedByDevice.set(deviceId, { ownerName, ownerNameUpdatedAt });
    }
    const out: ReplicatedOwnerDeviceSnapshot[] = [];
    for (const device of devices) {
      const paired = pairedByDevice.get(device.deviceId);
      if (!paired) continue;
      out.push(
        paired.ownerNameUpdatedAt !== undefined
          ? { ...device, ownerName: paired.ownerName, ownerNameUpdatedAt: paired.ownerNameUpdatedAt }
          : { ...device, ownerName: paired.ownerName },
      );
    }
    return out;
  } finally {
    if (!tx.closed) tx.close();
  }
}

/**
 * Monotonic CRDT merge of replicated owner credentials & revocations from an Owner-linked Gateway:
 * - New `deviceId`: inserts verbatim so The single passkey enrolment works across all owned Gateways.
 * - Existing `deviceId`: higher `(keyEpoch, grantRevision)` wins; `"revoked"` is strictly sticky
 *   against equal or lower revisions and immediately revokes all active local `gateway_device_sessions`.
 * - Active `role === "owner"` records: `ownerName` advances monotonically by `ownerNameUpdatedAt`
 *   independently of `keyEpoch` / `grantRevision` so out-of-order merges converge to the same
 *   label/version without altering newer grants, scopes, resources, or revoked tombstones.
 */
export async function mergeReplicatedOwnerDevices(
  db: Client,
  incoming: readonly unknown[],
  options: { now?: () => number; deviceSessionHub?: DeviceSessionHub } = {},
): Promise<ReplicatedOwnerDeviceMergeResult> {
  const nowMs = options.now?.() ?? Date.now();
  const [existingRows, ownerNameUpdatedAtById] = await Promise.all([
    listOwnerDevices(db),
    loadOwnerNameUpdatedAtMap(db),
  ]);
  const byId = new Map(existingRows.map((row) => [row.deviceId, row]));

  let applied = 0;
  let revokedSessions = 0;

  for (const raw of incoming) {
    const rec = parseReplicatedOwnerDevice(raw);
    if (!rec) continue;
    const incomingNameVersion = rec.ownerNameUpdatedAt ?? 0;
    const localNameVersion = ownerNameUpdatedAtById.get(rec.deviceId) ?? 0;
    const current = byId.get(rec.deviceId);
    const markerKey = ownerNameUpdatedAtKey(rec.deviceId);
    if (!current) {
      const insertStatements: Array<{ sql: string; args: Array<string | number | null> }> = [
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
          sql: `INSERT OR IGNORE INTO gateway_device_grants (device_id, scope, granted_at, updated_at) VALUES (?, ?, ?, ?)`,
          args: [rec.deviceId, scope, rec.approvedAt, nowMs] as Array<string | number | null>,
        })),
      ];
      if (incomingNameVersion > 0 && rec.status === "active" && rec.role === "owner" && rec.ownerName) {
        insertStatements.push(
          {
            sql: `UPDATE gateway_owner_devices
                  SET owner_name = ?
                  WHERE device_id = ?
                    AND status = 'active'
                    AND role = 'owner'
                    AND ? > COALESCE((SELECT next_id FROM gateway_id_sequences WHERE name = ?), 0)`,
            args: [rec.ownerName, rec.deviceId, incomingNameVersion, markerKey],
          },
          {
            sql: `INSERT INTO gateway_id_sequences (name, next_id)
                  SELECT ?, ?
                  WHERE ? > COALESCE((SELECT next_id FROM gateway_id_sequences WHERE name = ?), 0)
                    AND EXISTS (
                      SELECT 1 FROM gateway_owner_devices
                      WHERE device_id = ? AND status = 'active' AND role = 'owner'
                    )
                  ON CONFLICT(name) DO UPDATE SET
                    next_id = excluded.next_id
                  WHERE excluded.next_id > gateway_id_sequences.next_id`,
            args: [markerKey, incomingNameVersion, incomingNameVersion, markerKey, rec.deviceId],
          },
        );
      } else if (incomingNameVersion > 0 && rec.status === "revoked") {
        insertStatements.push({
          sql: `INSERT INTO gateway_id_sequences (name, next_id)
                SELECT ?, ?
                WHERE ? > COALESCE((SELECT next_id FROM gateway_id_sequences WHERE name = ?), 0)
                  AND EXISTS (
                    SELECT 1 FROM gateway_owner_devices
                    WHERE device_id = ? AND status = 'revoked'
                  )
                ON CONFLICT(name) DO UPDATE SET
                  next_id = excluded.next_id
                WHERE excluded.next_id > gateway_id_sequences.next_id`,
          args: [markerKey, incomingNameVersion, incomingNameVersion, markerKey, rec.deviceId],
        });
      }
      const insertResults = await db.batch(insertStatements, "write");
      const inserted = Number(insertResults[0]?.rowsAffected ?? 0) > 0;
      const nameUpdated =
        incomingNameVersion > 0 &&
        rec.status === "active" &&
        rec.role === "owner" &&
        rec.ownerName &&
        Number(insertResults[1 + rec.scopes.length]?.rowsAffected ?? 0) > 0;
      if (inserted || nameUpdated) {
        byId.set(rec.deviceId, rec);
        if (incomingNameVersion > 0) ownerNameUpdatedAtById.set(rec.deviceId, incomingNameVersion);
        applied += 1;
      }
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
    const incomingAdvancesOwnerName =
      current.status === "active" &&
      rec.status === "active" &&
      rec.role === "owner" &&
      current.role === "owner" &&
      Boolean(rec.ownerName) &&
      incomingNameVersion > localNameVersion;
    const ownerNameChangedOnly =
      incomingAdvancesOwnerName &&
      !incomingNewerEpoch &&
      !incomingNewerGrant &&
      !incomingRevokesCurrent;
    if (ownerNameChangedOnly) {
      const nameResults = await db.batch(
        [
          {
            sql: `UPDATE gateway_owner_devices
                  SET owner_name = ?
                  WHERE device_id = ?
                    AND status = 'active'
                    AND role = 'owner'
                    AND ? > COALESCE((SELECT next_id FROM gateway_id_sequences WHERE name = ?), 0)`,
            args: [rec.ownerName, rec.deviceId, incomingNameVersion, markerKey],
          },
          {
            sql: `INSERT INTO gateway_id_sequences (name, next_id)
                  SELECT ?, ?
                  WHERE ? > COALESCE((SELECT next_id FROM gateway_id_sequences WHERE name = ?), 0)
                    AND EXISTS (
                      SELECT 1 FROM gateway_owner_devices
                      WHERE device_id = ? AND status = 'active' AND role = 'owner'
                    )
                  ON CONFLICT(name) DO UPDATE SET
                    next_id = excluded.next_id
                  WHERE excluded.next_id > gateway_id_sequences.next_id`,
            args: [markerKey, incomingNameVersion, incomingNameVersion, markerKey, rec.deviceId],
          },
        ],
        "write",
      );
      if (Number(nameResults[0]?.rowsAffected ?? 0) > 0) {
        byId.set(rec.deviceId, { ...current, ownerName: rec.ownerName });
        ownerNameUpdatedAtById.set(rec.deviceId, incomingNameVersion);
        applied += 1;
      }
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

    const nextOwnerName =
      incomingNameVersion >= localNameVersion ? rec.ownerName : current.ownerName;
    const nextOwnerNameVersion = Math.max(incomingNameVersion, localNameVersion);

    const batchStatements: Array<{ sql: string; args: Array<string | number | null> }> = [
      {
        sql: `UPDATE gateway_owner_devices
              SET label = ?,
                  role = ?,
                  owner_name = CASE
                    WHEN ? > 0 AND ? >= COALESCE((SELECT next_id FROM gateway_id_sequences WHERE name = ?), 0)
                      THEN ?
                    WHEN ? = 0 AND COALESCE((SELECT next_id FROM gateway_id_sequences WHERE name = ?), 0) = 0
                      THEN ?
                    ELSE owner_name
                  END,
                  public_key_spki_b64 = ?,
                  credential_id = COALESCE(?, credential_id),
                  key_epoch = MAX(key_epoch, ?),
                  grant_revision = MAX(grant_revision, ?),
                  status = CASE WHEN status = 'revoked' THEN 'revoked' ELSE ? END,
                  resources_json = ?,
                  operate_expires_at = ?,
                  revoked_at = CASE WHEN status = 'revoked' THEN COALESCE(revoked_at, ?) ELSE ? END,
                  revoked_reason = CASE WHEN status = 'revoked' THEN COALESCE(revoked_reason, ?) ELSE ? END
              WHERE device_id = ?`,
        args: [
          rec.label,
          rec.role,
          incomingNameVersion,
          incomingNameVersion,
          markerKey,
          rec.ownerName,
          incomingNameVersion,
          markerKey,
          rec.ownerName,
          rec.publicKeySpkiB64,
          rec.credentialId,
          nextKeyEpoch,
          nextGrantRevision,
          nextStatus,
          JSON.stringify(rec.resources),
          rec.operateExpiresAt,
          nextRevokedAt,
          nextRevokedAt,
          nextRevokedReason,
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
    let revokedSessionsStmtIndex = -1;
    if (nextStatus === "revoked") {
      revokedSessionsStmtIndex = batchStatements.length;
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
    if (incomingNameVersion > 0) {
      batchStatements.push({
        sql: `INSERT INTO gateway_id_sequences (name, next_id)
              SELECT ?, ?
              WHERE ? > COALESCE((SELECT next_id FROM gateway_id_sequences WHERE name = ?), 0)
              ON CONFLICT(name) DO UPDATE SET
                next_id = excluded.next_id
              WHERE excluded.next_id > gateway_id_sequences.next_id`,
        args: [markerKey, incomingNameVersion, incomingNameVersion, markerKey],
      });
    }
    const results = await db.batch(batchStatements, "write");
    if (nextOwnerNameVersion > localNameVersion) {
      ownerNameUpdatedAtById.set(rec.deviceId, nextOwnerNameVersion);
    }
    byId.set(rec.deviceId, {
      ...rec,
      ownerName: nextOwnerName,
      keyEpoch: nextKeyEpoch,
      grantRevision: nextGrantRevision,
      status: nextStatus,
      revokedAt: nextRevokedAt,
      revokedReason: nextRevokedReason,
    });
    applied += 1;

    if (nextStatus === "revoked") {
      const revokedRes =
        revokedSessionsStmtIndex >= 0 ? results[revokedSessionsStmtIndex] : undefined;
      revokedSessions += Number(revokedRes?.rowsAffected ?? 0);
      options.deviceSessionHub?.closeDevice(rec.deviceId, nextRevokedReason ?? "replicated_revocation");
    }
  }

  return { applied, revokedSessions };
}
