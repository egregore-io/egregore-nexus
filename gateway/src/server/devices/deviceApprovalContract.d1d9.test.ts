// @vitest-environment node
import { createHash, generateKeyPairSync, sign as cryptoSign } from "node:crypto";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import type { Client } from "@libsql/client";
import { afterEach, describe, expect, it } from "vitest";

import { DaemonIpcError } from "@server/daemon/ipc";
import {
  canonicalDeviceAuthPayload,
  canonicalEnrollmentProofPayload,
  normalizeAndValidateDevicePublicKey,
} from "./crypto";
import type { DeviceAuthorityDeviceSyncParams, DeviceAuthoritySync } from "./coreSync";
import {
  notifyCoreDeviceSyncPending,
  startGatewayCoreDeviceSyncRecovery,
} from "./coreSyncRecovery";
import {
  approveDeviceEnrollment,
  claimDeviceEnrollment,
  getDeviceEnrollmentStatus,
  issueDeviceAuthChallenge,
  issueDeviceEnrollment,
  reconcileSinglePendingDevice,
  refuseDeviceEnrollment,
  resolveActiveDeviceSession,
  revokeDevice,
  updateRemoteAccessPolicy,
  verifyDeviceAuthChallenge,
} from "./store";
import { GATEWAY_DURABLE_SCHEMA_STATEMENTS } from "@server/store/durableSchema";
import { GATEWAY_EXTENDED_DURABLE_SCHEMA_STATEMENTS } from "@server/store/durableExtendedSchema";
import { GatewayPluginDbClient } from "@server/store/pluginDbClient";
import { createPluginDbClientAdapter } from "@server/store/pluginDbClientAdapter";

function sha256Hex(v: string): string {
  return createHash("sha256").update(v).digest("hex");
}

function makeEd25519Key() {
  const { publicKey, privateKey } = generateKeyPairSync("ed25519");
  const spkiB64 = (publicKey.export({ format: "der", type: "spki" }) as Buffer).toString("base64");
  const fingerprint = normalizeAndValidateDevicePublicKey("ed25519", spkiB64).fingerprint;
  return {
    spkiB64,
    fingerprint,
    sign(payload: Buffer): string {
      return cryptoSign(null, payload, privateKey).toString("base64url");
    },
  };
}

function makeEs256Passkey() {
  const { publicKey } = generateKeyPairSync("ec", { namedCurve: "prime256v1" });
  return {
    spkiB64: (publicKey.export({ format: "der", type: "spki" }) as Buffer).toString("base64"),
    credentialId: `cred_owner_${Math.random().toString(36).slice(2)}`,
  };
}

async function waitFor(predicate: () => Promise<boolean> | boolean, timeoutMs = 4_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await new Promise((r) => setTimeout(r, 15));
  }
  throw new Error(`waitFor timed out after ${timeoutMs}ms`);
}

interface PluginDbHarness {
  nexusHome: string;
  rawDb: DatabaseSync;
  db: Client;
  close: () => Promise<void>;
}

async function startPluginDbHarness(dbPath = ":memory:"): Promise<PluginDbHarness> {
  const dir = mkdtempSync(path.join(os.tmpdir(), "gw-d1d9-"));
  const sockPath = path.join(dir, "daemon-ipc.sock");
  const rawDb = new DatabaseSync(dbPath);
  for (const sql of GATEWAY_DURABLE_SCHEMA_STATEMENTS) rawDb.exec(sql);
  for (const sql of GATEWAY_EXTENDED_DURABLE_SCHEMA_STATEMENTS) rawDb.exec(sql);

  const assertAuthorizerAllows = (sql: string) => {
    if (/\bsqlite_master\b/i.test(sql) || /\bpragma_/i.test(sql) || /^\s*PRAGMA\b/i.test(sql)) {
      throw new Error(`plugin.db authorizer refused disallowed metadata SQL: ${sql}`);
    }
  };

  const server = net.createServer((socket) => {
    let buffer = Buffer.alloc(0);
    socket.on("data", (chunk) => {
      buffer = Buffer.concat([buffer, chunk]);
      while (buffer.length >= 4) {
        const len = buffer.readUInt32BE(0);
        if (buffer.length < 4 + len) break;
        const req = JSON.parse(buffer.subarray(4, 4 + len).toString("utf8")) as {
          requestId: string;
          call: { method: string; params: Record<string, unknown> };
        };
        buffer = buffer.subarray(4 + len);

        let reply: Record<string, unknown>;
        try {
          const { method, params } = req.call;
          if (method === "plugin.db.batch") {
            const stmts = params.statements as Array<{ sql: string; params?: unknown[] }>;
            const changes: number[] = [];
            rawDb.exec("BEGIN IMMEDIATE");
            try {
              for (const s of stmts) {
                assertAuthorizerAllows(s.sql);
                const res = rawDb.prepare(s.sql).run(...((s.params ?? []) as never[]));
                changes.push(Number(res.changes ?? 0));
              }
              rawDb.exec("COMMIT");
            } catch (batchErr) {
              rawDb.exec("ROLLBACK");
              throw batchErr;
            }
            reply = {
              result: {
                totalChanges: changes.reduce((a, b) => a + b, 0),
                statementChanges: changes,
                elapsedMs: 1,
              },
            };
          } else if (method === "plugin.db.execute") {
            const sql = String(params.sql);
            assertAuthorizerAllows(sql);
            const res = rawDb.prepare(sql).run(...((params.params ?? []) as never[]));
            const ch = Number(res.changes ?? 0);
            reply = { result: { totalChanges: ch, statementChanges: [ch], elapsedMs: 1 } };
          } else if (method === "plugin.db.query") {
            const sql = String(params.sql);
            assertAuthorizerAllows(sql);
            const stmt = rawDb.prepare(sql);
            const rawRows = stmt.all(...((params.params ?? []) as never[])) as Array<
              Record<string, unknown>
            >;
            const columns = rawRows.length > 0 ? Object.keys(rawRows[0]!) : [];
            const rows = rawRows.map((r) => columns.map((c) => r[c]));
            reply = { result: { columns, rows, truncated: false } };
          } else {
            reply = { error: { code: -32601, message: "method not found" } };
          }
        } catch (err) {
          reply = {
            error: { code: -32000, message: err instanceof Error ? err.message : String(err) },
          };
        }

        const respBuf = Buffer.from(
          JSON.stringify({ version: 1, requestId: req.requestId, ...reply }),
          "utf8",
        );
        const frame = Buffer.alloc(4 + respBuf.length);
        frame.writeUInt32BE(respBuf.length, 0);
        respBuf.copy(frame, 4);
        socket.end(frame);
      }
    });
  });

  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(sockPath, () => resolve());
  });
  writeFileSync(
    path.join(dir, "daemon-ipc-endpoint.json"),
    JSON.stringify({ version: 1, path: sockPath, token: "d1d9-test-token" }),
    { mode: 0o600 },
  );

  const db = createPluginDbClientAdapter(
    new GatewayPluginDbClient({
      pluginToken: "nx_plg_gateway_d1d9",
      nexusHome: dir,
    }),
  );

  let closed = false;
  return {
    nexusHome: dir,
    rawDb,
    db,
    close: async () => {
      if (closed) return;
      closed = true;
      await new Promise<void>((resolve) => server.close(() => resolve()));
      rawDb.close();
      rmSync(dir, { recursive: true, force: true });
    },
  };
}

async function seedOwnerAndEnableRemoteAccess(db: Client, now: number): Promise<void> {
  const passkey = makeEs256Passkey();
  await db.execute({
    sql: `INSERT INTO gateway_owner_devices
            (device_id, label, role, owner_name, device_kind, auth_kind, public_key_spki_b64,
             credential_id, key_epoch, status, grant_revision, resources_json, operate_expires_at,
             created_at, approved_at, core_sync_pending, last_synced_grant_revision)
          VALUES ('dev_owner_1', 'Owner Phone', 'owner', 'Owner', 'phone', 'webauthn_es256', ?, ?, 1,
                  'active', 1, '{}', NULL, ?, ?, 0, 1)`,
    args: [passkey.spkiB64, passkey.credentialId, now, now],
  });
  await updateRemoteAccessPolicy(db, {
    enabled: true,
    carrierMode: "direct",
    publicUrl: "https://node.example.com",
    now,
  });
}

async function issueAndClaimDesktop(
  db: Client,
  now: number,
  label = "Desktop Client",
  nodeId = "node_d1d9",
) {
  const key = makeEd25519Key();
  const issued = await issueDeviceEnrollment(db, { now });
  const proofMsg = canonicalEnrollmentProofPayload({
    nodeId,
    enrollmentCode: issued.pairingCode,
    publicKeyFingerprint: key.fingerprint,
  });
  const claimed = await claimDeviceEnrollment(db, {
    pairingCode: issued.pairingCode,
    label,
    deviceKind: "desktop",
    authKind: "ed25519",
    publicKeySpkiB64: key.spkiB64,
    nodeId,
    proofSignatureB64: key.sign(proofMsg),
    allowedOrigins: ["https://node.example.com"],
    now: now + 1,
  });
  return { key, issued, claimed, nodeId };
}

describe("Domain 2 — Device Approval & Initial Core Sync Contract (D1–D9)", () => {
  const closers: Array<() => Promise<void>> = [];

  afterEach(async () => {
    while (closers.length > 0) {
      const fn = closers.pop()!;
      await fn().catch(() => undefined);
    }
  });

  it("D1: Issued, valid claim before expiry -> atomically claim once -> claimed; no device or Core call", async () => {
    const h = await startPluginDbHarness();
    closers.push(h.close);
    const now = 1_771_000_000_000;
    await seedOwnerAndEnableRemoteAccess(h.db, now);

    const { key, issued, claimed, nodeId } = await issueAndClaimDesktop(h.db, now, "D1 Laptop");
    expect(claimed.status).toBe("pending_approval");
    const dbRow = h.rawDb
      .prepare("SELECT status FROM gateway_device_enrollments WHERE enrollment_id = ?")
      .get(claimed.enrollmentId) as { status: string };
    expect(dbRow.status).toBe("claimed");

    // Second claim of the same pairing code must lose atomically with 409.
    const proofMsg = canonicalEnrollmentProofPayload({
      nodeId,
      enrollmentCode: issued.pairingCode,
      publicKeyFingerprint: key.fingerprint,
    });
    await expect(
      claimDeviceEnrollment(h.db, {
        pairingCode: issued.pairingCode,
        label: "D1 Replay",
        deviceKind: "desktop",
        authKind: "ed25519",
        publicKeySpkiB64: key.spkiB64,
        nodeId,
        proofSignatureB64: key.sign(proofMsg),
        allowedOrigins: ["https://node.example.com"],
        now: now + 2,
      }),
    ).rejects.toMatchObject({ status: 409, code: "pairing_code_already_used" });

    // No device row created for the claim.
    const devCount = h.rawDb
      .prepare("SELECT COUNT(*) AS n FROM gateway_owner_devices WHERE COALESCE(role, 'device') = 'device'")
      .get() as { n: number };
    expect(devCount.n).toBe(0);
  });

  it("D2: Refusal, expiry, or competing approval wins -> losing writes create no device, grants, audit, or Core call", async () => {
    const h = await startPluginDbHarness();
    closers.push(h.close);
    const now = 1_771_000_100_000;
    await seedOwnerAndEnableRemoteAccess(h.db, now);

    // Case A: Interleaved refusal beats competing approval.
    const c1 = await issueAndClaimDesktop(h.db, now, "D2 Refused Laptop");
    let syncCallsA = 0;
    let interleavedRefuse = false;
    const racingRefuseDb = new Proxy(h.db, {
      get(target, prop, receiver) {
        if (prop === "batch") {
          return async (...args: Parameters<typeof target.batch>) => {
            if (!interleavedRefuse) {
              interleavedRefuse = true;
              await refuseDeviceEnrollment(h.db, {
                enrollmentId: c1.claimed.enrollmentId,
                reason: "d2_refuse_wins",
                now: now + 2,
              });
            }
            return target.batch(...args);
          };
        }
        return Reflect.get(target, prop, receiver);
      },
    });
    await expect(
      approveDeviceEnrollment(racingRefuseDb, {
        enrollmentId: c1.claimed.enrollmentId,
        confirmationCode: c1.claimed.confirmationCode,
        keyEpoch: 1,
        now: now + 2,
        sync: {
          syncPolicy: async () => undefined,
          syncDevice: async () => {
            syncCallsA += 1;
          },
        },
      }),
    ).rejects.toMatchObject({ status: 409, code: "enrollment_not_claimed" });
    expect(syncCallsA).toBe(0);

    // Case B: Expiry beats competing approval.
    const c2 = await issueAndClaimDesktop(h.db, now, "D2 Expired Laptop");
    let syncCallsB = 0;
    await expect(
      approveDeviceEnrollment(h.db, {
        enrollmentId: c2.claimed.enrollmentId,
        confirmationCode: c2.claimed.confirmationCode,
        keyEpoch: 1,
        now: c2.claimed.expiresAt + 1,
        sync: {
          syncPolicy: async () => undefined,
          syncDevice: async () => {
            syncCallsB += 1;
          },
        },
      }),
    ).rejects.toMatchObject({ status: 410, code: "enrollment_expired" });
    expect(syncCallsB).toBe(0);

    // Case C: Two competing approvals — only winner creates 1 device/grant/audit and calls Core once.
    const c3 = await issueAndClaimDesktop(h.db, now, "D2 Competing Laptop");
    const syncedC: DeviceAuthorityDeviceSyncParams[] = [];
    const syncC: DeviceAuthoritySync = {
      syncPolicy: async () => undefined,
      syncDevice: async (input) => {
        syncedC.push(input);
      },
    };
    const [r1, r2] = await Promise.allSettled([
      approveDeviceEnrollment(h.db, {
        enrollmentId: c3.claimed.enrollmentId,
        confirmationCode: c3.claimed.confirmationCode,
        keyEpoch: 1,
        now: now + 3,
        sync: syncC,
      }),
      approveDeviceEnrollment(h.db, {
        enrollmentId: c3.claimed.enrollmentId,
        confirmationCode: c3.claimed.confirmationCode,
        keyEpoch: 1,
        now: now + 3,
        sync: syncC,
      }),
    ]);
    const wins = [r1, r2].filter((r) => r.status === "fulfilled");
    const losses = [r1, r2].filter((r) => r.status === "rejected");
    expect(wins).toHaveLength(1);
    expect(losses).toHaveLength(1);
    expect(syncedC).toHaveLength(1);

    const devRows = h.rawDb
      .prepare("SELECT device_id FROM gateway_owner_devices WHERE COALESCE(role, 'device') = 'device'")
      .all() as Array<{ device_id: string }>;
    expect(devRows).toHaveLength(1);
    const auditRows = h.rawDb
      .prepare("SELECT device_id FROM gateway_access_audit WHERE event_type = 'enrollment.approved'")
      .all() as Array<{ device_id: string }>;
    expect(auditRows).toHaveLength(1);

    // Case D: Second approval of an already-in-flight enrollment returns 409 with ZERO Core calls
    // (no pre-approval global drain and no duplicate sync of in-flight A).
    const c4 = await issueAndClaimDesktop(h.db, now + 10, "D2 In-Flight Laptop");
    let releaseFirstSync!: () => void;
    const firstSyncEntered = new Promise<void>((resolve) => {
      releaseFirstSync = resolve;
    });
    let allowFirstSyncFinish!: () => void;
    const firstSyncGate = new Promise<void>((resolve) => {
      allowFirstSyncFinish = resolve;
    });
    let syncCallsAInFlight = 0;
    let syncCallsBCompetitor = 0;
    const pFirst = approveDeviceEnrollment(h.db, {
      enrollmentId: c4.claimed.enrollmentId,
      confirmationCode: c4.claimed.confirmationCode,
      keyEpoch: 1,
      now: now + 12,
      sync: {
        syncPolicy: async () => undefined,
        syncDevice: async () => {
          syncCallsAInFlight += 1;
          releaseFirstSync();
          await firstSyncGate;
        },
      },
    });
    await firstSyncEntered;
    await expect(
      approveDeviceEnrollment(h.db, {
        enrollmentId: c4.claimed.enrollmentId,
        confirmationCode: c4.claimed.confirmationCode,
        keyEpoch: 1,
        now: now + 13,
        sync: {
          syncPolicy: async () => undefined,
          syncDevice: async () => {
            syncCallsBCompetitor += 1;
          },
        },
      }),
    ).rejects.toMatchObject({ status: 409, code: "enrollment_not_claimed" });
    expect(syncCallsBCompetitor).toBe(0);
    expect(syncCallsAInFlight).toBe(1);
    allowFirstSyncFinish();
    await pFirst;
  });

  it("D3: Validated approval -> atomic pending witness (core_sync_pending=1, last_synced_grant_revision=0), grants, audit, exact saved ID/epoch/rev sent to Core", async () => {
    const h = await startPluginDbHarness();
    closers.push(h.close);
    const now = 1_771_000_200_000;
    await seedOwnerAndEnableRemoteAccess(h.db, now);
    const { claimed } = await issueAndClaimDesktop(h.db, now, "D3 Laptop");

    let observedAtSyncTime:
      | {
          device_id: string;
          status: string;
          key_epoch: number;
          grant_revision: number;
          core_sync_pending: number;
          last_synced_grant_revision: number;
          grant_count: number;
          audit_count: number;
        }
      | undefined;
    let sentPayload: DeviceAuthorityDeviceSyncParams | undefined;

    const approved = await approveDeviceEnrollment(h.db, {
      enrollmentId: claimed.enrollmentId,
      confirmationCode: claimed.confirmationCode,
      keyEpoch: 1,
      now: now + 2,
      sync: {
        syncPolicy: async () => undefined,
        syncDevice: async (input) => {
          sentPayload = input;
          const row = h.rawDb
            .prepare(
              `SELECT device_id, status, key_epoch, grant_revision, core_sync_pending, last_synced_grant_revision
               FROM gateway_owner_devices WHERE device_id = ?`,
            )
            .get(input.deviceId) as {
            device_id: string;
            status: string;
            key_epoch: number;
            grant_revision: number;
            core_sync_pending: number;
            last_synced_grant_revision: number;
          };
          const grants = h.rawDb
            .prepare("SELECT COUNT(*) AS n FROM gateway_device_grants WHERE device_id = ?")
            .get(input.deviceId) as { n: number };
          const audits = h.rawDb
            .prepare("SELECT COUNT(*) AS n FROM gateway_access_audit WHERE event_type = 'enrollment.approved' AND device_id = ?")
            .get(input.deviceId) as { n: number };
          observedAtSyncTime = { ...row, grant_count: grants.n, audit_count: audits.n };
        },
      },
    });

    expect(observedAtSyncTime).toEqual({
      device_id: approved.device.deviceId,
      status: "active",
      key_epoch: 1,
      grant_revision: 1,
      core_sync_pending: 1,
      last_synced_grant_revision: 0,
      grant_count: 1,
      audit_count: 1,
    });
    expect(sentPayload).toMatchObject({
      deviceId: approved.device.deviceId,
      status: "active",
      keyEpoch: 1,
      grantRevision: 1,
      scopes: ["read"],
    });
  });

  it("D4: Pending device -> status returns pending_approval without deviceId; challenge, verify, and session resolution are denied", async () => {
    const h = await startPluginDbHarness();
    closers.push(h.close);
    const now = 1_771_000_300_000;
    await seedOwnerAndEnableRemoteAccess(h.db, now);
    const { key, claimed, nodeId } = await issueAndClaimDesktop(h.db, now, "D4 Pending Laptop");

    // Hold sync failure so device stays durably pending (core_sync_pending=1, last_synced_grant_revision=0).
    await expect(
      approveDeviceEnrollment(h.db, {
        enrollmentId: claimed.enrollmentId,
        confirmationCode: claimed.confirmationCode,
        keyEpoch: 1,
        now: now + 2,
        sync: {
          syncPolicy: async () => undefined,
          syncDevice: async () => {
            throw new Error("core_temporarily_unreachable");
          },
        },
      }),
    ).rejects.toMatchObject({ status: 503, code: "device_authority_sync_failed" });

    const dev = h.rawDb
      .prepare("SELECT device_id FROM gateway_owner_devices WHERE label = 'D4 Pending Laptop'")
      .get() as { device_id: string };

    // 1. Enrollment status returns pending_approval WITHOUT deviceId.
    const status = await getDeviceEnrollmentStatus(h.db, {
      enrollmentId: claimed.enrollmentId,
      publicKeyFingerprint: key.fingerprint,
      nodeId,
      keyEpoch: 1,
      now: now + 3,
    });
    expect(status).toEqual({
      status: "pending_approval",
      enrollmentId: claimed.enrollmentId,
      expiresAt: claimed.expiresAt,
    });
    expect("deviceId" in status).toBe(false);

    // 2. Challenge issue denied with device_approval_sync_pending.
    await expect(
      issueDeviceAuthChallenge(h.db, {
        deviceId: dev.device_id,
        nodeId,
        keyEpoch: 1,
        now: now + 3,
      }),
    ).rejects.toMatchObject({ status: 403, code: "device_approval_sync_pending" });

    // 3. Challenge verification denied with device_approval_sync_pending even if a pre-existing challenge row existed.
    h.rawDb
      .prepare(
        `INSERT INTO gateway_device_challenges (challenge_id, device_id, challenge_b64, expires_at, created_at)
         VALUES ('dchg_d4_pre', ?, 'Y2hhbGxlbmdl', ?, ?)`,
      )
      .run(dev.device_id, now + 60_000, now + 3);
    const authPayload = canonicalDeviceAuthPayload({
      nodeId,
      deviceId: dev.device_id,
      keyEpoch: 1,
      challengeB64: "Y2hhbGxlbmdl",
    });
    await expect(
      verifyDeviceAuthChallenge(h.db, {
        deviceId: dev.device_id,
        challengeId: "dchg_d4_pre",
        keyEpoch: 1,
        expectedNodeKeyEpoch: 1,
        signatureB64: key.sign(authPayload),
        nodeId,
        allowedOrigins: ["https://node.example.com"],
        now: now + 4,
      }),
    ).rejects.toMatchObject({ status: 403, code: "device_approval_sync_pending" });

    // 4. Session resolution denied with invalid_session even if a session + credential row existed.
    const tok = "nx_dev_d4_pending_session_token_1234";
    h.rawDb
      .prepare(
        `INSERT INTO gateway_device_sessions
           (session_id, token_hash, device_id, key_epoch, policy_revision, expires_at, created_at, last_seen_at, last_activity_at)
         VALUES ('dvs_d4_1', ?, ?, 1, 1, ?, ?, ?, ?)`,
      )
      .run(sha256Hex(tok), dev.device_id, now + 600_000, now + 3, now + 3, now + 3);
    h.rawDb
      .prepare(
        `INSERT INTO gateway_credentials
           (credential_id, principal_id, kind, secret_hash, scopes_json, expires_at, revoked_at, created_at, metadata_json)
         VALUES ('dvs_d4_1', ?, 'device', ?, '[]', ?, NULL, ?, '{}')`,
      )
      .run(dev.device_id, sha256Hex(tok), now + 600_000, now + 3);
    const resolved = await resolveActiveDeviceSession(h.db, { token: tok, now: now + 4 });
    expect(resolved).toEqual({ ok: false, reason: "invalid_session" });
  });

  it("D5: Pending -> confirmed only after conditional durable ack; duplicate confirmation is idempotent; confirmed device exposes approved & authenticates", async () => {
    const h = await startPluginDbHarness();
    closers.push(h.close);
    const now = 1_771_000_400_000;
    await seedOwnerAndEnableRemoteAccess(h.db, now);
    const { key, claimed, nodeId } = await issueAndClaimDesktop(h.db, now, "D5 Laptop");

    // Simulate duplicate confirmation race: while syncDevice is returning, another confirmation
    // already cleared core_sync_pending=0, last_synced_grant_revision=1 so the conditional UPDATE
    // sees rowsAffected === 0 and rechecks durable state (idempotent confirmed!).
    const approved = await approveDeviceEnrollment(h.db, {
      enrollmentId: claimed.enrollmentId,
      confirmationCode: claimed.confirmationCode,
      keyEpoch: 1,
      now: now + 2,
      sync: {
        syncPolicy: async () => undefined,
        syncDevice: async (input) => {
          h.rawDb
            .prepare(
              `UPDATE gateway_owner_devices
               SET core_sync_pending = 0, last_synced_grant_revision = 1
               WHERE device_id = ?`,
            )
            .run(input.deviceId);
        },
      },
    });

    const row = h.rawDb
      .prepare("SELECT core_sync_pending, last_synced_grant_revision FROM gateway_owner_devices WHERE device_id = ?")
      .get(approved.device.deviceId) as { core_sync_pending: number; last_synced_grant_revision: number };
    expect(row).toEqual({ core_sync_pending: 0, last_synced_grant_revision: 1 });

    // Confirmed device exposes approved + proceeds through full challenge -> verify -> session resolution.
    const status = await getDeviceEnrollmentStatus(h.db, {
      enrollmentId: claimed.enrollmentId,
      publicKeyFingerprint: key.fingerprint,
      nodeId,
      keyEpoch: 1,
      now: now + 3,
    });
    expect(status).toMatchObject({ status: "approved", deviceId: approved.device.deviceId });

    const chg = await issueDeviceAuthChallenge(h.db, {
      deviceId: approved.device.deviceId,
      nodeId,
      keyEpoch: 1,
      now: now + 4,
    });
    const authPayload = canonicalDeviceAuthPayload({
      nodeId,
      deviceId: approved.device.deviceId,
      keyEpoch: 1,
      challengeB64: chg.challengeB64,
    });
    const sess = await verifyDeviceAuthChallenge(h.db, {
      deviceId: approved.device.deviceId,
      challengeId: chg.challengeId,
      keyEpoch: 1,
      expectedNodeKeyEpoch: 1,
      signatureB64: key.sign(authPayload),
      nodeId,
      allowedOrigins: ["https://node.example.com"],
      now: now + 5,
    });
    const resolved = await resolveActiveDeviceSession(h.db, { token: sess.token, now: now + 6 });
    expect(resolved.ok).toBe(true);
  });

  it("D6: Storage error (SQLITE_BUSY), missing required fields, or missing linked device -> fail closed on approval and every D4 path; never infer older schema", async () => {
    const h = await startPluginDbHarness();
    closers.push(h.close);
    const now = 1_771_000_500_000;
    await seedOwnerAndEnableRemoteAccess(h.db, now);
    const { key, claimed, nodeId } = await issueAndClaimDesktop(h.db, now, "D6 Laptop");

    // Put device into pending state.
    await expect(
      approveDeviceEnrollment(h.db, {
        enrollmentId: claimed.enrollmentId,
        confirmationCode: claimed.confirmationCode,
        keyEpoch: 1,
        now: now + 2,
        sync: {
          syncPolicy: async () => undefined,
          syncDevice: async () => {
            throw new Error("sync_down");
          },
        },
      }),
    ).rejects.toMatchObject({ status: 503 });

    const dev = h.rawDb
      .prepare("SELECT device_id FROM gateway_owner_devices WHERE label = 'D6 Laptop'")
      .get() as { device_id: string };

    // 1. Transient SQLITE_BUSY on gateway_owner_devices read -> MUST fail closed (never infer older schema!).
    const busyOnDeviceReadDb = new Proxy(h.db, {
      get(target, prop, receiver) {
        if (prop === "execute") {
          return async (stmt: Parameters<typeof target.execute>[0]) => {
            const sql = typeof stmt === "string" ? stmt : (stmt as { sql: string }).sql;
            if (sql.includes("FROM gateway_owner_devices")) {
              throw new Error("SQLITE_BUSY: database is locked");
            }
            return target.execute(stmt);
          };
        }
        return Reflect.get(target, prop, receiver);
      },
    });

    await expect(
      getDeviceEnrollmentStatus(busyOnDeviceReadDb, {
        enrollmentId: claimed.enrollmentId,
        publicKeyFingerprint: key.fingerprint,
        nodeId,
        keyEpoch: 1,
        now: now + 3,
      }),
    ).rejects.toThrow(/SQLITE_BUSY/);

    await expect(
      issueDeviceAuthChallenge(busyOnDeviceReadDb, {
        deviceId: dev.device_id,
        nodeId,
        keyEpoch: 1,
        now: now + 3,
      }),
    ).rejects.toThrow(/SQLITE_BUSY/);

    h.rawDb
      .prepare(
        `INSERT INTO gateway_device_challenges (challenge_id, device_id, challenge_b64, expires_at, created_at)
         VALUES ('dchg_d6_busy', ?, 'Y2hhbGxlbmdl', ?, ?)`,
      )
      .run(dev.device_id, now + 60_000, now + 3);
    const authPayload = canonicalDeviceAuthPayload({
      nodeId,
      deviceId: dev.device_id,
      keyEpoch: 1,
      challengeB64: "Y2hhbGxlbmdl",
    });
    await expect(
      verifyDeviceAuthChallenge(busyOnDeviceReadDb, {
        deviceId: dev.device_id,
        challengeId: "dchg_d6_busy",
        keyEpoch: 1,
        expectedNodeKeyEpoch: 1,
        signatureB64: key.sign(authPayload),
        nodeId,
        allowedOrigins: ["https://node.example.com"],
        now: now + 4,
      }),
    ).rejects.toThrow(/SQLITE_BUSY/);

    const tok = "nx_dev_d6_busy_session_token_1234";
    h.rawDb
      .prepare(
        `INSERT INTO gateway_device_sessions
           (session_id, token_hash, device_id, key_epoch, policy_revision, expires_at, created_at, last_seen_at, last_activity_at)
         VALUES ('dvs_d6_1', ?, ?, 1, 1, ?, ?, ?, ?)`,
      )
      .run(sha256Hex(tok), dev.device_id, now + 600_000, now + 3, now + 3, now + 3);
    h.rawDb
      .prepare(
        `INSERT INTO gateway_credentials
           (credential_id, principal_id, kind, secret_hash, scopes_json, expires_at, revoked_at, created_at, metadata_json)
         VALUES ('dvs_d6_1', ?, 'device', ?, '[]', ?, NULL, ?, '{}')`,
      )
      .run(dev.device_id, sha256Hex(tok), now + 600_000, now + 3);
    const busySess = await resolveActiveDeviceSession(busyOnDeviceReadDb, {
      token: tok,
      now: now + 4,
      enforceRemoteAccessEnabled: false,
    });
    expect(busySess).toEqual({ ok: false, reason: "invalid_session" });

    // 2. Missing required fields (core_sync_pending omitted/null in result row) -> fail closed on status & auth!
    const missingSyncFieldDb = new Proxy(h.db, {
      get(target, prop, receiver) {
        if (prop === "execute") {
          return async (stmt: Parameters<typeof target.execute>[0]) => {
            const res = await target.execute(stmt);
            const sql = typeof stmt === "string" ? stmt : (stmt as { sql: string }).sql;
            if (sql.includes("FROM gateway_owner_devices")) {
              return {
                ...res,
                rows: res.rows.map((r) => ({
                  ...r,
                  core_sync_pending: null,
                  last_synced_grant_revision: null,
                })),
              } as typeof res;
            }
            return res;
          };
        }
        return Reflect.get(target, prop, receiver);
      },
    });
    await expect(
      getDeviceEnrollmentStatus(missingSyncFieldDb, {
        enrollmentId: claimed.enrollmentId,
        publicKeyFingerprint: key.fingerprint,
        nodeId,
        keyEpoch: 1,
        now: now + 5,
      }),
    ).rejects.toMatchObject({ status: 500, code: "device_sync_state_invalid" });
    await expect(
      issueDeviceAuthChallenge(missingSyncFieldDb, {
        deviceId: dev.device_id,
        nodeId,
        keyEpoch: 1,
        now: now + 5,
      }),
    ).rejects.toMatchObject({ status: 500, code: "device_sync_state_invalid" });

    // 3. Missing linked device on an approved enrollment -> fail closed!
    h.rawDb.prepare("DELETE FROM gateway_owner_devices WHERE device_id = ?").run(dev.device_id);
    await expect(
      getDeviceEnrollmentStatus(h.db, {
        enrollmentId: claimed.enrollmentId,
        publicKeyFingerprint: key.fingerprint,
        nodeId,
        keyEpoch: 1,
        now: now + 6,
      }),
    ).rejects.toMatchObject({ status: 500, code: "approved_device_missing" });

    // 4. Transient SQLITE_BUSY during approveDeviceEnrollment initial read -> fails closed with zero Core calls.
    const c2 = await issueAndClaimDesktop(h.db, now + 10, "D6 Busy Approve");
    let syncCallsOnBusyApprove = 0;
    const busyApproveDb = new Proxy(h.db, {
      get(target, prop, receiver) {
        if (prop === "execute") {
          return async () => {
            throw new Error("SQLITE_BUSY: database is locked");
          };
        }
        return Reflect.get(target, prop, receiver);
      },
    });
    await expect(
      approveDeviceEnrollment(busyApproveDb, {
        enrollmentId: c2.claimed.enrollmentId,
        confirmationCode: c2.claimed.confirmationCode,
        keyEpoch: 1,
        now: now + 12,
        sync: {
          syncPolicy: async () => undefined,
          syncDevice: async () => {
            syncCallsOnBusyApprove += 1;
          },
        },
      }),
    ).rejects.toThrow(/SQLITE_BUSY/);
    expect(syncCallsOnBusyApprove).toBe(0);

    // 5. Approval batch commits then throws AND immediate reread throws SQLITE_BUSY ->
    // coordinator STILL wakes unconditionally, retries failed read, and converges the committed winner!
    const c3 = await issueAndClaimDesktop(h.db, now + 20, "D6 Uncertain Commit Busy Reread");
    let busyReadsRemaining = 2;
    let committedCoreCalls = 0;
    const busyThenOkDb = new Proxy(h.db, {
      get(target, prop, receiver) {
        if (prop === "batch") {
          return async (...args: Parameters<typeof target.batch>) => {
            await target.batch(...args);
            throw new Error("ETIMEDOUT: lost batch commit reply");
          };
        }
        if (prop === "execute") {
          return async (stmt: Parameters<typeof target.execute>[0]) => {
            const sql = typeof stmt === "string" ? stmt : (stmt as { sql: string }).sql;
            if (busyReadsRemaining > 0 && sql.includes("core_sync_pending = 1")) {
              busyReadsRemaining -= 1;
              throw new Error("SQLITE_BUSY: transient read failure on recovery");
            }
            return target.execute(stmt);
          };
        }
        return Reflect.get(target, prop, receiver);
      },
    });
    const d6Coord = startGatewayCoreDeviceSyncRecovery({
      db: busyThenOkDb,
      sync: {
        syncPolicy: async () => undefined,
        syncDevice: async () => {
          committedCoreCalls += 1;
        },
      },
      initialBackoffMs: 15,
      maxBackoffMs: 50,
    });
    closers.push(() => d6Coord.stop());
    await expect(
      approveDeviceEnrollment(busyThenOkDb, {
        enrollmentId: c3.claimed.enrollmentId,
        confirmationCode: c3.claimed.confirmationCode,
        keyEpoch: 1,
        now: now + 22,
        sync: {
          syncPolicy: async () => undefined,
          syncDevice: async () => {
            committedCoreCalls += 1;
          },
        },
      }),
    ).rejects.toThrow(/lost batch commit reply/);
    await waitFor(async () => {
      const st = await getDeviceEnrollmentStatus(h.db, {
        enrollmentId: c3.claimed.enrollmentId,
        publicKeyFingerprint: c3.key.fingerprint,
        nodeId: c3.nodeId,
        keyEpoch: 1,
        now: now + 25,
      });
      return st.status === "approved";
    });
    expect(committedCoreCalls).toBe(1);
    await waitFor(() => !d6Coord.getDiagnostics().timerArmed);

    // 6. Late commit visibility separately from BUSY:
    // Idle -> notifyCoreDeviceSyncPending(db, 'dev_late_c') -> clean empty read -> commit 'dev_late_c'
    // 25ms later -> coordinator MUST retain the uncertain target across the clean empty read and converge!
    const lateSynced: string[] = [];
    const lateCoord = startGatewayCoreDeviceSyncRecovery({
      db: h.db,
      sync: {
        syncPolicy: async () => undefined,
        syncDevice: async (input) => {
          lateSynced.push(input.deviceId);
        },
      },
      initialBackoffMs: 15,
      maxBackoffMs: 40,
      uncertainCommitHorizonMs: 1_000,
    });
    closers.push(() => lateCoord.stop());
    await waitFor(() => !lateCoord.getDiagnostics().timerArmed);

    notifyCoreDeviceSyncPending(h.db, "dev_late_c");
    // Give the coordinator time to complete its first CLEAN empty read (before commit lands).
    await new Promise((r) => setTimeout(r, 20));
    expect(lateSynced).toEqual([]);
    expect(lateCoord.getDiagnostics().timerArmed).toBe(true);

    // Now the late commit lands in durable storage.
    const lateKey = makeEd25519Key();
    h.rawDb
      .prepare(
        `INSERT INTO gateway_owner_devices
           (device_id, label, role, owner_name, device_kind, auth_kind, public_key_spki_b64,
            credential_id, key_epoch, status, grant_revision, resources_json, operate_expires_at,
            created_at, approved_at, core_sync_pending, last_synced_grant_revision)
         VALUES ('dev_late_c', 'Late Commit Laptop', 'device', NULL, 'desktop', 'ed25519', ?, NULL, 1,
                 'active', 1, '{}', NULL, ?, ?, 1, 0)`,
      )
      .run(lateKey.spkiB64, now + 30, now + 30);
    h.rawDb
      .prepare("INSERT INTO gateway_device_grants (device_id, scope, granted_at, updated_at) VALUES ('dev_late_c', 'read', ?, ?)")
      .run(now + 30, now + 30);

    await waitFor(() => {
      const r = h.rawDb
        .prepare("SELECT core_sync_pending, last_synced_grant_revision FROM gateway_owner_devices WHERE device_id = 'dev_late_c'")
        .get() as { core_sync_pending: number; last_synced_grant_revision: number };
      return r.core_sync_pending === 0 && r.last_synced_grant_revision === 1;
    });
    expect(lateSynced).toEqual(["dev_late_c"]);
    await waitFor(() => !lateCoord.getDiagnostics().timerArmed);
  });

  it("D7: Lost reply after Core committed / transient failure -> automatic Gateway recovery converges to D5 with same ID, 1 device, 1 audit, and stops timers (plus permanent rejection stays blocked)", async () => {
    const persistDir = mkdtempSync(path.join(os.tmpdir(), "gw-d7-persist-"));
    closers.push(async () => rmSync(persistDir, { recursive: true, force: true }));
    const dbFile = path.join(persistDir, "nexus.db");
    const h = await startPluginDbHarness(dbFile);
    closers.push(h.close);

    const now = 1_771_000_600_000;
    await seedOwnerAndEnableRemoteAccess(h.db, now);
    const { key, claimed, nodeId } = await issueAndClaimDesktop(h.db, now, "D7 Lost Reply Laptop");

    // Recording Core stub: attempt 1 commits on Core then loses reply (ETIMEDOUT); attempt 2 succeeds.
    const coreLedger = new Map<string, DeviceAuthorityDeviceSyncParams[]>();
    let attempts = 0;
    const coreSync: DeviceAuthoritySync = {
      syncPolicy: async () => undefined,
      syncDevice: async (input) => {
        attempts += 1;
        const hist = coreLedger.get(input.deviceId) ?? [];
        hist.push(input);
        coreLedger.set(input.deviceId, hist);
        if (attempts === 1) {
          throw new Error("ETIMEDOUT: reply lost after Core commit");
        }
      },
    };

    // Start real Gateway recovery coordinator (NO manual reconcilePendingCoreDeviceAuthoritySync calls!).
    const coordinator = startGatewayCoreDeviceSyncRecovery({
      db: h.db,
      sync: coreSync,
      initialBackoffMs: 15,
      maxBackoffMs: 60,
    });
    closers.push(() => coordinator.stop());

    // Initial approveDeviceEnrollment sees lost reply, rejects with 503, and wakes coordinator automatically.
    await expect(
      approveDeviceEnrollment(h.db, {
        enrollmentId: claimed.enrollmentId,
        confirmationCode: claimed.confirmationCode,
        keyEpoch: 1,
        now: now + 2,
        sync: coreSync,
      }),
    ).rejects.toMatchObject({ status: 503, code: "device_authority_sync_failed" });

    // Wait for automatic Gateway recovery to converge to D5 without any manual reconcile or API call.
    await waitFor(async () => {
      const st = await getDeviceEnrollmentStatus(h.db, {
        enrollmentId: claimed.enrollmentId,
        publicKeyFingerprint: key.fingerprint,
        nodeId,
        keyEpoch: 1,
        now: now + 5,
      });
      return st.status === "approved";
    });
    await waitFor(() => !coordinator.getDiagnostics().timerArmed);

    expect(coreLedger.size).toBe(1);
    const [committedId] = [...coreLedger.keys()];
    expect(coreLedger.get(committedId!)!.length).toBeGreaterThanOrEqual(2);
    expect(coordinator.getDiagnostics().timerArmed).toBe(false);

    const devCount = h.rawDb
      .prepare("SELECT COUNT(*) AS n FROM gateway_owner_devices WHERE COALESCE(role, 'device') = 'device'")
      .get() as { n: number };
    expect(devCount.n).toBe(1);
    const auditCount = h.rawDb
      .prepare("SELECT COUNT(*) AS n FROM gateway_access_audit WHERE event_type = 'enrollment.approved'")
      .get() as { n: number };
    expect(auditCount.n).toBe(1);

    // Transient HTTP 408 / 429 MUST retry (never classified as permanent) and converge!
    const cTransient408429 = await issueAndClaimDesktop(h.db, now + 8, "D7 Transient 408/429 Laptop");
    let transientStep = 0;
    const transientSync: DeviceAuthoritySync = {
      syncPolicy: async () => undefined,
      syncDevice: async () => {
        transientStep += 1;
        if (transientStep === 1) {
          const e408 = new Error("request timeout") as Error & { status?: number };
          e408.status = 408;
          throw e408;
        }
        if (transientStep === 2) {
          const e429 = new Error("rate limited") as Error & { status?: number };
          e429.status = 429;
          throw e429;
        }
      },
    };
    const transientCoord = startGatewayCoreDeviceSyncRecovery({
      db: h.db,
      sync: transientSync,
      initialBackoffMs: 15,
      maxBackoffMs: 60,
    });
    closers.push(() => transientCoord.stop());
    await expect(
      approveDeviceEnrollment(h.db, {
        enrollmentId: cTransient408429.claimed.enrollmentId,
        confirmationCode: cTransient408429.claimed.confirmationCode,
        keyEpoch: 1,
        now: now + 9,
        sync: transientSync,
      }),
    ).rejects.toMatchObject({ status: 503, code: "device_authority_sync_failed" });
    await waitFor(async () => {
      const st = await getDeviceEnrollmentStatus(h.db, {
        enrollmentId: cTransient408429.claimed.enrollmentId,
        publicKeyFingerprint: cTransient408429.key.fingerprint,
        nodeId: cTransient408429.nodeId,
        keyEpoch: 1,
        now: now + 10,
      });
      return st.status === "approved";
    });
    expect(transientStep).toBe(3);
    expect(transientCoord.getDiagnostics().permanentFailures).toEqual([]);
    await waitFor(() => !transientCoord.getDiagnostics().timerArmed);

    // Permanent rejection via production DaemonIpcError(-32602 INVALID_PARAMS) stays blocked,
    // visible in diagnostics, and stops timers (no spin).
    const cPerm = await issueAndClaimDesktop(h.db, now + 10, "D7 Permanent Reject Laptop");
    const permSync: DeviceAuthoritySync = {
      syncPolicy: async () => undefined,
      syncDevice: async () => {
        throw new DaemonIpcError("invalid device authority payload", -32602, { field: "scopes" });
      },
    };
    const permCoord = startGatewayCoreDeviceSyncRecovery({
      db: h.db,
      sync: permSync,
      initialBackoffMs: 15,
      maxBackoffMs: 60,
    });
    closers.push(() => permCoord.stop());
    await expect(
      approveDeviceEnrollment(h.db, {
        enrollmentId: cPerm.claimed.enrollmentId,
        confirmationCode: cPerm.claimed.confirmationCode,
        keyEpoch: 1,
        now: now + 12,
        sync: permSync,
      }),
    ).rejects.toMatchObject({ status: 400, code: "device_authority_sync_rejected" });
    await waitFor(() => permCoord.getDiagnostics().permanentFailures.length === 1);
    await waitFor(() => !permCoord.getDiagnostics().timerArmed);
    expect(permCoord.getDiagnostics().permanentFailures[0]!.reason).toContain("invalid device authority");
    const permStatus = await getDeviceEnrollmentStatus(h.db, {
      enrollmentId: cPerm.claimed.enrollmentId,
      publicKeyFingerprint: cPerm.key.fingerprint,
      nodeId: cPerm.nodeId,
      keyEpoch: 1,
      now: now + 15,
    });
    expect(permStatus.status).toBe("pending_approval");

    // Three concurrent contenders on the same pending deviceId: hold A, queue B and C behind A,
    // fail A -> FIFO ownership runs B alone (confirms rev=1), then C sees idle (ZERO concurrent Core calls!).
    const contenderKey = makeEd25519Key();
    h.rawDb
      .prepare(
        `INSERT INTO gateway_owner_devices
           (device_id, label, role, owner_name, device_kind, auth_kind, public_key_spki_b64,
            credential_id, key_epoch, status, grant_revision, resources_json, operate_expires_at,
            created_at, approved_at, core_sync_pending, last_synced_grant_revision)
         VALUES ('dev_three_contenders', 'Contender Laptop', 'device', NULL, 'desktop', 'ed25519', ?, NULL, 1,
                 'active', 1, '{}', NULL, ?, ?, 1, 0)`,
      )
      .run(contenderKey.spkiB64, now + 40, now + 40);
    h.rawDb
      .prepare("INSERT INTO gateway_device_grants (device_id, scope, granted_at, updated_at) VALUES ('dev_three_contenders', 'read', ?, ?)")
      .run(now + 40, now + 40);

    let activeCoreCalls = 0;
    let maxConcurrentCoreCalls = 0;
    let totalCoreCalls = 0;
    let enteredA!: () => void;
    const aEntered = new Promise<void>((resolve) => {
      enteredA = resolve;
    });
    let releaseA!: () => void;
    const aGate = new Promise<void>((resolve) => {
      releaseA = resolve;
    });
    const contenderSync: DeviceAuthoritySync = {
      syncPolicy: async () => undefined,
      syncDevice: async () => {
        totalCoreCalls += 1;
        activeCoreCalls += 1;
        maxConcurrentCoreCalls = Math.max(maxConcurrentCoreCalls, activeCoreCalls);
        try {
          if (totalCoreCalls === 1) {
            enteredA();
            await aGate;
            throw new Error("ETIMEDOUT: contender A failed");
          }
          await new Promise((r) => setTimeout(r, 15));
        } finally {
          activeCoreCalls -= 1;
        }
      },
    };
    const pA = reconcileSinglePendingDevice(h.db, contenderSync, "dev_three_contenders");
    await aEntered;
    const pB = reconcileSinglePendingDevice(h.db, contenderSync, "dev_three_contenders");
    const pC = reconcileSinglePendingDevice(h.db, contenderSync, "dev_three_contenders");
    releaseA();
    const [resA, resB, resC] = await Promise.allSettled([pA, pB, pC]);
    expect(resA.status).toBe("rejected");
    expect(resB).toEqual({ status: "fulfilled", value: "confirmed" });
    expect(resC).toEqual({ status: "fulfilled", value: "idle" });
    expect(maxConcurrentCoreCalls).toBe(1);
    expect(totalCoreCalls).toBe(2);
  });

  it("D8: Gateway starts/restarts after crash right after D3 AND after Core committed before local ack -> automatic startup drain converges without API request or manual reconcile", async () => {
    const persistDir = mkdtempSync(path.join(os.tmpdir(), "gw-d8-restart-"));
    closers.push(async () => rmSync(persistDir, { recursive: true, force: true }));
    const dbFileA = path.join(persistDir, "nexus-a.db");
    const dbFileB = path.join(persistDir, "nexus-b.db");
    const now = 1_771_000_700_000;

    // --- Case 1: Crash immediately after D3 winning db.batch (before Core sync) ---
    const h1A = await startPluginDbHarness(dbFileA);
    let h1AClosed = false;
    const closeH1A = async () => {
      if (!h1AClosed) {
        h1AClosed = true;
        await h1A.close();
      }
    };
    closers.push(closeH1A);
    await seedOwnerAndEnableRemoteAccess(h1A.db, now);
    const devA = await issueAndClaimDesktop(h1A.db, now, "D8 Crash Before Core");

    const crashErrA = new Error("crash_after_d3_batch");
    const crashDbA = new Proxy(h1A.db, {
      get(target, prop, receiver) {
        if (prop === "batch") {
          return async (...args: Parameters<typeof target.batch>) => {
            await target.batch(...args);
            throw crashErrA;
          };
        }
        return Reflect.get(target, prop, receiver);
      },
    });
    await expect(
      approveDeviceEnrollment(crashDbA, {
        enrollmentId: devA.claimed.enrollmentId,
        confirmationCode: devA.claimed.confirmationCode,
        keyEpoch: 1,
        now: now + 2,
        sync: { syncPolicy: async () => undefined, syncDevice: async () => undefined },
      }),
    ).rejects.toBe(crashErrA);
    const idA = (
      h1A.rawDb.prepare("SELECT device_id FROM gateway_owner_devices WHERE label = 'D8 Crash Before Core'").get() as {
        device_id: string;
      }
    ).device_id;
    await closeH1A();

    // Restart Gateway on dbFileA with ZERO API calls & ZERO manual reconcile:
    const h2A = await startPluginDbHarness(dbFileA);
    closers.push(h2A.close);
    const coreCommittedA: DeviceAuthorityDeviceSyncParams[] = [];
    const coordA = startGatewayCoreDeviceSyncRecovery({
      db: h2A.db,
      sync: {
        syncPolicy: async () => undefined,
        syncDevice: async (input) => {
          coreCommittedA.push(input);
        },
      },
      initialBackoffMs: 15,
      maxBackoffMs: 60,
    });
    closers.push(() => coordA.stop());
    await waitFor(() => {
      const r = h2A.rawDb
        .prepare("SELECT core_sync_pending, last_synced_grant_revision FROM gateway_owner_devices WHERE device_id = ?")
        .get(idA) as { core_sync_pending: number; last_synced_grant_revision: number };
      return r.core_sync_pending === 0 && r.last_synced_grant_revision === 1;
    });
    await waitFor(() => !coordA.getDiagnostics().timerArmed);
    expect(coreCommittedA[0]).toMatchObject({ deviceId: idA, status: "active", grantRevision: 1 });
    expect(
      await getDeviceEnrollmentStatus(h2A.db, {
        enrollmentId: devA.claimed.enrollmentId,
        publicKeyFingerprint: devA.key.fingerprint,
        nodeId: devA.nodeId,
        keyEpoch: 1,
        now: now + 20,
      }),
    ).toMatchObject({ status: "approved", deviceId: idA });

    // --- Case 2: Restart after Core committed but BEFORE local acknowledgement UPDATE ---
    const h1B = await startPluginDbHarness(dbFileB);
    let h1BClosed = false;
    const closeH1B = async () => {
      if (!h1BClosed) {
        h1BClosed = true;
        await h1B.close();
      }
    };
    closers.push(closeH1B);
    await seedOwnerAndEnableRemoteAccess(h1B.db, now);
    const devB = await issueAndClaimDesktop(h1B.db, now + 10, "D8 Crash Before Ack");

    const coreCommittedB: DeviceAuthorityDeviceSyncParams[] = [];
    const crashErrB = new Error("crash_before_local_ack");
    const crashDbB = new Proxy(h1B.db, {
      get(target, prop, receiver) {
        if (prop === "execute") {
          return async (stmt: Parameters<typeof target.execute>[0]) => {
            const sql = typeof stmt === "string" ? stmt : (stmt as { sql: string }).sql;
            if (sql.includes("SET core_sync_pending = 0")) {
              throw crashErrB;
            }
            return target.execute(stmt);
          };
        }
        return Reflect.get(target, prop, receiver);
      },
    });
    await expect(
      approveDeviceEnrollment(crashDbB, {
        enrollmentId: devB.claimed.enrollmentId,
        confirmationCode: devB.claimed.confirmationCode,
        keyEpoch: 1,
        now: now + 12,
        sync: {
          syncPolicy: async () => undefined,
          syncDevice: async (input) => {
            coreCommittedB.push(input);
          },
        },
      }),
    ).rejects.toMatchObject({ status: 503 });
    const idB = (
      h1B.rawDb.prepare("SELECT device_id FROM gateway_owner_devices WHERE label = 'D8 Crash Before Ack'").get() as {
        device_id: string;
      }
    ).device_id;
    expect(coreCommittedB).toHaveLength(1);
    expect(coreCommittedB[0]!.deviceId).toBe(idB);
    await closeH1B();

    // Restart Gateway on dbFileB with ZERO API calls & ZERO manual reconcile:
    const h2B = await startPluginDbHarness(dbFileB);
    closers.push(h2B.close);
    const coordB = startGatewayCoreDeviceSyncRecovery({
      db: h2B.db,
      sync: {
        syncPolicy: async () => undefined,
        syncDevice: async (input) => {
          coreCommittedB.push(input);
        },
      },
      initialBackoffMs: 15,
      maxBackoffMs: 60,
    });
    closers.push(() => coordB.stop());
    await waitFor(() => {
      const r = h2B.rawDb
        .prepare("SELECT core_sync_pending, last_synced_grant_revision FROM gateway_owner_devices WHERE device_id = ?")
        .get(idB) as { core_sync_pending: number; last_synced_grant_revision: number };
      return r.core_sync_pending === 0 && r.last_synced_grant_revision === 1;
    });
    await waitFor(() => !coordB.getDiagnostics().timerArmed);
    expect(coreCommittedB.length).toBeGreaterThanOrEqual(2);
    expect(coreCommittedB.every((e) => e.deviceId === idB)).toBe(true);
    expect(
      await getDeviceEnrollmentStatus(h2B.db, {
        enrollmentId: devB.claimed.enrollmentId,
        publicKeyFingerprint: devB.key.fingerprint,
        nodeId: devB.nodeId,
        keyEpoch: 1,
        now: now + 20,
      }),
    ).toMatchObject({ status: "approved", deviceId: idB });

    // --- Case 3: Capped adapter (page cap = 2, 3 pending rows a/b/c where a & b permanently fail) ---
    // Keyset pagination must advance past permanent prefix rows to drain c to confirmed, then stop timers.
    const dbFileC = path.join(persistDir, "nexus-c.db");
    const hC = await startPluginDbHarness(dbFileC);
    closers.push(hC.close);
    await seedOwnerAndEnableRemoteAccess(hC.db, now);
    const dummyKey = makeEd25519Key();
    for (const [idx, id] of ["dev_cap_a", "dev_cap_b", "dev_cap_c"].entries()) {
      hC.rawDb
        .prepare(
          `INSERT INTO gateway_owner_devices
             (device_id, label, role, owner_name, device_kind, auth_kind, public_key_spki_b64,
              credential_id, key_epoch, status, grant_revision, resources_json, operate_expires_at,
              created_at, approved_at, core_sync_pending, last_synced_grant_revision)
           VALUES (?, ?, 'device', NULL, 'desktop', 'ed25519', ?, NULL, 1,
                   'active', 1, '{}', NULL, ?, ?, 1, 0)`,
        )
        .run(id, `Capped ${id}`, dummyKey.spkiB64, now + idx, now + idx);
      hC.rawDb
        .prepare("INSERT INTO gateway_device_grants (device_id, scope, granted_at, updated_at) VALUES (?, 'read', ?, ?)")
        .run(id, now + idx, now + idx);
    }
    const cappedDb = new Proxy(hC.db, {
      get(target, prop, receiver) {
        if (prop === "execute") {
          return async (stmt: Parameters<typeof target.execute>[0]) => {
            const res = await target.execute(stmt);
            const sql = typeof stmt === "string" ? stmt : (stmt as { sql: string }).sql;
            if (sql.includes("core_sync_pending = 1") && res.rows.length > 2) {
              return { ...res, rows: res.rows.slice(0, 2) } as typeof res;
            }
            return res;
          };
        }
        return Reflect.get(target, prop, receiver);
      },
    });
    const coordC = startGatewayCoreDeviceSyncRecovery({
      db: cappedDb,
      sync: {
        syncPolicy: async () => undefined,
        syncDevice: async (input) => {
          if (input.deviceId === "dev_cap_a" || input.deviceId === "dev_cap_b") {
            throw new DaemonIpcError(`permanent reject ${input.deviceId}`, -32602);
          }
        },
      },
      initialBackoffMs: 15,
      maxBackoffMs: 60,
    });
    closers.push(() => coordC.stop());
    await waitFor(() => {
      const r = hC.rawDb
        .prepare("SELECT core_sync_pending, last_synced_grant_revision FROM gateway_owner_devices WHERE device_id = 'dev_cap_c'")
        .get() as { core_sync_pending: number; last_synced_grant_revision: number };
      return r.core_sync_pending === 0 && r.last_synced_grant_revision === 1;
    });
    await waitFor(() => !coordC.getDiagnostics().timerArmed);
    expect(coordC.getDiagnostics().permanentFailures.map((f) => f.deviceId).sort()).toEqual([
      "dev_cap_a",
      "dev_cap_b",
    ]);
  });

  it("D9: Revocation wins while pending -> immediate denial, newer revoked rev synced, stale active rev=1 reply never clears newer pending work or reactivates device", async () => {
    const h = await startPluginDbHarness();
    closers.push(h.close);
    const now = 1_771_000_800_000;
    await seedOwnerAndEnableRemoteAccess(h.db, now);
    const { key, claimed, nodeId } = await issueAndClaimDesktop(h.db, now, "D9 Revoked While Pending");

    const syncedEvents: DeviceAuthorityDeviceSyncParams[] = [];
    let capturedDeviceId = "";

    // While initial active rev=1 syncDevice is in flight, revocation wins (status='revoked',
    // grant_revision=2, core_sync_pending=1) AND its own Core sync fails transiently so rev=2
    // stays pending! Then the stale active rev=1 syncDevice resolves.
    await expect(
      approveDeviceEnrollment(h.db, {
        enrollmentId: claimed.enrollmentId,
        confirmationCode: claimed.confirmationCode,
        keyEpoch: 1,
        now: now + 2,
        sync: {
          syncPolicy: async () => undefined,
          syncDevice: async (input) => {
            capturedDeviceId = input.deviceId;
            syncedEvents.push(input);
            // Concurrent revocation wins while initial active rev=1 RPC is in flight!
            const revRes = await revokeDevice(h.db, {
              deviceId: input.deviceId,
              reason: "revoked_while_pending",
              now: now + 3,
              sync: {
                syncPolicy: async () => undefined,
                syncDevice: async () => {
                  throw new Error("core_down_during_revoke");
                },
              },
            });
            expect(revRes.synced).toBe(false);
          },
        },
      }),
    ).rejects.toMatchObject({ status: 409, code: "device_state_changed_during_approval" });

    // Stale active rev=1 completion MUST NOT clear newer revoked pending work or reactivate device!
    const rowAfterStaleAck = h.rawDb
      .prepare(
        `SELECT status, grant_revision, core_sync_pending, last_synced_grant_revision
         FROM gateway_owner_devices WHERE device_id = ?`,
      )
      .get(capturedDeviceId) as {
      status: string;
      grant_revision: number;
      core_sync_pending: number;
      last_synced_grant_revision: number;
    };
    expect(rowAfterStaleAck).toEqual({
      status: "revoked",
      grant_revision: 2,
      core_sync_pending: 1,
      last_synced_grant_revision: 0,
    });

    // Access denied immediately (status & auth challenge).
    await expect(
      getDeviceEnrollmentStatus(h.db, {
        enrollmentId: claimed.enrollmentId,
        publicKeyFingerprint: key.fingerprint,
        nodeId,
        keyEpoch: 1,
        now: now + 4,
      }),
    ).rejects.toMatchObject({ status: 403, code: "device_not_active" });
    await expect(
      issueDeviceAuthChallenge(h.db, {
        deviceId: capturedDeviceId,
        nodeId,
        keyEpoch: 1,
        now: now + 4,
      }),
    ).rejects.toMatchObject({ status: 403, code: "device_not_active" });

    // Automatic Gateway recovery syncs the newer revoked rev=2 and clears pending.
    const recovery = startGatewayCoreDeviceSyncRecovery({
      db: h.db,
      sync: {
        syncPolicy: async () => undefined,
        syncDevice: async (input) => {
          syncedEvents.push(input);
        },
      },
      initialBackoffMs: 15,
      maxBackoffMs: 60,
    });
    closers.push(() => recovery.stop());
    await waitFor(() => {
      const r = h.rawDb
        .prepare("SELECT status, grant_revision, core_sync_pending, last_synced_grant_revision FROM gateway_owner_devices WHERE device_id = ?")
        .get(capturedDeviceId) as {
        status: string;
        grant_revision: number;
        core_sync_pending: number;
        last_synced_grant_revision: number;
      };
      return r.status === "revoked" && r.grant_revision === 2 && r.core_sync_pending === 0 && r.last_synced_grant_revision === 2;
    });

    // Final synced event to Core is revoked rev=2; pairing remains terminal (cannot be re-approved).
    expect(syncedEvents[syncedEvents.length - 1]).toMatchObject({
      deviceId: capturedDeviceId,
      status: "revoked",
      grantRevision: 2,
    });
    await expect(
      approveDeviceEnrollment(h.db, {
        enrollmentId: claimed.enrollmentId,
        confirmationCode: claimed.confirmationCode,
        keyEpoch: 1,
        now: now + 5,
      }),
    ).rejects.toMatchObject({ status: 409 });

    // Lost revoke tx.commit() reply -> unconditionally wakes recovery and converges revoked rev=2!
    const cLostRev = await issueAndClaimDesktop(h.db, now + 20, "D9 Lost Revoke Commit");
    const confirmedDev = await approveDeviceEnrollment(h.db, {
      enrollmentId: cLostRev.claimed.enrollmentId,
      confirmationCode: cLostRev.claimed.confirmationCode,
      keyEpoch: 1,
      now: now + 21,
      sync: { syncPolicy: async () => undefined, syncDevice: async () => undefined },
    });
    const lostRevSynced: DeviceAuthorityDeviceSyncParams[] = [];
    const lostRevDb = new Proxy(h.db, {
      get(target, prop, receiver) {
        if (prop === "transaction") {
          return async (...args: Parameters<typeof target.transaction>) => {
            const tx = await target.transaction(...args);
            return new Proxy(tx, {
              get(t, p, r) {
                if (p === "commit") {
                  return async () => {
                    await t.commit();
                    throw new Error("ETIMEDOUT: lost revoke commit reply");
                  };
                }
                return Reflect.get(t, p, r);
              },
            });
          };
        }
        return Reflect.get(target, prop, receiver);
      },
    });
    const lostRevCoord = startGatewayCoreDeviceSyncRecovery({
      db: lostRevDb,
      sync: {
        syncPolicy: async () => undefined,
        syncDevice: async (input) => {
          lostRevSynced.push(input);
        },
      },
      initialBackoffMs: 15,
      maxBackoffMs: 60,
    });
    closers.push(() => lostRevCoord.stop());
    await expect(
      revokeDevice(lostRevDb, {
        deviceId: confirmedDev.device.deviceId,
        reason: "lost_commit_reply",
        now: now + 22,
        sync: {
          syncPolicy: async () => undefined,
          syncDevice: async (input) => {
            lostRevSynced.push(input);
          },
        },
      }),
    ).rejects.toThrow(/lost revoke commit reply/);
    await waitFor(() => {
      const r = h.rawDb
        .prepare("SELECT status, grant_revision, core_sync_pending, last_synced_grant_revision FROM gateway_owner_devices WHERE device_id = ?")
        .get(confirmedDev.device.deviceId) as {
        status: string;
        grant_revision: number;
        core_sync_pending: number;
        last_synced_grant_revision: number;
      };
      return r.status === "revoked" && r.grant_revision === 2 && r.core_sync_pending === 0 && r.last_synced_grant_revision === 2;
    });
    expect(lostRevSynced.some((e) => e.deviceId === confirmedDev.device.deviceId && e.status === "revoked" && e.grantRevision === 2)).toBe(true);
    await waitFor(() => !lostRevCoord.getDiagnostics().timerArmed);
  });
});
