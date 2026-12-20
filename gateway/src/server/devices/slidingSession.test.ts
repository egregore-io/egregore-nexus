import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { createClient, type Client } from "@libsql/client";
import { afterEach, describe, expect, it, vi } from "vitest";

import { mintCredential } from "../identity/credentials";
import { loadOrCreateNodeSigningIdentity } from "../peer/nodeIdentity";
import { deriveLensCacheKey } from "../remote/lens";
import { migrateGatewayStore } from "../store/migrations";
import { applyDomain2DurableTestSchema } from "../../test/domain2DurableTestDb";
import { seedSignedUpOwner, TEST_OWNER_DEVICE_ID } from "../../test/ownerFixture";

import { DeviceSessionHub } from "./sessionHub";
import {
  DEFAULT_DEVICE_IDLE_TIMEOUT_MS,
  DEFAULT_DEVICE_SESSION_TTL_MS,
  readRemoteAccessPolicy,
  resolveActiveDeviceSession,
  revokeDevice,
  updateRemoteAccessPolicy,
} from "./store";

const tempDirs: string[] = [];

afterEach(() => {
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop()!;
    rmSync(dir, { recursive: true, force: true });
  }
});

async function setupDb(t0 = 1_700_000_000_000) {
  const dir = mkdtempSync(join(tmpdir(), "nexus-t1320-"));
  tempDirs.push(dir);
  const dbPath = join(dir, "gateway.db");
  const db = createClient({ url: `file:${dbPath}` });
  await migrateGatewayStore(db);
  await applyDomain2DurableTestSchema(db);
  await seedSignedUpOwner(db, t0);
  await updateRemoteAccessPolicy(db, {
    enabled: true,
    carrierMode: "relay",
    relayUrl: "https://relay.egregorelabs.io",
    relayConsentAccepted: true,
    publicUrl: "https://node.remote.egregorelabs.io",
    now: t0,
  });
  return { dir, dbPath, db };
}

async function issueOwnerSession(db: Client, now: number) {
  const { credential, token } = await mintCredential(db, {
    kind: "device",
    principalId: TEST_OWNER_DEVICE_ID,
    now,
    ttlMs: DEFAULT_DEVICE_SESSION_TTL_MS,
  });
  const policy = await readRemoteAccessPolicy(db);
  await db.execute({
    sql: `INSERT INTO gateway_device_sessions
            (session_id, token_hash, device_id, key_epoch, policy_revision, expires_at,
             created_at, last_seen_at, last_activity_at)
          VALUES (?, ?, ?, 1, ?, ?, ?, ?, ?)`,
    args: [
      credential.credentialId,
      credential.secretHash,
      TEST_OWNER_DEVICE_ID,
      policy.policyRevision,
      credential.expiresAt,
      now,
      now,
      now,
    ],
  });
  return { sessionId: credential.credentialId, token, deviceId: TEST_OWNER_DEVICE_ID };
}

describe("30-day sliding device sessions, instant invalidation, and stable Lens cache key", () => {
  it("survives 20-minute idle, 8-hour idle, sliding refresh past 30 days, and Gateway DB reopen", async () => {
    const t0 = 1_700_000_000_000;
    const { dbPath, db } = await setupDb(t0);
    const issued = await issueOwnerSession(db, t0);

    // 20 minutes idle -> still active and slides expiresAt.
    const t20m = t0 + 20 * 60_000;
    const r20m = await resolveActiveDeviceSession(db, { token: issued.token, now: t20m });
    expect(r20m.ok).toBe(true);
    if (r20m.ok) {
      expect(r20m.session.expiresAt).toBe(t20m + DEFAULT_DEVICE_SESSION_TTL_MS);
    }

    // 8 hours idle -> still active.
    const t8h = t20m + 8 * 60 * 60_000;
    const r8h = await resolveActiveDeviceSession(db, { token: issued.token, now: t8h });
    expect(r8h.ok).toBe(true);

    // Simulate Gateway restart by closing and reopening SQLite DB.
    db.close();
    const reopened = createClient({ url: `file:${dbPath}` });
    try {
      const t15d = t8h + 15 * 24 * 60 * 60_000;
      const r15d = await resolveActiveDeviceSession(reopened, { token: issued.token, now: t15d });
      expect(r15d.ok).toBe(true);

      // Sliding refresh carries the session past the original 30-day mark.
      const t35d = t15d + 20 * 24 * 60 * 60_000;
      const r35d = await resolveActiveDeviceSession(reopened, { token: issued.token, now: t35d });
      expect(r35d.ok).toBe(true);

      // Full 30 days continuous idle -> device_session_idle_timeout.
      const tExpired = t35d + DEFAULT_DEVICE_IDLE_TIMEOUT_MS;
      expect(
        await resolveActiveDeviceSession(reopened, { token: issued.token, now: tExpired }),
      ).toEqual({ ok: false, reason: "device_session_idle_timeout" });
    } finally {
      reopened.close();
    }
  });

  it("enforces instant invalidation on revoke, key_epoch change, policy_revision change, and remote_access_disabled", async () => {
    const t0 = 1_700_000_000_000;

    // 1. Device revoke
    {
      const { db } = await setupDb(t0);
      const hub = new DeviceSessionHub();
      const issued = await issueOwnerSession(db, t0);
      const closed = vi.fn();
      hub.register(issued.deviceId, closed, { sessionId: issued.sessionId, now: () => t0 });

      await revokeDevice(db, { deviceId: issued.deviceId, actorId: "local-operator", reason: "lost", now: t0 + 1000 });
      hub.closeDevice(issued.deviceId, "device_revoked");
      expect(closed).toHaveBeenCalledWith(4403, "device_revoked");
      expect(
        await resolveActiveDeviceSession(db, { token: issued.token, now: t0 + 1000 }),
      ).toEqual({ ok: false, reason: "invalid_session" });
      db.close();
    }

    // 2. key_epoch change
    {
      const { db } = await setupDb(t0);
      const issued = await issueOwnerSession(db, t0);
      await db.execute({
        sql: "UPDATE gateway_owner_devices SET key_epoch = key_epoch + 1 WHERE device_id = ?",
        args: [issued.deviceId],
      });
      expect(
        await resolveActiveDeviceSession(db, { token: issued.token, now: t0 + 1000 }),
      ).toEqual({ ok: false, reason: "invalid_session" });
      db.close();
    }

    // 3. policy_revision change
    {
      const { db } = await setupDb(t0);
      const issued = await issueOwnerSession(db, t0);
      await db.execute({
        sql: "UPDATE gateway_remote_access_policy SET policy_revision = policy_revision + 1 WHERE id = 1",
        args: [],
      });
      expect(
        await resolveActiveDeviceSession(db, { token: issued.token, now: t0 + 1000 }),
      ).toEqual({ ok: false, reason: "invalid_session" });
      db.close();
    }

    // 4. remote_access_disabled
    {
      const { db } = await setupDb(t0);
      const issued = await issueOwnerSession(db, t0);
      await updateRemoteAccessPolicy(db, {
        enabled: false,
        carrierMode: "relay",
        publicUrl: "https://node.remote.egregorelabs.io",
        now: t0 + 1000,
      });
      expect(
        await resolveActiveDeviceSession(db, { token: issued.token, now: t0 + 1000 }),
      ).toEqual({ ok: false, reason: "remote_access_disabled" });
      db.close();
    }
  });

  it("derives a stable Lens cache key across Gateway restarts and invalidates it on session/epoch/device change", () => {
    const dir = mkdtempSync(join(tmpdir(), "nexus-t1320-seed-"));
    tempDirs.push(dir);
    const readMachineId = () => "11111111222222223333333344444444";

    const boot1 = loadOrCreateNodeSigningIdentity({ nexusHome: dir, readMachineId });
    const boot2 = loadOrCreateNodeSigningIdentity({ nexusHome: dir, readMachineId });

    const session = { deviceId: "dev_phone", sessionId: "dvs_1", keyEpoch: 1 };
    const k1 = deriveLensCacheKey(session, boot1);
    const k2 = deriveLensCacheKey(session, boot2);
    expect(k1).toBe(k2);
    expect(k1).toMatch(/^[0-9a-f]{64}$/);

    // Revoke/re-login (new sessionId), keyEpoch bump, or other device produces a different cacheKey.
    expect(deriveLensCacheKey({ ...session, sessionId: "dvs_2" }, boot2)).not.toBe(k1);
    expect(deriveLensCacheKey({ ...session, keyEpoch: 2 }, boot2)).not.toBe(k1);
    expect(deriveLensCacheKey({ ...session, deviceId: "dev_other" }, boot2)).not.toBe(k1);
  });

  it("keeps a connected socket alive passively for 2h with no user input, counts idle only after disconnect, and still cuts instantly on revoke", async () => {
    const t0 = 1_700_000_000_000;
    const { db } = await setupDb(t0);
    const issued = await issueOwnerSession(db, t0);
    const hub = new DeviceSessionHub();
    let clock = t0;
    const closed = vi.fn();
    // Use a tight 15m idle window in the test to prove passive 5m keepalives keep the 2h session alive.
    const shortIdleMs = 15 * 60_000;
    const unregister = hub.register(issued.deviceId, closed, {
      sessionId: issued.sessionId,
      expiresAt: t0 + DEFAULT_DEVICE_SESSION_TTL_MS,
      idleTimeoutMs: shortIdleMs,
      now: () => clock,
    });

    // Simulate 2 hours connected with ZERO user input: passive 5-minute WS heartbeat refreshes
    // last_activity_at and slides expires_at forward every tick.
    const twoHoursMs = 2 * 60 * 60_000;
    const tickMs = 5 * 60_000;
    let lastExpiresAt = t0 + DEFAULT_DEVICE_SESSION_TTL_MS;
    for (let elapsed = tickMs; elapsed <= twoHoursMs; elapsed += tickMs) {
      clock = t0 + elapsed;
      const refreshed = await resolveActiveDeviceSession(db, {
        token: issued.token,
        now: clock,
        idleTimeoutMs: shortIdleMs,
      });
      expect(refreshed.ok).toBe(true);
      if (refreshed.ok) {
        expect(refreshed.session.expiresAt).toBeGreaterThan(lastExpiresAt);
        lastExpiresAt = refreshed.session.expiresAt;
        unregister.touchActivity(refreshed.session.expiresAt);
      }
    }
    expect(closed).not.toHaveBeenCalled();

    // Disconnect stops passive keepalive; idle now counts strictly from disconnect time.
    unregister();
    const afterDisconnect = await resolveActiveDeviceSession(db, {
      token: issued.token,
      now: clock + 10 * 60_000,
      idleTimeoutMs: shortIdleMs,
    });
    expect(afterDisconnect.ok).toBe(true);

    // Revocation still cuts immediately even while connected.
    const closedOnRevoke = vi.fn();
    const unreg2 = hub.register(issued.deviceId, closedOnRevoke, {
      sessionId: issued.sessionId,
      expiresAt: lastExpiresAt,
      idleTimeoutMs: shortIdleMs,
      now: () => clock,
    });
    await revokeDevice(db, {
      deviceId: issued.deviceId,
      actorId: "local-operator",
      reason: "revoked_while_connected",
      now: clock + 10 * 60_000 + 1000,
    });
    hub.closeDevice(issued.deviceId, "device_revoked");
    expect(closedOnRevoke).toHaveBeenCalledWith(4403, "device_revoked");
    expect(
      await resolveActiveDeviceSession(db, {
        token: issued.token,
        now: clock + 10 * 60_000 + 1000,
        idleTimeoutMs: shortIdleMs,
      }),
    ).toEqual({ ok: false, reason: "invalid_session" });
    unreg2();
    db.close();
  });
});
