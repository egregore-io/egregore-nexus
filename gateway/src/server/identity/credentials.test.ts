// @vitest-environment node
// T-1234: one credential type. The Gateway keeps one `credentials` table and one verifier for
// REST bearers, refresh tokens, web-login cookies, device sessions and script credentials. Only a
// sha256 of the secret is stored. Rows written before the table existed migrate in and keep
// verifying.
import { createHash } from "node:crypto";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";

import { createClient, type Client } from "@libsql/client";
import { afterEach, describe, expect, it } from "vitest";

import type { CommandIntentSender } from "../api/http";
import { resolveGatewayCaller, type GatewayIdentityDeps } from "../auth/requestIdentity";
import { initSchema } from "../conversation/store";
import { readRemoteAccessPolicy, resolveActiveDeviceSession, updateRemoteAccessPolicy } from "../devices/store";
import { applyGatewayDurableTestSchema } from "../../test/domain2DurableTestDb";
import { Kind, Locality, Tier } from "@shared/types";
import {
  currentBearer,
  issueBearerToken,
  issueOperatorBearerToken,
  refreshBearerToken,
  revokeBearerToken,
} from "./bearer";
import {
  HUMAN_SESSION_TTL_MS,
  migrateLegacyCredentials,
  mintCredential,
  revokeCredential,
  verifyCredential,
} from "./credentials";
import { currentHuman, registerHuman, revokeHumanSession } from "./human";

const dbs: Client[] = [];
const tempDirs: string[] = [];
afterEach(() => {
  for (const db of dbs.splice(0)) db.close();
  for (const dir of tempDirs.splice(0)) rmSync(dir, { recursive: true, force: true });
});

const sha256 = (value: string) => createHash("sha256").update(value).digest("hex");

async function freshDb(): Promise<Client> {
  const db = createClient({ url: ":memory:" });
  dbs.push(db);
  await initSchema(db);
  await applyGatewayDurableTestSchema(db);
  return db;
}

const commands = { submit: async () => ({ sessionId: "s_human" }) } as unknown as CommandIntentSender;

/** Every cell of every user table, as text, to prove a secret is stored nowhere. */
async function everyStoredValue(db: Client): Promise<string> {
  const tables = await db.execute(
    "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'",
  );
  const parts: string[] = [];
  for (const t of tables.rows) {
    const rows = await db.execute(`SELECT * FROM "${String(t.name)}"`);
    for (const row of rows.rows) parts.push(JSON.stringify(Object.values(row)));
  }
  return parts.join("\n");
}

describe("credentials module", () => {
  it("mints nx_<kind>_<random> tokens and stores only the sha256", async () => {
    const db = await freshDb();
    const human = await mintCredential(db, { kind: "human", principalId: "h_1", now: 1_000 });
    const script = await mintCredential(db, {
      kind: "script",
      principalId: "p_1",
      scopes: ["agent:read"],
      ttlMs: 60_000,
      now: 1_000,
    });
    expect(human.token).toMatch(/^nx_human_[A-Za-z0-9_-]{32,}$/);
    expect(script.token).toMatch(/^nx_script_[A-Za-z0-9_-]{32,}$/);
    const row = (await db.execute({
      sql: "SELECT secret_hash, scopes_json, expires_at FROM gateway_credentials WHERE credential_id = ?",
      args: [script.credential.credentialId],
    })).rows[0]!;
    expect(row.secret_hash).toBe(sha256(script.token));
    expect(JSON.parse(String(row.scopes_json))).toEqual(["agent:read"]);
    expect(Number(row.expires_at)).toBe(61_000);
    expect(await everyStoredValue(db)).not.toContain(script.token);
    expect(await everyStoredValue(db)).not.toContain(human.token);
  });

  it("verify returns the live row; unknown, expired, revoked and wrong-kind answer null", async () => {
    const db = await freshDb();
    const { token, credential } = await mintCredential(db, {
      kind: "script",
      principalId: "p_1",
      ttlMs: 1_000,
      now: 10_000,
    });
    expect(await verifyCredential(db, token, { now: 10_500 })).toMatchObject({
      credentialId: credential.credentialId,
      principalId: "p_1",
      kind: "script",
    });
    expect(await verifyCredential(db, "nx_script_unknown", { now: 10_500 })).toBeNull();
    expect(await verifyCredential(db, token, { now: 10_500, kind: "human" })).toBeNull();
    expect(await verifyCredential(db, token, { now: 11_000 })).toBeNull(); // expiry is exclusive
    await revokeCredential(db, credential.credentialId, 10_600);
    expect(await verifyCredential(db, token, { now: 10_700 })).toBeNull();
  });
});

describe("no plaintext secret in any table", () => {
  it("bearer mint stores neither access nor refresh token", async () => {
    const db = await freshDb();
    const issued = await issueOperatorBearerToken(
      { name: "reader", scopes: ["agent:read"] },
      { db, now: () => 5_000 },
    );
    const all = await everyStoredValue(db);
    expect(all).not.toContain(issued.accessToken);
    expect(all).not.toContain(issued.refreshToken);
    expect(all).toContain(sha256(issued.accessToken));
    expect(all).toContain(sha256(issued.refreshToken));
  });

  it("web login stores neither the cookie nor a session client key in human_session", async () => {
    const db = await freshDb();
    const login = await registerHuman(
      { name: "alex", password: "pw-disposable" },
      { db, commands, now: () => 5_000, genId: () => "ck_plain_client_key_1" },
    );
    const sessions = await db.execute("SELECT * FROM gateway_human_session");
    expect(sessions.rows).toHaveLength(1);
    const cells = JSON.stringify(Object.values(sessions.rows[0]!));
    expect(cells).not.toContain(login.cookieToken);
    expect(cells).not.toContain("ck_plain_client_key_1");
    expect(await everyStoredValue(db)).not.toContain(login.cookieToken);
    const cred = (await db.execute({
      sql: "SELECT kind, expires_at, secret_hash FROM gateway_credentials WHERE secret_hash = ?",
      args: [sha256(login.cookieToken)],
    })).rows[0]!;
    expect(cred.kind).toBe("human");
    expect(Number(cred.expires_at)).toBe(5_000 + HUMAN_SESSION_TTL_MS);
  });
});

describe("web-login cookie as a human credential", () => {
  it("verifies, expires after HUMAN_SESSION_TTL_MS, and is revoked by logout", async () => {
    const db = await freshDb();
    expect(HUMAN_SESSION_TTL_MS).toBe(30 * 24 * 60 * 60_000);
    const login = await registerHuman(
      { name: "alex", password: "pw-disposable" },
      { db, commands, now: () => 5_000, genId: () => "ck_a" },
    );
    expect(login.cookieToken).toMatch(/^nx_human_/);
    expect(await currentHuman(login.cookieToken, { db, now: () => 6_000 })).toMatchObject({
      name: "alex",
      credentialFacet: "human",
      clientKey: "ck_a",
      sessionId: "s_human",
    });
    expect(await currentHuman(login.cookieToken, { db, now: () => 5_000 + HUMAN_SESSION_TTL_MS })).toBeNull();
    expect(await revokeHumanSession(login.cookieToken, { db, now: () => 7_000 })).toBe(true);
    expect(await currentHuman(login.cookieToken, { db, now: () => 8_000 })).toBeNull();
    expect(await revokeHumanSession(login.cookieToken, { db, now: () => 9_000 })).toBe(false);
  });

  it("a bearer token is not accepted as a cookie and a cookie is not accepted as a bearer", async () => {
    const db = await freshDb();
    const bearer = await issueOperatorBearerToken({ name: "r", scopes: ["agent:read"] }, { db, now: () => 5_000 });
    const login = await registerHuman(
      { name: "alex", password: "pw-disposable" },
      { db, commands, now: () => 5_000, genId: () => "ck_a" },
    );
    expect(await currentHuman(bearer.accessToken, { db, now: () => 6_000 })).toBeNull();
    expect(await currentBearer(login.cookieToken, { db, now: () => 6_000 })).toBeNull();
  });
});

describe("bearer on credentials", () => {
  it("revoke and expiry refuse; refresh is single use and an access token is not a refresh token", async () => {
    const db = await freshDb();
    let clock = 10_000;
    const deps = { db, now: () => clock };
    const issued = await issueOperatorBearerToken({ name: "r", scopes: ["agent:read"], ttlMs: 1_000 }, deps);
    expect(await currentBearer(issued.accessToken, deps)).toMatchObject({ name: "r", tokenId: issued.tokenId });
    clock = 11_000;
    expect(await currentBearer(issued.accessToken, deps)).toBeNull();
    clock = 12_000;
    await expect(refreshBearerToken(issued.accessToken, deps)).rejects.toMatchObject({ status: 401 });
    const next = await refreshBearerToken(issued.refreshToken, deps);
    expect(await currentBearer(next.accessToken, deps)).toMatchObject({ name: "r" });
    await expect(refreshBearerToken(issued.refreshToken, deps)).rejects.toMatchObject({ status: 401 });
    // replaying a spent refresh token burned the whole family
    expect(await currentBearer(next.accessToken, deps)).toBeNull();

    const other = await issueOperatorBearerToken({ name: "o", scopes: ["agent:read"] }, deps);
    expect(await revokeBearerToken(other.tokenId, deps)).toBe(true);
    expect(await currentBearer(other.accessToken, deps)).toBeNull();
    await expect(refreshBearerToken(other.refreshToken, deps)).rejects.toMatchObject({ status: 401 });
  });

  it("grants rotated local-operator bearer a bounded grace window while keeping reuse/revoke/non-operator strict", async () => {
    const db = await freshDb();
    let clock = 100_000;
    const deps = { db, now: () => clock, localOperatorRotationGraceMs: 60_000 };

    // 1. Local operator proactive rotation keeps old access token valid for 60s for read-only
    //    grace callers (allowRotatedGrace: true), while strict/mutation callers reject immediately.
    const issued = await issueOperatorBearerToken({ name: "lens", scopes: ["agent:read"], ttlMs: 15 * 60_000 }, deps);
    clock = 100_000 + 12 * 60_000;
    const rotated = await refreshBearerToken(issued.refreshToken, deps);
    expect(await currentBearer(rotated.accessToken, deps)).toMatchObject({ name: "lens", tokenId: rotated.tokenId });
    expect(await currentBearer(issued.accessToken, deps)).toBeNull();
    expect(await currentBearer(issued.accessToken, deps, { allowRotatedGrace: true })).toMatchObject({
      name: "lens",
      tokenId: issued.tokenId,
    });

    // Still valid 59.999s after rotation for read-only grace, rejected at 60s
    clock += 59_999;
    expect(await currentBearer(issued.accessToken, deps, { allowRotatedGrace: true })).toMatchObject({
      name: "lens",
      tokenId: issued.tokenId,
    });
    clock += 1;
    expect(await currentBearer(issued.accessToken, deps, { allowRotatedGrace: true })).toBeNull();
    expect(await currentBearer(rotated.accessToken, deps)).toMatchObject({ name: "lens", tokenId: rotated.tokenId });

    // 2. Grace window never extends past original expiresAt
    const shortLived = await issueOperatorBearerToken({ name: "short", scopes: ["agent:read"], ttlMs: 10_000 }, deps);
    const shortRotated = await refreshBearerToken(shortLived.refreshToken, deps);
    expect(await currentBearer(shortLived.accessToken, deps, { allowRotatedGrace: true })).toMatchObject({ name: "short" });
    clock += 10_000;
    expect(await currentBearer(shortLived.accessToken, deps, { allowRotatedGrace: true })).toBeNull();
    expect(await currentBearer(shortRotated.accessToken, deps)).toMatchObject({ name: "short" });

    // 3. Replaying spent refresh token immediately burns both old grace-window access token and new access token
    const replayCase = await issueOperatorBearerToken({ name: "rep", scopes: ["agent:read"], ttlMs: 15 * 60_000 }, deps);
    const replayNext = await refreshBearerToken(replayCase.refreshToken, deps);
    expect(await currentBearer(replayCase.accessToken, deps, { allowRotatedGrace: true })).toMatchObject({ name: "rep" });
    await expect(refreshBearerToken(replayCase.refreshToken, deps)).rejects.toMatchObject({ status: 401 });
    expect(await currentBearer(replayCase.accessToken, deps, { allowRotatedGrace: true })).toBeNull();
    expect(await currentBearer(replayNext.accessToken, deps)).toBeNull();

    // 4. Explicit revokeBearerToken revokes immediately during grace window
    const revCase = await issueOperatorBearerToken({ name: "rev", scopes: ["agent:read"], ttlMs: 15 * 60_000 }, deps);
    await refreshBearerToken(revCase.refreshToken, deps);
    expect(await currentBearer(revCase.accessToken, deps, { allowRotatedGrace: true })).toMatchObject({ name: "rev" });
    await revokeBearerToken(revCase.tokenId, deps);
    expect(await currentBearer(revCase.accessToken, deps, { allowRotatedGrace: true })).toBeNull();

    // 5. External/non-local-operator bearer still revokes immediately on refresh (zero grace window)
    const ext = await issueBearerToken(
      {
        actor: {
          name: "outside",
          project: "default",
          kind: Kind.Human,
          locality: Locality.External,
          tier: Tier.Admin,
          scopes: ["agent:read"],
        },
        scopes: ["agent:read"],
        ttlMs: 15 * 60_000,
      },
      deps,
    );
    const extNext = await refreshBearerToken(ext.refreshToken, deps);
    expect(await currentBearer(ext.accessToken, deps, { allowRotatedGrace: true })).toBeNull();
    expect(await currentBearer(extNext.accessToken, deps)).toMatchObject({ name: "outside" });
  });
});

describe("tokens issued before the migration keep verifying", () => {
  async function legacyStore(): Promise<{ db: Client; cookie: string; access: string; refresh: string; device: string }> {
    const db = await freshDb();
    // Put the store back in its pre-credentials shape and write rows the way the old code did.
    await db.execute("DROP TRIGGER IF EXISTS trg_device_sessions_revoke_credential");
    await db.execute("DELETE FROM gateway_credentials");
    const cookie = "legacy_plain_cookie_value";
    const access = "nx_at_legacy_access_value";
    const refresh = "nx_rt_legacy_refresh_value";
    const device = "nx_dev_legacy_device_value_0123456789";
    await db.execute({
      sql: `INSERT INTO gateway_human_user
              (name_key, name, password_hash, client_key, project, daemon_session_id, created_at, updated_at, human_user_id)
            VALUES ('legacy', 'Legacy', 'x', 'ck_legacy_plain', 'default', 's_legacy', 1, 1, 'hu_0123456789abcdef01234567')`,
    });
    await db.execute(
      `INSERT OR IGNORE INTO gateway_principals (principal_id, kind, access, created_at)
       VALUES ('h_0123456789abcdef01234567', 'local.human', 'admin', 1)`,
    );
    await db.execute({
      sql: `INSERT INTO gateway_human_session
              (cookie_token, name, client_key, project, daemon_session_id, created_at, human_user_id, principal_id, session_locality)
            VALUES (?, 'Legacy', 'ck_legacy_plain', 'default', 's_legacy', 1, 'hu_0123456789abcdef01234567', 'h_0123456789abcdef01234567', 'local')`,
      args: [cookie],
    });
    await db.execute({
      sql: `INSERT INTO gateway_rest_bearer_token
              (token_id, family_id, actor_name, actor_project, actor_kind, actor_tier, actor_session_id,
               actor_agent_id, actor_runtime_id, actor_client_key, scopes_json, access_hash, refresh_hash,
               expires_at, refresh_expires_at, revoked_at, last_used_at, created_at)
            VALUES ('bt_legacy', 'bf_legacy', 'lens', 'default', 'local.human', 'admin', NULL, NULL, NULL, NULL,
                    '["agent:read"]', ?, ?, ?, ?, NULL, NULL, 1)`,
      args: [sha256(access), sha256(refresh), Date.now() + 600_000, Date.now() + 6_000_000],
    });
    const policy = await readRemoteAccessPolicy(db);
    await db.execute(
      `INSERT INTO gateway_owner_devices
         (device_id, label, device_kind, auth_kind, public_key_spki_b64, credential_id, key_epoch, grant_revision, last_synced_grant_revision,
          status, resources_json, operate_expires_at, created_at, approved_at, last_seen_at, revoked_at, revoked_reason)
       VALUES ('dev_legacy', 'Legacy phone', 'phone', 'webauthn_es256', 'spki', 'cred_legacy', 1, 1, 1, 'active',
               '{"agentIds":[],"threadIds":[],"projectIds":[]}', NULL, 1, 1, NULL, NULL, NULL)`,
    );
    await db.execute({
      sql: `INSERT INTO gateway_device_sessions
              (session_id, token_hash, device_id, key_epoch, policy_revision, expires_at, revoked_at, created_at, last_seen_at, last_activity_at)
            VALUES ('dvs_legacy', ?, 'dev_legacy', 1, ?, ?, NULL, ?, ?, ?)`,
      args: [sha256(device), policy.policyRevision, Date.now() + 600_000, Date.now(), Date.now(), Date.now()],
    });
    return { db, cookie, access, refresh, device };
  }

  it("copies legacy cookie, bearer and device rows into credentials and verifies each", async () => {
    const { db, cookie, access, refresh, device } = await legacyStore();
    await migrateLegacyCredentials(db);

    expect(await currentHuman(cookie, { db })).toMatchObject({
      name: "Legacy",
      clientKey: "ck_legacy_plain",
      sessionId: "s_legacy",
      sessionLocality: "local",
    });
    expect(await currentBearer(access, { db, now: Date.now })).toMatchObject({
      name: "lens",
      tokenId: "bt_legacy",
      scopes: ["agent:read"],
    });
    const rotated = await refreshBearerToken(refresh, { db, now: Date.now });
    expect(await currentBearer(rotated.accessToken, { db, now: Date.now })).toMatchObject({ name: "lens" });
    const resolved = await resolveActiveDeviceSession(db, { token: device, enforceRemoteAccessEnabled: false });
    expect(resolved).toMatchObject({ ok: true, session: { sessionId: "dvs_legacy", deviceId: "dev_legacy" } });
  });

  it("leaves no plaintext cookie or client key behind and is idempotent", async () => {
    const { db, cookie } = await legacyStore();
    await migrateLegacyCredentials(db);
    await migrateLegacyCredentials(db);
    const sessions = JSON.stringify((await db.execute("SELECT * FROM gateway_human_session")).rows.map((r) => Object.values(r)));
    expect(sessions).not.toContain(cookie);
    expect(sessions).not.toContain("ck_legacy_plain");
    expect(await everyStoredValue(db)).not.toContain(cookie);
    expect(Number((await db.execute("SELECT COUNT(*) AS n FROM gateway_credentials WHERE kind = 'human'")).rows[0]!.n)).toBe(1);
    expect(Number((await db.execute("SELECT COUNT(*) AS n FROM gateway_rest_bearer_token")).rows[0]!.n)).toBe(0);
    expect(await currentHuman(cookie, { db })).not.toBeNull();
  });

  it("a revoked legacy token stays revoked after migration", async () => {
    const { db, access, device } = await legacyStore();
    await db.execute("UPDATE gateway_rest_bearer_token SET revoked_at = 5 WHERE token_id = 'bt_legacy'");
    await db.execute("UPDATE gateway_device_sessions SET revoked_at = 5 WHERE session_id = 'dvs_legacy'");
    await migrateLegacyCredentials(db);
    expect(await currentBearer(access, { db, now: Date.now })).toBeNull();
    expect(await resolveActiveDeviceSession(db, { token: device, enforceRemoteAccessEnabled: false })).toMatchObject({ ok: false });
  });

  it("bulk remote-access disable atomically revokes both gateway_device_sessions and gateway_credentials without SQLite triggers", async () => {
    const dir = mkdtempSync(join(tmpdir(), "nexus-cred-revoke-"));
    tempDirs.push(dir);
    const db = createClient({ url: pathToFileURL(join(dir, "gateway.db")).href });
    dbs.push(db);
    await initSchema(db);
    await applyGatewayDurableTestSchema(db);
    const device = "nx_dev_legacy_device_value_0123456789";
    const policy = await readRemoteAccessPolicy(db);
    await db.execute(
      `INSERT INTO gateway_owner_devices
         (device_id, label, device_kind, auth_kind, public_key_spki_b64, credential_id, key_epoch, grant_revision, last_synced_grant_revision,
          status, resources_json, operate_expires_at, created_at, approved_at, last_seen_at, revoked_at, revoked_reason)
       VALUES ('dev_legacy', 'Legacy phone', 'phone', 'webauthn_es256', 'spki', 'cred_legacy', 1, 1, 1, 'active',
               '{"agentIds":[],"threadIds":[],"projectIds":[]}', NULL, 1, 1, NULL, NULL, NULL)`,
    );
    await db.execute({
      sql: `INSERT INTO gateway_device_sessions
              (session_id, token_hash, device_id, key_epoch, policy_revision, expires_at, revoked_at, created_at, last_seen_at, last_activity_at)
            VALUES ('dvs_legacy', ?, 'dev_legacy', 1, ?, ?, NULL, ?, ?, ?)`,
      args: [sha256(device), policy.policyRevision, Date.now() + 600_000, Date.now(), Date.now(), Date.now()],
    });
    await migrateLegacyCredentials(db);
    await updateRemoteAccessPolicy(db, { enabled: false, now: 9 });
    const row = (await db.execute({
      sql: "SELECT revoked_at FROM gateway_credentials WHERE secret_hash = ?",
      args: [sha256(device)],
    })).rows[0]!;
    expect(Number(row.revoked_at)).toBe(9);
  });
});

describe("requestIdentity resolves each kind with today's identity fields", () => {
  it("bearer, human cookie and migrated legacy cookie resolve through the one verifier", async () => {
    const db = await freshDb();
    let clock = 10_000;
    const deps: GatewayIdentityDeps = { db: async () => db, authMode: "remote", now: () => clock };
    const strict = { rejectInvalidExplicit: true, requireIdentity: true };
    const req = (cookie?: string, authorization?: string) =>
      new Request("http://localhost/api/v1/agents/a/acp", {
        headers: { ...(cookie ? { cookie } : {}), ...(authorization ? { authorization } : {}) },
      });

    const bearer = await issueOperatorBearerToken({ name: "scoped-reader", scopes: ["agent:read"] }, { db, now: () => clock });
    const login = await registerHuman(
      { name: "cookie-human", password: "pw-disposable" },
      { db, commands, now: () => clock, genId: () => "ck_cookie" },
    );

    expect(await resolveGatewayCaller(req(undefined, `Bearer ${bearer.accessToken}`), deps, strict)).toMatchObject({
      caller: {
        id: `bearer:${bearer.tokenId}`,
        name: "scoped-reader",
        project: "default",
        credentialFacet: "machine",
        scopes: ["agent:read"],
        tokenId: bearer.tokenId,
        expiresAt: bearer.expiresAt,
      },
    });
    expect(await resolveGatewayCaller(req(`nexus_human=${login.cookieToken}`), deps, strict)).toMatchObject({
      caller: {
        id: login.principalId,
        name: "cookie-human",
        credentialFacet: "human",
        clientKey: "ck_cookie",
        sessionId: "s_human",
        humanUserId: login.humanUserId,
        principalId: login.principalId,
        sessionLocality: "remote",
      },
    });

    clock = 10_000 + HUMAN_SESSION_TTL_MS;
    expect(await resolveGatewayCaller(req(`nexus_human=${login.cookieToken}`), deps, strict)).toHaveProperty("rejection");
    clock = 10_000;
    await revokeHumanSession(login.cookieToken, { db, now: () => clock });
    expect(await resolveGatewayCaller(req(`nexus_human=${login.cookieToken}`), deps, strict)).toHaveProperty("rejection");
  });

  it("a legacy device session resolves as the same device principal", async () => {
    const db = await freshDb();
    const device = "nx_dev_legacy_device_value_0123456789";
    await db.execute(
      `INSERT INTO gateway_owner_devices
         (device_id, label, device_kind, auth_kind, public_key_spki_b64, credential_id, key_epoch, grant_revision, last_synced_grant_revision,
          status, resources_json, operate_expires_at, created_at, approved_at, last_seen_at, revoked_at, revoked_reason)
       VALUES ('dev_legacy', 'Legacy phone', 'phone', 'webauthn_es256', 'spki', 'cred_legacy', 1, 1, 1, 'active',
               '{"agentIds":[],"threadIds":[],"projectIds":[]}', NULL, 1, 1, NULL, NULL, NULL)`,
    );
    const policy = await readRemoteAccessPolicy(db);
    const now = Date.now();
    await db.execute({
      sql: `INSERT INTO gateway_device_sessions
              (session_id, token_hash, device_id, key_epoch, policy_revision, expires_at, revoked_at, created_at, last_seen_at, last_activity_at)
            VALUES ('dvs_legacy', ?, 'dev_legacy', 1, ?, ?, NULL, ?, ?, ?)`,
      args: [sha256(device), policy.policyRevision, now + 600_000, now, now, now],
    });
    await migrateLegacyCredentials(db);
    const deps: GatewayIdentityDeps = {
      db: async () => db,
      authMode: "remote",
      now: () => now,
      remoteAccessEnabled: () => true,
    };
    const result = await resolveGatewayCaller(
      new Request("http://localhost/api/v1/agents/a/acp", { headers: { authorization: `Bearer ${device}` } }),
      deps,
      { rejectInvalidExplicit: true, requireIdentity: true },
    );
    expect(result).toHaveProperty("caller");
    expect("caller" in result && result.caller).toMatchObject({ credentialFacet: "device" });
  });
});
