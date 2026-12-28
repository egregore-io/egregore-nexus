// @vitest-environment node
import { createHash, generateKeyPairSync, sign as cryptoSign } from "node:crypto";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { createClient } from "@libsql/client";
import { afterEach, describe, expect, it } from "vitest";

import { makeAcpAuthorizer } from "@server/acp/authority";
import type { CommandIntentSender } from "@server/api/http";
import {
  approveDeviceEnrollment,
  claimDeviceEnrollment,
  getDeviceEnrollmentStatus,
  issueDeviceAuthChallenge,
  issueDeviceEnrollment,
  readRemoteAccessPolicy,
  reconcilePendingCoreDeviceAuthoritySync,
  refuseDeviceEnrollment,
  resolveActiveDeviceSession,
  revokeAllOwnerPasskeys,
  revokeDevice,
  updateDeviceGrants,
  updateRemoteAccessPolicy,
  verifyDeviceAuthChallenge,
} from "@server/devices/store";
import {
  canonicalDeviceAuthPayload,
  canonicalEnrollmentProofPayload,
  normalizeAndValidateDevicePublicKey,
} from "@server/devices/crypto";
import {
  agentRoleChangeAuditStatement,
  createDbMcpAclStore,
  DEFAULT_MCP_ACL,
  recordAgentRoleChangeAudit,
} from "@server/mcp/acl";
import { issueBearerToken } from "@server/identity/bearer";
import { currentHuman, registerHuman } from "@server/identity/human";
import { Kind, Tier } from "@shared/types";
import { GATEWAY_DURABLE_SCHEMA_STATEMENTS } from "./durableSchema";
import { GATEWAY_EXTENDED_DURABLE_SCHEMA_STATEMENTS } from "./durableExtendedSchema";
import { migrateGatewayStore } from "./migrations";
import { GatewayPluginDbClient } from "./pluginDbClient";
import { createPluginDbClientAdapter } from "./pluginDbClientAdapter";
import { upsertSubjectBinding } from "./repos/principals";

function sha256Hex(v: string): string {
  return createHash("sha256").update(v).digest("hex");
}

function makeEd25519Key() {
  const { publicKey, privateKey } = generateKeyPairSync("ed25519");
  const spkiB64 = (publicKey.export({ format: "der", type: "spki" }) as Buffer).toString("base64");
  return {
    spkiB64,
    sign(payload: Buffer): string {
      return cryptoSign(null, payload, privateKey).toString("base64url");
    },
  };
}

function makeEs256Passkey() {
  const { publicKey } = generateKeyPairSync("ec", { namedCurve: "prime256v1" });
  return {
    spkiB64: (publicKey.export({ format: "der", type: "spki" }) as Buffer).toString("base64"),
    credentialId: "cred_owner_passkey_1",
  };
}

/**
 * Transactional mock daemon `plugin.db.*` server that enforces the Core SQL authorizer
 * rules relevant to Domain 2: rejects `sqlite_master`, `pragma_*`, and `PRAGMA` statements,
 * and runs ZERO SQLite triggers (proving atomic application-level credential revocation).
 */
async function startStrictPluginDbDaemon(dbPath = ":memory:"): Promise<{
  nexusHome: string;
  db: DatabaseSync;
  close: () => Promise<void>;
}> {
  const dir = mkdtempSync(path.join(os.tmpdir(), "gw-domain2-adapter-"));
  const sockPath = path.join(dir, "daemon-ipc.sock");
  const db = new DatabaseSync(dbPath);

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
            db.exec("BEGIN IMMEDIATE");
            try {
              for (const s of stmts) {
                assertAuthorizerAllows(s.sql);
                const res = db.prepare(s.sql).run(...((s.params ?? []) as never[]));
                changes.push(Number(res.changes ?? 0));
              }
              db.exec("COMMIT");
            } catch (batchErr) {
              db.exec("ROLLBACK");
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
            const res = db.prepare(sql).run(...((params.params ?? []) as never[]));
            const ch = Number(res.changes ?? 0);
            reply = { result: { totalChanges: ch, statementChanges: [ch], elapsedMs: 1 } };
          } else if (method === "plugin.db.query") {
            const sql = String(params.sql);
            assertAuthorizerAllows(sql);
            const stmt = db.prepare(sql);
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

  await new Promise<void>((resolve) => server.listen(sockPath, resolve));
  writeFileSync(
    path.join(dir, "daemon-ipc-endpoint.json"),
    JSON.stringify({ version: 1, path: sockPath, token: "ipc-test-token" }),
    { mode: 0o600 },
  );

  return {
    nexusHome: dir,
    db,
    close: async () => {
      await new Promise<void>((resolve) => server.close(() => resolve()));
      db.close();
      rmSync(dir, { recursive: true, force: true });
    },
  };
}

describe("Domain 2 cutover proofs (PluginDbClientAdapter + real shared views + FK safety)", () => {
  const closers: Array<() => Promise<void>> = [];
  afterEach(async () => {
    while (closers.length > 0) await closers.pop()!();
  });

  it("devices/store.ts + identity/human.ts run end-to-end over real PluginDbClientAdapter with zero triggers and atomic credential revocation", async () => {
    const mock = await startStrictPluginDbDaemon();
    closers.push(mock.close);

    // Bootstrap ONLY the 43 declared portable gateway_* tables (zero migrations.ts, zero SQLite triggers).
    for (const sql of GATEWAY_DURABLE_SCHEMA_STATEMENTS) mock.db.exec(sql);
    for (const sql of GATEWAY_EXTENDED_DURABLE_SCHEMA_STATEMENTS) mock.db.exec(sql);

    const triggers = mock.db
      .prepare("SELECT name FROM sqlite_master WHERE type = 'trigger'")
      .all();
    expect(triggers).toEqual([]);

    const pluginDb = new GatewayPluginDbClient({
      pluginToken: "nx_plg_gateway_domain2_test",
      nexusHome: mock.nexusHome,
    });
    const db = createPluginDbClientAdapter(pluginDb);

    // 1. Seed signed-up owner directly in gateway_owner_devices (simulating owner passkey)
    const ownerPasskey = makeEs256Passkey();
    const now = 1_770_000_000_000;
    await db.execute({
      sql: `INSERT INTO gateway_owner_devices
              (device_id, label, role, owner_name, device_kind, auth_kind, public_key_spki_b64,
               credential_id, key_epoch, status, grant_revision, resources_json, operate_expires_at,
               created_at, approved_at)
            VALUES ('dev_owner_1', 'Owner Phone', 'owner', 'Owner', 'phone', 'webauthn_es256', ?, ?, 1,
                    'active', 1, '{}', NULL, ?, ?)`,
      args: [ownerPasskey.spkiB64, ownerPasskey.credentialId, now, now],
    });

    // 2. Enable remote access policy over PluginDbClientAdapter
    const enabled = await updateRemoteAccessPolicy(db, {
      enabled: true,
      carrierMode: "direct",
      publicUrl: "https://node.example.com",
      now,
    });
    expect(enabled.enabled).toBe(true);
    expect((await readRemoteAccessPolicy(db)).enabled).toBe(true);

    // 3. Full device enrollment -> claim -> approve -> challenge -> session mint over PluginDbClientAdapter
    const devKey = makeEd25519Key();
    const issued = await issueDeviceEnrollment(db, { now });
    const devFingerprint = normalizeAndValidateDevicePublicKey("ed25519", devKey.spkiB64).fingerprint;
    const proofMsg = canonicalEnrollmentProofPayload({
      nodeId: "node_test_1",
      enrollmentCode: issued.pairingCode,
      publicKeyFingerprint: devFingerprint,
    });
    const claimed = await claimDeviceEnrollment(db, {
      pairingCode: issued.pairingCode,
      label: "Laptop",
      deviceKind: "desktop",
      authKind: "ed25519",
      publicKeySpkiB64: devKey.spkiB64,
      nodeId: "node_test_1",
      proofSignatureB64: devKey.sign(proofMsg),
      allowedOrigins: ["https://node.example.com"],
      now: now + 1,
    });
    // Replay claim must fail with 409 (real rowsAffected from PluginDbClientAdapter!)
    await expect(
      claimDeviceEnrollment(db, {
        pairingCode: issued.pairingCode,
        label: "Laptop 2",
        deviceKind: "desktop",
        authKind: "ed25519",
        publicKeySpkiB64: devKey.spkiB64,
        nodeId: "node_test_1",
        proofSignatureB64: devKey.sign(proofMsg),
        allowedOrigins: ["https://node.example.com"],
        now: now + 2,
      }),
    ).rejects.toMatchObject({ status: 409, code: "pairing_code_already_used" });

    const approved = await approveDeviceEnrollment(db, {
      enrollmentId: claimed.enrollmentId,
      confirmationCode: claimed.confirmationCode,
      keyEpoch: 1,
      now: now + 3,
    });
    expect(approved.device.status).toBe("active");

    // 4. Update grants (read-before-write tx on PluginDbClientAdapter)
    const updatedGrants = await updateDeviceGrants(db, {
      deviceId: approved.device.deviceId,
      scopes: ["read", "message"],
      now: now + 4,
    });
    expect(updatedGrants.scopes).toEqual(["read", "message"]);

    // 5. Issue challenge & exchange for session + credential
    const challenge = await issueDeviceAuthChallenge(db, {
      deviceId: approved.device.deviceId,
      nodeId: "node_test_1",
      keyEpoch: 1,
      now: now + 5,
    });
    const authProof = canonicalDeviceAuthPayload({
      nodeId: "node_test_1",
      deviceId: approved.device.deviceId,
      keyEpoch: 1,
      challengeB64: challenge.challengeB64,
    });
    const session = await verifyDeviceAuthChallenge(db, {
      deviceId: approved.device.deviceId,
      challengeId: challenge.challengeId,
      keyEpoch: 1,
      expectedNodeKeyEpoch: 1,
      signatureB64: devKey.sign(authProof),
      nodeId: "node_test_1",
      allowedOrigins: ["https://node.example.com"],
      now: now + 6,
    });
    // Replaying the consumed challenge must fail with 401 (real rowsAffected!)
    await expect(
      verifyDeviceAuthChallenge(db, {
        deviceId: approved.device.deviceId,
        challengeId: challenge.challengeId,
        keyEpoch: 1,
        expectedNodeKeyEpoch: 1,
        signatureB64: devKey.sign(authProof),
        nodeId: "node_test_1",
        allowedOrigins: ["https://node.example.com"],
        now: now + 7,
      }),
    ).rejects.toMatchObject({ status: 401, code: "challenge_already_used" });

    const active = await resolveActiveDeviceSession(db, {
      token: session.token,
      now: now + 8,
    });
    expect(active.ok).toBe(true);

    // 6. Revoke device -> atomically revokes gateway_credentials with ZERO triggers
    const revoked = await revokeDevice(db, {
      deviceId: approved.device.deviceId,
      now: now + 9,
    });
    expect(revoked.revokedSessions).toBe(1);
    const credRow = mock.db
      .prepare("SELECT revoked_at FROM gateway_credentials WHERE secret_hash = ?")
      .get(sha256Hex(session.token)) as { revoked_at: number | null } | undefined;
    expect(credRow?.revoked_at).toBe(now + 9);

    // 7. Bulk disable remote access -> atomically revokes active device credentials with ZERO triggers
    const sess2Token = "nx_dev_bulk_test_token";
    await db.execute({
      sql: `INSERT INTO gateway_device_sessions
              (session_id, token_hash, device_id, key_epoch, policy_revision, expires_at, created_at, last_seen_at, last_activity_at)
            VALUES ('dvs_bulk_1', ?, 'dev_owner_1', 1, ?, ?, ?, ?, ?)`,
      args: [sha256Hex(sess2Token), revoked.policyRevision, now + 600_000, now + 10, now + 10, now + 10],
    });
    await db.execute({
      sql: `INSERT INTO gateway_credentials
              (credential_id, principal_id, kind, secret_hash, scopes_json, expires_at, revoked_at, created_at, metadata_json)
            VALUES ('dvs_bulk_1', 'dev_owner_1', 'device', ?, '[]', ?, NULL, ?, '{"device_id":"dev_owner_1"}')`,
      args: [sha256Hex(sess2Token), now + 600_000, now + 10],
    });
    await updateRemoteAccessPolicy(db, { enabled: false, now: now + 11 });
    const bulkCredRow = mock.db
      .prepare("SELECT revoked_at FROM gateway_credentials WHERE credential_id = 'dvs_bulk_1'")
      .get() as { revoked_at: number | null } | undefined;
    expect(bulkCredRow?.revoked_at).toBe(now + 11);

    // 8. Revoke all owner passkeys over PluginDbClientAdapter
    const revokedOwners = await revokeAllOwnerPasskeys(db, { now: now + 12 });
    expect(revokedOwners.revokedDeviceIds).toEqual(["dev_owner_1"]);

    // 9. Human registration binds gateway_principals + gateway_principal_aliases over PluginDbClientAdapter
    let humanIdSeq = 0;
    const reg = await registerHuman(
      { name: "Owner", password: "correct-horse-battery-staple" },
      {
        db,
        now: () => now + 20,
        genId: () => `domain2_human_${++humanIdSeq}`,
        commands: {
          submit: async () => ({ sessionId: "s_human_1", name: "Owner", token: "t" }),
        } as unknown as CommandIntentSender,
      },
    );
    const human = await currentHuman(reg.cookieToken, { db, now: () => now + 21 });
    expect(human?.name).toBe("Owner");
  });

  it("acp/authority.ts resolves distinct runtime_id != session_id against real shared views where core_shared_runtime_status_v1.session_id IS NULL", async () => {
    const mock = await startStrictPluginDbDaemon();
    closers.push(mock.close);

    for (const sql of GATEWAY_DURABLE_SCHEMA_STATEMENTS) mock.db.exec(sql);
    for (const sql of GATEWAY_EXTENDED_DURABLE_SCHEMA_STATEMENTS) mock.db.exec(sql);

    // Real Core + Identities shared-view contract:
    // core_shared_runtime_status_v1 exports NULL AS session_id;
    // identities_directory_v1 exports the authoritative active_session_id (distinct from runtime_id).
    mock.db.exec(`
      CREATE TABLE core_runtime_backing (
        runtime_id TEXT PRIMARY KEY, agent_id TEXT, harness TEXT, mode TEXT,
        backend TEXT, status TEXT, started_at BIGINT, updated_at BIGINT,
        model_report_revision BIGINT
      );
      CREATE VIEW core_shared_runtime_status_v1 AS
      SELECT
        runtime_id, NULL AS session_id, agent_id, harness, mode, backend, status,
        started_at, updated_at, NULL AS account_ref, NULL AS account_login_handle, NULL AS account_login_name, model_report_revision,
        0 AS supervision_revision
      FROM core_runtime_backing;

      CREATE TABLE identities_directory_v1 (
        agent_id TEXT PRIMARY KEY, name TEXT, tier TEXT, status TEXT,
        active_session_id TEXT, updated_at BIGINT
      );
      CREATE TABLE identities_metadata_v1 (
        agent_id TEXT PRIMARY KEY, metadata_json TEXT, revision BIGINT, updated_at BIGINT
      );

      CREATE TABLE identities (
        agent_id TEXT PRIMARY KEY, name TEXT, owner TEXT, role TEXT, tier TEXT,
        metadata_json TEXT, updated_at BIGINT
      );
      CREATE TABLE runtime_descriptors (
        runtime_id TEXT PRIMARY KEY, agent_id TEXT, session_id TEXT,
        harness TEXT, mode TEXT, status TEXT, updated_at BIGINT
      );
      CREATE TABLE agent_access_grants (
        grant_id TEXT PRIMARY KEY, agent_id TEXT, grantee_kind TEXT,
        grantee_id TEXT, scope TEXT, granted_by TEXT, created_at BIGINT,
        expires_at BIGINT, revoked_at BIGINT
      );
      INSERT INTO identities VALUES
        ('a_target', 'target', 'a_owner', 'default', 'agent', '{"ownerAgentId":"a_owner"}', 2000),
        ('a_stopped', 'stopped', 'a_owner', 'default', 'agent', '{"ownerAgentId":"a_owner"}', 2000);
      INSERT INTO runtime_descriptors VALUES
        ('rt_live_99', 'a_target', 's_distinct_99', 'claude', 'headless', 'online', 2000),
        ('rt_stopped_1', 'a_stopped', 's_stopped_1', 'claude', 'headless', 'stopped', 2000);

      INSERT INTO core_runtime_backing VALUES
        ('rt_live_99', 'a_target', 'claude', 'headless', 'native-acp', 'online', 1000, 2000, 1),
        ('rt_stopped_1', 'a_stopped', 'claude', 'headless', 'native-acp', 'stopped', 1000, 2000, 1);
      INSERT INTO identities_directory_v1 VALUES
        ('a_target', 'target', 'agent', 'online', 's_distinct_99', 2000),
        ('a_stopped', 'stopped', 'agent', 'offline', 's_stopped_1', 2000);
      INSERT INTO identities_metadata_v1 VALUES
        ('a_target', '{"ownerAgentId":"a_owner"}', 1, 2000),
        ('a_stopped', '{"ownerAgentId":"a_owner"}', 1, 2000);
    `);

    const pluginDb = new GatewayPluginDbClient({
      pluginToken: "nx_plg_gateway_acp_test",
      nexusHome: mock.nexusHome,
    });
    const db = createPluginDbClientAdapter(pluginDb);

    const scopes = ["agent:read", "message:send", "agent:configure"];
    const token = (
      await issueBearerToken(
        {
          actor: {
            name: "a_owner",
            project: "default",
            agentId: "a_owner",
            kind: Kind.Agent,
            tier: Tier.Agent,
            scopes,
            credentialFacet: "machine",
          },
          scopes,
        },
        { db, now: () => 10_000 },
      )
    ).accessToken;

    const authorize = makeAcpAuthorizer({
      db: async () => db,
      canonicalDb: async () => db,
      authMode: "remote",
      now: () => 10_000,
    });

    const req = new Request("http://localhost/api/v1/agents/a_target/acp", {
      headers: { authorization: `Bearer ${token}` },
    });
    const res = await authorize(req, { agentId: "a_target", sessionId: "s_distinct_99" }, "connect");
    expect(res.binding).toEqual({
      agentId: "a_target",
      runtimeId: "rt_live_99",
      sessionId: "s_distinct_99",
    });

    // Stopped runtime with NULL session_id must NOT match active_session_id (fails closed 404/503).
    const stoppedReq = new Request("http://localhost/api/v1/agents/a_stopped/acp", {
      headers: { authorization: `Bearer ${token}` },
    });
    await expect(
      authorize(stoppedReq, { agentId: "a_stopped", sessionId: "s_stopped_1" }, "connect"),
    ).rejects.toMatchObject({ status: 404 });
  });

  it("store/repos/principals.ts upsertSubjectBinding succeeds with PRAGMA foreign_keys = ON", async () => {
    const db = createClient({ url: ":memory:" });
    closers.push(async () => db.close());
    await db.execute("PRAGMA foreign_keys = ON");
    await migrateGatewayStore(db);

    const bound = await upsertSubjectBinding(db, {
      provider: "telegram",
      externalUserId: "u_fk_check",
      displayName: "Owner",
      kind: "external.human",
    });
    expect(bound.principalId).toMatch(/^x_/);
  });

  it("approveDeviceEnrollment refuses concurrent refusal after SELECT over real PluginDbClientAdapter with zero orphan device/grants/audit rows", async () => {
    const mock = await startStrictPluginDbDaemon();
    closers.push(mock.close);

    for (const sql of GATEWAY_DURABLE_SCHEMA_STATEMENTS) mock.db.exec(sql);
    for (const sql of GATEWAY_EXTENDED_DURABLE_SCHEMA_STATEMENTS) mock.db.exec(sql);

    const pluginDb = new GatewayPluginDbClient({
      pluginToken: "nx_plg_gateway_interleave_test",
      nexusHome: mock.nexusHome,
    });
    const db = createPluginDbClientAdapter(pluginDb);

    const ownerPasskey = makeEs256Passkey();
    const now = 1_770_000_100_000;
    await db.execute({
      sql: `INSERT INTO gateway_owner_devices
              (device_id, label, role, owner_name, device_kind, auth_kind, public_key_spki_b64,
               credential_id, key_epoch, status, grant_revision, resources_json, operate_expires_at,
               created_at, approved_at)
            VALUES ('dev_owner_race', 'Owner Phone', 'owner', 'Owner', 'phone', 'webauthn_es256', ?, ?, 1,
                    'active', 1, '{}', NULL, ?, ?)`,
      args: [ownerPasskey.spkiB64, ownerPasskey.credentialId, now, now],
    });

    const devKey = makeEd25519Key();
    const devFingerprint = normalizeAndValidateDevicePublicKey("ed25519", devKey.spkiB64).fingerprint;
    const issued = await issueDeviceEnrollment(db, { now });
    const proofMsg = canonicalEnrollmentProofPayload({
      nodeId: "node_race_1",
      enrollmentCode: issued.pairingCode,
      publicKeyFingerprint: devFingerprint,
    });
    const claimed = await claimDeviceEnrollment(db, {
      pairingCode: issued.pairingCode,
      label: "Racing Laptop",
      deviceKind: "desktop",
      authKind: "ed25519",
      publicKeySpkiB64: devKey.spkiB64,
      nodeId: "node_race_1",
      proofSignatureB64: devKey.sign(proofMsg),
      allowedOrigins: ["https://node.example.com"],
      now: now + 1,
    });

    // Interleave a concurrent refuseDeviceEnrollment AFTER approveDeviceEnrollment's initial SELECT
    // and BEFORE its atomic dependent db.batch executes — proving losing approval commits 0 rows
    // AND never calls syncDevice (zero daemon orphan).
    let syncDeviceCalls = 0;
    let refused = false;
    const racingDb = new Proxy(db, {
      get(target, prop, receiver) {
        if (prop === "batch") {
          return async (...args: Parameters<typeof target.batch>) => {
            if (!refused) {
              refused = true;
              await refuseDeviceEnrollment(db, {
                enrollmentId: claimed.enrollmentId,
                reason: "concurrent_refusal",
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
      approveDeviceEnrollment(racingDb, {
        enrollmentId: claimed.enrollmentId,
        confirmationCode: claimed.confirmationCode,
        keyEpoch: 1,
        now: now + 2,
        sync: {
          syncPolicy: async () => undefined,
          syncDevice: async () => {
            syncDeviceCalls += 1;
          },
        },
      }),
    ).rejects.toMatchObject({ status: 409, code: "enrollment_not_claimed" });
    expect(syncDeviceCalls).toBe(0);

    const enrollRow = mock.db
      .prepare("SELECT status, approved_device_id FROM gateway_device_enrollments WHERE enrollment_id = ?")
      .get(claimed.enrollmentId) as { status: string; approved_device_id: string | null };
    expect(enrollRow).toEqual({ status: "refused", approved_device_id: null });

    const deviceCount = mock.db
      .prepare("SELECT COUNT(*) AS n FROM gateway_owner_devices WHERE label = 'Racing Laptop'")
      .get() as { n: number };
    expect(deviceCount.n).toBe(0);

    const grantCount = mock.db
      .prepare("SELECT COUNT(*) AS n FROM gateway_device_grants")
      .get() as { n: number };
    expect(grantCount.n).toBe(0);

    const approvedAuditCount = mock.db
      .prepare("SELECT COUNT(*) AS n FROM gateway_access_audit WHERE event_type = 'enrollment.approved'")
      .get() as { n: number };
    expect(approvedAuditCount.n).toBe(0);
  });

  it("mcp/acl.ts retires gateway_mcp_acl while denials and same-revision post-commit + replay role-change audit run from production DDL over real PluginDbClientAdapter", async () => {
    const mock = await startStrictPluginDbDaemon();
    closers.push(mock.close);

    // Bootstrap strictly from production durable schema DDL (zero hand-written gateway_mcp_* DDL).
    for (const sql of GATEWAY_DURABLE_SCHEMA_STATEMENTS) mock.db.exec(sql);
    for (const sql of GATEWAY_EXTENDED_DURABLE_SCHEMA_STATEMENTS) mock.db.exec(sql);
    mock.db.exec(`
      CREATE TABLE identities_metadata_v1 (
        agent_id TEXT PRIMARY KEY, metadata_json TEXT, revision BIGINT, updated_at BIGINT
      );
      -- Post-commit authoritative state: metadataSet already committed revision=2 (role=lead)
      -- BEFORE Gateway's upsertCanonicalAgentMetadata calls agentRoleChangeAuditStatement.
      INSERT INTO identities_metadata_v1 VALUES (
        'a_worker',
        '{"role":"lead","nexusAclAudit":{"last":{"op":"role","kind":"role","from":"worker","to":"lead","actorId":"principal:h_owner","revision":2}}}',
        2,
        600
      );
    `);

    const pluginDb = new GatewayPluginDbClient({
      pluginToken: "nx_plg_gateway_mcp_test",
      nexusHome: mock.nexusHome,
    });
    const db = createPluginDbClientAdapter(pluginDb);
    const store = createDbMcpAclStore(() => db, { now: () => 500 });

    const nextDoc = {
      version: 1 as const,
      groups: {},
      entries: [{ subject: "role:lead", resource: "*", actions: ["call" as const] }],
    };
    await expect(store.get()).rejects.toThrow("retired");
    await expect(store.put(nextDoc, 0, "h_owner")).rejects.toThrow("retired");
    expect((await store.audit(10)).length).toBe(0);

    // Post-commit same-revision role audit (identities_metadata_v1 already at revision=2)
    const committedMeta = {
      role: "lead",
      nexusAclAudit: {
        last: {
          op: "role",
          kind: "role",
          from: "worker",
          to: "lead",
          actorId: "principal:h_owner",
          revision: 2,
        },
      },
    };
    const roleStmt1 = await agentRoleChangeAuditStatement(db, "a_worker", committedMeta, 2, 600);
    expect(roleStmt1).not.toBeNull();
    await db.execute(roleStmt1!);

    // Replay of the exact same revision=2 must NOT produce a duplicate audit row.
    const roleStmtReplay = await agentRoleChangeAuditStatement(db, "a_worker", committedMeta, 2, 601);
    if (roleStmtReplay) await db.execute(roleStmtReplay);

    // Stale view (`worker` at rev 1) vs daemon `lead -> reviewer` at rev 3, followed by
    // caught-up replay at rev 3: must prefer daemon from/to and yield EXACTLY ONE row!
    mock.db.exec(`
      UPDATE identities_metadata_v1
      SET metadata_json = '{"role":"worker"}', revision = 1
      WHERE agent_id = 'a_worker'
    `);
    const thirdRevisionMeta = {
      role: "reviewer",
      nexusAclAudit: {
        last: {
          op: "role",
          kind: "role",
          from: "lead",
          to: "reviewer",
          actorId: "principal:h_owner",
          revision: 3,
        },
      },
    };
    expect(await recordAgentRoleChangeAudit(db, "a_worker", thirdRevisionMeta, 3, 700)).toBe(true);
    mock.db.exec(`
      UPDATE identities_metadata_v1
      SET metadata_json = '${JSON.stringify(thirdRevisionMeta)}', revision = 3
      WHERE agent_id = 'a_worker'
    `);
    expect(await recordAgentRoleChangeAudit(db, "a_worker", thirdRevisionMeta, 3, 701)).toBe(false);

    const audit = await store.audit(10);
    expect(audit).toHaveLength(2);
    expect(audit[0]!.actor).toBe("principal:h_owner");
    expect(audit[0]!.changes).toEqual([
      { op: "role", agentId: "a_worker", role: { from: "lead", to: "reviewer" }, metadataRevision: 3 },
    ]);
    expect(audit[1]!.changes).toEqual([
      { op: "role", agentId: "a_worker", role: { from: "worker", to: "lead" }, metadataRevision: 2 },
    ]);

    // Denials round-trip over PluginDbClientAdapter using gateway_id_sequences
    await store.recordDenial({
      subject: "agent:a_worker",
      resource: "tool__x",
      action: "call",
      reason: "acl",
      decidedBy: null,
    });
    expect(await store.denials({ limit: 5, subject: "agent:a_worker" })).toHaveLength(1);
  });

  it("approveDeviceEnrollment persists durable pending witness atomically, withholds approval across crash/reopen, and reconciles same deviceId", async () => {
    const persistDir = mkdtempSync(path.join(os.tmpdir(), "gw-domain2-crash-reopen-"));
    closers.push(async () => rmSync(persistDir, { recursive: true, force: true }));
    const dbFile = path.join(persistDir, "nexus.db");

    const mock1 = await startStrictPluginDbDaemon(dbFile);
    let mock1Closed = false;
    const closeMock1 = async () => {
      if (!mock1Closed) {
        mock1Closed = true;
        await mock1.close();
      }
    };
    closers.push(closeMock1);

    for (const sql of GATEWAY_DURABLE_SCHEMA_STATEMENTS) mock1.db.exec(sql);
    for (const sql of GATEWAY_EXTENDED_DURABLE_SCHEMA_STATEMENTS) mock1.db.exec(sql);

    const db1 = createPluginDbClientAdapter(
      new GatewayPluginDbClient({
        pluginToken: "nx_plg_gateway_crash_1",
        nexusHome: mock1.nexusHome,
      }),
    );

    const ownerPasskey = makeEs256Passkey();
    const now = 1_770_000_200_000;
    await db1.execute({
      sql: `INSERT INTO gateway_owner_devices
              (device_id, label, role, owner_name, device_kind, auth_kind, public_key_spki_b64,
               credential_id, key_epoch, status, grant_revision, resources_json, operate_expires_at,
               created_at, approved_at)
            VALUES ('dev_owner_crash', 'Owner Phone', 'owner', 'Owner', 'phone', 'webauthn_es256', ?, ?, 1,
                    'active', 1, '{}', NULL, ?, ?)`,
      args: [ownerPasskey.spkiB64, ownerPasskey.credentialId, now, now],
    });

    const devKey = makeEd25519Key();
    const devFingerprint = normalizeAndValidateDevicePublicKey("ed25519", devKey.spkiB64).fingerprint;
    const issued = await issueDeviceEnrollment(db1, { now });
    const proofMsg = canonicalEnrollmentProofPayload({
      nodeId: "node_crash_1",
      enrollmentCode: issued.pairingCode,
      publicKeyFingerprint: devFingerprint,
    });
    const claimed = await claimDeviceEnrollment(db1, {
      pairingCode: issued.pairingCode,
      label: "Crash Test Laptop",
      deviceKind: "desktop",
      authKind: "ed25519",
      publicKeySpkiB64: devKey.spkiB64,
      nodeId: "node_crash_1",
      proofSignatureB64: devKey.sign(proofMsg),
      allowedOrigins: ["https://node.example.com"],
      now: now + 1,
    });

    // Simulate process crash right after approveDeviceEnrollment's winning db.batch commits,
    // BEFORE syncDevice ever executes.
    const crashSentinel = new Error("simulated_process_crash_after_cas_batch");
    const crashingDb1 = new Proxy(db1, {
      get(target, prop, receiver) {
        if (prop === "batch") {
          return async (...args: Parameters<typeof target.batch>) => {
            const res = await target.batch(...args);
            throw crashSentinel;
          };
        }
        return Reflect.get(target, prop, receiver);
      },
    });
    let preCrashSyncCalls = 0;
    await expect(
      approveDeviceEnrollment(crashingDb1, {
        enrollmentId: claimed.enrollmentId,
        confirmationCode: claimed.confirmationCode,
        keyEpoch: 1,
        now: now + 2,
        sync: {
          syncPolicy: async () => undefined,
          syncDevice: async () => {
            preCrashSyncCalls += 1;
          },
        },
      }),
    ).rejects.toBe(crashSentinel);
    expect(preCrashSyncCalls).toBe(0);

    // Close DB #1 and reopen a brand-new daemon + DB connection on the persisted SQLite file.
    await closeMock1();
    const mock2 = await startStrictPluginDbDaemon(dbFile);
    closers.push(mock2.close);
    const db2 = createPluginDbClientAdapter(
      new GatewayPluginDbClient({
        pluginToken: "nx_plg_gateway_crash_2",
        nexusHome: mock2.nexusHome,
      }),
    );

    const persistedRow = mock2.db
      .prepare(
        `SELECT device_id, status, core_sync_pending, last_synced_grant_revision
         FROM gateway_owner_devices
         WHERE label = 'Crash Test Laptop'`,
      )
      .get() as {
      device_id: string;
      status: string;
      core_sync_pending: number;
      last_synced_grant_revision: number;
    };
    expect(persistedRow).toBeTruthy();
    expect(persistedRow.status).toBe("active");
    expect(persistedRow.core_sync_pending).toBe(1);
    expect(persistedRow.last_synced_grant_revision).toBe(0);

    // Approval must stay withheld while core_sync_pending=1 & last_synced_grant_revision=0.
    const statusBeforeReconcile = await getDeviceEnrollmentStatus(db2, {
      enrollmentId: claimed.enrollmentId,
      publicKeyFingerprint: devFingerprint,
      nodeId: "node_crash_1",
      keyEpoch: 1,
      now: now + 3,
    });
    expect(statusBeforeReconcile.status).toBe("pending_approval");

    await expect(
      issueDeviceAuthChallenge(db2, {
        deviceId: persistedRow.device_id,
        nodeId: "node_crash_1",
        keyEpoch: 1,
        now: now + 3,
      }),
    ).rejects.toMatchObject({ status: 403, code: "device_approval_sync_pending" });

    // Reconcile on restart: must sync the EXACT SAME deviceId and unlock approval/auth.
    const syncedDeviceIds: string[] = [];
    await reconcilePendingCoreDeviceAuthoritySync(db2, {
      syncPolicy: async () => undefined,
      syncDevice: async (input) => {
        syncedDeviceIds.push(input.deviceId);
      },
    });
    expect(syncedDeviceIds).toEqual([persistedRow.device_id]);

    const afterReconcileRow = mock2.db
      .prepare(
        `SELECT core_sync_pending, last_synced_grant_revision
         FROM gateway_owner_devices
         WHERE device_id = ?`,
      )
      .get(persistedRow.device_id) as {
      core_sync_pending: number;
      last_synced_grant_revision: number;
    };
    expect(afterReconcileRow).toEqual({ core_sync_pending: 0, last_synced_grant_revision: 1 });

    const statusAfterReconcile = await getDeviceEnrollmentStatus(db2, {
      enrollmentId: claimed.enrollmentId,
      publicKeyFingerprint: devFingerprint,
      nodeId: "node_crash_1",
      keyEpoch: 1,
      now: now + 4,
    });
    expect(statusAfterReconcile).toMatchObject({
      status: "approved",
      deviceId: persistedRow.device_id,
    });

    const chg = await issueDeviceAuthChallenge(db2, {
      deviceId: persistedRow.device_id,
      nodeId: "node_crash_1",
      keyEpoch: 1,
      now: now + 4,
    });
    expect(chg.deviceId).toBe(persistedRow.device_id);
  });

  it("approveDeviceEnrollment preserves local identity on lost reply after daemon commit and reconciles the exact same deviceId", async () => {
    const mock = await startStrictPluginDbDaemon();
    closers.push(mock.close);

    for (const sql of GATEWAY_DURABLE_SCHEMA_STATEMENTS) mock.db.exec(sql);
    for (const sql of GATEWAY_EXTENDED_DURABLE_SCHEMA_STATEMENTS) mock.db.exec(sql);

    const db = createPluginDbClientAdapter(
      new GatewayPluginDbClient({
        pluginToken: "nx_plg_gateway_lost_reply",
        nexusHome: mock.nexusHome,
      }),
    );

    const ownerPasskey = makeEs256Passkey();
    const now = 1_770_000_300_000;
    await db.execute({
      sql: `INSERT INTO gateway_owner_devices
              (device_id, label, role, owner_name, device_kind, auth_kind, public_key_spki_b64,
               credential_id, key_epoch, status, grant_revision, resources_json, operate_expires_at,
               created_at, approved_at)
            VALUES ('dev_owner_lost', 'Owner Phone', 'owner', 'Owner', 'phone', 'webauthn_es256', ?, ?, 1,
                    'active', 1, '{}', NULL, ?, ?)`,
      args: [ownerPasskey.spkiB64, ownerPasskey.credentialId, now, now],
    });

    const devKey = makeEd25519Key();
    const devFingerprint = normalizeAndValidateDevicePublicKey("ed25519", devKey.spkiB64).fingerprint;
    const issued = await issueDeviceEnrollment(db, { now });
    const proofMsg = canonicalEnrollmentProofPayload({
      nodeId: "node_lost_1",
      enrollmentCode: issued.pairingCode,
      publicKeyFingerprint: devFingerprint,
    });
    const claimed = await claimDeviceEnrollment(db, {
      pairingCode: issued.pairingCode,
      label: "Lost Reply Laptop",
      deviceKind: "desktop",
      authKind: "ed25519",
      publicKeySpkiB64: devKey.spkiB64,
      nodeId: "node_lost_1",
      proofSignatureB64: devKey.sign(proofMsg),
      allowedOrigins: ["https://node.example.com"],
      now: now + 1,
    });

    // Daemon commits the device authority, then the reply is lost (transport timeout).
    const daemonCommitted = new Map<string, number>();
    await expect(
      approveDeviceEnrollment(db, {
        enrollmentId: claimed.enrollmentId,
        confirmationCode: claimed.confirmationCode,
        keyEpoch: 1,
        now: now + 2,
        sync: {
          syncPolicy: async () => undefined,
          syncDevice: async (input) => {
            daemonCommitted.set(input.deviceId, input.grantRevision);
            throw new Error("ETIMEDOUT: daemon reply lost after commit");
          },
        },
      }),
    ).rejects.toMatchObject({ status: 503, code: "device_authority_sync_failed" });

    expect(daemonCommitted.size).toBe(1);
    const committedDeviceId = [...daemonCommitted.keys()][0]!;

    // Local identity MUST NOT be deleted; it stays pending sync until confirmed.
    const localRow = mock.db
      .prepare(
        `SELECT device_id, status, core_sync_pending, last_synced_grant_revision
         FROM gateway_owner_devices
         WHERE device_id = ?`,
      )
      .get(committedDeviceId) as {
      device_id: string;
      status: string;
      core_sync_pending: number;
      last_synced_grant_revision: number;
    };
    expect(localRow).toEqual({
      device_id: committedDeviceId,
      status: "active",
      core_sync_pending: 1,
      last_synced_grant_revision: 0,
    });

    // Approval withheld until reconciled; second approveDeviceEnrollment does NOT create a new ID.
    expect(
      (
        await getDeviceEnrollmentStatus(db, {
          enrollmentId: claimed.enrollmentId,
          publicKeyFingerprint: devFingerprint,
          nodeId: "node_lost_1",
          keyEpoch: 1,
          now: now + 3,
        })
      ).status,
    ).toBe("pending_approval");
    await expect(
      issueDeviceAuthChallenge(db, {
        deviceId: committedDeviceId,
        nodeId: "node_lost_1",
        keyEpoch: 1,
        now: now + 3,
      }),
    ).rejects.toMatchObject({ status: 403, code: "device_approval_sync_pending" });

    // Reconcile converges the exact same deviceId idempotently.
    const reconciledIds: string[] = [];
    await reconcilePendingCoreDeviceAuthoritySync(db, {
      syncPolicy: async () => undefined,
      syncDevice: async (input) => {
        daemonCommitted.set(input.deviceId, input.grantRevision);
        reconciledIds.push(input.deviceId);
      },
    });
    expect(reconciledIds).toEqual([committedDeviceId]);
    expect(daemonCommitted.size).toBe(1);

    const statusConfirmed = await getDeviceEnrollmentStatus(db, {
      enrollmentId: claimed.enrollmentId,
      publicKeyFingerprint: devFingerprint,
      nodeId: "node_lost_1",
      keyEpoch: 1,
      now: now + 4,
    });
    expect(statusConfirmed).toMatchObject({
      status: "approved",
      deviceId: committedDeviceId,
    });
  });
});
