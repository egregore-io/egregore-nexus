// @vitest-environment node
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { afterEach, describe, expect, it } from "vitest";

import {
  GatewayCredentialsRepo,
  GatewayDeviceAccessRepo,
  GatewayIngressNotificationsRepo,
  GatewayPrincipalsRepo,
} from "./durableRepos";
import {
  applyGatewayDurableSchema,
  GATEWAY_DURABLE_SCHEMA_STATEMENTS,
} from "./durableSchema";
import { GatewayPluginDbClient, GatewayPluginDbError } from "./pluginDbClient";
import { GatewaySharedViewsReader } from "./sharedViewsReader";

const FORBIDDEN_SQLITE_ONLY_RE =
  /\b(PRAGMA|ATTACH|DETACH|AUTOINCREMENT|WITHOUT\s+ROWID|STRICT|GLOB|INSERT\s+OR\s+REPLACE|INSERT\s+OR\s+IGNORE|JSON_EXTRACT)\b/i;

async function startSqliteBackedPluginDbDaemon(): Promise<{
  nexusHome: string;
  db: DatabaseSync;
  close: () => Promise<void>;
}> {
  const dir = mkdtempSync(path.join(os.tmpdir(), "gw-s2b-"));
  const sockPath = path.join(dir, "daemon-ipc.sock");
  const db = new DatabaseSync(":memory:");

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
            for (const s of stmts) {
              const res = db.prepare(s.sql).run(...((s.params ?? []) as never[]));
              changes.push(Number(res.changes ?? 0));
            }
            reply = {
              result: {
                totalChanges: changes.reduce((a, b) => a + b, 0),
                statementChanges: changes,
                elapsedMs: 1,
              },
            };
          } else if (method === "plugin.db.execute") {
            const res = db
              .prepare(String(params.sql))
              .run(...((params.params ?? []) as never[]));
            const ch = Number(res.changes ?? 0);
            reply = { result: { totalChanges: ch, statementChanges: [ch], elapsedMs: 1 } };
          } else if (method === "plugin.db.query") {
            const stmt = db.prepare(String(params.sql));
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
          reply = { error: { code: -32000, message: err instanceof Error ? err.message : String(err) } };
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
    JSON.stringify({
      version: 1,
      path: sockPath,
      token: "ipc_tok_s2b",
      daemonBootId: "boot_s2b",
      createdAt: Date.now(),
    }),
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

describe("Gateway durable schema, durable repos, and shared-views reader", () => {
  const closers: Array<() => Promise<void>> = [];

  afterEach(async () => {
    while (closers.length > 0) {
      await closers.pop()!();
    }
  });

  it("enforces strict portable SQL across all durable DDL statements (zero AUTOINCREMENT/INTEGER/PRAGMA)", () => {
    for (const sql of GATEWAY_DURABLE_SCHEMA_STATEMENTS) {
      expect(FORBIDDEN_SQLITE_ONLY_RE.test(sql), `non-portable SQL: ${sql}`).toBe(false);
      if (/CREATE\s+TABLE/i.test(sql)) {
        expect(/\bINTEGER\b/i.test(sql), `must use BIGINT instead of 32-bit INTEGER: ${sql}`).toBe(
          false,
        );
      }
    }
  });

  it("applies durable schema idempotently and round-trips credentials, principals, devices, and ingress/notifications", async () => {
    const mock = await startSqliteBackedPluginDbDaemon();
    closers.push(mock.close);

    const client = new GatewayPluginDbClient({
      pluginToken: "nx_plg_gateway_s2b",
      nexusHome: mock.nexusHome,
    });

    // Idempotent twice-applied migration batch.
    await applyGatewayDurableSchema(client);
    await applyGatewayDurableSchema(client);

    const nowMs = 1_766_200_000_000;

    // 1. Transport-local credentials (zero identities hop).
    const creds = new GatewayCredentialsRepo(client);
    await creds.upsert({
      credential_id: "cred_1",
      principal_id: "p_owner",
      kind: "bearer",
      secret_hash: "sha256_abc",
      scopes_json: '["remote"]',
      expires_at: nowMs + 86_400_000,
      revoked_at: null,
      created_at: nowMs,
      last_used_at: null,
      metadata_json: "{}",
    });
    const foundCred = await creds.findBySecretHash("sha256_abc");
    expect(foundCred?.credential_id).toBe("cred_1");
    await creds.revoke("cred_1", nowMs + 1000);
    expect((await creds.findBySecretHash("sha256_abc"))?.revoked_at).toBe(nowMs + 1000);

    // 2. Principals & aliases.
    const principals = new GatewayPrincipalsRepo(client);
    await principals.upsertPrincipal({
      principal_id: "p_owner",
      kind: "human",
      access: "owner",
      created_at: nowMs,
    });
    await principals.bindAlias("owner@local", "p_owner");
    expect(await principals.resolveAlias("owner@local")).toBe("p_owner");

    // 3. Devices + remote access policy.
    const devices = new GatewayDeviceAccessRepo(client);
    await devices.upsertOwnerDevice({
      device_id: "dev_pixel",
      label: "Pixel",
      device_kind: "phone",
      auth_kind: "ed25519",
      public_key_spki_b64: "pk_b64_1",
      credential_id: null,
      key_epoch: 1,
      role: "owner",
      owner_name: "Owner",
      status: "active",
      grant_revision: 1,
      resources_json: "{}",
      operate_expires_at: null,
      core_sync_pending: 0,
      last_synced_grant_revision: 0,
      created_at: nowMs,
      approved_at: nowMs,
      last_seen_at: nowMs,
      revoked_at: null,
      revoked_reason: null,
    });
    await devices.putRemoteAccessPolicy({
      enabled: 1,
      carrier_mode: "relay",
      public_url: "https://node.egregorelabs.io",
      relay_url: "https://node.egregorelabs.io",
      relay_consent_at: nowMs,
      relay_consent_host: "node.egregorelabs.io",
      policy_revision: 2,
      core_sync_pending: 0,
      last_synced_policy_revision: 2,
      updated_at: nowMs,
    });
    const pol = await devices.getRemoteAccessPolicy();
    expect(pol?.enabled).toBe(1);
    expect(pol?.carrier_mode).toBe("relay");
    expect(pol?.policy_revision).toBe(2);

    // 4. Ingress + notifications + read markers.
    const ingress = new GatewayIngressNotificationsRepo(client);
    await ingress.recordIngress({
      idempotency_key: "idem_1",
      command_id: "cmd_1",
      status: "accepted",
      request_json: "{}",
      result_json: null,
      error_json: null,
      created_at: nowMs,
      updated_at: nowMs,
    });
    await ingress.recordNotification({
      notification_id: "n_1",
      message_id: "m_1",
      source: "bus",
      target_json: '{"to":"owner"}',
      summary: "hi",
      body: "hello",
      created_at: nowMs,
    });
    await ingress.markNotificationRead("n_1", "owner", nowMs + 500);
    const readRow = mock.db
      .prepare("SELECT read_at FROM gateway_notification_reads WHERE item_id = 'n_1'")
      .get() as { read_at: number };
    expect(readRow.read_at).toBe(nowMs + 500);
  });

  it("reads declared shared views and enforces exact non-padded principal_id on identities_subject_bindings_v1", async () => {
    const mock = await startSqliteBackedPluginDbDaemon();
    closers.push(mock.close);

    mock.db.exec(`
      CREATE TABLE core_shared_threads_v1 (
        thread_id TEXT, name TEXT, project TEXT, archived_at BIGINT, created_at BIGINT, updated_at BIGINT
      );
      CREATE TABLE core_shared_thread_members_v1 (
        thread_id TEXT, agent_id TEXT, session_name TEXT, joined_at BIGINT, left_at BIGINT
      );
      CREATE TABLE identities_subject_bindings_v1 (
        provider TEXT, external_user_id TEXT, principal_id TEXT, display_name TEXT, created_at BIGINT
      );
      INSERT INTO core_shared_threads_v1 VALUES ('th_1', 'ops', 'default', NULL, 1766200000000, 1766200001000);
      INSERT INTO core_shared_thread_members_v1 VALUES ('th_1', 'a_rover', 'rover', 1766200000000, NULL);
      INSERT INTO core_shared_thread_members_v1 VALUES ('th_1', 'a_old', 'old', 1766200000000, 1766200000500);
      INSERT INTO identities_subject_bindings_v1 VALUES ('telegram', 'u_1', 'p_owner', 'Owner', 1766200000000);
    `);

    const client = new GatewayPluginDbClient({
      pluginToken: "nx_plg_gateway_s2b",
      nexusHome: mock.nexusHome,
    });
    const reader = new GatewaySharedViewsReader(client);

    const threads = await reader.listThreads({ project: "default" });
    expect(threads.rows).toHaveLength(1);
    expect(threads.rows[0]!.thread_id).toBe("th_1");

    // Soft-leave filter excludes departed members by default.
    const activeMembers = await reader.listThreadMembers("th_1");
    expect(activeMembers.rows.map((m) => m.agent_id)).toEqual(["a_rover"]);
    const allMembers = await reader.listThreadMembers("th_1", { includeDeparted: true });
    expect(allMembers.rows.map((m) => m.agent_id)).toEqual(["a_old", "a_rover"]);

    // Exact principal match succeeds; cross-principal & padded IDs fail closed.
    const bindings = await reader.listSubjectBindingsForPrincipal("p_owner", "p_owner");
    expect(bindings.rows).toHaveLength(1);
    await expect(reader.listSubjectBindingsForPrincipal("p_owner", "p_other")).rejects.toMatchObject({
      name: "GatewayPluginDbError",
      kind: "authorizer_denied",
    });
    await expect(reader.listSubjectBindingsForPrincipal(" p_owner ", "p_owner")).rejects.toBeInstanceOf(
      GatewayPluginDbError,
    );
  });

  it("paginates same-timestamp thread messages via composite (created_at, message_id) cursor and covers delivery + MCP ACL views", async () => {
    const mock = await startSqliteBackedPluginDbDaemon();
    closers.push(mock.close);

    mock.db.exec(`
      CREATE TABLE core_shared_thread_messages_v1 (
        message_id TEXT, kind TEXT, from_name TEXT, from_agent_id TEXT,
        to_name TEXT, to_agent_id TEXT, thread_id TEXT, topic TEXT,
        summary TEXT, body TEXT, provenance_json TEXT, created_at BIGINT,
        metadata_json TEXT, mention_json TEXT, project TEXT
      );
      CREATE TABLE core_shared_delivery_v1 (
        message_id TEXT, recipient_agent_id TEXT, recipient_runtime_id TEXT,
        state TEXT, error_json TEXT, attempt BIGINT, created_at BIGINT, updated_at BIGINT
      );
      CREATE TABLE identities_mcp_acl_v1 (
        id BIGINT, revision BIGINT, doc_json TEXT, updated_at BIGINT, updated_by TEXT
      );
      CREATE TABLE identities_mcp_acl_audit_v1 (
        id BIGINT, revision BIGINT, actor TEXT, at BIGINT, doc_json TEXT, changes_json TEXT
      );
      CREATE TABLE identities_mcp_access_denials_v1 (
        id BIGINT, at BIGINT, subject TEXT, resource TEXT, action TEXT, reason TEXT, decided_by_json TEXT
      );
      INSERT INTO core_shared_thread_messages_v1 VALUES
        ('a', 'thread', 'owner', NULL, NULL, NULL, 'th_1', NULL, NULL, 'first', NULL, 10, NULL, NULL, 'default'),
        ('b', 'thread', 'owner', NULL, NULL, NULL, 'th_1', NULL, NULL, 'second', NULL, 10, NULL, NULL, 'default'),
        ('c', 'thread', 'owner', NULL, NULL, NULL, 'th_1', NULL, NULL, 'third', NULL, 11, NULL, NULL, 'default');
      INSERT INTO core_shared_delivery_v1 VALUES
        ('a', 'a_rover', 'rt_1', 'delivered', NULL, 1, 10, 11);
      INSERT INTO identities_mcp_acl_v1 VALUES (1, 2, '{"allow":[]}', 1766200000000, 'operator');
      INSERT INTO identities_mcp_acl_audit_v1 VALUES (5, 2, 'operator', 1766200000000, '{}', '[]');
      INSERT INTO identities_mcp_access_denials_v1 VALUES (9, 1766200000000, 'a_rover', 'tool/x', 'call', 'denied', NULL);
    `);

    const client = new GatewayPluginDbClient({
      pluginToken: "nx_plg_gateway_s2b",
      nexusHome: mock.nexusHome,
    });
    const reader = new GatewaySharedViewsReader(client);

    // Composite (created_at, message_id) cursor never drops same-timestamp message 'b'.
    const page1 = await reader.listThreadMessages("th_1", { limit: 1 });
    expect(page1.rows.map((r) => r.message_id)).toEqual(["a"]);
    const page2 = await reader.listThreadMessages("th_1", {
      afterCursor: { createdAt: page1.rows[0]!.created_at, messageId: page1.rows[0]!.message_id },
      limit: 1,
    });
    expect(page2.rows.map((r) => r.message_id)).toEqual(["b"]);
    const page3 = await reader.listThreadMessages("th_1", {
      afterCursor: { createdAt: page2.rows[0]!.created_at, messageId: page2.rows[0]!.message_id },
      limit: 1,
    });
    expect(page3.rows.map((r) => r.message_id)).toEqual(["c"]);

    // Remaining 4/18 declared views.
    const delivery = await reader.listDeliveryObligations({ messageId: "a" });
    expect(delivery.rows).toHaveLength(1);
    expect(delivery.rows[0]!.state).toBe("delivered");

    const acl = await reader.getMcpAcl();
    expect(acl?.revision).toBe(2);

    const audit = await reader.listMcpAclAudit({ limit: 5 });
    expect(audit.rows).toHaveLength(1);
    expect(audit.rows[0]!.id).toBe(5);

    const denials = await reader.listMcpAccessDenials({ subject: "a_rover" });
    expect(denials.rows).toHaveLength(1);
    expect(denials.rows[0]!.id).toBe(9);
  });

  it("preserves distinct session_id != runtime_id on listRuntimeStatus via identities_directory_v1", async () => {
    const mock = await startSqliteBackedPluginDbDaemon();
    closers.push(mock.close);

    mock.db.exec(`
      CREATE TABLE core_shared_runtime_status_v1 (
        runtime_id TEXT, session_id TEXT, agent_id TEXT, harness TEXT,
        mode TEXT, backend TEXT, status TEXT, started_at BIGINT,
        updated_at BIGINT, account_ref TEXT, model_report_revision BIGINT,
        supervision_revision BIGINT
      );
      CREATE TABLE identities_directory_v1 (
        agent_id TEXT, name TEXT, tier TEXT, status TEXT,
        active_session_id TEXT, updated_at BIGINT
      );
      INSERT INTO core_shared_runtime_status_v1 VALUES
        ('rt_live_1', NULL, 'a_kernel', 'codex', 'pty', 'pty', 'online', 1000, 2000, 'acct_1', 1, 2),
        ('rt_old_0', NULL, 'a_kernel', 'codex', 'pty', 'pty', 'stopped', 500, 900, 'acct_1', 1, 1);
      INSERT INTO identities_directory_v1 VALUES
        ('a_kernel', 'kernel', 'agent', 'online', 's_distinct_99', 2000);
    `);

    const client = new GatewayPluginDbClient({
      pluginToken: "nx_plg_gateway_s2b",
      nexusHome: mock.nexusHome,
    });
    const reader = new GatewaySharedViewsReader(client);
    const res = await reader.listRuntimeStatus({ agentId: "a_kernel" });
    expect(res.rows).toHaveLength(2);
    expect(res.rows[0]).toMatchObject({
      runtime_id: "rt_live_1",
      session_id: "s_distinct_99",
      status: "online",
    });
    expect(res.rows[1]).toMatchObject({
      runtime_id: "rt_old_0",
      session_id: null,
      status: "stopped",
    });
  });
});
