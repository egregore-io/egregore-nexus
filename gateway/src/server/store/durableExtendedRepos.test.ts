import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { afterEach, describe, expect, it } from "vitest";

import {
  applyGatewayExtendedDurableSchema,
  GATEWAY_EXTENDED_DURABLE_SCHEMA_STATEMENTS,
  GATEWAY_EXTENDED_DURABLE_TABLE_NAMES,
} from "./durableExtendedSchema";
import {
  applyGatewayDurableSchema,
  GATEWAY_DURABLE_SCHEMA_STATEMENTS,
} from "./durableSchema";
import {
  GatewayHookVerdictsRepo,
  GatewayHumanAuthRepo,
  GatewayImTransportRepo,
  GatewayPeerRelayRepo,
} from "./durablePeerImHookRepos";
import { GATEWAY_DURABLE_TABLES } from "./gatewayDurableTables";
import { assertPortablePluginSql, GatewayPluginDbClient } from "./pluginDbClient";

// The 14 tables owned by `durableSchema.ts` (Slice 2b core auth/device/ingress/notifications).
const CORE_DURABLE_TABLES = [
  "gateway_schema_migrations",
  "gateway_credentials",
  "gateway_principals",
  "gateway_principal_aliases",
  "gateway_owner_devices",
  "gateway_device_enrollments",
  "gateway_device_grants",
  "gateway_device_challenges",
  "gateway_device_sessions",
  "gateway_remote_access_policy",
  "gateway_ingress",
  "gateway_access_audit",
  "gateway_notifications",
  "gateway_notification_reads",
] as const;

interface MockRpc {
  requestId: string;
  call: { mode: string; method: string; params: Record<string, unknown> };
}

async function startSqlitePluginDbMock(): Promise<{
  nexusHome: string;
  db: DatabaseSync;
  close: () => Promise<void>;
}> {
  const dir = mkdtempSync(path.join(os.tmpdir(), "gw-ext-2b-"));
  const sockPath = path.join(dir, "daemon-ipc.sock");
  const db = new DatabaseSync(":memory:");

  const decodeParam = (p: unknown): string | number | bigint | null | Uint8Array => {
    if (p === null || typeof p === "string" || typeof p === "number" || typeof p === "bigint") {
      return p;
    }
    if (typeof p === "boolean") return p ? 1 : 0;
    if (typeof p === "object" && !Array.isArray(p)) {
      const obj = p as Record<string, unknown>;
      const keys = Object.keys(obj);
      if (keys.length === 1 && keys[0] === "$blobBase64" && typeof obj.$blobBase64 === "string") {
        return new Uint8Array(Buffer.from(obj.$blobBase64, "base64url"));
      }
    }
    throw new Error(`unsupported SQL param: ${JSON.stringify(p)}`);
  };

  const server = net.createServer((socket) => {
    let buffer = Buffer.alloc(0);
    socket.on("data", (chunk) => {
      buffer = Buffer.concat([buffer, chunk]);
      while (buffer.length >= 4) {
        const len = buffer.readUInt32BE(0);
        if (buffer.length < 4 + len) break;
        const body = buffer.subarray(4, 4 + len).toString("utf8");
        buffer = buffer.subarray(4 + len);
        const req = JSON.parse(body) as MockRpc;

        let reply: { result?: unknown; error?: { code: number; message: string } };
        try {
          if (req.call.method === "plugin.db.batch") {
            const stmts = req.call.params.statements as Array<{ sql: string; params?: unknown[] }>;
            const changes: number[] = [];
            db.exec("BEGIN IMMEDIATE");
            try {
              for (const s of stmts) {
                const args = (s.params ?? []).map(decodeParam);
                const r = db.prepare(s.sql).run(...args);
                changes.push(Number(r.changes ?? 0));
              }
              db.exec("COMMIT");
            } catch (e) {
              db.exec("ROLLBACK");
              throw e;
            }
            reply = {
              result: {
                totalChanges: changes.reduce((a, b) => a + b, 0),
                statementChanges: changes,
                elapsedMs: 1,
              },
            };
          } else if (req.call.method === "plugin.db.execute") {
            const sql = String(req.call.params.sql);
            const args = ((req.call.params.params as unknown[]) ?? []).map(decodeParam);
            const r = db.prepare(sql).run(...args);
            const n = Number(r.changes ?? 0);
            reply = { result: { totalChanges: n, statementChanges: [n], elapsedMs: 1 } };
          } else if (req.call.method === "plugin.db.query") {
            const sql = String(req.call.params.sql);
            const args = ((req.call.params.params as unknown[]) ?? []).map(decodeParam);
            const rows = db.prepare(sql).all(...args) as Array<Record<string, unknown>>;
            const columns = rows.length > 0 ? Object.keys(rows[0]!) : [];
            reply = {
              result: {
                columns,
                rows: rows.map((r) =>
                  columns.map((c) => {
                    const v = r[c];
                    if (ArrayBuffer.isView(v)) {
                      return {
                        $blobBase64: Buffer.from(v.buffer, v.byteOffset, v.byteLength).toString("base64url"),
                      };
                    }
                    return v;
                  }),
                ),
                truncated: false,
              },
            };
          } else {
            reply = { error: { code: -32601, message: "method not found" } };
          }
        } catch (err) {
          reply = {
            error: {
              code: -32000,
              message: err instanceof Error ? err.message : String(err),
            },
          };
        }

        const respBuf = Buffer.from(
          JSON.stringify({
            version: 1,
            requestId: req.requestId,
            ...(reply.error ? { error: reply.error } : { result: reply.result }),
          }),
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
      token: "ipc_tok_slice2b_ext",
      daemonBootId: "boot_2b_ext",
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

describe("(extended): remaining 29/43 durable tables & portable repos", () => {
  const closers: Array<() => Promise<void>> = [];

  afterEach(async () => {
    while (closers.length > 0) {
      await closers.pop()!();
    }
  });

  it("partitions all 43 manifest-declared durable tables cleanly (14 core + 29 extended) with portable DDL and exact 14d timestamp columns", () => {
    const manifestPath = path.resolve(__dirname, "../../../nexus-plugin.json.template");
    const manifest = JSON.parse(readFileSync(manifestPath, "utf8")) as {
      storage: { tables: Record<string, { retention: string; timestampColumn?: string }> };
    };

    const coreSet = new Set<string>(CORE_DURABLE_TABLES);
    const extSet = new Set<string>(GATEWAY_EXTENDED_DURABLE_TABLE_NAMES);
    expect(coreSet.size).toBe(14);
    expect(extSet.size).toBe(43);

    // Zero overlap between durableSchema.ts (14) and durableExtendedSchema.ts (43).
    for (const t of extSet) {
      expect(coreSet.has(t)).toBe(false);
    }

    // Exact union equals all 57 tables in manifest & GATEWAY_DURABLE_TABLES.
    const union = new Set<string>([...coreSet, ...extSet]);
    expect(union.size).toBe(57);
    expect(new Set(Object.keys(manifest.storage.tables))).toEqual(union);
    expect(new Set(GATEWAY_DURABLE_TABLES.map((t) => t.table))).toEqual(union);

    // Every statement passes strict portable-SQL checks (no AUTOINCREMENT, no PRAGMA/ATTACH, no SQLite-only JSON/rowid).
    const createdTables = new Map<string, string>();
    for (const sql of GATEWAY_EXTENDED_DURABLE_SCHEMA_STATEMENTS) {
      assertPortablePluginSql(sql);
      expect(sql).not.toMatch(/\bAUTOINCREMENT\b/i);
      const m = /CREATE TABLE IF NOT EXISTS\s+([a-z0-9_]+)\s*\(/i.exec(sql);
      if (m) {
        createdTables.set(m[1]!, sql);
      }
    }
    expect(new Set(createdTables.keys())).toEqual(extSet);

    // Every 14d extended table declares its manifest timestampColumn in its CREATE TABLE DDL.
    for (const table of GATEWAY_EXTENDED_DURABLE_TABLE_NAMES) {
      const decl = manifest.storage.tables[table]!;
      if (decl.retention === "14d") {
        expect(decl.timestampColumn).toBeTruthy();
        const ddl = createdTables.get(table)!;
        expect(ddl).toContain(decl.timestampColumn!);
      }
    }
  });

  it("applies all 29 extended tables via plugin.db.batch and round-trips human auth, peer dedup/revocation, IM/transport lanes, and portable hook verdicts", async () => {
    const mock = await startSqlitePluginDbMock();
    closers.push(mock.close);

    const client = new GatewayPluginDbClient({
      pluginToken: "nx_plg_gateway_slice2b_ext",
      nexusHome: mock.nexusHome,
    });

    await applyGatewayDurableSchema(client);
    await applyGatewayExtendedDurableSchema(client);

    // Verify all 43/43 manifest-declared tables physically exist in SQLite and every 14d
    // table exposes its exact declared timestampColumn in PRAGMA table_info.
    const manifestPath = path.resolve(__dirname, "../../../nexus-plugin.json.template");
    const manifest = JSON.parse(readFileSync(manifestPath, "utf8")) as {
      storage: { tables: Record<string, { retention: string; timestampColumn?: string }> };
    };
    const physicalTables = mock.db
      .prepare("SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'gateway_%'")
      .all() as Array<{ name: string }>;
    expect(new Set(physicalTables.map((r) => r.name))).toEqual(
      new Set<string>(Object.keys(manifest.storage.tables)),
    );
    expect(physicalTables).toHaveLength(57);

    for (const [table, decl] of Object.entries(manifest.storage.tables)) {
      if (decl.retention === "14d") {
        const cols = mock.db.prepare(`PRAGMA table_info("${table}")`).all() as Array<{ name: string }>;
        expect(
          cols.some((c) => c.name === decl.timestampColumn),
          `table ${table} missing manifest timestampColumn ${decl.timestampColumn}`,
        ).toBe(true);
      }
    }

    // Verify every index across both schemas matches plugin_db.rs own_index rule (idx_gateway_*).
    for (const sql of [
      ...GATEWAY_DURABLE_SCHEMA_STATEMENTS,
      ...GATEWAY_EXTENDED_DURABLE_SCHEMA_STATEMENTS,
    ]) {
      assertPortablePluginSql(sql);
      expect(sql).not.toMatch(/\bAUTOINCREMENT\b/i);
      const idxMatch = /CREATE (?:UNIQUE )?INDEX IF NOT EXISTS\s+([a-z0-9_]+)/i.exec(sql);
      if (idxMatch) {
        expect(idxMatch[1]).toMatch(/^idx_gateway_[a-z0-9_]+$/);
      }
    }

    // Verify v13 uniqueness constraints on human_user_id, peer_links.link_id,
    // non-null peer_links.remote_node_id, and hook_pipeline_evaluations(message_id, event).
    const idxNames = new Set(
      (
        mock.db
          .prepare("SELECT name FROM sqlite_master WHERE type = 'index' AND name LIKE 'idx_gateway_%'")
          .all() as Array<{ name: string }>
      ).map((r) => r.name),
    );
    expect(idxNames.has("idx_gateway_human_user_id")).toBe(true);
    expect(idxNames.has("idx_gateway_peer_links_link_id")).toBe(true);
    expect(idxNames.has("idx_gateway_peer_links_remote_node_id")).toBe(true);
    expect(idxNames.has("idx_gateway_hook_pipeline_message_event")).toBe(true);

    // 1. Human Auth & REST Bearer Token family revocation.
    const humanRepo = new GatewayHumanAuthRepo(client);
    await humanRepo.upsertHumanUser({
      name_key: "owner",
      name: "Owner",
      password_hash: "scrypt$hash",
      client_key: "ck_human_1",
      project: "default",
      daemon_session_id: "s_human_1",
      human_user_id: "hu_1",
      created_at: 1000,
      updated_at: 1000,
    });
    expect((await humanRepo.findHumanUserByNameKey("owner"))?.human_user_id).toBe("hu_1");

    // Duplicate human_user_id MUST be rejected by idx_gateway_human_user_id; NULLs allowed.
    await expect(
      humanRepo.upsertHumanUser({
        name_key: "owner_dup",
        name: "Owner Dup",
        password_hash: "scrypt$hash2",
        client_key: "ck_human_2",
        project: "default",
        daemon_session_id: null,
        human_user_id: "hu_1",
        created_at: 1001,
        updated_at: 1001,
      }),
    ).rejects.toThrow();

    await humanRepo.upsertHumanSession({
      cookie_token: "tok_cookie_1",
      name: "Owner",
      client_key: "ck_human_1",
      project: "default",
      daemon_session_id: "s_human_1",
      human_user_id: "hu_1",
      principal_id: "pr_owner",
      session_locality: "remote",
      created_at: 1005,
    });
    expect((await humanRepo.findHumanSession("tok_cookie_1"))?.principal_id).toBe("pr_owner");
    await humanRepo.deleteHumanSession("tok_cookie_1");
    expect(await humanRepo.findHumanSession("tok_cookie_1")).toBeNull();

    await humanRepo.issueBearerToken({
      token_id: "bt_1",
      family_id: "fam_1",
      actor_name: "Owner",
      actor_project: "default",
      actor_kind: "human",
      actor_tier: "operator",
      scopes_json: '["read","write"]',
      access_hash: "ah_1",
      refresh_hash: "rh_1",
      expires_at: 2000,
      refresh_expires_at: 3000,
      revoked_at: null,
      last_used_at: null,
      created_at: 1000,
      actor_session_id: "s_human_1",
      actor_agent_id: null,
      actor_runtime_id: null,
      actor_client_key: "ck_human_1",
    });
    await humanRepo.revokeBearerFamily("fam_1", 1500);
    expect((await humanRepo.findBearerByAccessHash("ah_1"))?.revoked_at).toBe(1500);

    // 2. Peer Relay: link, grant revocation, DM/thread delivery idempotency across reconnects, outbox settlement.
    const peerRepo = new GatewayPeerRelayRepo(client);
    await peerRepo.upsertPeerLink({
      node_name: "node-b",
      link_id: "lnk_1",
      wire_node_name: "node-b",
      url: "https://node-b.example",
      direction: "outbound",
      mode: "talk",
      approval_state: "approved",
      owner_name: "Owner",
      fingerprint: "fp_b",
      generation: 1,
      protocol_version: 1,
      visibility_json: '{"mode":"all","agentIds":[]}',
      token_hash: "th_b",
      token_secret: null,
      status: "connected",
      roster_synced: 1,
      roster_revision: 3,
      last_connected_at: 1000,
      last_disconnected_at: null,
      last_error: null,
      remote_node_id: "rn_b",
      remote_nexus_version: "8.3.69",
      created_at: 1000,
      updated_at: 1000,
    });
    expect((await peerRepo.getPeerLink("node-b"))?.link_id).toBe("lnk_1");

    // Duplicate peer_links.link_id and duplicate non-null remote_node_id MUST be rejected;
    // multiple NULL remote_node_id values MUST be permitted.
    await expect(
      peerRepo.upsertPeerLink({
        node_name: "node-c",
        link_id: "lnk_1",
        wire_node_name: "node-c",
        url: null,
        direction: "outbound",
        mode: "talk",
        approval_state: "approved",
        owner_name: null,
        fingerprint: null,
        generation: 1,
        protocol_version: 1,
        visibility_json: null,
        token_hash: "th_c",
        token_secret: null,
        status: "disconnected",
        roster_synced: 0,
        roster_revision: 0,
        last_connected_at: null,
        last_disconnected_at: null,
        last_error: null,
        remote_node_id: null,
        remote_nexus_version: null,
        created_at: 1001,
        updated_at: 1001,
      }),
    ).rejects.toThrow();
    await expect(
      peerRepo.upsertPeerLink({
        node_name: "node-d",
        link_id: "lnk_d",
        wire_node_name: "node-d",
        url: null,
        direction: "outbound",
        mode: "talk",
        approval_state: "approved",
        owner_name: null,
        fingerprint: null,
        generation: 1,
        protocol_version: 1,
        visibility_json: null,
        token_hash: "th_d",
        token_secret: null,
        status: "disconnected",
        roster_synced: 0,
        roster_revision: 0,
        last_connected_at: null,
        last_disconnected_at: null,
        last_error: null,
        remote_node_id: "rn_b",
        remote_nexus_version: null,
        created_at: 1002,
        updated_at: 1002,
      }),
    ).rejects.toThrow();
    await peerRepo.upsertPeerLink({
      node_name: "node-null-1",
      link_id: "lnk_null_1",
      wire_node_name: null,
      url: null,
      direction: "inbound",
      mode: "talk",
      approval_state: "approved",
      owner_name: null,
      fingerprint: null,
      generation: 1,
      protocol_version: 1,
      visibility_json: null,
      token_hash: "th_n1",
      token_secret: null,
      status: "disconnected",
      roster_synced: 0,
      roster_revision: 0,
      last_connected_at: null,
      last_disconnected_at: null,
      last_error: null,
      remote_node_id: null,
      remote_nexus_version: null,
      created_at: 1003,
      updated_at: 1003,
    });
    await peerRepo.upsertPeerLink({
      node_name: "node-null-2",
      link_id: "lnk_null_2",
      wire_node_name: null,
      url: null,
      direction: "inbound",
      mode: "talk",
      approval_state: "approved",
      owner_name: null,
      fingerprint: null,
      generation: 1,
      protocol_version: 1,
      visibility_json: null,
      token_hash: "th_n2",
      token_secret: null,
      status: "disconnected",
      roster_synced: 0,
      roster_revision: 0,
      last_connected_at: null,
      last_disconnected_at: null,
      last_error: null,
      remote_node_id: null,
      remote_nexus_version: null,
      created_at: 1004,
      updated_at: 1004,
    });

    await peerRepo.upsertPeerGrant({
      node_name: "node-b",
      subject_kind: "thread",
      subject_id: "th_shared",
      thread_id: "th_shared",
      capabilities_json: '["post","read"]',
      created_at: 1000,
      revoked_at: null,
    });
    expect(await peerRepo.findActivePeerGrant("node-b", "thread", "th_shared")).not.toBeNull();
    await peerRepo.revokePeerGrant("node-b", "thread", "th_shared", 1200);
    expect(await peerRepo.findActivePeerGrant("node-b", "thread", "th_shared")).toBeNull();

    const dm1 = await peerRepo.recordDmDeliveryOnce({
      origin_node: "node-b",
      delivery_id: "dlv_1",
      caller_key: "ck_peer",
      peer_node: "node-b",
      target_name: "kernel",
      target_agent_id: "ag_kernel",
      remote_message_id: "m_remote_1",
      local_message_id: "m_local_1",
      peer_link_id: "lnk_1",
      peer_node_id: "rn_b",
      peer_link_generation: 1,
      sender_agent_id: "ag_remote",
      sender_name: "remote-a",
      sender_kind: "agent",
      sender_locality: "remote",
      sender_access: "peer",
      created_at: 1100,
    });
    const dm1Retry = await peerRepo.recordDmDeliveryOnce({
      origin_node: "node-b",
      delivery_id: "dlv_1",
      caller_key: "ck_peer",
      peer_node: "node-b",
      target_name: "kernel",
      target_agent_id: "ag_kernel",
      remote_message_id: "m_remote_1",
      local_message_id: "m_local_2_should_not_overwrite",
      peer_link_id: "lnk_1",
      peer_node_id: "rn_b",
      peer_link_generation: 1,
      sender_agent_id: "ag_remote",
      sender_name: "remote-a",
      sender_kind: "agent",
      sender_locality: "remote",
      sender_access: "peer",
      created_at: 1101,
    });
    expect(dm1.inserted).toBe(true);
    expect(dm1Retry.inserted).toBe(false);

    const th1 = await peerRepo.recordThreadDeliveryOnce({
      peer_node: "node-b",
      message_id: "m_th_1",
      thread_name: "ops",
      origin_thread_id: "th_local",
      remote_thread_id: "th_remote",
      remote_message_id: "m_th_remote_1",
      created_at: 1100,
    });
    const th1Dup = await peerRepo.recordThreadDeliveryOnce({
      peer_node: "node-b",
      message_id: "m_th_1",
      thread_name: "ops",
      origin_thread_id: "th_local",
      remote_thread_id: "th_remote",
      remote_message_id: "m_th_remote_1",
      created_at: 1105,
    });
    expect(th1.inserted).toBe(true);
    expect(th1Dup.inserted).toBe(false);

    await peerRepo.enqueuePeerDmOutbox({
      delivery_id: "out_1",
      origin_node: "node-a",
      peer_node: "node-b",
      peer_link_id: "lnk_1",
      peer_node_id: "rn_b",
      peer_link_generation: 1,
      local_message_id: "m_out_1",
      target_name: "remote-a",
      target_agent_id: "ag_remote",
      payload_json: '{"body":"hi"}',
      status: "queued",
      attempts: 0,
      last_error: null,
      created_at: 1100,
      updated_at: 1100,
      delivered_at: null,
    });
    await peerRepo.markPeerDmOutboxDelivered("out_1", 1250);
    const outboxRow = await client.queryObjects<{ status: string; delivered_at: number }>(
      "SELECT status, delivered_at FROM gateway_peer_dm_outbox WHERE delivery_id = ?",
      ["out_1"],
    );
    expect(outboxRow.rows[0]).toEqual({ status: "delivered", delivered_at: 1250 });

    // 3. IM Bridge & Transport Lanes: binding upsert, ingress dedup, outbox settlement.
    const imRepo = new GatewayImTransportRepo(client);
    await imRepo.upsertLaneBinding({
      provider: "telegram",
      external_chat_id: "chat_42",
      lane_kind: "thread",
      lane_name: "ops",
      created_at: 1000,
      account_id: "acct_tg_1",
    });
    expect((await imRepo.findLaneBinding("telegram", "chat_42", "acct_tg_1"))?.lane_name).toBe("ops");
    expect((await imRepo.recordIngressOnce("telegram", "upd_99", 1010)).inserted).toBe(true);
    expect((await imRepo.recordIngressOnce("telegram", "upd_99", 1011)).inserted).toBe(false);

    await imRepo.enqueueTransportOutbox({
      obligation_id: "obl_1",
      message_id: "m_im_1",
      provider: "telegram",
      external_chat_id: "chat_42",
      lane_kind: "thread",
      lane_name: "ops",
      text: "hello",
      state: "pending",
      external_message_id: null,
      created_at: 1020,
      settled_at: null,
      attempted_at: null,
      account_id: "acct_tg_1",
      thread_ref: null,
      attachments_json: null,
    });
    await imRepo.settleTransportOutbox("obl_1", "sent", "tg_msg_7", 1030);
    const settledIm = await client.queryObjects<{ state: string; external_message_id: string }>(
      "SELECT state, external_message_id FROM gateway_transport_outbox WHERE obligation_id = ?",
      ["obl_1"],
    );
    expect(settledIm.rows[0]).toEqual({ state: "sent", external_message_id: "tg_msg_7" });

    // 4. Hook Verdicts (explicit caller-allocated BIGINT IDs; zero MAX(id)+1 auto-allocation),
    // unique hook_pipeline_evaluations(message_id, event), and strict hooks/store.ts receipt state machine.
    await client.execute(
      `INSERT INTO gateway_hook_pipeline_evaluations (
         evaluation_id, message_id, event, registry_generation, original_message_json, state, started_at
       ) VALUES (?, ?, ?, ?, ?, ?, ?)`,
      ["ev_1", "m_pipe_1", "on_send", "gen_1", "{}", "running", 2000],
    );
    await expect(
      client.execute(
        `INSERT INTO gateway_hook_pipeline_evaluations (
           evaluation_id, message_id, event, registry_generation, original_message_json, state, started_at
         ) VALUES (?, ?, ?, ?, ?, ?, ?)`,
        ["ev_2", "m_pipe_1", "on_send", "gen_1", "{}", "running", 2001],
      ),
    ).rejects.toThrow();

    const hookRepo = new GatewayHookVerdictsRepo(client);
    await expect(
      hookRepo.appendVerdict({
        id: 0,
        lane_key: "thread:ops",
        seq: 1,
        invocation_id: "inv_bad",
        hook_id: "hook_guard",
        verdict: "allow",
        reason: null,
        timed_out: 0,
        duration_ms: 1,
        raw_sha256: "abc",
        modified_sha256: null,
        diff_summary_json: null,
        created_ms: 2000,
      }),
    ).rejects.toThrow(/positive safe integer/);

    const firstVerdictSeq = await hookRepo.appendVerdict({
      id: 1001,
      lane_key: "thread:ops",
      seq: 1,
      invocation_id: "inv_1",
      hook_id: "hook_guard",
      verdict: "allow",
      reason: null,
      timed_out: 0,
      duration_ms: 4,
      raw_sha256: "abc",
      modified_sha256: null,
      diff_summary_json: null,
      created_ms: 2000,
    });
    const secondVerdictSeq = await hookRepo.appendVerdict({
      id: 1002,
      lane_key: "thread:ops",
      seq: 2,
      invocation_id: "inv_2",
      hook_id: "hook_guard",
      verdict: "deny",
      reason: "policy",
      timed_out: 0,
      duration_ms: 7,
      raw_sha256: "def",
      modified_sha256: null,
      diff_summary_json: null,
      created_ms: 2001,
    });
    expect(firstVerdictSeq).toBe(1001);
    expect(secondVerdictSeq).toBe(1002);
    const verdicts = await hookRepo.listVerdictsForLane("thread:ops");
    expect(verdicts.map((v) => v.verdict)).toEqual(["allow", "deny"]);

    // Receipt completion state machine: claimed -> running -> merge_pending -> reserveReceiptMergeAttempt -> completed on ACK.
    await hookRepo.claimReceiptCompletion({
      message_id: "m_hook_1",
      invocation_id: "inv_1",
      state: "claimed",
      claimed_at: 2000,
      completed_at: null,
      metadata_patch_json: null,
      executed_by_json: null,
      merge_acked_at: null,
      last_error: null,
      attempts: 0,
      merge_attempts: 0,
    });
    await hookRepo.startReceiptAttempt("m_hook_1");
    expect((await hookRepo.getReceiptCompletion("m_hook_1"))?.state).toBe("running");
    expect((await hookRepo.getReceiptCompletion("m_hook_1"))?.attempts).toBe(1);

    // Cannot ACK before completeReceipt transitions to merge_pending.
    const prematureAck = await hookRepo.acknowledgeReceiptMerge("m_hook_1", 2005);
    expect(prematureAck.totalChanges).toBe(0);
    expect((await hookRepo.getReceiptCompletion("m_hook_1"))?.state).toBe("running");

    // completeReceipt moves strictly to merge_pending (never completed before daemon ACK).
    await hookRepo.completeReceipt("m_hook_1", 2010, '{"ok":true}', '["hook_guard"]');
    const pendingMerge = await hookRepo.getReceiptCompletion("m_hook_1");
    expect(pendingMerge?.state).toBe("merge_pending");
    expect(pendingMerge?.completed_at).toBe(2010);
    expect(pendingMerge?.merge_acked_at).toBeNull();
    expect(pendingMerge?.merge_attempts).toBe(0);

    // Reserve merge attempts up to maxMergeAttempts = 2; leave merge_acked_at null.
    const r1 = await hookRepo.reserveReceiptMergeAttempt("m_hook_1", 2);
    expect(r1).toEqual({ admitted: true, mergeAttempts: 1, state: "merge_pending" });
    await hookRepo.failReceiptMerge("m_hook_1", "transient_ipc_err");
    const r2 = await hookRepo.reserveReceiptMergeAttempt("m_hook_1", 2);
    expect(r2).toEqual({ admitted: true, mergeAttempts: 2, state: "merge_pending" });
    const r3 = await hookRepo.reserveReceiptMergeAttempt("m_hook_1", 2);
    expect(r3).toEqual({ admitted: false, mergeAttempts: 2, state: "merge_pending" });
    expect((await hookRepo.getReceiptCompletion("m_hook_1"))?.merge_acked_at).toBeNull();

    // Daemon ACK finally transitions merge_pending -> completed with merge_acked_at set.
    const acked = await hookRepo.acknowledgeReceiptMerge("m_hook_1", 2050, 2);
    expect(acked.totalChanges).toBe(1);
    const completed = await hookRepo.getReceiptCompletion("m_hook_1");
    expect(completed?.state).toBe("completed");
    expect(completed?.merge_acked_at).toBe(2050);
    expect(completed?.merge_attempts).toBe(2);
    expect(completed?.last_error).toBeNull();

    // Regression 1: Late failure / late abandon after ACK MUST NOT reopen completed state or rewind merge_attempts!
    const lateFail = await hookRepo.failReceiptMerge("m_hook_1", "late", 1);
    expect(lateFail.totalChanges).toBe(0);
    const lateAbandon = await hookRepo.abandonReceiptMerge("m_hook_1", "late_abandon", 1);
    expect(lateAbandon.totalChanges).toBe(0);
    const afterLate = await hookRepo.getReceiptCompletion("m_hook_1");
    expect(afterLate?.state).toBe("completed");
    expect(afterLate?.merge_acked_at).toBe(2050);
    expect(afterLate?.merge_attempts).toBe(2);
    expect(afterLate?.last_error).toBeNull();
    // Must NEVER admit a 3rd send under cap 2 after late failure!
    expect(await hookRepo.reserveReceiptMergeAttempt("m_hook_1", 2)).toEqual({
      admitted: false,
      mergeAttempts: 2,
      state: "completed",
    });

    // Regression 2: Concurrent Promise.all reservations under cap 2 yield distinct attempts [1, 2]
    // and reject any 3rd racer; stale attempt-1 failure & ACK never rewind merge_attempts.
    await hookRepo.claimReceiptCompletion({
      message_id: "m_hook_race",
      invocation_id: "inv_race",
      state: "claimed",
      claimed_at: 3000,
      completed_at: null,
      metadata_patch_json: null,
      executed_by_json: null,
      merge_acked_at: null,
      last_error: null,
      attempts: 0,
      merge_attempts: 0,
    });
    await hookRepo.startReceiptAttempt("m_hook_race");
    await hookRepo.completeReceipt("m_hook_race", 3010, '{"ok":true}', '["hook_guard"]');

    const concurrent = await Promise.all([
      hookRepo.reserveReceiptMergeAttempt("m_hook_race", 2),
      hookRepo.reserveReceiptMergeAttempt("m_hook_race", 2),
      hookRepo.reserveReceiptMergeAttempt("m_hook_race", 2),
    ]);
    const admitted = concurrent.filter((r) => r.admitted).map((r) => r.mergeAttempts).sort((a, b) => a - b);
    const rejected = concurrent.filter((r) => !r.admitted);
    expect(admitted).toEqual([1, 2]);
    expect(rejected).toHaveLength(1);
    expect(rejected[0]).toEqual({ admitted: false, mergeAttempts: 2, state: "merge_pending" });

    // Stale attempt-1 failure while attempt-2 is reserved MUST NOT clobber error or rewind merge_attempts!
    const staleFail = await hookRepo.failReceiptMerge("m_hook_race", "stale_attempt_1", 1);
    expect(staleFail.totalChanges).toBe(0);
    expect((await hookRepo.getReceiptCompletion("m_hook_race"))?.merge_attempts).toBe(2);
    expect((await hookRepo.getReceiptCompletion("m_hook_race"))?.last_error).toBeNull();

    // Earlier attempt-1 ACK arriving when merge_attempts is 2 succeeds without rewinding count.
    const ackStaleAttempt = await hookRepo.acknowledgeReceiptMerge("m_hook_race", 3050, 1);
    expect(ackStaleAttempt.totalChanges).toBe(1);
    const raceDone = await hookRepo.getReceiptCompletion("m_hook_race");
    expect(raceDone?.state).toBe("completed");
    expect(raceDone?.merge_acked_at).toBe(3050);
    expect(raceDone?.merge_attempts).toBe(2);
  });
});
