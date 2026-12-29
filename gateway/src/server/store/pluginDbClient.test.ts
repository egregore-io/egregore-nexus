// @vitest-environment node
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { afterEach, describe, expect, it } from "vitest";

import {
  assertGatewayDurableTable,
  assertGatewaySharedView,
  GATEWAY_CONSUMED_SHARED_VIEWS,
  GATEWAY_DURABLE_TABLES,
  GATEWAY_TABLE_PREFIX,
  LEGACY_TO_GATEWAY_TABLE,
} from "./gatewayDurableTables";
import {
  assertPortablePluginSql,
  GatewayPluginDbClient,
  GatewayPluginDbError,
  hasGatewayPluginDbToken,
} from "./pluginDbClient";

interface RecordedRpc {
  requestId: string;
  token: string;
  caller: Record<string, unknown>;
  call: { mode: string; method: string; params: Record<string, unknown> };
}

async function startMockPluginDbDaemon(
  handler: (req: RecordedRpc) => { result?: unknown; error?: { code: number; message: string; data?: unknown } },
): Promise<{ nexusHome: string; received: RecordedRpc[]; close: () => Promise<void> }> {
  const dir = mkdtempSync(path.join(os.tmpdir(), "gw-pdb-"));
  const sockPath = path.join(dir, "daemon-ipc.sock");
  const received: RecordedRpc[] = [];

  const server = net.createServer((socket) => {
    let buffer = Buffer.alloc(0);
    socket.on("data", (chunk) => {
      buffer = Buffer.concat([buffer, chunk]);
      while (buffer.length >= 4) {
        const len = buffer.readUInt32BE(0);
        if (buffer.length < 4 + len) break;
        const body = buffer.subarray(4, 4 + len).toString("utf8");
        buffer = buffer.subarray(4 + len);
        const req = JSON.parse(body) as RecordedRpc;
        received.push(req);
        const reply = handler(req);
        const resp = JSON.stringify({
          version: 1,
          requestId: req.requestId,
          ...(reply.error ? { error: reply.error } : { result: reply.result }),
        });
        const respBuf = Buffer.from(resp, "utf8");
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
      token: "ipc_tok_test_001",
      daemonBootId: "boot_t1868_1",
      createdAt: Date.now(),
    }),
  );

  return {
    nexusHome: dir,
    received,
    close: async () => {
      await new Promise<void>((resolve) => server.close(() => resolve()));
      rmSync(dir, { recursive: true, force: true });
    },
  };
}

describe("Gateway v2 manifest & durable table catalog", () => {
  it("matches gateway/nexus-plugin.json.template against the 43 durable tables and declared views", () => {
    const manifestPath = path.resolve(__dirname, "../../../nexus-plugin.json.template");
    const manifest = JSON.parse(readFileSync(manifestPath, "utf8")) as {
      schemaVersion: number;
      id: string;
      tier: string;
      cliSubcommand: string | null;
      stateDir?: string;
      storage: {
        prefix: string;
        volatile: boolean;
        tables: Record<string, { retention: string; timestampColumn?: string }>;
        ownedFiles: Array<{ file: string; format: string; mode: string; retention?: string }>;
        consumes: Array<{ plugin: string; name: string; access: string; optional: boolean }>;
      };
    };

    expect(manifest.schemaVersion).toBe(2);
    expect(manifest.id).toBe("gateway");
    expect(manifest.tier).toBe("privileged");
    expect(manifest.cliSubcommand).toBeNull();
    expect(manifest.stateDir).toBe("gateway-plugin");
    expect(manifest.storage.prefix).toBe(GATEWAY_TABLE_PREFIX);
    expect(manifest.storage.volatile).toBe(false);

    // Exact 58 durable tables (including gateway_peer_removed_links).
    const manifestTables = Object.keys(manifest.storage.tables);
    expect(manifestTables).toHaveLength(58);
    expect(GATEWAY_DURABLE_TABLES).toHaveLength(58);
    expect(LEGACY_TO_GATEWAY_TABLE.size).toBe(58);

    for (const spec of GATEWAY_DURABLE_TABLES) {
      expect(spec.table.startsWith("gateway_")).toBe(true);
      const decl = manifest.storage.tables[spec.table];
      expect(decl, `manifest missing ${spec.table}`).toBeDefined();
      expect(decl!.retention).toBe(spec.retention);
      if (spec.retention === "14d") {
        expect(decl!.timestampColumn).toBe(spec.timestampColumn);
        expect(decl!.timestampColumn?.length).toBeGreaterThan(0);
      } else {
        expect(decl!.timestampColumn).toBeUndefined();
      }
    }

    // stream.db declared as the single Gateway-owned 24h WAL live-view cache.
    expect(manifest.storage.ownedFiles).toHaveLength(1);
    expect(manifest.storage.ownedFiles[0]!.file).toBe("stream.db");
    expect(manifest.storage.ownedFiles[0]!.format).toBe("sqlite_wal");
    expect(manifest.storage.ownedFiles[0]!.mode).toBe("single_writer");
    expect(manifest.storage.ownedFiles[0]!.retention).toBe("24h");

    // All declared read-only shared views match GATEWAY_CONSUMED_SHARED_VIEWS.
    const consumedNames = manifest.storage.consumes.map((c) => c.name);
    expect(consumedNames).toEqual([...GATEWAY_CONSUMED_SHARED_VIEWS]);
    for (const c of manifest.storage.consumes) {
      expect(c.access).toBe("read");
    }
  });

  it("validates durable table names and shared view names fail-closed", () => {
    expect(assertGatewayDurableTable("gateway_owner_devices")).toBe("gateway_owner_devices");
    expect(() => assertGatewayDurableTable("owner_devices")).toThrow();
    expect(() => assertGatewayDurableTable("gateway_undeclared_foo")).toThrow();
    expect(() => assertGatewayDurableTable("core_sessions")).toThrow();

    expect(assertGatewaySharedView("core_shared_runtime_status_v1")).toBe("core_shared_runtime_status_v1");
    expect(() => assertGatewaySharedView("sessions")).toThrow();
    expect(() => assertGatewaySharedView("accounts_credentials")).toThrow();
  });
});

describe("GatewayPluginDbClient over daemon-ipc-endpoint.json", () => {
  const closers: Array<() => Promise<void>> = [];

  afterEach(async () => {
    while (closers.length > 0) {
      const fn = closers.pop()!;
      await fn();
    }
  });

  it("rejects non-portable SQL and missing/invalid nx_plg_* credentials locally", () => {
    expect(hasGatewayPluginDbToken({ NEXUS_PLUGIN_DB_TOKEN: "nx_plg_abc123" })).toBe(true);
    expect(hasGatewayPluginDbToken({ NEXUS_PLUGIN_DB_TOKEN: "bad_token" })).toBe(false);
    expect(hasGatewayPluginDbToken({})).toBe(false);

    expect(() => new GatewayPluginDbClient({ pluginToken: "not_a_plugin_token" })).toThrow(
      GatewayPluginDbError,
    );

    expect(assertPortablePluginSql("SELECT id FROM gateway_owner_devices WHERE name = 'PRAGMA;ATTACH'")).toContain(
      "SELECT id",
    );
    expect(() => assertPortablePluginSql("PRAGMA journal_mode = WAL")).toThrow(GatewayPluginDbError);
    expect(() => assertPortablePluginSql("ATTACH DATABASE 'stream.db' AS s")).toThrow(GatewayPluginDbError);
    expect(() => assertPortablePluginSql("SELECT 1; DROP TABLE gateway_owner_devices")).toThrow(
      GatewayPluginDbError,
    );
    expect(() => assertPortablePluginSql("BEGIN IMMEDIATE")).toThrow(GatewayPluginDbError);
  });

  it("round-trips query, queryObjects, execute, batch (normal + migration), listTables, and readSharedView", async () => {
    const mock = await startMockPluginDbDaemon((req) => {
      switch (req.call.method) {
        case "plugin.db.query":
          return {
            result: {
              columns: ["runtime_id", "session_id", "status"],
              rows: [["rt_1", "s_1", "online"]],
              truncated: false,
            },
          };
        case "plugin.db.execute":
          return {
            result: { totalChanges: 1, statementChanges: [1], elapsedMs: 2 },
          };
        case "plugin.db.batch":
          return {
            result: { totalChanges: 2, statementChanges: [1, 1], elapsedMs: 4 },
          };
        case "plugin.db.tables":
          return {
            result: {
              tables: [
                { name: "gateway_owner_devices", kind: "table", access: "read_write" },
                { name: "core_shared_runtime_status_v1", kind: "view", access: "read" },
              ],
            },
          };
        default:
          return { error: { code: -32601, message: "method not found" } };
      }
    });
    closers.push(mock.close);

    const client = new GatewayPluginDbClient({
      pluginToken: "nx_plg_gateway_boot_secret",
      nexusHome: mock.nexusHome,
    });

    const viewRes = await client.readSharedView<{
      runtime_id: string;
      session_id: string;
      status: string;
    }>("core_shared_runtime_status_v1", { limit: 25 });
    expect(viewRes.truncated).toBe(false);
    expect(viewRes.rows).toEqual([{ runtime_id: "rt_1", session_id: "s_1", status: "online" }]);

    const execRes = await client.execute(
      "INSERT INTO gateway_owner_devices (device_id, label) VALUES (?, ?)",
      ["dev_1", "Pixel"],
    );
    expect(execRes.totalChanges).toBe(1);

    const batchRes = await client.batch(
      [
        { sql: "CREATE TABLE IF NOT EXISTS gateway_schema_migrations (id TEXT PRIMARY KEY)" },
        { sql: "INSERT OR IGNORE INTO gateway_schema_migrations (id) VALUES (?)", params: ["001_init"] },
      ],
      "migration",
    );
    expect(batchRes.totalChanges).toBe(2);
    expect(mock.received[2]!.call.params.mode).toBe("migration");
    expect(mock.received[2]!.call.params.pluginToken).toBe("nx_plg_gateway_boot_secret");

    const tables = await client.listTables();
    expect(tables).toHaveLength(2);
    expect(tables[0]!.name).toBe("gateway_owner_devices");
  });

  it("maps authorizer_denied and rate_limited daemon responses without leaking credentials", async () => {
    const mock = await startMockPluginDbDaemon((req) => {
      if (String(req.call.params.sql ?? "").includes("accounts_credentials")) {
        return {
          error: {
            code: -32003,
            message: "SQLite authorizer denied read on accounts_credentials",
            data: {
              kind: "authorizer_denied",
              denials: [{ action: "READ", target: "accounts_credentials", reason: "foreign table" }],
            },
          },
        };
      }
      return {
        error: {
          code: -32029,
          message: "plugin write rate limit exceeded",
          data: { kind: "rate_limited" },
        },
      };
    });
    closers.push(mock.close);

    const secretToken = "nx_plg_never_leak_this_token";
    const client = new GatewayPluginDbClient({
      pluginToken: secretToken,
      nexusHome: mock.nexusHome,
    });

    await expect(client.query("SELECT * FROM accounts_credentials")).rejects.toMatchObject({
      name: "GatewayPluginDbError",
      kind: "authorizer_denied",
      rpcCode: -32003,
      denials: [{ action: "READ", target: "accounts_credentials", reason: "foreign table" }],
    });

    try {
      await client.execute("INSERT INTO gateway_notifications (notification_id) VALUES (?)", ["n_1"]);
      expect.unreachable("expected rate_limited error");
    } catch (err) {
      expect(err).toBeInstanceOf(GatewayPluginDbError);
      expect((err as GatewayPluginDbError).kind).toBe("rate_limited");
      expect((err as Error).message).not.toContain(secretToken);
    }
  });

  it("round-trips Uint8Array BLOBs via exact nexus-store {$blobBase64} URL_SAFE_NO_PAD contract across execute, batch, query, and queryObjects", async () => {
    const db = new DatabaseSync(":memory:");
    closers.push(async () => db.close());

    const decodeWireParam = (p: unknown): string | number | bigint | null | Uint8Array => {
      if (p === null || typeof p === "string" || typeof p === "number" || typeof p === "bigint") {
        return p;
      }
      if (typeof p === "boolean") return p ? 1 : 0;
      if (typeof p === "object" && !Array.isArray(p)) {
        const obj = p as Record<string, unknown>;
        const keys = Object.keys(obj);
        if (keys.length === 1 && keys[0] === "$blobBase64" && typeof obj.$blobBase64 === "string") {
          // Verify URL_SAFE_NO_PAD encoding (no '+', '/', or '=' padding).
          expect(obj.$blobBase64).not.toMatch(/[+/=]/);
          return new Uint8Array(Buffer.from(obj.$blobBase64, "base64url"));
        }
      }
      throw new Error(`unsupported SQL param wire object: ${JSON.stringify(p)}`);
    };

    const encodeWireCell = (v: unknown): unknown => {
      if (ArrayBuffer.isView(v)) {
        return {
          $blobBase64: Buffer.from(v.buffer, v.byteOffset, v.byteLength).toString("base64url"),
        };
      }
      return v;
    };

    const mock = await startMockPluginDbDaemon((req) => {
      try {
        if (req.call.method === "plugin.db.batch") {
          const stmts = req.call.params.statements as Array<{ sql: string; params?: unknown[] }>;
          const changes: number[] = [];
          db.exec("BEGIN IMMEDIATE");
          try {
            for (const s of stmts) {
              const args = (s.params ?? []).map(decodeWireParam);
              const res = db.prepare(s.sql).run(...args);
              changes.push(Number(res.changes ?? 0));
            }
            db.exec("COMMIT");
          } catch (err) {
            db.exec("ROLLBACK");
            throw err;
          }
          return {
            result: {
              totalChanges: changes.reduce((a, b) => a + b, 0),
              statementChanges: changes,
              elapsedMs: 1,
            },
          };
        }
        if (req.call.method === "plugin.db.execute") {
          const sql = String(req.call.params.sql);
          const args = ((req.call.params.params as unknown[]) ?? []).map(decodeWireParam);
          const res = db.prepare(sql).run(...args);
          const n = Number(res.changes ?? 0);
          return { result: { totalChanges: n, statementChanges: [n], elapsedMs: 1 } };
        }
        if (req.call.method === "plugin.db.query") {
          const sql = String(req.call.params.sql);
          const args = ((req.call.params.params as unknown[]) ?? []).map(decodeWireParam);
          const stmt = db.prepare(sql);
          const rows = stmt.all(...args) as Array<Record<string, unknown>>;
          const columns = rows.length > 0 ? Object.keys(rows[0]!) : [];
          return {
            result: {
              columns,
              rows: rows.map((r) => columns.map((c) => encodeWireCell(r[c]))),
              truncated: false,
            },
          };
        }
        return { error: { code: -32601, message: "method not found" } };
      } catch (err) {
        return { error: { code: -32602, message: err instanceof Error ? err.message : String(err) } };
      }
    });
    closers.push(mock.close);

    const client = new GatewayPluginDbClient({
      pluginToken: "nx_plg_gateway_blob_test",
      nexusHome: mock.nexusHome,
    });

    // Bytes chosen specifically to exercise URL-safe '-' and '_' (0xfb, 0xff, 0xfe) and zero bytes.
    const batchBlob = new Uint8Array([0x00, 0xfb, 0xff, 0xfe, 0x80, 0x01]);
    const execBlob = new Uint8Array([0xfb, 0xff, 0x00]);
    const emptyBlob = new Uint8Array([]);

    await client.batch(
      [
        { sql: "CREATE TABLE IF NOT EXISTS gateway_blob_test (id TEXT PRIMARY KEY, payload BLOB NOT NULL)" },
        { sql: "INSERT INTO gateway_blob_test (id, payload) VALUES (?, ?)", params: ["b_batch", batchBlob] },
      ],
      "migration",
    );
    await client.execute(
      "INSERT INTO gateway_blob_test (id, payload) VALUES (?, ?)",
      ["b_exec", execBlob],
    );
    await client.execute(
      "INSERT INTO gateway_blob_test (id, payload) VALUES (?, ?)",
      ["b_empty", emptyBlob],
    );

    // Verify wire request used {$blobBase64} (URL_SAFE_NO_PAD) and NEVER __nexusBytesBase64.
    const batchParams = (mock.received[0]!.call.params.statements as Array<{ params: unknown[] }>)[1]!.params;
    expect(batchParams[1]).toEqual({ $blobBase64: "APv__oAB" });
    expect(mock.received[1]!.call.params.params).toEqual(["b_exec", { $blobBase64: "-_8A" }]);
    expect(mock.received[2]!.call.params.params).toEqual(["b_empty", { $blobBase64: "" }]);

    // Verify query() binds {$blobBase64} param and decodes {$blobBase64} URL_SAFE_NO_PAD back to Uint8Array.
    const rawQuery = await client.query(
      "SELECT id, payload FROM gateway_blob_test WHERE payload = ?",
      [batchBlob],
    );
    expect(rawQuery.rows).toHaveLength(1);
    expect(rawQuery.rows[0]![0]).toBe("b_batch");
    expect(rawQuery.rows[0]![1]).toBeInstanceOf(Uint8Array);
    expect(Array.from(rawQuery.rows[0]![1] as Uint8Array)).toEqual(Array.from(batchBlob));

    // Verify queryObjects() decodes all three BLOBs (incl. empty) cleanly.
    const objQuery = await client.queryObjects<{ id: string; payload: Uint8Array }>(
      "SELECT id, payload FROM gateway_blob_test ORDER BY id",
    );
    expect(objQuery.rows.map((r) => r.id)).toEqual(["b_batch", "b_empty", "b_exec"]);
    expect(Array.from(objQuery.rows[0]!.payload)).toEqual(Array.from(batchBlob));
    expect(Array.from(objQuery.rows[1]!.payload)).toEqual([]);
    expect(Array.from(objQuery.rows[2]!.payload)).toEqual(Array.from(execBlob));
  });

  it("does not retry query timeouts or readiness probes, and retries rate_limited with jittered backoff", async () => {
    let mode: "timeout" | "rate_limited_once" | "rate_limited_always" = "timeout";
    let attempts = 0;
    const mock = await startMockPluginDbDaemon((req) => {
      if (req.call.method !== "plugin.db.query") {
        return { error: { code: -32601, message: "method not found" } };
      }
      attempts += 1;
      if (mode === "timeout") {
        return {
          error: {
            code: -32004,
            message: "read query exceeded 1000 ms deadline",
            data: { kind: "timeout" },
          },
        };
      }
      if (mode === "rate_limited_always") {
        return {
          error: {
            code: -32003,
            message: "rate limited: plugin 'gateway' concurrent read limit exceeded (max 16)",
            data: { kind: "rate_limited" },
          },
        };
      }
      if (attempts === 1) {
        return {
          error: {
            code: -32003,
            message: "rate limited: plugin 'gateway' concurrent read limit exceeded (max 16)",
            data: { kind: "rate_limited" },
          },
        };
      }
      return { result: { columns: ["n"], rows: [[1]], truncated: false } };
    });
    closers.push(mock.close);

    const client = new GatewayPluginDbClient({
      pluginToken: "nx_plg_gateway_retry_policy",
      nexusHome: mock.nexusHome,
    });

    // 1. Timeout must NOT retry (1 attempt only).
    attempts = 0;
    mode = "timeout";
    await expect(client.query("SELECT * FROM gateway_items")).rejects.toMatchObject({
      kind: "timeout",
    });
    expect(attempts).toBe(1);

    // 2. Readiness probe (`SELECT 1`) must NOT retry even on rate_limited (1 attempt only).
    attempts = 0;
    mode = "rate_limited_always";
    await expect(client.query("SELECT 1")).rejects.toMatchObject({
      kind: "rate_limited",
    });
    expect(attempts).toBe(1);

    // 3. Normal query retries rate_limited with a longer randomized pause (>= 35ms) and succeeds.
    attempts = 0;
    mode = "rate_limited_once";
    const t0 = Date.now();
    const okRes = await client.query("SELECT * FROM gateway_items");
    const elapsedMs = Date.now() - t0;
    expect(okRes.rows).toEqual([[1]]);
    expect(attempts).toBe(2);
    expect(elapsedMs).toBeGreaterThanOrEqual(35);
  });
});
