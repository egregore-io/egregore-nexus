// @vitest-environment node
import { afterEach, expect, it } from "vitest";
import { createHash } from "node:crypto";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createClient, type Client, type Transaction } from "@libsql/client";
import { createGatewayStore } from "../store/client";
import { CURRENT_GATEWAY_SCHEMA_VERSION, migrateGatewayStore } from "../store/migrations";
import { initializeAcpContextStore, readAcpStoreInstance } from "./contextStore";

const clients: Client[] = []; const directories: string[] = [];
afterEach(() => { for (const db of clients.splice(0)) db.close(); for (const d of directories.splice(0)) rmSync(d, { recursive: true, force: true }); });
async function fixture() {
  const dir = mkdtempSync(join(tmpdir(), "nexus-acp-component-")); directories.push(dir);
  const config = { url: `file:${join(dir, "gateway.db")}` };
  const db = await createGatewayStore(config); clients.push(db);
  return { db, config };
}

it("adds a separate component and random persistent instance without changing baseline marker or rows", async () => {
  const f = await fixture();
  await f.db.execute("INSERT INTO gateway_notifications(notification_id,message_id,source,target_json,body,created_at) VALUES('n_keep','m_keep','test','{}','retain-old-row',1)");
  const marker = (await f.db.execute("SELECT * FROM gateway_schema_migrations")).rows;
  const instance = await initializeAcpContextStore(f.db);
  expect(instance).toMatch(/^aci_[a-f0-9-]{36}$/);
  expect(await initializeAcpContextStore(f.db)).toBe(instance);
  expect(await readAcpStoreInstance(f.db)).toBe(instance);
  expect((await f.db.execute("SELECT * FROM gateway_schema_migrations")).rows).toEqual(marker);
  expect((await f.db.execute("SELECT body FROM gateway_notifications WHERE notification_id = 'n_keep'")).rows[0]?.body).toBe("retain-old-row");
  f.db.close(); const reopened = createClient(f.config); clients.push(reopened);
  await migrateGatewayStore(reopened);
  expect(await initializeAcpContextStore(reopened)).toBe(instance);
  expect((await reopened.execute("SELECT version FROM gateway_schema_migrations")).rows).toMatchObject([{ version: CURRENT_GATEWAY_SCHEMA_VERSION }]);
});

it("initializes on a fresh disposable store and isolates independently allocated instances", async () => {
  const a = createClient({ url: ":memory:" }); clients.push(a);
  const b = createClient({ url: ":memory:" }); clients.push(b);
  expect(await initializeAcpContextStore(a)).not.toBe(await initializeAcpContextStore(b));
});

it.each([
  "UPDATE gateway_acp_context_schema SET version=2",
  "UPDATE gateway_acp_context_instance SET instance_id='local-operator'",
  "DELETE FROM gateway_acp_context_instance",
  "DELETE FROM gateway_acp_context_schema",
  "DROP TABLE gateway_acp_context_aliases",
  "DROP INDEX idx_gateway_acp_context_native_identity",
])("refuses unknown or corrupt extension without repairing/resetting it: %s", async sql => {
  const { db } = await fixture(); await initializeAcpContextStore(db); await db.execute(sql);
  const before = await db.execute("SELECT name,sql FROM sqlite_master WHERE name LIKE 'acp_context_%' OR name LIKE 'idx_acp_context_%' ORDER BY name");
  await expect(initializeAcpContextStore(db)).rejects.toThrow("ACP context store unavailable");
  await expect(readAcpStoreInstance(db)).rejects.toThrow("ACP context store unavailable");
  expect((await db.execute("SELECT name,sql FROM sqlite_master WHERE name LIKE 'acp_context_%' OR name LIKE 'idx_acp_context_%' ORDER BY name")).rows).toEqual(before.rows);
});

it("rolls back all component tables and instance allocation when creation fails", async () => {
  const { db } = await fixture();
  const broken = new Proxy(db, { get(target, key) {
    if (key === "transaction") return async () => {
      const tx = await target.transaction("write");
      return new Proxy(tx, { get(t, k) {
        if (k === "execute") return async (stmt: Parameters<Transaction["execute"]>[0]) => {
          if (typeof stmt !== "string" && stmt.sql.includes("INSERT INTO gateway_acp_context_instance")) throw new Error("private path and credential");
          return t.execute(stmt);
        };
        const value = Reflect.get(t, k); return typeof value === "function" ? value.bind(t) : value;
      } });
    };
    const value = Reflect.get(target, key); return typeof value === "function" ? value.bind(target) : value;
  } });
  await expect(initializeAcpContextStore(broken)).rejects.toThrow("ACP context store unavailable");
  expect((await db.execute("SELECT name FROM sqlite_master WHERE name LIKE 'acp_context_%'")).rows).toEqual([]);
  expect(await initializeAcpContextStore(db)).toMatch(/^aci_/);
});
