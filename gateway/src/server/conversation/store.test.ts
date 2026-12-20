// Round-trip tests for the web console's conversation store (its own read-write
// libSQL DB). Uses an in-memory libSQL DB so nothing touches the real file.
import { describe, it, expect, beforeEach } from "vitest";
import { createClient, type Client } from "@libsql/client";

import { bootstrapGatewayCutoverTestDb } from "../read/tests/sharedViewTestSchema";
import {
  appendLog,
  appendLogs,
  saveMessage,
  getMessages,
  getLogs,
  conversationDbConfig,
  pruneWebconsoleOperationalRows,
  type StoredMessage,
} from "./store";
import { GatewayStoreConfigError } from "../store/config";

function msg(over: Partial<StoredMessage>): StoredMessage {
  return {
    id: "m1",
    conversationId: "dm:alpha",
    role: "you",
    author: "operator",
    content: JSON.stringify({ blocks: [{ b: "p", runs: [{ t: "text", v: "hi" }] }] }),
    status: "final",
    createdAt: 1000,
    ...over,
  };
}

describe("conversation store — persist + read back (the refresh path)", () => {
  let db: Client;
  beforeEach(async () => {
    db = createClient({ url: ":memory:" });
    await bootstrapGatewayCutoverTestDb(db);
  });

  it("persists messages and reads them back in chronological order", async () => {
    await saveMessage(db, msg({ id: "m1", role: "you", content: '"hello"', createdAt: 1 }));
    await saveMessage(db, msg({ id: "m2", role: "agent", author: "alpha", content: '"hi there"', createdAt: 2 }));

    const rows = await getMessages(db, "dm:alpha");
    expect(rows.map((r) => r.id)).toEqual(["m1", "m2"]);
    expect(rows[0]?.role).toBe("you");
    expect(rows[1]?.role).toBe("agent");
    expect(rows[1]?.author).toBe("alpha");
  });

  it("limits backlog to the latest rows while preserving display order", async () => {
    await saveMessage(db, msg({ id: "old", content: '"old"', createdAt: 1 }));
    await saveMessage(db, msg({ id: "middle", content: '"middle"', createdAt: 2 }));
    await saveMessage(db, msg({ id: "new", content: '"new"', createdAt: 3 }));

    const rows = await getMessages(db, "dm:alpha", 2);
    expect(rows.map((r) => r.id)).toEqual(["middle", "new"]);
  });

  it("upserts a streaming message in place (same id → content/status replaced)", async () => {
    await saveMessage(db, msg({ id: "t1", role: "agent", content: '"Par"', status: "streaming" }));
    await saveMessage(db, msg({ id: "t1", role: "agent", content: '"Paris"', status: "final" }));

    const rows = await getMessages(db, "dm:alpha");
    expect(rows).toHaveLength(1); // not duplicated
    expect(rows[0]?.content).toBe('"Paris"');
    expect(rows[0]?.status).toBe("final");
  });

  it("scopes messages to their conversation (no cross-DM leakage)", async () => {
    await saveMessage(db, msg({ id: "a", conversationId: "dm:alpha", content: '"to alpha"' }));
    await saveMessage(db, msg({ id: "b", conversationId: "dm:ben", content: '"to ben"' }));

    expect((await getMessages(db, "dm:alpha")).map((r) => r.id)).toEqual(["a"]);
    expect((await getMessages(db, "dm:ben")).map((r) => r.id)).toEqual(["b"]);
  });

  it("delegates configuration to the local canonical Gateway store", () => {
    expect(conversationDbConfig({}).url).toMatch(/[/\\]\.nexus[/\\]stream\.db$/);
    expect(
      conversationDbConfig({
        NEXUS_GATEWAY_DB: "file:/tmp/gateway.db",
        NEXUS_WEBCONSOLE_DB: "file:/tmp/legacy.db",
      }),
    ).toEqual({ url: "file:/tmp/gateway.db" });
    expect(() =>
      conversationDbConfig({ NEXUS_WEBCONSOLE_DB: "libsql://x.turso.io" }),
    ).toThrow(GatewayStoreConfigError);
  });

  it("prunes expired gateway_credentials and orphaned gateway_human_session rows", async () => {
    await db.batch([
      `INSERT INTO gateway_credentials
        (credential_id, principal_id, kind, secret_hash, scopes_json, expires_at, revoked_at, created_at, metadata_json)
        VALUES
        ('cred_expired', 'p_1', 'bearer', 'h_exp', '[]', 500, NULL, 100, '{"refresh_expires_at":800}'),
        ('cred_live', 'p_1', 'bearer', 'h_live', '[]', 500, NULL, 100, '{"refresh_expires_at":1500}'),
        ('cred_human_old', 'p_2', 'human', 'h_hum_old', '[]', 800, NULL, 100, '{}'),
        ('cred_human_live', 'p_3', 'human', 'h_hum_live', '[]', 2000, NULL, 100, '{}')`,
      `INSERT INTO gateway_human_session
        (cookie_token, name, client_key, project, daemon_session_id, created_at)
        VALUES
        ('cred_human_old', 'old', 'ck_1', 'default', 's_1', 100),
        ('cred_human_live', 'live', 'ck_2', 'default', 's_2', 100)`,
    ], "write");

    const sweep = await pruneWebconsoleOperationalRows(db, {
      retentionMs: 100,
      sizeThresholdMb: 1,
      now: 1000,
    });

    expect(sweep.restBearerTokens).toBe(1);
    const remainingCreds = await db.execute("SELECT credential_id FROM gateway_credentials ORDER BY credential_id");
    expect(remainingCreds.rows.map((r) => String(r.credential_id))).toEqual([
      "cred_human_live",
      "cred_live",
    ]);
    const remainingSessions = await db.execute("SELECT cookie_token FROM gateway_human_session ORDER BY cookie_token");
    expect(remainingSessions.rows.map((r) => String(r.cookie_token))).toEqual([
      "cred_human_live",
    ]);
  });

  it("prunes webconsole operational logs without deleting message cache rows", async () => {
    await appendLog(db, {
      ts: 800,
      level: "debug",
      scope: "observe",
      message: "old operational log",
    });
    await appendLog(db, {
      ts: 950,
      level: "debug",
      scope: "observe",
      message: "recent operational log",
    });
    await saveMessage(db, msg({ id: "old-message-cache", content: '"keep"', createdAt: 100 }));

    const sweep = await pruneWebconsoleOperationalRows(db, {
      retentionMs: 100,
      sizeThresholdMb: 1,
      now: 1000,
    });

    expect(sweep.logs).toBe(1);
    expect((await getLogs(db)).map((row) => row.message)).toEqual(["recent operational log"]);
    expect((await getMessages(db, "dm:alpha")).map((row) => row.id)).toEqual([
      "old-message-cache",
    ]);
  });

  it("appends a request's log lines without writing retired SQLite logs tables", async () => {
    const sqlCalls: string[] = [];
    const tracked = new Proxy(db, {
      get(target, property) {
        if (property === "batch" || property === "execute") {
          return async (...args: unknown[]) => {
            sqlCalls.push(String(property));
            return (target[property] as (...a: unknown[]) => Promise<unknown>)(...args);
          };
        }
        const value = Reflect.get(target, property, target) as unknown;
        return typeof value === "function" ? value.bind(target) : value;
      },
    }) as Client;

    await appendLogs(tracked, [
      { ts: 1, level: "info", scope: "send", message: "one" },
      { ts: 2, level: "warn", scope: "send", message: "two" },
    ]);

    expect(sqlCalls).toEqual([]);
    expect((await getLogs(tracked)).map((row) => row.message)).toEqual(["one", "two"]);
  });

  it("keeps log seq strictly monotonic across store reopen so LogDrawer afterSeq never stalls", async () => {
    await appendLog(db, { ts: 1000, level: "info", scope: "send", message: "before-restart" });
    const preRestart = await getLogs(db);
    expect(preRestart).toHaveLength(1);
    const afterSeq = preRestart[0]!.seq!;
    expect(afterSeq).toBeGreaterThan(0);

    // Simulate Gateway restart with a brand-new store client.
    const reopened = createClient({ url: ":memory:" });
    try {
      await appendLog(reopened, { ts: 1001, level: "info", scope: "send", message: "after-restart" });
      const postRestart = await getLogs(reopened, { afterSeq });
      expect(postRestart).toHaveLength(1);
      expect(postRestart[0]!.message).toBe("after-restart");
      expect(postRestart[0]!.seq!).toBeGreaterThan(afterSeq);
    } finally {
      reopened.close();
    }
  });
});
