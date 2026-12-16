import { createClient } from "@libsql/client";
import { describe, expect, it, vi } from "vitest";
import { migrateGatewayStore } from "../store/migrations";
import type { AgentActivityHistoryResponse } from "./agentActivityHistory";
import type { ApiDeps, ApiRequest } from "./http";
import { handle } from "./router";

const CALLER = { name: "operator", project: "default", sessionId: "s_operator" };

async function seedStore(nowMs: number) {
  const db = createClient({ url: ":memory:" });
  await migrateGatewayStore(db);
  await db.batch(
    [
      "INSERT INTO identities VALUES ('a_theo','Theo',NULL,'agent','agent','{}',1)",
      "INSERT INTO identities VALUES ('a_bob','Bob',NULL,'agent','agent','{}',1)",
      "INSERT INTO identities VALUES ('a_earl','Earl',NULL,'human','admin','{}',1)",
      // Theo sends 2 messages in the latest hour, 1 message 2 hours ago, and RECEIVES 1 message (must NOT be counted).
      `INSERT INTO bus_messages
        (message_id, kind, from_name, from_agent_id, to_name, to_agent_id,
         thread_id, topic, summary, body, provenance_json, created_at) VALUES
        ('m_1','dm','Theo','a_theo','Earl','a_earl',NULL,NULL,NULL,'hi','{}',${nowMs - 5 * 60_000}),
        ('m_2','dm','Theo','a_theo','Bob','a_bob',NULL,NULL,NULL,'done','{}',${nowMs - 15 * 60_000}),
        ('m_3','dm','Theo','a_theo','Earl','a_earl',NULL,NULL,NULL,'earlier','{}',${nowMs - 150 * 60_000}),
        ('m_rx','dm','Earl','a_earl','Theo','a_theo',NULL,NULL,NULL,'incoming','{}',${nowMs - 20 * 60_000})`,
    ],
    "write",
  );
  return db;
}

describe("T-1525 GET /api/v1/agents/:agentId/activity", () => {
  it("returns 42 oldest-first hourly buckets counting only the agent's own sent work", async () => {
    const nowMs = Date.UTC(2026, 11, 16, 12, 0, 0);
    const db = await seedStore(nowMs);
    const deps: ApiDeps = {
      db: vi.fn(),
      canonicalDb: () => db,
      now: () => nowMs,
    };

    const res = await handle(
      {
        method: "GET",
        path: "/api/v1/agents/a_theo/activity",
        query: { buckets: "42", bucket: "1h" },
        headers: {},
        caller: CALLER,
      },
      deps,
    );
    expect(res.status).toBe(200);
    const body = res.body as AgentActivityHistoryResponse;
    expect(body.agentId).toBe("a_theo");
    expect(body.bucket).toBe("1h");
    expect(body.end).toBe("2026-12-16T12:00:00.000Z");
    expect(body.points).toHaveLength(42);
    // Latest bucket (11:00..12:00): only the 2 sent messages, NOT m_rx.
    expect(body.points[41]).toEqual({ start: "2026-12-16T11:00:00.000Z", count: 2 });
    // 2.5h ago (09:00..10:00): 1 sent message.
    expect(body.points[39]).toEqual({ start: "2026-12-16T09:00:00.000Z", count: 1 });
    expect(body.points.reduce((sum, p) => sum + p.count, 0)).toBe(3);
  });

  it("returns 42 zeros for a quiet agent, 404 for unknown agent, 400 for invalid bucket, and 403 for ungranted device", async () => {
    const nowMs = Date.UTC(2026, 11, 16, 12, 0, 0);
    const db = await seedStore(nowMs);
    const deps: ApiDeps = {
      db: vi.fn(),
      canonicalDb: () => db,
      now: () => nowMs,
    };

    // Quiet known agent -> 42 zeros (even though Bob received m_2 from Theo).
    const quiet = await handle(
      {
        method: "GET",
        path: "/api/v1/agents/Bob/activity",
        query: {},
        headers: {},
        caller: CALLER,
      },
      deps,
    );
    expect(quiet.status).toBe(200);
    const quietBody = quiet.body as AgentActivityHistoryResponse;
    expect(quietBody.agentId).toBe("a_bob");
    expect(quietBody.bucket).toBe("1h");
    expect(quietBody.points).toHaveLength(42);
    expect(quietBody.points.every((p) => p.count === 0)).toBe(true);

    // Unknown agent -> 404
    const missing = await handle(
      {
        method: "GET",
        path: "/api/v1/agents/a_nonexistent/activity",
        query: {},
        headers: {},
        caller: CALLER,
      },
      deps,
    );
    expect(missing.status).toBe(404);

    // Invalid bucket -> 400
    const badBucket = await handle(
      {
        method: "GET",
        path: "/api/v1/agents/a_theo/activity",
        query: { bucket: "7m" },
        headers: {},
        caller: CALLER,
      },
      deps,
    );
    expect(badBucket.status).toBe(400);

    // Ungranted device -> 403
    const denied = await handle(
      {
        method: "GET",
        path: "/api/v1/agents/a_theo/activity",
        query: { bucket: "5m", buckets: "12" },
        headers: {},
        caller: {
          name: "device-1",
          project: "default",
          sessionId: "s_dev",
          devicePrincipal: {
            deviceId: "d1",
            ownerHumanId: "h1",
            scopes: ["agent.read"],
            resources: {
              agentIds: ["a_bob"],
              denyAgentIds: [],
              threadIds: [],
              denyThreadIds: [],
              projectIds: [],
            },
          },
        } as unknown as ApiRequest["caller"],
      },
      deps,
    );
    expect(denied.status).toBe(403);
  });
});
