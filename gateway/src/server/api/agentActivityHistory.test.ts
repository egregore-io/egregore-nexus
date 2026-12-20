import { createClient } from "@libsql/client";
import { describe, expect, it, vi } from "vitest";
import {
  bootstrapGatewayCutoverTestDb,
  seedSharedIdentity,
  seedSharedMessage,
} from "../read/tests/sharedViewTestSchema";
import type { AgentActivityHistoryResponse } from "./agentActivityHistory";
import type { ApiDeps, ApiRequest } from "./http";
import { handle } from "./router";

const CALLER = { name: "operator", project: "default", sessionId: "s_operator" };

async function seedStore(nowMs: number) {
  const db = createClient({ url: ":memory:" });
  await bootstrapGatewayCutoverTestDb(db);
  await seedSharedIdentity(db, { agentId: "a_timber", name: "Timber", tier: "agent" });
  await seedSharedIdentity(db, { agentId: "a_bravo", name: "Bravo", tier: "agent" });
  await seedSharedIdentity(db, { agentId: "a_owner", name: "Owner", tier: "admin", metadata: { role: "human" } });
  // Timber sends 2 messages in the latest hour, 1 message 2 hours ago, and RECEIVES 1 message (must NOT be counted).
  await seedSharedMessage(db, { messageId: "m_1", kind: "dm", fromName: "Timber", fromAgentId: "a_timber", toName: "Owner", toAgentId: "a_owner", body: "hi", createdAt: nowMs - 5 * 60_000 });
  await seedSharedMessage(db, { messageId: "m_2", kind: "dm", fromName: "Timber", fromAgentId: "a_timber", toName: "Bravo", toAgentId: "a_bravo", body: "done", createdAt: nowMs - 15 * 60_000 });
  await seedSharedMessage(db, { messageId: "m_3", kind: "dm", fromName: "Timber", fromAgentId: "a_timber", toName: "Owner", toAgentId: "a_owner", body: "earlier", createdAt: nowMs - 150 * 60_000 });
  await seedSharedMessage(db, { messageId: "m_rx", kind: "dm", fromName: "Owner", fromAgentId: "a_owner", toName: "Timber", toAgentId: "a_timber", body: "incoming", createdAt: nowMs - 20 * 60_000 });
  return db;
}

describe("GET /api/v1/agents/:agentId/activity", () => {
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
        path: "/api/v1/agents/a_timber/activity",
        query: { buckets: "42", bucket: "1h" },
        headers: {},
        caller: CALLER,
      },
      deps,
    );
    expect(res.status).toBe(200);
    const body = res.body as AgentActivityHistoryResponse;
    expect(body.agentId).toBe("a_timber");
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

    // Quiet known agent -> 42 zeros (even though Bravo received m_2 from Timber).
    const quiet = await handle(
      {
        method: "GET",
        path: "/api/v1/agents/Bravo/activity",
        query: {},
        headers: {},
        caller: CALLER,
      },
      deps,
    );
    expect(quiet.status).toBe(200);
    const quietBody = quiet.body as AgentActivityHistoryResponse;
    expect(quietBody.agentId).toBe("a_bravo");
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
        path: "/api/v1/agents/a_timber/activity",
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
        path: "/api/v1/agents/a_timber/activity",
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
              agentIds: ["a_bravo"],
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
