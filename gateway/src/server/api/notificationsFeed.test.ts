import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { createClient, type Client } from "@libsql/client";
import { migrateGatewayStore } from "@server/store/migrations";
import { handle } from "./router";
import type { ApiDeps, ApiRequest, DevicePrincipal } from "./http";
import { gatewayChangeBus } from "@server/store/changeBus";
import { handleMemberEvents } from "@server/stream/memberEvents";
import { classifyTunnelHttpRoute } from "@server/remote/tunnelProtocol";
import { checkDevicePrincipalApiRoute } from "@server/devices/auth";
import { deliveryFailureItemId, type NotificationFeedResponse } from "@server/read/notificationsFeed";
import { Tier } from "@shared/types";

const ADMIN_CALLER = {
  agentId: "",
  name: "owner",
  project: "p_test",
  tier: Tier.Admin,
  scopes: ["*"],
};

function makeDevicePrincipal(
  agentIds: string[],
  threadIds: string[] = [],
): DevicePrincipal {
  return {
    deviceId: "dev_phone_1",
    sessionId: "ds_phone_1",
    label: "Owner Phone",
    mode: "scoped",
    resources: {
      agentIds,
      threadIds,
      projectIds: [],
      denyAgentIds: [],
      denyThreadIds: [],
    },
    revokedAt: null,
  } as unknown as DevicePrincipal;
}

describe("cross-session notification feed, mark-read, mobile scope & SSE", () => {
  let db: Client;

  beforeEach(async () => {
    db = createClient({ url: ":memory:" });
    await migrateGatewayStore(db);

    await db.batch(
      [
        {
          sql: `INSERT INTO identities (agent_id, name, owner, role, tier, metadata_json, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)`,
          args: ["a_triage", "triage", "owner", "pm", "agent", "{}", 1000],
        },
        {
          sql: `INSERT INTO identities (agent_id, name, owner, role, tier, metadata_json, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)`,
          args: ["a_other", "other", "owner", "worker", "agent", "{}", 1000],
        },
        {
          sql: `INSERT INTO runtime_descriptors
                  (runtime_id, agent_id, session_id, harness, mode, backend, cwd, native_resume_key, status, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
          args: ["s_triage_live", "a_triage", "s_triage_live", "claude", "acp", null, "/tmp", null, "online", 2000],
        },
        {
          sql: `INSERT INTO threads (thread_id, name, archived_at, created_at, updated_at)
                VALUES (?, ?, NULL, ?, ?)`,
          args: ["th_ops", "ops-channel", 1000, 1000],
        },
        // 1. Agent-targeted notification (target_json uses agentId, not name)
        {
          sql: `INSERT INTO notifications
                  (notification_id, message_id, source, target_json, summary, body, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)`,
          args: [
            "n_agent_triage",
            "m_n_agent_triage",
            "lens.action-board",
            JSON.stringify({ kind: "agent", agentId: "a_triage" }),
            "Assigned T-1524",
            "Please build cross-session feed.",
            10_000,
          ],
        },
        // 2. Thread-targeted notification (target_json uses threadId)
        {
          sql: `INSERT INTO notifications
                  (notification_id, message_id, source, target_json, summary, body, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)`,
          args: [
            "n_thread_ops",
            "m_n_thread_ops",
            "stuck-watch",
            JSON.stringify({ kind: "thread", threadId: "th_ops" }),
            "Watchdog notice",
            "All systems green.",
            20_000,
          ],
        },
        // 3. Notification to a different agent whose delivery failed (must appear once, enriched, not duplicated)
        {
          sql: `INSERT INTO notifications
                  (notification_id, message_id, source, target_json, summary, body, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)`,
          args: [
            "n_other_failed",
            "m_n_other_failed",
            "pr-watch",
            JSON.stringify({ kind: "agent", agentId: "a_other" }),
            "PR check failed",
            "Build broke on main.",
            30_000,
          ],
        },
        {
          sql: `INSERT INTO delivery_outcomes
                  (message_id, recipient_agent_id, recipient_session_id, state, error_json, attempted_at, settled_at, last_event_id)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
          args: [
            "m_n_other_failed",
            "a_other",
            "s_other_1",
            "error",
            JSON.stringify({ code: "session_offline", message: "Agent session is offline" }),
            30_100,
            30_200,
            "ev_1",
          ],
        },
        // 4. Standalone DM delivery failure (not in notifications table -> kind: "delivery_failure")
        {
          sql: `INSERT INTO bus_messages
                  (message_id, kind, from_name, from_agent_id, to_name, to_agent_id, thread_id, topic, summary, body, provenance_json, created_at, metadata_json, mention_json)
                VALUES (?, ?, ?, ?, ?, ?, NULL, NULL, ?, ?, ?, ?, ?, ?)`,
          args: [
            "m_dm_failed",
            "dm",
            "owner",
            "a_owner",
            "triage",
            "a_triage",
            null,
            "Did the release build pass?",
            JSON.stringify({ from: "owner", kind: "human" }),
            40_000,
            "{}",
            "[]",
          ],
        },
        {
          sql: `INSERT INTO delivery_outcomes
                  (message_id, recipient_agent_id, recipient_session_id, state, error_json, attempted_at, settled_at, last_event_id)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
          args: [
            "m_dm_failed",
            "a_triage",
            "s_triage_live",
            "error",
            JSON.stringify({ message: "Timed out waiting for turn ack" }),
            40_100,
            40_500,
            "ev_2",
          ],
        },
      ],
      "write",
    );
  });

  afterEach(() => {
    db.close();
  });

  function makeDeps(): ApiDeps {
    return {
      canonicalDb: async () => db,
      db: () => {
        throw new Error("legacy db not used in canonical test");
      },
      commands: {
        submit: async () => ({}),
      },
    } as unknown as ApiDeps;
  }

  function req(init: Partial<ApiRequest>): ApiRequest {
    return {
      method: "GET",
      path: "/api/v1/notifications/feed",
      query: {},
      headers: {},
      caller: ADMIN_CALLER,
      ...init,
    };
  }

  it("fixes mobile routedTo filter on GET /api/v1/notifications for agentId and threadId targets while keeping backwards compatibility", async () => {
    const deviceCaller = {
      ...ADMIN_CALLER,
      devicePrincipal: makeDevicePrincipal(["a_triage"], ["th_ops"]),
    };
    const res = await handle(
      req({ path: "/api/v1/notifications", caller: deviceCaller }),
      makeDeps(),
    );
    expect(res.status).toBe(200);
    const rows = res.body as Array<Record<string, unknown>>;
    expect(rows.map((r) => r.notifId)).toEqual(["n_agent_triage", "n_thread_ops"]);
    expect(rows[0]).toMatchObject({
      notifId: "n_agent_triage",
      agentId: "a_triage",
      agentName: "triage",
      sessionId: "s_triage_live",
      targetKind: "agent",
    });
    expect(rows[1]).toMatchObject({
      notifId: "n_thread_ops",
      threadId: "th_ops",
      targetKind: "thread",
    });
  });

  it("returns merged newest-first cross-session feed with counts, filters, and pagination", async () => {
    const res = await handle(req({ path: "/api/v1/notifications/feed" }), makeDeps());
    expect(res.status).toBe(200);
    const body = res.body as NotificationFeedResponse;

    expect(body.counts).toEqual({
      unread: 4,
      needsAttention: 4,
      byKind: { notification: 3, delivery_failure: 1 },
    });
    expect(body.hasMore).toBe(false);
    expect(body.nextBefore).toBeNull();
    expect(body.items.map((item) => item.id)).toEqual([
      deliveryFailureItemId("m_dm_failed", "a_triage", "s_triage_live"),
      "n_other_failed",
      "n_thread_ops",
      "n_agent_triage",
    ]);

    expect(body.items[0]).toMatchObject({
      kind: "delivery_failure",
      source: "owner",
      body: "Did the release build pass?",
      targetKind: "dm",
      agentId: "a_triage",
      agentName: "triage",
      sessionId: "s_triage_live",
      deliveryState: "error",
      deliveryError: "Timed out waiting for turn ack",
      retryable: true,
      messageId: "m_dm_failed",
      readAt: null,
      seen: false,
    });
    expect(body.items[1]).toMatchObject({
      id: "n_other_failed",
      kind: "notification",
      deliveryState: "error",
      deliveryError: "Agent session is offline",
      retryable: true,
      agentId: "a_other",
      agentName: "other",
      sessionId: "s_other_1",
    });

    // Pagination
    const page1 = await handle(
      req({ path: "/api/v1/notifications/feed", query: { limit: "2" } }),
      makeDeps(),
    );
    const p1 = page1.body as NotificationFeedResponse;
    expect(p1.items).toHaveLength(2);
    expect(p1.hasMore).toBe(true);
    expect(p1.nextBefore).toBe(30_000);

    const page2 = await handle(
      req({
        path: "/api/v1/notifications/feed",
        query: { limit: "2", before: String(p1.nextBefore) },
      }),
      makeDeps(),
    );
    const p2 = page2.body as NotificationFeedResponse;
    expect(p2.items.map((i) => i.id)).toEqual(["n_thread_ops", "n_agent_triage"]);
    expect(p2.hasMore).toBe(false);

    // Filter by agentId + kind
    const byAgent = await handle(
      req({
        path: "/api/v1/notifications/feed",
        query: { agentId: "a_triage", kind: "delivery_failure" },
      }),
      makeDeps(),
    );
    expect((byAgent.body as NotificationFeedResponse).items.map((i) => i.messageId)).toEqual([
      "m_dm_failed",
    ]);

    // Invalid filter returns 400
    const bad = await handle(
      req({ path: "/api/v1/notifications/feed", query: { kind: "bogus" } }),
      makeDeps(),
    );
    expect(bad.status).toBe(400);
  });

  it("marks items read via POST /api/v1/notifications/read, updates counts, publishes SSE notifications key, and enforces mobile scope", async () => {
    const dfId = deliveryFailureItemId("m_dm_failed", "a_triage", "s_triage_live");

    // Open SSE stream on /api/v1/members/events and verify "notifications" invalidation
    const ac = new AbortController();
    const sseRes = handleMemberEvents(
      new Request("http://localhost/api/v1/members/events", { signal: ac.signal }),
      { changeBus: gatewayChangeBus, debounceMs: 5, heartbeatIntervalMs: 60_000 },
    );
    const reader = sseRes.body!.getReader();
    const decoder = new TextDecoder();
    const firstChunk = await reader.read();
    expect(decoder.decode(firstChunk.value)).toContain("roster.ready");

    // Mark one normal notification + one delivery failure read
    const markRes = await handle(
      req({
        method: "POST",
        path: "/api/v1/notifications/read",
        body: { ids: ["n_agent_triage", dfId] },
      }),
      makeDeps(),
    );
    expect(markRes.status).toBe(200);
    expect(markRes.body).toMatchObject({
      ok: true,
      markedIds: ["n_agent_triage", dfId],
    });

    const sseNext = await reader.read();
    const sseText = decoder.decode(sseNext.value);
    expect(sseText).toContain("roster.changed");
    expect(sseText).toContain("notifications");
    ac.abort();

    // Feed reflects read state and counts (read failure still needsAttention!)
    const afterRes = await handle(req({ path: "/api/v1/notifications/feed" }), makeDeps());
    const after = afterRes.body as NotificationFeedResponse;
    expect(after.counts).toEqual({
      unread: 2,
      needsAttention: 3,
      byKind: { notification: 3, delivery_failure: 1 },
    });
    const markedNotif = after.items.find((i) => i.id === "n_agent_triage");
    expect(markedNotif?.seen).toBe(true);
    expect(typeof markedNotif?.readAt).toBe("number");

    // Paired mobile device cannot see or mark unauthorized agent's notifications
    const deviceCaller = {
      ...ADMIN_CALLER,
      devicePrincipal: makeDevicePrincipal(["a_triage"], []),
    };
    const devFeedRes = await handle(
      req({ path: "/api/v1/notifications/feed", caller: deviceCaller }),
      makeDeps(),
    );
    const devFeed = devFeedRes.body as NotificationFeedResponse;
    expect(devFeed.items.map((i) => i.id)).toEqual([dfId, "n_agent_triage"]);
    expect(devFeed.counts.byKind).toEqual({ notification: 1, delivery_failure: 1 });

    const devForbidden = await handle(
      req({
        method: "POST",
        path: "/api/v1/notifications/read",
        caller: deviceCaller,
        body: { ids: ["n_other_failed"] },
      }),
      makeDeps(),
    );
    expect(devForbidden.status).toBe(403);
  });

  it("admits feed and mark_read routes for paired devices in tunnelProtocol and checkDevicePrincipalApiRoute", () => {
    expect(classifyTunnelHttpRoute("GET", "/api/v1/notifications")).toBe("device_auth");
    expect(classifyTunnelHttpRoute("GET", "/api/v1/notifications/feed")).toBe("device_auth");
    expect(classifyTunnelHttpRoute("POST", "/api/v1/notifications/read")).toBe("device_auth");

    const readDevice = {
      ...ADMIN_CALLER,
      devicePrincipal: {
        ...makeDevicePrincipal(["a_triage"]),
        scopes: new Set(["read"]),
      } as unknown as DevicePrincipal,
    };
    const noReadDevice = {
      ...ADMIN_CALLER,
      devicePrincipal: {
        ...makeDevicePrincipal(["a_triage"]),
        scopes: new Set<string>(),
      } as unknown as DevicePrincipal,
    };
    expect(checkDevicePrincipalApiRoute(readDevice, "GET", "/api/v1/notifications/feed")).toBeNull();
    expect(checkDevicePrincipalApiRoute(readDevice, "POST", "/api/v1/notifications/read")).toBeNull();
    expect(checkDevicePrincipalApiRoute(noReadDevice, "GET", "/api/v1/notifications/feed")?.status).toBe(403);
    expect(checkDevicePrincipalApiRoute(noReadDevice, "POST", "/api/v1/notifications/read")?.status).toBe(403);
  });
});
