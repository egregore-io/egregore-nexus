// @vitest-environment node
import { describe, expect, it, vi } from "vitest";
import { createHookDecisionsClient } from "./hookDecisionsClient.mjs";
import { handleMemberEvents } from "./stream/memberEvents";
import { GatewayChangeBus } from "./store/changeBus";
import { restCapabilityRoutes } from "./api/router";

describe("Consolidated permissions lane (Gateway)", () => {
  it("HookDecisionsClient exposes global listAllOpen + subscribeGlobal across sessions even with zero per-session subscribers and notifies changeBus", () => {
    const changeBus = new GatewayChangeBus();
    const published: string[] = [];
    changeBus.subscribe("permissions", () => published.push("permissions"));

    const client = createHookDecisionsClient({
      endpointPath: "/tmp/nonexistent-permissions-lane-test.json",
      onGlobalChange: () => changeBus.publish("permissions"),
    });

    expect(typeof (client as any).listAllOpen).toBe("function");
    expect(typeof (client as any).subscribeGlobal).toBe("function");

    const received: any[] = [];
    const sub = (client as any).subscribeGlobal({
      onSnapshot: (frame: any) => received.push(frame),
      onOpen: (frame: any) => received.push(frame),
      onSettled: (frame: any) => received.push(frame),
    });

    // Simulate daemon snapshot + open + settled without any per-session subscriber.
    (client as any).ingestDaemonFrameForTest?.({
      t: "acp.requests.snapshot",
      streamIncarnation: "inc-1",
      seq: 0,
      items: [],
    });
    (client as any).ingestDaemonFrameForTest?.({
      t: "acp.request",
      streamIncarnation: "inc-1",
      seq: 1,
      requestId: "req-bravo-1",
      method: "session/request_permission",
      agentId: "a_bravo",
      sessionId: "s_bravo",
      runtimeId: "s_bravo",
      harness: "codex",
      createdAtMs: 1000,
      params: { sessionId: "s_bravo", toolCall: { toolCallId: "tc-1", title: "Permission required" }, options: [] },
    });

    expect((client as any).listAllOpen()).toHaveLength(1);
    expect((client as any).listAllOpen()[0].requestId).toBe("req-bravo-1");
    expect(received.some((f) => f.t === "permissions.open" && f.item?.requestId === "req-bravo-1")).toBe(true);
    expect(published.length).toBeGreaterThan(0);

    (client as any).ingestDaemonFrameForTest?.({
      t: "acp.request.settled",
      streamIncarnation: "inc-1",
      seq: 2,
      requestId: "req-bravo-1",
      sessionId: "s_bravo",
      agentId: "a_bravo",
      runtimeId: "s_bravo",
      status: "answered",
      settledAtMs: 2000,
      answeredBy: "operator",
      optionId: "allow_once",
    });

    expect((client as any).listAllOpen()).toHaveLength(0);
    expect(received.some((f) => f.t === "permissions.settled" && f.requestId === "req-bravo-1")).toBe(true);
    sub.close();
  });

  it("GET /api/v1/members/events SSE emits roster.changed for permissions key", async () => {
    const changeBus = new GatewayChangeBus();
    const ac = new AbortController();
    const req = new Request("http://localhost/api/v1/members/events", { signal: ac.signal });
    const res = handleMemberEvents(req, { changeBus, debounceMs: 5, heartbeatIntervalMs: 60_000 });
    expect(res.status).toBe(200);
    const reader = res.body!.getReader();
    const decoder = new TextDecoder();

    // First chunk is roster.ready
    const first = await reader.read();
    expect(decoder.decode(first.value)).toContain('"roster.ready"');

    // Publish permissions change -> must arrive as roster.changed with "permissions"
    changeBus.publish("permissions");
    const second = await Promise.race([
      reader.read(),
      new Promise<never>((_, reject) => setTimeout(() => reject(new Error("timed out waiting for permissions SSE")), 500)),
    ]);
    const text = decoder.decode(second.value);
    expect(text).toContain('"roster.changed"');
    expect(text).toContain('"permissions"');
    ac.abort();
  });

  it("router discovery advertises GET /api/v1/permissions and per-agent auto-approve toggle routes", () => {
    const routes = restCapabilityRoutes();
    expect(routes.some((r) => r.method === "GET" && r.path === "/api/v1/permissions")).toBe(true);
    expect(
      routes.some(
        (r) => r.method === "GET" && r.path === "/api/v1/agents/{agentId}/permissions/auto-approve",
      ),
    ).toBe(true);
    expect(
      routes.some(
        (r) => r.method === "PUT" && r.path === "/api/v1/agents/{agentId}/permissions/auto-approve",
      ),
    ).toBe(true);
  });
});
