import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { describe, expect, it } from "vitest";
import { AgentUpdateKind } from "@shared/types";
import { handle, restCapabilityRoutes } from "../api/router";
import { encodeCursor } from "./sessionFanout";
import { handleSessionEvents } from "./sessionEvents";
import type { DaemonPushConnection } from "../agui/daemonPushRelay.mjs";

const path = "/api/v1/agent-sessions/{sessionId}/events";
const fixture = JSON.parse(readFileSync(resolve(__dirname, "../../../../sdk/fixtures/session-events.v1.json"), "utf8"));
const deps = { db: () => { throw new Error("discovery must not open a database"); } };
const request = (path: string) => ({ method: "GET", path, query: {}, headers: {}, caller: { name: "fixture", project: "fixture" } });

describe("SDK canonical session stream contract", () => {
  it("shares a synthetic example for every Rust-owned parent update kind", () => {
    expect(fixture.events.map((row: any) => row.event.kind).sort()).toEqual(Object.values(AgentUpdateKind).sort());
  });

  it("discovers the existing edge-owned session-events route", () => {
    expect(restCapabilityRoutes()).toContainEqual({ method: "GET", path, auth: true, read: "agent.session.events" });
  });

  it("publishes exact read-only retained observation without claiming durable history or server ack", async () => {
    const result = await handle(request("/api/v1/capabilities"), deps);
    expect(result.status).toBe(200);
    expect(result.body).toMatchObject({ protocol: { surfaces: { canonicalSessionEvents: {
      version: 1, path, transport: "sse", view: "nexus", replay: "retained-current-boot",
      exactBindingRequired: true, wakesAgent: false, progress: "client-confirmed", serverAck: false,
      childLanes: false,
    } } } });
  });

  it("publishes request, frame, binding and bearer-security schemas", async () => {
    const result = await handle(request("/api/v1/openapi"), deps);
    const document = result.body as any;
    const operation = document.paths[path]?.get;
    expect(operation).toMatchObject({ operationId: "agent_session_events", security: [{ bearerAuth: [] }, { gatewaySession: [] }] });
    expect(operation.parameters).toEqual(expect.arrayContaining([
      expect.objectContaining({ name: "sessionId", in: "path", required: true }),
      expect.objectContaining({ name: "agentId", in: "query", required: true }),
      expect.objectContaining({ name: "expectedSessionId", in: "query", required: true }),
      expect.objectContaining({ name: "after", in: "query", required: false }),
    ]));
    expect(operation.responses[200].headers).toHaveProperty("x-nexus-agent-id");
    expect(operation.responses[200].headers).toHaveProperty("x-nexus-session-id");
    expect(operation.responses[200].content["text/event-stream"].schema.oneOf).toHaveLength(4);
    expect(operation.responses[401]).toBeDefined();
    expect(operation.responses[403]).toBeDefined();
    expect(document.components.securitySchemes.bearerAuth).toMatchObject({ type: "http", scheme: "bearer" });
    const eventSchema = operation.responses[200].content["text/event-stream"].schema.oneOf[1];
    expect(eventSchema.properties.event.properties.kind.enum).toEqual(Object.values(AgentUpdateKind));
  });

  it("matches the shared Python fixture to real retained Gateway SSE projection", async () => {
    const connection: DaemonPushConnection = {
      ready: Promise.resolve(), daemonBootId: "boot-fixture", close() {},
      subscribe(subscription, handlers) {
        expect(subscription).toEqual({ lane: "agent", sessionId: "s_fixture", afterId: 0 });
        for (const row of fixture.events) handlers.onFrame({ t: "agent.update", sessionId: row.event.sessionId,
          kind: row.event.kind, streamEventId: row.event.data.streamEventId, data: row.event.data });
        return () => {};
      },
    };
    const params = new URLSearchParams({ agentId: "a_fixture", expectedSessionId: "s_fixture", replay: "retained", view: "nexus" });
    const response = handleSessionEvents(new Request(`http://localhost/api/v1/agent-sessions/s_fixture/events?${params}`),
      "s_fixture", { retainedConnector: () => connection });
    const reader = response.body!.getReader();
    try {
      const rows = [];
      for (let index = 0; index <= fixture.events.length; index++) {
        const chunk = await reader.read();
        rows.push(JSON.parse(new TextDecoder().decode(chunk.value).slice(6).trim()));
      }
      expect(rows).toEqual([fixture.source, ...fixture.events]);
      for (const row of fixture.events) expect(row.cursor).toBe(encodeCursor(row.epoch, row.event.data.streamEventId));
    } finally { await reader.cancel(); }
  });
});
