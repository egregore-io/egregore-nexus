import { EventType } from "@ag-ui/client";
import { describe, expect, it } from "vitest";
import {
  acpToAguiEvents,
  newBracket,
  NEXUS_DELIVERY_STATUS_EVENT,
  type AgentUpdateEvent,
} from "@server/agui/mapAgentUpdate";

const update = (kind: string, data: Record<string, unknown>): AgentUpdateEvent =>
  ({ type: "agent.update", sessionId: "s_agy", kind, data }) as unknown as AgentUpdateEvent;

describe("T-1422 delivery_status agent.update", () => {
  it("maps proxy_error to CUSTOM nexus.delivery_status with structured fields without closing open text", () => {
    const start = acpToAguiEvents(
      update("text", { text: "working..." }),
      newBracket(),
    );
    const mapped = acpToAguiEvents(
      update("delivery_status", {
        kind: "proxy_error",
        tier: "proxy",
        state: "failed",
        agentId: "a_agy",
        clientMessageId: "cmsg_1",
        provider: "anthropic",
        status: 429,
        errorKind: "rate_limit",
        retryAfterMs: 15000,
        reason: "anthropic rate limited (429); retry in 15s",
        ts: 12345,
      }),
      start.bracket,
    );
    const custom = mapped.events.filter((e) => e.type === EventType.CUSTOM);
    expect(custom).toHaveLength(1);
    const ev = custom[0] as unknown as {
      name: string;
      value: Record<string, unknown>;
    };
    expect(ev.name).toBe(NEXUS_DELIVERY_STATUS_EVENT);
    expect(ev.value).toEqual({
      sessionId: "s_agy",
      kind: "proxy_error",
      tier: "proxy",
      state: "failed",
      agentId: "a_agy",
      clientMessageId: "cmsg_1",
      provider: "anthropic",
      status: 429,
      errorKind: "rate_limit",
      retryAfterMs: 15000,
      reason: "anthropic rate limited (429); retry in 15s",
      ts: 12345,
    });
    expect(mapped.bracket.openChannel).toBe("text");
  });

  it("T-1456: maps pact_recorded to CUSTOM nexus.delivery_status with in_context state", () => {
    const start = acpToAguiEvents(
      update("text", { text: "working..." }),
      newBracket(),
    );
    const mapped = acpToAguiEvents(
      update("delivery_status", {
        kind: "pact_recorded",
        tier: "pact",
        state: "in_context",
        agentId: "a_agy",
        clientMessageId: "cmsg_pact_1",
        ts: 23456,
      }),
      start.bracket,
    );
    const custom = mapped.events.filter((e) => e.type === EventType.CUSTOM);
    expect(custom).toHaveLength(1);
    const ev = custom[0] as unknown as {
      name: string;
      value: Record<string, unknown>;
    };
    expect(ev.name).toBe(NEXUS_DELIVERY_STATUS_EVENT);
    expect(ev.value).toEqual({
      sessionId: "s_agy",
      kind: "pact_recorded",
      tier: "pact",
      state: "in_context",
      agentId: "a_agy",
      clientMessageId: "cmsg_pact_1",
      ts: 23456,
    });
    expect(mapped.bracket.openChannel).toBe("text");
  });
});
