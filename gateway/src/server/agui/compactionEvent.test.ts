// T-395: a daemon `compaction` agent.update becomes AG-UI CUSTOM `nexus.compaction` with only the
// known keyed fields and the stream's own session, outside any open text block.
import { EventType } from "@ag-ui/client";
import { describe, expect, it } from "vitest";
import { acpToAguiEvents, newBracket, NEXUS_COMPACTION_EVENT, type AgentUpdateEvent } from "@server/agui/mapAgentUpdate";

const update = (kind: string, data: Record<string, unknown>): AgentUpdateEvent =>
  ({ type: "agent.update", sessionId: "s_lane", kind, data }) as unknown as AgentUpdateEvent;

describe("compaction agent.update", () => {
  it("maps to one CUSTOM nexus.compaction carrying the keyed fields and the lane's session", () => {
    const { events } = acpToAguiEvents(
      update("compaction", {
        operationId: "cc-1", phase: "ended", source: "claude-hook", trigger: "manual",
        startedAt: 1, endedAt: 9, durationMs: 8, preTokens: 900, postTokens: 100,
        summary: "Condensed history for resumed context",
        sessionId: "s_foreign", unknownExtra: "not forwarded",
      }),
      newBracket(),
    );
    const custom = events.filter((e) => e.type === EventType.CUSTOM);
    expect(custom).toHaveLength(1);
    const ev = custom[0] as unknown as { name: string; value: Record<string, unknown> };
    expect(ev.name).toBe(NEXUS_COMPACTION_EVENT);
    expect(ev.value).toEqual({
      sessionId: "s_lane", operationId: "cc-1", phase: "ended", source: "claude-hook", trigger: "manual",
      startedAt: 1, endedAt: 9, durationMs: 8, preTokens: 900, postTokens: 100,
      summary: "Condensed history for resumed context",
    });
  });

  it("carries a cleared episode's refusal detail", () => {
    const { events } = acpToAguiEvents(
      update("compaction", {
        operationId: "cc-3", phase: "cleared", source: "claude-hook", trigger: "manual",
        startedAt: 1, endedAt: 2, detail: "Not enough messages to compact.",
      }),
      newBracket(),
    );
    const ev = events.find((e) => e.type === EventType.CUSTOM) as unknown as { value: Record<string, unknown> };
    expect(ev.value).toEqual({
      sessionId: "s_lane", operationId: "cc-3", phase: "cleared", source: "claude-hook", trigger: "manual",
      startedAt: 1, endedAt: 2, detail: "Not enough messages to compact.",
    });
  });

  it("does not close an open text message", () => {
    let bracket = newBracket();
    ({ bracket } = acpToAguiEvents(update("text", { text: "hello" }), bracket));
    const { events } = acpToAguiEvents(
      update("compaction", { operationId: "cc-2", phase: "started", source: "claude-hook" }),
      bracket,
    );
    expect(events.map((e) => e.type)).toEqual([EventType.CUSTOM]);
  });

  it("ignores legacy Claude thinking status=='compaction' markers without leaking brackets or undefined messageId", () => {
    let bracket = newBracket();
    const standalone = acpToAguiEvents(
      update("thinking", {
        text: "",
        status: "compaction",
        phase: "started",
        trigger: "auto",
        summary: null,
      }),
      bracket,
    );
    expect(standalone.events).toEqual([]);
    expect(standalone.bracket.openChannel).toBeNull();
    expect(standalone.bracket.messageId).toBeNull();

    // Mid-stream text block stays open across a legacy compaction marker.
    ({ bracket } = acpToAguiEvents(update("text", { text: "before", itemId: "claude_msg_1" }), bracket));
    const midStream = acpToAguiEvents(
      update("thinking", {
        text: "",
        status: "compaction",
        phase: "completed",
        trigger: "manual",
        summary: "compacted",
      }),
      bracket,
    );
    expect(midStream.events).toEqual([]);
    expect(midStream.bracket.openChannel).toBe("text");
    expect(midStream.bracket.messageId).toBe("claude_msg_1");
  });
});
