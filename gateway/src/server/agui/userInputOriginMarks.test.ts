import { describe, expect, it } from "vitest";
import { acpToAguiEvents, newBracket } from "./mapAgentUpdate";
import { newConversationState, reduceAguiEvents } from "../../modules/pane/aguiConversation";

describe("user_input row origin marks propagation across AG-UI and pane state", () => {
  it("forwards turnOrigin, isMeta, and wakeupSource from agent.update onto AG-UI events and renders as a system row rather than operator bubble", () => {
    const { events } = acpToAguiEvents(
      {
        type: "agent.update",
        sessionId: "s_sched",
        kind: "user_input",
        data: {
          text: "Check the build queue and report back",
          clientMessageId: "claude_user:prompt-sched-1:42",
          turnOrigin: "by_itself",
          isMeta: true,
          wakeupSource: "scheduled",
        },
      },
      newBracket(),
    );

    expect(events.length).toBeGreaterThanOrEqual(3);
    const start = events[0] as Record<string, unknown>;
    expect(start.turnOrigin).toBe("by_itself");
    expect(start.isMeta).toBe(true);
    expect(start.wakeupSource).toBe("scheduled");

    let state = newConversationState(
      { who: "agent", glyph: "A", chip: "agent" },
      { who: "Owner", glyph: "O" },
    );
    for (const ev of events) {
      state = reduceAguiEvents(state, ev);
    }
    expect(state.messages).toHaveLength(1);
    const row = state.messages[0]!;
    expect(row.isYou).toBeFalsy();
    expect(row.chip).toBe("notification");
    expect(row.system?.kind).toBe("notification");
  });

  it("keeps ordinary human prompts without non-human origin marks as operator rows", () => {
    const { events } = acpToAguiEvents(
      {
        type: "agent.update",
        sessionId: "s_human",
        kind: "user_input",
        data: {
          text: "What is the status?",
          clientMessageId: "claude_user:prompt-human-1:88",
        },
      },
      newBracket(),
    );

    const start = events[0] as Record<string, unknown>;
    expect(start.turnOrigin).toBeUndefined();
    expect(start.isMeta).toBeUndefined();
    expect(start.wakeupSource).toBeUndefined();

    let state = newConversationState(
      { who: "agent", glyph: "A", chip: "agent" },
      { who: "Owner", glyph: "O" },
    );
    for (const ev of events) {
      state = reduceAguiEvents(state, ev);
    }
    expect(state.messages).toHaveLength(1);
    const row = state.messages[0]!;
    expect(row.isYou).toBe(true);
    expect(row.chip).toBe("you");
    expect(row.system).toBeUndefined();
  });
});
