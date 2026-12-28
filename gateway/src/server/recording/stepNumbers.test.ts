import { describe, expect, it } from "vitest";
import { acpToAguiEvents, newBracket } from "../agui/mapAgentUpdate";
import { messageToAguiEvents } from "../agui/mapMessage";
import { attachStepNumbersToHistoryPage } from "./activeBranch";

describe("Gateway step number propagation (live stream + PACT history)", () => {
  it("forwards stepNumber, stepId, turnId, helperId, and parentTurnId onto live AG-UI stream events", () => {
    let bracket = newBracket();

    const userInputMapped = acpToAguiEvents(
      {
        type: "agent.update",
        sessionId: "s_1",
        kind: "user_input",
        data: {
          clientMessageId: "cm_1",
          text: "run check",
          stepNumber: 1,
          stepId: "step_a",
          turnId: "turn_1",
        },
      },
      bracket,
    );
    bracket = userInputMapped.bracket;
    expect(userInputMapped.events.length).toBeGreaterThan(0);
    for (const ev of userInputMapped.events) {
      const rec = ev as unknown as Record<string, unknown>;
      expect(rec.stepNumber).toBe(1);
      expect(rec.stepId).toBe("step_a");
      expect(rec.turnId).toBe("turn_1");
    }

    const toolCallMapped = acpToAguiEvents(
      {
        type: "agent.update",
        sessionId: "s_1",
        kind: "tool_call",
        data: {
          id: "call_1",
          tool: "Read",
          status: "completed",
          stepNumber: 2,
          stepId: "step_b",
          turnId: "turn_1",
          helperId: "helper_sub_1",
          parentTurnId: "turn_1",
        },
      },
      bracket,
    );
    expect(toolCallMapped.events.length).toBeGreaterThan(0);
    for (const ev of toolCallMapped.events) {
      const rec = ev as unknown as Record<string, unknown>;
      expect(rec.stepNumber).toBe(2);
      expect(rec.stepId).toBe("step_b");
      expect(rec.helperId).toBe("helper_sub_1");
      expect(rec.parentTurnId).toBe("turn_1");
    }
  });

  it("forwards stepNumber and stepId onto mapped bus messages", () => {
    const events = messageToAguiEvents(
      {
        id: "m_1",
        from: "helper",
        body: "ready",
        createdAt: 1000,
        stepNumber: 7,
        stepId: "step_bus_7",
        turnId: "m_1",
      } as never,
      "operator",
    );
    expect(events.length).toBe(3);
    for (const ev of events) {
      const rec = ev as unknown as Record<string, unknown>;
      expect(rec.stepNumber).toBe(7);
      expect(rec.stepId).toBe("step_bus_7");
      expect(rec.turnId).toBe("m_1");
    }
  });

  it("preserves live stepNumber/stepId on recorded PACT history and deterministically numbers legacy unnumbered pages", () => {
    const page = {
      records: [
        {
          branch_id: "main",
          revision: 1,
          ordinal: 0,
          record: {
            payload: {
              event: {
                document: {
                  kind: "user_input",
                  data: { text: "legacy prompt" },
                },
              },
            },
          },
        },
        {
          branch_id: "main",
          revision: 1,
          ordinal: 1,
          record: {
            payload: {
              event: {
                document: {
                  kind: "text",
                  data: { text: "legacy reply" },
                },
              },
            },
          },
        },
        {
          branch_id: "main",
          revision: 2,
          ordinal: 0,
          record: {
            payload: {
              event: {
                document: {
                  kind: "tool_call",
                  data: {
                    id: "call_1",
                    stepNumber: 42,
                    stepId: "step_live_42",
                    turnId: "turn_9",
                  },
                },
              },
            },
          },
        },
      ],
    };

    const read1 = attachStepNumbersToHistoryPage(page);
    const read2 = attachStepNumbersToHistoryPage(page);
    expect(read1).toEqual(read2);

    const recs = read1.records as Array<Record<string, unknown>>;
    expect(recs[0]?.stepNumber).toBe(1);
    expect(recs[1]?.stepNumber).toBe(2);
    expect(recs[2]?.stepNumber).toBe(42);
    expect(recs[2]?.stepId).toBe("step_live_42");
    expect(recs[2]?.turnId).toBe("turn_9");
    // Original input page untouched (read-only)
    expect((page.records[0] as Record<string, unknown>).stepNumber).toBeUndefined();
  });
});
