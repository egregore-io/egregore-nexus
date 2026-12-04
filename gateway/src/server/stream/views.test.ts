import { describe, expect, it } from "vitest";

import { EventType } from "@ag-ui/client";
import { AguiSessionView } from "./aguiView";
import { nexusView } from "./nexusView";
import { terminalView } from "./terminalView";
import { encodeCursor, type SessionFanoutFrame } from "./sessionFanout";

describe("agent-session views", () => {
  it("keeps semantic text identical in Nexus and AG-UI and isolates terminal bytes", () => {
    const projector = new AguiSessionView("s_alpha");
    const frames = [agent(1, "hello "), agent(2, "world")];
    const nexusText = frames.map((frame) => {
      const view = nexusView(frame)!;
      return String((view.event as { data: { text: string } }).data.text);
    }).join("");
    const aguiEvents = frames.flatMap((frame) => projector.project(frame)?.events ?? []);
    const aguiText = aguiEvents
      .filter((event) => event.type === EventType.TEXT_MESSAGE_CONTENT)
      .map((event) => String((event as unknown as { delta: string }).delta)).join("");
    expect(nexusText).toBe("hello world");
    expect(aguiText).toBe(nexusText);

    const raw: SessionFanoutFrame = {
      lane: "terminal", epoch: "epoch", id: 3, cursor: encodeCursor("epoch", 3),
      chunkBase64: "YW5zaQ==", encoding: "base64",
    };
    expect(nexusView(raw)).toBeNull();
    expect(projector.project(raw)).toBeNull();
    expect(terminalView(raw)).toMatchObject({ chunkBase64: "YW5zaQ==" });
  });

  it("suppresses duplicate raw terminal errors by (epoch, streamEventId) while preserving distinct equal-payload errors", () => {
    const projector = new AguiSessionView("s_alpha");
    const errFrame = (id: number, epoch = "boot-a"): SessionFanoutFrame => ({
      lane: "agent",
      epoch,
      id,
      cursor: encodeCursor(epoch, id),
      event: {
        type: "agent.update",
        sessionId: "s_alpha",
        kind: "turn_end",
        data: { outcome: "error", reason: "native_error", message: "same error", code: -32042, streamEventId: id },
      },
    });

    const first = [
      ...(projector.project(agent(10, "partial"))?.events ?? []),
      ...(projector.project(errFrame(12))?.events ?? []),
    ];
    expect(first.filter((e) => e.type === EventType.RUN_ERROR)).toHaveLength(1);
    expect(first.find((e) => e.type === EventType.RUN_ERROR)).toMatchObject({
      runId: "turn_s_alpha_10",
      streamEventId: 12,
      code: -32042,
      message: "same error",
    });

    // Exact duplicate raw terminal must not synthesize a second error run.
    const dup = projector.project(errFrame(12))?.events ?? [];
    expect(dup).toEqual([]);

    // Distinct occurrence with identical payload must still emit as a second error run.
    const second = projector.project(errFrame(22))?.events ?? [];
    expect(second.filter((e) => e.type === EventType.RUN_ERROR)).toHaveLength(1);
    expect(second.find((e) => e.type === EventType.RUN_ERROR)).toMatchObject({
      runId: "turn_s_alpha_22",
      streamEventId: 22,
      code: -32042,
      message: "same error",
    });

    // Same numeric streamEventId in a new daemon boot epoch is a distinct occurrence.
    const nextBoot = projector.project(errFrame(12, "boot-b"))?.events ?? [];
    expect(nextBoot.filter((e) => e.type === EventType.RUN_ERROR)).toHaveLength(1);
  });
});

function agent(id: number, text: string): SessionFanoutFrame {
  return {
    lane: "agent", epoch: "epoch", id, cursor: encodeCursor("epoch", id),
    event: { type: "agent.update", sessionId: "s_alpha", kind: "text", data: { text, itemId: "answer" } },
  };
}
