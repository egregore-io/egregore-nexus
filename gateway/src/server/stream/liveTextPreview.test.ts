// @vitest-environment node
import { describe, expect, it } from "vitest";

import { SessionFanoutHub, encodeCursor, type SessionFanoutFrame } from "./sessionFanout";
import { handleSessionEvents } from "./sessionEvents";
import { handle, type ApiDeps } from "../api/router";
import { Kind, Locality, Tier } from "@shared/types";

async function readChunks(
  res: Response,
  count: number,
  abort: AbortController,
): Promise<Array<Record<string, unknown>>> {
  const reader = res.body!.getReader();
  const dec = new TextDecoder();
  let buf = "";
  const events: Array<Record<string, unknown>> = [];
  try {
    while (events.length < count) {
      const { value, done } = await reader.read();
      if (done) break;
      buf += dec.decode(value, { stream: true });
      const parts = buf.split("\n\n");
      buf = parts.pop() ?? "";
      for (const part of parts) {
        const line = part.trim();
        if (line.startsWith("data:")) {
          events.push(JSON.parse(line.slice(5).trim()));
        }
      }
    }
  } finally {
    abort.abort();
    await reader.cancel().catch(() => {});
  }
  return events;
}

describe("headed-Claude live text preview stream contract", () => {
  it("delivers opt-in previews with zero cursor/epoch/streamEventId, swaps atomically on canonical_text, and keeps non-opted clients & replay ring clean", async () => {
    let pushFrame: ((frame: SessionFanoutFrame) => void) | undefined;
    const hub = new SessionFanoutHub((_sessionId, handlers) => {
      pushFrame = handlers.onFrame;
      return {
        ready: Promise.resolve(),
        daemonBootId: () => "boot_1",
        close() {},
      };
    });

    const acOptIn = new AbortController();
    const acLegacy = new AbortController();
    const resOptIn = handleSessionEvents(
      new Request("http://localhost/api/v1/agent-sessions/s_1/events?view=agui&preview=1&agentId=a_1", {
        signal: acOptIn.signal,
      }),
      "s_1",
      { fanout: hub, heartbeatIntervalMs: 60_000 },
    );
    const resLegacy = handleSessionEvents(
      new Request("http://localhost/api/v1/agent-sessions/s_1/events?view=agui&agentId=a_1", {
        signal: acLegacy.signal,
      }),
      "s_1",
      { fanout: hub, heartbeatIntervalMs: 60_000 },
    );

    // Wait one tick so both subscribers finish `ready`.
    await new Promise((r) => setTimeout(r, 10));

    const optInPromise = readChunks(resOptIn, 11, acOptIn);
    // Keep a third durable-only subscriber open until after the late-join replay check so the
    // hub retains the session ring.
    const acKeepAlive = new AbortController();
    const resKeepAlive = handleSessionEvents(
      new Request("http://localhost/api/v1/agent-sessions/s_1/events?view=nexus", {
        signal: acKeepAlive.signal,
      }),
      "s_1",
      { fanout: hub, heartbeatIntervalMs: 60_000 },
    );
    void resKeepAlive;
    await new Promise((r) => setTimeout(r, 10));
    const legacyPromise = readChunks(resLegacy, 6, acLegacy);

    // 1. Stream two preview deltas (first with emoji, second at Unicode code-point offset 4).
    pushFrame!({
      lane: "preview",
      kind: "text_preview",
      sessionId: "s_1",
      agentId: "a_1",
      previewId: "msg_p1",
      seq: 0,
      offset: 0,
      delta: "Hi 🚀",
      done: false,
    });
    pushFrame!({
      lane: "preview",
      kind: "text_preview",
      sessionId: "s_1",
      agentId: "a_1",
      previewId: "msg_p1",
      seq: 1,
      offset: 4,
      delta: " checking",
      done: false,
    });

    // 2. A tool_call arrives: must NOT clear msg_p1 yet!
    pushFrame!({
      lane: "agent",
      epoch: "boot_1",
      id: 1,
      cursor: encodeCursor("boot_1", 1),
      event: {
        type: "agent.update",
        sessionId: "s_1",
        kind: "tool_call",
        data: { id: "tc_1", tool: "Bash", status: "in_progress", streamEventId: 1 },
      } as any,
    });

    // 3. A NEW previewId starts before canonical text arrived for msg_p1 -> emits tool_call clear for msg_p1, then msg_p2.
    pushFrame!({
      lane: "preview",
      kind: "text_preview",
      sessionId: "s_1",
      agentId: "a_1",
      previewId: "msg_p2",
      seq: 0,
      offset: 0,
      delta: "Final answer",
      done: true,
    });

    // 4. Canonical text arrives -> emits TEXT_MESSAGE_START + TEXT_MESSAGE_CONTENT + ephemeral clear(canonical_text, messageId) in same flush!
    pushFrame!({
      lane: "agent",
      epoch: "boot_1",
      id: 2,
      cursor: encodeCursor("boot_1", 2),
      event: {
        type: "agent.update",
        sessionId: "s_1",
        kind: "text",
        data: { itemId: "item_real_2", text: "Final answer", streamEventId: 2 },
      } as any,
    });

    // 5. Turn end closes the run.
    pushFrame!({
      lane: "agent",
      epoch: "boot_1",
      id: 3,
      cursor: encodeCursor("boot_1", 3),
      event: {
        type: "agent.update",
        sessionId: "s_1",
        kind: "turn_end",
        data: { streamEventId: 3 },
      } as any,
    });

    const [optInEvents, legacyEvents] = await Promise.all([optInPromise, legacyPromise]);

    // Legacy client without ?preview=1 NEVER receives any preview or preview_clear event.
    expect(
      legacyEvents.some(
        (ev) => ev.name === "nexus.text_preview" || ev.name === "nexus.text_preview_clear",
      ),
    ).toBe(false);

    // Opt-in client receives exact preview sequence, tool_call clear on msg_p2 start, and canonical_text clear with matching messageId.
    const previews = optInEvents.filter((ev) => ev.name === "nexus.text_preview");
    const clears = optInEvents.filter((ev) => ev.name === "nexus.text_preview_clear");
    expect(previews).toHaveLength(3);
    expect(previews[0]!.value).toEqual({
      sessionId: "s_1",
      agentId: "a_1",
      previewId: "msg_p1",
      seq: 0,
      offset: 0,
      delta: "Hi 🚀",
      done: false,
    });
    expect(previews[1]!.value).toEqual({
      sessionId: "s_1",
      agentId: "a_1",
      previewId: "msg_p1",
      seq: 1,
      offset: 4,
      delta: " checking",
      done: false,
    });
    expect(clears).toHaveLength(2);
    expect(clears[0]!.value).toEqual({
      sessionId: "s_1",
      agentId: "a_1",
      previewId: "msg_p1",
      reason: "tool_call",
    });
    expect(clears[1]!.value).toEqual({
      sessionId: "s_1",
      agentId: "a_1",
      previewId: "msg_p2",
      reason: "canonical_text",
      messageId: "item_real_2",
    });

    // Condition 2: ZERO cursor, epoch, or streamEventId on every preview / preview_clear event!
    for (const ev of [...previews, ...clears]) {
      expect(ev.cursor).toBeUndefined();
      expect(ev.epoch).toBeUndefined();
      expect(ev.streamEventId).toBeUndefined();
    }

    // Condition 2b: Replay ring NEVER contains preview frames (a late joiner only gets durable frames 1..3).
    const acLate = new AbortController();
    const resLate = handleSessionEvents(
      new Request("http://localhost/api/v1/agent-sessions/s_1/events?view=agui&preview=1&agentId=a_1", {
        signal: acLate.signal,
      }),
      "s_1",
      { fanout: hub, heartbeatIntervalMs: 60_000 },
    );
    const lateEvents = await readChunks(resLate, 6, acLate);
    expect(
      lateEvents.some(
        (ev) => ev.name === "nexus.text_preview" || ev.name === "nexus.text_preview_clear",
      ),
    ).toBe(false);

    acKeepAlive.abort();
    hub.close();
  });

  it("advertises liveTextPreview capability on GET /api/v1/capabilities", async () => {
    const deps: ApiDeps = {
      db: () => {
        throw new Error("not used");
      },
      commands: {} as any,
    };
    const res = await handle(
      {
        method: "GET",
        path: "/api/v1/capabilities",
        query: {},
        headers: {},
        caller: {
          name: "owner",
          project: "default",
          kind: Kind.Human,
          locality: Locality.Local,
          tier: Tier.Admin,
          scopes: ["admin:*"],
        },
      },
      deps,
    );
    expect(res.status).toBe(200);
    const surfaces = (res.body as any).protocol.surfaces;
    expect(surfaces.liveTextPreview).toEqual({
      version: 1,
      queryParam: "preview",
      offsetUnit: "code_points",
      events: ["nexus.text_preview", "nexus.text_preview_clear"],
    });
  });
});
