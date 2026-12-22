import { EventType } from "@ag-ui/client";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vitest";

import {
  loadAgentSessionSnapshot,
  recordAgentSessionLiveEventSnapshot,
  resetLiveSessionSnapshotBuffersForTests,
} from "@server/agui/agentSessionProjection";
import {
  createDaemonPushAgentSessionRelay,
  type DaemonPushConnector,
} from "@server/agui/daemonPushRelay.mjs";
import { acpToAguiEvents, newBracket, type AgentUpdateEvent } from "@server/agui/mapAgentUpdate";
import { GatewayStreamDb } from "@server/store/streamDb";

describe("Gateway live chat frame createdAt propagation", () => {
  it("stamps each message's own createdAt on assistant text, reasoning, tool_call, and user_input frames", () => {
    const tUser = 1_766_295_200_000; // 30m in the past
    const tReason = 1_766_295_210_000;
    const tTool = 1_766_295_220_000;
    const tReply = 1_766_295_230_000;

    let bracket = newBracket();
    const emitted: Array<Record<string, unknown>> = [];

    const inputs: AgentUpdateEvent[] = [
      {
        type: "agent.update",
        sessionId: "s_alpha",
        kind: "user_input",
        data: { text: "seeded prompt", clientMessageId: "claude_user:p1:10", createdAt: tUser },
      },
      {
        type: "agent.update",
        sessionId: "s_alpha",
        kind: "thinking",
        data: { text: "checking", itemId: "think_1", createdAt: tReason },
      },
      {
        type: "agent.update",
        sessionId: "s_alpha",
        kind: "tool_call",
        data: { id: "tc_1", tool: "read_file", input: { path: "README.md" }, createdAt: tTool },
      },
      {
        type: "agent.update",
        sessionId: "s_alpha",
        kind: "text",
        data: { text: "seeded reply", itemId: "msg_1", createdAt: tReply },
      },
    ];

    for (const ev of inputs) {
      const res = acpToAguiEvents(ev, bracket);
      bracket = res.bracket;
      for (const frame of res.events) {
        emitted.push(frame as unknown as Record<string, unknown>);
      }
    }

    const userStart = emitted.find(
      (e) => e.type === EventType.TEXT_MESSAGE_START && e.role === "user",
    );
    const userContent = emitted.find(
      (e) => e.type === EventType.TEXT_MESSAGE_CONTENT && e.messageId === "claude_user:p1:10",
    );
    const reasonStart = emitted.find((e) => e.type === EventType.REASONING_MESSAGE_START);
    const toolStart = emitted.find((e) => e.type === EventType.TOOL_CALL_START);
    const assistantStart = emitted.find(
      (e) => e.type === EventType.TEXT_MESSAGE_START && e.role === "assistant",
    );
    const assistantContent = emitted.find(
      (e) => e.type === EventType.TEXT_MESSAGE_CONTENT && e.messageId === "msg_1",
    );

    expect(userStart?.createdAt).toBe(tUser);
    expect(userContent?.createdAt).toBe(tUser);
    expect(reasonStart?.createdAt).toBe(tReason);
    expect(toolStart?.createdAt).toBe(tTool);
    expect(assistantStart?.createdAt).toBe(tReply);
    expect(assistantContent?.createdAt).toBe(tReply);
  });

  it("parses ISO-8601 createdAt strings and omits createdAt when source has none", () => {
    const iso = "2026-12-21T05:33:00.000Z";
    const expectedMs = Date.parse(iso);

    const withIso = acpToAguiEvents(
      {
        type: "agent.update",
        sessionId: "s_alpha",
        kind: "text",
        data: { text: "hello", itemId: "m1", createdAt: iso },
      },
      newBracket(),
    );
    expect((withIso.events[0] as Record<string, unknown>).createdAt).toBe(expectedMs);

    const withoutTs = acpToAguiEvents(
      {
        type: "agent.update",
        sessionId: "s_alpha",
        kind: "text",
        data: { text: "plain", itemId: "m2" },
      },
      newBracket(),
    );
    expect("createdAt" in (withoutTs.events[0] as Record<string, unknown>)).toBe(false);
  });

  it("preserves first text createdAt across stream.db live turn snapshot replay", async () => {
    resetLiveSessionSnapshotBuffersForTests();
    const dir = mkdtempSync(join(tmpdir(), "gw-live-ts-"));
    const dbPath = join(dir, "stream.db");
    const db = new GatewayStreamDb({ dbPath });
    try {
      const tFirst = 1_766_295_200_000;
      const tLater = 1_766_295_250_000;
      const tWallNow = 1_766_299_000_000;

      recordAgentSessionLiveEventSnapshot(
        "s_snap",
        {
          type: "agent.update",
          sessionId: "s_snap",
          kind: "text",
          data: { text: "part1 ", streamEventId: 10, createdAt: tFirst },
        },
        { streamDb: db, daemonEpoch: "ep1", now: () => tWallNow },
      );
      recordAgentSessionLiveEventSnapshot(
        "s_snap",
        {
          type: "agent.update",
          sessionId: "s_snap",
          kind: "text",
          data: { text: "part2", streamEventId: 11, createdAt: tLater },
        },
        { streamDb: db, daemonEpoch: "ep1", now: () => tWallNow },
      );
      recordAgentSessionLiveEventSnapshot(
        "s_snap",
        {
          type: "agent.update",
          sessionId: "s_snap",
          kind: "turn_end",
          data: { streamEventId: 12 },
        },
        { streamDb: db, daemonEpoch: "ep1", now: () => tWallNow },
      );
      db.flushNow();

      const snap = await loadAgentSessionSnapshot("s_snap", "alpha", { streamDb: db });
      expect(snap.events).toHaveLength(1);
      expect((snap.events[0] as Record<string, unknown>).createdAt).toBe(tFirst);
    } finally {
      db.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("propagates createdAt through daemonPushRelay frames into agent.update events", () => {
    let onFrameRef: ((frame: unknown) => void) | undefined;
    const relay = createDaemonPushAgentSessionRelay("s_push", {
      connector: (() => ({
        ready: Promise.resolve(),
        subscribe: (_sub: unknown, handlers: { onFrame: (frame: unknown) => void }) => {
          onFrameRef = handlers.onFrame;
          return () => {};
        },
      })) as unknown as DaemonPushConnector,
    });
    const received: Array<Record<string, unknown>> = [];
    const handle = relay({
      onEvent: (ev) => {
        received.push(ev as unknown as Record<string, unknown>);
      },
    });

    onFrameRef?.({
      t: "agent.update",
      sessionId: "s_push",
      streamEventId: 42,
      kind: "user_input",
      createdAt: 1_766_295_200_000,
      data: { text: "from daemon push" },
    });
    handle.close();

    expect(received).toHaveLength(1);
    expect((received[0]!.data as Record<string, unknown>).createdAt).toBe(1_766_295_200_000);
  });
});
