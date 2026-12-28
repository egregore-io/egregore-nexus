import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vitest";

import { loadAgentSessionSnapshot } from "./agentSessionProjection";
import { GatewayStreamDb } from "../store/streamDb";

async function projectRows(rows: Array<Record<string, unknown>>, historyTurns?: number) {
  const dir = mkdtempSync(join(tmpdir(), "nexus-session-proj-"));
  const streamDb = new GatewayStreamDb({ dbPath: join(dir, "stream.db") });
  try {
    streamDb.enqueueSnapshot({
      sessionId: "s_proj",
      agentId: null,
      daemonEpoch: "boot-proj",
      lastSeq: 50,
      updatedAt: 2001,
      snapshotJson: JSON.stringify({ rows }),
    });
    await streamDb.flushNow();
    return await loadAgentSessionSnapshot("s_proj", "worker", {
      streamDb,
      ...(historyTurns !== undefined ? { historyTurns } : {}),
    });
  } finally {
    await streamDb.close();
    rmSync(dir, { recursive: true, force: true });
  }
}

describe("agentSessionProjection live snapshot mapping", () => {
  it("maps turn_error to RUN_ERROR, emits unresolved_text_pairing commands, preserves user_input provenance and itemId, and assigns distinct generated message IDs", async () => {
    const snap = await projectRows([
      {
        id: "m_u1",
        sessionId: "s_proj",
        turnId: "turn_1",
        ordinal: 0,
        role: "user",
        contentJson: JSON.stringify({
          schema: 1,
          blocks: [
            {
              type: "text",
              text: "check status",
              createdAt: 1001,
              clientMessageId: "cm_1",
              source: "operator",
              name: "owner",
              kind: "human",
              harness: "claude",
              runtimeId: "rt_1",
              parentUuid: "pu_1",
            },
          ],
        }),
        firstStreamEventId: 1,
        createdAt: 1001,
        turnFirstStreamEventId: 1,
        turnLastStreamEventId: 10,
      },
      {
        id: "m_a1",
        sessionId: "s_proj",
        turnId: "turn_1",
        ordinal: 1,
        role: "assistant",
        contentJson: JSON.stringify({
          schema: 1,
          blocks: [
            { type: "thinking", text: "planning", itemId: "item_think_1", createdAt: 1002 },
            { type: "text", text: "first reply", itemId: "item_text_1", createdAt: 1003 },
            { type: "text", text: "second reply", createdAt: 1004 },
            { type: "turn_error", message: "provider failed", reason: "rate_limit", code: 429, streamEventId: 9 },
          ],
          metadata: {
            records: [
              {
                status: "unresolved_text_pairing",
                resolution: "split_candidates",
                candidateOrigins: ["pty", "transcript"],
                streamEventId: 8,
              },
            ],
          },
        }),
        firstStreamEventId: 2,
        createdAt: 1002,
        turnFirstStreamEventId: 1,
        turnLastStreamEventId: 10,
      },
      {
        id: "m_a2",
        sessionId: "s_proj",
        turnId: "turn_2",
        ordinal: 0,
        role: "assistant",
        contentJson: JSON.stringify({
          schema: 1,
          blocks: [{ type: "text", text: "next turn text", createdAt: 2001 }],
        }),
        firstStreamEventId: 11,
        createdAt: 2001,
        turnFirstStreamEventId: 11,
        turnLastStreamEventId: 12,
      },
    ]);

    const events = snap.events as Array<Record<string, unknown>>;

    // 1. user_input provenance preserved on user-role TEXT_MESSAGE_START / CONTENT events.
    const userStart = events.find((e) => e.type === "TEXT_MESSAGE_START" && e.role === "user");
    expect(userStart).toMatchObject({
      type: "TEXT_MESSAGE_START",
      role: "user",
      messageId: "cm_1",
      source: "operator",
      name: "owner",
      kind: "human",
      harness: "claude",
      runtimeId: "rt_1",
    });

    // 2. turn_error maps to RUN_ERROR with message/code.
    const runError = events.find((e) => e.type === "RUN_ERROR");
    expect(runError).toMatchObject({
      type: "RUN_ERROR",
      message: "provider failed",
      code: 429,
    });

    // 3. unresolved_text_pairing metadata record emits CUSTOM nexus.unresolved_text_pairing event.
    const unresolved = events.find(
      (e) =>
        e.type === "CUSTOM"
        && (e.value as Record<string, unknown> | undefined)?.status === "unresolved_text_pairing",
    );
    expect(unresolved?.value).toMatchObject({
      status: "unresolved_text_pairing",
      resolution: "split_candidates",
      candidateOrigins: ["pty", "transcript"],
    });

    // 4. itemId preserved on assistant text starts and generated message IDs are distinct across turns/blocks.
    const assistantStarts = events.filter((e) => e.type === "TEXT_MESSAGE_START" && e.role !== "user");
    expect(assistantStarts.length).toBeGreaterThanOrEqual(2);
    const messageIds = assistantStarts.map((e) => String(e.messageId));
    expect(new Set(messageIds).size).toBe(messageIds.length);
    expect(assistantStarts.some((e) => e.messageId === "item_text_1" || e.itemId === "item_text_1")).toBe(true);
  });
});
