import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vitest";

import {
  createMaterializedTurnRelay,
  loadAgentSessionSnapshot,
  recordAgentSessionLiveEventSnapshot,
  resetLiveSessionSnapshotBuffersForTests,
} from "./agentSessionProjection";
import { acpToAguiEvents, closeRun, newBracket } from "./mapAgentUpdate";
import { GatewayStreamDb } from "../store/streamDb";

describe("one id and its aliases, live and saved", () => {
  const update = (kind: string, data: Record<string, unknown>) =>
    ({ type: "agent.update", sessionId: "s_ids", kind, data }) as never;
  // An answer interrupted by a prompt, a second answer, and a later copy of the first.
  const turn = [
    update("user_input", { text: "hello", clientMessageId: "lens:1", aliases: ["claude_user:p:7"], streamEventId: 1 }),
    update("text", { text: "Part", itemId: "hook-A", streamEventId: 2, createdAt: 1002 }),
    update("text", { text: "ly.", itemId: "hook-A", streamEventId: 3, createdAt: 1003 }),
    update("text", { text: "Next.", itemId: "hook-B", streamEventId: 4, createdAt: 1004 }),
    update("text", { text: "", itemId: "hook-A", aliases: ["model-A"], streamEventId: 5 }),
  ];
  const end = update("turn_end", { streamEventId: 6 });
  const late = update("text", { text: "", itemId: "hook-B", aliases: ["model-B"], streamEventId: 7 });

  const project = (events: never[]) => {
    let bracket = newBracket();
    const out: Array<Record<string, unknown>> = [];
    for (const event of events) {
      if ((event as { kind: string }).kind === "turn_end") continue;
      const mapped = acpToAguiEvents(event, bracket);
      bracket = mapped.bracket;
      out.push(...(mapped.events as unknown as Array<Record<string, unknown>>));
    }
    out.push(...(closeRun(bracket) as unknown as Array<Record<string, unknown>>));
    return out;
  };
  const answers = (events: Array<Record<string, unknown>>) => {
    const byId: Record<string, { text: string; aliases: unknown[] }> = {};
    let role: unknown;
    for (const event of events) {
      const id = String(event.messageId);
      if (event.type === "TEXT_MESSAGE_START") {
        role = event.role;
        if (role === "user") continue;
        byId[id] ??= { text: "", aliases: [] };
        if (Array.isArray(event.aliases)) byId[id].aliases.push(...event.aliases);
      } else if (event.type === "TEXT_MESSAGE_CONTENT" && role !== "user") {
        byId[id]!.text += String(event.delta);
      }
    }
    return byId;
  };

  it("keeps them in the snapshot, over a restart, and in the replay for a silent stream", async () => {
    resetLiveSessionSnapshotBuffersForTests();
    const dir = mkdtempSync(join(tmpdir(), "nexus-session-ids-"));
    const dbPath = join(dir, "stream.db");
    let streamDb = new GatewayStreamDb({ dbPath });
    try {
      const live = [...turn, end];
      for (const event of live) {
        recordAgentSessionLiveEventSnapshot("s_ids", event, { streamDb, daemonEpoch: "boot-1" });
      }
      const load = async (historyTurns?: number) =>
        (await loadAgentSessionSnapshot("s_ids", "worker", { streamDb, historyTurns })).events as
          unknown as Array<Record<string, unknown>>;
      streamDb.flushNow();
      expect(answers(await load())).toEqual({
        "hook-A": { text: "Partly.", aliases: ["model-A"] },
        "hook-B": { text: "Next.", aliases: [] },
      });
      expect(answers(await load())).toEqual(answers(project(live)));

      // A copy read after the turn has ended.
      recordAgentSessionLiveEventSnapshot("s_ids", late, { streamDb, daemonEpoch: "boot-1" });
      streamDb.flushNow();
      await streamDb.close();
      resetLiveSessionSnapshotBuffersForTests();
      streamDb = new GatewayStreamDb({ dbPath });
      const expected = answers(project([...live, late]));
      expect(expected["hook-B"]).toEqual({ text: "Next.", aliases: ["model-B"] });
      expect(answers(await load())).toEqual(expected);
      expect(answers(await load(1))).toEqual(expected);

      const replayed: never[] = [];
      const relay = createMaterializedTurnRelay("s_ids", { streamDb, includeLivePush: false })({
        onEvent: (event) => {
          replayed.push(event as never);
        },
      });
      relay.close();
      expect(answers(project(replayed))).toEqual(expected);
    } finally {
      await streamDb.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
