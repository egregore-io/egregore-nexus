import { createClient, type Client } from "@libsql/client";
import { EventType } from "@ag-ui/client";
import { describe, expect, it } from "vitest";

import {
  createMaterializedTurnRelay,
  loadAgentSessionSnapshot,
  materializedCursorForStreamAfter,
} from "@server/agui/agentSessionProjection";
import type { WsEvent } from "@shared/types";
import {
  acpToAguiEvents,
  closeRun,
  NEXUS_COMMANDS_EVENT,
  NEXUS_UNRESOLVED_TEXT_PAIRING_EVENT,
  newBracket,
} from "@server/agui/mapAgentUpdate";

async function createStore(): Promise<Client> {
  const db = createClient({ url: ":memory:" });
  await db.batch([
    `CREATE TABLE agent_session_turns (
      id TEXT PRIMARY KEY,
      session_id TEXT NOT NULL,
      status TEXT NOT NULL,
      first_stream_event_id INTEGER NOT NULL,
      last_stream_event_id INTEGER NOT NULL,
      started_at INTEGER NOT NULL,
      updated_at INTEGER NOT NULL,
      finalized_at INTEGER
    )`,
    `CREATE TABLE agent_session_messages (
      id TEXT PRIMARY KEY,
      session_id TEXT NOT NULL,
      turn_id TEXT NOT NULL,
      ordinal INTEGER NOT NULL,
      role TEXT NOT NULL,
      author TEXT,
      content_json TEXT NOT NULL,
      status TEXT NOT NULL,
      first_stream_event_id INTEGER NOT NULL,
      last_stream_event_id INTEGER NOT NULL,
      created_at INTEGER NOT NULL,
      updated_at INTEGER NOT NULL,
      finalized_at INTEGER,
      UNIQUE(turn_id, ordinal)
    )`,
  ]);
  return db;
}

function types(events: Array<Record<string, unknown>>): string[] {
  return events.map((ev) => String(ev.type));
}

async function waitFor(
  predicate: () => boolean,
  timeoutMs = 200,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
  throw new Error("timed out waiting for predicate");
}

describe("agent session materialized projection", () => {
  it.each(["assistant", "user"])("keeps every materialized %s block distinct with stable snapshot and relay identities", async (role) => {
    const db = await createStore();
    await db.batch([
      {sql:"INSERT INTO agent_session_turns VALUES (?, ?, ?, ?, ?, ?, ?, ?)", args:["turn_blocks","s_blocks","final",10,18,100,120,120]},
      {sql:"INSERT INTO agent_session_messages VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", args:[
        "row_blocks","s_blocks","turn_blocks",0,role,null,
        JSON.stringify({schema:1,blocks:[{type:"text",text:"equal"},
          {type:"tool_call",id:"call",tool:"bash",status:"completed",output:"ok"},
          {type:"text",text:"equal"},{type:"text",text:"adjacent"},
          {type:"text",itemId:"native_exact",clientMessageId:"native_exact",text:"native"}]}),"final",10,18,100,119,120,
      ]},
    ]);
    const snapshot = await loadAgentSessionSnapshot("s_blocks","blocks",{client:db});
    const contents = (snapshot.events as Array<Record<string,unknown>>).filter(e=>e.type===EventType.TEXT_MESSAGE_CONTENT);
    expect(contents.map(e=>e.delta)).toEqual(["equal","equal","adjacent","native"]);
    expect(new Set(contents.map(e=>e.messageId)).size).toBe(4);
    expect(contents[3]?.messageId).toBe("native_exact");
    for (const ev of contents) {
      expect(ev.nexusMessageOrigin).toBeUndefined();
    }
    const again = await loadAgentSessionSnapshot("s_blocks","blocks",{client:db});
    expect(again.events).toEqual(snapshot.events);
    let bracket = newBracket();
    const replay: Array<Record<string,unknown>> = [];
    const handle = createMaterializedTurnRelay("s_blocks",{client:db,pollMs:5})({
      onEvent(event) {
        if(event.type!=="agent.update") return;
        const mapped=acpToAguiEvents(event,bracket); bracket=mapped.bracket;
        replay.push(...mapped.events as unknown as Array<Record<string,unknown>>);
      },
    });
    try {
      await waitFor(()=>replay.filter(e=>e.type===EventType.TEXT_MESSAGE_CONTENT).length===4);
      expect(replay.filter(e=>e.type===EventType.TEXT_MESSAGE_CONTENT)).toEqual(contents);
    } finally { handle.close(); db.close(); }
  });

  it("preserves producer itemId on materialized thinking and text blocks", async () => {
    const db = await createStore();
    try {
      await db.batch([
        { sql: "INSERT INTO agent_session_turns VALUES (?, ?, ?, ?, ?, ?, ?, ?)", args: ["turn_think", "s_think", "final", 1, 3, 100, 120, 120] },
        {
          sql: "INSERT INTO agent_session_messages VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
          args: [
            "row_think", "s_think", "turn_think", 0, "assistant", null,
            JSON.stringify({
              schema: 1,
              blocks: [
                { type: "thinking", itemId: "acp_thought_abc", text: "pondering" },
                { type: "text", itemId: "acp_msg_xyz", text: "answer" },
              ],
            }),
            "final", 1, 3, 100, 119, 120,
          ],
        },
      ]);
      const snapshot = await loadAgentSessionSnapshot("s_think", "think", { client: db });
      const events = snapshot.events as Array<Record<string, unknown>>;
      const reasoning = events.filter((e) => e.type === EventType.REASONING_MESSAGE_CONTENT);
      const text = events.filter((e) => e.type === EventType.TEXT_MESSAGE_CONTENT);
      expect(reasoning).toHaveLength(1);
      expect(reasoning[0]?.messageId).toBe("acp_thought_abc");
      expect(reasoning[0]?.nexusMessageOrigin).toBeUndefined();
      expect(text).toHaveLength(1);
      expect(text[0]?.messageId).toBe("acp_msg_xyz");
      expect(text[0]?.nexusMessageOrigin).toBeUndefined();
    } finally {
      db.close();
    }
  });

  it("replays authenticated human provenance from durable user_input blocks", async () => {
    const db = await createStore();
    await db.batch([
      {
        sql:
          "INSERT INTO agent_session_turns (id, session_id, status, first_stream_event_id, " +
          "last_stream_event_id, started_at, updated_at, finalized_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        args: ["turn_human", "s_ben", "final", 1, 2, 100, 120, 120],
      },
      {
        sql:
          "INSERT INTO agent_session_messages (id, session_id, turn_id, ordinal, role, author, " +
          "content_json, status, first_stream_event_id, last_stream_event_id, created_at, updated_at, finalized_at) " +
          "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        args: [
          "m_human",
          "s_ben",
          "turn_human",
          0,
          "user",
          "alice",
          JSON.stringify({
            schema: 1,
            blocks: [{
              type: "text",
              text: "authenticated replay",
              id: "you:replay:1",
              clientMessageId: "you:replay:1",
              name: "alice",
              kind: "human",
            }],
          }),
          "final",
          1,
          1,
          100,
          100,
          120,
        ],
      },
    ]);

    const snapshot = await loadAgentSessionSnapshot("s_ben", "ben", { client: db });
    const start = (snapshot.events as Array<Record<string, unknown>>).find(
      (event) => event.type === EventType.TEXT_MESSAGE_START && event.role === "user",
    );

    expect(start).toMatchObject({
      messageId: "you:replay:1",
      name: "alice",
      kind: "human",
    });
    expect(start).not.toMatchObject({ name: "ben" });
  });

  it("hydrates finalized turns as AG-UI and returns the last finalized stream cursor", async () => {
    const db = await createStore();
    await db.batch([
      {
        sql:
          "INSERT INTO agent_session_turns (id, session_id, status, first_stream_event_id, " +
          "last_stream_event_id, started_at, updated_at, finalized_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        args: ["turn_final", "s_alpha", "final", 1, 7, 100, 120, 120],
      },
      {
        sql:
          "INSERT INTO agent_session_turns (id, session_id, status, first_stream_event_id, " +
          "last_stream_event_id, started_at, updated_at, finalized_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        args: ["turn_live", "s_alpha", "streaming", 8, 9, 130, 135, null],
      },
      {
        sql:
          "INSERT INTO agent_session_messages (id, session_id, turn_id, ordinal, role, author, " +
          "content_json, status, first_stream_event_id, last_stream_event_id, created_at, updated_at, finalized_at) " +
          "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        args: [
          "m_user",
          "s_alpha",
          "turn_final",
          0,
          "user",
          null,
          JSON.stringify({
            schema: 1,
            blocks: [{
              type: "text",
              text: "check this",
              id: "initial-prompt:s_alpha",
              clientMessageId: "initial-prompt:s_alpha",
              source: "initial_prompt",
              name: "alpha",
              harness: "codex",
              runtimeId: "s_alpha",
            }],
          }),
          "final",
          1,
          1,
          100,
          100,
          120,
        ],
      },
      {
        sql:
          "INSERT INTO agent_session_messages (id, session_id, turn_id, ordinal, role, author, " +
          "content_json, status, first_stream_event_id, last_stream_event_id, created_at, updated_at, finalized_at) " +
          "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        args: [
          "m_assistant",
          "s_alpha",
          "turn_final",
          1,
          "assistant",
          null,
          JSON.stringify({
            schema: 1,
            blocks: [
              { type: "thinking", text: "looking" },
              { type: "text", text: "done" },
            ],
          }),
          "final",
          2,
          6,
          101,
          119,
          120,
        ],
      },
    ]);

    const snapshot = await loadAgentSessionSnapshot("s_alpha", "alpha", { client: db });
    const eventRecords = snapshot.events as Array<Record<string, unknown>>;

    expect(snapshot.tailAfterId).toBe(7);
    expect(eventRecords[0]?.threadId).toBe("session:alpha");
    expect(types(eventRecords)).toEqual([
      EventType.RUN_STARTED,
      EventType.TEXT_MESSAGE_START,
      EventType.TEXT_MESSAGE_CONTENT,
      EventType.TEXT_MESSAGE_END,
      EventType.REASONING_MESSAGE_START,
      EventType.REASONING_MESSAGE_CONTENT,
      EventType.REASONING_MESSAGE_END,
      EventType.TEXT_MESSAGE_START,
      EventType.TEXT_MESSAGE_CONTENT,
      EventType.TEXT_MESSAGE_END,
      EventType.RUN_FINISHED,
    ]);
    expect(eventRecords.find((ev) => ev.type === EventType.TEXT_MESSAGE_CONTENT)?.delta).toBe(
      "check this",
    );
    expect(eventRecords[1]).toMatchObject({
      type: EventType.TEXT_MESSAGE_START,
      messageId: "initial-prompt:s_alpha",
      role: "user",
      source: "initial_prompt",
      name: "alpha",
      harness: "codex",
      runtimeId: "s_alpha",
    });
    expect(eventRecords[2]).toMatchObject({
      type: EventType.TEXT_MESSAGE_CONTENT,
      messageId: "initial-prompt:s_alpha",
      delta: "check this",
      source: "initial_prompt",
      harness: "codex",
      runtimeId: "s_alpha",
    });
    expect(
      eventRecords
        .filter((ev) => ev.type === EventType.TEXT_MESSAGE_CONTENT)
        .map((ev) => ev.delta),
    ).toContain("done");
  });

  it("replays one native text item around its interleaved tool facts", async () => {
    const db = await createStore();
    await db.batch([
      {
        sql:
          "INSERT INTO agent_session_turns (id, session_id, status, first_stream_event_id, " +
          "last_stream_event_id, started_at, updated_at, finalized_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        args: ["turn_item", "s_codex", "final", 1, 4, 100, 120, 120],
      },
      {
        sql:
          "INSERT INTO agent_session_messages (id, session_id, turn_id, ordinal, role, author, " +
          "content_json, status, first_stream_event_id, last_stream_event_id, created_at, updated_at, finalized_at) " +
          "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        args: [
          "m_item",
          "s_codex",
          "turn_item",
          0,
          "assistant",
          null,
          JSON.stringify({
            schema: 1,
            blocks: [
              { type: "text", text: "checking the focused test", itemId: "am1" },
              {
                type: "tool_call",
                id: "tc1",
                tool: "shell",
                name: "find focused test",
                status: "completed",
                output: "focused.test.ts",
              },
            ],
          }),
          "final",
          1,
          3,
          100,
          119,
          120,
        ],
      },
    ]);

    const snapshot = await loadAgentSessionSnapshot("s_codex", "codex", { client: db });
    const events = snapshot.events as Array<Record<string, unknown>>;

    expect(types(events)).toEqual([
      EventType.RUN_STARTED,
      EventType.TEXT_MESSAGE_START,
      EventType.TEXT_MESSAGE_CONTENT,
      EventType.TOOL_CALL_START,
      EventType.TOOL_CALL_RESULT,
      EventType.TEXT_MESSAGE_END,
      EventType.RUN_FINISHED,
    ]);
    expect(events.filter((event) => event.type === EventType.TEXT_MESSAGE_START)).toEqual([
      expect.objectContaining({ messageId: "am1", role: "assistant" }),
    ]);
    expect(events.filter((event) => event.type === EventType.TEXT_MESSAGE_END)).toEqual([
      expect.objectContaining({ messageId: "am1" }),
    ]);
    expect(events.find((event) => event.type === EventType.TEXT_MESSAGE_CONTENT)).toMatchObject({
      messageId: "am1",
      delta: "checking the focused test",
    });
  });

  it("does not reuse generated AG-UI message ids across materialized turns", async () => {
    const db = await createStore();
    const insertTurn =
      "INSERT INTO agent_session_turns (id, session_id, status, first_stream_event_id, " +
      "last_stream_event_id, started_at, updated_at, finalized_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)";
    const insertMessage =
      "INSERT INTO agent_session_messages (id, session_id, turn_id, ordinal, role, author, " +
      "content_json, status, first_stream_event_id, last_stream_event_id, created_at, updated_at, finalized_at) " +
      "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";

    await db.batch([
      { sql: insertTurn, args: ["turn_one", "s_alpha", "final", 10, 12, 100, 120, 120] },
      {
        sql: insertMessage,
        args: [
          "m_one", "s_alpha", "turn_one", 0, "assistant", null,
          JSON.stringify({ schema: 1, blocks: [{ type: "text", text: "first" }] }),
          "final", 10, 12, 100, 119, 120,
        ],
      },
      { sql: insertTurn, args: ["turn_two", "s_alpha", "final", 20, 22, 130, 150, 150] },
      {
        sql: insertMessage,
        args: [
          "m_two", "s_alpha", "turn_two", 0, "assistant", null,
          JSON.stringify({ schema: 1, blocks: [{ type: "text", text: "second" }] }),
          "final", 20, 22, 130, 149, 150,
        ],
      },
    ]);

    const snapshot = await loadAgentSessionSnapshot("s_alpha", "alpha", { client: db });
    const startsAndEnds = (snapshot.events as Array<Record<string, unknown>>)
      .filter((ev) => ev.type === EventType.TEXT_MESSAGE_START || ev.type === EventType.TEXT_MESSAGE_END)
      .map((ev) => String(ev.messageId));

    expect(startsAndEnds).toEqual([
      `legacy-block:${encodeURIComponent(JSON.stringify(["s_alpha","m_one",0]))}:msg`,
      `legacy-block:${encodeURIComponent(JSON.stringify(["s_alpha","m_one",0]))}:msg`,
      `legacy-block:${encodeURIComponent(JSON.stringify(["s_alpha","m_two",0]))}:msg`,
      `legacy-block:${encodeURIComponent(JSON.stringify(["s_alpha","m_two",0]))}:msg`,
    ]);
    expect(new Set(startsAndEnds).size).toBe(2);
  });

  it("tails only turns finalized after the snapshot cursor, closing each with turn_end", async () => {
    const db = await createStore();
    const insertTurn =
      "INSERT INTO agent_session_turns (id, session_id, status, first_stream_event_id, " +
      "last_stream_event_id, started_at, updated_at, finalized_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)";
    const insertMessage =
      "INSERT INTO agent_session_messages (id, session_id, turn_id, ordinal, role, author, " +
      "content_json, status, first_stream_event_id, last_stream_event_id, created_at, updated_at, finalized_at) " +
      "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";
    await db.batch([
      { sql: insertTurn, args: ["turn_old", "s_alpha", "final", 1, 3, 100, 120, 120] },
      {
        sql: insertMessage,
        args: [
          "m_old", "s_alpha", "turn_old", 0, "assistant", null,
          JSON.stringify({ schema: 1, blocks: [{ type: "text", text: "old" }] }),
          "final", 1, 3, 100, 119, 120,
        ],
      },
    ]);

    const snapshot = await loadAgentSessionSnapshot("s_alpha", "alpha", { client: db });

    const seen: WsEvent[] = [];
    const relay = createMaterializedTurnRelay("s_alpha", {
      client: db,
      afterCursor: snapshot.tailCursor,
      pollMs: 5,
    })({
      onEvent: (ev) => seen.push(ev),
    });

    // A turn finalized AFTER the snapshot cursor must stream out; the old one must not.
    await db.batch([
      { sql: insertTurn, args: ["turn_new", "s_alpha", "final", 4, 6, 130, 140, 140] },
      {
        sql: insertMessage,
        args: [
          "m_new", "s_alpha", "turn_new", 0, "assistant", null,
          JSON.stringify({ schema: 1, blocks: [{ type: "text", text: "new" }] }),
          "final", 4, 6, 130, 139, 140,
        ],
      },
    ]);

    await waitFor(() => seen.length === 2);
    relay.close();

    expect(seen[0]).toMatchObject({
      type: "agent.update",
      sessionId: "s_alpha",
      kind: "text",
      data: { text: "new" },
    });
    expect(seen[1]).toMatchObject({
      type: "agent.update",
      sessionId: "s_alpha",
      kind: "turn_end",
    });
  });

  // --- C-TOOL v1 (docs/tool-call-contract.md): replay must be lossless ------

  it.each([
    { label: "completed nonempty output", status: "completed", output: "ok" },
    { label: "completed empty output", status: "completed", output: "" },
    { label: "failed nonempty output", status: "failed", output: "native error" },
    { label: "failed empty output", status: "failed", output: "" },
    { label: "completed absent output", status: "completed", output: undefined },
    { label: "completed null output", status: "completed", output: null },
    { label: "failed absent output", status: "failed", output: undefined },
    { label: "in_progress absent output", status: "in_progress", output: undefined },
    { label: "absent status and output", status: undefined, output: undefined },
  ])("preserves $label through legacy materialized replay", async ({ status, output }) => {
    const toolCall = {
      id: "tc_output",
      tool: "shell",
      input: { command: "true" },
      ...(status === undefined ? {} : { status }),
      ...(output === undefined ? {} : { output }),
    };
    const terminal = status === "completed" || status === "failed";
    const expectedResults = typeof output !== "string" && !terminal ? [] : [{
      type: EventType.TOOL_CALL_RESULT,
      messageId: "tc_output:result",
      toolCallId: "tc_output",
      content: typeof output === "string" ? output : "",
      role: "tool",
      status,
      append: typeof output !== "string",
    }];

    // Terminal status-only tool calls emit a closing empty TOOL_CALL_RESULT so UI spinners close
    // without inventing text, while non-terminal / absent-status calls with no output emit no result.
    const direct = acpToAguiEvents({
      type: "agent.update",
      sessionId: "s_output",
      kind: "tool_call",
      data: toolCall,
    }, newBracket());
    expect(direct.events.filter((event) => event.type === EventType.TOOL_CALL_RESULT))
      .toEqual(expectedResults);

    const db = await createStore();
    try {
      await db.batch([
        {
          sql: "INSERT INTO agent_session_turns VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
          args: ["turn_output", "s_output", "final", 1, 2, 100, 120, 120],
        },
        {
          sql: "INSERT INTO agent_session_messages VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
          args: [
            "m_output", "s_output", "turn_output", 0, "assistant", null,
            JSON.stringify({ schema: 1, blocks: [{ type: "tool_call", ...toolCall }] }),
            "final", 1, 2, 100, 120, 120,
          ],
        },
      ]);

      // Exercise the actual materialized projection -> AG-UI mapper composition.
      const snapshot = await loadAgentSessionSnapshot("s_output", "output", { client: db });
      expect(snapshot.events.filter((event) => event.type === EventType.TOOL_CALL_START))
        .toEqual([{
          type: EventType.TOOL_CALL_START,
          toolCallId: "tc_output",
          toolCallName: "shell",
          streamEventId: 1,
        }]);
      expect(snapshot.events.filter((event) => event.type === EventType.TOOL_CALL_RESULT))
        .toEqual(expectedResults.map((result) => ({ ...result, streamEventId: 1 })));
    } finally {
      db.close();
    }
  });

  it("replays tool blocks with the canonical name and single-encoded structured args", async () => {
    const db = await createStore();
    await db.batch([
      {
        sql:
          "INSERT INTO agent_session_turns (id, session_id, status, first_stream_event_id, " +
          "last_stream_event_id, started_at, updated_at, finalized_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        args: ["turn_t", "s_tool", "final", 1, 4, 100, 119, 120],
      },
      {
        sql:
          "INSERT INTO agent_session_messages (id, session_id, turn_id, ordinal, role, author, " +
          "content_json, status, first_stream_event_id, last_stream_event_id, created_at, updated_at, finalized_at) " +
          "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        args: [
          "m_tool",
          "s_tool",
          "turn_t",
          0,
          "assistant",
          null,
          JSON.stringify({
            schema: 1,
            blocks: [
              {
                type: "tool_call",
                id: "tc_modern",
                tool: "shell",
                name: "/usr/bin/zsh -lc 'ls'",
                status: "completed",
                input: { command: "ls", cwd: "/tmp" },
                argsJson: "{\n  \"command\": \"ls\",\n  \"cwd\": \"/tmp\"\n}",
                output: "listing",
              },
              {
                type: "tool_call",
                id: "tc_legacy",
                name: "write",
                status: "completed",
                argsJson: "{\"file_path\": \"/tmp/a.md\"}",
                output: "ok",
              },
            ],
          }),
          "final",
          2,
          4,
          101,
          119,
          120,
        ],
      },
    ]);

    const snapshot = await loadAgentSessionSnapshot("s_tool", "tool", { client: db });
    const eventRecords = snapshot.events as Array<Record<string, unknown>>;

    const starts = eventRecords.filter((ev) => ev.type === EventType.TOOL_CALL_START);
    expect(starts.map((ev) => ev.toolCallName)).toEqual(["shell", "write"]);

    const args = eventRecords.filter((ev) => ev.type === EventType.TOOL_CALL_ARGS);
    expect(args).toHaveLength(2);
    // The fidelity law: parsing the delta returns the ORIGINAL OBJECT — a doubly-encoded
    // string here would discard the structured argument object.
    expect(JSON.parse(String(args[0]?.delta))).toEqual({ command: "ls", cwd: "/tmp" });
    expect(JSON.parse(String(args[1]?.delta))).toEqual({ file_path: "/tmp/a.md" });

    const results = eventRecords.filter((ev) => ev.type === EventType.TOOL_CALL_RESULT);
    expect(results.map((ev) => ev.content)).toEqual(["listing", "ok"]);
  });

  it("finds the materialized fallback cursor before a reconnect stream id", async () => {
    const db = await createStore();
    const insertTurn =
      "INSERT INTO agent_session_turns (id, session_id, status, first_stream_event_id, " +
      "last_stream_event_id, started_at, updated_at, finalized_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)";
    await db.batch([
      { sql: insertTurn, args: ["turn_old", "s_indigo", "final", 10, 20, 100, 120, 120] },
      { sql: insertTurn, args: ["turn_partial", "s_indigo", "final", 21, 30, 130, 140, 140] },
      { sql: insertTurn, args: ["turn_later", "s_indigo", "final", 31, 40, 150, 160, 160] },
    ]);

    expect(await materializedCursorForStreamAfter("s_indigo", 25, { client: db })).toEqual({
      finalizedAt: 120,
      rowid: 1,
    });
    expect(await materializedCursorForStreamAfter("s_indigo", 30, { client: db })).toEqual({
      finalizedAt: 140,
      rowid: 2,
    });
  });

  it("skips a not-yet-finalized turn until it finalizes", async () => {
    const db = await createStore();
    const insertTurn =
      "INSERT INTO agent_session_turns (id, session_id, status, first_stream_event_id, " +
      "last_stream_event_id, started_at, updated_at, finalized_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)";
    const insertMessage =
      "INSERT INTO agent_session_messages (id, session_id, turn_id, ordinal, role, author, " +
      "content_json, status, first_stream_event_id, last_stream_event_id, created_at, updated_at, finalized_at) " +
      "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";
    await db.batch([
      { sql: insertTurn, args: ["turn_live", "s_alpha", "streaming", 1, 2, 100, 110, null] },
      {
        sql: insertMessage,
        args: [
          "m_live", "s_alpha", "turn_live", 0, "assistant", null,
          JSON.stringify({ schema: 1, blocks: [{ type: "text", text: "streaming" }] }),
          "streaming", 1, 2, 100, 110, null,
        ],
      },
    ]);

    const seen: WsEvent[] = [];
    const relay = createMaterializedTurnRelay("s_alpha", {
      client: db,
      pollMs: 5,
    })({
      onEvent: (ev) => seen.push(ev),
    });

    await new Promise((resolve) => setTimeout(resolve, 30));
    expect(seen).toHaveLength(0);

    await db.execute({
      sql: "UPDATE agent_session_turns SET finalized_at = ?, status = 'final' WHERE id = ?",
      args: [150, "turn_live"],
    });

    await waitFor(() => seen.length === 2);
    relay.close();

    expect(seen[0]).toMatchObject({ kind: "text", data: { text: "streaming" } });
    expect(seen[1]).toMatchObject({ kind: "turn_end" });
  });

  it("replays persisted turn_error blocks as RUN_ERROR matching live frames and passes real Lens ObserveReader proof", async () => {
    const { existsSync } = await import("node:fs");
    const { execFileSync } = await import("node:child_process");
    const { resolve } = await import("node:path");
    const { observeAgentSession } = await import("@server/agui/agentSession");
    const { makeRelay, decodeSse } = await import("@server/agui/_test-relay");

    const db = await createStore();
    const insertTurn =
      "INSERT INTO agent_session_turns (id, session_id, status, first_stream_event_id, " +
      "last_stream_event_id, started_at, updated_at, finalized_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)";
    const insertMessage =
      "INSERT INTO agent_session_messages (id, session_id, turn_id, ordinal, role, author, " +
      "content_json, status, first_stream_event_id, last_stream_event_id, created_at, updated_at, finalized_at) " +
      "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";
    await db.batch([
      // Partial-output error turn materialized by Core.
      { sql: insertTurn, args: ["turn_s_ben_10", "s_ben", "final", 10, 12, 100, 120, 120] },
      {
        sql: insertMessage,
        args: [
          "msg_turn_s_ben_10_0", "s_ben", "turn_s_ben_10", 0, "user", null,
          JSON.stringify({ schema: 1, blocks: [{ type: "text", text: "please run" }] }),
          "final", 10, 10, 100, 100, 120,
        ],
      },
      {
        sql: insertMessage,
        args: [
          "msg_turn_s_ben_10_1", "s_ben", "turn_s_ben_10", 1, "assistant", null,
          JSON.stringify({
            schema: 1,
            blocks: [
              { type: "text", text: "starting..." },
              {
                type: "turn_error",
                outcome: "error",
                reason: "provider_error",
                code: -32000,
                message: "rate limit exceeded",
                streamEventId: 12,
              },
            ],
          }),
          "final", 11, 12, 110, 120, 120,
        ],
      },
      // Zero-output error turn materialized by Core.
      { sql: insertTurn, args: ["turn_s_ben_20", "s_ben", "final", 20, 20, 200, 200, 200] },
      {
        sql: insertMessage,
        args: [
          "msg_turn_s_ben_20_0", "s_ben", "turn_s_ben_20", 0, "assistant", null,
          JSON.stringify({
            schema: 1,
            blocks: [
              {
                type: "turn_error",
                outcome: "error",
                reason: "rejected",
                code: -32001,
                message: "prompt rejected before output",
                streamEventId: 20,
              },
            ],
          }),
          "final", 20, 20, 200, 200, 200,
        ],
      },
    ]);

    const snapshot = await loadAgentSessionSnapshot("s_ben", "ben", { client: db });
    const replayed = snapshot.events as Array<Record<string, unknown>>;
    expect(replayed.filter((e) => e.type === EventType.RUN_FINISHED)).toHaveLength(0);
    const replayedErrors = replayed.filter((e) => e.type === EventType.RUN_ERROR);
    expect(replayedErrors).toEqual([
      {
        type: EventType.RUN_ERROR,
        message: "rate limit exceeded",
        code: -32000,
        threadId: "session:ben",
        runId: "turn_s_ben_10",
        streamEventId: 12,
      },
      {
        type: EventType.RUN_ERROR,
        message: "prompt rejected before output",
        code: -32001,
        threadId: "session:ben",
        runId: "turn_s_ben_20",
        streamEventId: 20,
      },
    ]);

    // Compare against live observeAgentSession frames: RUN_ERROR payloads must be byte-identical.
    const liveRelay = makeRelay();
    const liveStream = observeAgentSession("ben", { createRelay: liveRelay.factory });
    liveRelay.emit({ type: "agent.update", sessionId: "s_ben", kind: "user_input", data: { text: "please run", streamEventId: 10 } });
    liveRelay.emit({ type: "agent.update", sessionId: "s_ben", kind: "text", data: { text: "starting...", streamEventId: 11 } });
    liveRelay.emit({
      type: "agent.update",
      sessionId: "s_ben",
      kind: "turn_end",
      data: { outcome: "error", reason: "provider_error", code: -32000, message: "rate limit exceeded", streamEventId: 12 },
    });
    liveRelay.emit({
      type: "agent.update",
      sessionId: "s_ben",
      kind: "turn_end",
      data: { outcome: "error", reason: "rejected", code: -32001, message: "prompt rejected before output", streamEventId: 20 },
    });
    await Promise.resolve();
    await Promise.resolve();
    const reader = liveStream.getReader();
    const decoder = new TextDecoder();
    let liveSse = "";
    for (let i = 0; i < 20; i++) {
      const chunk = await Promise.race([
        reader.read(),
        new Promise<{ value: undefined; done: true }>((r) => setTimeout(() => r({ value: undefined, done: true }), 20)),
      ]);
      if (chunk.done) break;
      if (chunk.value) liveSse += decoder.decode(chunk.value, { stream: true });
      if (liveSse.includes("prompt rejected before output")) break;
    }
    await reader.cancel();
    const liveEvents = decodeSse(liveSse);
    expect(liveEvents.filter((e) => e.type === EventType.RUN_ERROR)).toEqual(replayedErrors);
    expect(liveEvents.filter((e) => e.type === EventType.RUN_STARTED)).toEqual(
      replayed.filter((e) => e.type === EventType.RUN_STARTED),
    );
    expect(replayed.filter((e) => e.type === EventType.RUN_STARTED)).toEqual([
      { type: EventType.RUN_STARTED, threadId: "session:ben", runId: "turn_s_ben_10", streamEventId: 10 },
      { type: EventType.RUN_STARTED, threadId: "session:ben", runId: "turn_s_ben_20", streamEventId: 20 },
    ]);

    // Build an in-flight newer turn for the duplicate-older-terminal mirror check below.
    const newerRelay = makeRelay();
    const newerStream = observeAgentSession("ben", { createRelay: newerRelay.factory });
    newerRelay.emit({ type: "agent.update", sessionId: "s_ben", kind: "user_input", data: { text: "next prompt", streamEventId: 30 } });
    newerRelay.emit({ type: "agent.update", sessionId: "s_ben", kind: "text", data: { text: "working...", streamEventId: 31 } });
    await Promise.resolve();
    await Promise.resolve();
    const newerReader = newerStream.getReader();
    let newerSse = "";
    for (let i = 0; i < 10; i++) {
      const chunk = await Promise.race([
        newerReader.read(),
        new Promise<{ value: undefined; done: true }>((r) => setTimeout(() => r({ value: undefined, done: true }), 20)),
      ]);
      if (chunk.done) break;
      if (chunk.value) newerSse += decoder.decode(chunk.value, { stream: true });
      if (newerSse.includes("working...")) break;
    }
    await newerReader.cancel();
    const newerEvents = decodeSse(newerSse);

    // Materialized turn relay must not append a trailing bare turn_end after turn_error.
    const relayed: WsEvent[] = [];
    const relayHandle = createMaterializedTurnRelay("s_ben", { client: db, pollMs: 5 })({
      onEvent: (ev) => relayed.push(ev),
    });
    try {
      await waitFor(() => relayed.filter((ev) => ev.type === "agent.update" && ev.kind === "turn_end").length === 2);
      await new Promise((resolve) => setTimeout(resolve, 25));
      const turnEnds = relayed.filter((ev) => ev.type === "agent.update" && ev.kind === "turn_end");
      expect(turnEnds).toHaveLength(2);
      expect(turnEnds[0]).toMatchObject({ kind: "turn_end", data: { outcome: "error", streamEventId: 12, code: -32000 } });
      expect(turnEnds[1]).toMatchObject({ kind: "turn_end", data: { outcome: "error", streamEventId: 20, code: -32001 } });
    } finally {
      relayHandle.close();
      db.close();
    }

    // Actual Lens ObserveReader proof (guarded object.__new__ with forbidden thread/socket/DNS traps).
    const lensPluginRoot = resolve(
      process.env.LENS_NEXUS_PLUGIN_ROOT ??
        "/home/example-user/Projects/egregore-project/egregore-lens/plugins/lens.nexus",
    );
    if (existsSync(resolve(lensPluginRoot, "lens_nexus_plugin/projections/observe.py"))) {
      const pyScript = `
import collections, json, socket, sys, threading
sys.path.insert(0, sys.argv[1])
payload = json.loads(sys.argv[2])
live_events = payload["live"]
replayed_events = payload["replayed"]

def _forbid(*_a, **_kw):
    raise AssertionError("forbidden thread/socket/DNS call inside ObserveReader proof")

class _ForbiddenThread(threading.Thread):
    def __new__(cls, *_a, **_kw):
        raise AssertionError("forbidden threading.Thread call inside ObserveReader proof")

class _ForbiddenSocket(socket.socket):
    def __new__(cls, *_a, **_kw):
        raise AssertionError("forbidden socket.socket call inside ObserveReader proof")

threading.Thread = _ForbiddenThread
socket.socket = _ForbiddenSocket
socket.create_connection = _forbid
socket.getaddrinfo = _forbid

from lens_nexus_plugin.projections import observe
observe.threading.Thread = _ForbiddenThread

def make_reader():
    r = object.__new__(observe.ObserveReader)
    r._base_url = "http://guarded.invalid"
    r._headers = {}
    r._protocols = ()
    r.name = "ben"
    r.expected_session_id = "s_ben"
    r.expected_agent_id = "a_ben"
    r.observed_session_id = "s_ben"
    r._on_mutation = None
    r._recorder = None
    r._separate_recording = True
    r._events = collections.deque(maxlen=256)
    r._open_tools = {}
    r._settled_tools = set()
    r._settled_messages = set()
    r._settled_message_keys = set()
    r._seen_event_keys = set()
    r._open_messages = {}
    r._open_message_chunks = {}
    r._open_message_chars = {}
    r._open_tool_arg_chunks = {}
    r._open_tool_arg_chars = {}
    r._lock = threading.Lock()
    r.turn_active = False
    r._last_stream_id = None
    return r

# 1. Live frames followed by materialized replay into SAME reader: dedupes RUN_ERROR cleanly.
r_live = make_reader()
for ev in live_events:
    r_live._consume_message(json.dumps(ev))
live_texts = [e["text"] for e in r_live._events]
assert r_live.turn_active is False, f"expected turn_active False after live errors, got {r_live.turn_active}"
assert "rate limit exceeded" in live_texts, f"missing live partial error: {live_texts}"
assert "prompt rejected before output" in live_texts, f"missing live zero-output error: {live_texts}"

for ev in replayed_events:
    r_live._consume_message(json.dumps(ev))
after_replay_errors = [e for e in r_live._events if e["text"] in ("rate limit exceeded", "prompt rejected before output")]
assert len(after_replay_errors) == 2, f"expected exact dedupe (2 error rows), got {after_replay_errors}"
assert r_live.turn_active is False, f"R3: snapshot replay relanched turn_active to {r_live.turn_active}"

# 1b. Exact live-to-live replay into SAME reader: never relatches turn_active.
r_dup = make_reader()
for ev in live_events:
    r_dup._consume_message(json.dumps(ev))
assert r_dup.turn_active is False
for ev in live_events:
    r_dup._consume_message(json.dumps(ev))
assert r_dup.turn_active is False, f"R3: exact live replay relanched turn_active to {r_dup.turn_active}"
dup_errors = [e for e in r_dup._events if e["text"] in ("rate limit exceeded", "prompt rejected before output")]
assert len(dup_errors) == 2

# 1c. Mirror (c): old duplicate terminal replayed during a NEWER active turn must NOT close it.
r_mirror = make_reader()
for ev in live_events:
    r_mirror._consume_message(json.dumps(ev))
assert r_mirror.turn_active is False
for ev in payload["newer"]:
    r_mirror._consume_message(json.dumps(ev))
assert r_mirror.turn_active is True
for ev in [e for e in live_events if e.get("type") == "RUN_ERROR"]:
    r_mirror._consume_message(json.dumps(ev))
assert r_mirror.turn_active is True, "old duplicate RUN_ERROR prematurely closed newer active turn"
for ev in live_events:
    r_mirror._consume_message(json.dumps(ev))
assert r_mirror.turn_active is True, "old duplicate error turn replay prematurely closed newer active turn"

# 2. Cold-load reader fed ONLY materialized replay frames.
r_cold = make_reader()
for ev in replayed_events:
    r_cold._consume_message(json.dumps(ev))
cold_errors = [e for e in r_cold._events if e["text"] in ("rate limit exceeded", "prompt rejected before output")]
assert r_cold.turn_active is False
assert [e["text"] for e in cold_errors] == ["rate limit exceeded", "prompt rejected before output"]
assert [e["streamEventId"] for e in cold_errors] == [12, 20]
print("LENS_OBSERVE_READER_PROOF_OK")
`;
      const lensVenvPython = resolve(lensPluginRoot, "../../.venv/bin/python");
      const pythonBin =
        process.env.LENS_TEST_PYTHON ??
        (existsSync(lensVenvPython) ? lensVenvPython : "python3");
      const out = execFileSync(
        pythonBin,
        ["-c", pyScript, lensPluginRoot, JSON.stringify({ live: liveEvents, replayed, newer: newerEvents })],
        { encoding: "utf8" },
      );
      expect(out.trim()).toBe("LENS_OBSERVE_READER_PROOF_OK");
    }
  });

  it.each([false, true])(
    "preserves turn-first provenance across live, snapshot, and materialized relay when Commands precedes visible messages (prefix=%s)",
    async (prefix) => {
      const { existsSync } = await import("node:fs");
      const { execFileSync } = await import("node:child_process");
      const { resolve } = await import("node:path");
      const { observeAgentSession } = await import("@server/agui/agentSession");
      const { makeRelay, decodeSse } = await import("@server/agui/_test-relay");

      const sid = "s_reviewer";
      const first = prefix ? 9 : 10;
      const turnId = `turn_${sid}_${first}`;
      const secondFirst = prefix ? 19 : 20;
      const secondTurnId = `turn_${sid}_${secondFirst}`;
      const normalFirst = prefix ? 29 : 30;
      const normalTurnId = `turn_${sid}_${normalFirst}`;
      const zeroFirst = prefix ? 39 : 42;
      const zeroTurnId = `turn_${sid}_${zeroFirst}`;

      const readFrames = async (
        stream: ReadableStream<Uint8Array>,
        waitForMarker: (text: string) => boolean,
      ): Promise<Array<Record<string, unknown>>> => {
        const reader = stream.getReader();
        const decoder = new TextDecoder();
        let text = "";
        try {
          for (let i = 0; i < 64; i++) {
            let timer: ReturnType<typeof setTimeout> | undefined;
            try {
              const item = await Promise.race([
                reader.read(),
                new Promise<null>((resolveTimer) => {
                  timer = setTimeout(() => resolveTimer(null), 40);
                }),
              ]);
              if (!item || item.done) break;
              text += decoder.decode(item.value, { stream: true });
              if (waitForMarker(text)) break;
            } finally {
              if (timer) clearTimeout(timer);
            }
          }
        } finally {
          await reader.cancel();
        }
        return decodeSse(text);
      };

      const db = await createStore();
      const insertTurn =
        "INSERT INTO agent_session_turns (id, session_id, status, first_stream_event_id, " +
        "last_stream_event_id, started_at, updated_at, finalized_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)";
      const insertMessage =
        "INSERT INTO agent_session_messages (id, session_id, turn_id, ordinal, role, author, " +
        "content_json, status, first_stream_event_id, last_stream_event_id, created_at, updated_at, finalized_at) " +
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";

      try {
        await db.batch([
          // Turn 1: optional leading Commands (9) -> UserInput (10) -> Text (11) -> error TurnEnd (12).
          { sql: insertTurn, args: [turnId, sid, "final", first, 12, 100, 110, 110] },
          {
            sql: insertMessage,
            args: [
              "m_u1", sid, turnId, 0, "user", null,
              JSON.stringify({ schema: 1, blocks: [{ type: "text", text: "reviewer input" }] }),
              "final", 10, 10, 100, 100, 110,
            ],
          },
          {
            sql: insertMessage,
            args: [
              "m_a1", sid, turnId, 1, "assistant", null,
              JSON.stringify({
                schema: 1,
                blocks: [
                  { type: "text", text: "partial retained" },
                  {
                    type: "turn_error",
                    outcome: "error",
                    reason: "native_error",
                    message: "reviewer prefix failure",
                    code: -32042,
                    streamEventId: 12,
                  },
                ],
              }),
              "final", 11, 12, 105, 110, 110,
            ],
          },
          // Turn 2: distinct equal-payload error turn (same message/code, distinct streamEventId=22).
          { sql: insertTurn, args: [secondTurnId, sid, "final", secondFirst, 22, 200, 210, 210] },
          {
            sql: insertMessage,
            args: [
              "m_u2", sid, secondTurnId, 0, "user", null,
              JSON.stringify({ schema: 1, blocks: [{ type: "text", text: "second input" }] }),
              "final", 20, 20, 200, 200, 210,
            ],
          },
          {
            sql: insertMessage,
            args: [
              "m_a2", sid, secondTurnId, 1, "assistant", null,
              JSON.stringify({
                schema: 1,
                blocks: [
                  {
                    type: "turn_error",
                    outcome: "error",
                    reason: "native_error",
                    message: "reviewer prefix failure",
                    code: -32042,
                    streamEventId: 22,
                  },
                ],
              }),
              "final", 22, 22, 205, 210, 210,
            ],
          },
          // Turn 3: normal completion mirror (optional leading Commands 29 -> UserInput 30 -> Text 31 -> TurnEnd 32).
          { sql: insertTurn, args: [normalTurnId, sid, "final", normalFirst, 32, 300, 310, 310] },
          {
            sql: insertMessage,
            args: [
              "m_u3", sid, normalTurnId, 0, "user", null,
              JSON.stringify({ schema: 1, blocks: [{ type: "text", text: "normal prompt" }] }),
              "final", 30, 30, 300, 300, 310,
            ],
          },
          {
            sql: insertMessage,
            args: [
              "m_a3", sid, normalTurnId, 1, "assistant", null,
              JSON.stringify({ schema: 1, blocks: [{ type: "text", text: "normal ok" }] }),
              "final", 31, 31, 305, 310, 310,
            ],
          },
          // Turn 4: zero-output error turn with optional leading Commands (39 -> error TurnEnd 42).
          { sql: insertTurn, args: [zeroTurnId, sid, "final", zeroFirst, 42, 400, 410, 410] },
          {
            sql: insertMessage,
            args: [
              "m_a4", sid, zeroTurnId, 0, "assistant", null,
              JSON.stringify({
                schema: 1,
                blocks: [
                  {
                    type: "turn_error",
                    outcome: "error",
                    reason: "rejected",
                    message: "zero output prefix failure",
                    code: -32043,
                    streamEventId: 42,
                  },
                ],
              }),
              "final", 42, 42, 405, 410, 410,
            ],
          },
        ]);

        const native: WsEvent[] = [
          ...(prefix ? [{ type: "agent.update", sessionId: sid, kind: "commands", data: { commands: [], streamEventId: 9 } } as WsEvent] : []),
          { type: "agent.update", sessionId: sid, kind: "user_input", data: { text: "reviewer input", streamEventId: 10 } } as WsEvent,
          { type: "agent.update", sessionId: sid, kind: "text", data: { text: "partial retained", streamEventId: 11 } } as WsEvent,
          { type: "agent.update", sessionId: sid, kind: "turn_end", data: { outcome: "error", reason: "native_error", message: "reviewer prefix failure", code: -32042, streamEventId: 12 } } as WsEvent,
          ...(prefix ? [{ type: "agent.update", sessionId: sid, kind: "commands", data: { commands: [], streamEventId: 19 } } as WsEvent] : []),
          { type: "agent.update", sessionId: sid, kind: "user_input", data: { text: "second input", streamEventId: 20 } } as WsEvent,
          { type: "agent.update", sessionId: sid, kind: "turn_end", data: { outcome: "error", reason: "native_error", message: "reviewer prefix failure", code: -32042, streamEventId: 22 } } as WsEvent,
          ...(prefix ? [{ type: "agent.update", sessionId: sid, kind: "commands", data: { commands: [], streamEventId: 29 } } as WsEvent] : []),
          { type: "agent.update", sessionId: sid, kind: "user_input", data: { text: "normal prompt", streamEventId: 30 } } as WsEvent,
          { type: "agent.update", sessionId: sid, kind: "text", data: { text: "normal ok", streamEventId: 31 } } as WsEvent,
          { type: "agent.update", sessionId: sid, kind: "turn_end", data: { streamEventId: 32 } } as WsEvent,
          ...(prefix ? [{ type: "agent.update", sessionId: sid, kind: "commands", data: { commands: [], streamEventId: 39 } } as WsEvent] : []),
          { type: "agent.update", sessionId: sid, kind: "turn_end", data: { outcome: "error", reason: "rejected", message: "zero output prefix failure", code: -32043, streamEventId: 42 } } as WsEvent,
        ];

        const liveRelay = makeRelay();
        const liveStream = observeAgentSession("reviewer", { createRelay: liveRelay.factory });
        native.forEach((ev) => liveRelay.emit(ev));
        const live = await readFrames(liveStream, (t) => t.includes("zero output prefix failure"));

        const snapshot = (await loadAgentSessionSnapshot(sid, "reviewer", { client: db }))
          .events as Array<Record<string, unknown>>;

        const replayStream = observeAgentSession("reviewer", {
          createRelay: createMaterializedTurnRelay(sid, { client: db, pollMs: 5 }),
        });
        const replay = await readFrames(replayStream, (t) => t.includes("zero output prefix failure"));

        const byType = (events: Array<Record<string, unknown>>, type: string) =>
          events.filter((e) => e.type === type);

        // 1. Exact 3-way run lifecycle parity (RUN_STARTED, RUN_ERROR, RUN_FINISHED) across live, snapshot, and relay.
        expect(byType(snapshot, EventType.RUN_STARTED)).toEqual(byType(live, EventType.RUN_STARTED));
        expect(byType(replay, EventType.RUN_STARTED)).toEqual(byType(live, EventType.RUN_STARTED));
        expect(byType(replay, EventType.RUN_STARTED)).toEqual([
          { type: EventType.RUN_STARTED, threadId: "session:reviewer", runId: turnId, streamEventId: first },
          { type: EventType.RUN_STARTED, threadId: "session:reviewer", runId: secondTurnId, streamEventId: secondFirst },
          { type: EventType.RUN_STARTED, threadId: "session:reviewer", runId: normalTurnId, streamEventId: normalFirst },
          { type: EventType.RUN_STARTED, threadId: "session:reviewer", runId: zeroTurnId, streamEventId: zeroFirst },
        ]);
        expect(byType(snapshot, EventType.RUN_ERROR)).toEqual(byType(live, EventType.RUN_ERROR));
        expect(byType(replay, EventType.RUN_ERROR)).toEqual(byType(live, EventType.RUN_ERROR));
        expect(byType(snapshot, EventType.RUN_FINISHED)).toEqual(byType(live, EventType.RUN_FINISHED));
        expect(byType(replay, EventType.RUN_FINISHED)).toEqual(byType(live, EventType.RUN_FINISHED));

        // 2. Block source IDs stay at 10/11/12/20/30/31 — never relabeled to turn first_stream_event_id — and no fake catalog event is invented.
        expect(byType(replay, EventType.CUSTOM)).toHaveLength(0);
        expect(byType(snapshot, EventType.CUSTOM)).toHaveLength(0);
        const replayContents = byType(replay, EventType.TEXT_MESSAGE_CONTENT);
        expect(replayContents.map((e) => [e.delta, e.streamEventId])).toEqual([
          ["reviewer input", 10],
          ["partial retained", 11],
          ["second input", 20],
          ["normal prompt", 30],
          ["normal ok", 31],
        ]);

        // 3. Build an in-flight newer turn for mirror check (older duplicate terminal during newer active turn).
        const newerRelay = makeRelay();
        const newerStream = observeAgentSession("reviewer", { createRelay: newerRelay.factory });
        newerRelay.emit({ type: "agent.update", sessionId: sid, kind: "user_input", data: { text: "newer prompt", streamEventId: 50 } } as WsEvent);
        newerRelay.emit({ type: "agent.update", sessionId: sid, kind: "text", data: { text: "newer working", streamEventId: 51 } } as WsEvent);
        const newer = await readFrames(newerStream, (t) => t.includes("newer working"));

        // 4. Guarded real Lens ObserveReader proof: live -> relay replay retains exact error count and idle state.
        const lensPluginRoot = resolve(
          process.env.LENS_NEXUS_PLUGIN_ROOT ??
            "/home/example-user/Projects/egregore-project/egregore-lens/plugins/lens.nexus",
        );
        if (existsSync(resolve(lensPluginRoot, "lens_nexus_plugin/projections/observe.py"))) {
          const pyScript = `
import collections, json, socket, sys, threading
sys.path.insert(0, sys.argv[1])
payload = json.loads(sys.argv[2])

def _forbid(*_a, **_kw):
    raise AssertionError("forbidden thread/socket/DNS call inside ObserveReader proof")

class _ForbiddenThread(threading.Thread):
    def __new__(cls, *_a, **_kw):
        raise AssertionError("forbidden threading.Thread call inside ObserveReader proof")

class _ForbiddenSocket(socket.socket):
    def __new__(cls, *_a, **_kw):
        raise AssertionError("forbidden socket.socket call inside ObserveReader proof")

threading.Thread = _ForbiddenThread
socket.socket = _ForbiddenSocket
socket.create_connection = _forbid
socket.getaddrinfo = _forbid

from lens_nexus_plugin.projections import observe
observe.threading.Thread = _ForbiddenThread

def make_reader():
    r = object.__new__(observe.ObserveReader)
    r._base_url = "http://guarded.invalid"
    r._headers = {}
    r._protocols = ()
    r.name = "reviewer"
    r.expected_session_id = "s_reviewer"
    r.expected_agent_id = "a_reviewer"
    r.observed_session_id = "s_reviewer"
    r._on_mutation = None
    r._recorder = None
    r._separate_recording = True
    r._events = collections.deque(maxlen=256)
    r._open_tools = {}
    r._settled_tools = set()
    r._settled_messages = set()
    r._settled_message_keys = set()
    r._seen_event_keys = set()
    r._open_messages = {}
    r._open_message_chunks = {}
    r._open_message_chars = {}
    r._open_tool_arg_chunks = {}
    r._open_tool_arg_chars = {}
    r._lock = threading.Lock()
    r.turn_active = False
    r._last_stream_id = None
    return r

# Live -> materialized relay replay into the SAME ObserveReader.
r = make_reader()
for ev in payload["live"]:
    r._consume_message(json.dumps(ev))
assert r.turn_active is False, f"expected idle after live, got {r.turn_active}"
for ev in payload["replay"]:
    r._consume_message(json.dumps(ev))
assert r.turn_active is False, f"expected idle after relay replay, got {r.turn_active}"

# Turn 1 + Turn 2 have identical error text ("reviewer prefix failure") with distinct streamEventIds (12, 22):
# live -> relay must keep EXACTLY 2 rows (1 per occurrence, zero duplication).
dup_payload_errors = [e for e in r._events if e["text"] == "reviewer prefix failure"]
assert len(dup_payload_errors) == 2, f"expected 2 distinct error rows, got {len(dup_payload_errors)}: {dup_payload_errors}"
assert [e["streamEventId"] for e in dup_payload_errors] == [12, 22]

# Turn 4 zero-output prefixed error keeps exactly 1 row.
zero_errors = [e for e in r._events if e["text"] == "zero output prefix failure"]
assert len(zero_errors) == 1, f"expected 1 zero-output error row, got {len(zero_errors)}: {zero_errors}"
assert zero_errors[0]["streamEventId"] == 42

# Older duplicate terminal during a newer active turn must NOT close the newer active turn.
for ev in payload["newer"]:
    r._consume_message(json.dumps(ev))
assert r.turn_active is True, "newer turn should be active"
for ev in payload["replay"]:
    r._consume_message(json.dumps(ev))
assert r.turn_active is True, "replaying older finalized turns closed newer active turn"
print("LENS_PREFIX_PROVENANCE_OK")
`;
          const lensVenvPython = resolve(lensPluginRoot, "../../.venv/bin/python");
          const pythonBin =
            process.env.LENS_TEST_PYTHON ??
            (existsSync(lensVenvPython) ? lensVenvPython : "python3");
          const out = execFileSync(
            pythonBin,
            ["-c", pyScript, lensPluginRoot, JSON.stringify({ live, replay, newer })],
            { encoding: "utf8" },
          );
          expect(out.trim()).toBe("LENS_PREFIX_PROVENANCE_OK");
        }
      } finally {
        db.close();
      }
    },
  );

  it("replays unresolved_text_pairing metadata through snapshot and finalized-turn relay without splitting text or emitting reasoning/commands", async () => {
    const db = await createStore();
    const candidateOrigins = [
      { source: "transcript", messageId: "model-A" },
      { source: "message_display", messageId: "hook-A" },
    ];
    await db.batch([
      {
        sql:
          "INSERT INTO agent_session_turns (id, session_id, status, first_stream_event_id, " +
          "last_stream_event_id, started_at, updated_at, finalized_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        args: ["turn_pair_text", "s_pair", "final", 10, 14, 100, 120, 120],
      },
      {
        sql:
          "INSERT INTO agent_session_messages (id, session_id, turn_id, ordinal, role, author, " +
          "content_json, status, first_stream_event_id, last_stream_event_id, created_at, updated_at, finalized_at) " +
          "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        args: [
          "m_pair_text",
          "s_pair",
          "turn_pair_text",
          0,
          "assistant",
          null,
          JSON.stringify({
            schema: 1,
            blocks: [{ type: "text", text: "ABZ" }],
            metadata: {
              records: [
                {
                  status: "unresolved_text_pairing",
                  resolution: "ambiguous_equal_text",
                  candidateOrigins,
                  streamEventId: 12,
                },
              ],
            },
          }),
          "final",
          10,
          13,
          100,
          119,
          120,
        ],
      },
    ]);

    const assertTextAndPairing = (events: Array<Record<string, unknown>>) => {
      const textStarts = events.filter((e) => e.type === EventType.TEXT_MESSAGE_START);
      const textContents = events.filter((e) => e.type === EventType.TEXT_MESSAGE_CONTENT);
      const textEnds = events.filter((e) => e.type === EventType.TEXT_MESSAGE_END);
      expect(textStarts).toHaveLength(1);
      expect(textContents.map((e) => e.delta)).toEqual(["ABZ"]);
      expect(textEnds).toHaveLength(1);
      expect(events.some((e) => String(e.type).startsWith("REASONING_MESSAGE_"))).toBe(false);
      expect(
        events.some((e) => e.type === EventType.CUSTOM && e.name === NEXUS_COMMANDS_EVENT),
      ).toBe(false);

      const pairing = events.filter(
        (e) => e.type === EventType.CUSTOM && e.name === NEXUS_UNRESOLVED_TEXT_PAIRING_EVENT,
      );
      expect(pairing).toHaveLength(1);
      expect(pairing[0]).toMatchObject({
        type: EventType.CUSTOM,
        name: NEXUS_UNRESOLVED_TEXT_PAIRING_EVENT,
        streamEventId: 12,
        value: {
          sessionId: "s_pair",
          status: "unresolved_text_pairing",
          resolution: "ambiguous_equal_text",
          candidateOrigins,
        },
      });
      expect((pairing[0]?.value as Record<string, unknown>).candidateText).toBeUndefined();
      expect(JSON.stringify(pairing[0])).not.toContain("ABZ");
    };

    try {
      const snapshot = await loadAgentSessionSnapshot("s_pair", "pair", { client: db });
      assertTextAndPairing(snapshot.events as Array<Record<string, unknown>>);

      let bracket = newBracket();
      const relayEvents: Array<Record<string, unknown>> = [];
      let sawTurnEnd = false;
      const handle = createMaterializedTurnRelay("s_pair", { client: db, pollMs: 5 })({
        onEvent(event) {
          if (event.type !== "agent.update") return;
          if (event.kind === "turn_end") {
            relayEvents.push(...(closeRun(bracket) as unknown as Array<Record<string, unknown>>));
            bracket = newBracket();
            sawTurnEnd = true;
            return;
          }
          const mapped = acpToAguiEvents(event, bracket);
          bracket = mapped.bracket;
          relayEvents.push(...(mapped.events as unknown as Array<Record<string, unknown>>));
        },
      });
      try {
        await waitFor(() => sawTurnEnd);
        assertTextAndPairing(relayEvents);
      } finally {
        handle.close();
      }
    } finally {
      db.close();
    }
  });

  it("replays a marker-only unresolved_text_pairing row through snapshot and finalized-turn relay", async () => {
    const db = await createStore();
    const candidateOrigins = [
      { source: "transcript", messageId: "model-only" },
      { source: "message_display", messageId: "hook-only" },
    ];
    await db.batch([
      {
        sql:
          "INSERT INTO agent_session_turns (id, session_id, status, first_stream_event_id, " +
          "last_stream_event_id, started_at, updated_at, finalized_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        args: ["turn_pair_only", "s_pair_only", "final", 20, 23, 200, 220, 220],
      },
      {
        sql:
          "INSERT INTO agent_session_messages (id, session_id, turn_id, ordinal, role, author, " +
          "content_json, status, first_stream_event_id, last_stream_event_id, created_at, updated_at, finalized_at) " +
          "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        args: [
          "m_pair_only",
          "s_pair_only",
          "turn_pair_only",
          0,
          "assistant",
          null,
          JSON.stringify({
            schema: 1,
            blocks: [],
            metadata: {
              records: [
                {
                  status: "unresolved_text_pairing",
                  resolution: "ambiguous_equal_text",
                  candidateOrigins,
                  streamEventId: 22,
                },
              ],
            },
          }),
          "final",
          22,
          22,
          200,
          219,
          220,
        ],
      },
    ]);

    const assertMarkerOnly = (events: Array<Record<string, unknown>>) => {
      expect(events.some((e) => e.type === EventType.TEXT_MESSAGE_START)).toBe(false);
      expect(events.some((e) => String(e.type).startsWith("REASONING_MESSAGE_"))).toBe(false);
      expect(
        events.some((e) => e.type === EventType.CUSTOM && e.name === NEXUS_COMMANDS_EVENT),
      ).toBe(false);
      const pairing = events.filter(
        (e) => e.type === EventType.CUSTOM && e.name === NEXUS_UNRESOLVED_TEXT_PAIRING_EVENT,
      );
      expect(pairing).toHaveLength(1);
      expect(pairing[0]).toMatchObject({
        type: EventType.CUSTOM,
        name: NEXUS_UNRESOLVED_TEXT_PAIRING_EVENT,
        streamEventId: 22,
        value: {
          sessionId: "s_pair_only",
          status: "unresolved_text_pairing",
          resolution: "ambiguous_equal_text",
          candidateOrigins,
        },
      });
    };

    try {
      const snapshot = await loadAgentSessionSnapshot("s_pair_only", "pair-only", { client: db });
      expect(types(snapshot.events as Array<Record<string, unknown>>)).toEqual([
        EventType.RUN_STARTED,
        EventType.CUSTOM,
        EventType.RUN_FINISHED,
      ]);
      assertMarkerOnly(snapshot.events as Array<Record<string, unknown>>);

      let bracket = newBracket();
      const relayEvents: Array<Record<string, unknown>> = [];
      let sawTurnEnd = false;
      const handle = createMaterializedTurnRelay("s_pair_only", { client: db, pollMs: 5 })({
        onEvent(event) {
          if (event.type !== "agent.update") return;
          if (event.kind === "turn_end") {
            relayEvents.push(...(closeRun(bracket) as unknown as Array<Record<string, unknown>>));
            bracket = newBracket();
            sawTurnEnd = true;
            return;
          }
          const mapped = acpToAguiEvents(event, bracket);
          bracket = mapped.bracket;
          relayEvents.push(...(mapped.events as unknown as Array<Record<string, unknown>>));
        },
      });
      try {
        await waitFor(() => sawTurnEnd);
        assertMarkerOnly(relayEvents);
      } finally {
        handle.close();
      }
    } finally {
      db.close();
    }
  });
});
