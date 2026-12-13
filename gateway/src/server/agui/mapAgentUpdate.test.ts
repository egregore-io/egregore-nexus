// Tests for `acpToAguiEvents` (agent.update → AG-UI BaseEvent[]) and its
// bracket machinery. Relocated from `map.test.ts`.
import { describe, it, expect } from "vitest";
import { EventType } from "@ag-ui/client";
import type { BaseEvent } from "@ag-ui/client";
import {
  acpToAguiEvents,
  closeRun,
  newBracket,
} from "@server/agui/mapAgentUpdate";
import type { AgentUpdateEvent } from "@server/agui/mapAgentUpdate";
import { newConversationState, reduceAguiEvents } from "../../modules/pane/aguiConversation";

// Build a contract `agent.update` event (the shape `acpToAguiEvents` consumes).
function upd(
  kind: AgentUpdateEvent["kind"],
  data: unknown,
  sessionId = "s_ben",
): AgentUpdateEvent {
  return { type: "agent.update", sessionId, kind, data };
}

// Drive a sequence of updates through the mapper, threading the bracket, and
// return the flat list of emitted events (+ the final bracket for closeRun).
function run(updates: AgentUpdateEvent[]) {
  let bracket = newBracket();
  const events: BaseEvent[] = [];
  for (const u of updates) {
    const out = acpToAguiEvents(u, bracket);
    events.push(...out.events);
    bracket = out.bracket;
  }
  return { events, bracket };
}

const types = (events: BaseEvent[]) => events.map((e) => e.type);

describe("acpToAguiEvents (agent.update → AG-UI BaseEvent[])", () => {
  it.each(["text", "thinking", "user_input"] as const)(
    "passes producer-stamped %s IDs through verbatim without nexusMessageOrigin",
    (kind) => {
      const idField = kind === "user_input" ? "clientMessageId" : "itemId";
      const event = upd(kind, {
        text: "same native occurrence",
        [idField]: `producer_${kind}_1`,
        streamEventId: 40557,
      });
      const replay = newBracket();
      const live = newBracket();
      live.seq = 41;
      const liveEvents = acpToAguiEvents(event, live).events;
      const replayEvents = acpToAguiEvents(event, replay).events;
      expect(liveEvents).toEqual(replayEvents);
      for (const emitted of liveEvents) {
        expect(emitted).toHaveProperty("messageId", `producer_${kind}_1`);
        expect(emitted).not.toHaveProperty("nexusMessageOrigin");
      }
    },
  );

  it("guards legacy missing-ID text, thinking, and user_input rows without crashing or attaching nexusMessageOrigin", () => {
    const { events, bracket } = run([
      upd("user_input", { text: "old prompt" }),
      upd("thinking", { text: "old thought" }),
      upd("text", { text: "first" }),
      upd("text", { text: " second" }),
    ]);
    const final = [...events, ...closeRun(bracket)];
    expect(final.length).toBeGreaterThan(0);
    for (const event of final) {
      expect(event).not.toHaveProperty("nexusMessageOrigin");
      const record = event as unknown as Record<string, unknown>;
      if ("messageId" in record) {
        expect(typeof record.messageId).toBe("string");
        expect((record.messageId as string).length).toBeGreaterThan(0);
      }
    }
  });

  it("marks repeated and replaced structured tool input as complete snapshots", () => {
    const values = [{ command: "pwd" }, { command: "pwd" }, { command: "ls" }, {}];
    const { events } = run(values.map((input) => upd("tool_call", {
      id: "native-call", tool: "bash", input,
    })));
    const args = events.filter((event) => event.type === EventType.TOOL_CALL_ARGS);
    expect(args).toEqual(values.map((input) => ({
      type: EventType.TOOL_CALL_ARGS,
      toolCallId: "native-call",
      delta: JSON.stringify(input),
      append: false,
    })));
  });

  it("passes native itemId through verbatim without attaching nexusMessageOrigin", () => {
    const native = run([
      upd("text", { itemId: "acp_msg_1", text: "first", streamEventId: 41 }),
      upd("text", { itemId: "acp_msg_1", text: " second", streamEventId: 42 }),
    ]);
    for (const event of [...native.events, ...closeRun(native.bracket)]) {
      expect(event).not.toHaveProperty("nexusMessageOrigin");
      expect(event).toHaveProperty("messageId", "acp_msg_1");
    }
  });

  it("preserves actual tool output through the Gateway reducer with replacement args", () => {
    const { events } = run([
      ...[{ command: "pwd" }, { command: "pwd" }, { command: "ls" }, {}].map((input) =>
        upd("tool_call", { id: "call", tool: "bash", input })),
      upd("tool_call", { id: "call", status: "failed", content: "native error output" }),
    ]);
    let state = newConversationState();
    for (const event of [
      { type: EventType.RUN_STARTED, threadId: "s_ben", runId: "run" } as BaseEvent,
      ...events,
      { type: EventType.RUN_FINISHED, threadId: "s_ben", runId: "run" } as BaseEvent,
    ]) state = reduceAguiEvents(state, event);
    expect(state.messages).toHaveLength(1);
    // This consumer intentionally does not display args; snapshots must not
    // create extra blocks or erase the separately supplied native output/error.
    expect(state.messages[0]?.blocks).toEqual([
      { b: "toolcall", name: "bash", status: "error", output: "native error output" },
    ]);
  });

  it("brackets the canonical turn: thinking a/b → tool(id1) start+result → text → closeRun", () => {
    const { events, bracket } = run([
      upd("thinking", { text: "a" }),
      upd("thinking", { text: "b" }),
      upd("tool_call", { id: "id1", title: "grep", status: "pending" }),
      upd("tool_call", { id: "id1", status: "completed", content: "done" }),
      upd("text", { text: "hi" }),
    ]);
    const final = [...events, ...closeRun(bracket)];

    expect(types(final)).toEqual([
      EventType.REASONING_MESSAGE_START,
      EventType.REASONING_MESSAGE_CONTENT,
      EventType.REASONING_MESSAGE_CONTENT,
      EventType.REASONING_MESSAGE_END,
      EventType.TOOL_CALL_START,
      EventType.TOOL_CALL_RESULT,
      EventType.TEXT_MESSAGE_START,
      EventType.TEXT_MESSAGE_CONTENT,
      EventType.TEXT_MESSAGE_END,
    ]);

    // Reasoning deltas carry the chunk text.
    const contents = final.filter(
      (e) => e.type === EventType.REASONING_MESSAGE_CONTENT,
    ) as Array<BaseEvent & { delta: string }>;
    expect(contents.map((e) => e.delta)).toEqual(["a", "b"]);

    // Tool-call start/result keyed by the data id.
    const start = final.find((e) => e.type === EventType.TOOL_CALL_START) as
      | (BaseEvent & { toolCallId: string; toolCallName: string })
      | undefined;
    expect(start?.toolCallId).toBe("id1");
    expect(start?.toolCallName).toBe("grep");
    const result = final.find((e) => e.type === EventType.TOOL_CALL_RESULT) as
      | (BaseEvent & { toolCallId: string; content: string })
      | undefined;
    expect(result?.toolCallId).toBe("id1");
    expect(result?.content).toBe("done");

    // The text delta carries "hi".
    const textContent = final.find(
      (e) => e.type === EventType.TEXT_MESSAGE_CONTENT,
    ) as (BaseEvent & { delta: string }) | undefined;
    expect(textContent?.delta).toBe("hi");
  });

  it("does NOT re-emit TOOL_CALL_START for an already-open tool-call id", () => {
    const { events } = run([
      upd("tool_call", { id: "id1", title: "grep" }),
      upd("tool_call", { id: "id1", input: { q: "foo" } }),
      upd("tool_call", { id: "id1", status: "completed", content: "ok" }),
    ]);
    const starts = events.filter((e) => e.type === EventType.TOOL_CALL_START);
    expect(starts).toHaveLength(1);
    // The middle update with new args emits TOOL_CALL_ARGS, the last a RESULT.
    expect(types(events)).toEqual([
      EventType.TOOL_CALL_START,
      EventType.TOOL_CALL_ARGS,
      EventType.TOOL_CALL_RESULT,
    ]);
  });

  it("keeps one native text item bracketed across an interleaved tool call", () => {
    const { events, bracket } = run([
      upd("text", { itemId: "am1", text: "checking the" }),
      upd("tool_call", {
        id: "tc1",
        tool: "shell",
        status: "completed",
        output: "focused.test.ts",
      }),
      upd("text", { itemId: "am1", text: " focused test" }),
    ]);
    const final = [...events, ...closeRun(bracket)];

    expect(types(final)).toEqual([
      EventType.TEXT_MESSAGE_START,
      EventType.TEXT_MESSAGE_CONTENT,
      EventType.TOOL_CALL_START,
      EventType.TOOL_CALL_RESULT,
      EventType.TEXT_MESSAGE_CONTENT,
      EventType.TEXT_MESSAGE_END,
    ]);
    expect(final.filter((event) => event.type === EventType.TEXT_MESSAGE_START)).toEqual([
      expect.objectContaining({ messageId: "am1", role: "assistant" }),
    ]);
    expect(final.filter((event) => event.type === EventType.TEXT_MESSAGE_CONTENT)).toEqual([
      expect.objectContaining({ messageId: "am1", delta: "checking the" }),
      expect.objectContaining({ messageId: "am1", delta: " focused test" }),
    ]);
    expect(final.filter((event) => event.type === EventType.TEXT_MESSAGE_END)).toEqual([
      expect.objectContaining({ messageId: "am1" }),
    ]);
  });

  it("maps contract output to TOOL_CALL_RESULT so shell output is visible", () => {
    const { events } = run([
      upd("tool_call", { id: "cmd1", title: "cargo test", status: "in_progress", output: "running\\n" }),
      upd("tool_call", { id: "cmd1", title: "cargo test", status: "completed", output: "running\\nok\\n" }),
    ]);

    expect(types(events)).toEqual([
      EventType.TOOL_CALL_START,
      EventType.TOOL_CALL_RESULT,
      EventType.TOOL_CALL_RESULT,
    ]);
    const results = events.filter((e) => e.type === EventType.TOOL_CALL_RESULT) as Array<
      BaseEvent & { content: string; append?: boolean; status?: string }
    >;
    expect(results[0]).toMatchObject({ content: "running\\n", append: true, status: "in_progress" });
    expect(results[1]).toMatchObject({ content: "running\\nok\\n", append: false, status: "completed" });
  });

  it("opens a NEW message block when the message channel changes (text→thinking)", () => {
    const { events, bracket } = run([
      upd("text", { text: "x" }),
      upd("thinking", { text: "y" }),
    ]);
    const final = [...events, ...closeRun(bracket)];
    expect(types(final)).toEqual([
      EventType.TEXT_MESSAGE_START,
      EventType.TEXT_MESSAGE_CONTENT,
      EventType.TEXT_MESSAGE_END, // text block closed on channel change
      EventType.REASONING_MESSAGE_START,
      EventType.REASONING_MESSAGE_CONTENT,
      EventType.REASONING_MESSAGE_END, // closed by closeRun
    ]);
  });

  it("maps plan → STATE_DELTA (a JSON-Patch the lens reader tolerates)", () => {
    const { events } = run([
      upd("plan", { entries: [{ content: "step 1", status: "pending" }] }),
    ]);
    expect(types(events)).toEqual([EventType.STATE_DELTA]);
    const ev = events[0] as BaseEvent & { delta: unknown[] };
    expect(Array.isArray(ev.delta)).toBe(true);
    // JSON-Patch op replacing the plan in shared state.
    expect(ev.delta[0]).toMatchObject({ op: "replace", path: "/plan" });
  });

  it("maps commands → CUSTOM nexus.commands", () => {
    const { events } = run([
      upd("commands", { commands: [{ name: "compact" }, { name: "clear" }] }),
    ]);
    expect(types(events)).toEqual([EventType.CUSTOM]);
    const ev = events[0] as BaseEvent & { name: string; value: unknown };
    expect(ev.name).toBe("nexus.commands");
    expect(ev.value).toMatchObject({
      sessionId: "s_ben",
      commands: [{ name: "compact" }, { name: "clear" }],
    });
  });

  it("maps unresolved_text_pairing without splitting open text or emitting reasoning", () => {
    const { events, bracket } = run([
      upd("text", { text: "AB" }),
      upd("commands", {
        commands: [],
        status: "unresolved_text_pairing",
        resolution: "ambiguous_equal_text",
        candidateOrigins: [
          { source: "transcript", messageId: "model-A" },
          { source: "message_display", messageId: "hook-A" },
        ],
      }),
      upd("text", { text: "Z" }),
    ]);
    const final = [...events, ...closeRun(bracket)];
    expect(types(final)).toEqual([
      EventType.TEXT_MESSAGE_START,
      EventType.TEXT_MESSAGE_CONTENT,
      EventType.CUSTOM,
      EventType.TEXT_MESSAGE_CONTENT,
      EventType.TEXT_MESSAGE_END,
    ]);
    const startId = (final[0] as BaseEvent & { messageId: string }).messageId;
    expect((final[1] as BaseEvent & { messageId: string; delta: string })).toMatchObject({
      messageId: startId,
      delta: "AB",
    });
    expect((final[3] as BaseEvent & { messageId: string; delta: string })).toMatchObject({
      messageId: startId,
      delta: "Z",
    });
    expect((final[4] as BaseEvent & { messageId: string }).messageId).toBe(startId);
    const custom = final[2] as BaseEvent & { name: string; value: Record<string, unknown> };
    expect(custom.name).toBe("nexus.unresolved_text_pairing");
    expect(custom.value).toEqual({
      sessionId: "s_ben",
      status: "unresolved_text_pairing",
      resolution: "ambiguous_equal_text",
      candidateOrigins: [
        { source: "transcript", messageId: "model-A" },
        { source: "message_display", messageId: "hook-A" },
      ],
    });
  });

  it("maps user_input clientMessageId to the AG-UI user message id", () => {
    const { events } = run([
      upd("user_input", { text: "hello agent", clientMessageId: "you:123:1" }),
    ]);

    expect(types(events)).toEqual([
      EventType.TEXT_MESSAGE_START,
      EventType.TEXT_MESSAGE_CONTENT,
      EventType.TEXT_MESSAGE_END,
    ]);
    expect(events[0]).toMatchObject({
      type: EventType.TEXT_MESSAGE_START,
      messageId: "you:123:1",
      role: "user",
    });
    expect(events[1]).toMatchObject({
      type: EventType.TEXT_MESSAGE_CONTENT,
      messageId: "you:123:1",
      delta: "hello agent",
    });
    expect(events[2]).toMatchObject({
      type: EventType.TEXT_MESSAGE_END,
      messageId: "you:123:1",
    });
  });

  it("preserves authenticated human provenance on live user_input events", () => {
    const { events } = run([
      upd("user_input", {
        text: "hello target",
        clientMessageId: "you:123:2",
        name: "alice",
        kind: "human",
      }),
    ]);

    for (const event of events) {
      expect(event).toMatchObject({
        name: "alice",
        kind: "human",
      });
      expect(event).not.toMatchObject({ name: "ben" });
    }
  });

  it("preserves initial_prompt metadata on user_input AG-UI events", () => {
    const { events } = run([
      upd("user_input", {
        text: "You are Ada.",
        clientMessageId: "initial-prompt:s_ada",
        source: "initial_prompt",
        name: "ada",
        harness: "codex",
        runtimeId: "s_ada",
      }),
    ]);

    expect(types(events)).toEqual([
      EventType.TEXT_MESSAGE_START,
      EventType.TEXT_MESSAGE_CONTENT,
      EventType.TEXT_MESSAGE_END,
    ]);
    for (const ev of events) {
      expect(ev).toMatchObject({
        source: "initial_prompt",
        name: "ada",
        harness: "codex",
        runtimeId: "s_ada",
      });
    }
  });

  it("dedupes a native user_input echo when the synthetic row already had a clientMessageId", () => {
    const { events } = run([
      upd("user_input", { text: "hello agent", clientMessageId: "you:123:1" }),
      upd("user_input", { text: "hello agent" }),
    ]);

    expect(types(events)).toEqual([
      EventType.TEXT_MESSAGE_START,
      EventType.TEXT_MESSAGE_CONTENT,
      EventType.TEXT_MESSAGE_END,
    ]);
    expect(events[0]).toMatchObject({
      type: EventType.TEXT_MESSAGE_START,
      messageId: "you:123:1",
      role: "user",
    });
  });

  it("T-1174: suppresses duplicate live user_input when a rewind sibling shares parentUuid and text", () => {
    const { events } = run([
      upd("user_input", {
        text: "was my lens supposed to open? cause it didnt",
        clientMessageId: "claude_user:p1:100",
        parentUuid: "1e0ef0e9-32df-4b57-8109-ce80c2a0229f",
      }),
      upd("user_input", {
        text: "was my lens supposed to open? cause it didnt",
        clientMessageId: "claude_user:p2:200",
        parentUuid: "1e0ef0e9-32df-4b57-8109-ce80c2a0229f",
      }),
    ]);

    expect(types(events)).toEqual([
      EventType.TEXT_MESSAGE_START,
      EventType.TEXT_MESSAGE_CONTENT,
      EventType.TEXT_MESSAGE_END,
    ]);
    expect(events[0]).toMatchObject({
      type: EventType.TEXT_MESSAGE_START,
      messageId: "claude_user:p1:100",
      role: "user",
    });
  });

  it("T-1178: disambiguates messageId when a closed text itemId reappears after interleaved user_input", () => {
    const { events } = run([
      upd("text", { text: "Right — `nexus-bus` MCP itself", itemId: "acp_msg_4842" }),
      upd("user_input", { text: "can you check", clientMessageId: "lens:steer:1" }),
      upd("text", { text: " should have worked", itemId: "acp_msg_4842" }),
      upd("text", { text: " out of the box", itemId: "acp_msg_4842" }),
    ]);

    const assistantStarts = events.filter(
      (ev) => ev.type === EventType.TEXT_MESSAGE_START && (ev as Record<string, unknown>).role === "assistant",
    ) as Array<BaseEvent & { messageId: string }>;
    expect(assistantStarts).toHaveLength(2);
    expect(assistantStarts[0]!.messageId).toBe("acp_msg_4842");
    expect(assistantStarts[1]!.messageId).not.toBe("acp_msg_4842");

    const secondId = assistantStarts[1]!.messageId;
    const secondContents = events
      .filter(
        (ev) =>
          ev.type === EventType.TEXT_MESSAGE_CONTENT &&
          (ev as Record<string, unknown>).messageId === secondId,
      )
      .map((ev) => (ev as Record<string, unknown>).delta)
      .join("");
    expect(secondContents).toBe(" should have worked out of the box");
  });

  it("T-1330: keeps a single assistant text bubble when updates for an already-open tool call interleave", () => {
    const { events, bracket } = run([
      upd("tool_call", {
        id: "exec_1",
        tool: "shell",
        status: "in_progress",
        input: { command: "node /tmp/diff.cjs" },
      }),
      upd("text", {
        text: "All 24 captures fit their pane width, including the",
        itemId: "acp_msg_t1330",
      }),
      upd("tool_call", {
        id: "exec_1",
        status: "in_progress",
      }),
      upd("text", {
        text: " live Board's filters",
        itemId: "acp_msg_t1330",
      }),
      upd("tool_call", {
        id: "exec_1",
        status: "completed",
        output: { exit_code: 0, formatted_output: "ok" },
      }),
      upd("text", {
        text: " and empty drop targets.",
        itemId: "acp_msg_t1330",
      }),
    ]);

    const assistantStarts = events.filter(
      (ev) => ev.type === EventType.TEXT_MESSAGE_START && (ev as Record<string, unknown>).role === "assistant",
    ) as Array<BaseEvent & { messageId: string }>;
    const assistantEndsBeforeClose = events.filter(
      (ev) => ev.type === EventType.TEXT_MESSAGE_END,
    );
    expect(assistantStarts).toHaveLength(1);
    expect(assistantStarts[0]!.messageId).toBe("acp_msg_t1330");
    expect(assistantEndsBeforeClose).toHaveLength(0);

    const deltas = events
      .filter((ev) => ev.type === EventType.TEXT_MESSAGE_CONTENT)
      .map((ev) => ({
        messageId: (ev as Record<string, unknown>).messageId,
        delta: (ev as Record<string, unknown>).delta,
      }));
    expect(deltas.every((d) => d.messageId === "acp_msg_t1330")).toBe(true);
    expect(deltas.map((d) => d.delta).join("")).toBe(
      "All 24 captures fit their pane width, including the live Board's filters and empty drop targets.",
    );

    const toolStarts = events.filter((ev) => ev.type === EventType.TOOL_CALL_START);
    const toolResults = events.filter((ev) => ev.type === EventType.TOOL_CALL_RESULT);
    expect(toolStarts).toHaveLength(1);
    expect(toolResults).toHaveLength(1);

    const closed = closeRun(bracket);
    expect(types(closed)).toEqual([EventType.TEXT_MESSAGE_END]);
    expect((closed[0] as Record<string, unknown>).messageId).toBe("acp_msg_t1330");
  });

  it("closeRun on an empty bracket emits nothing", () => {
    expect(closeRun(newBracket())).toEqual([]);
  });

  // --- C-TOOL v1 (docs/tool-call-contract.md) --------------------------------

  it("prefers the canonical tool name over the display title", () => {
    const { events } = run([
      upd("tool_call", {
        id: "t1",
        tool: "shell",
        title: "/usr/bin/zsh -lc 'ls'",
        input: { command: "ls" },
      }),
    ]);
    const start = events.find((e) => e.type === EventType.TOOL_CALL_START) as
      | (BaseEvent & { toolCallName: string })
      | undefined;
    expect(start?.toolCallName).toBe("shell");
  });

  it("single-encodes structured input: TOOL_CALL_ARGS.delta parses back to the object", () => {
    const input = { file_path: "/tmp/a.md", content: "hi", nested: { n: 1 } };
    const { events } = run([
      upd("tool_call", { id: "t2", tool: "write", input }),
    ]);
    const args = events.find((e) => e.type === EventType.TOOL_CALL_ARGS) as
      | (BaseEvent & { delta: string })
      | undefined;
    expect(args).toBeDefined();
    const parsed: unknown = JSON.parse(args?.delta ?? "");
    expect(parsed).toEqual(input);
    expect(typeof parsed).toBe("object");
  });

  it("emits RESULT from the contract output field", () => {
    const { events } = run([
      upd("tool_call", { id: "t3", tool: "shell", input: { command: "pwd" } }),
      upd("tool_call", { id: "t3", status: "completed", output: "/tmp" }),
    ]);
    const result = events.find((e) => e.type === EventType.TOOL_CALL_RESULT) as
      | (BaseEvent & { content: string })
      | undefined;
    expect(result?.content).toBe("/tmp");
  });

  // --- Symptom 2 (R1/R2): status-only terminal tool completions & partial-patch merge ---

  it.each([
    ["completed", "ok"],
    ["failed", "error"],
    ["error", "error"],
    ["done", "ok"],
    ["success", "ok"],
    ["cancelled", "ok"],
    ["canceled", "ok"],
  ] as const)(
    "closes a status-only %s tool call with empty append-mode result and preserves status",
    (terminalStatus, reducerStatus) => {
      const { events } = run([
        upd("tool_call", { id: "tc-status-only", tool: "shell", status: "pending" }),
        upd("tool_call", { id: "tc-status-only", status: terminalStatus }),
      ]);

      expect(types(events)).toEqual([
        EventType.TOOL_CALL_START,
        EventType.TOOL_CALL_RESULT,
      ]);
      const result = events.find((e) => e.type === EventType.TOOL_CALL_RESULT);
      expect(result).toEqual({
        type: EventType.TOOL_CALL_RESULT,
        messageId: "tc-status-only:result",
        toolCallId: "tc-status-only",
        content: "",
        role: "tool",
        status: terminalStatus,
        append: true,
      });

      // Verify downstream AG-UI reducer closes the tool card with no invented output.
      let state = newConversationState();
      for (const event of [
        { type: EventType.RUN_STARTED, threadId: "s_ben", runId: "run" } as BaseEvent,
        ...events,
        { type: EventType.RUN_FINISHED, threadId: "s_ben", runId: "run" } as BaseEvent,
      ]) state = reduceAguiEvents(state, event);
      expect(state.messages[0]?.blocks).toEqual([
        { b: "toolcall", name: "shell", status: reducerStatus, output: "" },
      ]);
    },
  );

  it.each([
    ["completed", "ok", "important observed output\n"],
    ["failed", "error", "stderr: permission denied\n"],
  ] as const)(
    "R1: preserves previously streamed in_progress output when closed by a status-only %s update",
    (terminalStatus, reducerStatus, streamedOutput) => {
      const { events, bracket } = run([
        upd("tool_call", { id: "tc", tool: "shell", status: "in_progress", output: streamedOutput }),
        upd("tool_call", { id: "tc", status: terminalStatus }),
      ]);
      const final = [...events, ...closeRun(bracket)];

      expect(types(final)).toEqual([
        EventType.TOOL_CALL_START,
        EventType.TOOL_CALL_RESULT,
        EventType.TOOL_CALL_RESULT,
      ]);
      const results = final.filter((e) => e.type === EventType.TOOL_CALL_RESULT);
      expect(results[0]).toMatchObject({ content: streamedOutput, status: "in_progress", append: true });
      expect(results[1]).toMatchObject({ content: "", status: terminalStatus, append: true });

      let state = newConversationState();
      for (const event of [
        { type: EventType.RUN_STARTED, threadId: "s_ben", runId: "run" } as BaseEvent,
        ...final,
        { type: EventType.RUN_FINISHED, threadId: "s_ben", runId: "run" } as BaseEvent,
      ]) state = reduceAguiEvents(state, event);
      expect(state.messages[0]?.blocks).toEqual([
        { b: "toolcall", name: "shell", status: reducerStatus, output: streamedOutput },
      ]);
    },
  );

  it.each(["content", "output"] as const)(
    "R1 mirror: preserves explicit empty %s snapshot replacement on terminal completion",
    (field) => {
      const { events } = run([
        upd("tool_call", { id: "tc-empty", tool: "shell", status: "in_progress", output: "old" }),
        upd("tool_call", { id: "tc-empty", status: "completed", [field]: "" }),
      ]);

      const results = events.filter((e) => e.type === EventType.TOOL_CALL_RESULT);
      expect(results).toHaveLength(2);
      expect(results[1]).toMatchObject({ content: "", status: "completed", append: false });

      let state = newConversationState();
      for (const event of [
        { type: EventType.RUN_STARTED, threadId: "s_ben", runId: "run" } as BaseEvent,
        ...events,
        { type: EventType.RUN_FINISHED, threadId: "s_ben", runId: "run" } as BaseEvent,
      ]) state = reduceAguiEvents(state, event);
      expect(state.messages[0]?.blocks).toEqual([
        { b: "toolcall", name: "shell", status: "ok", output: "" },
      ]);
    },
  );

  it("emits no TOOL_CALL_RESULT for an in_progress status-only update without content", () => {
    const { events } = run([
      upd("tool_call", { id: "tc-prog", tool: "shell", status: "pending" }),
      upd("tool_call", { id: "tc-prog", status: "in_progress" }),
    ]);

    expect(types(events)).toEqual([EventType.TOOL_CALL_START]);
  });

  it("deduplicates redundant status-only closures and exact streamEventId replays without reopening", () => {
    const { events } = run([
      upd("tool_call", { id: "tc-dup", tool: "shell", status: "pending", streamEventId: 10 }),
      upd("tool_call", { id: "tc-dup", status: "completed", streamEventId: 11 }),
      upd("tool_call", { id: "tc-dup", status: "completed" }),
      upd("tool_call", { id: "tc-dup", status: "completed", content: "final", streamEventId: 12 }),
      upd("tool_call", { id: "tc-dup", status: "completed", content: "final", streamEventId: 12 }),
      upd("tool_call", { id: "tc-dup", status: "completed", streamEventId: 13 }),
    ]);

    expect(types(events)).toEqual([
      EventType.TOOL_CALL_START,
      EventType.TOOL_CALL_RESULT,
      EventType.TOOL_CALL_RESULT,
    ]);
    expect(events.filter((e) => e.type === EventType.TOOL_CALL_START)).toHaveLength(1);
    const results = events.filter((e) => e.type === EventType.TOOL_CALL_RESULT);
    expect(results).toEqual([
      expect.objectContaining({ toolCallId: "tc-dup", content: "", status: "completed", append: true }),
      expect.objectContaining({ toolCallId: "tc-dup", content: "final", status: "completed", append: false }),
    ]);
  });

  it("R2: merges genuine delayed content and distinct args patches after status-only completion without reopening or splitting text", () => {
    const { events, bracket } = run([
      upd("tool_call", { id: "tc-late", tool: "shell", status: "pending", streamEventId: 20 }),
      upd("tool_call", { id: "tc-late", status: "completed", streamEventId: 21 }),
      upd("text", { text: "after tool" }),
      upd("tool_call", { id: "tc-late", status: "completed", content: "actual delayed result", input: { cmd: "x" }, streamEventId: 22 }),
      // Exact streamEventId replay of the delayed patch is suppressed; distinct late patch still merges without reverting terminal status.
      upd("tool_call", { id: "tc-late", status: "completed", content: "actual delayed result", input: { cmd: "x" }, streamEventId: 22 }),
      upd("tool_call", { id: "tc-late", status: "in_progress", content: "actual delayed result v2", streamEventId: 23 }),
      upd("text", { text: " still same bubble" }),
    ]);
    const final = [...events, ...closeRun(bracket)];

    expect(types(final)).toEqual([
      EventType.TOOL_CALL_START,
      EventType.TOOL_CALL_RESULT,
      EventType.TEXT_MESSAGE_START,
      EventType.TEXT_MESSAGE_CONTENT,
      EventType.TOOL_CALL_ARGS,
      EventType.TOOL_CALL_RESULT,
      EventType.TOOL_CALL_RESULT,
      EventType.TEXT_MESSAGE_CONTENT,
      EventType.TEXT_MESSAGE_END,
    ]);
    expect(final.filter((e) => e.type === EventType.TOOL_CALL_START)).toHaveLength(1);
    expect(final.filter((e) => e.type === EventType.TOOL_CALL_ARGS)).toEqual([
      {
        type: EventType.TOOL_CALL_ARGS,
        toolCallId: "tc-late",
        delta: JSON.stringify({ cmd: "x" }),
        append: false,
        streamEventId: 22,
      },
    ]);
    const results = final.filter((e) => e.type === EventType.TOOL_CALL_RESULT);
    expect(results).toEqual([
      expect.objectContaining({ toolCallId: "tc-late", content: "", status: "completed", append: true }),
      expect.objectContaining({ toolCallId: "tc-late", content: "actual delayed result", status: "completed", append: false }),
      expect.objectContaining({ toolCallId: "tc-late", content: "actual delayed result v2", status: "completed", append: false }),
    ]);

    // Verify Gateway reducer retains one card, terminal status, delayed result, and one unsplit text bubble.
    let state = newConversationState();
    for (const event of [
      { type: EventType.RUN_STARTED, threadId: "s_ben", runId: "run" } as BaseEvent,
      ...final,
      { type: EventType.RUN_FINISHED, threadId: "s_ben", runId: "run" } as BaseEvent,
    ]) state = reduceAguiEvents(state, event);
    expect(state.messages[0]?.blocks).toEqual([
      { b: "toolcall", name: "shell", status: "ok", output: "actual delayed result v2" },
      { b: "p", runs: [{ t: "text", v: "after tool still same bubble" }] },
    ]);
  });

  it("preserves identical in_progress chunks and normal multi-chunk streaming followed by final completed content", () => {
    const { events } = run([
      upd("tool_call", { id: "tc-stream", tool: "shell", status: "in_progress", output: ".", streamEventId: 30 }),
      upd("tool_call", { id: "tc-stream", status: "in_progress", output: ".", streamEventId: 31 }),
      upd("tool_call", { id: "tc-stream", status: "completed", output: "..done\n", streamEventId: 32 }),
      // Exact streamEventId replay of final completed result is suppressed.
      upd("tool_call", { id: "tc-stream", status: "completed", output: "..done\n", streamEventId: 32 }),
    ]);

    expect(types(events)).toEqual([
      EventType.TOOL_CALL_START,
      EventType.TOOL_CALL_RESULT,
      EventType.TOOL_CALL_RESULT,
      EventType.TOOL_CALL_RESULT,
    ]);
    const results = events.filter((e) => e.type === EventType.TOOL_CALL_RESULT) as Array<
      BaseEvent & { content: string; append?: boolean; status?: string }
    >;
    expect(results.map((r) => ({ content: r.content, status: r.status, append: r.append }))).toEqual([
      { content: ".", status: "in_progress", append: true },
      { content: ".", status: "in_progress", append: true },
      { content: "..done\n", status: "completed", append: false },
    ]);
  });

  // --- r5 R1/R2 controls: delayed deltas after terminal closure & occurrence-aware dedup ---

  it.each([
    ["completed", "ok", "prefix ", "suffix"],
    ["failed", "error", "err-prefix ", "err-suffix"],
  ] as const)(
    "r5 R1: delayed in_progress output delta after status-only %s appends onto prefix while staying terminal",
    (terminalStatus, reducerStatus, prefix, suffix) => {
      const { events, bracket } = run([
        upd("tool_call", { id: "tc-r1", tool: "shell", status: "in_progress", output: prefix }),
        upd("tool_call", { id: "tc-r1", status: terminalStatus }),
        upd("tool_call", { id: "tc-r1", status: "in_progress", output: suffix }),
      ]);
      const final = [...events, ...closeRun(bracket)];

      expect(final.filter((e) => e.type === EventType.TOOL_CALL_START)).toHaveLength(1);
      const results = final.filter((e) => e.type === EventType.TOOL_CALL_RESULT);
      expect(results).toEqual([
        expect.objectContaining({ toolCallId: "tc-r1", content: prefix, status: "in_progress", append: true }),
        expect.objectContaining({ toolCallId: "tc-r1", content: "", status: terminalStatus, append: true }),
        expect.objectContaining({ toolCallId: "tc-r1", content: suffix, status: terminalStatus, append: true }),
      ]);

      let state = newConversationState();
      for (const event of [
        { type: EventType.RUN_STARTED, threadId: "s_ben", runId: "run" } as BaseEvent,
        ...final,
        { type: EventType.RUN_FINISHED, threadId: "s_ben", runId: "run" } as BaseEvent,
      ]) state = reduceAguiEvents(state, event);
      expect(state.messages[0]?.blocks).toEqual([
        { b: "toolcall", name: "shell", status: reducerStatus, output: `${prefix}${suffix}` },
      ]);
    },
  );

  it("r5 R2: preserves equal delayed deltas with distinct streamEventIds and suppresses exact same-streamEventId replays", () => {
    const { events, bracket } = run([
      upd("tool_call", { id: "tc-r2", tool: "shell", status: "in_progress", output: "prefix", streamEventId: 98 }),
      upd("tool_call", { id: "tc-r2", status: "completed", streamEventId: 99 }),
      upd("tool_call", { id: "tc-r2", status: "in_progress", output: ".", streamEventId: 100 }),
      // Exact replay of streamEventId 100 must be suppressed.
      upd("tool_call", { id: "tc-r2", status: "in_progress", output: ".", streamEventId: 100 }),
      // Distinct occurrence streamEventId 101 with identical payload "." must be preserved.
      upd("tool_call", { id: "tc-r2", status: "in_progress", output: ".", streamEventId: 101 }),
    ]);
    const final = [...events, ...closeRun(bracket)];

    expect(final.filter((e) => e.type === EventType.TOOL_CALL_START)).toHaveLength(1);
    const results = final.filter((e) => e.type === EventType.TOOL_CALL_RESULT) as Array<
      BaseEvent & { content: string; status?: string; append?: boolean; streamEventId?: number }
    >;
    expect(results.map((r) => ({
      content: r.content, status: r.status, append: r.append, streamEventId: r.streamEventId,
    }))).toEqual([
      { content: "prefix", status: "in_progress", append: true, streamEventId: 98 },
      { content: "", status: "completed", append: true, streamEventId: 99 },
      { content: ".", status: "completed", append: true, streamEventId: 100 },
      { content: ".", status: "completed", append: true, streamEventId: 101 },
    ]);

    let state = newConversationState();
    for (const event of [
      { type: EventType.RUN_STARTED, threadId: "s_ben", runId: "run" } as BaseEvent,
      ...final,
      { type: EventType.RUN_FINISHED, threadId: "s_ben", runId: "run" } as BaseEvent,
    ]) state = reduceAguiEvents(state, event);
    expect(state.messages[0]?.blocks).toEqual([
      { b: "toolcall", name: "shell", status: "ok", output: "prefix.." },
    ]);
  });

  it("r5 R2: never drops ambiguous delayed in_progress deltas when streamEventId is omitted", () => {
    const { events, bracket } = run([
      upd("tool_call", { id: "tc-r2-noid", tool: "shell", status: "pending" }),
      upd("tool_call", { id: "tc-r2-noid", status: "completed" }),
      upd("tool_call", { id: "tc-r2-noid", status: "in_progress", output: "." }),
      upd("tool_call", { id: "tc-r2-noid", status: "in_progress", output: "." }),
    ]);
    const final = [...events, ...closeRun(bracket)];

    expect(final.filter((e) => e.type === EventType.TOOL_CALL_START)).toHaveLength(1);
    let state = newConversationState();
    for (const event of [
      { type: EventType.RUN_STARTED, threadId: "s_ben", runId: "run" } as BaseEvent,
      ...final,
      { type: EventType.RUN_FINISHED, threadId: "s_ben", runId: "run" } as BaseEvent,
    ]) state = reduceAguiEvents(state, event);
    expect(state.messages[0]?.blocks).toEqual([
      { b: "toolcall", name: "shell", status: "ok", output: ".." },
    ]);
  });

  it("property: across 150 seeded random tool-call interleavings, final output matches unchanged base byte-for-byte while terminal status always closes", () => {
    // Reference model of the unchanged base mapper's tool_call output logic (no status-only closure,
    // no terminal-status clamping).
    function mapWithUnchangedBase(updates: AgentUpdateEvent[]): BaseEvent[] {
      const opened = new Set<string>();
      const out: BaseEvent[] = [];
      for (const u of updates) {
        const data = u.data as Record<string, unknown>;
        const id = String(data.id);
        if (!opened.has(id)) {
          opened.add(id);
          out.push({
            type: EventType.TOOL_CALL_START,
            toolCallId: id,
            toolCallName: typeof data.tool === "string" ? data.tool : "tool",
          } as BaseEvent);
        }
        const hasContent = Object.prototype.hasOwnProperty.call(data, "content");
        const hasOutput = Object.prototype.hasOwnProperty.call(data, "output");
        const raw = hasContent ? data.content : hasOutput ? data.output : undefined;
        if (typeof raw === "string") {
          const status = typeof data.status === "string" ? data.status : undefined;
          const append = status === "in_progress" && !hasContent;
          const ev: Record<string, unknown> = {
            type: EventType.TOOL_CALL_RESULT,
            messageId: `${id}:result`,
            toolCallId: id,
            content: raw,
            role: "tool",
            append,
          };
          if (status !== undefined) ev.status = status;
          out.push(ev as BaseEvent);
        }
      }
      return out;
    }

    function foldSingleToolCard(events: BaseEvent[]) {
      let state = newConversationState();
      for (const ev of [
        { type: EventType.RUN_STARTED, threadId: "s_ben", runId: "run" } as BaseEvent,
        ...events,
        { type: EventType.RUN_FINISHED, threadId: "s_ben", runId: "run" } as BaseEvent,
      ]) state = reduceAguiEvents(state, ev);
      const cards = (state.messages[0]?.blocks ?? []).filter((b) => b.b === "toolcall");
      expect(cards).toHaveLength(1);
      return cards[0] as { b: "toolcall"; name: string; status?: string; output?: string };
    }

    const chunks = ["a", ".", "line\n", "prefix ", "suffix", "0"];
    const snapshots = ["", "snap-1", "snap-2", "actual delayed result"];
    const terminalStatuses = ["completed", "failed"] as const;

    for (let seed = 1; seed <= 150; seed++) {
      let s = (seed * 2654435761) >>> 0;
      const nextInt = (max: number) => {
        s = (Math.imul(s, 1664525) + 1013904223) >>> 0;
        return s % max;
      };

      const withIds = seed % 2 === 0;
      let streamId = 1000;
      const updates: AgentUpdateEvent[] = [
        upd("tool_call", {
          id: "tc",
          tool: "shell",
          status: "pending",
          ...(withIds ? { streamEventId: ++streamId } : {}),
        }),
      ];

      let lastTerminal: "completed" | "failed" | undefined;
      const steps = 2 + nextInt(12);
      for (let step = 0; step < steps; step++) {
        const kind = nextInt(6);
        const idField = withIds ? { streamEventId: ++streamId } : {};
        if (kind === 0 || kind === 1) {
          // in_progress output delta (non-empty)
          updates.push(upd("tool_call", {
            id: "tc", status: "in_progress", output: chunks[nextInt(chunks.length)], ...idField,
          }));
        } else if (kind === 2) {
          // explicit content snapshot (including explicit "")
          const stChoice = nextInt(4);
          const status = stChoice === 0 ? "completed" : stChoice === 1 ? "failed" : stChoice === 2 ? "in_progress" : undefined;
          if (status === "completed" || status === "failed") lastTerminal = status;
          updates.push(upd("tool_call", {
            id: "tc",
            ...(status ? { status } : {}),
            content: snapshots[nextInt(snapshots.length)],
            ...idField,
          }));
        } else if (kind === 3) {
          // terminal output snapshot (including explicit "")
          const status = terminalStatuses[nextInt(2)]!;
          lastTerminal = status;
          updates.push(upd("tool_call", {
            id: "tc", status, output: snapshots[nextInt(snapshots.length)], ...idField,
          }));
        } else if (kind === 4) {
          // status-only terminal update
          const status = terminalStatuses[nextInt(2)]!;
          lastTerminal = status;
          updates.push(upd("tool_call", { id: "tc", status, ...idField }));
        } else {
          // status-only in_progress update
          updates.push(upd("tool_call", { id: "tc", status: "in_progress", ...idField }));
        }
      }

      const newMapped = run(updates);
      const newCard = foldSingleToolCard([...newMapped.events, ...closeRun(newMapped.bracket)]);
      const baseCard = foldSingleToolCard(mapWithUnchangedBase(updates));

      // Output bytes MUST be 100% identical to unchanged base (zero byte loss, zero invented bytes).
      expect(newCard.output ?? "").toBe(baseCard.output ?? "");
      // Terminal status MUST close the card and never regress to running/undefined.
      if (lastTerminal === "completed") expect(newCard.status).toBe("ok");
      else if (lastTerminal === "failed") expect(newCard.status).toBe("error");
    }
  });
});
