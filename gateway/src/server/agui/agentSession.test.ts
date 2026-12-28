// Lane B guardrail test for `observeAgentSession`.
//
// Asserts:
//   1. `agent.update`s (thinking/text/tool_call) render as streaming AG-UI events.
//   2. A `user_input` update also renders (operator's typed line).
//   3. An `agent.update` `turn_end` closes the run (RUN_FINISHED) and re-opens on
//      the next renderable update (continuous multi-turn watching).
//   4. A `message.created` event produces NO output and does NOT close the run —
//      Lane B is structurally incapable of acting on Lane A signals.
import { afterEach, describe, it, expect, vi } from "vitest";
import { EventType } from "@ag-ui/client";
import { observeAgentSession } from "@server/agui/agentSession";
import { withMaterializedTurn, type AgentUpdateEvent } from "@server/agui/mapAgentUpdate";
import type { RunDeps } from "@server/agui/_sseCore";
import type { WsEvent } from "@shared/types";
import { makeRelay, decodeSse, eventTypes } from "@server/agui/_test-relay";

// AG-UI event types that are NEVER legal from Lane B (committed message signals).
// Lane B only emits agent-activity-derived frames + run lifecycle.
const LANE_A_ONLY_TYPES = new Set(["message.created"]);

afterEach(() => {
  vi.useRealTimers();
});

/** Drive the stream: emit relay events, wait a tick, read up to stopOn. */
async function driveAndRead(
  stream: ReadableStream<Uint8Array>,
  drive: () => void,
  stopOn: string = "RUN_FINISHED",
  maxReads: number = 64,
): Promise<string> {
  const reader = stream.getReader();
  const decoder = new TextDecoder();
  let text = "";

  drive();
  await Promise.resolve();
  await Promise.resolve();

  for (let i = 0; i < maxReads; i++) {
    const { value, done } = await reader.read();
    if (done) break;
    if (value) text += decoder.decode(value, { stream: true });
    if (text.includes(stopOn)) break;
  }
  await reader.cancel();
  return text;
}

describe("observeAgentSession (Lane B guardrail)", () => {
  it("keeps an idle Agent Session SSE alive with a comment heartbeat", async () => {
    vi.useFakeTimers();
    const relay = makeRelay();
    const stream = observeAgentSession("ben", {
      createRelay: relay.factory,
      heartbeatIntervalMs: 1_000,
    });
    const reader = stream.getReader();
    const next = reader.read();
    await vi.advanceTimersByTimeAsync(1_000);

    const heartbeat = await next;
    expect(new TextDecoder().decode(heartbeat.value)).toBe(": ping\n\n");
    await reader.cancel();
  });

  it("pauses the relay when one projected event fills the SSE queue and resumes on pull", async () => {
    let onEvent: ((event: WsEvent) => unknown) | undefined;
    const pause = vi.fn();
    const resume = vi.fn();
    const stream = observeAgentSession("ben", {
      createRelay: (opts) => {
        onEvent = opts.onEvent;
        return { ready: Promise.resolve(), close: vi.fn(), pause, resume };
      },
    });

    onEvent?.({
      type: "agent.update",
      sessionId: "s_ben",
      kind: "text",
      data: { text: "fills queue" },
    });
    expect(pause).toHaveBeenCalledTimes(1);

    const reader = stream.getReader();
    for (let i = 0; i < 10 && resume.mock.calls.length === 0; i++) {
      await reader.read();
    }
    expect(resume).toHaveBeenCalled();
    await reader.cancel();
  });

  it("renders thinking/text/tool_call agent.updates as AG-UI events", async () => {
    const relay = makeRelay();
    const deps: RunDeps = { createRelay: relay.factory };
    const stream = observeAgentSession("ben", deps);

    const text = await driveAndRead(stream, () => {
      relay.emit({ type: "agent.update", sessionId: "s_ben", kind: "thinking", data: { text: "let me look" } });
      relay.emit({ type: "agent.update", sessionId: "s_ben", kind: "tool_call", data: { id: "tc1", title: "grep", status: "pending" } });
      relay.emit({ type: "agent.update", sessionId: "s_ben", kind: "tool_call", data: { id: "tc1", status: "completed", content: "found it" } });
      relay.emit({ type: "agent.update", sessionId: "s_ben", kind: "text", data: { text: "here you go" } });
      // turn_end closes the run.
      relay.emit({ type: "agent.update", sessionId: "s_ben", kind: "turn_end", data: {} });
    });

    const events = decodeSse(text);
    const types = eventTypes(events);

    expect(types).toContain("RUN_STARTED");
    expect(types).toContain(EventType.REASONING_MESSAGE_START);
    expect(types).toContain(EventType.REASONING_MESSAGE_CONTENT);
    expect(types).toContain(EventType.REASONING_MESSAGE_END);
    expect(types).toContain(EventType.TOOL_CALL_START);
    expect(types).toContain(EventType.TOOL_CALL_RESULT);
    expect(types).toContain(EventType.TEXT_MESSAGE_START);
    expect(types).toContain(EventType.TEXT_MESSAGE_CONTENT);
    expect(types).toContain(EventType.TEXT_MESSAGE_END);
    expect(types).toContain("RUN_FINISHED");

    // Text content is the agent's message.
    const content = events.find((e) => e["type"] === EventType.TEXT_MESSAGE_CONTENT);
    expect(content?.["delta"]).toBe("here you go");
  });

  it("closes status-only completed tool calls on the live observe stream, merges genuine delayed content, and suppresses exact replays", async () => {
    const relay = makeRelay();
    const deps: RunDeps = { createRelay: relay.factory };
    const stream = observeAgentSession("ben", deps);

    const text = await driveAndRead(stream, () => {
      relay.emit({ type: "agent.update", sessionId: "s_ben", kind: "tool_call", data: { id: "tc-live", tool: "shell", status: "pending" } });
      relay.emit({ type: "agent.update", sessionId: "s_ben", kind: "tool_call", data: { id: "tc-live", status: "in_progress" } });
      relay.emit({ type: "agent.update", sessionId: "s_ben", kind: "tool_call", data: { id: "tc-live", status: "completed" } });
      // Duplicate status-only completion is suppressed.
      relay.emit({ type: "agent.update", sessionId: "s_ben", kind: "tool_call", data: { id: "tc-live", status: "completed" } });
      // Genuine delayed content patch merges into the same card without a second START; exact streamEventId replay is suppressed.
      relay.emit({ type: "agent.update", sessionId: "s_ben", kind: "tool_call", data: { id: "tc-live", status: "completed", content: "actual delayed result", streamEventId: 50 } });
      relay.emit({ type: "agent.update", sessionId: "s_ben", kind: "tool_call", data: { id: "tc-live", status: "completed", content: "actual delayed result", streamEventId: 50 } });
      relay.emit({ type: "agent.update", sessionId: "s_ben", kind: "turn_end", data: {} });
    });

    const events = decodeSse(text);
    expect(eventTypes(events)).toEqual([
      "RUN_STARTED",
      EventType.TOOL_CALL_START,
      EventType.TOOL_CALL_RESULT,
      EventType.TOOL_CALL_RESULT,
      "RUN_FINISHED",
    ]);
    const results = events.filter((e) => e["type"] === EventType.TOOL_CALL_RESULT);
    expect(results[0]).toMatchObject({
      toolCallId: "tc-live",
      content: "",
      status: "completed",
      append: true,
    });
    expect(results[1]).toMatchObject({
      toolCallId: "tc-live",
      content: "actual delayed result",
      status: "completed",
      append: false,
    });
  });

  it("renders a user_input update (operator's typed line)", async () => {
    const relay = makeRelay();
    const deps: RunDeps = { createRelay: relay.factory };
    const stream = observeAgentSession("ben", deps);

    const text = await driveAndRead(stream, () => {
      // user_input is a real wire kind not yet in the generated union — cast required (matches _harness-e2e.ts pattern).
      relay.emit({ type: "agent.update", sessionId: "s_ben", kind: "user_input", data: { text: "go ahead" } } as unknown as WsEvent);
      relay.emit({ type: "agent.update", sessionId: "s_ben", kind: "text", data: { text: "on it" } });
      relay.emit({ type: "agent.update", sessionId: "s_ben", kind: "turn_end", data: {} });
    });

    const events = decodeSse(text);
    const types = eventTypes(events);

    // user_input renders as a user-role text message block.
    expect(types).toContain(EventType.TEXT_MESSAGE_START);
    expect(types).toContain(EventType.TEXT_MESSAGE_CONTENT);

    // The user message comes first (user_input), then assistant text.
    const starts = events.filter((e) => e["type"] === EventType.TEXT_MESSAGE_START);
    expect(starts[0]?.["role"]).toBe("user");
    expect(starts[1]?.["role"]).toBe("assistant");
  });

  it("turn_end closes the current run and a new run opens on the next turn", async () => {
    const relay = makeRelay();
    const deps: RunDeps = { createRelay: relay.factory };
    const stream = observeAgentSession("ben", deps);

    // First turn.
    relay.emit({ type: "agent.update", sessionId: "s_ben", kind: "text", data: { text: "turn 1" } });
    relay.emit({ type: "agent.update", sessionId: "s_ben", kind: "turn_end", data: {} });
    await Promise.resolve();
    await Promise.resolve();

    // Second turn.
    relay.emit({ type: "agent.update", sessionId: "s_ben", kind: "text", data: { text: "turn 2" } });
    relay.emit({ type: "agent.update", sessionId: "s_ben", kind: "turn_end", data: {} });
    await Promise.resolve();
    await Promise.resolve();

    const reader = stream.getReader();
    const decoder = new TextDecoder();
    let text = "";
    let runFinishedCount = 0;
    for (let i = 0; i < 30; i++) {
      const { value, done } = await reader.read();
      if (done) break;
      if (value) {
        const chunk = decoder.decode(value, { stream: true });
        text += chunk;
        runFinishedCount = (text.match(/RUN_FINISHED/g) ?? []).length;
      }
      if (runFinishedCount >= 2) break;
    }
    await reader.cancel();

    const events = decodeSse(text);
    const types = eventTypes(events);

    // Two complete runs: RUN_STARTED … RUN_FINISHED, RUN_STARTED … RUN_FINISHED.
    const runStartedCount = types.filter((t) => t === "RUN_STARTED").length;
    expect(runStartedCount).toBe(2);
    expect(runFinishedCount).toBe(2);

    // Both text contents present.
    const contents = events
      .filter((e) => e["type"] === EventType.TEXT_MESSAGE_CONTENT)
      .map((e) => e["delta"]);
    expect(contents).toContain("turn 1");
    expect(contents).toContain("turn 2");
  });

  it("derives the materializer's turn id as runId when the relay stamps streamEventId", async () => {
    const relay = makeRelay();
    const deps: RunDeps = { createRelay: relay.factory };
    const stream = observeAgentSession("ben", deps);

    const text = await driveAndRead(stream, () => {
      // Store-relay events carry the stream row id; the run must adopt the SAME
      // id the daemon materializer will assign (`turn_<sessionId>_<firstId>`) so
      // a later history replay of this turn is idempotent for id-keyed clients.
      relay.emit({
        type: "agent.update",
        sessionId: "s_ben",
        kind: "text",
        data: { text: "hello", streamEventId: 41 },
      });
      relay.emit({
        type: "agent.update",
        sessionId: "s_ben",
        kind: "turn_end",
        data: { streamEventId: 42 },
      });
    });

    const events = decodeSse(text);
    const started = events.find((e) => e["type"] === "RUN_STARTED");
    const finished = events.find((e) => e["type"] === "RUN_FINISHED");
    expect(started?.["runId"]).toBe("turn_s_ben_41");
    expect(finished?.["runId"]).toBe("turn_s_ben_41");
  });

  it("message.created produces NO output and does NOT close the run (Lane B purity)", async () => {
    const relay = makeRelay();
    const deps: RunDeps = { createRelay: relay.factory };
    const stream = observeAgentSession("ben", deps);

    // Start a turn so a run is open.
    relay.emit({ type: "agent.update", sessionId: "s_ben", kind: "text", data: { text: "working" } });
    await Promise.resolve();
    await Promise.resolve();

    // Inject a message.created — Lane A event. Lane B must ignore it entirely.
    relay.emit({ type: "message.created", messageId: "m_commit" });
    await Promise.resolve();
    await Promise.resolve();

    // The run is still open (no RUN_FINISHED yet). Now close it via the correct Lane B signal.
    relay.emit({ type: "agent.update", sessionId: "s_ben", kind: "turn_end", data: {} });
    await Promise.resolve();
    await Promise.resolve();

    const reader = stream.getReader();
    const decoder = new TextDecoder();
    let text = "";
    for (let i = 0; i < 20; i++) {
      const { value, done } = await reader.read();
      if (done) break;
      if (value) text += decoder.decode(value, { stream: true });
      if (text.includes("RUN_FINISHED")) break;
    }
    await reader.cancel();

    const events = decodeSse(text);
    const types = eventTypes(events);

    // Exactly ONE RUN_STARTED and ONE RUN_FINISHED (message.created did not emit a second).
    expect(types.filter((t) => t === "RUN_STARTED")).toHaveLength(1);
    expect(types.filter((t) => t === "RUN_FINISHED")).toHaveLength(1);

    // No Lane A event type leaked into the output.
    for (const ev of events) {
      expect(LANE_A_ONLY_TYPES.has(ev["type"] as string)).toBe(false);
    }

    // The agent text DID render (the run was not prematurely closed before it).
    const content = events.find((e) => e["type"] === EventType.TEXT_MESSAGE_CONTENT);
    expect(content?.["delta"]).toBe("working");
  });

  it("turn_end with no prior renderable update does NOT emit an empty RUN_STARTED", async () => {
    const relay = makeRelay();
    const deps: RunDeps = { createRelay: relay.factory };
    const stream = observeAgentSession("ben", deps);

    relay.emit({ type: "agent.update", sessionId: "s_ben", kind: "turn_end", data: {} });
    await Promise.resolve();
    await Promise.resolve();

    const reader = stream.getReader();
    const decoder = new TextDecoder();
    let text = "";
    // Read a bounded number of frames — there should be none at all.
    for (let i = 0; i < 5; i++) {
      const chunk = await Promise.race([
        reader.read(),
        new Promise<{ value: undefined; done: true }>((r) => setTimeout(() => r({ value: undefined, done: true }), 5)),
      ]);
      if (chunk.done) break;
      if (chunk.value) text += decoder.decode(chunk.value, { stream: true });
    }
    await reader.cancel();

    const events = decodeSse(text);
    // No lifecycle frames emitted — a lone turn_end with no open run is a no-op.
    expect(events.filter((e) => e["type"] === "RUN_STARTED")).toHaveLength(0);
    expect(events.filter((e) => e["type"] === "RUN_FINISHED")).toHaveLength(0);
  });

  it("Agent Session observe keeps ignoring Message Post noise", async () => {
    const relay = makeRelay();
    const deps: RunDeps = { createRelay: relay.factory };

    const stream = observeAgentSession("ben", deps);

    // Confirm message.created via observe() delegation is also ignored.
    relay.emit({ type: "agent.update", sessionId: "s_ben", kind: "text", data: { text: "agent says" } });
    relay.emit({ type: "message.created", messageId: "m_ignored" });
    relay.emit({ type: "agent.update", sessionId: "s_ben", kind: "turn_end", data: {} });

    await Promise.resolve();
    await Promise.resolve();

    const reader = stream.getReader();
    const decoder = new TextDecoder();
    let text = "";
    for (let i = 0; i < 20; i++) {
      const { value, done } = await reader.read();
      if (done) break;
      if (value) text += decoder.decode(value, { stream: true });
      if (text.includes("RUN_FINISHED")) break;
    }
    await reader.cancel();

    const events = decodeSse(text);
    // Run opened and closed cleanly, agent content present.
    expect(eventTypes(events)).toContain("RUN_STARTED");
    expect(eventTypes(events)).toContain(EventType.TEXT_MESSAGE_CONTENT);
    expect(eventTypes(events)).toContain("RUN_FINISHED");
    // Only ONE run (message.created did not trigger a second).
    expect(events.filter((e) => e["type"] === "RUN_STARTED")).toHaveLength(1);
  });

  it("emits RUN_ERROR with threadId, runId, streamEventId, and code on partial-output and zero-output error turn_end", async () => {
    const relay = makeRelay();
    const deps: RunDeps = { createRelay: relay.factory };
    const stream = observeAgentSession("ben", deps);

    const text = await driveAndRead(
      stream,
      () => {
        // Turn 1: partial output followed by TurnEnd error.
        relay.emit({
          type: "agent.update",
          sessionId: "s_ben",
          kind: "user_input",
          data: { text: "please run", streamEventId: 10 },
        });
        relay.emit({
          type: "agent.update",
          sessionId: "s_ben",
          kind: "text",
          data: { text: "starting...", streamEventId: 11 },
        });
        relay.emit({
          type: "agent.update",
          sessionId: "s_ben",
          kind: "turn_end",
          data: {
            outcome: "error",
            reason: "provider_error",
            code: -32000,
            message: "rate limit exceeded",
            streamEventId: 12,
          },
        });
        // Turn 2: zero-output error turn (no prior renderable updates).
        relay.emit({
          type: "agent.update",
          sessionId: "s_ben",
          kind: "turn_end",
          data: {
            outcome: "error",
            reason: "rejected",
            code: -32001,
            message: "prompt rejected before output",
            streamEventId: 20,
          },
        });
        // Turn 3: subsequent normal turn recovers cleanly.
        relay.emit({
          type: "agent.update",
          sessionId: "s_ben",
          kind: "text",
          data: { text: "recovered", streamEventId: 30 },
        });
        relay.emit({
          type: "agent.update",
          sessionId: "s_ben",
          kind: "turn_end",
          data: { streamEventId: 31 },
        });
      },
      "RUN_FINISHED",
    );

    const events = decodeSse(text);
    const runStarts = events.filter((e) => e["type"] === EventType.RUN_STARTED);
    const runErrors = events.filter((e) => e["type"] === EventType.RUN_ERROR);
    const runFinishes = events.filter((e) => e["type"] === EventType.RUN_FINISHED);

    expect(runStarts).toHaveLength(3);
    expect(runErrors).toHaveLength(2);
    expect(runFinishes).toHaveLength(1);

    // Partial-output error turn keeps its turn runId and closes with RUN_ERROR (not RUN_FINISHED).
    expect(runStarts[0]).toMatchObject({ threadId: "session:ben", runId: "turn_s_ben_10", streamEventId: 10 });
    expect(runErrors[0]).toEqual({
      type: EventType.RUN_ERROR,
      message: "rate limit exceeded",
      code: -32000,
      threadId: "session:ben",
      runId: "turn_s_ben_10",
      streamEventId: 12,
    });

    // Zero-output error turn assigns runId BEFORE both RUN_STARTED and RUN_ERROR.
    expect(runStarts[1]).toMatchObject({ threadId: "session:ben", runId: "turn_s_ben_20", streamEventId: 20 });
    expect(runErrors[1]).toEqual({
      type: EventType.RUN_ERROR,
      message: "prompt rejected before output",
      code: -32001,
      threadId: "session:ben",
      runId: "turn_s_ben_20",
      streamEventId: 20,
    });

    // Subsequent normal turn still opens and finishes cleanly.
    expect(runStarts[2]).toMatchObject({ threadId: "session:ben", runId: "turn_s_ben_30", streamEventId: 30 });
    expect(runFinishes[0]).toMatchObject({ threadId: "session:ben", runId: "turn_s_ben_30", streamEventId: 31 });
  });

  it("suppresses duplicate raw error terminals by streamEventId without suppressing distinct equal-payload errors or closing newer turns", async () => {
    const relay = makeRelay();
    const stream = observeAgentSession("ben", { createRelay: relay.factory });

    const errorEnd = (streamEventId: number): WsEvent => ({
      type: "agent.update",
      sessionId: "s_ben",
      kind: "turn_end",
      data: {
        outcome: "error",
        reason: "native_error",
        code: -32042,
        message: "identical source failure",
        streamEventId,
      },
    });

    const text = await driveAndRead(
      stream,
      () => {
        // Turn 1: partial output + error terminal emitted TWICE (R4).
        relay.emit({ type: "agent.update", sessionId: "s_ben", kind: "user_input", data: { text: "first", streamEventId: 10 } } as unknown as WsEvent);
        relay.emit({ type: "agent.update", sessionId: "s_ben", kind: "text", data: { text: "partial 1", streamEventId: 11 } });
        relay.emit(errorEnd(12));
        relay.emit(errorEnd(12)); // exact duplicate raw terminal -> must NOT synthesize turn_s_ben_12

        // Turn 2: distinct equal-payload error with a DIFFERENT streamEventId (mirror b).
        relay.emit({ type: "agent.update", sessionId: "s_ben", kind: "user_input", data: { text: "second", streamEventId: 20 } } as unknown as WsEvent);
        relay.emit({ type: "agent.update", sessionId: "s_ben", kind: "text", data: { text: "partial 2", streamEventId: 21 } });
        relay.emit(errorEnd(22));

        // Turn 3: zero-output error emitted TWICE -> only one RUN_ERROR.
        relay.emit(errorEnd(30));
        relay.emit(errorEnd(30));

        // Turn 4: open active turn receives an older duplicate terminal (12) -> must NOT close turn 4 (mirror c).
        relay.emit({ type: "agent.update", sessionId: "s_ben", kind: "text", data: { text: "still running", streamEventId: 40 } });
        relay.emit(errorEnd(12));
        relay.emit({ type: "agent.update", sessionId: "s_ben", kind: "text", data: { text: " and done", streamEventId: 41 } });
        relay.emit({ type: "agent.update", sessionId: "s_ben", kind: "turn_end", data: { streamEventId: 42 } });
      },
      "RUN_FINISHED",
    );

    const events = decodeSse(text);
    const runErrors = events.filter((e) => e["type"] === EventType.RUN_ERROR);
    expect(runErrors).toHaveLength(3);
    expect(runErrors.map((e) => e["runId"])).toEqual([
      "turn_s_ben_10",
      "turn_s_ben_20",
      "turn_s_ben_30",
    ]);
    expect(runErrors.map((e) => e["streamEventId"])).toEqual([12, 22, 30]);

    // Turn 4 remained open across the replayed older terminal 12 and closed once with RUN_FINISHED at 42.
    const runFinishes = events.filter((e) => e["type"] === EventType.RUN_FINISHED);
    expect(runFinishes).toHaveLength(1);
    expect(runFinishes[0]).toMatchObject({ runId: "turn_s_ben_40", streamEventId: 42 });
    const turn4Texts = events
      .filter((e) => e["type"] === EventType.TEXT_MESSAGE_CONTENT)
      .map((e) => e["delta"]);
    expect(turn4Texts).toContain("still running");
    expect(turn4Texts).toContain(" and done");
  });

  it("uses materialized turn provenance for RUN_STARTED/RUN_ERROR/RUN_FINISHED without relabeling block source IDs", async () => {
    const relay = makeRelay();
    const stream = observeAgentSession("ben", { createRelay: relay.factory });

    const withTurn = (ev: AgentUpdateEvent, turnId: string, firstStreamEventId: number): WsEvent =>
      withMaterializedTurn(ev, { turnId, firstStreamEventId });

    const text = await driveAndRead(
      stream,
      () => {
        // Turn 1: leading Commands (9) was skipped by materialization; visible blocks start at 10/11 and fail at 12.
        relay.emit(
          withTurn(
            { type: "agent.update", sessionId: "s_ben", kind: "user_input", data: { text: "ask", streamEventId: 10 } } as AgentUpdateEvent,
            "turn_s_ben_9",
            9,
          ),
        );
        relay.emit(
          withTurn(
            { type: "agent.update", sessionId: "s_ben", kind: "text", data: { text: "partial", streamEventId: 11 } },
            "turn_s_ben_9",
            9,
          ),
        );
        relay.emit(
          withTurn(
            {
              type: "agent.update",
              sessionId: "s_ben",
              kind: "turn_end",
              data: { outcome: "error", reason: "native_error", code: -32042, message: "prefixed fail", streamEventId: 12 },
            },
            "turn_s_ben_9",
            9,
          ),
        );
        // Turn 2: zero-output error turn whose leading Commands was 19 and error TurnEnd is 20.
        relay.emit(
          withTurn(
            {
              type: "agent.update",
              sessionId: "s_ben",
              kind: "turn_end",
              data: { outcome: "error", reason: "rejected", code: -32043, message: "prefixed zero fail", streamEventId: 20 },
            },
            "turn_s_ben_19",
            19,
          ),
        );
        // Turn 3: normal completion whose leading Commands was 29, visible text is 30, and TurnEnd is 31.
        relay.emit(
          withTurn(
            { type: "agent.update", sessionId: "s_ben", kind: "text", data: { text: "normal", streamEventId: 30 } },
            "turn_s_ben_29",
            29,
          ),
        );
        relay.emit(
          withTurn(
            { type: "agent.update", sessionId: "s_ben", kind: "turn_end", data: { streamEventId: 31 } },
            "turn_s_ben_29",
            29,
          ),
        );
      },
      "RUN_FINISHED",
    );

    const events = decodeSse(text);
    expect(events.filter((e) => e["type"] === EventType.RUN_STARTED)).toEqual([
      { type: EventType.RUN_STARTED, threadId: "session:ben", runId: "turn_s_ben_9", streamEventId: 9 },
      { type: EventType.RUN_STARTED, threadId: "session:ben", runId: "turn_s_ben_19", streamEventId: 19 },
      { type: EventType.RUN_STARTED, threadId: "session:ben", runId: "turn_s_ben_29", streamEventId: 29 },
    ]);
    expect(events.filter((e) => e["type"] === EventType.RUN_ERROR)).toEqual([
      { type: EventType.RUN_ERROR, message: "prefixed fail", code: -32042, threadId: "session:ben", runId: "turn_s_ben_9", streamEventId: 12 },
      { type: EventType.RUN_ERROR, message: "prefixed zero fail", code: -32043, threadId: "session:ben", runId: "turn_s_ben_19", streamEventId: 20 },
    ]);
    expect(events.filter((e) => e["type"] === EventType.RUN_FINISHED)).toEqual([
      { type: EventType.RUN_FINISHED, threadId: "session:ben", runId: "turn_s_ben_29", streamEventId: 31 },
    ]);
    expect(
      events
        .filter((e) => e["type"] === EventType.TEXT_MESSAGE_CONTENT)
        .map((e) => [e["delta"], e["streamEventId"]]),
    ).toEqual([
      ["ask", 10],
      ["partial", 11],
      ["normal", 30],
    ]);
  });

  it("does not open an unclosed RUN_STARTED for out-of-band delivery_status, commands, compaction, or empty updates", async () => {
    const relay = makeRelay();
    const stream = observeAgentSession("ben", { createRelay: relay.factory });

    // Emit out-of-band updates alone first and confirm zero RUN_STARTED frames are emitted.
    const idleText = await driveAndRead(
      stream,
      () => {
        relay.emit({
          type: "agent.update",
          sessionId: "s_ben",
          kind: "delivery_status",
          data: {
            kind: "runtime_revived",
            clearStaleTools: true,
            clearNotResponding: true,
            streamEventId: 100,
          },
        } as unknown as WsEvent);
        relay.emit({
          type: "agent.update",
          sessionId: "s_ben",
          kind: "commands",
          data: { commands: [{ name: "help", description: "Show help" }], streamEventId: 101 },
        } as unknown as WsEvent);
        relay.emit({
          type: "agent.update",
          sessionId: "s_ben",
          kind: "compaction",
          data: { operationId: "c1", phase: "ended", streamEventId: 102 },
        } as unknown as WsEvent);
        relay.emit({
          type: "agent.update",
          sessionId: "s_ben",
          kind: "thinking",
          data: { text: "", status: "compaction", phase: "completed", streamEventId: 103 },
        } as unknown as WsEvent);
      },
      "nexus.compaction",
    );

    const beforeTurn = decodeSse(idleText);
    expect(beforeTurn.filter((e) => e["type"] === EventType.RUN_STARTED)).toHaveLength(0);
    expect(beforeTurn.filter((e) => e["type"] === EventType.RUN_FINISHED)).toHaveLength(0);
    expect(beforeTurn.filter((e) => e["type"] === EventType.CUSTOM).map((e) => e["name"])).toEqual([
      "nexus.delivery_status",
      "nexus.commands",
      "nexus.compaction",
    ]);

    // When a real turn follows leading non-turn updates, RUN_STARTED adopts the leading
    // streamEventId (matching the daemon materializer's turn id) and closes on turn_end.
    // A trailing pact_recorded delivery_status after turn_end must not open another RUN_STARTED.
    const relay2 = makeRelay();
    const stream2 = observeAgentSession("ben", { createRelay: relay2.factory });
    const fullText = await driveAndRead(
      stream2,
      () => {
        relay2.emit({
          type: "agent.update",
          sessionId: "s_ben",
          kind: "delivery_status",
          data: { kind: "runtime_revived", streamEventId: 100 },
        } as unknown as WsEvent);
        relay2.emit({
          type: "agent.update",
          sessionId: "s_ben",
          kind: "text",
          data: { text: "hello after revive", streamEventId: 104 },
        });
        relay2.emit({
          type: "agent.update",
          sessionId: "s_ben",
          kind: "turn_end",
          data: { streamEventId: 105 },
        });
        relay2.emit({
          type: "agent.update",
          sessionId: "s_ben",
          kind: "delivery_status",
          data: { kind: "pact_recorded", tier: "pact", state: "in_context", streamEventId: 106 },
        } as unknown as WsEvent);
      },
      "pact_recorded",
    );

    const afterTurn = decodeSse(fullText);
    expect(afterTurn.filter((e) => e["type"] === EventType.RUN_STARTED)).toEqual([
      {
        type: EventType.RUN_STARTED,
        threadId: "session:ben",
        runId: "turn_s_ben_100",
        streamEventId: 100,
      },
    ]);
    expect(afterTurn.filter((e) => e["type"] === EventType.RUN_FINISHED)).toEqual([
      {
        type: EventType.RUN_FINISHED,
        threadId: "session:ben",
        runId: "turn_s_ben_100",
        streamEventId: 105,
      },
    ]);
    expect(afterTurn.filter((e) => e["type"] === EventType.CUSTOM).map((e) => e["name"])).toEqual([
      "nexus.delivery_status",
      "nexus.delivery_status",
    ]);
  });
});
