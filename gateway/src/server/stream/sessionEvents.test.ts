import { describe, expect, it } from "vitest";
import { existsSync } from "node:fs";
import { execFileSync } from "node:child_process";
import { resolve } from "node:path";

import { decodeSse } from "../agui/_test-relay";
import { handleSessionEvents } from "./sessionEvents";
import { SessionFanoutHub, encodeCursor, type SessionFanoutFrame } from "./sessionFanout";
import type { WsEvent } from "@shared/types";

describe("canonical agent-session events endpoint", () => {
  it.each([
    "replay=unknown",
    "replay=retained",
    "replay=retained&agentId=a_alpha&expectedSessionId=s_foreign",
    "replay=retained&agentId=a_alpha&expectedSessionId=s_alpha&afterId=10",
    "replay=retained&agentId=a_alpha&expectedSessionId=s_alpha&view=terminal",
    "replay=retained&agentId=a_alpha&agentId=a_foreign&expectedSessionId=s_alpha",
  ])("rejects invalid retained-source options: %s", async (query) => {
    const response = handleSessionEvents(
      new Request(`http://localhost/api/v1/agent-sessions/s_alpha/events?${query}`),
      "s_alpha",
      { fanout: preloadedFanout([], "boot-a") },
    );
    try {
      expect(response.status).toBe(400);
    } finally {
      await response.body?.cancel();
    }
  });

  it("serves semantic Nexus SSE from the shared fanout", async () => {
    let emit!: (frame: SessionFanoutFrame) => void;
    const fanout = new SessionFanoutHub((_session, handlers) => {
      emit = handlers.onFrame;
      return { ready: Promise.resolve(), close() {} };
    });
    const response = handleSessionEvents(
      new Request("http://localhost/api/v1/agent-sessions/s_alpha/events?view=nexus"),
      "s_alpha",
      { fanout },
    );
    const reader = response.body!.getReader();
    emit({
      lane: "agent", epoch: "epoch", id: 1, cursor: encodeCursor("epoch", 1),
      event: { type: "agent.update", sessionId: "s_alpha", kind: "text", data: { text: "hello" } },
    });
    const chunk = await reader.read();
    expect(new TextDecoder().decode(chunk.value)).toContain('"text":"hello"');
    await reader.cancel();
  });

  it("keeps an idle session stream alive with an inert SSE comment heartbeat", async () => {
    // An idle session emits no frames, so without a keep-alive the connection is
    // silent until some proxy's idle timeout kills it (undici's is 300s).
    const fanout = new SessionFanoutHub(() => ({ ready: Promise.resolve(), close() {} }));
    const response = handleSessionEvents(
      new Request("http://localhost/api/v1/agent-sessions/s_alpha/events?view=nexus"),
      "s_alpha",
      { fanout, heartbeatIntervalMs: 5 },
    );

    const reader = response.body!.getReader();
    const chunk = await reader.read();
    // Must be a `:` comment, NOT a `data:` frame — comments are discarded by
    // EventSource and by the WS relay, so they never reach a consumer.
    expect(new TextDecoder().decode(chunk.value)).toBe(": ping\n\n");
    await reader.cancel();
  });

  it("stops the heartbeat and the fanout subscription when the client disconnects", async () => {
    let closed = false;
    const fanout = new SessionFanoutHub(() => ({
      ready: Promise.resolve(),
      close() {
        closed = true;
      },
    }));
    const response = handleSessionEvents(
      new Request("http://localhost/api/v1/agent-sessions/s_alpha/events?view=nexus"),
      "s_alpha",
      { fanout, heartbeatIntervalMs: 5 },
    );

    const reader = response.body!.getReader();
    await reader.read();
    await reader.cancel();

    expect(closed).toBe(true);
  });

  it("surfaces malformed opaque cursors as a typed Nexus resync", async () => {
    const fanout = preloadedFanout([], "boot-a");
    const response = handleSessionEvents(
      new Request("http://localhost/api/v1/agent-sessions/s_alpha/events?view=nexus&after=bad"),
      "s_alpha",
      { fanout },
    );

    const text = await readOne(response);
    expect(text).toContain('"type":"resync"');
    expect(text).toContain('"reason":"malformed_cursor"');
    expect(text).toContain('"epoch":"boot-a"');
  });

  it("surfaces cursor gaps on the AG-UI view instead of emitting an empty stream", async () => {
    const fanout = preloadedFanout([], "boot-a");
    const response = handleSessionEvents(
      new Request("http://localhost/api/v1/agent-sessions/s_alpha/events?view=agui&after=bad"),
      "s_alpha",
      { fanout },
    );

    const text = await readOne(response);
    expect(text).toContain('"type":"CUSTOM"');
    expect(text).toContain('"name":"nexus.session.resync"');
    expect(text).toContain('"reason":"malformed_cursor"');
  });

  it("translates legacy afterId against the explicit current daemon boot", async () => {
    const fanout = preloadedFanout([
      agent(10, "already rendered", "boot-a"),
      agent(11, "next", "boot-a"),
    ], "boot-a");
    const response = handleSessionEvents(
      new Request("http://localhost/api/v1/agent-sessions/s_alpha/events?view=nexus&afterId=10"),
      "s_alpha",
      { fanout },
    );

    const text = await readOne(response);
    expect(text).not.toContain("already rendered");
    expect(text).toContain('"text":"next"');
  });

  it.each([false, true])(
    "carries structured turn_end failures as canonical AG-UI RUN_ERROR (partial=%s)",
    async (partial) => {
      const sid = "s_alpha";
      const rawEvents: WsEvent[] = partial
        ? [
            { type: "agent.update", sessionId: sid, kind: "user_input", data: { text: "please run", streamEventId: 10 } } as WsEvent,
            { type: "agent.update", sessionId: sid, kind: "text", data: { text: "partial retained", streamEventId: 11 } } as WsEvent,
            {
              type: "agent.update",
              sessionId: sid,
              kind: "turn_end",
              data: { outcome: "error", reason: "native_error", message: "canonical source failure", code: -32042, streamEventId: 12 },
            } as WsEvent,
          ]
        : [
            {
              type: "agent.update",
              sessionId: sid,
              kind: "turn_end",
              data: { outcome: "error", reason: "timeout", message: "canonical source failure", code: -32042, streamEventId: 12 },
            } as WsEvent,
          ];
      const frames: SessionFanoutFrame[] = rawEvents.map((event, index) => ({
        lane: "agent",
        epoch: "boot-a",
        id: index + 10,
        cursor: encodeCursor("boot-a", index + 10),
        event,
      }));
      const fanout = preloadedFanout(frames, "boot-a");
      const response = handleSessionEvents(
        new Request(`http://localhost/api/v1/agent-sessions/${sid}/events?view=agui`),
        sid,
        { fanout },
      );
      try {
        const events = await readAllSse(response);
        const runErrors = events.filter((e) => e.type === "RUN_ERROR");
        expect(runErrors).toHaveLength(1);
        expect(runErrors[0]).toMatchObject({
          type: "RUN_ERROR",
          threadId: `session:${sid}`,
          runId: partial ? `turn_${sid}_10` : `turn_${sid}_12`,
          message: "canonical source failure",
          code: -32042,
          streamEventId: 12,
          epoch: "boot-a",
        });
        expect(events.filter((e) => e.type === "RUN_FINISHED")).toHaveLength(0);
        if (partial) {
          expect(events.some((e) => e.delta === "partial retained")).toBe(true);
        }
        const runStarts = events.filter((e) => e.type === "RUN_STARTED");
        expect(runStarts).toHaveLength(1);
        expect(runStarts[0]).toMatchObject({
          runId: partial ? `turn_${sid}_10` : `turn_${sid}_12`,
          streamEventId: partial ? 10 : 12,
        });
      } finally {
        fanout.close();
      }
    },
  );

  it("preserves normal canonical AG-UI completion mirror without emitting RUN_ERROR", async () => {
    const sid = "s_alpha";
    const frames: SessionFanoutFrame[] = [
      {
        lane: "agent",
        epoch: "boot-a",
        id: 10,
        cursor: encodeCursor("boot-a", 10),
        event: { type: "agent.update", sessionId: sid, kind: "user_input", data: { text: "hi", streamEventId: 10 } } as WsEvent,
      },
      {
        lane: "agent",
        epoch: "boot-a",
        id: 11,
        cursor: encodeCursor("boot-a", 11),
        event: { type: "agent.update", sessionId: sid, kind: "text", data: { text: "normal reply", streamEventId: 11 } } as WsEvent,
      },
      {
        lane: "agent",
        epoch: "boot-a",
        id: 12,
        cursor: encodeCursor("boot-a", 12),
        event: { type: "agent.update", sessionId: sid, kind: "turn_end", data: { streamEventId: 12 } } as WsEvent,
      },
    ];
    const fanout = preloadedFanout(frames, "boot-a");
    const response = handleSessionEvents(
      new Request(`http://localhost/api/v1/agent-sessions/${sid}/events?view=agui`),
      sid,
      { fanout },
    );
    try {
      const events = await readAllSse(response);
      expect(events.filter((e) => e.type === "RUN_FINISHED")).toHaveLength(1);
      expect(events.filter((e) => e.type === "RUN_ERROR")).toHaveLength(0);
      expect(events.some((e) => e.delta === "normal reply")).toBe(true);
    } finally {
      fanout.close();
    }
  });

  it("carries structured turn_end failures through retained AG-UI replay and satisfies real Lens ObserveReader replay semantics", async () => {
    const sid = "s_alpha";
    const retainedFrames = [
      { t: "agent.update", sessionId: sid, streamEventId: 10, kind: "user_input", data: { text: "please run" } },
      { t: "agent.update", sessionId: sid, streamEventId: 11, kind: "text", data: { text: "partial text" } },
      {
        t: "agent.update",
        sessionId: sid,
        streamEventId: 12,
        kind: "turn_end",
        data: { outcome: "error", reason: "native_error", message: "retained source failure", code: -32042 },
      },
      {
        t: "agent.update",
        sessionId: sid,
        streamEventId: 13,
        kind: "turn_end",
        data: { outcome: "error", reason: "timeout", message: "retained zero-output failure", code: -32043 },
      },
    ];
    const response = handleSessionEvents(
      new Request(`http://localhost/api/v1/agent-sessions/${sid}/events?replay=retained&view=agui&agentId=a_alpha&expectedSessionId=${sid}`),
      sid,
      {
        retainedConnector: () => ({
          ready: Promise.resolve(),
          daemonBootId: "boot-a",
          subscribe(_sub, handlers) {
            for (const frame of retainedFrames) handlers.onFrame(frame);
            return () => {};
          },
          close() {},
        }),
      },
    );
    const events = await readAllSse(response);
    const runErrors = events.filter((e) => e.type === "RUN_ERROR");
    expect(runErrors).toHaveLength(2);
    expect(runErrors[0]).toMatchObject({
      runId: "turn_s_alpha_10",
      message: "retained source failure",
      code: -32042,
      streamEventId: 12,
      epoch: "boot-a",
    });
    expect(runErrors[1]).toMatchObject({
      runId: "turn_s_alpha_13",
      message: "retained zero-output failure",
      code: -32043,
      streamEventId: 13,
      epoch: "boot-a",
    });
    expect(events.filter((e) => e.type === "RUN_FINISHED")).toHaveLength(0);

    // Real Lens ObserveReader proof on canonical AG-UI frames (guarded, read-only).
    const lensPluginRoot = resolve(
      process.env.LENS_NEXUS_PLUGIN_ROOT ??
        "/home/example-user/Projects/egregore-project/egregore-lens/plugins/lens.nexus",
    );
    if (existsSync(resolve(lensPluginRoot, "lens_nexus_plugin/projections/observe.py"))) {
      const newerTurnFanout = preloadedFanout([
        {
          lane: "agent",
          epoch: "boot-a",
          id: 20,
          cursor: encodeCursor("boot-a", 20),
          event: { type: "agent.update", sessionId: sid, kind: "text", data: { text: "still running", streamEventId: 20 } } as WsEvent,
        },
      ], "boot-a");
      const newerEvents = await readAllSse(
        handleSessionEvents(
          new Request(`http://localhost/api/v1/agent-sessions/${sid}/events?view=agui`),
          sid,
          { fanout: newerTurnFanout },
        ),
      );
      newerTurnFanout.close();
      const lensVenvPython = resolve(lensPluginRoot, "../../.venv/bin/python");
      const pythonBin =
        process.env.LENS_TEST_PYTHON ??
        (existsSync(lensVenvPython) ? lensVenvPython : "python3");
      const pyScript = `
import collections, json, socket, sys, threading
sys.path.insert(0, sys.argv[1])
payload = json.loads(sys.argv[2])
def _forbid(*_a, **_kw): raise AssertionError("forbidden")
class _FT(threading.Thread):
    def __new__(cls, *_a, **_kw): _forbid()
class _FS(socket.socket):
    def __new__(cls, *_a, **_kw): _forbid()
threading.Thread = _FT
socket.socket = _FS
socket.create_connection = _forbid
socket.getaddrinfo = _forbid
from lens_nexus_plugin.projections import observe
observe.threading.Thread = _FT
def mk():
    r = object.__new__(observe.ObserveReader)
    r._base_url = "http://guarded.invalid"; r._headers = {}; r._protocols = ()
    r.name = "alpha"; r.expected_session_id = "s_alpha"; r.expected_agent_id = "a_alpha"; r.observed_session_id = "s_alpha"
    r._on_mutation = None; r._recorder = None; r._separate_recording = True
    r._events = collections.deque(maxlen=256); r._open_tools = {}; r._settled_tools = set()
    r._settled_messages = set(); r._settled_message_keys = set(); r._seen_event_keys = set()
    r._open_messages = {}; r._open_message_chunks = {}; r._open_message_chars = {}
    r._open_tool_arg_chunks = {}; r._open_tool_arg_chars = {}
    r._lock = threading.Lock(); r.turn_active = False; r._last_stream_id = None
    return r
r = mk()
for ev in payload["events"]: r._consume_message(json.dumps(ev))
assert r.turn_active is False, f"live canonical errors should leave idle: {r.turn_active}"
errs = [e["text"] for e in r._events if "failure" in e.get("text", "")]
assert errs == ["retained source failure", "retained zero-output failure"], errs
# Exact replay must not relatch turn_active or duplicate rows.
for ev in payload["events"]: r._consume_message(json.dumps(ev))
assert r.turn_active is False, f"canonical exact replay relanched turn_active: {r.turn_active}"
errs2 = [e["text"] for e in r._events if "failure" in e.get("text", "")]
assert errs2 == ["retained source failure", "retained zero-output failure"], errs2
# Mirror: older duplicate terminal replayed during a newer active turn must NOT close it.
for ev in payload["newer"]: r._consume_message(json.dumps(ev))
assert r.turn_active is True
for ev in [e for e in payload["events"] if e.get("type") == "RUN_ERROR"]: r._consume_message(json.dumps(ev))
assert r.turn_active is True
print("CANONICAL_LENS_OK")
`;
      const out = execFileSync(
        pythonBin,
        ["-c", pyScript, lensPluginRoot, JSON.stringify({ events, newer: newerEvents })],
        { encoding: "utf8" },
      );
      expect(out.trim()).toBe("CANONICAL_LENS_OK");
    }
  });
});

async function readAllSse(response: Response): Promise<Array<Record<string, unknown>>> {
  const reader = response.body!.getReader();
  const decoder = new TextDecoder();
  let text = "";
  try {
    for (let i = 0; i < 40; i++) {
      let timer: ReturnType<typeof setTimeout> | undefined;
      try {
        const chunk = await Promise.race([
          reader.read(),
          new Promise<null>((resolveTimeout) => {
            timer = setTimeout(() => resolveTimeout(null), 35);
          }),
        ]);
        if (chunk === null || chunk.done) break;
        text += decoder.decode(chunk.value, { stream: true });
      } finally {
        if (timer) clearTimeout(timer);
      }
    }
  } finally {
    await reader.cancel();
  }
  return decodeSse(text);
}

function preloadedFanout(
  frames: SessionFanoutFrame[],
  daemonBootId: string,
): SessionFanoutHub {
  return new SessionFanoutHub((_session, handlers) => {
    for (const frame of frames) handlers.onFrame(frame);
    return {
      ready: Promise.resolve(),
      daemonBootId: () => daemonBootId,
      close() {},
    };
  });
}

async function readOne(response: Response): Promise<string> {
  const reader = response.body!.getReader();
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    const result = await Promise.race([
      reader.read(),
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(new Error("timed out waiting for session event")), 200);
      }),
    ]);
    return new TextDecoder().decode(result.value);
  } finally {
    if (timer) clearTimeout(timer);
    await reader.cancel();
  }
}

function agent(id: number, text: string, epoch: string): SessionFanoutFrame {
  return {
    lane: "agent",
    epoch,
    id,
    cursor: encodeCursor(epoch, id),
    event: {
      type: "agent.update",
      sessionId: "s_alpha",
      kind: "text",
      data: { text },
    },
  };
}
