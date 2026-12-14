import { describe, expect, it, vi } from "vitest";
import { CommandQueueHub, handleWs, type AguiWsSocket } from "./ws.mjs";

function makeFakeSocket() {
  const listeners = new Map<string, Array<(...args: any[]) => void>>();
  const sent: Array<Record<string, unknown>> = [];
  let closed: { code?: number; reason?: string } | null = null;
  const socket: AguiWsSocket = {
    bufferedAmount: 0,
    on(event: string, fn: (...args: any[]) => void) {
      const list = listeners.get(event) ?? [];
      list.push(fn);
      listeners.set(event, list);
    },
    send(payload: string) {
      sent.push(JSON.parse(payload));
    },
    close(code?: number, reason?: string) {
      closed = { code, reason };
      for (const fn of listeners.get("close") ?? []) fn();
    },
  };
  const emitMessage = (frame: Record<string, unknown>) => {
    for (const fn of listeners.get("message") ?? []) {
      fn(JSON.stringify(frame));
    }
  };
  return {
    socket,
    sent,
    emitMessage,
    get closed() {
      return closed;
    },
  };
}

function neverEndingObserveResponse(agentId: string, sessionId: string) {
  let cancelResolve: (() => void) | undefined;
  const stream = new ReadableStream({
    cancel() {
      cancelResolve?.();
    },
  });
  return new Response(stream, {
    status: 200,
    headers: {
      "content-type": "text/event-stream",
      "x-nexus-agent-id": agentId,
      "x-nexus-session-id": sessionId,
    },
  });
}

describe("T-1342: WS in-band auth.refresh for ObserveReader bearer rotation", () => {
  it("rotates the live CommandQueueHub bearer in-band for the same principal without closing the WS", async () => {
    let oldExpired = false;
    const seenAuthHeaders: string[] = [];
    const fetchHandler = vi.fn(async (req: Request) => {
      const url = new URL(req.url);
      const auth = req.headers.get("authorization") ?? "";
      if (url.pathname === "/api/v1/whoami") {
        if (auth === "Bearer tok-1" && !oldExpired) {
          return new Response(JSON.stringify({ name: "Earl", kind: "human", tier: "admin", principalId: "p_earl" }), {
            status: 200,
            headers: { "content-type": "application/json" },
          });
        }
        if (auth === "Bearer tok-2") {
          return new Response(JSON.stringify({ name: "Earl", kind: "human", tier: "admin", principalId: "p_earl" }), {
            status: 200,
            headers: { "content-type": "application/json" },
          });
        }
        return new Response(JSON.stringify({ error: "invalid bearer token" }), { status: 401 });
      }
      seenAuthHeaders.push(auth);
      if (auth === "Bearer tok-1" && oldExpired) {
        return new Response(JSON.stringify({ error: "invalid bearer token" }), { status: 401 });
      }
      if (url.searchParams.has("eventsAfter")) {
        return new Response(JSON.stringify({ events: [], nextSeq: 1, latestSeq: 1, gap: false }), {
          status: 200,
          headers: { "content-type": "application/json" },
        });
      }
      return new Response(JSON.stringify({
        sessionId: "s_trisha",
        commands: [],
        seq: 1,
        revision: 1,
        turnActive: false,
      }), {
        status: 200,
        headers: { "content-type": "application/json" },
      });
    });

    const hub = new CommandQueueHub({
      fetchHandler,
      commandQueueEventPollMs: 15,
      commandQueueObservationPollMs: 10_000,
    });
    const fake = makeFakeSocket();
    const request = new Request("http://127.0.0.1:4100/api/agui/ws?session=trisha", {
      headers: { authorization: "Bearer tok-1" },
    });
    const handle = handleWs(fake.socket, request, {
      fetchHandler,
      commandQueueHub: hub,
      observe: async () => neverEndingObserveResponse("a_trisha", "s_trisha"),
    });

    await vi.waitFor(() => {
      expect(fake.sent.some((f) => f.t === "session.bound")).toBe(true);
      expect(seenAuthHeaders).toContain("Bearer tok-1");
    });

    // Proactively refresh to tok-2 before tok-1 expires.
    fake.emitMessage({ t: "auth.refresh", bearer: "tok-2" });
    await vi.waitFor(() => {
      expect(fake.sent.some((f) => f.t === "auth.refresh.ack")).toBe(true);
    });

    // Now expire tok-1 and confirm queue polling continues smoothly on tok-2 with zero queue.err.
    oldExpired = true;
    await vi.waitFor(() => {
      expect(seenAuthHeaders).toContain("Bearer tok-2");
    });
    await new Promise((r) => setTimeout(r, 40));

    expect(fake.closed).toBeNull();
    expect(fake.sent.filter((f) => f.t === "queue.err")).toEqual([]);
    handle.close(1000, "done");
  });

  it("rejects auth.refresh when the new bearer belongs to a different principal or is invalid", async () => {
    const fetchHandler = vi.fn(async (req: Request) => {
      const url = new URL(req.url);
      const auth = req.headers.get("authorization") ?? "";
      if (url.pathname === "/api/v1/whoami") {
        if (auth === "Bearer tok-earl") {
          return new Response(JSON.stringify({ name: "Earl", kind: "human", tier: "admin", principalId: "p_earl" }), {
            status: 200,
          });
        }
        if (auth === "Bearer tok-other") {
          return new Response(JSON.stringify({ name: "Other", kind: "human", tier: "admin", principalId: "p_other" }), {
            status: 200,
          });
        }
        return new Response(JSON.stringify({ error: "invalid bearer token" }), { status: 401 });
      }
      return new Response(JSON.stringify({ ok: true }), { status: 200 });
    });

    const fake = makeFakeSocket();
    const request = new Request("http://127.0.0.1:4100/api/agui/ws", {
      headers: { authorization: "Bearer tok-earl" },
    });
    const handle = handleWs(fake.socket, request, { fetchHandler });

    fake.emitMessage({ t: "auth.refresh", bearer: "tok-other" });
    await vi.waitFor(() => {
      expect(fake.sent.some((f) => f.t === "auth.refresh.err" && f.status === 403)).toBe(true);
    });

    fake.emitMessage({ t: "auth.refresh", bearer: "tok-invalid" });
    await vi.waitFor(() => {
      expect(fake.sent.some((f) => f.t === "auth.refresh.err" && f.status === 401)).toBe(true);
    });

    handle.close(1000, "done");
  });

  it("rejects auth.refresh on sockets that did not connect with a bearer token", async () => {
    const fake = makeFakeSocket();
    const request = new Request("http://127.0.0.1:4100/api/agui/ws", {
      headers: { cookie: "nexus_human=session-cookie" },
    });
    const handle = handleWs(fake.socket, request, {});

    fake.emitMessage({ t: "auth.refresh", bearer: "tok-any" });
    await vi.waitFor(() => {
      expect(fake.sent.some((f) => f.t === "auth.refresh.err" && f.status === 403)).toBe(true);
    });

    handle.close(1000, "done");
  });
});
