// Owner, Nexus 7.3 + Lens 7.2: Stop on a session failed with "nexus.interrupt: invalid bearer token".
// Lens keeps one session WebStream open for the life of the session; the Gateway replayed that
// socket's connect-time bearer (a 15-minute control token) into every interrupt sub-request, so a
// Stop pressed after the token rotated was refused. Rule (Owner): Stop from the local Lens on this
// machine never depends on a credential that can go stale. A direct-loopback local operator socket
// acts as the identity proven when it opened; it re-proves on an auth revision change and closes
// if that fails. Remote, forwarded and non-operator sockets re-authenticate on every frame as before.
import { EventEmitter } from "node:events";
import { afterEach, describe, expect, it, vi } from "vitest";
import { createClient, type Client } from "@libsql/client";
import { Kind, Tier } from "@shared/types";
import { migrateGatewayStore } from "../store/migrations";
import { issueBearerToken, revokeBearerToken } from "../identity/bearer";
import { localOperatorCaller } from "../auth/webAuthMode";
import { resolveGatewayCaller } from "../auth/requestIdentity";

class FakeSocket extends EventEmitter {
  sent: string[] = [];
  closed: { code?: number; reason?: string } | null = null;
  bufferedAmount = 0;
  send(data: string | Buffer) { this.sent.push(String(data)); }
  close(code?: number, reason?: string) { this.closed = { code, reason }; this.emit("close"); }
}

const databases: Client[] = [];
afterEach(() => { for (const db of databases.splice(0)) db.close(); });

function boundSession(): Response {
  return new Response(new ReadableStream<Uint8Array>(), {
    status: 200,
    headers: {
      "content-type": "text/event-stream",
      "x-nexus-session-id": "s_osprey",
      "x-nexus-agent-id": "a_osprey",
      "x-nexus-agent-name": "osprey",
    },
  });
}

function fakeNowStore() {
  const listeners = new Set<(info: { authRevision: number; reason: string }) => void>();
  return {
    authRevision: 1,
    hydrated: false,
    subscribeAuthInvalidations(listener: (info: { authRevision: number; reason: string }) => void) {
      listeners.add(listener);
      return () => listeners.delete(listener);
    },
    bump(reason = "identity_upserted") {
      this.authRevision += 1;
      for (const l of [...listeners]) l({ authRevision: this.authRevision, reason });
    },
  };
}

async function fixture(opts: {
  remoteAddress: string;
  forwarded?: boolean;
  actor?: "operator" | "agent";
}) {
  const db = createClient({ url: ":memory:" });
  databases.push(db);
  await migrateGatewayStore(db);
  let clock = 1_800_000_000_000;
  const now = () => clock;
  const operator = localOperatorCaller();
  const actor = opts.actor === "agent"
    ? { ...operator, name: "agent-one", agentId: "a_one", kind: Kind.Agent, tier: Tier.Agent }
    : operator;
  const issued = await issueBearerToken(
    { actor, scopes: ["message:send"], ttlMs: 60_000 },
    { db, now },
  );
  const identityDeps = { db: async () => db, now, authMode: "local-operator" as const };
  // The Gateway's own route auth: every sub-request is resolved exactly like an HTTP request.
  const routed: Request[] = [];
  const fetchHandler = vi.fn(async (request: Request) => {
    routed.push(request);
    const resolved = await resolveGatewayCaller(request, identityDeps, {
      rejectInvalidExplicit: true,
      requireIdentity: true,
    });
    if ("rejection" in resolved) return resolved.rejection;
    return Response.json({ ok: true, result: { sessionId: "s_osprey", interrupted: true } }, { status: 201 });
  });
  const nowStore = fakeNowStore();
  const headers: Record<string, string> = { authorization: `Bearer ${issued.accessToken}` };
  if (opts.forwarded) headers["x-forwarded-for"] = "203.0.113.9";
  const { handleWs } = await import("./ws.mjs");
  const socket = new FakeSocket();
  handleWs(socket, new Request("http://127.0.0.1:4100/api/v1/agent-sessions/s_osprey/events?view=agui", { headers }), {
    observe: async () => boundSession(),
    fetchHandler,
    canonicalDb: () => db,
    now,
    authMode: "local-operator",
    nowStore: nowStore as never,
    socketLocality: { remoteAddress: opts.remoteAddress, forwarded: Boolean(opts.forwarded) },
  });
  let n = 0;
  const interrupt = async () => {
    const clientMessageId = `cm_stop_${++n}`;
    socket.emit("message", JSON.stringify({
      t: "interrupt", agentId: "a_osprey", expectedSessionId: "s_osprey", clientMessageId,
    }));
    let reply: Record<string, unknown> | undefined;
    await vi.waitFor(() => {
      reply = socket.sent
        .map((raw) => JSON.parse(raw) as Record<string, unknown>)
        .find((frame) => frame.clientMessageId === clientMessageId
          && (frame.t === "interrupt.ack" || frame.t === "interrupt.err"));
      expect(reply).toBeDefined();
    });
    return reply!;
  };
  return {
    db, socket, nowStore, issued, routed, interrupt,
    expire: () => { clock += 10 * 60_000; },
  };
}

describe("local session socket identity (Stop never depends on a stale bearer)", () => {
  it("accepts Stop on a local operator socket after its connect-time bearer expired", async () => {
    const f = await fixture({ remoteAddress: "127.0.0.1" });
    expect((await f.interrupt()).t).toBe("interrupt.ack");
    f.expire();
    const reply = await f.interrupt();
    expect(reply, JSON.stringify(reply)).toMatchObject({ t: "interrupt.ack", interrupted: true });
    // The proven identity is never replayed as the stale bearer.
    expect(f.routed.at(-1)!.headers.get("authorization")).toBeNull();
    expect(f.socket.closed).toBeNull();
  });

  it("keeps a still-valid local socket open across an auth revision change", async () => {
    const f = await fixture({ remoteAddress: "127.0.0.1" });
    expect((await f.interrupt()).t).toBe("interrupt.ack");
    f.nowStore.bump();
    await new Promise((r) => setTimeout(r, 20));
    expect(f.socket.closed).toBeNull();
    expect((await f.interrupt()).t).toBe("interrupt.ack");
  });

  it("closes a local socket whose credential no longer proves on an auth revision change", async () => {
    const f = await fixture({ remoteAddress: "127.0.0.1" });
    expect((await f.interrupt()).t).toBe("interrupt.ack");
    await revokeBearerToken(f.issued.tokenId, { db: f.db, now: () => 1_800_000_000_000 });
    f.nowStore.bump("evt.grant.audit");
    await vi.waitFor(() => expect(f.socket.closed).not.toBeNull());
  });

  for (const [label, opts] of [
    ["a remote socket", { remoteAddress: "203.0.113.5" }],
    ["a forwarded (proxied) loopback socket", { remoteAddress: "127.0.0.1", forwarded: true }],
    ["a local agent-tier socket", { remoteAddress: "127.0.0.1", actor: "agent" as const }],
  ] as const) {
    it(`still re-authenticates every frame on ${label}`, async () => {
      const f = await fixture(opts);
      f.expire();
      const reply = await f.interrupt();
      expect(reply).toMatchObject({ t: "interrupt.err", status: 401 });
    });
  }
});
