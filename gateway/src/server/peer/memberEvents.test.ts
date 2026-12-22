// @vitest-environment node
import { createServer, type Server } from "node:http";
import { applyGatewayDurableTestSchema } from "@server/store/tests/durableTestSchema";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import type { AddressInfo } from "node:net";
import type { Client } from "@libsql/client";
import { afterEach, describe, expect, it, vi } from "vitest";

import { createGatewayStore } from "@server/store/client";
import { GatewayChangeBus } from "@server/store/changeBus";
import { Kind, Locality, Tier } from "@shared/types";
import { makeDispatch } from "../../routes/api/v1/$";
import { asLocalOperator, testLocalOperatorDeps } from "../../test/localOperator";
import { PeerLinkManager } from "./manager";
import { PEER_WS_PATH } from "./protocol";

interface NodeFixture {
  db: Client;
  bus: GatewayChangeBus;
  manager: PeerLinkManager;
  server: Server;
  url: string;
  stopServer: () => Promise<void>;
  close: () => Promise<void>;
}

const cleanups: Array<() => Promise<void>> = [];

afterEach(async () => {
  vi.useRealTimers();
  while (cleanups.length > 0) {
    const fn = cleanups.pop()!;
    await fn().catch(() => undefined);
  }
});

async function createPeerNode(name: string): Promise<NodeFixture> {
  const folder = await mkdtemp(join(tmpdir(), `nexus-member-events-${name}-`));
  const db = await createGatewayStore({ url: pathToFileURL(join(folder, "peer.sqlite")).href });
  await applyGatewayDurableTestSchema(db);
  const bus = new GatewayChangeBus();
  const manager = new PeerLinkManager({
    db: () => db,
    localNodeName: name,
    nexusHome: folder,
    machineIdReader: () => `test-machine-${folder}`,
    changeBus: bus,
    reconnectInitialMs: 60,
    reconnectMaxMs: 150,
    pingIntervalMs: 5_000,
    rosterDebounceMs: 15,
  });
  await manager.start();

  const server = createServer((_req, res) => {
    res.statusCode = 404;
    res.end();
  });
  server.on("upgrade", (req, socket, head) => {
    if (new URL(req.url ?? "/", "http://127.0.0.1").pathname === PEER_WS_PATH) {
      void manager.handleUpgrade(req, socket, head);
      return;
    }
    socket.destroy();
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", () => resolve()));
  const addr = server.address() as AddressInfo;
  const fixture: NodeFixture = {
    db,
    bus,
    manager,
    server,
    url: `http://127.0.0.1:${addr.port}`,
    async stopServer() {
      if (!server.listening) return;
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
    async close() {
      await manager.stop();
      await fixture.stopServer();
      db.close();
      await rm(folder, { recursive: true, force: true });
    },
  };
  cleanups.push(() => fixture.close());
  return fixture;
}

async function createSqliteFixture(): Promise<{ db: Client; bus: GatewayChangeBus }> {
  const folder = await mkdtemp(join(tmpdir(), "nexus-member-events-db-"));
  const db = await createGatewayStore({ url: pathToFileURL(join(folder, "gw.sqlite")).href });
  await applyGatewayDurableTestSchema(db);
  const bus = new GatewayChangeBus();
  cleanups.push(async () => {
    db.close();
    await rm(folder, { recursive: true, force: true });
  });
  return { db, bus };
}

class SseChunkReader {
  private readonly reader: ReadableStreamDefaultReader<Uint8Array>;
  private readonly decoder = new TextDecoder();
  private buffer = "";

  constructor(stream: ReadableStream<Uint8Array>) {
    this.reader = stream.getReader();
  }

  async nextFrame(): Promise<string> {
    for (;;) {
      const idx = this.buffer.indexOf("\n\n");
      if (idx !== -1) {
        const frame = this.buffer.slice(0, idx + 2);
        this.buffer = this.buffer.slice(idx + 2);
        return frame;
      }
      const { done, value } = await this.reader.read();
      if (done) {
        const rest = this.buffer;
        this.buffer = "";
        return rest;
      }
      this.buffer += this.decoder.decode(value, { stream: true });
    }
  }

  async nextDataEvent<T = Record<string, unknown>>(): Promise<T> {
    for (;;) {
      const frame = await this.nextFrame();
      if (!frame) throw new Error("SSE stream ended before expected data frame");
      if (frame.startsWith(":")) continue;
      for (const line of frame.split("\n")) {
        if (line.startsWith("data: ")) {
          return JSON.parse(line.slice("data: ".length)) as T;
        }
      }
    }
  }

  async cancel(): Promise<void> {
    await this.reader.cancel();
  }
}

describe("GET /api/v1/members/events (SSE roster & presence push)", () => {
  it("returns 401 when unauthenticated in remote authMode, rejects local-IPC headers, and rejects peerAuth with 403", async () => {
    const { db, bus } = await createSqliteFixture();
    const dispatch = makeDispatch({
      db: async () => db,
      canonicalDb: () => db,
      changeBus: bus,
      authMode: "remote-human",
    });

    const unauth = await dispatch(new Request("http://localhost/api/v1/members/events"));
    expect(unauth.status).toBe(401);

    const localIpc = await dispatch(
      new Request("http://localhost/api/v1/members/events", {
        headers: { "x-nexus-local-ipc-token": "some-token" },
      }),
    );
    expect(localIpc.status).toBe(401);

    const peerRes = await dispatch(
      new Request("http://localhost/api/v1/members/events"),
      {
        peerNode: "box2",
        linkGeneration: 1,
        linkMode: "owner",
        operation: "session.read",
        target: { agentId: "a_1", sessionId: "s_1", runtimeId: "r_1" },
        caller: {
          id: "peer:box2:owner",
          name: "owner@box2",
          project: "default",
          kind: Kind.Human,
          tier: Tier.Agent,
          locality: Locality.Trusted,
          credentialFacet: "remote-mcp",
          scopes: ["message:read"],
          sessionId: "peer:box2",
          runtimeId: "peer:box2",
        },
      },
    );
    expect(peerRes.status).toBe(403);
  });

  it("closes immediately without registering listeners when request.signal is already aborted", async () => {
    const { db, bus } = await createSqliteFixture();
    const subscribeSpy = vi.spyOn(bus, "subscribe");
    const dispatch = asLocalOperator(makeDispatch({
      ...testLocalOperatorDeps,
      db: async () => db,
      canonicalDb: () => db,
      changeBus: bus,
      authMode: "local-operator",
    }));

    const ac = new AbortController();
    ac.abort();
    const res = await dispatch(new Request("http://localhost/api/v1/members/events", { signal: ac.signal }));
    expect(res.status).toBe(200);
    expect(subscribeSpy).not.toHaveBeenCalled();
    const reader = res.body!.getReader();
    const { done } = await reader.read();
    expect(done).toBe(true);
  });

  it("emits roster.ready, coalesces bursty bus publications, emits keepalive, and cleans up listeners/timers on abort or cancel", async () => {
    const { db, bus } = await createSqliteFixture();
    const activeUnsubscribes = new Set<() => void>();
    const trackedSubscribe = bus.subscribe.bind(bus);
    vi.spyOn(bus, "subscribe").mockImplementation((key, listener) => {
      const unsub = trackedSubscribe(key, listener);
      const wrapped = () => {
        activeUnsubscribes.delete(wrapped);
        unsub();
      };
      activeUnsubscribes.add(wrapped);
      return wrapped;
    });

    const dispatch = asLocalOperator(makeDispatch({
      ...testLocalOperatorDeps,
      db: async () => db,
      canonicalDb: () => db,
      changeBus: bus,
      authMode: "local-operator",
      memberEventsHeartbeatMs: 30,
      memberEventsDebounceMs: 15,
      now: () => 123_456,
    }));

    // Case 1: cancel() cleanup
    const res1 = await dispatch(new Request("http://localhost/api/v1/members/events"));
    expect(res1.status).toBe(200);
    expect(res1.headers.get("content-type")).toBe("text/event-stream; charset=utf-8");
    expect(res1.headers.get("cache-control")).toBe("no-cache, no-transform");
    expect(res1.headers.get("x-accel-buffering")).toBe("no");
    expect(activeUnsubscribes.size).toBe(9);

    const sse1 = new SseChunkReader(res1.body!);
    const readyFrame = await sse1.nextFrame();
    expect(readyFrame).toBe('data: {"type":"roster.ready","ts":123456}\n\n');

    // Burst all 3 keys in the same synchronous turn -> coalesced into ONE roster.changed frame.
    bus.publish("fleet-roster");
    bus.publish("runtimes");
    bus.publish("peer-links");

    const changed = await sse1.nextDataEvent<{ type: string; keys: string[]; ts: number }>();
    expect(changed.type).toBe("roster.changed");
    expect(changed.ts).toBe(123_456);
    expect(changed.keys).toEqual(["fleet-roster", "runtimes", "peer-links"]);

    // Wait for keepalive comment frame.
    const keepalive = await sse1.nextFrame();
    expect(keepalive).toBe(": keepalive\n\n");

    // Queue a pending debounce then cancel immediately -> timer + all 3 listeners cleaned up.
    bus.publish("fleet-roster");
    await sse1.cancel();
    expect(activeUnsubscribes.size).toBe(0);

    // Case 2: Request abort cleanup
    const abortController = new AbortController();
    const res2 = await dispatch(
      new Request("http://localhost/api/v1/members/events", { signal: abortController.signal }),
    );
    expect(res2.status).toBe(200);
    expect(activeUnsubscribes.size).toBe(9);
    const sse2 = new SseChunkReader(res2.body!);
    expect(await sse2.nextDataEvent()).toEqual({ type: "roster.ready", ts: 123_456 });

    bus.publish("peer-links");
    abortController.abort();
    expect(activeUnsubscribes.size).toBe(0);
    await sse2.cancel().catch(() => undefined);
  });

  it("pushes roster.changed immediately across two-node PeerLinkManager connect/sync and abrupt peer disconnect", async () => {
    const box2 = await createPeerNode("box2");
    const desk = await createPeerNode("desk");

    const now = Date.now();
    await box2.db.batch(
      [
        {
          sql: `INSERT INTO identities (agent_id, name, owner, role, tier, metadata_json, updated_at)
                VALUES ('a_box2_claude', 'claude', 'owner', 'agent', 'agent', ?, ?)`,
          args: [JSON.stringify({ kind: "local.agent", project: "default", defaultHarness: "claude" }), now],
        },
        {
          sql: `INSERT INTO runtime_descriptors
                (runtime_id, agent_id, session_id, harness, mode, backend, cwd, native_resume_key, status, updated_at)
                VALUES ('s_box2_claude', 'a_box2_claude', 's_box2_claude', 'claude', 'headed', 'pty', '/work', NULL, 'online', ?)`,
          args: [now],
        },
      ],
      "write",
    );
    box2.bus.publish("runtime-snapshots");
    box2.bus.publish("fleet-roster");

    const dispatch = asLocalOperator(makeDispatch({
      ...testLocalOperatorDeps,
      db: async () => desk.db,
      canonicalDb: () => desk.db,
      peerLinks: () => desk.manager,
      changeBus: desk.bus,
      authMode: "local-operator",
      memberEventsDebounceMs: 10,
    }));

    const sseResponse = await dispatch(new Request("http://localhost/api/v1/members/events"));
    expect(sseResponse.status).toBe(200);
    const sse = new SseChunkReader(sseResponse.body!);
    try {
      const ready = await sse.nextDataEvent<{ type: string }>();
      expect(ready.type).toBe("roster.ready");

      const { token } = await box2.manager.createInboundLink("desk", undefined, "owner");
      await desk.manager.addOutboundLink("box2", box2.url, token, "owner");

      // Wait for an SSE push after which GET /api/v1/members shows claude@box2 online.
      let sawOnline = false;
      for (let i = 0; i < 10 && !sawOnline; i++) {
        const evt = await sse.nextDataEvent<{ type: string; keys: string[] }>();
        expect(evt.type).toBe("roster.changed");
        const membersRes = await dispatch(new Request("http://localhost/api/v1/members?includeOffline=true"));
        const members = (await membersRes.json()) as Array<{ name: string; presence: string }>;
        sawOnline = members.some((m) => m.name === "claude@box2" && m.presence === "online");
      }
      expect(sawOnline).toBe(true);

      // Abrupt peer disconnect pushes roster.changed immediately and members shows unreachable.
      await box2.manager.stop();
      await box2.stopServer();

      let sawUnreachable = false;
      for (let i = 0; i < 10 && !sawUnreachable; i++) {
        const evt = await sse.nextDataEvent<{ type: string; keys: string[] }>();
        expect(evt.type).toBe("roster.changed");
        const membersRes = await dispatch(new Request("http://localhost/api/v1/members?includeOffline=true"));
        const members = (await membersRes.json()) as Array<{ name: string; presence: string }>;
        sawUnreachable = members.some((m) => m.name === "claude@box2" && m.presence === "unreachable");
      }
      expect(sawUnreachable).toBe(true);
    } finally {
      await sse.cancel();
    }
  });

  it("forwards agent-metadata and accounts keys over /api/v1/members/events without polluting presence echoes", async () => {
    const { db, bus } = await createSqliteFixture();
    const dispatch = asLocalOperator(makeDispatch({
      ...testLocalOperatorDeps,
      db: async () => db,
      canonicalDb: () => db,
      changeBus: bus,
      authMode: "local-operator",
      memberEventsHeartbeatMs: 60_000,
      memberEventsDebounceMs: 10,
      now: () => 555_000,
    }));

    const res = await dispatch(new Request("http://localhost/api/v1/members/events"));
    expect(res.status).toBe(200);
    const sse = new SseChunkReader(res.body!);
    try {
      expect(await sse.nextDataEvent()).toEqual({ type: "roster.ready", ts: 555_000 });

      // Presence echo only emits fleet-roster + runtimes (no agent-metadata/accounts).
      bus.publish("fleet-roster");
      bus.publish("runtimes");
      const echo = await sse.nextDataEvent<{ type: string; keys: string[] }>();
      expect(echo.type).toBe("roster.changed");
      expect(echo.keys).toEqual(["fleet-roster", "runtimes"]);

      // Agent metadata update publishes agent-metadata alongside fleet-roster.
      bus.publish("agent-metadata");
      bus.publish("fleet-roster");
      const meta = await sse.nextDataEvent<{ type: string; keys: string[] }>();
      expect(meta.type).toBe("roster.changed");
      expect(meta.keys).toEqual(["agent-metadata", "fleet-roster"]);

      // Account mutation publishes account-roster key cleanly.
      bus.publish("account-roster");
      const acct = await sse.nextDataEvent<{ type: string; keys: string[] }>();
      expect(acct.type).toBe("roster.changed");
      expect(acct.keys).toEqual(["account-roster"]);

      // T-1923: MCP Hub grant and tool changes publish mcp-grants / mcp-tools keys cleanly.
      bus.publish("mcp-grants");
      bus.publish("mcp-tools");
      const mcp = await sse.nextDataEvent<{ type: string; keys: string[] }>();
      expect(mcp.type).toBe("roster.changed");
      expect(mcp.keys).toEqual(["mcp-grants", "mcp-tools"]);
    } finally {
      await sse.cancel();
    }
  });

  it("accounts mutation handler publishes accounts key to /api/v1/members/events", async () => {
    const { gatewayChangeBus } = await import("@server/store/changeBus");
    const { renameAccountLabel } = await import("@server/api/accountsHandlers");
    const { Kind, Tier } = await import("@shared/types");
    const { db } = await createSqliteFixture();

    const dispatch = asLocalOperator(makeDispatch({
      ...testLocalOperatorDeps,
      db: async () => db,
      canonicalDb: () => db,
      changeBus: gatewayChangeBus,
      authMode: "local-operator",
      memberEventsHeartbeatMs: 60_000,
      memberEventsDebounceMs: 10,
      now: () => 555_001,
    }));

    const res = await dispatch(new Request("http://localhost/api/v1/members/events"));
    expect(res.status).toBe(200);
    const sse = new SseChunkReader(res.body!);
    try {
      expect(await sse.nextDataEvent()).toEqual({ type: "roster.ready", ts: 555_001 });

      const revBefore = gatewayChangeBus.revision("account-roster");
      await renameAccountLabel({
        req: {
          method: "PATCH",
          path: "/api/v1/accounts/acc_1/label",
          body: { label: "renamed-work" },
          caller: {
            kind: Kind.Human,
            tier: Tier.Admin,
            name: "Owner",
            scopes: ["admin:*"],
            isHumanOperator: true,
          },
        },
        params: { id: "acc_1" },
        deps: {
          accountsProvider: {
            renameAccount: async (id: string, label: string) => ({ id, label }),
          },
        },
      } as unknown as Parameters<typeof renameAccountLabel>[0]);

      expect(gatewayChangeBus.revision("account-roster")).toBeGreaterThan(revBefore);
      const evt = await sse.nextDataEvent<{ type: string; keys: string[] }>();
      expect(evt.type).toBe("roster.changed");
      expect(evt.keys).toContain("account-roster");
    } finally {
      await sse.cancel();
    }
  });
});
