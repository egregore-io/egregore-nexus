// @vitest-environment node
import { DatabaseSync } from "node:sqlite";
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { Client } from "@libsql/client";
import { WebSocketServer } from "ws";
import { afterEach, describe, expect, it, vi } from "vitest";

import { GatewayError, type CommandIntentSender, type GatewayCallerIdentity } from "@server/api/http";
import { COMMAND_KINDS } from "@server/command/ingress";
import { applyCanonicalProjection, type CanonicalProjectionEvent } from "@server/projection/apply";
import { canonicalMembers } from "@server/read/canonical";
import { GatewayChangeBus } from "@server/store/changeBus";
import { GATEWAY_DURABLE_SCHEMA_STATEMENTS } from "@server/store/durableSchema";
import { GATEWAY_EXTENDED_DURABLE_SCHEMA_STATEMENTS } from "@server/store/durableExtendedSchema";
import type {
  GatewayPluginDbClient,
  PluginBatchResult,
  PluginQueryResult,
  PluginSqlParam,
  PluginSqlStatement,
} from "@server/store/pluginDbClient";
import { createPluginDbClientAdapter } from "@server/store/pluginDbClientAdapter";
import {
  applyGatewayDurableTestSchema,
  listTestLocalMessages,
  mirrorTestProjectionEvent,
  seedTestIdentity,
  seedTestRuntime,
} from "@server/store/tests/durableTestSchema";
import { Kind, Locality, type SendRequest } from "@shared/types";
import { makeDispatch } from "../../routes/api/v1/$";
import { asLocalOperator, testLocalOperatorDeps } from "../../test/localOperator";
import { PeerBusBridge } from "./busBridge";
import { PeerLinkManager } from "./manager";
import { loadOrCreateNodeSigningIdentity } from "./nodeIdentity";
import { PEER_RELAY_WS_PATH } from "./protocol";
import { PeerRelay } from "./relay";
import { resolveHeadlessAllowTalkLinks } from "./relayConfig";
import { getPeerLink } from "./store";

const cleanups: Array<() => Promise<void>> = [];

afterEach(async () => {
  vi.restoreAllMocks();
  for (const fn of cleanups.splice(0).reverse()) {
    await fn().catch(() => undefined);
  }
});

function toSqliteBindings(params?: readonly PluginSqlParam[]): Array<string | number | null | Uint8Array> {
  return (params ?? []).map((value) => {
    if (typeof value === "boolean") return value ? 1 : 0;
    return value;
  });
}

function createSqliteBackedPluginDb(sqlite: DatabaseSync): GatewayPluginDbClient {
  const client = {
    async query(sql: string, params?: readonly PluginSqlParam[]): Promise<PluginQueryResult> {
      const stmt = sqlite.prepare(sql);
      const rawRows = stmt.all(...toSqliteBindings(params)) as Array<Record<string, unknown>>;
      const columns = rawRows.length > 0 ? Object.keys(rawRows[0]!) : [];
      const rows = rawRows.map((row) => columns.map((col) => row[col]));
      return { columns, rows, truncated: false };
    },
    async execute(sql: string, params?: readonly PluginSqlParam[]): Promise<PluginBatchResult> {
      const res = sqlite.prepare(sql).run(...toSqliteBindings(params));
      const changes = Number(res.changes ?? 0);
      return { totalChanges: changes, statementChanges: [changes], elapsedMs: 1 };
    },
    async batch(statements: readonly PluginSqlStatement[]): Promise<PluginBatchResult> {
      sqlite.exec("BEGIN IMMEDIATE");
      try {
        const statementChanges: number[] = [];
        let totalChanges = 0;
        for (const item of statements) {
          const res = sqlite.prepare(item.sql).run(...toSqliteBindings(item.params));
          const changes = Number(res.changes ?? 0);
          statementChanges.push(changes);
          totalChanges += changes;
        }
        sqlite.exec("COMMIT");
        return { totalChanges, statementChanges, elapsedMs: 1 };
      } catch (error) {
        sqlite.exec("ROLLBACK");
        throw error;
      }
    },
  };
  return client as unknown as GatewayPluginDbClient;
}

async function createPluginDbAdapterStore(): Promise<{ sqlite: DatabaseSync; db: Client }> {
  const sqlite = new DatabaseSync(":memory:");
  for (const sql of GATEWAY_DURABLE_SCHEMA_STATEMENTS) {
    sqlite.exec(sql);
  }
  for (const sql of GATEWAY_EXTENDED_DURABLE_SCHEMA_STATEMENTS) {
    sqlite.exec(sql);
  }
  const db = createPluginDbClientAdapter(createSqliteBackedPluginDb(sqlite));
  await applyGatewayDurableTestSchema(db);
  return { sqlite, db };
}

async function waitFor(predicate: () => boolean | Promise<boolean>, timeoutMs = 8_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
  throw new Error(`waitFor timed out after ${timeoutMs}ms`);
}

async function startLocalRelay() {
  const { sqlite, db } = await createPluginDbAdapterStore();
  const wss = new WebSocketServer({ noServer: true, maxPayload: 512 * 1024 });
  const relay = new PeerRelay({
    db: () => db,
    enabled: true,
    requireToken: false,
    wss,
  });
  await relay.start();

  const server: Server = createServer((_req, res) => {
    res.statusCode = 404;
    res.end();
  });
  server.on("upgrade", (req, socket, head) => {
    const pathname = new URL(req.url ?? "/", "http://127.0.0.1").pathname;
    if (pathname === PEER_RELAY_WS_PATH) {
      void relay.handleUpgrade(req, socket, head).catch(() => socket.destroy());
      return;
    }
    socket.destroy();
  });
  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", () => {
      server.removeListener("error", reject);
      resolve();
    });
  });
  const port = (server.address() as AddressInfo).port;
  cleanups.push(async () => {
    await relay.stop();
    if (server.listening) {
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
    db.close();
    sqlite.close();
  });
  return {
    httpUrl: `http://127.0.0.1:${port}`,
    relay,
  };
}

interface RealGatewayNode {
  name: string;
  baseUrl: string;
  db: Client;
  bus: GatewayChangeBus;
  manager: PeerLinkManager;
  bridge: PeerBusBridge;
  requestJson: (method: string, path: string, body?: unknown) => Promise<{ status: number; body: Record<string, unknown> }>;
}

async function startRealGatewayNode(
  name: string,
  ownerName: string,
  relayHttpUrl: string,
): Promise<RealGatewayNode> {
  const home = await mkdtemp(join(tmpdir(), `nexus-peer-gateway-${name}-`));
  await writeFile(
    join(home, "relays.json"),
    JSON.stringify({
      version: 1,
      relays: [{ id: "local-loopback", label: "Local loopback relay", url: relayHttpUrl, default: true }],
    }),
    "utf8",
  );
  const { sqlite, db } = await createPluginDbAdapterStore();
  const bus = new GatewayChangeBus();
  let seq = 0;
  let msgSeq = 0;
  const machineId = `machine-${name}-${home}`;

  let bridge!: PeerBusBridge;
  const projectEvent = async (kind: CanonicalProjectionEvent["kind"], payload: Record<string, unknown>) => {
    seq += 1;
    const ev: CanonicalProjectionEvent = {
      version: 1,
      daemonEpoch: `epoch_${name}`,
      seq,
      eventId: `ev_${name}_${seq}`,
      occurredAt: Date.now(),
      kind,
      payload,
    };
    await mirrorTestProjectionEvent(db, ev);
    const applied = await applyCanonicalProjection(db, ev);
    if (applied === "applied" && kind === "message.accepted") {
      await bridge.onLocalMessageAccepted(ev);
    }
  };

  const commands: CommandIntentSender = {
    async submit<T>(kind: string, req: unknown, caller?: GatewayCallerIdentity): Promise<T> {
      if (kind === COMMAND_KINDS.messagePostSend) {
        const sendReq = req as SendRequest;
        if (sendReq.to.verb === "dm") {
          const byId = sendReq.to.agentId
            ? await db.execute({
                sql: "SELECT agent_id, name FROM identities_directory_v1 WHERE agent_id = ? LIMIT 1",
                args: [sendReq.to.agentId],
              })
            : { rows: [] };
          if (!byId.rows[0]) {
            throw new GatewayError(404, "dm recipient not found");
          }
          msgSeq += 1;
          const messageId = `m_${name}_${msgSeq}`;
          await projectEvent("message.accepted", {
            messageId,
            scope: "dm",
            fromName: caller?.name ?? ownerName,
            fromAgentId: caller?.agentId,
            toName: String(byId.rows[0].name),
            toAgentId: String(byId.rows[0].agent_id),
            summary: sendReq.summary,
            body: sendReq.body,
            mention: sendReq.mention ?? [],
            metadata: sendReq.metadata ?? {},
            provenance: {
              from: caller?.name ?? ownerName,
              kind: caller?.kind ?? Kind.Human,
              locality: caller?.locality ?? Locality.Local,
            },
            createdAt: Date.now(),
          });
          return { messageId } as unknown as T;
        }
      }
      return null as unknown as T;
    },
  };

  const signing = loadOrCreateNodeSigningIdentity({
    nexusHome: home,
    readMachineId: () => machineId,
  });
  const manager = new PeerLinkManager({
    db: () => db,
    nexusHome: home,
    localNodeName: name,
    localNodeId: signing.nodeId,
    localOwnerName: () => ownerName,
    machineIdReader: () => machineId,
    nodeSigningIdentity: () => signing,
    allowTalkMode: resolveHeadlessAllowTalkLinks(home, {}),
    relayConnectTimeoutMs: 3_000,
    reconnectInitialMs: 50,
    reconnectMaxMs: 250,
    rosterDebounceMs: 15,
    changeBus: bus,
  });
  bridge = new PeerBusBridge({
    manager,
    db: () => db,
    commands,
  });
  bridge.register();
  await manager.start();

  const dispatch = asLocalOperator(
    makeDispatch({
      db: async () => db,
      canonicalDb: () => db,
      commands,
      messagePost: {
        send: (req, caller, opts) => commands.submit(COMMAND_KINDS.messagePostSend, req, caller, opts),
      },
      peerLinks: () => manager,
      peerBus: () => bridge,
      ...testLocalOperatorDeps,
    }),
  );

  // Real loopback HTTP server wrapping the Gateway API dispatcher.
  const httpServer = createServer(async (req, res) => {
    try {
      const chunks: Buffer[] = [];
      for await (const chunk of req) {
        chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
      }
      const rawBody = chunks.length > 0 ? Buffer.concat(chunks) : undefined;
      const url = `http://127.0.0.1${req.url ?? "/"}`;
      const headers = new Headers();
      for (const [k, v] of Object.entries(req.headers)) {
        if (typeof v === "string") headers.set(k, v);
        else if (Array.isArray(v)) headers.set(k, v.join(", "));
      }
      const webReq = new Request(url, {
        method: req.method ?? "GET",
        headers,
        ...(rawBody && req.method !== "GET" && req.method !== "HEAD" ? { body: rawBody } : {}),
      });
      const webRes = await dispatch(webReq);
      res.statusCode = webRes.status;
      webRes.headers.forEach((value, key) => res.setHeader(key, value));
      const out = Buffer.from(await webRes.arrayBuffer());
      res.end(out);
    } catch (error) {
      res.statusCode = 500;
      res.end(JSON.stringify({ error: error instanceof Error ? error.message : String(error) }));
    }
  });
  await new Promise<void>((resolve, reject) => {
    httpServer.once("error", reject);
    httpServer.listen(0, "127.0.0.1", () => {
      httpServer.removeListener("error", reject);
      resolve();
    });
  });
  const port = (httpServer.address() as AddressInfo).port;
  const baseUrl = `http://127.0.0.1:${port}`;

  cleanups.push(async () => {
    await manager.stop();
    if (httpServer.listening) {
      await new Promise<void>((resolve) => httpServer.close(() => resolve()));
    }
    db.close();
    sqlite.close();
    await rm(home, { recursive: true, force: true });
  });

  const requestJson = async (method: string, path: string, body?: unknown) => {
    const response = await fetch(`${baseUrl}${path}`, {
      method,
      ...(body !== undefined
        ? { headers: { "content-type": "application/json" }, body: JSON.stringify(body) }
        : {}),
    });
    const parsed = (await response.json()) as Record<string, unknown>;
    return { status: response.status, body: parsed };
  };

  return { name, baseUrl, db, bus, manager, bridge, requestJson };
}

async function seedLocalAgent(db: Client, bus: GatewayChangeBus, agentId: string, name: string) {
  const now = Date.now();
  await seedTestIdentity(db, {
    agentId,
    name,
    owner: "operator",
    tier: "agent",
    metadataJson: JSON.stringify({ kind: "agent", defaultHarness: "claude" }),
    updatedAt: now,
  });
  await seedTestRuntime(db, {
    runtimeId: `s_${agentId}`,
    agentId,
    sessionId: `s_${agentId}`,
    harness: "claude",
    mode: "headless",
    backend: "acp",
    cwd: "/tmp",
    status: "online",
    updatedAt: now,
  });
  bus.publish("runtime-snapshots");
  bus.publish("fleet-roster");
}

describe("two real Gateways over local relay with PluginDbClientAdapter", () => {
  it("creates invite, accepts, syncs allowed agents, messages both ways, changes visibility, rejects reuse, and removes link", async () => {
    const warnSpy = vi.spyOn(console, "warn").mockImplementation(() => undefined);
    const relay = await startLocalRelay();
    const east = await startRealGatewayNode("studio-east", "Operator East", relay.httpUrl);
    const west = await startRealGatewayNode("studio-west", "Operator West", relay.httpUrl);

    await seedLocalAgent(east.db, east.bus, "a_east_planner", "planner");
    await seedLocalAgent(east.db, east.bus, "a_east_builder", "builder");
    await seedLocalAgent(west.db, west.bus, "a_west_reviewer", "reviewer");
    await seedLocalAgent(west.db, west.bus, "a_west_private", "private-agent");

    // 1. Create invite on studio-east allowing ONLY planner (not builder).
    const inviteRes = await east.requestJson("POST", "/api/v1/links/invites", {
      mode: "talk",
      visibility: "a_east_planner",
    });
    expect(inviteRes.status).toBe(201);
    const inviteCode = String(inviteRes.body.inviteCode);
    const inviteToken = String(inviteRes.body.token);
    expect(inviteCode).toMatch(/^nxinvite_/);

    // 2. Accept invite on studio-west through the local relay with explicit visibility allowing
    //    ONLY reviewer (not private-agent) BEFORE the first connect sends any roster.
    const acceptRes = await west.requestJson("POST", "/api/v1/links/accept", {
      inviteCode,
      visibility: "a_west_reviewer",
    });
    expect(acceptRes.status).toBe(201);
    expect((acceptRes.body.link as { visibility?: unknown })?.visibility).toEqual({
      mode: "selected",
      agentIds: ["a_west_reviewer"],
      groups: [],
    });

    // 3. Both sides connect and see ONLY allowed agents (joining side never exposes hidden agents!).
    await waitFor(async () => {
      const westMembers = await canonicalMembers(west.db);
      const eastMembers = await canonicalMembers(east.db);
      return (
        westMembers.some((m) => m.name === "planner@studio-east" && m.presence === "online") &&
        eastMembers.some((m) => m.name === "reviewer@studio-west" && m.presence === "online")
      );
    });
    const westInitialMembers = await canonicalMembers(west.db);
    expect(westInitialMembers.some((m) => m.name === "planner@studio-east")).toBe(true);
    expect(westInitialMembers.some((m) => m.name === "builder@studio-east")).toBe(false);
    const eastInitialMembers = await canonicalMembers(east.db);
    expect(eastInitialMembers.some((m) => m.name === "reviewer@studio-west")).toBe(true);
    expect(eastInitialMembers.some((m) => m.name === "private-agent@studio-west")).toBe(false);

    // Confirm GET /api/v1/links exposes each link's current visibility choice.
    const westLinksRes = await west.requestJson("GET", "/api/v1/links");
    expect(westLinksRes.status).toBe(200);
    const westLinks = westLinksRes.body.links as Array<{ node: string; visibility?: unknown }>;
    expect(westLinks.find((l) => l.node === "studio-east")?.visibility).toEqual({
      mode: "selected",
      agentIds: ["a_west_reviewer"],
      groups: [],
    });

    // 4. Bidirectional messaging across the relay link.
    const westToEastBody = "hello-planner-from-west";
    const dmWestToEast = await west.requestJson("POST", "/api/v1/messages", {
      to: { verb: "dm", agentId: "a_east_planner", name: "planner@studio-east" },
      body: westToEastBody,
    });
    expect(dmWestToEast.status).toBe(201);
    await waitFor(() =>
      listTestLocalMessages(east.db).some((m) => m.kind === "dm" && m.body === westToEastBody),
    );

    const eastToWestBody = "hello-reviewer-from-east";
    const dmEastToWest = await east.requestJson("POST", "/api/v1/messages", {
      to: { verb: "dm", agentId: "a_west_reviewer", name: "reviewer@studio-west" },
      body: eastToWestBody,
    });
    expect(dmEastToWest.status).toBe(201);
    await waitFor(() =>
      listTestLocalMessages(west.db).some((m) => m.kind === "dm" && m.body === eastToWestBody),
    );

    // Hidden agent on studio-east is not reachable from studio-west.
    const hiddenDm = await west.requestJson("POST", "/api/v1/messages", {
      to: { verb: "dm", agentId: "a_east_builder", name: "builder@studio-east" },
      body: "should-not-deliver-to-hidden-agent",
    });
    expect(hiddenDm.status).toBeGreaterThanOrEqual(400);

    // 5. Change visibility on studio-east: widen to "all" -> builder appears on studio-west,
    //    then narrow to "none" -> both remote agents disappear from studio-west.
    const widenRes = await east.requestJson("POST", "/api/v1/links/studio-west/visibility", {
      visibility: "all",
    });
    expect(widenRes.status).toBe(200);
    await waitFor(async () => {
      const members = await canonicalMembers(west.db);
      return (
        members.some((m) => m.name === "planner@studio-east" && m.presence === "online") &&
        members.some((m) => m.name === "builder@studio-east" && m.presence === "online")
      );
    });

    const hideRes = await east.requestJson("POST", "/api/v1/links/studio-west/visibility", {
      visibility: "none",
    });
    expect(hideRes.status).toBe(200);
    await waitFor(async () => {
      const members = await canonicalMembers(west.db);
      return (
        !members.some((m) => m.name === "planner@studio-east") &&
        !members.some((m) => m.name === "builder@studio-east")
      );
    });

    // 6. A third computer trying to reuse the already-consumed invite code is rejected cleanly:
    //    inviter logs refusal without leaking token/code, joiner records a plain lastError (4401).
    const intruder = await startRealGatewayNode("studio-third", "Operator Third", relay.httpUrl);
    const reuseAccept = await intruder.requestJson("POST", "/api/v1/links/accept", { inviteCode });
    expect(reuseAccept.status).toBe(201);
    await waitFor(async () => {
      const link = await getPeerLink(intruder.db, "studio-east");
      return Boolean(link?.lastError?.includes("4401"));
    });
    const warnOutput = warnSpy.mock.calls.map((args) => args.map(String).join(" ")).join("\n");
    expect(warnOutput).toContain("inbound peer rejected");
    expect(warnOutput).not.toContain(inviteToken);
    expect(warnOutput).not.toContain(inviteCode);

    // 7. Remove the link on studio-east -> link is removed and studio-west drops to disconnected.
    const deleteRes = await east.requestJson("DELETE", "/api/v1/links/studio-west");
    expect(deleteRes.status).toBe(200);
    expect(await getPeerLink(east.db, "studio-west")).toBeUndefined();
    await waitFor(async () => {
      const linkOnWest = await getPeerLink(west.db, "studio-east");
      return linkOnWest !== undefined && linkOnWest.status !== "connected";
    });
  }, 20_000);
});
