/**
 * Standalone local two-Gateway + loopback-relay harness backed by `PluginDbClientAdapter`.
 *
 * Starts an isolated loopback `PeerRelay` and two real Gateway HTTP servers (`studio-east` and
 * `studio-west`), seeds sample agents on each, prints both addresses as JSON + plain lines, and
 * stays alive until SIGINT/SIGTERM so a built Lens client can walk through create, copy, join,
 * visibility changes, and remove against real Gateways without touching live Nexus or any public
 * relay.
 *
 * Usage (inside a container):
 *   pnpm --dir gateway exec tsx scripts/two-gateway-relay-harness.ts
 */
import { DatabaseSync } from "node:sqlite";
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { Client } from "@libsql/client";
import { WebSocketServer } from "ws";

import { GatewayError, type CommandIntentSender, type GatewayCallerIdentity } from "@server/api/http";
import { COMMAND_KINDS } from "@server/command/ingress";
import { applyCanonicalProjection, type CanonicalProjectionEvent } from "@server/projection/apply";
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
  mirrorTestProjectionEvent,
  seedTestIdentity,
  seedTestRuntime,
} from "@server/store/tests/durableTestSchema";
import { Kind, Locality, type SendRequest } from "@shared/types";
import { makeDispatch } from "../src/routes/api/v1/$";
import { asLocalOperator, testLocalOperatorDeps } from "../src/test/localOperator";
import { PeerBusBridge } from "@server/peer/busBridge";
import { PeerLinkManager } from "@server/peer/manager";
import { loadOrCreateNodeSigningIdentity } from "@server/peer/nodeIdentity";
import { PEER_RELAY_WS_PATH } from "@server/peer/protocol";
import { PeerRelay } from "@server/peer/relay";
import { resolveHeadlessAllowTalkLinks } from "@server/peer/relayConfig";

function toSqliteBindings(params?: readonly PluginSqlParam[]): Array<string | number | null | Uint8Array> {
  return (params ?? []).map((value) => (typeof value === "boolean" ? (value ? 1 : 0) : value));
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
  for (const sql of GATEWAY_DURABLE_SCHEMA_STATEMENTS) sqlite.exec(sql);
  for (const sql of GATEWAY_EXTENDED_DURABLE_SCHEMA_STATEMENTS) sqlite.exec(sql);
  const db = createPluginDbClientAdapter(createSqliteBackedPluginDb(sqlite));
  await applyGatewayDurableTestSchema(db);
  return { sqlite, db };
}

async function seedAgent(db: Client, bus: GatewayChangeBus, agentId: string, name: string) {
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

async function main() {
  const cleanups: Array<() => Promise<void>> = [];

  const relayStore = await createPluginDbAdapterStore();
  const relayWss = new WebSocketServer({ noServer: true, maxPayload: 512 * 1024 });
  const relay = new PeerRelay({
    db: () => relayStore.db,
    enabled: true,
    requireToken: false,
    wss: relayWss,
  });
  await relay.start();
  const relayServer: Server = createServer((_req, res) => {
    res.statusCode = 404;
    res.end();
  });
  relayServer.on("upgrade", (req, socket, head) => {
    const pathname = new URL(req.url ?? "/", "http://127.0.0.1").pathname;
    if (pathname === PEER_RELAY_WS_PATH) {
      void relay.handleUpgrade(req, socket, head).catch(() => socket.destroy());
      return;
    }
    socket.destroy();
  });
  await new Promise<void>((resolve, reject) => {
    relayServer.once("error", reject);
    relayServer.listen(0, "127.0.0.1", () => resolve());
  });
  const relayUrl = `http://127.0.0.1:${(relayServer.address() as AddressInfo).port}`;
  cleanups.push(async () => {
    await relay.stop();
    await new Promise<void>((resolve) => relayServer.close(() => resolve()));
    relayStore.db.close();
    relayStore.sqlite.close();
  });

  async function startNode(name: string, ownerName: string, agents: Array<{ id: string; name: string }>) {
    const home = await mkdtemp(join(tmpdir(), `nexus-peer-harness-${name}-`));
    await writeFile(
      join(home, "relays.json"),
      JSON.stringify({
        version: 1,
        relays: [{ id: "local-loopback", label: "Local loopback relay", url: relayUrl, default: true }],
      }),
      "utf8",
    );
    const { sqlite, db } = await createPluginDbAdapterStore();
    const bus = new GatewayChangeBus();
    let seq = 0;
    let msgSeq = 0;
    const machineId = `harness-${name}-${home}`;

    let bridge!: PeerBusBridge;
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
            if (!byId.rows[0]) throw new GatewayError(404, "dm recipient not found");
            msgSeq += 1;
            const messageId = `m_${name}_${msgSeq}`;
            seq += 1;
            const ev: CanonicalProjectionEvent = {
              version: 1,
              daemonEpoch: `epoch_${name}`,
              seq,
              eventId: `ev_${name}_${seq}`,
              occurredAt: Date.now(),
              kind: "message.accepted",
              payload: {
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
              },
            };
            await mirrorTestProjectionEvent(db, ev);
            const applied = await applyCanonicalProjection(db, ev);
            if (applied === "applied") await bridge.onLocalMessageAccepted(ev);
            return { messageId } as unknown as T;
          }
        }
        return null as unknown as T;
      },
    };

    const signing = loadOrCreateNodeSigningIdentity({ nexusHome: home, readMachineId: () => machineId });
    const manager = new PeerLinkManager({
      db: () => db,
      nexusHome: home,
      localNodeName: name,
      localNodeId: signing.nodeId,
      localOwnerName: () => ownerName,
      machineIdReader: () => machineId,
      nodeSigningIdentity: () => signing,
      allowTalkMode: resolveHeadlessAllowTalkLinks(home, {}),
      changeBus: bus,
    });
    bridge = new PeerBusBridge({ manager, db: () => db, commands });
    bridge.register();
    await manager.start();
    for (const agent of agents) {
      await seedAgent(db, bus, agent.id, agent.name);
    }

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

    const server = createServer(async (req, res) => {
      try {
        const chunks: Buffer[] = [];
        for await (const chunk of req) chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
        const rawBody = chunks.length > 0 ? Buffer.concat(chunks) : undefined;
        const headers = new Headers();
        for (const [k, v] of Object.entries(req.headers)) {
          if (typeof v === "string") headers.set(k, v);
          else if (Array.isArray(v)) headers.set(k, v.join(", "));
        }
        const webRes = await dispatch(
          new Request(`http://127.0.0.1${req.url ?? "/"}`, {
            method: req.method ?? "GET",
            headers,
            ...(rawBody && req.method !== "GET" && req.method !== "HEAD" ? { body: rawBody } : {}),
          }),
        );
        res.statusCode = webRes.status;
        webRes.headers.forEach((value, key) => res.setHeader(key, value));
        res.end(Buffer.from(await webRes.arrayBuffer()));
      } catch (error) {
        res.statusCode = 500;
        res.end(JSON.stringify({ error: error instanceof Error ? error.message : String(error) }));
      }
    });
    await new Promise<void>((resolve, reject) => {
      server.once("error", reject);
      server.listen(0, "127.0.0.1", () => resolve());
    });
    const url = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
    cleanups.push(async () => {
      await manager.stop();
      await new Promise<void>((resolve) => server.close(() => resolve()));
      db.close();
      sqlite.close();
      await rm(home, { recursive: true, force: true });
    });
    return { name, url };
  }

  const east = await startNode("studio-east", "Operator East", [
    { id: "a_east_planner", name: "planner" },
    { id: "a_east_builder", name: "builder" },
  ]);
  const west = await startNode("studio-west", "Operator West", [
    { id: "a_west_reviewer", name: "reviewer" },
  ]);

  process.stdout.write(
    `${JSON.stringify({ relayUrl, gateways: { east: east.url, west: west.url } })}\n`,
  );

  const shutdown = async () => {
    for (const fn of cleanups.splice(0).reverse()) {
      await fn().catch(() => undefined);
    }
    process.exit(0);
  };
  process.once("SIGINT", () => void shutdown());
  process.once("SIGTERM", () => void shutdown());
}

void main();
