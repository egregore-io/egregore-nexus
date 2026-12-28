// Real host + the real built-in Slack adapter (scripts/im-adapters/slack.mjs) against a loopback
// mock of Slack's Web API and Socket Mode: Owner's bot decision end to end (design 8).
import { createServer, type Server } from "node:http";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { AddressInfo } from "node:net";

import { createClient, type Client } from "@libsql/client";
import { afterEach, describe, expect, it, vi } from "vitest";
import { WebSocketServer, type WebSocket } from "ws";

import { collectClosedSqliteHandles } from "../../../test-fixtures/closedSqliteHandles";
import { createImAccount, setImAccountEnabled } from "@server/im/accounts";
import { ensureOperatorLinkPrincipal, linkImIdentity, LOCAL_OPERATOR_LINK_PRINCIPAL_ID } from "@server/im/identityLinks";
import { applyCanonicalProjection } from "@server/projection/apply";
import { migrateGatewayStore } from "@server/store/migrations";
import { applyGatewayDurableTestSchema, mirrorTestProjectionEvent } from "@server/store/tests/durableTestSchema";
import { subscribeGatewayLogs, type StructuredLogRecord } from "@server/logging/nexusLogsDb";
import { builtinImAdapterPath, createTransportHost, type TransportHost, type TransportIngressEvent } from "./host";

const BOT = "xoxb-e2e-bot-token";
const APP = "xapp-e2e-app-token";
const cleanups: Array<() => Promise<void> | void> = [];
afterEach(async () => {
  for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
  await collectClosedSqliteHandles();
});

describe.skipIf(process.platform === "win32")("Slack bot bridge end to end (real host + real adapter, mock Slack)", { timeout: 15_000 }, () => {
  it("mirrors a thread into a new channel as its sender, and routes the operator's reply back as the operator", async () => {
    expect(builtinImAdapterPath("slack")).toMatch(/scripts\/im-adapters\/slack\.mjs$/);
    const emitted: StructuredLogRecord[] = [];
    const unsubLogs = subscribeGatewayLogs((rec) => emitted.push(rec));
    cleanups.push(() => unsubLogs());
    const slack = await mockSlack();
    const { db, ingress } = await slackHost(slack.apiBase);

    await post(db, 1, "m_rel_1", "release notes", "nimbus", "@owner 0.1.8 notes are drafted");
    await eventually(() => expect(slack.posts).toHaveLength(1));
    expect(slack.created).toEqual(["release-notes"]);
    expect(slack.posts[0]).toMatchObject({ channel: "CREL", username: "nimbus", text: "<@U0OWNER> 0.1.8 notes are drafted" });
    await eventually(async () => {
      const row = (await db.execute("SELECT state, external_message_id FROM gateway_transport_outbox WHERE message_id = 'm_rel_1'")).rows[0];
      expect(row).toMatchObject({ state: "delivered", external_message_id: "CREL:1700000001.000001" });
    });

    // Slack echoes the bot's own post back over the socket: it must not come in again.
    slack.push({ type: "message", channel: "CREL", channel_type: "channel", user: "UBOT1", bot_id: "B1",
      subtype: "bot_message", text: "<@U0OWNER> 0.1.8 notes are drafted", ts: "1700000001.000001" });
    const ts = `${Math.floor(Date.now() / 1000) + 5}.000200`;
    slack.push({ type: "message", channel: "CREL", channel_type: "channel", user: "U0OWNER",
      text: "<@UBOT1> ship it after review", ts });
    await eventually(() => expect(ingress).toHaveBeenCalledTimes(1));
    const event = ingress.mock.calls[0]![0];
    expect(event).toMatchObject({
      senderName: "owner", trust: "operator", text: "@nexus ship it after review", ingressId: `CREL:${ts}`,
      lane: { laneKind: "thread", laneName: "release notes" },
    });

    const logs = JSON.stringify(emitted);
    expect(logs).not.toContain(BOT);
    expect(logs).not.toContain(APP);
    expect(slack.authHeaders.every((header) => header === `Bearer ${BOT}` || header === `Bearer ${APP}`)).toBe(true);
  });
});

async function slackHost(apiBase: string) {
  const root = await mkdtemp(join(tmpdir(), "nexus-slack-e2e-"));
  cleanups.push(() => rm(root, { recursive: true, force: true }));
  const db: Client = createClient({ url: `file:${join(root, "gateway.db")}` });
  cleanups.push(() => db.close());
  await migrateGatewayStore(db);
  await applyGatewayDurableTestSchema(db);
  await ensureOperatorLinkPrincipal(db);
  await linkImIdentity(db, { provider: "slack", imUserId: "U0OWNER", principalId: LOCAL_OPERATOR_LINK_PRINCIPAL_ID, linkedBy: "owner" });
  await createImAccount(db, { accountId: "slack", adapter: "slack", provider: "slack", agentId: "nexus-slack-relay",
    agentName: "nexus", mode: "relay", config: { mirrorThreads: true, apiBaseUrl: apiBase, defaultIcon: ":robot_face:" } });
  await setImAccountEnabled(db, "slack", true);
  const ingress = vi.fn<(event: TransportIngressEvent) => Promise<void>>(async () => undefined);
  const host: TransportHost = createTransportHost({
    nexusHome: join(root, "home"), db: () => db, onIngress: ingress,
    env: { ...process.env, SLACK_BOT_TOKEN: BOT, SLACK_APP_TOKEN: APP },
    operatorName: () => "owner",
  });
  cleanups.push(() => host.stop());
  await host.start();
  await eventually(() => expect(host.states()).toContainEqual({ name: "slack:slack", state: "running" }), 8000);
  return { db, ingress };
}

let projectionSeq = 0;
async function post(db: Client, _n: number, messageId: string, thread: string, fromName: string, body: string) {
  const event = {
    eventId: `message:${messageId}`, daemonEpoch: "boot-slack-e2e", seq: ++projectionSeq, occurredAt: Date.now(),
    kind: "message.accepted" as const, version: 1,
    payload: { messageId, scope: "thread", threadId: `th_${thread}`, toName: thread, fromName, fromAgentId: `a_${fromName}`, body },
  };
  await mirrorTestProjectionEvent(db, event);
  await applyCanonicalProjection(db, event);
}

async function mockSlack() {
  const posts: Record<string, string>[] = [];
  const created: string[] = [];
  const authHeaders: string[] = [];
  const sockets = new Set<WebSocket>();
  let envelope = 0;
  let ts = 0;
  const http: Server = createServer(async (req, res) => {
    let raw = "";
    for await (const chunk of req) raw += String(chunk);
    const params = Object.fromEntries(new URLSearchParams(raw));
    authHeaders.push(String(req.headers.authorization));
    const method = (req.url ?? "").replace(/^\/api\//, "").split("?")[0];
    const reply = (body: unknown) => { res.setHeader("content-type", "application/json"); res.end(JSON.stringify(body)); };
    switch (method) {
      case "auth.test": return reply({ ok: true, user_id: "UBOT1", user: "nexus", bot_id: "B1", team_id: "T1" });
      case "apps.connections.open": return reply({ ok: true, url: `ws://127.0.0.1:${port()}/socket` });
      case "conversations.create": created.push(params.name!); return reply({ ok: true, channel: { id: "CREL", name: params.name } });
      case "conversations.join": return reply({ ok: true, channel: { id: params.channel } });
      case "chat.postMessage": posts.push(params); ts += 1;
        return reply({ ok: true, channel: params.channel, ts: `1700000001.00000${ts}` });
      case "users.info": return reply({ ok: true, user: { id: params.user, name: "owner", profile: { display_name: "Owner T" } } });
      default: return reply({ ok: false, error: "unknown_method" });
    }
  });
  const wss = new WebSocketServer({ server: http, path: "/socket" });
  wss.on("connection", (socket) => {
    sockets.add(socket);
    socket.on("close", () => sockets.delete(socket));
    socket.send(JSON.stringify({ type: "hello" }));
  });
  await new Promise<void>((resolve) => http.listen(0, "127.0.0.1", resolve));
  const port = () => (http.address() as AddressInfo).port;
  cleanups.push(async () => {
    for (const socket of sockets) socket.terminate();
    await new Promise((resolve) => wss.close(resolve));
    await new Promise((resolve) => http.close(resolve));
  });
  return {
    apiBase: `http://127.0.0.1:${port()}/api`,
    posts,
    created,
    authHeaders,
    push(event: Record<string, unknown>, team = "T1") {
      envelope += 1;
      for (const socket of sockets) socket.send(JSON.stringify({
        envelope_id: `env-${envelope}`, type: "events_api", payload: { type: "event_callback", team_id: team, event },
      }));
    },
  };
}

async function eventually(assertion: () => void | Promise<void>, timeoutMs = 5000) {
  const deadline = Date.now() + timeoutMs;
  let error: unknown;
  while (Date.now() < deadline) {
    try {
      await assertion();
      return;
    } catch (caught) {
      error = caught;
      await new Promise((resolve) => setTimeout(resolve, 20));
    }
  }
  throw error;
}
