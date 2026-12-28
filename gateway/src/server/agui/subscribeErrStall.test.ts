import { createClient, type Client } from "@libsql/client";
import { randomUUID } from "node:crypto";
import { EventEmitter } from "node:events";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, beforeEach, describe, expect, it } from "vitest";

import { removeTempPath } from "../../test/removeTempPath";
import { applyCanonicalProjection } from "../projection/apply";
import { GatewayChangeBus } from "../store/changeBus";
import { migrateGatewayStore } from "../store/migrations";
import { applyGatewayDurableTestSchema } from "../store/tests/durableTestSchema";
import { bindGatewayStreamDb, GatewayStreamDb } from "../store/streamDb";
import { createGatewayDeveloperEventSource } from "./gatewayDeveloperEvents";

class FakeSocket extends EventEmitter {
  sent: string[] = [];
  closed: { code?: number; reason?: string } | null = null;
  bufferedAmount = 0;

  send(data: string | Buffer) {
    this.sent.push(String(data));
  }

  close(code?: number, reason?: string) {
    this.closed = { code, reason };
    this.emit("close");
  }
}

function acceptedDm(seq: number, messageId: string, body: string) {
  return {
    eventId: `message:${messageId}`,
    daemonEpoch: "boot-t1082",
    seq,
    occurredAt: 1_780_000_000_000 + seq,
    kind: "message.accepted" as const,
    version: 1,
    payload: {
      messageId,
      scope: "dm",
      fromName: "triage",
      toName: "Owner",
      body,
      createdAt: 1_780_000_000_000 + seq,
    },
  };
}

async function flushAsync() {
  for (let i = 0; i < 6; i += 1) {
    await new Promise((resolve) => setTimeout(resolve, 15));
  }
}

describe("Gateway 0.2.6 stage developer event subscribe.err stall repro", () => {
  let db: Client;
  let dbPath: string;
  let streamPath: string;
  let streamDb: GatewayStreamDb;

  beforeEach(async () => {
    dbPath = join(tmpdir(), `nexus-t1082-suberr-${randomUUID()}.db`);
    streamPath = join(tmpdir(), `nexus-suberr-stream-${randomUUID()}.db`);
    db = createClient({ url: `file:${dbPath}` });
    await migrateGatewayStore(db);
    await applyGatewayDurableTestSchema(db);
    streamDb = new GatewayStreamDb({ dbPath: streamPath });
    bindGatewayStreamDb(db, streamDb);
  });

  afterEach(async () => {
    streamDb.close();
    db.close();
    await removeTempPath(dbPath);
    await removeTempPath(streamPath);
  });

  it("transient SQLITE_BUSY read error does not permanently silence DM updates on an open WebSocket", async () => {
    const { handleWs } = (await import("./ws.mjs")) as typeof import("./ws.mjs");
    const changeBus = new GatewayChangeBus();
    let failNextDbCall = false;
    const devSource = createGatewayDeveloperEventSource({
      db: async () => {
        if (failNextDbCall) {
          failNextDbCall = false;
          throw new Error("SQLITE_BUSY: database is locked");
        }
        return db;
      },
      changeBus,
    });

    await applyCanonicalProjection(db, acceptedDm(1, "m_before", "first DM"));

    const socket = new FakeSocket();
    const request = new Request("http://127.0.0.1:4100/api/agui/ws", { method: "GET" });
    const handle = handleWs(socket as never, request, {
      observe: async () => new Response(null, { status: 204 }),
      developerEvents: devSource,
    });

    try {
      socket.emit("message", JSON.stringify({ t: "subscribe", topic: "sys.dm.triage", afterSeq: 0 }));
      await flushAsync();

      const framesAfterFirst = socket.sent.map((raw) => JSON.parse(raw));
      expect(
        framesAfterFirst.some(
          (f) => f.type === "developer.event" && f.event?.messageId === "m_before",
        ),
      ).toBe(true);

      // Simulate one transient SQLITE_BUSY during retention pruning when m_during arrives.
      failNextDbCall = true;
      await applyCanonicalProjection(db, acceptedDm(2, "m_during", "DM during lock"));
      changeBus.publish("dm-name:triage");
      await flushAsync();

      // SQLite immediately recovers and m_after commits + publishes on changeBus.
      await applyCanonicalProjection(db, acceptedDm(3, "m_after", "DM after recovery"));
      changeBus.publish("dm-name:triage");
      await flushAsync();

      const allFrames = socket.sent.map((raw) => JSON.parse(raw));
      const deliveredAfterRecovery = allFrames.some(
        (f) => f.type === "developer.event" && f.event?.messageId === "m_after",
      );
      const socketClosedToTriggerReconnect = socket.closed !== null;

      // On unmodified 92afb8f9: ws.mjs:2172 calls #stopTopic(topic, false) and keeps the
      // socket open, so neither recovery delivery nor reconnect close ever happens.
      expect(deliveredAfterRecovery || socketClosedToTriggerReconnect).toBe(true);
    } finally {
      socket.close();
      await handle.closed;
      devSource.close();
    }
  });
});
