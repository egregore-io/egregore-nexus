import { createClient, type Client } from "@libsql/client";
import { EventEmitter } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it, vi } from "vitest";
import { handleWs } from "../agui/ws.mjs";
import { canonicalMembers, canonicalRuntimes } from "../read/canonical";
import { gatewayChangeBus } from "../store/changeBus";
import { migrateGatewayStore } from "../store/migrations";
import { applyCanonicalProjection, type CanonicalProjectionEvent } from "./apply";
import { GatewayProjectionService } from "./service";
import type { ProjectionFrame } from "./consumer";

const deletion = (seq = 2): CanonicalProjectionEvent => ({
  eventId: "delete:a_deleted", daemonEpoch: "boot-one", seq, occurredAt: 100,
  kind: "identity.removed", version: 1, payload: { agentId: "a_deleted" },
});

async function seed(db: Client) {
  await migrateGatewayStore(db);
  await db.batch([
    `INSERT INTO identities VALUES ('a_deleted','same-name',NULL,'agent','agent','{}',1),
      ('a_kept','same-name',NULL,'agent','agent','{}',1)`,
    `INSERT INTO runtime_descriptors (runtime_id,agent_id,session_id,harness,mode,status,updated_at)
      VALUES ('r_deleted','a_deleted','s_deleted','claude','headed','online',1),
      ('r_kept','a_kept','s_kept','claude','headed','online',1)`,
    `INSERT INTO bus_messages (message_id,kind,from_name,from_agent_id,body,provenance_json,created_at)
      VALUES ('m_history','dm','same-name','a_deleted','retained history','{}',1)`,
  ], "write");
}

describe("agent deletion projection", () => {
  it("removes the exact roster/runtime, wakes mounted Lens after commit, and survives Gateway restart", async () => {
    const root = await mkdtemp(join(tmpdir(), "nexus-t601-"));
    const url = `file:${join(root, "gateway.db")}`;
    let db = createClient({ url });
    let receive!: (frame: ProjectionFrame) => void;
    const ack = vi.fn();
    class Socket extends EventEmitter {
      sent: string[] = [];
      send(value: string) { this.sent.push(String(value)); }
      close() { this.emit("close"); }
    }
    const socket = new Socket();
    const control = handleWs(socket, new Request("http://localhost/api/agui/ws"), {
      daemonFleetStatusEvents: { subscribe: () => () => {} },
    });
    const service = new GatewayProjectionService(db, {
      ready: Promise.resolve(), close() {},
      subscribeProjections(handlers) { receive = handlers.onFrame; return () => {}; },
      ackProjection: ack,
    }, gatewayChangeBus);
    try {
      await seed(db);
      socket.emit("message", JSON.stringify({ t: "subscribe", topic: "sys.fleet.status", afterSeq: 7 }));
      await service.start();
      receive({ t: "projection", event: { ...deletion(1), eventId: "stop:r_deleted", kind: "runtime.stopped", payload: { runtimeId: "r_deleted" } } });
      await vi.waitFor(() => expect(ack).toHaveBeenCalledTimes(1));
      expect((await canonicalMembers(db, { includeOffline: true })).map(row => row.agentId)).toContain("a_deleted");
      expect(socket.sent.map(value => JSON.parse(value)).filter(frame => frame.type === "developer.event")).toHaveLength(0);
      receive({ t: "projection", event: deletion() });
      await vi.waitFor(() => expect(ack).toHaveBeenCalledTimes(2));
      expect((await canonicalMembers(db, { includeOffline: true })).map(row => row.agentId)).toEqual(["a_kept"]);
      expect((await canonicalRuntimes(db, { includeStopped: true })).map(row => row.agentId)).toEqual(["a_kept"]);
      expect(socket.sent.map(value => JSON.parse(value)).filter(frame => frame.type === "developer.event")).toEqual([
        expect.objectContaining({ event: expect.objectContaining({ lifecycle: "resync", seq: 7, data: { reason: "identity_removed", source: "members" } }) }),
      ]);
      await service.close();
      control.close();
      await control.closed;
      const sent = socket.sent.length;
      gatewayChangeBus.publish("fleet-roster");
      expect(socket.sent).toHaveLength(sent);
      db.close();
      db = createClient({ url });
      expect((await canonicalMembers(db, { includeOffline: true })).map(row => row.agentId)).toEqual(["a_kept"]);
      expect((await canonicalRuntimes(db, { includeStopped: true })).map(row => row.agentId)).toEqual(["a_kept"]);
      expect((await db.execute("SELECT body FROM bus_messages WHERE message_id='m_history'")).rows[0]?.body).toBe("retained history");
      expect(await applyCanonicalProjection(db, { ...deletion(), daemonEpoch: "boot-two", seq: 1 })).toBe("duplicate");
    } finally {
      await service.close(); control.close(); await control.closed;
      db.close(); await rm(root, { recursive: true, force: true });
    }
  });

  it("rolls runtime cleanup back with a rejected identity deletion", async () => {
    const root = await mkdtemp(join(tmpdir(), "nexus-t601-rollback-"));
    const db = createClient({ url: `file:${join(root, "gateway.db")}` });
    try {
      await seed(db);
      await db.executeMultiple("CREATE TRIGGER reject_delete BEFORE DELETE ON identities BEGIN SELECT RAISE(ABORT,'injected rejection'); END;");
      await expect(applyCanonicalProjection(db, deletion(1))).rejects.toThrow("injected rejection");
      expect(await canonicalMembers(db, { includeOffline: true })).toHaveLength(2);
      expect(await canonicalRuntimes(db, { includeStopped: true })).toHaveLength(2);
      expect((await db.execute("SELECT * FROM projection_cursors")).rows).toHaveLength(0);
    } finally { db.close(); await rm(root, { recursive: true, force: true }); }
  });
});
