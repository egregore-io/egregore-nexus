import { createClient, type Client } from "@libsql/client";
import { EventEmitter } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it, vi } from "vitest";
import { handleWs } from "../agui/ws.mjs";
import { createGatewayNowStore } from "../now/nowStore.mjs";
import { canonicalMembers, canonicalRuntimes } from "../read/canonical";
import {
  bootstrapGatewayCutoverTestDb,
  seedSharedIdentity,
  seedSharedMessage,
  seedSharedRuntime,
} from "../read/tests/sharedViewTestSchema";
import { gatewayChangeBus } from "../store/changeBus";
import {
  applyCanonicalProjection,
  getInMemoryProjectionCursor,
  type CanonicalProjectionEvent,
} from "./apply";
import { GatewayProjectionService } from "./service";
import type { ProjectionFrame } from "./consumer";

const deletion = (seq = 2): CanonicalProjectionEvent => ({
  eventId: "delete:a_deleted", daemonEpoch: "boot-one", seq, occurredAt: 100,
  kind: "identity.removed", version: 1, payload: { agentId: "a_deleted" },
});

async function seed(db: Client) {
  await bootstrapGatewayCutoverTestDb(db);
  await seedSharedIdentity(db, { agentId: "a_deleted", name: "same-name" });
  await seedSharedIdentity(db, { agentId: "a_kept", name: "same-name" });
  await seedSharedRuntime(db, { runtimeId: "r_deleted", agentId: "a_deleted", sessionId: "s_deleted", harness: "claude", mode: "headed", status: "online", updatedAt: 1 });
  await seedSharedRuntime(db, { runtimeId: "r_kept", agentId: "a_kept", sessionId: "s_kept", harness: "claude", mode: "headed", status: "online", updatedAt: 1 });
  await seedSharedMessage(db, { messageId: "m_history", kind: "thread", threadId: "t_history", fromName: "same-name", fromAgentId: "a_deleted", toName: "t_history", body: "retained history", createdAt: 1 });
}

describe("agent deletion projection (shared-view + nowStore cutover)", () => {
  it("removes the exact roster/runtime in live nowStore, wakes mounted Lens after commit, and retains message history", async () => {
    const root = await mkdtemp(join(tmpdir(), "nexus-t601-"));
    const url = `file:${join(root, "gateway.db")}`;
    const db = createClient({ url });
    const nowStore = createGatewayNowStore();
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
    }, gatewayChangeBus, { nowStore });
    try {
      await seed(db);
      // Seed live RAM store (matches production hydration before live delta events).
      nowStore.upsertIdentity({ agentId: "a_deleted", name: "same-name" }, 1, false);
      nowStore.upsertIdentity({ agentId: "a_kept", name: "same-name" }, 1, false);
      nowStore.upsertRuntime({ runtimeId: "r_deleted", agentId: "a_deleted", sessionId: "s_deleted", harness: "claude", mode: "headed", presence: "online", active: true, startedAt: 1, updatedAt: 1 }, 1, false);
      nowStore.upsertRuntime({ runtimeId: "r_kept", agentId: "a_kept", sessionId: "s_kept", harness: "claude", mode: "headed", presence: "online", active: true, startedAt: 1, updatedAt: 1 }, 1, false);
      nowStore.markHydrated(true);

      socket.emit("message", JSON.stringify({ t: "subscribe", topic: "sys.fleet.status", afterSeq: 7 }));
      await service.start();
      receive({ t: "projection", event: { ...deletion(1), eventId: "stop:r_deleted", kind: "runtime.stopped", payload: { runtimeId: "r_deleted" } } });
      await vi.waitFor(() => expect(ack).toHaveBeenCalledTimes(1));
      expect((await canonicalMembers(db, { includeOffline: true, nowStore })).map(row => row.agentId)).toContain("a_deleted");
      expect(socket.sent.map(value => JSON.parse(value)).filter(frame => frame.type === "developer.event")).toHaveLength(0);
      receive({ t: "projection", event: deletion() });
      await vi.waitFor(() => expect(ack).toHaveBeenCalledTimes(2));
      expect((await canonicalMembers(db, { includeOffline: true, nowStore })).map(row => row.agentId)).toEqual(["a_kept"]);
      expect((await canonicalRuntimes(db, { includeStopped: true, nowStore })).map(row => row.agentId)).toEqual(["a_kept"]);
      expect(socket.sent.map(value => JSON.parse(value)).filter(frame => frame.type === "developer.event")).toEqual([
        expect.objectContaining({ event: expect.objectContaining({ lifecycle: "resync", seq: 7, data: { reason: "identity_removed", source: "members" } }) }),
      ]);
      await service.close();
      control.close();
      await control.closed;
      const sent = socket.sent.length;
      gatewayChangeBus.publish("fleet-roster");
      expect(socket.sent).toHaveLength(sent);
      expect((await db.execute("SELECT body FROM core_shared_thread_messages_v1 WHERE message_id='m_history'")).rows[0]?.body).toBe("retained history");
      expect(await applyCanonicalProjection(db, { ...deletion(), daemonEpoch: "boot-two", seq: 1 })).toBe("duplicate");
    } finally {
      await service.close(); control.close(); await control.closed;
      db.close(); await rm(root, { recursive: true, force: true });
    }
  });

  it("refuses malformed identity deletion fail-closed without advancing the projection cursor", async () => {
    const db = createClient({ url: ":memory:" });
    try {
      await seed(db);
      await expect(applyCanonicalProjection(db, {
        ...deletion(1),
        payload: {},
      })).rejects.toThrow(/agentId/);
      expect(getInMemoryProjectionCursor(db, "daemon")).toBeUndefined();
      expect(await canonicalMembers(db, { includeOffline: true })).toHaveLength(2);
      expect(await canonicalRuntimes(db, { includeStopped: true })).toHaveLength(2);
    } finally {
      db.close();
    }
  });
});
