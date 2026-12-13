// batch7 live freeze (Owner, 2026-12-09): since T-1160 Phase 2, live projection frames take two
// paths. Class A kinds are enqueued directly; every other kind (message.accepted, delivery.settled)
// goes through the hot cache and is enqueued later. A later-seq Class A frame then overtakes an
// earlier message frame, the consumer records a false sequence_gap and drops it (no apply, no ACK),
// and the daemon's ACK-gated projection window deadlocks. Daemon order must be preserved.
import { createClient, type Client } from "@libsql/client";
import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { removeTempPath } from "../../test/removeTempPath";
import { migrateGatewayStore } from "../store/migrations";
import { HotCacheStore } from "../recording/hotCacheSqlite";
import type { ProjectionFrame } from "./consumer";
import { GatewayProjectionService } from "./service";

function frame(seq: number, kind: string, payload: Record<string, unknown>): ProjectionFrame {
  return {
    t: "projection",
    event: { eventId: `${kind}:${seq}`, daemonEpoch: "boot-1", seq, occurredAt: seq * 10, kind, version: 1, payload },
  } as ProjectionFrame;
}
const message = (seq: number) => frame(seq, "message.accepted", { messageId: `m_${seq}`, scope: "dm", body: `body ${seq}` });
const identity = (seq: number) => frame(seq, "identity.upserted", { agentId: "a_one", name: `one-${seq}` });

describe("projection order across the hot-cache and Class A paths", () => {
  const clients: Client[] = [];
  const paths: string[] = [];
  const services: GatewayProjectionService[] = [];
  afterEach(async () => {
    for (const service of services.splice(0)) await service.close();
    for (const client of clients.splice(0)) client.close();
    for (const path of paths.splice(0)) await removeTempPath(path);
  });

  async function start() {
    const dbPath = join(tmpdir(), `nexus-gateway-order-${randomUUID()}.db`);
    const db = createClient({ url: `file:${dbPath}` });
    clients.push(db); paths.push(dbPath);
    await migrateGatewayStore(db);
    let receive!: (frame: ProjectionFrame) => void;
    const acks: number[] = [];
    const service = new GatewayProjectionService(db, {
      ready: Promise.resolve(), close() {},
      subscribeProjections(handlers) { receive = handlers.onFrame; return () => {}; },
      ackProjection({ throughSeq }) { acks.push(throughSeq); },
    }, undefined, { hotCache: new HotCacheStore({ inMemory: true }) });
    services.push(service);
    await service.start();
    return { db, acks, receive: (f: ProjectionFrame) => receive(f) };
  }

  it("applies a message frame and the Class A frame right behind it in daemon order", async () => {
    const { db, acks, receive } = await start();
    receive(message(1));
    receive(identity(2));
    await new Promise((resolve) => setTimeout(resolve, 1000));
    expect((await db.execute("SELECT after_seq, through_seq, reason FROM projection_gaps")).rows.map(r => ({ ...r }))).toEqual([]);
    expect((await db.execute("SELECT through_seq FROM projection_cursors")).rows[0]?.through_seq).toBe(2);
    expect(acks).toEqual([1, 2]);
  });

  it("keeps a burst of interleaved message and Class A frames gap-free", { timeout: 10000 }, async () => {
    const { db, acks, receive } = await start();
    for (let seq = 1; seq <= 40; seq++) receive(seq % 3 === 0 ? identity(seq) : message(seq));
    await new Promise((resolve) => setTimeout(resolve, 2500));
    expect((await db.execute("SELECT count(*) AS n FROM projection_gaps")).rows[0]?.n).toBe(0);
    expect((await db.execute("SELECT through_seq FROM projection_cursors")).rows[0]?.through_seq).toBe(40);
    expect(acks).toEqual(Array.from({ length: 40 }, (_, i) => i + 1));
  });
});
