import { createClient, type Client } from "@libsql/client";
import { beforeEach, describe, expect, it } from "vitest";

import { migrateGatewayStore } from "../migrations";
import { applyGatewayDurableTestSchema } from "../tests/durableTestSchema";
import {
  applyProjectionEvent,
  getProjectionCursor,
  isRetiredProjectionEpoch,
  type GatewayProjectionRecord,
} from "./events";

function event(overrides: Partial<GatewayProjectionRecord> = {}): GatewayProjectionRecord {
  return {
    eventId: "evt-1",
    daemonEpoch: "epoch-1",
    seq: 1,
    kind: "message.accepted",
    occurredAt: 100,
    payload: { messageId: "m1" },
    ...overrides,
  };
}

describe("Gateway projection repository", () => {
  let activeDb: Client | undefined;
  let db: Client;
  beforeEach(async () => {
    if (!activeDb) {
      activeDb = createClient({ url: "file::memory:?cache=shared" });
      await migrateGatewayStore(activeDb);
      await applyGatewayDurableTestSchema(activeDb);
    } else {
      await activeDb.batch([
        "DELETE FROM gateway_projection_cursors",
        "DELETE FROM gateway_notifications",
      ]);
    }
    db = activeDb;
  });

  it("commits projected rows and durable cursor atomically in gateway_projection_cursors", async () => {
    await applyProjectionEvent(db, "daemon", event(), async (tx) => {
      await tx.execute({
        sql: `INSERT INTO gateway_notifications
              (notification_id, message_id, source, target_json, summary, body, created_at)
              VALUES (?, ?, ?, ?, ?, ?, ?)`,
        args: ["n_1", "m1", "daemon", "{}", "s", "hello", 100],
      });
    });

    expect(await getProjectionCursor(db, "daemon")).toEqual({
      daemonEpoch: "epoch-1",
      throughSeq: 1,
    });
    expect((await db.execute("SELECT notification_id FROM gateway_notifications")).rows).toMatchObject([
      { notification_id: "n_1" },
    ]);
  });

  it("rolls back projected rows and cursor together when projection fails", async () => {
    await expect(
      applyProjectionEvent(db, "daemon", event(), async (tx) => {
        await tx.execute({
          sql: `INSERT INTO gateway_notifications
                (notification_id, message_id, source, target_json, summary, body, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)`,
          args: ["n_rollback", "m1", "daemon", "{}", "s", "hello", 100],
        });
        throw new Error("projection failed");
      }),
    ).rejects.toThrow("projection failed");

    expect((await db.execute("SELECT notification_id FROM gateway_notifications")).rows).toHaveLength(0);
    expect(await getProjectionCursor(db, "daemon")).toBeUndefined();
  });

  it("treats duplicate same-epoch seq as a no-op and retires prior epochs on epoch transition", async () => {
    let calls = 0;
    const project = async () => {
      calls += 1;
    };

    expect(await applyProjectionEvent(db, "daemon", event({ seq: 1 }), project)).toBe("applied");
    expect(await applyProjectionEvent(db, "daemon", event({ seq: 1 }), project)).toBe("duplicate");
    expect(calls).toBe(1);

    expect(
      await applyProjectionEvent(db, "daemon", event({ daemonEpoch: "epoch-2", seq: 1 }), project),
    ).toBe("applied");
    expect(calls).toBe(2);
    expect(await isRetiredProjectionEpoch(db, "daemon", "epoch-1")).toBe(true);
    expect(await isRetiredProjectionEpoch(db, "daemon", "epoch-2")).toBe(false);

    // Events from retired prior epochs are ignored as duplicate without invoking projection.
    expect(
      await applyProjectionEvent(db, "daemon", event({ daemonEpoch: "epoch-1", seq: 2 }), project),
    ).toBe("duplicate");
    expect(calls).toBe(2);
    expect(await getProjectionCursor(db, "daemon")).toEqual({
      daemonEpoch: "epoch-2",
      throughSeq: 1,
    });
  });
});
