import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { createClient, type Client } from "@libsql/client";
import { migrateGatewayStore } from "@server/store/migrations";
import {
  applyGatewayDurableTestSchema,
  seedTestIdentity,
} from "@server/store/tests/durableTestSchema";
import { bindLocalMessagesPageReader } from "@server/read/canonical";
import { queryNotificationFeed } from "@server/read/notificationsFeed";

describe("notification feed missing-message lookup concurrency", () => {
  let db: Client;

  beforeEach(async () => {
    db = createClient({ url: ":memory:" });
    await migrateGatewayStore(db);
    await applyGatewayDurableTestSchema(db);
    await seedTestIdentity(db, {
      agentId: "a_peer",
      name: "peer",
      owner: "owner",
      role: "worker",
      tier: "agent",
      updatedAt: 1000,
    });
  });

  afterEach(() => {
    db.close();
  });

  it("bounds concurrent local.messages.page IPC calls while resolving all failed DMs", async () => {
    const total = 25;
    for (let i = 0; i < total; i += 1) {
      await db.execute({
        sql: `INSERT INTO core_shared_delivery_v1
                (message_id, recipient_agent_id, recipient_runtime_id, state, attempt, created_at, updated_at)
              VALUES (?, 'a_peer', 's_peer', 'error', 1, ?, ?)`,
        args: [`m_fail_${i}`, 10_000 + i, 10_100 + i],
      });
    }

    let inFlight = 0;
    let maxInFlight = 0;
    let calls = 0;
    bindLocalMessagesPageReader(db, async (params) => {
      calls += 1;
      inFlight += 1;
      maxInFlight = Math.max(maxInFlight, inFlight);
      await new Promise((resolve) => setTimeout(resolve, 10));
      inFlight -= 1;
      const mid = params.messageId ?? "";
      return [
        {
          messageId: mid,
          kind: "dm",
          fromName: "owner",
          fromAgentId: "a_owner",
          toName: "peer",
          toAgentId: "a_peer",
          threadId: null,
          topic: null,
          summary: null,
          body: `body for ${mid}`,
          provenanceJson: "{}",
          metadataJson: "{}",
          mentionJson: "[]",
          project: null,
          createdAt: 10_000,
        },
      ];
    });

    const feed = await queryNotificationFeed(db, { limit: 50 });
    expect(calls).toBe(total);
    expect(maxInFlight).toBeLessThanOrEqual(8);
    expect(maxInFlight).toBeGreaterThan(1);
    expect(feed.items).toHaveLength(total);
    expect(feed.items.every((item) => item.body.startsWith("body for m_fail_"))).toBe(true);
  });
});
