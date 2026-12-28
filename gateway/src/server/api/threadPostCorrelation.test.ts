// @vitest-environment node
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createClient } from "@libsql/client";
import { describe, expect, it } from "vitest";
import { Kind, Locality, Tier } from "@shared/types";
import { applyCanonicalProjection } from "@server/projection/apply";
import { migrateGatewayStore } from "@server/store/migrations";
import { applyGatewayDurableTestSchema, mirrorTestProjectionEvent, seedTestThread } from "@server/store/tests/durableTestSchema";
import type { GatewayCallerIdentity } from "./http";
import { handle, type ApiDeps } from "./router";

const operator: GatewayCallerIdentity = {
  id: "local-operator",
  name: "Operator",
  project: "default",
  kind: Kind.Human,
  locality: Locality.Local,
  tier: Tier.Admin,
  sessionId: "local-operator",
  runtimeId: "local-operator",
  scopes: ["message:read", "message:send"],
};

describe("thread post correlation", () => {
  it("returns the author's client ID in existing history even before the POST ACK", async () => {
    const dir = await mkdtemp(join(tmpdir(), "nexus-t606-"));
    const db = createClient({ url: `file:${join(dir, "gateway.db")}` });
    let releaseAck!: () => void;
    const ackGate = new Promise<void>((resolve) => { releaseAck = resolve; });
    let posting: ReturnType<typeof handle> | undefined;
    try {
      await migrateGatewayStore(db);
      await applyGatewayDurableTestSchema(db);
      await seedTestThread(db, { threadId: "t_ops", name: "ops", createdAt: 1, updatedAt: 1 });
      const ownerEv = {
        version: 1, daemonEpoch: "t606", seq: 1, eventId: "owner", occurredAt: 1,
        kind: "identity.upserted" as const,
        payload: { agentId: "h_owner", name: operator.name, kind: "local.human", project: "default", role: "owner", tier: "admin" },
      };
      await mirrorTestProjectionEvent(db, ownerEv);
      await applyCanonicalProjection(db, ownerEv);

      let publish!: () => void;
      const projected = new Promise<void>((resolve) => { publish = resolve; });
      let sent = 0;
      const deps: ApiDeps = {
        db: () => { throw new Error("unexpected non-canonical read"); },
        canonicalDb: () => db,
        messagePost: {
          async send(request, caller, options) {
            sent += 1;
            expect(caller).toBe(operator);
            expect(options?.idempotencyKey).toBe("separate-retry-key");
            const msgEv = {
              version: 1, daemonEpoch: "t606", seq: 2, eventId: "message", occurredAt: 2,
              kind: "message.accepted" as const,
              payload: {
                messageId: "m_server_assigned", scope: "thread", threadId: "t_ops", toName: "ops",
                fromName: operator.name, fromAgentId: "h_owner", provenance: { kind: "human" },
                body: request.body, metadata: request.metadata,
              },
            };
            await mirrorTestProjectionEvent(db, msgEv);
            await applyCanonicalProjection(db, msgEv);
            publish();
            await ackGate;
            return { messageId: "m_server_assigned" };
          },
        },
      };

      const post = {
        method: "POST", path: "/api/v1/messages", query: {}, headers: {}, caller: operator,
        body: {
          to: { verb: "post", thread: "ops" }, body: "no flicker", clientMessageId: "client-t606-1",
          idempotencyKey: "separate-retry-key", messageId: "m_client_must_not_choose",
        },
      };
      posting = handle(post, deps);
      expect(await Promise.race([projected.then(() => "projected"), posting.then(() => "responded")])).toBe("projected");

      const history = { method: "GET", path: "/api/v1/threads/ops/history", query: {}, headers: {}, caller: operator };
      const ownRead = await handle(history, deps);
      expect(ownRead).toMatchObject({ status: 200, body: [{
        messageId: "m_server_assigned", clientMessageId: "client-t606-1", fromSelf: true, body: "no flicker",
      }] });
      expect(JSON.stringify(ownRead.body)).not.toContain("separate-retry-key");

      const sameNameAgent: GatewayCallerIdentity = {
        ...operator, id: "a_different", kind: Kind.Agent, agentId: "a_different",
      };
      const otherRead = await handle({ ...history, caller: sameNameAgent }, deps);
      expect(otherRead).toMatchObject({ status: 200, body: [{ messageId: "m_server_assigned", fromSelf: false }] });
      expect(otherRead.body).not.toMatchObject([{ clientMessageId: expect.anything() }]);

      releaseAck();
      await expect(posting).resolves.toMatchObject({ status: 201, body: { messageId: "m_server_assigned" } });
      expect(await handle({ ...post, body: { ...post.body, clientMessageId: "ambiguous with spaces" } }, deps))
        .toMatchObject({ status: 400 });
      expect(sent).toBe(1);
    } finally {
      releaseAck();
      await posting?.catch(() => undefined);
      db.close();
      await rm(dir, { recursive: true, force: true });
    }
  });
});
