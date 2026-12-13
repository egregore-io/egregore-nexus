// T-1234 (ACL): a session-queue mutation or read reaches the daemon as the principal that asked.
// An agent's credential must never arrive at the daemon relabelled as the local operator.
import { createClient, type Client } from "@libsql/client";
import { afterEach, describe, expect, it, vi } from "vitest";
import { Kind, Tier } from "@shared/types";
import type { DaemonIpcCaller } from "@server/daemon/ipc";
import { initSchema } from "@server/conversation/store";
import { issueBearerToken } from "@server/identity/bearer";
import { handleConversationQueueGet, handleConversationQueuePost } from "@server/command/sessionQueue";

const dbs: Client[] = [];
afterEach(() => { for (const db of dbs.splice(0)) db.close(); });

async function agentFixture() {
  const db = createClient({ url: ":memory:" });
  dbs.push(db);
  await initSchema(db);
  const scopes = ["agent:read", "message:send", "agent:configure"] as never[];
  const { accessToken } = await issueBearerToken({ actor: {
    name: "a_agent", project: "default", agentId: "a_agent", kind: Kind.Agent, tier: Tier.Agent,
    scopes, credentialFacet: "machine",
  }, scopes }, { db, now: Date.now });
  const seen: DaemonIpcCaller[] = [];
  const daemonQuery = vi.fn(async (_method: string, _params: unknown, caller: DaemonIpcCaller) => {
    seen.push(caller);
    return { status: 200, body: { sessionId: "s_osprey", clientMutationId: "mut_x" }, items: [], revision: 0 };
  });
  return { db, accessToken, daemonQuery, seen };
}

function expectNeverTheOperator(seen: DaemonIpcCaller[]) {
  for (const caller of seen) {
    expect(caller.sessionId).not.toBe("local-operator");
    expect(caller.kind).toBe("agent");
  }
}

describe("the session queue forwards the real requester", () => {
  it("an agent's queue mutation is not relabelled as the local operator", async () => {
    const f = await agentFixture();
    await handleConversationQueuePost(new Request("http://127.0.0.1/api/conversation/prompt", {
      method: "PATCH",
      headers: { "content-type": "application/json", authorization: `Bearer ${f.accessToken}` },
      body: JSON.stringify({
        agentId: "a_osprey", expectedSessionId: "s_osprey", action: "cancel",
        commandId: "cmd_x", expectedRevision: 1, clientMutationId: "mut_x",
      }),
    }), {
      env: { NEXUS_WEB_AUTH_MODE: "local-operator" },
      getIdentityDb: async () => f.db,
      daemonQuery: f.daemonQuery as never,
    }).catch(() => undefined);
    expectNeverTheOperator(f.seen);
  });

  it("an agent's queue read is not relabelled as the local operator", async () => {
    const f = await agentFixture();
    await handleConversationQueueGet(new Request("http://127.0.0.1/api/conversation/prompt?agentId=a_osprey", {
      headers: { authorization: `Bearer ${f.accessToken}` },
    }), {
      env: { NEXUS_WEB_AUTH_MODE: "local-operator" },
      getIdentityDb: async () => f.db,
      daemonQuery: f.daemonQuery as never,
    }).catch(() => undefined);
    expectNeverTheOperator(f.seen);
  });
});
