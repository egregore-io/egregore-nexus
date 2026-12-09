// T-795 r2 (neon r1 holds): the lifecycle route through the REAL caller resolution and the
// canonical read store, not a mocked caller. Invalid explicit credentials on loopback must not
// fall back to the local operator, and a projected remote agent is never a local lifecycle target.
import { afterEach, describe, expect, it, vi } from "vitest";
import { createClient, type Client } from "@libsql/client";
import { migrateGatewayStore } from "@server/store/migrations";
import { makeDispatch } from "./$";
import type { CommandIntentSender } from "@server/api/http";

const databases: Client[] = [];
afterEach(() => { for (const db of databases.splice(0)) db.close(); });

async function fixture() {
  const db = createClient({ url: ":memory:" }); databases.push(db); await migrateGatewayStore(db);
  await db.batch([
    `INSERT INTO identities (agent_id,name,owner,role,tier,metadata_json,updated_at) VALUES ('a_local','local',NULL,'default','agent','{}',1)`,
    `INSERT INTO runtime_descriptors (runtime_id,agent_id,session_id,harness,mode,status,updated_at) VALUES ('s_local','a_local','s_local','claude','headless','online',1)`,
    `INSERT INTO peer_links (node_name, link_id, direction, mode, approval_state, generation, token_hash, status, roster_synced, roster_revision, created_at, updated_at)
       VALUES ('box', 'lnk_box', 'outbound', 'talk', 'approved', 1, 'h', 'connected', 1, 1, 1, 1)`,
    `INSERT INTO peer_remote_agents (node_name, agent_id, remote_name, session_id, runtime_id, harness, mode, presence, active, started_at, updated_at)
       VALUES ('box', 'a_remote', 'remote', 's_remote', 's_remote', 'claude', 'headless', 'online', 1, 1, 1)`,
  ], "write");
  const enqueue = vi.fn(async () => ({ commandId: "cmd_lc", status: "pending", createdAt: 1, revision: 1, seq: 0 }));
  const dispatch = makeDispatch({
    authMode: "local", db: async () => db, canonicalDb: () => db,
    commands: { submit: vi.fn(), enqueue } as unknown as CommandIntentSender,
  });
  return { db, enqueue, dispatch };
}

const post = (agentId: string, sessionId: string, headers: Record<string, string> = {}) =>
  new Request(`http://localhost/api/v1/agents/${agentId}/lifecycle`, {
    method: "POST",
    headers: { "content-type": "application/json", ...headers },
    body: JSON.stringify({ sessionId, action: "stop" }),
  });

describe("T-795 lifecycle route boundary", () => {
  it("refuses invalid explicit credentials on loopback instead of the local operator fallback", async () => {
    const f = await fixture();
    for (const headers of [
      { cookie: "nexus_human=invalid" },
      { authorization: "not-a-bearer" },
      { authorization: "" },
      { authorization: "Bearer invalid" },
    ] as Record<string, string>[]) {
      expect((await f.dispatch(post("a_local", "s_local", headers))).status, JSON.stringify(headers)).toBe(401);
      const read = await f.dispatch(new Request(
        "http://localhost/api/v1/agents/a_local/lifecycle/cmd_lc?sessionId=s_local", { headers }));
      expect(read.status, JSON.stringify(headers)).toBe(401);
    }
    expect(f.enqueue).not.toHaveBeenCalled();
  });

  it("still accepts the plain local operator with no credentials", async () => {
    const f = await fixture();
    expect((await f.dispatch(post("a_local", "s_local"))).status).toBe(202);
    expect(f.enqueue).toHaveBeenCalledTimes(1);
  });

  it("never enqueues a local lifecycle command for a projected remote agent", async () => {
    const f = await fixture();
    for (const agentId of ["a_remote", "remote@box"]) {
      const res = await f.dispatch(post(agentId, "s_remote"));
      expect(res.status, agentId).toBe(404);
    }
    expect(f.enqueue).not.toHaveBeenCalled();
  });
});
