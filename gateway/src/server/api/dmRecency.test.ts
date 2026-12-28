// @vitest-environment node
import { createClient } from "@libsql/client";
import { describe, expect, it } from "vitest";
import { Kind, Locality, Tier } from "@shared/types";
import { migrateGatewayStore } from "@server/store/migrations";
import { applyGatewayDurableTestSchema, seedTestMessage } from "@server/store/tests/durableTestSchema";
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
describe("DM recency", () => {
  it("selects both directions, breaks ties, excludes unrelated and same-name DMs", async () => {
    const db = createClient({url: ":memory:"});
    await migrateGatewayStore(db);
    await applyGatewayDurableTestSchema(db);
    for (const row of [
      { messageId: "a", kind: "dm", fromName: "Bravo", toName: "Operator", fromAgentId: null, toAgentId: null, body: "secret", createdAt: 4 },
      { messageId: "b", kind: "dm", fromName: "Old", toName: "Bravo", fromAgentId: "h_me", toAgentId: null, body: "secret", createdAt: 4 },
      { messageId: "c", kind: "dm", fromName: "Bravo", toName: "Operator", fromAgentId: null, toAgentId: "h_other", body: "secret", createdAt: 8 },
      { messageId: "d", kind: "dm", fromName: "Alpha", toName: "Operator", fromAgentId: null, toAgentId: "h_me", body: "secret", createdAt: 3 },
      { messageId: "e", kind: "thread", fromName: "Operator", toName: "all", fromAgentId: null, toAgentId: null, threadId: "t_all", body: "secret", createdAt: 9 },
      { messageId: "f", kind: "dm", fromName: "Other", toName: "Alpha", fromAgentId: null, toAgentId: null, body: "secret", createdAt: 9 },
    ]) {
      await seedTestMessage(db, row);
    }
    const deps = {canonicalDb: async () => db} as ApiDeps;
    const req = {method:"GET", path:"/api/v1/dms/recency", query:{}, headers:{}, caller:{...operator, agentId:"h_me"}};
    const res = await handle(req, deps);
    expect(res.status).toBe(200);
    expect(res.body).toEqual({peers:[
      {name:"Bravo",agentId:null,when:4,messageId:"b",fromMe:true},
      {name:"Alpha",agentId:null,when:3,messageId:"d",fromMe:false},
    ]});
    expect((await handle({...req, query:{me:"Other"}}, deps)).status).toBe(403);
    db.close();
  });
});
