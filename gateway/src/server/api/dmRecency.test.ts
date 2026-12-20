// @vitest-environment node
import { createClient } from "@libsql/client";
import { describe, expect, it } from "vitest";
import { Kind, Locality, Tier } from "@shared/types";
import { migrateGatewayStore } from "@server/store/migrations";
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
    await db.execute(`INSERT INTO bus_messages
      (message_id, kind, from_name, to_name, from_agent_id, to_agent_id, body, provenance_json, created_at) VALUES
      ('a','dm','Bravo','Operator',null,null,'secret','{}',4),
      ('b','dm','Old','Bravo','h_me',null,'secret','{}',4),
      ('c','dm','Bravo','Operator',null,'h_other','secret','{}',8),
      ('d','dm','Alpha','Operator',null,'h_me','secret','{}',3),
      ('e','thread','Operator','all',null,null,'secret','{}',9),
      ('f','dm','Other','Alpha',null,null,'secret','{}',9)`);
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
