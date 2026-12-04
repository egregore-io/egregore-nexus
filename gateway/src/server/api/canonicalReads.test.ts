import { createClient } from "@libsql/client";
import { describe, expect, it, vi } from "vitest";

import { Kind, Locality, RuntimeSubagentKind, Tier } from "@shared/types";
import { handle } from "./router";
import { migrateGatewayStore } from "../store/migrations";

describe("public canonical Gateway reads", () => {
  it("serves migrated REST resources without constructing the daemon read view", async () => {
    const db = createClient({ url: ":memory:" });
    await migrateGatewayStore(db);
    await db.batch([
      "INSERT INTO identities VALUES ('a_alpha','alpha',NULL,'agent','agent','{}',1)",
      "INSERT INTO identities VALUES ('a_operator','operator',NULL,'human','admin','{\"project\":\"default\",\"kind\":\"human\"}',1)",
      "INSERT INTO runtime_descriptors (runtime_id,agent_id,session_id,harness,mode,backend,cwd,native_resume_key,status,updated_at) VALUES ('r_alpha','a_alpha','s_alpha','codex','headless','acp','/work',NULL,'online',2)",
      "INSERT INTO threads VALUES ('t_design','design',NULL,1,1)",
      "INSERT INTO thread_members VALUES ('t_design','a_alpha',1,NULL)",
      "INSERT INTO topics VALUES ('builds',1,1)",
      "INSERT INTO topic_subscriptions VALUES ('builds','a_alpha',NULL,'0',1,1)",
      `INSERT INTO bus_messages
        (message_id, kind, from_name, from_agent_id, to_name, to_agent_id,
         thread_id, topic, summary, body, provenance_json, created_at) VALUES
        ('m_thread','thread','alpha','a_alpha','design',NULL,'t_design',NULL,NULL,'thread row','{}',10),
        ('m_dm','dm','alpha','a_alpha','operator','a_operator',NULL,NULL,NULL,'dm row','{}',11)`,
      "INSERT INTO notifications VALUES ('n_1','m_dm','build','{\"topic\":\"builds\"}',NULL,'done',12)",
    ], "write");
    const legacyDb = vi.fn(() => { throw new Error("daemon read view must stay unopened"); });
    const deps = { db: legacyDb, canonicalDb: () => db };

    for (const pathName of [
      "/api/v1/health",
      "/api/v1/members?includeOffline=true",
      "/api/v1/runtimes?includeStopped=true",
      "/api/v1/runtimes?agent=alpha&includeStopped=true",
      "/api/v1/agents/alpha",
      "/api/v1/agents/alpha/runtimes?includeStopped=true",
      "/api/v1/agents/alpha/metadata",
      "/api/v1/sessions/s_alpha/metadata",
      "/api/v1/threads/design/metadata",
      "/api/v1/messages/m_thread/metadata",
      "/api/v1/projects",
      "/api/v1/whoami",
      "/api/v1/routing-rules",
      "/api/v1/threads",
      "/api/v1/threads/design/header",
      "/api/v1/threads/design/members",
      "/api/v1/threads/design/history",
      "/api/v1/dms/alpha/history",
      "/api/v1/history?thread=design",
      "/api/v1/search?q=thread",
      "/api/v1/messages/m_thread",
      "/api/v1/topics",
      "/api/v1/notifications",
    ]) {
      const url = new URL(pathName, "http://gateway.test");
      const query = Object.fromEntries(url.searchParams.entries());
      const response = await handle({
        method: "GET",
        path: url.pathname,
        query,
        headers: {},
        caller: { name: "operator", project: "default", sessionId: "s_operator" },
      }, deps);
      expect(response.status).toBe(200);
    }
    expect(legacyDb).not.toHaveBeenCalled();

    db.close();
  });

  it("scopes DM history to the authenticated human and exact agent", async () => {
    const db = createClient({ url: ":memory:" });
    await migrateGatewayStore(db);
    await db.batch([
      `INSERT INTO identities VALUES
        ('a_agent_one','Agent One',NULL,'agent','agent','{}',1),
        ('a_agent_two','Agent Two',NULL,'agent','agent','{}',1)`,
      `INSERT INTO bus_messages
        (message_id, kind, from_name, from_agent_id, to_name, to_agent_id,
         body, provenance_json, created_at) VALUES
        ('m_agent_only','dm','Agent Two','a_agent_two','Agent One','a_agent_one',
         'private agent traffic','{}',10)`,
    ], "write");
    const deps = { db: vi.fn(), canonicalDb: () => db };
    const caller = {
      name: "Human Example",
      project: "default",
      sessionId: "local-operator",
    };

    const empty = await handle({
      method: "GET",
      path: "/api/v1/dms/a_agent_one/history",
      query: {},
      headers: {},
      caller,
    }, deps);

    expect(empty.status).toBe(200);
    expect(empty.body).toEqual([]);

    await db.execute(`INSERT INTO bus_messages
      (message_id, kind, from_name, from_agent_id, to_name, to_agent_id,
       body, provenance_json, created_at) VALUES
      ('m_human_pair','dm','Agent One','a_agent_one','Human Example',NULL,
       'reply to the signed-in human','{}',11)`);

    const paired = await handle({
      method: "GET",
      path: "/api/v1/dms/a_agent_one/history",
      query: {},
      headers: {},
      caller,
    }, deps);

    expect(paired.status).toBe(200);
    expect(paired.body).toMatchObject([
      {
        messageId: "m_human_pair",
        from: "Agent One",
        body: "reply to the signed-in human",
      },
    ]);
    db.close();
  });

  it("serves a projected thread message even when the Gateway missed the earlier thread registry event", async () => {
    const db = createClient({ url: ":memory:" });
    await migrateGatewayStore(db);
    await db.execute(`INSERT INTO bus_messages
      (message_id, kind, from_name, from_agent_id, to_name, to_agent_id,
       thread_id, topic, summary, body, provenance_json, created_at) VALUES
      ('m_late','thread','alpha','a_alpha','late-thread',NULL,'t_late',NULL,NULL,
       'arrived after Gateway boot','{}',10)`);

    const response = await handle({
      method: "GET",
      path: "/api/v1/threads/late-thread/history",
      query: {},
      headers: {},
      caller: { name: "operator", project: "default", sessionId: "s_operator" },
    }, { db: vi.fn(), canonicalDb: () => db });

    expect(response.status).toBe(200);
    expect(response.body).toMatchObject([
      { messageId: "m_late", body: "arrived after Gateway boot" },
    ]);
    db.close();
  });

  it("resolves stable agent targets globally while keeping project as an explicit fleet filter", async () => {
    const db = createClient({ url: ":memory:" });
    await migrateGatewayStore(db);
    await db.batch([
      "INSERT INTO identities VALUES ('a_cross','cross',NULL,'agent','agent','{\"project\":\"ops\"}',1)",
      "INSERT INTO runtime_descriptors (runtime_id,agent_id,session_id,harness,mode,backend,cwd,native_resume_key,status,updated_at) VALUES ('r_cross','a_cross','s_cross','codex','headless','acp','/work',NULL,'online',2)",
    ], "write");
    const deps = { db: vi.fn(), canonicalDb: () => db };
    const caller = { name: "operator", project: "default", sessionId: "s_operator" };

    for (const pathName of [
      "/api/v1/agents/a_cross",
      "/api/v1/agents/a_cross/runtimes",
      "/api/v1/runtimes?agentId=a_cross",
    ]) {
      const url = new URL(pathName, "http://gateway.test");
      const response = await handle({
        method: "GET",
        path: url.pathname,
        query: Object.fromEntries(url.searchParams.entries()),
        headers: {},
        caller,
      }, deps);
      expect(response.status, pathName).toBe(200);
    }

    const globalFleet = await handle({
      method: "GET",
      path: "/api/v1/runtimes",
      query: {},
      headers: {},
      caller,
    }, deps);
    expect(globalFleet.body).toMatchObject({
      runtimes: [expect.objectContaining({ runtimeId: "r_cross", agentId: "a_cross" })],
    });

    const filteredFleet = await handle({
      method: "GET",
      path: "/api/v1/runtimes",
      query: { project: "default" },
      headers: {},
      caller,
    }, deps);
    expect(filteredFleet.body).toEqual({ runtimes: [] });
    db.close();
  });

  it("keeps canonical search and message reads caller-scoped without the daemon read view", async () => {
    const db = createClient({ url: ":memory:" });
    await migrateGatewayStore(db);
    await db.batch([
      `INSERT INTO bus_messages
        (message_id, kind, from_name, from_agent_id, to_name, to_agent_id,
         thread_id, topic, summary, body, provenance_json, created_at) VALUES
        ('m_public','thread','alpha','a_alpha','design',NULL,'t_design',NULL,NULL,
         'shared architecture note','{"project":"default","from":"alpha","kind":"agent","thread":"design"}',10),
        ('m_private','dm','alpha','a_alpha','operator','a_operator',NULL,NULL,NULL,
         'private architecture note','{"project":"default","from":"alpha","kind":"agent"}',11),
        ('m_hidden','dm','alpha','a_alpha','blake','a_blake',NULL,NULL,NULL,
         'hidden architecture note','{"project":"default","from":"alpha","kind":"agent"}',12)`,
    ], "write");
    const legacyDb = vi.fn(() => { throw new Error("daemon read view must stay unopened"); });
    const deps = { db: legacyDb, canonicalDb: () => db };
    const caller = { name: "operator", project: "default", sessionId: "s_operator" };

    const search = await handle({
      method: "GET",
      path: "/api/v1/search",
      query: { q: "architecture" },
      headers: {},
      caller,
    }, deps);
    expect(search.status).toBe(200);
    expect(search.body).toMatchObject([
      { messageId: "m_private" },
      { messageId: "m_public" },
    ]);

    const visible = await handle({
      method: "GET",
      path: "/api/v1/messages/m_private",
      query: {},
      headers: {},
      caller,
    }, deps);
    expect(visible.status).toBe(200);
    expect(visible.body).toMatchObject({
      id: "m_private",
      project: "default",
      from: "alpha",
      scope: "dm",
      body: "private architecture note",
    });

    const hidden = await handle({
      method: "GET",
      path: "/api/v1/messages/m_hidden",
      query: {},
      headers: {},
      caller,
    }, deps);
    expect(hidden.status).toBe(404);
    expect(legacyDb).not.toHaveBeenCalled();
    db.close();
  });

  it("accepts the local CLI me projection when no authenticated HTTP caller is attached", async () => {
    const db = createClient({ url: ":memory:" });
    await migrateGatewayStore(db);
    await db.execute(`INSERT INTO bus_messages
      (message_id, kind, from_name, from_agent_id, to_name, to_agent_id,
       thread_id, topic, summary, body, provenance_json, created_at) VALUES
      ('m_cli','dm','alpha','a_alpha','cli-agent','a_cli',NULL,NULL,NULL,
       'CLI-visible message','{"project":"default","from":"alpha","kind":"agent"}',11)`);
    const deps = { db: vi.fn(), canonicalDb: () => db };
    const localOperator = {
      name: "operator", project: "default", sessionId: "s_operator",
      kind: Kind.Human, locality: Locality.Local, tier: Tier.Admin,
    };

    const history = await handle({
      method: "GET",
      path: "/api/v1/history",
      query: { with: "alpha", me: "cli-agent" },
      headers: {},
      caller: localOperator,
    }, deps);
    expect(history.status).toBe(200);
    expect(history.body).toMatchObject([{ messageId: "m_cli" }]);

    const message = await handle({
      method: "GET",
      path: "/api/v1/messages/m_cli",
      query: { me: "cli-agent" },
      headers: {},
      caller: localOperator,
    }, deps);
    expect(message.status).toBe(200);
    expect(message.body).toMatchObject({ id: "m_cli" });

    // A non-operator may not use `me` to read as someone else; naming itself is fine.
    const otherAgent = {
      name: "eve", project: "default", sessionId: "s_eve", agentId: "a_eve",
      kind: Kind.Agent, locality: Locality.Local, tier: Tier.Agent,
    };
    for (const [path, query] of [
      ["/api/v1/history", { with: "alpha", me: "cli-agent" }],
      ["/api/v1/messages/m_cli", { me: "cli-agent" }],
      ["/api/v1/search", { q: "CLI", me: "cli-agent" }],
    ] as const) {
      const refused = await handle({ method: "GET", path, query, headers: {}, caller: otherAgent }, deps);
      expect({ path, status: refused.status }).toEqual({ path, status: 403 });
    }
    // An Admin-tier AGENT is not a human operator either.
    const adminAgent = { ...otherAgent, tier: Tier.Admin };
    const adminRefused = await handle({
      method: "GET", path: "/api/v1/history", query: { with: "alpha", me: "cli-agent" }, headers: {}, caller: adminAgent,
    }, deps);
    expect(adminRefused.status).toBe(403);
    const cliAgent = {
      name: "cli-agent", project: "default", sessionId: "s_cli", agentId: "a_cli",
      kind: Kind.Agent, locality: Locality.Local, tier: Tier.Agent,
    };
    const self = await handle({
      method: "GET", path: "/api/v1/history", query: { with: "alpha", me: "cli-agent" }, headers: {}, caller: cliAgent,
    }, deps);
    expect(self.status).toBe(200);
    expect(self.body).toMatchObject([{ messageId: "m_cli" }]);
    const implicit = await handle({
      method: "GET", path: "/api/v1/messages/m_cli", query: {}, headers: {}, caller: cliAgent,
    }, deps);
    expect(implicit.status).toBe(200);
    db.close();
  });

  it("attaches live daemon subagents to canonical runtime endpoints and fails open on error", async () => {
    const db = createClient({ url: ":memory:" });
    await migrateGatewayStore(db);
    await db.batch([
      "INSERT INTO identities VALUES ('a_alpha','alpha',NULL,'agent','agent','{}',1)",
      "INSERT INTO runtime_descriptors (runtime_id,agent_id,session_id,harness,mode,backend,cwd,native_resume_key,status,updated_at) VALUES ('r_live','a_alpha','s_live','codex','pty','native',NULL,NULL,'online',2)",
      "INSERT INTO runtime_descriptors (runtime_id,agent_id,session_id,harness,mode,backend,cwd,native_resume_key,status,updated_at) VALUES ('r_stopped','a_alpha','s_stopped','claude','pty','native',NULL,NULL,'stopped',1)",
    ], "write");
    const subagent = {
      id: "codex-exec-42-99",
      who: "codex exec",
      kind: RuntimeSubagentKind.CodexExec,
      task: "review diff",
      startedAt: 1795947816000,
      model: "gpt-5.4",
      live: true,
    };
    const fetchRuntimeSubagents = vi.fn(async () => ({
      r_live: [subagent],
      r_stopped: [subagent],
    }));
    const caller = { name: "operator", project: "default", sessionId: "s_operator" };
    const deps = { db: vi.fn(), canonicalDb: () => db, fetchRuntimeSubagents };

    const runtimes = await handle({
      method: "GET",
      path: "/api/v1/runtimes",
      query: { includeStopped: "true" },
      headers: {},
      caller,
    }, deps);
    expect(runtimes.status).toBe(200);
    expect(runtimes.body).toMatchObject({
      runtimes: [
        { runtimeId: "r_live", subagents: [subagent] },
        { runtimeId: "r_stopped" },
      ],
    });
    expect(((runtimes.body as { runtimes: Array<Record<string, unknown>> }).runtimes[1])).not.toHaveProperty("subagents");

    const agent = await handle({
      method: "GET",
      path: "/api/v1/agents/alpha",
      query: {},
      headers: {},
      caller,
    }, deps);
    expect(agent.status).toBe(200);
    expect(agent.body).toMatchObject({
      agent: {
        activeRuntime: { runtimeId: "r_live", subagents: [subagent] },
      },
      runtimes: [
        { runtimeId: "r_live", subagents: [subagent] },
        { runtimeId: "r_stopped" },
      ],
    });
    expect(((agent.body as { runtimes: Array<Record<string, unknown>> }).runtimes[1])).not.toHaveProperty("subagents");

    const members = await handle({
      method: "GET",
      path: "/api/v1/members",
      query: { includeOffline: "true" },
      headers: {},
      caller,
    }, deps);
    expect(members.status).toBe(200);
    expect(members.body).toMatchObject([
      { name: "alpha", subagents: [subagent] },
    ]);

    const failingDeps = {
      db: vi.fn(),
      canonicalDb: () => db,
      fetchRuntimeSubagents: async () => {
        throw new Error("daemon down");
      },
    };
    const degraded = await handle({
      method: "GET",
      path: "/api/v1/agents/alpha/runtimes",
      query: {},
      headers: {},
      caller,
    }, failingDeps);
    expect(degraded.status).toBe(200);
    expect(degraded.body).toMatchObject({
      agentId: "a_alpha",
      runtimes: [{ runtimeId: "r_live" }],
    });
    expect(((degraded.body as { runtimes: Array<Record<string, unknown>> }).runtimes[0])).not.toHaveProperty("subagents");

    db.close();
  });
});
