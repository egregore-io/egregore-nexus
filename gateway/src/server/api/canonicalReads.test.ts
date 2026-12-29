import { createClient } from "@libsql/client";
import { describe, expect, it, vi } from "vitest";

import { Kind, Locality, RuntimeSubagentKind, Tier } from "@shared/types";
import { handle } from "./router";
import { migrateGatewayStore } from "../store/migrations";
import { applyGatewayDurableTestSchema, seedTestIdentity, seedTestMessage, seedTestRuntime, seedTestThread, seedTestThreadMember } from "../store/tests/durableTestSchema";

describe("public canonical Gateway reads", () => {
  it("serves migrated REST resources without constructing the daemon read view", async () => {
    const db = createClient({ url: ":memory:" });
    await migrateGatewayStore(db);
    await applyGatewayDurableTestSchema(db);
    await seedTestIdentity(db, { agentId: "a_alpha", name: "alpha", role: "agent", tier: "agent" });
    await seedTestIdentity(db, { agentId: "a_operator", name: "operator", role: "human", tier: "admin", metadataJson: '{"project":"default","kind":"human"}' });
    await seedTestRuntime(db, { runtimeId: "r_alpha", agentId: "a_alpha", sessionId: "s_alpha", harness: "codex", mode: "headless", backend: "acp", cwd: "/work", status: "online", updatedAt: 2 });
    await seedTestThread(db, { threadId: "t_design", name: "design", createdAt: 1, updatedAt: 1 });
    await seedTestThreadMember(db, { threadId: "t_design", agentId: "a_alpha", sessionName: "alpha", joinedAt: 1 });
    await seedTestMessage(db, { messageId: "m_thread", kind: "thread", fromName: "alpha", fromAgentId: "a_alpha", toName: "design", threadId: "t_design", body: "thread row", createdAt: 10 });
    await seedTestMessage(db, { messageId: "m_dm", kind: "dm", fromName: "alpha", fromAgentId: "a_alpha", toName: "operator", toAgentId: "a_operator", body: "dm row", createdAt: 11 });
    await db.batch([
      "INSERT INTO core_shared_topics_v1 (topic, project, owner, created_at, updated_at) VALUES ('builds','default',NULL,1,1)",
      "INSERT INTO core_shared_topic_subscriptions_v1 (topic, agent_id, group_name, cursor, created_at, updated_at) VALUES ('builds','a_alpha',NULL,'0',1,1)",
      "INSERT INTO gateway_notifications VALUES ('n_1','m_dm','build','{\"topic\":\"builds\"}',NULL,'done',12)",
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
    await applyGatewayDurableTestSchema(db);
    await seedTestIdentity(db, { agentId: "a_agent_one", name: "Agent One", role: "agent", tier: "agent" });
    await seedTestIdentity(db, { agentId: "a_agent_two", name: "Agent Two", role: "agent", tier: "agent" });
    await seedTestMessage(db, {
      messageId: "m_agent_only", kind: "dm", fromName: "Agent Two", fromAgentId: "a_agent_two",
      toName: "Agent One", toAgentId: "a_agent_one", body: "private agent traffic", createdAt: 10,
    });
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

    await seedTestMessage(db, {
      messageId: "m_human_pair", kind: "dm", fromName: "Agent One", fromAgentId: "a_agent_one",
      toName: "Human Example", toAgentId: null, body: "reply to the signed-in human", createdAt: 11,
    });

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
    await applyGatewayDurableTestSchema(db);
    await seedTestMessage(db, {
      messageId: "m_late", kind: "thread", fromName: "alpha", fromAgentId: "a_alpha",
      toName: "late-thread", threadId: "t_late", body: "arrived after Gateway boot", createdAt: 10,
    });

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
    await applyGatewayDurableTestSchema(db);
    await seedTestIdentity(db, { agentId: "a_cross", name: "cross", role: "agent", tier: "agent", metadataJson: '{"project":"ops"}' });
    await seedTestRuntime(db, { runtimeId: "r_cross", agentId: "a_cross", sessionId: "s_cross", harness: "codex", mode: "headless", backend: "acp", cwd: "/work", status: "online", updatedAt: 2 });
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
    await applyGatewayDurableTestSchema(db);
    await seedTestMessage(db, {
      messageId: "m_public", kind: "thread", fromName: "alpha", fromAgentId: "a_alpha",
      toName: "design", threadId: "t_design", body: "shared architecture note",
      provenanceJson: '{"project":"default","from":"alpha","kind":"agent","thread":"design"}', createdAt: 10,
    });
    await seedTestMessage(db, {
      messageId: "m_private", kind: "dm", fromName: "alpha", fromAgentId: "a_alpha",
      toName: "operator", toAgentId: "a_operator", body: "private architecture note",
      provenanceJson: '{"project":"default","from":"alpha","kind":"agent"}', createdAt: 11,
    });
    await seedTestMessage(db, {
      messageId: "m_hidden", kind: "dm", fromName: "alpha", fromAgentId: "a_alpha",
      toName: "blake", toAgentId: "a_blake", body: "hidden architecture note",
      provenanceJson: '{"project":"default","from":"alpha","kind":"agent"}', createdAt: 12,
    });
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
    await applyGatewayDurableTestSchema(db);
    await seedTestMessage(db, {
      messageId: "m_cli", kind: "dm", fromName: "alpha", fromAgentId: "a_alpha",
      toName: "cli-agent", toAgentId: "a_cli", body: "CLI-visible message",
      provenanceJson: '{"project":"default","from":"alpha","kind":"agent"}', createdAt: 11,
    });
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

  it("separates live helpers from command counts on canonical endpoints and fails open on error", async () => {
    const db = createClient({ url: ":memory:" });
    await migrateGatewayStore(db);
    await applyGatewayDurableTestSchema(db);
    await seedTestIdentity(db, { agentId: "a_alpha", name: "alpha", role: "agent", tier: "agent" });
    await seedTestRuntime(db, { runtimeId: "r_live", agentId: "a_alpha", sessionId: "s_live", harness: "codex", mode: "pty", backend: "native", status: "online", updatedAt: 2 });
    await seedTestRuntime(db, { runtimeId: "r_stopped", agentId: "a_alpha", sessionId: "s_stopped", harness: "claude", mode: "pty", backend: "native", status: "stopped", updatedAt: 1 });
    const command = {
      id: "codex-exec-42-99",
      who: "codex exec",
      kind: RuntimeSubagentKind.CodexExec,
      task: "review diff",
      startedAt: 1795947816000,
      model: "gpt-5.4",
      live: true,
    };
    const subagent = {
      ...command,
      id: "codex-thread-42",
      who: "reviewer",
      kind: RuntimeSubagentKind.CodexThread,
    };
    const fetchRuntimeSubagents = vi.fn(async () => ({
      r_live: [subagent, command],
      r_stopped: [subagent, command],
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
        { runtimeId: "r_live", subagents: [subagent], backgroundTasks: 1 },
        { runtimeId: "r_stopped" },
      ],
    });
    const runtimesStopped = (runtimes.body as { runtimes: Array<Record<string, unknown>> }).runtimes[1];
    expect(runtimesStopped).not.toHaveProperty("subagents");
    expect(runtimesStopped).not.toHaveProperty("backgroundTasks");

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
        activeRuntime: { runtimeId: "r_live", subagents: [subagent], backgroundTasks: 1 },
      },
      runtimes: [
        { runtimeId: "r_live", subagents: [subagent], backgroundTasks: 1 },
        { runtimeId: "r_stopped" },
      ],
    });
    const agentStopped = (agent.body as { runtimes: Array<Record<string, unknown>> }).runtimes[1];
    expect(agentStopped).not.toHaveProperty("subagents");
    expect(agentStopped).not.toHaveProperty("backgroundTasks");

    const members = await handle({
      method: "GET",
      path: "/api/v1/members",
      query: { includeOffline: "true" },
      headers: {},
      caller,
    }, deps);
    expect(members.status).toBe(200);
    expect(members.body).toMatchObject([
      { name: "alpha", subagents: [subagent], backgroundTasks: 1 },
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
    const degradedRuntime = (degraded.body as { runtimes: Array<Record<string, unknown>> }).runtimes[0];
    expect(degradedRuntime).not.toHaveProperty("subagents");
    expect(degradedRuntime).not.toHaveProperty("backgroundTasks");

    db.close();
  });
});
