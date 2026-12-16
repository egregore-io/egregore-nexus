import { createClient } from "@libsql/client";
import { describe, expect, it } from "vitest";

import { RuntimeSubagentKind } from "@shared/types";
import { migrateGatewayStore } from "../store/migrations";
import {
  canonicalDmHistory,
  canonicalHistory,
  canonicalMessageById,
  canonicalAgentShow,
  canonicalAgentRuntimesFor,
  canonicalAgentAccessGrantsByAgentId,
  canonicalAgentSessionTarget,
  canonicalMemberByTarget,
  canonicalMembers,
  canonicalMetadata,
  canonicalNotifications,
  canonicalRuntimes,
  canonicalThreadHistory,
  canonicalThreadMembers,
  canonicalThreads,
  canonicalTopics,
} from "./canonical";

describe("canonical Gateway REST reads", () => {
  it("preserves projected locality/access and refuses unknown entity kinds", async () => {
    const db = createClient({ url: ":memory:" });
    await migrateGatewayStore(db);
    await db.execute({
      sql: `INSERT INTO bus_messages
        (message_id, kind, from_name, to_name, body, provenance_json, created_at)
        VALUES (?, 'dm', 'outside', 'operator', 'hello', ?, 1)`,
      args: [
        "m_external",
        JSON.stringify({
          from: "outside",
          kind: "human",
          locality: "external",
          access: "guest",
        }),
      ],
    });

    await expect(canonicalMessageById(db, "m_external", "operator"))
      .resolves.toMatchObject({
        provenance: { kind: "human", locality: "external", access: "guest" },
      });
    await db.execute({
      sql: "UPDATE bus_messages SET provenance_json = ? WHERE message_id = ?",
      args: [JSON.stringify({ kind: "remote.human" }), "m_external"],
    });
    await expect(canonicalMessageById(db, "m_external", "operator"))
      .rejects.toThrow(/unknown entity kind/);
    db.close();
  });

  it("serves threads, DMs, topics, notifications and opaque cursor pages", async () => {
    const db = createClient({ url: ":memory:" });
    await migrateGatewayStore(db);
    await db.batch([
      "INSERT INTO identities VALUES ('a_ada','ada',NULL,'agent','agent','{}',1)",
      "INSERT INTO identities VALUES ('a_blake','blake',NULL,'agent','agent','{}',1)",
      "INSERT INTO threads VALUES ('t_design','design',NULL,1,1)",
      "INSERT INTO thread_members VALUES ('t_design','a_ada',1,NULL)",
      "INSERT INTO topics VALUES ('builds',1,1)",
      "INSERT INTO topic_subscriptions VALUES ('builds','a_ada',NULL,'0',1,1)",
      `INSERT INTO bus_messages
        (message_id, kind, from_name, from_agent_id, to_name, to_agent_id,
         thread_id, topic, summary, body, provenance_json, created_at) VALUES
        ('m_t1','thread','ada','a_ada','design',NULL,'t_design',NULL,NULL,'first','{}',10),
        ('m_t2','thread','browser-user','a_browser','design',NULL,'t_design',NULL,NULL,'second',
         '{"from":"browser-user","kind":"human","project":"default","thread":"design"}',11),
        ('m_d1','dm','ada','a_ada','blake','a_blake',NULL,NULL,NULL,'dm','{}',12)`,
      "INSERT INTO notifications VALUES ('n_1','m_d1','build','{\"agentId\":\"a_blake\"}',NULL,'done',13)",
    ], "write");

    expect(await canonicalThreads(db)).toMatchObject([
      { threadId: "t_design", name: "design", members: ["ada"], lastAt: 11 },
    ]);
    const page = await canonicalThreadHistory(db, "design", { limit: 1 });
    expect(page.rows).toMatchObject([{
      messageId: "m_t2",
      from: "browser-user",
      fromKind: "human",
      body: "second",
    }]);
    expect(page.after).toEqual(expect.any(String));
    expect((await canonicalThreadHistory(db, "design", {
      limit: 10,
      before: page.before,
    })).rows).toMatchObject([{ messageId: "m_t1" }]);
    expect((await canonicalDmHistory(db, "blake", "ada", { limit: 10 })).rows)
      .toMatchObject([{ messageId: "m_d1" }]);
    expect(await canonicalTopics(db)).toEqual([{ topic: "builds", subscribers: 1 }]);
    expect(await canonicalNotifications(db, { limit: 10 })).toMatchObject([
      { notifId: "n_1", source: "build", routedTo: ["a_blake"] },
    ]);
    db.close();
  });

  it("projects legacy-name thread memberships when no stable identity row is joined", async () => {
    const db = createClient({ url: ":memory:" });
    await migrateGatewayStore(db);
    await db.batch([
      "INSERT INTO threads VALUES ('t_lens','lens-check',NULL,1,1)",
      "INSERT INTO thread_members VALUES ('t_lens','legacy-name:Human Example',1,NULL)",
      "INSERT INTO thread_members VALUES ('t_lens','legacy-name:lens-codex',2,NULL)",
      "INSERT INTO identities VALUES ('a_claude','lens-claude',NULL,'agent','agent','{}',1)",
      "INSERT INTO thread_members VALUES ('t_lens','a_claude',3,NULL)",
    ], "write");

    const listed = await canonicalThreads(db);
    expect(listed).toHaveLength(1);
    expect(listed[0]?.threadId).toBe("t_lens");
    expect(listed[0]?.name).toBe("lens-check");
    expect([...listed[0]!.members].sort()).toEqual([
      "Human Example", "lens-claude", "lens-codex",
    ]);
    await expect(canonicalThreadMembers(db, "lens-check")).resolves.toEqual({
      threadId: "t_lens",
      name: "lens-check",
      members: ["Human Example", "lens-codex", "lens-claude"],
    });
    db.close();
  });

  it("resolves an agent-session name from Gateway-owned identity/runtime state", async () => {
    const db = createClient({ url: ":memory:" });
    await migrateGatewayStore(db);
    await db.batch([
      `INSERT INTO identities VALUES
        ('a_codex','codex','alex','lead','admin',
         '{"project":"default","ownerProject":"default"}',1)`,
      `INSERT INTO runtime_descriptors (runtime_id,agent_id,session_id,harness,mode,backend,cwd,native_resume_key,status,updated_at) VALUES
        ('r_old','a_codex','s_old','codex','headless',NULL,NULL,NULL,'stopped',2),
        ('r_live','a_codex','s_live','codex','headless',NULL,NULL,NULL,'busy',3)`,
    ], "write");

    await expect(canonicalAgentSessionTarget(db, "codex")).resolves.toEqual({
      sessionId: "s_live",
      runtimeId: "r_live",
      owner: expect.objectContaining({
        agentId: "a_codex",
        name: "codex",
        ownerName: "alex",
        tier: "admin",
      }),
    });
    db.close();
  });

  it("uses a stable agent id exclusively when display metadata is stale", async () => {
    const db = createClient({ url: ":memory:" });
    await migrateGatewayStore(db);
    await db.batch([
      `INSERT INTO identities VALUES
        ('a_real','current-name',NULL,'agent','agent','{}',1),
        ('a_other','stale-name',NULL,'agent','agent','{}',1)`,
      `INSERT INTO runtime_descriptors (runtime_id,agent_id,session_id,harness,mode,backend,cwd,native_resume_key,status,updated_at) VALUES
        ('r_real','a_real','s_real','codex','headless',NULL,NULL,NULL,'online',2),
        ('r_other','a_other','s_other','claude','headless',NULL,NULL,NULL,'online',2)`,
    ], "write");

    await expect(canonicalAgentSessionTarget(db, {
      agentId: "a_real",
      name: "stale-name",
    })).resolves.toEqual({
      sessionId: "s_real",
      runtimeId: "r_real",
      owner: expect.objectContaining({ agentId: "a_real", name: "current-name" }),
    });
    db.close();
  });

  it("uses a stable session id exclusively when display metadata is stale", async () => {
    const db = createClient({ url: ":memory:" });
    await migrateGatewayStore(db);
    await db.batch([
      `INSERT INTO identities VALUES
        ('a_real','current-name',NULL,'agent','agent','{}',1),
        ('a_other','stale-name',NULL,'agent','agent','{}',1)`,
      `INSERT INTO runtime_descriptors (runtime_id,agent_id,session_id,harness,mode,backend,cwd,native_resume_key,status,updated_at) VALUES
        ('r_real','a_real','s_real','codex','headless',NULL,NULL,NULL,'online',2),
        ('r_other','a_other','s_other','claude','headless',NULL,NULL,NULL,'online',2)`,
    ], "write");

    await expect(canonicalAgentSessionTarget(db, {
      sessionId: "s_real",
      name: "stale-name",
    })).resolves.toEqual({
      sessionId: "s_real",
      runtimeId: "r_real",
      owner: expect.objectContaining({ agentId: "a_real", name: "current-name" }),
    });
    db.close();
  });

  it("prefers an exact session id over a newer colliding runtime id", async () => {
    const db = createClient({ url: ":memory:" });
    await migrateGatewayStore(db);
    await db.batch([
      `INSERT INTO identities VALUES
        ('a_session_owner','session-owner',NULL,'agent','agent','{}',1),
        ('a_runtime_alias','runtime-alias',NULL,'agent','agent','{}',1)`,
      `INSERT INTO runtime_descriptors (runtime_id,agent_id,session_id,harness,mode,backend,cwd,native_resume_key,status,updated_at) VALUES
        ('r_session_owner','a_session_owner','s_collision','codex','headless',NULL,NULL,NULL,'online',2),
        ('s_collision','a_runtime_alias','s_alias','claude','headless',NULL,NULL,NULL,'online',99)`,
    ], "write");

    await expect(canonicalAgentSessionTarget(db, { sessionId: "s_collision" }))
      .resolves.toEqual({
        sessionId: "s_collision",
        runtimeId: "r_session_owner",
        owner: expect.objectContaining({ agentId: "a_session_owner", name: "session-owner" }),
      });
    await expect(
      canonicalAgentSessionTarget(db, {
        agentId: "a_runtime_alias",
        sessionId: "s_collision",
        exact: true,
      }),
    ).resolves.toBeUndefined();
    await expect(
      canonicalAgentSessionTarget(db, {
        agentId: "a_session_owner",
        sessionId: "r_session_owner",
        exact: true,
      }),
    ).resolves.toBeUndefined();
    db.close();
  });

  it("T-1234: agent show reads auto_reply and default_mode from the live metadata bag", async () => {
    const db = createClient({ url: ":memory:" });
    await migrateGatewayStore(db);
    // identity.upserted stores its whole payload; the settings live under agentMetadata, and a
    // later identity.metadata.updated only rewrites agent_metadata.
    await db.batch([
      `INSERT INTO identities VALUES
        ('a_mode','moded',NULL,'agent','agent','{"agentId":"a_mode","agentMetadata":{"auto_reply":"all","default_mode":"ask"}}',1),
        ('a_plain','plain',NULL,'agent','agent','{"agentId":"a_plain","agentMetadata":{}}',1)`,
      `INSERT INTO agent_metadata (agent_id, metadata_json, revision, updated_at) VALUES
        ('a_mode', '{"auto_reply":"off","default_mode":"skip-all"}', 2, 2)`,
    ], "write");

    await expect(canonicalAgentShow(db, "a_mode")).resolves.toMatchObject({
      agent: { agentId: "a_mode", autoReply: "off", defaultMode: "skip-all" },
    });
    const plain = await canonicalAgentShow(db, "a_plain");
    expect(plain?.agent.autoReply).toBe("off");
    expect(plain?.agent.defaultMode).toBeUndefined();
    db.close();
  });

  it("T-1234: agent show falls back to the identity payload's agentMetadata", async () => {
    const db = createClient({ url: ":memory:" });
    await migrateGatewayStore(db);
    await db.batch([
      `INSERT INTO identities VALUES
        ('a_payload','payload',NULL,'agent','agent','{"agentId":"a_payload","agentMetadata":{"auto_reply":"all","default_mode":"accept-edits"}}',1)`,
    ], "write");
    await expect(canonicalAgentShow(db, "a_payload")).resolves.toMatchObject({
      agent: { autoReply: "all", defaultMode: "accept-edits" },
    });
    db.close();
  });

  it("prefers an exact stable agent id over a colliding display alias on every agent read", async () => {
    const db = createClient({ url: ":memory:" });
    await migrateGatewayStore(db);
    await db.batch([
      `INSERT INTO identities VALUES
        ('a_collision','id-owner',NULL,'agent','agent','{"marker":"id"}',1),
        ('a_alias_owner','a_collision',NULL,'agent','agent','{"marker":"alias"}',2)`,
      `INSERT INTO runtime_descriptors (runtime_id,agent_id,session_id,harness,mode,backend,cwd,native_resume_key,status,updated_at) VALUES
        ('r_id','a_collision','s_id','codex','headless',NULL,NULL,NULL,'online',2),
        ('r_alias','a_alias_owner','s_alias','claude','headless',NULL,NULL,NULL,'online',2)`,
      `INSERT INTO agent_metadata (agent_id, metadata_json, revision, updated_at) VALUES
        ('a_collision', '{"marker":"id"}', 1, 1),
        ('a_alias_owner', '{"marker":"alias"}', 1, 2)`,
    ], "write");

    await expect(canonicalAgentSessionTarget(db, "a_collision")).resolves.toMatchObject({
      sessionId: "s_id",
      owner: { agentId: "a_collision", name: "id-owner" },
    });
    await expect(canonicalAgentShow(db, "a_collision")).resolves.toMatchObject({
      agent: { agentId: "a_collision", name: "id-owner" },
    });
    await expect(canonicalAgentShow(db, "a_collision", { project: "other" }))
      .resolves.toMatchObject({
        agent: { agentId: "a_collision", name: "id-owner" },
      });
    await expect(canonicalMetadata(db, "agent", "a_collision")).resolves.toMatchObject({
      agentId: "a_collision",
      metadata: { marker: "id" },
      revision: 1,
      etag: '"1"',
      hasAuthoritativeRow: true,
    });
    db.close();
  });

  it("uses exact-id-first globally unique identity resolution for DM history", async () => {
    const db = createClient({ url: ":memory:" });
    await migrateGatewayStore(db);
    await db.batch([
      `INSERT INTO identities VALUES
        ('a_alias_owner','a_collision',NULL,'agent','agent','{}',1),
        ('a_collision','id-owner',NULL,'agent','agent','{}',2),
        ('a_duplicate_one','duplicate',NULL,'agent','agent','{}',3),
        ('a_duplicate_two','duplicate',NULL,'agent','agent','{}',4)`,
      `INSERT INTO bus_messages
        (message_id, kind, from_name, from_agent_id, to_name, to_agent_id,
         body, provenance_json, created_at) VALUES
        ('m_exact','dm','sender','a_sender','id-owner','a_collision','exact','{}',10),
        ('m_alias','dm','sender','a_sender','a_collision','a_alias_owner','alias','{}',11)`,
    ], "write");

    await expect(canonicalDmHistory(db, "a_collision", "sender", { limit: 10 }))
      .resolves.toMatchObject({ rows: [{ messageId: "m_exact" }] });
    await expect(canonicalDmHistory(db, "duplicate", "sender", { limit: 10 }))
      .rejects.toThrow("ambiguous agent name");
    db.close();
  });

  it("loads delegated agent-session grants from canonical identity projection metadata", async () => {
    const db = createClient({ url: ":memory:" });
    await migrateGatewayStore(db);
    await db.execute({
      sql: `INSERT INTO identities VALUES (?, ?, ?, ?, ?, ?, ?)`,
      args: [
        "a_managed",
        "managed",
        "owner",
        "agent",
        "agent",
        JSON.stringify({
          accessGrants: [{
            principalProject: "stale-project",
            principalName: "stale-delegate",
            principalAgentId: "a_delegate",
            role: "viewer",
          }],
        }),
        1,
      ],
    });

    await expect(canonicalAgentAccessGrantsByAgentId(db, "a_managed"))
      .resolves.toEqual([{
        agentId: "a_managed",
        principalProject: "stale-project",
        principalName: "stale-delegate",
        principalAgentId: "a_delegate",
        role: "viewer",
      }]);
    db.close();
  });

  it("rejects an ambiguous projected agent name instead of taking limit one", async () => {
    const db = createClient({ url: ":memory:" });
    await migrateGatewayStore(db);
    await db.batch([
      `INSERT INTO identities VALUES
        ('a_duplicate_one','duplicate',NULL,'agent','agent','{}',1),
        ('a_duplicate_two','duplicate',NULL,'agent','agent','{}',2)`,
    ], "write");

    await expect(canonicalAgentSessionTarget(db, "duplicate"))
      .rejects.toThrow("ambiguous agent name");
    await expect(canonicalAgentShow(db, "duplicate"))
      .rejects.toThrow("ambiguous agent name");
    await expect(canonicalMetadata(db, "agent", "duplicate"))
      .rejects.toThrow("ambiguous agent name");
    await expect(canonicalMetadata(db, "agent", "duplicate"))
      .rejects.toMatchObject({ code: 400 });
    db.close();
  });

  it.each(["agent", "local.agent", "external.agent", "trusted.agent"])(
    "projects coherent fleet harnesses for %s members",
    async (kind) => {
      const db = createClient({ url: ":memory:" });
      await migrateGatewayStore(db);
      await db.batch([
        `INSERT INTO identities VALUES
          ('a_ada','ada','alex','lead','admin',
           '{"project":"default","kind":"${kind}","currentWork":"shipping"}',1),
          ('a_blake','blake',NULL,'agent','agent',
           '{"project":"other","kind":"agent"}',1)`,
        `INSERT INTO runtime_descriptors (runtime_id,agent_id,session_id,harness,mode,backend,cwd,native_resume_key,status,updated_at) VALUES
          ('r_old','a_ada','s_old','codex','headless','acp','/old',NULL,'stopped',2),
          ('r_live','a_ada','s_live','codex','headed','tmux','/work',NULL,'busy',3),
          ('r_blake','a_blake','s_blake','claude','headless','acp','/work',NULL,'online',4)`,
      ], "write");

      await expect(canonicalMembers(db, {
        includeOffline: false,
        project: "default",
      })).resolves.toEqual([
        expect.objectContaining({
          name: "ada",
          agentId: "a_ada",
          sessionId: "s_live",
          agent: "codex",
          kind,
          presence: "busy",
          currentWork: "shipping",
        }),
      ]);
      await expect(canonicalRuntimes(db, {
        includeStopped: true,
        project: "default",
      })).resolves.toEqual([
        expect.objectContaining({ runtimeId: "r_live", name: "ada", active: true, harness: "codex" }),
        expect.objectContaining({ runtimeId: "r_old", name: "ada", active: false, harness: "codex" }),
      ]);
      db.close();
    },
  );

  it("does not invent roster harnesses for non-agents or missing evidence", async () => {
    const db = createClient({ url: ":memory:" });
    try {
      await migrateGatewayStore(db);
      const cases = [
        ...["human", "local.human", "external.human", "trusted.human",
          "app", "local.app", "notification", "local.notification",
          "remote.agent", "local.agent.extra", "unknown"].map((kind) => ({
          kind, harness: "codex", expected: undefined,
        })),
        { kind: "local.agent", harness: "", expected: undefined },
        { kind: "local.agent", harness: "unknown", expected: "unknown" },
      ];
      for (const [index, value] of cases.entries()) {
        const id = `a_${index}`;
        await db.execute({
          sql: "INSERT INTO identities VALUES (?, ?, NULL, 'agent', 'agent', ?, 1)",
          args: [id, id, JSON.stringify({ kind: value.kind })],
        });
        await db.execute({
          sql: `INSERT INTO runtime_descriptors
            (runtime_id, agent_id, session_id, harness, mode, backend, status, updated_at)
            VALUES (?, ?, ?, ?, 'headed', 'tmux', 'online', 1)`,
          args: [`r_${index}`, id, `s_${index}`, value.harness],
        });
      }
      await db.execute(`INSERT INTO identities VALUES
        ('a_absent','absent',NULL,'agent','agent','{"kind":"local.agent"}',1),
        ('a_default','default',NULL,'agent','agent',
          '{"kind":"local.agent","defaultHarness":"claude"}',1)`);
      const members = await canonicalMembers(db, { includeOffline: true });
      for (const [index, value] of cases.entries()) {
        const member = members.find((row) => row.agentId === `a_${index}`);
        expect(member?.kind).toBe(value.kind);
        if (value.expected === undefined) expect(member).not.toHaveProperty("agent");
        else expect(member?.agent).toBe(value.expected);
      }
      expect(members.find((row) => row.agentId === "a_absent")).not.toHaveProperty("agent");
      expect(members.find((row) => row.agentId === "a_default")?.agent).toBe("claude");
    } finally {
      db.close();
    }
  });

  it("keeps project and display role inside metadata instead of agent.show, reading agent_metadata not system envelope", async () => {
    const db = createClient({ url: ":memory:" });
    await migrateGatewayStore(db);
    await db.batch([
      `INSERT INTO identities VALUES
        ('a_ada','ada','alex','reviewer','agent',
         '{"project":"lens","kind":"local.agent","defaultHarness":"codex"}',1)`,
      `INSERT INTO agent_metadata (agent_id, metadata_json, revision, updated_at) VALUES
        ('a_ada', '{"lens":{"project":"workbench","role":"reviewer"}}', 3, 2)`,
      `INSERT INTO identities VALUES
        ('a_unseeded','unseeded',NULL,'agent','agent',
         '{"project":"lens","kind":"local.agent","accessGrants":[]}',1)`,
    ], "write");

    const shown = await canonicalAgentShow(db, "a_ada");
    expect(shown?.agent).toMatchObject({
      agentId: "a_ada",
      name: "ada",
      disabled: false,
    });
    expect(shown?.agent).not.toHaveProperty("project");
    expect(shown?.agent).not.toHaveProperty("role");
    expect(await canonicalMetadata(db, "agent", "a_ada")).toEqual({
      entity: "agent",
      id: "a_ada",
      agentId: "a_ada",
      metadata: {
        lens: { project: "workbench", role: "reviewer" },
      },
      revision: 3,
      etag: '"3"',
      hasAuthoritativeRow: true,
    });
    expect(await canonicalMetadata(db, "agent", "unseeded")).toEqual({
      entity: "agent",
      id: "unseeded",
      agentId: "a_unseeded",
      metadata: {},
      revision: 0,
      etag: '"0"',
      hasAuthoritativeRow: false,
    });
    db.close();
  });

  it("attaches live subagents only to active runtimes across canonical runtime, agent, and member reads", async () => {
    const db = createClient({ url: ":memory:" });
    await migrateGatewayStore(db);
    await db.batch([
      "INSERT INTO identities VALUES ('a_ada','ada',NULL,'agent','agent','{}',1)",
      "INSERT INTO identities VALUES ('a_grace','grace',NULL,'agent','agent','{}',1)",
      "INSERT INTO runtime_descriptors (runtime_id,agent_id,session_id,harness,mode,backend,cwd,native_resume_key,status,updated_at) VALUES ('r_ada_live','a_ada','s_ada_live','codex','pty','native',NULL,NULL,'online',3)",
      "INSERT INTO runtime_descriptors (runtime_id,agent_id,session_id,harness,mode,backend,cwd,native_resume_key,status,updated_at) VALUES ('r_ada_stopped','a_ada','s_ada_stopped','claude','pty','native',NULL,NULL,'stopped',2)",
      "INSERT INTO runtime_descriptors (runtime_id,agent_id,session_id,harness,mode,backend,cwd,native_resume_key,status,updated_at) VALUES ('r_grace_stopped','a_grace','s_grace_stopped','codex','pty','native',NULL,NULL,'stopped',1)",
    ], "write");

    const subagent = {
      id: "agent-1",
      who: "Explore",
      kind: RuntimeSubagentKind.ClaudeSubagent,
      task: "scan repo",
      startedAt: 1795947816000,
      model: "claude-sonnet-4-6",
      live: true,
    };
    const subagentsByRuntimeId = {
      r_ada_live: [subagent],
      r_ada_stopped: [subagent],
      r_grace_stopped: [subagent],
    };

    const runtimes = await canonicalRuntimes(db, { includeStopped: true, subagentsByRuntimeId });
    expect(runtimes.find((r) => r.runtimeId === "r_ada_live")?.subagents).toEqual([subagent]);
    expect(runtimes.find((r) => r.runtimeId === "r_ada_stopped")?.subagents).toBeUndefined();

    const agentRuntimes = await canonicalAgentRuntimesFor(db, "a_ada", {
      includeStopped: true,
      subagentsByRuntimeId,
    });
    expect(agentRuntimes?.runtimes.find((r) => r.runtimeId === "r_ada_live")?.subagents).toEqual([subagent]);
    expect(agentRuntimes?.runtimes.find((r) => r.runtimeId === "r_ada_stopped")?.subagents).toBeUndefined();

    const shown = await canonicalAgentShow(db, "a_ada", { subagentsByRuntimeId });
    expect(shown?.runtimes[0]?.subagents).toEqual([subagent]);

    const members = await canonicalMembers(db, { includeOffline: true, subagentsByRuntimeId });
    expect(members.find((m) => m.name === "ada")?.subagents).toEqual([subagent]);
    expect(members.find((m) => m.name === "ada")?.presence).toBe("busy");
    expect(members.find((m) => m.name === "grace")?.subagents).toBeUndefined();

    // T-1184: background_process entries keep presence=busy and expose backgroundTasks count.
    const bgProcess = {
      id: "claude-bg-shell-1",
      who: "shell",
      kind: RuntimeSubagentKind.BackgroundProcess,
      task: "cargo test",
      startedAt: 1795947817000,
      live: true,
    };
    const bgMembers = await canonicalMembers(db, {
      includeOffline: true,
      subagentsByRuntimeId: { r_ada_live: [bgProcess] },
    });
    expect(bgMembers.find((m) => m.name === "ada")?.presence).toBe("busy");
    expect(bgMembers.find((m) => m.name === "ada")?.backgroundTasks).toBe(1);
    const bgRuntimes = await canonicalRuntimes(db, {
      includeStopped: true,
      subagentsByRuntimeId: { r_ada_live: [bgProcess] },
    });
    expect(bgRuntimes.find((r) => r.runtimeId === "r_ada_live")?.presence).toBe("busy");
    expect(bgRuntimes.find((r) => r.runtimeId === "r_ada_live")?.backgroundTasks).toBe(1);

    db.close();
  });

  it("normalizes stored headed mux/tmux viewer backends to pty transport for terminal attachment", async () => {
    const db = createClient({ url: ":memory:" });
    await migrateGatewayStore(db);
    await db.batch([
      "INSERT INTO identities VALUES ('a_mux','neon',NULL,'agent','agent','{}',1)",
      "INSERT INTO identities VALUES ('a_tmux','legacy',NULL,'agent','agent','{}',1)",
      "INSERT INTO identities VALUES ('a_codex','theo',NULL,'agent','agent','{}',1)",
      "INSERT INTO identities VALUES ('a_acp','headless',NULL,'agent','agent','{}',1)",
      `INSERT INTO runtime_descriptors (runtime_id,agent_id,session_id,harness,mode,backend,cwd,native_resume_key,status,updated_at) VALUES
        ('r_mux','a_mux','r_mux','agy','headed','mux','/work',NULL,'online',4),
        ('r_tmux','a_tmux','r_tmux','claude','headed','tmux','/work',NULL,'online',3),
        ('r_codex','a_codex','r_codex','codex','headed','codex-appserver','/work',NULL,'online',2),
        ('r_acp','a_acp','r_acp','claude','headless','acp','/work',NULL,'online',1)`,
    ], "write");

    const runtimes = await canonicalRuntimes(db);
    expect(runtimes.find((r) => r.runtimeId === "r_mux")?.transport).toBe("pty");
    expect(runtimes.find((r) => r.runtimeId === "r_tmux")?.transport).toBe("pty");
    expect(runtimes.find((r) => r.runtimeId === "r_codex")?.transport).toBe("codex-appserver");
    expect(runtimes.find((r) => r.runtimeId === "r_acp")?.transport).toBe("acp");
    db.close();
  });

  it("canonicalHistory bounds by since/until and paginates losslessly across same-ms ties with beforeId", async () => {
    const db = createClient({ url: ":memory:" });
    await migrateGatewayStore(db);
    await db.batch([
      `INSERT INTO bus_messages
        (message_id, kind, from_name, to_name, body, provenance_json, metadata_json, created_at) VALUES
        ('m_1','dm','worker','Earl@desk','before turn','{}','{}',900),
        ('m_2','dm','worker','Earl@desk','in turn first','{}','{}',1000),
        ('m_3','dm','Earl@desk','worker','in turn tie a','{}','{}',1000),
        ('m_4','dm','Earl@desk','worker','in turn tie b','{}','{}',1000),
        ('m_5','dm','worker','Earl@desk','delayed auto reply','{}','{"auto_reply":true}',1050),
        ('m_6','dm','worker','Earl@desk','after turn','{}','{}',1200)`,
    ], "write");

    const page1 = await canonicalHistory(db, {
      caller: "worker",
      with: "Earl@desk",
      since: 1000,
      until: 1100,
      limit: 2,
    });
    expect(page1.map((r) => r.messageId)).toEqual(["m_4", "m_5"]);
    expect(page1[1]?.autoReply).toBe(true);

    const page2 = await canonicalHistory(db, {
      caller: "worker",
      with: "Earl@desk",
      since: 1000,
      until: 1100,
      limit: 2,
      before: page1[0]!.when,
      beforeId: page1[0]!.messageId,
    });
    expect(page2.map((r) => r.messageId)).toEqual(["m_2", "m_3"]);
    db.close();
  });

  it("canonicalMemberByTarget resolves sessionId-only targets across both session_id and runtime_id", async () => {
    const db = createClient({ url: ":memory:" });
    await migrateGatewayStore(db);
    await db.batch([
      "INSERT INTO identities VALUES ('a_alpha','alpha',NULL,'agent','agent','{}',1)",
      "INSERT INTO identities VALUES ('a_beta','beta',NULL,'agent','agent','{}',1)",
      `INSERT INTO runtime_descriptors
        (runtime_id, agent_id, session_id, harness, mode, backend, cwd, native_resume_key, status, updated_at)
        VALUES
        ('r_alpha','a_alpha','s_alpha','claude','headed','pty',NULL,NULL,'online',10),
        ('r_beta','a_beta','s_beta','codex','headless','acp',NULL,NULL,'busy',20)`,
    ], "write");

    await expect(canonicalMemberByTarget(db, { sessionId: "s_alpha" })).resolves.toMatchObject({
      agentId: "a_alpha",
      name: "alpha",
      sessionId: "s_alpha",
      presence: "online",
    });
    await expect(canonicalMemberByTarget(db, { sessionId: "r_beta" })).resolves.toMatchObject({
      agentId: "a_beta",
      name: "beta",
      sessionId: "s_beta",
      presence: "busy",
    });
    db.close();
  });
});
