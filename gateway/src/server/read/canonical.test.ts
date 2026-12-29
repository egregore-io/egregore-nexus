import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { createClient } from "@libsql/client";
import { describe, expect, it } from "vitest";

import { RuntimeSubagentKind } from "@shared/types";
import { querySingleAgentActivityHistory } from "../api/agentActivityHistory";
import {
  bootstrapGatewayCutoverTestDb,
  seedGatewayNotification,
  seedSharedDelivery,
  seedSharedIdentity,
  seedSharedMessage,
  seedSharedRuntime,
  seedSharedThread,
  seedSharedThreadMember,
  seedSharedTopic,
  seedSharedTopicSubscription,
} from "./tests/sharedViewTestSchema";
import {
  bindLocalMessagesPageReader,
  canonicalDmHistory,
  type LocalMessageIpcRow,
  canonicalDmRecency,
  canonicalExactSessionBinding,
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
  canonicalSearch,
  canonicalSessionModelReport,
  canonicalSessionRuntimeId,
  canonicalThreadHistory,
  canonicalThreadMembers,
  canonicalThreads,
  canonicalTopics,
} from "./canonical";
import { markNotificationsRead, queryNotificationFeed } from "./notificationsFeed";
import { setIdentitiesPluginActive } from "./identitiesPluginPresence";

describe("canonical Gateway REST reads (shared views + gateway_* cutover)", () => {
  it("preserves projected locality/access and refuses unknown entity kinds", async () => {
    const db = createClient({ url: ":memory:" });
    await bootstrapGatewayCutoverTestDb(db);
    await seedSharedMessage(db, {
      messageId: "m_external",
      kind: "dm",
      fromName: "outside",
      toName: "operator",
      body: "hello",
      provenanceJson: JSON.stringify({
        from: "outside",
        kind: "human",
        locality: "external",
        access: "guest",
      }),
      createdAt: 1,
    });

    await expect(canonicalMessageById(db, "m_external", "operator"))
      .resolves.toMatchObject({
        provenance: { kind: "human", locality: "external", access: "guest" },
      });
    await seedSharedMessage(db, {
      messageId: "m_external",
      kind: "dm",
      fromName: "outside",
      toName: "operator",
      body: "hello",
      provenanceJson: JSON.stringify({ kind: "remote.human" }),
      createdAt: 1,
    });
    await expect(canonicalMessageById(db, "m_external", "operator"))
      .rejects.toThrow(/unknown entity kind/);
    db.close();
  });

  it("serves threads, DMs, topics, notifications and opaque cursor pages", async () => {
    const db = createClient({ url: ":memory:" });
    await bootstrapGatewayCutoverTestDb(db);
    await seedSharedIdentity(db, { agentId: "a_alpha", name: "alpha" });
    await seedSharedIdentity(db, { agentId: "a_blake", name: "blake" });
    await seedSharedThread(db, { threadId: "t_design", name: "design", createdAt: 1, updatedAt: 1 });
    await seedSharedThreadMember(db, { threadId: "t_design", agentId: "a_alpha", joinedAt: 1 });
    await seedSharedTopic(db, { topic: "builds", createdAt: 1, updatedAt: 1 });
    await seedSharedTopicSubscription(db, { topic: "builds", agentId: "a_alpha", cursor: "0" });
    await seedSharedMessage(db, {
      messageId: "m_t1",
      kind: "thread",
      fromName: "alpha",
      fromAgentId: "a_alpha",
      toName: "design",
      threadId: "t_design",
      body: "first",
      createdAt: 10,
    });
    await seedSharedMessage(db, {
      messageId: "m_t2",
      kind: "thread",
      fromName: "browser-user",
      fromAgentId: "a_browser",
      toName: "design",
      threadId: "t_design",
      body: "second",
      provenanceJson: '{"from":"browser-user","kind":"human","project":"default","thread":"design"}',
      createdAt: 11,
    });
    await seedSharedMessage(db, {
      messageId: "m_d1",
      kind: "dm",
      fromName: "alpha",
      fromAgentId: "a_alpha",
      toName: "blake",
      toAgentId: "a_blake",
      body: "dm",
      createdAt: 12,
    });
    await seedGatewayNotification(db, {
      notificationId: "n_1",
      messageId: "m_d1",
      source: "build",
      targetJson: '{"agentId":"a_blake"}',
      body: "done",
      createdAt: 13,
    });

    expect(await canonicalThreads(db)).toMatchObject([
      { threadId: "t_design", name: "design", members: ["alpha"], lastAt: 11 },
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
    expect((await canonicalDmHistory(db, "blake", "alpha", { limit: 10 })).rows)
      .toMatchObject([{ messageId: "m_d1" }]);
    expect(await canonicalTopics(db)).toEqual([{ topic: "builds", subscribers: 1 }]);
    expect(await canonicalNotifications(db, { limit: 10 })).toMatchObject([
      { notifId: "n_1", source: "build", routedTo: ["a_blake"] },
    ]);
    db.close();
  });

  it("projects legacy-name thread memberships when no stable identity row is joined", async () => {
    const db = createClient({ url: ":memory:" });
    await bootstrapGatewayCutoverTestDb(db);
    await seedSharedThread(db, { threadId: "t_lens", name: "lens-check", createdAt: 1, updatedAt: 1 });
    await seedSharedThreadMember(db, { threadId: "t_lens", agentId: "legacy-name:Human Example", joinedAt: 1 });
    await seedSharedThreadMember(db, { threadId: "t_lens", agentId: "legacy-name:lens-codex", joinedAt: 2 });
    await seedSharedIdentity(db, { agentId: "a_claude", name: "lens-claude" });
    await seedSharedThreadMember(db, { threadId: "t_lens", agentId: "a_claude", joinedAt: 3 });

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

  it("resolves an agent-session name from authoritative identity/runtime views", async () => {
    const db = createClient({ url: ":memory:" });
    await bootstrapGatewayCutoverTestDb(db);
    await seedSharedIdentity(db, {
      agentId: "a_codex",
      name: "codex",
      tier: "admin",
      metadata: { owner: "alex", project: "default", ownerProject: "default" },
    });
    await seedSharedRuntime(db, {
      runtimeId: "r_old",
      agentId: "a_codex",
      sessionId: "s_old",
      harness: "codex",
      mode: "headless",
      status: "stopped",
      updatedAt: 2,
    });
    await seedSharedRuntime(db, {
      runtimeId: "r_live",
      agentId: "a_codex",
      sessionId: "s_live",
      harness: "codex",
      mode: "headless",
      status: "busy",
      updatedAt: 3,
    });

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

  it("preserves distinct runtime_id != session_id via identities_directory_v1 when core view session_id is NULL", async () => {
    const db = createClient({ url: ":memory:" });
    await bootstrapGatewayCutoverTestDb(db);
    await seedSharedIdentity(db, {
      agentId: "a_kernel",
      name: "kernel",
      activeSessionId: "s_authoritative_1",
      updatedAt: 10,
    });
    await seedSharedRuntime(db, {
      runtimeId: "r_live_99",
      agentId: "a_kernel",
      sessionId: null, // Matches real core_shared_runtime_status_v1 where session_id is NULL
      harness: "claude",
      mode: "headed",
      backend: "mux",
      cwd: "/workspace/project",
      status: "online",
      startedAt: 5,
      updatedAt: 10,
    });
    await seedSharedRuntime(db, {
      runtimeId: "r_stopped_88",
      agentId: "a_kernel",
      sessionId: null,
      harness: "claude",
      mode: "headed",
      backend: "mux",
      status: "stopped",
      startedAt: 1,
      updatedAt: 4,
    });

    const members = await canonicalMembers(db);
    expect(members).toHaveLength(1);
    expect(members[0]).toMatchObject({
      agentId: "a_kernel",
      name: "kernel",
      sessionId: "s_authoritative_1",
      presence: "online",
    });

    await expect(canonicalSessionRuntimeId(db, "a_kernel", "s_authoritative_1"))
      .resolves.toBe("r_live_99");
    await expect(canonicalExactSessionBinding(db, "s_authoritative_1"))
      .resolves.toEqual({ agentId: "a_kernel", sessionId: "s_authoritative_1" });
    // Runtime ID must NEVER masquerade as an exact session binding
    await expect(canonicalExactSessionBinding(db, "r_live_99"))
      .rejects.toThrow("outbound_gate_binding_unavailable");

    await expect(canonicalAgentSessionTarget(db, {
      agentId: "a_kernel",
      sessionId: "s_authoritative_1",
      exact: true,
    })).resolves.toMatchObject({
      sessionId: "s_authoritative_1",
      runtimeId: "r_live_99",
    });

    const runtimes = await canonicalRuntimes(db, { includeStopped: true });
    expect(runtimes.find((r) => r.runtimeId === "r_live_99")).toMatchObject({
      runtimeId: "r_live_99",
      cwd: "/workspace/project",
      transport: "pty",
      active: true,
    });
    db.close();
  });

  it("uses a stable agent id exclusively when display metadata is stale", async () => {
    const db = createClient({ url: ":memory:" });
    await bootstrapGatewayCutoverTestDb(db);
    await seedSharedIdentity(db, { agentId: "a_real", name: "current-name" });
    await seedSharedIdentity(db, { agentId: "a_other", name: "stale-name" });
    await seedSharedRuntime(db, { runtimeId: "r_real", agentId: "a_real", sessionId: "s_real", harness: "codex", mode: "headless", status: "online", updatedAt: 2 });
    await seedSharedRuntime(db, { runtimeId: "r_other", agentId: "a_other", sessionId: "s_other", harness: "claude", mode: "headless", status: "online", updatedAt: 2 });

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
    await bootstrapGatewayCutoverTestDb(db);
    await seedSharedIdentity(db, { agentId: "a_real", name: "current-name" });
    await seedSharedIdentity(db, { agentId: "a_other", name: "stale-name" });
    await seedSharedRuntime(db, { runtimeId: "r_real", agentId: "a_real", sessionId: "s_real", harness: "codex", mode: "headless", status: "online", updatedAt: 2 });
    await seedSharedRuntime(db, { runtimeId: "r_other", agentId: "a_other", sessionId: "s_other", harness: "claude", mode: "headless", status: "online", updatedAt: 2 });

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
    await bootstrapGatewayCutoverTestDb(db);
    await seedSharedIdentity(db, { agentId: "a_session_owner", name: "session-owner" });
    await seedSharedIdentity(db, { agentId: "a_runtime_alias", name: "runtime-alias" });
    await seedSharedRuntime(db, { runtimeId: "r_session_owner", agentId: "a_session_owner", sessionId: "s_collision", harness: "codex", mode: "headless", status: "online", updatedAt: 2 });
    await seedSharedRuntime(db, { runtimeId: "s_collision", agentId: "a_runtime_alias", sessionId: "s_alias", harness: "claude", mode: "headless", status: "online", updatedAt: 99 });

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

  it("agent show reads auto_reply, default_mode, and proxyEnabled from the live metadata bag", async () => {
    const db = createClient({ url: ":memory:" });
    await bootstrapGatewayCutoverTestDb(db);
    await seedSharedIdentity(db, {
      agentId: "a_mode",
      name: "moded",
      metadata: { auto_reply: "off", default_mode: "skip-all", proxyEnabled: false },
      metadataRevision: 2,
    });
    await seedSharedIdentity(db, {
      agentId: "a_plain",
      name: "plain",
      metadata: { agentId: "a_plain", agentMetadata: {} },
    });

    await expect(canonicalAgentShow(db, "a_mode")).resolves.toMatchObject({
      agent: { agentId: "a_mode", autoReply: "off", defaultMode: "skip-all", proxyEnabled: false },
    });
    const plain = await canonicalAgentShow(db, "a_plain");
    expect(plain?.agent.autoReply).toBe("off");
    expect(plain?.agent.defaultMode).toBeUndefined();
    expect(plain?.agent.proxyEnabled).toBeUndefined();
    db.close();
  });

  it("agent show falls back to the identity payload's agentMetadata", async () => {
    const db = createClient({ url: ":memory:" });
    await bootstrapGatewayCutoverTestDb(db);
    await seedSharedIdentity(db, {
      agentId: "a_payload",
      name: "payload",
      metadata: { agentId: "a_payload", agentMetadata: { auto_reply: "all", default_mode: "accept-edits" } },
    });
    await expect(canonicalAgentShow(db, "a_payload")).resolves.toMatchObject({
      agent: { autoReply: "all", defaultMode: "accept-edits" },
    });
    db.close();
  });

  it("prefers an exact stable agent id over a colliding display alias on every agent read", async () => {
    const db = createClient({ url: ":memory:" });
    await bootstrapGatewayCutoverTestDb(db);
    await seedSharedIdentity(db, { agentId: "a_collision", name: "id-owner", metadata: { marker: "id" }, metadataRevision: 1 });
    await seedSharedIdentity(db, { agentId: "a_alias_owner", name: "a_collision", metadata: { marker: "alias" }, metadataRevision: 1 });
    await seedSharedRuntime(db, { runtimeId: "r_id", agentId: "a_collision", sessionId: "s_id", harness: "codex", mode: "headless", status: "online", updatedAt: 2 });
    await seedSharedRuntime(db, { runtimeId: "r_alias", agentId: "a_alias_owner", sessionId: "s_alias", harness: "claude", mode: "headless", status: "online", updatedAt: 2 });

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
    await bootstrapGatewayCutoverTestDb(db);
    await seedSharedIdentity(db, { agentId: "a_alias_owner", name: "a_collision" });
    await seedSharedIdentity(db, { agentId: "a_collision", name: "id-owner" });
    await seedSharedIdentity(db, { agentId: "a_duplicate_one", name: "duplicate" });
    await seedSharedIdentity(db, { agentId: "a_duplicate_two", name: "duplicate" });
    await seedSharedMessage(db, {
      messageId: "m_exact",
      kind: "dm",
      fromName: "sender",
      fromAgentId: "a_sender",
      toName: "id-owner",
      toAgentId: "a_collision",
      body: "exact",
      createdAt: 10,
    });
    await seedSharedMessage(db, {
      messageId: "m_alias",
      kind: "dm",
      fromName: "sender",
      fromAgentId: "a_sender",
      toName: "a_collision",
      toAgentId: "a_alias_owner",
      body: "alias",
      createdAt: 11,
    });

    await expect(canonicalDmHistory(db, "a_collision", "sender", { limit: 10 }))
      .resolves.toMatchObject({ rows: [{ messageId: "m_exact" }] });
    await expect(canonicalDmHistory(db, "duplicate", "sender", { limit: 10 }))
      .rejects.toThrow("ambiguous agent name");
    db.close();
  });

  it("loads delegated agent-session grants from canonical identity metadata view", async () => {
    const db = createClient({ url: ":memory:" });
    await bootstrapGatewayCutoverTestDb(db);
    await seedSharedIdentity(db, {
      agentId: "a_managed",
      name: "managed",
      metadata: {
        owner: "owner",
        accessGrants: [{
          principalProject: "stale-project",
          principalName: "stale-delegate",
          principalAgentId: "a_delegate",
          role: "viewer",
        }],
      },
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
    await bootstrapGatewayCutoverTestDb(db);
    await seedSharedIdentity(db, { agentId: "a_duplicate_one", name: "duplicate" });
    await seedSharedIdentity(db, { agentId: "a_duplicate_two", name: "duplicate" });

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
      await bootstrapGatewayCutoverTestDb(db);
      await seedSharedIdentity(db, {
        agentId: "a_alpha",
        name: "alpha",
        tier: "admin",
        metadata: { owner: "alex", project: "default", kind, currentWork: "shipping" },
      });
      await seedSharedIdentity(db, {
        agentId: "a_blake",
        name: "blake",
        metadata: { project: "other", kind: "agent" },
      });
      await seedSharedRuntime(db, { runtimeId: "r_old", agentId: "a_alpha", sessionId: "s_old", harness: "codex", mode: "headless", backend: "acp", cwd: "/old", status: "stopped", updatedAt: 2 });
      await seedSharedRuntime(db, { runtimeId: "r_live", agentId: "a_alpha", sessionId: "s_live", harness: "codex", mode: "headed", backend: "tmux", cwd: "/work", status: "busy", updatedAt: 3 });
      await seedSharedRuntime(db, { runtimeId: "r_blake", agentId: "a_blake", sessionId: "s_blake", harness: "claude", mode: "headless", backend: "acp", cwd: "/work", status: "online", updatedAt: 4 });

      await expect(canonicalMembers(db, {
        includeOffline: false,
        project: "default",
      })).resolves.toEqual([
        expect.objectContaining({
          name: "alpha",
          agentId: "a_alpha",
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
        expect.objectContaining({ runtimeId: "r_live", name: "alpha", active: true, harness: "codex" }),
        expect.objectContaining({ runtimeId: "r_old", name: "alpha", active: false, harness: "codex" }),
      ]);
      db.close();
    },
  );

  it("does not invent roster harnesses for non-agents or missing evidence", async () => {
    const db = createClient({ url: ":memory:" });
    try {
      await bootstrapGatewayCutoverTestDb(db);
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
        await seedSharedIdentity(db, { agentId: id, name: id, metadata: { kind: value.kind } });
        await seedSharedRuntime(db, {
          runtimeId: `r_${index}`,
          agentId: id,
          sessionId: `s_${index}`,
          harness: value.harness,
          mode: "headed",
          backend: "tmux",
          status: "online",
          updatedAt: 1,
        });
      }
      await seedSharedIdentity(db, { agentId: "a_absent", name: "absent", metadata: { kind: "local.agent" } });
      await seedSharedIdentity(db, {
        agentId: "a_default",
        name: "default",
        metadata: { kind: "local.agent", defaultHarness: "claude" },
      });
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

  it("keeps project and display role inside metadata instead of agent.show, reading identities_metadata_v1", async () => {
    const db = createClient({ url: ":memory:" });
    await bootstrapGatewayCutoverTestDb(db);
    await seedSharedIdentity(db, {
      agentId: "a_alpha",
      name: "alpha",
      metadata: { lens: { project: "workbench", role: "reviewer" } },
      metadataRevision: 3,
    });
    await seedSharedIdentity(db, {
      agentId: "a_unseeded",
      name: "unseeded",
      seedMetadataRow: false,
    });

    const shown = await canonicalAgentShow(db, "a_alpha");
    expect(shown?.agent).toMatchObject({
      agentId: "a_alpha",
      name: "alpha",
      disabled: false,
    });
    expect(shown?.agent).not.toHaveProperty("project");
    expect(shown?.agent).not.toHaveProperty("role");
    expect(await canonicalMetadata(db, "agent", "a_alpha")).toEqual({
      entity: "agent",
      id: "a_alpha",
      agentId: "a_alpha",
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
    await bootstrapGatewayCutoverTestDb(db);
    await seedSharedIdentity(db, { agentId: "a_alpha", name: "alpha" });
    await seedSharedIdentity(db, { agentId: "a_grace", name: "grace" });
    await seedSharedRuntime(db, { runtimeId: "r_alpha_live", agentId: "a_alpha", sessionId: "s_alpha_live", harness: "codex", mode: "pty", backend: "native", status: "online", updatedAt: 3 });
    await seedSharedRuntime(db, { runtimeId: "r_alpha_stopped", agentId: "a_alpha", sessionId: "s_alpha_stopped", harness: "claude", mode: "pty", backend: "native", status: "stopped", updatedAt: 2 });
    await seedSharedRuntime(db, { runtimeId: "r_grace_stopped", agentId: "a_grace", sessionId: "s_grace_stopped", harness: "codex", mode: "pty", backend: "native", status: "stopped", updatedAt: 1 });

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
      r_alpha_live: [subagent],
      r_alpha_stopped: [subagent],
      r_grace_stopped: [subagent],
    };

    const runtimes = await canonicalRuntimes(db, { includeStopped: true, subagentsByRuntimeId });
    expect(runtimes.find((r) => r.runtimeId === "r_alpha_live")?.subagents).toEqual([subagent]);
    expect(runtimes.find((r) => r.runtimeId === "r_alpha_stopped")?.subagents).toBeUndefined();

    const agentRuntimes = await canonicalAgentRuntimesFor(db, "a_alpha", {
      includeStopped: true,
      subagentsByRuntimeId,
    });
    expect(agentRuntimes?.runtimes.find((r) => r.runtimeId === "r_alpha_live")?.subagents).toEqual([subagent]);
    expect(agentRuntimes?.runtimes.find((r) => r.runtimeId === "r_alpha_stopped")?.subagents).toBeUndefined();

    const shown = await canonicalAgentShow(db, "a_alpha", { subagentsByRuntimeId });
    expect(shown?.runtimes[0]?.subagents).toEqual([subagent]);

    const members = await canonicalMembers(db, { includeOffline: true, subagentsByRuntimeId });
    expect(members.find((m) => m.name === "alpha")?.subagents).toEqual([subagent]);
    expect(members.find((m) => m.name === "alpha")?.presence).toBe("busy");
    expect(members.find((m) => m.name === "grace")?.subagents).toBeUndefined();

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
      subagentsByRuntimeId: { r_alpha_live: [bgProcess] },
    });
    expect(bgMembers.find((m) => m.name === "alpha")?.presence).toBe("busy");
    expect(bgMembers.find((m) => m.name === "alpha")?.backgroundTasks).toBe(1);
    expect(bgMembers.find((m) => m.name === "alpha")?.subagents).toBeUndefined();
    const bgRuntimes = await canonicalRuntimes(db, {
      includeStopped: true,
      subagentsByRuntimeId: { r_alpha_live: [bgProcess] },
    });
    expect(bgRuntimes.find((r) => r.runtimeId === "r_alpha_live")?.presence).toBe("busy");
    expect(bgRuntimes.find((r) => r.runtimeId === "r_alpha_live")?.backgroundTasks).toBe(1);
    expect(bgRuntimes.find((r) => r.runtimeId === "r_alpha_live")?.subagents).toBeUndefined();

    db.close();
  });

  it("normalizes stored headed mux/tmux viewer backends to pty transport for terminal attachment", async () => {
    const db = createClient({ url: ":memory:" });
    await bootstrapGatewayCutoverTestDb(db);
    await seedSharedIdentity(db, { agentId: "a_mux", name: "nimbus" });
    await seedSharedIdentity(db, { agentId: "a_tmux", name: "legacy" });
    await seedSharedIdentity(db, { agentId: "a_codex", name: "timber" });
    await seedSharedIdentity(db, { agentId: "a_acp", name: "headless" });
    await seedSharedRuntime(db, { runtimeId: "r_mux", agentId: "a_mux", sessionId: "r_mux", harness: "agy", mode: "headed", backend: "mux", cwd: "/work", status: "online", updatedAt: 4 });
    await seedSharedRuntime(db, { runtimeId: "r_tmux", agentId: "a_tmux", sessionId: "r_tmux", harness: "claude", mode: "headed", backend: "tmux", cwd: "/work", status: "online", updatedAt: 3 });
    await seedSharedRuntime(db, { runtimeId: "r_codex", agentId: "a_codex", sessionId: "r_codex", harness: "codex", mode: "headed", backend: "codex-appserver", cwd: "/work", status: "online", updatedAt: 2 });
    await seedSharedRuntime(db, { runtimeId: "r_acp", agentId: "a_acp", sessionId: "r_acp", harness: "claude", mode: "headless", backend: "acp", cwd: "/work", status: "online", updatedAt: 1 });

    const runtimes = await canonicalRuntimes(db);
    expect(runtimes.find((r) => r.runtimeId === "r_mux")?.transport).toBe("pty");
    expect(runtimes.find((r) => r.runtimeId === "r_tmux")?.transport).toBe("pty");
    expect(runtimes.find((r) => r.runtimeId === "r_codex")?.transport).toBe("codex-appserver");
    expect(runtimes.find((r) => r.runtimeId === "r_acp")?.transport).toBe("acp");
    db.close();
  });

  it("canonicalHistory bounds by since/until and paginates losslessly across same-ms ties with beforeId", async () => {
    const db = createClient({ url: ":memory:" });
    await bootstrapGatewayCutoverTestDb(db);
    await seedSharedMessage(db, { messageId: "m_1", kind: "dm", fromName: "worker", toName: "Owner@desk", body: "before turn", createdAt: 900 });
    await seedSharedMessage(db, { messageId: "m_2", kind: "dm", fromName: "worker", toName: "Owner@desk", body: "in turn first", createdAt: 1000 });
    await seedSharedMessage(db, { messageId: "m_3", kind: "dm", fromName: "Owner@desk", toName: "worker", body: "in turn tie a", createdAt: 1000 });
    await seedSharedMessage(db, { messageId: "m_4", kind: "dm", fromName: "Owner@desk", toName: "worker", body: "in turn tie b", createdAt: 1000 });
    await seedSharedMessage(db, { messageId: "m_5", kind: "dm", fromName: "worker", toName: "Owner@desk", body: "delayed auto reply", metadataJson: '{"auto_reply":true}', createdAt: 1050 });
    await seedSharedMessage(db, { messageId: "m_6", kind: "dm", fromName: "worker", toName: "Owner@desk", body: "after turn", createdAt: 1200 });

    const page1 = await canonicalHistory(db, {
      caller: "worker",
      with: "Owner@desk",
      since: 1000,
      until: 1100,
      limit: 2,
    });
    expect(page1.map((r) => r.messageId)).toEqual(["m_4", "m_5"]);
    expect(page1[1]?.autoReply).toBe(true);

    const page2 = await canonicalHistory(db, {
      caller: "worker",
      with: "Owner@desk",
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
    await bootstrapGatewayCutoverTestDb(db);
    await seedSharedIdentity(db, { agentId: "a_alpha", name: "alpha" });
    await seedSharedIdentity(db, { agentId: "a_beta", name: "beta" });
    await seedSharedRuntime(db, { runtimeId: "r_alpha", agentId: "a_alpha", sessionId: "s_alpha", harness: "claude", mode: "headed", backend: "pty", status: "online", updatedAt: 10 });
    await seedSharedRuntime(db, { runtimeId: "r_beta", agentId: "a_beta", sessionId: "s_beta", harness: "codex", mode: "headless", backend: "acp", status: "busy", updatedAt: 20 });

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

  it("older session transitioning to offline with a newer updated_at never shadows a live session", async () => {
    const db = createClient({ url: ":memory:" });
    await bootstrapGatewayCutoverTestDb(db);
    await seedSharedIdentity(db, { agentId: "a_alpha", name: "alpha" });
    await seedSharedIdentity(db, { agentId: "a_deg", name: "deg" });
    await seedSharedRuntime(db, { runtimeId: "r_alpha_old", agentId: "a_alpha", sessionId: "s_alpha_old", harness: "claude", mode: "headed", backend: "pty", status: "offline", updatedAt: 500 });
    await seedSharedRuntime(db, { runtimeId: "r_alpha_new", agentId: "a_alpha", sessionId: "s_alpha_new", harness: "claude", mode: "headed", backend: "pty", status: "online", updatedAt: 200 });
    await seedSharedRuntime(db, { runtimeId: "r_deg_old", agentId: "a_deg", sessionId: "s_deg_old", harness: "codex", mode: "headed", backend: "codex-appserver", status: "offline", updatedAt: 600 });
    await seedSharedRuntime(db, { runtimeId: "r_deg_mid", agentId: "a_deg", sessionId: "s_deg_mid", harness: "codex", mode: "headed", backend: "codex-appserver", status: "needs_setup", updatedAt: 300 });
    await seedSharedRuntime(db, { runtimeId: "r_deg_new", agentId: "a_deg", sessionId: "s_deg_new", harness: "codex", mode: "headed", backend: "codex-appserver", status: "busy", updatedAt: 100 });

    const members = await canonicalMembers(db, { includeOffline: false });
    expect(members.find((m) => m.agentId === "a_alpha")).toMatchObject({
      sessionId: "s_alpha_new",
      presence: "online",
    });
    expect(members.find((m) => m.agentId === "a_deg")).toMatchObject({
      sessionId: "s_deg_new",
      presence: "busy",
    });

    await expect(canonicalMemberByTarget(db, { agentId: "a_alpha" })).resolves.toMatchObject({
      sessionId: "s_alpha_new",
      presence: "online",
    });

    const liveRuntimes = await canonicalRuntimes(db, { includeStopped: false });
    expect(liveRuntimes.map((r) => r.runtimeId)).not.toContain("r_alpha_old");
    expect(liveRuntimes.map((r) => r.runtimeId)).not.toContain("r_deg_old");
    expect(liveRuntimes.map((r) => r.runtimeId)).toContain("r_alpha_new");
    expect(liveRuntimes.map((r) => r.runtimeId)).toContain("r_deg_new");
    db.close();
  });

  it("serves notification feed and read state from gateway_notifications + gateway_notification_reads + core_shared_delivery_v1", async () => {
    const db = createClient({ url: ":memory:" });
    await bootstrapGatewayCutoverTestDb(db);
    await seedSharedIdentity(db, { agentId: "a_rover", name: "rover", activeSessionId: "s_rover_1" });
    await seedSharedRuntime(db, { runtimeId: "r_rover_1", agentId: "a_rover", sessionId: null, status: "online", updatedAt: 100 });
    await seedSharedMessage(db, {
      messageId: "m_ok",
      kind: "dm",
      fromName: "ci",
      toName: "rover",
      toAgentId: "a_rover",
      body: "build green",
      createdAt: 1000,
    });
    await seedSharedMessage(db, {
      messageId: "m_fail",
      kind: "dm",
      fromName: "triage",
      toName: "rover",
      toAgentId: "a_rover",
      body: "please check",
      createdAt: 2000,
    });
    await seedGatewayNotification(db, {
      notificationId: "n_ok",
      messageId: "m_ok",
      source: "ci",
      targetJson: JSON.stringify({ agentId: "a_rover" }),
      summary: "CI passed",
      body: "build green",
      createdAt: 1000,
    });
    await seedSharedDelivery(db, {
      messageId: "m_fail",
      recipientAgentId: "a_rover",
      recipientRuntimeId: "r_rover_1",
      state: "failed",
      createdAt: 2000,
      updatedAt: 2050,
    });

    const beforeRead = await queryNotificationFeed(db);
    expect(beforeRead.items).toHaveLength(2);
    expect(beforeRead.counts.unread).toBe(2);
    expect(beforeRead.counts.byKind).toEqual({ notification: 1, delivery_failure: 1 });
    expect(beforeRead.items[0]).toMatchObject({
      kind: "delivery_failure",
      agentId: "a_rover",
      agentName: "rover",
      sessionId: "s_rover_1",
      deliveryState: "error",
      seen: false,
    });

    const mark = await markNotificationsRead(db, ["n_ok"], { now: () => 3000 });
    expect(mark).toEqual({ ok: true, readAt: 3000, markedIds: ["n_ok"] });

    const afterRead = await queryNotificationFeed(db);
    expect(afterRead.counts.unread).toBe(1);
    expect(afterRead.items.find((item) => item.id === "n_ok")).toMatchObject({
      seen: true,
      readAt: 3000,
    });
    db.close();
  });

  it("enforces production CHECK(kind='thread') on core_shared_thread_messages_v1 while serving DMs and topics via local.messages.page", async () => {
    const db = createClient({ url: ":memory:" });
    await bootstrapGatewayCutoverTestDb(db);
    await seedSharedIdentity(db, { agentId: "a_alpha", name: "alpha" });
    await seedSharedIdentity(db, { agentId: "a_blake", name: "blake" });

    // Direct DM insert into the thread-only backing table MUST fail CHECK(kind='thread') just like 0005_core_thread_messages.sql.
    await expect(
      db.execute({
        sql: `INSERT INTO _fixture_core_shared_thread_messages
              (message_id, kind, from_name, to_name, thread_id, body, provenance_json, created_at)
              VALUES ('m_bad_dm', 'dm', 'alpha', 'blake', '', 'illegal', '{}', 100)`,
        args: [],
      }),
    ).rejects.toThrow(/CHECK constraint failed/i);

    await seedSharedMessage(db, {
      messageId: "m_dm_1",
      kind: "dm",
      fromName: "alpha",
      fromAgentId: "a_alpha",
      toName: "blake",
      toAgentId: "a_blake",
      body: "hello blake secret",
      createdAt: 100,
    });
    await seedSharedMessage(db, {
      messageId: "m_topic_1",
      kind: "topic",
      fromName: "alpha",
      fromAgentId: "a_alpha",
      topic: "releases",
      body: "release 8.3.71 ready",
      createdAt: 200,
    });

    expect((await canonicalDmRecency(db, "alpha", "a_alpha")).peers).toMatchObject([
      { name: "blake", agentId: "a_blake", when: 100, messageId: "m_dm_1", fromMe: true },
    ]);
    expect((await canonicalHistory(db, { caller: "alpha", callerAgentId: "a_alpha", with: "blake", limit: 10 }))
      .map((r) => r.messageId)).toEqual(["m_dm_1"]);
    expect((await canonicalHistory(db, { topic: "releases", limit: 10 })).map((r) => r.messageId))
      .toEqual(["m_topic_1"]);
    expect((await canonicalSearch(db, { query: "secret", caller: "alpha", callerAgentId: "a_alpha", with: "blake", limit: 10 }))
      .map((r) => r.messageId)).toEqual(["m_dm_1"]);
    expect((await canonicalSearch(db, { query: "8.3.71", topic: "releases", limit: 10 }))
      .map((r) => r.messageId)).toEqual(["m_topic_1"]);
    expect((await canonicalMessageById(db, "m_dm_1", "alpha", "a_alpha"))?.body).toBe("hello blake secret");
    expect(await canonicalMessageById(db, "m_dm_1", "intruder", "a_intruder")).toBeNull();
    expect((await canonicalMessageById(db, "m_topic_1"))?.body).toBe("release 8.3.71 ready");
    db.close();
  });

  it("reads cold model_report_json and supervision_report_json directly from core_shared_runtime_status_v1 before nowStore hydrates", async () => {
    const db = createClient({ url: ":memory:" });
    await bootstrapGatewayCutoverTestDb(db);
    await seedSharedIdentity(db, {
      agentId: "a_cold",
      name: "cold-agent",
      activeSessionId: "s_cold_1",
    });
    const fixtureModelReport = JSON.parse(
      readFileSync(resolve("../core/crates/nexus-contracts/fixtures/runtime.model_report.json"), "utf8"),
    ).modelReport as Record<string, unknown>;
    const modelReportRevision = Number(fixtureModelReport.reportRevision);
    const modelReportJson = JSON.stringify(fixtureModelReport);
    const supervisionReportJson = JSON.stringify({
      revision: 2,
      state: "backoff",
      restartAttempts: 1,
      attemptLimit: 3,
      updatedAtMs: 1_780_000_000_000,
      nextRetryAtMs: 1_780_000_005_000,
      reason: "unexpected_exit",
    });
    await seedSharedRuntime(db, {
      runtimeId: "r_cold_1",
      agentId: "a_cold",
      sessionId: null,
      harness: "claude",
      mode: "headed",
      status: "online",
      startedAt: 1_780_000_000_000,
      updatedAt: 1_780_000_000_000,
      modelReportRevision,
      modelReportJson,
      supervisionRevision: 2,
      supervisionReportJson,
    });

    const coldModel = await canonicalSessionModelReport(db, {
      agentId: "a_cold",
      runtimeId: "r_cold_1",
      sessionId: "s_cold_1",
    });
    expect(coldModel.report).toEqual(fixtureModelReport);

    const coldRuntimes = await canonicalRuntimes(db, { includeStopped: true });
    expect(coldRuntimes).toHaveLength(1);
    expect(coldRuntimes[0]?.modelReport).toEqual(fixtureModelReport);
    expect(coldRuntimes[0]?.supervisionReport).toMatchObject({
      revision: 2,
      state: "backoff",
      restartAttempts: 1,
    });
    db.close();
  });

  it("paginates local.messages.page beyond 500 rows for DM recency, search, and agent activity without dropping older matches", async () => {
    const db = createClient({ url: ":memory:" });
    await bootstrapGatewayCutoverTestDb(db);
    await seedSharedIdentity(db, { agentId: "a_alpha", name: "alpha", activeSessionId: "s_alpha" });
    await seedSharedIdentity(db, { agentId: "a_blake", name: "blake", activeSessionId: "s_blake" });
    await seedSharedIdentity(db, { agentId: "a_cora", name: "cora", activeSessionId: "s_cora" });

    const baseMs = 1_780_000_000_000;
    const allRows: LocalMessageIpcRow[] = [];
    // 620 newer DMs between blake -> alpha (alpha receives them; does NOT match search needle or bravo/cora).
    for (let i = 1; i <= 620; i += 1) {
      allRows.push({
        messageId: `m_bulk_${String(i).padStart(4, "0")}`,
        kind: "dm",
        fromName: "blake",
        fromAgentId: "a_blake",
        toName: "alpha",
        toAgentId: "a_alpha",
        threadId: null,
        topic: null,
        summary: null,
        body: `routine chatter ${i}`,
        provenanceJson: JSON.stringify({ from: "blake", kind: "agent" }),
        createdAt: baseMs + i * 1_000,
        metadataJson: "{}",
        mentionJson: "[]",
        project: null,
      });
    }
    // Row #621 (older than the newest 500!): alpha -> cora with the search needle!
    const oldTargetMs = baseMs - 60_000;
    allRows.push({
      messageId: "m_old_dm_match",
      kind: "dm",
      fromName: "alpha",
      fromAgentId: "a_alpha",
      toName: "cora",
      toAgentId: "a_cora",
      threadId: null,
      topic: null,
      summary: null,
      body: "needle-beyond-500-dm",
      provenanceJson: JSON.stringify({ from: "alpha", kind: "agent" }),
      createdAt: oldTargetMs,
      metadataJson: "{}",
      mentionJson: "[]",
      project: null,
    });
    // 550 newer topic rows + 1 older topic match past row 500.
    for (let i = 1; i <= 550; i += 1) {
      allRows.push({
        messageId: `m_topic_bulk_${String(i).padStart(4, "0")}`,
        kind: "topic",
        fromName: "blake",
        fromAgentId: "a_blake",
        toName: "releases",
        toAgentId: null,
        threadId: null,
        topic: "releases",
        summary: null,
        body: `topic chatter ${i}`,
        provenanceJson: JSON.stringify({ from: "blake", kind: "agent" }),
        createdAt: baseMs + i * 1_000,
        metadataJson: "{}",
        mentionJson: "[]",
        project: null,
      });
    }
    allRows.push({
      messageId: "m_old_topic_match",
      kind: "topic",
      fromName: "blake",
      fromAgentId: "a_blake",
      toName: "releases",
      toAgentId: null,
      threadId: null,
      topic: "releases",
      summary: null,
      body: "needle-beyond-500-topic",
      provenanceJson: JSON.stringify({ from: "blake", kind: "agent" }),
      createdAt: oldTargetMs,
      metadataJson: "{}",
      mentionJson: "[]",
      project: null,
    });

    // Simulate real daemon IPC `local.messages.page` clamping each page to 500 rows with keyset pagination.
    bindLocalMessagesPageReader(db, async (params) => {
      let filtered = allRows.filter((row) => {
        if (params.kind && row.kind !== params.kind) return false;
        if (params.topic && row.topic !== params.topic) return false;
        if (params.participant) {
          const p = params.participant;
          if (row.fromAgentId !== p && row.toAgentId !== p && row.fromName !== p && row.toName !== p) {
            return false;
          }
        }
        if (params.peer) {
          const peer = params.peer;
          if (row.fromAgentId !== peer && row.toAgentId !== peer && row.fromName !== peer && row.toName !== peer) {
            return false;
          }
        }
        if (params.beforeCreatedAt !== undefined) {
          if (params.beforeMessageId) {
            if (
              !(row.createdAt < params.beforeCreatedAt
                || (row.createdAt === params.beforeCreatedAt && row.messageId < params.beforeMessageId))
            ) {
              return false;
            }
          } else if (!(row.createdAt < params.beforeCreatedAt)) {
            return false;
          }
        }
        return true;
      });
      filtered.sort((a, b) =>
        params.ascending
          ? (a.createdAt - b.createdAt) || (a.messageId < b.messageId ? -1 : 1)
          : (b.createdAt - a.createdAt) || (b.messageId < a.messageId ? -1 : 1),
      );
      const cap = Math.min(500, params.limit ?? 500);
      return filtered.slice(0, cap);
    });

    // 1. DM recency must find `cora` beyond row 620.
    const recency = await canonicalDmRecency(db, "alpha", "a_alpha");
    expect(recency.peers.map((r) => r.name)).toContain("cora");

    // 2. Scoped DM search, topic search, and unscoped search must all find rows beyond 500.
    const dmSearch = await canonicalSearch(db, {
      query: "needle-beyond-500-dm",
      caller: "alpha",
      callerAgentId: "a_alpha",
      with: "cora",
      limit: 10,
    });
    expect(dmSearch.map((r) => r.messageId)).toEqual(["m_old_dm_match"]);

    const topicSearch = await canonicalSearch(db, {
      query: "needle-beyond-500-topic",
      topic: "releases",
      limit: 10,
    });
    expect(topicSearch.map((r) => r.messageId)).toEqual(["m_old_topic_match"]);

    const unscopedSearch = await canonicalSearch(db, {
      query: "needle-beyond-500-dm",
      caller: "alpha",
      callerAgentId: "a_alpha",
      limit: 10,
    });
    expect(unscopedSearch.map((r) => r.messageId)).toEqual(["m_old_dm_match"]);

    // 3. Agent activity history must count alpha's sent DM at row #621 (not dropped behind 620 received DMs).
    const activity = await querySingleAgentActivityHistory(db, {
      agentId: "a_alpha",
      bucket: "1h",
      buckets: 2,
      nowMs: baseMs + 700_000,
    });
    const totalActivity = activity.points.reduce((sum, pt) => sum + pt.count, 0);
    expect(totalActivity).toBe(1);

    db.close();
  });

  it("canonicalSearch and canonicalHistory push search/since/visibilityParticipant/excludeDms into local.messages.page", async () => {
    const db = createClient({ url: ":memory:" });
    await bootstrapGatewayCutoverTestDb(db);
    const seenParams: Array<Record<string, unknown>> = [];
    bindLocalMessagesPageReader(db, async (params) => {
      seenParams.push({ ...params });
      return [];
    });

    await canonicalSearch(db, {
      query: "T-1868",
      caller: "kernel",
      callerAgentId: "a_kernel",
      since: 123456,
      limit: 20,
    });
    expect(seenParams.at(-1)).toMatchObject({
      visibilityParticipant: "a_kernel",
      search: "T-1868",
      since: 123456,
    });

    await canonicalSearch(db, {
      query: "HOLD",
      limit: 20,
    });
    expect(seenParams.at(-1)).toMatchObject({
      excludeDms: true,
      search: "HOLD",
    });

    await canonicalHistory(db, {
      since: 555000,
      limit: 10,
    });
    expect(seenParams.at(-1)).toMatchObject({
      excludeDms: true,
      since: 555000,
    });

    db.close();
  });

  it("enforces the operator's identities plugin-presence rule: plugin active uses identities_directory_v1 only, plugin absent uses Core-only path", async () => {
    // 1. Plugin ACTIVE: missing identities_directory_v1 row MUST fail closed (no silent runtime_id fallback).
    const activeDb = createClient({ url: ":memory:" });
    await bootstrapGatewayCutoverTestDb(activeDb);
    setIdentitiesPluginActive(activeDb, true);
    await seedSharedRuntime(activeDb, {
      runtimeId: "s_missing_dir_row",
      agentId: "a_missing_dir_row",
      sessionId: null,
      status: "online",
      harness: "codex",
      updatedAt: 1000,
    });

    expect(
      await canonicalAgentSessionTarget(activeDb, { sessionId: "s_missing_dir_row" }),
    ).toBeUndefined();
    expect(
      await canonicalSessionRuntimeId(activeDb, "a_missing_dir_row", "s_missing_dir_row"),
    ).toBeUndefined();
    await expect(
      canonicalExactSessionBinding(activeDb, "s_missing_dir_row"),
    ).rejects.toThrow("outbound_gate_binding_unavailable");

    // Once identities_directory_v1 has the row (as materialized on `nexus register`), lookups resolve strictly via active_session_id.
    await seedSharedIdentity(activeDb, {
      agentId: "a_missing_dir_row",
      name: "fresh-agent",
      tier: "agent",
      activeSessionId: "s_active_distinct",
    });
    const resolved = await canonicalAgentSessionTarget(activeDb, { sessionId: "s_active_distinct" });
    expect(resolved?.owner.agentId).toBe("a_missing_dir_row");
    expect(resolved?.owner.name).toBe("fresh-agent");
    expect(resolved?.sessionId).toBe("s_active_distinct");
    expect(resolved?.runtimeId).toBe("s_missing_dir_row");
    // Distinct runtime_id does NOT alias active_session_id in strict/exact checks.
    expect(
      await canonicalSessionRuntimeId(activeDb, "a_missing_dir_row", "s_missing_dir_row"),
    ).toBeUndefined();
    expect(
      await canonicalSessionRuntimeId(activeDb, "a_missing_dir_row", "s_active_distinct"),
    ).toBe("s_missing_dir_row");
    activeDb.close();

    // 2. Plugin ABSENT: Core-only path works cleanly even when `identities_directory_v1` does not exist.
    const coreOnlyDb = createClient({ url: ":memory:" });
    await coreOnlyDb.execute(`
      CREATE TABLE core_shared_runtime_status_v1 (
        runtime_id TEXT PRIMARY KEY,
        session_id TEXT,
        agent_id TEXT NOT NULL,
        harness TEXT,
        mode TEXT,
        backend TEXT,
        status TEXT,
        started_at BIGINT,
        updated_at BIGINT,
        account_ref TEXT,
        account_login_handle TEXT,
        account_login_name TEXT,
        model_report_revision BIGINT NOT NULL DEFAULT 0,
        model_report_json TEXT,
        supervision_revision BIGINT NOT NULL DEFAULT 0,
        supervision_report_json TEXT
      )
    `);
    await coreOnlyDb.execute(`
      CREATE TABLE core_shared_sessions_v1 (
        session_id TEXT PRIMARY KEY,
        name TEXT,
        cwd TEXT
      )
    `);
    await coreOnlyDb.execute(
      `INSERT INTO core_shared_runtime_status_v1 (runtime_id, session_id, agent_id, harness, mode, backend, status, updated_at)
       VALUES ('s_core_only_1', NULL, 'a_core_only_1', 'codex', 'headless', 'acp', 'online', 2000)`,
    );
    await coreOnlyDb.execute(
      `INSERT INTO core_shared_sessions_v1 (session_id, name, cwd) VALUES ('s_core_only_1', 'core-worker', '/tmp')`,
    );
    setIdentitiesPluginActive(coreOnlyDb, false);

    const coreTarget = await canonicalAgentSessionTarget(coreOnlyDb, { sessionId: "s_core_only_1" });
    expect(coreTarget).toMatchObject({
      sessionId: "s_core_only_1",
      runtimeId: "s_core_only_1",
      owner: { agentId: "a_core_only_1", name: "core-worker", tier: "agent" },
    });
    expect(
      await canonicalSessionRuntimeId(coreOnlyDb, "a_core_only_1", "s_core_only_1"),
    ).toBe("s_core_only_1");
    expect(
      await canonicalExactSessionBinding(coreOnlyDb, "s_core_only_1"),
    ).toEqual({ agentId: "a_core_only_1", sessionId: "s_core_only_1" });
    const members = await canonicalMembers(coreOnlyDb);
    expect(members).toEqual([
      expect.objectContaining({
        agentId: "a_core_only_1",
        name: "core-worker",
        sessionId: "s_core_only_1",
        presence: "online",
      }),
    ]);
    const runtimes = await canonicalRuntimes(coreOnlyDb);
    expect(runtimes).toEqual([
      expect.objectContaining({
        runtimeId: "s_core_only_1",
        agentId: "a_core_only_1",
        name: "core-worker",
        active: true,
      }),
    ]);

    // 3. Zero per-request `sqlite_master` probing once cached, and live toggle switches mode immediately.
    const executedSql: string[] = [];
    const origExecute = coreOnlyDb.execute.bind(coreOnlyDb);
    (coreOnlyDb as { execute: typeof coreOnlyDb.execute }).execute = (async (stmt: Parameters<typeof coreOnlyDb.execute>[0]) => {
      const sql = typeof stmt === "string" ? stmt : (stmt as { sql: string }).sql;
      executedSql.push(sql);
      return origExecute(stmt);
    }) as typeof coreOnlyDb.execute;

    await canonicalAgentSessionTarget(coreOnlyDb, { sessionId: "s_core_only_1" });
    await canonicalSessionRuntimeId(coreOnlyDb, "a_core_only_1", "s_core_only_1");
    expect(executedSql.some((s) => /sqlite_master/i.test(s))).toBe(false);

    // Toggle plugin presence to active on a DB with an empty `identities_directory_v1` -> fails closed immediately.
    await coreOnlyDb.execute(
      `CREATE TABLE identities_directory_v1 (agent_id TEXT PRIMARY KEY, name TEXT, tier TEXT, active_session_id TEXT, updated_at BIGINT)`,
    );
    await coreOnlyDb.execute(
      `CREATE TABLE identities_metadata_v1 (agent_id TEXT PRIMARY KEY, metadata_json TEXT, revision BIGINT DEFAULT 0)`,
    );
    setIdentitiesPluginActive(coreOnlyDb, true);
    expect(
      await canonicalAgentSessionTarget(coreOnlyDb, { sessionId: "s_core_only_1" }),
    ).toBeUndefined();
    setIdentitiesPluginActive(coreOnlyDb, false);
    expect(
      (await canonicalAgentSessionTarget(coreOnlyDb, { sessionId: "s_core_only_1" }))?.sessionId,
    ).toBe("s_core_only_1");
    coreOnlyDb.close();
  });
});
