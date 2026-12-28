import { createClient, type Client } from "@libsql/client";
import { describe, expect, it } from "vitest";

import { bindLane } from "@server/store/repos/lane-bindings";
import { migrateGatewayStore } from "@server/store/migrations";
import { applyGatewayDurableTestSchema, seedTestMessage } from "@server/store/tests/durableTestSchema";
import { createImAccount } from "@server/im/accounts";
import { mapImRoom } from "@server/im/rooms";
import { subscribeGatewayLogs, type StructuredLogRecord } from "@server/logging/nexusLogsDb";
import {
  enqueueObligationsForMessage,
  listPendingObligations,
  obligationIdFor,
  settleObligation,
} from "./outbox";

describe("chat-addressed transport outbox", () => {
  it("fans one thread message out once per bound chat, not per external subject", async () => {
    const db = createClient({ url: ":memory:" });
    await migrateGatewayStore(db);
    await applyGatewayDurableTestSchema(db);
    await bindLane(db, { provider: "telegram", externalChatId: "group-1", laneKind: "thread", laneName: "design" });
    await db.batch([
      "INSERT INTO gateway_principals VALUES ('x_1','external.human','guest',1)",
      "INSERT INTO gateway_principals VALUES ('x_2','external.human','guest',1)",
      "INSERT INTO gateway_principals VALUES ('x_3','external.human','guest',1)",
      "INSERT INTO identities_subject_bindings_v1 VALUES ('telegram','u1','x_1','One',1)",
      "INSERT INTO identities_subject_bindings_v1 VALUES ('telegram','u2','x_2','Two',1)",
      "INSERT INTO identities_subject_bindings_v1 VALUES ('telegram','u3','x_3','Three',1)",
    ], "write");

    await expect(enqueueObligationsForMessage(db, message("m_group", "thread", "design")))
      .resolves.toBe(1);
    const rows = await listPendingObligations(db, "telegram", 256);
    expect(rows).toHaveLength(1);
    expect(rows[0]).toMatchObject({
      externalChatId: "group-1",
      laneKind: "thread",
      laneName: "design",
      text: "hello",
    });
    db.close();
  });

  it("creates distinct deterministic obligations for two chats and replay adds none", async () => {
    const db = createClient({ url: ":memory:" });
    await migrateGatewayStore(db);
    await applyGatewayDurableTestSchema(db);
    await bindLane(db, { provider: "telegram", externalChatId: "group-a", laneKind: "thread", laneName: "design" });
    await bindLane(db, { provider: "telegram", externalChatId: "group-b", laneKind: "thread", laneName: "design" });
    const row = message("m_two", "thread", "design");
    await expect(enqueueObligationsForMessage(db, row)).resolves.toBe(2);
    await expect(enqueueObligationsForMessage(db, row)).resolves.toBe(0);
    const pending = await listPendingObligations(db, "telegram", 256);
    expect(pending.map((item) => item.externalChatId).sort()).toEqual(["group-a", "group-b"]);
    expect(new Set(pending.map((item) => item.obligationId)).size).toBe(2);
    expect(pending.find((item) => item.externalChatId === "group-a")?.obligationId)
      .toBe(obligationIdFor("m_two", "telegram", "group-a"));
    db.close();
  });

  it("routes DMs by external principal, logs no-route, and settles idempotently", async () => {
    const db = createClient({ url: ":memory:" });
    await migrateGatewayStore(db);
    await applyGatewayDurableTestSchema(db);
    const emitted: StructuredLogRecord[] = [];
    const unsub = subscribeGatewayLogs((rec) => emitted.push(rec));
    try {
      await expect(enqueueObligationsForMessage(db, message("m_none", "dm", "x_missing")))
        .resolves.toBe(0);
    } finally {
      unsub();
    }
    const noRoute = emitted.find((rec) => rec.data?.code === "transport.no_route");
    expect(noRoute?.level).toBe("debug");
    expect(JSON.stringify(noRoute?.data ?? {})).toContain("x_missing");

    await bindLane(db, { provider: "telegram", externalChatId: "private-7", laneKind: "dm", laneName: "x_person" });
    await expect(enqueueObligationsForMessage(db, message("m_dm", "dm", "x_person")))
      .resolves.toBe(1);
    const [pending] = await listPendingObligations(db, "telegram", 256);
    expect(pending?.externalChatId).toBe("private-7");
    await expect(settleObligation(db, pending!.obligationId, "external-1", 44)).resolves.toBe(true);
    await expect(settleObligation(db, pending!.obligationId, "external-1", 45)).resolves.toBe(false);
    await expect(listPendingObligations(db, "telegram", 256)).resolves.toEqual([]);
    db.close();
  });
});

describe("IM routing bugs", () => {
  it("bug i: does not echo an inbound IM message back to the chat it came from", async () => {
    const db = createClient({ url: ":memory:" });
    try {
      await migrateGatewayStore(db);
      await applyGatewayDurableTestSchema(db);
      await bindLane(db, { provider: "slack", externalChatId: "C_origin", laneKind: "thread", laneName: "design" });
      await bindLane(db, { provider: "slack", externalChatId: "C_other", laneKind: "thread", laneName: "design" });
      await projectedMessage(db, "m_inbound", {
        provenance: { from: "Operator User (Slack)", kind: "human", locality: "external", access: "guest" },
        metadata: { im: { provider: "slack", chatId: "C_origin", accountId: "" } },
      });

      await expect(enqueueObligationsForMessage(db, message("m_inbound", "thread", "design"))).resolves.toBe(1);
      const pending = await listPendingObligations(db, "slack", 256);
      expect(pending.map((row) => row.externalChatId)).toEqual(["C_other"]);
    } finally { db.close(); }
  });

  it("bug i: a local message claiming an IM origin in metadata still reaches that chat", async () => {
    const db = createClient({ url: ":memory:" });
    try {
      await migrateGatewayStore(db);
      await applyGatewayDurableTestSchema(db);
      await bindLane(db, { provider: "slack", externalChatId: "C_origin", laneKind: "thread", laneName: "design" });
      await projectedMessage(db, "m_local", {
        provenance: { from: "nimbus", kind: "agent", locality: "local" },
        metadata: { im: { provider: "slack", chatId: "C_origin" } },
      });
      await expect(enqueueObligationsForMessage(db, message("m_local", "thread", "design"))).resolves.toBe(1);
    } finally { db.close(); }
  });

  it("bug ii: two accounts on one provider send a room message once, through the sender's own account", async () => {
    const db = createClient({ url: ":memory:" });
    try {
      await migrateGatewayStore(db);
      await applyGatewayDurableTestSchema(db);
      await createImAccount(db, { accountId: "acct_nimbus", adapter: "slack", provider: "slack", agentId: "a_nimbus", agentName: "nimbus", imUserId: "U_NIMBUS" });
      await createImAccount(db, { accountId: "acct_indigo", adapter: "slack", provider: "slack", agentId: "a_indigo", agentName: "indigo", imUserId: "U_INDIGO" });
      await mapImRoom(db, { provider: "slack", roomId: "C_demo", threadName: "slack-demo", createdBy: "operator" });
      await projectedMessage(db, "m_from_nimbus", {
        fromAgentId: "a_nimbus",
        provenance: { from: "nimbus", kind: "agent", locality: "local" },
      });

      await enqueueObligationsForMessage(db, message("m_from_nimbus", "thread", "slack-demo"));
      // Each account's drainer asks for its own pending work, as the per-account host will.
      const sends = [
        ...await listPendingObligations(db, "slack", 256, "acct_nimbus"),
        ...await listPendingObligations(db, "slack", 256, "acct_indigo"),
      ];
      expect(sends).toHaveLength(1);
      expect(sends[0]).toMatchObject({ accountId: "acct_nimbus", externalChatId: "C_demo" });
    } finally { db.close(); }
  });

  it("bug ii: a room message from an agent with no account (and no relay) is skipped and logged", async () => {
    const db = createClient({ url: ":memory:" });
    try {
      await migrateGatewayStore(db);
      await applyGatewayDurableTestSchema(db);
      await createImAccount(db, { accountId: "acct_nimbus", adapter: "slack", provider: "slack", agentId: "a_nimbus", agentName: "nimbus" });
      await mapImRoom(db, { provider: "slack", roomId: "C_demo", threadName: "slack-demo", createdBy: "operator" });
      await projectedMessage(db, "m_from_ben", { fromAgentId: "a_ben", provenance: { from: "ben", kind: "agent" } });
      const emitted: StructuredLogRecord[] = [];
      const unsub = subscribeGatewayLogs((rec) => emitted.push(rec));
      try {
        await expect(enqueueObligationsForMessage(db, message("m_from_ben", "thread", "slack-demo"))).resolves.toBe(0);
      } finally {
        unsub();
      }
      const noAccount = emitted.find((rec) => rec.data?.code === "im.no_account");
      expect(noAccount).toBeDefined();
      expect(JSON.stringify(noAccount?.data ?? {})).not.toContain("hello");
    } finally { db.close(); }
  });

  it("bug ii: an account-scoped DM goes only through that account and only for its own agent", async () => {
    const db = createClient({ url: ":memory:" });
    try {
      await migrateGatewayStore(db);
      await applyGatewayDurableTestSchema(db);
      await createImAccount(db, { accountId: "acct_nimbus", adapter: "slack", provider: "slack", agentId: "a_nimbus", agentName: "nimbus" });
      await db.execute("INSERT INTO gateway_transport_lane_bindings VALUES ('slack','D_owner','dm','x_owner',1,'acct_nimbus')");
      await projectedMessage(db, "m_nimbus_dm", { fromAgentId: "a_nimbus", provenance: { from: "nimbus", kind: "agent" } });
      await projectedMessage(db, "m_ben_dm", { fromAgentId: "a_ben", provenance: { from: "ben", kind: "agent" } });
      await expect(enqueueObligationsForMessage(db, message("m_nimbus_dm", "dm", "x_owner"))).resolves.toBe(1);
      await expect(enqueueObligationsForMessage(db, message("m_ben_dm", "dm", "x_owner"))).resolves.toBe(0);
      expect((await listPendingObligations(db, "slack", 256, "acct_nimbus")).map((row) => row.messageId))
        .toEqual(["m_nimbus_dm"]);
      expect(await listPendingObligations(db, "slack", 256)).toEqual([]);
    } finally { db.close(); }
  });
});

async function projectedMessage(
  db: Client,
  messageId: string,
  input: { fromAgentId?: string; provenance: Record<string, unknown>; metadata?: Record<string, unknown> },
) {
  await seedTestMessage(db, {
    messageId,
    kind: "thread",
    fromName: String(input.provenance.from ?? "x"),
    fromAgentId: input.fromAgentId ?? null,
    threadId: "t_projected",
    body: "hello",
    provenanceJson: JSON.stringify(input.provenance),
    metadataJson: JSON.stringify(input.metadata ?? {}),
    createdAt: 10,
  });
}

function message(messageId: string, kind: "thread" | "dm", laneName: string) {
  return {
    messageId,
    kind,
    toName: laneName,
    body: "hello",
    createdAt: 10,
  };
}
