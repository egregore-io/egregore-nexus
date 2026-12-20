// @vitest-environment node
import { mkdtemp, rm } from "node:fs/promises";
import { applyGatewayDurableTestSchema } from "@server/store/tests/durableTestSchema";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import type { Client } from "@libsql/client";
import { afterEach, describe, expect, it, vi } from "vitest";
import { getDmHistory, postMessage } from "@server/api/handlers";
import type { ApiDeps, CommandIntentSender, GatewayCallerIdentity } from "@server/api/http";
import { applyCanonicalProjection } from "@server/projection/apply";
import { canonicalDmHistory } from "@server/read/canonical";
import { GatewayChangeBus } from "@server/store/changeBus";
import { createGatewayStore } from "@server/store/client";
import { backfillOwnerPeerMessageIds, insertCanonicalMessage } from "@server/store/repos/messages";
import { Kind, Locality, Tier } from "@shared/types";
import { PeerBusBridge } from "./busBridge";
import { PeerLinkError, PeerLinkManager } from "./manager";
import { insertPeerLink, bindPeerDmDelivery, replacePeerRemoteAgents } from "./store";
import { DM_FAILURE_RPC, PeerDeliveryFailureReporter, failureReportId } from "./deliveryFailure";

const cleanups: Array<() => Promise<void>> = [];
afterEach(async () => { while (cleanups.length) await cleanups.pop()!(); });

async function fixture(name: string) {
  const folder = await mkdtemp(join(tmpdir(), "peer-failure-"));
  const url = pathToFileURL(join(folder, "gateway.sqlite")).href;
  let db = await createGatewayStore({ url });
  await applyGatewayDurableTestSchema(db);
  const manager = new PeerLinkManager({
    db: () => db, localNodeName: name, nexusHome: folder, machineIdReader: () => `machine-${folder}`,
  });
  const link = await insertPeerLink(db, {
    node: "remote", direction: "outbound", approvalState: "approved", mode: "talk",
    token: "test-only-link-token", remoteNodeId: "12345678-1234-5234-9234-123456789abc",
  });
  const effects = new Map<string, { messageId: string }>();
  const committedRequests = new Map<string, string>();
  const submissions: Array<{ request: Record<string, unknown>; caller?: GatewayCallerIdentity }> = [];
  let failNextCommitAck = false;
  const commands: CommandIntentSender = {
    async submit<T>(kind: string, raw: unknown, caller?: GatewayCallerIdentity, options?: { idempotencyKey?: string }): Promise<T> {
      const key = options?.idempotencyKey ?? "missing";
      const canonical = JSON.stringify({
        kind,
        project: caller?.project,
        name: caller?.name,
        sessionId: caller?.sessionId,
        runtimeId: caller?.runtimeId,
        principalId: caller?.principalId,
        agentId: caller?.agentId,
        kindEntity: caller?.kind,
        tier: caller?.tier,
        access: caller?.access,
        request: raw,
      });
      submissions.push({ request: raw as Record<string, unknown>, caller });
      const prior = committedRequests.get(key);
      if (prior !== undefined) {
        if (prior !== canonical) {
          throw new Error("idempotency key already belongs to a different command request");
        }
        return effects.get(key) as T;
      }
      committedRequests.set(key, canonical);
      effects.set(key, { messageId: `notification-${effects.size}` });
      const receipt = effects.get(key) as T;
      if (failNextCommitAck) {
        failNextCommitAck = false;
        throw new Error("simulated lost ACK after commit");
      }
      return receipt;
    },
  };
  const reporter = new PeerDeliveryFailureReporter({ db: () => db, manager, commands, localOperatorName: () => "operator" });
  cleanups.push(async () => { reporter.stop(); await manager.stop(); db.close(); await rm(folder, { recursive: true, force: true }); });
  return {
    get db() { return db; }, manager, link, reporter, effects, committedRequests, submissions,
    dropNextCommandAck() { failNextCommitAck = true; },
    async reopen() { db.close(); db = await createGatewayStore({ url }); },
    ctx: { peerNode: "remote", linkMode: "talk" as const, linkGeneration: link.generation },
  };
}

function report(generation = 1, attempt = 1) {
  const fields = {
    deliveryId: "dm-original", remoteMessageId: "m-committed-at-receiver", failedRecipientAgentId: "a-receiver",
    originGeneration: generation, attempt, errorCode: "receiver_delivery_failed" as const,
  };
  return { ...fields, reportId: failureReportId(fields) };
}

async function origin(f: Awaited<ReturnType<typeof fixture>>, human = false) {
  await insertCanonicalMessage(f.db, {
    messageId: "m-original", kind: "dm", fromName: human ? "operator" : "sender",
    ...(human ? {} : { fromAgentId: "a-original-sender" }), toName: "receiver@remote", toAgentId: "a-receiver",
    body: "original payload", createdAt: 1,
    provenance: { kind: human ? Kind.Human : Kind.Agent, locality: Locality.Local,
      peer: { peerLinkId: f.link.linkId, peerNodeId: f.link.remoteNodeId, peerLinkGeneration: f.link.generation,
        deliveryId: "dm-original", remoteMessageId: "m-committed-at-receiver" } },
  });
  await f.db.execute({
    sql: `INSERT INTO gateway_peer_dm_deliveries (origin_node,delivery_id,caller_key,peer_node,target_name,target_agent_id,remote_message_id,local_message_id,created_at)
      VALUES ('local','dm-original','a-original-sender','remote','receiver','a-receiver','m-committed-at-receiver','m-original',1)`, args: [],
  });
}

async function settlement(f: Awaited<ReturnType<typeof fixture>>, state = "error", seq = 1) {
  return applyCanonicalProjection(f.db, {
    version: 1, daemonEpoch: "receiver-epoch", seq, eventId: `settled-${seq}`, occurredAt: seq,
    kind: "delivery.settled", payload: { messageId: "m-committed-at-receiver", recipientAgentId: "a-receiver",
      recipientSessionId: "s-receiver", attempt: 1, state, errorCode: "provider_error",
      errorReason: "PRIVATE_PROVIDER_DETAIL_DO_NOT_FORWARD", failedAt: seq },
  });
}

async function inbound(f: Awaited<ReturnType<typeof fixture>>) {
  await f.db.execute({
    sql: `INSERT INTO gateway_peer_messages (message_id,kind,to_agent_id,body,provenance_json,metadata_json,created_at)
      VALUES ('m-committed-at-receiver','dm','a-receiver','original payload','{}',?,1)`,
    args: [JSON.stringify({ peer: { originLinkId: f.link.linkId, originNodeId: f.link.remoteNodeId,
      originLinkGeneration: f.link.generation, originGeneration: 1, deliveryId: "dm-original" } })],
  });
}

describe("committed peer DM receiver failure", () => {
  it("commits a durable, sanitized report with the error projection; restart and replay retain one report", async () => {
    const f = await fixture("receiver"); await inbound(f);
    await settlement(f);
    await f.reopen();
    await settlement(f); // projection replay, not a second failure effect
    const rows = await f.db.execute("SELECT * FROM gateway_peer_delivery_failures");
    expect(rows.rows).toHaveLength(1);
    expect(JSON.parse(String(rows.rows[0]!.report_json))).toEqual(report());
    expect(String(rows.rows[0]!.report_json)).not.toContain("PRIVATE_PROVIDER");
    expect((await f.db.execute("SELECT body FROM gateway_peer_messages")).rows[0]!.body).toBe("original payload");
  });

  it("rolls back the settlement and projection cursor if durable report admission fails", async () => {
    const f = await fixture("receiver"); await inbound(f);
    await f.db.execute("CREATE TRIGGER refuse_report BEFORE INSERT ON gateway_peer_delivery_failures BEGIN SELECT RAISE(ABORT, 'held admission'); END");
    await expect(settlement(f)).rejects.toThrow();
    expect((await f.db.execute("SELECT * FROM gateway_projection_cursors")).rows).toHaveLength(0);
    expect((await f.db.execute("SELECT * FROM gateway_peer_delivery_failures")).rows).toHaveLength(0);
    await f.db.execute("DROP TRIGGER refuse_report");
    await settlement(f);
    expect((await f.db.execute("SELECT * FROM gateway_peer_delivery_failures")).rows).toHaveLength(1);
  });

  it("does not report success, local messages, notification failures or recipient mismatches", async () => {
    const f = await fixture("receiver"); await inbound(f);
    await settlement(f, "delivered");
    await f.db.execute("UPDATE gateway_peer_messages SET kind = 'notification'");
    await settlement(f, "error", 2);
    await f.db.execute("UPDATE gateway_peer_messages SET kind = 'dm', to_agent_id = 'replacement'");
    await settlement(f, "error", 3);
    expect((await f.db.execute("SELECT * FROM gateway_peer_delivery_failures")).rows).toHaveLength(0);
  });

  it("waits for original receipt instead of inventing acceptance, then notifies the exact agent once by stable key", async () => {
    const f = await fixture("origin");
    await expect(f.reporter.receive(report(), f.ctx)).rejects.toMatchObject({ code: "receipt_pending" });
    expect(f.effects.size).toBe(0);
    await origin(f);
    const first = await f.reporter.receive(report(), f.ctx);
    await f.reopen();
    expect(await f.reporter.receive(report(), f.ctx)).toEqual(first);
    expect(f.effects.size).toBe(1);
    const { caller, request } = f.submissions[0]!;
    expect(request.target).toEqual({ kind: "agent", agentId: "a-original-sender" });
    expect(caller).toMatchObject({ kind: Kind.Notification, locality: Locality.Trusted, tier: Tier.Agent, access: "peer-delivery" });
    expect(caller?.agentId).toBeUndefined();
    expect(JSON.parse(String(request.body))).toMatchObject({ localMessageId: "m-original", remoteMessageId: report().remoteMessageId });
    expect((await f.db.execute("SELECT remote_message_id FROM gateway_peer_dm_deliveries")).rows[0]!.remote_message_id).toBe(report().remoteMessageId);
  });

  it("rejects wrong message, failed recipient, generation and replacement link proofs", async () => {
    const f = await fixture("origin"); await origin(f);
    for (const change of [{ remoteMessageId: "other" }, { failedRecipientAgentId: "same-name-replacement" }, { originGeneration: 2 }]) {
      const r = { ...report(), ...change }; r.reportId = failureReportId(r);
      await expect(f.reporter.receive(r, f.ctx)).rejects.toBeInstanceOf(PeerLinkError);
    }
    await f.db.execute("UPDATE gateway_peer_links SET link_id = 'replacement-link'");
    await expect(f.reporter.receive(report(), f.ctx)).rejects.toMatchObject({ code: "receipt_pending" });
    expect(f.effects.size).toBe(0);
  });

  it("keeps operator mail out of agent name resolution and gives duplicate reports one canonical notice", async () => {
    const f = await fixture("origin"); await origin(f, true);
    const first = await f.reporter.receive(report(), f.ctx);
    expect(await f.reporter.receive(report(), f.ctx)).toEqual(first);
    expect(f.submissions).toHaveLength(0);
    const notices = await f.db.execute("SELECT * FROM gateway_peer_messages WHERE from_name = 'peer.delivery.failure'");
    expect(notices.rows).toHaveLength(1);
    expect(notices.rows[0]!.to_agent_id).toBeNull();
    expect(JSON.parse(String(notices.rows[0]!.provenance_json)).kind).toBe(Kind.Notification);
  });

  it("a legitimate failure notice survives binding the original owner's durable identity", async () => {
    const f = await fixture("origin");
    await origin(f, true);
    await applyCanonicalProjection(f.db, {
      version: 1,
      daemonEpoch: "owner-upgrade",
      seq: 1,
      eventId: "owner-identity-1",
      occurredAt: 2,
      kind: "identity.upserted",
      payload: {
        agentId: "h_owner", name: "operator", kind: "local.human", project: "default",
        role: "owner", tier: "admin",
      },
    });
    const result = await f.reporter.receive(report(), f.ctx);
    expect(result.ok).toBe(true);
    expect(f.submissions).toHaveLength(0);
    const notices = await f.db.execute("SELECT * FROM gateway_peer_messages WHERE from_name = 'peer.delivery.failure'");
    expect(notices.rows).toHaveLength(1);
  });

  it("re-review: the same verified owner sees a committed peer failure on the phone under a different display name", async () => {
    const f = await fixture("origin");
    await origin(f, true);
    await f.db.execute(
      `INSERT OR REPLACE INTO identities_directory_v1 (agent_id, name, tier, status, active_session_id, updated_at)
       VALUES ('h_owner', 'Owner', 'admin', 'online', NULL, 2)`,
    );
    await f.db.execute(
      `INSERT OR REPLACE INTO identities_metadata_v1 (agent_id, metadata_json, revision, updated_at)
       VALUES ('h_owner', '{"kind":"local.human","role":"owner"}', 1, 2)`,
    );
    await applyCanonicalProjection(f.db, {
      version: 1, daemonEpoch: "owner-upgrade", seq: 1, eventId: "owner-renamed",
      occurredAt: 2, kind: "identity.upserted",
      payload: {
        agentId: "h_owner", name: "Owner", kind: "local.human", project: "default",
        role: "owner", tier: "admin",
      },
    });
    await backfillOwnerPeerMessageIds(f.db, "h_owner");
    const receipt = await f.reporter.receive(report(), f.ctx);
    expect(receipt.ok).toBe(true);
    expect(f.submissions).toHaveLength(0);

    const desktop = await canonicalDmHistory(f.db, "receiver@remote", "operator", {
      limit: 20, callerAgentId: "h_owner", includeOperatorFailureNotices: true,
    });
    expect(desktop.rows.map((row) => row.messageId)).toEqual(["m-original", receipt.messageId]);

    const caller: GatewayCallerIdentity = {
      id: "owner:dev_phone", name: "Owner", project: "default", kind: Kind.Human,
      locality: Locality.External, access: "owner", principalId: "owner:dev_phone", tier: Tier.Admin,
      credentialFacet: "device", sessionLocality: "remote", sessionId: "dvs_phone", runtimeId: "dvs_phone",
      scopes: ["message:read"],
      ownerSession: {
        deviceId: "dev_phone", sessionId: "dvs_phone", keyEpoch: 1, policyRevision: 1,
        expiresAt: Date.now() + 60_000, idleTimeoutMs: 60_000, ownerName: "Owner",
      },
    };
    const phone = await getDmHistory({
      deps: { canonicalDb: async () => f.db } as unknown as ApiDeps,
      params: { name: "receiver@remote" },
      req: { method: "GET", path: "/api/v1/dms/receiver@remote/history", query: {}, headers: {}, caller },
    });
    expect(phone.status).toBe(200);
    expect((phone.body as Array<{ messageId: string }>).map((row) => row.messageId))
      .toEqual(["m-original", receipt.messageId]);
  });

  it.each([
    ["desktop", false], ["phone", false], ["phone (destination committed; ACK lost)", true],
  ] as const)("a new peer DM from the verified %s owner has a phone-visible failure notice", async (source, ackLost) => {
    const f = await fixture("origin");
    await f.db.execute(
      `INSERT OR REPLACE INTO identities_directory_v1 (agent_id, name, tier, status, active_session_id, updated_at)
       VALUES ('h_owner', 'Owner', 'admin', 'online', NULL, 2)`,
    );
    await f.db.execute(
      `INSERT OR REPLACE INTO identities_metadata_v1 (agent_id, metadata_json, revision, updated_at)
       VALUES ('h_owner', '{"kind":"local.human","role":"owner"}', 1, 2)`,
    );
    await applyCanonicalProjection(f.db, {
      version: 1, daemonEpoch: "owner-before-send", seq: 1, eventId: "owner-before-send",
      occurredAt: 2, kind: "identity.upserted",
      payload: { agentId: "h_owner", name: "Owner", kind: "local.human", project: "default", role: "owner", tier: "admin" },
    });
    await replacePeerRemoteAgents(f.db, "remote", [{
      agentId: "a-receiver", name: "receiver", harness: "claude", mode: "headed",
      presence: "online", active: true, startedAt: 10, updatedAt: 10,
    }], { now: 10 });
    const phone: GatewayCallerIdentity = {
      id: "owner:dev_phone", name: "Owner", project: "default", kind: Kind.Human, locality: Locality.External,
      access: "owner", principalId: "owner:dev_phone", tier: Tier.Admin, credentialFacet: "device",
      sessionLocality: "remote", sessionId: "dvs_phone", runtimeId: "dvs_phone", scopes: ["message:read", "message:send"],
      ownerSession: { deviceId: "dev_phone", sessionId: "dvs_phone", keyEpoch: 1, policyRevision: 1,
        expiresAt: Date.now() + 60_000, idleTimeoutMs: 60_000, ownerName: "Owner" },
    };
    const desktop: GatewayCallerIdentity = {
      id: "local-operator", name: "operator", project: "default", kind: Kind.Human, locality: Locality.Local,
      tier: Tier.Admin, sessionId: "local-operator", runtimeId: "local-operator", scopes: ["message:read", "message:send"],
    };
    vi.spyOn(f.manager, "isPeerConnected").mockReturnValue(true);
    if (ackLost) vi.spyOn(f.manager, "ensurePeerHealthyOrRecover").mockResolvedValue(false);
    const outgoing = vi.spyOn(f.manager, "callRpcForGeneration")
      .mockImplementation(async <T>() => {
        if (ackLost) throw new PeerLinkError("peer_timeout", "fixture lost the destination ACK", 504);
        return { ok: true, messageId: "m-committed-at-receiver" } as T;
      });
    const bridge = new PeerBusBridge({
      db: () => f.db, manager: f.manager, localOperatorName: () => "operator",
      commands: { async submit() { throw new Error("confirmed peer send must not submit locally"); } },
    });
    const deps = { canonicalDb: async () => f.db, peerBus: () => bridge } as unknown as ApiDeps;
    const sent = await postMessage({
      deps, params: {},
      req: { method: "POST", path: "/api/v1/messages", query: {}, headers: {},
        caller: source === "desktop" ? desktop : phone,
        body: { to: { verb: "dm", name: "receiver@remote" }, body: "fixture message" },
      },
    });
    expect(sent.status).toBe(ackLost ? 504 : 201);
    if (ackLost) {
      expect(sent.body).toMatchObject({ error: { code: "peer_delivery_uncertain" } });
      const bindings = await f.db.execute("SELECT sender_agent_id, remote_message_id FROM gateway_peer_dm_deliveries");
      expect(bindings.rows).toHaveLength(1);
      expect(bindings.rows[0]).toMatchObject({ sender_agent_id: "h_owner", remote_message_id: null });
      expect((await f.db.execute("SELECT message_id FROM gateway_peer_messages")).rows).toHaveLength(0);
    }
    expect(outgoing).toHaveBeenCalledTimes(1);
    const { deliveryId } = outgoing.mock.calls[0]![3] as { deliveryId: string };
    expect(deliveryId).toBeTruthy();
    const fields = { ...report(f.link.generation), deliveryId };
    const receipt = await f.reporter.receive({ ...fields, reportId: failureReportId(fields) }, f.ctx);
    expect(receipt.ok).toBe(true);
    if (ackLost) {
      expect(await f.reporter.receive({ ...fields, reportId: failureReportId(fields) }, f.ctx)).toEqual(receipt);
      expect(outgoing).toHaveBeenCalledTimes(1);
    }
    const result = await getDmHistory({
      deps, params: { name: "receiver@remote" },
      req: { method: "GET", path: "/api/v1/dms/receiver@remote/history", query: {}, headers: {}, caller: phone },
    });
    expect(result.status).toBe(200);
    expect((result.body as Array<{ messageId: string }>).map(row => row.messageId))
      .toContain(receipt.messageId);
  });

  it("retains a lost report ACK and resends only the same report, never the original DM", async () => {
    const receiver = await fixture("receiver"); await inbound(receiver); await settlement(receiver);
    const sender = await fixture("origin"); await origin(sender);
    let dropped = false;
    const rpc = vi.spyOn(receiver.manager, "callRpcForGeneration").mockImplementation(async <T>(_node: string, _gen: number, method: string, raw: unknown) => {
      expect(method).toBe(DM_FAILURE_RPC);
      const ack = await sender.reporter.receive(raw, sender.ctx);
      if (!dropped) { dropped = true; throw new PeerLinkError("peer_timeout", "test lost report ACK", 504); }
      return ack as T;
    });
    receiver.reporter.start();
    await vi.waitFor(() => expect(sender.effects.size).toBe(1));
    await vi.waitFor(async () => { await receiver.reporter.flush(); expect(rpc.mock.calls.length).toBeGreaterThanOrEqual(2); });
    await vi.waitFor(async () => expect((await receiver.db.execute("SELECT state FROM gateway_peer_delivery_failures")).rows[0]!.state).toBe("done"));
    receiver.reporter.stop();
    expect(sender.effects.size).toBe(1);
    expect(rpc.mock.calls.every((call) => JSON.stringify(call[3]) === JSON.stringify(rpc.mock.calls[0]![3]))).toBe(true);
    expect((await receiver.db.execute("SELECT COUNT(*) AS n FROM gateway_peer_messages")).rows[0]!.n).toBe(1);
  });

  it("reconciles uncertain-receipt delivery failure when remote_message_id is NULL using strict bound provenance, stays idempotent, and rejects conflicts", async () => {
    const f = await fixture("origin");
    await bindPeerDmDelivery(f.db, {
      originNode: "origin",
      deliveryId: "dm-original",
      callerKey: "a-original-sender",
      peerNode: "remote",
      targetName: "receiver",
      targetAgentId: "a-receiver",
      localMessageId: "m-uncertain-origin",
      peerLinkId: f.link.linkId,
      peerNodeId: f.link.remoteNodeId,
      peerLinkGeneration: f.link.generation,
      senderAgentId: "a-original-sender",
      senderName: "sender",
      senderKind: Kind.Agent,
      senderLocality: Locality.Local,
      now: 1,
    });
    // No bus_messages row exists and remote_message_id is NULL (504 peer_delivery_uncertain path).
    expect((await f.db.execute("SELECT COUNT(*) AS n FROM gateway_peer_messages")).rows[0]!.n).toBe(0);

    // Wrong recipient, wrong generation, or wrong link must still fail closed.
    for (const change of [{ failedRecipientAgentId: "same-name-replacement" }, { originGeneration: 2 }]) {
      const bad = { ...report(), ...change };
      bad.reportId = failureReportId(bad);
      await expect(f.reporter.receive(bad, f.ctx)).rejects.toBeInstanceOf(PeerLinkError);
    }
    expect(f.effects.size).toBe(0);

    // Valid provenance reconciles, binds remote_message_id, and notifies original sender once.
    const first = await f.reporter.receive(report(), f.ctx);
    expect(f.effects.size).toBe(1);
    const { request } = f.submissions[0]!;
    expect(request.target).toEqual({ kind: "agent", agentId: "a-original-sender" });
    const parsedBody = JSON.parse(String(request.body));
    expect(parsedBody).toMatchObject({
      localMessageId: "m-uncertain-origin",
      remoteMessageId: report().remoteMessageId,
    });
    expect(parsedBody).not.toHaveProperty("uncertainReceipt");
    expect((await f.db.execute("SELECT remote_message_id FROM gateway_peer_dm_deliveries WHERE delivery_id = 'dm-original'")).rows[0]!.remote_message_id)
      .toBe(report().remoteMessageId);

    // Replay of the exact same failure report is idempotent.
    await f.reopen();
    expect(await f.reporter.receive(report(), f.ctx)).toEqual(first);
    expect(f.effects.size).toBe(1);

    // Conflicting remoteMessageId after uncertain-receipt binding must fail closed (409).
    const conflicting = { ...report(), remoteMessageId: "m-conflicting" };
    conflicting.reportId = failureReportId(conflicting);
    await expect(f.reporter.receive(conflicting, f.ctx)).rejects.toMatchObject({
      code: "dm_receipt_mismatch",
      status: 409,
    });
    expect(f.effects.size).toBe(1);
  });

  it("reconciles uncertain-receipt delivery failure for local operator senders without duplicate notices", async () => {
    const f = await fixture("origin");
    await bindPeerDmDelivery(f.db, {
      originNode: "origin",
      deliveryId: "dm-original",
      callerKey: "local-operator",
      peerNode: "remote",
      targetName: "receiver",
      targetAgentId: "a-receiver",
      localMessageId: "m-uncertain-operator",
      peerLinkId: f.link.linkId,
      peerNodeId: f.link.remoteNodeId,
      peerLinkGeneration: f.link.generation,
      senderName: "operator",
      senderKind: Kind.Human,
      senderLocality: Locality.Local,
      now: 1,
    });

    const first = await f.reporter.receive(report(), f.ctx);
    expect(await f.reporter.receive(report(), f.ctx)).toEqual(first);
    expect(f.submissions).toHaveLength(0);
    const notices = await f.db.execute("SELECT * FROM gateway_peer_messages WHERE from_name = 'peer.delivery.failure'");
    expect(notices.rows).toHaveLength(1);
    const noticeBody = JSON.parse(String(notices.rows[0]!.body));
    expect(noticeBody).toMatchObject({
      localMessageId: "m-uncertain-operator",
      remoteMessageId: report().remoteMessageId,
      operatorName: "operator",
    });
    expect(noticeBody).not.toHaveProperty("uncertainReceipt");
  });

  it("keeps notification request_json byte-for-byte invariant when first receive precedes bus_messages and replay follows origin history commit", async () => {
    const f = await fixture("origin");
    await bindPeerDmDelivery(f.db, {
      originNode: "origin",
      deliveryId: "dm-original",
      callerKey: "a-original-sender",
      peerNode: "remote",
      targetName: "receiver",
      targetAgentId: "a-receiver",
      localMessageId: "m-original",
      peerLinkId: f.link.linkId,
      peerNodeId: f.link.remoteNodeId,
      peerLinkGeneration: f.link.generation,
      senderAgentId: "a-original-sender",
      senderName: "sender",
      senderKind: Kind.Agent,
      senderLocality: Locality.Local,
      now: 1,
    });

    // (a) Receive failure report with NO bus_messages row -> first commands.submit commits under
    //     peer-delivery:<reportId>, then simulate lost RPC/IPC ACK after commit.
    f.dropNextCommandAck();
    await expect(f.reporter.receive(report(), f.ctx)).rejects.toThrow("simulated lost ACK after commit");
    expect(f.effects.size).toBe(1);
    expect(f.committedRequests.size).toBe(1);
    expect((await f.db.execute("SELECT COUNT(*) AS n FROM gateway_peer_messages")).rows[0]!.n).toBe(0);

    // (b) Original DM ACK commits canonical origin bus_messages row.
    await insertCanonicalMessage(f.db, {
      messageId: "m-original",
      kind: "dm",
      fromName: "sender",
      fromAgentId: "a-original-sender",
      toName: "receiver@remote",
      toAgentId: "a-receiver",
      body: "original payload",
      createdAt: 1,
      provenance: {
        kind: Kind.Agent,
        locality: Locality.Local,
        peer: {
          peerLinkId: f.link.linkId,
          peerNodeId: f.link.remoteNodeId,
          peerLinkGeneration: f.link.generation,
          deliveryId: "dm-original",
          remoteMessageId: "m-committed-at-receiver",
        },
      },
    });
    expect((await f.db.execute("SELECT COUNT(*) AS n FROM gateway_peer_messages")).rows[0]!.n).toBe(1);

    // (c) Reopen & replay the exact same failure report -> identical request_json, zero mismatch error, one notification.
    await f.reopen();
    const recovered = await f.reporter.receive(report(), f.ctx);
    expect(recovered).toEqual({ ok: true, messageId: "notification-0" });
    expect(f.effects.size).toBe(1);
    expect(f.submissions).toHaveLength(2);
    expect(JSON.stringify(f.submissions[0]!.request)).toBe(JSON.stringify(f.submissions[1]!.request));
  });

  it("surfaces operator post-commit peer delivery failures in the exact remote DM history with changeBus wakes while isolating replacements and agents", async () => {
    const f = await fixture("origin");
    const changeBus = new GatewayChangeBus();
    const publishedKeys: string[] = [];
    const unsub1 = changeBus.subscribe("dm:a-receiver", () => publishedKeys.push("dm:a-receiver"));
    const unsub2 = changeBus.subscribe("dm-name:receiver@remote", () => publishedKeys.push("dm-name:receiver@remote"));
    const reporter = new PeerDeliveryFailureReporter({
      db: () => f.db,
      manager: f.manager,
      commands: { async submit() { throw new Error("unexpected agent submit"); } },
      localOperatorName: () => "operator",
      changeBus,
    });

    await replacePeerRemoteAgents(f.db, "remote", [{
      agentId: "a-receiver",
      name: "receiver",
      harness: "claude",
      mode: "headed",
      presence: "online",
      active: true,
      startedAt: 10,
      updatedAt: 10,
    }], { now: 10 });
    await insertCanonicalMessage(f.db, {
      messageId: "m-original-op",
      kind: "dm",
      fromName: "operator",
      toName: "receiver@remote",
      toAgentId: "a-receiver",
      body: "hello remote",
      createdAt: 100,
      provenance: {
        kind: Kind.Human,
        locality: Locality.Local,
        peer: {
          peerLinkId: f.link.linkId,
          peerNodeId: f.link.remoteNodeId,
          peerLinkGeneration: f.link.generation,
          deliveryId: "dm-original",
          remoteMessageId: "m-committed-at-receiver",
        },
      },
    });
    await bindPeerDmDelivery(f.db, {
      originNode: "origin",
      deliveryId: "dm-original",
      callerKey: "local-operator",
      peerNode: "remote",
      targetName: "receiver",
      targetAgentId: "a-receiver",
      localMessageId: "m-original-op",
      peerLinkId: f.link.linkId,
      peerNodeId: f.link.remoteNodeId,
      peerLinkGeneration: f.link.generation,
      senderName: "operator",
      senderKind: Kind.Human,
      senderLocality: Locality.Local,
      now: 100,
    });
    await f.db.execute({
      sql: "UPDATE gateway_peer_dm_deliveries SET remote_message_id = ? WHERE delivery_id = ?",
      args: ["m-committed-at-receiver", "dm-original"],
    });

    const receipt = await reporter.receive(report(), f.ctx);
    expect(receipt.ok).toBe(true);
    expect(publishedKeys).toEqual(["dm:a-receiver", "dm-name:receiver@remote"]);
    unsub1();
    unsub2();

    // Operator reading DM history with receiver@remote sees BOTH the sent DM and the failure notice.
    const opHistory = await canonicalDmHistory(f.db, "receiver@remote", "operator", {
      limit: 20,
      includeOperatorFailureNotices: true,
    });
    expect(opHistory.rows.map((r) => r.messageId)).toEqual(["m-original-op", receipt.messageId]);
    expect(opHistory.rows[1]).toMatchObject({
      from: "peer.delivery.failure",
      fromKind: "notification",
      summary: "Committed peer DM: receiver delivery failed",
    });

    // An agent caller (even with alias "operator") MUST NOT see operator failure notices.
    const agentHistory = await canonicalDmHistory(f.db, "receiver@remote", "operator", {
      limit: 20,
      includeOperatorFailureNotices: false,
    });
    expect(agentHistory.rows.map((r) => r.messageId)).toEqual(["m-original-op"]);

    // Forged non-trusted / agent-sourced row claiming peer.delivery.failure MUST NOT surface.
    await insertCanonicalMessage(f.db, {
      messageId: "m-forged-failure",
      kind: "dm",
      fromName: "peer.delivery.failure",
      fromAgentId: "a-spoof",
      toName: "operator",
      body: JSON.stringify({ failedRecipientAgentId: "a-receiver" }),
      provenance: { from: "peer.delivery.failure", kind: Kind.Notification, locality: Locality.Trusted },
      metadata: { peerDeliveryFailure: { failedRecipientAgentId: "a-receiver", failedRecipientName: "receiver@remote" } },
      createdAt: 200,
    });
    const afterForge = await canonicalDmHistory(f.db, "receiver@remote", "operator", {
      limit: 20,
      includeOperatorFailureNotices: true,
    });
    expect(afterForge.rows.map((r) => r.messageId)).toEqual(["m-original-op", receipt.messageId]);

    // Legacy pre-upgrade operator failure notice (empty metadata_json, JSON body) also surfaces for exact agent.
    await insertCanonicalMessage(f.db, {
      messageId: "peer_failure_legacy",
      kind: "dm",
      fromName: "peer.delivery.failure",
      toName: "operator",
      summary: "Committed peer DM: receiver delivery failed",
      body: JSON.stringify({
        reportId: "legacy",
        localMessageId: "m-original-op",
        remoteMessageId: "m-committed-at-receiver",
        failedRecipientAgentId: "a-receiver",
        attempt: 1,
        errorCode: "receiver_delivery_failed",
        operatorName: "operator",
      }),
      provenance: { from: "peer.delivery.failure", kind: Kind.Notification, locality: Locality.Trusted },
      createdAt: 250,
    });
    const withLegacy = await canonicalDmHistory(f.db, "receiver@remote", "operator", {
      limit: 20,
      includeOperatorFailureNotices: true,
    });
    expect(withLegacy.rows.map((r) => r.messageId)).toEqual(["m-original-op", "peer_failure_legacy", receipt.messageId]);

    // Same-name replacement on remote host MUST NOT inherit old a-receiver failure notices.
    await replacePeerRemoteAgents(f.db, "remote", [{
      agentId: "a-receiver-replacement",
      name: "receiver",
      harness: "claude",
      mode: "headed",
      presence: "online",
      active: true,
      startedAt: 300,
      updatedAt: 300,
    }], { now: 300 });
    const replacementHistory = await canonicalDmHistory(f.db, "receiver@remote", "operator", {
      limit: 20,
      includeOperatorFailureNotices: true,
    });
    expect(replacementHistory.rows.map((r) => r.messageId)).toEqual(["m-original-op"]);
  });

  it("RED: enqueues, sends, and accepts pre-injection attempt=0 terminal failures (target_dead / target_unreachable)", async () => {
    const receiver = await fixture("receiver");
    await inbound(receiver);

    // Non-error settlements with attempt=0 (e.g. delivered/unknown) MUST still be ignored.
    await applyCanonicalProjection(receiver.db, {
      version: 1,
      daemonEpoch: "receiver-epoch",
      seq: 1,
      eventId: "settled-unknown-0",
      occurredAt: 1,
      kind: "delivery.settled",
      payload: {
        messageId: "m-committed-at-receiver",
        recipientAgentId: "a-receiver",
        recipientSessionId: "s-receiver",
        attempt: 0,
        state: "unknown",
        errorCode: "delivery_outcome_unknown",
        errorReason: "pre-inject unknown",
        failedAt: 1,
      },
    });
    expect((await receiver.db.execute("SELECT * FROM gateway_peer_delivery_failures")).rows).toHaveLength(0);

    // Pre-injection terminal failure (target_dead, attempt=0) MUST enqueue a sanitized failure report.
    await applyCanonicalProjection(receiver.db, {
      version: 1,
      daemonEpoch: "receiver-epoch",
      seq: 2,
      eventId: "settled-dead-0",
      occurredAt: 2,
      kind: "delivery.settled",
      payload: {
        messageId: "m-committed-at-receiver",
        recipientAgentId: "a-receiver",
        recipientSessionId: "s-receiver",
        attempt: 0,
        state: "error",
        errorCode: "target_dead",
        errorReason: "target is durably dead",
        failedAt: 2,
      },
    });
    const outboxRows = await receiver.db.execute("SELECT * FROM gateway_peer_delivery_failures");
    expect(outboxRows.rows).toHaveLength(1);
    const expectedReport = report(1, 0);
    expect(JSON.parse(String(outboxRows.rows[0]!.report_json))).toEqual(expectedReport);

    // Origin Gateway MUST accept attempt=0 and deliver the failure notice to the original sender.
    const sender = await fixture("origin");
    await origin(sender);
    vi.spyOn(receiver.manager, "callRpcForGeneration").mockImplementation(
      async <T>(_node: string, _gen: number, method: string, raw: unknown) => {
        expect(method).toBe(DM_FAILURE_RPC);
        return (await sender.reporter.receive(raw, sender.ctx)) as T;
      },
    );
    receiver.reporter.start();
    await vi.waitFor(() => expect(sender.effects.size).toBe(1));
    await vi.waitFor(async () =>
      expect((await receiver.db.execute("SELECT state FROM gateway_peer_delivery_failures")).rows[0]!.state).toBe("done"),
    );
    receiver.reporter.stop();
    expect(sender.submissions[0]!.request.target).toEqual({ kind: "agent", agentId: "a-original-sender" });
    expect(JSON.parse(String(sender.submissions[0]!.request.body))).toMatchObject({
      localMessageId: "m-original",
      remoteMessageId: expectedReport.remoteMessageId,
      attempt: 0,
      errorCode: "receiver_delivery_failed",
    });
  });

  it("RED: reconciles peer delivery failure when delivery.settled arrives before message.accepted", async () => {
    const receiver = await fixture("receiver");
    // Simulate EventLoop projecting delivery.settled before message.accepted materializes bus_messages.
    await applyCanonicalProjection(receiver.db, {
      version: 1,
      daemonEpoch: "receiver-epoch",
      seq: 1,
      eventId: "delivery:if_race:1:error",
      occurredAt: 10,
      kind: "delivery.settled",
      payload: {
        inFlightId: "if_race",
        messageId: "m-race-at-receiver",
        recipientAgentId: "a-receiver",
        recipientSessionId: "s-receiver",
        attempt: 1,
        state: "error",
        errorCode: "provider_error",
        errorReason: "PRIVATE_PROVIDER_DETAIL_DO_NOT_FORWARD",
        failedAt: 10,
      },
    });
    await applyCanonicalProjection(receiver.db, {
      version: 1,
      daemonEpoch: "receiver-epoch",
      seq: 2,
      eventId: "message:m-race-at-receiver",
      occurredAt: 11,
      kind: "message.accepted",
      payload: {
        messageId: "m-race-at-receiver",
        fromName: "sender@origin",
        toName: "receiver",
        toAgentId: "a-receiver",
        scope: "dm",
        body: "race payload",
        provenance: { from: "sender@origin", kind: "agent", locality: "trusted" },
        project: "default",
        createdAt: 11,
        metadata: {
          peer: {
            originLinkId: receiver.link.linkId,
            originNodeId: receiver.link.remoteNodeId,
            originLinkGeneration: receiver.link.generation,
            originGeneration: 1,
            deliveryId: "dm-race",
          },
        },
        mention: [],
      },
    });
    const rows = await receiver.db.execute("SELECT * FROM gateway_peer_delivery_failures");
    expect(rows.rows).toHaveLength(1);
    expect(JSON.parse(String(rows.rows[0]!.report_json))).toMatchObject({
      deliveryId: "dm-race",
      remoteMessageId: "m-race-at-receiver",
      failedRecipientAgentId: "a-receiver",
      attempt: 1,
      errorCode: "receiver_delivery_failed",
    });
  });

  it("ignores delivery_outcome_unknown during message.accepted reconciliation and never loops on Kind::Notification at attempt=0", async () => {
    const receiver = await fixture("receiver");
    // 1. Pre-existing unknown outcome must NOT enqueue a failure report when message.accepted arrives.
    await applyCanonicalProjection(receiver.db, {
      version: 1,
      daemonEpoch: "receiver-epoch",
      seq: 1,
      eventId: "delivery:if_unknown:0:unknown",
      occurredAt: 10,
      kind: "delivery.settled",
      payload: {
        inFlightId: "if_unknown",
        messageId: "m-unknown-race",
        recipientAgentId: "a-receiver",
        recipientSessionId: "s-receiver",
        attempt: 0,
        state: "unknown",
        errorCode: "delivery_outcome_unknown",
        errorReason: "outcome uncertain",
        failedAt: 10,
      },
    });
    await applyCanonicalProjection(receiver.db, {
      version: 1,
      daemonEpoch: "receiver-epoch",
      seq: 2,
      eventId: "message:m-unknown-race",
      occurredAt: 11,
      kind: "message.accepted",
      payload: {
        messageId: "m-unknown-race",
        fromName: "sender@origin",
        toName: "receiver",
        toAgentId: "a-receiver",
        scope: "dm",
        body: "unknown outcome payload",
        provenance: { from: "sender@origin", kind: "agent", locality: "trusted" },
        project: "default",
        createdAt: 11,
        metadata: {
          peer: {
            originLinkId: receiver.link.linkId,
            originNodeId: receiver.link.remoteNodeId,
            originLinkGeneration: receiver.link.generation,
            originGeneration: 1,
            deliveryId: "dm-unknown-race",
          },
        },
        mention: [],
      },
    });

    // 2. Anti-loop: a failed Kind::Notification DM at attempt=0 MUST NOT enqueue a peer failure report.
    await applyCanonicalProjection(receiver.db, {
      version: 1,
      daemonEpoch: "receiver-epoch",
      seq: 3,
      eventId: "message:m-notif-loop",
      occurredAt: 12,
      kind: "message.accepted",
      payload: {
        messageId: "m-notif-loop",
        fromName: "nexus",
        toName: "receiver",
        toAgentId: "a-receiver",
        scope: "dm",
        body: "Delivery failed notice",
        provenance: { from: "nexus", kind: "notification", locality: "trusted" },
        project: "default",
        createdAt: 12,
        metadata: {
          peer: {
            originLinkId: receiver.link.linkId,
            originNodeId: receiver.link.remoteNodeId,
            originLinkGeneration: receiver.link.generation,
            originGeneration: 1,
            deliveryId: "dm-notif-loop",
          },
        },
        mention: [],
      },
    });
    await applyCanonicalProjection(receiver.db, {
      version: 1,
      daemonEpoch: "receiver-epoch",
      seq: 4,
      eventId: "delivery:if_notif:0:error",
      occurredAt: 13,
      kind: "delivery.settled",
      payload: {
        inFlightId: "if_notif",
        messageId: "m-notif-loop",
        recipientAgentId: "a-receiver",
        recipientSessionId: "s-receiver",
        attempt: 0,
        state: "error",
        errorCode: "target_dead",
        errorReason: "target dead",
        failedAt: 13,
      },
    });

    expect((await receiver.db.execute("SELECT * FROM gateway_peer_delivery_failures")).rows).toHaveLength(0);
  });
});
