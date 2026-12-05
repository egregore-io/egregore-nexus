import { createHash } from "node:crypto";
import type { Client, Transaction } from "@libsql/client";
import type { CommandIntentSender, GatewayCallerIdentity } from "@server/api/http";
import type { GatewayChangeBus } from "@server/store/changeBus";
import { insertCanonicalMessage } from "@server/store/repos/messages";
import { Kind, Locality, Tier } from "@shared/types";
import { PeerLinkError, type PeerLinkManager, type PeerLinkRequestContext } from "./manager";
import { getPeerLink, getPeerLinkByLinkId } from "./store";

export const DM_FAILURE_RPC = "bus.dm.failure";
const SOURCE = "peer.delivery.failure";
const wakeups = new Set<() => void>();
export function wakePeerDeliveryFailures(): void { for (const wake of wakeups) wake(); }

interface FailureReport {
  reportId: string;
  deliveryId: string;
  remoteMessageId: string;
  failedRecipientAgentId: string;
  originGeneration: number;
  attempt: number;
  errorCode: "receiver_delivery_failed";
}
const text = (v: unknown): v is string => typeof v === "string" && v.length > 0 && v.length <= 256 && !/[\x00-\x1f\x7f]/.test(v);
const positive = (v: unknown): v is number => typeof v === "number" && Number.isSafeInteger(v) && v > 0 && v <= 1_000_000;
export function failureReportId(report: Omit<FailureReport, "reportId">): string {
  return createHash("sha256").update(JSON.stringify([
    report.deliveryId, report.remoteMessageId, report.failedRecipientAgentId,
    report.originGeneration, report.attempt, report.errorCode,
  ])).digest("hex");
}

/** Called inside the canonical delivery.settled transaction. Never copies provider error text. */
export async function enqueuePeerDeliveryFailure(tx: Transaction, payload: Record<string, unknown>, at: number): Promise<void> {
  if (payload.state !== "error" || !text(payload.messageId) || !text(payload.recipientAgentId) || !positive(payload.attempt)) return;
  const rows = await tx.execute({
    sql: "SELECT kind, to_agent_id, metadata_json FROM bus_messages WHERE message_id = ?",
    args: [payload.messageId],
  });
  const row = rows.rows[0];
  if (!row || row.kind !== "dm" || row.to_agent_id !== payload.recipientAgentId) return;
  const peer = JSON.parse(String(row.metadata_json ?? "{}"))?.peer;
  if (!peer || !text(peer.originLinkId) || !text(peer.originNodeId) || !text(peer.deliveryId) ||
      !positive(peer.originLinkGeneration) || !positive(peer.originGeneration)) return;
  const report: Omit<FailureReport, "reportId"> = {
    deliveryId: peer.deliveryId, remoteMessageId: payload.messageId,
    failedRecipientAgentId: payload.recipientAgentId, originGeneration: peer.originGeneration,
    attempt: payload.attempt, errorCode: "receiver_delivery_failed",
  };
  const reportId = failureReportId(report);
  // A full outbox backpressures projection ACKs instead of silently losing a failure.
  const capacity = await tx.execute("SELECT COUNT(*) AS n FROM peer_delivery_failures WHERE state = 'pending'");
  const existing = await tx.execute({ sql: "SELECT 1 FROM peer_delivery_failures WHERE report_id = ?", args: [reportId] });
  if (Number(capacity.rows[0]?.n) >= 4096 && existing.rows.length === 0) throw new Error("peer delivery failure outbox full");
  await tx.execute({
    sql: `INSERT OR IGNORE INTO peer_delivery_failures
      (report_id, link_id, node_id, generation, report_json, state, created_at) VALUES (?, ?, ?, ?, ?, 'pending', ?)`,
    args: [reportId, peer.originLinkId, peer.originNodeId, peer.originLinkGeneration, JSON.stringify({ ...report, reportId }), at],
  });
  await tx.execute(`DELETE FROM peer_delivery_failures WHERE state != 'pending' AND report_id NOT IN
    (SELECT report_id FROM peer_delivery_failures WHERE state != 'pending' ORDER BY created_at DESC LIMIT 4096)`);
}

export class PeerDeliveryFailureReporter {
  private timer?: ReturnType<typeof setInterval>;
  private running = false;
  private stopped = true;
  private unsubscribe?: () => void;
  private readonly wake = () => { void this.flush().catch(() => undefined); };
  constructor(private readonly deps: {
    db: () => Promise<Client> | Client;
    manager: Pick<PeerLinkManager, "registerRpcHandler" | "onPeerConnected" | "callRpcForGeneration" | "localNodeName">;
    commands: CommandIntentSender;
    localOperatorName: () => string;
    changeBus?: GatewayChangeBus;
  }) {}

  start(): void {
    if (!this.stopped) return;
    this.stopped = false;
    this.deps.manager.registerRpcHandler(DM_FAILURE_RPC, (params, ctx) => this.receive(params, ctx));
    this.unsubscribe = this.deps.manager.onPeerConnected(this.wake);
    wakeups.add(this.wake);
    this.timer = setInterval(this.wake, 5000);
    this.timer.unref?.();
    this.wake();
  }
  stop(): void {
    this.stopped = true;
    clearInterval(this.timer);
    this.unsubscribe?.();
    wakeups.delete(this.wake);
  }
  async flush(): Promise<void> {
    if (this.running || this.stopped) return;
    this.running = true;
    try {
      const db = await this.deps.db();
      const rows = await db.execute("SELECT * FROM peer_delivery_failures WHERE state = 'pending' ORDER BY last_attempt_at, created_at, report_id LIMIT 16");
      for (const row of rows.rows) {
        if (this.stopped) break;
        const link = await getPeerLinkByLinkId(db, String(row.link_id));
        if (!link || link.remoteNodeId !== row.node_id || link.generation !== Number(row.generation) || link.approvalState !== "approved") {
          await db.execute({ sql: "UPDATE peer_delivery_failures SET state = 'superseded' WHERE report_id = ?", args: [String(row.report_id)] });
          continue;
        }
        try {
          // Round-robin pending failures; an unavailable sender cannot starve newer reports.
          await db.execute({ sql: "UPDATE peer_delivery_failures SET last_attempt_at = ? WHERE report_id = ?", args: [Date.now(), String(row.report_id)] });
          if (this.stopped) break;
          const receipt = await this.deps.manager.callRpcForGeneration<{ ok?: boolean; messageId?: string }>(
            link.node, link.generation, DM_FAILURE_RPC, JSON.parse(String(row.report_json)), 3000,
          );
          if (receipt.ok === true && text(receipt.messageId)) {
            await db.execute({ sql: "UPDATE peer_delivery_failures SET state = 'done' WHERE report_id = ?", args: [String(row.report_id)] });
          }
        } catch {
          // Missing origin receipt, disconnect and lost report ACK all retain the SAME report.
        }
      }
    } finally { this.running = false; }
  }

  async receive(raw: unknown, ctx: PeerLinkRequestContext): Promise<{ ok: true; messageId: string }> {
    const report = raw as Partial<FailureReport> | null;
    if (!report || !text(report.deliveryId) || !text(report.remoteMessageId) || !text(report.failedRecipientAgentId) ||
        !positive(report.attempt) || !positive(report.originGeneration) || report.errorCode !== "receiver_delivery_failed" ||
        report.reportId !== failureReportId(report as FailureReport)) {
      throw new PeerLinkError("bad_request", "invalid delivery failure report", 400);
    }
    const db = await this.deps.db();
    const link = await getPeerLink(db, ctx.peerNode);
    if (!link || link.approvalState !== "approved" || link.generation !== ctx.linkGeneration || link.generation !== report.originGeneration) {
      throw new PeerLinkError("forbidden", "delivery failure link changed", 403);
    }
    const rows = await db.execute({
      sql: `SELECT d.local_message_id, d.target_agent_id, d.caller_key, m.to_agent_id, m.from_agent_id, m.from_name, m.provenance_json
        FROM peer_dm_deliveries d JOIN bus_messages m ON m.message_id = d.local_message_id
        WHERE d.delivery_id = ? AND d.remote_message_id = ? AND m.kind = 'dm'`,
      args: [report.deliveryId, report.remoteMessageId],
    });
    const row = rows.rows.find((r) => {
      const peer = JSON.parse(String(r.provenance_json))?.peer;
      return peer?.peerLinkId === link.linkId && peer?.peerNodeId === link.remoteNodeId &&
        peer?.peerLinkGeneration === link.generation && peer?.deliveryId === report.deliveryId &&
        peer?.remoteMessageId === report.remoteMessageId && r.target_agent_id === report.failedRecipientAgentId &&
        r.to_agent_id === report.failedRecipientAgentId;
    });
    if (!row) throw new PeerLinkError("receipt_pending", "original committed DM receipt unavailable", 409);
    const provenance = JSON.parse(String(row.provenance_json));
    const agentId = typeof row.from_agent_id === "string" ? row.from_agent_id : undefined;
    if (agentId && (row.caller_key !== agentId || provenance.kind !== Kind.Agent || provenance.locality !== Locality.Local)) {
      throw new PeerLinkError("forbidden", "original sender is not a local agent", 403);
    }
    const operator = !agentId && row.from_name === this.deps.localOperatorName() &&
      provenance.kind === Kind.Human && provenance.locality === Locality.Local;
    if (!agentId && !operator) throw new PeerLinkError("forbidden", "original sender is not a local notification target", 403);
    const id = `peer-delivery:${link.linkId}:${report.reportId}`;
    const caller: GatewayCallerIdentity = {
      name: SOURCE, project: "default", kind: Kind.Notification, locality: Locality.Trusted,
      tier: Tier.Agent, access: "peer-delivery", sessionId: id, runtimeId: id, principalId: id,
    };
    const idempotencyKey = `peer-delivery:${report.reportId}`;
    const current = await getPeerLinkByLinkId(db, link.linkId);
    if (!current || current.generation !== link.generation || current.remoteNodeId !== link.remoteNodeId || current.approvalState !== "approved") {
      throw new PeerLinkError("forbidden", "delivery failure link changed", 403);
    }
    const body = JSON.stringify({
        reportId: report.reportId, localMessageId: String(row.local_message_id), remoteMessageId: report.remoteMessageId,
        failedRecipientAgentId: report.failedRecipientAgentId, attempt: report.attempt,
        errorCode: report.errorCode, ...(agentId ? { senderAgentId: agentId } : { operatorName: this.deps.localOperatorName() }),
    });
    if (!agentId) {
      // The local operator sink is disjoint from agent name resolution, just like inbound
      // operator mail. Never let an agent acquiring that alias receive an old human notice.
      const messageId = `peer_failure_${report.reportId}`;
      await insertCanonicalMessage(db, {
        messageId, kind: "dm", fromName: SOURCE, toName: this.deps.localOperatorName(),
        body, summary: "Committed peer DM: receiver delivery failed",
        provenance: { from: SOURCE, kind: Kind.Notification, locality: Locality.Trusted },
        createdAt: Date.now(),
      }, this.deps.changeBus);
      return { ok: true, messageId };
    }
    const receipt = await this.deps.commands.submit<{ messageId?: string }>("notification.send", {
      target: { kind: "agent", agentId }, source: SOURCE, idempotencyKey, body,
    }, caller, { idempotencyKey });
    if (!text(receipt?.messageId)) throw new PeerLinkError("receipt_pending", "notification receipt unavailable", 503);
    return { ok: true, messageId: receipt.messageId };
  }
}
