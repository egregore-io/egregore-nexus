import { createHash } from "node:crypto";
import type { Client, Transaction } from "@libsql/client";
import type { CommandIntentSender, GatewayCallerIdentity } from "@server/api/http";
import type { GatewayChangeBus } from "@server/store/changeBus";
import { insertCanonicalMessage } from "@server/store/repos/messages";
import { Kind, Locality, Tier } from "@shared/types";
import { PeerLinkError, type PeerLinkManager, type PeerLinkRequestContext } from "./manager";
import { formatQualifiedRemoteName } from "./protocol";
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
const nonNegative = (v: unknown): v is number => typeof v === "number" && Number.isSafeInteger(v) && v >= 0 && v <= 1_000_000;
export function failureReportId(report: Omit<FailureReport, "reportId">): string {
  return createHash("sha256").update(JSON.stringify([
    report.deliveryId, report.remoteMessageId, report.failedRecipientAgentId,
    report.originGeneration, report.attempt, report.errorCode,
  ])).digest("hex");
}

/** Called inside the canonical delivery.settled transaction. Never copies provider error text. */
function jsonObject(raw: unknown): Record<string, unknown> | null {
  try {
    const parsed = JSON.parse(String(raw ?? "{}"));
    return parsed && typeof parsed === "object" && !Array.isArray(parsed)
      ? (parsed as Record<string, unknown>)
      : null;
  } catch {
    return null;
  }
}

export async function enqueuePeerDeliveryFailure(tx: Transaction, payload: Record<string, unknown>, at: number): Promise<boolean> {
  if (payload.state !== "error" || !text(payload.messageId) || !text(payload.recipientAgentId) || !nonNegative(payload.attempt)) return false;
  let rows = await tx.execute({
    sql: "SELECT kind, to_agent_id, provenance_json, metadata_json FROM gateway_peer_messages WHERE message_id = ?",
    args: [payload.messageId],
  });
  if (rows.rows.length === 0) {
    rows = await tx.execute({
      sql: "SELECT kind, to_agent_id, provenance_json, metadata_json FROM core_shared_thread_messages_v1 WHERE message_id = ?",
      args: [payload.messageId],
    });
  }
  const row = rows.rows[0];
  if (!row || row.kind !== "dm" || row.to_agent_id !== payload.recipientAgentId) return false;
  const provenance = jsonObject(row.provenance_json);
  if (provenance?.kind === "notification") return false;
  const peer = jsonObject(row.metadata_json)?.peer as Record<string, unknown> | undefined;
  if (!peer || !text(peer.originLinkId) || !text(peer.originNodeId) || !text(peer.deliveryId) ||
      !positive(peer.originLinkGeneration) || !positive(peer.originGeneration)) return false;
  const report: Omit<FailureReport, "reportId"> = {
    deliveryId: peer.deliveryId, remoteMessageId: payload.messageId,
    failedRecipientAgentId: payload.recipientAgentId, originGeneration: peer.originGeneration,
    attempt: payload.attempt, errorCode: "receiver_delivery_failed",
  };
  const reportId = failureReportId(report);
  // A full outbox backpressures projection ACKs instead of silently losing a failure.
  const capacity = await tx.execute("SELECT COUNT(*) AS n FROM gateway_peer_delivery_failures WHERE state = 'pending'");
  const existing = await tx.execute({ sql: "SELECT 1 FROM gateway_peer_delivery_failures WHERE report_id = ?", args: [reportId] });
  if (Number(capacity.rows[0]?.n) >= 4096 && existing.rows.length === 0) throw new Error("peer delivery failure outbox full");
  const inserted = await tx.execute({
    sql: `INSERT INTO gateway_peer_delivery_failures
      (report_id, link_id, node_id, generation, report_json, state, created_at) VALUES (?, ?, ?, ?, ?, 'pending', ?)
      ON CONFLICT(report_id) DO NOTHING`,
    args: [reportId, peer.originLinkId, peer.originNodeId, peer.originLinkGeneration, JSON.stringify({ ...report, reportId }), at],
  });
  await tx.execute(`DELETE FROM gateway_peer_delivery_failures WHERE state != 'pending' AND report_id NOT IN
    (SELECT report_id FROM gateway_peer_delivery_failures WHERE state != 'pending' ORDER BY created_at DESC LIMIT 4096)`);
  return (inserted.rowsAffected ?? 0) > 0;
}

export interface PendingDeliveryErrorWitness {
  recipientAgentId: string;
  attempt: number;
  settledAt: number;
}

/** Reconcile a newly inserted message row if delivery.settled(error) already arrived first. */
export async function reconcilePendingDeliveryFailureForMessage(
  tx: Transaction,
  messageId: string,
  at: number,
  inMemoryErrors: readonly PendingDeliveryErrorWitness[] = [],
): Promise<boolean> {
  if (!text(messageId)) return false;
  const outcomes = await tx.execute({
    sql: `SELECT recipient_agent_id, state, attempt, updated_at
          FROM core_shared_delivery_v1
          WHERE message_id = ? AND state = 'error'`,
    args: [messageId],
  });
  const candidates: PendingDeliveryErrorWitness[] = [];
  const seen = new Set<string>();
  for (const row of outcomes.rows) {
    if (String(row.state) !== "error" || !text(row.recipient_agent_id)) continue;
    const attempt = Number(row.attempt);
    if (!nonNegative(attempt)) continue;
    const settledAt = Number(row.updated_at);
    const key = `${row.recipient_agent_id}\0${attempt}`;
    if (seen.has(key)) continue;
    seen.add(key);
    candidates.push({
      recipientAgentId: row.recipient_agent_id,
      attempt,
      settledAt: Number.isFinite(settledAt) ? settledAt : at,
    });
  }
  for (const witness of inMemoryErrors) {
    if (!text(witness.recipientAgentId) || !nonNegative(witness.attempt)) continue;
    const key = `${witness.recipientAgentId}\0${witness.attempt}`;
    if (seen.has(key)) continue;
    seen.add(key);
    candidates.push(witness);
  }
  let enqueued = false;
  for (const item of candidates) {
    if (await enqueuePeerDeliveryFailure(
      tx,
      {
        messageId,
        recipientAgentId: item.recipientAgentId,
        state: "error",
        attempt: item.attempt,
      },
      item.settledAt,
    )) {
      enqueued = true;
    }
  }
  return enqueued;
}

const DM_FAILURE_RETRY_DELAY_MS = 5_000;

export class PeerDeliveryFailureReporter {
  private retryTimer?: ReturnType<typeof setTimeout>;
  private running = false;
  private stopped = true;
  private pendingWake = false;
  private unsubscribe?: () => void;
  private readonly wake = () => {
    if (this.stopped) return;
    if (this.running) {
      this.pendingWake = true;
      return;
    }
    this.clearRetryTimer();
    void this.flush().catch(() => undefined);
  };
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
    this.wake();
  }
  stop(): void {
    this.stopped = true;
    this.pendingWake = false;
    this.clearRetryTimer();
    this.unsubscribe?.();
    this.unsubscribe = undefined;
    wakeups.delete(this.wake);
  }
  private clearRetryTimer(): void {
    if (this.retryTimer) {
      clearTimeout(this.retryTimer);
      this.retryTimer = undefined;
    }
  }
  private scheduleRetry(): void {
    if (this.stopped || this.retryTimer) return;
    this.retryTimer = setTimeout(() => {
      this.retryTimer = undefined;
      this.wake();
    }, DM_FAILURE_RETRY_DELAY_MS);
    this.retryTimer.unref?.();
  }
  async flush(): Promise<void> {
    if (this.running || this.stopped) return;
    this.running = true;
    this.clearRetryTimer();
    let hasPending = false;
    let drainedFullBatch = false;
    try {
      const db = await this.deps.db();
      const rows = await db.execute("SELECT * FROM gateway_peer_delivery_failures WHERE state = 'pending' ORDER BY last_attempt_at, created_at, report_id LIMIT 16");
      drainedFullBatch = rows.rows.length >= 16;
      for (const row of rows.rows) {
        if (this.stopped) {
          hasPending = true;
          break;
        }
        const link = await getPeerLinkByLinkId(db, String(row.link_id));
        if (!link || link.remoteNodeId !== row.node_id || link.generation !== Number(row.generation) || link.approvalState !== "approved") {
          await db.execute({ sql: "UPDATE gateway_peer_delivery_failures SET state = 'superseded' WHERE report_id = ?", args: [String(row.report_id)] });
          continue;
        }
        try {
          // Round-robin pending failures; an unavailable sender cannot starve newer reports.
          await db.execute({ sql: "UPDATE gateway_peer_delivery_failures SET last_attempt_at = ? WHERE report_id = ?", args: [Date.now(), String(row.report_id)] });
          if (this.stopped) {
            hasPending = true;
            break;
          }
          const receipt = await this.deps.manager.callRpcForGeneration<{ ok?: boolean; messageId?: string }>(
            link.node, link.generation, DM_FAILURE_RPC, JSON.parse(String(row.report_json)), 3000,
          );
          if (receipt.ok === true && text(receipt.messageId)) {
            await db.execute({ sql: "UPDATE gateway_peer_delivery_failures SET state = 'done' WHERE report_id = ?", args: [String(row.report_id)] });
          } else {
            hasPending = true;
          }
        } catch {
          // Missing origin receipt, disconnect and lost report ACK all retain the SAME report.
          hasPending = true;
        }
      }
    } catch (error) {
      hasPending = true;
      throw error;
    } finally {
      this.running = false;
      if (!this.stopped) {
        if (this.pendingWake || (!hasPending && drainedFullBatch)) {
          this.pendingWake = false;
          this.wake();
        } else if (hasPending) {
          this.scheduleRetry();
        }
      }
    }
  }

  async receive(raw: unknown, ctx: PeerLinkRequestContext): Promise<{ ok: true; messageId: string }> {
    const report = raw as Partial<FailureReport> | null;
    if (!report || !text(report.deliveryId) || !text(report.remoteMessageId) || !text(report.failedRecipientAgentId) ||
        !nonNegative(report.attempt) || !positive(report.originGeneration) || report.errorCode !== "receiver_delivery_failed" ||
        report.reportId !== failureReportId(report as FailureReport)) {
      throw new PeerLinkError("bad_request", "invalid delivery failure report", 400);
    }
    const db = await this.deps.db();
    const link = await getPeerLink(db, ctx.peerNode);
    if (!link || link.approvalState !== "approved" || link.generation !== ctx.linkGeneration || link.generation !== report.originGeneration) {
      throw new PeerLinkError("forbidden", "delivery failure link changed", 403);
    }
    const rows = await db.execute({
      sql: `SELECT d.origin_node, d.delivery_id, d.caller_key, d.peer_node, d.target_name, d.target_agent_id,
                   d.remote_message_id, d.local_message_id,
                   d.peer_link_id, d.peer_node_id, d.peer_link_generation,
                   d.sender_agent_id, d.sender_name, d.sender_kind, d.sender_locality, d.sender_access,
                   m.message_id AS m_message_id, m.kind AS m_kind, m.to_name AS m_to_name, m.to_agent_id AS m_to_agent_id,
                   m.from_agent_id AS m_from_agent_id, m.from_name AS m_from_name, m.provenance_json AS m_provenance_json
        FROM gateway_peer_dm_deliveries d LEFT JOIN gateway_peer_messages m ON m.message_id = d.local_message_id
        WHERE d.delivery_id = ?`,
      args: [report.deliveryId],
    });
    let receiptMismatch = false;
    const row = rows.rows.find((r) => {
      if (r.m_message_id != null) {
        if (r.m_kind !== "dm") return false;
        const peer = JSON.parse(String(r.m_provenance_json))?.peer;
        const provenanceMatches =
          peer?.peerLinkId === link.linkId &&
          peer?.peerNodeId === link.remoteNodeId &&
          peer?.peerLinkGeneration === link.generation &&
          peer?.deliveryId === report.deliveryId &&
          r.target_agent_id === report.failedRecipientAgentId &&
          r.m_to_agent_id === report.failedRecipientAgentId;
        if (!provenanceMatches) return false;
        if (
          (r.remote_message_id != null && r.remote_message_id !== report.remoteMessageId) ||
          (peer?.remoteMessageId != null && peer.remoteMessageId !== report.remoteMessageId)
        ) {
          receiptMismatch = true;
          return false;
        }
        return r.remote_message_id === report.remoteMessageId && peer?.remoteMessageId === report.remoteMessageId;
      }
      const boundProvenanceMatches =
        r.peer_node === link.node &&
        typeof r.peer_link_id === "string" &&
        r.peer_link_id === link.linkId &&
        typeof r.peer_node_id === "string" &&
        r.peer_node_id === link.remoteNodeId &&
        Number(r.peer_link_generation) === link.generation &&
        r.target_agent_id === report.failedRecipientAgentId;
      if (!boundProvenanceMatches) return false;
      if (r.remote_message_id != null && r.remote_message_id !== report.remoteMessageId) {
        receiptMismatch = true;
        return false;
      }
      return true;
    });
    if (!row && receiptMismatch) {
      throw new PeerLinkError("dm_receipt_mismatch", "delivery failure remoteMessageId does not match bound receipt", 409);
    }
    if (!row) throw new PeerLinkError("receipt_pending", "original committed DM receipt unavailable", 409);
    const provenance = row.m_provenance_json ? JSON.parse(String(row.m_provenance_json)) : undefined;
    const rawAgentId = typeof row.m_from_agent_id === "string"
      ? row.m_from_agent_id
      : typeof row.sender_agent_id === "string"
        ? row.sender_agent_id
        : undefined;
    const isHumanOwnerSender = Boolean(rawAgentId?.startsWith("h_"));
    const agentId = isHumanOwnerSender ? undefined : rawAgentId;
    const fromName = typeof row.m_from_name === "string"
      ? row.m_from_name
      : typeof row.sender_name === "string"
        ? row.sender_name
        : undefined;
    const senderKind = provenance?.kind ?? row.sender_kind;
    const senderLocality = provenance?.locality ?? row.sender_locality;
    const senderAccess = provenance?.access
      ?? (typeof row.sender_access === "string" ? row.sender_access : undefined);
    if (agentId && (row.caller_key !== agentId || senderKind !== Kind.Agent || senderLocality !== Locality.Local)) {
      throw new PeerLinkError("forbidden", "original sender is not a local agent", 403);
    }
    const operator = !agentId
      && senderKind === Kind.Human
      && (
        (fromName === this.deps.localOperatorName() && senderLocality === Locality.Local)
        || (isHumanOwnerSender && (senderLocality === Locality.Local || senderAccess === "owner"))
      );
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
    if (row.remote_message_id == null) {
      const bindRes = await db.execute({
        sql: `UPDATE gateway_peer_dm_deliveries
              SET remote_message_id = ?
              WHERE origin_node = ? AND delivery_id = ?
                AND (remote_message_id IS NULL OR remote_message_id = ?)`,
        args: [
          report.remoteMessageId,
          String(row.origin_node),
          String(row.delivery_id),
          report.remoteMessageId,
        ],
      });
      if (Number(bindRes.rowsAffected ?? 0) === 0) {
        throw new PeerLinkError(
          "dm_receipt_mismatch",
          "delivery failure remoteMessageId does not match bound receipt",
          409,
        );
      }
    }
    const body = JSON.stringify({
      reportId: report.reportId, localMessageId: String(row.local_message_id), remoteMessageId: report.remoteMessageId,
      failedRecipientAgentId: report.failedRecipientAgentId, attempt: report.attempt,
      errorCode: report.errorCode, ...(agentId ? { senderAgentId: agentId } : { operatorName: this.deps.localOperatorName() }),
    });
    if (!agentId) {
      // The local operator sink is disjoint from agent name resolution, just like inbound
      // operator mail. Never let an agent acquiring that alias receive an old human notice.
      const failedRecipientName =
        typeof row.m_to_name === "string" && row.m_to_name.trim().length > 0
          ? row.m_to_name.trim()
          : typeof row.target_name === "string" && row.target_name.trim().length > 0
            ? formatQualifiedRemoteName(row.target_name.trim(), link.node)
            : undefined;
      const messageId = `peer_failure_${report.reportId}`;
      const inserted = await insertCanonicalMessage(db, {
        messageId, kind: "dm", fromName: SOURCE, toName: this.deps.localOperatorName(),
        ...(isHumanOwnerSender && rawAgentId ? { toAgentId: rawAgentId } : {}),
        body, summary: "Committed peer DM: receiver delivery failed",
        provenance: { from: SOURCE, kind: Kind.Notification, locality: Locality.Trusted },
        metadata: {
          peerDeliveryFailure: {
            reportId: report.reportId,
            localMessageId: String(row.local_message_id),
            remoteMessageId: report.remoteMessageId,
            failedRecipientAgentId: report.failedRecipientAgentId,
            ...(failedRecipientName ? { failedRecipientName } : {}),
            peerLinkId: link.linkId,
            peerNodeId: link.remoteNodeId,
            peerLinkGeneration: link.generation,
            attempt: report.attempt,
            errorCode: report.errorCode,
          },
        },
        createdAt: Date.now(),
      }, this.deps.changeBus);
      if (inserted === "inserted" && this.deps.changeBus) {
        this.deps.changeBus.publish(`dm:${report.failedRecipientAgentId}`);
        if (failedRecipientName) {
          this.deps.changeBus.publish(`dm-name:${failedRecipientName}`);
        }
      }
      return { ok: true, messageId };
    }
    const receipt = await this.deps.commands.submit<{ messageId?: string }>("notification.send", {
      target: { kind: "agent", agentId }, source: SOURCE, idempotencyKey, body,
    }, caller, { idempotencyKey });
    if (!text(receipt?.messageId)) throw new PeerLinkError("receipt_pending", "notification receipt unavailable", 503);
    return { ok: true, messageId: receipt.messageId };
  }
}
