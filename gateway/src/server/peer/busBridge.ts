import { createHash, randomUUID } from "node:crypto";
import type { Client } from "@libsql/client";

import type { CommandIntentSender, GatewayCallerIdentity } from "@server/api/http";
import { GatewayError } from "@server/api/http";
import { daemonIpcCallerFor } from "@server/api/daemonQueryCaller";
import { resolveLocalOperatorName } from "@server/auth/webAuthMode";
import { COMMAND_KINDS } from "@server/command/ingress";
import { callDaemonQuery, type DaemonIpcCallOptions, type DaemonIpcCaller } from "@server/daemon/ipc";
import { isOwnerPasskeyCaller } from "@server/devices/auth";
import type { CanonicalProjectionEvent } from "@server/projection/apply";
import { canonicalOwnerIdentity } from "@server/read/canonical";
import { gatewayChangeBus, type GatewayChangeBus } from "@server/store/changeBus";
import { insertCanonicalMessage, publishCanonicalMessageKeys, type CanonicalGatewayMessage } from "@server/store/repos/messages";
import { Kind, Locality, type Ack, type SendRequest } from "@shared/types";
import { PeerLinkError, type PeerLinkManager, type PeerLinkRequestContext } from "./manager";
import { buildDelegatedPeerCaller } from "./sessionProxy";
import { sendDmWithReceiptRecovery } from "./dmReceiptRecovery";
import { PeerDeliveryFailureReporter } from "./deliveryFailure";
import {
  formatQualifiedRemoteName,
  isValidNodeName,
  parseQualifiedRemoteAddress,
  type PeerFrame,
} from "./protocol";
import {
  bindPeerDmDelivery,
  bindPeerThreadDelivery,
  commitFencedPeerThreadShare,
  commitPeerDmDeliveryReceipt,
  enqueuePeerDmOutbox,
  findProjectedRemoteAgent,
  getPeerDmDelivery,
  getPeerDmOutbox,
  getPeerLink,
  getPeerLinkByLinkId,
  getPeerLinkByRemoteNodeId,
  getPeerSharedThread,
  getPeerThreadDelivery,
  getPriorSharedThread,
  getRetiredPeerLabel,
  isPeerAuthorizedForThread,
  listPeersForSharedThread,
  listPeerSharedThreads,
  listPriorSharedThreadsForPeer,
  listPendingPeerThreadDeliveries,
  listQueuedPeerDmOutbox,
  markPeerDmOutboxDelivered,
  markPeerDmOutboxFailed,
  recordPeerDmOutboxAttempt,
  recordPeerThreadDeliveryReceipt,
  shareThreadWithPeer,
  unshareThreadWithPeer,
  type PeerDmDeliveryRecord,
  type PeerDmOutboxRecord,
  type PeerLinkRow,
  type PeerSharedThreadRow,
} from "./store";

export interface RemoteDmAck extends Ack {
  queued?: boolean;
  deliveryStatus?: "delivered" | "waiting_for_peer";
  waitingReason?: string;
}

interface QueuedPeerDmPayload {
  params: Record<string, unknown>;
  originMessage: {
    localMessageId: string;
    deliveryId: string;
    peerNode: string;
    peerLinkId?: string;
    peerNodeId?: string;
    peerLinkGeneration?: number;
    targetName: string;
    targetAgentId?: string;
    fromName: string;
    fromAgentId?: string;
    senderKind: Kind;
    senderLocality: Locality;
    senderAccess?: string;
    summary?: string;
    body: string;
    createdAt: number;
    autoReply?: boolean;
  };
}

export function formatWaitingForPeerReason(peerLink: Pick<PeerLinkRow, "node" | "ownerName">): string {
  const owner = peerLink.ownerName?.trim();
  if (owner) {
    return `waiting for ${owner}'s machine`;
  }
  return `waiting for ${peerLink.node}`;
}

export const PEER_BUS_RPC_METHODS = {
  threadShare: "bus.thread.share",
  threadMember: "bus.thread.member",
  threadDeliver: "bus.thread.deliver",
  dmSend: "bus.dm.send",
} as const;

const MAX_SEEN_DELIVERIES = 4096;
const OUTBOX_FLUSH_BATCH_SIZE = 200;
const DEFAULT_OUTBOX_RETRY_INITIAL_MS = 1_000;
const DEFAULT_OUTBOX_RETRY_MAX_MS = 30_000;
const OPERATOR_BINDING_PREFIX = "operator:";

function isOperatorBindingMarker(value: string | undefined): boolean {
  return typeof value === "string" && value.startsWith(OPERATOR_BINDING_PREFIX);
}

export interface PeerMessageStamp {
  originNode: string;
  originLinkId?: string;
  originNodeId?: string;
  peerLinkId?: string;
  peerNodeId?: string;
  via: string[];
  deliveryId: string;
  remoteMessageId?: string;
  fromName?: string;
  fromAgentId?: string;
}

export interface PeerDmRouteWitness {
  linkId?: string;
  nodeId?: string;
  originNode?: string;
}

export interface PeerThreadTargetsStamp {
  originThreadId: string;
  peers: Record<string, string>;
}

export interface SharedThreadTarget {
  localThreadId: string;
  peers: Record<string, string>;
}

export interface ResolvedRemoteMember {
  node: string;
  remoteName: string;
  qualifiedName: string;
  agentId?: string;
  linkExists: boolean;
}

export interface DaemonThreadLookupResult {
  threadId: string;
  name: string;
  createdAt?: number;
}

export interface PeerBusBridgeDeps {
  consumerQuery?: typeof callDaemonQuery;
  manager: PeerLinkManager;
  db: () => Promise<Client> | Client;
  commands: CommandIntentSender;
  changeBus?: GatewayChangeBus;
  localOperatorName?: () => string;
  now?: () => number;
  lookupDaemonThread?: (nameOrId: string) => Promise<DaemonThreadLookupResult | undefined>;
  outboxRetryInitialMs?: number;
  outboxRetryMaxMs?: number;
}

/**
 * Bounded FIFO cache storing settled `scopedDeliveryKey -> durableMessageId`.
 * Only populated AFTER the durable write commits; in-flight duplicates await the shared
 * promise in `inFlightDeliveries` so no outcome is ever fabricated.
 */
class SeenDeliveryCache {
  private readonly entries = new Map<string, string>();

  constructor(private readonly capacity = MAX_SEEN_DELIVERIES) {}

  get(key: string): string | undefined {
    return this.entries.get(key);
  }

  has(key: string): boolean {
    return this.entries.has(key);
  }

  set(key: string, value: string): void {
    if (this.entries.has(key)) {
      this.entries.delete(key);
    } else if (this.entries.size >= this.capacity) {
      const oldest = this.entries.keys().next().value;
      if (oldest !== undefined) this.entries.delete(oldest);
    }
    this.entries.set(key, value);
  }
}

/**
 * Bridges bus messages (`name@node` DMs, shared-channel/thread mirroring, and cross-node
 * thread membership changes) strictly at the Gateway peer-link border with:
 * - Non-admin delegated peer caller identity (never `local-operator`),
 * - Independent local thread consent pinned to immutable `thread_id` (never name-collision enrollment),
 * - Fail-closed 503 ("not delivered") when the target peer is unreachable (no store-and-forward in MVP),
 * - `originNode`/`via` loop prevention and sender+target-scoped idempotent deduplication.
 */
function parseTerminalThreadFailure(
  remoteMessageId: string | undefined,
): { code: string; status: number } | null {
  if (!remoteMessageId || !remoteMessageId.startsWith("failed:")) return null;
  const rest = remoteMessageId.slice("failed:".length);
  const sep = rest.indexOf(":");
  if (sep > 0) {
    const parsedStatus = Number(rest.slice(0, sep));
    const code = rest.slice(sep + 1).trim() || "delivery_refused";
    if (Number.isInteger(parsedStatus) && parsedStatus >= 400 && parsedStatus < 600) {
      return { code, status: parsedStatus };
    }
  }
  const code = rest.trim() || "delivery_refused";
  const status = code === "forbidden" ? 403 : code === "not_found" ? 404 : code === "bad_request" ? 400 : 409;
  return { code, status };
}

function formatTerminalThreadFailure(error: PeerLinkError): string {
  const status = Number.isInteger(error.status) && error.status >= 400 && error.status < 600 ? error.status : 400;
  return `failed:${status}:${error.code}`;
}

export class PeerBusBridge {
  private readonly consumerQuery: typeof callDaemonQuery;
  private readonly manager: PeerLinkManager;
  private readonly getDb: () => Promise<Client> | Client;
  private readonly commands: CommandIntentSender;
  private readonly changeBus: GatewayChangeBus;
  private readonly localOperatorName: () => string;
  private readonly now: () => number;
  private readonly lookupDaemonThread?: (nameOrId: string) => Promise<DaemonThreadLookupResult | undefined>;
  private readonly deliveryFailures: PeerDeliveryFailureReporter;
  private readonly seenInbound = new SeenDeliveryCache();
  private readonly inFlightInbound = new Map<string, Promise<{ ok: true; messageId: string }>>();
  private readonly seenOutboundDm = new SeenDeliveryCache();
  private readonly seenOutboundThread = new SeenDeliveryCache();
  private readonly flushingOutboxPeers = new Map<string, Promise<void>>();
  private readonly rerunOutboxPeers = new Set<string>();
  private readonly outboxRetryTimers = new Map<string, ReturnType<typeof setTimeout>>();
  private readonly outboxRetryAttempts = new Map<string, number>();
  private readonly flushingThreadPeers = new Map<string, Promise<void>>();
  private readonly rerunThreadPeers = new Set<string>();
  private readonly threadRetryTimers = new Map<string, ReturnType<typeof setTimeout>>();
  private readonly threadRetryAttempts = new Map<string, number>();
  private readonly outboxRetryInitialMs: number;
  private readonly outboxRetryMaxMs: number;
  private stopped = false;
  private readonly failedThreadMirrors: Array<{
    messageId: string;
    threadName: string;
    peerNode: string;
    reason: string;
    at: number;
  }> = [];

  constructor(deps: PeerBusBridgeDeps) {
    this.consumerQuery = deps.consumerQuery ?? callDaemonQuery;
    this.manager = deps.manager;
    this.getDb = deps.db;
    this.commands = deps.commands;
    this.changeBus = deps.changeBus ?? gatewayChangeBus;
    this.localOperatorName = deps.localOperatorName ?? resolveLocalOperatorName;
    this.now = deps.now ?? Date.now;
    this.lookupDaemonThread = deps.lookupDaemonThread;
    this.outboxRetryInitialMs = Math.max(1, deps.outboxRetryInitialMs ?? DEFAULT_OUTBOX_RETRY_INITIAL_MS);
    this.outboxRetryMaxMs = Math.max(this.outboxRetryInitialMs, deps.outboxRetryMaxMs ?? DEFAULT_OUTBOX_RETRY_MAX_MS);
    this.deliveryFailures = new PeerDeliveryFailureReporter({
      db: this.getDb, manager: this.manager, commands: this.commands, localOperatorName: this.localOperatorName,
      changeBus: this.changeBus,
    });
  }

  get localNodeName(): string {
    return this.manager.localNodeName;
  }

  /** Register allowlisted border RPC and `bus.deliver` hooks on the peer link manager. */
  register(): void {
    this.deliveryFailures.start();
    for (const method of ["bus.send", "bus.receive"]) {
      this.manager.registerRpcHandler(method, (params, ctx) =>
        this.receiveConsumerRpc(method, params, ctx));
    }
    this.manager.registerRpcHandler(PEER_BUS_RPC_METHODS.threadShare, async (params, ctx) =>
      this.handleInboundThreadShareRpc(params, ctx),
    );
    this.manager.registerRpcHandler(PEER_BUS_RPC_METHODS.threadMember, async (params, ctx) =>
      this.handleInboundThreadMemberRpc(params, ctx),
    );
    this.manager.registerRpcHandler(PEER_BUS_RPC_METHODS.threadDeliver, async (params, ctx) =>
      this.handleInboundThreadDeliverRpc(params, ctx),
    );
    this.manager.registerRpcHandler(PEER_BUS_RPC_METHODS.dmSend, async (params, ctx) =>
      this.handleInboundDmRpc(params, ctx),
    );
    this.manager.registerBusHandler(async (frame, ctx) => {
      await this.handleInboundBusDeliver(frame, ctx);
    });
    this.manager.onLinkApproved(async (node) => {
      await this.syncSharedThreadsForPeer(node);
      await this.flushQueuedDmsForPeer(node);
      await this.flushQueuedThreadsForPeer(node);
    });
    this.manager.onPeerConnected((node) => {
      void this.syncSharedThreadsForPeer(node);
      void this.flushQueuedDmsForPeer(node);
      void this.flushQueuedThreadsForPeer(node);
    });
    for (const peer of this.manager.connectedPeers()) {
      void this.flushQueuedDmsForPeer(peer);
      void this.flushQueuedThreadsForPeer(peer);
    }
  }

  stop(): void {
    this.stopped = true;
    for (const timer of this.outboxRetryTimers.values()) {
      clearTimeout(timer);
    }
    this.outboxRetryTimers.clear();
    this.outboxRetryAttempts.clear();
    for (const timer of this.threadRetryTimers.values()) {
      clearTimeout(timer);
    }
    this.threadRetryTimers.clear();
    this.threadRetryAttempts.clear();
    this.rerunThreadPeers.clear();
    this.deliveryFailures.stop();
  }

  private cancelOutboxRetryTimer(normalized: string): void {
    const timer = this.outboxRetryTimers.get(normalized);
    if (timer) {
      clearTimeout(timer);
      this.outboxRetryTimers.delete(normalized);
    }
  }

  private scheduleOutboxRetry(normalized: string): void {
    if (this.stopped || !this.manager.isPeerConnected(normalized) || this.outboxRetryTimers.has(normalized)) {
      return;
    }
    const attempt = this.outboxRetryAttempts.get(normalized) ?? 0;
    const delayMs = Math.min(this.outboxRetryMaxMs, this.outboxRetryInitialMs * 2 ** Math.min(attempt, 10));
    this.outboxRetryAttempts.set(normalized, attempt + 1);
    const timer = setTimeout(() => {
      if (this.outboxRetryTimers.get(normalized) === timer) {
        this.outboxRetryTimers.delete(normalized);
      }
      if (!this.stopped && this.manager.isPeerConnected(normalized)) {
        void this.flushQueuedDmsForPeer(normalized);
      }
    }, delayMs);
    timer.unref?.();
    this.outboxRetryTimers.set(normalized, timer);
  }

  private cancelThreadRetryTimer(normalized: string): void {
    const timer = this.threadRetryTimers.get(normalized);
    if (timer) {
      clearTimeout(timer);
      this.threadRetryTimers.delete(normalized);
    }
  }

  private scheduleThreadRetry(normalized: string): void {
    if (this.stopped || !this.manager.isPeerConnected(normalized) || this.threadRetryTimers.has(normalized)) {
      return;
    }
    const attempt = this.threadRetryAttempts.get(normalized) ?? 0;
    const delayMs = Math.min(this.outboxRetryMaxMs, this.outboxRetryInitialMs * 2 ** Math.min(attempt, 10));
    this.threadRetryAttempts.set(normalized, attempt + 1);
    const timer = setTimeout(() => {
      if (this.threadRetryTimers.get(normalized) === timer) {
        this.threadRetryTimers.delete(normalized);
      }
      if (!this.stopped && this.manager.isPeerConnected(normalized)) {
        void this.flushQueuedThreadsForPeer(normalized);
      }
    }, delayMs);
    timer.unref?.();
    this.threadRetryTimers.set(normalized, timer);
  }

  /**
   * Drain pending outbound shared-thread posts for `node` in FIFO order once connected.
   * Single-flight per peer so overlapping reconnect events preserve ordering without duplicates.
   */
  async flushQueuedThreadsForPeer(node: string): Promise<void> {
    const normalized = normalizePeerNode(node);
    this.cancelThreadRetryTimer(normalized);
    const existing = this.flushingThreadPeers.get(normalized);
    if (existing) {
      this.rerunThreadPeers.add(normalized);
      return existing;
    }
    const run = (async () => {
      let hasMore = false;
      let retryableFailure = false;
      try {
        do {
          this.rerunThreadPeers.delete(normalized);
          const result = await this.flushQueuedThreadsForPeerOnce(normalized);
          hasMore = result.hasMore;
          retryableFailure = result.retryableFailure;
        } while (
          !this.stopped &&
          this.manager.isPeerConnected(normalized) &&
          (hasMore || this.rerunThreadPeers.has(normalized))
        );
      } catch (error) {
        const message = error instanceof Error ? error.message : String(error);
        console.warn("[gateway:peer] shared thread outbox flush failed; scheduling retry while connected", {
          peer: normalized,
          error: message,
        });
        retryableFailure = !this.stopped && this.manager.isPeerConnected(normalized);
      }
      if (retryableFailure) {
        this.scheduleThreadRetry(normalized);
      } else if (!this.stopped) {
        this.threadRetryAttempts.delete(normalized);
      }
    })().finally(() => {
      if (this.flushingThreadPeers.get(normalized) === run) {
        this.flushingThreadPeers.delete(normalized);
      }
      this.rerunThreadPeers.delete(normalized);
    });
    this.flushingThreadPeers.set(normalized, run);
    return run;
  }

  private async flushQueuedThreadsForPeerOnce(
    normalized: string,
  ): Promise<{ hasMore: boolean; retryableFailure: boolean }> {
    if (this.stopped || !this.manager.isPeerConnected(normalized)) {
      return { hasMore: false, retryableFailure: false };
    }
    const db = await this.getDb();
    const pending = await listPendingPeerThreadDeliveries(db, normalized, OUTBOX_FLUSH_BATCH_SIZE);
    if (pending.length === 0) return { hasMore: false, retryableFailure: false };

    let progressed = false;
    let brokeEarly = false;
    let retryableFailure = false;

    for (const row of pending) {
      if (this.stopped || !this.manager.isPeerConnected(normalized)) {
        brokeEarly = true;
        break;
      }
      const share = await getPeerSharedThread(db, row.threadName, normalized);
      if (
        !share?.threadId ||
        share.threadId !== row.originThreadId ||
        share.remoteThreadId !== row.remoteThreadId
      ) {
        continue;
      }
      const allowedOut = await isPeerAuthorizedForThread(db, {
        peerNode: normalized,
        threadName: row.threadName,
        capability: "thread.read",
        expectedGeneration: this.manager.currentLinkGeneration(normalized),
      });
      if (!allowedOut) {
        continue;
      }
      const committedRow = await this.waitForCommittedThreadMessage(db, row.messageId, 0);
      const committedKind = optionalString(committedRow?.kind);
      const committedThreadId = optionalString(committedRow?.thread_id);
      const committedBody = typeof committedRow?.body === "string" ? committedRow.body : undefined;
      if (!committedRow || committedKind !== "thread" || committedThreadId !== row.originThreadId || !committedBody) {
        brokeEarly = true;
        retryableFailure = true;
        break;
      }
      const committedMetadata = parseJsonValue(committedRow.metadata_json);
      const metaObj = asPlainObject(committedMetadata);
      const committedAutoReply =
        metaObj?.auto_reply === true || metaObj?.autoReply === true;
      const committedProvenance = asPlainObject(parseJsonValue(committedRow.provenance_json));
      const provKind = optionalString(committedProvenance?.kind)?.toLowerCase();
      const fromAgentId = optionalString(committedRow.from_agent_id);
      const fromKind: "agent" | "human" =
        provKind === "agent"
          ? "agent"
          : provKind === "human"
            ? "human"
            : fromAgentId
              ? "agent"
              : "human";
      const parsedMentions = parseJsonValue(committedRow.mention_json);
      const mention = Array.isArray(parsedMentions)
        ? parsedMentions.filter((item): item is string => typeof item === "string" && item.trim().length > 0)
        : [];
      const fromName = optionalString(committedRow.from_name) ?? "unknown";
      const committedSummary = optionalString(committedRow.summary);
      const fromQualified = qualifySenderForOrigin(fromName, this.manager.localNodeName);
      const dedupeKey = `${normalized}:${row.originThreadId}:${row.remoteThreadId}:${row.messageId}`;
      try {
        const remoteRes = await this.manager.callRpc<{ ok?: boolean; messageId?: string }>(
          normalized,
          PEER_BUS_RPC_METHODS.threadDeliver,
          {
            deliveryId: row.messageId,
            originNode: this.manager.localNodeName,
            via: [this.manager.localNodeName],
            thread: row.threadName,
            originThreadId: row.originThreadId,
            expectedRemoteThreadId: row.remoteThreadId,
            from: stripNodeSuffix(fromName),
            fromQualified,
            fromKind,
            ...(fromAgentId ? { fromAgentId } : {}),
            ...(committedSummary !== undefined ? { summary: committedSummary } : {}),
            body: committedBody,
            mention,
            createdAt: row.createdAt,
            messageId: row.messageId,
            ...(committedAutoReply ? { autoReply: true } : {}),
          },
        );
        const confirmedRemoteId =
          typeof remoteRes?.messageId === "string" && remoteRes.messageId.trim().length > 0
            ? remoteRes.messageId.trim()
            : undefined;
        if (!confirmedRemoteId) {
          brokeEarly = true;
          retryableFailure = true;
          break;
        }
        await recordPeerThreadDeliveryReceipt(db, {
          peerNode: normalized,
          messageId: row.messageId,
          originThreadId: row.originThreadId,
          remoteThreadId: row.remoteThreadId,
          remoteMessageId: confirmedRemoteId,
        });
        this.seenOutboundThread.set(dedupeKey, confirmedRemoteId);
        this.threadRetryAttempts.delete(normalized);
        progressed = true;
      } catch (error) {
        if (
          error instanceof PeerLinkError &&
          error.code !== "peer_unreachable" &&
          error.code !== "peer_timeout" &&
          error.code !== "peer_delivery_uncertain" &&
          error.status < 500
        ) {
          const terminalMarker = formatTerminalThreadFailure(error);
          await recordPeerThreadDeliveryReceipt(db, {
            peerNode: normalized,
            messageId: row.messageId,
            originThreadId: row.originThreadId,
            remoteThreadId: row.remoteThreadId,
            remoteMessageId: terminalMarker,
          });
          this.failedThreadMirrors.push({
            messageId: row.messageId,
            threadName: row.threadName,
            peerNode: normalized,
            reason: error.message,
            at: this.now(),
          });
          this.threadRetryAttempts.delete(normalized);
          progressed = true;
          continue;
        }
        brokeEarly = true;
        retryableFailure = this.manager.isPeerConnected(normalized);
        break;
      }
    }

    return {
      hasMore:
        pending.length === OUTBOX_FLUSH_BATCH_SIZE &&
        progressed &&
        !brokeEarly &&
        !this.stopped &&
        this.manager.isPeerConnected(normalized),
      retryableFailure,
    };
  }

  /**
   * Drain queued store-and-forward DMs for `node` in FIFO order once the peer link is connected.
   * Single-flight per peer so overlapping reconnect events never duplicate deliveries.
   */
  async flushQueuedDmsForPeer(node: string): Promise<void> {
    const normalized = normalizePeerNode(node);
    this.cancelOutboxRetryTimer(normalized);
    const existing = this.flushingOutboxPeers.get(normalized);
    if (existing) {
      this.rerunOutboxPeers.add(normalized);
      return existing;
    }
    const run = (async () => {
      let hasMore = false;
      let retryableFailure = false;
      try {
        do {
          this.rerunOutboxPeers.delete(normalized);
          const result = await this.flushQueuedDmsForPeerOnce(normalized);
          hasMore = result.hasMore;
          retryableFailure = result.retryableFailure;
        } while (
          !this.stopped &&
          this.manager.isPeerConnected(normalized) &&
          (hasMore || this.rerunOutboxPeers.has(normalized))
        );
      } catch (error) {
        const message = error instanceof Error ? error.message : String(error);
        console.warn("[gateway:peer] outbox flush failed; scheduling retry while connected", {
          peer: normalized,
          error: message,
        });
        retryableFailure = !this.stopped && this.manager.isPeerConnected(normalized);
      }
      if (retryableFailure) {
        this.scheduleOutboxRetry(normalized);
      } else if (!this.stopped) {
        this.outboxRetryAttempts.delete(normalized);
      }
    })().finally(() => {
      if (this.flushingOutboxPeers.get(normalized) === run) {
        this.flushingOutboxPeers.delete(normalized);
      }
      this.rerunOutboxPeers.delete(normalized);
    });
    this.flushingOutboxPeers.set(normalized, run);
    return run;
  }

  private async flushQueuedDmsForPeerOnce(
    normalized: string,
  ): Promise<{ hasMore: boolean; retryableFailure: boolean }> {
    if (this.stopped) return { hasMore: false, retryableFailure: false };
    const db = await this.getDb();
    const queued = await listQueuedPeerDmOutbox(db, normalized, OUTBOX_FLUSH_BATCH_SIZE);
    if (queued.length === 0) return { hasMore: false, retryableFailure: false };

    let progressed = false;
    let brokeEarly = false;
    let retryableFailure = false;

    for (const row of queued) {
      if (this.stopped) {
        brokeEarly = true;
        break;
      }
      const peerLink = await getPeerLink(db, normalized);
      const linkMatches =
        Boolean(peerLink) &&
        peerLink!.approvalState === "approved" &&
        peerLink!.linkId === row.peerLinkId &&
        peerLink!.generation === row.peerLinkGeneration &&
        (!row.peerNodeId || !peerLink!.remoteNodeId || peerLink!.remoteNodeId === row.peerNodeId);

      const parsedPayload = parseQueuedPeerDmPayload(row);
      if (!parsedPayload) {
        await markPeerDmOutboxFailed(db, {
          deliveryId: row.deliveryId,
          localMessageId: row.localMessageId,
          error: "corrupt queued DM payload",
          metadata: { deliveryStatus: "not_delivered", deliveryError: "corrupt queued DM payload" },
          provenance: {
            deliveryStatus: "not_delivered",
            deliveryError: "corrupt queued DM payload",
            peerQueued: false,
          },
          now: this.now(),
        });
        this.changeBus.publish("peer-links");
        progressed = true;
        continue;
      }

      if (!linkMatches) {
        const failReason = "peer link changed or was refused before queued DM could be delivered";
        await this.failQueuedOutboxMessage(db, row, parsedPayload, failReason);
        progressed = true;
        continue;
      }

      if (!this.manager.isPeerConnected(normalized)) {
        brokeEarly = true;
        break;
      }

      const existingDelivery = await getPeerDmDelivery(db, row.originNode, row.deliveryId);
      if (existingDelivery?.remoteMessageId) {
        await this.completeQueuedOutboxMessage(db, row, parsedPayload, existingDelivery.remoteMessageId);
        this.outboxRetryAttempts.delete(normalized);
        progressed = true;
        continue;
      }

      try {
        const remoteRes = await sendDmWithReceiptRecovery<{ ok?: boolean; messageId?: string }>({
          manager: this.manager,
          node: normalized,
          generation: peerLink!.generation,
          deliveryId: row.deliveryId,
          assertCurrentLink: async () => {
            const current = await getPeerLinkByLinkId(db, row.peerLinkId);
            if (
              !current ||
              current.node !== normalized ||
              current.generation !== row.peerLinkGeneration ||
              (row.peerNodeId && current.remoteNodeId && current.remoteNodeId !== row.peerNodeId) ||
              current.approvalState !== "approved"
            ) {
              throw new PeerLinkError("link_generation_mismatch", "queued DM peer link changed", 409);
            }
          },
          params: parsedPayload.params,
        });
        const confirmedRemoteId =
          typeof remoteRes?.messageId === "string" && remoteRes.messageId.trim().length > 0
            ? remoteRes.messageId.trim()
            : undefined;
        if (!confirmedRemoteId) {
          await recordPeerDmOutboxAttempt(
            db,
            row.deliveryId,
            `peer ${normalized} did not return a durable DM delivery receipt`,
            this.now(),
          );
          brokeEarly = true;
          retryableFailure = true;
          break;
        }
        await this.completeQueuedOutboxMessage(db, row, parsedPayload, confirmedRemoteId);
        this.outboxRetryAttempts.delete(normalized);
        progressed = true;
      } catch (error) {
        if (error instanceof PeerLinkError) {
          if (
            error.code === "peer_unreachable" ||
            error.code === "peer_timeout" ||
            error.code === "peer_delivery_uncertain" ||
            error.status >= 500
          ) {
            await recordPeerDmOutboxAttempt(db, row.deliveryId, error.message, this.now());
            brokeEarly = true;
            retryableFailure = error.code !== "peer_unreachable" || this.manager.isPeerConnected(normalized);
            break;
          }
          await this.failQueuedOutboxMessage(db, row, parsedPayload, error.message);
          progressed = true;
          continue;
        }
        const errMsg = error instanceof Error ? error.message : String(error);
        await recordPeerDmOutboxAttempt(db, row.deliveryId, errMsg, this.now());
        brokeEarly = true;
        retryableFailure = true;
        break;
      }
    }

    return {
      hasMore:
        queued.length === OUTBOX_FLUSH_BATCH_SIZE &&
        progressed &&
        !brokeEarly &&
        !this.stopped &&
        this.manager.isPeerConnected(normalized),
      retryableFailure,
    };
  }

  private async completeQueuedOutboxMessage(
    db: Client,
    row: PeerDmOutboxRecord,
    payload: QueuedPeerDmPayload,
    confirmedRemoteId: string,
  ): Promise<void> {
    const origin = payload.originMessage;
    const deliveredMessage = this.buildOriginDmMessage({
      localMessageId: origin.localMessageId,
      deliveryId: origin.deliveryId,
      remoteMessageId: confirmedRemoteId,
      peerNode: row.peerNode,
      peerLinkId: origin.peerLinkId,
      peerNodeId: origin.peerNodeId,
      peerLinkGeneration: origin.peerLinkGeneration,
      targetName: origin.targetName,
      targetAgentId: origin.targetAgentId,
      caller: {
        name: origin.fromName,
        agentId: origin.fromAgentId,
        kind: origin.senderKind,
        locality: origin.senderLocality,
      } as GatewayCallerIdentity,
      senderAgentId: origin.fromAgentId,
      senderAccess: origin.senderAccess,
      summary: origin.summary,
      body: origin.body,
      createdAt: origin.createdAt,
      autoReply: origin.autoReply,
    });
    const metadata: Record<string, unknown> = {
      ...(origin.autoReply ? { auto_reply: true } : {}),
      deliveryStatus: "delivered",
    };
    this.seenOutboundDm.set(origin.localMessageId, origin.localMessageId);
    await markPeerDmOutboxDelivered(db, {
      originNode: row.originNode,
      deliveryId: row.deliveryId,
      localMessageId: row.localMessageId,
      remoteMessageId: confirmedRemoteId,
      provenance: deliveredMessage.provenance,
      metadata,
      now: this.now(),
    });
    publishCanonicalMessageKeys(this.changeBus, { ...deliveredMessage, metadata });
    this.changeBus.publish("peer-links");
  }

  private async failQueuedOutboxMessage(
    db: Client,
    row: PeerDmOutboxRecord,
    payload: QueuedPeerDmPayload,
    reason: string,
  ): Promise<void> {
    const origin = payload.originMessage;
    const baseMessage = this.buildOriginDmMessage({
      localMessageId: origin.localMessageId,
      deliveryId: origin.deliveryId,
      remoteMessageId: "",
      peerNode: row.peerNode,
      peerLinkId: origin.peerLinkId,
      peerNodeId: origin.peerNodeId,
      peerLinkGeneration: origin.peerLinkGeneration,
      targetName: origin.targetName,
      targetAgentId: origin.targetAgentId,
      caller: {
        name: origin.fromName,
        agentId: origin.fromAgentId,
        kind: origin.senderKind,
        locality: origin.senderLocality,
      } as GatewayCallerIdentity,
      senderAgentId: origin.fromAgentId,
      senderAccess: origin.senderAccess,
      summary: origin.summary,
      body: origin.body,
      createdAt: origin.createdAt,
      autoReply: origin.autoReply,
    });
    const provenance: Record<string, unknown> = {
      ...baseMessage.provenance,
      deliveryStatus: "not_delivered",
      deliveryError: reason,
      peerQueued: false,
    };
    const metadata: Record<string, unknown> = {
      ...(origin.autoReply ? { auto_reply: true } : {}),
      deliveryStatus: "not_delivered",
      deliveryError: reason,
    };
    await markPeerDmOutboxFailed(db, {
      deliveryId: row.deliveryId,
      localMessageId: row.localMessageId,
      error: reason,
      metadata,
      provenance,
      now: this.now(),
    });
    publishCanonicalMessageKeys(this.changeBus, {
      ...baseMessage,
      provenance,
      metadata,
    });
    this.changeBus.publish("peer-links");
  }

  /** One authenticated hop. Never relay a caller-selected origin, second hop or private mailbox read. */
  private async receiveConsumerRpc(method: string, input: unknown, ctx: PeerLinkRequestContext) {
    const params = asPlainObject(input);
    const body = asPlainObject(params?.body);
    const from = optionalString(params?.from);
    if (!from || from.includes("@") || !body) {
      throw new PeerLinkError("bad_request", "invalid consumer address", 400);
    }
    const db = await this.getDb();
    const link = await getPeerLink(db, ctx.peerNode);
    if (!link || link.generation !== ctx.linkGeneration || link.approvalState !== "approved"
      || link.mode !== ctx.linkMode) throw new PeerLinkError("forbidden", "inactive peer link", 403);
    const principal = await daemonIpcCallerFor(this.delegatedPeerSenderCaller(
      ctx.peerNode, from, params?.kind === "human" ? "human" : "agent", link.linkId,
    ));
    // Only full owner links can access arbitrary application channels. Never
    // forward a consumer name, mailbox lease or caller-selected publisher.
    const channelName = optionalString(body.channel);
    const status =
      method === "bus.receive" &&
      (channelName === "sys.agent.status" || channelName === "sys.permissions");
    if (channelName && channelName === body.channel && !channelName.includes("@")
      && !channelName.startsWith("sys.") && body.to == null && body.name == null
      && link.mode === "owner" && link.visibility.mode === "all") {
      if (this.manager.currentLinkGeneration(ctx.peerNode) !== ctx.linkGeneration) {
        throw new PeerLinkError("link_generation_mismatch", "peer link changed", 409);
      }
      const { channel, cursor, limit, key, payload, headers, contentType, ttlMs, idempotencyKey } = body;
      return this.consumerQuery(method, method === "bus.receive" ? { channel, cursor, limit }
        : { channel, key, payload, headers, contentType, ttlMs, idempotencyKey }, principal);
    }
    if (status && body.channel === channelName && body.name == null && body.to == null) {
      const { channel, cursor, limit } = body;
      const page = await this.consumerQuery<{ cursor: number; deliveries: Array<{ key: string; expiresAt: number }> }>(
        method, { channel, cursor, limit }, principal,
      );
      const visible = await this.manager.visibleAgentIds(ctx.peerNode);
      if (this.manager.currentLinkGeneration(ctx.peerNode) !== ctx.linkGeneration) {
        throw new PeerLinkError("link_generation_mismatch", "peer link changed", 409);
      }
      return {
        cursor: page.cursor,
        deliveries: page.deliveries.filter(row => visible.has(row.key) && row.expiresAt > this.now())
          .map(row => ({ ...row, origin: "nexus@" + this.manager.localNodeName })),
      };
    }
    if (method === "bus.receive" || body.channel != null) {
      throw new PeerLinkError("forbidden", "channel is not exported", 403);
    }
    const to = optionalString(body.to);
    if (!to || to.includes("@") || to !== body.to || body.channel != null) {
      throw new PeerLinkError("bad_request", "local consumer required", 400);
    }
    const local = await this.resolveLocalMember(db, to, undefined);
    if (local.found ? !await this.manager.isAgentVisibleToPeer(ctx.peerNode, local.agentId)
      : link.mode !== "owner" || link.visibility.mode !== "all") {
      throw new PeerLinkError("not_found", "recipient not found", 404);
    }
    if (this.manager.currentLinkGeneration(ctx.peerNode) !== ctx.linkGeneration) {
      throw new PeerLinkError("link_generation_mismatch", "peer link changed", 409);
    }
    const { payload, headers, contentType, ttlMs, idempotencyKey } = body;
    return this.consumerQuery(method, {
      to, payload, headers, contentType, ttlMs, idempotencyKey,
      ...(local.found ? { targetAgentId: local.agentId } : {}),
    }, principal);
  }

  /** Reconcile persisted immutable thread mappings and offline unshares on reconnect. */
  async syncSharedThreadsForPeer(node: string): Promise<void> {
    const normalized = normalizePeerNode(node);
    if (!this.manager.isPeerConnected(normalized)) return;
    const db = await this.getDb();
    const link = await getPeerLink(db, normalized);
    if (!link || link.approvalState !== "approved") return;
    if (link.mode === "talk" && link.direction !== "inbound") return;
    const unsharedThreads = await listPriorSharedThreadsForPeer(db, normalized);
    for (const threadName of unsharedThreads) {
      await this.manager
        .callRpcForGeneration(normalized, link.generation, PEER_BUS_RPC_METHODS.threadShare, {
          action: "unshare",
          thread: threadName,
          originNode: this.manager.localNodeName,
        })
        .catch(() => undefined);
    }
    for (const share of await listPeerSharedThreads(db, normalized)) {
      if (!share.threadId) continue;
      const localThreadId = await lookupLocalThreadId(db, share.threadName);
      if (localThreadId !== share.threadId) continue;
      await this.shareThreadInternal(normalized, share.threadName, { expectedThreadId: share.threadId }).catch(() => undefined);
    }
  }

  // ── shared-thread management (REST) ──────────────────────────────────────────

  async listSharedThreads(node: string): Promise<{ node: string; threads: PeerSharedThreadRow[] }> {
    const normalized = normalizePeerNode(node);
    const db = await this.getDb();
    const link = await getPeerLink(db, normalized);
    if (!link) {
      throw new PeerLinkError("not_found", `peer link not found: ${normalized}`, 404);
    }
    return {
      node: normalized,
      threads: await listPeerSharedThreads(db, normalized),
    };
  }

  /**
   * Fail honestly with 503 ("not delivered") if a thread is shared with an authorized peer
   * that is currently unreachable (MVP has no store-and-forward queue), or 409 if an approved
   * share lacks persisted remote-thread identity proof. Returns the pinned immutable local
   * `thread_id` and exact `peerNode -> remoteThreadId` map so the caller can stamp that exact
   * peer-share evidence onto the committed message at admission time.
   */
  async assertSharedThreadReachable(threadName: string): Promise<SharedThreadTarget | undefined> {
    const cleanThread = threadName.trim();
    if (!cleanThread) return undefined;
    const db = await this.getDb();
    const peers = await listPeersForSharedThread(db, cleanThread);
    if (peers.length === 0) return undefined;
    const localThreadId = await lookupLocalThreadId(db, cleanThread);
    let pinnedLocalThreadId: string | undefined;
    const targetPeers: Record<string, string> = {};
    for (const peerNode of peers) {
      const share = await getPeerSharedThread(db, cleanThread, peerNode);
      if (!share?.threadId || !localThreadId || share.threadId !== localThreadId) continue;
      const allowedOut = await isPeerAuthorizedForThread(db, {
        peerNode,
        threadName: cleanThread,
        capability: "thread.read",
      });
      if (!allowedOut) continue;
      if (!share.remoteThreadId) {
        throw new PeerLinkError(
          "thread_identity_unverified",
          `shared thread ${cleanThread} for peer ${peerNode} lacks persisted remote thread identity proof`,
          409,
        );
      }
      // Allow local commit while peer is offline: mirrorSharedThreadPostSync persists
      // the pending delivery row in gateway_peer_thread_deliveries and flushes FIFO on reconnect.
      pinnedLocalThreadId = localThreadId;
      targetPeers[peerNode] = share.remoteThreadId;
    }
    return pinnedLocalThreadId
      ? { localThreadId: pinnedLocalThreadId, peers: targetPeers }
      : undefined;
  }

  async shareThread(
    node: string,
    threadName: string,
    callerName?: string,
    expectedThreadId?: string,
  ): Promise<{ ok: true; node: string; thread: string; threadId?: string; shared: true }> {
    return this.shareThreadInternal(node, threadName, {
      callerName,
      expectedThreadId,
    });
  }

  private async shareThreadInternal(
    node: string,
    threadName: string,
    options: {
      callerName?: string;
      expectedThreadId?: string;
    } = {},
  ): Promise<{ ok: true; node: string; thread: string; threadId?: string; shared: true }> {
    const normalized = normalizePeerNode(node);
    const cleanThread = requireThreadName(threadName);
    const db = await this.getDb();
    const link = await getPeerLink(db, normalized);
    if (!link) {
      throw new PeerLinkError("not_found", `peer link not found: ${normalized}`, 404);
    }
    if (link.approvalState !== "approved") {
      throw new PeerLinkError(
        link.approvalState === "refused" ? "link_refused" : "link_pending_approval",
        `peer link ${normalized} is ${link.approvalState}`,
        403,
      );
    }
    const initialLinkGeneration = link.generation;
    if (!this.manager.isPeerConnected(normalized)) {
      throw new PeerLinkError(
        "peer_unreachable",
        `peer node ${normalized} is currently unreachable`,
        503,
      );
    }
    const resolved = await this.resolveLocalThread(db, cleanThread);
    if (!resolved) {
      throw new PeerLinkError("not_found", `local thread not found: ${cleanThread}`, 404);
    }
    const canonicalThread = resolved.name;
    const localThreadId = resolved.threadId;
    if (options.expectedThreadId && localThreadId !== options.expectedThreadId) {
      throw new PeerLinkError(
        "thread_identity_mismatch",
        `thread ${canonicalThread} is pinned to ${options.expectedThreadId} and cannot bind ${localThreadId}`,
        409,
      );
    }
    // Once a thread is unshared on a link, it can never be re-shared under the same name.
    const priorUnshared = await getPriorSharedThread(db, canonicalThread, normalized);
    if (priorUnshared) {
      throw new PeerLinkError(
        "thread_unshared",
        `thread ${canonicalThread} was unshared on link ${normalized} and cannot be re-shared; share a new thread instead`,
        409,
      );
    }
    // Refuse explicit re-share BEFORE mutating the remote peer if a stale share row is pinned
    // to a different local thread incarnation. Same-name reset/re-share is excluded; share a new thread.
    const existingLocalShare = await getPeerSharedThread(db, canonicalThread, normalized);
    if (existingLocalShare && existingLocalShare.threadId !== localThreadId) {
      throw new PeerLinkError(
        "thread_identity_mismatch",
        `thread ${canonicalThread} is pinned to local thread ${existingLocalShare.threadId ?? "missing"} on link ${normalized} and cannot be re-bound to ${localThreadId}; share a new thread instead`,
        409,
      );
    }
    const remoteShareRes = await this.manager.callRpcForGeneration<{ ok?: boolean; threadId?: string }>(
      normalized,
      initialLinkGeneration,
      PEER_BUS_RPC_METHODS.threadShare,
      {
        action: "share",
        thread: canonicalThread,
        originNode: this.manager.localNodeName,
        originThreadId: localThreadId,
        ...(options.callerName?.trim() ? { callerName: stripNodeSuffix(options.callerName) } : {}),
      },
    );
    const remoteThreadId = optionalString(remoteShareRes?.threadId);
    if (!remoteThreadId) {
      throw new PeerLinkError(
        "thread_identity_unavailable",
        `peer ${normalized} did not return an immutable remote threadId for ${canonicalThread}`,
        502,
      );
    }
    // Atomically re-fence and commit the mapping so mid-flight unshares, tombstones,
    // link rotations, or thread replacements fail closed without
    // ever racing between check and commit.
    const committed = await commitFencedPeerThreadShare(db, {
      node: normalized,
      threadName: canonicalThread,
      expectedGeneration: initialLinkGeneration,
      expectedLocalThreadId: localThreadId,
      ...(resolved.daemonVerified ? { daemonVerifiedThreadId: localThreadId } : {}),
      remoteThreadId,
      expectedLinkMode: link.mode,
      now: this.now(),
    });
    if (!committed.ok) {
      if (this.manager.isPeerConnected(normalized)) {
        await this.manager
          .callRpcForGeneration(normalized, initialLinkGeneration, PEER_BUS_RPC_METHODS.threadShare, {
            action: "unshare",
            thread: canonicalThread,
            originNode: this.manager.localNodeName,
            originThreadId: localThreadId,
            expectedRemoteThreadId: remoteThreadId,
          })
          .catch(() => undefined);
      }
      throw new PeerLinkError(
        "share_revoked",
        `thread ${canonicalThread} share on link ${normalized} was revoked or invalidated while in flight`,
        409,
      );
    }
    this.changeBus.publish("threads");
    this.changeBus.publish(`thread-name:${canonicalThread}`);
    return {
      ok: true,
      node: normalized,
      thread: canonicalThread,
      threadId: localThreadId,
      shared: true,
    };
  }

  async unshareThread(
    node: string,
    threadName: string,
  ): Promise<{ ok: true; node: string; thread: string; shared: false }> {
    const normalized = normalizePeerNode(node);
    const cleanThread = requireThreadName(threadName);
    const db = await this.getDb();
    const now = this.now();
    const existingShare = await getPeerSharedThread(db, cleanThread, normalized);
    const localThreadId = existingShare?.threadId ?? (await lookupLocalThreadId(db, cleanThread));
    const removed = await unshareThreadWithPeer(db, cleanThread, normalized, {
      preservePriorApproval: true,
      now,
      threadId: localThreadId,
    });
    if (this.manager.isPeerConnected(normalized)) {
      await this.manager
        .callRpc(normalized, PEER_BUS_RPC_METHODS.threadShare, {
          action: "unshare",
          thread: cleanThread,
          originNode: this.manager.localNodeName,
        })
        .catch(() => undefined);
    }
    if (removed) {
      this.changeBus.publish("threads");
      this.changeBus.publish(`thread-name:${cleanThread}`);
    }
    return { ok: true, node: normalized, thread: cleanThread, shared: false };
  }

  // ── remote thread membership resolution & sync ───────────────────────────────

  /**
   * Resolve whether a thread member reference identifies a remote agent (by home-minted
   * `agentId` or qualified `name@node`). Returns `null` for local members.
   */
  async resolveRemoteMember(memberRef: string): Promise<ResolvedRemoteMember | null> {
    const trimmed = memberRef.trim();
    if (!trimmed) return null;
    const db = await this.getDb();
    const projected = await findProjectedRemoteAgent(db, trimmed);
    if (projected) {
      return {
        node: projected.node,
        remoteName: projected.remoteName,
        qualifiedName: projected.qualifiedName,
        agentId: projected.agentId,
        linkExists: true,
      };
    }
    const qualified = parseQualifiedRemoteAddress(trimmed);
    if (!qualified || qualified.node === this.manager.localNodeName) {
      return null;
    }
    const link = await getPeerLink(db, qualified.node);
    return {
      node: qualified.node,
      remoteName: qualified.name,
      qualifiedName: formatQualifiedRemoteName(qualified.name, qualified.node),
      linkExists: Boolean(link),
    };
  }

  /** Ensure a remote peer is connected before mutating a shared thread locally. */
  assertPeerReachable(node: string): void {
    if (!this.manager.isPeerConnected(node)) {
      throw new PeerLinkError(
        "peer_unreachable",
        `peer node ${node} is currently unreachable; not delivered`,
        503,
      );
    }
  }

  async isThreadSharedWithPeer(threadName: string, node: string): Promise<boolean> {
    const cleanThread = requireThreadName(threadName);
    const normalized = normalizePeerNode(node);
    const db = await this.getDb();
    return Boolean(await getPeerSharedThread(db, cleanThread, normalized));
  }

  /**
   * Synchronize a locally-admitted thread membership add/remove across the peer link.
   * Pins the local thread's immutable `thread_id` in `peer_shared_threads`.
   */
  async syncRemoteThreadMember(
    action: "add" | "remove",
    threadName: string,
    target: ResolvedRemoteMember,
    callerName?: string,
  ): Promise<void> {
    const cleanThread = requireThreadName(threadName);
    const cleanCaller = callerName?.trim() ? stripNodeSuffix(callerName) : undefined;
    const db = await this.getDb();
    if (action === "add") {
      if (!target.linkExists) {
        throw new PeerLinkError("not_found", `unknown peer node: ${target.node}`, 404);
      }
      this.assertPeerReachable(target.node);
      const resolved = await this.resolveLocalThread(db, cleanThread);
      if (!resolved) {
        throw new PeerLinkError("not_found", `local thread not found: ${cleanThread}`, 404);
      }
      const localThreadId = resolved.threadId;
      const memberRes = await this.manager.callRpc<{ ok?: boolean; threadId?: string }>(
        target.node,
        PEER_BUS_RPC_METHODS.threadMember,
        {
          action: "add",
          thread: resolved.name,
          member: target.remoteName,
          ...(target.agentId ? { agentId: target.agentId } : {}),
          originNode: this.manager.localNodeName,
          originThreadId: localThreadId,
          ...(cleanCaller ? { callerName: cleanCaller } : {}),
        },
      );
      const remoteThreadId = optionalString(memberRes?.threadId);
      if (!remoteThreadId) {
        throw new PeerLinkError(
          "thread_identity_unavailable",
          `peer ${target.node} did not return an immutable remote threadId for ${resolved.name}`,
          502,
        );
      }
      const existingShare = await getPeerSharedThread(db, resolved.name, target.node);
      if (
        existingShare &&
        ((existingShare.threadId && existingShare.threadId !== localThreadId) ||
          (existingShare.remoteThreadId && existingShare.remoteThreadId !== remoteThreadId))
      ) {
        throw new PeerLinkError(
          "thread_identity_mismatch",
          `local thread ${resolved.name} share for ${target.node} does not match returned peer incarnation ${remoteThreadId}`,
          409,
        );
      }
      await shareThreadWithPeer(db, resolved.name, target.node, this.now(), localThreadId, remoteThreadId);
      this.changeBus.publish("threads");
      this.changeBus.publish(`thread-name:${resolved.name}`);
      return;
    }

    if (!target.linkExists) {
      // Peer link was already deleted; allow local thread cleanup without failing.
      return;
    }
    const share = await getPeerSharedThread(db, cleanThread, target.node);
    if (!share) {
      // Thread is not shared with this peer on our side; allow local removal of an orphaned
      // remote member without failing 403 on the peer RPC.
      return;
    }
    this.assertPeerReachable(target.node);
    await this.manager.callRpc(target.node, PEER_BUS_RPC_METHODS.threadMember, {
      action: "remove",
      thread: cleanThread,
      member: target.remoteName,
      ...(target.agentId ? { agentId: target.agentId } : {}),
      originNode: this.manager.localNodeName,
      ...(cleanCaller ? { callerName: cleanCaller } : {}),
    });
    this.changeBus.publish("threads");
    this.changeBus.publish(`thread-name:${cleanThread}`);
  }

  // ── outbound REST `name@node` DM routing ─────────────────────────────────────

  /**
   * Route an HTTP `POST /api/v1/messages` DM targeting a remote agent (`name@node` or
   * projected remote `agentId`) directly across the peer link with synchronous end-to-end receipt.
   * Returns `null` when the target is local so the caller continues on the local path.
   */
  async trySendRemoteDm(
    request: SendRequest,
    caller: GatewayCallerIdentity,
    idempotencyKey?: string,
    options: { peerWitness?: PeerDmRouteWitness } = {},
  ): Promise<RemoteDmAck | null> {
    if (request.to.verb !== "dm") return null;
    const db = await this.getDb();
    const { effectiveRequest, pinnedLink } = await this.resolveWitnessedDmRequest(
      db,
      { ...request, to: request.to },
      options.peerWitness,
    );
    if (effectiveRequest.to.verb !== "dm") return null;
    const lookup = effectiveRequest.to.agentId ?? effectiveRequest.to.name;
    if (!lookup) return null;

    const callerKey = caller.agentId ?? caller.sessionId ?? caller.id ?? caller.name;
    const isVerifiedHumanOwner =
      caller.kind === Kind.Human
      && (caller.locality === Locality.Local || isOwnerPasskeyCaller(caller))
      && !caller.agentId
      && !caller.devicePrincipal
      && !caller.clientKey;
    const verifiedOwnerAccess = isOwnerPasskeyCaller(caller) ? "owner" : undefined;
    const effectiveSenderAgentId = caller.agentId
      ?? (isVerifiedHumanOwner ? (await canonicalOwnerIdentity(db))?.agentId : undefined);
    const cleanIdempotencyKey = idempotencyKey?.trim();
    const deliveryId = cleanIdempotencyKey
      ? `dm_${createHash("sha256")
          .update(`${this.manager.localNodeName}\0${callerKey}\0${cleanIdempotencyKey}`, "utf8")
          .digest("hex")
          .slice(0, 32)}`
      : `dm_${randomUUID()}`;
    const localMessageId = deterministicPeerMessageId("dm_out", this.manager.localNodeName, deliveryId);

    const existing = cleanIdempotencyKey
      ? await getPeerDmDelivery(db, this.manager.localNodeName, deliveryId)
      : undefined;
    if (existing) {
      this.assertDmTargetMatchesBinding(effectiveRequest, existing, deliveryId);
      if (existing.remoteMessageId) {
        const existingLink =
          existing.peerLinkId && existing.peerNodeId && existing.peerLinkGeneration !== undefined
            ? undefined
            : await getPeerLink(db, existing.peerNode);
        await this.repairOriginDmHistoryFromBinding(
          db,
          existing,
          deliveryId,
          existingLink,
          caller,
          existing.senderAgentId ?? effectiveSenderAgentId,
          existing.senderAccess ?? verifiedOwnerAccess,
          effectiveRequest.summary,
          effectiveRequest.body,
          request.autoReply,
        );
        return { messageId: existing.localMessageId };
      }
    }

    let target: ResolvedRemoteMember | null = null;
    if (effectiveRequest.to.agentId) {
      const qualified = effectiveRequest.to.name
        ? parseQualifiedRemoteAddress(effectiveRequest.to.name)
        : null;
      const lookupNode = pinnedLink?.node ?? qualified?.node;
      const projected = await findProjectedRemoteAgent(db, effectiveRequest.to.agentId, lookupNode);
      if (projected) {
        target = {
          node: projected.node,
          remoteName: projected.remoteName,
          qualifiedName: projected.qualifiedName,
          agentId: projected.agentId,
          linkExists: true,
        };
      } else if (pinnedLink) {
        // Reply routing already carries the original immutable peer-link witness. The
        // sender need not appear in a roster: send its exact ID home for resolution,
        // never resolve the display name to a possible same-name replacement.
        const remoteName = qualified?.name ?? effectiveRequest.to.agentId;
        target = {
          node: pinnedLink.node,
          remoteName,
          qualifiedName: formatQualifiedRemoteName(remoteName, pinnedLink.node),
          agentId: effectiveRequest.to.agentId,
          linkExists: true,
        };
      } else if (existing) {
        const link = await getPeerLink(db, existing.peerNode);
        target = {
          node: existing.peerNode,
          remoteName: existing.targetName,
          qualifiedName: formatQualifiedRemoteName(existing.targetName, existing.peerNode),
          agentId: existing.targetAgentId,
          linkExists: Boolean(link),
        };
      } else {
        // An explicit agentId must NEVER fall back to resolving `request.to.name` (which could
        // retarget a stale ID onto a same-name replacement). Refuse remote-qualified names
        // immediately, and let local-only IDs fall through to exact local ID resolution.
        if (pinnedLink || (qualified && qualified.node !== this.manager.localNodeName)) {
          throw new PeerLinkError("dm_target_not_found", "recipient not found", 404);
        }
        return null;
      }
    } else if (effectiveRequest.to.name) {
      target = await this.resolveRemoteMember(effectiveRequest.to.name);
      if (target && !target.agentId && existing) {
        target = {
          ...target,
          agentId: existing.targetAgentId,
        };
      }
    }
    if (!target) return null;

    if (!target.linkExists) {
      throw new PeerLinkError("not_found", `unknown peer node: ${target.node}`, 404);
    }

    const peerLink = await getPeerLink(db, target.node);
    if (!peerLink) {
      throw new PeerLinkError("not_found", `unknown peer node: ${target.node}`, 404);
    }
    if (pinnedLink) {
      if (
        peerLink.linkId !== pinnedLink.linkId ||
        (pinnedLink.remoteNodeId &&
          peerLink.remoteNodeId &&
          peerLink.remoteNodeId !== pinnedLink.remoteNodeId)
      ) {
        throw new PeerLinkError(
          "dm_recipient_mismatch",
          `reply target link ${pinnedLink.linkId} does not match ${peerLink.node} (${peerLink.linkId})`,
          409,
        );
      }
    }

    if (existing) {
      if (
        existing.peerNode !== target.node ||
        existing.targetName.toLowerCase() !== target.remoteName.toLowerCase() ||
        (effectiveRequest.to.agentId && existing.targetAgentId !== effectiveRequest.to.agentId)
      ) {
        throw new PeerLinkError(
          "dm_recipient_mismatch",
          `idempotent DM delivery ${deliveryId} was bound to ${existing.targetName}@${existing.peerNode}, not ${target.remoteName}@${target.node}`,
          409,
        );
      }
      if (target.agentId && existing.targetAgentId !== target.agentId) {
        throw new PeerLinkError(
          "dm_recipient_mismatch",
          `idempotent DM delivery ${deliveryId} was bound to agentId ${existing.targetAgentId ?? "none"}, not replacement ${target.agentId}`,
          409,
        );
      }
      if (existing.peerLinkId && existing.peerLinkId !== peerLink.linkId) {
        throw new PeerLinkError(
          "dm_recipient_mismatch",
          `idempotent DM delivery ${deliveryId} was bound to link ${existing.peerLinkId}, not ${peerLink.linkId}`,
          409,
        );
      }
    }

    const normalizedTargetName = target.remoteName.trim().toLowerCase();
    const knownPeerOwner = peerLink.ownerName?.trim().toLowerCase();
    const isOperatorTarget =
      !effectiveRequest.to.agentId &&
      !target.agentId &&
      (normalizedTargetName === "operator" ||
        (Boolean(knownPeerOwner) && normalizedTargetName === knownPeerOwner));

    let pinnedTargetAgentId = existing ? existing.targetAgentId : target.agentId;
    if (!pinnedTargetAgentId && isOperatorTarget) {
      pinnedTargetAgentId = `${OPERATOR_BINDING_PREFIX}${knownPeerOwner ?? "operator"}`;
    }
    if (!pinnedTargetAgentId) {
      if (cleanIdempotencyKey) {
        throw new PeerLinkError("dm_target_not_found", "recipient not found", 404);
      }
    }

    if (peerLink.approvalState !== "approved") {
      throw new PeerLinkError(
        peerLink.approvalState === "refused" ? "link_refused" : "link_pending_approval",
        peerLink.approvalState === "refused"
          ? `peer link ${target.node} is refused; message not delivered`
          : `peer link ${target.node} is pending approval; message not delivered`,
        403,
      );
    }

    const recoverable =
      peerLink.approvalState === "approved" &&
      peerLink.status !== "error" &&
      this.manager.currentLinkGeneration(target.node) === peerLink.generation;

    const existingOutbox =
      existing && !existing.remoteMessageId
        ? await getPeerDmOutbox(db, deliveryId)
        : undefined;

    let peerConnected = this.manager.isPeerConnected(target.node);
    if (!peerConnected) {
      if (recoverable) {
        if (existingOutbox?.status === "queued") {
          return {
            messageId: existing!.localMessageId,
            queued: true,
            deliveryStatus: "waiting_for_peer",
            waitingReason: formatWaitingForPeerReason(peerLink),
          };
        }
        if (existing && !existing.remoteMessageId) {
          await this.manager.waitForPeerReady(target.node, peerLink.generation, 10_000);
        } else if (this.manager.isPeerConnecting(target.node)) {
          await this.manager.waitForInFlightConnection(target.node, peerLink.generation, 2_000);
        }
        peerConnected = this.manager.isPeerConnected(target.node);
      } else {
        this.assertPeerReachable(target.node);
      }
    }

    const createdAt = this.now();
    const bound = await bindPeerDmDelivery(db, {
      originNode: this.manager.localNodeName,
      deliveryId,
      callerKey,
      peerNode: target.node,
      targetName: target.remoteName,
      targetAgentId: pinnedTargetAgentId,
      localMessageId,
      peerLinkId: peerLink.linkId,
      peerNodeId: peerLink.remoteNodeId,
      peerLinkGeneration: peerLink.generation,
      senderAgentId: effectiveSenderAgentId,
      senderName: caller.name,
      senderKind: caller.kind ?? Kind.Human,
      senderLocality: caller.locality ?? Locality.Local,
      senderAccess: verifiedOwnerAccess,
      now: createdAt,
    });
    if (
      bound.peerNode !== target.node ||
      bound.targetName.toLowerCase() !== target.remoteName.toLowerCase() ||
      (effectiveRequest.to.agentId && bound.targetAgentId !== effectiveRequest.to.agentId)
    ) {
      throw new PeerLinkError(
        "dm_recipient_mismatch",
        `idempotent DM delivery ${deliveryId} was bound to ${bound.targetName}@${bound.peerNode}, not ${target.remoteName}@${target.node}`,
        409,
      );
    }
    if (bound.remoteMessageId) {
      await this.repairOriginDmHistoryFromBinding(
        db,
        bound,
        deliveryId,
        peerLink,
        caller,
        bound.senderAgentId ?? effectiveSenderAgentId,
        bound.senderAccess ?? verifiedOwnerAccess,
        effectiveRequest.summary,
        effectiveRequest.body,
        request.autoReply,
      );
      return { messageId: bound.localMessageId };
    }
    if (target.agentId && bound.targetAgentId !== target.agentId) {
      throw new PeerLinkError(
        "dm_recipient_mismatch",
        `idempotent DM delivery ${deliveryId} was bound to agentId ${bound.targetAgentId ?? "none"}, not replacement ${target.agentId}`,
        409,
      );
    }
    pinnedTargetAgentId = bound.targetAgentId;
    if (!pinnedTargetAgentId && cleanIdempotencyKey) {
      throw new PeerLinkError(
        "dm_recipient_unprojected",
        `idempotent DM delivery ${deliveryId} lacks a bound exact remote agentId`,
        409,
      );
    }

    const operatorBinding = isOperatorBindingMarker(pinnedTargetAgentId);
    const fromQualified = qualifySenderForOrigin(caller.name, this.manager.localNodeName);
    const dmParams: Record<string, unknown> = {
      deliveryId,
      originGeneration: peerLink.generation,
      originNode: this.manager.localNodeName,
      via: [this.manager.localNodeName],
      to: target.remoteName,
      ...(operatorBinding
        ? { targetKind: "operator" }
        : pinnedTargetAgentId
          ? { toAgentId: pinnedTargetAgentId }
          : {}),
      from: caller.name,
      fromQualified,
      fromKind: caller.kind === Kind.Agent ? "agent" : "human",
      ...(caller.agentId ? { fromAgentId: caller.agentId } : {}),
      ...(effectiveRequest.summary !== undefined ? { summary: effectiveRequest.summary } : {}),
      body: effectiveRequest.body,
      mention: effectiveRequest.mention ?? [],
      createdAt,
      ...(request.autoReply ? { autoReply: true } : {}),
    };

    const enqueueForLaterDelivery = async (): Promise<RemoteDmAck> => {
      const waitingReason = formatWaitingForPeerReason(peerLink);
      const metadata: Record<string, unknown> = {
        ...(request.autoReply ? { auto_reply: true } : {}),
        deliveryStatus: "waiting_for_peer",
        waitingReason,
        peerQueued: true,
        peerNode: target.node,
      };
      const queuedMessage = this.buildOriginDmMessage({
        localMessageId: bound.localMessageId,
        deliveryId,
        remoteMessageId: "",
        peerNode: target.node,
        peerLinkId: peerLink.linkId,
        peerNodeId: peerLink.remoteNodeId,
        peerLinkGeneration: peerLink.generation,
        targetName: target.remoteName,
        targetAgentId: pinnedTargetAgentId,
        caller,
        senderAgentId: effectiveSenderAgentId,
        senderAccess: verifiedOwnerAccess,
        summary: effectiveRequest.summary,
        body: effectiveRequest.body,
        createdAt: bound.createdAt,
        autoReply: request.autoReply,
      });
      const queuedProvenance: Record<string, unknown> = {
        ...queuedMessage.provenance,
        peer: {
          ...((queuedMessage.provenance.peer as Record<string, unknown>) ?? {}),
          queued: true,
          deliveryStatus: "waiting_for_peer",
          waitingReason,
        },
      };
      delete (queuedProvenance.peer as Record<string, unknown>).remoteMessageId;
      const payload: QueuedPeerDmPayload = {
        params: dmParams,
        originMessage: {
          localMessageId: bound.localMessageId,
          deliveryId,
          peerNode: target.node,
          peerLinkId: peerLink.linkId,
          peerNodeId: peerLink.remoteNodeId,
          peerLinkGeneration: peerLink.generation,
          targetName: target.remoteName,
          targetAgentId: pinnedTargetAgentId,
          fromName: caller.name,
          fromAgentId: effectiveSenderAgentId ?? caller.agentId,
          senderKind: caller.kind ?? Kind.Human,
          senderLocality: caller.locality ?? Locality.Local,
          senderAccess: verifiedOwnerAccess,
          summary: effectiveRequest.summary,
          body: effectiveRequest.body,
          createdAt: bound.createdAt,
          autoReply: request.autoReply,
        },
      };
      const enqueueResult = await enqueuePeerDmOutbox(db, {
        deliveryId,
        originNode: this.manager.localNodeName,
        peerNode: target.node,
        peerLinkId: peerLink.linkId,
        peerNodeId: peerLink.remoteNodeId,
        peerLinkGeneration: peerLink.generation,
        localMessageId: bound.localMessageId,
        targetName: target.remoteName,
        targetAgentId: pinnedTargetAgentId,
        payloadJson: JSON.stringify(payload),
        message: {
          messageId: queuedMessage.messageId,
          kind: queuedMessage.kind,
          fromName: queuedMessage.fromName,
          fromAgentId: queuedMessage.fromAgentId,
          toName: queuedMessage.toName,
          toAgentId: queuedMessage.toAgentId,
          summary: queuedMessage.summary,
          body: queuedMessage.body,
          provenance: queuedProvenance,
          metadata,
          createdAt: queuedMessage.createdAt,
        },
        now: this.now(),
      });
      if (enqueueResult === "queued") {
        publishCanonicalMessageKeys(this.changeBus, { ...queuedMessage, provenance: queuedProvenance, metadata });
        this.changeBus.publish("peer-links");
      }
      // Guard against a concurrent reconnect right as the row committed.
      if (this.manager.isPeerConnected(target.node) && !this.outboxRetryTimers.has(target.node)) {
        void this.flushQueuedDmsForPeer(target.node);
      }
      return {
        messageId: bound.localMessageId,
        queued: true,
        deliveryStatus: "waiting_for_peer",
        waitingReason,
      };
    };

    const queueBehindExisting =
      !peerConnected ||
      existingOutbox?.status === "queued" ||
      this.flushingOutboxPeers.has(target.node) ||
      (await listQueuedPeerDmOutbox(db, target.node, 1)).length > 0;
    if (queueBehindExisting) {
      return enqueueForLaterDelivery();
    }

    let remoteRes: { ok?: boolean; messageId?: string };
    try {
      remoteRes = await sendDmWithReceiptRecovery<{ ok?: boolean; messageId?: string }>({
        manager: this.manager,
        node: target.node,
        generation: peerLink.generation,
        deliveryId,
        assertCurrentLink: async () => {
          const current = await getPeerLinkByLinkId(db, peerLink.linkId);
          if (!current || current.node !== target.node || current.generation !== peerLink.generation ||
              current.remoteNodeId !== peerLink.remoteNodeId || current.approvalState !== "approved") {
            throw new PeerLinkError("link_generation_mismatch", "DM receipt recovery link changed", 409);
          }
        },
        params: dmParams,
      });
    } catch (error) {
      if (
        error instanceof PeerLinkError &&
        (error.code === "peer_unreachable" || error.code === "peer_timeout")
      ) {
        const latestLink = await getPeerLinkByLinkId(db, peerLink.linkId);
        if (
          latestLink &&
          latestLink.approvalState === "approved" &&
          latestLink.status !== "error" &&
          latestLink.generation === peerLink.generation &&
          this.manager.currentLinkGeneration(target.node) === peerLink.generation
        ) {
          return enqueueForLaterDelivery();
        }
      }
      throw error;
    }
    const confirmedRemoteId =
      typeof remoteRes?.messageId === "string" && remoteRes.messageId.trim().length > 0
        ? remoteRes.messageId.trim()
        : undefined;
    if (!confirmedRemoteId) {
      throw new PeerLinkError(
        "delivery_failed",
        `peer ${target.node} did not return a durable DM delivery receipt`,
        502,
      );
    }

    const originMessage = this.buildOriginDmMessage({
      localMessageId: bound.localMessageId,
      deliveryId,
      remoteMessageId: confirmedRemoteId,
      peerNode: target.node,
      peerLinkId: peerLink.linkId,
      peerNodeId: peerLink.remoteNodeId,
      peerLinkGeneration: peerLink.generation,
      targetName: target.remoteName,
      targetAgentId: pinnedTargetAgentId,
      caller,
      senderAgentId: effectiveSenderAgentId,
      senderAccess: verifiedOwnerAccess,
      summary: effectiveRequest.summary,
      body: effectiveRequest.body,
      createdAt,
      autoReply: request.autoReply,
    });
    this.seenOutboundDm.set(bound.localMessageId, bound.localMessageId);
    const inserted = await commitPeerDmDeliveryReceipt(db, {
      originNode: this.manager.localNodeName,
      deliveryId,
      remoteMessageId: confirmedRemoteId,
      message: originMessage,
    });
    if (inserted === "inserted") {
      publishCanonicalMessageKeys(this.changeBus, originMessage);
    }

    return { messageId: bound.localMessageId };
  }

  private async resolveWitnessedDmRequest(
    db: Client,
    request: SendRequest & { to: Extract<SendRequest["to"], { verb: "dm" }> },
    peerWitness?: PeerDmRouteWitness,
  ): Promise<{
    effectiveRequest: SendRequest & { to: Extract<SendRequest["to"], { verb: "dm" }> };
    pinnedLink?: PeerLinkRow;
  }> {
    const qualified = request.to.name ? parseQualifiedRemoteAddress(request.to.name) : null;
    if (peerWitness?.linkId || peerWitness?.nodeId) {
      let pinnedLink = peerWitness.linkId
        ? await getPeerLinkByLinkId(db, peerWitness.linkId)
        : undefined;
      if (!pinnedLink && !peerWitness.linkId && peerWitness.nodeId) {
        pinnedLink = await getPeerLinkByRemoteNodeId(db, peerWitness.nodeId);
      }
      if (!pinnedLink) {
        throw new PeerLinkError(
          "dm_recipient_mismatch",
          "reply target peer link no longer exists; refusing fallback to current label",
          409,
        );
      }
      if (peerWitness.linkId && pinnedLink.linkId !== peerWitness.linkId) {
        throw new PeerLinkError(
          "dm_recipient_mismatch",
          `reply target link ${peerWitness.linkId} does not match ${pinnedLink.linkId}`,
          409,
        );
      }
      if (
        peerWitness.nodeId &&
        pinnedLink.remoteNodeId &&
        pinnedLink.remoteNodeId !== peerWitness.nodeId
      ) {
        throw new PeerLinkError(
          "dm_recipient_mismatch",
          `reply target peer nodeId ${peerWitness.nodeId} does not match ${pinnedLink.remoteNodeId}`,
          409,
        );
      }
      const effectiveRequest: SendRequest & { to: Extract<SendRequest["to"], { verb: "dm" }> } = qualified
        ? {
            ...request,
            to: {
              ...request.to,
              name: formatQualifiedRemoteName(qualified.name, pinnedLink.node),
            },
          }
        : request;
      return { effectiveRequest, pinnedLink };
    }

    const nodeCandidate =
      qualified && qualified.node !== this.manager.localNodeName
        ? qualified.node
        : peerWitness?.originNode;
    if (nodeCandidate && nodeCandidate !== this.manager.localNodeName) {
      const retired = await getRetiredPeerLabel(db, nodeCandidate);
      if (retired) {
        const directLink = await getPeerLink(db, nodeCandidate);
        if (directLink && directLink.linkId !== retired.linkId) {
          throw new PeerLinkError(
            "dm_recipient_mismatch",
            `peer label ${nodeCandidate} was retired by link ${retired.linkId} and cannot route to ${directLink.linkId}`,
            409,
          );
        }
        const originalLink = await getPeerLinkByLinkId(db, retired.linkId);
        if (
          !originalLink ||
          (retired.remoteNodeId &&
            originalLink.remoteNodeId &&
            originalLink.remoteNodeId !== retired.remoteNodeId)
        ) {
          throw new PeerLinkError(
            "dm_recipient_mismatch",
            `peer label ${nodeCandidate} was retired and its original link is no longer active`,
            409,
          );
        }
        const effectiveRequest: SendRequest & { to: Extract<SendRequest["to"], { verb: "dm" }> } = qualified
          ? {
              ...request,
              to: {
                ...request.to,
                name: formatQualifiedRemoteName(qualified.name, originalLink.node),
              },
            }
          : request;
        return { effectiveRequest, pinnedLink: originalLink };
      }
    }

    return { effectiveRequest: request };
  }

  private assertDmTargetMatchesBinding(
    request: SendRequest,
    existing: PeerDmDeliveryRecord,
    deliveryId: string,
  ): void {
    if (request.to.verb !== "dm") return;
    if (request.to.agentId && existing.targetAgentId !== request.to.agentId) {
      throw new PeerLinkError(
        "dm_recipient_mismatch",
        `idempotent DM delivery ${deliveryId} was bound to agentId ${existing.targetAgentId ?? "none"}, not ${request.to.agentId}`,
        409,
      );
    }
    if (request.to.name) {
      const qualified = parseQualifiedRemoteAddress(request.to.name);
      if (qualified) {
        if (
          qualified.node !== existing.peerNode ||
          qualified.name.toLowerCase() !== existing.targetName.toLowerCase()
        ) {
          throw new PeerLinkError(
            "dm_recipient_mismatch",
            `idempotent DM delivery ${deliveryId} was bound to ${existing.targetName}@${existing.peerNode}, not ${qualified.name}@${qualified.node}`,
            409,
          );
        }
      } else if (!request.to.agentId) {
        throw new PeerLinkError(
          "dm_recipient_mismatch",
          `idempotent DM delivery ${deliveryId} was bound to ${existing.targetName}@${existing.peerNode}, not local target ${request.to.name}`,
          409,
        );
      } else if (request.to.name.trim().toLowerCase() !== existing.targetName.toLowerCase()) {
        throw new PeerLinkError(
          "dm_recipient_mismatch",
          `idempotent DM delivery ${deliveryId} was bound to ${existing.targetName}@${existing.peerNode}, not ${request.to.name}`,
          409,
        );
      }
    }
  }

  private buildOriginDmMessage(input: {
    localMessageId: string;
    deliveryId: string;
    remoteMessageId: string;
    peerNode: string;
    peerLinkId?: string;
    peerNodeId?: string;
    peerLinkGeneration?: number;
    targetName: string;
    targetAgentId?: string;
    caller: GatewayCallerIdentity;
    senderAgentId?: string;
    senderAccess?: string;
    summary?: string;
    body: string;
    createdAt: number;
    autoReply?: boolean;
  }): CanonicalGatewayMessage {
    return {
      messageId: input.localMessageId,
      kind: "dm",
      fromName: input.caller.name,
      fromAgentId: input.senderAgentId ?? input.caller.agentId,
      toName: formatQualifiedRemoteName(input.targetName, input.peerNode),
      toAgentId: isOperatorBindingMarker(input.targetAgentId) ? undefined : input.targetAgentId,
      summary: input.summary,
      body: input.body,
      provenance: {
        from: input.caller.name,
        kind: input.caller.kind ?? Kind.Human,
        locality: input.caller.locality ?? Locality.Local,
        ...((input.senderAccess === "owner" || isOwnerPasskeyCaller(input.caller)) ? { access: "owner" } : {}),
        peer: {
          originNode: this.manager.localNodeName,
          via: [this.manager.localNodeName],
          deliveryId: input.deliveryId,
          remoteMessageId: input.remoteMessageId,
          ...(input.peerLinkId ? { peerLinkId: input.peerLinkId } : {}),
          ...(input.peerNodeId ? { peerNodeId: input.peerNodeId } : {}),
          ...(input.peerLinkGeneration ? { peerLinkGeneration: input.peerLinkGeneration } : {}),
        },
      },
      createdAt: input.createdAt,
      ...(input.autoReply ? { autoReply: true } : {}),
    };
  }

  private async repairOriginDmHistoryFromBinding(
    db: Client,
    binding: PeerDmDeliveryRecord,
    deliveryId: string,
    fallbackLink: PeerLinkRow | undefined,
    caller: GatewayCallerIdentity,
    senderAgentId: string | undefined,
    senderAccess: string | undefined,
    summary: string | undefined,
    body: string,
    autoReply: boolean | undefined,
  ): Promise<void> {
    if (!binding.remoteMessageId) return;
    await this.ensureOriginDmHistory(db, {
      localMessageId: binding.localMessageId,
      deliveryId,
      remoteMessageId: binding.remoteMessageId,
      peerNode: binding.peerNode,
      peerLinkId: binding.peerLinkId ?? fallbackLink?.linkId,
      peerNodeId: binding.peerNodeId ?? fallbackLink?.remoteNodeId,
      peerLinkGeneration: binding.peerLinkGeneration ?? fallbackLink?.generation,
      targetName: binding.targetName,
      targetAgentId: binding.targetAgentId,
      caller,
      senderAgentId,
      senderAccess,
      summary,
      body,
      createdAt: binding.createdAt,
      autoReply,
    });
  }

  private async ensureOriginDmHistory(
    db: Client,
    input: {
      localMessageId: string;
      deliveryId: string;
      remoteMessageId: string;
      peerNode: string;
      peerLinkId?: string;
      peerNodeId?: string;
      peerLinkGeneration?: number;
      targetName: string;
      targetAgentId?: string;
      caller: GatewayCallerIdentity;
      senderAgentId?: string;
      senderAccess?: string;
      summary?: string;
      body: string;
      createdAt: number;
      autoReply?: boolean;
    },
  ): Promise<void> {
    const existingRow = await db.execute({
      sql: "SELECT 1 FROM gateway_peer_messages WHERE message_id = ? LIMIT 1",
      args: [input.localMessageId],
    });
    if (existingRow.rows.length > 0) {
      this.seenOutboundDm.set(input.localMessageId, input.localMessageId);
      return;
    }
    const message = this.buildOriginDmMessage(input);
    this.seenOutboundDm.set(input.localMessageId, input.localMessageId);
    await insertCanonicalMessage(db, message, this.changeBus);
    const repaired = await db.execute({
      sql: "SELECT 1 FROM gateway_peer_messages WHERE message_id = ? LIMIT 1",
      args: [input.localMessageId],
    });
    if (repaired.rows.length === 0) {
      throw new PeerLinkError(
        "delivery_failed",
        `failed to persist local origin history for confirmed peer DM ${input.localMessageId}`,
        500,
      );
    }
  }

  /**
   * Synchronously mirror a REST-posted shared-thread message to every authorized peer sharing
   * that exact committed thread incarnation and require a durable remote `messageId` receipt
   * before REST returns 201.
   *
   * Proves committed `(messageId, thread_id, body)` from `bus_messages` before any network send
   * so an idempotent retry returning an older message's ACK can NEVER mirror into a replaced or
   * freshly re-shared same-name thread (`409 thread_identity_mismatch`).
   */
  async mirrorSharedThreadPostSync(input: {
    messageId: string;
    threadName: string;
    expectedThreadId?: string;
    expectedPeers?: Record<string, string>;
    caller: GatewayCallerIdentity;
    summary?: string;
    body: string;
    mention?: string[];
    autoReply?: boolean;
  }): Promise<void> {
    const cleanThread = input.threadName.trim();
    if (!cleanThread) return;
    const db = await this.getDb();
    const peers = await listPeersForSharedThread(db, cleanThread);
    if (input.expectedPeers) {
      for (const expectedPeer of Object.keys(input.expectedPeers)) {
        if (!peers.includes(expectedPeer)) {
          throw new PeerLinkError(
            "share_revoked",
            `posted locally (${input.messageId}) but share with ${expectedPeer} was revoked before remote delivery`,
            409,
          );
        }
      }
    }
    if (peers.length === 0) return;

    // Require positive committed message + thread_id proof from canonical storage before sending.
    // Briefly await projection catch-up if the daemon IPC ACK arrived just ahead of the stream,
    // and fail closed (409) if committed message/thread identity proof is absent or mismatched.
    const committedRow = await this.waitForCommittedThreadMessage(db, input.messageId);
    const committedKind = optionalString(committedRow?.kind);
    const committedThreadId = optionalString(committedRow?.thread_id);
    const committedBody = typeof committedRow?.body === "string" ? committedRow.body : undefined;
    if (!committedRow || committedKind !== "thread" || !committedThreadId || !committedBody) {
      throw new PeerLinkError(
        "thread_identity_unverified",
        `cannot mirror shared thread post ${input.messageId} without committed message/thread identity proof`,
        409,
      );
    }

    const localThreadId = await lookupLocalThreadId(db, cleanThread);
    if (
      !localThreadId ||
      committedThreadId !== localThreadId ||
      (input.expectedThreadId && committedThreadId !== input.expectedThreadId)
    ) {
      throw new PeerLinkError(
        "thread_identity_mismatch",
        `committed message ${input.messageId} belongs to thread ${committedThreadId}, not active shared thread ${localThreadId ?? "missing"}`,
        409,
      );
    }

    const committedMetadata = parseJsonValue(committedRow.metadata_json);
    const committedPeerTargets = extractPeerTargets(committedMetadata);
    const committedAutoReply =
      input.autoReply === true ||
      asPlainObject(committedMetadata)?.auto_reply === true ||
      asPlainObject(committedMetadata)?.autoReply === true;

    const createdAt = this.now();
    const fromName =
      optionalString(committedRow.from_name) ?? input.caller.name?.trim() ?? "unknown";
    const fromAgentId = optionalString(committedRow.from_agent_id) ?? input.caller.agentId;
    const committedSummary = optionalString(committedRow.summary) ?? input.summary;
    const fromQualified = qualifySenderForOrigin(fromName, this.manager.localNodeName);
    let firstRefusal: PeerLinkError | undefined;

    for (const peerNode of peers) {
      const share = await getPeerSharedThread(db, cleanThread, peerNode);
      if (!share?.threadId) {
        if (input.expectedPeers?.[peerNode]) {
          throw new PeerLinkError(
            "share_revoked",
            `posted locally (${input.messageId}) but share with ${peerNode} was revoked before remote delivery`,
            409,
          );
        }
        continue;
      }
      if (share.threadId !== committedThreadId) {
        throw new PeerLinkError(
          "thread_identity_mismatch",
          `committed message ${input.messageId} thread ${committedThreadId} does not match approved share ${share.threadId} for ${peerNode}`,
          409,
        );
      }
      const allowedOut = await isPeerAuthorizedForThread(db, {
        peerNode,
        threadName: cleanThread,
        capability: "thread.read",
        expectedGeneration: this.manager.currentLinkGeneration(peerNode),
      });
      if (!allowedOut) {
        if (input.expectedPeers?.[peerNode]) {
          throw new PeerLinkError(
            "share_revoked",
            `posted locally (${input.messageId}) but share with ${peerNode} was revoked before remote delivery`,
            409,
          );
        }
        continue;
      }
      if (!share.remoteThreadId) {
        throw new PeerLinkError(
          "thread_identity_unverified",
          `shared thread ${cleanThread} for peer ${peerNode} lacks persisted remote thread identity proof`,
          409,
        );
      }
      // Require original admission-time peer-share evidence for this committed message.
      // Never adopt a newer peer incarnation for a previously admitted post or idempotent retry.
      if (!committedPeerTargets || committedPeerTargets.originThreadId !== committedThreadId) {
        throw new PeerLinkError(
          "thread_identity_unverified",
          `committed message ${input.messageId} lacks original peer-share target proof for ${peerNode}`,
          409,
        );
      }
      const admittedRemoteThreadId = committedPeerTargets.peers[peerNode];
      if (!admittedRemoteThreadId) {
        throw new PeerLinkError(
          "thread_identity_unverified",
          `committed message ${input.messageId} was not admitted for peer ${peerNode} on ${cleanThread}`,
          409,
        );
      }
      if (admittedRemoteThreadId !== share.remoteThreadId) {
        throw new PeerLinkError(
          "thread_identity_mismatch",
          `committed message ${input.messageId} targets original peer thread ${admittedRemoteThreadId}, not active share ${share.remoteThreadId} on ${peerNode}`,
          409,
        );
      }

      // Bind/verify durable per-message delivery evidence across restarts (not an outbox).
      const binding = await bindPeerThreadDelivery(db, {
        peerNode,
        messageId: input.messageId,
        threadName: cleanThread,
        originThreadId: committedThreadId,
        remoteThreadId: admittedRemoteThreadId,
        now: createdAt,
      });
      if (
        binding.originThreadId !== committedThreadId ||
        binding.remoteThreadId !== share.remoteThreadId
      ) {
        throw new PeerLinkError(
          "thread_identity_mismatch",
          `committed message ${input.messageId} is bound to (${binding.originThreadId}, ${binding.remoteThreadId}), not (${committedThreadId}, ${share.remoteThreadId})`,
          409,
        );
      }
      const dedupeKey = `${peerNode}:${committedThreadId}:${binding.remoteThreadId}:${input.messageId}`;
      const priorFailure = parseTerminalThreadFailure(binding.remoteMessageId);
      if (priorFailure) {
        const recordedReason = this.failedThreadMirrors.find(
          (entry) => entry.peerNode === peerNode && entry.messageId === input.messageId,
        )?.reason;
        firstRefusal ??= new PeerLinkError(
          priorFailure.code,
          `posted locally (${input.messageId}) but remote delivery to ${peerNode} failed: ${recordedReason ?? priorFailure.code}`,
          priorFailure.status,
        );
        continue;
      }
      if (binding.remoteMessageId || this.seenOutboundThread.has(dedupeKey)) {
        if (binding.remoteMessageId) {
          this.seenOutboundThread.set(dedupeKey, binding.remoteMessageId);
        }
        continue;
      }
      // Always serialize outbound sends through the single-flight per-peer thread flush lock
      // so overlapping posts never trigger duplicate or out-of-order RPC delivery.
      if (this.manager.isPeerConnected(peerNode)) {
        await this.flushQueuedThreadsForPeer(peerNode);
        const updated = await getPeerThreadDelivery(db, peerNode, input.messageId);
        const refusal = parseTerminalThreadFailure(updated?.remoteMessageId);
        if (refusal) {
          const recordedReason = this.failedThreadMirrors.find(
            (entry) => entry.peerNode === peerNode && entry.messageId === input.messageId,
          )?.reason;
          firstRefusal ??= new PeerLinkError(
            refusal.code,
            `posted locally (${input.messageId}) but remote delivery to ${peerNode} failed: ${recordedReason ?? refusal.code}`,
            refusal.status,
          );
          continue;
        }
      }
    }
    if (firstRefusal) {
      throw firstRefusal;
    }
  }

  private async waitForCommittedThreadMessage(
    db: Client,
    messageId: string,
    maxWaitMs = 500,
  ): Promise<Record<string, unknown> | undefined> {
    const deadline = Date.now() + maxWaitMs;
    while (true) {
      const res = await db.execute({
        sql: "SELECT kind, thread_id, body, summary, from_name, from_agent_id, provenance_json, metadata_json, mention_json FROM core_shared_thread_messages_v1 WHERE message_id = ? LIMIT 1",
        args: [messageId],
      });
      if (res.rows[0]) {
        return res.rows[0] as Record<string, unknown>;
      }
      if (Date.now() >= deadline) {
        return undefined;
      }
      await new Promise((resolve) => setTimeout(resolve, 15));
    }
  }

  /** Recent undelivered native/MCP thread mirror attempts (local-only posts when peer was offline). */
  recentThreadMirrorFailures(): ReadonlyArray<{
    messageId: string;
    threadName: string;
    peerNode: string;
    reason: string;
    at: number;
  }> {
    return this.failedThreadMirrors;
  }

  // ── projection hook: direct mirroring for connected peers (no store-and-forward in MVP)

  /**
   * Projection hook retained for interface compatibility.
   * In the narrow MVP, ONLY REST posts with admission-time `peerTargets` proof cross to a peer
   * synchronously via `mirrorSharedThreadPostSync` (and `trySendRemoteDm` for DMs). Unstamped
   * native/MCP posts and delayed projections stay strictly local-only and NEVER derive late
   * cross-peer authority.
   */
  async onLocalMessageAccepted(event: CanonicalProjectionEvent): Promise<void> {
    if (event.kind !== "message.accepted") return;
    // Intentionally local-only: cross-peer mirroring runs exclusively via proved synchronous REST
    // admission (`mirrorSharedThreadPostSync` / `trySendRemoteDm`).
  }

  // ── inbound border handlers ──────────────────────────────────────────────────

  private async handleInboundThreadShareRpc(
    rawParams: unknown,
    ctx: PeerLinkRequestContext,
  ): Promise<{ ok: true; thread: string; threadId?: string; shared: boolean }> {
    const params = asPlainObject(rawParams);
    if (!params) {
      throw new PeerLinkError("bad_request", "bus.thread.share params must be an object", 400);
    }
    const action = params.action;
    const thread = requireThreadName(typeof params.thread === "string" ? params.thread : "");
    const db = await this.getDb();
    const link = await getPeerLink(db, ctx.peerNode);
    if (!link || link.generation !== ctx.linkGeneration || link.approvalState !== "approved") {
      throw new PeerLinkError("forbidden", "peer link is not approved or no longer active", 403);
    }
    const callerBase = stripNodeSuffix(optionalString(params.callerName) ?? ctx.peerNode);
    const peerCaller = this.delegatedPeerSenderCaller(
      ctx.peerNode,
      callerBase,
      "human",
      link.linkId,
    );
    // On Talk links, only the host owner may alter host thread consent; an inbound Talk peer
    // cannot share, rebind, or unshare host-owned threads over RPC.
    if (ctx.linkMode === "talk" && link.direction === "inbound") {
      throw new PeerLinkError(
        "forbidden",
        `talk peer ${ctx.peerNode} cannot mutate host thread share consent for ${thread}`,
        403,
      );
    }

    if (action === "share") {
      const originThreadId = optionalString(params.originThreadId);
      if (!originThreadId) {
        throw new PeerLinkError(
          "bad_request",
          "bus.thread.share action=share requires originThreadId",
          400,
        );
      }
      const boundThreadId = await this.verifyOrMaterializeInboundThreadConsent(
        db,
        thread,
        ctx,
        peerCaller,
        undefined,
        originThreadId,
      );
      this.changeBus.publish("threads");
      this.changeBus.publish(`thread-name:${thread}`);
      return { ok: true, thread, threadId: boundThreadId, shared: true };
    }
    if (action === "unshare") {
      const originThreadId = optionalString(params.originThreadId);
      const expectedRemoteThreadId = optionalString(params.expectedRemoteThreadId);
      if (originThreadId || expectedRemoteThreadId) {
        const existingShare = await getPeerSharedThread(db, thread, ctx.peerNode);
        if (
          !existingShare ||
          (originThreadId && existingShare.remoteThreadId !== originThreadId) ||
          (expectedRemoteThreadId && existingShare.threadId !== expectedRemoteThreadId)
        ) {
          return { ok: true, thread, shared: false };
        }
      }
      await unshareThreadWithPeer(db, thread, ctx.peerNode, {
        preservePriorApproval: true,
        now: this.now(),
      });
      this.changeBus.publish("threads");
      this.changeBus.publish(`thread-name:${thread}`);
      return { ok: true, thread, shared: false };
    }
    throw new PeerLinkError("bad_request", "bus.thread.share action must be share or unshare", 400);
  }

  /** True only when this node's own approved, current-generation Talk link to the caller is outbound. */
  private async isTalkHostCaller(ctx: PeerLinkRequestContext): Promise<boolean> {
    const link = await getPeerLink(await this.getDb(), ctx.peerNode);
    return Boolean(link && link.mode === "talk" && link.direction === "outbound"
      && link.approvalState === "approved" && link.generation === ctx.linkGeneration);
  }

  private async handleInboundThreadMemberRpc(
    rawParams: unknown,
    ctx: PeerLinkRequestContext,
  ): Promise<{ ok: true; thread: string; threadId?: string; member: string; shared: boolean }> {
    const params = asPlainObject(rawParams);
    // T-1000: on a Talk link this node DIALED (outbound), the caller is the host it joined. The
    // host may add this node's agents to a host thread; consent still goes through the same
    // materialize/verify path as a host-offered share. An invitee (the host's inbound side) still
    // cannot modify host membership, and removal stays owner-only.
    const talkHostAdd = ctx.linkMode === "talk" && params?.action === "add"
      && await this.isTalkHostCaller(ctx);
    if (ctx.linkMode !== "owner" && !talkHostAdd) {
      throw new PeerLinkError(
        "forbidden",
        `peer ${ctx.peerNode} requires an owner link to modify thread membership`,
        403,
      );
    }
    if (!params) {
      throw new PeerLinkError("bad_request", "bus.thread.member params must be an object", 400);
    }
    const action = params.action;
    const thread = requireThreadName(typeof params.thread === "string" ? params.thread : "");
    const rawMember = optionalString(params.member);
    const agentId = optionalString(params.agentId);
    if (!rawMember && !agentId) {
      throw new PeerLinkError("bad_request", "bus.thread.member requires member or agentId", 400);
    }
    if (rawMember && rawMember.includes("@")) {
      throw new PeerLinkError(
        "bad_request",
        "bus.thread.member target must be a local member on this node",
        400,
      );
    }

    const db = await this.getDb();
    const link = await getPeerLink(db, ctx.peerNode);
    if (!link || link.generation !== ctx.linkGeneration || link.approvalState !== "approved") {
      throw new PeerLinkError("forbidden", "peer link is not approved or no longer active", 403);
    }
    const canManage = talkHostAdd || await isPeerAuthorizedForThread(db, {
      peerNode: ctx.peerNode,
      threadName: thread,
      capability: "thread.manage",
      expectedGeneration: ctx.linkGeneration,
    });
    if (!canManage) {
      throw new PeerLinkError(
        "forbidden",
        `peer ${ctx.peerNode} lacks thread.manage authority on ${thread}`,
        403,
      );
    }
    const resolved = await this.resolveLocalMember(db, rawMember, agentId);
    if (!resolved.found) {
      throw new PeerLinkError(
        "not_found",
        `local member not found on ${this.manager.localNodeName}: ${agentId ?? rawMember}`,
        404,
      );
    }
    const callerBase = stripNodeSuffix(optionalString(params.callerName) ?? ctx.peerNode);
    const peerCaller = this.delegatedPeerSenderCaller(
      ctx.peerNode,
      callerBase,
      "human",
      link.linkId,
    );

    if (action === "add") {
      const originThreadId = optionalString(params.originThreadId);
      if (!originThreadId) {
        throw new PeerLinkError(
          "bad_request",
          "bus.thread.member action=add requires originThreadId",
          400,
        );
      }
      // Carry the verified immutable `thread_id` through authoritative daemon dispatch.
      const approvedThreadId = await this.verifyOrMaterializeInboundThreadConsent(
        db,
        thread,
        ctx,
        peerCaller,
        [resolved.name],
        originThreadId,
      );
      await this.commands.submit(
        COMMAND_KINDS.threadAddMember,
        { name: thread, member: resolved.name, expectedThreadId: approvedThreadId },
        peerCaller,
      );
      this.changeBus.publish("threads");
      this.changeBus.publish(`thread-name:${thread}`);
      return { ok: true, thread, threadId: approvedThreadId, member: resolved.name, shared: true };
    }
    if (action === "remove") {
      const share = await getPeerSharedThread(db, thread, ctx.peerNode);
      if (!share) {
        throw new PeerLinkError("forbidden", `thread ${thread} is not shared with ${ctx.peerNode}`, 403);
      }
      const localThreadId = await lookupLocalThreadId(db, thread);
      if (!share.threadId || !localThreadId || share.threadId !== localThreadId) {
        throw new PeerLinkError(
          "thread_identity_mismatch",
          `local thread ${thread} identity does not match approved share`,
          409,
        );
      }
      try {
        await this.commands.submit(
          COMMAND_KINDS.threadRemoveMember,
          { name: thread, member: resolved.name, expectedThreadId: share.threadId },
          peerCaller,
        );
      } catch (error) {
        if (!isNotFoundError(error)) throw error;
      }
      this.changeBus.publish("threads");
      this.changeBus.publish(`thread-name:${thread}`);
      return { ok: true, thread, member: resolved.name, shared: true };
    }
    throw new PeerLinkError("bad_request", "bus.thread.member action must be add or remove", 400);
  }

  private async handleInboundThreadDeliverRpc(
    rawParams: unknown,
    ctx: PeerLinkRequestContext,
  ): Promise<{ ok: true; messageId: string; duplicate?: boolean }> {
    const params = asPlainObject(rawParams);
    if (!params) {
      throw new PeerLinkError("bad_request", "bus.thread.deliver params must be an object", 400);
    }
    const deliveryId = optionalString(params.deliveryId);
    const originNode = optionalString(params.originNode);
    const via = stringArray(params.via);
    if (!deliveryId || !originNode || !isValidNodeName(originNode) || via.length === 0) {
      throw new PeerLinkError(
        "bad_request",
        "bus.thread.deliver requires deliveryId, originNode, and via",
        400,
      );
    }
    return this.deliverInboundThreadMessage(
      {
        deliveryId,
        originNode,
        via,
        thread: optionalString(params.thread) ?? "",
        originThreadId: optionalString(params.originThreadId),
        expectedRemoteThreadId: optionalString(params.expectedRemoteThreadId),
        from: optionalString(params.from) ?? "unknown",
        fromAgentId: optionalString(params.fromAgentId),
        fromKind: parseRemoteSenderKind(params.fromKind),
        summary: optionalString(params.summary),
        body: typeof params.body === "string" ? params.body : "",
        mention: stringArray(params.mention),
        remoteMessageId: optionalString(params.messageId),
        autoReply: params.autoReply === true,
      },
      ctx,
    );
  }

  private async handleInboundDmRpc(
    rawParams: unknown,
    ctx: PeerLinkRequestContext,
  ): Promise<{ ok: true; messageId: string; duplicate?: boolean }> {
    const params = asPlainObject(rawParams);
    if (!params) {
      throw new PeerLinkError("bad_request", "bus.dm.send params must be an object", 400);
    }
    const deliveryId = optionalString(params.deliveryId);
    const originNode = optionalString(params.originNode);
    const via = stringArray(params.via);
    if (!deliveryId || !originNode || !isValidNodeName(originNode) || via.length === 0) {
      throw new PeerLinkError("bad_request", "bus.dm.send requires deliveryId, originNode, and via", 400);
    }
    return this.deliverInboundDm(
      {
        deliveryId,
        originGeneration: optionalNumber(params.originGeneration),
        originNode,
        via,
        to: optionalString(params.to),
        toAgentId: optionalString(params.toAgentId),
        targetKind: parseRemoteDmTargetKind(params.targetKind),
        from: optionalString(params.from) ?? "unknown",
        fromAgentId: optionalString(params.fromAgentId),
        fromKind: parseRemoteSenderKind(params.fromKind),
        summary: optionalString(params.summary),
        body: typeof params.body === "string" ? params.body : "",
        mention: stringArray(params.mention),
        createdAt: optionalNumber(params.createdAt) ?? this.now(),
        remoteMessageId: optionalString(params.messageId),
        autoReply: params.autoReply === true,
      },
      ctx,
    );
  }

  private async handleInboundBusDeliver(
    frame: Extract<PeerFrame, { t: "bus.deliver" }>,
    ctx: PeerLinkRequestContext,
  ): Promise<void> {
    const expectedWireNode = ctx.wireNodeName ?? ctx.peerNode;
    const normalizedOrigin = frame.originNode === expectedWireNode ? ctx.peerNode : frame.originNode;
    const normalizedVia = frame.via.map((entry) =>
      entry === expectedWireNode ? ctx.peerNode : entry,
    );
    if (normalizedOrigin === this.manager.localNodeName || normalizedVia.includes(this.manager.localNodeName)) {
      return;
    }
    if (frame.kind === "thread") {
      // Scoped shared-thread delivery MUST use ACK-returning `bus.thread.deliver` RPC with
      // verified `(originThreadId, expectedRemoteThreadId)` proof; refuse legacy `bus.deliver`.
      return;
    }
    if (frame.kind === "dm") {
      const p = frame.payload;
      try {
        await this.deliverInboundDm(
          {
            deliveryId: frame.deliveryId,
            originNode: normalizedOrigin,
            via: normalizedVia,
            to: optionalString(p.to),
            toAgentId: optionalString(p.toAgentId),
            targetKind: parseRemoteDmTargetKind(p.targetKind),
            from: optionalString(p.from) ?? "unknown",
            fromAgentId: optionalString(p.fromAgentId),
            fromKind: parseRemoteSenderKind(p.fromKind),
            summary: optionalString(p.summary),
            body: typeof p.body === "string" ? p.body : "",
            mention: stringArray(p.mention),
            createdAt: optionalNumber(p.createdAt) ?? this.now(),
            remoteMessageId: optionalString(p.messageId),
            autoReply: p.autoReply === true,
          },
          ctx,
        );
      } catch {
        // Async frame path drops rejected/unauthorized frames cleanly.
      }
    }
  }

  /**
   * Enforce immutable `thread_id` consent for owner-link thread sharing:
   * - Never accepts incomplete share rows (`thread_id IS NULL`) as consent.
   * - Never allows re-sharing a previously unshared thread on the same link (`409 thread_unshared`).
   * - Never silently adopts a pre-existing unshared local thread by colliding name (`409`).
   * - Never silently re-binds or re-attaches after either side's thread was deleted or recreated (`409`).
   * - Always returns the exact verified immutable `thread_id` so callers carry it through dispatch.
   */
  private async verifyOrMaterializeInboundThreadConsent(
    db: Client,
    thread: string,
    ctx: PeerLinkRequestContext,
    peerCaller: GatewayCallerIdentity,
    initialMembers?: string[],
    originThreadId?: string,
  ): Promise<string> {
    const link = await getPeerLink(db, ctx.peerNode);
    if (!link || link.generation !== ctx.linkGeneration || link.approvalState !== "approved") {
      throw new PeerLinkError("forbidden", "peer link is not approved or no longer active", 403);
    }
    if (ctx.linkMode === "talk") {
      // An inbound Talk peer (teammate connecting into host) CANNOT initiate, mutate, or rebind
      // thread shares on the host; only the local host owner alters host thread consent.
      // An outbound Talk invitee receiving a newly offered thread from its host may materialize
      // a brand-new non-colliding mirrored thread (NEVER adopting a pre-existing local thread).
      if (link.direction === "inbound") {
        throw new PeerLinkError(
          "forbidden",
          `talk peer ${ctx.peerNode} cannot share or create thread ${thread} on host`,
          403,
        );
      }
    } else if (link.mode !== "owner") {
      throw new PeerLinkError("forbidden", "owner link required for thread sharing", 403);
    }
    if (!originThreadId) {
      throw new PeerLinkError(
        "thread_identity_unverified",
        `peer ${ctx.peerNode} must supply immutable originThreadId for ${thread}`,
        409,
      );
    }

    // Once a thread is unshared on a link, neither side may re-share it under the same name.
    const priorUnshared = await getPriorSharedThread(db, thread, ctx.peerNode);
    if (priorUnshared) {
      throw new PeerLinkError(
        "thread_unshared",
        `thread ${thread} was unshared on link ${ctx.peerNode} and cannot be re-shared; share a new thread instead`,
        409,
      );
    }

    const existingShare = await getPeerSharedThread(db, thread, ctx.peerNode);
    const localThreadId = await lookupLocalThreadId(db, thread);

    if (existingShare) {
      if (!existingShare.threadId || !localThreadId || existingShare.threadId !== localThreadId) {
        throw new PeerLinkError(
          "thread_identity_mismatch",
          `local thread ${thread} identity does not match approved immutable share`,
          409,
        );
      }
      if (!existingShare.remoteThreadId || existingShare.remoteThreadId !== originThreadId) {
        throw new PeerLinkError(
          "thread_identity_mismatch",
          `origin thread ${originThreadId} does not match approved peer share ${existingShare.remoteThreadId ?? "missing"}; share a new thread instead`,
          409,
        );
      }
      return existingShare.threadId;
    }

    // No `peer_shared_threads` row yet: NEVER silently enroll a pre-existing unshared local thread!
    if (localThreadId) {
      throw new PeerLinkError(
        "unapproved_thread_collision",
        `local thread ${thread} already exists and has not been locally approved for sharing with ${ctx.peerNode}`,
        409,
      );
    }

    // Create a brand-new mirrored thread; NEVER swallow duplicate-name refusal to adopt a collision.
    await this.createFreshMirroredThread(thread, peerCaller, initialMembers);
    const pinnedThreadId = await waitForLocalThreadId(db, thread, 3_000);
    if (!pinnedThreadId) {
      throw new PeerLinkError(
        "thread_identity_unavailable",
        `failed to observe immutable thread_id after creating mirrored thread ${thread}`,
        502,
      );
    }
    await shareThreadWithPeer(
      db,
      thread,
      ctx.peerNode,
      this.now(),
      pinnedThreadId,
      originThreadId,
      { updateRemoteThreadId: true },
    );
    return pinnedThreadId;
  }

  private async deliverInboundThreadMessage(
    input: {
      deliveryId: string;
      originNode: string;
      via: string[];
      thread: string;
      originThreadId?: string;
      expectedRemoteThreadId?: string;
      from: string;
      fromAgentId?: string;
      fromKind?: "agent" | "human";
      summary?: string;
      body: string;
      mention: string[];
      remoteMessageId?: string;
      autoReply?: boolean;
    },
    ctx: PeerLinkRequestContext,
  ): Promise<{ ok: true; messageId: string; duplicate?: boolean }> {
    const expectedWireNode = ctx.wireNodeName ?? ctx.peerNode;
    const originNode = input.originNode === expectedWireNode ? ctx.peerNode : input.originNode;
    const via = input.via.map((entry) => (entry === expectedWireNode ? ctx.peerNode : entry));
    if (originNode === this.manager.localNodeName || via.includes(this.manager.localNodeName)) {
      throw new PeerLinkError("loop_detected", "rejected looped peer thread frame", 400);
    }
    if (originNode !== ctx.peerNode) {
      throw new PeerLinkError(
        "forbidden_origin",
        `peer ${ctx.peerNode} cannot originate thread post claiming node ${input.originNode}`,
        403,
      );
    }
    if (!input.thread || !input.body.trim()) {
      throw new PeerLinkError("bad_request", "thread and non-empty body are required", 400);
    }

    const db = await this.getDb();
    const link = await getPeerLink(db, ctx.peerNode);
    if (!link || link.generation !== ctx.linkGeneration || link.approvalState !== "approved") {
      throw new PeerLinkError("forbidden", "peer link is not approved or no longer active", 403);
    }
    // Strict border enforcement: require an immutable-thread-id share row matching the live thread.
    const share = await getPeerSharedThread(db, input.thread, ctx.peerNode);
    if (!share) {
      throw new PeerLinkError("forbidden", `thread ${input.thread} is not shared with ${ctx.peerNode}`, 403);
    }
    const allowed = await isPeerAuthorizedForThread(db, {
      peerNode: ctx.peerNode,
      threadName: input.thread,
      capability: "thread.post",
      expectedGeneration: ctx.linkGeneration,
    });
    if (!allowed) {
      throw new PeerLinkError("forbidden", `peer ${ctx.peerNode} is not authorized on ${input.thread}`, 403);
    }
    const localThreadId = await lookupLocalThreadId(db, input.thread);
    if (!localThreadId) {
      throw new PeerLinkError("not_found", `local thread not found: ${input.thread}`, 404);
    }
    if (!share.threadId || share.threadId !== localThreadId) {
      throw new PeerLinkError(
        "thread_identity_mismatch",
        `local thread ${input.thread} identity does not match approved immutable share`,
        409,
      );
    }
    if (!share.remoteThreadId) {
      throw new PeerLinkError(
        "thread_identity_mismatch",
        `approved share for ${input.thread} with ${ctx.peerNode} lacks persisted origin thread identity`,
        409,
      );
    }
    if (!input.expectedRemoteThreadId || input.expectedRemoteThreadId !== share.threadId) {
      throw new PeerLinkError(
        "thread_identity_mismatch",
        `expected remote thread ${input.expectedRemoteThreadId ?? "missing"} does not match approved share ${share.threadId}`,
        409,
      );
    }
    if (!input.originThreadId || input.originThreadId !== share.remoteThreadId) {
      throw new PeerLinkError(
        "thread_identity_mismatch",
        `origin thread ${input.originThreadId ?? "missing"} does not match approved peer share ${share.remoteThreadId}`,
        409,
      );
    }

    const approvedThreadId = share.threadId;
    const fromBase = stripNodeSuffix(input.from);
    const linkNamespace = link.linkId;
    const dedupeKey = `thread:${linkNamespace}:${fromBase}:${approvedThreadId}:${input.deliveryId}`;
    return this.runDeduplicatedInbound(dedupeKey, async () => {
      const idempotencyKey = `peer:thread:${linkNamespace}:${approvedThreadId}:${input.deliveryId}`;
      const ack = await this.commands.submit<Ack>(
        COMMAND_KINDS.messagePostSend,
        {
          to: { verb: "post", thread: input.thread },
          expectedThreadId: approvedThreadId,
          ...(input.summary !== undefined ? { summary: input.summary } : {}),
          body: input.body,
          ...(input.mention.length > 0 ? { mention: input.mention } : {}),
          ...(input.autoReply ? { autoReply: true } : {}),
          metadata: {
            peer: {
              originNode,
              originLinkId: link.linkId,
              ...(link.remoteNodeId ? { originNodeId: link.remoteNodeId } : {}),
              via,
              deliveryId: input.deliveryId,
              ...(input.remoteMessageId ? { remoteMessageId: input.remoteMessageId } : {}),
              fromName: fromBase,
              fromQualified: formatQualifiedRemoteName(fromBase, originNode),
              ...(input.fromAgentId ? { fromAgentId: input.fromAgentId } : {}),
            },
          },
          idempotencyKey,
        } as SendRequest & { expectedThreadId: string },
        this.delegatedPeerSenderCaller(
          ctx.peerNode,
          fromBase,
          input.fromKind === "agent" || Boolean(input.fromAgentId) ? "agent" : "human",
          linkNamespace,
        ),
        { idempotencyKey },
      );
      if (!ack?.messageId) {
        throw new PeerLinkError("delivery_failed", "local thread delivery did not return durable messageId", 502);
      }
      return { ok: true, messageId: ack.messageId };
    });
  }

  private async deliverInboundDm(
    input: {
      deliveryId: string;
      originGeneration?: number;
      originNode: string;
      via: string[];
      to?: string;
      toAgentId?: string;
      targetKind?: "operator";
      from: string;
      fromAgentId?: string;
      fromKind?: "agent" | "human";
      summary?: string;
      body: string;
      mention: string[];
      createdAt: number;
      remoteMessageId?: string;
      autoReply?: boolean;
    },
    ctx: PeerLinkRequestContext,
  ): Promise<{ ok: true; messageId: string; duplicate?: boolean }> {
    const expectedWireNode = ctx.wireNodeName ?? ctx.peerNode;
    const originNode = input.originNode === expectedWireNode ? ctx.peerNode : input.originNode;
    const via = input.via.map((entry) => (entry === expectedWireNode ? ctx.peerNode : entry));
    if (originNode === this.manager.localNodeName || via.includes(this.manager.localNodeName)) {
      throw new PeerLinkError("loop_detected", "rejected looped peer DM frame", 400);
    }
    if (originNode !== ctx.peerNode) {
      throw new PeerLinkError(
        "forbidden_origin",
        `peer ${ctx.peerNode} cannot originate DM claiming node ${input.originNode}`,
        403,
      );
    }
    if (!input.body.trim()) {
      throw new PeerLinkError("bad_request", "DM body must not be empty", 400);
    }
    if (!input.to && !input.toAgentId) {
      throw new PeerLinkError("bad_request", "DM target requires to or toAgentId", 400);
    }
    if (input.to && input.to.includes("@")) {
      throw new PeerLinkError("bad_request", "inbound DM target must be unqualified on home node", 400);
    }

    const db = await this.getDb();
    const link = await getPeerLink(db, ctx.peerNode);
    if (!link || link.generation !== ctx.linkGeneration || link.approvalState !== "approved") {
      throw new PeerLinkError("forbidden", "peer link is not approved or no longer active", 403);
    }

    const fromBase = stripNodeSuffix(input.from);
    const fromQualified = formatQualifiedRemoteName(fromBase, originNode);
    const senderKind: "agent" | "human" =
      input.fromKind === "agent" || Boolean(input.fromAgentId) ? "agent" : "human";

    // Keep exact agent and local-operator targets strictly disjoint all the way through dispatch:
    // an exact agent DM can NEVER fall back into a human/operator DM on not-found, and an
    // operator-targeted DM NEVER resolves a same-named local agent!
    type DisjointDmTarget =
      | { kind: "agent"; agentId: string; name: string }
      | { kind: "operator"; name: string };
    let dmTarget: DisjointDmTarget;

    if (input.targetKind === "operator") {
      if (input.toAgentId) {
        throw new PeerLinkError(
          "bad_request",
          "operator-targeted DM must not include toAgentId",
          400,
        );
      }
      if (!input.to || !this.matchesLocalOperatorName(input.to)) {
        throw new PeerLinkError("dm_target_not_found", "recipient not found", 404);
      }
      dmTarget = {
        kind: "operator",
        name: this.localOperatorName(),
      };
    } else {
      const resolvedTarget = await this.resolveLocalMember(db, input.to, input.toAgentId);

      if (resolvedTarget.found) {
        if (input.toAgentId && resolvedTarget.agentId !== input.toAgentId) {
          throw new PeerLinkError("dm_target_not_found", "recipient not found", 404);
        }
        dmTarget = {
          kind: "agent",
          agentId: resolvedTarget.agentId,
          name: resolvedTarget.name,
        };
      } else if (input.toAgentId) {
        throw new PeerLinkError("dm_target_not_found", "recipient not found", 404);
      } else if (input.to && this.matchesLocalOperatorName(input.to)) {
        dmTarget = {
          kind: "operator",
          name: this.localOperatorName(),
        };
      } else {
        throw new PeerLinkError("dm_target_not_found", "recipient not found", 404);
      }
    }

    if (dmTarget.kind === "agent" && !await this.manager.isAgentVisibleToPeer(ctx.peerNode, dmTarget.agentId)) {
      throw new PeerLinkError("dm_target_not_found", "recipient not found", 404);
    }

    const linkNamespace = link.linkId;
    const exactTargetKey =
      dmTarget.kind === "agent" ? `agent:${dmTarget.agentId}` : `operator:${dmTarget.name}`;
    const dedupeKey = `dm:${linkNamespace}:${fromBase}:${exactTargetKey}:${input.deliveryId}`;

    return this.runDeduplicatedInbound(dedupeKey, async () => {
      const idempotencyKey = `peer:dm:${linkNamespace}:${exactTargetKey}:${input.deliveryId}`;
      if (dmTarget.kind === "agent") {
        try {
          const ack = await this.commands.submit<Ack>(
            COMMAND_KINDS.messagePostSend,
            {
              to: { verb: "dm", agentId: dmTarget.agentId, name: dmTarget.name },
              ...(input.summary !== undefined ? { summary: input.summary } : {}),
              body: input.body,
              ...(input.mention.length > 0 ? { mention: input.mention } : {}),
              ...(input.autoReply ? { autoReply: true } : {}),
              metadata: {
                peer: {
                  originNode,
                  originLinkId: link.linkId,
                  originLinkGeneration: link.generation,
                  ...(input.originGeneration ? { originGeneration: input.originGeneration } : {}),
                  ...(link.remoteNodeId ? { originNodeId: link.remoteNodeId } : {}),
                  via,
                  deliveryId: input.deliveryId,
                  ...(input.remoteMessageId ? { remoteMessageId: input.remoteMessageId } : {}),
                  fromName: fromBase,
                  fromQualified,
                  ...(input.fromAgentId ? { fromAgentId: input.fromAgentId } : {}),
                },
              },
              idempotencyKey,
            } satisfies SendRequest,
            this.delegatedPeerSenderCaller(ctx.peerNode, fromBase, senderKind, linkNamespace),
            { idempotencyKey },
          );
          if (!ack?.messageId) {
            throw new PeerLinkError("delivery_failed", "local DM delivery did not return durable messageId", 502);
          }
          return { ok: true, messageId: ack.messageId };
        } catch (error) {
          // Exact agent target NEVER falls back to operator/human DM on not-found!
          if ((error instanceof GatewayError && [404, -32003].includes(error.code)) ||
              (error instanceof PeerLinkError && error.status === 404)) {
            throw new PeerLinkError("dm_target_not_found", "recipient not found", 404);
          }
          // These durable command refusals precede message acceptance. Do not expose raw
          // provider details; internal/timeout errors remain ambiguous, never "not delivered".
          if (error instanceof GatewayError) {
            if (error.code === 400 || error.code === -32602) throw new PeerLinkError("dm_invalid_request", "DM request refused", 400);
            if ([401, 403, -32001, -32015].includes(error.code)) throw new PeerLinkError("dm_forbidden", "DM request forbidden", 403);
            if (error.code === -32007) throw new PeerLinkError("dm_hook_rejected", "DM rejected before acceptance", 409);
          }
          if (error instanceof PeerLinkError) throw error;
          throw new PeerLinkError("peer_delivery_uncertain", "DM acceptance receipt unavailable; retry only with the original idempotency key", 504, { deliveryId: input.deliveryId });
        }
      }

      // Disjoint operator mail sink (approved link + exact local human target; never admin authority).
      const messageId = deterministicPeerMessageId("dm_in", linkNamespace, input.deliveryId);
      await insertCanonicalMessage(
        db,
        {
          messageId,
          kind: "dm",
          fromName: fromQualified,
          fromAgentId: input.fromAgentId,
          toName: dmTarget.name,
          summary: input.summary,
          body: input.body,
          provenance: {
            from: fromQualified,
            kind: senderKind === "agent" ? Kind.Agent : Kind.Human,
            locality: Locality.Trusted,
            peer: {
              originNode,
              originLinkId: link.linkId,
              ...(link.remoteNodeId ? { originNodeId: link.remoteNodeId } : {}),
              via,
              deliveryId: input.deliveryId,
              ...(input.remoteMessageId ? { remoteMessageId: input.remoteMessageId } : {}),
            },
          },
          createdAt: input.createdAt,
          ...(input.autoReply ? { autoReply: true } : {}),
        },
        this.changeBus,
      );
      return { ok: true, messageId };
    });
  }

  /**
   * Deduplicate inbound deliveries scoped to `(kind, originNode, verifiedSender, exactTarget, deliveryId)`.
   * Concurrent duplicates await the exact in-flight promise so no caller ever receives a
   * fabricated success while a write is still pending or failing.
   */
  private async runDeduplicatedInbound(
    dedupeKey: string,
    execute: () => Promise<{ ok: true; messageId: string }>,
  ): Promise<{ ok: true; messageId: string; duplicate?: boolean }> {
    const settledId = this.seenInbound.get(dedupeKey);
    if (settledId) {
      return { ok: true, messageId: settledId, duplicate: true };
    }
    const existingFlight = this.inFlightInbound.get(dedupeKey);
    if (existingFlight) {
      const outcome = await existingFlight;
      return { ...outcome, duplicate: true };
    }
    const promise = execute()
      .then((result) => {
        this.seenInbound.set(dedupeKey, result.messageId);
        return result;
      })
      .finally(() => {
        if (this.inFlightInbound.get(dedupeKey) === promise) {
          this.inFlightInbound.delete(dedupeKey);
        }
      });
    this.inFlightInbound.set(dedupeKey, promise);
    return promise;
  }

  // ── internal helpers ─────────────────────────────────────────────────────────

  private matchesLocalOperatorName(candidate: string): boolean {
    const clean = candidate.trim().toLowerCase();
    if (!clean) return false;
    return clean === "operator" || clean === this.localOperatorName().trim().toLowerCase();
  }

  private delegatedPeerSenderCaller(
    peerNode: string,
    fromBase: string,
    kind: "human" | "agent",
    linkNamespace?: string,
  ): GatewayCallerIdentity {
    return buildDelegatedPeerCaller(
      peerNode,
      {
        name: fromBase,
        node: peerNode,
        kind,
        tier: "agent",
      },
      linkNamespace,
    );
  }

  /**
   * Create a brand-new local mirrored thread. NEVER swallows duplicate-name refusal (`409`),
   * ensuring a colliding unshared local thread cannot be adopted by race.
   */
  private async createFreshMirroredThread(
    thread: string,
    peerCaller: GatewayCallerIdentity,
    members?: string[],
  ): Promise<void> {
    try {
      await this.commands.submit(
        COMMAND_KINDS.threadCreate,
        members && members.length > 0 ? { name: thread, members } : { name: thread },
        peerCaller,
      );
    } catch (error) {
      if (isDuplicateNameError(error)) {
        throw new PeerLinkError(
          "unapproved_thread_collision",
          `local thread ${thread} already exists and cannot be enrolled without local approval`,
          409,
        );
      }
      throw error;
    }
  }

  private async resolveLocalMember(
    db: Client,
    rawMember: string | undefined,
    agentId: string | undefined,
  ): Promise<{ found: true; agentId: string; name: string } | { found: false; name?: string }> {
    if (agentId) {
      const byId = await db.execute({
        sql: "SELECT agent_id, name FROM identities_directory_v1 WHERE agent_id = ? LIMIT 1",
        args: [agentId],
      });
      if (byId.rows[0]) {
        const id = String(byId.rows[0].agent_id);
        return {
          found: true,
          agentId: id,
          name: optionalString(byId.rows[0].name) ?? rawMember ?? id,
        };
      }
      return { found: false, name: rawMember };
    }
    if (rawMember) {
      const byName = await db.execute({
        sql: "SELECT agent_id, name FROM identities_directory_v1 WHERE name = ? LIMIT 1",
        args: [rawMember],
      });
      if (byName.rows[0]) {
        const id = String(byName.rows[0].agent_id);
        return {
          found: true,
          agentId: id,
          name: optionalString(byName.rows[0].name) ?? rawMember,
        };
      }
    }
    return { found: false, name: rawMember };
  }
  private async resolveLocalThread(
    db: Client,
    nameOrId: string,
    maxWaitMs = 3_000,
  ): Promise<{ threadId: string; name: string; daemonVerified?: boolean } | undefined> {
    const first = await lookupLocalThread(db, nameOrId);
    if (first) return first;
    if (this.lookupDaemonThread) {
      try {
        const daemonThread = await this.lookupDaemonThread(nameOrId);
        if (daemonThread && daemonThread.threadId && daemonThread.name) {
          this.changeBus.publish("threads");
          return {
            threadId: daemonThread.threadId,
            name: daemonThread.name,
            daemonVerified: true,
          };
        }
      } catch {
        // Fail closed to local shared-view lookup when daemon IPC is unavailable.
      }
    }
    const deadline = Date.now() + maxWaitMs;
    while (Date.now() < deadline) {
      await new Promise((resolve) => setTimeout(resolve, 15));
      const next = await lookupLocalThread(db, nameOrId);
      if (next) return next;
    }
    return undefined;
  }
}

const DAEMON_THREAD_EXPORT_LIMIT = 500;
const DAEMON_THREAD_EXPORT_MAX_PAGES = 200;
const DAEMON_THREAD_LOOKUP_TIMEOUT_MS = 5_000;

const DAEMON_THREAD_LOOKUP_CALLER: DaemonIpcCaller = {
  name: "Nexus Gateway",
  project: "default",
  sessionId: "local-operator",
  runtimeId: "local-operator",
  kind: "human",
  tier: "admin",
};

/**
 * Authoritative fallback when `gateway.db`'s projected `threads` table is missing a thread that
 * already exists in the daemon (e.g. created while Gateway was down before a clean daemon restart).
 */
export async function fetchDaemonActiveThread(
  nameOrId: string,
  options: DaemonIpcCallOptions = {},
): Promise<DaemonThreadLookupResult | undefined> {
  const target = nameOrId.trim();
  if (!target) return undefined;
  const seenCursors = new Set<string>();
  let cursor: string | undefined;

  for (let page = 0; page < DAEMON_THREAD_EXPORT_MAX_PAGES; page += 1) {
    const raw = await callDaemonQuery<unknown>(
      "local.store.export",
      {
        kind: "threads",
        ...(cursor ? { cursor } : {}),
        limit: DAEMON_THREAD_EXPORT_LIMIT,
      },
      DAEMON_THREAD_LOOKUP_CALLER,
      { timeoutMs: DAEMON_THREAD_LOOKUP_TIMEOUT_MS, ...options },
    );
    if (!raw || typeof raw !== "object" || Array.isArray(raw)) return undefined;
    const record = raw as Record<string, unknown>;
    if (!Array.isArray(record.rows)) return undefined;
    for (const entry of record.rows) {
      if (!entry || typeof entry !== "object" || Array.isArray(entry)) continue;
      const row = entry as Record<string, unknown>;
      if (row.archived_at !== null && row.archived_at !== undefined) continue;
      const threadId = optionalString(row.thread_id);
      const name = optionalString(row.name);
      if (!threadId || !name) continue;
      if (name === target || threadId === target) {
        const createdAt = typeof row.created_at === "number" && Number.isFinite(row.created_at)
          ? row.created_at
          : undefined;
        return { threadId, name, ...(createdAt !== undefined ? { createdAt } : {}) };
      }
    }
    const nextCursor = optionalString(record.nextCursor);
    if (!nextCursor || seenCursors.has(nextCursor)) return undefined;
    seenCursors.add(nextCursor);
    cursor = nextCursor;
  }
  return undefined;
}

async function lookupLocalThread(
  db: Client,
  nameOrId: string,
): Promise<{ threadId: string; name: string } | undefined> {
  const res = await db.execute({
    sql: "SELECT thread_id, name FROM core_shared_threads_v1 WHERE (name = ? OR thread_id = ?) AND archived_at IS NULL LIMIT 1",
    args: [nameOrId, nameOrId],
  });
  const row = res.rows[0];
  const threadId = optionalString(row?.thread_id);
  const name = optionalString(row?.name);
  return threadId && name ? { threadId, name } : undefined;
}

async function lookupLocalThreadId(db: Client, nameOrId: string): Promise<string | undefined> {
  return (await lookupLocalThread(db, nameOrId))?.threadId;
}

async function waitForLocalThreadId(
  db: Client,
  nameOrId: string,
  maxWaitMs = 3_000,
): Promise<string | undefined> {
  const first = await lookupLocalThreadId(db, nameOrId);
  if (first) return first;
  const deadline = Date.now() + maxWaitMs;
  while (Date.now() < deadline) {
    await new Promise((resolve) => setTimeout(resolve, 15));
    const next = await lookupLocalThreadId(db, nameOrId);
    if (next) return next;
  }
  return undefined;
}

export function extractPeerStamp(metadata: unknown): PeerMessageStamp | null {
  const root = asPlainObject(metadata);
  const peer = asPlainObject(root?.peer);
  if (!peer) return null;
  const originNode = optionalString(peer.originNode);
  const deliveryId = optionalString(peer.deliveryId);
  const via = stringArray(peer.via);
  if (!originNode || !deliveryId || via.length === 0) return null;
  return {
    originNode,
    originLinkId: optionalString(peer.originLinkId),
    originNodeId: optionalString(peer.originNodeId),
    peerLinkId: optionalString(peer.peerLinkId),
    peerNodeId: optionalString(peer.peerNodeId),
    via,
    deliveryId,
    remoteMessageId: optionalString(peer.remoteMessageId),
    fromName: optionalString(peer.fromName),
    fromAgentId: optionalString(peer.fromAgentId),
  };
}

export function extractPeerTargets(metadata: unknown): PeerThreadTargetsStamp | null {
  const root = asPlainObject(metadata);
  const targets = asPlainObject(root?.peerTargets);
  if (!targets) return null;
  const originThreadId = optionalString(targets.originThreadId);
  const rawPeers = asPlainObject(targets.peers);
  if (!originThreadId || !rawPeers) return null;
  const peers: Record<string, string> = {};
  for (const [node, remoteId] of Object.entries(rawPeers)) {
    const cleanId = optionalString(remoteId);
    if (node.trim() && cleanId) {
      peers[node.trim()] = cleanId;
    }
  }
  return { originThreadId, peers };
}

function parseJsonValue(raw: unknown): unknown {
  if (typeof raw !== "string" || !raw.trim()) return undefined;
  try {
    return JSON.parse(raw) as unknown;
  } catch {
    return undefined;
  }
}

function normalizePeerNode(node: string): string {
  const normalized = node.trim().toLowerCase();
  if (!isValidNodeName(normalized)) {
    throw new PeerLinkError("invalid_node", `invalid peer node name: ${node}`, 400);
  }
  return normalized;
}

function requireThreadName(thread: string): string {
  const clean = thread.trim();
  if (!clean || clean.length > 128) {
    throw new PeerLinkError("bad_request", "thread name must be 1..128 characters", 400);
  }
  return clean;
}

function stripNodeSuffix(name: string): string {
  const parsed = parseQualifiedRemoteAddress(name);
  return parsed ? parsed.name : name.trim() || "unknown";
}

function qualifySenderForOrigin(sender: string, originNode: string): string {
  const parsed = parseQualifiedRemoteAddress(sender);
  if (parsed && parsed.node === originNode) {
    return formatQualifiedRemoteName(parsed.name, originNode);
  }
  return formatQualifiedRemoteName(stripNodeSuffix(sender), originNode);
}

function deterministicPeerMessageId(prefix: string, originNode: string, deliveryId: string): string {
  const hash = createHash("sha256")
    .update(`${prefix}:${originNode}:${deliveryId}`, "utf8")
    .digest("hex")
    .slice(0, 24);
  return `m_peer_${hash}`;
}

function isDuplicateNameError(error: unknown): boolean {
  if (error instanceof GatewayError && (error.code === 409 || error.code === -32004)) {
    return true;
  }
  const msg = error instanceof Error ? error.message.toLowerCase() : String(error).toLowerCase();
  return msg.includes("already exists") || msg.includes("duplicate");
}

function isNotFoundError(error: unknown): boolean {
  if (error instanceof GatewayError && (error.code === 404 || error.code === -32003)) {
    return true;
  }
  if (error instanceof PeerLinkError && error.status === 404) {
    return true;
  }
  const msg = error instanceof Error ? error.message.toLowerCase() : String(error).toLowerCase();
  return msg.includes("not found") || msg.includes("-32003");
}

function asPlainObject(value: unknown): Record<string, unknown> | null {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : null;
}

function parseRemoteSenderKind(value: unknown): "agent" | "human" | undefined {
  return value === "agent" || value === "human" ? value : undefined;
}

function parseRemoteDmTargetKind(value: unknown): "operator" | undefined {
  return value === "operator" ? "operator" : undefined;
}

function optionalString(value: unknown): string | undefined {
  return typeof value === "string" && value.trim().length > 0 ? value.trim() : undefined;
}

function optionalNumber(value: unknown): number | undefined {
  return typeof value === "number" && Number.isFinite(value) ? value : undefined;
}

function stringArray(value: unknown): string[] {
  return Array.isArray(value)
    ? value.filter((item): item is string => typeof item === "string" && item.trim().length > 0)
    : [];
}

function parseQueuedPeerDmPayload(row: PeerDmOutboxRecord): QueuedPeerDmPayload | null {
  try {
    const parsed = JSON.parse(row.payloadJson) as Partial<QueuedPeerDmPayload>;
    if (
      !parsed ||
      typeof parsed !== "object" ||
      !parsed.params ||
      typeof parsed.params !== "object" ||
      !parsed.originMessage ||
      typeof parsed.originMessage !== "object" ||
      typeof parsed.originMessage.localMessageId !== "string" ||
      typeof parsed.originMessage.deliveryId !== "string" ||
      typeof parsed.originMessage.fromName !== "string" ||
      typeof parsed.originMessage.body !== "string"
    ) {
      return null;
    }
    return parsed as QueuedPeerDmPayload;
  } catch {
    return null;
  }
}
