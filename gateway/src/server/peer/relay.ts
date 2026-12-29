import { randomBytes } from "node:crypto";
import type { IncomingMessage } from "node:http";
import type { Duplex } from "node:stream";
import type { Client } from "@libsql/client";
import WebSocket, { WebSocketServer, type RawData } from "ws";

import {
  MAX_PEER_FRAME_BYTES,
  PEER_RELAY_AUTH_ERROR_HEADER,
  PEER_RELAY_AUTH_HEADER,
  PEER_RELAY_AUTH_SCHEME_NODE,
  PEER_RELAY_NODE_AUTH_MAX_SKEW_MS,
  PEER_RELAY_NODE_ID_HEADER,
  PEER_RELAY_NODE_KEY_EPOCH_HEADER,
  PEER_RELAY_NODE_NONCE_HEADER,
  PEER_RELAY_NODE_NONCE_REGEX,
  PEER_RELAY_NODE_PREV_SIG_HEADER,
  PEER_RELAY_NODE_PUBKEY_HEADER,
  PEER_RELAY_NODE_SIG_HEADER,
  PEER_RELAY_NODE_TS_HEADER,
  PEER_RELAY_TIME_HEADER,
  PEER_RELAY_WS_PATH,
  RELAY_SESSION_ID_REGEX,
  RELAY_SLOT_REGEX,
  canonicalPeerRelayAuthStatement,
  isValidNodeUuid,
} from "./protocol";
import { computeSpkiFingerprint, verifyNodeStatement } from "./nodeIdentity";
import {
  PEER_RELAY_NODE_MEMBER_PREFIX,
  PEER_RELAY_TOKEN_PREFIX,
  authenticatePeerRelayMember,
  createPeerRelayMember,
  listPeerRelayMembers,
  revokePeerRelayMember,
  revokePeerRelayNode,
  verifyAndEnrollPeerRelayNode,
  type PeerRelayMemberRow,
} from "./store";

export { PEER_RELAY_WS_PATH };

/**
 * Pure byte-splice WebSocket relay for NATed Nexus peer links (`/api/v1/peer/relay`).
 *
 * Security model:
 * - Grants nothing: never parses peer frames, never touches `peer_links`, `peer_grants`,
 *   `peer_invites`, or ACL state. All application/E2EE frames are treated as opaque bytes.
 * - Slot IDs (`x-nexus-relay-slot`) are secret capabilities (base64url, >= 22 chars / 128-bit)
 *   carried inside peer invites; possession of a slot ID allows a dialer (`connect`) to
 *   request a spliced stream with the listener holding that slot.
 * - Listeners (`listen` and `accept`) authenticate either with their own Ed25519 node identity
 *   (`x-nexus-relay-auth: node-v1`, TOFU-enrolled automatically on first use in `peer_relay_nodes`
 *   with zero per-node timestamps) or with an unrevoked relay member token
 *   (`Authorization: Bearer nxrelay_<secret>`), stored as SHA-256 hashes and verified via
 *   `timingSafeEqual`. `accept` must belong to the same member/node that owns the slot.
 * - Abuse bounds: disabled by default (`NEXUS_PEER_RELAY=1` opt-in), max frame size
 *   (`MAX_PEER_FRAME_BYTES`), max listeners per member (4) and global listener cap (128,
 *   including pending upgrades), max concurrent sessions per member (16), max pending dialers
 *   per slot (4), bounded pre-accept dialer buffer (64 frames / 1 MiB per dialer, 16 MiB global,
 *   close 4413), outbound socket backpressure ceiling (8 MiB `bufferedAmount`, close 4413),
 *   dialer accept timeout (10 s, close 4408), idle timeout (60 s), per-session token-bucket rate
 *   cap (2 MiB/s sustained, 4 MiB burst, close 4429), max total sessions (256).
 *
 * Pure relay deployment runbook (`relay.example.com`, no agents):
 * - Environment:
 *     `NEXUS_PEER_RELAY=1`
 *     `NEXUS_PUBLIC_URL=https://relay.example.com`
 *     `HOST=0.0.0.0` (bound on the internal network only; never expose 4100 publicly)
 * - Optional private token-only relay mode: set `NEXUS_PEER_RELAY_REQUIRE_TOKEN=1` to require
 *   explicit `POST /api/v1/relay/members` tokens and disable automatic node-identity enrollment.
 */

export const RELAY_ROLE_HEADER = "x-nexus-relay-role";
export const RELAY_SLOT_HEADER = "x-nexus-relay-slot";
export const RELAY_SESSION_HEADER = "x-nexus-relay-session";

export const RELAY_CLOSE_MEMBER_REVOKED = 4401;
export const RELAY_CLOSE_NOT_FOUND = 4404;
export const RELAY_CLOSE_TIMEOUT = 4408;
export const RELAY_CLOSE_SLOT_REPLACED = 4409;
export const RELAY_CLOSE_BUFFER_OVERFLOW = 4413;
export const RELAY_CLOSE_RATE_LIMITED = 4429;

export interface PeerRelayLimits {
  maxFrameBytes?: number;
  maxListenersPerMember?: number;
  maxTotalListeners?: number;
  maxSessionsPerMember?: number;
  maxPendingDialersPerSlot?: number;
  maxPendingFramesPerDialer?: number;
  maxPendingBytesPerDialer?: number;
  maxGlobalPendingBytes?: number;
  maxOutboundBufferedBytes?: number;
  dialerAcceptTimeoutMs?: number;
  idleTimeoutMs?: number;
  pingIntervalMs?: number;
  rateLimitBytesPerSec?: number;
  rateLimitBurstBytes?: number;
  maxTotalSessions?: number;
}

export interface ResolvedPeerRelayLimits {
  maxFrameBytes: number;
  maxListenersPerMember: number;
  maxTotalListeners: number;
  maxSessionsPerMember: number;
  maxPendingDialersPerSlot: number;
  maxPendingFramesPerDialer: number;
  maxPendingBytesPerDialer: number;
  maxGlobalPendingBytes: number;
  maxOutboundBufferedBytes: number;
  dialerAcceptTimeoutMs: number;
  idleTimeoutMs: number;
  pingIntervalMs: number;
  rateLimitBytesPerSec: number;
  rateLimitBurstBytes: number;
  maxTotalSessions: number;
}

export interface PeerRelayOptions {
  db: () => Promise<Client> | Client;
  enabled?: boolean;
  requireToken?: boolean;
  wss?: WebSocketServer;
  now?: () => number;
  limits?: PeerRelayLimits;
  /** @internal Test seam to observe/delay member authentication before admission/publish. */
  authenticateMember?: (
    db: Client,
    token: string,
    role: "listen" | "accept",
  ) => Promise<PeerRelayMemberRow | null>;
  /** @internal Test seam to observe newly upgraded relay WebSockets. */
  onUpgradeSocket?: (ws: WebSocket, role: "listen" | "connect" | "accept") => void;
  /** @internal Test seam to override outbound bufferedAmount probing for backpressure tests. */
  getOutboundBufferedAmount?: (ws: WebSocket) => number;
}

export interface PeerRelayStats {
  enabled: boolean;
  activeListeners: number;
  pendingListeners: number;
  pendingDialers: number;
  pendingBufferedBytes: number;
  activeSessions: number;
  totalSessionsStarted: number;
  totalSessionsCompleted: number;
  totalBytesForwarded: number;
  totalMessagesForwarded: number;
  totalDialerTimeouts: number;
  totalRateLimited: number;
  totalBufferOverflows: number;
  totalIdleTimeouts: number;
  totalAuthFailures: number;
  totalSocketErrors: number;
  abnormalCloses: number;
}

interface TokenBucket {
  tokens: number;
  lastRefillAt: number;
}

interface ListenerEntry {
  slot: string;
  memberId: string;
  ws: WebSocket;
  lastActivityAt: number;
  lastPingSentAt: number;
}

interface PendingListenerReservation {
  slot: string;
  memberId: string;
  replacesExisting: boolean;
}

interface BufferedFrame {
  data: Buffer;
  isBinary: boolean;
}

interface PendingDialer {
  sessionId: string;
  slot: string;
  memberId: string;
  dialerWs: WebSocket;
  createdAt: number;
  bucket: TokenBucket;
  bufferedFrames: BufferedFrame[];
  bufferedBytes: number;
  timer: ReturnType<typeof setTimeout>;
  onMessage: (data: RawData, isBinary: boolean) => void;
  onClose: () => void;
  onError: () => void;
}

interface SplicedSession {
  sessionId: string;
  slot: string;
  memberId: string;
  dialerWs: WebSocket;
  acceptWs: WebSocket;
  lastActivityAt: number;
  bucket: TokenBucket;
  closed: boolean;
}

export function resolvePeerRelayLimits(limits: PeerRelayLimits = {}): ResolvedPeerRelayLimits {
  const rateLimitBytesPerSec = Math.max(1, limits.rateLimitBytesPerSec ?? 2 * 1024 * 1024);
  const rateLimitBurstBytes = Math.max(
    rateLimitBytesPerSec,
    limits.rateLimitBurstBytes ?? 4 * 1024 * 1024,
  );
  return {
    maxFrameBytes: Math.max(1024, limits.maxFrameBytes ?? MAX_PEER_FRAME_BYTES),
    maxListenersPerMember: Math.max(1, limits.maxListenersPerMember ?? 4),
    maxTotalListeners: Math.max(1, limits.maxTotalListeners ?? 128),
    maxSessionsPerMember: Math.max(1, limits.maxSessionsPerMember ?? 16),
    maxPendingDialersPerSlot: Math.max(1, limits.maxPendingDialersPerSlot ?? 4),
    maxPendingFramesPerDialer: Math.max(1, limits.maxPendingFramesPerDialer ?? 64),
    maxPendingBytesPerDialer: Math.max(1, limits.maxPendingBytesPerDialer ?? 1024 * 1024),
    maxGlobalPendingBytes: Math.max(1, limits.maxGlobalPendingBytes ?? 16 * 1024 * 1024),
    maxOutboundBufferedBytes: Math.max(1, limits.maxOutboundBufferedBytes ?? 8 * 1024 * 1024),
    dialerAcceptTimeoutMs: Math.max(10, limits.dialerAcceptTimeoutMs ?? 10_000),
    idleTimeoutMs: Math.max(50, limits.idleTimeoutMs ?? 90_000),
    pingIntervalMs: Math.max(50, limits.pingIntervalMs ?? 10_000),
    rateLimitBytesPerSec,
    rateLimitBurstBytes,
    maxTotalSessions: Math.max(1, limits.maxTotalSessions ?? 256),
  };
}

export function emptyPeerRelayStats(enabled = false): PeerRelayStats {
  return {
    enabled,
    activeListeners: 0,
    pendingListeners: 0,
    pendingDialers: 0,
    pendingBufferedBytes: 0,
    activeSessions: 0,
    totalSessionsStarted: 0,
    totalSessionsCompleted: 0,
    totalBytesForwarded: 0,
    totalMessagesForwarded: 0,
    totalDialerTimeouts: 0,
    totalRateLimited: 0,
    totalBufferOverflows: 0,
    totalIdleTimeouts: 0,
    totalAuthFailures: 0,
    totalSocketErrors: 0,
    abnormalCloses: 0,
  };
}

const MAX_SEEN_NONCES_PER_NODE = 256;
const MAX_NONCE_TRACKED_NODES = 4_096;

export class PeerRelay {
  readonly enabled: boolean;
  readonly requireToken: boolean;
  readonly limits: ResolvedPeerRelayLimits;
  private readonly getDb: () => Promise<Client> | Client;
  private readonly now: () => number;
  private readonly authenticateMemberFn: (
    db: Client,
    token: string,
    role: "listen" | "accept",
  ) => Promise<PeerRelayMemberRow | null>;
  private readonly onUpgradeSocket?: (ws: WebSocket, role: "listen" | "connect" | "accept") => void;
  private readonly getOutboundBufferedAmount?: (ws: WebSocket) => number;
  private readonly wss?: WebSocketServer;
  private readonly ownsWss: boolean;

  private readonly listeners?: Map<string, ListenerEntry>;
  private readonly pendingListeners?: Set<PendingListenerReservation>;
  private readonly pendingSessions?: Map<string, PendingDialer>;
  private readonly activeSessions?: Map<string, SplicedSession>;
  private readonly socketErrorGuards = new WeakMap<WebSocket, () => void>();
  private readonly revokedMemberIds = new Set<string>();
  private readonly revokingMembers = new Map<string, number>();
  private readonly memberRevocationGen = new Map<string, number>();
  private readonly seenNodeNonces = new Map<string, Map<string, number>>();
  private totalPendingBufferedBytes = 0;
  private readonly stats: PeerRelayStats;
  private sweepTimer?: ReturnType<typeof setInterval>;
  private stopped = false;

  constructor(options: PeerRelayOptions) {
    this.enabled = options.enabled ?? (process.env.NEXUS_PEER_RELAY === "1");
    this.requireToken =
      options.requireToken ?? (process.env.NEXUS_PEER_RELAY_REQUIRE_TOKEN === "1");
    this.limits = resolvePeerRelayLimits(options.limits);
    this.getDb = options.db;
    this.now = options.now ?? Date.now;
    this.authenticateMemberFn =
      options.authenticateMember ??
      ((db, token) => authenticatePeerRelayMember(db, token));
    this.onUpgradeSocket = options.onUpgradeSocket;
    this.getOutboundBufferedAmount = options.getOutboundBufferedAmount;
    this.stats = emptyPeerRelayStats(this.enabled);

    if (this.enabled) {
      this.ownsWss = !options.wss;
      this.wss =
        options.wss ??
        new WebSocketServer({
          noServer: true,
          maxPayload: this.limits.maxFrameBytes,
        });
      this.listeners = new Map();
      this.pendingListeners = new Set();
      this.pendingSessions = new Map();
      this.activeSessions = new Map();
    } else {
      // Disabled by default: allocate no WebSocketServer, slot maps, or timers.
      this.ownsWss = false;
    }
  }

  async start(): Promise<void> {
    if (!this.enabled) return;
    this.stopped = false;
    this.ensureSweepTimer();
  }

  async stop(): Promise<void> {
    this.stopped = true;
    if (!this.enabled) return;

    if (this.sweepTimer) {
      clearInterval(this.sweepTimer);
      this.sweepTimer = undefined;
    }

    this.pendingListeners?.clear();
    const closers: Promise<void>[] = [];
    if (this.pendingSessions) {
      for (const pending of [...this.pendingSessions.values()]) {
        this.detachPendingDialer(pending.sessionId, pending);
        closers.push(this.closeWebSocketQuietly(pending.dialerWs, 1001, "relay shutdown"));
      }
    }
    if (this.activeSessions) {
      for (const session of [...this.activeSessions.values()]) {
        session.closed = true;
        this.activeSessions.delete(session.sessionId);
        this.stats.totalSessionsCompleted += 1;
        closers.push(this.closeWebSocketQuietly(session.dialerWs, 1001, "relay shutdown"));
        closers.push(this.closeWebSocketQuietly(session.acceptWs, 1001, "relay shutdown"));
      }
    }
    if (this.listeners) {
      for (const entry of [...this.listeners.values()]) {
        this.listeners.delete(entry.slot);
        closers.push(this.closeWebSocketQuietly(entry.ws, 1001, "relay shutdown"));
      }
    }

    await Promise.allSettled(closers);
    if (this.ownsWss && this.wss) {
      await new Promise<void>((resolve) => {
        this.wss!.close(() => resolve());
      });
    }
  }

  getStats(): PeerRelayStats {
    return {
      ...this.stats,
      activeListeners: this.listeners?.size ?? 0,
      pendingListeners: this.pendingListeners?.size ?? 0,
      pendingDialers: this.pendingSessions?.size ?? 0,
      pendingBufferedBytes: this.totalPendingBufferedBytes,
      activeSessions: this.activeSessions?.size ?? 0,
    };
  }

  async createMember(label: string): Promise<{ member: PeerRelayMemberRow; token: string }> {
    const db = await this.getDb();
    return createPeerRelayMember(db, { label, now: this.now() });
  }

  async listMembers(): Promise<PeerRelayMemberRow[]> {
    const db = await this.getDb();
    return listPeerRelayMembers(db);
  }

  async revokeMember(memberId: string): Promise<PeerRelayMemberRow | undefined> {
    const trimmed = memberId.trim();
    if (trimmed) {
      this.revokingMembers.set(trimmed, (this.revokingMembers.get(trimmed) ?? 0) + 1);
      this.bumpMemberRevocationGen(trimmed);
    }
    let member: PeerRelayMemberRow | undefined;
    try {
      const db = await this.getDb();
      if (trimmed.startsWith(PEER_RELAY_NODE_MEMBER_PREFIX)) {
        const nodeId = trimmed.slice(PEER_RELAY_NODE_MEMBER_PREFIX.length);
        member = await revokePeerRelayNode(db, nodeId, this.now());
      } else {
        member = await revokePeerRelayMember(db, memberId, this.now());
      }
      if (member) {
        this.revokedMemberIds.add(member.memberId);
        this.bumpMemberRevocationGen(member.memberId);
      }
    } finally {
      if (trimmed) {
        const remaining = (this.revokingMembers.get(trimmed) ?? 1) - 1;
        if (remaining <= 0) this.revokingMembers.delete(trimmed);
        else this.revokingMembers.set(trimmed, remaining);
      }
    }
    if (!member || !this.enabled) return member;

    const closers: Promise<void>[] = [];
    if (this.listeners) {
      for (const entry of [...this.listeners.values()]) {
        if (entry.memberId !== member.memberId) continue;
        this.listeners.delete(entry.slot);
        closers.push(
          this.closeWebSocketQuietly(entry.ws, RELAY_CLOSE_MEMBER_REVOKED, "relay member revoked"),
        );
      }
    }
    if (this.pendingSessions) {
      for (const pending of [...this.pendingSessions.values()]) {
        if (pending.memberId !== member.memberId) continue;
        this.detachPendingDialer(pending.sessionId, pending);
        closers.push(
          this.closeWebSocketQuietly(
            pending.dialerWs,
            RELAY_CLOSE_MEMBER_REVOKED,
            "relay member revoked",
          ),
        );
      }
    }
    if (this.activeSessions) {
      for (const session of [...this.activeSessions.values()]) {
        if (session.memberId !== member.memberId) continue;
        session.closed = true;
        this.activeSessions.delete(session.sessionId);
        this.stats.totalSessionsCompleted += 1;
        closers.push(
          this.closeWebSocketQuietly(
            session.dialerWs,
            RELAY_CLOSE_MEMBER_REVOKED,
            "relay member revoked",
          ),
        );
        closers.push(
          this.closeWebSocketQuietly(
            session.acceptWs,
            RELAY_CLOSE_MEMBER_REVOKED,
            "relay member revoked",
          ),
        );
      }
    }
    await Promise.allSettled(closers);
    return member;
  }

  async handleUpgrade(
    req: IncomingMessage,
    socket: Duplex,
    head: Buffer,
  ): Promise<void> {
    const onRawError = () => undefined;
    socket.on("error", onRawError);
    socket.once("close", () => {
      socket.removeListener("error", onRawError);
    });

    if (!this.enabled) {
      rejectUpgrade(socket, 404, "Not Found");
      return;
    }
    if (this.stopped || !this.wss) {
      rejectUpgrade(socket, 503, "Service Unavailable");
      return;
    }
    this.ensureSweepTimer();

    const role = readHeader(req, RELAY_ROLE_HEADER)?.toLowerCase();
    if (role === "listen") {
      await this.handleListenUpgrade(req, socket, head);
      return;
    }
    if (role === "connect") {
      await this.handleConnectUpgrade(req, socket, head);
      return;
    }
    if (role === "accept") {
      await this.handleAcceptUpgrade(req, socket, head);
      return;
    }
    rejectUpgrade(socket, 400, "Bad Request");
  }

  private async authenticateUpgradeMember(
    req: IncomingMessage,
    role: "listen" | "accept",
    target: string,
  ): Promise<
    | { ok: true; member: PeerRelayMemberRow }
    | { ok: false; status: number; text: string; headers?: Record<string, string> }
  > {
    const token = extractBearerToken(req.headers.authorization);
    if (token) {
      let member: PeerRelayMemberRow | null;
      try {
        const db = await this.getDb();
        member = await this.authenticateMemberFn(db, token, role);
      } catch {
        return { ok: false, status: 503, text: "Service Unavailable" };
      }
      if (!member || this.isMemberRevoked(member.memberId)) {
        return { ok: false, status: 401, text: "Unauthorized" };
      }
      return { ok: true, member };
    }

    if (this.requireToken) {
      return {
        ok: false,
        status: 401,
        text: "Unauthorized",
        headers: { [PEER_RELAY_AUTH_ERROR_HEADER]: "token_required" },
      };
    }

    const scheme = readHeader(req, PEER_RELAY_AUTH_HEADER)?.toLowerCase();
    if (scheme !== PEER_RELAY_AUTH_SCHEME_NODE) {
      return { ok: false, status: 401, text: "Unauthorized" };
    }

    const nodeId = readHeader(req, PEER_RELAY_NODE_ID_HEADER)?.toLowerCase();
    const rawEpoch = readHeader(req, PEER_RELAY_NODE_KEY_EPOCH_HEADER);
    const pubkey = readHeader(req, PEER_RELAY_NODE_PUBKEY_HEADER);
    const rawTs = readHeader(req, PEER_RELAY_NODE_TS_HEADER);
    const nonce = readHeader(req, PEER_RELAY_NODE_NONCE_HEADER);
    const sig = readHeader(req, PEER_RELAY_NODE_SIG_HEADER);
    const prevSig = readHeader(req, PEER_RELAY_NODE_PREV_SIG_HEADER);

    const keyEpoch = rawEpoch && /^[1-9][0-9]{0,8}$/.test(rawEpoch) ? Number(rawEpoch) : NaN;
    const ts = rawTs && /^-?[0-9]{1,16}$/.test(rawTs) ? Number(rawTs) : NaN;
    if (
      !nodeId ||
      !isValidNodeUuid(nodeId) ||
      !Number.isSafeInteger(keyEpoch) ||
      keyEpoch < 1 ||
      !pubkey ||
      !Number.isSafeInteger(ts) ||
      !nonce ||
      !PEER_RELAY_NODE_NONCE_REGEX.test(nonce) ||
      !sig
    ) {
      return {
        ok: false,
        status: 401,
        text: "Unauthorized",
        headers: { [PEER_RELAY_AUTH_ERROR_HEADER]: "invalid_node_auth" },
      };
    }

    const now = this.now();
    if (Math.abs(now - ts) > PEER_RELAY_NODE_AUTH_MAX_SKEW_MS) {
      return {
        ok: false,
        status: 401,
        text: "Unauthorized",
        headers: {
          [PEER_RELAY_AUTH_ERROR_HEADER]: "clock_skew",
          [PEER_RELAY_TIME_HEADER]: String(now),
        },
      };
    }

    let fingerprint: string;
    try {
      fingerprint = computeSpkiFingerprint(pubkey);
    } catch {
      return {
        ok: false,
        status: 401,
        text: "Unauthorized",
        headers: { [PEER_RELAY_AUTH_ERROR_HEADER]: "invalid_pubkey" },
      };
    }

    const statement = canonicalPeerRelayAuthStatement({
      role,
      target,
      nodeId,
      keyEpoch,
      ts,
      nonce,
    });
    if (!verifyNodeStatement(statement, sig, pubkey)) {
      return {
        ok: false,
        status: 401,
        text: "Unauthorized",
        headers: { [PEER_RELAY_AUTH_ERROR_HEADER]: "invalid_signature" },
      };
    }

    this.pruneSeenNodeNonces(now);
    const reserved = this.reserveNodeNonce(nodeId, nonce, now + PEER_RELAY_NODE_AUTH_MAX_SKEW_MS);
    if (reserved === "replayed") {
      return {
        ok: false,
        status: 401,
        text: "Unauthorized",
        headers: { [PEER_RELAY_AUTH_ERROR_HEADER]: "replayed_nonce" },
      };
    }
    if (reserved === "limit") {
      return {
        ok: false,
        status: 429,
        text: "Too Many Requests",
        headers: { [PEER_RELAY_AUTH_ERROR_HEADER]: "nonce_limit_exceeded" },
      };
    }

    let enrolled: Awaited<ReturnType<typeof verifyAndEnrollPeerRelayNode>>;
    try {
      const db = await this.getDb();
      enrolled = await verifyAndEnrollPeerRelayNode(db, {
        nodeId,
        fingerprint,
        publicKeySpkiB64: pubkey,
        keyEpoch,
        ts,
        nonce,
        ...(prevSig ? { previousKeySignatureB64: prevSig } : {}),
      });
    } catch {
      this.releaseNodeNonce(nodeId, nonce);
      return { ok: false, status: 503, text: "Service Unavailable" };
    }
    if (!enrolled.ok) {
      this.releaseNodeNonce(nodeId, nonce);
      return {
        ok: false,
        status: enrolled.status,
        text: enrolled.status === 403 ? "Forbidden" : "Unauthorized",
        headers: { [PEER_RELAY_AUTH_ERROR_HEADER]: enrolled.reason.replace(/\s+/g, "_") },
      };
    }
    if (this.isMemberRevoked(enrolled.member.memberId)) {
      this.releaseNodeNonce(nodeId, nonce);
      return {
        ok: false,
        status: 403,
        text: "Forbidden",
        headers: { [PEER_RELAY_AUTH_ERROR_HEADER]: "relay_node_revoked" },
      };
    }
    return { ok: true, member: enrolled.member };
  }

  private reserveNodeNonce(
    nodeId: string,
    nonce: string,
    expiresAt: number,
  ): "ok" | "replayed" | "limit" {
    let nodeMap = this.seenNodeNonces.get(nodeId);
    if (!nodeMap) {
      if (this.seenNodeNonces.size >= MAX_NONCE_TRACKED_NODES) {
        return "limit";
      }
      nodeMap = new Map<string, number>();
      this.seenNodeNonces.set(nodeId, nodeMap);
    }
    if (nodeMap.has(nonce)) {
      return "replayed";
    }
    if (nodeMap.size >= MAX_SEEN_NONCES_PER_NODE) {
      return "limit";
    }
    nodeMap.set(nonce, expiresAt);
    return "ok";
  }

  private releaseNodeNonce(nodeId: string, nonce: string): void {
    const nodeMap = this.seenNodeNonces.get(nodeId);
    if (!nodeMap) return;
    nodeMap.delete(nonce);
    if (nodeMap.size === 0) {
      this.seenNodeNonces.delete(nodeId);
    }
  }

  private pruneSeenNodeNonces(now: number): void {
    for (const [nodeId, nodeMap] of this.seenNodeNonces) {
      for (const [nonce, expiresAt] of nodeMap) {
        if (expiresAt <= now) {
          nodeMap.delete(nonce);
        }
      }
      if (nodeMap.size === 0) {
        this.seenNodeNonces.delete(nodeId);
      }
    }
  }

  private async handleListenUpgrade(
    req: IncomingMessage,
    socket: Duplex,
    head: Buffer,
  ): Promise<void> {
    const slot = readHeader(req, RELAY_SLOT_HEADER);
    if (!slot || !RELAY_SLOT_REGEX.test(slot)) {
      rejectUpgrade(socket, 400, "Bad Request");
      return;
    }
    if (socket.destroyed || !socket.readable || !socket.writable) {
      return;
    }

    const auth = await this.authenticateUpgradeMember(req, "listen", slot);
    if (this.stopped || !this.listeners || !this.pendingListeners) {
      rejectUpgrade(socket, 503, "Service Unavailable");
      return;
    }
    if (socket.destroyed || !socket.readable || !socket.writable) {
      return;
    }
    if (!auth.ok) {
      if (auth.status === 401 || auth.status === 403) {
        this.stats.totalAuthFailures += 1;
      }
      rejectUpgrade(socket, auth.status, auth.text, auth.headers);
      return;
    }
    const member = auth.member;

    const existing = this.listeners.get(slot);
    if (existing && existing.memberId !== member.memberId) {
      this.stats.totalAuthFailures += 1;
      rejectUpgrade(socket, 403, "Forbidden");
      return;
    }
    if (this.hasPendingListenerForSlot(slot)) {
      rejectUpgrade(socket, 429, "Too Many Requests");
      return;
    }
    const replacesExisting = existing !== undefined;
    if (!replacesExisting) {
      if (this.memberListenerSlots(member.memberId) >= this.limits.maxListenersPerMember) {
        rejectUpgrade(socket, 429, "Too Many Requests");
        return;
      }
      if (this.totalListenerSlots() >= this.limits.maxTotalListeners) {
        rejectUpgrade(socket, 503, "Service Unavailable");
        return;
      }
    }

    const capturedMemberId = member.memberId;
    const capturedRevocationGen = this.getMemberRevocationGen(capturedMemberId);
    const reservation: PendingListenerReservation = {
      slot,
      memberId: capturedMemberId,
      replacesExisting,
    };
    this.pendingListeners.add(reservation);

    let settled = false;
    const releaseReservation = () => {
      if (settled) return;
      settled = true;
      socket.removeListener("close", releaseReservation);
      socket.removeListener("error", releaseReservation);
      this.pendingListeners?.delete(reservation);
    };
    socket.once("close", releaseReservation);
    socket.once("error", releaseReservation);

    try {
      this.wss!.handleUpgrade(req, socket, head, (ws) => {
        this.attachSocketErrorGuard(ws);
        this.onUpgradeSocket?.(ws, "listen");
        releaseReservation();
        if (this.stopped || !this.listeners) {
          void this.closeWebSocketQuietly(ws, 1001, "relay stopped");
          return;
        }
        if (
          this.isMemberRevoked(capturedMemberId) ||
          this.getMemberRevocationGen(capturedMemberId) !== capturedRevocationGen
        ) {
          this.stats.totalAuthFailures += 1;
          void this.closeWebSocketQuietly(ws, RELAY_CLOSE_MEMBER_REVOKED, "relay member revoked");
          return;
        }
        const prev = this.listeners.get(slot);
        if (prev && prev.memberId !== capturedMemberId) {
          this.stats.totalAuthFailures += 1;
          void this.closeWebSocketQuietly(ws, 4403, "slot owned by another member");
          return;
        }
        if (
          !prev &&
          (this.memberListenerSlots(capturedMemberId) >= this.limits.maxListenersPerMember ||
            this.totalListenerSlots() >= this.limits.maxTotalListeners)
        ) {
          void this.closeWebSocketQuietly(
            ws,
            RELAY_CLOSE_RATE_LIMITED,
            "listener capacity exceeded",
            "listen",
          );
          return;
        }
        const ts = this.now();
        const entry: ListenerEntry = {
          slot,
          memberId: capturedMemberId,
          ws,
          lastActivityAt: ts,
          lastPingSentAt: ts,
        };
        this.listeners.set(slot, entry);
        if (prev && prev !== entry) {
          void this.closeWebSocketQuietly(
            prev.ws,
            RELAY_CLOSE_SLOT_REPLACED,
            "slot replaced",
            "listen",
          );
        }

        ws.on("pong", () => {
          entry.lastActivityAt = this.now();
        });
        ws.on("ping", () => {
          entry.lastActivityAt = this.now();
        });
        ws.on("message", () => {
          entry.lastActivityAt = this.now();
        });
        const cleanup = () => {
          if (this.listeners?.get(slot) === entry) {
            this.listeners.delete(slot);
          }
        };
        const onClose = () => {
          ws.removeListener("error", cleanup);
          cleanup();
        };
        ws.on("error", cleanup);
        ws.once("close", onClose);
      });
    } catch {
      releaseReservation();
      socket.destroy();
    }
  }

  private async handleConnectUpgrade(
    req: IncomingMessage,
    socket: Duplex,
    head: Buffer,
  ): Promise<void> {
    const slot = readHeader(req, RELAY_SLOT_HEADER);
    if (!slot || !RELAY_SLOT_REGEX.test(slot)) {
      rejectUpgrade(socket, 400, "Bad Request");
      return;
    }
    if (socket.destroyed || !socket.readable || !socket.writable) {
      return;
    }
    const listener = this.listeners?.get(slot);
    if (
      !listener ||
      listener.ws.readyState !== WebSocket.OPEN ||
      this.isMemberRevoked(listener.memberId)
    ) {
      rejectUpgrade(socket, 404, "Not Found");
      return;
    }
    if (this.totalReservedSessions() >= this.limits.maxTotalSessions) {
      rejectUpgrade(socket, 503, "Service Unavailable");
      return;
    }
    if (this.memberReservedSessionCount(listener.memberId) >= this.limits.maxSessionsPerMember) {
      rejectUpgrade(socket, 429, "Too Many Requests");
      return;
    }
    if (this.slotPendingDialerCount(slot) >= this.limits.maxPendingDialersPerSlot) {
      rejectUpgrade(socket, 429, "Too Many Requests");
      return;
    }

    try {
      this.wss!.handleUpgrade(req, socket, head, (ws) => {
        this.attachSocketErrorGuard(ws);
        this.onUpgradeSocket?.(ws, "connect");
        if (this.stopped || !this.pendingSessions || !this.listeners) {
          void this.closeWebSocketQuietly(ws, 1001, "relay stopped");
          return;
        }
        const liveListener = this.listeners.get(slot);
        if (
          !liveListener ||
          liveListener !== listener ||
          liveListener.ws.readyState !== WebSocket.OPEN ||
          this.isMemberRevoked(liveListener.memberId)
        ) {
          void this.closeWebSocketQuietly(ws, RELAY_CLOSE_NOT_FOUND, "relay slot unavailable");
          return;
        }
        if (
          this.totalReservedSessions() >= this.limits.maxTotalSessions ||
          this.memberReservedSessionCount(liveListener.memberId) >= this.limits.maxSessionsPerMember ||
          this.slotPendingDialerCount(slot) >= this.limits.maxPendingDialersPerSlot
        ) {
          void this.closeWebSocketQuietly(
            ws,
            RELAY_CLOSE_RATE_LIMITED,
            "relay capacity exceeded",
            "connect",
          );
          return;
        }

        const sessionId = `rxs_${randomBytes(16).toString("base64url")}`;
        const ts = this.now();
        const pending: PendingDialer = {
          sessionId,
          slot,
          memberId: liveListener.memberId,
          dialerWs: ws,
          createdAt: ts,
          bucket: {
            tokens: this.limits.rateLimitBurstBytes,
            lastRefillAt: ts,
          },
          bufferedFrames: [],
          bufferedBytes: 0,
          timer: undefined as unknown as ReturnType<typeof setTimeout>,
          onMessage: () => undefined,
          onClose: () => undefined,
          onError: () => undefined,
        };

        pending.onMessage = (data: RawData, isBinary: boolean) => {
          if (this.pendingSessions?.get(sessionId) !== pending) return;
          const bytes = rawDataByteLength(data);
          if (!this.consumeTokens(pending.bucket, bytes)) {
            this.stats.totalRateLimited += 1;
            this.detachPendingDialer(sessionId, pending);
            void this.closeWebSocketQuietly(
              ws,
              RELAY_CLOSE_RATE_LIMITED,
              "rate limit exceeded",
              "connect",
            );
            return;
          }
          if (
            pending.bufferedFrames.length + 1 > this.limits.maxPendingFramesPerDialer ||
            pending.bufferedBytes + bytes > this.limits.maxPendingBytesPerDialer ||
            this.totalPendingBufferedBytes + bytes > this.limits.maxGlobalPendingBytes
          ) {
            this.stats.totalBufferOverflows += 1;
            this.detachPendingDialer(sessionId, pending);
            void this.closeWebSocketQuietly(
              ws,
              RELAY_CLOSE_BUFFER_OVERFLOW,
              "pending buffer limit exceeded",
              "connect",
            );
            return;
          }
          const copied = copyRawData(data);
          pending.bufferedFrames.push({
            data: copied,
            isBinary,
          });
          pending.bufferedBytes += copied.byteLength;
          this.totalPendingBufferedBytes += copied.byteLength;
        };
        pending.onClose = () => {
          this.detachPendingDialer(sessionId, pending);
        };
        pending.onError = () => {
          this.detachPendingDialer(sessionId, pending);
          if (ws.readyState === WebSocket.OPEN) {
            void this.closeWebSocketQuietly(ws, 1011, "dialer socket error");
          }
        };

        ws.on("message", pending.onMessage);
        ws.on("close", pending.onClose);
        ws.on("error", pending.onError);

        pending.timer = setTimeout(() => {
          if (this.pendingSessions?.get(sessionId) !== pending) return;
          this.detachPendingDialer(sessionId, pending);
          this.stats.totalDialerTimeouts += 1;
          void this.closeWebSocketQuietly(ws, RELAY_CLOSE_TIMEOUT, "accept timeout", "connect");
        }, this.limits.dialerAcceptTimeoutMs);

        this.pendingSessions.set(sessionId, pending);

        const notice = JSON.stringify({ t: "relay.incoming", session: sessionId });
        const noticeBytes = Buffer.byteLength(notice, "utf8");
        if (
          this.outboundBufferedAmount(liveListener.ws) + noticeBytes >
          this.limits.maxOutboundBufferedBytes
        ) {
          this.stats.totalBufferOverflows += 1;
          this.detachPendingDialer(sessionId, pending);
          if (this.listeners.get(slot) === liveListener) {
            this.listeners.delete(slot);
          }
          void this.closeWebSocketQuietly(
            liveListener.ws,
            RELAY_CLOSE_BUFFER_OVERFLOW,
            "listener buffer limit exceeded",
            "listen",
          );
          void this.closeWebSocketQuietly(ws, RELAY_CLOSE_NOT_FOUND, "relay listener unavailable");
          return;
        }
        try {
          liveListener.ws.send(notice);
          liveListener.lastActivityAt = this.now();
        } catch {
          this.detachPendingDialer(sessionId, pending);
          void this.closeWebSocketQuietly(ws, RELAY_CLOSE_NOT_FOUND, "relay listener unavailable");
        }
      });
    } catch {
      socket.destroy();
    }
  }

  private async handleAcceptUpgrade(
    req: IncomingMessage,
    socket: Duplex,
    head: Buffer,
  ): Promise<void> {
    const sessionId = readHeader(req, RELAY_SESSION_HEADER);
    if (!sessionId || !RELAY_SESSION_ID_REGEX.test(sessionId)) {
      rejectUpgrade(socket, 400, "Bad Request");
      return;
    }
    if (socket.destroyed || !socket.readable || !socket.writable) {
      return;
    }

    const auth = await this.authenticateUpgradeMember(req, "accept", sessionId);
    if (this.stopped || !this.pendingSessions || !this.activeSessions) {
      rejectUpgrade(socket, 503, "Service Unavailable");
      return;
    }
    if (socket.destroyed || !socket.readable || !socket.writable) {
      return;
    }
    if (!auth.ok) {
      if (auth.status === 401 || auth.status === 403) {
        this.stats.totalAuthFailures += 1;
      }
      rejectUpgrade(socket, auth.status, auth.text, auth.headers);
      return;
    }
    const member = auth.member;

    const pending = this.pendingSessions.get(sessionId);
    if (!pending) {
      rejectUpgrade(socket, 404, "Not Found");
      return;
    }
    if (pending.memberId !== member.memberId) {
      this.stats.totalAuthFailures += 1;
      rejectUpgrade(socket, 403, "Forbidden");
      return;
    }

    const capturedMemberId = member.memberId;
    const capturedRevocationGen = this.getMemberRevocationGen(capturedMemberId);

    // Keep `pending` under its existing timer and dialer listeners until `wss.handleUpgrade`
    // succeeds and `pending` is claimed atomically inside the upgrade callback.
    try {
      this.wss!.handleUpgrade(req, socket, head, (acceptWs) => {
        this.attachSocketErrorGuard(acceptWs);
        this.onUpgradeSocket?.(acceptWs, "accept");
        if (this.stopped || !this.activeSessions || !this.pendingSessions) {
          if (this.pendingSessions?.get(sessionId) === pending) {
            this.detachPendingDialer(sessionId, pending);
            void this.closeWebSocketQuietly(pending.dialerWs, 1001, "relay stopped");
          }
          void this.closeWebSocketQuietly(acceptWs, 1001, "relay stopped");
          return;
        }
        if (
          this.isMemberRevoked(capturedMemberId) ||
          this.getMemberRevocationGen(capturedMemberId) !== capturedRevocationGen
        ) {
          this.stats.totalAuthFailures += 1;
          if (this.pendingSessions.get(sessionId) === pending) {
            this.detachPendingDialer(sessionId, pending);
            void this.closeWebSocketQuietly(
              pending.dialerWs,
              RELAY_CLOSE_MEMBER_REVOKED,
              "relay member revoked",
            );
          }
          void this.closeWebSocketQuietly(
            acceptWs,
            RELAY_CLOSE_MEMBER_REVOKED,
            "relay member revoked",
          );
          return;
        }
        if (this.pendingSessions.get(sessionId) !== pending) {
          void this.closeWebSocketQuietly(acceptWs, RELAY_CLOSE_NOT_FOUND, "relay session unavailable");
          return;
        }
        if (pending.dialerWs.readyState !== WebSocket.OPEN) {
          this.detachPendingDialer(sessionId, pending);
          void this.closeWebSocketQuietly(acceptWs, RELAY_CLOSE_NOT_FOUND, "dialer disconnected");
          return;
        }
        if (
          this.activeSessions.size >= this.limits.maxTotalSessions ||
          this.memberActiveSessionCount(pending.memberId) >= this.limits.maxSessionsPerMember
        ) {
          this.detachPendingDialer(sessionId, pending);
          void this.closeWebSocketQuietly(
            acceptWs,
            RELAY_CLOSE_RATE_LIMITED,
            "relay capacity exceeded",
            "accept",
          );
          void this.closeWebSocketQuietly(
            pending.dialerWs,
            RELAY_CLOSE_RATE_LIMITED,
            "relay capacity exceeded",
            "connect",
          );
          return;
        }

        const bufferedFrames = this.detachPendingDialer(sessionId, pending);
        this.spliceSockets(pending, acceptWs, bufferedFrames);
      });
    } catch {
      socket.destroy();
    }
  }

  private spliceSockets(
    pending: PendingDialer,
    acceptWs: WebSocket,
    bufferedFrames: BufferedFrame[],
  ): void {
    const dialerWs = pending.dialerWs;
    const session: SplicedSession = {
      sessionId: pending.sessionId,
      slot: pending.slot,
      memberId: pending.memberId,
      dialerWs,
      acceptWs,
      lastActivityAt: this.now(),
      bucket: pending.bucket,
      closed: false,
    };
    this.activeSessions!.set(session.sessionId, session);
    this.stats.totalSessionsStarted += 1;

    const attachDirection = (source: WebSocket, target: WebSocket) => {
      source.on("message", (data: RawData, isBinary: boolean) => {
        if (session.closed) return;
        const bytes = rawDataByteLength(data);
        session.lastActivityAt = this.now();
        if (!this.consumeTokens(session.bucket, bytes)) {
          this.stats.totalRateLimited += 1;
          this.closeSplicedSession(session, RELAY_CLOSE_RATE_LIMITED, "rate limit exceeded");
          return;
        }
        this.forwardFrame(session, target, data, bytes, isBinary);
      });

      source.on("ping", () => {
        session.lastActivityAt = this.now();
      });
      source.on("pong", () => {
        session.lastActivityAt = this.now();
      });

      const onClose = (code: number, reason: Buffer) => {
        source.removeListener("error", onError);
        if (session.closed) return;
        session.closed = true;
        this.activeSessions?.delete(session.sessionId);
        this.stats.totalSessionsCompleted += 1;
        propagateClose(target, code, reason);
      };

      const onError = () => {
        if (session.closed) return;
        session.closed = true;
        this.activeSessions?.delete(session.sessionId);
        this.stats.totalSessionsCompleted += 1;
        if (source.readyState === WebSocket.OPEN) {
          try { source.close(1011); } catch { try { source.terminate(); } catch { /* ignore */ } }
        }
        propagateClose(target, 1011, "upstream relay error");
      };

      source.once("close", onClose);
      source.on("error", onError);
    };

    attachDirection(dialerWs, acceptWs);
    attachDirection(acceptWs, dialerWs);

    // Flush frames sent by the dialer between `connect` open and `accept` pairing.
    for (const frame of bufferedFrames) {
      if (!this.forwardFrame(session, acceptWs, frame.data, frame.data.byteLength, frame.isBinary)) {
        break;
      }
    }
  }

  private forwardFrame(
    session: SplicedSession,
    target: WebSocket,
    data: RawData | Buffer,
    bytes: number,
    isBinary: boolean,
  ): boolean {
    if (session.closed || target.readyState !== WebSocket.OPEN) return false;
    if (this.outboundBufferedAmount(target) + bytes > this.limits.maxOutboundBufferedBytes) {
      this.stats.totalBufferOverflows += 1;
      this.closeSplicedSession(
        session,
        RELAY_CLOSE_BUFFER_OVERFLOW,
        "outbound buffer limit exceeded",
      );
      return false;
    }
    try {
      target.send(data, { binary: isBinary });
      session.lastActivityAt = this.now();
      this.stats.totalBytesForwarded += bytes;
      this.stats.totalMessagesForwarded += 1;
      return true;
    } catch {
      this.closeSplicedSession(session, 1011, "relay send failed");
      return false;
    }
  }

  private detachPendingDialer(sessionId: string, pending: PendingDialer): BufferedFrame[] {
    clearTimeout(pending.timer);
    if (this.pendingSessions?.get(sessionId) === pending) {
      this.pendingSessions.delete(sessionId);
    }
    pending.dialerWs.removeListener("message", pending.onMessage);
    pending.dialerWs.removeListener("close", pending.onClose);
    pending.dialerWs.removeListener("error", pending.onError);
    if (pending.bufferedBytes > 0) {
      this.totalPendingBufferedBytes = Math.max(
        0,
        this.totalPendingBufferedBytes - pending.bufferedBytes,
      );
      pending.bufferedBytes = 0;
    }
    return pending.bufferedFrames.splice(0);
  }

  private closeSplicedSession(session: SplicedSession, code: number, reason: string): void {
    if (session.closed) return;
    session.closed = true;
    this.activeSessions?.delete(session.sessionId);
    this.stats.totalSessionsCompleted += 1;
    this.logAbnormalClose("session", code, reason);
    propagateClose(session.dialerWs, code, reason);
    propagateClose(session.acceptWs, code, reason);
  }

  private consumeTokens(bucket: TokenBucket, bytes: number): boolean {
    const currentNow = this.now();
    const elapsedMs = Math.max(0, currentNow - bucket.lastRefillAt);
    if (elapsedMs > 0) {
      bucket.tokens = Math.min(
        this.limits.rateLimitBurstBytes,
        bucket.tokens + (elapsedMs / 1000) * this.limits.rateLimitBytesPerSec,
      );
      bucket.lastRefillAt = currentNow;
    }
    if (bucket.tokens < bytes) {
      return false;
    }
    bucket.tokens -= bytes;
    return true;
  }

  private isMemberRevoked(memberId: string): boolean {
    return this.revokedMemberIds.has(memberId) || (this.revokingMembers.get(memberId) ?? 0) > 0;
  }

  private getMemberRevocationGen(memberId: string): number {
    return this.memberRevocationGen.get(memberId) ?? 0;
  }

  private bumpMemberRevocationGen(memberId: string): void {
    this.memberRevocationGen.set(memberId, (this.memberRevocationGen.get(memberId) ?? 0) + 1);
  }

  private totalListenerSlots(): number {
    let count = this.listeners?.size ?? 0;
    if (this.pendingListeners) {
      for (const pending of this.pendingListeners) {
        if (!pending.replacesExisting) count += 1;
      }
    }
    return count;
  }

  private memberListenerSlots(memberId: string): number {
    let count = 0;
    if (this.listeners) {
      for (const entry of this.listeners.values()) {
        if (entry.memberId === memberId) count += 1;
      }
    }
    if (this.pendingListeners) {
      for (const pending of this.pendingListeners) {
        if (pending.memberId === memberId && !pending.replacesExisting) count += 1;
      }
    }
    return count;
  }

  private hasPendingListenerForSlot(slot: string): boolean {
    if (!this.pendingListeners) return false;
    for (const pending of this.pendingListeners) {
      if (pending.slot === slot) return true;
    }
    return false;
  }

  private totalReservedSessions(): number {
    return (this.activeSessions?.size ?? 0) + (this.pendingSessions?.size ?? 0);
  }

  private memberActiveSessionCount(memberId: string): number {
    let count = 0;
    if (this.activeSessions) {
      for (const s of this.activeSessions.values()) {
        if (s.memberId === memberId) count += 1;
      }
    }
    return count;
  }

  private memberReservedSessionCount(memberId: string): number {
    let count = this.memberActiveSessionCount(memberId);
    if (this.pendingSessions) {
      for (const p of this.pendingSessions.values()) {
        if (p.memberId === memberId) count += 1;
      }
    }
    return count;
  }

  private slotPendingDialerCount(slot: string): number {
    let count = 0;
    if (this.pendingSessions) {
      for (const p of this.pendingSessions.values()) {
        if (p.slot === slot) count += 1;
      }
    }
    return count;
  }

  private ensureSweepTimer(): void {
    if (this.sweepTimer || !this.enabled || this.stopped) return;
    const intervalMs = Math.min(
      5_000,
      Math.max(50, Math.floor(Math.min(this.limits.idleTimeoutMs, this.limits.pingIntervalMs) / 2)),
    );
    this.sweepTimer = setInterval(() => {
      this.sweepIdleAndPing();
    }, intervalMs);
    this.sweepTimer.unref?.();
  }

  private sweepIdleAndPing(): void {
    if (this.stopped) return;
    const currentNow = this.now();

    if (this.activeSessions) {
      for (const session of [...this.activeSessions.values()]) {
        if (currentNow - session.lastActivityAt > this.limits.idleTimeoutMs) {
          this.stats.totalIdleTimeouts += 1;
          this.closeSplicedSession(session, RELAY_CLOSE_TIMEOUT, "idle timeout");
        }
      }
    }

    if (this.listeners) {
      for (const entry of [...this.listeners.values()]) {
        if (currentNow - entry.lastActivityAt > this.limits.idleTimeoutMs) {
          this.listeners.delete(entry.slot);
          void this.closeWebSocketQuietly(
            entry.ws,
            RELAY_CLOSE_TIMEOUT,
            "listener idle timeout",
            "listen",
          );
          continue;
        }
        if (
          entry.ws.readyState === WebSocket.OPEN &&
          currentNow - entry.lastPingSentAt >= this.limits.pingIntervalMs
        ) {
          entry.lastPingSentAt = currentNow;
          try {
            entry.ws.ping();
          } catch {
            this.listeners.delete(entry.slot);
            void this.closeWebSocketQuietly(entry.ws, 1011, "listener ping failed");
          }
        }
      }
    }
  }

  private outboundBufferedAmount(ws: WebSocket): number {
    return this.getOutboundBufferedAmount ? this.getOutboundBufferedAmount(ws) : (ws.bufferedAmount ?? 0);
  }

  private attachSocketErrorGuard(ws: WebSocket): void {
    if (ws.readyState === WebSocket.CLOSED || this.socketErrorGuards.has(ws)) {
      return;
    }
    const onError = () => {
      this.stats.totalSocketErrors += 1;
    };
    const onClose = () => {
      ws.removeListener("error", onError);
      this.socketErrorGuards.delete(ws);
    };
    this.socketErrorGuards.set(ws, onError);
    ws.on("error", onError);
    ws.once("close", onClose);
  }

  private logAbnormalClose(
    _role: "listen" | "connect" | "accept" | "session",
    code: number,
    _reason: string,
  ): void {
    if (this.stopped) return;
    if (
      code !== RELAY_CLOSE_TIMEOUT &&
      code !== RELAY_CLOSE_SLOT_REPLACED &&
      code !== RELAY_CLOSE_BUFFER_OVERFLOW &&
      code !== RELAY_CLOSE_RATE_LIMITED
    ) {
      return;
    }
    this.stats.abnormalCloses += 1;
  }

  private closeWebSocketQuietly(
    ws: WebSocket,
    code: number,
    reason: string,
    role: "listen" | "connect" | "accept" = "connect",
  ): Promise<void> {
    this.logAbnormalClose(role, code, reason);
    this.attachSocketErrorGuard(ws);
    if (ws.readyState === WebSocket.CLOSED) return Promise.resolve();
    return new Promise<void>((resolve) => {
      const timer = setTimeout(() => {
        ws.removeListener("close", onClose);
        try {
          ws.terminate();
        } catch {
          /* ignore */
        }
        resolve();
      }, 500);
      const onClose = () => {
        clearTimeout(timer);
        resolve();
      };
      ws.once("close", onClose);
      if (ws.readyState === WebSocket.CLOSING) {
        return;
      }
      try {
        ws.close(code, truncateCloseReason(reason));
      } catch {
        clearTimeout(timer);
        ws.removeListener("close", onClose);
        try {
          ws.terminate();
        } catch {
          /* ignore */
        }
        resolve();
      }
    });
  }
}

function readHeader(req: IncomingMessage, name: string): string | undefined {
  const raw = req.headers[name];
  if (typeof raw !== "string") return undefined;
  const trimmed = raw.trim();
  return trimmed.length > 0 ? trimmed : undefined;
}

function extractBearerToken(authorization: string | string[] | undefined): string | undefined {
  if (typeof authorization !== "string") return undefined;
  const match = /^Bearer\s+(.+)$/i.exec(authorization.trim());
  const token = match?.[1]?.trim();
  if (!token || !token.startsWith(PEER_RELAY_TOKEN_PREFIX)) return undefined;
  return token;
}

function rawDataByteLength(data: RawData): number {
  if (Buffer.isBuffer(data)) return data.byteLength;
  if (Array.isArray(data)) {
    let total = 0;
    for (const chunk of data) total += chunk.byteLength;
    return total;
  }
  return data.byteLength;
}

function copyRawData(data: RawData): Buffer {
  if (Buffer.isBuffer(data)) return Buffer.from(data);
  if (Array.isArray(data)) return Buffer.concat(data);
  return Buffer.from(data);
}

function isValidWsCloseCode(code: number): boolean {
  return (
    code === 1000 ||
    (code >= 1001 && code <= 1003) ||
    (code >= 1007 && code <= 1014) ||
    (code >= 3000 && code <= 4999)
  );
}

function truncateCloseReason(reason?: Buffer | string): string {
  if (!reason) return "";
  const buf = typeof reason === "string" ? Buffer.from(reason, "utf8") : reason;
  return buf.length <= 123 ? buf.toString("utf8") : buf.subarray(0, 123).toString("utf8");
}

function propagateClose(ws: WebSocket, code: number, reason?: Buffer | string): void {
  if (ws.readyState === WebSocket.CLOSED || ws.readyState === WebSocket.CLOSING) return;
  try {
    if (isValidWsCloseCode(code)) {
      ws.close(code, truncateCloseReason(reason));
    } else if (code === 1005) {
      ws.close();
    } else {
      ws.close(1011, truncateCloseReason(reason));
    }
  } catch {
    try {
      ws.terminate();
    } catch {
      /* ignore */
    }
    return;
  }
  const abnormalClose =
    code === 1006 || code === 1011 || code >= 4400 || !isValidWsCloseCode(code);
  if (abnormalClose && (ws as WebSocket).readyState !== WebSocket.CLOSED) {
    let timer: ReturnType<typeof setTimeout> | undefined;
    const clear = () => {
      if (timer) {
        clearTimeout(timer);
        timer = undefined;
      }
    };
    ws.once("close", clear);
    timer = setTimeout(() => {
      timer = undefined;
      ws.removeListener("close", clear);
      try {
        ws.terminate();
      } catch {
        /* ignore */
      }
    }, 1_500);
    timer.unref?.();
  }
}

function rejectUpgrade(
  socket: Duplex,
  status: number,
  text: string,
  extraHeaders?: Record<string, string>,
): void {
  try {
    let extra = "";
    if (extraHeaders) {
      for (const [key, value] of Object.entries(extraHeaders)) {
        const cleanVal = String(value).replace(/[\r\n]/g, "");
        extra += `${key}: ${cleanVal}\r\n`;
      }
    }
    socket.write(
      `HTTP/1.1 ${status} ${text}\r\n${extra}Connection: close\r\nContent-Length: 0\r\n\r\n`,
    );
  } catch {
    /* ignore */
  }
  socket.destroy();
}
