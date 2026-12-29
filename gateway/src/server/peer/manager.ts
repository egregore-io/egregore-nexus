import { createHash, randomBytes, randomUUID } from "node:crypto";
import { existsSync, readFileSync } from "node:fs";
import type { IncomingMessage } from "node:http";
import type { Duplex } from "node:stream";
import { hostname } from "node:os";
import { dirname, join } from "node:path";
import { performance } from "node:perf_hooks";
import { fileURLToPath } from "node:url";
import type { Client } from "@libsql/client";
import WebSocket, { WebSocketServer, type RawData } from "ws";

import { Kind } from "@shared/types";
import { resolveLocalOperatorName } from "@server/auth/webAuthMode";
import { EntityKindError, parseEntityKind } from "@server/identity/entityKind";
import { readStoredModelReport } from "@server/projection/modelReport";
import { gatewayChangeBus, type GatewayChangeBus } from "@server/store/changeBus";
import { resolveLocalOwnerAgentId } from "@server/store/ownerIdBackfill";
import {
  E2E_CLOSE_BUFFER_OVERFLOW,
  E2E_HANDSHAKE_TIMEOUT_MS,
  E2E_MAX_PENDING_INBOUND_BYTES,
  E2E_MAX_PENDING_INBOUND_FRAMES,
  EncryptedPeerSocket,
  acceptEncryptedPeerSocket,
  attachSocketErrorGuard,
  connectEncryptedPeerSocket,
  rawDataToBuffer,
  type BufferedRawFrame,
  type PeerSocket,
  type PendingInboundByteBudget,
} from "./e2e";
import {
  DEFAULT_PEER_CAPABILITIES,
  MAX_PEER_FRAME_BYTES,
  PEER_CLOSE_REMOVED,
  PEER_NODE_UUID_REGEX,
  PEER_PROTOCOL_VERSION,
  PEER_RELAY_AUTH_ERROR_HEADER,
  PEER_RELAY_AUTH_HEADER,
  PEER_RELAY_AUTH_SCHEME_NODE,
  PEER_RELAY_NODE_ID_HEADER,
  PEER_RELAY_NODE_KEY_EPOCH_HEADER,
  PEER_RELAY_NODE_NONCE_HEADER,
  PEER_RELAY_NODE_PUBKEY_HEADER,
  PEER_RELAY_NODE_SIG_HEADER,
  PEER_RELAY_NODE_TS_HEADER,
  PEER_RELAY_TIME_HEADER,
  PEER_REMOVED_HEADER,
  LINK_PROTOCOL_VERSION,
  LINK_PROTOCOL_UPDATE_MESSAGE,
  LINK_PROTOCOL_CLOSE_REASON,
  canonicalPeerRelayAuthStatement,
  isCompatibleLinkProtocol,
  RELAY_SESSION_ID_REGEX,
  decodePeerInviteCode,
  encodePeerInviteCode,
  formatRelayInviteUrl,
  isRelayPeerUrl,
  isValidNodeName,
  isValidNodeUuid,
  parsePeerAuthFrame,
  parsePeerFrame,
  peerAgentSnapshotSchema,
  redactPeerText,
  redactPeerUrl,
  resolvePeerTransportTarget,
  resolveRelayControlWsUrl,
  sanitizeNodeName,
  selectSharedOwnerEmail,
  type PeerActiveSessionPresence,
  type PeerAgentSnapshot,
  type PeerFrame,
  type PeerGrantCapability,
  type PeerLastPrompter,
  type PeerLinkApprovalState,
  type PeerLinkMode,
} from "./protocol";
import {
  RELAY_CLOSE_BUFFER_OVERFLOW,
  RELAY_CLOSE_MEMBER_REVOKED,
  RELAY_CLOSE_NOT_FOUND,
  RELAY_CLOSE_RATE_LIMITED,
  RELAY_CLOSE_SLOT_REPLACED,
  RELAY_CLOSE_TIMEOUT,
  RELAY_ROLE_HEADER,
  RELAY_SESSION_HEADER,
  RELAY_SLOT_HEADER,
} from "./relay";
import {
  PeerLinkRemovedError,
  PeerNodeIdConflictError,
  PeerNodeIdMismatchError,
  PeerNodeNameConflictError,
  authenticateInboundPeerToken,
  clearPeerRelaySetting,
  computePeerFingerprint,
  createPeerInvite,
  generatePeerToken,
  getOrCreatePeerRelaySlot,
  getPeerLink,
  getPeerRelayState,
  getPeerVisibility,
  hasActivePeerRelayNeeds,
  hashPeerTokenRaw,
  insertPeerLink,
  inspectInboundPeerInvite,
  listInboundPeerCandidatePsks,
  listInactiveInviteRejectionPsks,
  listLegacyPeerRejectionPsks,
  listRemovedPeerRejectionPsks,
  listPeerInvites,
  listPeerLinks,
  listPeerLinkSecrets,
  markAllPeerLinksDisconnected,
  expireLegacyPeerLinks,
  pinPeerRemoteNodeId,
  approveConsumedPeerInviteLinks,
  recordPeerLinkDisconnectedAt,
  removePeerLinkPermanently,
  renamePeerLink,
  replacePeerRemoteAgents,
  revokePeerInvite,
  rotateInboundPeerLink,
  setPeerLinkApproval,
  setPeerLinkMetadata,
  setPeerLinkStatus,
  setPeerRelaySetting,
  setPeerVisibility,
  updatePeerVisibility,
  suggestAvailableNodeAlias,
  type PeerGrantRow,
  type PeerGrantSubjectKind,
  type PeerInviteGrantSpec,
  type PeerInviteInspection,
  type PeerInviteRow,
  type PeerLinkRow,
  type PeerLinkSecretRecord,
} from "./store";
import {
  applyVisibilityDelta, filterVisiblePeerAgents, resolvePeerVisibilityGroup, resolveVisibilityDelta,
  resolveVisibilitySelection, InvalidVisibility, VisibilityIsAll, type PeerVisibility, type VisibilityEntry,
} from "./visibility";

import {
  deriveLocalNodeId,
  loadOrCreateNodeSigningIdentity,
  NodeIdentityUnavailableError,
  type NodeSigningIdentity,
} from "./nodeIdentity";
import {
  isRelayDisableSentinel,
  loadRelayCatalog,
  normalizePeerRelayBaseUrl,
  pickDefaultRelayFromCatalog,
  readPeerTomlConfig,
  type RelayCatalogEntry,
} from "./relayConfig";

export interface PeerLinkRequestContext {
  peerNode: string;
  wireNodeName?: string;
  linkGeneration: number;
  linkMode: PeerLinkMode;
}

export interface PeerInvitePreviewResult {
  machine: string;
  nodeId?: string;
  owner?: string;
  mode: PeerLinkMode;
  fingerprint?: string;
  url: string;
  expiresAt?: number;
  timeLeftMs?: number;
  status: "valid";
}

export type PeerRpcHandler = (
  params: unknown,
  ctx: PeerLinkRequestContext,
) => Promise<unknown>;

export interface PeerStreamEmitter {
  send(data: unknown): void;
  close(reason?: string): void;
}

export type PeerStreamHandler = (
  params: unknown,
  ctx: PeerLinkRequestContext & {
    streamId: string;
    emitter: PeerStreamEmitter;
    signal: AbortSignal;
    onInput: (handler: (data: unknown) => void) => void;
  },
) => Promise<void> | void;

export type PeerBusDeliveryHandler = (
  frame: Extract<PeerFrame, { t: "bus.deliver" }>,
  ctx: PeerLinkRequestContext,
) => Promise<void>;

export interface PeerLinkManagerOptions {
  db: () => Promise<Client> | Client;
  localNodeName?: string;
  localNodeId?: string;
  localNexusVersion?: string;
  /** @internal Test hook for deterministic OS machine-ID injection without mutating host files. */
  machineIdReader?: () => string;
  nexusHome?: string;
  localOwnerName?: () => string;
  localOwnerProfile?: () =>
    | { email?: string | null; shareEmailWithPeers?: boolean }
    | null
    | undefined
    | Promise<{ email?: string | null; shareEmailWithPeers?: boolean } | null | undefined>;
  publicUrl?: string;
  relayUrl?: string;
  relayToken?: string;
  /** Optional node Ed25519 signing identity provider for zero-config `node-v1` relay auth. */
  nodeSigningIdentity?: () => NodeSigningIdentity;
  /** Optional path to a `relays.json` data catalog (`null` disables catalog lookup). */
  relayCatalogPath?: string | null;
  /** Bounded wait for on-demand relay listener registration during `createInvite` (default 5000ms). */
  relayConnectTimeoutMs?: number;
  e2eHandshakeTimeoutMs?: number;
  relayAcceptOpenTimeoutMs?: number;
  maxPendingRelayAccepts?: number;
  maxPreAuthBytesPerChannel?: number;
  maxTotalPreAuthBytes?: number;
  relayListenPingIntervalMs?: number;
  relayListenIdleTimeoutMs?: number;
  allowTalkMode?: boolean;
  changeBus?: GatewayChangeBus;
  reconnectInitialMs?: number;
  reconnectMaxMs?: number;
  remoteRemovalRetryInitialMs?: number;
  remoteRemovalRetryMaxMs?: number;
  dialTimeoutMs?: number;
  pingIntervalMs?: number;
  heartbeatIdleTimeoutMs?: number;
  relayHeartbeatIdleTimeoutMs?: number;
  sleepWakeCheckIntervalMs?: number;
  rosterDebounceMs?: number;
  now?: () => number;
}

interface PendingRpc {
  resolve: (value: unknown) => void;
  reject: (error: Error) => void;
  timer: ReturnType<typeof setTimeout>;
}

interface ClientStreamSubscription {
  onEvent: (data: unknown) => void;
  onClose?: (reason?: string) => void;
}

type PeerLifecycleCloseCause =
  | "heartbeat_timeout"
  | "liveness_probe_timeout"
  | "manager_replacement"
  | "gateway_shutdown";

interface PeerLifecycleTrace {
  id: number;
  peer: string;
  generation: number;
  direction: "inbound" | "outbound";
  transport: "direct" | "relay";
  localCloseCause?: PeerLifecycleCloseCause;
  loggedRepeatedHandshake?: boolean;
}

let nextPeerLifecycleId = 0;

interface InboundPeerStreamState {
  abort: AbortController;
  onInput?: (data: unknown) => void;
  bufferedInputs: unknown[];
}

interface ActivePeerConnection {
  node: string;
  wireNodeName: string;
  generation: number;
  mode: PeerLinkMode;
  approvalState: PeerLinkApprovalState;
  ws: PeerSocket;
  direction: "inbound" | "outbound";
  remoteNodeId?: string;
  handshakeComplete: boolean;
  capabilities?: Set<string>;
  controlChain: Promise<void>;
  lastActivityAt: number;
  inboundFrameSeq: number;
  lifecycleTrace?: PeerLifecycleTrace;
  pingTimer?: ReturnType<typeof setInterval>;
  livenessProbeWaiters?: Set<() => void>;
  livenessProbePromise?: Promise<boolean>;
  pendingRpcs: Map<string, PendingRpc>;
  outboundStreams: Map<string, ClientStreamSubscription>;
  inboundStreams: Map<string, InboundPeerStreamState>;
}

export interface RemoveLinkManagerOptions {
  actorKind?: "local_admin" | "peer_notice" | "owner_sync";
  actorId?: string | null;
  reason?: string | null;
  notifyPeer?: boolean;
  expectedGeneration?: number;
  expectedLinkId?: string | null;
}

export interface RemoveLinkDetailedResult {
  removed: boolean;
  tombstoned: boolean;
  notified: boolean;
  node: string;
  linkId?: string;
  remoteNodeId?: string | null;
  removedAt?: number;
}

type InboundPeerAuthResult =
  | {
      ok: true;
      node: string;
      wireNodeName: string;
      generation: number;
      mode: PeerLinkMode;
      approvalState: PeerLinkApprovalState;
      claimedNode?: string;
    }
  | {
      ok: false;
      httpStatus: number;
      httpText: string;
      wsCloseCode: number;
      wsReason: string;
      extraHeaders?: Record<string, string>;
    };

export class PeerLinkError extends Error {
  constructor(
    readonly code: string,
    message: string,
    readonly status = 502,
    readonly extra?: Record<string, unknown>,
  ) {
    super(message);
    this.name = "PeerLinkError";
  }
}

let cachedPackageNexusVersion: string | null | undefined;

export function resolveLocalNexusVersion(env: NodeJS.ProcessEnv = process.env): string | undefined {
  const fromEnv = env.NEXUS_VERSION?.trim();
  if (fromEnv && fromEnv.length <= 64) return fromEnv;
  if (cachedPackageNexusVersion !== undefined) {
    return cachedPackageNexusVersion ?? undefined;
  }
  try {
    let dir = dirname(fileURLToPath(import.meta.url));
    for (let i = 0; i < 6; i += 1) {
      const candidate = join(dir, "package.json");
      if (existsSync(candidate)) {
        const parsed = JSON.parse(readFileSync(candidate, "utf8")) as { version?: unknown };
        if (typeof parsed.version === "string" && parsed.version.trim().length > 0) {
          cachedPackageNexusVersion = parsed.version.trim().slice(0, 64);
          return cachedPackageNexusVersion;
        }
      }
      const parent = dirname(dir);
      if (parent === dir) break;
      dir = parent;
    }
  } catch {
    // Best effort only; version reporting is optional.
  }
  cachedPackageNexusVersion = null;
  return undefined;
}

export function resolveLocalNodeName(env: NodeJS.ProcessEnv = process.env): string {
  const explicit = env.NEXUS_NODE_NAME?.trim();
  if (explicit) return sanitizeNodeName(explicit);
  return sanitizeNodeName(hostname());
}

/**
 * Manages persistent authenticated Gateway-to-Gateway peer links, generation-fenced
 * automatic outbound reconnect, grant-filtered live local-roster broadcast, remote-agent
 * projection, single-use expiring invites, and border-enforced RPC/stream/bus multiplexing.
 */
export class PeerLinkManager {
  readonly localNodeName: string;
  readonly localFingerprint: string;
  readonly localNexusVersion?: string;
  readonly allowTalkMode: boolean;
  readonly nexusHome?: string;
  private cachedLocalNodeId?: string;
  private cachedSigningIdentity?: NodeSigningIdentity;
  private readonly resolveLocalNodeIdFn: () => string;
  private readonly machineIdReader?: () => string;
  private readonly nodeSigningIdentityFn?: () => NodeSigningIdentity;
  private readonly getDb: () => Promise<Client> | Client;
  private readonly localOwnerNameFn: () => string;
  private readonly localOwnerProfileFn?: () =>
    | { email?: string | null; shareEmailWithPeers?: boolean }
    | null
    | undefined
    | Promise<{ email?: string | null; shareEmailWithPeers?: boolean } | null | undefined>;
  private readonly publicUrl?: string;
  private relayUrl?: string;
  private relaySource: "env" | "toml" | "catalog" | "user" | "disabled" | "unset" = "unset";
  private readonly explicitRelayUrl: boolean;
  private readonly relayDisabledByEnv: boolean;
  private readonly relayCatalogPath?: string | null;
  private readonly relayConnectTimeoutMs: number;
  private readonly relayToken?: string;
  private relayClockOffsetMs = 0;
  private lastRelayError: string | null = null;
  private readonly relayListenReadyWaiters = new Set<(result: { ok: boolean; error?: string }) => void>();
  private readonly e2eHandshakeTimeoutMs: number;
  private readonly relayAcceptOpenTimeoutMs: number;
  private readonly maxPendingRelayAccepts: number;
  private readonly maxPreAuthBytesPerChannel: number;
  private readonly maxTotalPreAuthBytes: number;
  private readonly relayListenPingIntervalMs: number;
  private readonly relayListenIdleTimeoutMs: number;
  private readonly changeBus: GatewayChangeBus;
  private readonly reconnectInitialMs: number;
  private readonly reconnectMaxMs: number;
  private readonly remoteRemovalRetryInitialMs: number;
  private readonly remoteRemovalRetryMaxMs: number;
  readonly dialTimeoutMs: number;
  readonly pingIntervalMs: number;
  readonly heartbeatIdleTimeoutMs: number;
  readonly relayHeartbeatIdleTimeoutMs: number;
  private readonly sleepWakeCheckIntervalMs: number;
  private readonly rosterDebounceMs: number;
  private readonly now: () => number;
  private readonly tracePeerLifecycle = process.env.NEXUS_PEER_LIFECYCLE_TRACE === "1";

  private readonly wss = new WebSocketServer({
    noServer: true,
    maxPayload: MAX_PEER_FRAME_BYTES,
  });
  private readonly active = new Map<string, ActivePeerConnection>();
  private readonly linkGenerations = new Map<string, number>();
  private readonly reconnectTimers = new Map<string, ReturnType<typeof setTimeout>>();
  private readonly reconnectAttempts = new Map<string, number>();
  private readonly remoteRemovalRetryTimers = new Map<string, ReturnType<typeof setTimeout>>();
  private readonly remoteRemovalRetryAttempts = new Map<string, number>();
  private readonly outboundTargets = new Map<string, PeerLinkSecretRecord>();
  private readonly pendingDialSockets = new Set<PeerSocket>();
  private readonly dialOwners = new Map<string, { generation: number; ws: PeerSocket }>();
  private readonly dialTimers = new Map<string, ReturnType<typeof setTimeout>>();
  private sleepWakeTimer?: ReturnType<typeof setInterval>;
  private lastSleepWakeTickAt = 0;
  private readonly pendingRelayAccepts = new Set<PeerSocket>();
  private readonly pendingRelaySessions = new Set<string>();
  private readonly pendingRelayAbortFns = new Set<() => void>();
  private totalPreAuthBufferedBytes = 0;
  private relaySlot?: string;
  private relaySlotPromise?: Promise<string>;
  private relayListenWs?: WebSocket;
  private relayListenReconnectTimer?: ReturnType<typeof setTimeout>;
  private relayListenPingTimer?: ReturnType<typeof setInterval>;
  private relayListenAttempt = 0;

  private readonly rpcHandlers = new Map<string, PeerRpcHandler>();
  private readonly streamHandlers = new Map<string, PeerStreamHandler>();
  private busHandler?: PeerBusDeliveryHandler;
  private readonly connectListeners = new Set<(node: string) => void>();
  private readonly connectAttemptSettledListeners = new Set<(node: string) => void>();
  private readonly approvalListeners = new Set<(node: string) => Promise<void> | void>();
  private readonly socketContexts = new WeakMap<PeerSocket, { peer: string; direction: "inbound" | "outbound" }>();
  private readonly loggedSendFrameDropSockets = new WeakSet<PeerSocket>();
  private readonly renameListeners = new Set<
    (event: { fromLabel: string; toLabel: string }) => void
  >();
  private readonly modeListeners = new Set<
    (event: { node: string; mode: PeerLinkMode }) => Promise<void> | void
  >();
  private readonly pendingModeRequests = new Map<
    string,
    {
      direction: "inbound" | "outbound";
      mode: "owner";
      requestedAt: number;
      generation: number;
      linkId: string;
    }
  >();
  private readonly activePresence = new Map<string, PeerActiveSessionPresence>();
  private readonly lastPrompters = new Map<string, PeerLastPrompter>();

  private unsubscribes: Array<() => void> = [];
  private rosterDebounceTimer?: ReturnType<typeof setTimeout>;
  private readonly lastRosterDigestByPeer = new Map<string, string>();
  private readonly rosterPublicationOwners = new WeakMap<ActivePeerConnection, symbol>();
  private visibilityRevision = 0;
  private localRosterRevision = 0;
  private started = false;
  private stopped = false;

  constructor(options: PeerLinkManagerOptions) {
    this.getDb = options.db;
    this.nexusHome = options.nexusHome;
    this.localNodeName = sanitizeNodeName(
      options.localNodeName ?? resolveLocalNodeName(),
    );
    this.machineIdReader = options.machineIdReader;
    this.nodeSigningIdentityFn = options.nodeSigningIdentity;
    if (options.localNodeId !== undefined) {
      const cleanId = options.localNodeId.trim().toLowerCase();
      if (!PEER_NODE_UUID_REGEX.test(cleanId)) {
        throw new Error(`invalid localNodeId: ${options.localNodeId}`);
      }
      this.cachedLocalNodeId = cleanId;
      this.resolveLocalNodeIdFn = () => cleanId;
    } else {
      const machineIdReader = options.machineIdReader;
      this.resolveLocalNodeIdFn = () =>
        deriveLocalNodeId(machineIdReader ? { readMachineId: machineIdReader } : undefined);
    }
    this.localOwnerNameFn = options.localOwnerName ?? resolveLocalOperatorName;
    this.localOwnerProfileFn = options.localOwnerProfile;
    this.localFingerprint = computePeerFingerprint(this.localNodeName);
    this.localNexusVersion =
      options.localNexusVersion?.trim().slice(0, 64) || resolveLocalNexusVersion();
    this.allowTalkMode = options.allowTalkMode ?? (process.env.NEXUS_ALLOW_TALK_LINKS === "1");
    this.publicUrl = options.publicUrl?.trim() || undefined;
    this.relayCatalogPath = options.relayCatalogPath;
    this.relayConnectTimeoutMs = Math.max(100, options.relayConnectTimeoutMs ?? 5_000);
    const rawRelayUrl =
      options.relayUrl !== undefined ? options.relayUrl : process.env.NEXUS_PEER_RELAY_URL;
    const rawRelayToken =
      options.relayToken !== undefined ? options.relayToken : process.env.NEXUS_PEER_RELAY_TOKEN;
    const trimmedRelayUrl = rawRelayUrl?.trim() || "";
    if (trimmedRelayUrl && isRelayDisableSentinel(trimmedRelayUrl)) {
      this.relayDisabledByEnv = true;
      this.explicitRelayUrl = false;
      this.relayUrl = undefined;
      this.relaySource = "disabled";
    } else if (trimmedRelayUrl) {
      this.relayDisabledByEnv = false;
      this.explicitRelayUrl = true;
      this.relayUrl = trimmedRelayUrl;
      this.relaySource = "env";
    } else {
      this.relayDisabledByEnv = false;
      this.explicitRelayUrl = false;
      this.relayUrl = undefined;
      this.relaySource = "unset";
    }
    this.relayToken = rawRelayToken?.trim() || undefined;
    this.e2eHandshakeTimeoutMs = Math.max(50, options.e2eHandshakeTimeoutMs ?? E2E_HANDSHAKE_TIMEOUT_MS);
    this.relayAcceptOpenTimeoutMs = Math.max(
      20,
      options.relayAcceptOpenTimeoutMs ?? 10_000,
    );
    this.maxPendingRelayAccepts = Math.max(1, options.maxPendingRelayAccepts ?? 8);
    this.maxPreAuthBytesPerChannel = Math.max(
      64,
      options.maxPreAuthBytesPerChannel ?? E2E_MAX_PENDING_INBOUND_BYTES,
    );
    this.maxTotalPreAuthBytes = Math.max(
      this.maxPreAuthBytesPerChannel,
      options.maxTotalPreAuthBytes ?? 8 * 1024 * 1024,
    );
    this.relayListenPingIntervalMs = Math.max(50, options.relayListenPingIntervalMs ?? 7_500);
    this.relayListenIdleTimeoutMs = Math.max(
      this.relayListenPingIntervalMs * 2 + 50,
      options.relayListenIdleTimeoutMs ?? 60_000,
    );
    this.changeBus = options.changeBus ?? gatewayChangeBus;
    this.reconnectInitialMs = Math.max(50, options.reconnectInitialMs ?? 500);
    this.reconnectMaxMs = Math.max(this.reconnectInitialMs, options.reconnectMaxMs ?? 10_000);
    this.remoteRemovalRetryInitialMs = Math.max(25, options.remoteRemovalRetryInitialMs ?? 1_000);
    this.remoteRemovalRetryMaxMs = Math.max(
      this.remoteRemovalRetryInitialMs,
      options.remoteRemovalRetryMaxMs ?? 30_000,
    );
    this.dialTimeoutMs = Math.max(50, options.dialTimeoutMs ?? 15_000);
    this.pingIntervalMs = Math.max(250, options.pingIntervalMs ?? 10_000);
    this.heartbeatIdleTimeoutMs = Math.max(
      this.pingIntervalMs + 250,
      options.heartbeatIdleTimeoutMs ??
        this.pingIntervalMs * 3 + Math.min(5_000, Math.floor(this.pingIntervalMs / 2)),
    );
    this.relayHeartbeatIdleTimeoutMs = Math.max(
      this.heartbeatIdleTimeoutMs,
      options.relayHeartbeatIdleTimeoutMs ??
        (options.pingIntervalMs === undefined && options.heartbeatIdleTimeoutMs === undefined
          ? 90_000
          : this.heartbeatIdleTimeoutMs),
    );
    this.sleepWakeCheckIntervalMs = Math.max(1_000, options.sleepWakeCheckIntervalMs ?? 5_000);
    this.rosterDebounceMs = Math.max(10, options.rosterDebounceMs ?? 50);
    this.now = options.now ?? Date.now;
  }

  /** Start tracing only a stored outbound target or an admitted inbound link, never a claim. */
  private newPeerLifecycleTrace(
    peer: string,
    generation: number,
    direction: PeerLifecycleTrace["direction"],
    transport: PeerLifecycleTrace["transport"],
  ): PeerLifecycleTrace | undefined {
    if (!this.tracePeerLifecycle || !isValidNodeName(peer)) return undefined;
    return { id: ++nextPeerLifecycleId, peer, generation, direction, transport };
  }

  /** Opt-in Gateway stderr diagnostics. Deliberately do not accept raw frame, reason or error text. */
  private logPeerLifecycle(
    trace: PeerLifecycleTrace | undefined,
    event: "dial" | "attached" | "handshake_verified" | "repeated_handshake" | "replacement" | "dial_close" | "close",
    details: { code?: number; wasActive?: boolean; lastActivityAt?: number; successorId?: number } = {},
  ): void {
    if (!trace) return;
    try {
      // Console stderr is best-effort even if the logging sink closes. No logging failure changes
      // the socket lifecycle, and a close without a local decision has an unknown initiator.
      console.error(JSON.stringify({
        event: `nexus.peer.${event}`,
        ts: Date.now(),
        connectionId: trace.id,
        peer: trace.peer,
        generation: trace.generation,
        direction: trace.direction,
        transport: trace.transport,
        ...(details.code !== undefined ? { code: details.code, localCause: trace.localCloseCause ?? "unknown" } : {}),
        ...(details.wasActive !== undefined ? { wasActive: details.wasActive } : {}),
        ...(details.lastActivityAt !== undefined
          ? { activityAgeMs: Math.max(0, this.now() - details.lastActivityAt) }
          : {}),
        ...(details.successorId !== undefined ? { successorId: details.successorId } : {}),
      }));
    } catch {
      // Lifecycle tracing must not interfere with transport.
    }
  }

  private logPeerHandshake(conn: ActivePeerConnection, repeated: boolean): void {
    const trace = conn.lifecycleTrace;
    if (!trace || this.active.get(conn.node) !== conn) return;
    // One repeat marker distinguishes a duplicate hello/welcome from a fresh socket, without
    // making peer-controlled repeated frames an unbounded log stream.
    if (repeated) {
      if (trace.loggedRepeatedHandshake) return;
      trace.loggedRepeatedHandshake = true;
    }
    // This is local verification of a hello/welcome, not a durable status write or remote ACK.
    this.logPeerLifecycle(trace, repeated ? "repeated_handshake" : "handshake_verified");
  }

  get localNodeId(): string {
    return this.requireLocalNodeId();
  }

  /**
   * Resolve the deterministic OS-derived local node UUID, or throw `PeerLinkError` (503
   * `node_identity_unavailable`) naming the missing OS source(s).
   */
  requireLocalNodeId(): string {
    if (this.cachedLocalNodeId !== undefined) {
      return this.cachedLocalNodeId;
    }
    try {
      const derived = this.resolveLocalNodeIdFn();
      this.cachedLocalNodeId = derived;
      return derived;
    } catch (error) {
      const message =
        error instanceof NodeIdentityUnavailableError || error instanceof Error
          ? error.message
          : String(error);
      throw new PeerLinkError("node_identity_unavailable", message, 503);
    }
  }

  get localOwnerName(): string {
    return this.localOwnerNameFn();
  }

  private async sharedOwnerEmail(): Promise<string | undefined> {
    if (!this.localOwnerProfileFn) return undefined;
    try {
      return selectSharedOwnerEmail(await this.localOwnerProfileFn());
    } catch {
      return undefined;
    }
  }

  /**
   * Broadcast the local owner's current display label (and share-gated email, if enabled) to
   * every active approved peer that completed handshake and advertised `"owner-profile"`.
   * Older peers without that capability are skipped so they never close with 1008.
   */
  async broadcastLocalOwnerProfile(ownerName?: string): Promise<number> {
    const label = (ownerName?.trim() || this.localOwnerName).slice(0, 128);
    if (!label) return 0;
    const ownerEmail = await this.sharedOwnerEmail();
    let sent = 0;
    for (const conn of this.active.values()) {
      if (
        !conn.handshakeComplete ||
        conn.approvalState !== "approved" ||
        !conn.capabilities?.has("owner-profile") ||
        conn.ws.readyState !== WebSocket.OPEN
      ) {
        continue;
      }
      this.sendFrame(conn.ws, {
        t: "peer.owner",
        ownerName: label,
        ...(ownerEmail ? { ownerEmail } : {}),
      });
      sent += 1;
    }
    return sent;
  }

  private assertModeAllowed(mode: PeerLinkMode): void {
    if (mode === "talk" && !this.allowTalkMode) {
      throw new PeerLinkError(
        "talk_mode_disabled",
        "talk-only peer links are disabled by default; owner links only",
        501,
      );
    }
  }

  registerRpcHandler(method: string, handler: PeerRpcHandler): void {
    this.rpcHandlers.set(method, handler);
  }

  registerStreamHandler(kind: string, handler: PeerStreamHandler): void {
    this.streamHandlers.set(kind, handler);
  }

  registerBusHandler(handler: PeerBusDeliveryHandler): void {
    this.busHandler = handler;
  }

  onPeerConnected(listener: (node: string) => void): () => void {
    this.connectListeners.add(listener);
    return () => {
      this.connectListeners.delete(listener);
    };
  }

  private notifyConnectAttemptSettled(node: string): void {
    for (const listener of this.connectAttemptSettledListeners) {
      try {
        listener(node);
      } catch {
        // Connect attempt listeners must never interfere with transport.
      }
    }
  }

  isPeerConnecting(node: string): boolean {
    if (this.dialOwners.has(node)) return true;
    const conn = this.active.get(node);
    return Boolean(
      conn &&
      conn.ws.readyState === WebSocket.OPEN &&
      !conn.handshakeComplete &&
      conn.approvalState === "approved" &&
      this.isCurrentGeneration(node, conn.generation),
    );
  }

  /** Wait for an already-in-flight dial/handshake; resolves false immediately if the attempt fails. */
  waitForInFlightConnection(node: string, generation: number, timeoutMs: number): Promise<boolean> {
    return new Promise((resolve) => {
      let done = false;
      const finish = (ready: boolean) => {
        if (done) return;
        done = true;
        clearTimeout(timer);
        unsubscribe();
        this.connectAttemptSettledListeners.delete(onSettled);
        resolve(ready);
      };
      const check = () => {
        if (this.stopped || !this.isCurrentGeneration(node, generation)) return finish(false);
        const conn = this.active.get(node);
        if (
          conn?.generation === generation &&
          conn.handshakeComplete &&
          conn.approvalState === "approved" &&
          conn.ws.readyState === WebSocket.OPEN
        ) {
          return finish(true);
        }
        if (!this.isPeerConnecting(node)) {
          return finish(false);
        }
      };
      const onSettled = (settledNode: string) => {
        if (settledNode === node) check();
      };
      const unsubscribe = this.onPeerConnected((connected) => {
        if (connected === node) check();
      });
      this.connectAttemptSettledListeners.add(onSettled);
      const timer = setTimeout(() => finish(false), Math.max(0, timeoutMs));
      check();
    });
  }

  /** Event-driven bounded wait; never dials or changes link authority. */
  waitForPeerReady(node: string, generation: number, timeoutMs: number): Promise<boolean> {
    return new Promise((resolve) => {
      let done = false;
      const finish = (ready: boolean) => {
        if (done) return;
        done = true;
        clearTimeout(timer);
        unsubscribe();
        resolve(ready);
      };
      const check = () => {
        if (this.stopped || !this.isCurrentGeneration(node, generation)) return finish(false);
        const conn = this.active.get(node);
        if (conn?.generation === generation && conn.handshakeComplete &&
            conn.approvalState === "approved" && conn.ws.readyState === WebSocket.OPEN) finish(true);
      };
      const unsubscribe = this.onPeerConnected((connected) => { if (connected === node) check(); });
      const timer = setTimeout(() => finish(false), Math.max(0, timeoutMs));
      check();
    });
  }

  /**
   * Verify that the active socket for `(node, generation)` is genuinely alive or recycle a
   * half-open/stalled socket and wait for a fresh connection within `timeoutMs`.
   */
  async ensurePeerHealthyOrRecover(
    node: string,
    generation: number,
    timeoutMs: number,
    options: { forceProbe?: boolean } = {},
  ): Promise<boolean> {
    const startedAt = performance.now();
    const conn = this.active.get(node);
    if (
      conn &&
      conn.generation === generation &&
      conn.handshakeComplete &&
      conn.approvalState === "approved" &&
      conn.ws.readyState === WebSocket.OPEN
    ) {
      if (!options.forceProbe) {
        const idleAgeMs = Math.max(0, this.now() - conn.lastActivityAt);
        if (idleAgeMs < this.pingIntervalMs) {
          return true;
        }
      }
      const probeTimeoutMs = Math.min(2_000, Math.max(200, Math.floor(timeoutMs / 3)));
      const live = await this.probeConnectionLiveness(conn, probeTimeoutMs);
      if (live) {
        return true;
      }
      if (
        !this.stopped &&
        this.isCurrentGeneration(node, generation) &&
        this.active.get(node) === conn
      ) {
        await this.recycleStalledConnection(conn);
      }
    }
    const elapsedMs = Math.max(0, performance.now() - startedAt);
    const remaining = Math.max(0, timeoutMs - elapsedMs);
    if (remaining <= 0) return false;
    return this.waitForPeerReady(node, generation, remaining);
  }

  private probeConnectionLiveness(
    conn: ActivePeerConnection,
    probeTimeoutMs: number,
  ): Promise<boolean> {
    if (conn.livenessProbePromise) {
      return conn.livenessProbePromise;
    }
    const baselineActivityAt = conn.lastActivityAt;
    const baselineInboundSeq = conn.inboundFrameSeq;
    const probe = new Promise<boolean>((resolve) => {
      let settled = false;
      const finish = (live: boolean) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        conn.livenessProbeWaiters?.delete(onWake);
        if (conn.livenessProbePromise === probe) {
          conn.livenessProbePromise = undefined;
        }
        resolve(live);
      };
      const onWake = () => {
        if (conn.lastActivityAt > baselineActivityAt || conn.inboundFrameSeq > baselineInboundSeq) {
          finish(true);
          return;
        }
        if (this.active.get(conn.node) !== conn || conn.ws.readyState !== WebSocket.OPEN) {
          finish(false);
        }
      };
      const timer = setTimeout(() => {
        finish(conn.lastActivityAt > baselineActivityAt || conn.inboundFrameSeq > baselineInboundSeq);
      }, Math.max(50, probeTimeoutMs));
      timer.unref?.();
      conn.livenessProbeWaiters ??= new Set();
      conn.livenessProbeWaiters.add(onWake);
      this.sendFrame(conn.ws, { t: "peer.ping", ts: this.now() });
    });
    conn.livenessProbePromise = probe;
    return probe;
  }

  private async recycleStalledConnection(conn: ActivePeerConnection): Promise<void> {
    const { node, generation, direction } = conn;
    if (this.active.get(node) !== conn) return;
    this.active.delete(node);
    if (conn.lifecycleTrace) {
      conn.lifecycleTrace.localCloseCause ??= "liveness_probe_timeout";
    }
    this.logPeerLifecycle(conn.lifecycleTrace, "close", {
      code: 1006,
      wasActive: true,
      lastActivityAt: conn.lastActivityAt,
    });
    this.logAbnormalTeardown({
      peer: node,
      direction,
      reason: "liveness_probe_timeout",
      closeCode: 1006,
    });
    this.cleanupConnectionState(conn, "peer link stalled", { clearSharedPresence: true });
    try {
      conn.ws.terminate();
    } catch {
      // Ignore terminate errors on half-open sockets.
    }
    if (!this.stopped && this.isCurrentGeneration(node, generation)) {
      this.lastRosterDigestByPeer.delete(node);
      const updated = await this.markStatusBestEffort(node, generation, "disconnected", {
        lastError: "peer liveness probe timed out",
        resetRosterSync: true,
      });
      if (updated) this.notifyRosterChanged();
      if (
        this.stopped ||
        direction !== "outbound" ||
        !this.isCurrentGeneration(node, generation) ||
        this.active.get(node) ||
        this.dialOwners.get(node)
      ) {
        return;
      }
      const target = this.outboundTargets.get(node);
      if (!target || target.generation !== generation || target.direction !== "outbound") {
        return;
      }
      let stored: PeerLinkRow | undefined;
      try {
        stored = await getPeerLink(await this.getDb(), node);
      } catch {
        return;
      }
      if (
        this.stopped ||
        !this.isCurrentGeneration(node, generation) ||
        this.active.get(node) ||
        this.dialOwners.get(node) ||
        !stored ||
        stored.generation !== generation ||
        stored.direction !== "outbound" ||
        stored.approvalState === "refused"
      ) {
        return;
      }
      const latestTarget = this.outboundTargets.get(node);
      if (
        latestTarget &&
        latestTarget.generation === generation &&
        latestTarget.direction === "outbound"
      ) {
        this.clearReconnectTimer(node);
        this.dialOutbound(latestTarget);
      }
    }
  }

  onLinkApproved(listener: (node: string) => Promise<void> | void): () => void {
    this.approvalListeners.add(listener);
    return () => {
      this.approvalListeners.delete(listener);
    };
  }

  /** Retired compatibility hook; grants no longer drive peer messaging or roster visibility. */
  onGrantChanged(
    _listener: (event: {
      node: string;
      subjectKind: PeerGrantSubjectKind;
      subjectId: string;
    }) => Promise<void> | void,
  ): () => void {
    return () => {};
  }

  onLinkRenamed(
    listener: (event: { fromLabel: string; toLabel: string }) => void,
  ): () => void {
    this.renameListeners.add(listener);
    return () => {
      this.renameListeners.delete(listener);
    };
  }

  onLinkModeChanged(
    listener: (event: { node: string; mode: PeerLinkMode }) => Promise<void> | void,
  ): () => void {
    this.modeListeners.add(listener);
    return () => {
      this.modeListeners.delete(listener);
    };
  }

  getPendingModeUpgrade(node: string): {
    direction: "inbound" | "outbound";
    mode: "owner";
    requestedAt: number;
  } | null {
    const normalized = node.trim().toLowerCase();
    const pending = this.pendingModeRequests.get(normalized);
    if (!pending) return null;
    return {
      direction: pending.direction,
      mode: pending.mode,
      requestedAt: pending.requestedAt,
    };
  }

  registerActiveSessionPresence(key: string, presence: PeerActiveSessionPresence): void {
    this.activePresence.set(key, presence);
    this.changeBus.publish("peer-links");
  }

  unregisterActiveSessionPresence(key: string): void {
    if (this.activePresence.delete(key)) {
      this.changeBus.publish("peer-links");
    }
  }

  getActiveSessionPresence(filter?: {
    node?: string;
    agentId?: string;
    sessionId?: string;
  }): PeerActiveSessionPresence[] {
    const out: PeerActiveSessionPresence[] = [];
    for (const entry of this.activePresence.values()) {
      if (filter?.node && entry.peerNode !== filter.node) continue;
      if (filter?.agentId && entry.agentId !== filter.agentId) continue;
      if (filter?.sessionId && entry.sessionId !== filter.sessionId) continue;
      out.push(entry);
    }
    return out;
  }

  recordLastPrompter(agentId: string, sessionId: string, info: PeerLastPrompter): void {
    this.lastPrompters.set(`${agentId}:${sessionId}`, info);
  }

  getLastPrompter(agentId: string, sessionId: string): PeerLastPrompter | undefined {
    return this.lastPrompters.get(`${agentId}:${sessionId}`);
  }

  isPeerConnected(node: string): boolean {
    const conn = this.active.get(node);
    return Boolean(
      conn &&
      conn.ws.readyState === WebSocket.OPEN &&
      conn.handshakeComplete &&
      conn.approvalState === "approved" &&
      this.isCurrentGeneration(node, conn.generation),
    );
  }

  connectedPeers(): string[] {
    return [...this.active.entries()]
      .filter(
        ([node, conn]) =>
          conn.ws.readyState === WebSocket.OPEN &&
          conn.handshakeComplete &&
          conn.approvalState === "approved" &&
          this.isCurrentGeneration(node, conn.generation),
      )
      .map(([node]) => node);
  }

  currentLinkMode(node: string): PeerLinkMode | undefined {
    const normalized = node.trim().toLowerCase();
    return this.active.get(normalized)?.mode ?? this.outboundTargets.get(normalized)?.mode;
  }

  currentLinkGeneration(node: string): number | undefined {
    return this.linkGenerations.get(node);
  }

  async start(): Promise<void> {
    if (this.started) return;
    this.started = true;
    this.stopped = false;
    const db = await this.getDb();
    await expireLegacyPeerLinks(db, this.now());
    await approveConsumedPeerInviteLinks(db, this.now());
    await markAllPeerLinksDisconnected(db, this.now());

    // Watch local projection changes so connected peers receive live roster & presence updates.
    const schedule = () => this.scheduleLocalRosterBroadcast();
    this.unsubscribes.push(
      this.changeBus.subscribe("runtime-snapshots", schedule),
      this.changeBus.subscribe("fleet-roster", schedule),
    );

    // If relay listening is configured explicitly (URL via options/env) OR persisted from
    // prior onboarding with active inbound links/invites, initialize our persistent slot and
    // maintain the `listen` control socket to accept NAT-traversed E2E connections.
    if (this.explicitRelayUrl && this.relayUrl) {
      resolveRelayControlWsUrl(this.relayUrl);
      await this.ensureRelaySlot(db);
      this.connectRelayListener();
    } else if (!this.relayDisabledByEnv) {
      const toml = readPeerTomlConfig(this.nexusHome);
      if (toml.relayDisabled) {
        this.relayUrl = undefined;
        this.relaySource = "disabled";
      } else if (toml.relayUrl) {
        this.relayUrl = toml.relayUrl;
        this.relaySource = "toml";
        if (await hasActivePeerRelayNeeds(db, this.now())) {
          await this.ensureRelaySlot(db);
          this.connectRelayListener();
        }
      } else {
        const persisted = await getPeerRelayState(db);
        if (persisted?.relaySource === "disabled") {
          this.relayUrl = undefined;
          this.relaySource = "disabled";
        } else if (persisted?.relayUrl) {
          this.relayUrl = persisted.relayUrl;
          this.relaySource = persisted.relaySource ?? "catalog";
          if (await hasActivePeerRelayNeeds(db, this.now())) {
            await this.ensureRelaySlot(db);
            this.connectRelayListener();
          }
        } else if (persisted && (await hasActivePeerRelayNeeds(db, this.now()))) {
          const resolved = await this.resolveOrOnboardPeerRelay(db);
          if (resolved) {
            this.relayUrl = resolved.url;
            this.relaySource = resolved.source;
            await this.ensureRelaySlot(db);
            this.connectRelayListener();
          }
        }
      }
    }

    // Load durable link generations and reconnect every non-refused outbound link across restarts.
    const secrets = await listPeerLinkSecrets(db);
    for (const link of secrets) {
      this.linkGenerations.set(link.node, link.generation);
      if (link.approvalState === "refused") {
        continue;
      }
      if (!this.allowTalkMode && link.mode === "talk") {
        continue;
      }
      if (link.direction === "outbound" && link.url && link.tokenSecret) {
        this.outboundTargets.set(link.node, link);
        this.dialOutbound(link);
      }
    }

    // Watch for OS sleep/wake clock jumps so laptops resume outbound peer links and
    // relay listeners immediately rather than waiting behind stale sockets or backoff.
    this.lastSleepWakeTickAt = this.now();
    this.sleepWakeTimer = setInterval(() => {
      if (this.stopped) return;
      const now = this.now();
      const elapsed = now - this.lastSleepWakeTickAt;
      this.lastSleepWakeTickAt = now;
      if (elapsed > Math.max(20_000, this.sleepWakeCheckIntervalMs * 4)) {
        this.handleSystemWake();
      }
    }, this.sleepWakeCheckIntervalMs);
    this.sleepWakeTimer.unref?.();
  }

  /**
   * Recover outbound links and relay listener promptly after OS sleep/wake or network pause:
   * clears stale connecting sockets and backoff timers so dials retry immediately, and pings
   * open sockets to flush dead half-open TCP sessions quickly.
   */
  handleSystemWake(): void {
    if (this.stopped) return;
    for (const conn of this.active.values()) {
      if (conn.ws.readyState === WebSocket.OPEN) {
        this.sendFrame(conn.ws, { t: "peer.ping", ts: this.now() });
      }
    }
    for (const [node, target] of this.outboundTargets.entries()) {
      if (!this.allowTalkMode && target.mode === "talk") continue;
      if (!this.isCurrentGeneration(node, target.generation)) continue;
      const current = this.active.get(node);
      if (current?.generation === target.generation && current.ws.readyState === WebSocket.OPEN) {
        continue;
      }
      const wedgedDial = this.dialOwners.get(node);
      if (wedgedDial && wedgedDial.ws.readyState !== WebSocket.OPEN) {
        this.clearDialTimer(node);
        this.dialOwners.delete(node);
        this.pendingDialSockets.delete(wedgedDial.ws);
        try {
          wedgedDial.ws.terminate();
        } catch {
          /* ignore */
        }
      }
      this.clearReconnectTimer(node);
      this.reconnectAttempts.delete(node);
      this.dialOutbound(target);
    }
    if (this.isRelayListeningConfigured() && this.relaySlot) {
      if (!this.relayListenWs || this.relayListenWs.readyState !== WebSocket.OPEN) {
        if (this.relayListenWs && this.relayListenWs.readyState === WebSocket.CONNECTING) {
          const wedged = this.relayListenWs;
          this.relayListenWs = undefined;
          try {
            wedged.terminate();
          } catch {
            /* ignore */
          }
        }
        if (this.relayListenReconnectTimer) {
          clearTimeout(this.relayListenReconnectTimer);
          this.relayListenReconnectTimer = undefined;
        }
        this.relayListenAttempt = 0;
        this.connectRelayListener();
      } else {
        try {
          this.relayListenWs.ping();
        } catch {
          /* ignore */
        }
      }
    }
  }

  async stop(): Promise<void> {
    if (this.stopped) return;
    this.stopped = true;
    if (this.sleepWakeTimer) {
      clearInterval(this.sleepWakeTimer);
      this.sleepWakeTimer = undefined;
    }
    if (this.rosterDebounceTimer) {
      clearTimeout(this.rosterDebounceTimer);
      this.rosterDebounceTimer = undefined;
    }
    for (const unsubscribe of this.unsubscribes.splice(0)) {
      unsubscribe();
    }
    for (const timer of this.reconnectTimers.values()) {
      clearTimeout(timer);
    }
    this.reconnectTimers.clear();
    for (const timer of this.dialTimers.values()) {
      clearTimeout(timer);
    }
    this.dialTimers.clear();
    for (const timer of this.remoteRemovalRetryTimers.values()) {
      clearTimeout(timer);
    }
    this.remoteRemovalRetryTimers.clear();
    this.remoteRemovalRetryAttempts.clear();
    this.reconnectAttempts.clear();
    this.outboundTargets.clear();
    this.dialOwners.clear();
    this.lastRosterDigestByPeer.clear();

    if (this.relayListenReconnectTimer) {
      clearTimeout(this.relayListenReconnectTimer);
      this.relayListenReconnectTimer = undefined;
    }
    if (this.relayListenPingTimer) {
      clearInterval(this.relayListenPingTimer);
      this.relayListenPingTimer = undefined;
    }

    for (const abortFn of [...this.pendingRelayAbortFns]) {
      abortFn();
    }
    this.pendingRelayAbortFns.clear();
    this.pendingRelaySessions.clear();
    this.totalPreAuthBufferedBytes = 0;
    const closing: Promise<void>[] = [];
    if (this.relayListenWs) {
      const listenWs = this.relayListenWs;
      this.relayListenWs = undefined;
      closing.push(closeWebSocketQuietly(listenWs, 1001, "gateway shutdown"));
    }
    this.notifyRelayListenReady({ ok: false, error: "gateway shutdown" });
    for (const pendingWs of [...this.pendingRelayAccepts]) {
      this.pendingRelayAccepts.delete(pendingWs);
      closing.push(closeWebSocketQuietly(pendingWs, 1001, "gateway shutdown"));
    }
    for (const dialWs of [...this.pendingDialSockets]) {
      this.pendingDialSockets.delete(dialWs);
      closing.push(closeWebSocketQuietly(dialWs, 1001, "gateway shutdown"));
    }
    for (const [node, conn] of [...this.active.entries()]) {
      this.active.delete(node);
      if (conn.lifecycleTrace) conn.lifecycleTrace.localCloseCause ??= "gateway_shutdown";
      this.cleanupConnectionState(conn, "gateway shutdown");
      closing.push(closeWebSocketQuietly(conn.ws, 1001, "gateway shutdown"));
    }
    await Promise.allSettled(closing);
    await new Promise<void>((resolve) => this.wss.close(() => resolve()));

    try {
      const db = await this.getDb();
      await markAllPeerLinksDisconnected(db, this.now());
    } catch {
      // Best-effort during shutdown when DB may already be closing.
    }
  }

  async listLinks(): Promise<PeerLinkRow[]> {
    const db = await this.getDb();
    return listPeerLinks(db);
  }

  /**
   * Create a new inbound pairing slot for a remote node and return the one-time
   * pairing token. Only the SHA-256 hash is stored in SQLite. Insert-only: refuses
   * existing node names with 409 `node_name_conflict`. Use `rotateInboundLink` for
   * explicit generation-fenced token rotation.
   */
  async createInboundLink(
    node: string,
    explicitToken?: string,
    mode: PeerLinkMode = "owner",
    options: { label?: string } = {},
  ): Promise<{ link: PeerLinkRow; token: string }> {
    this.assertModeAllowed(mode);
    this.requireLocalNodeId();
    const normalized = node.trim().toLowerCase();
    if (!isValidNodeName(normalized)) {
      throw new PeerLinkError("invalid_node", `invalid peer node name: ${node}`, 400);
    }
    const requestedLabel = options.label?.trim().toLowerCase();
    if (requestedLabel !== undefined && !isValidNodeName(requestedLabel)) {
      throw new PeerLinkError("invalid_node", `invalid peer label: ${options.label}`, 400);
    }
    const localLabel = requestedLabel || normalized;
    const db = await this.getDb();
    if (localLabel === this.localNodeName) {
      const suggestedAlias = await suggestAvailableNodeAlias(db, localLabel, this.localNodeName);
      throw new PeerLinkError(
        "node_name_conflict",
        `peer node name "${localLabel}" conflicts with this node's own name; try renaming one node to "${suggestedAlias}"`,
        409,
        { conflictingNode: localLabel, reason: "local_node", suggestedAlias },
      );
    }
    const token = explicitToken?.trim() || generatePeerToken();
    if (token.length < 16) {
      throw new PeerLinkError(
        "invalid_token",
        "pairing token must be at least 16 characters",
        400,
      );
    }
    const existingLink = await getPeerLink(db, localLabel);
    if (existingLink) {
      const suggestedAlias = await suggestAvailableNodeAlias(db, localLabel, this.localNodeName);
      throw new PeerLinkError(
        "node_name_conflict",
        `peer link already exists for node "${localLabel}"; remove the existing link first or use alias "${suggestedAlias}"`,
        409,
        { conflictingNode: localLabel, reason: "existing_link", suggestedAlias },
      );
    }
    let link: PeerLinkRow;
    try {
      link = await insertPeerLink(db, {
        node: localLabel,
        wireNodeName: normalized,
        direction: "inbound",
        mode,
        approvalState: "approved",
        ownerAgentId: (await resolveLocalOwnerAgentId(db)) ?? undefined,
        token,
        now: this.now(),
        localNodeName: this.localNodeName,
      });
    } catch (error) {
      if (error instanceof PeerNodeNameConflictError) {
        throw new PeerLinkError("node_name_conflict", error.message, 409, {
          conflictingNode: error.node,
          reason: error.reason,
          suggestedAlias: error.suggestedAlias,
        });
      }
      throw error;
    }
    // Mutate in-memory state ONLY after the insert wins.
    this.cancelReconnect(link.node);
    this.outboundTargets.delete(link.node);
    this.lastRosterDigestByPeer.delete(link.node);
    this.linkGenerations.set(link.node, link.generation);
    this.notifyRosterChanged();
    return { link, token };
  }

  /**
   * Explicitly rotate the pairing token of an existing inbound peer link, fenced to its
   * exact `expectedGeneration` (and optional `mode`) so stale writers or unintended cross-peer
   * replacements fail closed without mutating the slot.
   */
  async rotateInboundLink(
    node: string,
    expectedGeneration: number,
    explicitToken?: string,
    mode?: PeerLinkMode,
  ): Promise<{ link: PeerLinkRow; token: string }> {
    if (mode !== undefined) {
      this.assertModeAllowed(mode);
    }
    const normalized = node.trim().toLowerCase();
    if (!isValidNodeName(normalized)) {
      throw new PeerLinkError("invalid_node", `invalid peer node name: ${node}`, 400);
    }
    if (!Number.isInteger(expectedGeneration) || expectedGeneration < 1) {
      throw new PeerLinkError("bad_request", "expectedGeneration must be a positive integer", 400);
    }
    const token = explicitToken?.trim() || generatePeerToken();
    if (token.length < 16) {
      throw new PeerLinkError(
        "invalid_token",
        "pairing token must be at least 16 characters",
        400,
      );
    }
    const db = await this.getDb();
    const rotated = await rotateInboundPeerLink(db, {
      node: normalized,
      expectedGeneration,
      mode,
      token,
      now: this.now(),
    });
    if (!rotated.ok) {
      if (rotated.reason === "needs_renewal") throw new PeerLinkError("link_needs_renewal", LINK_PROTOCOL_UPDATE_MESSAGE, 409);
      if (rotated.reason === "not_found") {
        throw new PeerLinkError("not_found", `peer link not found: ${normalized}`, 404);
      }
      if (rotated.reason === "not_inbound") {
        throw new PeerLinkError(
          "forbidden",
          `cannot rotate outbound link "${normalized}" as inbound`,
          403,
        );
      }
      if (rotated.reason === "mode_mismatch") {
        throw new PeerLinkError(
          "mode_conflict",
          `peer link "${normalized}" mode does not match requested rotation mode`,
          409,
        );
      }
      throw new PeerLinkError(
        "generation_conflict",
        `peer link "${normalized}" generation mismatch (expected ${expectedGeneration})`,
        409,
      );
    }
    // Fence old generation BEFORE closing the previous socket so its close callback is inert.
    this.cancelReconnect(normalized);
    this.outboundTargets.delete(normalized);
    this.lastRosterDigestByPeer.delete(normalized);
    this.linkGenerations.set(normalized, rotated.link.generation);
    const existing = this.active.get(normalized);
    if (existing) {
      this.active.delete(normalized);
      this.cleanupConnectionState(existing, "link rotated");
      void closeWebSocketQuietly(existing.ws, 1000, "link rotated");
    }
    this.notifyRosterChanged();
    return { link: rotated.link, token };
  }

  /**
   * Configure an outbound persistent link to a peer Gateway URL (direct LAN, Tailscale, or
   * future relay URL — identical identity & protocol) using its pairing/invite token, and
   * immediately begin connecting with automatic reconnect.
   */
  async addOutboundLink(
    node: string,
    rawUrl: string,
    token: string,
    mode: PeerLinkMode = "owner",
    options: {
      approvalState?: PeerLinkApprovalState;
      ownerName?: string;
      fingerprint?: string;
      expectedRemoteNodeId?: string;
      label?: string;
      autoDisambiguate?: boolean;
      visibility?: PeerVisibility;
    } = {},
  ): Promise<{ link: PeerLinkRow }> {
    this.assertModeAllowed(mode);
    const localNodeId = this.requireLocalNodeId();
    const normalized = node.trim().toLowerCase();
    if (!isValidNodeName(normalized)) {
      throw new PeerLinkError("invalid_node", `invalid peer node name: ${node}`, 400);
    }
    const requestedLabel = options.label?.trim().toLowerCase();
    if (requestedLabel !== undefined && !isValidNodeName(requestedLabel)) {
      throw new PeerLinkError("invalid_node", `invalid peer label: ${options.label}`, 400);
    }
    const localLabel = requestedLabel || normalized;
    const autoDisambiguate = options.autoDisambiguate === true && !requestedLabel;
    const expectedRemoteNodeId = options.expectedRemoteNodeId?.trim().toLowerCase() || undefined;
    if (expectedRemoteNodeId !== undefined && !isValidNodeUuid(expectedRemoteNodeId)) {
      throw new PeerLinkError("invalid_node_id", `invalid peer nodeId: ${options.expectedRemoteNodeId}`, 400);
    }
    if (expectedRemoteNodeId !== undefined && expectedRemoteNodeId === localNodeId) {
      throw new PeerLinkError(
        "node_id_conflict",
        `cannot link to this node's own nodeId (${expectedRemoteNodeId})`,
        409,
        { conflictingNodeId: expectedRemoteNodeId, reason: "local_node" },
      );
    }
    try {
      resolvePeerTransportTarget(rawUrl);
    } catch (error) {
      throw new PeerLinkError(
        "invalid_url",
        redactPeerText(error instanceof Error ? error.message : "invalid peer URL"),
        400,
      );
    }
    const cleanToken = token.trim();
    if (cleanToken.length < 16) {
      throw new PeerLinkError(
        "invalid_token",
        "pairing token must be at least 16 characters",
        400,
      );
    }
    const db = await this.getDb();
    if (!autoDisambiguate) {
      if (localLabel === this.localNodeName) {
        const suggestedAlias = await suggestAvailableNodeAlias(db, normalized, this.localNodeName);
        throw new PeerLinkError(
          "node_name_conflict",
          `peer node name "${localLabel}" conflicts with this node's own name; try renaming one node to "${suggestedAlias}"`,
          409,
          { conflictingNode: localLabel, reason: "local_node", suggestedAlias },
        );
      }
      const existingLink = await getPeerLink(db, localLabel);
      if (existingLink) {
        const suggestedAlias = await suggestAvailableNodeAlias(db, normalized, this.localNodeName);
        throw new PeerLinkError(
          "node_name_conflict",
          `peer link already exists for node "${localLabel}"; remove the existing link first or use alias "${suggestedAlias}"`,
          409,
          { conflictingNode: localLabel, reason: "existing_link", suggestedAlias },
        );
      }
    }
    let link: PeerLinkRow;
    try {
      link = await insertPeerLink(db, {
        node: localLabel,
        wireNodeName: normalized,
        autoDisambiguate,
        url: rawUrl.trim(),
        direction: "outbound",
        mode,
        approvalState: options.approvalState ?? "approved",
        ownerAgentId: (await resolveLocalOwnerAgentId(db)) ?? undefined,
        ownerName: options.ownerName,
        fingerprint: options.fingerprint,
        remoteNodeId: expectedRemoteNodeId,
        token: cleanToken,
        now: this.now(),
        localNodeName: this.localNodeName,
        localNodeId,
        ...(options.visibility ? { visibility: options.visibility } : {}),
      });
    } catch (error) {
      if (error instanceof PeerLinkRemovedError) {
        throw new PeerLinkError("peer_removed", error.message, 403);
      }
      if (error instanceof PeerNodeIdConflictError) {
        throw new PeerLinkError("node_id_conflict", error.message, 409, {
          conflictingNodeId: error.remoteNodeId,
          reason: error.reason,
          ...(error.existingNode ? { existingNode: error.existingNode } : {}),
        });
      }
      if (error instanceof PeerNodeNameConflictError) {
        throw new PeerLinkError("node_name_conflict", error.message, 409, {
          conflictingNode: error.node,
          reason: error.reason,
          suggestedAlias: error.suggestedAlias,
        });
      }
      throw error;
    }
    // Mutate in-memory state and dial ONLY after the insert wins.
    this.cancelReconnect(link.node);
    this.lastRosterDigestByPeer.delete(link.node);
    this.linkGenerations.set(link.node, link.generation);
    const existing = this.active.get(link.node);
    if (existing) {
      this.active.delete(link.node);
      this.cleanupConnectionState(existing, "link updated");
      void closeWebSocketQuietly(existing.ws, 1000, "link updated");
    }
    const secret: PeerLinkSecretRecord = {
      node: link.node,
      linkId: link.linkId,
      wireNodeName: link.wireNodeName,
      protocolVersion: link.protocolVersion,
      visibility: link.visibility,
      url: rawUrl.trim(),
      direction: "outbound",
      mode: link.mode,
      approvalState: link.approvalState,
      ownerName: link.ownerName,
      fingerprint: link.fingerprint,
      generation: link.generation,
      tokenHash: "",
      tokenSecret: cleanToken,
      status: "disconnected",
      rosterSynced: false,
      rosterRevision: 0,
      remoteNodeId: link.remoteNodeId,
    };
    this.outboundTargets.set(link.node, secret);
    if (!this.stopped) {
      this.dialOutbound(secret);
    }
    this.notifyRosterChanged();
    return { link };
  }

  /**
   * Create a single-use, expiring Talk-only (or Owner) invite token for another Nexus node.
   * Returns a portable `inviteCode` suitable for `nexus link accept <invite>` over any
   * reachable address (Tailscale, LAN, or future S7 relay).
   */
  async createInvite(input: {
    node?: string;
    mode?: PeerLinkMode;
    expiresInMs?: number;
    grants?: readonly PeerInviteGrantSpec[];
    publicUrl?: string;
    ownerName?: string;
    visibility?: string;
  }): Promise<{
    invite: PeerInviteRow;
    token: string;
    inviteCode?: string;
    transport?: "direct" | "relay";
    relayUrl?: string;
  }> {
    const mode: PeerLinkMode = input.mode ?? (this.allowTalkMode ? "talk" : "owner");
    this.assertModeAllowed(mode);
    const normalized = input.node?.trim().toLowerCase() || (mode === "talk" ? "*" : "");
    if (normalized !== "*" && !isValidNodeName(normalized)) {
      throw new PeerLinkError("invalid_node", `invalid peer node name: ${input.node ?? ""}`, 400);
    }
    this.requireLocalNodeId();
    if (input.grants?.length) {
      throw new PeerLinkError("peer_grants_retired", "peer invite grants have been retired", 410);
    }

    const ownerName = input.ownerName?.trim() || this.localOwnerName;
    const db = await this.getDb();
    let visibility;
    try { visibility = await resolveVisibilitySelection(input.visibility, await collectLocalAgentSnapshots(db)); }
    catch (error) {
      if (error instanceof InvalidVisibility) throw new PeerLinkError("invalid_visibility", error.message, 400);
      throw error;
    }
    if (normalized !== "*") {
      if (normalized === this.localNodeName) {
        const suggestedAlias = await suggestAvailableNodeAlias(db, normalized, this.localNodeName);
        throw new PeerLinkError(
          "node_name_conflict",
          `peer node name "${normalized}" conflicts with this node's own name; try "${suggestedAlias}"`,
          409,
          { conflictingNode: normalized, reason: "local_node", suggestedAlias },
        );
      }
      const existingLink = await getPeerLink(db, normalized);
      if (existingLink) {
        const suggestedAlias = await suggestAvailableNodeAlias(db, normalized, this.localNodeName);
        throw new PeerLinkError(
          "node_name_conflict",
          `peer link already exists for node "${normalized}"; remove the existing link first or use alias "${suggestedAlias}"`,
          409,
          { conflictingNode: normalized, reason: "existing_link", suggestedAlias },
        );
      }
    }

    const callerPublicUrl = input.publicUrl?.trim();
    let advertiseUrl = callerPublicUrl;
    let transport: "direct" | "relay" | undefined = callerPublicUrl ? "direct" : undefined;
    let usedRelayUrl: string | undefined;

    if (!advertiseUrl && this.explicitRelayUrl && this.relayUrl) {
      const slot = await this.ensureRelaySlot(db);
      if (!this.stopped) {
        this.connectRelayListener();
      }
      advertiseUrl = formatRelayInviteUrl(this.relayUrl, slot);
      transport = "relay";
      usedRelayUrl = this.relayUrl;
    }
    if (!advertiseUrl && this.publicUrl) {
      advertiseUrl = this.publicUrl;
      transport = "direct";
    }
    if (!advertiseUrl) {
      const resolved = await this.resolveOrOnboardPeerRelay(db);
      if (!resolved) {
        throw new PeerLinkError(
          "relay_not_configured",
          "No public address or peer relay is configured. Set a relay with 'nexus link relay <url>' or pass '--public-url <url>'.",
          503,
        );
      }
      this.relayUrl = resolved.url;
      this.relaySource = resolved.source;
      const slot = await this.ensureRelaySlot(db);
      await this.ensureRelayListenerReady();
      advertiseUrl = formatRelayInviteUrl(this.relayUrl, slot);
      transport = "relay";
      usedRelayUrl = this.relayUrl;
    }

    let invite: PeerInviteRow;
    let token: string;
    try {
      ({ invite, token } = await createPeerInvite(db, {
        node: normalized,
        mode,
        ownerAgentId: (await resolveLocalOwnerAgentId(db)) ?? undefined,
        ownerName,
        visibility,
        expiresInMs: input.expiresInMs,
        now: this.now(),
      }));
    } catch (error) {
      const msg = error instanceof Error ? error.message : String(error);
      if (msg.startsWith("thread not found:")) {
        throw new PeerLinkError("not_found", msg, 404);
      }
      throw error;
    }
    const inviteCode = advertiseUrl
      ? encodePeerInviteCode({
          v: PEER_PROTOCOL_VERSION,
          linkProtocolVersion: LINK_PROTOCOL_VERSION,
          node: this.localNodeName,
          nodeId: this.localNodeId,
          url: advertiseUrl,
          token,
          mode: invite.mode,
          owner: ownerName,
          fingerprint: this.localFingerprint,
          expiresAt: invite.expiresAt,
        })
      : undefined;
    return {
      invite,
      token,
      ...(inviteCode ? { inviteCode } : {}),
      ...(transport ? { transport } : {}),
      ...(usedRelayUrl ? { relayUrl: usedRelayUrl } : {}),
    };
  }

  /** Inspect this node's active peer relay setting, connection state, and available relay catalog. */
  async getRelayConfig(): Promise<{
    relayUrl: string | null;
    source: "env" | "toml" | "catalog" | "user" | "disabled" | "unset";
    connected: boolean;
    authMode: "token" | "node-identity" | "none";
    lastError: string | null;
    publicUrl: string | null;
    catalog: RelayCatalogEntry[];
  }> {
    const db = await this.getDb();
    const catalog = loadRelayCatalog({
      nexusHome: this.nexusHome,
      catalogPath: this.relayCatalogPath,
    });
    let effectiveUrl = this.relayUrl ?? null;
    let effectiveSource = this.relaySource;
    if (!this.explicitRelayUrl && !this.relayDisabledByEnv) {
      const toml = readPeerTomlConfig(this.nexusHome);
      if (toml.relayDisabled) {
        effectiveUrl = null;
        effectiveSource = "disabled";
      } else if (toml.relayUrl) {
        effectiveUrl = toml.relayUrl;
        effectiveSource = "toml";
      } else {
        const persisted = await getPeerRelayState(db);
        if (persisted?.relaySource === "disabled") {
          effectiveUrl = null;
          effectiveSource = "disabled";
        } else if (persisted?.relayUrl) {
          effectiveUrl = persisted.relayUrl;
          effectiveSource = persisted.relaySource ?? "catalog";
        }
      }
    }
    const connected = Boolean(
      this.relayListenWs && this.relayListenWs.readyState === WebSocket.OPEN,
    );
    const authMode: "token" | "node-identity" | "none" = !effectiveUrl
      ? "none"
      : this.relayToken
        ? "token"
        : "node-identity";
    return {
      relayUrl: effectiveUrl,
      source: effectiveSource,
      connected,
      authMode,
      lastError: this.lastRelayError,
      publicUrl: this.publicUrl ?? null,
      catalog: catalog?.relays ?? [],
    };
  }

  /**
   * Update this node's persisted peer relay setting without restarting the Gateway.
   * Supports setting a custom/self-hosted URL, disabling (`disabled: true` or `"off"`), or
   * resetting (`reset: true`) back to first-use catalog onboarding.
   */
  async updateRelayConfig(input: {
    relayUrl?: string | null;
    disabled?: boolean;
    reset?: boolean;
  }): Promise<Awaited<ReturnType<PeerLinkManager["getRelayConfig"]>>> {
    if (this.explicitRelayUrl || this.relayDisabledByEnv) {
      throw new PeerLinkError(
        "relay_env_override",
        "Peer relay is overridden by NEXUS_PEER_RELAY_URL in the Gateway environment. Unset NEXUS_PEER_RELAY_URL to manage it here.",
        409,
      );
    }
    const db = await this.getDb();
    if (input.reset === true) {
      await clearPeerRelaySetting(db);
      this.teardownRelayListener();
      this.relayUrl = undefined;
      this.relaySource = "unset";
      this.lastRelayError = null;
      return this.getRelayConfig();
    }
    if (
      input.disabled === true ||
      input.relayUrl === null ||
      (typeof input.relayUrl === "string" &&
        (!input.relayUrl.trim() || isRelayDisableSentinel(input.relayUrl)))
    ) {
      await setPeerRelaySetting(db, {
        relayUrl: null,
        relaySource: "disabled",
        now: this.now(),
      });
      this.teardownRelayListener();
      this.relayUrl = undefined;
      this.relaySource = "disabled";
      this.lastRelayError = null;
      return this.getRelayConfig();
    }
    if (typeof input.relayUrl !== "string") {
      throw new PeerLinkError("bad_request", "relayUrl, disabled, or reset is required", 400);
    }
    let normalized: string;
    try {
      normalized = normalizePeerRelayBaseUrl(input.relayUrl);
    } catch (error) {
      throw new PeerLinkError(
        "invalid_url",
        error instanceof Error ? error.message : "invalid peer relay URL",
        400,
      );
    }
    await setPeerRelaySetting(db, {
      relayUrl: normalized,
      relaySource: "user",
      now: this.now(),
    });
    this.teardownRelayListener();
    this.relayUrl = normalized;
    this.relaySource = "user";
    this.lastRelayError = null;
    if (!this.stopped && (await hasActivePeerRelayNeeds(db, this.now()))) {
      await this.ensureRelaySlot(db);
      this.connectRelayListener();
    }
    return this.getRelayConfig();
  }

  async listInvites(): Promise<
    Array<PeerInviteRow & { timeLeftMs: number; status: "active" | "expired" | "used" | "revoked" }>
  > {
    const db = await this.getDb();
    const now = this.now();
    const rows = await listPeerInvites(db);
    return rows.map((inv) => {
      const status: "active" | "expired" | "used" | "revoked" =
        inv.revokedAt !== undefined
          ? "revoked"
          : inv.consumedAt !== undefined
            ? "used"
            : inv.expiresAt <= now
              ? "expired"
              : "active";
      return {
        ...inv,
        timeLeftMs: status === "active" ? Math.max(0, inv.expiresAt - now) : 0,
        status,
      };
    });
  }

  /** Local link configuration only. Visibility neither creates grants nor changes link mode. */
  async setVisibility(node: string, raw: string): Promise<PeerLinkRow> {
    const normalized = node.trim().toLowerCase();
    const db = await this.getDb();
    const existing = await getPeerLink(db, normalized);
    if (!existing) throw new PeerLinkError("not_found", "peer link not found", 404);
    if (!isCompatibleLinkProtocol(existing.protocolVersion)) throw new PeerLinkError("link_needs_renewal", LINK_PROTOCOL_UPDATE_MESSAGE, 409);
    let visibility;
    try { visibility = await resolveVisibilitySelection(raw, await collectLocalAgentSnapshots(db)); }
    catch (error) {
      if (error instanceof InvalidVisibility) throw new PeerLinkError("invalid_visibility", error.message, 400);
      throw error;
    }
    const link = await setPeerVisibility(db, normalized, visibility, this.now());
    if (!link) throw new PeerLinkError("not_found", "peer link not found", 404);
    this.visibilityRevision++;
    this.lastRosterDigestByPeer.delete(normalized);
    await this.syncLocalRosterNow(true);
    this.notifyRosterChanged();
    return link;
  }

  /**
   * Add to or remove from an explicit visibility list atomically. Removing from `all` is refused:
   * the stored model has no "all except", and a snapshot would stop sharing new agents.
   */
  async changeVisibility(node: string, input: { add?: string; remove?: string }): Promise<{
    link: PeerLinkRow;
    change: { added: VisibilityEntry[]; removed: VisibilityEntry[]; unchanged: VisibilityEntry[]; warnings: string[] };
  }> {
    const normalized = node.trim().toLowerCase();
    const db = await this.getDb();
    const existing = await getPeerLink(db, normalized);
    if (!existing) throw new PeerLinkError("not_found", "peer link not found", 404);
    if (!isCompatibleLinkProtocol(existing.protocolVersion)) throw new PeerLinkError("link_needs_renewal", LINK_PROTOCOL_UPDATE_MESSAGE, 409);
    const agents = await collectLocalAgentSnapshots(db);
    let updated;
    try {
      const delta = await resolveVisibilityDelta(input.add, input.remove, agents);
      updated = await updatePeerVisibility(db, normalized, current => applyVisibilityDelta(current, delta, normalized), this.now());
    } catch (error) {
      if (error instanceof InvalidVisibility) throw new PeerLinkError("invalid_visibility", error.message, 400);
      if (error instanceof VisibilityIsAll) throw new PeerLinkError(error.code, error.message, error.status);
      throw error;
    }
    if (!updated) throw new PeerLinkError("not_found", "peer link not found", 404);
    const { link, result } = updated;
    if (result.added.length || result.removed.length) {
      this.visibilityRevision++;
      this.lastRosterDigestByPeer.delete(normalized);
      await this.syncLocalRosterNow(true);
      this.notifyRosterChanged();
    }
    // A removed agent stays visible while a remaining group still contains it.
    const names = new Map(agents.map(agent => [agent.agentId, agent.name]));
    const warnings: string[] = [];
    const removedIds = result.removed.flatMap(entry => entry.kind === "agent" ? [entry.agentId] : []);
    if (removedIds.length && result.next.mode === "selected") {
      for (const group of result.next.groups ?? []) {
        const members = await resolvePeerVisibilityGroup(group).catch(() => ({ exists: false, agentIds: [] as string[] }));
        for (const id of removedIds) {
          if (members.exists && members.agentIds.includes(id)) warnings.push(`${names.get(id) ?? id} is still visible via group ${group}`);
        }
      }
    }
    const named = (entries: VisibilityEntry[]) => entries.map(entry =>
      entry.kind === "agent" && names.has(entry.agentId) ? { ...entry, name: names.get(entry.agentId) } : entry);
    return { link, change: { added: named(result.added), removed: named(result.removed), unchanged: named(result.unchanged), warnings } };
  }

  /** Hidden agents are indistinguishable from missing recipients to the requesting peer. */
  async isAgentVisibleToPeer(node: string, agentId: string): Promise<boolean> {
    return (await this.visibleAgentIds(node)).has(agentId);
  }

  /** Take a single visibility snapshot for a bounded page of status values. */
  async visibleAgentIds(node: string): Promise<Set<string>> {
    const db = await this.getDb();
    const revision = this.visibilityRevision;
    const link = await getPeerLink(db, node);
    if (!link || !isCompatibleLinkProtocol(link.protocolVersion) || link.approvalState !== "approved") return new Set();
    const visible = await filterVisiblePeerAgents(await getPeerVisibility(db, node), await collectLocalAgentSnapshots(db));
    return new Set(revision === this.visibilityRevision ? visible.map(agent => agent.agentId) : []);
  }

  async revokeInvite(inviteId: string): Promise<boolean> {
    const db = await this.getDb();
    return revokePeerInvite(db, inviteId.trim(), this.now());
  }

  /**
   * Read-only inspection on the inviter side (backs `POST /api/v1/peer/invite-preview`).
   * NEVER consumes the single-use invite token.
   */
  async inspectInviteToken(token: string, linkProtocolVersion?: unknown): Promise<
    PeerInviteInspection & { machine: string; nodeId: string; owner: string; fingerprint: string; linkProtocolVersion: number }
  > {
    if (!isCompatibleLinkProtocol(linkProtocolVersion)) throw new PeerLinkError("link_protocol_upgrade_required", LINK_PROTOCOL_UPDATE_MESSAGE, 426);
    const db = await this.getDb();
    const res = await inspectInboundPeerInvite(db, token, this.now());
    return {
      ...res,
      machine: this.localNodeName,
      nodeId: this.localNodeId,
      owner: res.ownerName ?? this.localOwnerName,
      fingerprint: this.localFingerprint,
      linkProtocolVersion: LINK_PROTOCOL_VERSION,
    };
  }

  /**
   * Preview a pasted invite code BEFORE accepting/committing (returns machine, owner, mode,
   * fingerprint, expiry, and live status when reachable). Produces distinct machine-readable
   * error codes for malformed (`invite_malformed`), expired (`invite_expired`), already-used
   * (`invite_used`), and refused (`invite_refused`) invites.
   */
  async previewInvite(input: {
    inviteCode: string;
    probeRemote?: boolean;
  }): Promise<PeerInvitePreviewResult> {
    const decoded = decodePeerInviteCode(input.inviteCode);
    if (!decoded) {
      throw new PeerLinkError(
        "invite_malformed",
        "This invitation code is incomplete or wrong. Copy the full code again.",
        400,
      );
    }
    if (!isCompatibleLinkProtocol(decoded.linkProtocolVersion)) throw new PeerLinkError("link_protocol_upgrade_required", LINK_PROTOCOL_UPDATE_MESSAGE, 426);
    const now = this.now();
    if (decoded.expiresAt !== undefined && decoded.expiresAt <= now) {
      throw new PeerLinkError(
        "invite_expired",
        "This invitation has expired. Ask the other computer for a new invitation.",
        410,
      );
    }
    let owner = decoded.owner;
    let fingerprint = decoded.fingerprint;
    let mode = decoded.mode;
    let expiresAt = decoded.expiresAt;
    let timeLeftMs = expiresAt !== undefined ? Math.max(0, expiresAt - now) : undefined;

    if (input.probeRemote !== false && !isRelayPeerUrl(decoded.url)) {
      let previewUrl: string;
      try {
        const base = new URL(decoded.url.trim());
        if (base.protocol === "ws:") base.protocol = "http:";
        if (base.protocol === "wss:") base.protocol = "https:";
        const cleanPath = base.pathname.replace(/\/api\/v1\/peer\/ws\/?$/, "").replace(/\/+$/, "");
        base.pathname = `${cleanPath}/api/v1/peer/invite-preview`;
        base.search = "";
        previewUrl = base.toString();
      } catch {
        throw new PeerLinkError("invite_malformed", "peer invite contains an invalid URL", 400);
      }
      const controller = new AbortController();
      const timer = setTimeout(() => controller.abort(), 4_000);
      try {
        const res = await fetch(previewUrl, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ token: decoded.token, linkProtocolVersion: LINK_PROTOCOL_VERSION }),
          signal: controller.signal,
        });
        const data = (await res.json().catch(() => null)) as Record<string, unknown> | null;
        if (res.status === 426) throw new PeerLinkError("link_protocol_upgrade_required", LINK_PROTOCOL_UPDATE_MESSAGE, 426);
        if (!res.ok) throw new PeerLinkError(res.status === 400 ? "invite_malformed" : "invite_refused",
          "peer invite preview was refused", res.status >= 400 && res.status < 500 ? res.status : 503);
        if (!isCompatibleLinkProtocol(data?.linkProtocolVersion)) throw new PeerLinkError("link_protocol_upgrade_required", LINK_PROTOCOL_UPDATE_MESSAGE, 426);
        const status = typeof data?.status === "string" ? data.status : undefined;
        if (status === "expired") {
          throw new PeerLinkError(
            "invite_expired",
            "This invitation has expired. Ask the other computer for a new invitation.",
            410,
          );
        }
        if (status === "used") {
          throw new PeerLinkError(
            "invite_used",
            "This invitation has already been used. Ask the other computer for a new invitation.",
            409,
          );
        }
        if (status === "refused") {
          throw new PeerLinkError(
            "invite_refused",
            "This invitation was revoked or refused. Ask the other computer for a new invitation.",
            403,
          );
        }
        if (status === "invalid" || (!res.ok && res.status === 400)) {
          throw new PeerLinkError(
            "invite_malformed",
            "This invitation code is not valid for this computer.",
            400,
          );
        }
        if (status === "valid") {
          if (typeof data?.owner === "string" && data.owner.trim()) owner = data.owner.trim();
          if (typeof data?.fingerprint === "string" && data.fingerprint.trim()) {
            fingerprint = data.fingerprint.trim();
          }
          if (data?.mode === "owner" || data?.mode === "talk") mode = data.mode;
          if (typeof data?.expiresAt === "number" && Number.isFinite(data.expiresAt)) {
            expiresAt = data.expiresAt;
            timeLeftMs = Math.max(0, expiresAt - now);
          }
        }
      } catch (error) {
        if (error instanceof PeerLinkError) throw error;
        throw new PeerLinkError(
          "peer_unreachable",
          `could not reach ${decoded.node} to verify invite`,
          503,
        );
      } finally {
        clearTimeout(timer);
      }
    }

    return {
      machine: decoded.node,
      ...(decoded.nodeId ? { nodeId: decoded.nodeId } : {}),
      ...(owner ? { owner } : {}),
      mode,
      ...(fingerprint ? { fingerprint } : {}),
      url: redactPeerUrl(decoded.url),
      ...(expiresAt !== undefined ? { expiresAt } : {}),
      ...(timeLeftMs !== undefined ? { timeLeftMs } : {}),
      status: "valid",
    };
  }

  /** Accept a portable invite code (or explicit `{ node, url, token }`) and connect outbound. */
  async acceptInvite(input: {
    inviteCode?: string;
    node?: string;
    label?: string;
    url?: string;
    token?: string;
    mode?: PeerLinkMode;
    visibility?: string;
  }): Promise<{ link: PeerLinkRow }> {
    let node = input.node?.trim().toLowerCase();
    const label = input.label?.trim().toLowerCase() || undefined;
    let url = input.url?.trim();
    let token = input.token?.trim();
    let mode: PeerLinkMode = input.mode ?? (this.allowTalkMode ? "talk" : "owner");
    let ownerName: string | undefined;
    let fingerprint: string | undefined;
    let expectedRemoteNodeId: string | undefined;
    const localNodeId = this.requireLocalNodeId();

    if (input.inviteCode) {
      const decoded = decodePeerInviteCode(input.inviteCode);
      if (!decoded) {
        throw new PeerLinkError(
          "invite_malformed",
          "This invitation code is incomplete or wrong. Copy the full code again.",
          400,
        );
      }
      if (!isCompatibleLinkProtocol(decoded.linkProtocolVersion)) throw new PeerLinkError("link_protocol_upgrade_required", LINK_PROTOCOL_UPDATE_MESSAGE, 426);
      if (decoded.expiresAt !== undefined && decoded.expiresAt <= this.now()) {
        throw new PeerLinkError(
          "invite_expired",
          "This invitation has expired. Ask the other computer for a new invitation.",
          410,
        );
      }
      node = decoded.node;
      url = url || decoded.url;
      token = token || decoded.token;
      mode = input.mode ?? decoded.mode;
      ownerName = decoded.owner;
      fingerprint = decoded.fingerprint;
      expectedRemoteNodeId = decoded.nodeId;
    }

    if (expectedRemoteNodeId && expectedRemoteNodeId === localNodeId) {
      throw new PeerLinkError(
        "node_id_conflict",
        `cannot accept invite from this node's own nodeId (${expectedRemoteNodeId})`,
        409,
        { conflictingNodeId: expectedRemoteNodeId, reason: "local_node" },
      );
    }

    if (!node || !url || !token) {
      throw new PeerLinkError(
        "bad_request",
        "accepting an invite requires inviteCode or node, url, and token",
        400,
      );
    }
    let visibility: PeerVisibility | undefined;
    if (input.visibility !== undefined) {
      const db = await this.getDb();
      try {
        visibility = await resolveVisibilitySelection(input.visibility, await collectLocalAgentSnapshots(db));
      } catch (error) {
        if (error instanceof InvalidVisibility) {
          throw new PeerLinkError("invalid_visibility", error.message, 400);
        }
        throw error;
      }
    }
    return this.addOutboundLink(node, url, token, mode, {
      approvalState: input.inviteCode || mode === "owner" ? "approved" : "pending",
      ownerName,
      fingerprint,
      expectedRemoteNodeId,
      ...(visibility ? { visibility } : {}),
      ...(label ? { label } : { autoDisambiguate: true }),
    });
  }

  /** Approve an explicitly pending inbound peer link. */
  async approveLink(node: string): Promise<PeerLinkRow> {
    const normalized = node.trim().toLowerCase();
    const db = await this.getDb();
    const existing = await getPeerLink(db, normalized);
    if (!existing) {
      throw new PeerLinkError("not_found", `peer link not found: ${normalized}`, 404);
    }
    if (!isCompatibleLinkProtocol(existing.protocolVersion)) throw new PeerLinkError("link_needs_renewal", LINK_PROTOCOL_UPDATE_MESSAGE, 409);
    this.assertModeAllowed(existing.mode);
    if (existing.direction !== "inbound") {
      throw new PeerLinkError(
        "forbidden",
        `only the inviting host can approve pending link ${normalized}`,
        403,
      );
    }
    if (existing.approvalState === "refused") {
      throw new PeerLinkError(
        "link_refused",
        `peer link ${normalized} was refused and cannot be approved; create a new invite`,
        409,
      );
    }
    const updated = await setPeerLinkApproval(db, normalized, "approved", {
      expectedGeneration: existing.generation,
      now: this.now(),
    });
    if (!updated) {
      throw new PeerLinkError("conflict", `peer link ${normalized} changed during approval`, 409);
    }
    const conn = this.active.get(normalized);
    if (conn && conn.generation === updated.generation) {
      conn.approvalState = "approved";
      const ownerEmail = await this.sharedOwnerEmail();
      this.sendFrame(conn.ws, {
        t: "peer.approval",
        state: "approved",
        ownerName: this.localOwnerName,
        ...(ownerEmail ? { ownerEmail } : {}),
      });
      this.lastRosterDigestByPeer.delete(normalized);
      await this.pushLocalRosterTo(conn);
      this.notifyPeerConnected(normalized);
    }
    await this.notifyLinkApproved(normalized);
    this.notifyRosterChanged();
    return updated;
  }

  /** Refuse a pending or active peer link and close its current socket. */
  async refuseLink(node: string): Promise<PeerLinkRow> {
    const normalized = node.trim().toLowerCase();
    const db = await this.getDb();
    const existing = await getPeerLink(db, normalized);
    if (!existing) {
      throw new PeerLinkError("not_found", `peer link not found: ${normalized}`, 404);
    }
    const ts = this.now();
    const updated = await setPeerLinkApproval(db, normalized, "refused", {
      expectedGeneration: existing.generation,
      now: ts,
    });
    if (!updated) {
      throw new PeerLinkError("conflict", `peer link ${normalized} changed during refusal`, 409);
    }
    this.cancelReconnect(normalized);
    this.outboundTargets.delete(normalized);
    this.lastRosterDigestByPeer.delete(normalized);
    const conn = this.active.get(normalized);
    if (conn) {
      conn.approvalState = "refused";
      if (existing.direction === "inbound") {
        const ownerEmail = await this.sharedOwnerEmail();
        this.sendFrame(conn.ws, {
          t: "peer.approval",
          state: "refused",
          ownerName: this.localOwnerName,
          ...(ownerEmail ? { ownerEmail } : {}),
        });
      }
      this.active.delete(normalized);
      this.cleanupConnectionState(conn, "link refused");
      void closeWebSocketQuietly(conn.ws, 1008, "link refused");
    }
    await setPeerLinkStatus(db, normalized, "disconnected", {
      lastError: null,
      resetRosterSync: true,
      expectedGeneration: existing.generation,
      now: ts,
    });
    await recordPeerLinkDisconnectedAt(db, normalized, {
      expectedGeneration: existing.generation,
      now: ts,
    });
    this.notifyRosterChanged();
    return (await getPeerLink(db, normalized)) ?? { ...updated, status: "disconnected", rosterSynced: false };
  }

  /** Retired compatibility APIs. Historical grant rows have no messaging authority. */
  async grantPeerAccess(
    _node: string,
    _subjectKind: PeerGrantSubjectKind,
    _subjectId: string,
    _capabilities?: readonly PeerGrantCapability[],
  ): Promise<PeerGrantRow> {
    throw new PeerLinkError("peer_grants_retired", "peer grants have been retired", 410);
  }

  async revokeAllPeerAccess(_node: string): Promise<number> {
    throw new PeerLinkError("peer_grants_retired", "peer grants have been retired", 410);
  }

  async revokePeerAccess(
    _node: string,
    _subjectKind: PeerGrantSubjectKind,
    _subjectId: string,
  ): Promise<boolean> {
    throw new PeerLinkError("peer_grants_retired", "peer grants have been retired", 410);
  }

  async listGrants(_node?: string): Promise<PeerGrantRow[]> {
    throw new PeerLinkError("peer_grants_retired", "peer grants have been retired", 410);
  }

  async renameLink(fromLabel: string, toLabel: string): Promise<PeerLinkRow> {
    const cleanFrom = fromLabel.trim().toLowerCase();
    const cleanTo = toLabel.trim().toLowerCase();
    if (!isValidNodeName(cleanFrom)) {
      throw new PeerLinkError("invalid_node", `invalid peer node name: ${fromLabel}`, 400);
    }
    if (!isValidNodeName(cleanTo)) {
      throw new PeerLinkError("invalid_node", `invalid peer node label: ${toLabel}`, 400);
    }
    const db = await this.getDb();
    let result: Awaited<ReturnType<typeof renamePeerLink>>;
    try {
      result = await renamePeerLink(db, {
        fromLabel: cleanFrom,
        toLabel: cleanTo,
        localNodeName: this.localNodeName,
        now: this.now(),
      });
    } catch (error) {
      if (error instanceof PeerNodeNameConflictError) {
        throw new PeerLinkError("node_name_conflict", error.message, 409, {
          conflictingNode: error.node,
          reason: error.reason,
          suggestedAlias: error.suggestedAlias,
        });
      }
      throw error;
    }
    if (!result.ok) {
      throw new PeerLinkError("not_found", `peer link not found: ${cleanFrom}`, 404);
    }

    if (cleanFrom !== cleanTo) {
      this.visibilityRevision++;
      const gen = this.linkGenerations.get(cleanFrom) ?? result.link.generation;
      this.linkGenerations.delete(cleanFrom);
      this.linkGenerations.set(cleanTo, gen);

      const digest = this.lastRosterDigestByPeer.get(cleanFrom);
      this.lastRosterDigestByPeer.delete(cleanFrom);
      if (digest !== undefined) {
        this.lastRosterDigestByPeer.set(cleanTo, digest);
      }

      const conn = this.active.get(cleanFrom);
      if (conn) {
        this.active.delete(cleanFrom);
        conn.node = cleanTo;
        conn.wireNodeName = result.link.wireNodeName;
        this.active.set(cleanTo, conn);
      }

      const target = this.outboundTargets.get(cleanFrom);
      if (target) {
        this.outboundTargets.delete(cleanFrom);
        target.node = cleanTo;
        target.wireNodeName = result.link.wireNodeName;
        this.outboundTargets.set(cleanTo, target);
      }

      const hadTimer = this.reconnectTimers.has(cleanFrom);
      // Pending handshakes captured the old label. Retire them rather than letting a
      // late completion replace the renamed, already-owned live connection.
      const pendingDial = this.dialOwners.get(cleanFrom);
      if (pendingDial) {
        this.clearDialTimer(cleanFrom);
        this.dialOwners.delete(cleanFrom);
        void closeWebSocketQuietly(pendingDial.ws, 1000, "link renamed");
      }
      const attempts = this.reconnectAttempts.get(cleanFrom);
      this.clearReconnectTimer(cleanFrom);
      this.reconnectAttempts.delete(cleanFrom);
      if (attempts !== undefined) {
        this.reconnectAttempts.set(cleanTo, attempts);
      }
      if ((hadTimer || pendingDial) && !this.stopped) {
        this.scheduleReconnect(cleanTo, gen);
      }

      for (const entry of this.activePresence.values()) {
        if (entry.peerNode === cleanFrom) {
          entry.peerNode = cleanTo;
        }
      }
      const pendingMode = this.pendingModeRequests.get(cleanFrom);
      if (pendingMode) {
        this.pendingModeRequests.delete(cleanFrom);
        this.pendingModeRequests.set(cleanTo, pendingMode);
      }
      for (const listener of [...this.renameListeners]) {
        try {
          listener({ fromLabel: cleanFrom, toLabel: cleanTo });
        } catch {
          // Rename listener errors must never break rename.
        }
      }
    }

    this.notifyRosterChanged();
    return result.link;
  }

  /**
   * Switch an approved peer link between `"owner"` and `"talk"` in place without removing
   * the link or losing history.
   * - Downgrading (`owner` -> `talk`) applies immediately locally and notifies the peer.
   * - Upgrading (`talk` -> `owner`) requires mutual consent: the first side sends a request
   *   (`status: "pending"`); the peer accepts by calling `setLinkMode(peer, "owner")`
   *   (`status: "applied"`) or declines by calling `setLinkMode(peer, "talk")` (`status: "declined"`).
   */
  async setLinkMode(
    node: string,
    targetMode: PeerLinkMode,
  ): Promise<{
    link: PeerLinkRow;
    status: "applied" | "pending" | "declined";
    pendingModeUpgrade: { direction: "inbound" | "outbound"; mode: "owner"; requestedAt: number } | null;
  }> {
    const normalized = node.trim().toLowerCase();
    if (!normalized) {
      throw new PeerLinkError("invalid_node", "peer node name is required", 400);
    }
    const db = await this.getDb();
    const existing = await getPeerLink(db, normalized);
    if (!existing) {
      throw new PeerLinkError("not_found", `peer link not found: ${normalized}`, 404);
    }
    if (existing.approvalState !== "approved" || !existing.linkId) {
      throw new PeerLinkError(
        "forbidden",
        "link mode can only be changed after both computers approve the link",
        403,
      );
    }
    if (targetMode === "talk") {
      this.assertModeAllowed("talk");
      const pending = this.pendingModeRequests.get(normalized);
      const conn = this.active.get(normalized);
      // Declining an inbound upgrade request leaves the link in talk mode without altering DB.
      if (existing.mode === "talk" && pending?.direction === "inbound") {
        this.pendingModeRequests.delete(normalized);
        if (conn && conn.capabilities?.has("peer-mode") && conn.ws.readyState === WebSocket.OPEN) {
          this.sendFrame(conn.ws, {
            t: "peer.mode",
            mode: "talk",
            phase: "declined",
            nodeId: this.localNodeId,
            updatedAt: this.now(),
          });
        }
        this.changeBus.publish("peer-links");
        return { link: existing, status: "declined", pendingModeUpgrade: null };
      }
      this.pendingModeRequests.delete(normalized);
      const updated = await this.applyLinkModeChange(normalized, "talk", existing.generation);
      if (conn && conn.capabilities?.has("peer-mode") && conn.ws.readyState === WebSocket.OPEN) {
        this.sendFrame(conn.ws, {
          t: "peer.mode",
          mode: "talk",
          phase: "applied",
          nodeId: this.localNodeId,
          updatedAt: this.now(),
        });
      }
      return { link: updated, status: "applied", pendingModeUpgrade: null };
    }

    // Upgrading to owner mode requires mutual consent over a live peer-mode connection.
    if (existing.mode === "owner") {
      this.pendingModeRequests.delete(normalized);
      return { link: existing, status: "applied", pendingModeUpgrade: null };
    }
    const conn = this.active.get(normalized);
    if (!conn || !conn.handshakeComplete || conn.ws.readyState !== WebSocket.OPEN) {
      throw new PeerLinkError(
        "peer_unreachable",
        `peer node ${normalized} must be connected to upgrade a link to owner mode`,
        503,
      );
    }
    if (!conn.capabilities?.has("peer-mode")) {
      throw new PeerLinkError(
        "peer_upgrade_required",
        `peer node ${normalized} must update Nexus before switching link mode in place`,
        409,
      );
    }
    const pending = this.pendingModeRequests.get(normalized);
    if (
      pending &&
      pending.direction === "inbound" &&
      pending.mode === "owner" &&
      pending.generation === existing.generation &&
      pending.linkId === existing.linkId
    ) {
      this.pendingModeRequests.delete(normalized);
      const updated = await this.applyLinkModeChange(normalized, "owner", existing.generation);
      this.sendFrame(conn.ws, {
        t: "peer.mode",
        mode: "owner",
        phase: "applied",
        nodeId: this.localNodeId,
        updatedAt: this.now(),
      });
      return { link: updated, status: "applied", pendingModeUpgrade: null };
    }
    const requestedAt = this.now();
    this.pendingModeRequests.set(normalized, {
      direction: "outbound",
      mode: "owner",
      requestedAt,
      generation: existing.generation,
      linkId: existing.linkId,
    });
    this.sendFrame(conn.ws, {
      t: "peer.mode",
      mode: "owner",
      phase: "request",
      nodeId: this.localNodeId,
      updatedAt: requestedAt,
    });
    this.changeBus.publish("peer-links");
    return {
      link: existing,
      status: "pending",
      pendingModeUpgrade: { direction: "outbound", mode: "owner", requestedAt },
    };
  }

  private async applyLinkModeChange(
    node: string,
    mode: PeerLinkMode,
    expectedGeneration: number,
  ): Promise<PeerLinkRow> {
    const db = await this.getDb();
    const ok = await setPeerLinkMetadata(db, node, {
      mode,
      expectedGeneration,
      now: this.now(),
    });
    if (!ok) {
      throw new PeerLinkError("conflict", `peer link ${node} changed before mode update`, 409);
    }
    const conn = this.active.get(node);
    if (conn && conn.generation === expectedGeneration) {
      conn.mode = mode;
    }
    const target = this.outboundTargets.get(node);
    if (target && target.generation === expectedGeneration) {
      this.outboundTargets.set(node, { ...target, mode });
    }
    this.changeBus.publish("peer-links");
    this.notifyRosterChanged();
    await Promise.allSettled(
      [...this.modeListeners].map((listener) => listener({ node, mode })),
    );
    const updated = await getPeerLink(db, node);
    if (!updated) {
      throw new PeerLinkError("not_found", `peer link not found: ${node}`, 404);
    }
    return updated;
  }

  private sendTalkModeReconciliationIfDowngraded(conn: ActivePeerConnection): void {
    // Reconcile offline owner->talk downgrades on reconnect. Sending `talk` is strictly
    // lower-privilege and idempotent, so it can never silently upgrade either side.
    if (
      conn.mode === "talk" &&
      conn.capabilities?.has("peer-mode") &&
      conn.ws.readyState === WebSocket.OPEN
    ) {
      this.sendFrame(conn.ws, {
        t: "peer.mode",
        mode: "talk",
        phase: "applied",
        nodeId: this.localNodeId,
        updatedAt: this.now(),
      });
    }
  }

  private clearRemoteRemovalRetry(node: string): void {
    const normalized = node.trim().toLowerCase();
    const timer = this.remoteRemovalRetryTimers.get(normalized);
    if (timer) {
      clearTimeout(timer);
      this.remoteRemovalRetryTimers.delete(normalized);
    }
    this.remoteRemovalRetryAttempts.delete(normalized);
  }

  private scheduleRemoteRemovalRetry(
    node: string,
    generation: number,
    expectedLinkId: string | null | undefined,
    reason: string,
    direction: "inbound" | "outbound",
  ): void {
    const normalized = node.trim().toLowerCase();
    if (this.stopped || !this.isCurrentGeneration(normalized, generation)) return;
    if (this.remoteRemovalRetryTimers.has(normalized)) return;
    const attempt = this.remoteRemovalRetryAttempts.get(normalized) ?? 0;
    this.remoteRemovalRetryAttempts.set(normalized, attempt + 1);
    const delayMs = Math.min(
      this.remoteRemovalRetryMaxMs,
      this.remoteRemovalRetryInitialMs * 2 ** Math.min(attempt, 10),
    );
    const timer = setTimeout(() => {
      if (this.remoteRemovalRetryTimers.get(normalized) === timer) {
        this.remoteRemovalRetryTimers.delete(normalized);
      }
      if (this.stopped || !this.isCurrentGeneration(normalized, generation)) return;
      this.applyRemoteRemovalOrRetry(normalized, generation, reason, direction, expectedLinkId);
    }, delayMs);
    timer.unref?.();
    this.remoteRemovalRetryTimers.set(normalized, timer);
  }

  private applyRemoteRemovalOrRetry(
    node: string,
    generation: number,
    reason: string,
    direction: "inbound" | "outbound",
    expectedLinkId?: string | null,
  ): void {
    const normalized = node.trim().toLowerCase();
    const existingTimer = this.remoteRemovalRetryTimers.get(normalized);
    if (existingTimer) {
      clearTimeout(existingTimer);
      this.remoteRemovalRetryTimers.delete(normalized);
    }
    let resolvedLinkId = expectedLinkId ?? null;
    void (async () => {
      if (!resolvedLinkId) {
        const db = await this.getDb();
        const current = await getPeerLink(db, normalized);
        if (!current || current.generation !== generation) {
          this.clearRemoteRemovalRetry(normalized);
          return;
        }
        resolvedLinkId = current.linkId;
      }
      const res = await this.removeLinkDetailed(normalized, {
        actorKind: "peer_notice",
        actorId: normalized,
        reason,
        notifyPeer: false,
        expectedGeneration: generation,
        expectedLinkId: resolvedLinkId,
      });
      if (!res.removed) {
        this.clearRemoteRemovalRetry(normalized);
      }
    })().catch((err) => {
      console.warn("[gateway:peer] remote removal persistence failed; keeping link for retry", {
        peer: normalized,
        error: sanitizePeerDiagnosticText(err instanceof Error ? err.message : String(err)),
      });
      if (this.stopped || !this.isCurrentGeneration(normalized, generation)) return;
      void this.markStatusBestEffort(normalized, generation, "disconnected", {
        lastError: "peer removal could not be saved locally; retrying",
        resetRosterSync: true,
      }).then((updated) => {
        if (updated) this.notifyRosterChanged();
      });
      this.scheduleRemoteRemovalRetry(normalized, generation, resolvedLinkId, reason, direction);
      const target = this.outboundTargets.get(normalized);
      if (direction === "outbound" && target && target.generation === generation) {
        this.scheduleReconnect(normalized, generation);
      }
    });
  }

  async removeLinkDetailed(
    node: string,
    options: RemoveLinkManagerOptions = {},
  ): Promise<RemoveLinkDetailedResult> {
    const normalized = node.trim().toLowerCase();
    const removedAt = this.now();
    const db = await this.getDb();
    // Commit durable removal + tombstone BEFORE tearing down in-memory tracking,
    // active sockets, or reconnect state so a DB failure never leaves an open untracked
    // socket or silently drops a link that returns on restart.
    const result = await removePeerLinkPermanently(db, normalized, {
      actorKind: options.actorKind ?? "local_admin",
      actorId: options.actorId ?? null,
      reason: options.reason ?? null,
      originNodeId: this.localNodeId ?? null,
      expectedGeneration: options.expectedGeneration,
      expectedLinkId: options.expectedLinkId,
      now: removedAt,
    });

    if (!result.removed) {
      return {
        removed: false,
        tombstoned: false,
        notified: false,
        node: normalized,
      };
    }

    this.clearRemoteRemovalRetry(normalized);
    this.visibilityRevision++;
    this.linkGenerations.delete(normalized);
    this.cancelReconnect(normalized);
    this.outboundTargets.delete(normalized);
    this.lastRosterDigestByPeer.delete(normalized);
    const pendingDial = this.dialOwners.get(normalized);
    if (pendingDial) {
      this.dialOwners.delete(normalized);
      void closeWebSocketQuietly(pendingDial.ws, PEER_CLOSE_REMOVED, "peer_removed");
    }
    const existing = this.active.get(normalized);
    if (existing) {
      this.active.delete(normalized);
    }
    this.pendingModeRequests.delete(normalized);

    let notified = false;
    if (existing) {
      // Only send peer.removed when the remote peer advertised "peer-remove" during handshake,
      // so older peers never fail with close 1008 on an unknown frame type.
      if (
        options.notifyPeer !== false &&
        existing.capabilities?.has("peer-remove") &&
        existing.ws.readyState === WebSocket.OPEN
      ) {
        this.sendFrame(existing.ws, {
          t: "peer.removed",
          linkId: result.linkId,
          nodeId: this.localNodeId,
          removedAt: result.removedAt ?? removedAt,
          reason: options.reason?.trim() || "removed_by_peer",
        });
        notified = true;
      }
      this.cleanupConnectionState(existing, "link removed");
      void closeWebSocketQuietly(existing.ws, PEER_CLOSE_REMOVED, "peer_removed");
    }

    this.changeBus.publish("peer-links");
    this.notifyRosterChanged();
    return {
      removed: result.removed,
      tombstoned: result.tombstoned,
      notified,
      node: normalized,
      linkId: result.linkId,
      remoteNodeId: result.remoteNodeId ?? null,
      removedAt: result.removedAt,
    };
  }

  async removeLink(node: string, options: RemoveLinkManagerOptions = {}): Promise<boolean> {
    const result = await this.removeLinkDetailed(node, options);
    return result.removed;
  }

  /**
   * Handle an inbound HTTP Upgrade request targeting `/api/v1/peer/ws`.
   * Authenticates the Bearer pairing/invite token and configured peer identity BEFORE
   * completing the WebSocket handshake, fenced by the current link generation.
   */
  async handleUpgrade(
    req: IncomingMessage,
    socket: Duplex,
    head: Buffer,
  ): Promise<void> {
    if (this.stopped) {
      this.logInboundAuthRefusal({ transport: "direct", reason: "gateway_stopped", httpStatus: 503 });
      rejectUpgrade(socket, 503, "Service Unavailable");
      return;
    }
    const authHeader = typeof req.headers.authorization === "string"
      ? req.headers.authorization.trim()
      : "";
    const match = /^Bearer\s+(.+)$/i.exec(authHeader);
    const token = match?.[1]?.trim();
    if (!token) {
      this.logInboundAuthRefusal({ transport: "direct", reason: "missing_token", httpStatus: 401 });
      rejectUpgrade(socket, 401, "Unauthorized");
      return;
    }
    const protocolHeader = req.headers["x-nexus-link-protocol"];
    const linkProtocolVersion = typeof protocolHeader === "string" && /^[1-9][0-9]{0,8}$/.test(protocolHeader)
      ? Number(protocolHeader) : undefined;
    if (!isCompatibleLinkProtocol(linkProtocolVersion)) {
      // Old binaries understand close 4403 and retain its reason. Do not authenticate or
      // consume the invite merely to explain why this bounded upgrade cannot become a link.
      this.logInboundAuthRefusal({
        transport: "direct",
        reason: "incompatible_protocol",
        wsCloseCode: 4403,
      });
      process.stderr.write(`[gateway:peer] ${LINK_PROTOCOL_UPDATE_MESSAGE}\n`);
      this.wss.handleUpgrade(req, socket, head, ws => {
        attachSocketErrorGuard(ws);
        void closeWebSocketQuietly(ws, 4403, LINK_PROTOCOL_CLOSE_REASON);
      });
      return;
    }
    const claimedNodeHeader = typeof req.headers["x-nexus-peer-node"] === "string"
      ? req.headers["x-nexus-peer-node"].trim().toLowerCase()
      : undefined;
    const rawClaimedNodeId = typeof req.headers["x-nexus-peer-node-id"] === "string"
      ? req.headers["x-nexus-peer-node-id"].trim().toLowerCase()
      : undefined;
    const claimedNodeIdHeader =
      rawClaimedNodeId && isValidNodeUuid(rawClaimedNodeId) ? rawClaimedNodeId : undefined;

    const auth = await this.verifyInboundPeerAuth(token, claimedNodeHeader, claimedNodeIdHeader, "direct");
    if (!auth.ok) {
      rejectUpgrade(socket, auth.httpStatus, auth.httpText, auth.extraHeaders);
      return;
    }

    this.wss.handleUpgrade(req, socket, head, (ws) => {
      attachSocketErrorGuard(ws);
      if (!this.allowTalkMode && auth.mode === "talk") {
        this.logInboundAuthRefusal({
          transport: "direct",
          reason: "talk_mode_disabled",
          wsCloseCode: 4403,
          claimedNode: auth.node,
        });
        void closeWebSocketQuietly(
          ws,
          4403,
          "talk-only peer links are disabled by default; owner links only",
        );
        return;
      }
      if (this.stopped || !this.isCurrentGeneration(auth.node, auth.generation)) {
        this.logInboundAuthRefusal({
          transport: "direct",
          reason: this.stopped ? "gateway_stopped" : "link_superseded",
          wsCloseCode: 1008,
          claimedNode: auth.node,
        });
        void closeWebSocketQuietly(ws, 1008, "link superseded");
        return;
      }
      this.attachConnection(
        auth.node,
        auth.generation,
        auth.mode,
        auth.approvalState,
        ws,
        "inbound",
        auth.claimedNode,
        auth.wireNodeName,
      );
    });
  }

  private async verifyInboundPeerAuth(
    token: string,
    claimedNode?: string,
    claimedNodeId?: string,
    transport: "direct" | "relay" = "direct",
  ): Promise<InboundPeerAuthResult> {
    const cleanClaimedNode = claimedNode?.trim().toLowerCase() || undefined;
    if (this.stopped) {
      this.logInboundAuthRefusal({
        transport,
        reason: "gateway_stopped",
        httpStatus: 503,
        wsCloseCode: 1001,
        claimedNode: cleanClaimedNode,
      });
      return {
        ok: false,
        httpStatus: 503,
        httpText: "Service Unavailable",
        wsCloseCode: 1001,
        wsReason: "gateway stopped",
      };
    }
    const cleanToken = token.trim();
    if (!cleanToken) {
      this.logInboundAuthRefusal({
        transport,
        reason: "missing_token",
        httpStatus: 401,
        wsCloseCode: 4401,
        claimedNode: cleanClaimedNode,
      });
      return {
        ok: false,
        httpStatus: 401,
        httpText: "Unauthorized",
        wsCloseCode: 4401,
        wsReason: "",
      };
    }
    const cleanClaimedNodeId = claimedNodeId?.trim().toLowerCase() || undefined;

    let link: PeerLinkSecretRecord | null;
    try {
      const localNodeId = this.requireLocalNodeId();
      const db = await this.getDb();
      link = await authenticateInboundPeerToken(
        db,
        cleanToken,
        cleanClaimedNode,
        this.now(),
        this.localNodeName,
        {
          claimedNodeId: cleanClaimedNodeId,
          localNodeId,
        },
      );
    } catch (error) {
      if (error instanceof PeerLinkRemovedError) {
        this.logInboundAuthRefusal({
          transport,
          reason: error.reason,
          httpStatus: 403,
          wsCloseCode: PEER_CLOSE_REMOVED,
          claimedNode: cleanClaimedNode,
          error,
        });
        return {
          ok: false,
          httpStatus: 403,
          httpText: "Forbidden",
          wsCloseCode: PEER_CLOSE_REMOVED,
          wsReason: "peer_removed",
          extraHeaders: { [PEER_REMOVED_HEADER]: "1" },
        };
      }
      if (error instanceof PeerLinkError && error.code === "node_identity_unavailable") {
        this.logInboundAuthRefusal({
          transport,
          reason: "node_identity_unavailable",
          httpStatus: 503,
          wsCloseCode: 1011,
          claimedNode: cleanClaimedNode,
          error,
        });
        return {
          ok: false,
          httpStatus: 503,
          httpText: "Service Unavailable",
          wsCloseCode: 1011,
          wsReason: error.message,
        };
      }
      if (error instanceof PeerNodeIdConflictError) {
        this.logInboundAuthRefusal({
          transport,
          reason: "node_id_conflict",
          httpStatus: 409,
          wsCloseCode: 4409,
          claimedNode: cleanClaimedNode,
          error,
        });
        return {
          ok: false,
          httpStatus: 409,
          httpText: "Conflict",
          wsCloseCode: 4409,
          wsReason: `node_id_conflict: ${error.message}`,
        };
      }
      if (error instanceof PeerNodeNameConflictError) {
        this.logInboundAuthRefusal({
          transport,
          reason: "node_name_conflict",
          httpStatus: 409,
          wsCloseCode: 4409,
          claimedNode: cleanClaimedNode,
          error,
        });
        return {
          ok: false,
          httpStatus: 409,
          httpText: "Conflict",
          wsCloseCode: 4409,
          wsReason: `node_name_conflict: ${error.message}`,
        };
      }
      this.logInboundAuthRefusal({
        transport,
        reason: "auth_store_error",
        httpStatus: 503,
        wsCloseCode: 1011,
        claimedNode: cleanClaimedNode,
        error,
      });
      return {
        ok: false,
        httpStatus: 503,
        httpText: "Service Unavailable",
        wsCloseCode: 1011,
        wsReason: "auth store unavailable",
      };
    }
    if (!link) {
      let httpStatus = 401;
      let httpText = "Unauthorized";
      let reason = "invalid_or_used_token";
      let wsReason = "This invitation code is not valid for this computer.";
      let inviteErrorCode: "expired" | "used" | "refused" | "invalid" = "invalid";
      try {
        const db = await this.getDb();
        const inspection = await inspectInboundPeerInvite(db, cleanToken, this.now());
        if (inspection.status === "expired") {
          httpStatus = 410;
          httpText = "Gone";
          reason = "invite_expired";
          inviteErrorCode = "expired";
          wsReason = "This invitation has expired. Ask the other computer for a new invitation.";
        } else if (inspection.status === "used") {
          httpStatus = 409;
          httpText = "Conflict";
          reason = "invite_used";
          inviteErrorCode = "used";
          wsReason = "This invitation has already been used. Ask the other computer for a new invitation.";
        } else if (inspection.status === "refused") {
          httpStatus = 403;
          httpText = "Forbidden";
          reason = "invite_refused";
          inviteErrorCode = "refused";
          wsReason = "This invitation was revoked or refused. Ask the other computer for a new invitation.";
        }
      } catch {
        // Keep generic refusal if inspection fails.
      }
      this.logInboundAuthRefusal({
        transport,
        reason,
        httpStatus,
        wsCloseCode: 4401,
        claimedNode: cleanClaimedNode,
      });
      return {
        ok: false,
        httpStatus,
        httpText,
        wsCloseCode: 4401,
        wsReason,
        extraHeaders: { "x-nexus-invite-error": inviteErrorCode },
      };
    }
    if (link.approvalState === "refused") {
      this.logInboundAuthRefusal({
        transport,
        reason: "link_refused",
        httpStatus: 403,
        wsCloseCode: 4403,
        claimedNode: link.node,
      });
      return {
        ok: false,
        httpStatus: 403,
        httpText: "Forbidden",
        wsCloseCode: 4403,
        wsReason: "link refused",
      };
    }
    if (!this.allowTalkMode && link.mode === "talk") {
      this.logInboundAuthRefusal({
        transport,
        reason: "talk_mode_disabled",
        httpStatus: 403,
        wsCloseCode: 4403,
        claimedNode: link.node,
      });
      return {
        ok: false,
        httpStatus: 403,
        httpText: "Forbidden",
        wsCloseCode: 4403,
        wsReason: "talk-only peer links are disabled by default; owner links only",
      };
    }

    // Re-check authoritative generation after async DB lookup so a concurrent rotation/delete wins.
    const currentGen = this.linkGenerations.get(link.node);
    if (currentGen !== undefined && link.generation < currentGen) {
      this.logInboundAuthRefusal({
        transport,
        reason: "generation_superseded",
        httpStatus: 401,
        wsCloseCode: 4401,
        claimedNode: link.node,
      });
      return {
        ok: false,
        httpStatus: 401,
        httpText: "Unauthorized",
        wsCloseCode: 4401,
        wsReason: "",
      };
    }
    // Verify persisted row still exists at this exact generation (e.g. concurrent delete).
    let capturedApprovalState: PeerLinkApprovalState = link.approvalState;
    try {
      const db = await this.getDb();
      const persisted = await getPeerLink(db, link.node);
      if (!persisted || persisted.generation !== link.generation) {
        this.logInboundAuthRefusal({
          transport,
          reason: "link_missing_or_rotated",
          httpStatus: 401,
          wsCloseCode: 4401,
          claimedNode: link.node,
        });
        return {
          ok: false,
          httpStatus: 401,
          httpText: "Unauthorized",
          wsCloseCode: 4401,
          wsReason: "",
        };
      }
      if (persisted.approvalState === "refused") {
        this.logInboundAuthRefusal({
          transport,
          reason: "link_refused",
          httpStatus: 403,
          wsCloseCode: 4403,
          claimedNode: link.node,
        });
        return {
          ok: false,
          httpStatus: 403,
          httpText: "Forbidden",
          wsCloseCode: 4403,
          wsReason: "link refused",
        };
      }
      if (!this.allowTalkMode && persisted.mode === "talk") {
        this.logInboundAuthRefusal({
          transport,
          reason: "talk_mode_disabled",
          httpStatus: 403,
          wsCloseCode: 4403,
          claimedNode: link.node,
        });
        return {
          ok: false,
          httpStatus: 403,
          httpText: "Forbidden",
          wsCloseCode: 4403,
          wsReason: "talk-only peer links are disabled by default; owner links only",
        };
      }
      capturedApprovalState = persisted.approvalState;
    } catch (error) {
      this.logInboundAuthRefusal({
        transport,
        reason: "auth_store_recheck_error",
        httpStatus: 503,
        wsCloseCode: 1011,
        claimedNode: link.node,
        error,
      });
      return {
        ok: false,
        httpStatus: 503,
        httpText: "Service Unavailable",
        wsCloseCode: 1011,
        wsReason: "auth store unavailable",
      };
    }
    this.linkGenerations.set(link.node, link.generation);
    return {
      ok: true,
      node: link.node,
      wireNodeName: link.wireNodeName,
      generation: link.generation,
      mode: link.mode,
      approvalState: capturedApprovalState,
      claimedNode: cleanClaimedNode,
    };
  }

  /** Send a border-checked RPC request over an active peer link and await its response. */
  async callRpc<T = unknown>(
    node: string,
    method: string,
    params: unknown,
    timeoutMsOrOptions: number | { timeoutMs?: number; expectedGeneration?: number } = 15_000,
  ): Promise<T> {
    const timeoutMs =
      typeof timeoutMsOrOptions === "number"
        ? timeoutMsOrOptions
        : (timeoutMsOrOptions?.timeoutMs ?? 15_000);
    const expectedGeneration =
      typeof timeoutMsOrOptions === "number"
        ? undefined
        : timeoutMsOrOptions?.expectedGeneration;
    if (expectedGeneration !== undefined && !this.isCurrentGeneration(node, expectedGeneration)) {
      throw new PeerLinkError(
        "link_generation_mismatch",
        `peer link ${node} generation changed before RPC ${method}`,
        409,
      );
    }
    const conn = this.active.get(node);
    if (
      !conn ||
      conn.ws.readyState !== WebSocket.OPEN ||
      !conn.handshakeComplete ||
      !this.isCurrentGeneration(node, conn.generation)
    ) {
      throw new PeerLinkError(
        "peer_unreachable",
        `peer node ${node} is currently unreachable`,
        503,
      );
    }
    if (expectedGeneration !== undefined && conn.generation !== expectedGeneration) {
      throw new PeerLinkError(
        "link_generation_mismatch",
        `peer link ${node} generation changed before RPC ${method}`,
        409,
      );
    }
    if (conn.approvalState !== "approved") {
      throw new PeerLinkError(
        "link_pending_approval",
        `peer link ${node} is waiting for approval`,
        403,
      );
    }
    const id = `rpc_${randomUUID()}`;
    return new Promise<T>((resolve, reject) => {
      const timer = setTimeout(() => {
        conn.pendingRpcs.delete(id);
        reject(new PeerLinkError("peer_timeout", `peer RPC ${method} timed out on ${node}`, 504));
      }, timeoutMs);
      conn.pendingRpcs.set(id, {
        resolve: resolve as (value: unknown) => void,
        reject,
        timer,
      });
      this.sendFrame(conn.ws, {
        t: "rpc.request",
        id,
        method,
        params,
      });
    });
  }

  /**
   * Send a border-checked RPC request fenced to a specific link generation, refusing without
   * sending if the active connection's `generation` does not match `expectedGeneration`.
   */
  callRpcForGeneration<T = unknown>(
    node: string,
    expectedGeneration: number,
    method: string,
    params: unknown,
    timeoutMs = 15_000,
  ): Promise<T> {
    return this.callRpc<T>(node, method, params, { timeoutMs, expectedGeneration });
  }

  /** Open a multiplexed remote stream over an active peer link. */
  openStream(
    node: string,
    kind: string,
    params: unknown,
    handlers: ClientStreamSubscription,
  ): { streamId: string; send: (data: unknown) => void; close: (reason?: string) => void } {
    const conn = this.active.get(node);
    if (
      !conn ||
      conn.ws.readyState !== WebSocket.OPEN ||
      !conn.handshakeComplete ||
      !this.isCurrentGeneration(node, conn.generation)
    ) {
      throw new PeerLinkError(
        "peer_unreachable",
        `peer node ${node} is currently unreachable`,
        503,
      );
    }
    if (conn.approvalState !== "approved") {
      throw new PeerLinkError(
        "link_pending_approval",
        `peer link ${node} is waiting for approval`,
        403,
      );
    }
    const streamId = `st_${randomUUID()}`;
    conn.outboundStreams.set(streamId, handlers);
    this.sendFrame(conn.ws, {
      t: "stream.open",
      streamId,
      kind,
      params,
    });
    return {
      streamId,
      send: (data: unknown) => {
        if (
          conn.outboundStreams.has(streamId) &&
          conn.ws.readyState === WebSocket.OPEN &&
          this.isCurrentGeneration(node, conn.generation)
        ) {
          this.sendFrame(conn.ws, { t: "stream.input", streamId, data });
        }
      },
      close: (reason?: string) => {
        if (conn.outboundStreams.delete(streamId) && conn.ws.readyState === WebSocket.OPEN) {
          this.sendFrame(conn.ws, { t: "stream.close", streamId, reason });
        }
      },
    };
  }

  /** Deliver a bus frame (DM / shared-channel post / membership change) over an active peer link. */
  sendBusDeliver(
    node: string,
    frame: Omit<Extract<PeerFrame, { t: "bus.deliver" }>, "t">,
  ): void {
    const conn = this.active.get(node);
    if (
      !conn ||
      conn.ws.readyState !== WebSocket.OPEN ||
      !conn.handshakeComplete ||
      !this.isCurrentGeneration(node, conn.generation)
    ) {
      throw new PeerLinkError(
        "peer_unreachable",
        `peer node ${node} is currently unreachable`,
        503,
      );
    }
    if (conn.approvalState !== "approved") {
      throw new PeerLinkError(
        "link_pending_approval",
        `peer link ${node} is waiting for approval`,
        403,
      );
    }
    this.sendFrame(conn.ws, { t: "bus.deliver", ...frame });
  }

  /** Force an immediate local roster sync push to all approved connected peers. */
  async syncLocalRosterNow(force = false): Promise<void> {
    if (this.stopped) return;
    const connected = [...this.active.values()].filter(
      (conn) =>
        conn.ws.readyState === WebSocket.OPEN &&
        conn.handshakeComplete &&
        conn.approvalState === "approved" &&
        this.isCurrentGeneration(conn.node, conn.generation),
    );
    if (connected.length === 0) return;
    // Reserve every exact connection before any shared snapshot/filter await. A newer sync or
    // initial push supersedes these owners even when only dynamic group membership changed.
    const publications = connected.map(conn => ({ conn, publication: this.reserveRosterPublication(conn) }));

    const db = await this.getDb();
    const allLocalAgents = await collectLocalAgentSnapshots(db);

    for (const { conn, publication } of publications) {
      if (!publication || !this.ownsRosterPublication(conn, publication)) continue;
      const visibleAgents = validateOutgoingPeerAgentSnapshots(
        await this.filterAgentsForPeer(conn.node, conn.approvalState, allLocalAgents),
        conn.node,
      );
      if (!this.ownsRosterPublication(conn, publication)) continue;
      const digest = digestLocalRoster(visibleAgents);
      if (!force && digest === this.lastRosterDigestByPeer.get(conn.node)) {
        continue;
      }
      this.lastRosterDigestByPeer.set(conn.node, digest);
      const revision = ++this.localRosterRevision;
      this.sendFrame(conn.ws, {
        t: "roster.snapshot",
        node: this.localNodeName,
        revision,
        agents: visibleAgents,
      });
    }
  }

  private reserveRosterPublication(conn: ActivePeerConnection): { owner: symbol; visibilityRevision: number } | undefined {
    if (this.stopped || this.active.get(conn.node) !== conn || conn.ws.readyState !== WebSocket.OPEN
      || !conn.handshakeComplete || conn.approvalState !== "approved"
      || !this.isCurrentGeneration(conn.node, conn.generation)) return undefined;
    const owner = Symbol("peer roster publication");
    this.rosterPublicationOwners.set(conn, owner);
    return { owner, visibilityRevision: this.visibilityRevision };
  }

  private ownsRosterPublication(conn: ActivePeerConnection, publication: { owner: symbol; visibilityRevision: number }): boolean {
    return !this.stopped && this.active.get(conn.node) === conn && conn.ws.readyState === WebSocket.OPEN
      && conn.handshakeComplete && conn.approvalState === "approved"
      && this.isCurrentGeneration(conn.node, conn.generation)
      && this.rosterPublicationOwners.get(conn) === publication.owner
      && this.visibilityRevision === publication.visibilityRevision;
  }

  private scheduleLocalRosterBroadcast(): void {
    if (this.stopped || this.active.size === 0) return;
    if (this.rosterDebounceTimer) return;
    this.rosterDebounceTimer = setTimeout(() => {
      this.rosterDebounceTimer = undefined;
      void this.syncLocalRosterNow(false).catch(() => undefined);
    }, this.rosterDebounceMs);
  }

  private isCurrentGeneration(node: string, generation: number): boolean {
    return this.linkGenerations.get(node) === generation;
  }

  private isRelayListeningConfigured(): boolean {
    return Boolean(this.relayUrl);
  }

  private requireNodeSigningIdentity(): NodeSigningIdentity {
    if (this.cachedSigningIdentity) return this.cachedSigningIdentity;
    if (this.nodeSigningIdentityFn) {
      this.cachedSigningIdentity = this.nodeSigningIdentityFn();
      return this.cachedSigningIdentity;
    }
    this.cachedSigningIdentity = loadOrCreateNodeSigningIdentity({
      nexusHome: this.nexusHome,
      ...(this.machineIdReader ? { readMachineId: this.machineIdReader } : {}),
      now: this.now,
    });
    return this.cachedSigningIdentity;
  }

  private buildRelayAuthHeaders(role: "listen" | "accept", target: string): Record<string, string> {
    if (this.relayToken) {
      return { authorization: `Bearer ${this.relayToken}` };
    }
    const signing = this.requireNodeSigningIdentity();
    const ts = this.now() + this.relayClockOffsetMs;
    const nonce = randomBytes(18).toString("base64url");
    const statement = canonicalPeerRelayAuthStatement({
      role,
      target,
      nodeId: signing.nodeId,
      keyEpoch: signing.keyEpoch,
      ts,
      nonce,
    });
    const sig = signing.signNodeStatement(statement);
    return {
      [PEER_RELAY_AUTH_HEADER]: PEER_RELAY_AUTH_SCHEME_NODE,
      [PEER_RELAY_NODE_ID_HEADER]: signing.nodeId,
      [PEER_RELAY_NODE_KEY_EPOCH_HEADER]: String(signing.keyEpoch),
      [PEER_RELAY_NODE_PUBKEY_HEADER]: signing.publicKeySpkiB64,
      [PEER_RELAY_NODE_TS_HEADER]: String(ts),
      [PEER_RELAY_NODE_NONCE_HEADER]: nonce,
      [PEER_RELAY_NODE_SIG_HEADER]: sig,
    };
  }

  private async resolveOrOnboardPeerRelay(
    db: Client,
  ): Promise<{ url: string; source: "env" | "toml" | "catalog" | "user" } | null> {
    if (this.relayDisabledByEnv) return null;
    if (this.explicitRelayUrl && this.relayUrl) {
      return { url: this.relayUrl, source: "env" };
    }
    const toml = readPeerTomlConfig(this.nexusHome);
    if (toml.relayDisabled) {
      this.relaySource = "disabled";
      return null;
    }
    if (toml.relayUrl) {
      return { url: toml.relayUrl, source: "toml" };
    }
    const persisted = await getPeerRelayState(db);
    if (persisted?.relaySource === "disabled") {
      this.relaySource = "disabled";
      return null;
    }
    if (persisted?.relayUrl) {
      return {
        url: persisted.relayUrl,
        source: persisted.relaySource === "user" ? "user" : "catalog",
      };
    }
    const catalog = loadRelayCatalog({
      nexusHome: this.nexusHome,
      catalogPath: this.relayCatalogPath,
    });
    const picked = pickDefaultRelayFromCatalog(catalog);
    if (!picked) {
      return null;
    }
    await setPeerRelaySetting(db, {
      relayUrl: picked.url,
      relaySource: "catalog",
      now: this.now(),
    });
    return { url: picked.url, source: "catalog" };
  }

  private notifyRelayListenReady(result: { ok: boolean; error?: string }): void {
    for (const waiter of [...this.relayListenReadyWaiters]) {
      this.relayListenReadyWaiters.delete(waiter);
      waiter(result);
    }
  }

  private teardownRelayListener(): void {
    if (this.relayListenReconnectTimer) {
      clearTimeout(this.relayListenReconnectTimer);
      this.relayListenReconnectTimer = undefined;
    }
    if (this.relayListenPingTimer) {
      clearInterval(this.relayListenPingTimer);
      this.relayListenPingTimer = undefined;
    }
    const ws = this.relayListenWs;
    this.relayListenWs = undefined;
    if (ws) {
      void closeWebSocketQuietly(ws, 1000, "relay setting updated");
    }
    this.notifyRelayListenReady({ ok: false, error: "relay setting updated" });
  }

  private async ensureRelayListenerReady(): Promise<void> {
    if (this.stopped) {
      throw new PeerLinkError("service_unavailable", "Gateway is stopping", 503);
    }
    if (this.relayListenWs && this.relayListenWs.readyState === WebSocket.OPEN) {
      return;
    }
    this.connectRelayListener();
    if (this.relayListenWs && this.relayListenWs.readyState === WebSocket.OPEN) {
      return;
    }
    if (!this.relayListenWs) {
      const detail = this.lastRelayError || "could not initialize relay connection";
      throw new PeerLinkError(
        "relay_unavailable",
        `Could not connect to peer relay (${this.relayUrl ?? "unset"}): ${detail}. Check your network, change relay with 'nexus link relay <url>', or pass '--public-url <url>'.`,
        503,
      );
    }
    const result = await new Promise<{ ok: boolean; error?: string }>((resolve) => {
      let settled = false;
      const finish = (res: { ok: boolean; error?: string }) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        this.relayListenReadyWaiters.delete(onReady);
        resolve(res);
      };
      const onReady = (res: { ok: boolean; error?: string }) => finish(res);
      this.relayListenReadyWaiters.add(onReady);
      const timer = setTimeout(() => {
        finish({
          ok: false,
          error:
            this.lastRelayError ??
            `timed out after ${Math.ceil(this.relayConnectTimeoutMs / 1000)}s waiting for peer relay`,
        });
      }, this.relayConnectTimeoutMs);
      timer.unref?.();
    });
    if (!result.ok) {
      const detail = result.error || this.lastRelayError || "relay connection failed";
      throw new PeerLinkError(
        "relay_unavailable",
        `Could not connect to peer relay (${this.relayUrl ?? "unset"}): ${detail}. Check your network, change relay with 'nexus link relay <url>', or pass '--public-url <url>'.`,
        503,
      );
    }
  }

  private async ensureRelaySlot(db: Client): Promise<string> {
    if (this.relaySlot) return this.relaySlot;
    if (!this.relaySlotPromise) {
      this.relaySlotPromise = getOrCreatePeerRelaySlot(db, this.now())
        .then((slot) => {
          this.relaySlot = slot;
          return slot;
        })
        .finally(() => {
          this.relaySlotPromise = undefined;
        });
    }
    return this.relaySlotPromise;
  }

  private connectRelayListener(allowClockSkewRetry = true): void {
    if (this.stopped || !this.relayUrl || !this.relaySlot) {
      return;
    }
    if (
      this.relayListenWs &&
      (this.relayListenWs.readyState === WebSocket.OPEN ||
        this.relayListenWs.readyState === WebSocket.CONNECTING)
    ) {
      return;
    }
    if (this.relayListenReconnectTimer) {
      clearTimeout(this.relayListenReconnectTimer);
      this.relayListenReconnectTimer = undefined;
    }

    let controlUrl: string;
    try {
      controlUrl = resolveRelayControlWsUrl(this.relayUrl);
    } catch (error) {
      this.lastRelayError = error instanceof Error ? error.message : "invalid relay URL";
      this.notifyRelayListenReady({ ok: false, error: this.lastRelayError });
      return;
    }

    let authHeaders: Record<string, string>;
    try {
      authHeaders = this.buildRelayAuthHeaders("listen", this.relaySlot);
    } catch (error) {
      this.lastRelayError =
        error instanceof Error ? error.message : "node signing identity unavailable";
      this.notifyRelayListenReady({ ok: false, error: this.lastRelayError });
      return;
    }

    const ws = new WebSocket(controlUrl, {
      headers: {
        [RELAY_ROLE_HEADER]: "listen",
        [RELAY_SLOT_HEADER]: this.relaySlot,
        ...authHeaders,
      },
      handshakeTimeout: this.dialTimeoutMs,
      maxPayload: MAX_PEER_FRAME_BYTES,
    });
    attachSocketErrorGuard(ws);
    this.relayListenWs = ws;
    const previousAttempt = this.relayListenAttempt;
    let upgradeStatusCode: number | undefined;
    let upgradeAuthError: string | undefined;
    let relayServerTimeMs: number | undefined;
    let socketErrorMessage: string | undefined;
    let lastActivityAt = this.now();
    let pingTimer: ReturnType<typeof setInterval> | undefined;
    let listenDialTimer: ReturnType<typeof setTimeout> | undefined;

    const clearListenDialTimer = () => {
      if (listenDialTimer) {
        clearTimeout(listenDialTimer);
        listenDialTimer = undefined;
      }
    };

    listenDialTimer = setTimeout(() => {
      listenDialTimer = undefined;
      if (this.stopped || this.relayListenWs !== ws || ws.readyState === WebSocket.OPEN) {
        return;
      }
      socketErrorMessage = `relay listener timed out after ${Math.ceil(this.dialTimeoutMs / 1000)}s`;
      try {
        ws.terminate();
      } catch {
        /* ignore */
      }
    }, this.dialTimeoutMs);
    listenDialTimer.unref?.();

    const clearPingTimer = () => {
      if (pingTimer) {
        clearInterval(pingTimer);
        if (this.relayListenPingTimer === pingTimer) {
          this.relayListenPingTimer = undefined;
        }
        pingTimer = undefined;
      }
    };

    ws.once("open", () => {
      clearListenDialTimer();
      if (this.stopped || this.relayListenWs !== ws) {
        void closeWebSocketQuietly(ws, 1001, "gateway shutdown");
        return;
      }
      this.relayListenAttempt = 0;
      this.lastRelayError = null;
      lastActivityAt = this.now();
      this.notifyRelayListenReady({ ok: true });
      pingTimer = setInterval(() => {
        if (this.stopped || this.relayListenWs !== ws) {
          clearPingTimer();
          return;
        }
        if (this.now() - lastActivityAt > this.relayListenIdleTimeoutMs) {
          this.logAbnormalTeardown({
            peer: this.localNodeName,
            direction: "listen",
            reason: "relay_listen_idle_timeout",
            closeCode: 1006,
          });
          ws.terminate();
          return;
        }
        if (ws.readyState === WebSocket.OPEN) {
          try {
            ws.ping();
          } catch {
            ws.terminate();
          }
        }
      }, this.relayListenPingIntervalMs);
      pingTimer.unref?.();
      this.relayListenPingTimer = pingTimer;
    });

    ws.on("ping", () => {
      lastActivityAt = this.now();
    });
    ws.on("pong", () => {
      lastActivityAt = this.now();
    });

    ws.on("message", (raw, isBinary) => {
      lastActivityAt = this.now();
      if (isBinary || this.stopped || this.relayListenWs !== ws) return;
      let parsed: unknown;
      try {
        parsed = JSON.parse(rawDataToBuffer(raw).toString("utf8"));
      } catch {
        return;
      }
      if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) return;
      const msg = parsed as { t?: unknown; session?: unknown };
      if (
        msg.t === "relay.incoming" &&
        typeof msg.session === "string" &&
        RELAY_SESSION_ID_REGEX.test(msg.session)
      ) {
        void this.handleRelayIncoming(msg.session);
      }
    });

    ws.on("unexpected-response", (_req, res) => {
      upgradeStatusCode = res.statusCode;
      const rawErr = res.headers[PEER_RELAY_AUTH_ERROR_HEADER];
      if (typeof rawErr === "string" && rawErr.trim()) {
        upgradeAuthError = rawErr.trim();
      }
      const rawTime = res.headers[PEER_RELAY_TIME_HEADER];
      if (typeof rawTime === "string" && /^-?[0-9]+$/.test(rawTime.trim())) {
        const parsedTime = Number(rawTime.trim());
        if (Number.isFinite(parsedTime)) {
          relayServerTimeMs = parsedTime;
        }
      }
      res.resume();
      ws.close();
    });

    ws.on("error", (err) => {
      const status = parseUpgradeHttpStatus(err);
      if (status !== undefined) {
        upgradeStatusCode = status;
      }
      if (err instanceof Error && err.message) {
        socketErrorMessage = err.message;
      }
      // Close handler manages cleanup and reconnect scheduling.
    });

    ws.once("close", (code, reason) => {
      clearListenDialTimer();
      clearPingTimer();
      if (this.relayListenPingTimer && this.relayListenWs === ws) {
        clearInterval(this.relayListenPingTimer);
        this.relayListenPingTimer = undefined;
      }
      if (this.relayListenWs === ws) {
        this.relayListenWs = undefined;
      }
      if (this.stopped) return;
      if (
        allowClockSkewRetry &&
        upgradeStatusCode === 401 &&
        upgradeAuthError === "clock_skew" &&
        relayServerTimeMs !== undefined
      ) {
        this.relayClockOffsetMs = relayServerTimeMs - this.now();
        this.connectRelayListener(false);
        return;
      }
      if (
        code === RELAY_CLOSE_MEMBER_REVOKED ||
        upgradeStatusCode === 401 ||
        upgradeStatusCode === 403
      ) {
        const detail = reason.toString("utf8").trim();
        const friendly =
          upgradeAuthError === "token_required"
            ? "relay requires a member token (NEXUS_PEER_RELAY_TOKEN)"
            : upgradeAuthError === "relay_node_revoked"
              ? "this node has been revoked by the relay"
              : upgradeAuthError === "node_public_key_mismatch"
                ? "relay has a different public key pinned for this node ID"
                : !this.relayToken && upgradeStatusCode === 401 && !upgradeAuthError
                  ? "relay rejected node-identity authentication (relay may need an upgrade or a member token)"
                  : upgradeAuthError || detail || `HTTP ${upgradeStatusCode ?? code}`;
        this.lastRelayError = friendly;
        this.notifyRelayListenReady({ ok: false, error: friendly });
        process.stderr.write(
          `[gateway:peer-relay] relay listener rejected or revoked (code=${code}${
            upgradeStatusCode !== undefined ? `, http=${upgradeStatusCode}` : ""
          }${detail ? `, reason=${redactPeerText(detail)}` : ""}); auto-reconnect disabled\n`,
        );
        return;
      }
      if (socketErrorMessage) {
        this.lastRelayError = redactPeerText(socketErrorMessage);
        this.notifyRelayListenReady({ ok: false, error: this.lastRelayError });
      }
      if (
        code === RELAY_CLOSE_BUFFER_OVERFLOW ||
        code === RELAY_CLOSE_RATE_LIMITED ||
        code === RELAY_CLOSE_SLOT_REPLACED
      ) {
        // Ensure rapid post-open closes (4413/4429/4409) advance backoff instead of resetting to 0.
        this.relayListenAttempt = Math.max(this.relayListenAttempt, previousAttempt + 1);
      }
      this.scheduleRelayListenReconnect();
    });
  }

  private scheduleRelayListenReconnect(): void {
    if (
      this.stopped ||
      this.relayListenReconnectTimer ||
      !this.isRelayListeningConfigured() ||
      !this.relaySlot
    ) {
      return;
    }
    const attempt = this.relayListenAttempt;
    this.relayListenAttempt = attempt + 1;
    const baseDelay = Math.min(
      this.reconnectMaxMs,
      this.reconnectInitialMs * Math.pow(2, Math.min(attempt, 6)),
    );
    const delay = Math.max(10, Math.floor(baseDelay * (0.5 + Math.random() * 0.5)));
    this.relayListenReconnectTimer = setTimeout(() => {
      this.relayListenReconnectTimer = undefined;
      if (!this.stopped) {
        this.connectRelayListener();
      }
    }, delay);
    this.relayListenReconnectTimer.unref?.();
  }

  private async handleRelayIncoming(sessionId: string): Promise<void> {
    if (this.stopped || !this.relayUrl) return;
    if (this.pendingRelaySessions.has(sessionId)) return;
    if (this.pendingRelaySessions.size >= this.maxPendingRelayAccepts) return;

    let controlUrl: string;
    try {
      controlUrl = resolveRelayControlWsUrl(this.relayUrl);
    } catch {
      return;
    }

    let authHeaders: Record<string, string>;
    try {
      authHeaders = this.buildRelayAuthHeaders("accept", sessionId);
    } catch {
      return;
    }

    this.pendingRelaySessions.add(sessionId);
    let channelReservedBytes = 0;
    const channelBudget: PendingInboundByteBudget = {
      tryReserve: (bytes: number): boolean => {
        if (bytes < 0) return false;
        if (channelReservedBytes + bytes > this.maxPreAuthBytesPerChannel) {
          return false;
        }
        if (this.totalPreAuthBufferedBytes + bytes > this.maxTotalPreAuthBytes) {
          return false;
        }
        channelReservedBytes += bytes;
        this.totalPreAuthBufferedBytes += bytes;
        return true;
      },
      release: (bytes: number): void => {
        if (bytes <= 0 || channelReservedBytes <= 0) return;
        const delta = Math.min(bytes, channelReservedBytes);
        channelReservedBytes -= delta;
        this.totalPreAuthBufferedBytes = Math.max(0, this.totalPreAuthBufferedBytes - delta);
      },
    };
    const releaseAllChannelBytes = () => {
      if (channelReservedBytes > 0) {
        this.totalPreAuthBufferedBytes = Math.max(
          0,
          this.totalPreAuthBufferedBytes - channelReservedBytes,
        );
        channelReservedBytes = 0;
      }
    };
    let admissionReleased = false;
    const releaseAdmission = () => {
      if (admissionReleased) return;
      admissionReleased = true;
      this.pendingRelaySessions.delete(sessionId);
      releaseAllChannelBytes();
    };

    const ws = new WebSocket(controlUrl, {
      headers: {
        [RELAY_ROLE_HEADER]: "accept",
        [RELAY_SESSION_HEADER]: sessionId,
        ...authHeaders,
      },
      maxPayload: MAX_PEER_FRAME_BYTES,
    });
    attachSocketErrorGuard(ws);
    this.pendingRelayAccepts.add(ws);

    // Attach the raw frame reader synchronously at socket creation so a responder-bound
    // `e2e.hello` coalesced with the relay's 101 response or arriving in the open tick
    // cannot be missed across the await-open handoff.
    const earlyFrames: BufferedRawFrame[] = [];
    let earlyOverflow = false;
    let earlyReaderDetached = false;
    const onEarlyMessage = (raw: RawData, isBinary: boolean) => {
      if (earlyOverflow || earlyReaderDetached) return;
      const data = rawDataToBuffer(raw);
      if (
        earlyFrames.length >= E2E_MAX_PENDING_INBOUND_FRAMES ||
        !channelBudget.tryReserve(data.byteLength)
      ) {
        earlyOverflow = true;
        earlyFrames.length = 0;
        releaseAllChannelBytes();
        void closeWebSocketQuietly(ws, E2E_CLOSE_BUFFER_OVERFLOW, "pre-auth buffer limit exceeded");
        return;
      }
      earlyFrames.push({ data, isBinary });
    };
    ws.on("message", onEarlyMessage);
    const consumeEarlyFrames = (): BufferedRawFrame[] => {
      if (!earlyReaderDetached) {
        earlyReaderDetached = true;
        ws.removeListener("message", onEarlyMessage);
      }
      const drained = earlyFrames.splice(0);
      for (const frame of drained) {
        channelBudget.release(frame.data.byteLength);
      }
      return drained;
    };

    let acceptCloseCode: number | undefined;
    let acceptUpgradeStatus: number | undefined;
    const opened = await new Promise<boolean>((resolve) => {
      let openSettled = false;
      const openTimer = setTimeout(() => {
        if (openSettled) return;
        openSettled = true;
        cleanupOpen();
        try {
          ws.terminate();
        } catch {
          /* ignore */
        }
        resolve(false);
      }, this.relayAcceptOpenTimeoutMs);
      openTimer.unref?.();

      const cleanupOpen = () => {
        clearTimeout(openTimer);
        this.pendingRelayAbortFns.delete(abortOpening);
        ws.removeListener("open", onOpen);
        ws.removeListener("close", onClose);
        ws.removeListener("error", onError);
      };
      const abortOpening = () => {
        if (openSettled) return;
        openSettled = true;
        cleanupOpen();
        resolve(false);
      };
      const onOpen = () => {
        if (openSettled) return;
        openSettled = true;
        cleanupOpen();
        resolve(true);
      };
      const onClose = (code: number) => {
        if (openSettled) return;
        openSettled = true;
        acceptCloseCode = code;
        cleanupOpen();
        resolve(false);
      };
      const onError = (err: Error) => {
        if (openSettled) return;
        openSettled = true;
        const status = parseUpgradeHttpStatus(err);
        if (status !== undefined) {
          acceptUpgradeStatus = status;
        }
        cleanupOpen();
        resolve(false);
      };
      this.pendingRelayAbortFns.add(abortOpening);
      ws.once("open", onOpen);
      ws.once("close", onClose);
      ws.once("error", onError);
    });

    if (!opened || earlyOverflow) {
      consumeEarlyFrames();
      this.pendingRelayAccepts.delete(ws);
      releaseAdmission();
      if (acceptCloseCode === RELAY_CLOSE_MEMBER_REVOKED || acceptUpgradeStatus === 401) {
        process.stderr.write(
          `[gateway:peer-relay] relay accept rejected or revoked for session ${sessionId} (${
            acceptCloseCode ?? acceptUpgradeStatus
          })\n`,
        );
      }
      return;
    }
    if (this.stopped) {
      consumeEarlyFrames();
      this.pendingRelayAccepts.delete(ws);
      releaseAdmission();
      void closeWebSocketQuietly(ws, 1001, "gateway shutdown");
      return;
    }

    let handshakeCloseCode: number | undefined;
    const trackHandshakeClose = (code: number) => {
      handshakeCloseCode = code;
    };
    ws.once("close", trackHandshakeClose);

    let encrypted: EncryptedPeerSocket;
    try {
      encrypted = await acceptEncryptedPeerSocket(ws, {
        candidatePsks: async () => {
          const db = await this.getDb();
          const now = this.now();
          // Inactive invite, legacy, and removed PSKs can decrypt only the pre-auth refusal frame
          // so peers immediately receive a plain-language reason or 4410 peer_removed.
          return [
            ...await listInboundPeerCandidatePsks(db, now),
            ...await listInactiveInviteRejectionPsks(db, now),
            ...await listLegacyPeerRejectionPsks(db),
            ...await listRemovedPeerRejectionPsks(db),
          ];
        },
        handshakeTimeoutMs: this.e2eHandshakeTimeoutMs,
        maxFrameBytes: MAX_PEER_FRAME_BYTES,
        maxPendingInboundFrames: E2E_MAX_PENDING_INBOUND_FRAMES,
        maxPendingInboundBytes: this.maxPreAuthBytesPerChannel,
        pendingByteBudget: channelBudget,
        consumePrebufferedFrames: consumeEarlyFrames,
      });
    } catch {
      consumeEarlyFrames();
      ws.removeListener("close", trackHandshakeClose);
      this.pendingRelayAccepts.delete(ws);
      releaseAdmission();
      if (handshakeCloseCode === RELAY_CLOSE_MEMBER_REVOKED) {
        process.stderr.write(
          `[gateway:peer-relay] relay accept closed during E2E handshake for session ${sessionId}: member revoked (4401)\n`,
        );
      }
      return;
    }

    ws.removeListener("close", trackHandshakeClose);
    this.pendingRelayAccepts.delete(ws);
    attachSocketErrorGuard(encrypted);

    if (this.stopped || encrypted.readyState !== WebSocket.OPEN) {
      releaseAdmission();
      void closeWebSocketQuietly(encrypted, 1001, "gateway shutdown");
      return;
    }

    this.pendingRelayAccepts.add(encrypted);
    const queuedPostAuthFrames: RawData[] = [];
    let authStarted = false;
    let authSettled = false;

    const cleanupAuth = () => {
      if (authSettled) return;
      authSettled = true;
      clearTimeout(authTimer);
      encrypted.removeListener("message", onPreAuthMessage);
      encrypted.removeListener("close", onPreAuthClose);
      encrypted.removeListener("error", onPreAuthError);
      this.pendingRelayAccepts.delete(encrypted);
      queuedPostAuthFrames.length = 0;
      releaseAdmission();
    };

    const authTimer = setTimeout(() => {
      if (authSettled) return;
      cleanupAuth();
      void closeWebSocketQuietly(encrypted, 4408, "peer auth timeout");
    }, this.e2eHandshakeTimeoutMs);
    authTimer.unref?.();

    const onPreAuthClose = () => {
      if (authSettled) return;
      cleanupAuth();
    };
    const onPreAuthError = () => {
      if (authSettled) return;
      cleanupAuth();
    };

    const onPreAuthMessage = (raw: RawData) => {
      if (authSettled) return;
      if (authStarted) {
        const frameLen = rawDataToBuffer(raw).byteLength;
        if (queuedPostAuthFrames.length >= 64 || !channelBudget.tryReserve(frameLen)) {
          cleanupAuth();
          void closeWebSocketQuietly(
            encrypted,
            E2E_CLOSE_BUFFER_OVERFLOW,
            "pre-auth buffer limit exceeded",
          );
          return;
        }
        queuedPostAuthFrames.push(raw);
        return;
      }
      authStarted = true;

      const buf = rawDataToBuffer(raw);
      const authFrame = parsePeerAuthFrame(buf);
      if (!authFrame) {
        cleanupAuth();
        this.logInboundAuthRefusal({
          transport: "relay",
          reason: "invalid_auth_frame",
          wsCloseCode: 4401,
        });
        void closeWebSocketQuietly(encrypted, 4401, "");
        return;
      }
      if (!isCompatibleLinkProtocol(authFrame.linkProtocolVersion)) {
        cleanupAuth();
        this.logInboundAuthRefusal({
          transport: "relay",
          reason: "incompatible_protocol",
          wsCloseCode: 4403,
          claimedNode: authFrame.node,
        });
        process.stderr.write(`[gateway:peer] ${LINK_PROTOCOL_UPDATE_MESSAGE}\n`);
        void closeWebSocketQuietly(encrypted, 4403, LINK_PROTOCOL_CLOSE_REASON);
        return;
      }

      void this.verifyInboundPeerAuth(authFrame.token, authFrame.node, authFrame.nodeId, "relay")
        .then((auth) => {
          if (authSettled) return;
          const framesToReplay = queuedPostAuthFrames.splice(0);
          cleanupAuth();
          if (this.stopped || encrypted.readyState !== WebSocket.OPEN) {
            void closeWebSocketQuietly(encrypted, 1001, "gateway shutdown");
            return;
          }
          if (!auth.ok) {
            void closeWebSocketQuietly(encrypted, auth.wsCloseCode, auth.wsReason);
            return;
          }
          if (!this.isCurrentGeneration(auth.node, auth.generation)) {
            this.logInboundAuthRefusal({
              transport: "relay",
              reason: "link_superseded",
              wsCloseCode: 1008,
              claimedNode: auth.node,
            });
            void closeWebSocketQuietly(encrypted, 1008, "link superseded");
            return;
          }
          this.attachConnection(
            auth.node,
            auth.generation,
            auth.mode,
            auth.approvalState,
            encrypted,
            "inbound",
            auth.claimedNode,
            auth.wireNodeName,
          );
          if (this.active.get(auth.node)?.ws === encrypted) {
            for (const queued of framesToReplay) {
              if (this.active.get(auth.node)?.ws !== encrypted) break;
              encrypted.emit("message", queued);
            }
          }
        })
        .catch((error) => {
          if (authSettled) return;
          cleanupAuth();
          this.logInboundAuthRefusal({
            transport: "relay",
            reason: "pre_auth_error",
            wsCloseCode: 1011,
            claimedNode: authFrame.node,
            error,
          });
          void closeWebSocketQuietly(encrypted, 1011, "peer auth error");
        });
    };

    encrypted.on("message", onPreAuthMessage);
    encrypted.once("close", onPreAuthClose);
    encrypted.once("error", onPreAuthError);
  }

  private dialOutbound(link: PeerLinkSecretRecord): void {
    const gen = link.generation;
    if (
      this.stopped ||
      (!this.allowTalkMode && link.mode === "talk") ||
      !link.url ||
      !link.tokenSecret ||
      !this.isCurrentGeneration(link.node, gen)
    ) {
      return;
    }
    const target = this.outboundTargets.get(link.node);
    if (!target || target.generation !== gen) return;
    const current = this.active.get(link.node);
    if (current?.generation === gen && current.ws.readyState === WebSocket.OPEN) {
      return;
    }
    const existingDial = this.dialOwners.get(link.node);
    if (existingDial) {
      if (existingDial.generation === gen) return;
      this.clearDialTimer(link.node);
      this.dialOwners.delete(link.node);
      this.notifyConnectAttemptSettled(link.node);
      void closeWebSocketQuietly(existingDial.ws, 1000, "dial superseded");
    }
    this.clearReconnectTimer(link.node);
    this.clearDialTimer(link.node);

    let localNodeId: string;
    try {
      localNodeId = this.requireLocalNodeId();
    } catch (error) {
      this.markDialStatus(link.node, gen, "error", {
        lastError: redactPeerText(
          error instanceof Error ? error.message : "node identity unavailable",
        ),
      });
      return;
    }

    let resolved: ReturnType<typeof resolvePeerTransportTarget>;
    try {
      resolved = resolvePeerTransportTarget(link.url);
    } catch (error) {
      this.markDialStatus(link.node, gen, "error", {
        lastError: redactPeerText(error instanceof Error ? error.message : "invalid peer URL"),
      });
      return;
    }

    this.markDialStatus(link.node, gen, "connecting", { resetRosterSync: true });

    const isRelay = resolved.kind === "relay";
    const ws = new WebSocket(resolved.wsUrl, {
      headers:
        resolved.kind === "relay"
          ? {
              [RELAY_ROLE_HEADER]: "connect",
              [RELAY_SLOT_HEADER]: resolved.slot,
            }
          : {
              authorization: `Bearer ${link.tokenSecret}`,
              "x-nexus-peer-node": this.localNodeName,
              "x-nexus-peer-node-id": localNodeId,
              "x-nexus-link-protocol": String(LINK_PROTOCOL_VERSION),
            },
      handshakeTimeout: this.dialTimeoutMs,
      maxPayload: MAX_PEER_FRAME_BYTES,
    });
    attachSocketErrorGuard(ws);
    this.pendingDialSockets.add(ws);
    const owner = { generation: gen, ws };
    this.dialOwners.set(link.node, owner);
    const lifecycleTrace = this.newPeerLifecycleTrace(link.node, gen, "outbound", isRelay ? "relay" : "direct");
    this.logPeerLifecycle(lifecycleTrace, "dial");
    const ownsDial = () => this.dialOwners.get(link.node) === owner &&
      !this.stopped && this.isCurrentGeneration(link.node, gen);
    let attached = false;
    let dialErrorRecorded = false;

    const releaseWedgedDialAndReconnect = (errorMessage: string) => {
      if (attached || !ownsDial()) return;
      this.clearDialTimer(link.node);
      this.pendingDialSockets.delete(ws);
      this.dialOwners.delete(link.node);
      this.notifyConnectAttemptSettled(link.node);
      void this.markStatusBestEffort(link.node, gen, "disconnected", {
        lastError: sanitizePeerDiagnosticText(errorMessage),
        resetRosterSync: true,
      }).then((updated) => {
        if (updated) this.notifyRosterChanged();
      });
      this.scheduleReconnect(link.node, gen);
    };

    // Guard against sockets that stay wedged in CONNECTING across sleep/wake or NAT blackholes.
    const dialTimer = setTimeout(() => {
      if (this.dialTimers.get(link.node) === dialTimer) {
        this.dialTimers.delete(link.node);
      }
      if (attached || !ownsDial() || ws.readyState === WebSocket.OPEN) return;
      const timeoutMsg = `peer connection timed out after ${Math.ceil(this.dialTimeoutMs / 1000)}s`;
      dialErrorRecorded = true;
      void this.markStatusBestEffort(link.node, gen, "disconnected", {
        lastError: timeoutMsg,
        resetRosterSync: true,
      }).then((updated) => {
        if (updated) this.changeBus.publish("peer-links");
      });
      try {
        ws.terminate();
      } catch {
        /* ignore */
      }
      // Safety net in case a half-open socket never emits `close` after `terminate()`.
      const fallback = setTimeout(() => {
        releaseWedgedDialAndReconnect(timeoutMsg);
      }, 50);
      fallback.unref?.();
    }, this.dialTimeoutMs + 50);
    dialTimer.unref?.();
    this.dialTimers.set(link.node, dialTimer);

    const earlyFrames: BufferedRawFrame[] = [];
    let earlyOverflow = false;
    let earlyBytes = 0;
    let earlyDetached = false;
    const onEarlyMessage = (raw: RawData, isBinary: boolean) => {
      if (earlyOverflow || earlyDetached) return;
      const data = rawDataToBuffer(raw);
      if (
        earlyFrames.length >= E2E_MAX_PENDING_INBOUND_FRAMES ||
        earlyBytes + data.byteLength > this.maxPreAuthBytesPerChannel
      ) {
        earlyOverflow = true;
        earlyFrames.length = 0;
        earlyBytes = 0;
        void closeWebSocketQuietly(ws, E2E_CLOSE_BUFFER_OVERFLOW, "pre-auth buffer limit exceeded");
        return;
      }
      earlyBytes += data.byteLength;
      earlyFrames.push({ data, isBinary });
    };
    ws.on("message", onEarlyMessage);
    const consumeEarlyFrames = (): BufferedRawFrame[] => {
      if (!earlyDetached) {
        earlyDetached = true;
        ws.removeListener("message", onEarlyMessage);
      }
      earlyBytes = 0;
      return earlyFrames.splice(0);
    };

    const completeAttach = (peerWs: PeerSocket) => {
      this.clearDialTimer(link.node);
      if (!ownsDial()) {
        void closeWebSocketQuietly(peerWs, 1000, "dial superseded");
        return;
      }
      const activeConn = this.active.get(link.node);
      if (
        activeConn &&
        activeConn.generation === gen &&
        activeConn.ws !== peerWs &&
        activeConn.ws.readyState === WebSocket.OPEN
      ) {
        this.dialOwners.delete(link.node);
        void closeWebSocketQuietly(peerWs, 1000, "active connection already open");
        return;
      }
      this.dialOwners.delete(link.node);
      attached = true;
      const currentTarget = this.outboundTargets.get(link.node);
      const effectiveMode =
        currentTarget && currentTarget.generation === gen ? currentTarget.mode : link.mode;
      this.attachConnection(
        link.node,
        gen,
        effectiveMode,
        link.approvalState,
        peerWs,
        "outbound",
        undefined,
        link.wireNodeName,
        lifecycleTrace,
      );
    };

    ws.once("open", () => {
      this.clearDialTimer(link.node);
      const currentTarget = this.outboundTargets.get(link.node);
      if (
        earlyOverflow ||
        !ownsDial() ||
        this.stopped ||
        !this.isCurrentGeneration(link.node, gen) ||
        !currentTarget ||
        currentTarget.generation !== gen
      ) {
        consumeEarlyFrames();
        this.pendingDialSockets.delete(ws);
        void closeWebSocketQuietly(ws, 1000, "link superseded");
        return;
      }
      if (!isRelay) {
        const prebuffered = consumeEarlyFrames();
        this.pendingDialSockets.delete(ws);
        completeAttach(ws);
        if (this.active.get(link.node)?.ws === ws) {
          for (const frame of prebuffered) {
            if (this.active.get(link.node)?.ws !== ws) break;
            ws.emit("message", frame.data);
          }
        }
        return;
      }
      const psk = hashPeerTokenRaw(link.tokenSecret!);
      void connectEncryptedPeerSocket(ws, {
        psk,
        handshakeTimeoutMs: this.e2eHandshakeTimeoutMs,
        maxFrameBytes: MAX_PEER_FRAME_BYTES,
        maxPendingInboundFrames: E2E_MAX_PENDING_INBOUND_FRAMES,
        maxPendingInboundBytes: this.maxPreAuthBytesPerChannel,
        consumePrebufferedFrames: consumeEarlyFrames,
      })
        .then((encrypted) => {
          psk.fill(0);
          this.pendingDialSockets.delete(ws);
          attachSocketErrorGuard(encrypted);
          const latestTarget = this.outboundTargets.get(link.node);
          if (
            this.stopped ||
            !ownsDial() ||
            !this.isCurrentGeneration(link.node, gen) ||
            !latestTarget ||
            latestTarget.generation !== gen ||
            encrypted.readyState !== WebSocket.OPEN
          ) {
            void closeWebSocketQuietly(encrypted, 1000, "link superseded");
            return;
          }
          encrypted.send(
            JSON.stringify({
              t: "peer.auth",
              linkProtocolVersion: LINK_PROTOCOL_VERSION,
              node: this.localNodeName,
              nodeId: this.localNodeId,
              token: link.tokenSecret!,
            }),
          );
          completeAttach(encrypted);
        })
        .catch((error) => {
          psk.fill(0);
          consumeEarlyFrames();
          this.pendingDialSockets.delete(ws);
          if (attached || !ownsDial()) return;
          const errMsg = error instanceof Error ? error.message : "e2e handshake failed";
          dialErrorRecorded = true;
          this.markDialStatus(link.node, gen, "error", {
            lastError: sanitizePeerDiagnosticText(errMsg),
            resetRosterSync: true,
          });
          if (ws.readyState !== WebSocket.CLOSED) {
            try {
              ws.terminate();
            } catch {
              /* ignore */
            }
          }
          // If `close` already fired before `.catch` ran (or never fires), release dial owner and reconnect.
          const fallback = setTimeout(() => {
            releaseWedgedDialAndReconnect(errMsg);
          }, 50);
          fallback.unref?.();
        });
    });

    let unexpectedResponseHandled = false;
    ws.on("unexpected-response", (_req, res) => {
      const removedHeader = res.headers[PEER_REMOVED_HEADER];
      const status = res.statusCode;
      const rawInviteErr = res.headers["x-nexus-invite-error"];
      const inviteErr = typeof rawInviteErr === "string" ? rawInviteErr.trim() : "";
      const plain =
        inviteErr === "expired"
          ? "This invitation has expired. Ask the other computer for a new invitation."
          : inviteErr === "used"
            ? "This invitation has already been used. Ask the other computer for a new invitation."
            : inviteErr === "refused"
              ? "This invitation was revoked or refused. Ask the other computer for a new invitation."
              : inviteErr === "invalid"
                ? "This invitation code is not valid for this computer."
                : undefined;
      res.resume();
      if (!attached && ownsDial() && status === 403 && removedHeader === "1") {
        unexpectedResponseHandled = true;
        dialErrorRecorded = true;
        this.clearDialTimer(link.node);
        consumeEarlyFrames();
        this.pendingDialSockets.delete(ws);
        this.dialOwners.delete(link.node);
        this.notifyConnectAttemptSettled(link.node);
        this.applyRemoteRemovalOrRetry(
          link.node,
          gen,
          "peer_removed_on_reconnect",
          "outbound",
          link.linkId,
        );
        ws.close();
        return;
      }
      if (plain && !attached && ownsDial()) {
        unexpectedResponseHandled = true;
        dialErrorRecorded = true;
        this.clearDialTimer(link.node);
        consumeEarlyFrames();
        this.pendingDialSockets.delete(ws);
        this.dialOwners.delete(link.node);
        this.cancelReconnect(link.node);
        this.outboundTargets.delete(link.node);
        this.notifyConnectAttemptSettled(link.node);
        void this.markStatusBestEffort(link.node, gen, "error", {
          lastError: plain,
          resetRosterSync: true,
        }).then((updated) => {
          if (updated) this.notifyRosterChanged();
        });
        ws.close();
        return;
      }
      if (!attached && ownsDial() && status) {
        unexpectedResponseHandled = true;
        dialErrorRecorded = true;
        this.markDialStatus(link.node, gen, "error", {
          lastError: `Unexpected server response: ${status}`,
          resetRosterSync: true,
        });
      }
      ws.close();
    });

    ws.on("error", (error) => {
      if (attached || !ownsDial() || unexpectedResponseHandled) return;
      dialErrorRecorded = true;
      this.markDialStatus(link.node, gen, "error", {
        lastError: sanitizePeerDiagnosticText(error.message || "peer connection error"),
        resetRosterSync: true,
      });
    });

    ws.once("close", (code, reason) => {
      this.clearDialTimer(link.node);
      consumeEarlyFrames();
      this.pendingDialSockets.delete(ws);
      if (!attached) this.logPeerLifecycle(lifecycleTrace, "dial_close", { code });
      if (attached || !ownsDial()) return;
      this.dialOwners.delete(link.node);
      this.notifyConnectAttemptSettled(link.node);
      const closeDetail = reason.toString("utf8").trim();
      if (code === PEER_CLOSE_REMOVED) {
        this.applyRemoteRemovalOrRetry(
          link.node,
          gen,
          closeDetail || "peer_removed_on_reconnect",
          "outbound",
          link.linkId,
        );
        return;
      }
      const nonReconnectable = isNonReconnectablePeerClose(code, closeDetail);
      const closeError = describePeerCloseError(code, reason, isRelay);
      const effectiveError =
        closeError && !(code === 1006 && !closeDetail && dialErrorRecorded)
          ? closeError
          : nonReconnectable
            ? sanitizePeerDiagnosticText(closeDetail || defaultCloseErrorForCode(code))
            : undefined;
      if (nonReconnectable) {
        this.cancelReconnect(link.node);
        this.outboundTargets.delete(link.node);
      }
      void this.markStatusBestEffort(link.node, gen, nonReconnectable ? "error" : "disconnected", {
        ...(effectiveError ? { lastError: effectiveError } : {}),
        resetRosterSync: true,
      }).then((updated) => {
        if (updated) this.notifyRosterChanged();
      });
      if (!nonReconnectable) {
        this.scheduleReconnect(link.node, gen);
      }
    });
  }

  private attachConnection(
    node: string,
    generation: number,
    mode: PeerLinkMode,
    approvalState: PeerLinkApprovalState,
    ws: PeerSocket,
    direction: "inbound" | "outbound",
    claimedRemoteNode?: string,
    wireNodeName?: string,
    outboundTrace?: PeerLifecycleTrace,
  ): void {
    attachSocketErrorGuard(ws);
    this.socketContexts.set(ws, { peer: node, direction });
    if (!this.allowTalkMode && mode === "talk") {
      void closeWebSocketQuietly(
        ws,
        4403,
        "talk-only peer links are disabled by default; owner links only",
      );
      return;
    }
    if (this.stopped || !this.isCurrentGeneration(node, generation)) {
      void closeWebSocketQuietly(ws, 1008, "link superseded");
      return;
    }
    // An authenticated incoming socket or completed owned dial wins. Any queued
    // timer / older in-flight dial must not replace it after an asynchronous await.
    this.clearReconnectTimer(node);
    const pendingDial = this.dialOwners.get(node);
    if (pendingDial) {
      this.dialOwners.delete(node);
      if (pendingDial.ws !== ws) {
        void closeWebSocketQuietly(pendingDial.ws, 1000, "dial superseded");
      }
    }
    const lifecycleTrace = outboundTrace ?? this.newPeerLifecycleTrace(
      node,
      generation,
      direction,
      ws instanceof EncryptedPeerSocket ? "relay" : "direct",
    );
    const previous = this.active.get(node);
    if (previous && previous.ws !== ws) {
      this.active.delete(node);
      if (previous.lifecycleTrace) previous.lifecycleTrace.localCloseCause ??= "manager_replacement";
      const replacedAt = this.now();
      this.logPeerLifecycle(previous.lifecycleTrace, "replacement", { successorId: lifecycleTrace?.id });
      this.logAbnormalTeardown({
        peer: node,
        direction: previous.direction,
        reason: "replaced_by_newer_connection",
        closeCode: 1000,
      });
      void this.recordDisconnectTimestampBestEffort(node, previous.generation, replacedAt);
      this.cleanupConnectionState(previous, "replaced by newer connection");
      void closeWebSocketQuietly(previous.ws, 1000, "replaced");
    }

    const conn: ActivePeerConnection = {
      node,
      wireNodeName: wireNodeName ?? claimedRemoteNode ?? node,
      generation,
      mode,
      approvalState,
      ws,
      direction,
      remoteNodeId: undefined,
      handshakeComplete: false,
      controlChain: Promise.resolve(),
      lastActivityAt: this.now(),
      inboundFrameSeq: 0,
      lifecycleTrace,
      livenessProbeWaiters: new Set(),
      pendingRpcs: new Map(),
      outboundStreams: new Map(),
      inboundStreams: new Map(),
    };
    this.active.set(node, conn);
    this.logPeerLifecycle(lifecycleTrace, "attached");

    const isRelayTransport = ws instanceof EncryptedPeerSocket;
    const effectiveHeartbeatIdleTimeoutMs = isRelayTransport
      ? this.relayHeartbeatIdleTimeoutMs
      : this.heartbeatIdleTimeoutMs;

    conn.pingTimer = setInterval(() => {
      const currentLabel = conn.node;
      if (
        this.stopped ||
        this.active.get(currentLabel) !== conn ||
        !this.isCurrentGeneration(currentLabel, generation)
      ) {
        clearInterval(conn.pingTimer);
        return;
      }
      const activityAgeMs = Math.max(0, this.now() - conn.lastActivityAt);
      if (activityAgeMs > effectiveHeartbeatIdleTimeoutMs) {
        if (lifecycleTrace) lifecycleTrace.localCloseCause ??= "heartbeat_timeout";
        this.logAbnormalTeardown({
          peer: currentLabel,
          direction,
          reason: "heartbeat_timeout",
          closeCode: 1006,
        });
        ws.terminate();
        return;
      }
      if (ws.readyState === WebSocket.OPEN) {
        this.sendFrame(ws, { t: "peer.ping", ts: this.now() });
      }
    }, this.pingIntervalMs);

    ws.on("pong", () => {
      const currentLabel = conn.node;
      if (!this.isCurrentGeneration(currentLabel, generation) || this.active.get(currentLabel) !== conn) {
        return;
      }
      conn.lastActivityAt = this.now();
      conn.inboundFrameSeq += 1;
      this.notifyLivenessProbeWaiters(conn);
    });

    ws.on("message", (raw) => {
      const currentLabel = conn.node;
      if (!this.isCurrentGeneration(currentLabel, generation) || this.active.get(currentLabel) !== conn) {
        return;
      }
      conn.lastActivityAt = this.now();
      conn.inboundFrameSeq += 1;
      this.notifyLivenessProbeWaiters(conn);
      const buf = typeof raw === "string" || Buffer.isBuffer(raw)
        ? raw
        : Array.isArray(raw)
          ? Buffer.concat(raw)
          : Buffer.from(raw);
      const frame = parsePeerFrame(buf);
      if (!frame) {
        void closeWebSocketQuietly(ws, 1008, "invalid peer frame");
        return;
      }
      if (
        frame.t === "peer.hello" ||
        frame.t === "peer.welcome" ||
        frame.t === "peer.approval" ||
        frame.t === "peer.owner" ||
        frame.t === "peer.mode" ||
        frame.t === "peer.removed"
      ) {
        conn.controlChain = conn.controlChain
          .then(() => this.handleFrame(conn, frame))
          .catch((error) => {
            this.logFrameError(conn, frame.t, error);
          });
      } else {
        void conn.controlChain
          .then(() => this.handleFrame(conn, frame))
          .catch((error) => {
            this.logFrameError(conn, frame.t, error);
          });
      }
    });

    ws.on("error", () => {
      // Close event handles cleanup and reconnect scheduling.
    });

    ws.once("close", (code, reason) => {
      const currentLabel = conn.node;
      const wasActive = this.active.get(currentLabel) === conn;
      this.logPeerLifecycle(lifecycleTrace, "close", { code, wasActive, lastActivityAt: conn.lastActivityAt });
      if (wasActive) {
        this.active.delete(currentLabel);
      }
      this.cleanupConnectionState(conn, "peer link disconnected", {
        clearSharedPresence: wasActive,
      });
      this.notifyConnectAttemptSettled(currentLabel);
      if (wasActive && !this.stopped && this.isCurrentGeneration(currentLabel, generation)) {
        this.lastRosterDigestByPeer.delete(currentLabel);
        const closeDetail = reason.toString("utf8").trim();
        if (code === PEER_CLOSE_REMOVED) {
          this.applyRemoteRemovalOrRetry(
            currentLabel,
            generation,
            closeDetail || "peer_removed_on_reconnect",
            direction,
          );
          return;
        }
        const nonReconnectable = isNonReconnectablePeerClose(code, closeDetail);
        const closeError = describePeerCloseError(code, reason, isRelayTransport);
        if (nonReconnectable) {
          this.cancelReconnect(currentLabel);
          this.outboundTargets.delete(currentLabel);
        }
        void this.markStatusBestEffort(currentLabel, generation, nonReconnectable ? "error" : "disconnected", {
          ...(closeError
            ? { lastError: closeError }
            : nonReconnectable
              ? { lastError: sanitizePeerDiagnosticText(closeDetail || defaultCloseErrorForCode(code)) }
              : {}),
          resetRosterSync: true,
        }).then((updated) => {
          // Remote agents stay in SQLite and project as `presence: "unreachable"`.
          if (updated) this.notifyRosterChanged();
        });
        const target = this.outboundTargets.get(currentLabel);
        if (!nonReconnectable && direction === "outbound" && target && target.generation === generation) {
          this.scheduleReconnect(currentLabel, generation);
        }
      }
    });

    if (direction === "outbound") {
      void this.sharedOwnerEmail().then((ownerEmail) => {
        if (this.stopped || this.active.get(conn.node) !== conn || ws.readyState !== WebSocket.OPEN) {
          return;
        }
        this.sendFrame(ws, {
          t: "peer.hello",
          version: PEER_PROTOCOL_VERSION,
          linkProtocolVersion: LINK_PROTOCOL_VERSION,
          node: this.localNodeName,
          nodeId: this.localNodeId,
          ownerName: this.localOwnerName,
          ...(ownerEmail ? { ownerEmail } : {}),
          fingerprint: this.localFingerprint,
          ...(this.localNexusVersion ? { nexusVersion: this.localNexusVersion } : {}),
          capabilities: [...DEFAULT_PEER_CAPABILITIES],
        });
      });
    }
  }

  private async handleFrame(conn: ActivePeerConnection, frame: PeerFrame): Promise<void> {
    if (
      this.stopped ||
      this.active.get(conn.node) !== conn ||
      !this.isCurrentGeneration(conn.node, conn.generation)
    ) {
      return;
    }
    if ((frame.t === "peer.hello" || frame.t === "peer.welcome")
      && !isCompatibleLinkProtocol(frame.linkProtocolVersion)) {
      this.cancelReconnect(conn.node);
      this.outboundTargets.delete(conn.node);
      void this.markStatusBestEffort(conn.node, conn.generation, "error", {
        lastError: LINK_PROTOCOL_UPDATE_MESSAGE, resetRosterSync: true,
      });
      void closeWebSocketQuietly(conn.ws, 4403, LINK_PROTOCOL_CLOSE_REASON);
      return;
    }

    switch (frame.t) {
      case "peer.hello": {
        if (!this.allowTalkMode && conn.mode === "talk") {
          this.active.delete(conn.node);
          this.cleanupConnectionState(conn, "talk-only peer links are disabled");
          void closeWebSocketQuietly(
            conn.ws,
            4403,
            "talk-only peer links are disabled by default; owner links only",
          );
          return;
        }
        if (conn.direction !== "inbound") {
          void closeWebSocketQuietly(conn.ws, 1008, "unexpected peer.hello on outbound link");
          return;
        }
        // Verify pinned remote nodeId on the already-authenticated link so a renamed
        // computer (same nodeId + signing key/PSK) keeps its link; unpinned links still
        // require the expected wire node name before pinning.
        const db = await this.getDb();
        const wireNodeChanged = await this.verifyHandshakePeerIdentity(db, conn, frame.node, frame.nodeId);
        if (wireNodeChanged === undefined) {
          return;
        }
        const repeated = conn.handshakeComplete;
        conn.handshakeComplete = true;
        conn.capabilities = new Set(frame.capabilities);
        this.logPeerHandshake(conn, repeated);
        if (frame.ownerName || frame.fingerprint || frame.nexusVersion || wireNodeChanged) {
          await setPeerLinkMetadata(db, conn.node, {
            ...(frame.ownerName ? { ownerName: frame.ownerName } : {}),
            ...(frame.fingerprint ? { fingerprint: frame.fingerprint } : {}),
            ...(frame.nexusVersion ? { remoteNexusVersion: frame.nexusVersion } : {}),
            ...(wireNodeChanged ? { wireNodeName: frame.node } : {}),
            expectedGeneration: conn.generation,
            now: this.now(),
          });
        }
        const ownerEmail = await this.sharedOwnerEmail();
        this.sendFrame(conn.ws, {
          t: "peer.welcome",
          version: PEER_PROTOCOL_VERSION,
          linkProtocolVersion: LINK_PROTOCOL_VERSION,
          node: this.localNodeName,
          nodeId: this.localNodeId,
          ownerName: this.localOwnerName,
          ...(ownerEmail ? { ownerEmail } : {}),
          fingerprint: this.localFingerprint,
          ...(this.localNexusVersion ? { nexusVersion: this.localNexusVersion } : {}),
          approvalState: conn.approvalState,
          capabilities: [...DEFAULT_PEER_CAPABILITIES],
        });
        // Keep `roster_synced = 0` until the current connection commits a fresh snapshot.
        await this.markStatusBestEffort(conn.node, conn.generation, "connected", {
          lastError: null,
          resetRosterSync: true,
        });
        this.changeBus.publish("peer-links");
        if (conn.approvalState === "approved") {
          this.sendTalkModeReconciliationIfDowngraded(conn);
          await this.pushLocalRosterTo(conn);
          this.notifyPeerConnected(conn.node);
        }
        return;
      }
      case "peer.welcome": {
        if (!this.allowTalkMode && conn.mode === "talk") {
          this.active.delete(conn.node);
          this.cleanupConnectionState(conn, "talk-only peer links are disabled");
          void closeWebSocketQuietly(
            conn.ws,
            4403,
            "talk-only peer links are disabled by default; owner links only",
          );
          return;
        }
        if (conn.direction !== "outbound") {
          void closeWebSocketQuietly(conn.ws, 1008, "peer.welcome is host-originated only");
          return;
        }
        // Verify pinned remote nodeId on the already-authenticated link so a renamed
        // computer (same nodeId + signing key/PSK) keeps its link; unpinned links still
        // require the expected wire node name before pinning.
        const db = await this.getDb();
        const wireNodeChanged = await this.verifyHandshakePeerIdentity(db, conn, frame.node, frame.nodeId);
        if (wireNodeChanged === undefined) {
          return;
        }
        const repeated = conn.handshakeComplete;
        conn.handshakeComplete = true;
        conn.capabilities = new Set(frame.capabilities);
        this.logPeerHandshake(conn, repeated);
        this.reconnectAttempts.delete(conn.node);
        const nextApproval = frame.approvalState ?? conn.approvalState;
        conn.approvalState = nextApproval;
        await setPeerLinkMetadata(db, conn.node, {
          ...(frame.ownerName ? { ownerName: frame.ownerName } : {}),
          ...(frame.fingerprint ? { fingerprint: frame.fingerprint } : {}),
          ...(frame.nexusVersion ? { remoteNexusVersion: frame.nexusVersion } : {}),
          ...(wireNodeChanged ? { wireNodeName: frame.node } : {}),
          approvalState: nextApproval,
          expectedGeneration: conn.generation,
          now: this.now(),
        });
        // Keep `roster_synced = 0` until the current connection commits a fresh snapshot.
        await this.markStatusBestEffort(conn.node, conn.generation, "connected", {
          lastError: null,
          resetRosterSync: true,
        });
        this.changeBus.publish("peer-links");
        if (nextApproval === "refused") {
          this.cancelReconnect(conn.node);
          this.outboundTargets.delete(conn.node);
          this.active.delete(conn.node);
          this.cleanupConnectionState(conn, "link refused");
          void closeWebSocketQuietly(conn.ws, 1008, "link refused");
          this.notifyRosterChanged();
          return;
        }
        if (nextApproval === "approved") {
          this.sendTalkModeReconciliationIfDowngraded(conn);
          await this.pushLocalRosterTo(conn);
          this.notifyPeerConnected(conn.node);
        }
        return;
      }
      case "peer.removed": {
        if (frame.nodeId && conn.remoteNodeId && frame.nodeId !== conn.remoteNodeId) {
          void closeWebSocketQuietly(conn.ws, 1008, "peer removed node identity mismatch");
          return;
        }
        this.applyRemoteRemovalOrRetry(
          conn.node,
          conn.generation,
          frame.reason ?? "removed_by_peer",
          conn.direction,
        );
        return;
      }
      case "peer.owner": {
        if (!conn.handshakeComplete || conn.approvalState !== "approved") {
          return;
        }
        const db = await this.getDb();
        await setPeerLinkMetadata(db, conn.node, {
          ownerName: frame.ownerName,
          expectedGeneration: conn.generation,
          now: this.now(),
        });
        this.changeBus.publish("peer-links");
        this.notifyRosterChanged();
        return;
      }
      case "peer.mode": {
        if (!conn.handshakeComplete || conn.approvalState !== "approved") {
          return;
        }
        if (frame.nodeId && conn.remoteNodeId && frame.nodeId !== conn.remoteNodeId) {
          void closeWebSocketQuietly(conn.ws, 1008, "peer mode node identity mismatch");
          return;
        }
        const db = await this.getDb();
        const link = await getPeerLink(db, conn.node);
        if (
          !link ||
          link.generation !== conn.generation ||
          link.approvalState !== "approved" ||
          !link.linkId
        ) {
          return;
        }
        const pending = this.pendingModeRequests.get(conn.node);
        if (frame.mode === "talk") {
          if (frame.phase === "declined") {
            if (pending?.direction === "outbound") {
              this.pendingModeRequests.delete(conn.node);
              this.changeBus.publish("peer-links");
            }
            return;
          }
          if (frame.phase === "applied") {
            this.pendingModeRequests.delete(conn.node);
            if (conn.mode !== "talk" || link.mode !== "talk") {
              await this.applyLinkModeChange(conn.node, "talk", conn.generation);
            } else {
              this.changeBus.publish("peer-links");
            }
          }
          return;
        }
        // frame.mode === "owner": never allow unsolicited silent upgrade.
        if (frame.phase === "request") {
          if (conn.mode === "owner" && link.mode === "owner") {
            if (conn.ws.readyState === WebSocket.OPEN) {
              this.sendFrame(conn.ws, {
                t: "peer.mode",
                mode: "owner",
                phase: "applied",
                nodeId: this.localNodeId,
                updatedAt: this.now(),
              });
            }
            return;
          }
          if (
            pending &&
            pending.direction === "outbound" &&
            pending.mode === "owner" &&
            pending.generation === conn.generation &&
            pending.linkId === link.linkId
          ) {
            this.pendingModeRequests.delete(conn.node);
            await this.applyLinkModeChange(conn.node, "owner", conn.generation);
            if (conn.ws.readyState === WebSocket.OPEN) {
              this.sendFrame(conn.ws, {
                t: "peer.mode",
                mode: "owner",
                phase: "applied",
                nodeId: this.localNodeId,
                updatedAt: this.now(),
              });
            }
            return;
          }
          this.pendingModeRequests.set(conn.node, {
            direction: "inbound",
            mode: "owner",
            requestedAt: this.now(),
            generation: conn.generation,
            linkId: link.linkId,
          });
          this.changeBus.publish("peer-links");
          return;
        }
        if (frame.phase === "applied") {
          // Crossed simultaneous owner upgrade requests both clear outbound pending when
          // handling each other's request frame and both emit `applied`; accept idempotently
          // when already in owner mode, while still refusing unsolicited upgrades from talk.
          if (conn.mode === "owner" && link.mode === "owner") {
            this.pendingModeRequests.delete(conn.node);
            return;
          }
          const matched =
            pending &&
            pending.direction === "outbound" &&
            pending.mode === "owner" &&
            pending.generation === conn.generation &&
            pending.linkId === link.linkId;
          if (!matched) {
            void closeWebSocketQuietly(conn.ws, 1008, "unsolicited owner mode upgrade refused");
            return;
          }
          this.pendingModeRequests.delete(conn.node);
          await this.applyLinkModeChange(conn.node, "owner", conn.generation);
        }
        return;
      }
      case "peer.approval": {
        if (conn.direction !== "outbound") {
          // Only the local host owner may transition an inbound link's approval state; an invitee
          // can NEVER approve or mutate the host's pending row over the wire.
          void closeWebSocketQuietly(conn.ws, 1008, "peer.approval is host-originated only");
          return;
        }
        conn.approvalState = frame.state;
        const db = await this.getDb();
        await setPeerLinkMetadata(db, conn.node, {
          approvalState: frame.state,
          ...(frame.ownerName ? { ownerName: frame.ownerName } : {}),
          expectedGeneration: conn.generation,
          now: this.now(),
        });
        this.changeBus.publish("peer-links");
        if (frame.state === "refused") {
          const ts = this.now();
          this.cancelReconnect(conn.node);
          this.outboundTargets.delete(conn.node);
          this.lastRosterDigestByPeer.delete(conn.node);
          this.active.delete(conn.node);
          this.cleanupConnectionState(conn, "link refused");
          void closeWebSocketQuietly(conn.ws, 1008, "link refused");
          await setPeerLinkStatus(db, conn.node, "disconnected", {
            lastError: null,
            resetRosterSync: true,
            expectedGeneration: conn.generation,
            now: ts,
          });
          await recordPeerLinkDisconnectedAt(db, conn.node, {
            expectedGeneration: conn.generation,
            now: ts,
          });
          this.notifyRosterChanged();
          return;
        }
        if (frame.state === "approved") {
          const target = this.outboundTargets.get(conn.node);
          if (target) target.approvalState = "approved";
          await this.pushLocalRosterTo(conn);
          this.notifyPeerConnected(conn.node);
          this.notifyRosterChanged();
        }
        return;
      }
      case "peer.ping": {
        this.sendFrame(conn.ws, { t: "peer.pong", ts: frame.ts });
        return;
      }
      case "peer.pong": {
        return;
      }
      case "roster.snapshot": {
        if (!conn.handshakeComplete) return;
        const expectedWireNode = conn.wireNodeName ?? conn.node;
        if (frame.node !== expectedWireNode) {
          void closeWebSocketQuietly(conn.ws, 1008, "roster snapshot node mismatch");
          return;
        }
        if (!this.isCurrentGeneration(conn.node, conn.generation)) return;
        const db = await this.getDb();
        const committed = await replacePeerRemoteAgents(db, conn.node, frame.agents, {
          expectedGeneration: conn.generation,
          revision: frame.revision,
          now: this.now(),
        });
        if (committed && this.isCurrentGeneration(conn.node, conn.generation)) {
          this.notifyRosterChanged();
        }
        return;
      }
      case "rpc.request": {
        if (!conn.handshakeComplete) return;
        if (conn.approvalState !== "approved") {
          this.sendFrame(conn.ws, {
            t: "rpc.response",
            id: frame.id,
            ok: false,
            error: {
              code: "link_pending_approval",
              message: `peer link ${conn.node} is waiting for approval`,
              status: 403,
            },
          });
          return;
        }
        const handler = this.rpcHandlers.get(frame.method);
        if (!handler) {
          this.sendFrame(conn.ws, {
            t: "rpc.response",
            id: frame.id,
            ok: false,
            error: {
              code: "unsupported_method",
              message: `peer RPC method not permitted at border: ${frame.method}`,
              status: 403,
            },
          });
          return;
        }
        try {
          const result = await handler(frame.params, {
            peerNode: conn.node,
            wireNodeName: conn.wireNodeName ?? conn.node,
            linkGeneration: conn.generation,
            linkMode: conn.mode,
          });
          if (!this.isCurrentGeneration(conn.node, conn.generation)) return;
          this.sendFrame(conn.ws, {
            t: "rpc.response",
            id: frame.id,
            ok: true,
            result,
          });
        } catch (error) {
          if (!this.isCurrentGeneration(conn.node, conn.generation)) return;
          const peerErr = error instanceof PeerLinkError ? error : undefined;
          this.sendFrame(conn.ws, {
            t: "rpc.response",
            id: frame.id,
            ok: false,
            error: {
              code: peerErr?.code ?? "rpc_error",
              message: error instanceof Error ? error.message : "peer RPC failed",
              status: peerErr?.status ?? 500,
            },
          });
        }
        return;
      }
      case "rpc.response": {
        const pending = conn.pendingRpcs.get(frame.id);
        if (!pending) return;
        conn.pendingRpcs.delete(frame.id);
        clearTimeout(pending.timer);
        if (frame.ok) {
          pending.resolve(frame.result);
        } else {
          pending.reject(
            new PeerLinkError(
              String(frame.error?.code ?? "rpc_error"),
              frame.error?.message ?? "peer RPC failed",
              frame.error?.status ?? 502,
            ),
          );
        }
        return;
      }
      case "stream.open": {
        if (!conn.handshakeComplete) return;
        if (conn.approvalState !== "approved") {
          this.sendFrame(conn.ws, {
            t: "stream.close",
            streamId: frame.streamId,
            reason: "link_pending_approval",
          });
          return;
        }
        const handler = this.streamHandlers.get(frame.kind);
        if (!handler) {
          this.sendFrame(conn.ws, {
            t: "stream.close",
            streamId: frame.streamId,
            reason: `unsupported stream kind: ${frame.kind}`,
          });
          return;
        }
        const abort = new AbortController();
        const streamState: InboundPeerStreamState = { abort, bufferedInputs: [] };
        conn.inboundStreams.set(frame.streamId, streamState);
        const emitter: PeerStreamEmitter = {
          send: (data) => {
            if (
              !abort.signal.aborted &&
              conn.ws.readyState === WebSocket.OPEN &&
              this.isCurrentGeneration(conn.node, conn.generation)
            ) {
              this.sendFrame(conn.ws, { t: "stream.event", streamId: frame.streamId, data });
            }
          },
          close: (reason) => {
            if (conn.inboundStreams.delete(frame.streamId)) {
              abort.abort();
              if (conn.ws.readyState === WebSocket.OPEN) {
                this.sendFrame(conn.ws, { t: "stream.close", streamId: frame.streamId, reason });
              }
            }
          },
        };
        const onInput = (cb: (data: unknown) => void) => {
          streamState.onInput = cb;
          if (streamState.bufferedInputs.length > 0 && !abort.signal.aborted) {
            const pending = streamState.bufferedInputs.splice(0);
            for (const item of pending) {
              if (abort.signal.aborted) break;
              cb(item);
            }
          }
        };
        void Promise.resolve(
          handler(frame.params, {
            peerNode: conn.node,
            wireNodeName: conn.wireNodeName ?? conn.node,
            linkGeneration: conn.generation,
            linkMode: conn.mode,
            streamId: frame.streamId,
            emitter,
            signal: abort.signal,
            onInput,
          }),
        ).catch((error) => {
          emitter.close(error instanceof Error ? error.message : "stream error");
        });
        return;
      }
      case "stream.event": {
        const sub = conn.outboundStreams.get(frame.streamId);
        if (sub) sub.onEvent(frame.data);
        return;
      }
      case "stream.input": {
        const inbound = conn.inboundStreams.get(frame.streamId);
        if (inbound && !inbound.abort.signal.aborted) {
          if (inbound.onInput) {
            inbound.onInput(frame.data);
          } else if (inbound.bufferedInputs.length < 256) {
            inbound.bufferedInputs.push(frame.data);
          }
        }
        return;
      }
      case "stream.close": {
        const outbound = conn.outboundStreams.get(frame.streamId);
        if (outbound) {
          conn.outboundStreams.delete(frame.streamId);
          outbound.onClose?.(frame.reason);
        }
        const inbound = conn.inboundStreams.get(frame.streamId);
        if (inbound) {
          conn.inboundStreams.delete(frame.streamId);
          inbound.abort.abort();
        }
        return;
      }
      case "bus.deliver": {
        if (!conn.handshakeComplete || conn.approvalState !== "approved") return;
        const wireName = conn.wireNodeName ?? conn.node;
        const normalizedOriginNode = frame.originNode === wireName ? conn.node : frame.originNode;
        const normalizedVia = frame.via.map((entry) => (entry === wireName ? conn.node : entry));
        // Loop guard: reject any frame that already traversed this node.
        if (
          normalizedVia.includes(this.localNodeName) ||
          normalizedOriginNode === this.localNodeName
        ) {
          return;
        }
        if (this.busHandler && this.isCurrentGeneration(conn.node, conn.generation)) {
          await this.busHandler(
            {
              ...frame,
              originNode: normalizedOriginNode,
              via: normalizedVia,
            },
            {
              peerNode: conn.node,
              wireNodeName: wireName,
              linkGeneration: conn.generation,
              linkMode: conn.mode,
            },
          );
        }
        return;
      }
    }
  }

  /**
   * Bind/verify handshake identity against pinned `remoteNodeId`.
   * Returns `true` if `wireNodeName` changed on an already-pinned matching link,
   * `false` if unchanged, or `undefined` if the handshake was rejected/superseded.
   */
  private async verifyHandshakePeerIdentity(
    db: Client,
    conn: ActivePeerConnection,
    frameNode: string,
    frameNodeId: string | undefined,
  ): Promise<boolean | undefined> {
    const expectedWireNode = conn.wireNodeName ?? conn.node;
    const wireNodeChanged = frameNode !== expectedWireNode;
    if (wireNodeChanged) {
      const persisted = await getPeerLink(db, conn.node);
      if (
        this.stopped ||
        this.active.get(conn.node) !== conn ||
        !this.isCurrentGeneration(conn.node, conn.generation)
      ) {
        return undefined;
      }
      const alreadyPinned = Boolean(persisted?.remoteNodeId?.trim());
      if (!alreadyPinned) {
        void closeWebSocketQuietly(conn.ws, 1008, "peer node identity mismatch");
        return undefined;
      }
    }
    if (!(await this.verifyAndPinRemoteNodeId(db, conn, frameNodeId))) {
      return undefined;
    }
    if (wireNodeChanged) {
      conn.wireNodeName = frameNode;
      const target = this.outboundTargets.get(conn.node);
      if (target && target.generation === conn.generation) {
        target.wireNodeName = frameNode;
      }
    }
    return wireNodeChanged;
  }

  private async verifyAndPinRemoteNodeId(
    db: Client,
    conn: ActivePeerConnection,
    frameNodeId: string | undefined,
  ): Promise<boolean> {
    if (frameNodeId !== undefined && frameNodeId === this.localNodeId) {
      await this.failClosedIdentityError(
        conn,
        4409,
        "node_id_conflict",
        `node_id_conflict: remote peer presented this node's own nodeId (${frameNodeId})`,
      );
      return false;
    }

    const persisted = await getPeerLink(db, conn.node);
    if (
      this.stopped ||
      this.active.get(conn.node) !== conn ||
      !this.isCurrentGeneration(conn.node, conn.generation)
    ) {
      return false;
    }
    if (!persisted || persisted.generation !== conn.generation) {
      this.active.delete(conn.node);
      this.cleanupConnectionState(conn, "link superseded");
      void closeWebSocketQuietly(conn.ws, 1008, "link superseded");
      return false;
    }

    const pinnedNodeId = persisted.remoteNodeId?.trim().toLowerCase();
    if (pinnedNodeId) {
      if (!frameNodeId || frameNodeId !== pinnedNodeId) {
        const lastError = frameNodeId
          ? `node_id_mismatch: expected ${pinnedNodeId}, got ${frameNodeId}`
          : `node_id_mismatch: peer omitted nodeId (expected ${pinnedNodeId})`;
        await this.failClosedIdentityError(conn, 4403, "node_id_mismatch", lastError);
        return false;
      }
      conn.remoteNodeId = pinnedNodeId;
      return true;
    }

    if (!frameNodeId) {
      // Legacy peer without nodeId on an unpinned link: allow compatibility mode.
      conn.remoteNodeId = undefined;
      return true;
    }

    try {
      const pinned = await pinPeerRemoteNodeId(db, {
        node: conn.node,
        remoteNodeId: frameNodeId,
        expectedGeneration: conn.generation,
        now: this.now(),
      });
      if (
        this.stopped ||
        this.active.get(conn.node) !== conn ||
        !this.isCurrentGeneration(conn.node, conn.generation)
      ) {
        return false;
      }
      if (!pinned) {
        this.active.delete(conn.node);
        this.cleanupConnectionState(conn, "link superseded");
        void closeWebSocketQuietly(conn.ws, 1008, "link superseded");
        return false;
      }
      conn.remoteNodeId = frameNodeId;
      const target = this.outboundTargets.get(conn.node);
      if (target && target.generation === conn.generation) {
        target.remoteNodeId = frameNodeId;
      }
      return true;
    } catch (error) {
      if (error instanceof PeerLinkRemovedError) {
        throw new PeerLinkError("peer_removed", error.message, 403);
      }
      if (error instanceof PeerNodeIdConflictError) {
        await this.failClosedIdentityError(
          conn,
          4409,
          "node_id_conflict",
          `node_id_conflict: ${error.message}`,
        );
        return false;
      }
      if (error instanceof PeerNodeIdMismatchError) {
        await this.failClosedIdentityError(
          conn,
          4403,
          "node_id_mismatch",
          `node_id_mismatch: ${error.message}`,
        );
        return false;
      }
      throw error;
    }
  }

  private async failClosedIdentityError(
    conn: ActivePeerConnection,
    closeCode: number,
    closeReason: string,
    lastError: string,
  ): Promise<void> {
    const ownsActiveLink =
      !this.stopped &&
      this.active.get(conn.node) === conn &&
      this.isCurrentGeneration(conn.node, conn.generation);
    if (!ownsActiveLink) {
      this.cleanupConnectionState(conn, lastError, { clearSharedPresence: false });
      void closeWebSocketQuietly(conn.ws, closeCode, closeReason);
      return;
    }
    this.cleanupConnectionState(conn, lastError, { clearSharedPresence: true });
    this.active.delete(conn.node);
    this.cancelReconnect(conn.node);
    this.outboundTargets.delete(conn.node);
    await this.markStatusBestEffort(conn.node, conn.generation, "error", {
      lastError,
      resetRosterSync: true,
    });
    this.notifyRosterChanged();
    void closeWebSocketQuietly(conn.ws, closeCode, closeReason);
  }

  private async pushLocalRosterTo(conn: ActivePeerConnection): Promise<void> {
    const publication = this.reserveRosterPublication(conn);
    if (!publication) return;
    const db = await this.getDb();
    const allLocalAgents = await collectLocalAgentSnapshots(db);
    if (!this.ownsRosterPublication(conn, publication)) return;
    const visibleAgents = validateOutgoingPeerAgentSnapshots(
      await this.filterAgentsForPeer(conn.node, conn.approvalState, allLocalAgents),
      conn.node,
    );
    if (!this.ownsRosterPublication(conn, publication)) return;
    this.lastRosterDigestByPeer.set(conn.node, digestLocalRoster(visibleAgents));
    const revision = ++this.localRosterRevision;
    this.sendFrame(conn.ws, {
      t: "roster.snapshot",
      node: this.localNodeName,
      revision,
      agents: visibleAgents,
    });
  }

  private scheduleReconnect(node: string, generation: number): void {
    if (this.stopped || !this.isCurrentGeneration(node, generation)) return;
    const target = this.outboundTargets.get(node);
    if (!target || target.generation !== generation) return;
    if (!this.allowTalkMode && target.mode === "talk") return;
    const current = this.active.get(node);
    if (current?.generation === generation && current.ws.readyState === WebSocket.OPEN) return;
    if (this.reconnectTimers.has(node)) return;
    const attempt = this.reconnectAttempts.get(node) ?? 0;
    this.reconnectAttempts.set(node, attempt + 1);
    const delay = Math.min(
      this.reconnectMaxMs,
      this.reconnectInitialMs * Math.pow(2, Math.min(attempt, 6)),
    );
    const timer = setTimeout(() => {
      this.reconnectTimers.delete(node);
      const latest = this.outboundTargets.get(node);
      if (
        latest &&
        latest.generation === generation &&
        (this.allowTalkMode || latest.mode !== "talk") &&
        !this.stopped &&
        this.isCurrentGeneration(node, generation)
      ) {
        this.dialOutbound(latest);
      }
    }, delay);
    this.reconnectTimers.set(node, timer);
  }

  private async filterAgentsForPeer(node: string, approval: PeerLinkApprovalState, agents: readonly PeerAgentSnapshot[]): Promise<PeerAgentSnapshot[]> {
    if (approval !== "approved") return [];
    return filterVisiblePeerAgents(await getPeerVisibility(await this.getDb(), node), agents);
  }

  private clearDialTimer(node: string): void {
    const timer = this.dialTimers.get(node);
    if (timer) {
      clearTimeout(timer);
      this.dialTimers.delete(node);
    }
  }

  private clearReconnectTimer(node: string): void {
    const timer = this.reconnectTimers.get(node);
    if (timer) {
      clearTimeout(timer);
      this.reconnectTimers.delete(node);
    }
  }

  private cancelReconnect(node: string): void {
    this.clearReconnectTimer(node);
    this.clearDialTimer(node);
    this.reconnectAttempts.delete(node);
    const pending = this.dialOwners.get(node);
    if (pending) {
      this.dialOwners.delete(node);
      void closeWebSocketQuietly(pending.ws, 1000, "dial cancelled");
    }
  }

  private notifyLivenessProbeWaiters(conn: ActivePeerConnection): void {
    const waiters = conn.livenessProbeWaiters;
    if (!waiters || waiters.size === 0) return;
    for (const wake of [...waiters]) {
      waiters.delete(wake);
      wake();
    }
  }

  private cleanupConnectionState(
    conn: ActivePeerConnection,
    reason: string,
    options: { clearSharedPresence?: boolean } = {},
  ): void {
    this.rosterPublicationOwners.delete(conn);
    this.notifyLivenessProbeWaiters(conn);
    if (conn.pingTimer) {
      clearInterval(conn.pingTimer);
      conn.pingTimer = undefined;
    }
    for (const [id, pending] of conn.pendingRpcs.entries()) {
      conn.pendingRpcs.delete(id);
      clearTimeout(pending.timer);
      pending.reject(new PeerLinkError("peer_unreachable", reason, 503));
    }
    for (const [id, sub] of conn.outboundStreams.entries()) {
      conn.outboundStreams.delete(id);
      sub.onClose?.(reason);
    }
    for (const [id, inbound] of conn.inboundStreams.entries()) {
      conn.inboundStreams.delete(id);
      inbound.abort.abort();
    }
    if (options.clearSharedPresence === false) {
      return;
    }
    this.pendingModeRequests.delete(conn.node);
    let clearedPresence = false;
    for (const [key, entry] of [...this.activePresence.entries()]) {
      if (entry.peerNode === conn.node) {
        this.activePresence.delete(key);
        clearedPresence = true;
      }
    }
    if (clearedPresence) {
      this.changeBus.publish("peer-links");
    }
  }

  private logInboundAuthRefusal(details: {
    transport: "direct" | "relay";
    reason: string;
    httpStatus?: number;
    wsCloseCode?: number;
    claimedNode?: string;
    error?: unknown;
  }): void {
    try {
      const errorObj = details.error instanceof Error ? details.error : undefined;
      const rawCode =
        details.error && typeof details.error === "object" && "code" in details.error
          ? (details.error as { code?: unknown }).code
          : undefined;
      const errorCode =
        typeof rawCode === "string" || typeof rawCode === "number" ? String(rawCode) : undefined;
      const errorMessage = errorObj
        ? sanitizePeerDiagnosticText(errorObj.message)
        : details.error !== undefined
          ? sanitizePeerDiagnosticText(String(details.error))
          : undefined;
      const safeClaimedNode =
        details.claimedNode && isValidNodeName(details.claimedNode)
          ? details.claimedNode
          : undefined;
      console.warn(
        "[gateway:peer] inbound peer rejected",
        JSON.stringify({
          transport: details.transport,
          reason: details.reason,
          ...(details.httpStatus !== undefined ? { httpStatus: details.httpStatus } : {}),
          ...(details.wsCloseCode !== undefined ? { wsCloseCode: details.wsCloseCode } : {}),
          ...(safeClaimedNode ? { claimedNode: safeClaimedNode } : {}),
          ...(errorObj?.name ? { errorName: errorObj.name } : {}),
          ...(errorCode ? { errorCode } : {}),
          ...(errorMessage ? { errorMessage } : {}),
        }),
      );
    } catch {
      // Logging must never interfere with transport.
    }
  }

  private logFrameError(conn: ActivePeerConnection, frameType: string, error: unknown): void {
    try {
      const errorObj = error instanceof Error ? error : undefined;
      const rawCode =
        error && typeof error === "object" && "code" in error
          ? (error as { code?: unknown }).code
          : undefined;
      const errorCode =
        typeof rawCode === "string" || typeof rawCode === "number" ? String(rawCode) : undefined;
      const errorMessage = errorObj
        ? sanitizePeerDiagnosticText(errorObj.message)
        : sanitizePeerDiagnosticText(String(error));
      console.warn(
        "[gateway:peer] frame handler failed",
        JSON.stringify({
          peer: conn.node,
          direction: conn.direction,
          frameType,
          ...(errorObj?.name ? { errorName: errorObj.name } : {}),
          ...(errorCode ? { errorCode } : {}),
          errorMessage,
        }),
      );
    } catch {
      // Logging must never interfere with transport.
    }
  }

  private logAbnormalTeardown(details: {
    peer: string;
    direction: "inbound" | "outbound" | "listen";
    reason:
      | "heartbeat_timeout"
      | "liveness_probe_timeout"
      | "relay_listen_idle_timeout"
      | "replaced_by_newer_connection"
      | "send_frame_drop";
    closeCode?: number;
  }): void {
    if (this.stopped) return;
    try {
      console.warn(
        "[gateway:peer] abnormal disconnect",
        JSON.stringify({
          peer: details.peer,
          direction: details.direction,
          reason: details.reason,
          ...(details.closeCode !== undefined ? { closeCode: details.closeCode } : {}),
        }),
      );
    } catch {
      // Logging must never interfere with transport.
    }
  }

  private recordSendFrameDrop(ws: PeerSocket, closeCode?: number): void {
    if (this.stopped || this.loggedSendFrameDropSockets.has(ws)) return;
    const ctx = this.socketContexts.get(ws);
    if (!ctx) return;
    this.loggedSendFrameDropSockets.add(ws);
    this.logAbnormalTeardown({
      peer: ctx.peer,
      direction: ctx.direction,
      reason: "send_frame_drop",
      ...(closeCode !== undefined ? { closeCode } : {}),
    });
  }

  private sendFrame(ws: PeerSocket, frame: PeerFrame): void {
    if (ws.readyState !== WebSocket.OPEN) {
      this.recordSendFrameDrop(ws, ws.readyState === WebSocket.CLOSED ? 1006 : undefined);
      return;
    }
    try {
      ws.send(JSON.stringify(frame));
    } catch {
      this.recordSendFrameDrop(ws, 1006);
      // Disconnect handler will reconcile state.
    }
  }

  private markDialStatus(
    node: string,
    generation: number,
    status: "connecting" | "error",
    options: { lastError?: string | null; resetRosterSync?: boolean } = {},
  ): void {
    const sanitized = options.lastError
      ? { ...options, lastError: redactPeerText(options.lastError) }
      : options;
    void this.markStatusBestEffort(node, generation, status, sanitized).then((updated) => {
      if (updated) this.changeBus.publish("peer-links");
    });
  }

  private async recordDisconnectTimestampBestEffort(
    node: string,
    generation: number,
    disconnectedAt: number,
  ): Promise<void> {
    if (!this.isCurrentGeneration(node, generation)) return;
    try {
      const db = await this.getDb();
      await recordPeerLinkDisconnectedAt(db, node, {
        expectedGeneration: generation,
        now: disconnectedAt,
      });
    } catch {
      // Best-effort disconnect timestamp update.
    }
  }

  private async markStatusBestEffort(
    node: string,
    generation: number,
    status: "connecting" | "connected" | "disconnected" | "error",
    options: { remoteNodeId?: string; lastError?: string | null; resetRosterSync?: boolean } = {},
  ): Promise<boolean> {
    if (!this.isCurrentGeneration(node, generation)) return false;
    try {
      const db = await this.getDb();
      const sanitizedOptions = options.lastError
        ? { ...options, lastError: redactPeerText(options.lastError) }
        : options;
      return await setPeerLinkStatus(db, node, status, {
        ...sanitizedOptions,
        expectedGeneration: generation,
        now: this.now(),
      });
    } catch {
      return false;
    }
  }

  private notifyRosterChanged(): void {
    this.changeBus.publish("runtime-snapshots");
    this.changeBus.publish("fleet-roster");
    this.changeBus.publish("peer-roster");
    this.changeBus.publish("runtimes");
    this.changeBus.publish("peer-links");
  }

  private notifyPeerConnected(node: string): void {
    for (const listener of [...this.connectListeners]) {
      try {
        listener(node);
      } catch {
        // Connect listener errors must never disrupt peer link frames.
      }
    }
  }

  private async notifyLinkApproved(node: string): Promise<void> {
    await Promise.all(
      [...this.approvalListeners].map((listener) =>
        Promise.resolve()
          .then(() => listener(node))
          .catch(() => undefined),
      ),
    );
  }
}

/**
 * Snapshot ONLY local agents owned by this node's Gateway store (`identities` +
 * `runtime_descriptors`). Never exports projected remote agents from `peer_remote_agents`,
 * preventing transitive loops across peers. Tolerates provisioned identities that have no
 * runtime row yet without aborting roster collection for other live agents.
 */
export async function collectLocalAgentSnapshots(db: Client): Promise<PeerAgentSnapshot[]> {
  const result = await db.execute(`
    SELECT i.agent_id, i.name, i.tier, m.metadata_json,
           m.updated_at AS metadata_updated_at,
           i.updated_at AS directory_updated_at,
           r.runtime_id,
           COALESCE(r.session_id, CASE WHEN lower(COALESCE(r.status, 'stopped')) != 'stopped' THEN i.active_session_id ELSE NULL END) AS session_id,
           r.harness, r.mode, r.backend, s.cwd,
           r.status, r.started_at AS runtime_started_at, r.updated_at AS runtime_updated_at,
           r.model_report_revision, NULL AS model_report_json
    FROM identities_directory_v1 i
    LEFT JOIN identities_metadata_v1 m ON m.agent_id = i.agent_id
    LEFT JOIN core_shared_runtime_status_v1 r ON r.agent_id = i.agent_id
    LEFT JOIN core_shared_sessions_v1 s ON s.session_id = r.runtime_id
    ORDER BY i.agent_id ASC,
      CASE
        WHEN lower(COALESCE(r.status, 'stopped')) IN ('online', 'busy', 'active') THEN 0
        WHEN lower(COALESCE(r.status, 'stopped')) IN ('needs_setup', 'not_responding', 'quota_exhausted') THEN 1
        ELSE 2
      END ASC,
      r.updated_at DESC
  `);
  const seen = new Set<string>();
  const candidates: PeerAgentSnapshot[] = [];
  for (const row of result.rows) {
    const agentId = String(row.agent_id);
    if (seen.has(agentId)) continue;
    seen.add(agentId);

    const metadata = parseMetadataObject(row.metadata_json);
    if (metadata.disabledAt !== undefined && metadata.disabledAt !== null) continue;
    const kind = optionalString(metadata.kind) ?? "agent";
    if (!isLocalAgentKind(kind)) continue;

    const name = optionalString(row.name) ?? agentId;
    const harness = optionalString(row.harness) ?? optionalString(metadata.defaultHarness) ?? "other";
    const mode = optionalString(row.mode) ?? "headless";
    const rawBackend = optionalString(row.backend);
    const transport = mode === "headed" && (rawBackend === "mux" || rawBackend === "tmux")
      ? "pty"
      : rawBackend;
    const sessionId = optionalString(row.session_id) ?? optionalString(row.runtime_id);
    const runtimeId = optionalString(row.runtime_id) ?? optionalString(row.session_id);
    const hasRuntime = runtimeId !== undefined || sessionId !== undefined;
    const rawStatus = optionalString(row.status);
    const presence = normalizeLocalPresence(rawStatus);
    const active = hasRuntime && rawStatus !== undefined && rawStatus.toLowerCase() !== "stopped";
    const runtimeUpdatedAt = parsePeerSnapshotTimestampMs(row.runtime_updated_at);
    const runtimeStartedAt = parsePeerSnapshotTimestampMs(row.runtime_started_at);
    const updatedAt = resolvePeerSnapshotTimestampMs([
      runtimeUpdatedAt,
      runtimeStartedAt,
      row.metadata_updated_at,
      row.directory_updated_at,
    ]);

    // Legacy descriptors can lack a start time. Never rescan projection history
    // during roster export: it shares the store worker with messaging and health.
    const startedAt =
      runtimeStartedAt !== undefined && runtimeStartedAt > 0
        ? runtimeStartedAt
        : updatedAt;

    let modelReport: unknown = undefined;
    let modelReportRevision: number | undefined = undefined;
    if (row.model_report_revision != null && row.model_report_json != null) {
      const rev = Number(row.model_report_revision);
      if (Number.isInteger(rev) && rev > 0) {
        try {
          modelReport = readStoredModelReport(rev, row.model_report_json);
          if (modelReport !== undefined) {
            modelReportRevision = rev;
          }
        } catch {
          // One invalid stored model report must never stall roster export for other agents.
          modelReport = undefined;
          modelReportRevision = undefined;
        }
      }
    }

    candidates.push({
      agentId,
      name,
      sessionId,
      runtimeId,
      harness,
      mode,
      transport,
      cwd: optionalString(row.cwd),
      tier: optionalString(row.tier) ?? "agent",
      presence,
      active,
      currentWork: optionalString(metadata.currentWork),
      ...(modelReport !== undefined && modelReportRevision !== undefined
        ? { modelReportRevision, modelReport }
        : {}),
      startedAt,
      ...(active
        ? { lastHeartbeat: updatedAt }
        : hasRuntime
          ? { stoppedAt: updatedAt }
          : {}),
      updatedAt,
    });
  }
  return validateOutgoingPeerAgentSnapshots(candidates, "collectLocalAgentSnapshots");
}

const BARE_UTC_DATETIME_RE = /^\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}(?:\.\d+)?$/;
const NON_NEGATIVE_NUMERIC_RE = /^\d+(?:\.\d+)?$/;
const MAX_OUTGOING_ROSTER_SNAPSHOT_AGENTS = 2000;

/**
 * Parse a persisted identity/runtime timestamp into a finite non-negative epoch
 * millisecond integer. Handles numeric epochs, numeric strings, ISO-8601
 * strings (as emitted by `identities_directory_v1.updated_at`), and bare SQLite
 * UTC timestamps. Returns `undefined` for null/empty/non-finite/unparseable values.
 */
export function parsePeerSnapshotTimestampMs(raw: unknown): number | undefined {
  if (typeof raw === "number") {
    return Number.isFinite(raw) && raw >= 0 ? Math.trunc(raw) : undefined;
  }
  if (typeof raw === "bigint") {
    const n = Number(raw);
    return Number.isFinite(n) && n >= 0 ? Math.trunc(n) : undefined;
  }
  if (typeof raw !== "string") return undefined;
  const trimmed = raw.trim();
  if (!trimmed) return undefined;
  if (NON_NEGATIVE_NUMERIC_RE.test(trimmed)) {
    const n = Number(trimmed);
    return Number.isFinite(n) && n >= 0 ? Math.trunc(n) : undefined;
  }
  const normalized = BARE_UTC_DATETIME_RE.test(trimmed)
    ? `${trimmed.replace(" ", "T")}Z`
    : trimmed;
  const parsed = Date.parse(normalized);
  return Number.isFinite(parsed) && parsed >= 0 ? Math.trunc(parsed) : undefined;
}

function resolvePeerSnapshotTimestampMs(candidates: readonly unknown[]): number {
  let zeroFallback: number | undefined;
  for (const candidate of candidates) {
    const parsed = parsePeerSnapshotTimestampMs(candidate);
    if (parsed === undefined) continue;
    if (parsed > 0) return parsed;
    if (zeroFallback === undefined) zeroFallback = parsed;
  }
  return zeroFallback ?? 0;
}

/**
 * Validate outgoing peer roster snapshots against `peerAgentSnapshotSchema` so
 * a single malformed row can never serialize an invalid `roster.snapshot` frame
 * and cause the remote peer to close the link with WebSocket 1008.
 */
export function validateOutgoingPeerAgentSnapshots(
  agents: readonly PeerAgentSnapshot[],
  context?: string,
): PeerAgentSnapshot[] {
  const valid: PeerAgentSnapshot[] = [];
  for (const candidate of agents) {
    if (valid.length >= MAX_OUTGOING_ROSTER_SNAPSHOT_AGENTS) break;
    const parsed = peerAgentSnapshotSchema.safeParse(candidate);
    if (parsed.success) {
      valid.push(parsed.data);
    } else {
      try {
        const agentId =
          candidate && typeof candidate === "object" && typeof candidate.agentId === "string"
            ? candidate.agentId
            : "<unknown>";
        const issues = parsed.error.issues
          .slice(0, 4)
          .map((issue) => `${issue.path.join(".") || "<root>"}:${issue.code}`)
          .join(",");
        console.warn(
          `[gateway:peer] dropping invalid outgoing agent snapshot ${JSON.stringify({
            ...(context ? { context } : {}),
            agentId,
            issues,
          })}`,
        );
      } catch {
        // Logging must never interfere with transport.
      }
    }
  }
  return valid;
}

function digestLocalRoster(agents: readonly PeerAgentSnapshot[]): string {
  return createHash("sha256").update(JSON.stringify(agents)).digest("hex");
}

function isLocalAgentKind(kind: string): boolean {
  try {
    return parseEntityKind(kind).kind === Kind.Agent;
  } catch (error) {
    if (error instanceof EntityKindError) return false;
    throw error;
  }
}

function normalizeLocalPresence(value: string | undefined): string {
  const s = value?.toLowerCase();
  if (s === "online" || s === "busy" || s === "needs_setup" || s === "not_responding" || s === "quota_exhausted") {
    return s;
  }
  return "offline";
}

function parseMetadataObject(raw: unknown): Record<string, unknown> {
  if (typeof raw !== "string" || !raw) return {};
  try {
    const parsed = JSON.parse(raw) as unknown;
    return parsed && typeof parsed === "object" && !Array.isArray(parsed)
      ? (parsed as Record<string, unknown>)
      : {};
  } catch {
    return {};
  }
}

function optionalString(value: unknown): string | undefined {
  return typeof value === "string" && value.length > 0 ? value : undefined;
}

function parseUpgradeHttpStatus(error: Error): number | undefined {
  const match = /Unexpected server response:\s*(\d+)/.exec(error.message);
  return match ? Number(match[1]) : undefined;
}

function isNonReconnectablePeerClose(code: number, detail: string): boolean {
  if (code === 4403 || code === PEER_CLOSE_REMOVED) return true;
  if (code === 4401 && detail.startsWith("This invitation")) return true;
  if (
    code === 4409 &&
    (detail === "node_id_conflict" ||
      detail.startsWith("node_id_conflict:") ||
      detail.startsWith("node_name_conflict:"))
  ) {
    return true;
  }
  return false;
}

function defaultCloseErrorForCode(code: number): string {
  if (code === PEER_CLOSE_REMOVED) return "peer_removed";
  return code === 4403 ? "node_id_mismatch" : "node_id_conflict";
}

function sanitizePeerDiagnosticText(text: string, maxLen = 240): string {
  const cleaned = redactPeerText(text)
    .replace(/\b(?:nxinv|nxlink|nxrelay|nxl|nx_pair|nx_dev|nx_br|nx_op)_[A-Za-z0-9_-]+\b/g, "[redacted]")
    .replace(/Bearer\s+[A-Za-z0-9._~+/=-]+/gi, "Bearer [redacted]")
    .replace(/[\r\n\t]+/g, " ")
    .trim();
  return cleaned.length > maxLen ? `${cleaned.slice(0, maxLen)}…` : cleaned;
}

function describeRelayCloseReason(code: number, reason: Buffer): string | undefined {
  const detail = reason.toString("utf8").trim();
  if (
    detail === "node_id_mismatch" ||
    detail.startsWith("node_id_mismatch:") ||
    detail === "node_id_conflict" ||
    detail.startsWith("node_id_conflict:") ||
    detail.startsWith("node_name_conflict:")
  ) {
    return sanitizePeerDiagnosticText(detail);
  }
  switch (code) {
    case RELAY_CLOSE_MEMBER_REVOKED:
      return detail ? `relay member revoked: ${sanitizePeerDiagnosticText(detail)}` : "relay member revoked";
    case RELAY_CLOSE_NOT_FOUND:
      return detail ? `relay slot or session unavailable: ${sanitizePeerDiagnosticText(detail)}` : "relay slot or session unavailable";
    case RELAY_CLOSE_TIMEOUT:
      return detail ? `relay timeout: ${sanitizePeerDiagnosticText(detail)}` : "relay timeout";
    case RELAY_CLOSE_SLOT_REPLACED:
      return detail ? `relay slot replaced: ${sanitizePeerDiagnosticText(detail)}` : "relay slot replaced";
    case RELAY_CLOSE_BUFFER_OVERFLOW:
      return detail ? `relay buffer overflow: ${sanitizePeerDiagnosticText(detail)}` : "relay buffer overflow";
    case RELAY_CLOSE_RATE_LIMITED:
      return detail ? `relay rate limited: ${sanitizePeerDiagnosticText(detail)}` : "relay rate limited";
    default:
      return undefined;
  }
}

function describePeerCloseError(
  code: number,
  reason: Buffer,
  isRelay = false,
): string | undefined {
  if (code === 1000 || code === 1001) return undefined;
  const detail = sanitizePeerDiagnosticText(reason.toString("utf8"));
  if (code === 4401) {
    if (detail.startsWith("This invitation")) return detail;
    if (isRelay && detail.toLowerCase().startsWith("relay member revoked")) {
      return detail.includes("4401") ? detail : `${detail} (4401)`;
    }
    return detail
      ? `Peer rejected link credentials (${detail}) (4401)`
      : "Peer rejected link credentials or invite (4401)";
  }
  const relayReason = describeRelayCloseReason(code, reason);
  if (relayReason) return relayReason;
  switch (code) {
    case PEER_CLOSE_REMOVED:
      return detail ? `Peer removed this link: ${detail} (4410)` : "Peer removed this link (4410)";
    case 4403:
      return detail || "Peer refused this link (4403)";
    case 4409:
      return detail || "Peer link conflict (4409)";
    case 1011:
      return detail
        ? `Peer server error: ${detail} (1011)`
        : "Peer encountered an internal error (1011)";
    case 1008:
      return detail
        ? `Peer closed connection: ${detail} (1008)`
        : "Peer closed connection due to policy violation (1008)";
    case 1006:
      return detail
        ? `Connection to peer dropped unexpectedly: ${detail} (1006)`
        : "Connection to peer dropped unexpectedly (1006)";
    default:
      return detail
        ? `Peer closed connection (${code}): ${detail}`
        : `Peer closed connection unexpectedly (${code})`;
  }
}

function rejectUpgrade(
  socket: Duplex,
  status: number,
  text: string,
  extraHeaders?: Record<string, string>,
): void {
  try {
    let headerBlock = `HTTP/1.1 ${status} ${text}\r\nConnection: close\r\nContent-Length: 0\r\n`;
    if (extraHeaders) {
      for (const [key, value] of Object.entries(extraHeaders)) {
        if (!/^[\w-]+$/.test(key) || /[\r\n]/.test(value)) continue;
        headerBlock += `${key}: ${value}\r\n`;
      }
    }
    socket.write(`${headerBlock}\r\n`);
  } catch {
    // Ignore write failure on already-closed socket.
  }
  socket.destroy();
}

function closeWebSocketQuietly(ws: PeerSocket, code: number, reason: string): Promise<void> {
  attachSocketErrorGuard(ws);
  if (ws.readyState === WebSocket.CLOSED) return Promise.resolve();
  return new Promise<void>((resolve) => {
    const onClose = () => {
      clearTimeout(timer);
      resolve();
    };
    const timer = setTimeout(() => {
      ws.removeListener("close", onClose);
      try { ws.terminate(); } catch { /* ignore */ }
      resolve();
    }, 500);
    timer.unref?.();
    ws.once("close", onClose);
    if (ws.readyState === WebSocket.CLOSING) {
      return;
    }
    try {
      ws.close(code, reason);
    } catch {
      clearTimeout(timer);
      ws.removeListener("close", onClose);
      try { ws.terminate(); } catch { /* ignore */ }
      resolve();
    }
  });
}
