import { z } from "zod";

export const PEER_PROTOCOL_VERSION = 1;
// Keep the v1 envelope readable by older peers so they can receive an actionable refusal.
// Link compatibility is a separate floor, introduced with Nexus 0.2.3.
export const LINK_PROTOCOL_VERSION = 2;
export const MIN_LINK_PROTOCOL_VERSION = 2;
export const LINK_PROTOCOL_UPDATE_MESSAGE = "peer runs Nexus 0.2.2 or older: update to 0.2.3 and re-link";
export const LINK_PROTOCOL_CLOSE_REASON = "Nexus 0.2.2 or older is unsupported: update to 0.2.3 and re-link";

export function isCompatibleLinkProtocol(value: unknown): boolean {
  return typeof value === "number" && Number.isInteger(value) && value >= MIN_LINK_PROTOCOL_VERSION;
}

export function linkProtocolCompatibilityError(value: unknown): string | null {
  return isCompatibleLinkProtocol(value) ? null : LINK_PROTOCOL_UPDATE_MESSAGE;
}
export const PEER_WS_PATH = "/api/v1/peer/ws";
export const PEER_RELAY_WS_PATH = "/api/v1/peer/relay";
export const PEER_CLOSE_REMOVED = 4410;
export const PEER_REMOVED_HEADER = "x-nexus-peer-removed";
export const PEER_RELAY_REDACTED_FRAGMENT = "#…";
export const PEER_RELAY_AUTH_SCHEME_NODE = "node-v1";
export const PEER_RELAY_AUTH_HEADER = "x-nexus-relay-auth";
export const PEER_RELAY_NODE_ID_HEADER = "x-nexus-node-id";
export const PEER_RELAY_NODE_KEY_EPOCH_HEADER = "x-nexus-node-key-epoch";
export const PEER_RELAY_NODE_PUBKEY_HEADER = "x-nexus-node-pubkey";
export const PEER_RELAY_NODE_TS_HEADER = "x-nexus-node-ts";
export const PEER_RELAY_NODE_NONCE_HEADER = "x-nexus-node-nonce";
export const PEER_RELAY_NODE_SIG_HEADER = "x-nexus-node-sig";
export const PEER_RELAY_NODE_PREV_SIG_HEADER = "x-nexus-node-prev-sig";
export const PEER_RELAY_TIME_HEADER = "x-nexus-relay-time";
export const PEER_RELAY_AUTH_ERROR_HEADER = "x-nexus-relay-auth-error";
export const PEER_RELAY_NODE_AUTH_MAX_SKEW_MS = 15 * 60 * 1000;
export const PEER_RELAY_NODE_NONCE_REGEX = /^[A-Za-z0-9_-]{16,128}$/;

export function canonicalPeerRelayAuthStatement(params: {
  role: "listen" | "accept";
  target: string;
  nodeId: string;
  keyEpoch: number;
  ts: number;
  nonce: string;
}): string {
  return [
    "nexus-peer-relay-v1",
    `role=${params.role}`,
    `target=${params.target}`,
    `nodeId=${params.nodeId.trim().toLowerCase()}`,
    `keyEpoch=${params.keyEpoch}`,
    `ts=${params.ts}`,
    `nonce=${params.nonce}`,
  ].join("\n");
}

export function canonicalPeerRelayRotateStatement(params: {
  nodeId: string;
  keyEpoch: number;
  newPublicKeyFingerprint: string;
  ts: number;
  nonce: string;
}): string {
  return [
    "nexus-peer-relay-rotate-v1",
    `nodeId=${params.nodeId.trim().toLowerCase()}`,
    `keyEpoch=${params.keyEpoch}`,
    `newFingerprint=${params.newPublicKeyFingerprint.trim().toLowerCase()}`,
    `ts=${params.ts}`,
    `nonce=${params.nonce}`,
  ].join("\n");
}
export const MAX_PEER_FRAME_BYTES = 4 * 1024 * 1024;
export const PEER_NODE_NAME_REGEX = /^[a-z0-9][a-z0-9._-]{0,63}$/;
export const PEER_NODE_UUID_REGEX = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
export const RELAY_SLOT_REGEX = /^[A-Za-z0-9_-]{22,128}$/;
export const RELAY_SESSION_ID_REGEX = /^[A-Za-z0-9_-]{16,128}$/;

const peerNodeUuidSchema = z
  .string()
  .trim()
  .regex(PEER_NODE_UUID_REGEX)
  .transform((value) => value.toLowerCase());

// Missing/legacy declarations must remain parseable; admission enforces the floor separately.
const linkProtocolVersionSchema = z.number().int().min(1).optional();

export type PeerCapability = "roster" | "session-proxy" | "bus" | "owner-profile" | "peer-remove" | "peer-mode";
export type PeerLinkMode = "owner" | "talk";
export type PeerLinkApprovalState = "approved" | "pending" | "refused";

export interface PeerActiveSessionPresence {
  peerNode: string;
  callerName: string;
  callerQualified: string;
  agentId: string;
  sessionId: string;
  since: number;
}

export interface PeerLastPrompter {
  peerNode: string;
  callerName: string;
  callerQualified: string;
  at: number;
}

export interface PeerHitlStatusSummary {
  state: "idle" | "waiting_on_owner" | "resolved";
  ownerName: string;
  pendingCount: number;
  lastOutcome?: "approved" | "denied" | "cancelled";
  updatedAt: number;
}

export type PeerAgentCapability =
  | "session.read"
  | "session.prompt"
  | "session.interrupt"
  | "session.hitl"
  | "session.switchMode"
  | "session.control"
  | "session.terminal"
  | "agent.lifecycle"
  | "dm";

export type PeerThreadCapability = "thread.read" | "thread.post" | "thread.manage";
export type PeerGrantCapability = PeerAgentCapability | PeerThreadCapability;

export const DEFAULT_TALK_AGENT_CAPABILITIES: readonly PeerAgentCapability[] = [
  "session.read",
  "session.prompt",
  "session.interrupt",
  "dm",
];

export const DEFAULT_TALK_THREAD_CAPABILITIES: readonly PeerThreadCapability[] = [
  "thread.read",
  "thread.post",
];

export const peerCallerContextSchema = z.object({
  name: z.string().trim().min(1).max(128),
  node: z.string().regex(PEER_NODE_NAME_REGEX),
  kind: z.enum(["human", "agent"]).default("human"),
  tier: z.enum(["admin", "agent"]).default("agent"),
  principalId: z.string().trim().min(1).max(256).optional(),
  originSessionId: z.string().trim().min(1).max(256).optional(),
});

export type PeerCallerContext = z.infer<typeof peerCallerContextSchema>;

export const peerInvitePayloadSchema = z.object({
  v: z.literal(PEER_PROTOCOL_VERSION),
  linkProtocolVersion: linkProtocolVersionSchema,
  node: z.string().regex(PEER_NODE_NAME_REGEX),
  nodeId: peerNodeUuidSchema.optional(),
  url: z.string().min(1).max(2048),
  token: z.string().min(16).max(512),
  mode: z.enum(["owner", "talk"]).default("talk"),
  owner: z.string().trim().min(1).max(128).optional(),
  fingerprint: z.string().trim().min(1).max(64).optional(),
  expiresAt: z.number().finite().optional(),
});

export type PeerInvitePayload = z.infer<typeof peerInvitePayloadSchema>;

export function encodePeerInviteCode(payload: PeerInvitePayload): string {
  return `nxinvite_${Buffer.from(JSON.stringify(payload), "utf8").toString("base64url")}`;
}

export function decodePeerInviteCode(code: string): PeerInvitePayload | null {
  const trimmed = code.trim();
  const raw = trimmed.startsWith("nxinvite_") ? trimmed.slice("nxinvite_".length) : trimmed;
  if (!raw) return null;
  try {
    const parsed = JSON.parse(Buffer.from(raw, "base64url").toString("utf8")) as unknown;
    const res = peerInvitePayloadSchema.safeParse(parsed);
    return res.success ? res.data : null;
  } catch {
    return null;
  }
}

export const DEFAULT_PEER_CAPABILITIES: readonly PeerCapability[] = [
  "roster",
  "session-proxy",
  "bus",
  "owner-profile",
  "peer-remove",
  "peer-mode",
];

/** Canonical representation of one local agent exported by its home Gateway over a peer link. */
export const peerAgentSnapshotSchema = z.object({
  agentId: z.string().min(1).max(256),
  name: z.string().min(1).max(128),
  sessionId: z.string().min(1).max(256).optional(),
  runtimeId: z.string().min(1).max(256).optional(),
  harness: z.string().min(1).max(64),
  mode: z.string().min(1).max(32),
  transport: z.string().min(1).max(64).optional(),
  cwd: z.string().max(2048).optional(),
  tier: z.string().min(1).max(32).optional(),
  presence: z.string().min(1).max(32),
  active: z.boolean(),
  currentWork: z.string().max(1024).optional(),
  modelReportRevision: z.number().int().positive().optional(),
  modelReport: z.unknown().optional(),
  startedAt: z.number().finite(),
  stoppedAt: z.number().finite().optional(),
  lastHeartbeat: z.number().finite().optional(),
  updatedAt: z.number().finite(),
});

export type PeerAgentSnapshot = z.infer<typeof peerAgentSnapshotSchema>;

export function selectSharedOwnerEmail(
  profile: { email?: string | null; shareEmailWithPeers?: boolean } | null | undefined,
): string | undefined {
  if (!profile?.shareEmailWithPeers) return undefined;
  const trimmed = profile.email?.trim();
  return trimmed ? trimmed : undefined;
}

const peerHelloFrameSchema = z.object({
  t: z.literal("peer.hello"),
  version: z.literal(PEER_PROTOCOL_VERSION),
  linkProtocolVersion: linkProtocolVersionSchema,
  node: z.string().regex(PEER_NODE_NAME_REGEX),
  nodeId: peerNodeUuidSchema.optional(),
  ownerName: z.string().trim().min(1).max(128).optional(),
  ownerEmail: z.string().trim().min(1).max(254).optional(),
  fingerprint: z.string().trim().min(1).max(64).optional(),
  nexusVersion: z.string().trim().min(1).max(64).optional(),
  capabilities: z.array(z.string().min(1).max(64)).max(32).default([]),
});

const peerWelcomeFrameSchema = z.object({
  t: z.literal("peer.welcome"),
  version: z.literal(PEER_PROTOCOL_VERSION),
  linkProtocolVersion: linkProtocolVersionSchema,
  node: z.string().regex(PEER_NODE_NAME_REGEX),
  nodeId: peerNodeUuidSchema.optional(),
  ownerName: z.string().trim().min(1).max(128).optional(),
  ownerEmail: z.string().trim().min(1).max(254).optional(),
  fingerprint: z.string().trim().min(1).max(64).optional(),
  nexusVersion: z.string().trim().min(1).max(64).optional(),
  approvalState: z.enum(["approved", "pending", "refused"]).optional(),
  capabilities: z.array(z.string().min(1).max(64)).max(32).default([]),
});

const peerApprovalFrameSchema = z.object({
  t: z.literal("peer.approval"),
  state: z.enum(["approved", "pending", "refused"]),
  ownerName: z.string().trim().min(1).max(128).optional(),
  ownerEmail: z.string().trim().min(1).max(254).optional(),
});

const peerOwnerFrameSchema = z.object({
  t: z.literal("peer.owner"),
  ownerName: z.string().trim().min(1).max(128),
  ownerEmail: z.string().trim().min(1).max(254).optional(),
});

const peerModeFrameSchema = z.object({
  t: z.literal("peer.mode"),
  mode: z.enum(["owner", "talk"]),
  phase: z.enum(["request", "applied", "declined"]),
  nodeId: peerNodeUuidSchema.optional(),
  updatedAt: z.number().finite(),
});

const peerRemovedFrameSchema = z.object({
  t: z.literal("peer.removed"),
  linkId: z.string().min(1).max(128).optional(),
  nodeId: peerNodeUuidSchema.optional(),
  removedAt: z.number().finite(),
  reason: z.string().max(256).optional(),
});

const peerPingFrameSchema = z.object({
  t: z.literal("peer.ping"),
  ts: z.number().finite(),
});

const peerPongFrameSchema = z.object({
  t: z.literal("peer.pong"),
  ts: z.number().finite(),
});

const rosterSnapshotFrameSchema = z.object({
  t: z.literal("roster.snapshot"),
  node: z.string().regex(PEER_NODE_NAME_REGEX),
  revision: z.number().int().nonnegative(),
  agents: z.array(peerAgentSnapshotSchema).max(2000),
});

const rpcRequestFrameSchema = z.object({
  t: z.literal("rpc.request"),
  id: z.string().min(1).max(128),
  method: z.string().min(1).max(128),
  params: z.unknown().optional(),
});

const rpcResponseFrameSchema = z.object({
  t: z.literal("rpc.response"),
  id: z.string().min(1).max(128),
  ok: z.boolean(),
  result: z.unknown().optional(),
  error: z.object({
    code: z.union([z.string(), z.number()]),
    message: z.string(),
    status: z.number().int().min(400).max(599).optional(),
  }).optional(),
});

const streamOpenFrameSchema = z.object({
  t: z.literal("stream.open"),
  streamId: z.string().min(1).max(128),
  kind: z.string().min(1).max(64),
  params: z.unknown().optional(),
});

const streamEventFrameSchema = z.object({
  t: z.literal("stream.event"),
  streamId: z.string().min(1).max(128),
  data: z.unknown(),
});

const streamInputFrameSchema = z.object({
  t: z.literal("stream.input"),
  streamId: z.string().min(1).max(128),
  data: z.unknown(),
});

const streamCloseFrameSchema = z.object({
  t: z.literal("stream.close"),
  streamId: z.string().min(1).max(128),
  reason: z.string().max(512).optional(),
});

const busDeliverFrameSchema = z.object({
  t: z.literal("bus.deliver"),
  deliveryId: z.string().min(1).max(128),
  kind: z.enum(["dm", "thread", "thread.member"]),
  originNode: z.string().regex(PEER_NODE_NAME_REGEX),
  via: z.array(z.string().regex(PEER_NODE_NAME_REGEX)).min(1).max(16),
  payload: z.record(z.string(), z.unknown()),
});

export const peerFrameSchema = z.discriminatedUnion("t", [
  peerHelloFrameSchema,
  peerWelcomeFrameSchema,
  peerApprovalFrameSchema,
  peerOwnerFrameSchema,
  peerModeFrameSchema,
  peerRemovedFrameSchema,
  peerPingFrameSchema,
  peerPongFrameSchema,
  rosterSnapshotFrameSchema,
  rpcRequestFrameSchema,
  rpcResponseFrameSchema,
  streamOpenFrameSchema,
  streamEventFrameSchema,
  streamInputFrameSchema,
  streamCloseFrameSchema,
  busDeliverFrameSchema,
]);

export type PeerFrame = z.infer<typeof peerFrameSchema>;

export const peerAuthFrameSchema = z.object({
  t: z.literal("peer.auth"),
  linkProtocolVersion: linkProtocolVersionSchema,
  node: z.string().regex(PEER_NODE_NAME_REGEX),
  nodeId: peerNodeUuidSchema.optional(),
  token: z.string().min(16).max(512),
});

export type PeerAuthFrame = z.infer<typeof peerAuthFrameSchema>;

export function parsePeerAuthFrame(raw: string | Buffer): PeerAuthFrame | null {
  const bytes = typeof raw === "string" ? Buffer.byteLength(raw, "utf8") : raw.byteLength;
  if (bytes > MAX_PEER_FRAME_BYTES) return null;
  let parsed: unknown;
  try {
    parsed = JSON.parse(typeof raw === "string" ? raw : raw.toString("utf8"));
  } catch {
    return null;
  }
  const result = peerAuthFrameSchema.safeParse(parsed);
  return result.success ? result.data : null;
}

export function parsePeerFrame(raw: string | Buffer): PeerFrame | null {
  const bytes = typeof raw === "string" ? Buffer.byteLength(raw, "utf8") : raw.byteLength;
  if (bytes > MAX_PEER_FRAME_BYTES) return null;
  let parsed: unknown;
  try {
    parsed = JSON.parse(typeof raw === "string" ? raw : raw.toString("utf8"));
  } catch {
    return null;
  }
  const result = peerFrameSchema.safeParse(parsed);
  return result.success ? result.data : null;
}

export function sanitizeNodeName(raw: string): string {
  const cleaned = raw
    .trim()
    .toLowerCase()
    .replace(/[^a-z0-9._-]+/g, "-")
    .replace(/^[^a-z0-9]+/, "")
    .replace(/[-._]+$/, "")
    .slice(0, 64);
  return cleaned || "node";
}

export function isValidNodeName(value: string): boolean {
  return PEER_NODE_NAME_REGEX.test(value);
}

export function isValidNodeUuid(value: string): boolean {
  return PEER_NODE_UUID_REGEX.test(value.trim());
}

/** Parse a `name@node` qualified address into `{ name, node }`, or `null` if unqualified/invalid. */
export function parseQualifiedRemoteAddress(
  value: string,
): { name: string; node: string } | null {
  const trimmed = value.trim();
  const at = trimmed.lastIndexOf("@");
  if (at <= 0 || at === trimmed.length - 1) return null;
  const name = trimmed.slice(0, at);
  const node = trimmed.slice(at + 1);
  if (!name || name.includes("@") || !isValidNodeName(node)) return null;
  return { name, node };
}

export function formatQualifiedRemoteName(remoteName: string, node: string): string {
  return `${remoteName}@${node}`;
}

/** Convert an HTTP(S) or WS(S) peer Gateway base URL into the canonical `/api/v1/peer/ws` URL. */
export function resolvePeerWsUrl(rawUrl: string): string {
  const parsed = new URL(rawUrl.trim());
  if (parsed.username || parsed.password || parsed.hash) {
    throw new Error("peer link URL must not include credentials or fragment");
  }
  if (parsed.protocol === "http:") {
    parsed.protocol = "ws:";
  } else if (parsed.protocol === "https:") {
    parsed.protocol = "wss:";
  } else if (parsed.protocol !== "ws:" && parsed.protocol !== "wss:") {
    throw new Error(`unsupported peer link URL protocol: ${parsed.protocol}`);
  }
  const normalizedPath = parsed.pathname.replace(/\/+$/, "");
  parsed.pathname = normalizedPath.endsWith(PEER_WS_PATH)
    ? normalizedPath
    : `${normalizedPath}${PEER_WS_PATH}`;
  parsed.search = "";
  return parsed.toString();
}

export type PeerTransportTarget =
  | { kind: "direct"; wsUrl: string }
  | { kind: "relay"; wsUrl: string; slot: string; redactedUrl: string };

export function isRelayPeerUrl(rawUrl: string): boolean {
  const lower = rawUrl.trim().toLowerCase();
  return lower.startsWith("relay+wss://") || lower.startsWith("relay+ws://");
}

/** Convert an HTTP(S) or WS(S) relay base URL into the canonical `/api/v1/peer/relay` WS(S) URL. */
export function resolveRelayControlWsUrl(rawBaseUrl: string): string {
  const parsed = new URL(rawBaseUrl.trim());
  if (parsed.username || parsed.password || parsed.hash) {
    throw new Error("peer relay URL must not include credentials or fragment");
  }
  if (parsed.protocol === "http:") {
    parsed.protocol = "ws:";
  } else if (parsed.protocol === "https:") {
    parsed.protocol = "wss:";
  } else if (parsed.protocol !== "ws:" && parsed.protocol !== "wss:") {
    throw new Error(`unsupported peer relay URL protocol: ${parsed.protocol}`);
  }
  const normalizedPath = parsed.pathname.replace(/\/+$/, "");
  parsed.pathname = normalizedPath.endsWith(PEER_RELAY_WS_PATH)
    ? normalizedPath
    : `${normalizedPath}${PEER_RELAY_WS_PATH}`;
  parsed.search = "";
  return parsed.toString();
}

/** Build a relay invite URL (`relay+wss://<host>/api/v1/peer/relay#<slot>`) from a relay base URL. */
export function formatRelayInviteUrl(rawBaseUrl: string, slot: string): string {
  if (!RELAY_SLOT_REGEX.test(slot)) {
    throw new Error("invalid peer relay slot");
  }
  const wsUrl = resolveRelayControlWsUrl(rawBaseUrl);
  return `relay+${wsUrl}#${slot}`;
}

/** Parse either a direct Gateway URL or a `relay+wss://...#<slot>` / `relay+ws://...#<slot>` URL. */
export function resolvePeerTransportTarget(rawUrl: string): PeerTransportTarget {
  const trimmed = rawUrl.trim();
  if (!isRelayPeerUrl(trimmed)) {
    return { kind: "direct", wsUrl: resolvePeerWsUrl(trimmed) };
  }
  const parsed = new URL(trimmed);
  if (parsed.username || parsed.password) {
    throw new Error("peer relay URL must not include credentials");
  }
  const slot = parsed.hash.startsWith("#") ? parsed.hash.slice(1) : "";
  if (!RELAY_SLOT_REGEX.test(slot)) {
    throw new Error("peer relay URL must include a valid secret slot fragment");
  }
  const wsParsed = new URL(parsed.href.replace(/^relay\+/i, ""));
  wsParsed.hash = "";
  wsParsed.search = "";
  const normalizedPath = wsParsed.pathname.replace(/\/+$/, "");
  wsParsed.pathname = normalizedPath.endsWith(PEER_RELAY_WS_PATH)
    ? normalizedPath
    : `${normalizedPath}${PEER_RELAY_WS_PATH}`;
  const wsUrl = wsParsed.toString();
  return {
    kind: "relay",
    wsUrl,
    slot,
    redactedUrl: `relay+${wsUrl}${PEER_RELAY_REDACTED_FRAGMENT}`,
  };
}

/** Redact any secret `#<slot>` fragment in a `relay+ws(s)://` peer URL. */
export function redactPeerUrl(rawUrl: string): string {
  const trimmed = rawUrl.trim();
  if (!isRelayPeerUrl(trimmed)) return rawUrl;
  const hashIdx = trimmed.indexOf("#");
  if (hashIdx === -1) return trimmed;
  return `${trimmed.slice(0, hashIdx)}${PEER_RELAY_REDACTED_FRAGMENT}`;
}

/** Redact any inline `relay+ws(s)://...#<slot>` secrets from error messages or logs. */
export function redactPeerText(text: string): string {
  return text.replace(/(relay\+wss?:\/\/[^\s"'#]+)#[^\s"']+/gi, `$1${PEER_RELAY_REDACTED_FRAGMENT}`);
}
