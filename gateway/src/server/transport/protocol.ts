/** Wire protocol between the Gateway transport host and a bridge/adapter child (design 3, 8). */
export const TRANSPORT_PROTOCOL_VERSION = 1 as const;
export const TRANSPORT_PROTOCOL_CURRENT = 2 as const;
export const TRANSPORT_PROTOCOL_VERSIONS = [1, 2] as const;
export type TransportProtocolVersion = (typeof TRANSPORT_PROTOCOL_VERSIONS)[number];
export const TRANSPORT_MAX_FRAME_BYTES = 64 * 1024;
export const TRANSPORT_MAX_UNSETTLED = 256;

export type TransportLaneKind = "thread" | "dm";

export interface TransportLane {
  kind: TransportLaneKind;
  name: string;
}

/** Adapter health (v2). Host mapping: connecting->starting, ready->running, degraded->backoff,
 * needs_auth->disabled (with a reason, no crash count), stopped->stopped. */
export type AdapterHealth = "connecting" | "ready" | "degraded" | "needs_auth" | "stopped";

export interface TransportAccountInfo {
  accountId: string;
  provider: string;
  workspace: string;
  mode: "personal" | "relay";
}

export type TransportQueryOp = "ensureRoom" | "rooms" | "members";

export type HostTransportFrame =
  | {
      t: "transport/init";
      protocolVersions: TransportProtocolVersion[];
      config: Readonly<Record<string, unknown>>;
      generation: number;
      /** v2 only. */
      account?: TransportAccountInfo;
      /** v2 only: the account's SecretStore session. Never logged. */
      credentials?: Readonly<Record<string, string>>;
      /** v2 only: the account's enabled_at; older inbound traffic is not replayed. */
      since?: number;
    }
  | {
      t: "transport/deliver";
      obligationId: string;
      externalChatId: string;
      lane: TransportLane;
      text: string;
      /** v2 only. */
      idempotencyKey?: string;
      /** v2 relay accounts: present the message as its Nexus sender. */
      as?: { name: string; avatarUrl?: string };
      threadRef?: string;
    }
  | { t: "transport/query"; id: string; op: TransportQueryOp; threadName?: string; room?: string }
  | { t: "transport/ping" }
  | { t: "transport/shutdown" };

export type BridgeTransportFrame =
  | { t: "transport/hello"; protocolVersion: number }
  | {
      t: "transport/ingress";
      ingressId: string;
      external: { userId: string; displayName?: string };
      chatId: string;
      text: string;
      /** v2 only. */
      roomKind?: "channel" | "group" | "dm";
      threadRef?: string;
      sentAt?: number;
      mentionsSelf?: boolean;
    }
  | {
      t: "transport/receipt";
      obligationId: string;
      externalMessageId: string;
    }
  | { t: "transport/reject"; obligationId: string; reason: string }
  /** The attempt provably had no effect (explicit retryable rejection): the host retries later. */
  | { t: "transport/retry"; obligationId: string; reason: string; retryAfterMs?: number }
  /** The attempt may have been applied (e.g. lost response): never replayed, settled `uncertain`. */
  | { t: "transport/uncertain"; obligationId: string; reason: string }
  | {
      t: "transport/health";
      state: AdapterHealth;
      reason?: string;
      /** `ready` carries the authenticated identity, including the provider workspace (Slack team). */
      self?: { userId: string; displayName?: string; workspace?: string };
    }
  | { t: "transport/result"; id: string; ok: boolean; roomId?: string; rows?: unknown[]; error?: string }
  | { t: "transport/session"; credentials: Record<string, string> }
  | {
      t: "transport/bind";
      external: { userId: string; displayName?: string };
    }
  | {
      t: "transport/bindLane";
      external: { chatId: string };
      lane: TransportLane;
    }
  | { t: "transport/log"; level: string; message: string };
