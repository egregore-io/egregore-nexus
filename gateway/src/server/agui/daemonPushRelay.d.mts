// Type declarations for daemonPushRelay.mjs (plain-JS so scripts/gateway-serve.mjs can
// import the WS upgrade stack with plain Node — same convention as ws.mjs/ws.d.mts).

import type { RelayFactory } from "@server/agui/relayTypes";
import type {
  DeveloperEventEnvelope,
  GatewayHookCapabilities,
  GatewayProjectionAck,
  GatewayProjectionEvent,
  HookEvaluationRequest,
  HookEvaluationResponse,
} from "@shared/types";

export type DaemonPushLane = "agent" | "raw" | "developer_event" | "turn_observation";

/** Private live-only wake: consumers must reread authoritative session evidence. */
export interface DaemonPushTurnObservationFrame {
  t: "turn.observation";
  sessionId: string;
  /** Optional hex16 Stop correlation hash; diagnostic only, never proof authority. */
  stopId?: string;
  observation: {
    sessionId: string;
    state: "verifiedIdle";
    owner: string;
    revision: number;
    steerCapability: "native_steer" | "interrupt_and_send" | "none";
  };
}

export interface DaemonPushSubscription {
  lane: DaemonPushLane;
  sessionId: string;
  afterId: number;
}

export interface DaemonPushProjectionFrame {
  t: "projection";
  event: GatewayProjectionEvent;
}

export interface DaemonPushProjectionAckFrame {
  t: "projection.ack";
  ack: GatewayProjectionAck;
}

export interface DaemonPushProjectionGapFrame {
  t: "projection.gap";
  gap: {
    daemonEpoch: string;
    afterSeq?: number;
    throughSeq?: number;
    reason: string;
    recordedAt?: number;
  };
}

export interface DaemonPushBootstrapSnapshotFrame {
  t: "bootstrap.snapshot" | "bootstrapSnapshot" | "BootstrapSnapshot";
  daemonBootId?: string;
  daemon_boot_id?: string;
  capturedAt?: number;
  captured_at?: number;
  agents: Array<Record<string, unknown>>;
  runtimes: Array<Record<string, unknown>>;
  [key: string]: unknown;
}

export interface DaemonPushDurableEventFrame {
  t: "durable.event" | "raw.durable";
  event?: GatewayProjectionEvent;
  eventId?: string;
  daemonEpoch?: string;
  seq?: number;
  kind?: string;
  occurredAt?: number;
  payload?: unknown;
  [key: string]: unknown;
}

export interface DaemonPushCatchupEndFrame {
  t: "catchup.end";
  lane: DaemonPushLane;
  sessionId: string;
  daemonBootId?: string;
  afterId: number;
  evictedThrough?: number;
}

export interface DaemonPushConnection {
  ready: Promise<void>;
  /** Authenticated daemon boot currently backing this connection. */
  readonly daemonBootId?: string;
  /** Whether the connected daemon negotiated Phase 1 `rawEventQueue` capability. */
  readonly rawEventQueueSupported?: boolean;
  /** Whether the connected daemon pushes `queue.changed` frames on command-queue transitions. */
  readonly queueEventsSupported?: boolean;
  /** Whether the connected daemon pushes `turn.observation` / `queue.state` frames. */
  readonly turnObservationSupported?: boolean;
  /** Only independently owned readers may apply socket/parser flow control. */
  pause?(): void;
  resume?(): void;
  subscribe(
    subscription: DaemonPushSubscription,
    handlers: {
      onFrame: (frame: unknown) => void;
      onError: (error: unknown) => void;
      onCatchupEnd?: (frame: DaemonPushCatchupEndFrame) => void;
    },
  ): () => void;
  subscribeRawLive?(handlers: {
    onFrame: (frame: Record<string, unknown>) => void;
    onError?: (error: unknown) => void;
  }): () => void;
  subscribeQueueEvents?(handlers: {
    onChanged?: (frame: { t: "queue.changed"; latestSeq: number }) => void;
    onReady?: (info: { queueEventsSupported: boolean; turnObservationSupported: boolean }) => void;
    onDisconnected?: () => void;
  }): () => void;
  subscribeProjections?(handlers: {
    onFrame: (
      frame:
        | DaemonPushProjectionFrame
        | DaemonPushProjectionGapFrame
        | DaemonPushBootstrapSnapshotFrame
        | DaemonPushDurableEventFrame,
    ) => void;
    onError: (error: unknown) => void;
  }): () => void;
  ackProjection?(ack: GatewayProjectionAck): Promise<void>;
  /** Re-negotiate the authenticated stream so the daemon replays unacked projection backlog. */
  resyncProjections?(): void;
  registerHooks?(
    capabilities: GatewayHookCapabilities,
    handler: (request: HookEvaluationRequest) => Promise<HookEvaluationResponse> | HookEvaluationResponse,
  ): () => void;
  /** Live direct callback, unrelated to session subscriptions or replay cursors. */
  registerAgentHook?(
    handler: (event: unknown) => void | Promise<void>,
    onError: (error: unknown) => void,
    onReady?: () => void,
    purpose?: "observer" | "probe" | "recorder",
  ): () => void;
  close(): void;
}

export type DaemonPushConnector = () => DaemonPushConnection | undefined;

export interface DaemonPushDeveloperEventSource {
  subscribe(
    topic: string,
    afterSeq: number,
    handlers: {
      onEvent: (event: DeveloperEventEnvelope) => void;
      onGap?: (frame: unknown) => void;
      onError?: (error: unknown) => void;
    },
  ): () => void;
}

export interface DaemonPushRelayDeps {
  connector?: DaemonPushConnector;
  afterId?: number;
}

export declare function createDaemonPushAgentSessionRelay(
  sessionId: string,
  deps?: DaemonPushRelayDeps,
): RelayFactory;

export declare function createDaemonPushDeveloperEventSource(
  sessionId: string,
  deps?: DaemonPushRelayDeps,
): DaemonPushDeveloperEventSource | undefined;

export declare function sharedDaemonPushConnector(): DaemonPushConnection | undefined;

/** Caller owns and must close this isolated, manifest-authenticated connection. */
export declare function createManifestDaemonPushConnection(deps?: {
  readManifest?: (path: string) => Promise<string>;
  rawEventQueue?: boolean;
}): DaemonPushConnection | undefined;

export declare function closeSharedDaemonPushConnector(): void;

export declare function resetSharedDaemonPushConnectorForTests(): void;

export declare function gatewayStreamEndpointManifestPath(env?: NodeJS.ProcessEnv): string;
