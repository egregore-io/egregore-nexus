export interface AguiWsHandle {
  closed: Promise<void>;
  close(code?: number, reason?: string): void;
}

export interface AguiWsSocket {
  bufferedAmount?: number;
  send(data: string): void;
  close(code?: number, reason?: string): void;
  on?(event: "message", handler: (data: string | Buffer) => void): unknown;
  on?(event: "close" | "error", handler: () => void): unknown;
}

export interface AguiWsInput {
  mode: "session" | "bus";
  /** Session targets carry the canonical agentId/expectedSessionId pair; bus targets are unchanged. */
  target: unknown;
  text: string;
  clientMessageId?: string;
}

export interface AguiWsSteerInput {
  /** Canonical session target including agentId and expectedSessionId. */
  target: unknown;
  text: string;
  clientMessageId?: string;
}

export interface AguiWsInterruptInput {
  /** Canonical session target including agentId and expectedSessionId. */
  target: unknown;
  clientMessageId: string;
}

/** Transport binding only; not an AG-UI run event or native readiness/admission proof. */
export interface AguiWsSessionBound {
  t: "session.bound";
  agentId: string;
  sessionId: string;
  node?: string;
}

export interface AguiWsDeveloperEventSource {
  subscribe(
    topic: string,
    afterSeq: number,
    handlers: {
      onEvent: (event: any) => boolean | void;
      onError?: (error: unknown) => void;
    },
  ): {
    ready: Promise<void>;
    pause?(): void;
    resume?(): void;
    close(): void;
  };
}

export interface AguiWsDaemonToolCallEventSource {
  subscribe(
    topic: string,
    afterSeq: number,
    handlers: {
      onEvent: (event: unknown) => void;
      onGap?: (frame: unknown) => void;
      onError?: (error: unknown) => void;
    },
  ): (() => void) | undefined;
}

export interface AguiWsObserveFrameObserver {
  observeAguiFrame(payload: string): void;
}

export interface AguiWsPumpOptions {
  /** Apply the bounded, resumable agent-session WebSocket outbound contract. */
  session?: boolean;
}

export interface AguiWsDeps {
  /** Trusted server configuration, never forwarded request headers. */
  publicOrigin?: string;
  /** Optional explicit stream epoch echoed in `sys.*` `subscribe.ack` frames. */
  streamEpoch?: string;
  acpTransport?: ReturnType<typeof import("../acp/channel").createAcpWebSocketTransport>;
  acpLaneBridge?: import("./acpLaneBridge").AguiAcpLaneBridge;
  runtimeSnapshots?: import("./runtimeSnapshots").RuntimeSnapshotSource;
  fetchHandler?: (request: Request) => Promise<Response>;
  observe?: (request: Request) => Promise<Response>;
  sessionInput?: (input: AguiWsInput, request: Request) => Promise<Response>;
  busInput?: (input: AguiWsInput, request: Request) => Promise<Response>;
  steerInput?: (input: AguiWsSteerInput, request: Request) => Promise<Response>;
  interruptInput?: (input: AguiWsInterruptInput, request: Request) => Promise<Response>;
  /** Session name → harness kind (`claude`|`codex`|…) for the command catalog.
   *  Defaults to a `/api/v1/members` lookup through `fetchHandler`. */
  resolveHarness?: (
    target: string | { name?: string; agentId?: string },
    request: Request,
  ) => Promise<string | undefined>;
  developerEvents?: AguiWsDeveloperEventSource;
  daemonToolCallEvents?: AguiWsDaemonToolCallEventSource | null;
  /** Ephemeral `sys.fleet.status` push source (agent presence/activity/spawned/removed plus the
   *  ordered `resync` reconciliation boundary on every subscribe/reconnect). Defaults to a
   *  compatibility view of the shared sys.agent.status consumer channel. */
  daemonFleetStatusEvents?: AguiWsDaemonToolCallEventSource | null;
  /** One gateway-wide poll cadence for the daemon-owned transition projection. */
  commandQueueEventPollMs?: number;
  commandQueueObservationPollMs?: number;
  commandQueueIdleObservationPollMs?: number;
  changeBus?: import("../store/changeBus").GatewayChangeBus | null;
  /** Private live native-observer wake source; production wires the shared daemon connector. */
  commandQueueObservationConnector?: import("./daemonPushRelay.mjs").DaemonPushConnector | null;
  commandQueueHub?: CommandQueueHub;
  hookDecisions?: import("../hookDecisionsClient.mjs").HookDecisionsClient | null;
  peerLinkManager?: import("../peer/manager").PeerLinkManager;
  peerRelay?: import("../peer/relay").PeerRelay;
  tunnelRelay?: import("../remote/tunnelRelay").TunnelRelay;
  pushEvents?: import("./pushEventsBus.mjs").GatewayPushEvents;
  sessionModels?: import("./sessionModels").SessionModelSource;
  authorizeObserve?: (request: Request, target: { agentId?: string; sessionId?: string }) => Promise<boolean> | boolean;
  /** Called synchronously right before attaching the server's `upgrade` listener. */
  beforeAttachUpgrade?: () => void;
  resolveCaller?: (request: Request) => Promise<import("../now/nowStore.mjs").NowStoreCaller | undefined>;
  caller?: import("../now/nowStore.mjs").NowStoreCaller;
  canonicalDb?: () => import("@libsql/client").Client | undefined | Promise<import("@libsql/client").Client | undefined>;
  nowStore?: import("../now/nowStore.mjs").GatewayNowStore;
  durableCatchupPageSize?: number;
  resolveFleetMember?: (target: { agentId?: string; sessionId?: string }) => Promise<Record<string, unknown> | null | undefined>;
  deviceSessionHub?: import("../devices/sessionHub").DeviceSessionHub;
  deviceDb?: () => Promise<import("@libsql/client").Client> | import("@libsql/client").Client;
  canonicalDb?: () => Promise<import("@libsql/client").Client> | import("@libsql/client").Client;
  authMode?: import("../auth/webAuthMode").WebAuthMode;
  /** The upgrade's verified TCP locality (set by the upgrade dispatcher, never from headers).
   *  Present only for non-tunneled upgrades; a direct-loopback local operator socket then acts
   *  as the identity proven when it opened. */
  socketLocality?: import("../auth/requestIdentity").SocketLocalityContext;
  /** Verifier for daemon-minted `nx_op_...` operator tokens; ws.mjs already passes it to auth. */
  verifyLocalOperatorToken?: (token: string) => Promise<boolean>;
  nexusHome?: string;
  now?: () => number;
  resolveDevicePrincipal?: (
    request: Request,
  ) => Promise<import("../devices/auth").DeviceCallerResolution>;
}

export interface CommandQueueHubHandlers {
  onSnapshot(snapshot: unknown): void;
  onTransition(transition: unknown): void;
  onError(
    error: string,
    details: {
      phase: "subscribe" | "hydrate" | "refresh" | "events";
      fatal: boolean;
    },
  ): void;
  onRestored?(seq: number): void;
}

export class CommandQueueHub {
  constructor(deps: AguiWsDeps);
  subscribe(
    request: Request,
    target:
      string | { name?: string; agentId?: string; expectedSessionId?: string },
    handlers: CommandQueueHubHandlers,
  ): () => void;
  requestRefresh?(
    target:
      string | { name?: string; agentId?: string; expectedSessionId?: string },
    options?: { turnActive?: boolean },
  ): void;
}

export function handleWs(
  socket: AguiWsSocket,
  request: Request,
  deps?: AguiWsDeps,
): AguiWsHandle;

export function attachAguiWsUpgrade(
  server: unknown,
  options?: AguiWsDeps,
): Promise<
  import("ws").WebSocketServer & {
    handleTunneledUpgrade(
      req: import("node:http").IncomingMessage,
      socket: import("node:stream").Duplex,
      head: Buffer,
      override?: { publicOrigin?: string; fromTunnel?: boolean },
    ): void;
    shutdown(): Promise<void>;
  }
>;

export function toObserveRequest(request: Request, signal?: AbortSignal): Request;

export function pumpSseResponseToSocket(
  response: Response,
  socket: AguiWsSocket,
  signal?: AbortSignal,
  observer?: AguiWsObserveFrameObserver,
  options?: AguiWsPumpOptions,
): Promise<void>;
