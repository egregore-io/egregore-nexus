import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import { Readable, type Duplex } from "node:stream";
import { pipeline } from "node:stream/promises";
import { homedir } from "node:os";
import { join } from "node:path";

import { dispatchNetworkMcp } from "../httpApi/mcp";
import type { Client } from "@libsql/client";
import { dispatchApi, dispatchPeerAuthorizedApi, authorizeGatewayAcp, resolveGatewayAcpContextOwner } from "../httpApi/v1/$";
import { handleConversationPromptPost } from "../httpApi/conversation.prompt";
import { handleConversationQueueGet } from "../command/sessionQueue";
import { handleConversationInterruptPost } from "../httpApi/conversation.interrupt";
import { handleConversationSteerPost } from "../httpApi/conversation.steer";
import { handleConversationCompactPost } from "../httpApi/conversation.compact";
import { createAcpWebSocketTransport, type AcpWebSocketOptions } from "../acp/channel";
import { initializeAcpContextStore, readAcpStoreInstance } from "../acp/contextStore";
import { makeAcpContextWiring } from "../acp/contextWiring";
import { createSessionAcpBackend } from "../acp/session";
import { observeScoped, canObserveAgentSession } from "../httpApi/agui.observe";
import { boundAcpGrants } from "../acp/authority";
import { attachAguiWsUpgrade, type AguiWsDaemonToolCallEventSource } from "../agui/ws.mjs";
import {
  aguiAcpBridgeEnabled,
  createAguiAcpLaneBridge,
  type AguiAcpLaneBridge,
} from "../agui/acpLaneBridge";
import { createRuntimeSnapshotSource, type RuntimeSnapshotSource } from "../agui/runtimeSnapshots";
import {
  createSessionModelSource,
  projectAndPublishSessionModelFromAcpState,
  type SessionModelSource,
} from "../agui/sessionModels";
import { gatewayPushEvents } from "../agui/pushEventsBus.mjs";
import { startStatusPublisher } from "../projection/statusPublisher";
import { gatewayChangeBus } from "../store/changeBus";
import { publishMcpHubChange } from "../stream/memberEvents";
import { gatewayNowStore, hasDeviceReadScope, type GatewayNowStore, type NowStoreCaller } from "../now/index";
import {
  canonicalAgentAccessGrantsByAgentId,
  canonicalAgentSessionTarget,
  canonicalMemberByTarget,
} from "../read/canonical";
import { setIdentitiesPluginActive } from "../read/identitiesPluginPresence";
import type { GatewayCallerIdentity } from "../api/http";
import { closeSharedDaemonPushConnector } from "../agui/daemonPushRelay.mjs";
import { closeSharedHookDecisionsClient, getSharedHookDecisionsClient } from "../hookDecisionsClient.mjs";
import {
  createGatewayDeveloperEventSource,
  type GatewayDeveloperEventSource,
} from "../agui/gatewayDeveloperEvents";
import {
  startGatewayProjectionService,
  stopGatewayProjectionService,
  type GatewayProjectionServiceOptions,
} from "../projection/service";
import {
  startGatewayHookService,
  startGatewayOutboundFanout,
  stopGatewayHookService,
  type GatewayHookService,
} from "../hooks/service";
import { dispatchWebuiApi, isWebuiApiPath } from "./webuiApi";
import { fetchSharedOwnerEmailFromDaemon } from "../api/ownerProfile";
import { createDaemonDeviceAuthoritySync } from "../devices/coreSync";
import {
  startGatewayCoreDeviceSyncRecovery,
  type CoreDeviceAuthorityRecoveryCoordinator,
} from "../devices/coreSyncRecovery";
import { serveWebconsoleStatic, type WebconsoleStaticOptions } from "./webconsoleStatic";
import {
  ANDROID_ASSET_LINKS_PATH,
  resolveConfiguredAndroidAppLinks,
  serveAndroidAssetLinks,
} from "../devices/androidAssetLinks";
import {
  currentSocketLocality,
  deriveSocketRequest,
  hasForwardedProxyHeaders,
  isLoopbackSocketAddress,
  HUB_GRANT_PROOF_HEADER,
  LOCAL_CLIENT_KEY_HEADER,
  LOCAL_IPC_TOKEN_HEADER,
  runWithRequestLocality,
  runWithSocketLocality,
} from "../auth/requestIdentity";
import { browserMutationCsrfFailure } from "../auth/browserMutationAuth.mjs";
import {
  isLocalOperatorWebAuthMode,
  webAuthModeFromEnv,
} from "../auth/webAuthMode";
import {
  closeGatewayStore,
  createGatewayStore,
  getGatewayStore,
  readSqliteStorageMetrics,
  shouldUseDaemonPluginDb,
} from "../store/client";
import { gatewayAcpContextAliasesEnabled, gatewayStoreConfig } from "../store/config";
import {
  CURRENT_GATEWAY_SCHEMA_VERSION,
  runGatewayPluginLifecycleMigration,
  type GatewayPluginLifecycleMigrationResult,
} from "../store/migrations";
import {
  GatewayPluginDbClient,
  probeGatewayPluginDbReady,
  retryGatewayPluginMigration,
  type GatewayPluginDbProbeResult,
} from "../store/pluginDbClient";
import { formatErrorForLog } from "../store/storageErrors";
import {
  createTransportHost,
  type TransportHost,
} from "../transport/host";
import { publishGatewayTransportHost } from "../transport/registry";
import { createCommandIngressSubmitter } from "../command/ingress";
import { fetchDaemonActiveThread, PeerBusBridge } from "../peer/busBridge";
import { PeerLinkManager } from "../peer/manager";
import { resolveHeadlessAllowTalkLinks } from "../peer/relayConfig";
import { loadOrCreateNodeSigningIdentity, resolveNexusHome } from "../peer/nodeIdentity";
import { PeerRelay } from "../peer/relay";
import {
  publishGatewayPeerBusBridge,
  publishGatewayPeerLinkManager,
  publishGatewayPeerRelay,
} from "../peer/registry";
import { sharedDeviceSessionHub, type DeviceSessionHub } from "../devices/sessionHub";
import { serveLens } from "../remote/lens";
import { registerPeerSessionHandlers } from "../peer/sessionProxy";
import { TunnelClient, type TunneledWsUpgradeHandler } from "../remote/tunnelClient";
import { classifyTunnelHttpRoute, inspectTunnelAuthHeaders } from "../remote/tunnelProtocol";
import { resolveRelayRoleConfig } from "../remote/relayRoleConfig";
import { TunnelRelay } from "../remote/tunnelRelay";
import {
  publishGatewayTunnelClient,
  publishGatewayTunnelRelay,
} from "../remote/registry";
import { attachGatewayHookRecording as attachGatewayRecording } from "../recording/hookService";
import {
  releaseGatewayHotCacheBootstrap,
  startGatewayHotCache,
  stopGatewayHotCache,
} from "../recording/hotCacheRuntime";
import { sessionFanout } from "../stream/sessionFanout";
import {
  emitGatewayLog,
  extractOrMintTraceId,
  NEXUS_TRACE_HEADER,
  withTraceContext,
} from "../logging/nexusLogsDb";

let activeCommandQueueHub:
  | {
      subscribe: (
        request: Request,
        target: Record<string, unknown>,
        callbacks: Record<string, unknown>,
      ) => (() => void) | undefined;
    }
  | undefined;

let defaultCoreDeviceSyncRecovery: CoreDeviceAuthorityRecoveryCoordinator | undefined;

export function startDefaultGatewayCoreDeviceSyncRecovery(): CoreDeviceAuthorityRecoveryCoordinator {
  if (!defaultCoreDeviceSyncRecovery) {
    defaultCoreDeviceSyncRecovery = startGatewayCoreDeviceSyncRecovery({
      db: getGatewayStore,
      sync: createDaemonDeviceAuthoritySync(),
    });
  }
  return defaultCoreDeviceSyncRecovery;
}

export async function stopDefaultGatewayCoreDeviceSyncRecovery(): Promise<void> {
  const active = defaultCoreDeviceSyncRecovery;
  defaultCoreDeviceSyncRecovery = undefined;
  if (active) {
    await active.stop();
  }
}

export {
  attachGatewayRecording,
  authorizeGatewayAcp,
  closeSharedDaemonPushConnector,
  closeSharedHookDecisionsClient,
  closeGatewayStore,
  releaseGatewayHotCacheBootstrap,
  sessionFanout,
  startGatewayHotCache,
  startGatewayHookService,
  startGatewayOutboundFanout,
  startGatewayProjectionService,
  stopGatewayHotCache,
  stopGatewayHookService,
  stopGatewayProjectionService,
};

const AUTO_VACUUM_MIGRATE_THRESHOLD_BYTES = 64 * 1024 * 1024;

/**
 * Execute Gateway's `onEnable` / `onUpgrade` lifecycle migration hook over daemon `plugin.db.*`
 * IPC using the daemon-minted `NEXUS_PLUGIN_DB_TOKEN` (`in_migration_hook = true`).
 */
export async function runGatewayPluginLifecycleMigrationFromEnv(
  env: NodeJS.ProcessEnv = process.env,
): Promise<GatewayPluginLifecycleMigrationResult> {
  const resolvedNexusHome = env.NEXUS_HOME?.trim() || join(homedir(), ".nexus");
  const pluginDb = new GatewayPluginDbClient({
    pluginToken: env.NEXUS_PLUGIN_DB_TOKEN,
    nexusHome: resolvedNexusHome,
  });
  return runGatewayPluginLifecycleMigration(pluginDb, { nexusHome: resolvedNexusHome });
}

/** Apply the local canonical-store schema without starting REST, WS, MCP, or WebUI listeners. */
export async function migrateHeadlessGatewayStore(
  env: NodeJS.ProcessEnv = process.env,
): Promise<{ schemaVersion: number; migrating?: boolean }> {
  if (shouldUseDaemonPluginDb(env)) {
    if (env.NEXUS_PLUGIN_PHASE?.trim()) {
      const result = await runGatewayPluginLifecycleMigrationFromEnv(env);
      return { schemaVersion: result.schemaVersion };
    }
    const resolvedNexusHome = env.NEXUS_HOME?.trim() || join(homedir(), ".nexus");
    const probe = await probeGatewayPluginDbReady({
      nexusHome: resolvedNexusHome,
      waitMs: 1_500,
    });
    if (probe.status !== "ready") {
      // Do not fail systemd ExecStartPre or fall back to legacy gateway.db while the daemon's
      // idempotent gateway migration is still running or awaiting automatic retry. The API server
      // binds immediately in `migrating` state (never 500s) and transitions once `completed.gateway`
      // is verified.
      process.stderr.write(
        `[gateway:store] plugin migration not yet complete (${probe.status}: ${probe.reason ?? "pending"}); deferring readiness to gateway server\n`,
      );
      return { schemaVersion: CURRENT_GATEWAY_SCHEMA_VERSION, migrating: true };
    }
    // Packaged runtime startup: acquire/verify the daemon-managed `plugin.db` store read-only
    // without touching any local `gateway.db` file or requesting `mode: "migration"`.
    await getGatewayStore(env);
    return { schemaVersion: CURRENT_GATEWAY_SCHEMA_VERSION };
  }
  const db = await createGatewayStore(gatewayStoreConfig(env));
  try {
    const migrateSetting = env.NEXUS_GATEWAY_AUTO_VACUUM_MIGRATE?.trim().toLowerCase();
    if (migrateSetting !== "0") {
      const storage = await readSqliteStorageMetrics(db);
      if (storage.autoVacuum === "none") {
        if (
          storage.dbBytes <= AUTO_VACUUM_MIGRATE_THRESHOLD_BYTES
          || migrateSetting === "force"
        ) {
          try {
            await db.execute("PRAGMA auto_vacuum = INCREMENTAL");
            await db.execute("VACUUM");
          } catch (error) {
            const diagnostic = formatErrorForLog(error, {
              component: "store",
              operation: "auto_vacuum.migrate",
              fallbackClass: "projection_error",
            });
            process.stderr.write(
              `[gateway:store] auto_vacuum=INCREMENTAL migration skipped: ${diagnostic}\n`,
            );
          }
        } else {
          process.stderr.write(
            `[gateway:store] skipping automatic auto_vacuum=INCREMENTAL migration on large database (${storage.dbBytes} bytes > ${AUTO_VACUUM_MIGRATE_THRESHOLD_BYTES}); run \`sqlite3 <gateway.db> "PRAGMA auto_vacuum = INCREMENTAL; VACUUM;"\` offline or set NEXUS_GATEWAY_AUTO_VACUUM_MIGRATE=force when disk space allows\n`,
          );
        }
      }
    }
    return { schemaVersion: CURRENT_GATEWAY_SCHEMA_VERSION };
  } finally {
    await db.closeAndJoin();
  }
}

/**
 * ACP transport options shared by both Gateway bootstraps. Reads the alias flag once; only
 * when it is on does it initialize the alias component in the Gateway store and wire it.
 */
export async function gatewayAcpOptions(
  env: NodeJS.ProcessEnv = process.env,
  store: () => Promise<Client> = () => getGatewayStore(env),
): Promise<AcpWebSocketOptions> {
  if (!gatewayAcpContextAliasesEnabled(env)) return { authorize: authorizeGatewayAcp };
  const db = await store();
  const storeInstanceId = await initializeAcpContextStore(db);
  return {
    authorize: authorizeGatewayAcp,
    context: makeAcpContextWiring({
      db, storeInstanceId,
      resolveOwner: resolveGatewayAcpContextOwner(() => readAcpStoreInstance(db)),
      state: createSessionAcpBackend().state,
    }),
  };
}

export interface HeadlessGatewayDispatchers {
  canonicalDb?: () => Client | Promise<Client>;
  deviceSessionHub?: DeviceSessionHub;
  /** Function form is resolved once at server start, inside its cleanup boundary. */
  acp?: AcpWebSocketOptions | (() => Promise<AcpWebSocketOptions>);
  aguiObserve: (request: Request) => Promise<Response>;
  apiV1: (request: Request) => Promise<Response>;
  networkMcp: (request: Request) => Promise<Response>;
  webuiApi: (request: Request) => Promise<Response>;
}

export interface HeadlessGatewayLifecycle {
  startHotCache?(): Promise<unknown>;
  readyHotCache?(): Promise<void> | void;
  stopHotCache?(): Promise<void>;
  startHooks(): Promise<
    (Pick<GatewayHookService, "afterReceipt"> & {
      hasEnabledAfterReceiptHooks?: () => boolean;
    })
    | undefined
  >;
  startProjection(options: GatewayProjectionServiceOptions): Promise<unknown>;
  stopProjection(): Promise<void>;
  stopHooks(): Promise<void>;
  startCoreDeviceSyncRecovery?():
    | CoreDeviceAuthorityRecoveryCoordinator
    | Promise<CoreDeviceAuthorityRecoveryCoordinator | undefined>
    | undefined;
  stopCoreDeviceSyncRecovery?(
    coordinator: CoreDeviceAuthorityRecoveryCoordinator | undefined,
  ): Promise<void> | void;
  startTransports?(): Promise<TransportHost | undefined>;
  stopTransports?(host: TransportHost | undefined): Promise<void>;
  startPeerLinks?(): Promise<PeerLinkManager | undefined>;
  startPeerBus?(manager: PeerLinkManager): PeerBusBridge | undefined;
  stopPeerLinks?(manager: PeerLinkManager | undefined): Promise<void>;
  startPeerRelay?(): Promise<PeerRelay | undefined>;
  stopPeerRelay?(relay: PeerRelay | undefined): Promise<void>;
  startTunnelRelay?(): Promise<TunnelRelay | undefined>;
  stopTunnelRelay?(relay: TunnelRelay | undefined): Promise<void>;
  startTunnelClient?(context: {
    fetchHandler: (request: Request) => Promise<Response>;
    wsUpgradeHandler: TunneledWsUpgradeHandler;
  }): Promise<TunnelClient | undefined>;
  stopTunnelClient?(client: TunnelClient | undefined): Promise<void>;
  webconsoleStatic?: WebconsoleStaticOptions;
  stopConnection?(): Promise<void> | void;
  attachRecording?(server: Server): { stop(): Promise<void> };
}

export interface HeadlessGatewayWsOptions {
  deviceSessionHub?: DeviceSessionHub;
  publicOrigin?: string;
  acp?: AcpWebSocketOptions;
  acpLaneBridge?: AguiAcpLaneBridge;
  fetchHandler: (request: Request) => Promise<Response>;
  canonicalDb?: () => Client | Promise<Client>;
  developerEvents?: GatewayDeveloperEventSource;
  runtimeSnapshots?: RuntimeSnapshotSource;
  sessionModels?: SessionModelSource;
  daemonFleetStatusEvents?: AguiWsDaemonToolCallEventSource | null;
  peerLinkManager?: PeerLinkManager;
  peerRelay?: PeerRelay;
  tunnelRelay?: TunnelRelay;
  nowStore?: GatewayNowStore;
  beforeAttachUpgrade?: () => void;
}

let pendingDefaultShutdown: Promise<void> | undefined;
let stopStatusPublisher: (() => void) | undefined;
let stopPermissionsLaneKeepalive: (() => void) | undefined;

const DEFAULT_LIFECYCLE: HeadlessGatewayLifecycle = {
  startHotCache: async () => {
    if (pendingDefaultShutdown) await pendingDefaultShutdown.catch(() => undefined);
    return startGatewayHotCache({ pausePruningUntilReady: true });
  },
  readyHotCache: async () => {
    const hotCache = await startGatewayHotCache();
    await startGatewayOutboundFanout(await startGatewayHookService(), hotCache);
    releaseGatewayHotCacheBootstrap();
    stopStatusPublisher = startStatusPublisher(gatewayNowStore);
    const hookClient = getSharedHookDecisionsClient() as any;
    hookClient.setOnGlobalChange?.(() => gatewayChangeBus.publish("permissions"));
    const permKeepalive = hookClient.subscribeGlobal?.({});
    stopPermissionsLaneKeepalive = () => {
      permKeepalive?.close?.();
      hookClient.setOnGlobalChange?.(null);
    };
  },
  stopHotCache: async () => {
    stopPermissionsLaneKeepalive?.();
    stopPermissionsLaneKeepalive = undefined;
    stopStatusPublisher?.();
    stopStatusPublisher = undefined;
    try {
      await sessionFanout.detachOutboundGate();
    } finally {
      try { await sessionFanout.detachHotCache(); }
      finally { await stopGatewayHotCache(); }
    }
  },
  startHooks: startGatewayHookService,
  startProjection: startGatewayProjectionService,
  stopProjection: stopGatewayProjectionService,
  stopHooks: stopGatewayHookService,
  startCoreDeviceSyncRecovery: () =>
    startGatewayCoreDeviceSyncRecovery({
      db: getGatewayStore,
      sync: createDaemonDeviceAuthoritySync(),
    }),
  stopCoreDeviceSyncRecovery: (coordinator) => coordinator?.stop(),
  startTransports: async () => {
    const host = createTransportHost({
      nexusHome: process.env.NEXUS_HOME?.trim() || join(homedir(), ".nexus"),
      db: getGatewayStore,
    });
    await host.start();
    return host;
  },
  stopTransports: async (host) => host?.stop(),
  startPeerLinks: async () => {
    const nexusHome = resolveNexusHome();
    const manager = new PeerLinkManager({
      db: getGatewayStore,
      nexusHome,
      localOwnerProfile: () => fetchSharedOwnerEmailFromDaemon(nexusHome),
      allowTalkMode: resolveHeadlessAllowTalkLinks(nexusHome),
      nodeSigningIdentity: () => loadOrCreateNodeSigningIdentity({ nexusHome }),
      publicUrl: process.env.NEXUS_PUBLIC_URL?.trim() || process.env.NEXUS_WEB_PUBLIC_URL?.trim() || undefined,
      relayUrl: process.env.NEXUS_PEER_RELAY_URL?.trim() || undefined,
      relayToken: process.env.NEXUS_PEER_RELAY_TOKEN?.trim() || undefined,
    });
    registerPeerSessionHandlers(manager, {
      db: getGatewayStore,
      apiV1: (req, peerAuth) => dispatchPeerAuthorizedApi(req, peerAuth),
      prompt: (req, peerAuth) => handleConversationPromptPost(req, { peerAuth }),
      interrupt: (req, peerAuth) => handleConversationInterruptPost(req, { peerAuth }),
      steer: (req, peerAuth) => handleConversationSteerPost(req, { peerAuth }),
      compact: (req, peerAuth) => handleConversationCompactPost(req, { peerAuth }),
      queue: (req, peerAuth) => handleConversationQueueGet(req, { peerAuth }),
      commandQueueHub: () => activeCommandQueueHub,
      hookDecisions: () => getSharedHookDecisionsClient(),
      pushEvents: gatewayPushEvents,
      deviceSessionHub: sharedDeviceSessionHub,
      nexusHome: resolveNexusHome(),
    });
    await manager.start();
    return manager;
  },
  startPeerBus: (manager) => {
    const bridge = new PeerBusBridge({
      manager,
      db: getGatewayStore,
      commands: createCommandIngressSubmitter(),
      lookupDaemonThread: fetchDaemonActiveThread,
    });
    bridge.register();
    return bridge;
  },
  stopPeerLinks: async (manager) => manager?.stop(),
  startPeerRelay: async () => {
    const role = resolveRelayRoleConfig();
    if (!role.enabled) return undefined;
    const relay = new PeerRelay({
      db: getGatewayStore,
      enabled: true,
      requireToken: role.requireToken,
    });
    await relay.start();
    return relay;
  },
  stopPeerRelay: async (relay) => relay?.stop(),
  startTunnelRelay: async () => {
    const role = resolveRelayRoleConfig();
    if (!role.enabled) {
      return undefined;
    }
    const relay = new TunnelRelay({
      db: getGatewayStore,
      enabled: true,
      publicUrl: role.publicUrl,
      sniListenPort: role.sniPort,
      requireToken: role.requireToken,
    });
    await relay.start();
    return relay;
  },
  stopTunnelRelay: async (relay) => relay?.stop(),
  startTunnelClient: async ({ fetchHandler, wsUpgradeHandler }) => {
    const client = new TunnelClient({
      db: getGatewayStore,
      nodeSigningIdentity: () => loadOrCreateNodeSigningIdentity(),
      fetchHandler,
      wsUpgradeHandler,
      tlsStorageDir: join(resolveNexusHome(), "remote-tls"),
    });
    await client.start();
    return client;
  },
  stopTunnelClient: async (client) => client?.stop(),
  stopConnection: async () => { closeSharedDaemonPushConnector(); closeSharedHookDecisionsClient(); await closeGatewayStore(); },
  attachRecording: attachGatewayRecording,
};

const DEFAULT_DISPATCHERS: HeadlessGatewayDispatchers = {
  acp: () => gatewayAcpOptions(),
  aguiObserve: (request) => observeScoped(request, { canonicalDb: getGatewayStore }),
  apiV1: dispatchApi,
  networkMcp: dispatchNetworkMcp,
  webuiApi: dispatchWebuiApi,
};

/**
 * API-only gateway request handler. It intentionally exposes the REST spine and
 * authenticated network MCP while returning 404 for webconsole/UI routes.
 */
export async function handleHeadlessGatewayRequest(
  request: Request,
  dispatchers: HeadlessGatewayDispatchers = DEFAULT_DISPATCHERS,
  env: NodeJS.ProcessEnv = process.env,
  options: {
    serveWebconsoleStatic?: boolean;
    webconsoleStatic?: WebconsoleStaticOptions;
  } = {},
): Promise<Response> {
  const socketLocality = currentSocketLocality();
  const isTunneled =
    options.serveWebconsoleStatic === true ||
    Boolean(socketLocality?.remoteAddress?.startsWith("tunnel:"));
  const csrfFailure = browserMutationCsrfFailure(request, {
    enforce: !isLocalOperatorWebAuthMode(webAuthModeFromEnv(env)),
    tunneled: isTunneled,
    expectedOrigin: socketLocality?.tunnelPublicOrigin,
  });
  if (csrfFailure) return csrfFailure;
  const url = new URL(request.url);
  if (isTunneled) {
    const routeClass = classifyTunnelHttpRoute(request.method, url.pathname);
    if (routeClass === "denied") {
      return json(
        {
          error: {
            code: "forbidden",
            message: "route is not reachable over remote tunnel",
          },
        },
        403,
      );
    }
    if (routeClass === "static") {
      return serveWebconsoleStatic(request, {
        ...options.webconsoleStatic,
        env: options.webconsoleStatic?.env ?? env,
      });
    }
    if (routeClass === "lens_entry" || url.pathname.startsWith("/lens/")) {
      return serveLens(request, socketLocality?.tunnelPublicOrigin, dispatchers.canonicalDb ?? getGatewayStore, env);
    }
    if (routeClass === "device_auth" || routeClass === "owner_auth") {
      const authCheck = inspectTunnelAuthHeaders(request.headers);
      if (authCheck.hasDisallowedAuth) {
        return json(
          {
            error: {
              code: "forbidden",
              message: "only owner device credentials are permitted over remote tunnel",
            },
          },
          403,
        );
      }
      if (!authCheck.hasDeviceCred) {
        return json(
          {
            error: {
              code: "unauthorized",
              message: "owner device authentication required over remote tunnel",
            },
          },
          401,
        );
      }
    }
  }
  if (
    (request.method === "GET" || request.method === "HEAD") &&
    url.pathname === ANDROID_ASSET_LINKS_PATH
  ) {
    const entries = resolveConfiguredAndroidAppLinks({
      env,
      nexusHome: options.webconsoleStatic?.nexusHome,
      explicitEntries: options.webconsoleStatic?.androidAppLinks,
    });
    const dalResponse = serveAndroidAssetLinks(request.method, entries);
    if (dalResponse) return dalResponse;
  }
  if (url.pathname === "/api/mcp") {
    return dispatchers.networkMcp(request);
  }
  if (isWebuiApiPath(url.pathname)) {
    return dispatchers.webuiApi(request);
  }
  if (request.method === "GET" && url.pathname === "/api/agui/observe") {
    return dispatchers.aguiObserve(request);
  }
  if (url.pathname === "/api/v1" || url.pathname.startsWith("/api/v1/")) {
    return dispatchers.apiV1(request);
  }
  return json(
    {
      error: {
        code: "not_found",
        message: "headless Nexus gateway serves only /api/v1/*, /api/mcp, and AG-UI observe/WS",
      },
    },
    404,
  );
}

/** Guard a packaged TanStack handler with the same browser mutation contract as headless mode. */
export function guardGatewayBrowserRequest(
  request: Request,
  next: (request: Request) => Promise<Response>,
  env: NodeJS.ProcessEnv = process.env,
): Promise<Response> {
  const failure = browserMutationCsrfFailure(request, {
    enforce: !isLocalOperatorWebAuthMode(webAuthModeFromEnv(env)),
  });
  return failure ? Promise.resolve(failure) : next(request);
}

/**
 * Creates the independently distributed gateway server, including its public
 * AG-UI WebSocket upgrade lane. The WebUI remains a separate package.
 */
export async function createHeadlessGatewayServer(
  dispatchers: HeadlessGatewayDispatchers = DEFAULT_DISPATCHERS,
  lifecycle: HeadlessGatewayLifecycle = DEFAULT_LIFECYCLE,
  options?: {
    existingServer?: ReturnType<typeof createServer>;
    beforeAttachHandlers?: () => void;
    beforeAttachUpgrade?: () => void;
    onAttachFailed?: () => void;
  },
) {
  await lifecycle.startHotCache?.();
  let hooks:
    | (Pick<GatewayHookService, "afterReceipt"> & {
        hasEnabledAfterReceiptHooks?: () => boolean;
      })
    | undefined;
  let coreDeviceSyncRecovery: CoreDeviceAuthorityRecoveryCoordinator | undefined;
  let transportHost: TransportHost | undefined;
  let unpublishTransportHost: (() => void) | undefined;
  let peerLinkManager: PeerLinkManager | undefined;
  let unpublishPeerLinkManager: (() => void) | undefined;
  let peerBusBridge: PeerBusBridge | undefined;
  let unpublishPeerBusBridge: (() => void) | undefined;
  let peerRelay: PeerRelay | undefined;
  let unpublishPeerRelay: (() => void) | undefined;
  let tunnelRelay: TunnelRelay | undefined;
  let unpublishTunnelRelay: (() => void) | undefined;
  let tunnelClient: TunnelClient | undefined;
  let unpublishTunnelClient: (() => void) | undefined;
  try {
    hooks = await lifecycle.startHooks();
    peerLinkManager = await lifecycle.startPeerLinks?.();
    if (peerLinkManager) {
      unpublishPeerLinkManager = publishGatewayPeerLinkManager(peerLinkManager);
      peerBusBridge = lifecycle.startPeerBus?.(peerLinkManager);
      if (peerBusBridge) unpublishPeerBusBridge = publishGatewayPeerBusBridge(peerBusBridge);
    }
    peerRelay = await lifecycle.startPeerRelay?.();
    if (peerRelay) {
      unpublishPeerRelay = publishGatewayPeerRelay(peerRelay);
    }
    tunnelRelay = await lifecycle.startTunnelRelay?.();
    if (tunnelRelay) {
      unpublishTunnelRelay = publishGatewayTunnelRelay(tunnelRelay);
    }
    await lifecycle.startProjection({
      hasAfterReceiptHooks: () => hooks?.hasEnabledAfterReceiptHooks?.() ?? Boolean(hooks),
      afterReceipt: async (event, meta) => {
        if (hooks) await hooks.afterReceipt(event, meta);
        if (peerBusBridge) {
          try {
            await peerBusBridge.onLocalMessageAccepted(event);
          } catch {
            // Peer bus mirroring is best-effort and must never fail local projection receipts.
          }
        }
      },
    });
    await lifecycle.readyHotCache?.();
    coreDeviceSyncRecovery = await lifecycle.startCoreDeviceSyncRecovery?.();
    transportHost = await lifecycle.startTransports?.();
    if (transportHost) unpublishTransportHost = publishGatewayTransportHost(transportHost);
  } catch (error) {
    await Promise.resolve(
      lifecycle.stopCoreDeviceSyncRecovery?.(coreDeviceSyncRecovery),
    ).catch(() => undefined);
    unpublishTunnelRelay?.();
    await lifecycle.stopTunnelRelay?.(tunnelRelay).catch(() => undefined);
    unpublishPeerRelay?.();
    await lifecycle.stopPeerRelay?.(peerRelay).catch(() => undefined);
    peerBusBridge?.stop();
    unpublishPeerBusBridge?.();
    unpublishPeerLinkManager?.();
    await lifecycle.stopPeerLinks?.(peerLinkManager).catch(() => undefined);
    unpublishTransportHost?.();
    await lifecycle.stopTransports?.(transportHost);
    await lifecycle.stopProjection().catch(() => undefined);
    await lifecycle.stopHooks().catch(() => undefined);
    await lifecycle.stopHotCache?.().catch(() => undefined);
    await lifecycle.stopConnection?.();
    throw error;
  }
  const fetchHandler = (request: Request) =>
    handleHeadlessGatewayRequest(request, dispatchers);
  const tunneledFetchHandler = (request: Request) =>
    handleHeadlessGatewayRequest(request, dispatchers, process.env, {
      serveWebconsoleStatic: true,
      webconsoleStatic: lifecycle.webconsoleStatic,
    });
  const requestHandler = (req: IncomingMessage, res: ServerResponse) => {
    void (async () => {
      if (tunnelRelay && (await tunnelRelay.handleHttpRequest(req, res))) {
        return;
      }
      await handleNodeRequest(req, res, dispatchers);
    })();
  };
  const server = options?.existingServer ?? createServer();
  // Detach any migrating listeners synchronously right before attaching the full request handler
  // so HTTP polls never hit a listener-less server during async startup work above.
  options?.beforeAttachHandlers?.();
  server.on("request", requestHandler);
  let sockets: Awaited<ReturnType<typeof attachHeadlessGatewayWs>> | undefined;
  let recording: { stop(): Promise<void> } | undefined;
  try {
    const acp = typeof dispatchers.acp === "function" ? await dispatchers.acp() : dispatchers.acp;
    sockets = await attachHeadlessGatewayWs(server, {
      canonicalDb: dispatchers.canonicalDb,
      deviceSessionHub: dispatchers.deviceSessionHub,
      fetchHandler,
      acp,
      peerLinkManager,
      peerRelay,
      tunnelRelay,
      beforeAttachUpgrade: options?.beforeAttachUpgrade,
    });
    tunnelClient = await lifecycle.startTunnelClient?.({
      fetchHandler: tunneledFetchHandler,
      wsUpgradeHandler: (req, socket, head, override) => {
        sockets?.handleTunneledUpgrade(req, socket, head, override);
      },
    });
    if (tunnelClient) {
      unpublishTunnelClient = publishGatewayTunnelClient(tunnelClient);
    }
    recording = lifecycle.attachRecording?.(server);
  } catch (error) {
    if (options?.existingServer) {
      server.off("request", requestHandler);
      options.onAttachFailed?.();
    }
    unpublishTunnelClient?.();
    await lifecycle.stopTunnelClient?.(tunnelClient).catch(() => undefined);
    await sockets?.shutdown().catch(() => undefined);
    unpublishTunnelRelay?.();
    unpublishPeerRelay?.();
    peerBusBridge?.stop();
    unpublishPeerBusBridge?.();
    unpublishPeerLinkManager?.();
    unpublishTransportHost?.();
    for (const stop of [
      () => lifecycle.stopCoreDeviceSyncRecovery?.(coreDeviceSyncRecovery),
      () => lifecycle.stopTunnelRelay?.(tunnelRelay),
      () => lifecycle.stopPeerRelay?.(peerRelay),
      () => lifecycle.stopPeerLinks?.(peerLinkManager),
      () => lifecycle.stopTransports?.(transportHost),
      () => lifecycle.stopProjection(),
      () => lifecycle.stopHooks(),
      () => lifecycle.stopHotCache?.(),
      () => lifecycle.stopConnection?.(),
    ]) await Promise.resolve().then(stop).catch(() => undefined);
    throw error;
  }
  const socketAttachment = sockets;
  let recordingStop: Promise<void> | undefined;
  const stopRecording = () => recordingStop ??= recording?.stop() ?? Promise.resolve();
  let cleanup: Promise<void> | undefined;
  const stopServices = () => cleanup ??= (() => {
    const run = (async () => {
      const failures: unknown[] = [];
      for (const stop of [
        () => lifecycle.stopCoreDeviceSyncRecovery?.(coreDeviceSyncRecovery),
        () => { unpublishTunnelClient?.(); unpublishTunnelClient = undefined; },
        () => lifecycle.stopTunnelClient?.(tunnelClient),
        () => { unpublishTunnelRelay?.(); unpublishTunnelRelay = undefined; },
        () => lifecycle.stopTunnelRelay?.(tunnelRelay),
        () => { unpublishPeerRelay?.(); unpublishPeerRelay = undefined; },
        () => lifecycle.stopPeerRelay?.(peerRelay),
        () => { peerBusBridge?.stop(); unpublishPeerBusBridge?.(); unpublishPeerBusBridge = undefined; },
        () => { unpublishPeerLinkManager?.(); unpublishPeerLinkManager = undefined; },
        () => lifecycle.stopPeerLinks?.(peerLinkManager),
        () => { unpublishTransportHost?.(); unpublishTransportHost = undefined; },
        () => lifecycle.stopTransports?.(transportHost),
        () => lifecycle.stopProjection(),
        () => lifecycle.stopHooks(),
        () => lifecycle.stopHotCache?.(),
        () => lifecycle.stopConnection?.(),
      ]) {
        try { await stop(); } catch (error) { failures.push(error); }
      }
      if (failures.length) throw new AggregateError(failures, "Gateway service shutdown failed");
    })();
    if (lifecycle === DEFAULT_LIFECYCLE) {
      pendingDefaultShutdown = run.finally(() => {
        if (pendingDefaultShutdown === run) pendingDefaultShutdown = undefined;
      });
    }
    return run;
  })();
  server.once("close", () => {
    const closeTask = Promise.allSettled([stopRecording(), socketAttachment.shutdown()]).then(stopServices)
      .catch((error) => {
        process.stderr.write(`Nexus Gateway shutdown failed: ${String(error)}\n`);
      });
    if (lifecycle === DEFAULT_LIFECYCLE) {
      pendingDefaultShutdown = closeTask.finally(() => {
        if (pendingDefaultShutdown === closeTask) pendingDefaultShutdown = undefined;
      });
    }
  });
  return Object.assign(server, {
    transportHost,
    peerLinkManager,
    peerBusBridge,
    peerRelay,
    tunnelRelay,
    tunnelClient,
    async shutdown(): Promise<void> {
      // Fence both intake paths immediately. The launcher's socket deadline can
      // then drain existing connections without new peers arriving behind it.
      const results = await Promise.allSettled([
        stopRecording(),
        Promise.resolve().then(() => {
          unpublishTunnelClient?.();
          unpublishTunnelClient = undefined;
          return lifecycle.stopTunnelClient?.(tunnelClient);
        }),
        socketAttachment.shutdown(),
        server.listening && new Promise<void>((resolve, reject) => {
          server.close((error) => error ? reject(error) : resolve());
        }),
      ]);
      await stopServices();
      const errors = results.filter((result): result is PromiseRejectedResult => result.status === "rejected");
      if (errors.length) throw new AggregateError(errors.map(result => result.reason), "Gateway connection shutdown failed");
    },
  });
}

export interface MigrationGateDeps {
  env?: NodeJS.ProcessEnv;
  probe?: () => Promise<GatewayPluginDbProbeResult>;
  retryMigration?: () => Promise<{ ok: boolean; error?: string }>;
  retryIntervalMs?: number;
  dispatchers?: HeadlessGatewayDispatchers;
  lifecycle?: HeadlessGatewayLifecycle;
  createFullServer?: (existingServer: ReturnType<typeof createServer>) => Promise<{ shutdown(): Promise<void> }>;
}

/**
 * Create the headless Gateway HTTP server gated on `plugin.migration.completed.gateway`.
 *
 * - If daemon `plugin.db` is not in use OR migration is already complete, starts the normal
 *   headless Gateway immediately with zero extra overhead.
 * - If `completed.gateway` is missing (migration still running or previously failed), binds the
 *   HTTP server immediately in `migrating` mode:
 *     - `GET /api/v1/health/live` -> `200 { status: "ok", migrating: true }`
 *     - `GET /api/v1/health`      -> `200 { status: "migrating", migrating: true, ... }`
 *     - All other HTTP routes     -> `503 { status: "migrating", error: { code: "gateway_migrating", ... } }`
 *     - All WebSocket upgrades    -> `503 Service Unavailable` with `Retry-After: 2`
 *   Concurrently retries `plugin.retry({ pluginId: "gateway", yes: true })` automatically when
 *   needed, and atomically attaches the full Gateway handlers onto the exact same listening server
 *   the moment `completed.gateway` is verified — never returning 500s during migration.
 */
export async function createMigrationAwareHeadlessGatewayServer(
  deps: MigrationGateDeps = {},
) {
  const env = deps.env ?? process.env;
  const dispatchers = deps.dispatchers ?? DEFAULT_DISPATCHERS;
  const lifecycle = deps.lifecycle ?? DEFAULT_LIFECYCLE;
  const resolvedNexusHome = env.NEXUS_HOME?.trim() || join(homedir(), ".nexus");
  const probeFn =
    deps.probe ??
    (() => probeGatewayPluginDbReady({ nexusHome: resolvedNexusHome, waitMs: 1_500 }));
  const retryFn =
    deps.retryMigration ??
    (() => retryGatewayPluginMigration({ nexusHome: resolvedNexusHome }));

  if (!deps.probe && !shouldUseDaemonPluginDb(env)) {
    return createHeadlessGatewayServer(dispatchers, lifecycle);
  }

  const initialProbe = await probeFn();
  if (initialProbe.status === "ready") {
    return createHeadlessGatewayServer(dispatchers, lifecycle);
  }

  const server = createServer();
  let stopped = false;
  let ready = false;
  let attempt = 1;
  let phase: "migrating" | "retrying" | "activating" =
    initialProbe.status === "failed" ? "retrying" : "migrating";
  let lastReason = initialProbe.reason ?? "waiting for gateway migration completion";
  let retryTimer: ReturnType<typeof setTimeout> | undefined;
  let fullServerHandle: { shutdown(): Promise<void> } | undefined;

  const migratingRequestHandler = (req: IncomingMessage, res: ServerResponse) => {
    const reqPath = (req.url ?? "/").split("?")[0] ?? "/";
    const method = (req.method ?? "GET").toUpperCase();
    if (method === "GET" && reqPath === "/api/v1/health/live") {
      res.writeHead(200, {
        "content-type": "application/json",
        "x-nexus-gateway-state": "migrating",
      });
      res.end(JSON.stringify({ status: "ok", migrating: true }));
      return;
    }
    if (method === "GET" && reqPath === "/api/v1/health") {
      res.writeHead(200, {
        "content-type": "application/json",
        "x-nexus-gateway-state": "migrating",
      });
      res.end(
        JSON.stringify({
          status: "migrating",
          migrating: true,
          phase,
          attempt,
          message: "Gateway is migrating durable storage; retrying automatically.",
        }),
      );
      return;
    }
    res.writeHead(503, {
      "content-type": "application/json",
      "retry-after": "2",
      "x-nexus-gateway-state": "migrating",
    });
    res.end(
      JSON.stringify({
        status: "migrating",
        migrating: true,
        phase,
        attempt,
        error: {
          code: "gateway_migrating",
          message: "Gateway is migrating durable storage; retrying automatically.",
        },
      }),
    );
  };

  const migratingUpgradeHandler = (
    _req: IncomingMessage,
    socket: import("node:stream").Duplex,
  ) => {
    try {
      socket.write(
        "HTTP/1.1 503 Service Unavailable\r\n" +
          "Content-Type: application/json\r\n" +
          "Retry-After: 2\r\n" +
          "X-Nexus-Gateway-State: migrating\r\n" +
          "Connection: close\r\n\r\n" +
          JSON.stringify({
            status: "migrating",
            error: {
              code: "gateway_migrating",
              message: "Gateway is migrating durable storage; retrying automatically.",
            },
          }),
      );
    } catch {
      // Socket already closed.
    }
    socket.destroy();
  };

  server.on("request", migratingRequestHandler);
  server.on("upgrade", migratingUpgradeHandler);

  const retryIntervalMs = Math.max(50, deps.retryIntervalMs ?? 2_000);

  const runMigrationLoop = async (): Promise<void> => {
    let probe = initialProbe;
    while (!stopped && !ready) {
      if (probe.status === "failed") {
        phase = "retrying";
        process.stderr.write(
          `[gateway:migration] completed.gateway missing (attempt ${attempt}, reason=${lastReason}); triggering automatic plugin.retry\n`,
        );
        const retried = await retryFn();
        if (!retried.ok && retried.error) {
          lastReason = retried.error;
        }
      }
      if (stopped) return;
      probe = await probeFn();
      if (probe.status === "ready") {
        phase = "activating";
        let requestDetached = false;
        let upgradeDetached = false;
        const detachMigratingRequest = () => {
          if (requestDetached) return;
          requestDetached = true;
          server.off("request", migratingRequestHandler);
        };
        const detachMigratingUpgrade = () => {
          if (upgradeDetached) return;
          upgradeDetached = true;
          server.off("upgrade", migratingUpgradeHandler);
        };
        const restoreMigrating = () => {
          if (requestDetached) {
            requestDetached = false;
            server.on("request", migratingRequestHandler);
          }
          if (upgradeDetached) {
            upgradeDetached = false;
            // Clear any partial WS upgrade handler before restoring synchronously.
            server.removeAllListeners("upgrade");
            server.on("upgrade", migratingUpgradeHandler);
          }
        };
        try {
          const factory =
            deps.createFullServer ??
            ((existingServer: ReturnType<typeof createServer>) =>
              createHeadlessGatewayServer(dispatchers, lifecycle, {
                existingServer,
                beforeAttachHandlers: detachMigratingRequest,
                beforeAttachUpgrade: detachMigratingUpgrade,
                onAttachFailed: restoreMigrating,
              }));
          fullServerHandle = await factory(server);
          detachMigratingRequest();
          detachMigratingUpgrade();
          ready = true;
          process.stderr.write(
            `[gateway:migration] plugin.migration.completed.gateway verified; Gateway serving normally\n`,
          );
          return;
        } catch (err) {
          // Restore migrating listeners synchronously if not already restored by onAttachFailed.
          restoreMigrating();
          phase = "retrying";
          lastReason = err instanceof Error ? err.message : String(err);
        }
      } else {
        phase = probe.status === "failed" ? "retrying" : "migrating";
        lastReason = probe.reason ?? lastReason;
      }
      attempt += 1;
      await new Promise<void>((resolve) => {
        retryTimer = setTimeout(resolve, Math.min(retryIntervalMs * Math.min(attempt, 3), 5_000));
      });
    }
  };

  const loopPromise = runMigrationLoop().catch((err) => {
    process.stderr.write(
      `[gateway:migration] unexpected retry loop error: ${err instanceof Error ? err.message : String(err)}\n`,
    );
  });

  return Object.assign(server, {
    async shutdown(): Promise<void> {
      stopped = true;
      if (retryTimer) {
        clearTimeout(retryTimer);
        retryTimer = undefined;
      }
      if (fullServerHandle) {
        await fullServerHandle.shutdown();
        return;
      }
      if (server.listening) {
        await new Promise<void>((resolve, reject) => {
          server.close((error) => (error ? reject(error) : resolve()));
        });
      }
      await Promise.race([
        loopPromise,
        new Promise<void>((resolve) => setTimeout(resolve, 250)),
      ]);
    },
  });
}

/** Attach the bundled AG-UI upgrade lane with Gateway-owned durable message subscriptions. */
export async function attachHeadlessGatewayWs(
  server: Server,
  socketOptions: HeadlessGatewayWsOptions,
) {
  // Every authorization on this lane, at the upgrade and for later frames, runs under the locality
  // of the connection's own socket. Both bootstraps attach here.
  const { acp } = socketOptions;
  const options: HeadlessGatewayWsOptions = {
    ...socketOptions,
    fetchHandler: (request) => runWithRequestLocality(request, () => socketOptions.fetchHandler(request)),
    ...(acp ? { acp: { ...acp, authorize: (request, ...rest) =>
      runWithRequestLocality(request, () => acp.authorize(request, ...rest)) } } : {}),
  };
  const ownsDeveloperEvents = !options.developerEvents;
  const developerEvents = options.developerEvents ?? createGatewayDeveloperEventSource();
  const ownsRuntimeSnapshots = !options.runtimeSnapshots;
  const runtimeSnapshots = options.runtimeSnapshots ?? createRuntimeSnapshotSource({fetchHandler:options.fetchHandler});
  const ownsSessionModels = !options.sessionModels;
  const sessionModels = options.sessionModels ?? createSessionModelSource({ fetchHandler: options.fetchHandler });
  const nowStore = options.nowStore ?? gatewayNowStore;
  const resolveCanonicalDb = async (): Promise<Client | undefined> => {
    try {
      return options.canonicalDb ? await options.canonicalDb() : getGatewayStore();
    } catch {
      return undefined;
    }
  };
  const resolveCaller = async (
    request: Request,
  ): Promise<GatewayCallerIdentity | undefined> => {
    const whoamiRes = await options.fetchHandler(
      deriveSocketRequest(request, new URL("/api/v1/whoami", request.url), {
        method: "GET",
        headers: request.headers,
      }),
    ).catch(() => undefined);
    if (!whoamiRes?.ok) return undefined;
    return (await whoamiRes.json().catch(() => undefined)) as GatewayCallerIdentity | undefined;
  };
  const authorizeObserve = async (
    request: Request,
    target: { agentId?: string; sessionId?: string },
  ): Promise<boolean> => {
    const caller = await resolveCaller(request);
    if (!caller) return false;
    if (!target.agentId && !target.sessionId) {
      const dp = (caller as NowStoreCaller).devicePrincipal;
      return dp ? hasDeviceReadScope(dp) : true;
    }
    if (nowStore.bootstrapping && !nowStore.hydrated) {
      await nowStore.waitUntilHydrated(2_000);
    }
    if (nowStore.hydrated) {
      return nowStore.canObserveSync(caller, target);
    }
    const db = await resolveCanonicalDb();
    if (db) {
      try {
        const observeTarget = await canonicalAgentSessionTarget(db, {
          ...(target.sessionId ? { sessionId: target.sessionId } : {}),
          ...(target.agentId ? { agentId: target.agentId } : {}),
          ...(target.sessionId && target.agentId ? { exact: true } : {}),
        });
        if (!observeTarget) return false;
        const grants = await canonicalAgentAccessGrantsByAgentId(db, observeTarget.owner.agentId).catch(() => []);
        const permitted = boundAcpGrants(grants, caller, false);
        return canObserveAgentSession(observeTarget.owner, caller, permitted);
      } catch {
        return false;
      }
    }
    if (target.sessionId) {
      const hitlUrl = new URL(`/api/v1/sessions/${encodeURIComponent(target.sessionId)}/hitl-status`, request.url);
      if (target.agentId) hitlUrl.searchParams.set("agentId", target.agentId);
      const hitlRes = await options.fetchHandler(
        deriveSocketRequest(request, hitlUrl, { method: "GET", headers: request.headers }),
      ).catch(() => undefined);
      if (!hitlRes) return false;
      if (hitlRes.ok) return true;
      if (hitlRes.status === 503) {
        const errBody = (await hitlRes.json().catch(() => null)) as { error?: { code?: string } } | null;
        return errBody?.error?.code === "hitl_status_unavailable";
      }
      return false;
    }
    return false;
  };
  const unregisterDaemonModelState = gatewayPushEvents.registerDaemonModelStateHandler((payload) => {
    void projectAndPublishSessionModelFromAcpState({
      canonicalDb: () => (options.canonicalDb ? options.canonicalDb() : getGatewayStore()),
      sessionId: payload.sessionId,
      agentId: payload.agentId,
      rawState: payload.state,
      nowStore,
    });
  });
  const unregisterMcpHubChanged = gatewayPushEvents.registerMcpHubChangedHandler((payload) => {
    publishMcpHubChange(
      payload.scope === "tools" ? "tools" : "grants",
      payload.revision,
      gatewayChangeBus,
    );
  });
  const unregisterPluginChanged = gatewayPushEvents.registerPluginChangedHandler((payload) => {
    if (payload.plugin !== "identities") return;
    void Promise.resolve(resolveCanonicalDb())
      .then((db) => {
        if (db) setIdentitiesPluginActive(db, payload.active);
      })
      .catch(() => undefined);
  });
  const resolveFleetMember = async (
    target: { agentId?: string; sessionId?: string },
  ): Promise<Record<string, unknown> | undefined> => {
    if (nowStore.hydrated) {
      const ramMember = nowStore.getMemberByTarget({
        agentId: target.agentId,
        sessionId: target.sessionId,
        includeOffline: true,
      });
      return ramMember ? ({ ...ramMember } as Record<string, unknown>) : undefined;
    }
    const db = await resolveCanonicalDb();
    if (!db) return undefined;
    const member = await canonicalMemberByTarget(db, {
      agentId: target.agentId,
      sessionId: target.sessionId,
      includeOffline: true,
    }).catch(() => undefined);
    return member ? ({ ...member } as Record<string, unknown>) : undefined;
  };
  const acpTransport = options.acp ? createAcpWebSocketTransport(options.acp) : undefined;
  const acpLaneBridge =
    options.acpLaneBridge ??
    (options.acp && aguiAcpBridgeEnabled() ? createAguiAcpLaneBridge(options.acp) : undefined);
  let wss;
  try {
    const publicOrigin = options.publicOrigin ?? (process.env.NEXUS_WEB_PUBLIC_URL?.trim() || process.env.NEXUS_PUBLIC_URL?.trim());
    wss = await attachAguiWsUpgrade(server, {
      fetchHandler: options.fetchHandler,
      developerEvents,
      runtimeSnapshots,
      sessionModels,
      ...(options.daemonFleetStatusEvents !== undefined ? { daemonFleetStatusEvents: options.daemonFleetStatusEvents } : {}),
      authorizeObserve,
      resolveCaller,
      resolveFleetMember,
      canonicalDb: resolveCanonicalDb,
      deviceSessionHub: options.deviceSessionHub,
      nowStore,
      pushEvents: gatewayPushEvents,
      acpTransport,
      acpLaneBridge,
      peerLinkManager: options.peerLinkManager,
      peerRelay: options.peerRelay,
      tunnelRelay: options.tunnelRelay,
      publicOrigin: publicOrigin || undefined,
      beforeAttachUpgrade: options.beforeAttachUpgrade,
    });
    if ((wss as { commandQueueHub?: typeof activeCommandQueueHub }).commandQueueHub) {
      activeCommandQueueHub = (wss as { commandQueueHub?: typeof activeCommandQueueHub }).commandQueueHub;
    }
  } catch (error) {
    unregisterDaemonModelState();
    unregisterMcpHubChanged();
    unregisterPluginChanged();
    await Promise.allSettled([acpTransport?.close(), acpLaneBridge?.close()]);
    if (ownsDeveloperEvents) developerEvents.close();
    if (ownsRuntimeSnapshots) runtimeSnapshots.close();
    if (ownsSessionModels) sessionModels.close();
    throw error;
  }
  const shutdown = wss.shutdown.bind(wss);
  let closing: Promise<void> | undefined;
  Object.assign(wss, { shutdown: () => closing ??= shutdown().finally(() => {
    if (activeCommandQueueHub === (wss as { commandQueueHub?: typeof activeCommandQueueHub }).commandQueueHub) {
      activeCommandQueueHub = undefined;
    }
    unregisterDaemonModelState();
    unregisterMcpHubChanged();
    unregisterPluginChanged();
    if (ownsDeveloperEvents) developerEvents.close();
    if (ownsRuntimeSnapshots) runtimeSnapshots.close();
    if (ownsSessionModels) sessionModels.close();
  }) });
  server.once("close", () => { void wss.shutdown().catch(() => undefined); });
  return wss;
}

async function main(): Promise<void> {
  const port = parsePort(process.env.PORT ?? process.env.NEXUS_GATEWAY_PORT) ?? 4100;
  const host = process.env.HOST ?? process.env.NEXUS_GATEWAY_BIND ?? "127.0.0.1";
  const server = await createMigrationAwareHeadlessGatewayServer();
  server.listen(port, host, () => {
    process.stdout.write(`Nexus headless gateway listening on http://${host}:${port}\n`);
  });
  for (const signal of ["SIGINT", "SIGTERM"] as const) {
    process.once(signal, () => {
      void server.shutdown()
        .then(() => process.exit(0))
        .catch((error) => {
          process.stderr.write(`Nexus Gateway shutdown failed: ${String(error)}\n`);
          process.exit(1);
        });
    });
  }
}

async function handleNodeRequest(
  req: IncomingMessage,
  res: ServerResponse,
  dispatchers: HeadlessGatewayDispatchers,
): Promise<void> {
  const abort = new AbortController();
  // IncomingMessage 'close' also fires after a normal, fully read request body.
  const abortRequest = () => abort.abort();
  const abortResponse = () => { if (!res.writableFinished) abort.abort(); };
  req.once("aborted", abortRequest);
  res.once("close", abortResponse);
  if (req.aborted || res.destroyed) abort.abort();
  try {
    if (
      req.headers[LOCAL_IPC_TOKEN_HEADER] !== undefined ||
      req.headers[LOCAL_CLIENT_KEY_HEADER] !== undefined ||
      req.headers[HUB_GRANT_PROOF_HEADER] !== undefined
    ) {
      if (
        !isLoopbackSocketAddress(req.socket?.remoteAddress) ||
        hasForwardedProxyHeaders(req.headers)
      ) {
        await writeFetchResponse(
          res,
          json(
            {
              error: {
                code: "unauthorized",
                message: "local IPC auth is only permitted over a direct loopback socket",
              },
            },
            401,
          ),
        );
        return;
      }
    }
    const traceId = extractOrMintTraceId(req.headers);
    const startedAt = Date.now();
    const reqMethod = req.method ?? "GET";
    const reqPath = (req.url ?? "/").split("?")[0] ?? "/";
    let response: Response;
    try {
      response = await withTraceContext(traceId, () =>
        runWithSocketLocality(
          {
            remoteAddress: req.socket?.remoteAddress ?? null,
            forwarded: hasForwardedProxyHeaders(req.headers),
          },
          async () => {
            const request = await nodeRequestToFetch(req, abort.signal);
            return handleHeadlessGatewayRequest(request, dispatchers);
          },
        ),
      );
    } catch (innerErr) {
      if (isClientDisconnectError(innerErr, req, res, abort.signal)) {
        return;
      }
      emitGatewayLog({
        level: "error",
        event: "gateway.http.error",
        summary: `unhandled gateway HTTP error on ${reqMethod} ${reqPath}`,
        outcome: "fail",
        trace_id: traceId,
        duration_ms: Date.now() - startedAt,
        error: {
          kind: innerErr instanceof Error ? innerErr.name : "Error",
          message: innerErr instanceof Error ? innerErr.message : String(innerErr),
          http_status: 500,
        },
        data: {
          method: reqMethod,
          path: reqPath,
        },
      });
      if (isResponseClosed(res) || res.headersSent) return;
      const message = innerErr instanceof Error ? innerErr.message : "gateway request failed";
      await writeFetchResponse(res, json({ error: { code: "internal_error", message } }, 500));
      return;
    }
    const durationMs = Date.now() - startedAt;
    const isLogIngestSelf = reqMethod.toUpperCase() === "POST" && reqPath === "/api/v1/logs";
    const isSseStream = reqPath.endsWith("/stream");
    if (!isLogIngestSelf && !isSseStream) {
      emitGatewayLog({
        level: response.status >= 500 ? "error" : "info",
        event: "gateway.http.request",
        summary: `${reqMethod} ${reqPath} -> ${response.status} (${durationMs}ms)`,
        outcome: response.status >= 500 ? "fail" : "ok",
        trace_id: traceId,
        duration_ms: durationMs,
        data: {
          method: reqMethod,
          path: reqPath,
          status: response.status,
        },
      });
    }
    if (!res.headersSent && !isResponseClosed(res)) {
      res.setHeader(NEXUS_TRACE_HEADER, traceId);
    }
    await writeFetchResponse(res, response);
  } catch (err) {
    if (isClientDisconnectError(err, req, res, abort.signal)) {
      return;
    }
    const fallbackTraceId = extractOrMintTraceId(req.headers);
    emitGatewayLog({
      level: "error",
      event: "gateway.http.error",
      summary: `unhandled gateway HTTP error on ${req.method ?? "GET"} ${(req.url ?? "/").split("?")[0]}`,
      outcome: "fail",
      trace_id: fallbackTraceId,
      error: {
        kind: err instanceof Error ? err.name : "Error",
        message: err instanceof Error ? err.message : String(err),
        http_status: 500,
      },
      data: {
        method: req.method ?? "GET",
        path: (req.url ?? "/").split("?")[0],
      },
    });
    if (isResponseClosed(res) || res.headersSent) return;
    const message = err instanceof Error ? err.message : "gateway request failed";
    await writeFetchResponse(res, json({ error: { code: "internal_error", message } }, 500));
  } finally {
    req.removeListener("aborted", abortRequest);
    res.removeListener("close", abortResponse);
  }
}

export function isResponseClosed(
  res: Pick<ServerResponse, "destroyed" | "writableEnded" | "writableFinished"> & {
    socket?: { destroyed?: boolean } | null;
  },
): boolean {
  return Boolean(
    res.destroyed || res.writableEnded || res.writableFinished || res.socket?.destroyed,
  );
}

export function isClientDisconnectError(
  err: unknown,
  req: Pick<IncomingMessage, "destroyed">,
  res: Pick<ServerResponse, "destroyed" | "writableEnded">,
  signal: AbortSignal,
): boolean {
  if (!(signal.aborted || req.destroyed || res.destroyed || res.writableEnded)) {
    return false;
  }
  const code = (err as { code?: unknown } | null)?.code;
  const name = err instanceof Error ? err.name : "";
  const message = err instanceof Error ? err.message : "";
  return (
    code === "ERR_STREAM_PREMATURE_CLOSE" ||
    code === "ERR_STREAM_DESTROYED" ||
    code === "ERR_STREAM_WRITE_AFTER_END" ||
    code === "ECONNRESET" ||
    code === "EPIPE" ||
    code === "ABORT_ERR" ||
    name === "AbortError" ||
    message === "Premature close" ||
    message === "Cannot pipe to a closed or destroyed stream"
  );
}

async function nodeRequestToFetch(req: IncomingMessage, signal: AbortSignal): Promise<Request> {
  const host = req.headers.host ?? "127.0.0.1";
  const url = new URL(req.url ?? "/", `http://${host}`);
  const method = req.method ?? "GET";
  const headers = new Headers();
  for (const [key, value] of Object.entries(req.headers)) {
    if (Array.isArray(value)) {
      for (const entry of value) headers.append(key, entry);
    } else if (value !== undefined) {
      headers.set(key, value);
    }
  }

  const upper = method.toUpperCase();
  const hasBody = upper !== "GET" && upper !== "HEAD";
  return new Request(url, {
    method,
    headers,
    signal,
    body: hasBody ? req : undefined,
    duplex: hasBody ? "half" : undefined,
  } as RequestInit & { duplex?: "half" });
}

async function writeFetchResponse(res: ServerResponse, response: Response): Promise<void> {
  if (isResponseClosed(res)) {
    await response.body?.cancel().catch(() => {});
    return;
  }
  if (!res.headersSent) {
    res.statusCode = response.status;
    const setCookies =
      (response.headers as Headers & { getSetCookie?: () => string[] })
        .getSetCookie?.() ?? [];
    response.headers.forEach((value, key) => {
      if (key.toLowerCase() === "set-cookie") return;
      res.setHeader(key, value);
    });
    if (setCookies.length > 0) {
      res.setHeader("set-cookie", setCookies);
    }
  }
  if (!response.body) {
    if (!isResponseClosed(res)) res.end();
    return;
  }
  if (isResponseClosed(res)) {
    await response.body.cancel().catch(() => {});
    return;
  }

  // pipeline propagates a closed socket back to the Fetch body, including
  // while the source is idle or the socket is waiting for drain.
  await pipeline(Readable.fromWeb(response.body as Parameters<typeof Readable.fromWeb>[0]), res);
}

function json(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "content-type": "application/json" },
  });
}

function parsePort(value: string | undefined): number | undefined {
  const cleaned = value?.trim();
  if (!cleaned) return undefined;
  const port = Number(cleaned);
  if (!Number.isInteger(port) || port <= 0 || port > 65535) {
    throw new Error(`invalid gateway port: ${value}`);
  }
  return port;
}

if (import.meta.url === `file://${process.argv[1]}`) {
  void main();
}
