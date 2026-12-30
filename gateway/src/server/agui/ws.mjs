import { createHash, randomUUID } from "node:crypto";
import { createDaemonPushDeveloperEventSource, sharedDaemonPushConnector } from "./daemonPushRelay.mjs";
import { gatewayPushEvents, sessionModelContentFingerprint } from "./pushEventsBus.mjs";
import {
  gatewayNowStore,
  getDurableTopicGeneration,
  hasDeviceReadScope,
  isDeviceResourceAllowedSync,
  isNowTopic,
  subscribeDurableEventsCommitted,
} from "../now/nowStore.mjs";
import { isDurableEventTopic, readDurableEventsSince } from "../store/repos/durableEvents";
import { gatewayChangeBus } from "../store/changeBus";
import {
  closeSharedHookDecisionsClient,
  getSharedHookDecisionsClient,
} from "../hookDecisionsClient.mjs";
import {
  catalogForHarness,
  findCommand,
  gatewayVerbPath,
  renderHarnessInvocation,
  validateCommandArgs,
} from "./commandRegistry.mjs";
import { bindWebSocketCsrf, browserMutationCsrfFailure } from "../auth/browserMutationAuth.mjs";
import {
  HUB_GRANT_PROOF_HEADER,
  LOCAL_CLIENT_KEY_HEADER,
  LOCAL_IPC_TOKEN_HEADER,
  bindProvenSocketCaller,
  bindSocketLocality,
  currentSocketLocality,
  deriveSocketRequest,
  hasForwardedProxyHeaders,
  isDirectLoopbackRequest,
  isLoopbackSocketAddress,
  resolveGatewayCaller,
  runWithRequestLocality,
} from "../auth/requestIdentity";
import { isLocalOperatorWebAuthMode, webAuthModeFromEnv } from "../auth/webAuthMode";
import {
  handleTerminalWs,
  isAuthorizedLocalTerminalCaller,
  isTerminalWsPath,
} from "../terminal/bridge";
import { subscribeRemoteSessionPush, subscribeRemoteSessionQueue } from "../peer/sessionProxy";
import {
  checkDeviceOperateGrant,
  DEVICE_SESSION_COOKIE_NAME,
  extractDeviceTokenFromRequest,
  isDeviceResourceAllowed,
  isOwnerPasskeyCaller,
  resolveDeviceCallerFromToken,
} from "../devices/auth";
import { emptyDeviceResources } from "../devices/crypto";
import { isDeviceSessionStillActive } from "../devices/store";
import { sharedDeviceSessionHub } from "../devices/sessionHub";
import { LENS_PER_MESSAGE_DEFLATE, upgradeLens } from "../remote/lens";
import { parseCookies } from "../http/cookies";
import {
  inspectTunnelAuthHeaders,
  isAllowedTunnelWsPath,
} from "../remote/tunnelProtocol";

const AGUI_WS_PATH = "/api/agui/ws";
const PEER_WS_PATH = "/api/v1/peer/ws";
const PEER_RELAY_WS_PATH = "/api/v1/peer/relay";
const REMOTE_TUNNEL_WS_PATH = "/api/v1/remote/tunnel";
const RELAY_BUS_WS_PATH = "/api/v1/relay/bus";
const SESSION_EVENTS_PATH = /^\/api\/v1\/agent-sessions\/[^/]+\/events$/;
const ACP_WS_PATH = /^\/api\/v1\/agents\/[^/]+\/acp$/;
const MAX_BUFFERED_AMOUNT = 1024 * 1024;
const MAX_SESSION_CONTROL_FRAME_BYTES = 8 * 1024 * 1024;

// Singleflight in-flight page reads keyed by (db, topic, streamEpoch, afterSeq, limit)
// so aligned subscribers on the same topic share one store query without caching stale results.
const inFlightDurablePageReads = new WeakMap();

function readDurablePageCoalesced(db, options) {
  let byKey = inFlightDurablePageReads.get(db);
  if (!byKey) {
    byKey = new Map();
    inFlightDurablePageReads.set(db, byKey);
  }
  const topicGen = getDurableTopicGeneration(options.topic ?? "");
  const key = `${options.topic ?? ""}\0${topicGen}\0${options.streamEpoch ?? ""}\0${options.afterSeq}\0${options.limit ?? ""}`;
  const existing = byKey.get(key);
  if (existing) return existing;
  const promise = readDurableEventsSince(db, options).finally(() => {
    if (byKey.get(key) === promise) {
      byKey.delete(key);
    }
  });
  byKey.set(key, promise);
  return promise;
}
const SESSION_BACKPRESSURE_REASON = "session.bp:";
const DEVELOPER_BACKPRESSURE_REASON = "developer.backpressure:";
const TOOL_CALL_TOPIC_PREFIX = "sys.agent.";
const TOOL_CALL_TOPIC_SUFFIX = ".tool_call";
const AGENT_LIFECYCLE_TOPIC = "sys.agent.lifecycle";
const TRANSCRIPT_TOPIC_PREFIX = "sys.session.";
const TRANSCRIPT_TOPIC_SUFFIX = ".transcript";
// Temporary client-side spelling for the standard ephemeral agent status channel.
const FLEET_STATUS_TOPIC = "sys.fleet.status";
const FLEET_SESSION_KEY = "fleet";
const TOOL_CALL_RING_LIMIT = 256;
const TOOL_CALL_NAME_LIMIT = 1024;
const TOOL_CALL_START = "TOOL_CALL_START";
const TOOL_CALL_RESULT = "TOOL_CALL_RESULT";
const DEFAULT_COMMAND_QUEUE_EVENT_POLL_MS = 100;
const DEFAULT_COMMAND_QUEUE_OBSERVATION_POLL_MS = 1000;
const IDLE_COMMAND_QUEUE_OBSERVATION_POLL_MS = 60_000;
const SESSION_OUTBOUND = new WeakMap();
const GATEWAY_WS_BOOT_ID = randomUUID();

export function handleWs(socket, request, deps = {}) {
  let currentRequest = request;
  const initialHasBearer = Boolean(extractBearerFromRequest(request));
  let verifiedBearerPrincipal;
  const observe = deps.observe ?? ((req) => routeThroughFetchHandler(deps, req));
  const sessionInput = deps.sessionInput ?? defaultSessionInput(deps);
  const busInput = deps.busInput ?? defaultBusInput(deps);
  const steerInput = deps.steerInput ?? defaultSteerInput(deps);
  const interruptInput = deps.interruptInput ?? defaultInterruptInput(deps);
  const sessionLane = new SessionLaneBinding(request);
  const sessionOutbound = sessionLane.isSessionLane
    ? {
        socket,
        observer: undefined,
        session: true,
        stopped: false,
        lastAcceptedCursor: undefined,
        pendingAcceptedCursor: undefined,
      }
    : undefined;
  if (sessionOutbound) SESSION_OUTBOUND.set(socket, sessionOutbound);
  const abort = new AbortController();
  const commands = new CommandFrames(socket, request, deps, sessionInput, sessionLane, abort.signal);
  const commandQueue = new SessionCommandQueue(socket, request, deps, sessionLane, abort.signal);
  const pushEvents = deps.pushEvents ?? gatewayPushEvents;
  const acpRequests = new SessionAcpRequests(socket, deps.hookDecisions, deps.peerLinkManager);
  const subscriptions = new DeveloperEventSubscriptions(socket, request, deps, sessionLane.expectedNode, pushEvents, sessionLane);
  const runtimeSubscriptions = new RuntimeSnapshotSubscriptions(socket, request, deps.runtimeSnapshots, deps, pushEvents);
  const permissionsSubscriptions = new PermissionsSubscriptions(socket, request, deps.hookDecisions, deps);
  const sessionModelDedupe = new Map();
  let boundSessionInfo;
  const sendSessionModelDeduped = (frame) => {
    if (finished || !frame || typeof frame !== "object") return false;
    const key = `${frame.agentId ?? ""}\u0000${frame.sessionId ?? ""}`;
    const fp = sessionModelContentFingerprint(frame);
    if (!fp || sessionModelDedupe.get(key) === fp) return true;
    sessionModelDedupe.set(key, fp);
    return sendJson(socket, frame);
  };
  let sessionPushUnsubscribes = [];
  let finished = false;
  let resolveClosed;
  const closed = new Promise((resolve) => {
    resolveClosed = resolve;
  });
  let devicePrincipal;
  let ownerSession;
  let unregisterDeviceHub;
  const initialAgentId = (() => {
    try {
      return stringField(new URL(request.url).searchParams.get("agentId"));
    } catch {
      return undefined;
    }
  })();
  let boundAgentId = initialAgentId;

  const finish = () => {
    if (finished) return;
    finished = true;
    unregisterDeviceHub?.();
    unregisterDeviceHub = undefined;
    sessionLane.fail("agent-session socket closed before lane binding completed");
    abort.abort();
    for (const off of sessionPushUnsubscribes.splice(0)) {
      try {
        off();
      } catch (err) {
        process.stderr.write(
          `[gateway:agui] session push unsubscribe failed: ${err instanceof Error ? err.message : String(err)}\n`,
        );
      }
    }
    acpRequests.close();
    subscriptions.close();
    runtimeSubscriptions.close();
    permissionsSubscriptions.close();
    commandQueue.close();
    resolveClosed?.();
  };
  const close = (code, reason) => {
    if (!finished) {
      try {
        socket.close(code, reason);
      } catch {
        // The peer may already be gone; the cleanup below is enough.
      }
    }
    finish();
  };

  const deviceCred = extractDeviceTokenFromRequest(request);
  const deviceAuthPromise = deviceCred.hasExplicitDeviceCredential
    ? authenticateDeviceWs(request, deviceCred, deps, abort.signal)
        .then(async (result) => {
          if (finished) return null;
          if (!result.ok) {
            sessionLane.fail(result.reason);
            close(result.closeCode, result.reason);
            return null;
          }
          if (result.ownerSession) {
            ownerSession = result.ownerSession;
            const hub = deps.deviceSessionHub ?? sharedDeviceSessionHub;
            unregisterDeviceHub = hub.register(
              ownerSession.deviceId,
              (code, reason) => close(code, reason),
              {
                sessionId: ownerSession.sessionId,
                expiresAt: ownerSession.expiresAt,
                idleTimeoutMs: ownerSession.idleTimeoutMs,
                now: typeof deps.now === "function" ? deps.now : undefined,
              },
            );
            if (typeof deps.deviceDb === "function") {
              const db = await deps.deviceDb();
              const stillActive = await isDeviceSessionStillActive(
                db,
                ownerSession.sessionId,
                ownerSession.deviceId,
                ownerSession.policyRevision,
                undefined,
                {
                  now: typeof deps.now === "function" ? deps.now() : undefined,
                  idleTimeoutMs: ownerSession.idleTimeoutMs,
                },
              );
              if (finished) return null;
              if (!stillActive.active) {
                unregisterDeviceHub?.();
                unregisterDeviceHub = undefined;
                const reason = stillActive.reason ?? "device_revoked";
                sessionLane.fail(reason);
                close(4403, reason);
                return null;
              }
            }
            return ownerSession;
          }
          devicePrincipal = result.principal;
          const hub = deps.deviceSessionHub ?? sharedDeviceSessionHub;
          unregisterDeviceHub = hub.register(
            devicePrincipal.deviceId,
            (code, reason) => close(code, reason),
            {
              sessionId: devicePrincipal.sessionId,
              expiresAt: devicePrincipal.expiresAt,
              idleTimeoutMs: devicePrincipal.idleTimeoutMs,
              now: typeof deps.now === "function" ? deps.now : undefined,
              onGrantsUpdated: (nextPrincipal) => {
                devicePrincipal = nextPrincipal;
                if (!nextPrincipal.scopes.has("read")) {
                  close(4403, "device_grants_changed");
                  return;
                }
                if (boundAgentId && !isDeviceResourceAllowed(nextPrincipal, "agent", boundAgentId)) {
                  close(4403, "device_grants_changed");
                  return;
                }
                runtimeSubscriptions.enforceDeviceResources(nextPrincipal);
                subscriptions.enforceDeviceResources(nextPrincipal, boundAgentId);
              },
            },
          );
          if (typeof deps.deviceDb === "function") {
            const db = await deps.deviceDb();
            const stillActive = await isDeviceSessionStillActive(
              db,
              devicePrincipal.sessionId,
              devicePrincipal.deviceId,
              devicePrincipal.policyRevision,
              devicePrincipal.grantRevision,
              {
                now: typeof deps.now === "function" ? deps.now() : undefined,
                idleTimeoutMs: devicePrincipal.idleTimeoutMs,
              },
            );
            if (finished) return null;
            if (!stillActive.active) {
              unregisterDeviceHub?.();
              unregisterDeviceHub = undefined;
              const reason = stillActive.reason ?? "device_revoked";
              sessionLane.fail(reason);
              close(4403, reason);
              return null;
            }
            if (stillActive.principal) {
              devicePrincipal = stillActive.principal;
            }
          }
          if (!devicePrincipal.scopes.has("read")) {
            unregisterDeviceHub?.();
            unregisterDeviceHub = undefined;
            sessionLane.fail("scope_not_granted");
            close(4403, "scope_not_granted");
            return null;
          }
          if (initialAgentId && !isDeviceResourceAllowed(devicePrincipal, "agent", initialAgentId)) {
            unregisterDeviceHub?.();
            unregisterDeviceHub = undefined;
            sessionLane.fail("resource_not_granted");
            close(4403, "resource_not_granted");
            return null;
          }
          return devicePrincipal;
        })
        .catch(() => {
          if (!finished) {
            sessionLane.fail("device authentication failed");
            close(4401, "unauthorized");
          }
          return null;
        })
    : undefined;

  const localIdentity = deviceCred.hasExplicitDeviceCredential
    ? undefined
    : proveLocalSocketIdentity(request, deps, () => close(4401, "local socket credential no longer proves"));
  if (localIdentity) {
    LOCAL_SOCKET_IDENTITY.set(request, localIdentity);
    socket.on?.("close", localIdentity.dispose);
    socket.on?.("error", localIdentity.dispose);
  }
  socket.on?.("close", finish);
  socket.on?.("error", finish);
  socket.on?.("message", (data) => {
    if (finished) return;
    void (async () => {
      if (deviceAuthPromise) {
        const dp = await deviceAuthPromise;
        if (finished || !dp) return;
      }
      if (devicePrincipal || ownerSession) {
        const nowMs = typeof deps.now === "function" ? deps.now() : Date.now();
        const exp = devicePrincipal?.expiresAt ?? ownerSession?.expiresAt;
        if (exp !== undefined && nowMs >= exp) {
          close(4403, "device_session_expired");
          return;
        }
        unregisterDeviceHub?.touchActivity?.();
      }
      const refreshAuth = async (bearer) => {
        if (finished) return { ok: false, status: 401, error: "socket closed" };
        if (deviceCred.hasExplicitDeviceCredential || devicePrincipal || ownerSession) {
          return { ok: false, status: 403, error: "auth.refresh is not supported on device sessions" };
        }
        if (!initialHasBearer) {
          return { ok: false, status: 403, error: "auth.refresh requires a bearer-authenticated socket" };
        }
        if (!isValidBearerToken(bearer)) {
          return { ok: false, status: 400, error: "invalid bearer token" };
        }
        const currentBearer = extractBearerFromRequest(currentRequest);
        if (currentBearer === bearer) {
          return { ok: true };
        }
        const nextHeaders = new Headers(currentRequest.headers);
        nextHeaders.set("authorization", `Bearer ${bearer}`);
        const nextRequest = deriveSocketRequest(currentRequest, currentRequest.url, {
          method: currentRequest.method,
          headers: nextHeaders,
        });
        const baseline = verifiedBearerPrincipal
          ?? await resolveBearerPrincipal(currentRequest, deps, abort.signal);
        if (finished || !baseline) {
          return { ok: false, status: 401, error: "invalid bearer token" };
        }
        const nextPrincipal = await resolveBearerPrincipal(nextRequest, deps, abort.signal);
        if (finished || !nextPrincipal) {
          return { ok: false, status: 401, error: "invalid bearer token" };
        }
        if (!sameBearerPrincipal(baseline, nextPrincipal)) {
          return { ok: false, status: 403, error: "bearer principal mismatch" };
        }
        verifiedBearerPrincipal = nextPrincipal;
        if (localIdentity) {
          LOCAL_SOCKET_IDENTITY.set(nextRequest, localIdentity);
        }
        currentRequest = nextRequest;
        sessionLane.updateRequest(nextRequest);
        commands.updateRequest(nextRequest);
        commandQueue.updateRequest(nextRequest);
        subscriptions.updateRequest(nextRequest);
        runtimeSubscriptions.updateRequest(nextRequest);
        permissionsSubscriptions.updateRequest(nextRequest);
        return { ok: true };
      };
      await handleClientFrame(String(data), {
        socket,
        request: currentRequest,
        refreshAuth,
        sessionInput,
        busInput,
        steerInput,
        interruptInput,
        subscriptions,
        runtimeSubscriptions,
        permissionsSubscriptions,
        commands,
        commandQueue,
        sessionLane,
        deps,
        pushEvents,
        sendSessionModelDeduped,
        getBoundSessionInfo: () => boundSessionInfo,
        getDevicePrincipal: () => devicePrincipal,
        getBoundAgentId: () => boundAgentId,
        now: deps.now,
      });
    })();
  });

  void (async () => {
    if (deviceAuthPromise) {
      const dp = await deviceAuthPromise;
      if (finished || !dp) return;
    }
    if (sessionLane.nodeError) {
      sessionLane.fail(sessionLane.nodeError);
      close(1011, sessionLane.nodeError);
      return;
    }
    // Dedicated events lane: a socket with no
    // observe target is legal — it carries only subscribe/command frames, no content
    // stream. Without this, a bare socket died 1011 "missing target".
    if (!hasObserveTarget(request)) return;
    try {
      const response = await observe(toObserveRequest(request, abort.signal));
      if (abort.signal.aborted) {
        await response.body?.cancel?.().catch(() => {});
        return;
      }
      if (!response.ok) {
        const reason = await errorReason(response);
        const closeCode = closeCodeForStatus(response.status);
        try {
          console.warn(JSON.stringify({
            event: "gateway.agui.observe.failed",
            status: response.status,
            closeCode,
            reason,
            session: sessionLaneTargetFromRequest(request) ?? sessionIdFromPath(request) ?? null,
            path: new URL(request.url).pathname,
          }));
        } catch {
          // Diagnostic logging must not alter close handling.
        }
        sessionLane.fail(reason);
        close(closeCode, reason);
        return;
      }
      const boundTarget = sessionLane.bindResponse(response);
      if (boundTarget) {
        boundAgentId = boundTarget.agentId;
        if (devicePrincipal && !isDeviceResourceAllowed(devicePrincipal, "agent", boundTarget.agentId)) {
          await response.body?.cancel?.().catch(() => {});
          sessionLane.fail("resource_not_granted");
          close(4403, "resource_not_granted");
          return;
        }
        const remoteNode = boundTarget.node;
        sendJson(socket, {
          t: "session.bound",
          agentId: boundTarget.agentId,
          sessionId: boundTarget.expectedSessionId,
          ...(boundTarget.node ? { node: boundTarget.node } : {}),
        });
        const runtimeId = stringField(response.headers.get("x-nexus-runtime-id"));
        const resolveRuntime = deps.fetchHandler && (async () => {
          const sessionId = boundTarget.expectedSessionId;
          const url = new URL(`/api/v1/sessions/${encodeURIComponent(sessionId)}/acp-requests`, request.url);
          url.searchParams.set("agentId", boundTarget.agentId);
          if (remoteNode) url.searchParams.set("node", remoteNode);
          const response = await deps.fetchHandler(deriveSocketRequest(currentRequest, url, {
            headers: currentRequest.headers, signal: abort.signal,
          }));
          if (!response.ok) return;
          const binding = await response.json();
          if (binding.sessionId === sessionId && binding.agentId === boundTarget.agentId) {
            return stringField(binding.runtimeId);
          }
        });
        const resolvePeerCaller = deps.fetchHandler && (async () => {
          const localNode = stringField(deps.peerLinkManager?.localNodeName);
          if (!localNode) return undefined;
          const whoamiRes = await deps.fetchHandler(deriveSocketRequest(currentRequest, new URL("/api/v1/whoami", currentRequest.url), {
            headers: currentRequest.headers,
            signal: abort.signal,
          }));
          if (!whoamiRes.ok) return undefined;
          const whoami = await whoamiRes.json().catch(() => null);
          if (!whoami || typeof whoami.name !== "string" || !whoami.name.trim()) return undefined;
          return {
            name: whoami.name.trim(),
            node: localNode,
            kind: whoami.kind === "agent" ? "agent" : "human",
            tier: whoami.tier === "admin" ? "admin" : "agent",
            ...(typeof whoami.principalId === "string" && whoami.principalId
              ? { principalId: whoami.principalId }
              : {}),
            ...(typeof whoami.sessionId === "string" && whoami.sessionId
              ? { originSessionId: whoami.sessionId }
              : {}),
          };
        });
        acpRequests.start(boundTarget, runtimeId, resolveRuntime, remoteNode, resolvePeerCaller);
        // Remote sessions do not use the local daemon's command-queue observation feed.
        if (!remoteNode) commandQueue.start(boundTarget);
        subscriptions.bindSession(boundTarget.name, remoteNode, boundTarget);
        boundSessionInfo = {
          agentId: boundTarget.agentId,
          sessionId: boundTarget.expectedSessionId,
          runtimeId: runtimeId ?? null,
        };
        if (!remoteNode) {
          sessionPushUnsubscribes.push(
            pushEvents.subscribeAgentLifecycle((frame) => {
              if (!finished && frame.agentId === boundTarget.agentId) {
                sendJson(socket, frame);
              }
            }),
            pushEvents.subscribeTranscriptUpdated((frame) => {
              if (!finished && frame.sessionId === boundTarget.expectedSessionId) {
                sendJson(socket, frame);
              }
            }),
          );
          if (deps.sessionModels) {
            const modelSub = deps.sessionModels.subscribeSession(
              currentRequest,
              {
                agentId: boundTarget.agentId,
                sessionId: boundTarget.expectedSessionId,
                runtimeId: runtimeId ?? null,
              },
              (frame) => sendSessionModelDeduped(frame),
            );
            sessionPushUnsubscribes.push(() => modelSub.close());
          } else {
            sessionPushUnsubscribes.push(
              pushEvents.subscribeSessionModel((frame) => {
                if (!finished && frame.agentId === boundTarget.agentId && frame.sessionId === boundTarget.expectedSessionId) {
                  sendSessionModelDeduped(frame);
                }
              }),
            );
          }
        } else if (deps.peerLinkManager && deps.peerLinkManager.currentLinkMode(remoteNode) === "owner") {
          let pushCancelled = false;
          let pushUnsub;
          let queueUnsub;
          sessionPushUnsubscribes.push(() => {
            pushCancelled = true;
            pushUnsub?.();
            queueUnsub?.();
          });
          void resolvePeerCaller().then((peerCaller) => {
            if (pushCancelled || finished || !peerCaller) return;
            const remoteTarget = {
              node: remoteNode,
              agentId: boundTarget.agentId,
              sessionId: boundTarget.expectedSessionId,
              runtimeId: runtimeId ?? boundTarget.expectedSessionId,
              remoteName: boundTarget.name,
              qualifiedName: `${boundTarget.name}@${remoteNode}`,
            };
            pushUnsub = subscribeRemoteSessionPush(
              deps.peerLinkManager,
              remoteTarget,
              peerCaller,
              (frame) => {
                if (finished || !frame || typeof frame !== "object") return;
                if (frame.t === "session.model") {
                  sendSessionModelDeduped(frame);
                } else {
                  sendJson(socket, frame);
                }
              },
            );
            queueUnsub = subscribeRemoteSessionQueue(
              deps.peerLinkManager,
              remoteTarget,
              peerCaller,
              (frame) => {
                if (finished || !frame || typeof frame !== "object") return;
                sendJson(socket, frame);
                if (frame.t === "command.transition") {
                  const receipt = completedCommandReceipt(frame);
                  if (receipt) sendJson(socket, { t: "command.receipt", ...receipt });
                }
              },
            );
          });
        }
      }
      const sseObserver = boundTarget && deps.commandQueueHub?.requestRefresh
        ? {
            observeAguiFrame(payload) {
              subscriptions.observeAguiFrame(payload);
              const turnType = turnLifecycleFrameType(payload);
              if (turnType) {
                deps.commandQueueHub?.requestRefresh?.(boundTarget, {
                  turnActive: turnType === "RUN_STARTED",
                });
              }
            },
          }
        : subscriptions;
      await pumpSseResponseToSocket(response, socket, abort.signal, sseObserver, {
        session: Boolean(sessionLaneTargetFromRequest(request) || sessionIdFromPath(request)),
        outbound: sessionOutbound,
      });
      close(1000, "observe ended");
    } catch (error) {
      const reason = messageForError(error);
      try {
        console.warn(JSON.stringify({
          event: "gateway.agui.observe.error",
          closeCode: 1011,
          reason,
          session: sessionLaneTargetFromRequest(request) ?? sessionIdFromPath(request) ?? null,
          path: new URL(request.url).pathname,
        }));
      } catch {
        // Diagnostic logging must not alter close handling.
      }
      sessionLane.fail(reason);
      if (!abort.signal.aborted) close(1011, reason);
    }
  })();

  return { closed, close };
}

function hasObserveTarget(request) {
  const url = new URL(request.url);
  if (SESSION_EVENTS_PATH.test(url.pathname)) return true;
  const params = url.searchParams;
  return ["session", "agentId", "thread", "dm", "topic"].some((key) => params.get(key));
}

// Canonical runtime snapshots share this authenticated Gateway socket, not the ephemeral fleet
// or native status feed. IDs cannot be reused within a socket, including after unsubscribe.
// Bound both active readers and lifetime IDs; reconnect resets this transport-local namespace.
function validRuntimeSubscriptionId(value, limit = 128) {
  return typeof value === "string" && value.length > 0
    && !/^\p{White_Space}*$/u.test(value) && !/[\uD800-\uDFFF\p{Cc}]/u.test(value)
    && Buffer.byteLength(value,"utf8") <= limit;
}

class PermissionsSubscriptions {
  #socket; #request; #hookDecisions; #deps;
  #active = new Map(); #used = new Set(); #closed = false;
  constructor(socket, request, hookDecisions, deps = {}) {
    this.#socket = socket;
    this.#request = request;
    this.#hookDecisions = hookDecisions;
    this.#deps = deps;
  }
  updateRequest(nextRequest) {
    this.#request = nextRequest;
  }
  subscribe(frame, devicePrincipal) {
    if (this.#closed) return;
    const { subscriptionId, agentId } = frame;
    if (!validRuntimeSubscriptionId(subscriptionId)
      || (agentId !== undefined && !validRuntimeSubscriptionId(agentId, 1024))
      || Object.keys(frame).some((key) => !["t", "subscriptionId", "agentId"].includes(key))) {
      sendJson(this.#socket, { t: "input.err", error: "invalid permissions subscription" });
      return;
    }
    if (devicePrincipal && agentId && agentId !== "*" && !isDeviceResourceAllowed(devicePrincipal, "agent", agentId)) {
      sendJson(this.#socket, { t: "input.err", status: 403, code: "resource_not_granted", error: "agent resource is not granted to owner device" });
      return;
    }
    if (this.#used.has(subscriptionId)) {
      sendJson(this.#socket, { t: "input.err", error: "permissions subscription ID already used on this socket" });
      return;
    }
    if (this.#active.size >= 8 || this.#used.size >= 64) {
      sendJson(this.#socket, { t: "input.err", error: "permissions subscription limit reached" });
      return;
    }
    this.#used.add(subscriptionId);
    const client = this.#hookDecisions ?? getSharedHookDecisionsClient();
    const filterAgent = agentId && agentId !== "*" ? agentId : undefined;
    const allowed = async (targetAgentId) => {
      if (filterAgent && targetAgentId !== filterAgent) return false;
      if (devicePrincipal && targetAgentId && !isDeviceResourceAllowed(devicePrincipal, "agent", targetAgentId)) return false;
      if (typeof this.#deps.authorizeObserve === "function" && targetAgentId) {
        try {
          return Boolean(await this.#deps.authorizeObserve(this.#request, { agentId: targetAgentId }));
        } catch {
          return false;
        }
      }
      return true;
    };
    const send = (value) => {
      if (this.#closed || !this.#active.has(subscriptionId)) return false;
      return sendJson(this.#socket, value);
    };
    const sub = client.subscribeGlobal({
      onSnapshot: (snap) => {
        void (async () => {
          const items = [];
          for (const item of snap.items ?? []) {
            if (await allowed(item.agentId)) items.push(item);
          }
          send({ t: "permissions.snapshot", subscriptionId, seq: snap.seq ?? 0, items });
        })();
      },
      onOpen: (ev) => {
        void (async () => {
          if (!(await allowed(ev.item?.agentId))) return;
          send({ t: "permissions.open", subscriptionId, seq: ev.seq, item: ev.item });
        })();
      },
      onSettled: (ev) => {
        void (async () => {
          if (!(await allowed(ev.agentId))) return;
          const { t: _t, ...rest } = ev;
          send({ t: "permissions.settled", subscriptionId, ...rest });
        })();
      },
      onUnavailable: (ev) => {
        send({ t: "permissions.unavailable", subscriptionId, reason: ev.reason });
      },
    });
    this.#active.set(subscriptionId, sub);
  }
  unsubscribe(frame) {
    const { subscriptionId } = frame ?? {};
    const sub = this.#active.get(subscriptionId);
    if (!sub) return;
    this.#active.delete(subscriptionId);
    sub.close?.();
    sendJson(this.#socket, { t: "permissions.unsubscribed", subscriptionId });
  }
  close() {
    this.#closed = true;
    for (const sub of this.#active.values()) {
      try {
        sub.close?.();
      } catch (err) {
        process.stderr.write(
          `[gateway:agui] permissions subscription close failed: ${err instanceof Error ? err.message : String(err)}\n`,
        );
      }
    }
    this.#active.clear();
  }
}

class RuntimeSnapshotSubscriptions {
  #socket; #request; #source; #deps; #pushEvents;
  #active = new Map(); #used = new Set(); #closed = false;
  constructor(socket, request, source, deps = {}, pushEvents = gatewayPushEvents) {
    this.#socket = socket; this.#request = request; this.#source = source;
    this.#deps = deps; this.#pushEvents = pushEvents;
  }
  updateRequest(nextRequest) {
    this.#request = nextRequest;
  }
  subscribe(frame, devicePrincipal) {
    if (this.#closed) return;
    const {subscriptionId, agentId} = frame;
    if (!validRuntimeSubscriptionId(subscriptionId) || !validRuntimeSubscriptionId(agentId,1024)
      || Object.keys(frame).some(key => !["t","subscriptionId","agentId"].includes(key))) {
      sendJson(this.#socket,{t:"input.err",error:"invalid runtime subscription"});return;
    }
    if (devicePrincipal && !isDeviceResourceAllowed(devicePrincipal, "agent", agentId)) {
      sendJson(this.#socket, { t: "input.err", status: 403, code: "resource_not_granted", error: "agent resource is not granted to owner device" });
      return;
    }
    if (this.#used.has(subscriptionId)) {
      sendJson(this.#socket,{t:"input.err",error:"runtime subscription ID already used on this socket"});return;
    }
    if (this.#active.size >= 16 || this.#used.size >= 128) {
      sendJson(this.#socket,{t:"input.err",error:"runtime subscription limit reached; reconnect with fresh IDs"});return;
    }
    this.#used.add(subscriptionId);
    const modelDedupe = new Map();
    const entry = {
      agentId,
      close: undefined,
      authorized: false,
      offLifecycle: undefined,
      offModel: undefined,
    };
    this.#active.set(subscriptionId,entry);
    const send = value => {
      if (this.#closed || this.#active.get(subscriptionId) !== entry) return false;
      const payload = JSON.stringify(value);
      if ((this.#socket.bufferedAmount ?? 0) + Buffer.byteLength(payload,"utf8") > MAX_BUFFERED_AMOUNT) {
        this.close();this.#socket.close(1013,"runtime.backpressure");return false;
      }
      this.#socket.send(payload);return true;
    };
    const cleanupEntry = () => {
      entry.offLifecycle?.();
      entry.offLifecycle = undefined;
      entry.offModel?.();
      entry.offModel = undefined;
      entry.close?.();
      entry.close = undefined;
    };
    const isObserveAllowed = async (targetAgentId) => {
      if (typeof this.#deps.authorizeObserve !== "function") return true;
      try {
        return Boolean(await this.#deps.authorizeObserve(this.#request, { agentId: targetAgentId }));
      } catch {
        return false;
      }
    };
    try {
      if (!this.#source) throw new Error("canonical source unavailable");
      const reader = this.#source.subscribe(this.#request,subscriptionId,agentId,(value) => {
        if (value?.t === "runtime.snapshot") {
          entry.authorized = true;
        } else if (value?.t === "runtime.unavailable") {
          entry.authorized = false;
        }
        return send(value);
      });
      entry.offLifecycle = this.#pushEvents.subscribeAgentLifecycle((lifecycleFrame) => {
        if (this.#closed || this.#active.get(subscriptionId) !== entry || !entry.authorized) return;
        if (agentId !== "*" && lifecycleFrame.agentId !== agentId) return;
        void (async () => {
          if (!(await isObserveAllowed(lifecycleFrame.agentId))) return;
          if (this.#closed || this.#active.get(subscriptionId) !== entry || !entry.authorized) return;
          send(lifecycleFrame);
        })();
      });
      entry.offModel = this.#pushEvents.subscribeSessionModel((modelFrame) => {
        if (this.#closed || this.#active.get(subscriptionId) !== entry || !entry.authorized) return;
        if (agentId !== "*" && modelFrame.agentId !== agentId) return;
        void (async () => {
          if (!(await isObserveAllowed(modelFrame.agentId))) return;
          if (this.#closed || this.#active.get(subscriptionId) !== entry || !entry.authorized) return;
          const modelKey = `${modelFrame.agentId}\u0000${modelFrame.sessionId}`;
          const fp = sessionModelContentFingerprint(modelFrame);
          if (!fp || modelDedupe.get(modelKey) === fp) return;
          modelDedupe.set(modelKey, fp);
          send(modelFrame);
        })();
      });
      entry.close = () => {
        entry.offLifecycle?.();
        entry.offLifecycle = undefined;
        entry.offModel?.();
        entry.offModel = undefined;
        reader.close();
      };
      if (this.#closed || this.#active.get(subscriptionId) !== entry) cleanupEntry();
    } catch {
      cleanupEntry();
      send({t:"runtime.unavailable",subscriptionId,agentId,sequence:1,reason:"unavailable"});
      this.#active.delete(subscriptionId);
    }
  }
  unsubscribe(frame) {
    if (!validRuntimeSubscriptionId(frame.subscriptionId) || Object.keys(frame).some(key => !["t","subscriptionId"].includes(key))) {
      sendJson(this.#socket,{t:"input.err",error:"invalid runtime unsubscribe"});return;
    }
    const entry = this.#active.get(frame.subscriptionId);
    this.#active.delete(frame.subscriptionId);
    entry?.close?.();
  }
  enforceDeviceResources(nextPrincipal) {
    if (this.#closed) return;
    for (const [subscriptionId, entry] of [...this.#active.entries()]) {
      if (!isDeviceResourceAllowed(nextPrincipal, "agent", entry.agentId)) {
        this.#active.delete(subscriptionId);
        entry.close?.();
        try {
          this.#socket.send(JSON.stringify({
            t: "runtime.unavailable",
            subscriptionId,
            agentId: entry.agentId,
            sequence: 1,
            reason: "device_grants_changed",
          }));
        } catch {
          // Best-effort notification on already-closed socket.
        }
      }
    }
  }
  close() {
    if (this.#closed) return;
    this.#closed = true;
    for (const entry of this.#active.values()) entry.close?.();
    this.#active.clear();this.#used.clear();
  }
}

export async function attachAguiWsUpgrade(server, options = {}) {
  let publicOrigin;
  if (options.publicOrigin !== undefined) {
    const configured = new URL(options.publicOrigin);
    if (!["http:", "https:"].includes(configured.protocol) || configured.username || configured.password || configured.search || configured.hash) {
      throw new Error("invalid trusted Gateway public origin");
    }
    publicOrigin = configured.origin;
  }
  const { WebSocketServer } = await import("ws");
  const wss = new WebSocketServer({ noServer: true });
  const lensWss = new WebSocketServer({
    noServer: true,
    maxPayload: 32 * 1024 * 1024,
    perMessageDeflate: LENS_PER_MESSAGE_DEFLATE,
  });
  // ONE watcher per gateway process. Lane sockets subscribe to this hub; they never create their
  // own timers or DB polls. The hub reads the append-only transition projection with a monotonic
  // cursor and fans events out by exact durable session id.
  const commandQueueHub = options.commandQueueHub ?? (
    typeof options.fetchHandler === "function" ? new CommandQueueHub({
      ...options,
      commandQueueObservationConnector: options.commandQueueObservationConnector === null
        ? undefined : options.commandQueueObservationConnector ?? sharedDaemonPushConnector,
    }) : undefined
  );
  const ownsSharedHookDecisions =
    options.hookDecisions === undefined && typeof options.fetchHandler === "function";
  const hookDecisions =
    options.hookDecisions === null
      ? undefined
      : (options.hookDecisions ?? (ownsSharedHookDecisions ? getSharedHookDecisionsClient() : undefined));
  const socketOptions = { ...options, commandQueueHub, hookDecisions };
  const handles = new Set();
  let stopped = false;
  let shutdown;
  const dispatchUpgrade = (req, socket, head, override = {}) => {
    if (stopped) { socket.destroy(); return; }
    let upgradePath = "";
    try { upgradePath = new URL(req.url ?? "/", "http://127.0.0.1").pathname; }
    catch { socket.destroy(); return; }
    const upgradeLocality = currentSocketLocality();
    const tunnelLocality = upgradeLocality?.remoteAddress?.startsWith("tunnel:") ? upgradeLocality : undefined;
    const isTunneled = override.fromTunnel === true || Boolean(tunnelLocality);
    if (!isTunneled && options.tunnelRelay?.matchesSubdomainRequest?.(req)) {
      void options.tunnelRelay.handleSubdomainWsUpgrade(req, socket, head).catch(() => socket.destroy());
      return;
    }
    if (upgradePath === RELAY_BUS_WS_PATH) {
      if (isTunneled) {
        writeUpgradeRejection(socket, 403, "Forbidden");
        return;
      }
      if (options.tunnelRelay?.handleRelayBusUpgrade) {
        void options.tunnelRelay.handleRelayBusUpgrade(req, socket, head).catch(() => socket.destroy());
      } else {
        try {
          socket.write("HTTP/1.1 404 Not Found\r\nConnection: close\r\nContent-Length: 0\r\n\r\n");
        } catch {
          // Ignore write failure on already-closed socket.
        }
        socket.destroy();
      }
      return;
    }
    if (!isTunneled && upgradePath === REMOTE_TUNNEL_WS_PATH) {
      if (options.tunnelRelay) {
        void options.tunnelRelay.handleUpgrade(req, socket, head).catch(() => socket.destroy());
      } else {
        try {
          socket.write("HTTP/1.1 404 Not Found\r\nConnection: close\r\nContent-Length: 0\r\n\r\n");
        } catch {
          // Ignore write failure on already-closed socket.
        }
        socket.destroy();
      }
      return;
    }
    if (upgradePath === PEER_WS_PATH) {
      if (isTunneled) {
        writeUpgradeRejection(socket, 403, "Forbidden");
        return;
      }
      if (options.peerLinkManager) {
        void options.peerLinkManager.handleUpgrade(req, socket, head).catch(() => socket.destroy());
      } else {
        socket.destroy();
      }
      return;
    }
    if (upgradePath === PEER_RELAY_WS_PATH) {
      if (isTunneled) {
        writeUpgradeRejection(socket, 403, "Forbidden");
        return;
      }
      if (options.peerRelay) {
        void options.peerRelay.handleUpgrade(req, socket, head).catch(() => socket.destroy());
      } else {
        try {
          socket.write("HTTP/1.1 404 Not Found\r\nConnection: close\r\nContent-Length: 0\r\n\r\n");
        } catch {
          // Ignore write failure on already-closed socket.
        }
        socket.destroy();
      }
      return;
    }
    let request;
    try { request = bindWebSocketCsrf(nodeUpgradeRequestToFetch(req, override.publicOrigin ?? publicOrigin)); }
    catch { socket.destroy(); return; }
    // The real socket, read as for an HTTP request. A tunneled upgrade has the locality its tunnel
    // set, public origin included. Without one it still counts as tunneled, and is never local.
    const socketLocality = {
      remoteAddress: req.socket?.remoteAddress ?? null,
      forwarded: hasForwardedProxyHeaders(req.headers),
    };
    bindSocketLocality(request, !isTunneled ? socketLocality : tunnelLocality ?? {
      remoteAddress: "tunnel:unknown",
      forwarded: true,
      ...(override.publicOrigin ? { tunnelPublicOrigin: override.publicOrigin } : {}),
    });
    const url = new URL(request.url);
    if (url.pathname === "/lens/socket") {
      const origin = override.publicOrigin ?? currentSocketLocality()?.tunnelPublicOrigin;
      if (!isTunneled || !origin || url.search || hasTunneledWsCswshViolation(request, origin)) {
        writeUpgradeRejection(socket, 403, "Forbidden");
        return;
      }
      const reject = (status) => writeUpgradeRejection(socket, status, status === 401 ? "Unauthorized" : "Forbidden");
      socket.once("error", () => socket.destroy());
      void upgradeLens(request, origin, options, (connected) => {
        if (stopped || socket.destroyed) return socket.destroy();
        lensWss.handleUpgrade(req, socket, head, connected);
      }, reject).catch(() => reject(403));
      return;
    }
    if (isTerminalWsPath(url.pathname)) {
      if (isTunneled) {
        const authCheck = inspectTunnelAuthHeaders(request.headers);
        const deviceCred = extractDeviceTokenFromRequest(request);
        if (authCheck.hasDisallowedAuth) {
          writeUpgradeRejection(socket, 403, "Forbidden");
          return;
        }
        if (!authCheck.hasDeviceCred || !deviceCred.hasExplicitDeviceCredential || !deviceCred.token) {
          writeUpgradeRejection(socket, 401, "Unauthorized");
          return;
        }
        const expectedOriginSource =
          override.publicOrigin ?? currentSocketLocality()?.tunnelPublicOrigin ?? request.url;
        if (hasTunneledWsCswshViolation(request, expectedOriginSource)) {
          writeUpgradeRejection(socket, 403, "Forbidden");
          return;
        }
      }
      const onErr = () => {};
      socket.on("error", onErr);
      const authMode = options.authMode ?? webAuthModeFromEnv(process.env);
      // The Host header is not evidence: local authority needs this connection's own socket.
      void runWithRequestLocality(request, () => resolveGatewayCaller(
        request,
        {
          authMode,
          db: options.db ?? options.canonicalDb,
          canonicalDb: options.canonicalDb,
          verifyLocalOperatorToken: options.verifyLocalOperatorToken,
          requireLocalSocket: true,
        },
        { rejectInvalidExplicit: true, requireIdentity: false },
      ))
        .then((resolved) => {
          socket.removeListener("error", onErr);
          if (stopped || socket.destroyed) return;
          if ("rejection" in resolved) {
            const st = resolved.rejection.status === 403 ? 403 : 401;
            writeUpgradeRejection(socket, st, st === 403 ? "Forbidden" : "Unauthorized");
            return;
          }
          const caller = resolved.caller;
          if (!caller) {
            writeUpgradeRejection(socket, 401, "Unauthorized");
            return;
          }
          if (!isAuthorizedLocalTerminalCaller(caller)) {
            writeUpgradeRejection(socket, 403, "Forbidden");
            return;
          }
          const remoteNode = stringField(url.searchParams.get("node"));
          if (remoteNode && options.peerLinkManager && options.peerLinkManager.currentLinkMode(remoteNode) !== "owner") {
            writeUpgradeRejection(socket, 403, "Forbidden");
            return;
          }
          wss.handleUpgrade(req, socket, head, (ws) => {
            void handleTerminalWs(ws, request, {
              caller,
              isTunneled,
              canonicalDb: options.canonicalDb,
              peerLinkManager: options.peerLinkManager,
              nexusHome: options.nexusHome,
              manifestDir: options.manifestDir,
              deviceSessionHub: options.deviceSessionHub,
            });
          });
        })
        .catch(() => {
          socket.removeListener("error", onErr);
          if (!socket.destroyed) writeUpgradeRejection(socket, 401, "Unauthorized");
        });
      return;
    }
    if (isTunneled) {
      if (!isAllowedTunnelWsPath(url.pathname)) {
        writeUpgradeRejection(socket, 403, "Forbidden");
        return;
      }
      const authCheck = inspectTunnelAuthHeaders(request.headers);
      const deviceCred = extractDeviceTokenFromRequest(request);
      if (authCheck.hasDisallowedAuth) {
        writeUpgradeRejection(socket, 403, "Forbidden");
        return;
      }
      if (!authCheck.hasDeviceCred || !deviceCred.hasExplicitDeviceCredential || !deviceCred.token) {
        writeUpgradeRejection(socket, 401, "Unauthorized");
        return;
      }
      const expectedOriginSource =
        override.publicOrigin ?? currentSocketLocality()?.tunnelPublicOrigin ?? request.url;
      if (hasTunneledWsCswshViolation(request, expectedOriginSource)) {
        writeUpgradeRejection(socket, 403, "Forbidden");
        return;
      }
      const onErr = () => {};
      socket.on("error", onErr);
      void authenticateDeviceWs(request, deviceCred, socketOptions, undefined)
        .then((authResult) => {
          socket.removeListener("error", onErr);
          if (stopped || socket.destroyed) return;
          if (!authResult.ok) {
            const status = authResult.closeCode === 4403 ? 403 : 401;
            writeUpgradeRejection(socket, status, status === 403 ? "Forbidden" : "Unauthorized");
            return;
          }
          const initialAgentId = stringField(url.searchParams.get("agentId"));
          if (
            initialAgentId &&
            authResult.principal &&
            !isDeviceResourceAllowed(authResult.principal, "agent", initialAgentId)
          ) {
            writeUpgradeRejection(socket, 403, "Forbidden");
            return;
          }
          wss.handleUpgrade(req, socket, head, (ws) => {
            const handle = handleWs(ws, request, socketOptions);
            handles.add(handle);
            void handle.closed.finally(() => handles.delete(handle));
          });
        })
        .catch(() => {
          socket.removeListener("error", onErr);
          if (!socket.destroyed) {
            writeUpgradeRejection(socket, 401, "Unauthorized");
          }
        });
      return;
    }
    if (ACP_WS_PATH.test(url.pathname)) {
      if (options.acpTransport) void options.acpTransport.upgrade(req, socket, head, request).catch(() => socket.destroy());
      else socket.destroy();
      return;
    }
    if (url.pathname !== AGUI_WS_PATH && !SESSION_EVENTS_PATH.test(url.pathname)) {
      // This is the server's only upgrade handler: fail wrong-path upgrades
      // fast instead of leaving the client hanging on an unanswered upgrade.
      socket.destroy();
      return;
    }
    const wsOptions = isTunneled ? socketOptions : { ...socketOptions, socketLocality };
    wss.handleUpgrade(req, socket, head, (ws) => {
      const handle = handleWs(ws, request, wsOptions);
      handles.add(handle);
      void handle.closed.finally(() => handles.delete(handle));
    });
  };
  const upgrade = (req, socket, head) => dispatchUpgrade(req, socket, head);
  options.beforeAttachUpgrade?.();
  server.on("upgrade", upgrade);
  return Object.assign(wss, {
    commandQueueHub,
    handleTunneledUpgrade(req, socket, head, override = {}) {
      dispatchUpgrade(req, socket, head, { ...override, fromTunnel: true });
    },
    shutdown() {
      return shutdown ??= (async () => {
        stopped = true;
        server.removeListener("upgrade", upgrade);
        const acp = options.acpTransport?.close();
        const acpBridge = options.acpLaneBridge?.close();
        for (const handle of handles) handle.close(1001, "gateway shutdown");
        for (const ws of wss.clients) ws.terminate();
        for (const ws of lensWss.clients) ws.terminate();
        const results = await Promise.allSettled([acp, acpBridge, ...[...handles].map(handle => handle.closed)]);
        await Promise.all([
          new Promise(resolve => wss.close(() => resolve())),
          new Promise(resolve => lensWss.close(() => resolve())),
        ]);
        if (ownsSharedHookDecisions) closeSharedHookDecisionsClient();
        const errors = results.filter(result => result.status === "rejected");
        if (errors.length) throw new AggregateError(errors.map(result => result.reason), "Gateway WebSocket shutdown failed");
      })();
    },
  });
}

export function toObserveRequest(request, signal = request.signal) {
  const url = new URL(request.url);
  if (SESSION_EVENTS_PATH.test(url.pathname)) {
    if (signal === request.signal) return request;
    return deriveSocketRequest(request, url, {
      method: request.method,
      headers: request.headers,
      signal,
    });
  }
  url.pathname = "/api/agui/observe";
  return deriveSocketRequest(request, url, {
    method: "GET",
    headers: request.headers,
    signal,
  });
}

export async function pumpSseResponseToSocket(response, socket, signal, observer, options = {}) {
  if (!response.body) return;
  const reader = response.body.getReader();
  const decoder = new TextDecoder();
  const outbound = options.outbound ?? {
    socket,
    observer,
    session: options.session === true,
    stopped: false,
    lastAcceptedCursor: undefined,
    pendingAcceptedCursor: undefined,
  };
  outbound.observer = observer;
  let pending = "";
  let cancelPromise;
  const cancelReader = () => {
    cancelPromise ??= reader.cancel().catch(() => {
      // SAFE-IGNORE: stream cancel during abort/teardown may reject if already closed
    });
    return cancelPromise;
  };
  const onAbort = () => {
    void cancelReader();
  };
  if (signal) {
    if (signal.aborted) {
      await cancelReader();
      try {
        reader.releaseLock();
      } catch {
        // SAFE-IGNORE: reader lock may already be released or mid-cancel during stream teardown
      }
      return;
    }
    signal.addEventListener("abort", onAbort, { once: true });
  }
  try {
    for (;;) {
      if (signal?.aborted) {
        await cancelReader();
        return;
      }
      const { value, done } = await reader.read();
      if (done || signal?.aborted) break;
      if (!value) continue;
      pending += decoder.decode(value, { stream: true });
      pending = flushSseBlocks(pending, outbound);
      if (
        !outbound.stopped
        && outbound.session
        && pending.length > 0
        && (outbound.socket.bufferedAmount ?? 0) + Buffer.byteLength(pending, "utf8")
          > MAX_BUFFERED_AMOUNT
      ) {
        closeOutboundBackpressure(outbound);
      }
      if (outbound.stopped) {
        await cancelReader();
        return;
      }
    }
    if (!signal?.aborted) {
      pending += decoder.decode();
      flushSseBlocks(`${pending}\n\n`, outbound);
    }
  } finally {
    signal?.removeEventListener("abort", onAbort);
    if (cancelPromise) await cancelPromise;
    try {
      reader.releaseLock();
    } catch {
      // SAFE-IGNORE: reader lock may already be released or mid-cancel during stream teardown
    }
  }
}

function flushSseBlocks(text, outbound) {
  let start = 0;
  const payloads = [];
  for (;;) {
    const next = text.indexOf("\n\n", start);
    if (next === -1) break;
    const payload = ssePayload(text.slice(start, next));
    if (payload !== undefined) payloads.push(payload);
    start = next + 2;
  }
  if (!emitSsePayloads(payloads, outbound)) return "";
  return text.slice(start);
}

function ssePayload(block) {
  const data = [];
  for (const line of block.split(/\r?\n/)) {
    if (!line.startsWith("data:")) continue;
    data.push(line.slice(5).trimStart());
  }
  return data.length > 0 ? data.join("\n") : undefined;
}

function emitSsePayloads(payloads, outbound) {
  if (payloads.length === 0) return true;
  if (outbound.session) {
    let start = 0;
    while (start < payloads.length) {
      const cursor = opaqueCursorFromPayload(payloads[start]);
      let end = start + 1;
      while (end < payloads.length && opaqueCursorFromPayload(payloads[end]) === cursor) end += 1;

      // A semantic cursor can produce multiple projection siblings, and transport readers may
      // split those siblings across chunks. Only a later distinct cursor proves the prior cursor
      // complete. Keeping one cursor pending makes a 1013 reconnect replay the whole unfinished
      // sibling group instead of skipping a frame that never reached the socket.
      if (
        cursor
        && outbound.pendingAcceptedCursor
        && cursor !== outbound.pendingAcceptedCursor
      ) {
        outbound.lastAcceptedCursor = outbound.pendingAcceptedCursor;
      }

      const group = payloads.slice(start, end);
      const groupBytes = group.reduce(
        (total, payload) => total + Buffer.byteLength(payload, "utf8"),
        0,
      );
      if ((outbound.socket.bufferedAmount ?? 0) + groupBytes > MAX_BUFFERED_AMOUNT) {
        closeOutboundBackpressure(outbound);
        return false;
      }
      for (const payload of group) {
        outbound.socket.send(payload);
        outbound.observer?.observeAguiFrame?.(payload);
      }
      if (cursor) outbound.pendingAcceptedCursor = cursor;
      start = end;
    }
    return true;
  }
  for (const payload of payloads) {
    if (!emitLegacySsePayload(payload, outbound)) return false;
  }
  return true;
}

function emitLegacySsePayload(payload, outbound) {
  const bufferedAmount = outbound.socket.bufferedAmount ?? 0;
  if (bufferedAmount > MAX_BUFFERED_AMOUNT) {
    closeOutboundBackpressure(outbound);
    return false;
  }
  outbound.socket.send(payload);
  outbound.observer?.observeAguiFrame?.(payload);
  return true;
}

function closeOutboundBackpressure(outbound) {
  if (outbound.stopped) return;
  outbound.stopped = true;
  outbound.socket.close?.(
    1013,
    outbound.session
      ? `${SESSION_BACKPRESSURE_REASON}${outbound.lastAcceptedCursor ?? "none"}`
      : "ag-ui websocket backpressure",
  );
}

function opaqueCursorFromPayload(payload) {
  try {
    const cursor = JSON.parse(payload)?.cursor;
    return typeof cursor === "string" && cursor.length > 0 ? cursor : undefined;
  } catch {
    return undefined;
  }
}

async function handleClientFrame(
  raw,
  {
    socket,
    request,
    refreshAuth,
    sessionInput,
    busInput,
    steerInput,
    interruptInput,
    subscriptions,
    runtimeSubscriptions,
    permissionsSubscriptions,
    commands,
    commandQueue,
    sessionLane,
    deps,
    pushEvents,
    sendSessionModelDeduped,
    getBoundSessionInfo,
    getDevicePrincipal,
    getBoundAgentId,
    now,
  },
) {
  const devicePrincipal = getDevicePrincipal?.();
  const boundAgentId = getBoundAgentId?.();
  const nowMs = typeof now === "function" ? now() : Date.now();
  let frame;
  try {
    frame = JSON.parse(raw);
  } catch {
    sendJson(socket, { t: "input.err", error: "frame must be JSON" });
    return;
  }
  if (frame?.t === "ping") {
    sendJson(socket, { t: "pong" });
    return;
  }
  if (frame?.t === "auth.refresh") {
    if (typeof refreshAuth !== "function") {
      sendJson(socket, { t: "auth.refresh.err", status: 501, error: "auth.refresh unavailable" });
      return;
    }
    const result = await refreshAuth(frame?.bearer);
    if (result.ok) {
      sendJson(socket, { t: "auth.refresh.ack" });
    } else {
      sendJson(socket, {
        t: "auth.refresh.err",
        status: result.status ?? 401,
        error: result.error ?? "invalid bearer token",
      });
    }
    return;
  }
  if (frame?.t === "bus.subscribe" || frame?.t === "bus.unsubscribe") {
    subscriptions.busFrame(frame);
    return;
  }
  if (frame?.t === "runtime.subscribe") {
    if (devicePrincipal && !devicePrincipal.scopes.has("read")) {
      sendJson(socket, { t: "input.err", status: 403, error: "owner device lacks required scope: read" });
      return;
    }
    runtimeSubscriptions.subscribe(frame, devicePrincipal);return;
  }
  if (frame?.t === "runtime.unsubscribe") {
    runtimeSubscriptions.unsubscribe(frame);return;
  }
  if (frame?.t === "permissions.subscribe") {
    if (devicePrincipal && !devicePrincipal.scopes.has("read")) {
      sendJson(socket, { t: "input.err", status: 403, error: "owner device lacks required scope: read" });
      return;
    }
    permissionsSubscriptions.subscribe(frame, devicePrincipal);
    return;
  }
  if (frame?.t === "permissions.unsubscribe") {
    permissionsSubscriptions.unsubscribe(frame);
    return;
  }
  if (frame?.t === "subscribe") {
    if (devicePrincipal && !devicePrincipal.scopes.has("read")) {
      sendJson(socket, { t: "subscribe.err", topic: frame?.topic, status: 403, error: "owner device lacks required scope: read" });
      return;
    }
    subscriptions.subscribe(frame, devicePrincipal, boundAgentId);
    return;
  }
  if (frame?.t === "unsubscribe") {
    subscriptions.unsubscribe(frame);
    return;
  }
  if (frame?.t === "commands.list") {
    if (devicePrincipal && !devicePrincipal.scopes.has("read")) {
      sendJson(socket, { t: "commands.err", status: 403, error: "owner device lacks required scope: read", code: "unauthorized" });
      return;
    }
    if (devicePrincipal && boundAgentId && !isDeviceResourceAllowed(devicePrincipal, "agent", boundAgentId)) {
      sendJson(socket, { t: "commands.err", status: 403, error: "agent resource is not granted to owner device", code: "resource_not_granted" });
      return;
    }
    await commands.list(frame);
    return;
  }
  if (frame?.t === "command") {
    await commands.invoke(frame, getDevicePrincipal, now);
    return;
  }
  if (["queue.redirect", "queue.cancel", "queue.edit", "queue.reorder"].includes(frame?.t)) {
    if (devicePrincipal) {
      const actionMap = {
        "queue.redirect": "redirect_now",
        "queue.cancel": "cancel",
        "queue.edit": "edit",
        "queue.reorder": "reorder",
      };
      if (frame.t !== "queue.cancel") {
        sendJson(socket, {
          t: "queue.mutation.err",
          action: actionMap[frame.t],
          clientMutationId: stringField(frame.clientMutationId),
          status: 403,
          code: "operate_action_not_granted",
          error: "owner device queue mutation only permits cancel",
        });
        return;
      }
      const opCheck = checkDeviceOperateGrant(devicePrincipal, "stop", nowMs);
      if (!opCheck.ok) {
        sendJson(socket, {
          t: "queue.mutation.err",
          action: actionMap[frame.t],
          clientMutationId: stringField(frame.clientMutationId),
          status: 403,
          code: opCheck.code,
          error: opCheck.message,
        });
        return;
      }
      const targetAgentId = stringField(frame.agentId) ?? boundAgentId;
      if (!targetAgentId || !isDeviceResourceAllowed(devicePrincipal, "agent", targetAgentId)) {
        sendJson(socket, {
          t: "queue.mutation.err",
          action: actionMap[frame.t],
          clientMutationId: stringField(frame.clientMutationId),
          status: 403,
          code: "resource_not_granted",
          error: "agent resource is not granted to owner device",
        });
        return;
      }
    }
    await commandQueue.mutate(frame);
    return;
  }
  if (frame?.t === "steer") {
    const clientMessageId = stringField(frame.clientMessageId);
    if (devicePrincipal) {
      sendJson(socket, {
        t: "steer.err",
        clientMessageId,
        status: 403,
        code: "direct_harness_input_forbidden",
        error: "direct_harness_input_forbidden: direct harness steer is forbidden for owner devices",
      });
      return;
    }
    try {
      if (!sessionLane.isSessionLane)
        throw new Error("steer requires a bound session lane");
      const scoped = sessionLane.isSessionLane
        ? { ...frame, target: sessionTargetWireValue(await sessionLane.targetForFrame(frame)) }
        : withSocketScopedSteerDefaults(frame, request);
      const steer = normalizeSteerFrame(scoped);
      const response = await steerInput(steer, request);
      if (!response.ok) {
        sendJson(socket, {
          t: "steer.err",
          clientMessageId,
          status: response.status,
          error: await errorReason(response),
        });
        return;
      }
      const body = await response.json();
      if (!body?.result || typeof body.result !== "object" || Array.isArray(body.result)) {
        throw new Error("steer response is missing its result");
      }
      assertResponseSession(steer.target, body.result);
      commandQueue.observeTargetMutation(steer.target);
      sendJson(socket, { t: "steer.ack", clientMessageId, ...body.result });
    } catch (error) {
      sendJson(socket, {
        t: "steer.err",
        clientMessageId,
        error: messageForError(error),
      });
    }
    return;
  }
  if (frame?.t === "interrupt") {
    const clientMessageId = stringField(frame.clientMessageId);
    if (devicePrincipal) {
      const opCheck = checkDeviceOperateGrant(devicePrincipal, "stop", nowMs);
      if (!opCheck.ok) {
        sendJson(socket, {
          t: "interrupt.err",
          clientMessageId,
          status: 403,
          code: opCheck.code,
          error: opCheck.message,
        });
        return;
      }
      const targetAgentId = stringField(frame.agentId) ?? boundAgentId;
      if (!targetAgentId || !isDeviceResourceAllowed(devicePrincipal, "agent", targetAgentId)) {
        sendJson(socket, {
          t: "interrupt.err",
          clientMessageId,
          status: 403,
          code: "resource_not_granted",
          error: "agent resource is not granted to owner device",
        });
        return;
      }
    }
    try {
      if (!sessionLane.isSessionLane)
        throw new Error("interrupt requires a bound session lane");
      if (!clientMessageId) throw new Error("interrupt.clientMessageId is required");
      const target = sessionLane.isSessionLane
        ? await sessionLane.targetForFrame(frame)
        : (normalizeSessionLookup(frame.target, frame.agentId)
          ?? sessionTargetFromRequest(request));
      if (!target) throw new Error("interrupt requires a target session");
      const rawActionId =
        (typeof frame.actionId === "string" && /^[A-Za-z0-9._:-]{1,96}$/.test(frame.actionId.trim())
          ? frame.actionId.trim()
          : undefined) ??
        (typeof frame.traceId === "string" && /^[A-Za-z0-9._:-]{1,96}$/.test(frame.traceId.trim())
          ? frame.traceId.trim()
          : undefined) ??
        (/^[A-Za-z0-9._:-]{1,96}$/.test(clientMessageId) ? clientMessageId : undefined);
      logStopTiming({
        phase: "stop.gateway_interrupt_received",
        stop_id: rawActionId ?? createHash("sha256").update(clientMessageId).digest("hex").slice(0, 16),
        session_id: target.expectedSessionId,
      });
      const response = await interruptInput({ target: sessionTargetWireValue(target), clientMessageId }, request);
      if (!response.ok) {
        sendJson(socket, {
          t: "interrupt.err",
          clientMessageId,
          status: response.status,
          error: await errorReason(response),
        });
        return;
      }
      const body = await response.json();
      if (!body?.result || typeof body.result !== "object" || Array.isArray(body.result)) {
        throw new Error("interrupt response is missing its result");
      }
      assertResponseSession(target, body.result);
      commandQueue.observeTargetMutation(target);
      sendJson(socket, { t: "interrupt.ack", clientMessageId, ...body.result });
    } catch (error) {
      sendJson(socket, {
        t: "interrupt.err",
        clientMessageId,
        error: messageForError(error),
      });
    }
    return;
  }
  if (frame?.t !== "input") {
    sendJson(socket, { t: "input.err", error: `unsupported frame: ${String(frame?.t)}` });
    return;
  }

  const clientMessageId = stringField(frame.clientMessageId);
  if (devicePrincipal) {
    if (sessionLane.isSessionLane || frame?.mode !== "bus") {
      sendJson(socket, {
        t: "input.err",
        clientMessageId,
        status: 403,
        code: "direct_harness_input_forbidden",
        error: "direct_harness_input_forbidden: direct harness input is forbidden for owner devices",
      });
      return;
    }
    if (!devicePrincipal.scopes.has("message")) {
      sendJson(socket, {
        t: "input.err",
        clientMessageId,
        status: 403,
        error: "owner device lacks required scope: message",
      });
      return;
    }
    if (frame.target && typeof frame.target === "object") {
      const target = frame.target;
      if (target.verb === "dm" && typeof target.agentId === "string" && target.agentId.trim()) {
        if (!isDeviceResourceAllowed(devicePrincipal, "agent", target.agentId.trim())) {
          sendJson(socket, {
            t: "input.err",
            clientMessageId,
            status: 403,
            code: "resource_not_granted",
            error: "agent resource is not granted to owner device",
          });
          return;
        }
      } else if (target.verb === "post" && typeof target.threadId === "string" && target.threadId.trim()) {
        if (!isDeviceResourceAllowed(devicePrincipal, "thread", target.threadId.trim())) {
          sendJson(socket, {
            t: "input.err",
            clientMessageId,
            status: 403,
            code: "resource_not_granted",
            error: "thread resource is not granted to owner device",
          });
          return;
        }
      }
    }
  }
  try {
    if (sessionLane.isSessionLane && frame.mode === "bus") {
      throw new Error("bus input cannot be sent on an agent-session lane");
    }
    const scoped = sessionLane.isSessionLane
      ? {
          ...frame,
          mode: "session",
          target: sessionTargetWireValue(await sessionLane.targetForFrame(frame)),
        }
      : withSocketScopedInputDefaults(frame, request);
    const input = normalizeInputFrame(scoped);
    if (input.mode === "session" && !sessionLane.isSessionLane)
      throw new Error("input requires a bound session lane");
    const response = input.mode === "session"
      ? await sessionInput(input, request)
      : await busInput(input, request);
    if (!response.ok) {
      sendJson(socket, {
        t: "input.err",
        clientMessageId,
        status: response.status,
        error: await errorReason(response),
      });
      return;
    }
    if (input.mode === "session") {
      const body = await response.json();
      if (body?.modelSwitch) {
        assertResponseSession(input.target, body);
        sendJson(socket, { t: "input.ack", clientMessageId, sessionId: body.sessionId, modelSwitch: body.modelSwitch });
        const boundInfo = getBoundSessionInfo?.();
        const targetAgentId = stringField(input.target?.agentId) ?? boundInfo?.agentId;
        if (targetAgentId && body.sessionId) {
          if (deps?.sessionModels) {
            pushEvents?.invalidateSessionModel({
              agentId: targetAgentId,
              sessionId: body.sessionId,
              runtimeId: boundInfo?.runtimeId ?? null,
            });
          } else {
            sendSessionModelDeduped?.({
              t: "session.model",
              agentId: targetAgentId,
              sessionId: body.sessionId,
              runtimeId: boundInfo?.runtimeId ?? null,
              version: 1,
              binding: {
                agentId: targetAgentId,
                runtimeId: boundInfo?.runtimeId ?? body.sessionId,
                sessionId: body.sessionId,
              },
              backend: "headed",
              revision: 1,
              availability: "available",
              effortAvailability: "unavailable",
              reason: null,
              modelSwitch: body.modelSwitch,
              configOptions: [],
              selectors: [],
              configured: [],
              reportedActive: null,
              methods: ["_nexus/session/queue_model_switch"],
              ts: new Date().toISOString(),
            });
          }
        }
        return;
      }
      const receipt = normalizeQueueReceipt(body?.receipt, clientMessageId);
      assertResponseSession(input.target, receipt);
      commandQueue.observeReceipt(receipt);
      sendJson(socket, { t: "input.ack", ...receipt });
    } else {
      sendJson(socket, { t: "input.ack", clientMessageId, delivered: true });
    }
  } catch (error) {
    sendJson(socket, {
      t: "input.err",
      clientMessageId,
      error: messageForError(error),
    });
  }
}

function normalizeQueueReceipt(value, fallbackClientMessageId) {
  const commandId = stringField(value?.commandId);
  if (!commandId) throw new Error("session input response is missing commandId");
  const state = commandQueueState(value?.state);
  if (!state) throw new Error("session input response is missing queue state");
  const clientMessageId = stringField(value?.clientMessageId) ?? fallbackClientMessageId;
  const sessionId = stringField(value?.sessionId);
  const revision = nonNegativeInteger(value?.revision);
  const seq = nonNegativeInteger(value?.seq);
  if (revision === undefined || seq === undefined) {
    throw new Error("session input response is missing revision/seq");
  }
  return {
    commandId,
    ...(clientMessageId ? { clientMessageId } : {}),
    ...(sessionId ? { sessionId } : {}),
    state,
    revision,
    seq,
  };
}

function completedCommandReceipt(transition) {
  if (transition?.state !== "completed") return undefined;
  const commandKind = stringField(transition.commandKind);
  const commandId = stringField(transition.commandId);
  const clientId = stringField(transition.clientMessageId);
  const sessionId = stringField(transition.sessionId);
  const callerName = stringField(transition.callerName);
  const callerSessionId = stringField(transition.callerSessionId);
  const callerAgentId = stringField(transition.callerAgentId);
  const callerPrincipalId = stringField(transition.callerPrincipalId);
  const callerKind = stringField(transition.callerKind);
  const revision = nonNegativeInteger(transition.revision);
  const seq = nonNegativeInteger(transition.seq);
  const callerId = callerAgentId ?? callerSessionId;
  if (!commandKind || !commandId || !clientId || !sessionId || !callerName
      || !callerSessionId || !callerKind || !callerId
      || revision === undefined || seq === undefined) {
    return undefined;
  }
  return {
    commandKind,
    commandId,
    clientId,
    sessionId,
    state: "completed",
    revision,
    seq,
    callerId,
    callerKind,
    callerName,
    callerSessionId,
    ...(callerAgentId ? { callerAgentId } : {}),
    ...(callerPrincipalId ? { callerPrincipalId } : {}),
  };
}

// One lane's hook-decisions ACP request subscription facade (T-118).
class SessionAcpRequests {
  #socket;
  #client;
  #peerLinkManager;
  #unsubscribe;
  #closed = false;

  constructor(socket, client, peerLinkManager) {
    this.#socket = socket;
    this.#client = client;
    this.#peerLinkManager = peerLinkManager;
  }

  start(boundTarget, runtimeId, resolveRuntime, remoteNode, resolvePeerCaller) {
    if (this.#closed || !boundTarget?.expectedSessionId) return;
    this.#unsubscribe?.();
    if (remoteNode && this.#peerLinkManager) {
      let cancelled = false;
      let activeStream;
      this.#unsubscribe = () => {
        cancelled = true;
        activeStream?.close("ws_unsubscribed");
        activeStream = undefined;
      };
      void (async () => {
        // Authorize HITL access via the Gateway REST edge BEFORE opening a remote HITL stream.
        // Talk-only partners and unauthorized viewers get 403 here and never open the stream.
        const authorizedRuntimeId = resolveRuntime ? await resolveRuntime().catch(() => undefined) : undefined;
        if (cancelled || this.#closed || !authorizedRuntimeId) return;
        const callerBase = resolvePeerCaller ? await resolvePeerCaller().catch(() => undefined) : undefined;
        if (cancelled || this.#closed || !callerBase) return;
        const peerCaller = {
          ...callerBase,
          node: this.#peerLinkManager.localNodeName,
        };
        try {
          activeStream = this.#peerLinkManager.openStream(
            remoteNode,
            "session.acpRequests",
            {
              caller: peerCaller,
              sessionId: boundTarget.expectedSessionId,
              agentId: boundTarget.agentId,
              runtimeId: authorizedRuntimeId,
            },
            {
              onEvent: (raw) => {
                if (!cancelled && !this.#closed && raw && typeof raw === "object" && raw.kind === "frame") {
                  sendJson(this.#socket, raw.frame);
                }
              },
            },
          );
        } catch {
          activeStream = undefined;
        }
      })();
      return;
    }
    if (!this.#client) return;
    this.#unsubscribe = this.#client.subscribe(
      boundTarget.expectedSessionId,
      {
        onSnapshot: (frame) => {
          if (!this.#closed) sendJson(this.#socket, frame);
        },
        onOpen: (frame) => {
          if (!this.#closed) sendJson(this.#socket, frame);
        },
        onSettled: (frame) => {
          if (!this.#closed) sendJson(this.#socket, frame);
        },
        onUnavailable: (frame) => {
          if (!this.#closed) sendJson(this.#socket, frame);
        },
      },
      {
        agentId: boundTarget.agentId,
        runtimeId,
        resolveRuntime,
      },
    );
  }

  close() {
    if (this.#closed) return;
    this.#closed = true;
    this.#unsubscribe?.();
    this.#unsubscribe = undefined;
  }
}

// One lane's subscription/mutation facade. All event reads live in CommandQueueHub below.
class SessionCommandQueue {
  #socket;
  #request;
  #deps;
  #target;
  #unsubscribe;
  #sessionLane;
  #signal;

  constructor(socket, request, deps, sessionLane, signal) {
    this.#socket = socket;
    this.#request = request;
    this.#deps = deps;
    this.#target = sessionTargetFromRequest(request);
    this.#sessionLane = sessionLane;
    this.#signal = signal;
  }

  start(boundTarget) {
    if (boundTarget) this.#target = boundTarget;
    if (!this.#target || !this.#deps.commandQueueHub) return;
    this.#unsubscribe = this.#deps.commandQueueHub.subscribe(
      this.#request,
      this.#target,
      {
        onSnapshot: (snapshot) => sendJson(this.#socket, { t: "queue.snapshot", ...snapshot }),
        onNativeQueueState: (nativeQueue) => sendJson(this.#socket, { t: "queue.state", ...nativeQueue }),
        onSendNow: (payload) => sendJson(this.#socket, { t: "queue.send_now", ...payload }),
        onTransition: (transition) => {
          sendJson(this.#socket, { t: "command.transition", ...transition });
          const receipt = completedCommandReceipt(transition);
          if (receipt) sendJson(this.#socket, { t: "command.receipt", ...receipt });
        },
        onError: (error, details = {}) => sendJson(this.#socket, {
          t: "queue.err",
          error,
          phase: details.phase ?? "events",
          fatal: details.fatal === true,
        }),
        onRestored: (seq) => sendJson(this.#socket, { t: "queue.restored", seq }),
      },
    );
  }

  close() {
    this.#unsubscribe?.();
    this.#unsubscribe = undefined;
  }

  updateRequest(nextRequest) {
    this.#request = nextRequest;
    if (this.#unsubscribe && this.#target && this.#deps.commandQueueHub) {
      this.#unsubscribe();
      this.#unsubscribe = undefined;
      this.start(this.#target);
    }
  }

  observeReceipt(receipt) {
    const target = this.#target ?? (receipt?.sessionId ? { expectedSessionId: receipt.sessionId } : undefined);
    if (target) this.#deps.commandQueueHub?.requestRefresh?.(target);
  }

  observeTargetMutation(target) {
    const refreshTarget = typeof target === "string" ? { name: target } : (target ?? this.#target);
    if (refreshTarget) this.#deps.commandQueueHub?.requestRefresh?.(refreshTarget);
  }

  async mutate(frame) {
    const action = {
      "queue.redirect": "redirect_now",
      "queue.cancel": "cancel",
      "queue.edit": "edit",
      "queue.reorder": "reorder",
    }[frame.t];
    const clientMutationId = stringField(frame.clientMutationId);
    if (!clientMutationId) {
      sendJson(this.#socket, {
        t: "queue.mutation.err",
        error: "clientMutationId is required",
      });
      return;
    }
    try {
      if (!this.#sessionLane.isSessionLane) {
        throw new Error("queue operations require a session socket");
      }
      const target = await this.#sessionLane.targetForFrame(frame);
      if (!target) {
        throw new Error("queue operations require a session socket");
      }
      if (target.node) {
        throw new Error("queue operations are not supported on remote peer sessions");
      }
      const mutationPayload = {
        action,
        clientMutationId,
        ...(stringField(frame.commandId) ? { commandId: stringField(frame.commandId) } : {}),
        ...(nonNegativeInteger(frame.expectedRevision) !== undefined
          ? { expectedRevision: nonNegativeInteger(frame.expectedRevision) }
          : {}),
        ...(stringField(frame.text) ? { text: stringField(frame.text) } : {}),
        ...(Array.isArray(frame.commandIds) ? { commandIds: frame.commandIds } : {}),
        ...(Array.isArray(frame.expectedRevisions)
          ? { expectedRevisions: frame.expectedRevisions }
          : {}),
      };
      const response = this.#deps.acpLaneBridge
        ? await this.#deps.acpLaneBridge.mutateQueue(
            this.#request,
            target,
            mutationPayload,
            this.#signal,
          )
        : await routeThroughFetchHandler(
            this.#deps,
            requestWithJson(this.#request, "/api/conversation/prompt", {
              ...sessionTargetRequestBody(target),
              ...mutationPayload,
            }, undefined, "PATCH"),
          );
      if (!response.ok) {
        sendJson(this.#socket, {
          t: "queue.mutation.err",
          action,
          clientMutationId,
          ...(stringField(frame.commandId) ? { commandId: stringField(frame.commandId) } : {}),
          status: response.status,
          error: await errorReason(response),
        });
        return;
      }
      const result = await response.json();
      assertResponseSession(target, result);
      this.observeTargetMutation(target);
      sendJson(this.#socket, { t: "queue.mutation.ack", action, ...result });
    } catch (error) {
      sendJson(this.#socket, {
        t: "queue.mutation.err",
        action,
        clientMutationId,
        error: messageForError(error),
      });
    }
  }
}

/** Gateway-wide bounded watcher over the durable command transition log. */
export class CommandQueueHub {
  #deps;
  #subscribers = new Set();
  #groups = new Map();
  #agentBusRefs = new Map();
  #pollMs;
  #observationMs;
  #idleObservationMs;
  #changeBus;
  #queueEventsPushActive = false;
  #turnObservationPushActive = false;
  #lastSeenPushSeq = 0;
  #queueEventsOff;

  constructor(deps) {
    this.#deps = deps;
    this.#pollMs = positiveInteger(deps.commandQueueEventPollMs)
      ?? DEFAULT_COMMAND_QUEUE_EVENT_POLL_MS;
    this.#observationMs = positiveInteger(deps.commandQueueObservationPollMs)
      ?? DEFAULT_COMMAND_QUEUE_OBSERVATION_POLL_MS;
    this.#idleObservationMs = deps.commandQueueIdleObservationPollMs === undefined
      ? IDLE_COMMAND_QUEUE_OBSERVATION_POLL_MS
      : (positiveInteger(deps.commandQueueIdleObservationPollMs) ?? 0);
    this.#changeBus = deps.changeBus === null ? undefined : (deps.changeBus ?? gatewayChangeBus);
  }

  requestRefresh(target, options = {}) {
    const normalized = normalizeSessionLookup(target);
    if (!normalized) return;
    for (const subscriber of this.#subscribers) {
      if (subscriber.closed || subscriber.failed) continue;
      if (!queueTargetsMatch(subscriber.target, normalized)) continue;
      const group = this.#groups.get(subscriber.authKey);
      this.#markSubscriberDirty(subscriber, group, options);
      if (group?.ready) {
        this.#scheduleGroup(subscriber.authKey, group, 0);
      }
    }
  }

  #markSubscriberDirty(subscriber, group, options = {}) {
    subscriber.dirtyGeneration += 1;
    if (typeof options.turnActive === "boolean") {
      subscriber.turnActive = options.turnActive;
    }
    if (!group) return;
    const key = sessionTargetKey(subscriber.target);
    let entries = group.pendingRefreshes.get(key);
    if (!entries) {
      entries = new Set();
      group.pendingRefreshes.set(key, entries);
    }
    entries.add(subscriber);
  }

  #groupHasDirtySubscriber(authKey) {
    for (const entry of this.#subscribers) {
      if (
        entry.authKey === authKey
        && !entry.closed
        && !entry.failed
        && entry.dirtyGeneration > entry.satisfiedGeneration
      ) {
        return true;
      }
    }
    return false;
  }

  subscribe(request, target, handlers, options = {}) {
    const normalizedTarget = normalizeSessionLookup(target);
    if (!normalizedTarget) {
      handlers.onError(
        "queue subscription requires a session name or agentId",
        { phase: "subscribe", fatal: true },
      );
      return () => {};
    }
    const peerAuth = options?.peerAuth;
    const queueFetch = typeof options?.queueFetch === "function" ? options.queueFetch : undefined;
    const authKey = peerAuth
      ? `peer:${peerAuth.peerNode}:${peerAuth.linkGeneration}:${peerAuth.caller?.principalId ?? peerAuth.caller?.name ?? ""}:${peerAuth.target?.agentId ?? ""}:${peerAuth.target?.sessionId ?? ""}`
      : commandQueueAuthKey(request);
    let group = this.#groups.get(authKey);
    if (!group) {
      group = {
        request,
        queueFetch,
        cursor: 0,
        ready: false,
        generation: 0,
        timer: undefined,
        polling: false,
        wakeAfterPoll: false,
        eventsDirty: false,
        pendingRefreshes: new Map(),
        lastObservationRefreshAt: performance.now(),
        observationWakes: new Map(),
        observationWakeScheduled: false,
        observationWakeRunning: false,
        observationRetryCounts: new Map(),
        observationRetryTimers: new Map(),
      };
      this.#groups.set(authKey, group);
    }
    // A subscriber may hydrate to an older global cursor than already-mounted
    // siblings. Pause this auth group until every active snapshot settles, then
    // resume from their minimum; per-subscriber cursors suppress safe replay.
    group.generation += 1;
    group.ready = false;
    if (group.timer) {
      clearTimeout(group.timer);
      group.timer = undefined;
    }
    const observationFence = normalizedTarget.expectedSessionId
      ? [...this.#subscribers].find((entry) =>
          entry.authKey === authKey && !entry.closed &&
          sessionTargetKey(entry.target) === sessionTargetKey(normalizedTarget)
        )?.observationFence ?? { revision: 0, fields: undefined }
      : undefined;
    const subscriber = {
      request,
      target: normalizedTarget,
      handlers,
      authKey,
      sessionId: undefined,
      cursor: 0,
      ready: false,
      degradedPhases: new Set(),
      buffered: [],
      failed: false,
      closed: false,
      hydrationGeneration: 1,
      observationFence,
      observationWakeOff: undefined,
      lastObservationWake: undefined,
      pendingObservationWake: undefined,
      lastNativeQueue: undefined,
      lastSendNow: undefined,
      nativeQueueActive: false,
      turnActive: false,
      activeCommandIds: new Set(),
      lastObservationRefreshAt: performance.now(),
      dirtyGeneration: 0,
      satisfiedGeneration: 0,
      lastEmittedSnapshotKey: null,
    };
    this.#subscribers.add(subscriber);
    this.#ensureQueueEventsSubscription();
    this.#subscribeObservationWakes(subscriber);
    this.#retainAgentBus(normalizedTarget.agentId);
    void this.#hydrate(subscriber, group, "subscribe", subscriber.hydrationGeneration);
    return () => {
      if (subscriber.closed) return;
      subscriber.closed = true;
      subscriber.observationWakeOff?.();
      subscriber.observationWakeOff = undefined;
      this.#subscribers.delete(subscriber);
      if (this.#subscribers.size === 0) {
        this.#releaseQueueEventsSubscription();
      }
      this.#releaseAgentBus(normalizedTarget.agentId);
      const targetKey = sessionTargetKey(subscriber.target);
      removeSubscriberFromPendingMap(group.pendingRefreshes, targetKey, subscriber);
      removeSubscriberFromPendingMap(group.observationWakes, targetKey, subscriber);
      const remaining = [...this.#subscribers].filter(
        (entry) =>
        entry.authKey === authKey && !entry.closed,
      );
      if (remaining.length === 0) {
        if (group.timer) clearTimeout(group.timer);
        this.#clearObservationRetryTimers(group);
        group.pendingRefreshes.clear();
        group.observationWakes.clear();
        this.#groups.delete(authKey);
      } else {
        group.generation += 1;
        group.request = remaining[0].request;
        this.#reconcileGroup(authKey, group);
      }
    };
  }

  #ensureQueueEventsSubscription() {
    if (this.#queueEventsOff) return;
    const connector = this.#deps.commandQueueObservationConnector;
    if (typeof connector !== "function") return;
    try {
      const connection = connector();
      if (!connection || typeof connection.subscribeQueueEvents !== "function") return;
      this.#queueEventsPushActive = connection.queueEventsSupported === true;
      this.#turnObservationPushActive = connection.turnObservationSupported === true;
      this.#queueEventsOff = connection.subscribeQueueEvents({
        onReady: ({ queueEventsSupported, turnObservationSupported } = {}) => {
          this.#queueEventsPushActive = queueEventsSupported === true;
          this.#turnObservationPushActive = turnObservationSupported === true;
          // Reset high-water push seq on (re)connect in case the daemon booted a fresh transport/seq space.
          this.#lastSeenPushSeq = 0;
          for (const [authKey, group] of this.#groups) {
            if (!group.ready) continue;
            if (group.timer) {
              clearTimeout(group.timer);
              group.timer = undefined;
            }
            if (this.#queueEventsPushActive) {
              // One immediate catch-up on daemon push connect/reconnect, then event-driven only.
              if (!group.globalEventsForbidden) group.eventsDirty = true;
              this.#scheduleGroup(authKey, group, 0);
            } else {
              this.#scheduleGroup(authKey, group, this.#pollMs);
            }
          }
        },
        onDisconnected: () => {
          this.#queueEventsPushActive = false;
          this.#turnObservationPushActive = false;
          for (const [authKey, group] of this.#groups) {
            if (!group.ready) continue;
            this.#scheduleGroup(authKey, group, this.#pollMs);
          }
        },
        onChanged: (frame) => {
          const latestSeq = nonNegativeInteger(frame?.latestSeq);
          if (latestSeq !== undefined && latestSeq > this.#lastSeenPushSeq) {
            this.#lastSeenPushSeq = latestSeq;
          }
          for (const [authKey, group] of this.#groups) {
            if (!group.ready || group.globalEventsForbidden) continue;
            if (latestSeq === undefined || latestSeq > group.cursor) {
              group.eventsDirty = true;
              this.#scheduleGroup(authKey, group, 0);
            }
          }
        },
      });
      void connection.ready?.catch(() => {});
    } catch {
      // Fallback poll remains active when the push socket is unavailable.
    }
  }

  #releaseQueueEventsSubscription() {
    this.#queueEventsOff?.();
    this.#queueEventsOff = undefined;
    this.#queueEventsPushActive = false;
    this.#turnObservationPushActive = false;
    this.#lastSeenPushSeq = 0;
  }

  #subscribeObservationWakes(subscriber) {
    const sessionId = subscriber.target.expectedSessionId;
    const connector = this.#deps.commandQueueObservationConnector;
    if (!sessionId || typeof connector !== "function") return;
    try {
      const connection = connector();
      if (!connection) return;
      subscriber.observationWakeOff = connection.subscribe(
        { lane: "turn_observation", sessionId, afterId: 0 },
        {
          onFrame: (frame) => this.#observeNativeWake(subscriber, frame),
          // Lost hints never replace authoritative reads or fail the client's queue stream.
          onError() {},
        },
      );
      void connection.ready?.catch(() => {});
    } catch {
      // The existing observation poll remains the fallback when the private endpoint is absent.
    }
  }

  #observeNativeWake(subscriber, frame) {
    if (subscriber.closed || subscriber.failed) return;
    const expected = subscriber.target.expectedSessionId;
    if (frame?.t === "queue.state" && frame.sessionId === expected) {
      this.#observeNativeQueueState(subscriber, frame.nativeQueue);
      return;
    }
    const observation = frame?.observation;
    if (frame?.t !== "turn.observation" || frame.sessionId !== expected ||
        observation?.sessionId !== expected || observation.state !== "verifiedIdle" ||
        typeof observation.owner !== "string" || !observation.owner.trim() ||
        !Number.isSafeInteger(observation.revision) || observation.revision < 0 ||
        !["native_steer", "interrupt_and_send", "none"].includes(observation.steerCapability)) return;
    if (!subscriber.ready) {
      subscriber.pendingObservationWake = frame;
      return;
    }
    const current = subscriber.observationFence?.fields?.observation;
    if (!current?.owner || observation.owner !== current.owner ||
        observation.revision <= current.revision) return;
    const seen = subscriber.lastObservationWake;
    if (seen?.owner === observation.owner && observation.revision <= seen.revision) return;
    subscriber.lastObservationWake = {
      owner: observation.owner,
      revision: observation.revision,
      // Correlation metadata is never an authority field or forwarded client payload.
      ...(typeof frame.stopId === "string" && /^[A-Za-z0-9._:-]{1,96}$/.test(frame.stopId)
        ? { stopId: frame.stopId } : {}),
    };
    const group = this.#groups.get(subscriber.authKey);
    if (!group) return;
    const key = sessionTargetKey(subscriber.target);
    this.#clearObservationRetryTimer(group, key);
    group.observationRetryCounts.delete(key);
    let entries = group.observationWakes.get(key);
    if (!entries) group.observationWakes.set(key, entries = new Set());
    // Coalesce same-auth/exact-target clients into one authoritative reread.
    for (const entry of this.#subscribers) {
      if (!entry.closed && !entry.failed && entry.authKey === subscriber.authKey &&
          sessionTargetKey(entry.target) === key) entries.add(entry);
    }
    this.#scheduleObservationWakes(subscriber.authKey, group);
  }

  #observeNativeQueueState(subscriber, nativeQueue) {
    const expected = subscriber.target.expectedSessionId;
    if (
      !nativeQueue
      || typeof nativeQueue !== "object"
      || nativeQueue.sessionId !== expected
      || !Number.isSafeInteger(nativeQueue.revision)
      || nativeQueue.revision < 0
    ) return;
    const owner = typeof nativeQueue.owner === "string" && nativeQueue.owner.trim()
      ? nativeQueue.owner
      : undefined;
    const fencedOwner = subscriber.observationFence?.fields?.observation?.owner;
    if (fencedOwner && owner && owner !== fencedOwner) {
      const group = this.#groups.get(subscriber.authKey);
      if (group) {
        const key = sessionTargetKey(subscriber.target);
        let entries = group.observationWakes.get(key);
        if (!entries) group.observationWakes.set(key, entries = new Set());
        for (const entry of this.#subscribers) {
          if (!entry.closed && !entry.failed && entry.authKey === subscriber.authKey
              && sessionTargetKey(entry.target) === key) entries.add(entry);
        }
        this.#scheduleObservationWakes(subscriber.authKey, group);
      }
      return;
    }
    const seen = subscriber.lastNativeQueue;
    if (seen && owner && seen.owner === owner && nativeQueue.revision <= seen.revision) return;
    subscriber.lastNativeQueue = { owner, revision: nativeQueue.revision };
    subscriber.nativeQueueActive = (nativeQueue.trayCount ?? 0) > 0
      || (nativeQueue.overflowCount ?? 0) > 0
      || nativeQueue.sending === true;
    if (subscriber.ready) {
      subscriber.handlers.onNativeQueueState?.(nativeQueue);
      this.#maybeEmitSendNow(subscriber, nativeQueue);
    }
    const group = this.#groups.get(subscriber.authKey);
    if (!group) return;
    const key = sessionTargetKey(subscriber.target);
    let entries = group.observationWakes.get(key);
    if (!entries) group.observationWakes.set(key, entries = new Set());
    for (const entry of this.#subscribers) {
      if (!entry.closed && !entry.failed && entry.authKey === subscriber.authKey
          && sessionTargetKey(entry.target) === key) entries.add(entry);
    }
    this.#scheduleObservationWakes(subscriber.authKey, group);
  }

  #maybeEmitSendNow(subscriber, nativeQueue) {
    const event = nativeQueue?.lastSendNow;
    if (!event || typeof event !== "object" || !Number.isSafeInteger(event.seq) || event.seq <= 0) {
      return;
    }
    const owner = typeof nativeQueue.owner === "string" ? nativeQueue.owner : undefined;
    const prev = subscriber.lastSendNow;
    if (prev && prev.owner === owner && event.seq <= prev.seq) return;
    subscriber.lastSendNow = { owner, seq: event.seq };
    subscriber.handlers.onSendNow?.({
      sessionId: nativeQueue.sessionId,
      ...(owner ? { owner } : {}),
      event,
    });
  }

  #scheduleObservationWakes(authKey, group) {
    if (this.#groups.get(authKey) !== group || !group.ready ||
        group.observationWakeScheduled || group.observationWakeRunning ||
        group.observationWakes.size === 0) return;
    group.observationWakeScheduled = true;
    queueMicrotask(() => {
      group.observationWakeScheduled = false;
      void this.#drainObservationWakes(authKey, group);
    });
  }

  async #drainObservationWakes(authKey, group) {
    if (this.#groups.get(authKey) !== group || !group.ready || group.observationWakeRunning) return;
    group.observationWakeRunning = true;
    try {
      while (this.#groups.get(authKey) === group && group.ready && group.observationWakes.size > 0) {
        const [key, subscribers] = group.observationWakes.entries().next().value;
        group.observationWakes.delete(key);
        const result = await this.#refreshGroupSubscribers(group, group.generation, subscribers, true);
        if (result === "stale") {
          if (this.#groups.get(authKey) === group) {
            let pending = group.observationWakes.get(key);
            if (!pending) group.observationWakes.set(key, pending = new Set());
            for (const subscriber of subscribers) if (!subscriber.closed) pending.add(subscriber);
          }
          break;
        }
        if (result === "done") {
          this.#clearObservationRetryTimer(group, key);
          group.observationRetryCounts.delete(key);
        } else if (
          result === "retry"
          && this.#queueEventsPushActive
          && this.#turnObservationPushActive
        ) {
          // Under active push, periodic observation polling is disabled; schedule a bounded
          // backoff retry so a transient 503 after verifiedIdle recovers with zero further pushes.
          this.#scheduleObservationWakeRetry(authKey, group, key, subscribers);
        }
      }
    } finally {
      group.observationWakeRunning = false;
      this.#scheduleObservationWakes(authKey, group);
    }
  }

  #scheduleObservationWakeRetry(authKey, group, key, subscribers) {
    if (this.#groups.get(authKey) !== group || !group.ready) return;
    const live = [...subscribers].filter(
      (subscriber) => !subscriber.closed && !subscriber.failed && subscriber.ready,
    );
    if (live.length === 0) return;
    const attempt = (group.observationRetryCounts.get(key) ?? 0) + 1;
    const MAX_OBSERVATION_WAKE_RETRIES = 6;
    if (attempt > MAX_OBSERVATION_WAKE_RETRIES) return;
    group.observationRetryCounts.set(key, attempt);
    this.#clearObservationRetryTimer(group, key);
    const baseMs = Math.max(this.#observationMs, 1_000);
    const delayMs = Math.min(5_000, baseMs * (2 ** (attempt - 1)));
    const timer = setTimeout(() => {
      group.observationRetryTimers.delete(key);
      if (this.#groups.get(authKey) !== group || !group.ready) return;
      const stillLive = live.filter((s) => !s.closed && !s.failed && s.ready);
      if (stillLive.length === 0) return;
      let pending = group.observationWakes.get(key);
      if (!pending) group.observationWakes.set(key, pending = new Set());
      for (const subscriber of stillLive) pending.add(subscriber);
      this.#scheduleObservationWakes(authKey, group);
    }, delayMs);
    timer.unref?.();
    group.observationRetryTimers.set(key, timer);
  }

  #clearObservationRetryTimer(group, key) {
    const timer = group.observationRetryTimers?.get(key);
    if (timer) {
      clearTimeout(timer);
      group.observationRetryTimers.delete(key);
    }
  }

  #clearObservationRetryTimers(group) {
    if (!group.observationRetryTimers) return;
    for (const timer of group.observationRetryTimers.values()) clearTimeout(timer);
    group.observationRetryTimers.clear();
    group.observationRetryCounts?.clear();
  }

  #queueError(subscriber, error, phase, fatal) {
    if (fatal) subscriber.failed = true;
    if (!fatal) subscriber.degradedPhases.add(phase);
    subscriber.handlers.onError(messageForError(error), { phase, fatal });
  }

  #queueRestored(subscriber, phase, seq) {
    if (subscriber.failed) return;
    if (!subscriber.degradedPhases.delete(phase)) return;
    if (subscriber.degradedPhases.size === 0) subscriber.handlers.onRestored?.(seq);
  }

  #reconcileGroup(authKey, group, delay = 0) {
    if (this.#groups.get(authKey) !== group) return;
    const active = [...this.#subscribers].filter(
      (subscriber) =>
      subscriber.authKey === authKey && !subscriber.closed && !subscriber.failed,
    );
    if (active.length === 0 || active.some((subscriber) => !subscriber.ready)) {
      group.ready = false;
      return;
    }
    const minCursor = Math.min(...active.map((subscriber) => subscriber.cursor));
    const maxCursor = Math.max(...active.map((subscriber) => subscriber.cursor));
    group.cursor = minCursor;
    group.ready = true;
    this.#scheduleObservationWakes(authKey, group);
    if (this.#queueEventsPushActive) {
      const needsEventsCatchup =
        !group.globalEventsForbidden
        && (group.eventsDirty || this.#lastSeenPushSeq > group.cursor || maxCursor > group.cursor);
      const hasPendingWork =
        group.pendingRefreshes.size > 0 || this.#groupHasDirtySubscriber(authKey);
      if (needsEventsCatchup) {
        group.eventsDirty = true;
        this.#scheduleGroup(authKey, group, 0);
      } else if (hasPendingWork) {
        this.#scheduleGroup(authKey, group, 0);
      } else {
        const nextDelay = this.#nextPushIdleDelayMs(authKey, group);
        if (nextDelay !== undefined) this.#scheduleGroup(authKey, group, nextDelay);
      }
      return;
    }
    this.#scheduleGroup(authKey, group, delay);
  }

  async #hydrate(subscriber, group, phase, generation) {
    const readGeneration = group.generation;
    const readDirtyGeneration = subscriber.dirtyGeneration;
    const observationRevision = subscriber.observationFence?.revision;
    try {
      let snapshot = await this.#loadSnapshot(subscriber.request, subscriber.target, group);
      assertResponseSession(subscriber.target, snapshot);
      if (
        subscriber.closed
        || this.#groups.get(subscriber.authKey) !== group
        || subscriber.hydrationGeneration !== generation
      ) return;
      const freshForDirtyGen = subscriber.dirtyGeneration === readDirtyGeneration;
      snapshot = this.#projectObservation(
        subscriber,
        snapshot,
        observationRevision,
        group.generation === readGeneration && freshForDirtyGen,
      );
      const deliveredSnapshot = !freshForDirtyGen && !subscriber.observationFence && !snapshot?.observation
        ? omitLegacyActivityFields(snapshot)
        : snapshot;
      subscriber.sessionId = stringField(deliveredSnapshot?.sessionId);
      if (freshForDirtyGen) {
        subscriber.satisfiedGeneration = readDirtyGeneration;
        updateSubscriberWorkState(subscriber, deliveredSnapshot);
        subscriber.lastObservationRefreshAt = performance.now();
      }
      if (deliveredSnapshot?.nativeQueue?.lastSendNow) {
        const nq = deliveredSnapshot.nativeQueue;
        const seq = nonNegativeInteger(nq.lastSendNow.seq);
        if (seq && seq > 0) {
          subscriber.lastSendNow = {
            owner: typeof nq.owner === "string" ? nq.owner : undefined,
            seq,
          };
        }
      }
      subscriber.lastEmittedSnapshotKey = snapshotFingerprint(deliveredSnapshot);
      subscriber.handlers.onSnapshot(deliveredSnapshot);
      const snapshotSeq = nonNegativeInteger(deliveredSnapshot?.seq) ?? 0;
      subscriber.cursor = snapshotSeq;
      subscriber.ready = true;
      if (subscriber.pendingObservationWake) {
        const wake = subscriber.pendingObservationWake;
        subscriber.pendingObservationWake = undefined;
        this.#observeNativeWake(subscriber, wake);
      }
      for (const event of subscriber.buffered) {
        const seq = nonNegativeInteger(event?.seq);
        if (seq === undefined || seq <= subscriber.cursor) continue;
        subscriber.cursor = seq;
        applyTransitionWorkState(subscriber, event);
        subscriber.handlers.onTransition(event);
        if (["queued", "failed"].includes(commandQueueState(event?.state))) {
          this.#markSubscriberDirty(subscriber, group);
        }
      }
      subscriber.buffered = [];
      subscriber.failed = false;
      if (phase === "hydrate" && subscriber.degradedPhases.size > 0) {
        subscriber.degradedPhases.clear();
        subscriber.handlers.onRestored?.(subscriber.cursor);
      }
      if (subscriber.dirtyGeneration > subscriber.satisfiedGeneration) {
        const key = sessionTargetKey(subscriber.target);
        let entries = group.pendingRefreshes.get(key);
        if (!entries) {
          entries = new Set();
          group.pendingRefreshes.set(key, entries);
        }
        entries.add(subscriber);
      }
      const hasPendingDirty = this.#groupHasDirtySubscriber(subscriber.authKey);
      this.#reconcileGroup(
        subscriber.authKey,
        group,
        hasPendingDirty || phase !== "hydrate" ? 0 : this.#pollMs,
      );
    } catch (error) {
      if (
        !subscriber.closed
        && this.#groups.get(subscriber.authKey) === group
        && subscriber.hydrationGeneration === generation
      ) {
        subscriber.ready = false;
        this.#queueError(subscriber, error, phase, true);
        this.#reconcileGroup(subscriber.authKey, group);
      }
    }
  }

  async #loadSnapshot(request, target, group = undefined) {
  const url = new URL(request.url);
    url.pathname = "/api/conversation/prompt";
    url.search = "";
    if (target.name) url.searchParams.set("name", target.name);
    if (target.agentId) url.searchParams.set("agentId", target.agentId);
    if (target.expectedSessionId)
      url.searchParams.set("expectedSessionId", target.expectedSessionId);
    const snapshotReq = deriveSocketRequest(request, url, { method: "GET", headers: request.headers });
    const response = group?.queueFetch
      ? await group.queueFetch(snapshotReq)
      : await routeThroughFetchHandler(this.#deps, snapshotReq);
    if (!response.ok) throw await httpStatusError(response);
    return response.json();
  }

  #projectObservation(subscriber, snapshot, readRevision, currentRead, onAccepted) {
    const fence = subscriber.observationFence;
    if (!fence) return snapshot;
    const observation = snapshot?.observation;
    const previous = fence.fields?.observation;
    const stamped = typeof observation?.owner === "string" && observation.owner.trim() &&
      Number.isSafeInteger(observation?.revision) && observation.revision >= 0;
    const valid = observation?.sessionId === subscriber.target.expectedSessionId &&
      ["nativeOpen", "verifiedIdle", "unknown", "unavailable"].includes(observation?.state) &&
      ["native_steer", "interrupt_and_send", "none"].includes(observation?.steerCapability) &&
      (stamped || (observation?.owner == null && observation?.revision == null &&
        ["unknown", "unavailable"].includes(observation?.state)));
    const currentEvidence = valid && currentRead && readRevision === fence.revision;
    let accepted = currentEvidence;
    if (accepted && previous) {
      if (previous.owner && !observation.owner) accepted = false;
      else if (previous.owner && previous.owner === observation.owner) {
        const before = previous.revision ?? 0;
        const after = observation.revision ?? 0;
        if (after < before || (after === before &&
            (previous.state !== observation.state || previous.steerCapability !== observation.steerCapability))) {
          accepted = false;
        }
      }
    }
    if (currentEvidence) {
      // This object is shared only by this auth/exact-lane's existing subscribers.
      // Even identical evidence invalidates concurrent older reads; owners are not clocks.
      fence.revision += 1;
    }
    if (accepted) {
      fence.fields = {
        observation: { ...observation },
        steerCapability: observation.steerCapability,
        ...(observation.state === "nativeOpen" ? { turnActive: true } : {}),
        ...(observation.state === "verifiedIdle" ? { turnActive: false } : {}),
      };
      onAccepted?.(observation);
    }
    if (observation || fence.fields) {
      // Retain independently ordered queue facts. Never forward old legacy activity
      // alongside newer native evidence, or derive replacement proof from those bits.
      const { observation: ignored, turnActive, steerCapability, ...queueFacts } = snapshot;
      return { ...queueFacts, ...fence.fields };
    }
    return snapshot;
  }

  async #refreshGroupSubscribers(group, generation, subscribers, observationWake = false) {
    const active = [...subscribers].filter(
      (subscriber) =>
      !subscriber.closed && !subscriber.failed && subscriber.ready,
    );
    if (active.length === 0) return "done";
    const startDirtyGens = new Map(
      active.map((subscriber) => [subscriber, subscriber.dirtyGeneration]),
    );
    const observationRevision = active[0].observationFence?.revision;
    try {
      // All entries share auth + target. Fetch once, then fan the authoritative projection out to
      // every mounted client. This is event-driven reconciliation, not another polling lane.
      let snapshot = await this.#loadSnapshot(active[0].request, active[0].target, group);
      assertResponseSession(active[0].target, snapshot);
      if (
        this.#groups.get(active[0].authKey) !== group
        || group.generation !== generation
        || !group.ready
      ) return "stale";
      const live = active.filter(
        (subscriber) => !subscriber.closed && !subscriber.failed,
      );
      if (live.length === 0) return "done";
      const superseded = live.some(
        (subscriber) => subscriber.dirtyGeneration !== startDirtyGens.get(subscriber),
      );
      if (superseded) {
        // A newer invalidation arrived while this snapshot read was awaiting; leave pending
        // generations, work state, and observationFence untouched so the immediate re-poll reads fresh state.
        return "superseded";
      }
      let freshObservation;
      snapshot = this.#projectObservation(active[0], snapshot, observationRevision, true,
        (observation) => { freshObservation = observation; });
      const sessionId = stringField(snapshot?.sessionId);
      const nextSnapshotKey = snapshotFingerprint(snapshot);
      const now = performance.now();
      for (const subscriber of live) {
        subscriber.satisfiedGeneration = startDirtyGens.get(subscriber);
        subscriber.sessionId = sessionId;
        updateSubscriberWorkState(subscriber, snapshot);
        subscriber.lastObservationRefreshAt = now;
        const snapshotChanged = nextSnapshotKey === null
          || subscriber.lastEmittedSnapshotKey !== nextSnapshotKey;
        if (snapshotChanged) {
          subscriber.lastEmittedSnapshotKey = nextSnapshotKey;
          subscriber.handlers.onSnapshot(snapshot);
          if (snapshot?.nativeQueue) {
            this.#maybeEmitSendNow(subscriber, snapshot.nativeQueue);
          }
          const wake = subscriber.lastObservationWake;
          if (observationWake && freshObservation?.state === "verifiedIdle" &&
              wake?.owner === freshObservation.owner && freshObservation.revision >= wake.revision) {
            logStopTiming({
              phase: "stop.gateway_verified_idle_snapshot_push",
              session_id: sessionId,
              ...(wake.stopId ? { stop_id: wake.stopId } : {}),
              observation_owner: freshObservation.owner,
              observation_revision: freshObservation.revision,
              boundary: "snapshot_dispatch",
            });
          }
        }
        const restoredSeq = nonNegativeInteger(snapshot?.seq) ?? subscriber.cursor;
        if (group.globalEventsForbidden) {
          this.#queueRestored(subscriber, "events", restoredSeq);
        }
        this.#queueRestored(subscriber, "refresh", restoredSeq);
      }
      const key = sessionTargetKey(active[0].target);
      const pending = group.pendingRefreshes.get(key);
      if (pending) {
        for (const subscriber of live) {
          if (subscriber.dirtyGeneration <= subscriber.satisfiedGeneration) {
            pending.delete(subscriber);
          }
        }
        if (pending.size === 0) group.pendingRefreshes.delete(key);
      }
      return "done";
    } catch (error) {
      const authKey = active[0].authKey;
      if (
        this.#groups.get(authKey) !== group
        || group.generation !== generation
        || !group.ready
      ) return "stale";
      const fatal = isQueueAuthFailure(error);
      if (fatal) {
        if (error?.status === 401) {
          for (const subscriber of this.#subscribers) {
            if (subscriber.authKey !== authKey || subscriber.closed || subscriber.failed) continue;
            this.#queueError(subscriber, error, "refresh", true);
          }
          group.pendingRefreshes.clear();
          group.observationWakes.clear();
          this.#clearObservationRetryTimers(group);
          group.wakeAfterPoll = false;
          if (group.timer) {
            clearTimeout(group.timer);
            group.timer = undefined;
          }
          this.#reconcileGroup(authKey, group);
          return "stale";
        }
        const key = sessionTargetKey(active[0].target);
        const pending = group.pendingRefreshes.get(key);
        for (const subscriber of active) {
          if (!subscriber.closed && !subscriber.failed) {
            this.#queueError(subscriber, error, "refresh", true);
          }
          pending?.delete(subscriber);
        }
        if (pending && pending.size === 0) group.pendingRefreshes.delete(key);
        this.#reconcileGroup(authKey, group);
        return "done";
      }
      const superseded = active.some(
        (subscriber) =>
          !subscriber.closed
          && !subscriber.failed
          && subscriber.dirtyGeneration !== startDirtyGens.get(subscriber),
      );
      if (superseded) return "superseded";
      for (const subscriber of active) {
        if (!subscriber.closed) this.#queueError(subscriber, error, "refresh", false);
      }
      return "retry";
    }
  }

  #scheduleGroup(authKey, group, delay) {
    if (this.#groups.get(authKey) !== group || !group.ready) return;
    if (group.polling) {
      if (delay === 0) group.wakeAfterPoll = true;
      return;
    }
    if (group.timer) {
      if (delay !== 0) return;
      clearTimeout(group.timer);
    }
    group.timer = setTimeout(() => {
      group.timer = undefined;
      void this.#pollGroup(authKey, group);
    }, delay);
  }

  async #pollGroup(authKey, group) {
    if (
      group.polling
      || !group.ready
      || this.#groups.get(authKey) !== group
    ) return;
    group.polling = true;
    const generation = group.generation;
    const requestCursor = group.cursor;
    const readStartPushSeq = this.#lastSeenPushSeq;
    let caughtUp = true;
    let transientError = false;
    const shouldFetchEvents =
      !group.globalEventsForbidden
      && (!this.#queueEventsPushActive || group.eventsDirty || this.#lastSeenPushSeq > group.cursor);
    if (shouldFetchEvents) {
      group.eventsDirty = false;
    }
    try {
      if (shouldFetchEvents) {
        const url = new URL(group.request.url);
        url.pathname = "/api/conversation/prompt";
        url.search = "";
        url.searchParams.set("eventsAfter", String(requestCursor));
        const eventsReq = deriveSocketRequest(group.request, url, { method: "GET", headers: group.request.headers });
        const response = group.queueFetch
          ? await group.queueFetch(eventsReq)
          : await routeThroughFetchHandler(this.#deps, eventsReq);
        if (!response.ok) {
          const statusError = await httpStatusError(response);
          if (isGlobalQueueEventsForbiddenForDevice(statusError)) {
            // Scoped paired devices are intentionally denied the unscoped global event feed while
            // remaining authorized for exact-session snapshots. Stop polling the global feed and
            // keep servicing exact-session refreshes and observation updates for this group.
            // If any subscriber was previously degraded on `events` (e.g. a transient 503 before
            // the 403 downgrade), enqueue an exact-session refresh now so queue authority restores
            // only once the replacement exact lane is proven healthy.
            group.globalEventsForbidden = true;
            for (const subscriber of this.#subscribers) {
              if (
                subscriber.authKey !== authKey
                || subscriber.closed
                || subscriber.failed
                || !subscriber.ready
                || !subscriber.degradedPhases.has("events")
              ) continue;
              this.#markSubscriberDirty(subscriber, group);
            }
          } else {
            throw statusError;
          }
        } else {
          const body = await response.json();
          if (
            this.#groups.get(authKey) !== group
            || group.generation !== generation
            || !group.ready
            || group.cursor !== requestCursor
          ) return;
          if (body?.gap === true) {
            group.generation += 1;
            group.ready = false;
            group.pendingRefreshes.clear();
            const affected = [...this.#subscribers].filter(
              (entry) =>
                entry.authKey === authKey && !entry.closed && !entry.failed,
            );
            for (const subscriber of affected) {
              subscriber.ready = false;
              subscriber.buffered = [];
              subscriber.lastEmittedSnapshotKey = null;
              subscriber.hydrationGeneration += 1;
              void this.#hydrate(
                subscriber,
                group,
                "hydrate",
                subscriber.hydrationGeneration,
              );
            }
            return;
          }
          const events = Array.isArray(body?.events) ? body.events : [];
          for (const event of events) {
            const seq = nonNegativeInteger(event?.seq);
            if (seq === undefined || seq <= group.cursor) continue;
            group.cursor = seq;
            for (const subscriber of this.#subscribers) {
              if (subscriber.authKey !== authKey || subscriber.closed || subscriber.failed) continue;
              if (stringField(event?.sessionId) !== subscriber.sessionId) continue;
              if (seq <= subscriber.cursor) continue;
              if (subscriber.ready) {
                subscriber.cursor = seq;
                applyTransitionWorkState(subscriber, event);
                subscriber.handlers.onTransition(event);
                // Queued or failed transitions can require text or terminal recovery. The
                // transition remains the lifecycle fact; one coalesced snapshot supplies text/order
                // that intentionally do not bloat every event row.
                if (["queued", "failed"].includes(commandQueueState(event?.state))) {
                  this.#markSubscriberDirty(subscriber, group);
                }
              } else {
                subscriber.buffered.push(event);
              }
            }
          }
          const latest = nonNegativeInteger(body?.latestSeq) ?? group.cursor;
          const scanned = nonNegativeInteger(body?.nextSeq);
          if (scanned !== undefined && scanned > 0)
            group.cursor = Math.max(group.cursor, scanned);
          else if (events.length === 0) group.cursor = Math.max(group.cursor, latest);
          if (group.cursor < latest) {
            caughtUp = false;
            // Keep eventsDirty set while nextSeq/cursor lags latestSeq so multi-page catch-up
            // drains completely on reconnect even when lastSeenPushSeq is 0 and no new pushes arrive.
            group.eventsDirty = true;
          }
        }
      }

      // Native facts can change without a journal transition when a turn or queued command is
      // active. Idle subscribers never poll full snapshots at 1 Hz; they refresh on events,
      // turn lifecycle transitions, bus invalidations, or a long idle safety-net backoff.
      const observationOnly = new Set();
      const now = performance.now();
      for (const subscriber of this.#subscribers) {
        if (
          subscriber.authKey !== authKey
          || subscriber.closed
          || subscriber.failed
          || !subscriber.ready
          || !subscriber.target.expectedSessionId
        ) continue;
        const intervalMs = this.#subscriberObservationIntervalMs(subscriber);
        if (intervalMs === undefined || now - subscriber.lastObservationRefreshAt < intervalMs) {
          continue;
        }
        subscriber.lastObservationRefreshAt = now;
        const key = sessionTargetKey(subscriber.target);
        let entries = group.pendingRefreshes.get(key);
        if (!entries) {
          entries = new Set();
          group.pendingRefreshes.set(key, entries);
          observationOnly.add(key);
        }
        entries.add(subscriber);
      }
      for (const [key, subscribers] of group.pendingRefreshes) {
        const result = await this.#refreshGroupSubscribers(group, generation, subscribers);
        if (result === "stale") return;
        const stillDirty = [...subscribers].some(
          (subscriber) =>
            !subscriber.closed
            && !subscriber.failed
            && subscriber.dirtyGeneration > subscriber.satisfiedGeneration,
        );
        if (result === "superseded") {
          group.wakeAfterPoll = true;
          continue;
        }
        if (result === "retry" && !observationOnly.has(key)) {
          transientError = true;
        }
        if (stillDirty) {
          if (result === "done") group.wakeAfterPoll = true;
          continue;
        }
        // An observation-only failure retries at its elapsed cadence, never every
        // immediate catch-up iteration. Existing event refresh retries are unchanged.
        if (result === "done" || observationOnly.has(key)) group.pendingRefreshes.delete(key);
      }
      if (shouldFetchEvents && !group.globalEventsForbidden) {
        for (const subscriber of this.#subscribers) {
          if (subscriber.authKey !== authKey || subscriber.closed || subscriber.failed) continue;
          this.#queueRestored(subscriber, "events", group.cursor);
        }
      }
    } catch (error) {
      if (
        this.#groups.get(authKey) === group
        && group.generation === generation
        && group.ready
      ) {
        const fatal = isQueueAuthFailure(error);
        if (!fatal) {
          transientError = true;
          if (shouldFetchEvents && !group.globalEventsForbidden) {
            group.eventsDirty = true;
          }
        }
        for (const subscriber of this.#subscribers) {
          if (subscriber.authKey !== authKey || subscriber.closed || subscriber.failed) continue;
          this.#queueError(subscriber, error, "events", fatal);
        }
        if (fatal) {
          group.pendingRefreshes.clear();
          group.observationWakes.clear();
          this.#clearObservationRetryTimers(group);
          group.wakeAfterPoll = false;
          if (group.timer) {
            clearTimeout(group.timer);
            group.timer = undefined;
          }
          this.#reconcileGroup(authKey, group);
        }
      }
    } finally {
      group.polling = false;
      if (this.#groups.get(authKey) === group && group.ready) {
        const pushBehind =
          !group.globalEventsForbidden
          && (group.eventsDirty
            || (this.#lastSeenPushSeq > group.cursor
              && (!shouldFetchEvents || this.#lastSeenPushSeq > readStartPushSeq)));
        let delay;
        if (group.wakeAfterPoll || !caughtUp || (this.#queueEventsPushActive && pushBehind && !transientError)) {
          delay = 0;
        } else if (transientError) {
          delay = this.#queueEventsPushActive ? Math.max(this.#pollMs, 1_000) : this.#pollMs;
        } else if (!this.#queueEventsPushActive) {
          // Justified fallback poll ONLY while daemon push is disconnected/unsupported or disabled in tests.
          delay = this.#pollMs;
        } else {
          delay = this.#nextPushIdleDelayMs(authKey, group);
        }
        group.wakeAfterPoll = false;
        if (delay !== undefined) {
          this.#scheduleGroup(authKey, group, delay);
        }
      }
    }
  }

  #nextPushIdleDelayMs(authKey, group) {
    if (group.pendingRefreshes.size > 0 || this.#groupHasDirtySubscriber(authKey)) {
      return 0;
    }
    // When daemon push events are active, idle subscribers NEVER poll. Only actively mid-turn
    // exact-session subscribers without native turn_observation push schedule an observation check.
    if (this.#turnObservationPushActive) {
      return undefined;
    }
    const now = performance.now();
    let minDelay;
    for (const subscriber of this.#subscribers) {
      if (
        subscriber.authKey !== authKey
        || subscriber.closed
        || subscriber.failed
        || !subscriber.ready
        || !subscriber.target.expectedSessionId
      ) continue;
      const fencedActive = subscriber.observationFence?.fields?.observation?.state === "nativeOpen"
        || subscriber.observationFence?.fields?.turnActive === true;
      const activeWork =
        subscriber.turnActive
        || fencedActive
        || subscriber.activeCommandIds.size > 0
        || subscriber.nativeQueueActive;
      if (!activeWork) continue;
      const remaining = Math.max(
        1,
        Math.ceil(this.#observationMs - (now - subscriber.lastObservationRefreshAt)),
      );
      minDelay = minDelay === undefined ? remaining : Math.min(minDelay, remaining);
    }
    return minDelay;
  }

  #subscriberObservationIntervalMs(subscriber) {
    const fencedActive = subscriber.observationFence?.fields?.observation?.state === "nativeOpen"
      || subscriber.observationFence?.fields?.turnActive === true;
    if (subscriber.turnActive || fencedActive || subscriber.activeCommandIds.size > 0 || subscriber.nativeQueueActive) {
      return this.#observationMs;
    }
    if (this.#idleObservationMs === 0) return undefined;
    return Math.max(this.#observationMs, this.#idleObservationMs);
  }

  #retainAgentBus(agentId) {
    if (!agentId || !this.#changeBus) return;
    const existing = this.#agentBusRefs.get(agentId);
    if (existing) {
      existing.count += 1;
      return;
    }
    const unsubscribe = this.#changeBus.subscribe(`agent-runtimes:${agentId}`, () => {
      this.requestRefresh({ agentId });
    });
    this.#agentBusRefs.set(agentId, { count: 1, unsubscribe });
  }

  #releaseAgentBus(agentId) {
    if (!agentId) return;
    const existing = this.#agentBusRefs.get(agentId);
    if (!existing) return;
    existing.count -= 1;
    if (existing.count <= 0) {
      this.#agentBusRefs.delete(agentId);
      existing.unsubscribe();
    }
  }
}

function turnLifecycleFrameType(payload) {
  try {
    const type = JSON.parse(payload)?.type;
    return type === "RUN_STARTED" || type === "RUN_FINISHED" || type === "RUN_ERROR"
      ? type
      : undefined;
  } catch {
    return undefined;
  }
}

function omitLegacyActivityFields(snapshot) {
  if (!snapshot || typeof snapshot !== "object") return snapshot;
  const { turnActive: _turnActive, steerCapability: _steerCapability, ...rest } = snapshot;
  return rest;
}

function removeSubscriberFromPendingMap(pendingMap, key, subscriber) {
  const entries = pendingMap.get(key);
  if (!entries) return;
  entries.delete(subscriber);
  if (entries.size === 0) pendingMap.delete(key);
}

function canonicalJsonValue(value) {
  if (Array.isArray(value)) {
    return value.map((item) => (item === undefined ? null : canonicalJsonValue(item)));
  }
  if (value && typeof value === "object") {
    const sorted = {};
    for (const key of Object.keys(value).sort()) {
      if (value[key] !== undefined) {
        sorted[key] = canonicalJsonValue(value[key]);
      }
    }
    return sorted;
  }
  return value;
}

function snapshotFingerprint(snapshot) {
  try {
    const serialized = JSON.stringify(canonicalJsonValue(snapshot));
    return typeof serialized === "string" ? serialized : null;
  } catch {
    return null;
  }
}

function updateSubscriberWorkState(subscriber, snapshot) {
  subscriber.turnActive = snapshot?.turnActive === true
    || snapshot?.observation?.state === "nativeOpen";
  const nq = snapshot?.nativeQueue;
  subscriber.nativeQueueActive = Boolean(
    nq && ((nq.trayCount ?? 0) > 0 || (nq.overflowCount ?? 0) > 0 || nq.sending === true),
  );
  subscriber.activeCommandIds.clear();
  if (!Array.isArray(snapshot?.commands)) return;
  for (const command of snapshot.commands) {
    const state = commandQueueState(command?.state);
    if (
      typeof command?.commandId === "string"
      && ["queued", "claimed", "started"].includes(state)
    ) {
      subscriber.activeCommandIds.add(command.commandId);
    }
  }
}

function applyTransitionWorkState(subscriber, event) {
  const state = commandQueueState(event?.state);
  const commandId = stringField(event?.commandId);
  if (!commandId) return;
  if (["queued", "claimed", "started"].includes(state)) {
    subscriber.activeCommandIds.add(commandId);
  } else if (["completed", "failed", "cancelled"].includes(state)) {
    subscriber.activeCommandIds.delete(commandId);
  }
}

function queueTargetsMatch(subscriberTarget, refreshTarget) {
  if (subscriberTarget.expectedSessionId && refreshTarget.expectedSessionId) {
    if (subscriberTarget.expectedSessionId !== refreshTarget.expectedSessionId) return false;
    return !subscriberTarget.agentId || !refreshTarget.agentId
      || subscriberTarget.agentId === refreshTarget.agentId;
  }
  if (subscriberTarget.agentId && refreshTarget.agentId) {
    return subscriberTarget.agentId === refreshTarget.agentId;
  }
  if (subscriberTarget.name && refreshTarget.name) {
    return subscriberTarget.name === refreshTarget.name;
  }
  return false;
}

async function httpStatusError(response) {
  let code;
  let reason;
  try {
    const body = await response.clone().json();
    const error = body?.error;
    if (typeof error === "string") {
      reason = error;
    } else if (error && typeof error === "object") {
      if (typeof error.message === "string") reason = error.message;
      if (typeof error.code === "string") code = error.code;
    }
    if (!code && typeof body?.code === "string") code = body.code;
  } catch {
    // Fall through to status text.
  }
  const err = new Error(reason || response.statusText || `HTTP ${response.status}`);
  err.status = response.status;
  if (code) err.code = code;
  return err;
}

function isQueueAuthFailure(error) {
  return error?.status === 401 || error?.status === 403;
}

function isGlobalQueueEventsForbiddenForDevice(error) {
  return error?.status === 403 && error?.code === "resource_not_granted";
}

function commandQueueAuthKey(request) {
  const cookie = request.headers.get("cookie");
  if (cookie) return `cookie\u0000${cookie}`;
  const authorization = request.headers.get("authorization");
  if (authorization) return `authorization\u0000${authorization}`;
  return "local";
}

function commandQueueState(value) {
  return ["queued", "claimed", "started", "completed", "failed", "cancelled"].includes(value)
    ? value
    : undefined;
}

function positiveInteger(value) {
  return Number.isInteger(value) && value > 0 ? value : undefined;
}

// SPEC-ws-full-command-access §13 (lens repo). Structured command surface on
// the socket: `commands.list` answers with the session's static catalog;
// `command` validates against it and dispatches EXACTLY once — gateway verbs
// to their REST handler, harness commands rendered to native slash text and
// delivered through the same prompt ingress passthrough input uses. The
// per-connection replay map is the server-side injection-once guard: a
// duplicate `clientCommandId` (client bug, reconnect replay) re-sends the
// original terminal frames and never re-dispatches.
const COMMAND_REPLAY_LIMIT = 128;

class CommandFrames {
  #socket;
  #request;
  #deps;
  #sessionInput;
  #sessionLane;
  #signal;
  #replay = new Map();

  constructor(socket, request, deps, sessionInput, sessionLane, signal) {
    this.#socket = socket;
    this.#request = request;
    this.#deps = deps;
    this.#sessionInput = sessionInput;
    this.#sessionLane = sessionLane;
    this.#signal = signal;
  }

  updateRequest(nextRequest) {
    this.#request = nextRequest;
  }

  async list(frame) {
    let target;
    try {
      target = this.#sessionLane.isSessionLane
        ? await this.#sessionLane.targetForFrame(frame, false)
        : (normalizeSessionLookup(frame.target, frame.agentId)
          ?? sessionTargetFromRequest(this.#request));
    } catch (error) {
      sendJson(this.#socket, {
        t: "commands.err",
        ...(stringField(frame.clientCommandId)
          ? { clientCommandId: stringField(frame.clientCommandId) }
          : {}),
        error: messageForError(error),
        code: "invalid_args",
      });
      return;
    }
    if (!target) {
      sendJson(this.#socket, {
        t: "commands.err",
        ...(stringField(frame.clientCommandId)
          ? { clientCommandId: stringField(frame.clientCommandId) }
          : {}),
        error: "commands.list requires a target session",
        code: "invalid_args",
      });
      return;
    }
    const harness = await this.#harnessFor(target);
    sendJson(this.#socket, {
      t: "commands.catalog",
      target: sessionTargetLabel(target),
      ...(target.agentId ? { agentId: target.agentId } : {}),
      ...catalogForHarness(harness),
    });
  }

  async invoke(frame, getDevicePrincipal, now) {
    const clientCommandId = stringField(frame.clientCommandId);
    if (!clientCommandId) {
      sendJson(this.#socket, {
        t: "command.err",
        error: "command.clientCommandId is required",
        code: "invalid_args",
      });
      return;
    }
    let target;
    try {
      target = await this.#sessionLane.targetForFrame(frame);
    } catch (error) {
      // A conflicting retry must not replay or replace the original command's settlement.
      sendJson(this.#socket, {
        t: "command.err",
        clientCommandId,
        error: messageForError(error),
        code: "invalid_args",
      });
      return;
    }
    const known = this.#replay.get(clientCommandId);
    if (known) {
      // In-flight duplicate: the original dispatch will emit the terminal
      // frames once; sending nothing here is what makes execution single.
      if (known !== PENDING_COMMAND) {
        for (const reply of known) sendJson(this.#socket, reply);
      }
      return;
    }
    this.#remember(clientCommandId, PENDING_COMMAND);

    const err = (error, code) =>
      this.#finish(clientCommandId, [{ t: "command.err", clientCommandId, error, code }]);

    if (!target) return err("command requires a target session", "invalid_args");
    const name = stringField(frame.name);
    if (!name) return err("command.name is required", "invalid_args");

    const harness = await this.#harnessFor(target);
    const descriptor = findCommand(harness, name);
    if (!descriptor) return err(`unknown command: ${name}`, "unknown_command");
    const devicePrincipal =
      typeof getDevicePrincipal === "function" ? getDevicePrincipal() : getDevicePrincipal;
    if (devicePrincipal) {
      if (descriptor.class !== "gateway") {
        return err(
          "direct_harness_input_forbidden: harness slash commands are forbidden for owner devices",
          "direct_harness_input_forbidden",
        );
      }
      if (name !== "interrupt") {
        return err(
          `operate_action_not_granted: gateway command '${name}' is not a declared owner-device operate action`,
          "operate_action_not_granted",
        );
      }
      const nowMs = typeof now === "function" ? now() : Date.now();
      const opCheck = checkDeviceOperateGrant(devicePrincipal, "stop", nowMs);
      if (!opCheck.ok) {
        return err(opCheck.message, opCheck.code);
      }
      if (!target.agentId || !isDeviceResourceAllowed(devicePrincipal, "agent", target.agentId)) {
        return err("agent resource is not granted to owner device", "resource_not_granted");
      }
    }
    if (descriptor.class === "gateway" && target.node) {
      return err("gateway commands are not supported on remote peer sessions", "invalid_args");
    }
    const invalid = validateCommandArgs(descriptor, frame.args);
    if (invalid) return err(invalid, "invalid_args");

    // Spec §13.5: ack = accepted-for-execution (validation passed), sent
    // BEFORE dispatch; done = dispatch resolved, ok mirroring its success.
    // err is terminal only for pre-acceptance failures above.
    const ack = { t: "command.ack", clientCommandId };
    sendJson(this.#socket, ack);
    let done;
    try {
      const response = descriptor.class === "gateway"
        ? (name === "send_now" && this.#deps.acpLaneBridge
            ? await this.#deps.acpLaneBridge.sendQueuedNow(this.#request, target, this.#signal)
            : await routeThroughFetchHandler(
                this.#deps,
                requestWithJson(
                  this.#request,
                  gatewayVerbPath(name),
                  {
                    ...sessionTargetRequestBody(target),
                    clientMessageId: clientCommandId,
                  },
                ),
              ))
        : await this.#sessionInput(
            {
              mode: "session",
              target: sessionTargetWireValue(target),
              text: renderHarnessInvocation(descriptor, frame.args),
              clientMessageId: clientCommandId,
            },
            this.#request,
          );
      if (response.ok) {
        const body = await response.json();
        assertResponseSession(
          target,
          descriptor.class === "gateway" ? body?.result : body?.modelSwitch ? body : body?.receipt,
        );
        if (name === "send_now") {
          this.#deps.commandQueueHub?.requestRefresh?.(target);
        }
      }
      done = response.ok
        ? { t: "command.done", clientCommandId, ok: true }
        : {
            t: "command.done",
            clientCommandId,
            ok: false,
            error: await errorReason(response),
            code: commandCodeForStatus(response.status),
          };
    } catch (error) {
      done = {
        t: "command.done",
        clientCommandId,
        ok: false,
        error: messageForError(error),
        code: "upstream_error",
      };
    }
    this.#remember(clientCommandId, [ack, done]);
    sendJson(this.#socket, done);
  }

  async #harnessFor(target) {
    const resolve = this.#deps.resolveHarness ?? defaultResolveHarness(this.#deps);
    try {
      return await resolve(sessionTargetWireValue(target), this.#request);
    } catch {
      return undefined;
    }
  }

  #finish(clientCommandId, replies) {
    this.#remember(clientCommandId, replies);
    for (const reply of replies) sendJson(this.#socket, reply);
  }

  #remember(clientCommandId, replies) {
    this.#replay.delete(clientCommandId);
    if (this.#replay.size >= COMMAND_REPLAY_LIMIT) {
      const oldest = this.#replay.keys().next().value;
      if (oldest !== undefined) this.#replay.delete(oldest);
    }
    this.#replay.set(clientCommandId, replies);
  }
}

const PENDING_COMMAND = Symbol("pending command");

function defaultResolveHarness(deps) {
  return async (target, request) => {
    const lookup = normalizeSessionLookup(target);
    if (!lookup) return undefined;
    const url = new URL(request.url);
    url.pathname = "/api/v1/members";
    url.search = "?includeOffline=true";
    const response = await routeThroughFetchHandler(
      deps,
      deriveSocketRequest(request, url, { method: "GET", headers: request.headers }),
    );
    if (!response.ok) return undefined;
    const members = await response.json();
    if (!Array.isArray(members)) return undefined;
    const matchesNode = (row) => (lookup.node ? row?.node === lookup.node : !row?.remote);
    const member = lookup.agentId
      ? members.find((row) => row?.agentId === lookup.agentId && matchesNode(row))
      : members.find((row) => row?.name === lookup.name && matchesNode(row));
    return typeof member?.agent === "string" ? member.agent : undefined;
  };
}

function commandCodeForStatus(status) {
  return status === 401 || status === 403 ? "unauthorized" : "upstream_error";
}

// Both mailbox and latest-value subscriptions go through authenticated REST receive.
// The socket owns no durable cursor or ACK: a client settles leases with bus/ack or bus/nack.
function receiveBusPages(deps, request, selector, onDelivery, onError, onSnapshot) {
  let stopped = false;
  let timer;
  let cursor = selector.cursor ?? 0;
  let initial = true;
  const limit = 32;
  const poll = async () => {
    try {
      const response = await routeThroughFetchHandler(deps, requestWithJson(request, "/api/v1/bus/receive", {
        ...selector, limit, ...(selector.channel ? { cursor } : {}),
      }));
      if (stopped) return;
      if (!response.ok) return onError(await errorReason(response), response.status);
      const page = await response.json();
      if (stopped) return;
      if (!Array.isArray(page?.deliveries) || page.deliveries.length > limit) throw new Error("invalid delivery page");
      for (const delivery of page.deliveries) {
        if (stopped) return;
        if (delivery.expiresAt != null && delivery.expiresAt <= Date.now()) continue;
        if (selector.channel && delivery.sequence <= cursor) continue;
        if (!onDelivery(delivery)) return;
        if (selector.channel) cursor = delivery.sequence;
      }
      if (selector.channel && Number.isSafeInteger(page.cursor)) cursor = Math.max(cursor, page.cursor);
      if (initial) onSnapshot?.(cursor);
      initial = false;
      if (!stopped) {
        timer = setTimeout(poll, page.deliveries.length === limit ? 10 : 1000);
        timer.unref?.();
      }
    } catch {
      if (!stopped) onError("bus receive unavailable", 503);
    }
  };
  void poll();
  return () => { stopped = true; clearTimeout(timer); };
}

// Old Lens clients expect enriched developer events and a boot reconciliation
// boundary. Translate at the edge only; do not open a pseudo-session push lane.
function legacyStatusAdapter(deps, request) {
  return {
    subscribe(topic, _afterSeq, handlers) {
      return receiveBusPages(deps, request, { channel: "sys.agent.status" }, delivery => {
        const data = JSON.parse(Buffer.from(delivery.payload, "base64").toString("utf8"));
        handlers.onEvent({
          kind: "agent_lifecycle", topic, seq: delivery.sequence,
          lifecycle: data.removed ? "removed" : "status", sessionId: data.sessionId,
          agent: data.name, ts: delivery.acceptedAt, data,
        });
        return true;
      }, handlers.onError, seq => handlers.onEvent({
        kind: "agent_lifecycle", topic, seq, lifecycle: "resync", sessionId: FLEET_SESSION_KEY,
        ts: Date.now(), data: { source: "members" },
      }));
    },
  };
}

class DeveloperEventSubscriptions {
  #socket;
  #request;
  #source;
  #topics = new Map();
  #sessionName;
  #boundTarget;
  #toolCallRows = new Map();
  #toolCallNames = new Map();
  #toolCallSeq = new Map();
  #daemonToolCallSource;
  #daemonToolCallActiveTopics = new Set();
  #daemonFleetSource;
  #closed = false;
  #deps;
  #pushEvents;
  #nowStore;
  #sessionLane;
  #cachedCaller;
  #cachedCallerAuthRev = -1;
  #callerResolvePromise;

  constructor(socket, request, deps, remoteNode, pushEvents = gatewayPushEvents, sessionLane = undefined) {
    this.#socket = socket;
    this.#request = request;
    this.#sessionName = sessionNameFromRequest(request);
    this.#deps = deps;
    this.#pushEvents = pushEvents;
    this.#nowStore = deps.nowStore ?? gatewayNowStore;
    this.#sessionLane = sessionLane;
    this.#source = deps.developerEvents;
    this.#daemonToolCallSource = Object.prototype.hasOwnProperty.call(deps, "daemonToolCallEvents")
      ? deps.daemonToolCallEvents
      : !remoteNode && this.#sessionName
        ? createDaemonPushDeveloperEventSource(this.#sessionName)
        : undefined;
    this.#daemonFleetSource = Object.prototype.hasOwnProperty.call(deps, "daemonFleetStatusEvents")
      ? deps.daemonFleetStatusEvents
      : legacyStatusAdapter(deps, request);
  }

  #streamEpoch() {
    const explicit = stringField(this.#deps?.streamEpoch);
    if (explicit) return explicit;
    const storeBoot = stringField(this.#nowStore?.gatewayBootId);
    if (storeBoot) return storeBoot;
    return stringField(gatewayNowStore?.gatewayBootId) ?? GATEWAY_WS_BOOT_ID;
  }

  #sendSubscribeAck(topic, afterSeq) {
    sendJson(this.#socket, {
      t: "subscribe.ack",
      topic,
      afterSeq,
      streamEpoch: this.#streamEpoch(),
    });
  }

  updateRequest(nextRequest) {
    this.#request = nextRequest;
    this.#cachedCaller = undefined;
    this.#cachedCallerAuthRev = -1;
  }

  bindSession(name, remoteNode, boundTarget) {
    if (boundTarget) this.#boundTarget = boundTarget;
    const canonicalName = stringField(name);
    if (!canonicalName) return;
    this.#sessionName = canonicalName;
    if (!Object.prototype.hasOwnProperty.call(this.#deps, "daemonToolCallEvents")) {
      this.#daemonToolCallSource = remoteNode
        ? undefined
        : createDaemonPushDeveloperEventSource(canonicalName);
    }
  }

  busFrame(frame) {
    if (this.#closed) return;
    const name = stringField(frame.name);
    const channel = stringField(frame.channel);
    const cursor = nonNegativeInteger(frame.cursor);
    if (Boolean(name) === Boolean(channel) || !Number.isSafeInteger(cursor)
      || (name ?? channel).length > 256) {
      sendJson(this.#socket, { t: "bus.err", error: "specify one name or channel and a valid cursor" });
      return;
    }
    const selector = channel ? { channel } : { name };
    const topic = "bus:" + JSON.stringify(selector);
    this.#stopTopic(topic, false);
    if (frame.t === "bus.unsubscribe") {
      sendJson(this.#socket, { t: "bus.unsubscribed", ...selector });
      return;
    }
    if (this.#topics.size >= 32) {
      sendJson(this.#socket, { t: "bus.err", ...selector, error: "subscription limit reached" });
      return;
    }
    const state = { active: true };
    this.#topics.set(topic, state);
    state.daemonUnsubscribe = receiveBusPages(this.#deps, this.#request,
      channel ? { channel, cursor } : { name, leaseMs: frame.leaseMs }, delivery => {
        if (!state.active || this.#closed) return false;
        if (this.#socket.bufferedAmount > MAX_BUFFERED_AMOUNT) {
          this.#socket.close(1013, "bus.backpressure");
          return false;
        }
        return sendJson(this.#socket, { t: "bus.delivery", ...selector, delivery });
      }, (error, status) => {
        if (!state.active || this.#closed) return;
        this.#stopTopic(topic, false);
        sendJson(this.#socket, { t: "bus.err", ...selector, error, status });
      });
  }

  subscribe(frame, devicePrincipal, boundAgentId) {
    if (this.#closed) return;
    const topic = normalizeSubscriptionTopic(frame.topic);
    if (!topic) {
      sendJson(this.#socket, {
        t: "subscribe.err",
        error: "subscribe.topic must be a sys.* topic",
      });
      return;
    }
    const afterSeq = nonNegativeInteger(frame.afterSeq);
    if (afterSeq === undefined) {
      sendJson(this.#socket, { t: "subscribe.err", topic, error: "subscribe.afterSeq must be a non-negative integer" });
      return;
    }

    if (topic.startsWith("now.")) {
      if (!isNowTopic(topic)) {
        sendJson(this.#socket, { t: "subscribe.err", topic, error: `unsupported now topic: ${topic}` });
        return;
      }
      const streamEpoch = frame.streamEpoch === undefined || frame.streamEpoch === null
        ? null
        : stringField(frame.streamEpoch);
      if (frame.streamEpoch !== undefined && frame.streamEpoch !== null && !streamEpoch) {
        sendJson(this.#socket, { t: "subscribe.err", topic, error: "subscribe.streamEpoch must be a non-empty string or null" });
        return;
      }
      void this.#subscribeNowTopic(topic, streamEpoch, afterSeq);
      return;
    }

    if (topic.startsWith("evt.")) {
      if (!isDurableEventTopic(topic)) {
        sendJson(this.#socket, { t: "subscribe.err", topic, error: `unsupported durable topic: ${topic}` });
        return;
      }
      const streamEpoch = frame.streamEpoch === undefined || frame.streamEpoch === null
        ? null
        : stringField(frame.streamEpoch);
      if (frame.streamEpoch !== undefined && frame.streamEpoch !== null && !streamEpoch) {
        sendJson(this.#socket, { t: "subscribe.err", topic, error: "subscribe.streamEpoch must be a non-empty string or null" });
        return;
      }
      void this.#subscribeDurableTopic(topic, streamEpoch, afterSeq);
      return;
    }

    const toolCallAgent = toolCallTopicAgent(topic);
    if (toolCallAgent) {
      if (devicePrincipal && (!boundAgentId || !isDeviceResourceAllowed(devicePrincipal, "agent", boundAgentId))) {
        sendJson(this.#socket, {
          t: "subscribe.err",
          topic,
          status: 403,
          code: "resource_not_granted",
          error: "agent resource is not granted to owner device",
        });
        return;
      }
      if (!this.#sessionName || toolCallAgent !== this.#sessionName) {
        sendJson(this.#socket, {
          t: "subscribe.err",
          topic,
          error: `tool_call subscriptions require matching ?session=${toolCallAgent}`,
        });
        return;
      }
      this.#subscribeToolCalls(topic, afterSeq);
      return;
    }

    if (topic === FLEET_STATUS_TOPIC) {
      this.#subscribeFleetStatus(topic, afterSeq);
      return;
    }

    if (topic === AGENT_LIFECYCLE_TOPIC) {
      void this.#subscribeAgentLifecycle(topic, afterSeq);
      return;
    }

    const transcriptSessionId = transcriptTopicSessionId(topic);
    if (transcriptSessionId) {
      void this.#subscribeTranscriptUpdated(topic, transcriptSessionId, afterSeq);
      return;
    }

    if (!this.#source || typeof this.#source.subscribe !== "function") {
      sendJson(this.#socket, {
        t: "subscribe.err",
        topic,
        error: "Gateway message event source is unavailable on this gateway build",
      });
      return;
    }
    this.#stopTopic(topic, false);
    const state = { topic, cursor: afterSeq, active: true, ephemeral: false };
    this.#topics.set(topic, state);
    this.#sendSubscribeAck(topic, afterSeq);
    try {
      const subscription = this.#source.subscribe(topic, afterSeq, {
        onEvent: (event) => {
          if (!state.active || this.#closed) return false;
          const seq = Number(event?.seq ?? 0);
          if (!Number.isInteger(seq) || seq <= state.cursor) return true;
          return this.#sendEvent(state, event);
        },
        onError: (error) => {
          if (!state.active || this.#closed) return;
          const cursor = state.cursor;
          sendJson(this.#socket, {
            t: "subscribe.err",
            topic,
            error: messageForError(error),
          });
          this.#stopTopic(topic, false);
          this.#socket.close?.(1013, `developer.error:${cursor}`);
        },
      });
      state.daemonUnsubscribe = () => subscription.close();
    } catch (error) {
      this.#stopTopic(topic, false);
      sendJson(this.#socket, {
        t: "subscribe.err",
        topic,
        error: messageForError(error),
      });
    }
  }

  unsubscribe(frame) {
    const topic = normalizeSubscriptionTopic(frame.topic);
    if (!topic) return;
    this.#stopTopic(topic, true);
  }

  enforceDeviceResources(nextPrincipal, boundAgentId) {
    if (this.#closed) return;
    this.#invalidateCachedCaller();
    if (!nextPrincipal.scopes.has("read")) {
      for (const topic of [...this.#topics.keys()]) {
        this.#stopTopic(topic, false);
      }
      return;
    }
    if (boundAgentId && !isDeviceResourceAllowed(nextPrincipal, "agent", boundAgentId)) {
      for (const topic of [...this.#topics.keys()]) {
        if (toolCallTopicAgent(topic)) {
          this.#stopTopic(topic, false);
        }
      }
    }
  }

  #stopTopic(topic, acknowledge) {
    const state = this.#topics.get(topic);
    if (!state) return;
    state.active = false;
    state.daemonUnsubscribe?.();
    this.#topics.delete(topic);
    if (toolCallTopicAgent(topic)) this.#daemonToolCallActiveTopics.delete(topic);
    if (acknowledge) sendJson(this.#socket, { t: "unsubscribe.ack", topic });
  }

  close() {
    this.#closed = true;
    for (const state of this.#topics.values()) {
      state.active = false;
      state.daemonUnsubscribe?.();
    }
    this.#topics.clear();
    this.#daemonToolCallActiveTopics.clear();
    this.#toolCallRows.clear();
    this.#toolCallNames.clear();
    this.#toolCallSeq.clear();
  }

  observeAguiFrame(payload) {
    if (this.#closed || !this.#sessionName) return;
    const topic = toolCallTopic(this.#sessionName);
    if (this.#daemonToolCallActiveTopics.has(topic)) return;
    let frame;
    try {
      frame = JSON.parse(payload);
    } catch {
      return;
    }
    const event = this.#toolCallEventFromAgui(frame);
    if (!event) return;
    const rows = this.#rowsForTopic(event.topic);
    rows.push(event);
    if (rows.length > TOOL_CALL_RING_LIMIT) rows.splice(0, rows.length - TOOL_CALL_RING_LIMIT);
    const state = this.#topics.get(event.topic);
    if (!state?.active || state.cursor >= event.seq) return;
    this.#sendEvent(state, event);
  }

  #subscribeToolCalls(topic, afterSeq) {
    this.#stopTopic(topic, false);
    const state = {
      topic,
      cursor: afterSeq,
      active: true,
      ephemeral: true,
      daemonUnsubscribe: undefined,
    };
    this.#topics.set(topic, state);
    this.#sendSubscribeAck(topic, afterSeq);
    state.daemonUnsubscribe = this.#daemonToolCallSource?.subscribe(topic, afterSeq, {
      onEvent: (event) => {
        if (!state.active || this.#closed) return;
        this.#daemonToolCallActiveTopics.add(topic);
        const seq = Number(event.seq ?? 0);
        if (seq <= state.cursor) return;
        this.#sendEvent(state, event);
      },
      onGap: (frame) => {
        if (!state.active || this.#closed) return;
        const retry = frame && typeof frame === "object" ? frame.retry : undefined;
        const after = frame && typeof frame === "object" ? frame.afterId : undefined;
        sendJson(this.#socket, {
          t: "subscribe.gap",
          topic,
          afterSeq: Number.isInteger(after) ? after : state.cursor,
          retry: typeof retry === "string" ? retry : "ephemeral",
        });
      },
      onError: () => {
        // Keep the socket-local AG-UI derivation fallback alive for old/stale daemon push paths.
      },
    });
    for (const event of this.#rowsForTopic(topic)) {
      if (!state.active || this.#closed) return;
      if (Number(event.seq ?? 0) <= state.cursor) continue;
      if (!this.#sendEvent(state, event)) return;
    }
  }

  // Compatibility projection for clients still using the old spelling.
  #subscribeFleetStatus(topic, afterSeq) {
    if (!this.#daemonFleetSource) {
      sendJson(this.#socket, {
        t: "subscribe.err",
        topic,
        error: "fleet status push unavailable on this gateway",
      });
      return;
    }
    this.#stopTopic(topic, false);
    const state = {
      topic,
      cursor: afterSeq,
      active: true,
      ephemeral: true,
      daemonUnsubscribe: undefined,
    };
    this.#topics.set(topic, state);
    this.#sendSubscribeAck(topic, afterSeq);
    let fleetPending = Promise.resolve();
    let fleetQueueDepth = 0;
    const enqueueFleet = (task) => {
      fleetQueueDepth += 1;
      fleetPending = fleetPending.then(async () => {
        try {
          if (!state.active || this.#closed) return;
          await task();
        } catch {
          // Isolate enrichment/send errors so fleetPending never poisons subsequent events.
        } finally {
          fleetQueueDepth -= 1;
        }
      });
    };
    const sendRosterResync = (reason) => {
      if (!state.active || this.#closed) return;
      const emitRosterResync = () => {
        if (!state.active || this.#closed) return;
        // Invalidation only: retain the daemon cursor, never invent a fleet position.
        this.#sendEvent(state, {
          kind: "agent_lifecycle", topic, lifecycle: "resync", sessionId: FLEET_SESSION_KEY,
          seq: state.cursor, ts: Date.now(), data: { reason, source: "members" },
        });
      };
      if (fleetQueueDepth > 0) {
        enqueueFleet(emitRosterResync);
      } else {
        emitRosterResync();
      }
    };
    const unsubscribeIdentityRemoved = gatewayChangeBus.subscribe("identity-removed", () => {
      sendRosterResync("identity_removed");
    });
    const unsubscribePeerRoster = gatewayChangeBus.subscribe("peer-roster", () => {
      sendRosterResync("peer_roster");
    });
    const unsubscribeDaemon = this.#daemonFleetSource.subscribe(topic, afterSeq, {
      onEvent: (event) => {
        if (!state.active || this.#closed) return;
        const seq = Number(event.seq ?? 0);
        const isResync = event?.lifecycle === "resync";
        // Fleet seqs are daemon-boot scoped. The ordered resync boundary is deliberately allowed
        // to move an ahead-of-boot cursor backwards; otherwise every event in the new boot would
        // be suppressed forever by a cursor retained from the old one.
        if (!isResync && fleetQueueDepth === 0 && seq <= state.cursor) return;
        if (isResync || typeof this.#deps.resolveFleetMember !== "function") {
          const emitDirect = () => {
            if (!state.active || this.#closed) return;
            if (!isResync && seq <= state.cursor) return;
            this.#sendEvent(state, event);
          };
          if (fleetQueueDepth > 0) {
            enqueueFleet(emitDirect);
          } else {
            emitDirect();
          }
          return;
        }
        enqueueFleet(async () => {
          const enriched = await this.#enrichFleetStatusEvent(event);
          if (!state.active || this.#closed) return;
          if (seq <= state.cursor) return;
          this.#sendEvent(state, enriched);
        });
      },
      onGap: (frame) => {
        if (!state.active || this.#closed) return;
        const retry = frame && typeof frame === "object" ? frame.retry : undefined;
        const after = frame && typeof frame === "object" ? frame.afterId : undefined;
        sendJson(this.#socket, {
          t: "subscribe.gap",
          topic,
          afterSeq: Number.isInteger(after) ? after : state.cursor,
          retry: typeof retry === "string" ? retry : "ephemeral",
        });
      },
      onError: (error, status) => {
        if (!state.active || this.#closed) return;
        this.#stopTopic(topic, false);
        sendJson(this.#socket, { t: "subscribe.err", topic, error: String(error), status });
        this.#socket.close?.(1013, "bus.receive");
      },
    });
    state.daemonUnsubscribe = () => { unsubscribeIdentityRemoved(); unsubscribePeerRoster(); unsubscribeDaemon(); };
  }

  async #enrichFleetStatusEvent(event) {
    if (!event || typeof event !== "object" || event.lifecycle === "resync") return event;
    const lifecycle = stringField(event.lifecycle);
    const data = event.data && typeof event.data === "object" && !Array.isArray(event.data)
      ? event.data
      : {};
    if (lifecycle === "removed") {
      if (data.removed === true && "member" in data && data.member === null) return event;
      let agentId = stringField(data.agentId);
      if (!agentId && typeof this.#deps.resolveFleetMember === "function") {
        const existing = await this.#deps.resolveFleetMember({
          sessionId: stringField(event.sessionId),
        }).catch(() => undefined);
        agentId = stringField(existing?.agentId);
      }
      return {
        ...event,
        data: {
          ...data,
          removed: true,
          ...(agentId ? { agentId } : {}),
          ...(stringField(event.sessionId) ? { sessionId: stringField(event.sessionId) } : {}),
          ...(stringField(event.agent) && !stringField(data.name) ? { name: stringField(event.agent) } : {}),
          member: null,
        },
      };
    }
    if (data.member && typeof data.member === "object" && !Array.isArray(data.member)) {
      return event;
    }
    if (this.#nowStore?.hydrated) {
      const member = this.#nowStore.getMemberByTarget({
        agentId: stringField(data.agentId),
        sessionId: stringField(event.sessionId),
        includeOffline: true,
      });
      if (member) {
        return {
          ...event,
          data: {
            ...data,
            ...(member.agentId ? { agentId: member.agentId } : {}),
            ...(member.presence ? { presence: member.presence } : {}),
            member,
          },
        };
      }
    }
    if (typeof this.#deps.resolveFleetMember !== "function") return event;
    const member = await this.#deps.resolveFleetMember({
      agentId: stringField(data.agentId),
      sessionId: stringField(event.sessionId),
    }).catch(() => undefined);
    if (!member) return event;
    return {
      ...event,
      data: {
        ...data,
        ...(member.agentId ? { agentId: member.agentId } : {}),
        ...(member.presence ? { presence: member.presence } : {}),
        member,
      },
    };
  }

  #invalidateCachedCaller() {
    this.#cachedCaller = undefined;
    this.#cachedCallerAuthRev = -1;
    this.#callerResolvePromise = undefined;
  }

  async #resolveSocketCaller() {
    if (this.#deps.caller) return this.#deps.caller;
    const currentRev = this.#nowStore ? this.#nowStore.authRevision : 0;
    if (this.#cachedCaller !== undefined && this.#cachedCallerAuthRev === currentRev) {
      return this.#cachedCaller;
    }
    if (this.#callerResolvePromise) {
      return this.#callerResolvePromise;
    }
    const promise = (async () => {
      try {
        const resolvingRev = this.#nowStore ? this.#nowStore.authRevision : 0;
        let resolved;
        if (typeof this.#deps.resolveCaller === "function") {
          resolved = await this.#deps.resolveCaller(this.#request).catch(() => undefined);
        } else if (typeof this.#deps.fetchHandler === "function") {
          const res = await this.#deps.fetchHandler(
            deriveSocketRequest(this.#request, new URL("/api/v1/whoami", this.#request.url), {
              method: "GET",
              headers: this.#request.headers,
            }),
          ).catch(() => undefined);
          if (res?.ok) {
            resolved = await res.json().catch(() => undefined);
          }
        }
        const nextCaller = resolved ?? null;
        if (this.#callerResolvePromise === promise) {
          this.#cachedCaller = nextCaller;
          this.#cachedCallerAuthRev = resolvingRev;
        }
        return nextCaller;
      } finally {
        if (this.#callerResolvePromise === promise) {
          this.#callerResolvePromise = undefined;
        }
      }
    })();
    this.#callerResolvePromise = promise;
    return promise;
  }

  async #authorizeObserveGate(target) {
    if (target?.sessionId && this.#boundTarget?.expectedSessionId === target.sessionId) {
      return true;
    }
    if (target?.agentId && this.#boundTarget?.agentId === target.agentId) {
      return true;
    }
    if (
      this.#nowStore?.hydrated
      && (this.#deps.caller || typeof this.#deps.resolveCaller === "function")
    ) {
      const caller = await this.#resolveSocketCaller();
      if (!caller) return false;
      return this.#nowStore.canObserveSync(caller, target ?? {});
    }
    if (typeof this.#deps.authorizeObserve === "function") {
      try {
        return Boolean(await this.#deps.authorizeObserve(this.#request, target ?? {}));
      } catch {
        return false;
      }
    }
    if (target?.sessionId && typeof this.#deps.fetchHandler === "function") {
      try {
        const url = new URL(`/api/v1/sessions/${encodeURIComponent(target.sessionId)}/hitl-status`, this.#request.url);
        const res = await this.#deps.fetchHandler(
          deriveSocketRequest(this.#request, url, { method: "GET", headers: this.#request.headers }),
        );
        if (res.ok) return true;
        if (res.status === 503) {
          const body = await res.json().catch(() => null);
          return body?.error?.code === "hitl_status_unavailable";
        }
        return false;
      } catch {
        return false;
      }
    }
    if (this.#boundTarget) {
      return !target?.agentId || target.agentId === this.#boundTarget.agentId;
    }
    return false;
  }

  async #isLifecycleEventAuthorized(event) {
    const data = event?.data && typeof event.data === "object" && !Array.isArray(event.data)
      ? event.data
      : undefined;
    const agentId = stringField(data?.agentId) ?? stringField(event?.agentId);
    const sessionId = stringField(event?.sessionId) ?? stringField(data?.sessionId);
    if (this.#boundTarget) {
      if (agentId && agentId !== this.#boundTarget.agentId) return false;
      if (sessionId && sessionId !== this.#boundTarget.expectedSessionId) return false;
      return Boolean(agentId || sessionId);
    }
    if (!agentId && !sessionId) {
      return this.#authorizeObserveGate({});
    }
    return this.#authorizeObserveGate(agentId ? { agentId } : { sessionId });
  }

  async #subscribeAgentLifecycle(topic, afterSeq) {
    const isSessionLanePending = Boolean(this.#sessionLane?.isSessionLane && !this.#boundTarget);
    if (!isSessionLanePending) {
      const callerAllowed = await this.#authorizeObserveGate({});
      if (this.#closed) return;
      if (!callerAllowed) {
        sendJson(this.#socket, { t: "subscribe.err", topic, error: "agent lifecycle access required" });
        return;
      }
    }

    const pushSeqBeforeSubscribe = this.#pushEvents.latestLifecycleSeq?.() ?? 0;
    this.#stopTopic(topic, false);
    const hasDevSource = Boolean(this.#source && typeof this.#source.subscribe === "function");
    const state = {
      topic,
      cursor: afterSeq,
      pushCursor: hasDevSource ? 0 : afterSeq,
      active: true,
      ephemeral: !hasDevSource,
      daemonUnsubscribe: undefined,
    };
    this.#topics.set(topic, state);
    const devCursorState = {
      get cursor() { return state.cursor; },
      set cursor(value) { state.cursor = value; },
    };
    const pushCursorState = {
      get cursor() { return state.pushCursor; },
      set cursor(value) { state.pushCursor = value; },
    };
    const isBoundEventAuthorized = (event) => {
      if (!this.#boundTarget) return false;
      const data = event?.data && typeof event.data === "object" && !Array.isArray(event.data)
        ? event.data
        : undefined;
      const agentId = stringField(data?.agentId) ?? stringField(event?.agentId);
      const sessionId = stringField(event?.sessionId) ?? stringField(data?.sessionId);
      if (agentId && agentId !== this.#boundTarget.agentId) return false;
      if (sessionId && sessionId !== this.#boundTarget.expectedSessionId) return false;
      return Boolean(agentId || sessionId);
    };

    let devSubscription;
    let devHandled = false;
    let devPending = Promise.resolve();
    let devQueueDepth = 0;
    if (hasDevSource) {
      try {
        devSubscription = this.#source.subscribe(topic, afterSeq, {
          onEvent: (event) => {
            if (!state.active || this.#closed) return false;
            if (devQueueDepth === 0 && this.#boundTarget) {
              const seq = Number(event?.seq ?? 0);
              if (!Number.isInteger(seq) || seq <= state.cursor) return true;
              if (!isBoundEventAuthorized(event)) return true;
              return this.#sendEvent(devCursorState, event);
            }
            devQueueDepth += 1;
            devPending = devPending.then(async () => {
              try {
                if (!state.active || this.#closed) return;
                if (this.#sessionLane?.isSessionLane && !this.#boundTarget) {
                  const lane = await this.#sessionLane.waitReady();
                  if (lane?.error || !state.active || this.#closed || !this.#boundTarget) return;
                }
                const seq = Number(event?.seq ?? 0);
                if (!Number.isInteger(seq) || seq <= state.cursor) return;
                if (!(await this.#isLifecycleEventAuthorized(event))) return;
                if (!state.active || this.#closed || seq <= state.cursor) return;
                this.#sendEvent(devCursorState, event);
              } finally {
                devQueueDepth -= 1;
              }
            }).catch(() => {});
            return true;
          },
          onError: () => {},
        });
        devHandled = true;
      } catch {
        devHandled = false;
        state.ephemeral = true;
        state.pushCursor = afterSeq;
      }
    }

    this.#sendSubscribeAck(topic, afterSeq);

    let pushPending = Promise.resolve();
    const deliverEnvelope = (lifecycleFrame, envelope) => {
      pushPending = pushPending.then(async () => {
        if (!state.active || this.#closed) return;
        if (this.#sessionLane?.isSessionLane && !this.#boundTarget) {
          const lane = await this.#sessionLane.waitReady();
          if (lane?.error || !state.active || this.#closed || !this.#boundTarget) return;
        }
        if (this.#boundTarget && lifecycleFrame.agentId !== this.#boundTarget.agentId) return;
        if (!this.#boundTarget && !(await this.#authorizeObserveGate({ agentId: lifecycleFrame.agentId }))) return;
        if (!state.active || this.#closed) return;
        const seq = Number(envelope?.seq ?? 0);
        if (!Number.isInteger(seq) || seq <= state.pushCursor) return;
        this.#sendEvent(pushCursorState, envelope);
      }).catch(() => {});
    };

    const offLifecycle = this.#pushEvents.subscribeAgentLifecycle((lifecycleFrame, envelope) => {
      deliverEnvelope(lifecycleFrame, envelope);
    });
    state.daemonUnsubscribe = () => {
      devSubscription?.close?.();
      offLifecycle();
    };
    const pushReplayAfter = devHandled && afterSeq > 0 ? pushSeqBeforeSubscribe : afterSeq;
    for (const envelope of this.#pushEvents.replayAgentLifecycleSince(pushReplayAfter)) {
      if (!state.active || this.#closed) break;
      const lifecycleFrame = envelope?.data;
      if (lifecycleFrame) deliverEnvelope(lifecycleFrame, envelope);
    }
  }

  async #subscribeTranscriptUpdated(topic, sessionId, afterSeq) {
    const allowed = await this.#authorizeObserveGate({ sessionId });
    if (this.#closed) return;
    if (!allowed) {
      sendJson(this.#socket, { t: "subscribe.err", topic, error: "agent session access required" });
      return;
    }
    this.#stopTopic(topic, false);
    const state = { topic, cursor: afterSeq, active: true, ephemeral: true };
    this.#topics.set(topic, state);
    this.#sendSubscribeAck(topic, afterSeq);
    const sendTranscript = (frame) => {
      if (!state.active || this.#closed || frame.sessionId !== sessionId) return;
      if (!Number.isInteger(frame.latestSeq) || frame.latestSeq <= state.cursor) return;
      if (sendJson(this.#socket, frame)) {
        state.cursor = frame.latestSeq;
      }
    };
    state.daemonUnsubscribe = this.#pushEvents.subscribeTranscriptUpdated(sendTranscript);
    const current = this.#pushEvents.latestTranscriptState(sessionId);
    if (current) sendTranscript(current);
  }

  #sendTopicFrame(frame) {
    const payload = JSON.stringify(frame);
    const bufferedAmount = this.#socket.bufferedAmount ?? 0;
    if (bufferedAmount + Buffer.byteLength(payload, "utf8") > MAX_BUFFERED_AMOUNT) {
      this.#socket.close?.(1013, "topic.backpressure");
      return false;
    }
    this.#socket.send(payload);
    return true;
  }

  async #subscribeNowTopic(topic, streamEpoch, afterSeq) {
    const nowStore = this.#nowStore;
    if (!nowStore) {
      sendJson(this.#socket, { t: "subscribe.err", topic, error: "Gateway NowStore is unavailable" });
      return;
    }
    if (nowStore.bootstrapping && !nowStore.hydrated) {
      await nowStore.waitUntilHydrated(2_000);
      if (this.#closed) return;
    }
    const caller = await this.#resolveSocketCaller();
    if (this.#closed) return;
    if (!caller) {
      sendJson(this.#socket, { t: "subscribe.err", topic, error: "agent access authentication required" });
      return;
    }

    this.#stopTopic(topic, false);
    const resolution = nowStore.resolveSubscription(topic, streamEpoch, afterSeq, caller);
    const state = {
      topic,
      cursor: resolution.currentSeq,
      active: true,
      ephemeral: true,
      daemonUnsubscribe: undefined,
    };
    this.#topics.set(topic, state);

    sendJson(this.#socket, {
      t: "subscribe.ack",
      topic,
      streamEpoch: resolution.streamEpoch,
      afterSeq,
      resumed: resolution.kind === "deltas",
    });

    if (resolution.kind === "gap") {
      if (!this.#sendTopicFrame({
        t: "subscribe.gap",
        topic,
        streamEpoch: resolution.streamEpoch,
        afterSeq,
        currentSeq: resolution.currentSeq,
        reason: resolution.reason,
      })) return;
      if (!this.#sendTopicFrame({
        t: "snapshot",
        topic,
        streamEpoch: resolution.streamEpoch,
        seq: resolution.currentSeq,
        items: resolution.snapshotItems,
      })) return;
      if (!this.#sendTopicFrame({
        t: "catchup.end",
        topic,
        streamEpoch: resolution.streamEpoch,
        seq: resolution.currentSeq,
      })) return;
    } else if (resolution.kind === "snapshot") {
      if (!this.#sendTopicFrame({
        t: "snapshot",
        topic,
        streamEpoch: resolution.streamEpoch,
        seq: resolution.currentSeq,
        items: resolution.snapshotItems,
      })) return;
      if (!this.#sendTopicFrame({
        t: "catchup.end",
        topic,
        streamEpoch: resolution.streamEpoch,
        seq: resolution.currentSeq,
      })) return;
    } else {
      for (const delta of resolution.deltas) {
        if (!state.active || this.#closed) return;
        if (!this.#sendTopicFrame({
          t: "topic.event",
          topic,
          streamEpoch: resolution.streamEpoch,
          seq: delta.liveSeq,
          entityKey: delta.entityKey,
          ts: delta.ts,
          data: delta.data,
        })) return;
      }
      if (!this.#sendTopicFrame({
        t: "catchup.end",
        topic,
        streamEpoch: resolution.streamEpoch,
        seq: resolution.currentSeq,
      })) return;
    }

    const deliverLiveDelta = async (delta) => {
      if (!state.active || this.#closed || delta.topic !== topic) return;
      if (delta.liveSeq <= state.cursor) return;
      let activeCaller = this.#deps.caller ?? this.#cachedCaller ?? caller;
      if (!this.#deps.caller && (!this.#cachedCaller || this.#cachedCallerAuthRev !== nowStore.authRevision)) {
        activeCaller = await this.#resolveSocketCaller();
        if (!state.active || this.#closed || !activeCaller) return;
      }
      if (!nowStore.canObserveTopicPayloadSync(activeCaller, topic, delta.data)) return;
      state.cursor = delta.liveSeq;
      this.#sendTopicFrame({
        t: "topic.event",
        topic,
        streamEpoch: nowStore.gatewayBootId,
        seq: delta.liveSeq,
        entityKey: delta.entityKey,
        ts: delta.ts,
        data: delta.data,
      });
    };

    let liveChain = Promise.resolve();
    let livePending = 0;
    state.daemonUnsubscribe = nowStore.subscribeDeltas((delta) => {
      if (!state.active || this.#closed || delta.topic !== topic) return;
      if (delta.liveSeq <= state.cursor) return;
      if (
        (this.#deps.caller
          || (this.#cachedCaller && this.#cachedCallerAuthRev === nowStore.authRevision && !this.#callerResolvePromise))
        && livePending === 0
      ) {
        if (!nowStore.canObserveTopicPayloadSync(this.#deps.caller ?? this.#cachedCaller ?? caller, topic, delta.data)) return;
        state.cursor = delta.liveSeq;
        this.#sendTopicFrame({
          t: "topic.event",
          topic,
          streamEpoch: nowStore.gatewayBootId,
          seq: delta.liveSeq,
          entityKey: delta.entityKey,
          ts: delta.ts,
          data: delta.data,
        });
        return;
      }
      livePending += 1;
      liveChain = liveChain
        .then(() => deliverLiveDelta(delta))
        .catch(() => {})
        .finally(() => { livePending -= 1; });
    });
  }

  #canObserveDurableEvent(caller, topic, payload) {
    if (!caller) return false;
    const dp = caller.devicePrincipal;
    if (dp && !hasDeviceReadScope(dp)) return false;
    const isHumanAdmin = caller.tier === "admin" && caller.kind !== "agent" && !dp;
    const data = payload && typeof payload === "object" && !Array.isArray(payload) ? payload : {};
    if (topic === "evt.message.accepted") {
      return this.#nowStore.canObserveThreadHeadSync(caller, {
        scope: stringField(data.scope) ?? "dm",
        from: stringField(data.fromName),
        fromAgentId: stringField(data.fromAgentId),
        toName: stringField(data.toName),
        toAgentId: stringField(data.toAgentId),
        threadId: stringField(data.threadId),
        threadName: stringField(data.threadName ?? data.thread ?? data.toName),
      });
    }
    if (topic === "evt.delivery.settled") {
      if (isHumanAdmin) return true;
      const agentId = stringField(data.recipientAgentId);
      const sessionId = stringField(data.recipientSessionId);
      return Boolean((agentId || sessionId) && this.#nowStore.canObserveSync(caller, {
        ...(agentId ? { agentId } : {}),
        ...(sessionId ? { sessionId } : {}),
      }));
    }
    if (topic === "evt.notification.emitted") {
      if (isHumanAdmin) return true;
      if (dp) {
        let toAgentId = stringField(data.toAgentId);
        if (!toAgentId) {
          const toName = stringField(data.toName);
          if (toName) {
            try {
              toAgentId = this.#nowStore.getAgentSessionTarget({ name: toName })?.owner?.agentId;
            } catch {
              toAgentId = undefined;
            }
          }
        }
        return Boolean(toAgentId && isDeviceResourceAllowedSync(dp, "agent", toAgentId));
      }
      return (
        (caller.agentId && data.toAgentId === caller.agentId)
        || (caller.name && data.toName === caller.name)
      );
    }
    if (topic === "evt.identity.lifecycle") {
      if (isHumanAdmin) return true;
      const agentId = stringField(data.agentId);
      return Boolean(agentId && this.#nowStore.canObserveSync(caller, { agentId }));
    }
    if (topic === "evt.thread.membership") {
      if (isHumanAdmin) return true;
      return this.#nowStore.canObserveThreadHeadSync(caller, {
        scope: data.topic ? "topic" : "thread",
        threadId: stringField(data.threadId),
        threadName: stringField(data.name ?? data.threadName),
      });
    }
    if (topic === "evt.grant.audit") {
      if (isHumanAdmin) return true;
      const agentId = stringField(data.agentId);
      return Boolean(agentId && this.#nowStore.canObserveSync(caller, { agentId }));
    }
    return false;
  }

  async #subscribeDurableTopic(topic, streamEpoch, afterSeq) {
    const caller = await this.#resolveSocketCaller();
    if (this.#closed) return;
    if (!caller) {
      sendJson(this.#socket, { t: "subscribe.err", topic, error: "agent access authentication required" });
      return;
    }
    if (typeof this.#deps.canonicalDb !== "function") {
      sendJson(this.#socket, { t: "subscribe.err", topic, error: "durable event store is unavailable" });
      return;
    }

    this.#stopTopic(topic, false);
    const state = {
      topic,
      cursor: afterSeq,
      active: true,
      ephemeral: false,
      daemonUnsubscribe: undefined,
    };
    this.#topics.set(topic, state);

    const cleanupIfCurrent = () => {
      state.active = false;
      state.daemonUnsubscribe?.();
      state.daemonUnsubscribe = undefined;
      if (this.#topics.get(topic) === state) {
        this.#topics.delete(topic);
      }
    };

    const resolveActiveCaller = async () => {
      if (this.#deps.caller) return this.#deps.caller;
      if (!this.#cachedCaller || (this.#nowStore && this.#cachedCallerAuthRev !== this.#nowStore.authRevision)) {
        return this.#resolveSocketCaller();
      }
      return this.#cachedCaller ?? caller;
    };

    const pageSize = this.#deps.durableCatchupPageSize;
    let resolvedDb = null;
    let currentEpoch = streamEpoch;
    let ackSent = false;
    let catchupDone = false;
    let reading = false;
    let needsAnotherRead = false;

    const drainFromStore = async () => {
      if (reading) {
        needsAnotherRead = true;
        return;
      }
      reading = true;
      try {
        do {
          needsAnotherRead = false;
          if (!state.active || this.#closed) {
            cleanupIfCurrent();
            return;
          }

          const db = resolvedDb ?? (resolvedDb = await this.#deps.canonicalDb());
          if (!state.active || this.#closed) {
            cleanupIfCurrent();
            return;
          }

          while (true) {
            if (!state.active || this.#closed) {
              cleanupIfCurrent();
              return;
            }
            const readAfterSeq = state.cursor;
            const read = await readDurablePageCoalesced(db, {
              topic,
              streamEpoch: currentEpoch,
              afterSeq: readAfterSeq,
              ...(pageSize !== undefined ? { limit: pageSize } : {}),
            });
            if (!state.active || this.#closed) {
              cleanupIfCurrent();
              return;
            }
            currentEpoch = read.durableEpoch;

            if (!ackSent) {
              ackSent = true;
              sendJson(this.#socket, {
                t: "subscribe.ack",
                topic,
                streamEpoch: read.durableEpoch,
                afterSeq,
                resumed: !read.gap && (streamEpoch !== null || afterSeq > 0),
              });
            }

            if (read.gap) {
              state.cursor = read.currentSeq;
              if (!this.#sendTopicFrame({
                t: "subscribe.gap",
                topic,
                streamEpoch: read.durableEpoch,
                afterSeq: readAfterSeq,
                currentSeq: read.currentSeq,
                reason: read.gap,
                ...(read.firstRetainedSeq !== undefined ? { firstRetainedSeq: read.firstRetainedSeq } : {}),
              })) {
                cleanupIfCurrent();
                return;
              }
              break;
            }

            for (const row of read.events) {
              if (!state.active || this.#closed) {
                cleanupIfCurrent();
                return;
              }
              const activeCaller = await resolveActiveCaller();
              if (!state.active || this.#closed || !activeCaller) {
                cleanupIfCurrent();
                return;
              }
              if (this.#canObserveDurableEvent(activeCaller, topic, row.payload)) {
                if (!this.#sendTopicFrame({
                  t: "topic.event",
                  topic,
                  streamEpoch: read.durableEpoch,
                  seq: row.seq,
                  eventId: row.eventId,
                  kind: row.kind,
                  occurredAt: row.occurredAt,
                  data: row.payload,
                })) {
                  cleanupIfCurrent();
                  return;
                }
              }
              if (row.seq > state.cursor) {
                state.cursor = row.seq;
              }
            }

            if (!read.hasMore) {
              if (read.currentSeq > state.cursor) {
                state.cursor = read.currentSeq;
              }
              break;
            }
          }

          if (!catchupDone) {
            catchupDone = true;
            if (!this.#sendTopicFrame({
              t: "catchup.end",
              topic,
              streamEpoch: currentEpoch ?? "",
              seq: state.cursor,
            })) {
              cleanupIfCurrent();
              return;
            }
          }
        } while (needsAnotherRead && state.active && !this.#closed);
      } catch (error) {
        cleanupIfCurrent();
        if (this.#closed) return;
        sendJson(this.#socket, { t: "subscribe.err", topic, error: messageForError(error) });
      } finally {
        reading = false;
      }
    };

    state.daemonUnsubscribe = subscribeDurableEventsCommitted((notice) => {
      if (!state.active || this.#closed || notice?.topic !== topic) return;
      if (reading) {
        needsAnotherRead = true;
        return;
      }
      void drainFromStore();
    });

    await drainFromStore();
  }

  #sendEvent(state, event) {
    const payload = JSON.stringify({ type: "developer.event", event });
    const bufferedAmount = this.#socket.bufferedAmount ?? 0;
    if (bufferedAmount + Buffer.byteLength(payload, "utf8") > MAX_BUFFERED_AMOUNT) {
      this.#socket.close?.(
        1013,
        `${DEVELOPER_BACKPRESSURE_REASON}${state.cursor}`,
      );
      return false;
    }
    this.#socket.send(payload);
    state.cursor = Number(event.seq);
    return true;
  }

  #toolCallEventFromAgui(frame) {
    if (!frame || typeof frame !== "object") return undefined;
    const type = frame.type;
    if (type !== TOOL_CALL_START && type !== TOOL_CALL_RESULT) return undefined;
    const toolCallId = stringField(frame.toolCallId);
    if (!toolCallId) return undefined;
    const topic = toolCallTopic(this.#sessionName);
    let tool = stringField(frame.toolCallName) ?? stringField(frame.toolName) ?? stringField(frame.name);
    if (tool) {
      this.#rememberToolCallName(toolCallId, tool);
    } else {
      tool = this.#toolCallNames.get(toolCallId) ?? "tool";
    }

    let phase;
    let ok;
    let clearToolName = false;
    if (type === TOOL_CALL_START) {
      phase = "pre";
      ok = true;
    } else {
      const status = stringField(frame.status);
      if (isInProgressToolResult(frame, status)) return undefined;
      phase = "post";
      ok = !isFailedToolStatus(status);
      clearToolName = true;
    }

    const seq = (this.#toolCallSeq.get(topic) ?? 0) + 1;
    this.#toolCallSeq.set(topic, seq);
    const event = {
      kind: "tool_call",
      topic,
      seq,
      ts: Date.now(),
      agent: this.#sessionName,
      tool,
      phase,
      ok,
    };
    if (clearToolName) this.#toolCallNames.delete(toolCallId);
    return event;
  }

  #rememberToolCallName(toolCallId, tool) {
    if (this.#toolCallNames.has(toolCallId)) {
      this.#toolCallNames.delete(toolCallId);
    } else if (this.#toolCallNames.size >= TOOL_CALL_NAME_LIMIT) {
      const oldest = this.#toolCallNames.keys().next().value;
      if (oldest !== undefined) this.#toolCallNames.delete(oldest);
    }
    this.#toolCallNames.set(toolCallId, tool);
  }

  #rowsForTopic(topic) {
    let rows = this.#toolCallRows.get(topic);
    if (!rows) {
      rows = [];
      this.#toolCallRows.set(topic, rows);
    }
    return rows;
  }
}

function normalizeSubscriptionTopic(value) {
  const topic = stringField(value);
  if (!topic) return undefined;
  if (topic.startsWith("sys.") || topic.startsWith("now.") || topic.startsWith("evt.")) return topic;
  return undefined;
}

function sessionNameFromRequest(request) {
  const session = new URL(request.url).searchParams.get("session");
  return stringField(session);
}

function sessionTargetFromRequest(request) {
  const params = new URL(request.url).searchParams;
  return normalizeSessionLookup(
    params.get("session"),
    params.get("agentId"),
  );
}

class SessionLaneBinding {
  #request;
  #pathSessionId;
  #fallbackTarget;
  #expectedNode;
  #nodeError;
  #resolve;
  #settled = false;
  #ready;

  constructor(request) {
    this.#request = request;
    this.#pathSessionId = sessionIdFromPath(request);
    this.#fallbackTarget = sessionLaneTargetFromRequest(request);
    this.isSessionLane = Boolean(this.#pathSessionId || this.#fallbackTarget);
    const { expectedNode, nodeError } = parseSessionRequestNode(request);
    this.#expectedNode = expectedNode;
    this.#nodeError = nodeError;
    this.#ready = this.isSessionLane
      ? new Promise((resolve) => { this.#resolve = resolve; })
      : Promise.resolve({ target: undefined });
  }

  get expectedNode() {
    return this.#expectedNode;
  }

  updateRequest(nextRequest) {
    this.#request = nextRequest;
  }

  get nodeError() {
    return this.#nodeError;
  }

  waitReady() {
    return this.#ready;
  }

  bindResponse(response) {
    if (!this.isSessionLane || this.#settled) return undefined;
    const responseSessionId = stringField(response.headers.get("x-nexus-session-id"));
    const responseNode = stringField(response.headers.get("x-nexus-remote-node"))?.toLowerCase();
    if (this.#nodeError || responseNode !== this.#expectedNode) {
      const error = this.#nodeError ?? "agent-session response node does not match requested namespace";
      this.fail(error);
      throw new Error(error);
    }
    const responseTarget = normalizeSessionLookup(
      response.headers.get("x-nexus-agent-name"),
      response.headers.get("x-nexus-agent-id"),
      responseNode,
    );
    {
      if (!responseSessionId ||
        (this.#pathSessionId && responseSessionId !== this.#pathSessionId) || !responseTarget?.agentId ||
        (this.#fallbackTarget?.expectedSessionId &&
          responseSessionId !== this.#fallbackTarget.expectedSessionId) ||
        (this.#fallbackTarget?.agentId &&
          responseTarget.agentId !== this.#fallbackTarget.agentId) ||
        (this.#fallbackTarget?.node &&
          responseNode !== this.#fallbackTarget.node)
      ) {
        const error = "agent-session response is missing its canonical lane binding";
        this.fail(error);
        throw new Error(error);
      }
    }
    const target = {
      ...responseTarget,
      expectedSessionId: responseSessionId,
      ...(responseNode ? { node: responseNode } : {}),
    };
    if (!target) {
      const error = "agent-session lane target is not materialized";
      this.fail(error);
      throw new Error(error);
    }
    this.#settled = true;
    this.#resolve?.({
      target,
      sessionId: responseSessionId ?? this.#pathSessionId,
      canonical: Boolean(responseTarget),
    });
    return target;
  }

  fail(error) {
    if (!this.isSessionLane || this.#settled) return;
    this.#settled = true;
    this.#resolve?.({ error });
  }

  async targetForFrame(frame, requireIdentity = true) {
    const state = await this.#ready;
    if (state.error) throw new Error(state.error);
    const canonical = state.target;
    if (!canonical) throw new Error("agent-session lane target is not materialized");
    if (requireIdentity) {
      if (
        !stringField(frame?.agentId) ||
        !stringField(frame?.expectedSessionId)
      ) {
        throw new Error(
          "session command requires non-empty agentId and expectedSessionId",
        );
      }
      if (
        frame.agentId !== canonical.agentId ||
        frame.expectedSessionId !== state.sessionId
      ) {
        throw new Error(
          "frame identity does not match the bound agent-session lane",
        );
      }
    }
    if (frame && typeof frame === "object" && "node" in frame) {
      const fn = stringField(frame.node)?.toLowerCase();
      if (fn !== canonical.node) {
        throw new Error("frame node does not match the bound agent-session lane");
      }
    }
    if (frame?.target && typeof frame.target === "object") {
      if (("agentId" in frame.target || "expectedSessionId" in frame.target) &&
        (frame.target.agentId !== canonical.agentId || frame.target.expectedSessionId !== state.sessionId)) {
        throw new Error("frame target identity must be complete and match the bound agent-session lane");
      }
      if ("node" in frame.target) {
        const tn = stringField(frame.target.node)?.toLowerCase();
        if (tn !== canonical.node) {
          throw new Error("frame target node does not match the bound agent-session lane");
        }
      }
    }
    const explicit = normalizeSessionLookup(frame?.target);
    if (explicit?.name) {
      const qualifiedNode = parseQualifiedRemoteAddress(explicit.name)?.node ?? undefined;
      if (qualifiedNode !== canonical.node) {
        throw new Error("frame target node does not match the bound agent-session lane");
      }
    }
    if (!explicit) return canonical;
    if (canonical.agentId && explicit.agentId) {
      if (canonical.agentId !== explicit.agentId) {
        throw new Error("frame target does not match the bound agent-session lane");
      }
      return canonical;
    }
    if (explicit.agentId && !canonical.agentId) {
      if (!state.canonical && explicit.name === canonical.name) return explicit;
      throw new Error("frame stable agent id cannot be verified on this session lane");
    }
    if (explicit.name && explicit.name !== canonical.name) {
      throw new Error("frame target does not match the bound agent-session lane");
    }
    return canonical;
  }
}

function parseSessionRequestNode(request) {
  const url = new URL(request.url);
  const params = url.searchParams;
  if (params.getAll("node").length > 1) {
    return { expectedNode: undefined, nodeError: "duplicate node parameter" };
  }
  let explicitNode;
  if (params.has("node")) {
    const raw = (params.get("node") ?? "").trim().toLowerCase();
    if (!raw || !isValidNodeName(raw)) {
      return { expectedNode: undefined, nodeError: `invalid remote node: ${params.get("node") ?? ""}` };
    }
    explicitNode = raw;
  }
  const session = stringField(params.get("session"));
  const qualifiedSession = session ? parseQualifiedRemoteAddress(session) : null;
  if (qualifiedSession && explicitNode && qualifiedSession.node !== explicitNode) {
    return { expectedNode: undefined, nodeError: "session node does not match requested node" };
  }
  return {
    expectedNode: explicitNode ?? qualifiedSession?.node,
    nodeError: undefined,
  };
}

const PEER_NODE_NAME_REGEX = /^[a-z0-9][a-z0-9._-]{0,63}$/;

function isValidNodeName(value) {
  return PEER_NODE_NAME_REGEX.test(value);
}

function parseQualifiedRemoteAddress(value) {
  const trimmed = value.trim();
  const at = trimmed.lastIndexOf("@");
  if (at <= 0 || at === trimmed.length - 1) return null;
  const name = trimmed.slice(0, at);
  const node = trimmed.slice(at + 1);
  if (!name || name.includes("@") || !isValidNodeName(node)) return null;
  return { name, node };
}

function sessionLaneTargetFromRequest(request) {
  const params = new URL(request.url).searchParams;
  const session = stringField(params.get("session"));
  const agentId = stringField(params.get("agentId"));
  const expectedSessionId = stringField(params.get("expectedSessionId"));
  const node = stringField(params.get("node"))?.toLowerCase();
  if (session)
    return normalizeSessionLookup({
      name: session,
      agentId,
      expectedSessionId,
      node,
    });
  if (!agentId || params.get("thread") || params.get("dm") || params.get("topic")) return undefined;
  return {
    agentId,
    ...(expectedSessionId ? { expectedSessionId } : {}),
    ...(node ? { node } : {}),
  };
}

function sessionIdFromPath(request) {
  const match = /^\/api\/v1\/agent-sessions\/([^/]+)\/events$/.exec(new URL(request.url).pathname);
  if (!match) return undefined;
  try {
    return stringField(decodeURIComponent(match[1]));
  } catch {
    return undefined;
  }
}

function normalizeSessionLookup(value, explicitAgentId, explicitNode) {
  const name = typeof value === "string"
    ? stringField(value)
    : stringField(value?.name);
  const agentId = stringField(explicitAgentId) ?? stringField(value?.agentId);
  const expectedSessionId = stringField(value?.expectedSessionId);
  const node = (stringField(explicitNode) ?? stringField(value?.node))?.toLowerCase();
  if (!name && !agentId) return undefined;
  return {
    ...(name ? { name } : {}),
    ...(agentId ? { agentId } : {}),
    ...(expectedSessionId ? { expectedSessionId } : {}),
    ...(node ? { node } : {}),
  };
}

function sessionTargetLabel(target) {
  return target.name ?? target.agentId;
}

function sessionTargetWireValue(target) {
  return target.agentId ? target : target.name;
}

function sessionTargetRequestBody(target) {
  return {
    ...(target.name ? { name: target.name } : {}),
    ...(target.agentId ? { agentId: target.agentId } : {}),
    ...(target.expectedSessionId
      ? { expectedSessionId: target.expectedSessionId }
      : {}),
    ...(target.node ? { node: target.node } : {}),
  };
}

function assertResponseSession(target, result) {
  if (
    target?.expectedSessionId &&
    result?.sessionId !== target.expectedSessionId
  ) {
    throw new Error(
      "command acknowledgement session mismatch; outcome is unconfirmed",
    );
  }
}

function sessionTargetKey(target) {
  return JSON.stringify([
    target.agentId ?? null,
    target.agentId ? null : target.name,
    target.expectedSessionId ?? null,
  ]);
}

function toolCallTopic(agent) {
  return `${TOOL_CALL_TOPIC_PREFIX}${agent}${TOOL_CALL_TOPIC_SUFFIX}`;
}

function toolCallTopicAgent(topic) {
  if (!topic.startsWith(TOOL_CALL_TOPIC_PREFIX) || !topic.endsWith(TOOL_CALL_TOPIC_SUFFIX)) {
    return undefined;
  }
  const agent = topic.slice(TOOL_CALL_TOPIC_PREFIX.length, -TOOL_CALL_TOPIC_SUFFIX.length);
  return stringField(agent);
}

function transcriptTopicSessionId(topic) {
  if (!topic.startsWith(TRANSCRIPT_TOPIC_PREFIX) || !topic.endsWith(TRANSCRIPT_TOPIC_SUFFIX)) {
    return undefined;
  }
  const sessionId = topic.slice(TRANSCRIPT_TOPIC_PREFIX.length, -TRANSCRIPT_TOPIC_SUFFIX.length);
  return stringField(sessionId);
}

function isTerminalToolStatus(status) {
  if (typeof status !== "string") return false;
  const normalized = status.trim().toLowerCase();
  return (
    normalized === "completed" ||
    normalized === "done" ||
    normalized === "success" ||
    normalized === "failed" ||
    normalized === "error" ||
    normalized === "cancelled" ||
    normalized === "canceled"
  );
}

function isInProgressToolResult(frame, status) {
  if (isTerminalToolStatus(status)) return false;
  return ( frame.append === true || status === "in_progress" || status === "running"
  );
}

function isFailedToolStatus(status) {
  return ( status === "failed" || status === "error" || status === "cancelled" || status === "canceled"
  );
}

function nonNegativeInteger(value) {
  if (value === undefined || value === null) return 0;
  const number = typeof value === "string" && value.trim() ? Number(value) : value;
  if (!Number.isInteger(number) || number < 0) return undefined;
  return number;
}

// Pre-command-surface WS clients (the Lens nexus plugin's observe socket) send bare
// `{t:"input", text, agentId?}` frames with no mode/target — the socket's own query
// (?session= / ?thread= / ?dm= / ?topic=) already carries the intent. Default those
// legacy frames from the connection scope instead of rejecting them.
function withSocketScopedInputDefaults(frame, request) {
  if (frame.mode) return frame;
  const params = new URL(request.url).searchParams;
  const session = params.get("session");
  const queryAgentId = stringField(params.get("agentId"));
  const thread = params.get("thread");
  const dm = params.get("dm");
  const topic = params.get("topic");
  const idOnlySession = queryAgentId && !session && !thread && !dm && !topic;
  if (session || idOnlySession) {
    if (frame.target) return { ...frame, mode: "session" };
    const agentId = stringField(frame.agentId) ?? queryAgentId;
    return {
      ...frame,
      mode: "session",
      target: agentId
        ? { ...(session ? { name: session } : {}), agentId }
        : session,
    };
  }
  if (frame.target) return { ...frame, mode: "bus" };
  if (thread) return { ...frame, mode: "bus", target: { verb: "post", thread } };
  if (queryAgentId) {
    return {
      ...frame,
      mode: "bus",
      target: { verb: "dm", agentId: queryAgentId, ...(dm ? { name: dm } : {}) },
    };
  }
  if (dm) return { ...frame, mode: "bus", target: { verb: "dm", name: dm } };
  if (topic) return { ...frame, mode: "bus", target: { verb: "publish", topic } };
  return frame;
}

// Steering is an explicit Agent Session operation, never a Message Post send. A session-scoped
// socket supplies the same target default as legacy input frames while keeping normal input on
// its existing prompt/bus routing paths.
function withSocketScopedSteerDefaults(frame, request) {
  if (frame.target) return frame;
  const params = new URL(request.url).searchParams;
  const session = params.get("session");
  const agentId = stringField(frame.agentId) ?? stringField(params.get("agentId"));
  if (!session && !agentId) return frame;
  return {
    ...frame,
    target: agentId
      ? { ...(session ? { name: session } : {}), agentId }
      : session,
  };
}

function normalizeSteerFrame(frame) {
  rejectUnsupportedIntent(frame);
  const text = stringField(frame.text);
  if (!text) throw new Error("steer.text is required");
  return {
    target: normalizeSessionTarget(frame.target),
    text,
    clientMessageId: stringField(frame.clientMessageId),
  };
}

function rejectUnsupportedIntent(frame) {
  for (const option of ["delivery", "modelSelection"]) {
    if (frame[option] != null)
      throw new Error(`${option} is not supported by this session endpoint`);
  }
}

function normalizeInputFrame(frame) {
  const mode = frame.mode === "bus" ? "bus" : frame.mode === "session" ? "session" : undefined;
  const text = stringField(frame.text);
  if (!mode) throw new Error("input.mode must be session or bus");
  if (!text) throw new Error("input.text is required");
  let metadata;
  if (frame.metadata !== undefined) {
    if (!frame.metadata || typeof frame.metadata !== "object" || Array.isArray(frame.metadata)) {
      throw new Error("input.metadata must be a JSON object");
    }
    metadata = frame.metadata;
  }
  if (mode === "session") {
    rejectUnsupportedIntent(frame);
    if (frame.retry !== undefined && typeof frame.retry !== "boolean") {
      throw new Error("input.retry must be a boolean");
    }
    const target = normalizeSessionTarget(frame.target);
    return {
      mode,
      target,
      text,
      clientMessageId: stringField(frame.clientMessageId),
      ...(frame.retry === true ? { retry: true } : {}),
      ...(metadata ? { metadata } : {}),
    };
  }
  return {
    mode,
    target: normalizeBusTarget(frame.target),
    text,
    clientMessageId: stringField(frame.clientMessageId),
    ...(metadata ? { metadata } : {}),
  };
}

function normalizeSessionTarget(target) {
  if (typeof target === "string" && target.trim()) return target.trim();
  if (target && typeof target === "object") {
    const name = stringField(target.name);
    const agentId = stringField(target.agentId);
    if (name || agentId) {
      return {
        ...(name ? { name } : {}),
        ...(agentId ? { agentId } : {}),
        ...(target.expectedSessionId
          ? { expectedSessionId: target.expectedSessionId }
          : {}),
      };
    }
  }
  throw new Error("session input target must be a name or {name,agentId}");
}

function normalizeBusTarget(target) {
  if (typeof target === "string" && target.trim()) {
    return { verb: "post", thread: target.trim() };
  }
  if (!target || typeof target !== "object") {
    throw new Error("bus input target must be a SendTarget");
  }
  switch (target.verb) {
    case "post": {
      const thread = stringField(target.thread);
      if (!thread) break;
      return { verb: "post", thread };
    }
    case "dm": {
      const name = stringField(target.name);
      const agentId = stringField(target.agentId);
      if (!name && !agentId) break;
      return {
        verb: "dm",
        ...(name ? { name } : {}),
        ...(agentId ? { agentId } : {}),
      };
    }
    case "publish": {
      const topic = stringField(target.topic);
      if (!topic) break;
      return { verb: "publish", topic };
    }
    case "reply":
      return { verb: "reply" };
    default:
      break;
  }
  throw new Error("bus input target must be a valid SendTarget");
}

function defaultSessionInput(deps) {
  return async (input, request) => {
    const target = typeof input.target === "string" ? { name: input.target } : input.target;
    return routeThroughFetchHandler(
      deps,
      requestWithJson(request, "/api/conversation/prompt", {
        name: target.name ?? target.agentId,
        ...(target.agentId ? { agentId: target.agentId } : {}),
        ...(target.expectedSessionId
          ? { expectedSessionId: target.expectedSessionId }
          : {}),
        ...(target.node ? { node: target.node } : {}),
        text: input.text,
        ...(input.clientMessageId ? { clientMessageId: input.clientMessageId } : {}),
        ...(input.retry === true ? { retry: true } : {}),
        ...(input.metadata ? { metadata: input.metadata } : {}),
      }),
    );
  };
}

function defaultBusInput(deps) {
  return async (input, request) => {
    return routeThroughFetchHandler(
      deps,
      requestWithJson(
        request,
        "/api/v1/messages",
        {
          to: input.target,
          body: input.text,
          ...(input.clientMessageId ? { idempotencyKey: input.clientMessageId } : {}),
          ...(input.metadata ? { metadata: input.metadata } : {}),
        },
        input.clientMessageId,
      ),
    );
  };
}

function defaultSteerInput(deps) {
  return async (input, request) => {
    const target = typeof input.target === "string" ? { name: input.target } : input.target;
    return routeThroughFetchHandler(
      deps,
      requestWithJson(request, "/api/conversation/steer", {
        name: target.name ?? target.agentId,
        ...(target.agentId ? { agentId: target.agentId } : {}),
        ...(target.expectedSessionId
          ? { expectedSessionId: target.expectedSessionId }
          : {}),
        ...(target.node ? { node: target.node } : {}),
        text: input.text,
        ...(input.clientMessageId ? { clientMessageId: input.clientMessageId } : {}),
        ...(input.retry === true ? { retry: true } : {}),
        ...(input.metadata ? { metadata: input.metadata } : {}),
      }),
    );
  };
}

function defaultInterruptInput(deps) {
  return async (input, request) => {
    const target = typeof input.target === "string" ? { name: input.target } : input.target;
    return routeThroughFetchHandler(
      deps,
      requestWithJson(request, "/api/conversation/interrupt", {
        name: target.name ?? target.agentId,
        ...(target.agentId ? { agentId: target.agentId } : {}),
        ...(target.expectedSessionId
          ? { expectedSessionId: target.expectedSessionId }
          : {}),
        ...(target.node ? { node: target.node } : {}),
        clientMessageId: input.clientMessageId,
      }),
    );
  };
}

function requestWithJson(parent, path, body, idempotencyKey, method = "POST") {
  const url = new URL(parent.url);
  url.pathname = path;
  url.search = "";
  const headers = new Headers(parent.headers);
  headers.set("content-type", "application/json");
  if (idempotencyKey) headers.set("idempotency-key", idempotencyKey);
  const proven = LOCAL_SOCKET_IDENTITY.get(parent)?.current();
  if (proven) {
    // Never replay the connect-time credential: it may have rotated since the socket opened.
    for (const name of ["authorization", "cookie", LOCAL_IPC_TOKEN_HEADER, LOCAL_CLIENT_KEY_HEADER, HUB_GRANT_PROOF_HEADER]) {
      headers.delete(name);
    }
  }
  const request = deriveSocketRequest(parent, url, {
    method,
    headers,
    body: JSON.stringify(body),
  });
  return proven ? bindProvenSocketCaller(request, proven) : request;
}

/**
 * Rules: Stop (and every other frame) from the local Lens on this machine never depends on a
 * credential that can go stale. A session socket opened over a direct loopback TCP connection (no
 * proxy, no tunnel, no device session) by a local human admin operator acts, for its frames, as the
 * identity proven when it opened. On an auth revision change it proves again with its connect-time
 * credential and closes if that no longer proves, so the client reconnects with a current one.
 * Every other socket keeps re-authenticating its connect-time credential on each frame.
 */
const LOCAL_SOCKET_IDENTITY = new WeakMap();

function proveLocalSocketIdentity(request, deps, closeSocket) {
  const locality = deps.socketLocality;
  if (!locality || locality.forwarded || !isLoopbackSocketAddress(locality.remoteAddress)) return undefined;
  if (!isDirectLoopbackRequest(request, { remoteAddress: locality.remoteAddress })) return undefined;
  const authMode = deps.authMode ?? webAuthModeFromEnv(process.env);
  // Never replace a human-cookie socket with a proven local identity unless its
  // handshake carried valid browser CSRF proof; stripping the cookie otherwise
  // lets loopback cross-site WebSockets bypass browserMutationCsrfFailure.
  if (
    browserMutationCsrfFailure(
      new Request(request.url, { method: "POST", headers: request.headers }),
      { enforce: !isLocalOperatorWebAuthMode(authMode) },
    )
  ) {
    return undefined;
  }
  const storeOf = deps.canonicalDb;
  if (typeof storeOf !== "function") return undefined;
  const identityDeps = {
    db: async () => {
      const db = await storeOf();
      if (!db) throw new Error("gateway store unavailable");
      return db;
    },
    canonicalDb: deps.canonicalDb,
    authMode,
    remoteAddress: locality.remoteAddress,
    ...(typeof deps.now === "function" ? { now: deps.now } : {}),
  };
  const prove = async () => {
    const resolved = await resolveGatewayCaller(request, identityDeps, {
      rejectInvalidExplicit: true,
      requireIdentity: true,
    }).catch(() => undefined);
    const caller = resolved && "caller" in resolved ? resolved.caller : undefined;
    return caller
      && !caller.devicePrincipal
      && caller.access !== "peer"
      && caller.agentId === undefined
      && isAuthorizedLocalTerminalCaller(caller)
      ? caller
      : undefined;
  };
  let current;
  let disposed = false;
  let generation = 0;
  const reprove = (closeIfLost) => {
    const mine = ++generation;
    const had = current;
    current = undefined;
    void prove().then((caller) => {
      if (disposed || mine !== generation) return;
      current = caller;
      if (closeIfLost && had && !caller) closeSocket();
    });
  };
  reprove(false);
  const unsubscribe = deps.nowStore?.subscribeAuthInvalidations?.(() => reprove(true));
  return {
    current: () => current,
    dispose: () => {
      disposed = true;
      current = undefined;
      unsubscribe?.();
    },
  };
}

function nodeUpgradeRequestToFetch(req, publicOrigin) {
  const host = req.headers.host ?? "127.0.0.1";
  const base = new URL(publicOrigin ?? `http://${host}`);
  const url = new URL(req.url ?? "/", base);
  if (url.origin !== base.origin || url.username || url.password || url.hash) throw new Error("invalid upgrade URL");
  const headers = new Headers();
  for (const [key, value] of Object.entries(req.headers)) {
    if (Array.isArray(value)) {
      for (const entry of value) headers.append(key, entry);
    } else if (value !== undefined) {
      headers.set(key, value);
    }
  }
  return new Request(url, { method: "GET", headers });
}

function routeThroughFetchHandler(deps, request) {
  if (typeof deps.fetchHandler !== "function") {
    throw new Error("AG-UI websocket fetch handler is not configured");
  }
  return deps.fetchHandler(request);
}

function sendJson(socket, body) {
  const payload = JSON.stringify(body);
  const outbound = SESSION_OUTBOUND.get(socket);
  if (outbound?.session) {
    if (outbound.stopped) return false;
    const payloadBytes = Buffer.byteLength(payload, "utf8");
    if (
      payloadBytes > MAX_SESSION_CONTROL_FRAME_BYTES
      || (socket.bufferedAmount ?? 0) > MAX_BUFFERED_AMOUNT
    ) {
      closeOutboundBackpressure(outbound);
      return false;
    }
  }
  socket.send(payload);
  return true;
}

async function errorReason(response) {
  try {
    const body = await response.clone().json();
    const error = body?.error;
    if (typeof error === "string") return error;
    if (error && typeof error.message === "string") return error.message;
  } catch {
    // Fall through to status text.
  }
  return response.statusText || `HTTP ${response.status}`;
}

function closeCodeForStatus(status) {
  if (status === 401) return 4401;
  if (status === 403) return 4403;
  return 1011;
}

function messageForError(error) {
  return error instanceof Error ? error.message : String(error);
}

/** Release diagnostic metadata only: never include request bodies, credentials or errors. */
function logStopTiming(fields) {
  try {
    console.info(JSON.stringify({ ...fields, at_ms: Date.now() }));
  } catch {
    // Diagnostic output cannot alter delivery, authority, or websocket cleanup.
  }
}

function stringField(value) {
  return typeof value === "string" && value.trim() ? value.trim() : undefined;
}

function hasTunneledWsCswshViolation(request, expectedOriginSource) {
  const secFetchSite = request.headers.get("sec-fetch-site")?.trim().toLowerCase();
  if (secFetchSite === "cross-site" || secFetchSite === "same-site") {
    return true;
  }
  let expectedOrigin;
  try {
    expectedOrigin = new URL(expectedOriginSource).origin;
  } catch {
    return true;
  }
  if (!expectedOrigin || expectedOrigin === "null") {
    return true;
  }
  const rawOriginHeader = request.headers.get("origin");
  if (rawOriginHeader !== null) {
    let actualOrigin;
    try {
      actualOrigin = new URL(rawOriginHeader.trim()).origin;
    } catch {
      return true;
    }
    return !actualOrigin || actualOrigin === "null" || actualOrigin !== expectedOrigin;
  }
  return parseCookies(request.headers.get("cookie")).has(DEVICE_SESSION_COOKIE_NAME);
}

function writeUpgradeRejection(socket, status, reason) {
  try {
    const response = `HTTP/1.1 ${status} ${reason}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n`;
    // On the blind relay the TLS stream must finish encrypting the denial
    // before we tear down its underlying duplex.
    if (socket.encrypted) {
      socket.write(response, () => socket.destroy());
      return;
    }
    socket.write(response);
  } catch {
    // Ignore write failure on already-closed socket.
  }
  socket.destroy();
}

async function authenticateDeviceWs(request, deviceCred, deps, signal) {
  if (!deviceCred.token) {
    return { ok: false, closeCode: 4401, reason: "invalid device session" };
  }
  if (typeof deps.resolveDevicePrincipal === "function") {
    const res = await deps.resolveDevicePrincipal(request);
    if (res?.kind === "disabled") {
      return { ok: false, closeCode: 4403, reason: "remote_access_disabled" };
    }
    if (res?.kind === "caller") {
      if (isOwnerPasskeyCaller(res.caller)) {
        return { ok: true, ownerSession: res.caller.ownerSession };
      }
      if (res.caller?.devicePrincipal) {
        return { ok: true, principal: res.caller.devicePrincipal };
      }
    }
    return { ok: false, closeCode: 4401, reason: "unauthorized" };
  }
  if (typeof deps.deviceDb === "function") {
    const db = await deps.deviceDb();
    const res = await resolveDeviceCallerFromToken(db, deviceCred.token, {
      now: typeof deps.now === "function" ? deps.now() : undefined,
    });
    if (res.kind === "disabled") {
      return { ok: false, closeCode: 4403, reason: "remote_access_disabled" };
    }
    if (res.kind === "caller") {
      if (isOwnerPasskeyCaller(res.caller)) {
        return { ok: true, ownerSession: res.caller.ownerSession };
      }
      if (res.caller.devicePrincipal) {
        return { ok: true, principal: res.caller.devicePrincipal };
      }
    }
    return { ok: false, closeCode: 4401, reason: "unauthorized" };
  }
  if (typeof deps.fetchHandler === "function") {
    const whoamiUrl = new URL("/api/v1/whoami", request.url);
    const res = await deps.fetchHandler(
      deriveSocketRequest(request, whoamiUrl, { headers: request.headers, signal }),
    );
    if (res.status === 403) {
      const body = await res.json().catch(() => null);
      const code = body?.error?.code === "remote_access_disabled"
        ? "remote_access_disabled"
        : "forbidden";
      return { ok: false, closeCode: 4403, reason: code };
    }
    if (!res.ok) {
      return { ok: false, closeCode: closeCodeForStatus(res.status), reason: "unauthorized" };
    }
    const whoami = await res.json().catch(() => null);
    if (whoami?.role === "owner" || whoami?.access === "owner") {
      const principalId = typeof whoami.principalId === "string" ? whoami.principalId : "";
      const devId = principalId.startsWith("owner:") ? principalId.slice("owner:".length) : "";
      const sid = typeof whoami.sessionId === "string" ? whoami.sessionId : "";
      if (!devId || !sid) {
        return { ok: false, closeCode: 4401, reason: "invalid owner session" };
      }
      return {
        ok: true,
        ownerSession: {
          deviceId: devId,
          sessionId: sid,
          keyEpoch: 1,
          policyRevision: 1,
          expiresAt: Date.now() + 8 * 60 * 60_000,
          idleTimeoutMs: 15 * 60_000,
        },
      };
    }
    const dp = whoami?.devicePrincipal;
    if (!dp || typeof dp.deviceId !== "string" || !dp.deviceId) {
      return { ok: false, closeCode: 4401, reason: "invalid device principal" };
    }
    return {
      ok: true,
      principal: {
        deviceId: dp.deviceId,
        sessionId: typeof dp.sessionId === "string" ? dp.sessionId : "",
        keyEpoch: Number(dp.keyEpoch ?? 1),
        policyRevision: Number(dp.policyRevision ?? 1),
        grantRevision: Number(dp.grantRevision ?? 1),
        scopes: new Set(Array.isArray(dp.scopes) ? dp.scopes : []),
        resources: dp.resources ?? emptyDeviceResources(),
        operateExpiresAt: typeof dp.operateExpiresAt === "number" ? dp.operateExpiresAt : null,
      },
    };
  }
  return { ok: false, closeCode: 4401, reason: "device authentication unavailable" };
}

function extractBearerFromRequest(request) {
  const raw = request?.headers?.get?.("authorization") ?? "";
  const match = /^\s*Bearer\s+(\S+)\s*$/i.exec(raw);
  return match ? match[1] : undefined;
}

function isValidBearerToken(token) {
  return (
    typeof token === "string"
    && token.length > 0
    && token.length <= 4096
    && !/[\u0000-\u0020\u007f-\u009f]/.test(token)
  );
}

function normalizeBearerPrincipal(raw) {
  if (!raw || typeof raw !== "object") return undefined;
  const name = typeof raw.name === "string" ? raw.name.trim() : "";
  if (!name) return undefined;
  return {
    name,
    kind: raw.kind === "agent" ? "agent" : "human",
    tier: typeof raw.tier === "string" ? raw.tier.trim().toLowerCase() : "",
    principalId: typeof raw.principalId === "string" ? raw.principalId.trim() : "",
  };
}

async function resolveBearerPrincipal(request, deps, signal) {
  try {
    if (typeof deps.resolveCaller === "function") {
      return normalizeBearerPrincipal(await deps.resolveCaller(request));
    }
    if (typeof deps.fetchHandler === "function") {
      const res = await deps.fetchHandler(
        deriveSocketRequest(request, new URL("/api/v1/whoami", request.url), {
          method: "GET",
          headers: request.headers,
          signal,
        }),
      );
      if (!res || !res.ok) return undefined;
      return normalizeBearerPrincipal(await res.json().catch(() => null));
    }
  } catch {
    return undefined;
  }
  return undefined;
}

function sameBearerPrincipal(a, b) {
  return (
    a.name === b.name
    && a.kind === b.kind
    && a.tier === b.tier
    && a.principalId === b.principalId
  );
}
