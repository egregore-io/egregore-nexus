// Daemon push relay — carries daemon-origin agent updates and ephemeral developer
// events over the daemon→gateway platform-local push endpoint. The shared
// connection survives daemon replacement by rereading the manifest with bounded
// backoff, discarding socket-local framing bytes, and resubscribing from its latest
// acknowledged cursors.
//
// Plain-JS module (.mjs + .d.mts, same convention as ws.mjs): scripts/gateway-serve.mjs
// imports the WS upgrade stack with plain Node — no TypeScript, no path aliases — so
// everything reachable from ws.mjs at module load must stay plain-Node loadable.
// Types live in daemonPushRelay.d.mts.

import { existsSync } from "node:fs";
import { readFile } from "node:fs/promises";
import { homedir } from "node:os";
import { join } from "node:path";
import { createConnection } from "node:net";
import { gatewayPushEvents } from "./pushEventsBus.mjs";

let sharedConnection;
const RECONNECT_BASE_MS = 100;
const RECONNECT_MAX_MS = 5_000;
// Projection frames that arrive before the Gateway projection service subscribes are held, not
// dropped: the daemon sends one batch and waits for its ACK before sending the next (T-995).
const MAX_HELD_PROJECTION_FRAMES = 1024;
const MAX_HELD_PROJECTION_BYTES = 8 * 1024 * 1024;

export function createDaemonPushAgentSessionRelay(sessionId, deps = {}) {
  return ({ onEvent, onGap = () => {} }) => {
    const connection = deps.connector?.();
    if (!connection) {
      onGap();
      return {
        ready: Promise.resolve(),
        close() {},
      };
    }
    let gapSignaled = false;
    let closed = false;
    let paused = false;
    let cursor = deps.afterId ?? 0;
    let unsubscribe = () => {};
    const signalGap = () => {
      if (gapSignaled) return;
      gapSignaled = true;
      onGap();
    };

    const subscribe = () => {
      if (closed || paused) return;
      unsubscribe = connection.subscribe(
        {
          lane: "agent",
          sessionId,
          afterId: cursor,
        },
        {
          onFrame(frame) {
            const mapped = daemonPushFrameToWsEvent(frame, sessionId);
            if (mapped === "gap") {
              onGap();
              return;
            }
            if (!mapped) return;
            if (onEvent(mapped) === false) {
              paused = true;
              unsubscribe();
              return;
            }
            const rawId = mapped.data?.streamEventId ?? mapped.data?.stream_event_id;
            const id = typeof rawId === "number" ? rawId : Number(rawId);
            if (Number.isFinite(id) && id > 0) cursor = Math.max(cursor, id);
          },
          onError() {
            signalGap();
          },
        },
      );
    };
    subscribe();

    return {
      ready: connection.ready.catch(() => {
        signalGap();
      }),
      pause() {
        if (closed || paused) return;
        paused = true;
        unsubscribe();
      },
      resume() {
        if (closed || !paused) return;
        paused = false;
        subscribe();
      },
      close() {
        closed = true;
        unsubscribe();
      },
    };
  };
}

export function createDaemonPushDeveloperEventSource(sessionId, deps = {}) {
  const connection = (deps.connector ?? sharedDaemonPushConnector)?.();
  if (!connection) return undefined;
  return {
    subscribe(topic, afterSeq, handlers) {
      const unsubscribe = connection.subscribe(
        {
          lane: "developer_event",
          sessionId,
          afterId: afterSeq,
        },
        {
          onFrame(frame) {
            const event = daemonPushFrameToDeveloperEvent(frame, sessionId, topic);
            if (event === "gap") {
              handlers.onGap?.(frame);
              return;
            }
            if (event) handlers.onEvent(event);
          },
          onError(error) {
            handlers.onError?.(error);
          },
        },
      );
      void connection.ready.catch((error) => handlers.onError?.(error));
      return unsubscribe;
    },
  };
}

export function sharedDaemonPushConnector() {
  if (sharedConnection) return sharedConnection;
  sharedConnection = createManifestDaemonPushConnection();
  return sharedConnection;
}

export function closeSharedDaemonPushConnector() {
  sharedConnection?.close();
  sharedConnection = undefined;
}

export function resetSharedDaemonPushConnectorForTests() {
  closeSharedDaemonPushConnector();
}

export function gatewayStreamEndpointManifestPath(env = process.env) {
  const home = env.NEXUS_HOME?.trim() || join(homedir(), ".nexus");
  return join(home, "gateway-stream-endpoint.json");
}

const RAW_LIVE_FRAME_TYPES = new Set([
  "now.live",
  "live.signal",
  "raw.live",
  "identity.upserted",
  "runtime.upserted",
  "runtime.stopped",
  "presence.changed",
  "runtime.supervision.changed",
  "runtime.subagents.changed",
]);

function isBootstrapSnapshotFrame(frame) {
  return (
    frame?.t === "bootstrap.snapshot"
    || frame?.t === "bootstrapSnapshot"
    || frame?.t === "BootstrapSnapshot"
  );
}

function isProjectionOrDurableFrame(frame) {
  return (
    frame?.t === "projection"
    || frame?.t === "projection.gap"
    || frame?.t === "durable.event"
    || frame?.t === "raw.durable"
    || isBootstrapSnapshotFrame(frame)
  );
}

/** A separately owned connection; its subscription cursors never share the live fanout's tail. */
export function createManifestDaemonPushConnection(deps = {}) {
  const manifestPath = gatewayStreamEndpointManifestPath();
  if (!existsSync(manifestPath)) return undefined;
  return new DaemonPushConnection(manifestPath, deps.readManifest, deps);
}

class DaemonPushConnection {
  #socket;
  #buffer = Buffer.alloc(0);
  #connected = false;
  #turnObservationSupported = false;
  #queueEventsSupported = false;
  #rawEventQueueRequested = true;
  #rawEventQueueSupported = false;
  #closed = false;
  #manifest;
  #daemonBootId;
  #manifestPath;
  #readManifest;
  #subscriptions = new Map();
  #projectionHandlers = new Set();
  #rawLiveHandlers = new Set();
  #queueEventHandlers = new Set();
  #heldProjectionFrames = [];
  #heldProjectionBytes = 0;
  #projectionReplayNeeded = false;
  #projectionReleaseQueued = false;
  #hookProvider;
  #hookReadiness;
  #agentHook;
  #agentHookSocket;
  #agentHookTimer;
  #opening = false;
  #renegotiatingSocket;
  #reconnectAttempt = 0;
  #reconnectTimer;
  #paused = false;
  #consumeControl = () => false;

  constructor(manifestPath, readManifest = (path) => readFile(path, "utf8"), deps = {}) {
    this.#manifestPath = manifestPath;
    this.#readManifest = readManifest;
    this.#rawEventQueueRequested = deps.rawEventQueue !== false;
    this.ready = this.#connect().catch((error) => {
      this.#broadcastError(error);
      this.#scheduleReconnect();
      throw error;
    });
  }

  get daemonBootId() {
    return this.#daemonBootId ?? this.#manifest?.daemonBootId;
  }

  get rawEventQueueSupported() {
    return this.#rawEventQueueSupported;
  }

  get queueEventsSupported() {
    return this.#connected && this.#queueEventsSupported;
  }

  get turnObservationSupported() {
    return this.#connected && this.#turnObservationSupported;
  }

  subscribe(subscription, handlers) {
    // Native observation wakes are live hints, never replay/history cursor consumers.
    if (subscription.lane === "turn_observation") subscription = { ...subscription, afterId: 0 };
    const key = subscriptionKey(subscription);
    let entry = this.#subscriptions.get(key);
    const alreadySubscribed = Boolean(entry);
    if (!entry) {
      entry = { subscription, handlers: new Set() };
      this.#subscriptions.set(key, entry);
    }
    entry.handlers.add(handlers);
    if (this.#connected &&
        (subscription.lane !== "turn_observation" || this.#turnObservationSupported) &&
        !(alreadySubscribed && subscription.lane === "turn_observation")) {
      this.#writeFrame({ t: "subscribe", ...subscription });
    }
    return () => {
      entry?.handlers.delete(handlers);
      if (entry && entry.handlers.size === 0) {
        this.#subscriptions.delete(key);
        if (this.#connected &&
            (subscription.lane !== "turn_observation" || this.#turnObservationSupported)) {
          this.#writeFrame({
            t: "unsubscribe",
            lane: subscription.lane,
            sessionId: subscription.sessionId,
          });
        }
      }
    };
  }

  subscribeRawLive(handlers) {
    this.#rawLiveHandlers.add(handlers);
    return () => this.#rawLiveHandlers.delete(handlers);
  }

  subscribeQueueEvents(handlers) {
    this.#queueEventHandlers.add(handlers);
    if (this.#connected && (this.#queueEventsSupported || this.#turnObservationSupported)) {
      const info = {
        queueEventsSupported: this.#queueEventsSupported,
        turnObservationSupported: this.#turnObservationSupported,
      };
      queueMicrotask(() => {
        if (this.#queueEventHandlers.has(handlers)) handlers.onReady?.(info);
      });
    }
    return () => this.#queueEventHandlers.delete(handlers);
  }

  subscribeProjections(handlers) {
    this.#projectionHandlers.add(handlers);
    if (this.#projectionReplayNeeded) {
      // The hold overflowed before anyone subscribed. Never deliver a partial prefix; reconnect so
      // the daemon replays its unacknowledged backlog from the last ACK to this subscriber.
      this.#dropHeldProjections();
      this.resyncProjections();
    } else if (this.#heldProjectionFrames.length > 0) {
      this.#queueProjectionRelease();
    }
    return () => this.#projectionHandlers.delete(handlers);
  }

  #holdProjectionFrame(frame) {
    if (this.#projectionReplayNeeded) return;
    const bytes = Buffer.byteLength(JSON.stringify(frame), "utf8");
    if (this.#heldProjectionFrames.length >= MAX_HELD_PROJECTION_FRAMES
        || this.#heldProjectionBytes + bytes > MAX_HELD_PROJECTION_BYTES) {
      this.#dropHeldProjections();
      this.#projectionReplayNeeded = true;
      // With a subscriber already present, replay now; otherwise the first subscribe does it.
      if (this.#projectionHandlers.size > 0) this.resyncProjections();
      return;
    }
    this.#heldProjectionFrames.push(frame);
    this.#heldProjectionBytes += bytes;
  }

  #queueProjectionRelease() {
    if (this.#projectionReleaseQueued) return;
    this.#projectionReleaseQueued = true;
    // Deliver after subscribeProjections returns, in daemon order. Frames routed meanwhile join
    // the hold behind the earlier ones (see #routeFrame), so ordering is preserved.
    queueMicrotask(() => {
      this.#projectionReleaseQueued = false;
      if (this.#projectionHandlers.size === 0) return;
      const frames = this.#heldProjectionFrames;
      this.#heldProjectionFrames = [];
      this.#heldProjectionBytes = 0;
      for (const frame of frames) {
        for (const handlers of [...this.#projectionHandlers]) handlers.onFrame(frame);
      }
    });
  }

  #dropHeldProjections() {
    this.#heldProjectionFrames = [];
    this.#heldProjectionBytes = 0;
    this.#projectionReplayNeeded = false;
  }

  async ackProjection(ack) {
    if (!this.#connected) throw new Error("daemon projection connection is not ready");
    this.#writeFrame({ t: "projection.ack", ack });
  }

  /** Re-negotiate the authenticated stream so the daemon replays unacked projection backlog. */
  resyncProjections() {
    if (this.#closed) return;
    if (this.#connected) this.#socket?.destroy();
  }

  registerHooks(capabilities, handler) {
    if (!capabilities || typeof capabilities !== "object") {
      throw new Error("hook capabilities are required");
    }
    if (typeof handler !== "function") throw new Error("hook handler is required");
    const registration = { capabilities, handler };
    this.#hookProvider = registration;
    this.#hookReadiness?.resolve();
    void this.ready?.catch(() => {});
    this.ready = new Promise((resolve) => {
      this.#hookReadiness = { registration, resolve };
    });
    if (this.#connected) this.#renegotiate();
    return () => {
      if (this.#hookProvider !== registration) return;
      this.#hookProvider = undefined;
      if (this.#connected) this.#renegotiate();
    };
  }

  registerAgentHook(handler, onError, onReady = () => {}, purpose = "observer") {
    if (this.#closed || this.#agentHook || typeof handler !== "function" || typeof onError !== "function"
      || typeof onReady !== "function") throw new Error("agent_hook_registration_invalid");
    const registration = { handler, onError, onReady, purpose, pending: 0, bytes: 0 };
    this.#agentHook = registration;
    // Re-negotiate the existing authenticated connection. This never subscribes
    // to a session or asks for retained events; the Core owns the identity.
    if (this.#connected) this.#renegotiate();
    return () => {
      if (this.#agentHook !== registration) return;
      this.#agentHook = undefined; this.#agentHookSocket = undefined;
      clearTimeout(this.#agentHookTimer);
      if (this.#connected) this.#renegotiate();
    };
  }

  #renegotiate() {
    if (!this.#socket) return;
    this.#renegotiatingSocket = this.#socket;
    this.#socket.destroy();
  }

  /** Flow control for an independently owned reader; never pause the shared fanout connector. */
  pause() {
    if (this.#closed) return;
    this.#paused = true;
    this.#socket?.pause();
  }

  resume() {
    if (this.#closed || !this.#paused) return;
    this.#paused = false;
    // Finish already-read framing bytes before admitting another socket chunk. A downstream
    // callback may pause us again in the middle of this buffer.
    this.#onData(Buffer.alloc(0));
    if (!this.#paused && !this.#closed) this.#socket?.resume();
  }

  close() {
    this.#closed = true;
    this.#turnObservationSupported = false;
    if (this.#reconnectTimer) clearTimeout(this.#reconnectTimer);
    this.#reconnectTimer = undefined;
    this.#socket?.destroy();
    this.#socket = undefined;
    this.#buffer = Buffer.alloc(0);
    this.#subscriptions.clear();
    this.#projectionHandlers.clear();
    this.#rawLiveHandlers.clear();
    this.#dropHeldProjections();
    this.#hookProvider = undefined;
    this.#hookReadiness?.resolve();
    this.#hookReadiness = undefined;
    this.#agentHook = undefined; this.#agentHookSocket = undefined;
    clearTimeout(this.#agentHookTimer);
  }

  async #connect() {
    if (this.#closed || this.#connected || this.#opening) return;
    this.#opening = true;
    try {
      while (!this.#closed) {
        // The daemon replaces this boot-scoped manifest on every restart. Always reread it instead of
        // retaining the old socket path/token in the long-lived gateway process.
        const nextManifest = JSON.parse(await this.#readManifest(this.#manifestPath));
        if (this.#closed) return;
        const previousBoot = this.#manifest?.daemonBootId;
        if (previousBoot && nextManifest.daemonBootId && previousBoot !== nextManifest.daemonBootId) {
          for (const entry of this.#subscriptions.values()) {
            // Boot-scoped developer rings and the agent store restart at zero.
            entry.subscription.afterId = 0;
          }
        }
        this.#manifest = nextManifest;
        this.#daemonBootId = typeof nextManifest.daemonBootId === "string"
          ? nextManifest.daemonBootId
          : undefined;
        this.#buffer = Buffer.alloc(0);
        const outcome = await this.#openSocket();
        if (outcome === "renegotiated") continue;
        this.#reconnectAttempt = 0;
        return;
      }
    } finally {
      this.#opening = false;
    }
  }

  async #openSocket() {
    if (this.#closed) return "closed";
    this.#turnObservationSupported = false;
    this.#queueEventsSupported = false;
    this.#rawEventQueueSupported = false;
    return new Promise((resolve, reject) => {
      const socket = createConnection({ path: this.#manifest.path });
      this.#socket = socket;
      let opened = false;
      let protocolReady = false;
      let helloHookProvider;
      let helloAgentHook;
      socket.once("connect", () => {
        opened = true;
        this.#connected = true;
        helloHookProvider = this.#hookProvider;
        helloAgentHook = this.#agentHook;
        const hooks = helloHookProvider?.capabilities;
        this.#writeFrame({
          t: "hello",
          version: 1,
          token: this.#manifest.token,
          logSettings: true,
          ...(this.#rawEventQueueRequested ? { rawEventQueue: true } : {}),
          // Older daemons reject unknown lane enums in hello. Optional wake lanes are
          // subscribed only after this socket explicitly advertises support in ready.
          subscriptions: [...this.#subscriptions.values()]
            .filter((entry) => entry.subscription.lane !== "turn_observation")
            .map((entry) => entry.subscription),
          ...(helloAgentHook ? { hooks: {
            ...(hooks ?? {}),
            protocolVersion: 1,
            generation: hooks?.generation ?? "agent-hook",
            events: [...new Set([...(hooks?.events ?? []), "agent.output",
              ...(helloAgentHook.purpose === "observer"
                ? ["agent.output.observeOnly"]
                : helloAgentHook.purpose === "probe"
                  ? ["agent.output.observeOnly", "agent.output.probeOwner"]
                  : [])])],
          } } : hooks ? { hooks } : {}),
        });
      });
      socket.once("error", (error) => {
        if (!protocolReady) reject(error);
      });
      socket.on("data", (chunk) => this.#onData(chunk, (frame) => {
        if (frame?.t === "ready") {
          if (typeof frame.daemonBootId !== "string" || !frame.daemonBootId) {
            const error = new Error("daemon push ready frame is missing daemonBootId");
            this.#broadcastError(error);
            reject(error);
            socket.destroy();
            return true;
          }
          this.#daemonBootId = frame.daemonBootId;
          const hadTurnObservation = this.#turnObservationSupported;
          this.#turnObservationSupported = frame.turnObservation === true;
          this.#queueEventsSupported =
            frame.queueEvents === true || frame.queue_events === true;
          this.#rawEventQueueSupported =
            frame.rawEventQueue === true || frame.raw_event_queue === true;
          const readyLogMode = frame.logMode ?? frame.log_mode;
          if (readyLogMode === "errors" || readyLogMode === "everything") {
            gatewayPushEvents.notifyLogSettingsChanged({
              mode: readyLogMode,
              source: "ready",
              channel: "release",
            });
          }
          if (this.#turnObservationSupported && !hadTurnObservation) {
            for (const entry of this.#subscriptions.values()) {
              if (entry.subscription.lane === "turn_observation") {
                this.#writeFrame({ t: "subscribe", ...entry.subscription, afterId: 0 });
              }
            }
          }
          protocolReady = true;
          for (const handlers of [...this.#queueEventHandlers]) {
            handlers.onReady?.({
              queueEventsSupported: this.#queueEventsSupported,
              turnObservationSupported: this.#turnObservationSupported,
            });
          }
          const hookReadiness = this.#hookReadiness;
          if (hookReadiness && hookReadiness.registration === helloHookProvider) {
            hookReadiness.resolve();
            this.#hookReadiness = undefined;
          }
          resolve("ready");
          if (helloAgentHook && this.#agentHook === helloAgentHook) {
            this.#agentHookTimer = setTimeout(() => {
              if (this.#socket === socket && this.#agentHook === helloAgentHook && this.#agentHookSocket !== socket)
                helloAgentHook.onError(new Error("agent_hook_unsupported"));
            }, 1000);
            this.#agentHookTimer.unref?.();
          }
          return true;
        }
        if (frame?.t === "agent.hook.ready") {
          if (!protocolReady || !helloAgentHook || this.#agentHook !== helloAgentHook
            || frame.protocol !== "nexus.agent-hook/v1") {
            helloAgentHook?.onError(new Error("agent_hook_protocol_invalid"));
            socket.destroy(); return true;
          }
          this.#agentHookSocket = socket; clearTimeout(this.#agentHookTimer);
          helloAgentHook.onReady(); return true;
        }
        if (frame?.t === "error" && !protocolReady) {
          const error = Object.assign(
            new Error(frame.message || frame.code || "daemon push handshake rejected"),
            typeof frame.code === "string" ? { code: frame.code } : {},
          );
          if (
            frame.code === "agent_hook_owned_by_daemon"
            && helloAgentHook
            && this.#agentHook === helloAgentHook
          ) {
            // Core daemon owns PACT recording: drop agent.output from hello and immediately
            // renegotiate so the live push relay stays connected instead of error-looping.
            this.#agentHook = undefined;
            this.#agentHookSocket = undefined;
            clearTimeout(this.#agentHookTimer);
            helloAgentHook.onError(error);
            if (!this.#closed) {
              this.#renegotiatingSocket = socket;
              socket.destroy();
              return true;
            }
          }
          this.#broadcastError(error);
          reject(error);
          socket.destroy();
          return true;
        }
        return false;
      }));
      socket.on("error", (error) => {
        if (opened) this.#broadcastError(error);
      });
      socket.on("close", () => {
        if (this.#socket !== socket) return;
        const renegotiating = this.#renegotiatingSocket === socket;
        if (renegotiating) this.#renegotiatingSocket = undefined;
        this.#connected = false;
        this.#turnObservationSupported = false;
        this.#queueEventsSupported = false;
        this.#rawEventQueueSupported = false;
        for (const handlers of [...this.#queueEventHandlers]) {
          handlers.onDisconnected?.();
        }
        this.#agentHookSocket = undefined; clearTimeout(this.#agentHookTimer);
        this.#agentHook?.onError(new Error("agent_hook_disconnected"));
        this.#socket = undefined;
        // Length-prefixed bytes are boot/socket scoped. A partial old frame must never prefix the
        // first frame from the replacement daemon endpoint.
        this.#buffer = Buffer.alloc(0);
        // Held projection frames are socket scoped too: the replacement socket's daemon replays
        // every unacknowledged event, so keeping old copies would only deliver duplicates.
        this.#dropHeldProjections();
        if (!protocolReady) {
          if (renegotiating && !this.#closed) {
            // Transfer readiness ownership to the replacement handshake inside #connect()'s loop
            // so connection.ready stays pending until the replacement socket receives "ready".
            resolve("renegotiated");
            return;
          }
          reject(new Error("daemon push closed before ready"));
        }
        if (opened && !this.#closed) this.#scheduleReconnect();
      });
    });
  }

  #scheduleReconnect() {
    if (this.#closed || this.#connected || this.#reconnectTimer) return;
    if (this.#opening) {
      this.#reconnectTimer = setTimeout(() => {
        this.#reconnectTimer = undefined;
        this.#scheduleReconnect();
      }, 0);
      this.#reconnectTimer.unref?.();
      return;
    }
    const exponent = Math.min(this.#reconnectAttempt, 8);
    const delay = Math.min(RECONNECT_BASE_MS * (2 ** exponent), RECONNECT_MAX_MS);
    this.#reconnectAttempt += 1;
    this.#reconnectTimer = setTimeout(() => {
      this.#reconnectTimer = undefined;
      void this.#connect().catch((error) => {
        this.#broadcastError(error);
        this.#scheduleReconnect();
      });
    }, delay);
    this.#reconnectTimer.unref?.();
  }

  #onData(chunk, consumeControl) {
    if (consumeControl) this.#consumeControl = consumeControl;
    this.#buffer = Buffer.concat([this.#buffer, chunk]);
    while (!this.#paused && !this.#closed && this.#buffer.length >= 4) {
      const len = this.#buffer.readUInt32BE(0);
      if (this.#buffer.length < len + 4) return;
      const payload = this.#buffer.subarray(4, len + 4);
      this.#buffer = this.#buffer.subarray(len + 4);
      let frame;
      try {
        frame = JSON.parse(payload.toString("utf8"));
      } catch (error) {
        this.#broadcastError(error);
        continue;
      }
      if (!this.#consumeControl(frame)) this.#routeFrame(frame);
    }
  }

  #routeFrame(frame) {
    if (!frame || typeof frame !== "object") return;
    if (frame.t === "hook.evaluate") {
      this.#handleHookEvaluation(frame);
      return;
    }
    if (frame.t === "agent.hook") {
      const hook = this.#agentHook; const socket = this.#socket;
      if (!hook || !socket || this.#agentHookSocket !== socket) return;
      const reportError = (error) => {
        if (this.#agentHook !== hook || this.#socket !== socket) return;
        // Consumer diagnostics must not interrupt framing or reject dispatch cleanup.
        try {
          hook.onError(error);
        } catch (diagErr) {
          process.stderr.write(
            `[gateway:relay] agent.hook onError threw: ${diagErr instanceof Error ? diagErr.message : String(diagErr)}\n`,
          );
        }
      };
      const bytes = Buffer.byteLength(JSON.stringify(frame), "utf8");
      if (bytes > 8 * 1024 * 1024 || hook.pending >= 16 || hook.bytes + bytes > 16 * 1024 * 1024) {
        reportError(new Error("agent_hook_backpressure")); return;
      }
      hook.pending++; hook.bytes += bytes;
      const release = () => { hook.pending--; hook.bytes -= bytes; };
      let result;
      try {
        result = hook.handler(frame.event);
      } catch (error) {
        release(); reportError(error); return;
      }
      // A synchronous consumer has finished admission before the next frame in this chunk.
      // Only returned asynchronous work retains the bounded in-flight reservation.
      if (result === undefined) {
        release(); return;
      }
      void Promise.resolve(result).then(release, error => { release(); reportError(error); });
      return;
    }
    if (isProjectionOrDurableFrame(frame)) {
      if (this.#projectionHandlers.size === 0 || this.#heldProjectionFrames.length > 0
          || this.#projectionReplayNeeded) {
        this.#holdProjectionFrame(frame);
        if (this.#projectionHandlers.size > 0 && !this.#projectionReplayNeeded) {
          this.#queueProjectionRelease();
        }
        return;
      }
      for (const handlers of [...this.#projectionHandlers]) handlers.onFrame(frame);
      return;
    }
    if (RAW_LIVE_FRAME_TYPES.has(frame.t)) {
      for (const handlers of [...this.#rawLiveHandlers]) handlers.onFrame?.(frame);
      return;
    }
    if (frame.t === "queue.changed") {
      for (const handlers of [...this.#queueEventHandlers]) {
        handlers.onChanged?.(frame);
      }
      return;
    }
    if (frame.t === "session.model_state") {
      if (typeof frame.sessionId === "string" && frame.sessionId) {
        gatewayPushEvents.notifyDaemonModelState({
          sessionId: frame.sessionId,
          ...(typeof frame.agentId === "string" && frame.agentId ? { agentId: frame.agentId } : {}),
          state: frame.state,
        });
      }
      return;
    }
    if (frame.t === "mcp_hub.changed") {
      const scope = typeof frame.scope === "string" && frame.scope ? frame.scope : "grants";
      const op = typeof frame.op === "string" && frame.op ? frame.op : "changed";
      gatewayPushEvents.notifyMcpHubChanged({
        scope,
        ...(typeof frame.revision === "number" ? { revision: frame.revision } : {}),
        ...(typeof frame.agentId === "string" && frame.agentId ? { agentId: frame.agentId } : {}),
        op,
      });
      return;
    }
    if (frame.t === "plugin.changed") {
      if (typeof frame.plugin === "string" && typeof frame.active === "boolean") {
        gatewayPushEvents.notifyPluginChanged({
          plugin: frame.plugin,
          active: frame.active,
        });
      }
      return;
    }
    if (frame.t === "logs.settings.changed") {
      if (frame.mode === "errors" || frame.mode === "everything") {
        gatewayPushEvents.notifyLogSettingsChanged({
          mode: frame.mode,
          source: typeof frame.source === "string" ? frame.source : "saved",
          channel: typeof frame.channel === "string" ? frame.channel : "release",
        });
      }
      return;
    }
    if (frame.t === "catchup.end") {
      if (!frame.sessionId) return;
      const lane = frame.lane === "turn_observation"
        ? "turn_observation"
        : frame.lane === "developer_event"
          ? "developer_event"
          : frame.lane === "raw"
            ? "raw"
            : "agent";
      if (lane === "turn_observation" && !this.#turnObservationSupported) return;
      const key = subscriptionKey({ lane, sessionId: frame.sessionId });
      const entry = this.#subscriptions.get(key);
      if (!entry) return;
      for (const handlers of [...entry.handlers]) {
        handlers.onCatchupEnd?.(frame);
      }
      return;
    }
    if (
      frame.t !== "agent.update"
      && frame.t !== "raw"
      && frame.t !== "developer.event"
      && frame.t !== "turn.observation"
      && frame.t !== "queue.state"
      && frame.t !== "text.preview"
      && frame.t !== "text.preview.clear"
      && frame.t !== "gap"
    ) return;
    if (frame.t === "turn.observation" || frame.t === "queue.state") {
      for (const handlers of [...this.#rawLiveHandlers]) handlers.onFrame?.(frame);
    }
    if (!frame.sessionId) return;
    const lane = frame.t === "turn.observation" || frame.t === "queue.state" || (frame.t === "gap" && frame.lane === "turn_observation")
      ? "turn_observation"
      : frame.t === "developer.event" || frame.lane === "developer_event"
      ? "developer_event"
      : frame.t === "raw" || frame.lane === "raw"
        ? "raw"
        : "agent";
    if (lane === "turn_observation" && !this.#turnObservationSupported) return;
    const key = subscriptionKey({ lane, sessionId: frame.sessionId });
    const entry = this.#subscriptions.get(key);
    if (!entry) return;
    if (frame.t === "text.preview" || frame.t === "text.preview.clear") {
      // Strictly ephemeral: never advances subscription cursor or participates in replay.
      for (const handlers of [...entry.handlers]) handlers.onFrame(frame);
      return;
    }
    if (frame.t === "agent.update" || frame.t === "raw") {
      const cursor = frame.t === "raw" ? frame.streamRawId : frame.streamEventId;
      if (
        Number.isInteger(cursor)
        && cursor > 0
        && cursor <= (entry.subscription.afterId ?? 0)
      ) return;
    }
    this.#advanceCursor(entry, frame);
    for (const handlers of [...entry.handlers]) handlers.onFrame(frame);
  }

  #handleHookEvaluation(frame) {
    const provider = this.#hookProvider;
    const correlationId = frame.evaluation?.correlationId;
    const request = frame.evaluation?.request;
    if (!provider || typeof correlationId !== "string" || !request || typeof request !== "object") {
      return;
    }
    Promise.resolve()
      .then(() => provider.handler(request))
      .then((result) => {
        if (this.#hookProvider !== provider) return;
        this.#writeFrame({ t: "hook.result", correlationId, result });
      })
      .catch((error) => {
        if (this.#hookProvider !== provider) return;
        this.#writeFrame({
          t: "hook.result",
          correlationId,
          error: {
            code: typeof error?.code === "string" ? error.code : "hook_failed",
            message: error instanceof Error ? error.message : String(error),
            retryable: error?.retryable === true,
          },
        });
      });
  }

  #advanceCursor(entry, frame) {
    if (entry.subscription.lane === "turn_observation") return;
    let cursor;
    if (frame.t === "agent.update") cursor = frame.streamEventId;
    else if (frame.t === "raw") cursor = frame.streamRawId;
    else if (frame.t === "developer.event") cursor = frame.event?.seq;
    if (!Number.isInteger(cursor) || cursor < 0) return;
    entry.subscription.afterId = Math.max(entry.subscription.afterId ?? 0, cursor);
  }

  #writeFrame(frame) {
    if (!this.#socket || !this.#connected) return;
    const payload = Buffer.from(JSON.stringify(frame), "utf8");
    const header = Buffer.alloc(4);
    header.writeUInt32BE(payload.length, 0);
    this.#socket.write(Buffer.concat([header, payload]));
  }

  #broadcastError(error) {
    for (const handlers of this.#projectionHandlers) handlers.onError(error);
    for (const entry of this.#subscriptions.values()) {
      for (const handlers of entry.handlers) handlers.onError(error);
    }
  }
}

function daemonPushFrameToWsEvent(frame, sessionId) {
  if (!frame || typeof frame !== "object") return undefined;
  if (frame.t === "gap" && frame.lane === "agent" && frame.sessionId === sessionId) {
    return "gap";
  }
  if (frame.t !== "agent.update" || frame.sessionId !== sessionId) return undefined;
  if (!frame.kind) return undefined;
  const data = normalizeData(frame.data);
  if (typeof frame.streamEventId === "number") {
    data.streamEventId = frame.streamEventId;
  }
  if (
    typeof frame.createdAt === "number"
    && Number.isFinite(frame.createdAt)
    && frame.createdAt > 0
    && data.createdAt === undefined
    && data.created_at === undefined
  ) {
    data.createdAt = Math.floor(frame.createdAt);
  }
  return {
    type: "agent.update",
    sessionId,
    kind: frame.kind,
    data,
  };
}

function daemonPushFrameToDeveloperEvent(frame, sessionId, topic) {
  if (!frame || typeof frame !== "object") return undefined;
  if (frame.t === "gap" && frame.lane === "developer_event" && frame.sessionId === sessionId) {
    return "gap";
  }
  if (frame.t !== "developer.event" || frame.sessionId !== sessionId) return undefined;
  const event = frame.event;
  if (!event || typeof event !== "object" || event.topic !== topic) return undefined;
  return event;
}

function normalizeData(data) {
  if (data && typeof data === "object" && !Array.isArray(data)) {
    return { ...data };
  }
  return {};
}

function subscriptionKey(subscription) {
  return `${subscription.lane}:${subscription.sessionId}`;
}
