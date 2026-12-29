import type { WsEvent } from "@shared/types";
import {
  sharedDaemonPushConnector,
  type DaemonPushConnection,
} from "../agui/daemonPushRelay.mjs";
import {
  HotCacheConsumerRunner,
  type HotCacheStore,
} from "../recording/hotCacheSqlite";
import {
  BlockingOutboundGate,
  type BlockingGateStatus,
  type BlockingHookRegistration,
} from "../hooks/blockingOutboundGate";
import { setGatewayBlockingGateStatus } from "../hooks/diagnostics";
import type { HookVerdictStore } from "../store/repos/hookVerdicts";
import { recordAgentSessionLiveEventSnapshot } from "../agui/agentSessionProjection";
import type { GatewayStreamDb } from "../store/streamDb";

const FANOUT_HOTCACHE_LANE_PREFIX = "fanout:";
const GATE_HOTCACHE_LANE_PREFIX = "gate:";

export interface TrustedSessionBinding {
  agentId: string;
  sessionId: string;
}

export interface SessionFanoutOutboundGateConfig {
  /** Trusted canonical lookup, resolved before opening the session upstream, never on raw ingest. */
  resolveBinding(sessionId: string): TrustedSessionBinding | Promise<TrustedSessionBinding>;
  store: HotCacheStore;
  hooks: readonly BlockingHookRegistration[];
  verdictStore?: HookVerdictStore;
  consumerId?: string;
  chainTimeoutMs?: number;
  maxPayloadBytes?: number;
  publishDiagnostics?: boolean;
}

export type SessionStreamView = "nexus" | "agui" | "terminal";

export type SessionFanoutFrame =
  | { lane: "agent"; epoch: string; id: number; cursor: string; event: WsEvent }
  | { lane: "terminal"; epoch: string; id: number; cursor: string; chunkBase64: string; encoding: "base64" }
  | { lane: "gap"; epoch: string; id: number; cursor: string; reason: string }
  | {
      lane: "preview";
      kind: "text_preview";
      sessionId: string;
      agentId?: string;
      previewId: string;
      seq: number;
      offset: number;
      delta: string;
      done: boolean;
    }
  | {
      lane: "preview";
      kind: "text_preview_clear";
      sessionId: string;
      agentId?: string;
      previewId: string;
      reason: string;
    };

export interface FanoutSubscriber {
  view: SessionStreamView;
  after?: string;
  /** Pre-opaque compatibility cursor, translated only within the current daemon boot. */
  legacyAfterId?: string;
  /** Explicit opt-in for ephemeral headed-Claude live text previews (`?preview=1`). */
  liveTextPreview?: boolean;
  onFrame(frame: SessionFanoutFrame): boolean | void;
  onError?(error: unknown): void;
}

export interface SessionFanoutSubscription {
  ready: Promise<void>;
  close(): void;
}

export interface SessionUpstream {
  ready: Promise<void>;
  /** Current daemon boot observed from the authenticated push handshake. */
  daemonBootId?(): string | undefined;
  close(): void;
}

export interface SessionCatchupEndInfo {
  lane: "agent" | "terminal";
  epoch: string;
  afterId: number;
  evictedThrough?: number;
}

export type SessionUpstreamFactory = (
  sessionId: string,
  handlers: {
    onFrame(frame: SessionFanoutFrame): void;
    onError(error: unknown): void;
    onCatchupEnd?(info: SessionCatchupEndInfo): void;
  },
) => SessionUpstream;

interface SessionState {
  upstream: SessionUpstream;
  ring: SessionFanoutFrame[];
  subscribers: Set<SubscriberState>;
  droppedThrough: Map<string, number>;
  catchupComplete: Set<string>;
  daemonBootId?: string;
  binding?: TrustedSessionBinding;
}

export interface SessionCursor {
  daemonBootId: string;
  id: number;
}

interface SubscriberState {
  subscriber: FanoutSubscriber;
  cursor?: SessionCursor;
  resumeFloor?: SessionCursor;
  initialized: boolean;
  closed: boolean;
}

interface ActiveOutboundGate {
  store: HotCacheStore;
  gate: BlockingOutboundGate;
  publishDiagnostics: boolean;
  resolveBinding: SessionFanoutOutboundGateConfig["resolveBinding"];
  phase: "starting" | "ready" | "failed" | "closing";
  ready: Promise<void>;
}

/** One bounded, process-wide semantic fanout per agent session. */
export class SessionFanoutHub {
  private readonly sessions = new Map<string, SessionState>();
  private hotCache?: { store: HotCacheStore; consumer: HotCacheConsumerRunner };
  private outboundGate?: ActiveOutboundGate;
  private outboundPolicyConfigured = false;
  private streamDb?: GatewayStreamDb;

  constructor(
    private readonly upstream: SessionUpstreamFactory = daemonSessionUpstream,
    private readonly ringLimit = 512,
    options: { streamDb?: GatewayStreamDb } = {},
  ) {
    this.streamDb = options.streamDb;
  }

  /** Configure an explicit `GatewayStreamDb` for single-writer upstream turn snapshot persistence. */
  setStreamDb(streamDb?: GatewayStreamDb): void {
    this.streamDb = streamDb;
  }

  /**
   * Attach a shared HotCacheStore so agent outbound frames land raw-first in SQLite
   * and wake a non-blocking (`blocking: false`) HotCacheConsumerRunner in <1 ms via EventEmitter.
   */
  async attachHotCache(store: HotCacheStore, options: { consumerId?: string } = {}): Promise<void> {
    await this.detachHotCache();
    const consumer = new HotCacheConsumerRunner({
      store,
      spec: {
        id: options.consumerId ?? "outbound-push",
        blocking: false,
        lanes: (laneKey) => laneKey.startsWith(FANOUT_HOTCACHE_LANE_PREFIX),
      },
      flushIntervalMs: 0,
      onBatch: async ({ rows }) => {
        for (const row of rows) {
          const sessionId = row.laneKey.slice(FANOUT_HOTCACHE_LANE_PREFIX.length);
          let frame: SessionFanoutFrame;
          try {
            frame = JSON.parse(row.payload.toString("utf8")) as SessionFanoutFrame;
          } catch {
            continue;
          }
          if (!this.outboundPolicyConfigured) this.commitFrame(sessionId, frame);
        }
      },
    });
    await consumer.start();
    this.hotCache = { store, consumer };
  }

  async detachHotCache(): Promise<void> {
    const active = this.hotCache;
    if (!active) return;
    this.hotCache = undefined;
    await active.consumer.stop();
  }

  async drainHotCache(): Promise<void> {
    await this.hotCache?.consumer.drain();
  }

  /**
   * Attach a HotCacheStore-backed per-lane `blocking: true` outbound hook gate
   * ahead of client push delivery on this fanout hub.
   */
  /** Reserve configured policy before async config/startup work; only a fresh unconfigured hub bypasses it. */
  requireOutboundGate(): void {
    if (!this.outboundPolicyConfigured) {
      for (const state of this.sessions.values()) {
        state.ring = [];
        state.droppedThrough.clear();
        state.catchupComplete.clear();
      }
    }
    this.outboundPolicyConfigured = true;
  }

  async attachOutboundGate(config: SessionFanoutOutboundGateConfig): Promise<void> {
    this.requireOutboundGate();
    const previous = this.outboundGate;
    if (previous) {
      previous.phase = "closing";
      await previous.gate.close();
    }
    const gate = new BlockingOutboundGate({
      store: config.store,
      lanes: (laneKey) => laneKey.startsWith(GATE_HOTCACHE_LANE_PREFIX),
      hooks: config.hooks,
      ...(config.verdictStore ? { verdictStore: config.verdictStore } : {}),
      ...(config.consumerId ? { consumerId: config.consumerId } : {}),
      ...(config.chainTimeoutMs !== undefined ? { chainTimeoutMs: config.chainTimeoutMs } : {}),
      ...(config.maxPayloadBytes !== undefined ? { maxPayloadBytes: config.maxPayloadBytes } : {}),
      onDeliver: (delivered) => {
        const frame = durableAgentFrame(delivered.payload, delivered.sessionId);
        if (!frame || !delivered.sessionId) throw new Error("outbound_gate_invalid_frame");
        if (!this.sessions.has(delivered.sessionId)) throw new Error("outbound_gate_session_unavailable");
        // The gate validates immutable nested frame identity against the durable raw row.
        this.commitFrame(delivered.sessionId, frame);
      },
      onBlocked: (notice) => {
        const frame = durableAgentFrame(notice.originalPayload, notice.sessionId);
        if (!frame || !notice.sessionId) throw new Error("outbound_gate_invalid_frame");
        if (!this.sessions.has(notice.sessionId)) throw new Error("outbound_gate_session_unavailable");
        this.commitFrame(notice.sessionId, {
          lane: "agent",
          epoch: frame.epoch,
          id: frame.id,
          cursor: frame.cursor,
          event: {
            type: "agent.update",
            sessionId: notice.sessionId,
            kind: "hook_blocked",
            data: {
              hookId: notice.hookId,
              reason: notice.reason,
              timedOut: notice.timedOut,
              seq: notice.seq,
              invocationId: notice.invocationId,
              streamEventId: frame.id,
            },
          } as unknown as WsEvent,
        });
      },
    });
    const publishDiagnostics = config.publishDiagnostics ?? (this === sessionFanout);
    const active: ActiveOutboundGate = {
      store: config.store, gate, publishDiagnostics, resolveBinding: config.resolveBinding,
      phase: "starting", ready: Promise.resolve(),
    };
    this.outboundGate = active;
    for (const state of this.sessions.values()) state.binding = undefined;
    active.ready = gate.start().then(async () => {
      await Promise.all([...this.sessions].map(async ([sessionId, state]) => {
        try {
          const binding = await active.resolveBinding(sessionId);
          assertTrustedBinding(binding, sessionId);
          if (this.outboundGate === active && this.sessions.get(sessionId) === state) {
            state.binding = { agentId: binding.agentId, sessionId };
          }
        } catch (error) {
          for (const tracked of state.subscribers) tracked.subscriber.onError?.(error);
        }
      }));
      if (active.phase === "starting") active.phase = "ready";
    }).catch((error) => {
      if (active.phase !== "closing") active.phase = "failed";
      throw error;
    });
    if (publishDiagnostics) setGatewayBlockingGateStatus(() => ({
      ...gate.status(),
      ...(active.phase !== "ready" || active.store.isClosed ? { status: "degraded" as const } : {}),
    }));
    await active.ready;
  }

  async detachOutboundGate(): Promise<void> {
    const active = this.outboundGate;
    if (!active) return;
    // Retain configured state throughout and after close. Detach is not authorization to bypass policy.
    active.phase = "closing";
    await active.ready.catch(() => undefined);
    await active.gate.close();
  }

  async drainOutboundGate(): Promise<void> {
    await this.outboundGate?.gate.drain();
  }

  outboundGateStatus(): BlockingGateStatus | undefined {
    const active = this.outboundGate;
    if (!active) return undefined;
    return {
      ...active.gate.status(),
      ...(active.phase !== "ready" || active.store.isClosed ? { status: "degraded" as const } : {}),
    };
  }

  subscribe(sessionId: string, subscriber: FanoutSubscriber): SessionFanoutSubscription {
    const state = this.sessions.get(sessionId) ?? this.openSession(sessionId);
    const tracked: SubscriberState = {
      subscriber,
      initialized: false,
      closed: false,
    };
    state.subscribers.add(tracked);
    const ready = state.upstream.ready.then(() => {
      if (tracked.closed) return;
      state.daemonBootId = state.upstream.daemonBootId?.() ?? state.daemonBootId;
      replay(state, tracked);
      tracked.initialized = true;
    }).catch((error) => {
      subscriber.onError?.(error);
      throw error;
    });
    return {
      ready,
      close: () => {
        tracked.closed = true;
        state.subscribers.delete(tracked);
        if (state.subscribers.size === 0) {
          state.upstream.close();
          this.sessions.delete(sessionId);
        }
      },
    };
  }

  upstreamCount(): number {
    return this.sessions.size;
  }

  stopIntake(): void {
    for (const state of this.sessions.values()) state.upstream.close();
  }

  close(): void {
    this.stopIntake();
    this.sessions.clear();
    void this.detachHotCache().catch(() => undefined);
    void this.detachOutboundGate().catch(() => undefined);
  }

  private commitFrame(sessionId: string, frame: SessionFanoutFrame): void {
    const state = this.sessions.get(sessionId);
    if (!state) return;
    if (frame.lane === "preview") {
      // Strictly ephemeral: never touch boot epoch, replay ring, snapshot persistence, or subscriber cursors.
      for (const tracked of [...state.subscribers]) {
        if (!tracked.initialized || tracked.closed) continue;
        if (tracked.subscriber.view !== "agui" || tracked.subscriber.liveTextPreview !== true) continue;
        deliverToSubscriber(state, tracked, frame);
      }
      return;
    }
    if (state.daemonBootId && state.daemonBootId !== frame.epoch) {
      state.droppedThrough.clear();
      state.catchupComplete.clear();
    }
    state.daemonBootId = frame.epoch;
    // Persist coalesced turn snapshots ONCE upstream of fanout (never per viewer),
    // covering both canonical `/api/v1/agent-sessions/:id/events` and noncanonical paths.
    if (frame.lane === "agent") {
      recordAgentSessionLiveEventSnapshot(sessionId, frame.event, {
        streamDb: this.streamDb,
        agentId: state.binding?.agentId ?? null,
        daemonEpoch: frame.epoch,
        seq: frame.id,
      });
    }
    state.ring.push(frame);
    if (state.ring.length > this.ringLimit) {
      const dropped = state.ring.splice(0, state.ring.length - this.ringLimit);
      for (const old of dropped) recordDropped(state, old);
    }
    for (const tracked of [...state.subscribers]) {
      if (!tracked.initialized || tracked.closed) continue;
      deliverLive(state, tracked, frame);
    }
  }

  private recordCatchupEnd(sessionId: string, info: SessionCatchupEndInfo): void {
    const state = this.sessions.get(sessionId);
    if (!state) return;
    if (state.daemonBootId && state.daemonBootId !== "unavailable" && state.daemonBootId !== info.epoch) {
      state.droppedThrough.clear();
      state.catchupComplete.clear();
    }
    state.daemonBootId = info.epoch;
    const view: SessionStreamView = info.lane === "terminal" ? "terminal" : "nexus";
    const key = floorKey(view, info.epoch);
    state.catchupComplete.add(key);
    const evictedThrough = typeof info.evictedThrough === "number"
      && Number.isSafeInteger(info.evictedThrough)
      && info.evictedThrough > 0
      ? info.evictedThrough
      : undefined;
    if (evictedThrough !== undefined) {
      state.droppedThrough.set(key, Math.max(state.droppedThrough.get(key) ?? 0, evictedThrough));
    }
    for (const tracked of [...state.subscribers]) {
      if (!tracked.initialized || tracked.closed) continue;
      const subLane = tracked.subscriber.view === "terminal" ? "terminal" : "agent";
      if (subLane !== info.lane) continue;
      const floor = tracked.resumeFloor;
      tracked.resumeFloor = undefined;
      if (
        evictedThrough !== undefined
        && floor
        && floor.daemonBootId === info.epoch
        && floor.id < evictedThrough
      ) {
        emitGap(state, tracked, info.epoch, "stale_cursor");
      }
    }
  }

  private openSession(sessionId: string): SessionState {
    const state: SessionState = {
      upstream: undefined as unknown as SessionUpstream,
      ring: [],
      subscribers: new Set<SubscriberState>(),
      droppedThrough: new Map<string, number>(),
      catchupComplete: new Set<string>(),
    };
    this.sessions.set(sessionId, state);
    const connect = () => this.upstream(sessionId, {
      onFrame: (frame) => {
        if (frame.lane === "preview") {
          this.commitFrame(sessionId, frame);
          return;
        }
        const activeGate = this.outboundGate;
        if (this.outboundPolicyConfigured && frame.lane === "agent") {
          if (!activeGate || activeGate.phase !== "ready" || activeGate.store.isClosed || !state.binding) {
            for (const tracked of state.subscribers) {
              tracked.subscriber.onError?.(new Error("outbound_gate_unavailable"));
            }
            return;
          }
          const { agentId } = state.binding;
          if (state.binding.sessionId !== sessionId || (frame.event as { sessionId?: unknown }).sessionId !== sessionId) {
            for (const tracked of state.subscribers) {
              tracked.subscriber.onError?.(new Error("outbound_gate_session_mismatch"));
            }
            return;
          }
          const ev = frame.event as { kind?: unknown };
          const eventKind = typeof ev.kind === "string" && ev.kind.trim().length > 0
            ? ev.kind.trim()
            : "agent.update";
          const safeEpoch = frame.epoch.replace(/[^A-Za-z0-9._:-]/g, "_").slice(0, 48) || "ep";
          const safeSess = sessionId.replace(/[^A-Za-z0-9._:-]/g, "_").slice(0, 48) || "s";
          const invocationId = `fo_${safeEpoch}_${safeSess}_${frame.id}`.slice(0, 128);
          activeGate.store.append({
            laneKey: `${GATE_HOTCACHE_LANE_PREFIX}${JSON.stringify([agentId, sessionId])}`,
            eventKind,
            invocationId,
            payload: {
              protocol: "nexus.agent-hook/v1",
              invocationId,
              binding: { agentId, sessionId },
              frame,
            },
          });
          return;
        }
        const activeCache = this.hotCache;
        if (activeCache && !activeCache.store.isClosed && frame.lane === "agent") {
          const ev = frame.event as { kind?: unknown };
          const eventKind = typeof ev.kind === "string" && ev.kind.length > 0 ? ev.kind : "agent.update";
          const safeEpoch = frame.epoch.replace(/[^A-Za-z0-9._:-]/g, "_").slice(0, 40) || "ep";
          const safeSess = sessionId.replace(/[^A-Za-z0-9._:-]/g, "_").slice(0, 40) || "s";
          activeCache.store.append({
            laneKey: `${FANOUT_HOTCACHE_LANE_PREFIX}${sessionId}`,
            eventKind,
            invocationId: `fo_${safeEpoch}_${safeSess}_${frame.id}`.slice(0, 128),
            payload: frame,
          });
          return;
        }
        this.commitFrame(sessionId, frame);
      },
      onError: (error) => {
        for (const tracked of state.subscribers) tracked.subscriber.onError?.(error);
      },
      onCatchupEnd: (info) => {
        this.recordCatchupEnd(sessionId, info);
      },
    });
    if (this.outboundPolicyConfigured) {
      const active = this.outboundGate;
      let connected: SessionUpstream | undefined;
      let closed = false;
      const ready = Promise.resolve().then(async () => {
        if (!active) throw new Error("outbound_gate_unavailable");
        await active.ready;
        if (active !== this.outboundGate || active.phase !== "ready" || active.store.isClosed) {
          throw new Error("outbound_gate_unavailable");
        }
        const binding = state.binding ?? await active.resolveBinding(sessionId);
        assertTrustedBinding(binding, sessionId);
        if (closed) return;
        if (active !== this.outboundGate || active.phase !== "ready" || active.store.isClosed) {
          throw new Error("outbound_gate_unavailable");
        }
        state.binding = { agentId: binding.agentId, sessionId };
        connected = connect();
        await connected.ready;
      });
      state.upstream = {
        ready,
        daemonBootId: () => connected?.daemonBootId?.(),
        close: () => { closed = true; connected?.close(); },
      };
    } else {
      state.upstream = connect();
    }
    return state;
  }
}

function assertTrustedBinding(binding: TrustedSessionBinding, sessionId: string): void {
  if (!binding || binding.sessionId !== sessionId || !/^[A-Za-z0-9._:-]{1,128}$/.test(binding.agentId)) {
    throw new Error("outbound_gate_binding_unavailable");
  }
}

function durableAgentFrame(payload: unknown, sessionId: string | null): Extract<SessionFanoutFrame, { lane: "agent" }> | undefined {
  if (!payload || typeof payload !== "object") return undefined;
  const frame = (payload as { frame?: SessionFanoutFrame }).frame;
  if (!frame || frame.lane !== "agent" || !frame.event || (frame.event as { sessionId?: unknown }).sessionId !== sessionId
    || typeof frame.epoch !== "string" || !Number.isSafeInteger(frame.id) || typeof frame.cursor !== "string") return undefined;
  return frame;
}

export const sessionFanout = new SessionFanoutHub();

function replay(state: SessionState, tracked: SubscriberState): void {
  const { subscriber } = tracked;
  const boot = currentBootId(state);
  const requested = requestedCursor(subscriber, boot);
  if (requested === "malformed") {
    emitGap(state, tracked, boot, "malformed_cursor");
    return;
  }
  if (requested && requested.daemonBootId !== boot) {
    emitGap(state, tracked, boot, "boot_mismatch");
    return;
  }
  const visible = currentVisibleFrames(state, subscriber.view, boot);
  const key = floorKey(subscriber.view, boot);
  if (requested) {
    const droppedThrough = state.droppedThrough.get(key) ?? 0;
    if (droppedThrough > 0 && requested.id < droppedThrough) {
      emitGap(state, tracked, boot, "stale_cursor");
      return;
    }
  }
  if (requested && visible.length === 0) {
    // The daemon sends `ready` before its durable catch-up rows. Keep filtering at the caller's
    // accepted boundary while making the transient empty-ring ambiguity explicit to the client.
    if (!state.catchupComplete.has(key)) tracked.resumeFloor = requested;
    emitGap(state, tracked, boot, "empty_ring", requested.id);
    return;
  }
  if (requested) {
    const latest = visible.at(-1)!.id;
    if (requested.id > latest) {
      emitGap(state, tracked, boot, "ahead_cursor");
      return;
    }
    tracked.cursor = requested;
    if (!state.catchupComplete.has(key)) tracked.resumeFloor = requested;
  }
  for (const frame of visible) deliverFrame(state, tracked, frame);
}

function visibleTo(view: SessionStreamView, frame: SessionFanoutFrame): boolean {
  if (frame.lane === "preview") return false;
  if (frame.lane === "gap") return true;
  return view === "terminal" ? frame.lane === "terminal" : frame.lane === "agent";
}

function currentBootId(state: SessionState): string {
  const lastDurable = state.ring.at(-1);
  return state.upstream.daemonBootId?.()
    ?? state.daemonBootId
    ?? (lastDurable && lastDurable.lane !== "preview" ? lastDurable.epoch : undefined)
    ?? "unavailable";
}

function requestedCursor(
  subscriber: FanoutSubscriber,
  daemonBootId: string,
): SessionCursor | "malformed" | undefined {
  if (subscriber.after !== undefined && subscriber.legacyAfterId !== undefined) {
    return "malformed";
  }
  if (subscriber.after !== undefined) {
    return decodeCursor(subscriber.after) ?? "malformed";
  }
  if (subscriber.legacyAfterId === undefined) return undefined;
  if (!/^(0|[1-9]\d*)$/.test(subscriber.legacyAfterId)) return "malformed";
  const id = Number(subscriber.legacyAfterId);
  return Number.isSafeInteger(id) ? { daemonBootId, id } : "malformed";
}

function currentVisibleFrames(
  state: SessionState,
  view: SessionStreamView,
  daemonBootId: string,
): Exclude<SessionFanoutFrame, { lane: "preview" }>[] {
  return state.ring.filter(
    (frame): frame is Exclude<SessionFanoutFrame, { lane: "preview" }> =>
      frame.lane !== "preview" && frame.epoch === daemonBootId && visibleTo(view, frame),
  );
}

function floorKey(view: SessionStreamView, daemonBootId: string): string {
  return `${daemonBootId}:${view === "terminal" ? "terminal" : "agent"}`;
}

function recordDropped(state: SessionState, frame: SessionFanoutFrame): void {
  if (frame.lane === "gap" || frame.lane === "preview") return;
  const view: SessionStreamView = frame.lane === "terminal" ? "terminal" : "nexus";
  const key = floorKey(view, frame.epoch);
  state.droppedThrough.set(key, Math.max(state.droppedThrough.get(key) ?? 0, frame.id));
}

function latestVisibleId(
  state: SessionState,
  view: SessionStreamView,
  daemonBootId: string,
): number {
  return currentVisibleFrames(state, view, daemonBootId)
    .reduce((latest, frame) => Math.max(latest, frame.id), 0);
}

function emitGap(
  state: SessionState,
  tracked: SubscriberState,
  daemonBootId: string,
  reason: string,
  resumeId?: number,
): void {
  const id = resumeId ?? latestVisibleId(state, tracked.subscriber.view, daemonBootId);
  const gap: SessionFanoutFrame = {
    lane: "gap",
    epoch: daemonBootId,
    id,
    cursor: encodeCursor(daemonBootId, id),
    reason,
  };
  if (deliverToSubscriber(state, tracked, gap)) {
    tracked.cursor = { daemonBootId, id };
  }
}

function deliverLive(
  state: SessionState,
  tracked: SubscriberState,
  frame: Exclude<SessionFanoutFrame, { lane: "preview" }>,
): void {
  if (!visibleTo(tracked.subscriber.view, frame)) return;
  if (tracked.cursor && tracked.cursor.daemonBootId !== frame.epoch) {
    emitGap(state, tracked, frame.epoch, "boot_mismatch");
    return;
  }
  deliverFrame(state, tracked, frame);
}

function deliverFrame(
  state: SessionState,
  tracked: SubscriberState,
  frame: Exclude<SessionFanoutFrame, { lane: "preview" }>,
): void {
  if (!visibleTo(tracked.subscriber.view, frame)) return;
  if (frame.lane !== "gap" && tracked.cursor) {
    if (tracked.cursor.daemonBootId !== frame.epoch) {
      emitGap(state, tracked, frame.epoch, "boot_mismatch");
      return;
    }
    if (frame.id <= tracked.cursor.id) return;
  }
  if (deliverToSubscriber(state, tracked, frame)) {
    tracked.cursor = { daemonBootId: frame.epoch, id: frame.id };
  }
}

function deliverToSubscriber(
  state: SessionState,
  tracked: SubscriberState,
  frame: SessionFanoutFrame,
): boolean {
  try {
    if (tracked.subscriber.onFrame(frame) !== false) return true;
  } catch (error) {
    tracked.subscriber.onError?.(error);
  }
  tracked.closed = true;
  state.subscribers.delete(tracked);
  return false;
}

export function encodeCursor(epoch: string, id: number): string {
  return Buffer.from(JSON.stringify({ v: 1, daemonBootId: epoch, id })).toString("base64url");
}

export function decodeCursor(value: string | undefined): SessionCursor | null {
  if (!value) return null;
  try {
    const parsed = JSON.parse(Buffer.from(value, "base64url").toString("utf8")) as Record<string, unknown>;
    return parsed.v === 1
      && typeof parsed.daemonBootId === "string"
      && parsed.daemonBootId.length > 0
      && Number.isSafeInteger(parsed.id)
      && Number(parsed.id) >= 0
      ? { daemonBootId: parsed.daemonBootId, id: Number(parsed.id) }
      : null;
  } catch {
    return null;
  }
}

export function daemonSessionUpstream(
  sessionId: string,
  handlers: {
    onFrame(frame: SessionFanoutFrame): void;
    onError(error: unknown): void;
    onCatchupEnd?(info: SessionCatchupEndInfo): void;
  },
  connectionOverride?: DaemonPushConnection,
): SessionUpstream {
  const connection = connectionOverride ?? (sharedDaemonPushConnector() as DaemonPushConnection | undefined);
  if (!connection) return { ready: Promise.resolve(), close() {} };
  const epoch = () => connection.daemonBootId || "unavailable";
  const unsubAgent = connection.subscribe({ lane: "agent", sessionId, afterId: 0 }, {
    onFrame: (raw) => {
      const frame = raw as Record<string, unknown>;
      if (frame.t === "gap") {
        const boot = epoch();
        const id = Number.isSafeInteger(frame.afterId) && Number(frame.afterId) >= 0
          ? Number(frame.afterId)
          : 0;
        handlers.onFrame({
          lane: "gap",
          epoch: boot,
          id,
          cursor: encodeCursor(boot, id),
          reason: "daemon_gap",
        });
        return;
      }
      if (frame.t === "text.preview") {
        const previewId = typeof frame.previewId === "string" ? frame.previewId : "";
        if (!previewId) return;
        handlers.onFrame({
          lane: "preview",
          kind: "text_preview",
          sessionId,
          ...(typeof frame.agentId === "string" && frame.agentId ? { agentId: frame.agentId } : {}),
          previewId,
          seq: typeof frame.seq === "number" ? frame.seq : 0,
          offset: typeof frame.offset === "number" ? frame.offset : 0,
          delta: typeof frame.delta === "string" ? frame.delta : "",
          done: frame.done === true,
        });
        return;
      }
      if (frame.t === "text.preview.clear") {
        const previewId = typeof frame.previewId === "string" ? frame.previewId : "";
        if (!previewId) return;
        handlers.onFrame({
          lane: "preview",
          kind: "text_preview_clear",
          sessionId,
          ...(typeof frame.agentId === "string" && frame.agentId ? { agentId: frame.agentId } : {}),
          previewId,
          reason: typeof frame.reason === "string" && frame.reason ? frame.reason : "stream_abort",
        });
        return;
      }
      if (frame.t !== "agent.update") return;
      const id = Number(frame.streamEventId);
      const boot = epoch();
      const data = frame.data && typeof frame.data === "object" ? { ...(frame.data as Record<string, unknown>), streamEventId: id } : { streamEventId: id };
      handlers.onFrame({
        lane: "agent", epoch: boot, id, cursor: encodeCursor(boot, id),
        event: { type: "agent.update", sessionId, kind: String(frame.kind), data } as WsEvent,
      });
    },
    onError: handlers.onError,
    onCatchupEnd: (raw) => {
      if (!raw || typeof raw !== "object") return;
      const frame = raw as { daemonBootId?: unknown; afterId?: unknown; evictedThrough?: unknown };
      const boot = typeof frame.daemonBootId === "string" && frame.daemonBootId
        ? frame.daemonBootId
        : epoch();
      const afterId = Number.isSafeInteger(frame.afterId) && Number(frame.afterId) >= 0
        ? Number(frame.afterId)
        : 0;
      const evictedThrough = Number.isSafeInteger(frame.evictedThrough) && Number(frame.evictedThrough) > 0
        ? Number(frame.evictedThrough)
        : undefined;
      handlers.onCatchupEnd?.({ lane: "agent", epoch: boot, afterId, evictedThrough });
    },
  });
  const unsubRaw = connection.subscribe({ lane: "raw", sessionId, afterId: 0 }, {
    onFrame: (raw) => {
      const frame = raw as Record<string, unknown>;
      if (frame.t !== "raw") return;
      const id = Number(frame.streamRawId);
      const boot = epoch();
      handlers.onFrame({
        lane: "terminal", epoch: boot, id, cursor: encodeCursor(boot, id),
        chunkBase64: String(frame.chunkBase64), encoding: "base64",
      });
    },
    onError: handlers.onError,
    onCatchupEnd: (raw) => {
      if (!raw || typeof raw !== "object") return;
      const frame = raw as { daemonBootId?: unknown; afterId?: unknown; evictedThrough?: unknown };
      const boot = typeof frame.daemonBootId === "string" && frame.daemonBootId
        ? frame.daemonBootId
        : epoch();
      const afterId = Number.isSafeInteger(frame.afterId) && Number(frame.afterId) >= 0
        ? Number(frame.afterId)
        : 0;
      const evictedThrough = Number.isSafeInteger(frame.evictedThrough) && Number(frame.evictedThrough) > 0
        ? Number(frame.evictedThrough)
        : undefined;
      handlers.onCatchupEnd?.({ lane: "terminal", epoch: boot, afterId, evictedThrough });
    },
  });
  return {
    ready: connection.ready,
    daemonBootId: epoch,
    close() { unsubAgent(); unsubRaw(); },
  };
}
