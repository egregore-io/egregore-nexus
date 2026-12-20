import { callDaemonQuery, GATEWAY_SERVICE_IPC_CALLER } from "../daemon/ipc";
import type { GatewayNowStore } from "../now/nowStore.mjs";

const STATUS_TTL_MS = 60_000;
const TURN_STATES = new Set(["verifiedIdle", "nativeOpen", "unknown", "unavailable"]);

export interface StatusPublisherOptions {
  /** Override clock for deterministic TTL renewal tests. Default: `Date.now`. */
  now?: () => number;
  /** Override status TTL in ms. Default: 60000. */
  ttlMs?: number;
}

interface PublishedEntry {
  payload: string;
  /** Timestamp captured at IPC send start (conservative lower bound on server expiry). */
  publishedAt: number;
  live: boolean;
}

interface RetryEntry {
  attempts: number;
  nextRetryAt: number;
  forLive: boolean;
}

function isLivePresence(member: { presence?: string } | null | undefined): boolean {
  return Boolean(member && member.presence && member.presence !== "offline");
}

/** Latest-value, change-only producer, not a second history or delivery queue.
 * Keep at most one dirty entry per identity; never wait for IPC from the projection
 * receipt path. Identical payloads are deduplicated, offline/unchanged members are
 * never re-published on a heartbeat, and only currently live members renew their TTL.
 *
 * Renewal deadlines are anchored to IPC send start with a safety margin before half-TTL,
 * scheduled via a single exact next-due timer (zero idle timer ticks when no live members
 * exist), and transient failures use per-key bounded backoff so failing keys never spin
 * or starve/reset healthy keys. */
export function startStatusPublisher(
  store: GatewayNowStore,
  query = callDaemonQuery,
  options: StatusPublisherOptions = {},
): () => void {
  const now = options.now ?? Date.now;
  const ttlMs = Math.max(1_000, Math.trunc(options.ttlMs ?? STATUS_TTL_MS));
  const renewMarginMs = Math.min(2_000, Math.floor(ttlMs / 10));
  const renewIntervalMs = Math.max(500, Math.floor(ttlMs / 2) - renewMarginMs);
  const retryBaseMs = Math.min(2_000, Math.max(250, Math.floor(ttlMs / 10)));
  const retryMaxMs = Math.max(retryBaseMs, Math.floor(ttlMs / 6));

  const dirty = new Set<string>();
  const turns = new Map<string, { sessionId: string; state: string; at: number }>();
  const lastPublished = new Map<string, PublishedEntry>();
  const retryState = new Map<string, RetryEntry>();
  let stopped = false;
  let running = false;
  let scheduled = false;
  let wakeupTimer: ReturnType<typeof setTimeout> | null = null;

  function clearWakeupTimer() {
    if (wakeupTimer !== null) {
      clearTimeout(wakeupTimer);
      wakeupTimer = null;
    }
  }

  function scheduleNextWakeup() {
    clearWakeupTimer();
    if (stopped || !store.hydrated) return;
    let earliestDueAt = Number.POSITIVE_INFINITY;

    for (const [key, entry] of lastPublished.entries()) {
      if (!entry.live) continue;
      const member = store.getMemberByTarget({ agentId: key, includeOffline: false });
      if (!member || member.remote || !isLivePresence(member)) continue;
      const retry = retryState.get(key);
      const dueAt = retry ? retry.nextRetryAt : entry.publishedAt + renewIntervalMs;
      if (dueAt < earliestDueAt) earliestDueAt = dueAt;
    }
    for (const [key, retry] of retryState.entries()) {
      if (retry.forLive) {
        const member = store.getMemberByTarget({ agentId: key, includeOffline: false });
        if (!member || member.remote || !isLivePresence(member)) {
          retryState.delete(key);
          continue;
        }
      }
      if (retry.nextRetryAt < earliestDueAt) earliestDueAt = retry.nextRetryAt;
    }

    if (!Number.isFinite(earliestDueAt)) return;
    const delayMs = Math.max(1, earliestDueAt - now());
    wakeupTimer = setTimeout(() => {
      wakeupTimer = null;
      onWakeup();
    }, delayMs);
    wakeupTimer.unref();
  }

  async function flush() {
    if (running || stopped || !store.hydrated) return;
    running = true;
    try {
      while (dirty.size && !stopped && store.hydrated) {
        const key = dirty.values().next().value!;
        dirty.delete(key);
        // Do not publish a remote projection back onto a link or expose runtime
        // descriptors, working directories, prompt text or subagent task bodies.
        const member = store.getMemberByTarget({ agentId: key, includeOffline: true });
        if (member?.remote) continue;
        const sendStartedAt = now();
        const turn = turns.get(key);
        if (!member || (turn && (turn.sessionId !== member.sessionId || sendStartedAt - turn.at >= ttlMs))) {
          turns.delete(key);
        }
        const live = isLivePresence(member);
        const retry = retryState.get(key);
        // Respect per-key backoff deadline for matching liveness; allow an offline/removal
        // transition to bypass a stale live-only backoff so it is never dropped.
        if (retry && retry.nextRetryAt > sendStartedAt && (live || !retry.forLive)) {
          continue;
        }
        const value = member ? {
          agentId: key, name: member.name, sessionId: member.sessionId,
          presence: member.presence, turnState: turns.get(key)?.state,
          liveSubagents: member.subagents?.filter(item => item.live).length,
        } : { agentId: key, removed: true };
        const payload = Buffer.from(JSON.stringify(value)).toString("base64");
        const prev = lastPublished.get(key);
        if (prev && prev.payload === payload) {
          // Offline / removed members with unchanged payload never need re-publish or TTL renewal.
          if (!live) {
            retryState.delete(key);
            continue;
          }
          // Live members whose payload matches lastPublished (including reverted deltas)
          // and are still within renewal window do not need retry or re-publish.
          if (sendStartedAt - prev.publishedAt < renewIntervalMs) {
            retryState.delete(key);
            continue;
          }
        }
        try {
          await query("bus.publishStatus", {
            channel: "sys.agent.status", key, payload, ttlMs,
          }, GATEWAY_SERVICE_IPC_CALLER, { timeoutMs: 1000 });
          if (stopped) break;
          // Anchor renewal to sendStartedAt (before IPC latency), never post-response now().
          lastPublished.set(key, { payload, publishedAt: sendStartedAt, live });
          // Clear ONLY this key's retry state; never reset another key's backoff.
          retryState.delete(key);
        } catch {
          // Record per-key bounded backoff; keep retrying offline/removal transitions too
          // if the previous published state differs.
          if (live || !prev || prev.payload !== payload) {
            const prevAttempts = retry && retry.forLive === live ? retry.attempts : 0;
            const delayMs = Math.min(retryMaxMs, retryBaseMs * (2 ** Math.min(prevAttempts, 4)));
            retryState.set(key, {
              attempts: prevAttempts + 1,
              nextRetryAt: now() + delayMs,
              forLive: live,
            });
          } else {
            retryState.delete(key);
          }
        }
      }
    } finally {
      running = false;
      scheduleNextWakeup();
      if (!stopped && dirty.size > 0) {
        const currentNow = now();
        let hasReady = false;
        for (const key of dirty) {
          const retry = retryState.get(key);
          if (!retry || retry.nextRetryAt <= currentNow) {
            hasReady = true;
            break;
          }
        }
        if (hasReady) schedule();
      }
    }
  }

  function schedule() {
    if (scheduled || stopped || running) return;
    scheduled = true;
    queueMicrotask(() => { scheduled = false; void flush(); });
  }
  function initialSnapshot() {
    if (!store.hydrated || stopped) return;
    for (const member of store.getMembers({ includeOffline: true })) {
      if (member.agentId && !member.remote) dirty.add(member.agentId);
    }
    if (dirty.size > 0) schedule();
  }
  function onWakeup() {
    if (!store.hydrated || stopped) return;
    const currentNow = now();
    for (const [key, retry] of retryState.entries()) {
      if (retry.nextRetryAt <= currentNow) {
        dirty.add(key);
      }
    }
    for (const member of store.getMembers({ includeOffline: false })) {
      if (!member.agentId || member.remote || !isLivePresence(member)) continue;
      const retry = retryState.get(member.agentId);
      if (retry && retry.nextRetryAt > currentNow) continue;
      const prev = lastPublished.get(member.agentId);
      if (!prev || currentNow - prev.publishedAt >= renewIntervalMs) {
        dirty.add(member.agentId);
      }
    }
    if (dirty.size > 0) schedule();
    else scheduleNextWakeup();
  }
  const unsubscribe = store.subscribeDeltas(({ topic, data, ts }) => {
    const key = data.agentId;
    if (data.remote || typeof key !== "string" || !key || key.startsWith("h_")) return;
    if (topic === "now.session.turn") {
      const state = (data.observation as { state?: string } | null)?.state;
      if (state && TURN_STATES.has(state) && typeof data.sessionId === "string") {
        turns.set(key, { state, sessionId: data.sessionId, at: ts });
      } else turns.delete(key);
    } else if (topic !== "now.agent.status") return;
    dirty.add(key);
    schedule();
  });
  if (store.hydrated) initialSnapshot();
  else void store.waitUntilHydrated(ttlMs).then(initialSnapshot);
  return () => {
    stopped = true;
    unsubscribe();
    clearWakeupTimer();
    dirty.clear();
    turns.clear();
    lastPublished.clear();
    retryState.clear();
  };
}
