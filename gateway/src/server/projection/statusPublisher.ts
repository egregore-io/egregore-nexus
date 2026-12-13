import { callDaemonQuery, GATEWAY_SERVICE_IPC_CALLER } from "../daemon/ipc";
import type { GatewayNowStore } from "../now/nowStore.mjs";

const STATUS_TTL_MS = 60_000;
const TURN_STATES = new Set(["verifiedIdle", "nativeOpen", "unknown", "unavailable"]);

/** Latest-value producer, not a second history or delivery queue. Keep at most one
 * dirty entry per identity; never wait for IPC from the projection receipt path. */
export function startStatusPublisher(store: GatewayNowStore, query = callDaemonQuery): () => void {
  const dirty = new Set<string>();
  const turns = new Map<string, { sessionId: string; state: string; at: number }>();
  let stopped = false;
  let running = false;
  let scheduled = false;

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
        const turn = turns.get(key);
        if (!member || (turn && (turn.sessionId !== member.sessionId || Date.now() - turn.at >= STATUS_TTL_MS))) {
          turns.delete(key);
        }
        const value = member ? {
          agentId: key, name: member.name, sessionId: member.sessionId,
          presence: member.presence, turnState: turns.get(key)?.state,
          liveSubagents: member.subagents?.filter(item => item.live).length,
        } : { agentId: key, removed: true };
        const payload = Buffer.from(JSON.stringify(value)).toString("base64");
        try {
          await query("bus.publishStatus", {
            channel: "sys.agent.status", key, payload, ttlMs: STATUS_TTL_MS,
          }, GATEWAY_SERVICE_IPC_CALLER, { timeoutMs: 1000 });
        } catch {
          // Live facts are sampled again on the next delta or heartbeat.
          // A lost removal also ages out; never block daemon projection on this.
          break;
        }
      }
    } finally { running = false; }
  }

  function schedule() {
    if (scheduled || stopped || running) return;
    scheduled = true;
    queueMicrotask(() => { scheduled = false; void flush(); });
  }
  function snapshot() {
    if (!store.hydrated || stopped) return;
    for (const member of store.getMembers({ includeOffline: true })) {
      if (member.agentId && !member.remote) dirty.add(member.agentId);
    }
    schedule();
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
  const heartbeat = setInterval(snapshot, STATUS_TTL_MS / 2);
  heartbeat.unref();
  if (store.hydrated) snapshot();
  else void store.waitUntilHydrated(STATUS_TTL_MS).then(snapshot);
  return () => {
    stopped = true;
    unsubscribe();
    clearInterval(heartbeat);
    dirty.clear();
    turns.clear();
  };
}
