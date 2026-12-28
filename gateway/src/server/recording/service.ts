import type { Client } from "@libsql/client";
import type { Server } from "node:http";
import type { AddressInfo } from "node:net";
import { getGatewayStore } from "../store/client";
import { gatewayChangeBus, type GatewayChangeBus } from "../store/changeBus";
import { isTransientStorageError } from "../store/storageErrors";
import { isLocalOperatorWebAuthMode, localOperatorCaller, webAuthModeFromEnv } from "../auth/webAuthMode";
import { currentBearer, issueBearerToken, revokeBearerToken } from "../identity/bearer";
import { canonicalAgentAccessGrantsByAgentId, canonicalAgentSessionTarget } from "../read/canonical";
import { isIdentitiesPluginActive } from "../read/identitiesPluginPresence";
import { canObserveAgentSession } from "../httpApi/agui.observe";
import { acquireRecordingRoot, readPrivateToken, recordingConfig, recordingDisabledReason, RecordingError, type RecordingConfig } from "./config";
import { pruneSupersededUserInputs, type HistoryPageLike } from "./activeBranch";
import { RecorderProcess } from "./worker";
import type { RecordingRootOwner } from "./ownership";
import { recordingRegistry as registry, type RecordingBinding, type HistoryQuery, type RecordingReader } from "./registry";
export type { RecordingBinding, HistoryQuery, RecordingReader } from "./registry";
export interface RecordingWorker {
  readonly closed: Promise<void>; readonly exited: boolean;
  request(op: string, fields?: Record<string, unknown>): Promise<unknown>;
  close(): Promise<void>;
}
interface Credential { token: string; expiresAt: number; revoke(): Promise<void> }
export interface RecordingManagerOptions {
  db?: () => Promise<Client> | Client;
  changeBus?: GatewayChangeBus;
  env?: NodeJS.ProcessEnv;
  credential?: () => Promise<Credential>;
  createWorker?: (readOnly: boolean) => RecordingWorker;
  intervalMs?: number;
  now?: () => number;
}
interface Lane {
  binding: RecordingBinding; worker?: RecordingWorker; credential?: Credential;
  state: string; error: string | null; result?: unknown; attempts: number;
  retryAt: number; terminal: boolean;
}
const key = (b: RecordingBinding) => JSON.stringify([b.agentId, b.sessionId]);
const fault = (e: unknown) => {
  if (e instanceof RecordingError) return e.code;
  if (isTransientStorageError(e)) return "recording_storage_unavailable";
  return "recording_failure";
};
const privateError = (e: unknown) => new RecordingError(fault(e));
// Only identified availability faults permit automatic retry. Identity, native
// integrity, authentication-denial and unknown failures must remain visible.
const availabilityErrors = new Set([
  "source_unavailable", "source_not_ready", "recording_locked",
  "recording_worker_closed", "recording_worker_unavailable", "recording_worker_timeout",
  "recording_worker_busy", "recording_credential_unavailable",
  "recording_storage_unavailable",
]);

export class RecordingManager implements RecordingReader {
  private readonly lanes = new Map<string, Lane>();
  private readonly readers = new Set<RecordingWorker>();
  private readonly startupAbort = new AbortController();
  private starting?: Promise<void>;
  private stopping?: Promise<void>;
  private stopped = false;
  private retryTimer?: ReturnType<typeof setTimeout>;
  private unsubscribes: Array<() => void> = [];
  private chain: Promise<void> = Promise.resolve();
  private reconciling = false;
  private reconcilePending = false;
  private release?: RecordingRootOwner;
  private failure: string | null = null;
  private readonly now: () => number;
  private readonly db: () => Promise<Client> | Client;
  private readonly changeBus: GatewayChangeBus;

  constructor(private readonly config: RecordingConfig, readonly gateway: string, private readonly options: RecordingManagerOptions = {}) {
    this.now = options.now ?? Date.now;
    this.db = options.db ?? getGatewayStore;
    this.changeBus = options.changeBus ?? gatewayChangeBus;
  }

  start(): Promise<void> {
    return this.starting ??= (async () => {
      this.release = await acquireRecordingRoot(this.config.root, this.gateway, this.config.python, this.startupAbort.signal, this.config.binary);
      void this.release.lost.then(() => {
        this.failure = "recording_root_owner_lost";
        void this.stop().catch(() => { this.failure = "recording_root_owner_lost"; });
      });
      if (this.stopped) return;
      this.release.assertHeld();
      this.unsubscribes = [
        this.changeBus.subscribe("runtimes", () => this.wake()),
        this.changeBus.subscribe("runtime-snapshots", () => this.wake()),
      ];
      await this.reconcile();
    })();
  }

  wake(): void {
    if (this.stopped) return;
    if (this.reconciling) {
      this.reconcilePending = true;
      return;
    }
    this.clearRetryTimer();
    void this.reconcile();
  }

  private clearRetryTimer(): void {
    if (this.retryTimer) {
      clearTimeout(this.retryTimer);
      this.retryTimer = undefined;
    }
  }

  private scheduleRetry(delayMs: number): void {
    if (this.stopped) return;
    this.clearRetryTimer();
    this.retryTimer = setTimeout(() => {
      this.retryTimer = undefined;
      this.wake();
    }, Math.max(1, delayMs));
    this.retryTimer.unref?.();
  }

  stop(): Promise<void> {
    this.stopped = true;
    this.reconcilePending = false;
    this.clearRetryTimer();
    for (const unsubscribe of this.unsubscribes.splice(0)) unsubscribe();
    this.startupAbort.abort();
    if (this.stopping) return this.stopping;
    // Halt managed children immediately, even when an earlier start/status is
    // pending. Joining and credential revocation still precede root release.
    const joining = Promise.allSettled([
      ...[...this.lanes.values()].flatMap(lane => lane.worker ? [lane.worker.close()] : []),
      ...[...this.readers].map(worker => worker.close()),
    ]);
    return this.stopping ??= (async () => {
      await this.starting?.catch(() => undefined);
      await this.chain;
      const results = [...await joining, ...await Promise.allSettled([
        ...[...this.lanes.values()].map(lane => this.retire(lane)),
        ...[...this.readers].map(worker => worker.close()),
      ])];
      const failure = results.find(r => r.status === "rejected");
      // An unjoined child or failed token revocation retains the root fence.
      if (failure?.status === "rejected") throw privateError(failure.reason);
      await this.release?.(); this.release = undefined;
    })();
  }

  private reconcile(): Promise<void> {
    if (this.reconciling) return this.chain;
    this.reconciling = true;
    this.clearRetryTimer();
    let nextDelayMs: number | undefined;
    const noteNextDelay = (delayMs: number) => {
      const bounded = Math.max(1, delayMs);
      nextDelayMs = nextDelayMs === undefined ? bounded : Math.min(nextDelayMs, bounded);
    };
    this.chain = this.chain.then(async () => {
      if (this.stopped) return;
      this.release?.assertHeld();
      const db = await this.db();
      const useIdentitiesPlugin = await isIdentitiesPluginActive(db);
      const rows = useIdentitiesPlugin
        ? await db.execute(
            "SELECT r.agent_id, COALESCE(r.session_id, d.active_session_id) AS session_id " +
              "FROM core_shared_runtime_status_v1 r " +
              "LEFT JOIN identities_directory_v1 d ON d.agent_id = r.agent_id " +
              "WHERE COALESCE(r.session_id, d.active_session_id) IS NOT NULL " +
              "AND COALESCE(r.session_id, d.active_session_id) != '' " +
              "AND lower(r.status) NOT IN ('stopped','offline') " +
              "ORDER BY r.agent_id, session_id",
          )
        : await db.execute(
            "SELECT r.agent_id, COALESCE(NULLIF(trim(COALESCE(r.session_id, '')), ''), NULLIF(trim(COALESCE(r.runtime_id, '')), '')) AS session_id " +
              "FROM core_shared_runtime_status_v1 r " +
              "WHERE COALESCE(NULLIF(trim(COALESCE(r.session_id, '')), ''), NULLIF(trim(COALESCE(r.runtime_id, '')), '')) IS NOT NULL " +
              "AND lower(r.status) NOT IN ('stopped','offline') " +
              "ORDER BY r.agent_id, session_id",
          );
      const active = new Set<string>();
      for (const row of rows.rows) {
        const binding = { gateway: this.gateway, agentId: String(row.agent_id), sessionId: String(row.session_id) };
        if (!validIdentifier(binding.agentId) || !validIdentifier(binding.sessionId)) continue;
        const id = key(binding); active.add(id);
        if (!this.lanes.has(id)) this.lanes.set(id, { binding, state: "starting", error: null, attempts: 0, retryAt: 0, terminal: false });
      }
      for (const [id, lane] of this.lanes) {
        if (this.stopped) return;
        if (!active.has(id)) { await this.retire(lane); if (!lane.terminal) lane.state = "offline"; continue; }
        if (lane.worker?.exited) { await this.retire(lane); this.backoff(lane, "recording_worker_closed"); }
        if (lane.worker && lane.credential && lane.credential.expiresAt - this.now() <= 5 * 60_000) {
          await this.retire(lane); lane.state = "starting";
        }
        if (lane.worker) {
          try {
            lane.result = await lane.worker.request("status");
            this.acceptStatus(lane, lane.result);
            if (lane.terminal || lane.state === "backoff") await this.retire(lane);
          } catch (error) { await this.retire(lane); this.backoff(lane, fault(error)); }
          if (lane.worker && lane.credential) {
            noteNextDelay(lane.credential.expiresAt - 5 * 60_000 - this.now());
          } else if (!lane.terminal && lane.retryAt > this.now()) {
            noteNextDelay(lane.retryAt - this.now());
          }
          continue;
        }
        if (lane.terminal) continue;
        if (lane.retryAt > this.now()) {
          noteNextDelay(lane.retryAt - this.now());
          continue;
        }
        if ([...this.lanes.values()].filter(item => item.worker).length >= 32) { lane.state = "capacity"; lane.error = "recording_capacity_reached"; continue; }
        await this.launch(lane);
        if (lane.worker && lane.credential) {
          noteNextDelay(lane.credential.expiresAt - 5 * 60_000 - this.now());
        } else if (!lane.terminal && lane.retryAt > this.now()) {
          noteNextDelay(lane.retryAt - this.now());
        }
      }
      if (!this.stopped) this.failure = null;
    }).catch(error => { this.failure = fault(error); }).finally(() => {
      this.reconciling = false;
      if (this.stopped) return;
      if (this.reconcilePending) {
        this.reconcilePending = false;
        void this.reconcile();
      } else if (nextDelayMs !== undefined) {
        this.scheduleRetry(nextDelayMs);
      }
    });
    return this.chain;
  }

  private async launch(lane: Lane) {
    try {
      const credential = await (this.options.credential?.() ?? this.issueCredential(lane.binding));
      if (this.stopped) { await credential.revoke(); return; }
      lane.credential = credential;
      this.release?.assertHeld(); lane.worker = this.makeWorker(false);
      lane.result = await lane.worker.request("start", { binding: lane.binding, token: credential.token });
      this.acceptStatus(lane, lane.result);
      if (lane.terminal || lane.state === "backoff") await this.retire(lane);
    } catch (error) { await this.retire(lane); this.backoff(lane, fault(error)); }
  }

  private acceptStatus(lane: Lane, result: unknown) {
    assertResultBinding(result, lane.binding);
    const value = result as Record<string, unknown>;
    if (typeof value.state !== "string" || !["starting", "recording", "stopped", "gap", "error"].includes(value.state) ||
        (value.error !== null && typeof value.error !== "string") ||
        (["starting", "recording", "stopped"].includes(value.state) && value.error !== null) ||
        (value.state === "gap" && value.error !== "source_gap") ||
        (value.state === "error" && !value.error)) throw new RecordingError("recording_protocol_invalid");
    lane.state = value.state; lane.error = value.error as string | null;
    lane.terminal = lane.state === "gap" || lane.state === "error";
    if (lane.state === "error" && availabilityErrors.has(lane.error!)) this.backoff(lane, lane.error!);
    else if (lane.state === "stopped") this.backoff(lane, "recording_worker_closed");
    else if (lane.state === "recording" && lane.error === null) { lane.attempts = 0; lane.retryAt = 0; }
  }

  private backoff(lane: Lane, error: string) {
    lane.attempts = Math.min(lane.attempts + 1, 8); lane.error = error;
    lane.terminal = !availabilityErrors.has(error); lane.state = lane.terminal ? "error" : "backoff";
    lane.retryAt = this.now() + Math.min(30_000, 250 * 2 ** Math.min(lane.attempts, 8));
  }

  private async retire(lane: Lane) {
    const worker = lane.worker;
    if (worker) { await worker.close(); if (lane.worker === worker) lane.worker = undefined; }
    const credential = lane.credential;
    if (credential) { await credential.revoke(); if (lane.credential === credential) lane.credential = undefined; }
  }

  private makeWorker(readOnly: boolean) { return this.options.createWorker?.(readOnly) ?? new RecorderProcess(this.config, readOnly); }

  private async issueCredential(binding: RecordingBinding): Promise<Credential> {
    const db = await this.db(); const deps = { db, now: this.now };
    if (this.config.tokenFile) {
      const token = await readPrivateToken(this.config.tokenFile);
      const principal = await currentBearer(token, deps);
      if (!principal || (principal.expiresAt ?? 0) - this.now() <= 5 * 60_000) throw new RecordingError("recording_credential_unavailable");
      if (principal.scopes?.length !== 2 || !principal.scopes.includes("message:read") ||
          !principal.scopes.includes("agent:read")) throw new RecordingError("recording_credential_forbidden");
      const target = await canonicalAgentSessionTarget(db, { agentId: binding.agentId, sessionId: binding.sessionId, exact: true });
      if (!target || !canObserveAgentSession(target.owner, principal,
        await canonicalAgentAccessGrantsByAgentId(db, binding.agentId))) throw new RecordingError("recording_credential_forbidden");
      return { token, expiresAt: principal.expiresAt ?? this.now(), revoke: async () => undefined };
    }
    if (!isLocalOperatorWebAuthMode(webAuthModeFromEnv(this.options.env ?? process.env))) throw new RecordingError("recording_private_token_required");
    const issued = await issueBearerToken({ actor: localOperatorCaller(), scopes: ["message:read", "agent:read"] }, deps);
    return { token: issued.accessToken, expiresAt: issued.expiresAt, revoke: async () => { await revokeBearerToken(issued.tokenId, deps); } };
  }

  async status(binding: RecordingBinding): Promise<unknown> {
    this.checkBinding(binding);
    const lane = this.lanes.get(key(binding));
    return { ...(lane?.result as object ?? {}), version: 1, binding,
      recordingId: (lane?.result as Record<string, unknown> | undefined)?.recordingId ?? null,
      state: this.failure ? "error" : this.stopped ? "stopped" : lane?.state ?? "offline",
      error: this.failure ?? lane?.error ?? null,
      receipt: (lane?.result as Record<string, unknown> | undefined)?.receipt ?? null };
  }

  async history(binding: RecordingBinding, query: HistoryQuery, signal?: AbortSignal): Promise<unknown> {
    this.checkBinding(binding);
    if (!Number.isInteger(query.limit) || query.limit < 1 || query.limit > 200 ||
        (query.direction !== "before" && query.direction !== "after") ||
        (query.cursor !== null && (typeof query.cursor !== "string" || !query.cursor || query.cursor.length > 4096))) {
      throw new RecordingError("recording_query_invalid", 400);
    }
    if (this.stopped || !this.release) throw new RecordingError("recording_unavailable");
    this.release.assertHeld();
    if (signal?.aborted) throw new RecordingError("recording_read_aborted", 499);
    if (this.readers.size >= 4) throw new RecordingError("recording_read_capacity_reached", 429);
    const worker = this.makeWorker(true); this.readers.add(worker);
    const cancel = () => { void worker.close().catch(() => undefined); };
    signal?.addEventListener("abort", cancel, { once: true });
    try {
      const result = await worker.request("history", { binding, query });
      assertResultBinding(result, binding);
      const value = result as Record<string, unknown>;
      if (!Array.isArray(value.records) || value.records.length > query.limit || typeof value.has_before !== "boolean" || typeof value.has_after !== "boolean") throw new RecordingError("recording_protocol_invalid");
      return pruneSupersededUserInputs(value as unknown as HistoryPageLike);
    } finally { signal?.removeEventListener("abort", cancel); await worker.close(); this.readers.delete(worker); }
  }

  private checkBinding(binding: RecordingBinding) {
    if (binding.gateway !== this.gateway || !validIdentifier(binding.agentId) || !validIdentifier(binding.sessionId)) throw new RecordingError("recording_binding_invalid", 400);
  }
}

function validIdentifier(value: string) { return typeof value === "string" && Buffer.byteLength(value) > 0 && Buffer.byteLength(value) <= 128 && !/[\x00-\x1f\x7f/\\]/.test(value) && value !== "." && value !== ".."; }
function assertResultBinding(result: unknown, binding: RecordingBinding) {
  const value = result as { version?: unknown; binding?: RecordingBinding } | null;
  if (!value || value.version !== 1 || value.binding?.gateway !== binding.gateway || value.binding?.agentId !== binding.agentId || value.binding?.sessionId !== binding.sessionId) throw new RecordingError("recording_protocol_invalid");
}

/** Attach before listening. Initialization and all pending starts belong to this owner. */
export function attachGatewayRecording(server: Server, options: RecordingManagerOptions = {}): { stop(): Promise<void> } {
  let stopped = false; let pending: Promise<void> = Promise.resolve(); let manager: RecordingManager | undefined;
  const owner = {};
  const listening = () => {
    pending = (async () => {
      try {
        const env = options.env ?? process.env;
        const config = await recordingConfig(env);
        if (stopped) return;
        if (!config) {
          const reason = recordingDisabledReason(env);
          process.stderr.write(`[gateway:recording] recording disabled (${reason}): set NEXUS_RECORDING_PYTHON and NEXUS_RECORDING_ROOT or install the bundled recording-worker runtime\n`);
          return;
        }
        const address = server.address() as AddressInfo | null;
        if (!address || typeof address === "string") throw new RecordingError("recording_listener_unavailable");
        const host = address.address === "0.0.0.0" ? "127.0.0.1" : address.address === "::" ? "[::1]" : address.address.includes(":") ? `[${address.address}]` : address.address;
        const gateway = config.gatewayUrl ?? `http://${host}:${address.port}`;
        if (registry().owner) throw new RecordingError("recording_process_already_owned");
        Object.assign(registry(), { owner, gateway, error: undefined });
        manager = new RecordingManager(config, gateway, options);
        await manager.start();
        if (!stopped) registry().reader = manager;
      } catch (error) {
        if (!registry().owner || registry().owner === owner) Object.assign(registry(), { owner, error: fault(error) });
        process.stderr.write(`[gateway:recording] ${fault(error)}\n`);
      }
    })();
  };
  server.once("listening", listening);
  if (server.listening) { server.removeListener("listening", listening); listening(); }
  let stop: Promise<void> | undefined;
  return { stop() {
    stopped = true; server.removeListener("listening", listening);
    return stop ??= (async () => {
      // Stop admission immediately even while an earlier credential/native startup is pending.
      const stopping = manager?.stop(); await pending; await stopping; await manager?.stop();
      if (registry().owner === owner) { delete registry().reader; delete registry().owner; delete registry().error; delete registry().gateway; }
    })();
  } };
}
