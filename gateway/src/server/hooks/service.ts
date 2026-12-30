import { randomUUID } from "node:crypto";
import { homedir } from "node:os";
import { join } from "node:path";

import type { Client } from "@libsql/client";
import type {
  HookAfterReceiptRequest,
  HookExecutedBy,
  HookMessage,
} from "@shared/types";

import {
  sharedDaemonPushConnector,
  type DaemonPushConnection,
} from "../agui/daemonPushRelay.mjs";
import type { CanonicalProjectionEvent } from "../projection/apply";
import { getGatewayStore } from "../store/client";
import {
  AfterReceiptProcessor,
  createDaemonHookMetadataMerger,
} from "./afterReceipt";
import {
  registerGatewayHookBridge,
  type GatewayHookConnection as BridgeConnection,
} from "./bridge";
import {
  HookEngine,
  HookRunnerFailure,
  hookRunnerExecution,
  type HookPipelineObserver,
  type HookRunner,
} from "./engine";
import {
  createAfterReceiptAdapter,
  createBeforeSendAdapter,
  type BeforeSendOutcome,
} from "./eventAdapter";
import { LocalCommandRunner } from "./localCommandRunner";
import { hookMatchesMessage } from "./manifest";
import { isPlainObject } from "./merge";
import { HookRegistry } from "./registry";
import {
  digestHookArtifact,
  HookSigner,
  verifyHookExecution,
} from "./signing";
import {
  HookAuditStore,
  type HookEvaluationRecord,
  type HookExecutionInput,
  type HookExecutionRecord,
  type HookReceiptRecord,
} from "./store";
import type { HookManifest, HookRegistryReload } from "./types";
import {
  setGatewayBeforeSendEvaluator,
  setGatewayBlockingGateStatus,
  setGatewayHookDiagnostics,
  type GatewayHookServiceStatus,
} from "./diagnostics";
import { HOOK_EVENTS } from "./events";
import { AgentEventHook, agentHookConfig } from "./agentEventHook";
import {
  ToolCallsHookDispatcher,
  type ToolCallAgentMeta,
} from "./toolCalls";
import type { PersistentProcessRunnerOptions } from "./persistentProcessRunner";
import { recorderOwnsAgentHook } from "../recording/config";
import type { HotCacheStore } from "../recording/hotCacheSqlite";
import { getGatewayHotCache } from "../recording/hotCacheRuntime";
import type { BlockingOutboundGate } from "./blockingOutboundGate";
import { configureGatewayOutboundGate } from "./outboundConfig";
import { sessionFanout, type SessionFanoutHub } from "../stream/sessionFanout";
import {
  GatewayHookVerdictRepo,
  type HookVerdictStore,
} from "../store/repos/hookVerdicts";
import {
  acquireLegacyConsumerOwnership,
  type LegacyConsumerOwnerLease,
} from "../store/legacyConsumerFence";

const SUPPORTED_EVENTS = new Set<string>(HOOK_EVENTS);

function isCoreOwnedHooks(): boolean {
  return process.env.NEXUS_HOOKS_OWNER?.trim().toLowerCase() === "core";
}

export interface GatewayHookConnection extends BridgeConnection {
  ready: Promise<void>;
  close(): void;
  registerAgentHook?: DaemonPushConnection["registerAgentHook"];
}

export interface GatewayHookServiceOptions {
  db: Client;
  nexusHome: string;
  hooksDirectory?: string;
  connection?: GatewayHookConnection;
  runner?: HookRunner;
  mergeDaemon?: ConstructorParameters<typeof AfterReceiptProcessor>[1]["mergeDaemon"];
  now?: () => number;
  agentOutput?: PersistentProcessRunnerOptions;
  /** Initial backoff delay in ms for runtime pending-receipt retries. Default: 250. */
  retryInitialDelayMs?: number;
  /** Capped maximum backoff delay in ms for runtime pending-receipt retries. Default: 15000. */
  retryMaxDelayMs?: number;
  /** Maximum transient daemon-merge attempts before marking a receipt abandoned. Default: 20. */
  maxMergeAttempts?: number;
  /** Optional HotCacheStore for raw-first non-blocking after-receipt consumption. */
  hotCache?: HotCacheStore;
  /** Optional per-lane blocking outbound gate attached to HotCacheStore. */
  blockingGate?: BlockingOutboundGate;
  /** Optional durable verdict store (defaults to GatewayHookVerdictRepo(db)). */
  verdictStore?: HookVerdictStore;
  /** Optional explicit `processing_owner` SQLite lock path for cutover fence enforcement. */
  ownerLockPath?: string;
  /** Explicit override for whether Gateway recording currently reserves `agent.output`. */
  recorderOwnsAgentHook?: boolean;
  /** Optional lazy resolver for the shared daemon push connection when the endpoint manifest
   * appears after Gateway boot. */
  resolveConnection?: () => GatewayHookConnection | undefined;
  /** Initial retry delay in ms when waiting for the live daemon push connector (default: 250). */
  toolCallsAttachRetryMs?: number;
}

export class GatewayHookService {
  #closeBridge?: () => void;
  #closeRegistryListener?: () => void;
  #closed = false;
  #closeAgentHook?: () => void;
  #closeToolCallsAgentHook?: () => void;
  #toolCallsRetryTimer?: ReturnType<typeof setTimeout>;
  #toolCallsRetryAttempt = 0;
  #receiptRetry: Promise<number> = Promise.resolve(0);
  #outboundFanout?: SessionFanoutHub;
  #outboundStart?: Promise<void>;
  #ownerLease?: LegacyConsumerOwnerLease;

  constructor(
    readonly registry: HookRegistry,
    readonly signer: HookSigner,
    readonly auditStore: HookAuditStore,
    readonly engine: HookEngine,
    readonly receiptProcessor: AfterReceiptProcessor,
    private readonly connection?: GatewayHookConnection,
    private readonly agentOutput?: AgentEventHook,
    readonly blockingGate?: BlockingOutboundGate,
    readonly verdictStore?: HookVerdictStore,
    readonly toolCallsDispatcher?: ToolCallsHookDispatcher,
    private readonly db?: Client,
    private readonly ownerLockPath?: string,
    private recorderOwnsAgentHook = false,
    private readonly resolveConnection?: () => GatewayHookConnection | undefined,
    private readonly toolCallsAttachRetryMs = 250,
  ) {}

  async start(): Promise<void> {
    let acquiredHere = false;
    if (this.db && !this.#ownerLease) {
      this.#ownerLease = await acquireLegacyConsumerOwnership({
        db: this.db,
        ...(this.ownerLockPath ? { ownerLockPath: this.ownerLockPath } : {}),
      });
      acquiredHere = true;
    }
    try {
      await this.receiptProcessor.start();
      await this.toolCallsDispatcher?.start();
      if (this.blockingGate) {
        await this.blockingGate.start();
      }
      if (this.agentOutput) {
        if (!this.connection?.registerAgentHook) throw new Error("agent_hook_transport_unavailable");
        this.#closeAgentHook = this.connection.registerAgentHook(event => this.agentOutput!.handle(event),
          () => { process.stderr.write("[gateway:agent-hook] invocation unavailable\n"); });
      }
      this.#closeRegistryListener = this.registry.onReload((reload) => {
        if (reload.activated) {
          this.#registerBridge();
          this.#syncToolCallsAgentHook();
        }
      });
      await this.registry.start();
      if (!this.#closeBridge) this.#registerBridge();
      this.#syncToolCallsAgentHook();
      await this.connection?.ready;
    } catch (error) {
      if (acquiredHere) {
        this.#ownerLease?.release();
        this.#ownerLease = undefined;
      }
      throw error;
    }
    this.#receiptRetry = this.receiptProcessor.retryPending().catch((error) => {
      process.stderr.write(`Gateway hook receipt retry failed: ${String(error)}\n`);
      return 0;
    });
  }

  /** Own the shared production gate and nonblocking outbound consumer for this service lifetime. */
  startOutboundFanout(options: {
    db: Client;
    store: HotCacheStore;
    fanout: SessionFanoutHub;
    env?: NodeJS.ProcessEnv;
  }): Promise<void> {
    if (this.#closed) return Promise.reject(new Error("outbound_gate_unavailable"));
    this.#outboundStart ??= (async () => {
      if (!this.verdictStore) throw new Error("outbound_gate_verdict_store_unavailable");
      this.#outboundFanout = options.fanout;
      await configureGatewayOutboundGate({ ...options, verdictStore: this.verdictStore });
      await options.fanout.attachHotCache(options.store);
    })();
    return this.#outboundStart;
  }

  generation(): string {
    return this.registry.snapshot().generation;
  }

  errors(): readonly string[] {
    return this.registry.errors();
  }

  reload(): Promise<HookRegistryReload> {
    return this.registry.reload();
  }

  hasEnabledAfterReceiptHooks(): boolean {
    return this.registry
      .snapshot()
      .hooks.some((hook) => hook.enabled && hook.event === "after_receipt");
  }

  afterReceipt(
    event: CanonicalProjectionEvent,
    opts?: { obligationRecorded?: boolean },
  ): Promise<unknown> {
    return this.receiptProcessor.accept(event, opts);
  }

  async evaluateBeforeSend(
    message: HookMessage,
    evaluationId = `he_prompt_${randomUUID()}`,
    options?: { excludeHookIds?: readonly string[] },
  ): Promise<BeforeSendOutcome> {
    const excluded = options?.excludeHookIds?.length ? new Set(options.excludeHookIds) : undefined;
    const hasBeforeSend = this.registry
      .snapshot()
      .hooks.some(
        (hook) =>
          hook.enabled &&
          hook.event === "before_send" &&
          !(excluded?.has(hook.id)) &&
          hookMatchesMessage(hook, message),
      );
    if (!hasBeforeSend) {
      return { action: "continue", message, executedBy: [] };
    }
    return this.engine.run(createBeforeSendAdapter(), message, {
      evaluationId,
      messageId: evaluationId,
      ...(options?.excludeHookIds?.length ? { excludeHookIds: options.excludeHookIds } : {}),
    });
  }

  /** Read-only sanitized health/resilience status for this hook service. */
  status(): GatewayHookServiceStatus {
    const receipts = this.receiptProcessor.status();
    const blockingGate = this.#outboundFanout?.outboundGateStatus() ?? this.blockingGate?.status();
    return {
      status:
        receipts.status === "degraded" || blockingGate?.status === "degraded"
          ? "degraded"
          : "ok",
      lastError: receipts.lastError,
      since: receipts.since,
      consecutiveFailures: receipts.consecutiveFailures,
      pendingReceipts: receipts.pendingCount,
      abandonedReceipts: receipts.abandonedCount,
      ...(blockingGate ? { blockingGate } : {}),
    };
  }

  async list(includePrivate: boolean): Promise<Record<string, unknown>> {
    const snapshot = this.registry.snapshot();
    return {
      generation: snapshot.generation,
      createdAt: snapshot.createdAt,
      errors: includePrivate
        ? [...this.registry.errors()]
        : publicRegistryErrors(this.registry.errors()),
      includePrivate,
      hooks: snapshot.hooks.map((hook) => hookView(hook, includePrivate)),
    };
  }

  async publicKey(): Promise<Record<string, unknown>> {
    return {
      algorithm: "ed25519",
      keyId: this.signer.keyId,
      publicKey: this.signer.publicKeyPem(),
    };
  }

  async audit(limit: number, includePrivate = true): Promise<Record<string, unknown>> {
    const executions = (await this.auditStore.executions(limit)).map((execution) => {
      const executedBy = execution.executedBy;
      const view = {
        ...execution,
        verified: isHookExecutedBy(executedBy)
          ? verifyHookExecution(executedBy, execution.event, this.signer.publicKey)
          : false,
      };
      if (includePrivate) return view;
      const { result: _privateResult, ...redacted } = view;
      return redacted;
    });
    const verdicts = this.verdictStore
      ? await this.verdictStore.listRecent(normalizedLimit(limit))
      : [];
    return {
      keyId: this.signer.keyId,
      limit: normalizedLimit(limit),
      includePrivate,
      executions,
      pendingReceipts: includePrivate
        ? await this.auditStore.pendingReceipts()
        : (await this.auditStore.pendingReceipts()).map(publicReceiptView),
      verdicts,
    };
  }

  async close(): Promise<void> {
    if (this.#closed) return;
    this.#closed = true;
    this.#clearToolCallsRetryTimer();
    const failures: unknown[] = [];
    const attempt = async (run: () => unknown | Promise<unknown>) => {
      try { await run(); } catch (error) { failures.push(error); }
    };
    // Both launchers quiesce intake first. Keep configured policy reserved even if drain/close fails.
    await attempt(() => this.#outboundStart);
    await attempt(() => this.#outboundFanout?.stopIntake());
    await attempt(() => this.#outboundFanout?.detachOutboundGate());
    await attempt(() => this.#outboundFanout?.detachHotCache());
    await attempt(() => this.blockingGate?.close());
    await attempt(() => { this.#closeToolCallsAgentHook?.(); this.#closeToolCallsAgentHook = undefined; });
    await attempt(() => this.toolCallsDispatcher?.close());
    await attempt(() => { this.#closeAgentHook?.(); this.#closeAgentHook = undefined; });
    await attempt(() => this.agentOutput?.close());
    await attempt(() => { this.#closeBridge?.(); this.#closeBridge = undefined; });
    await attempt(() => { this.#closeRegistryListener?.(); this.#closeRegistryListener = undefined; });
    await attempt(() => this.registry.close());
    await attempt(() => this.registry.settled());
    await attempt(() => this.engine.settled());
    await attempt(() => this.#receiptRetry);
    await attempt(() => this.receiptProcessor.close());
    await attempt(() => {
      this.#ownerLease?.release();
      this.#ownerLease = undefined;
    });
    if (failures.length > 0) throw new AggregateError(failures, "gateway_hook_service_close_failed");
  }

  #registerBridge(): void {
    if (!this.connection || isCoreOwnedHooks()) return;
    const previous = this.#closeBridge;
    const next = registerGatewayHookBridge({
      connection: this.connection,
      engine: this.engine,
      generation: () => this.generation(),
      activeEvents: () => this.#activeBridgeEvents(),
      failClosedEvents: () => this.#failClosedBridgeEvents(),
      eventTimeoutsMs: () => this.#bridgeEventTimeoutsMs(),
    });
    this.#closeBridge = next;
    previous?.();
  }

  #activeBridgeEvents(): string[] {
    const active = new Set<string>();
    for (const hook of this.registry.snapshot().hooks) {
      if (hook.enabled && (hook.event === "before_send" || hook.event === "before_auto_reply")) {
        active.add(hook.event);
      }
    }
    return [...active].sort();
  }

  #failClosedBridgeEvents(): string[] {
    const failClosed = new Set<string>();
    for (const hook of this.registry.snapshot().hooks) {
      if (
        hook.enabled &&
        hook.onFailure === "reject" &&
        (hook.event === "before_send" || hook.event === "before_auto_reply")
      ) {
        failClosed.add(hook.event);
      }
    }
    return [...failClosed].sort();
  }

  #bridgeEventTimeoutsMs(): Record<string, number> {
    const totals: Record<string, number> = {};
    for (const hook of this.registry.snapshot().hooks) {
      if (!hook.enabled) continue;
      if (hook.event !== "before_send" && hook.event !== "before_auto_reply") continue;
      totals[hook.event] = (totals[hook.event] ?? 0) + hook.timeoutMs;
    }
    const budgets: Record<string, number> = {};
    for (const [event, totalMs] of Object.entries(totals)) {
      budgets[event] = totalMs + 1_000;
    }
    return budgets;
  }

  /** Release Gateway recorder reservation of `agent.output` (for example once daemon takeover
   * yields Gateway recording to read-only after probe release) so direct `tool_calls`
   * observation can attach without competing with the ownership probe. */
  releaseRecorderAgentHookOwnership(): void {
    this.recorderOwnsAgentHook = false;
    this.#clearToolCallsRetryTimer();
    this.#syncToolCallsAgentHook();
  }

  #clearToolCallsRetryTimer(): void {
    if (this.#toolCallsRetryTimer) {
      clearTimeout(this.#toolCallsRetryTimer);
      this.#toolCallsRetryTimer = undefined;
    }
    this.#toolCallsRetryAttempt = 0;
  }

  #scheduleToolCallsAttachRetry(): void {
    if (this.#closed || this.#toolCallsRetryTimer) return;
    const baseMs = Math.max(10, this.toolCallsAttachRetryMs);
    const delayMs = Math.min(baseMs * 2 ** Math.min(this.#toolCallsRetryAttempt, 3), baseMs * 8);
    this.#toolCallsRetryAttempt += 1;
    this.#toolCallsRetryTimer = setTimeout(() => {
      this.#toolCallsRetryTimer = undefined;
      this.#syncToolCallsAgentHook();
    }, delayMs);
    this.#toolCallsRetryTimer.unref?.();
  }

  #syncToolCallsAgentHook(): void {
    if (this.#closed || !this.toolCallsDispatcher) {
      this.#clearToolCallsRetryTimer();
      return;
    }
    const wantsDirect =
      !this.agentOutput &&
      !this.recorderOwnsAgentHook &&
      this.toolCallsDispatcher.hasEnabledHooks();
    if (!wantsDirect) {
      this.#clearToolCallsRetryTimer();
      if (this.#closeToolCallsAgentHook) {
        this.#closeToolCallsAgentHook();
        this.#closeToolCallsAgentHook = undefined;
      }
      return;
    }
    if (this.#closeToolCallsAgentHook) {
      this.#clearToolCallsRetryTimer();
      return;
    }
    const conn = this.resolveConnection?.() ?? this.connection;
    if (!conn?.registerAgentHook) {
      if (this.resolveConnection) {
        this.#scheduleToolCallsAttachRetry();
      }
      return;
    }
    try {
      this.#closeToolCallsAgentHook = conn.registerAgentHook(
        (event) => this.toolCallsDispatcher!.observeAgentHookEvent(event),
        () => {},
      );
      this.#clearToolCallsRetryTimer();
    } catch {
      // Another consumer (e.g. PACT recording or an in-flight probe) currently holds the slot;
      // retry while a live connector resolver is configured so direct observation attaches once free.
      if (this.resolveConnection) {
        this.#scheduleToolCallsAttachRetry();
      }
    }
  }
}

export async function createGatewayHookService(
  options: GatewayHookServiceOptions,
): Promise<GatewayHookService> {
  const now = options.now ?? Date.now;
  const registry = new HookRegistry({
    directory: options.hooksDirectory ?? join(options.nexusHome, "gateway", "hooks.d"),
    supportedEvents: SUPPORTED_EVENTS,
    now,
  });
  const signer = await HookSigner.loadOrCreate(join(options.nexusHome, "gateway", "keys"));
  const auditStore = new HookAuditStore(options.db);
  const observer = auditObserver(auditStore);
  const rawRunner = options.runner ?? new LocalCommandRunner();
  const runner = new AttestedHookRunner(
    rawRunner,
    auditStore,
    signer,
    now,
  );
  const engine = new HookEngine({
    snapshot: () => registry.snapshot(),
    runner,
    observer,
    now,
  });
  const metaCache = new Map<string, { at: number; meta: ToolCallAgentMeta | undefined }>();
  const resolveAgentMeta = async (agentId: string, sessionId: string): Promise<ToolCallAgentMeta | undefined> => {
    const key = `${agentId}\0${sessionId}`;
    const cached = metaCache.get(key);
    const ts = now();
    if (cached && ts - cached.at < 30_000) return cached.meta;
    let meta: ToolCallAgentMeta | undefined;
    try {
      let agentName: string | undefined;
      let activeSessionId: string | undefined;
      if (agentId) {
        try {
          const idRes = await options.db.execute({
            sql: "SELECT name, active_session_id FROM identities_directory_v1 WHERE agent_id = ? LIMIT 1",
            args: [agentId],
          });
          const nameRow = idRes.rows[0];
          if (typeof nameRow?.name === "string" && nameRow.name.trim()) {
            agentName = nameRow.name.trim();
          }
          if (typeof nameRow?.active_session_id === "string" && nameRow.active_session_id.trim()) {
            activeSessionId = nameRow.active_session_id.trim();
          }
        } catch {
          // `identities_directory_v1` is an optional plugin view.
        }
      }
      const lookupSessionId = sessionId || activeSessionId || "";
      let harness: string | undefined;
      let cwd: string | undefined;
      if (lookupSessionId || agentId) {
        try {
          const sessRes = await options.db.execute({
            sql: `SELECT name, harness, cwd
                  FROM core_shared_sessions_v1
                  WHERE session_id = ? OR agent_id = ?
                  ORDER BY CASE WHEN session_id = ? THEN 0 ELSE 1 END, active DESC, started_at DESC
                  LIMIT 1`,
            args: [lookupSessionId, agentId, lookupSessionId],
          });
          const sessRow = sessRes.rows[0];
          if (!agentName && typeof sessRow?.name === "string" && sessRow.name.trim()) {
            agentName = sessRow.name.trim();
          }
          if (typeof sessRow?.harness === "string" && sessRow.harness.trim()) {
            harness = sessRow.harness.trim();
          }
          if (typeof sessRow?.cwd === "string" && sessRow.cwd.trim()) {
            cwd = sessRow.cwd.trim();
          }
        } catch {
          // Fall through to core_shared_runtime_status_v1 if needed.
        }
      }
      if (!harness && (lookupSessionId || agentId)) {
        try {
          const rtRes = await options.db.execute({
            sql: `SELECT r.harness
                  FROM core_shared_runtime_status_v1 r
                  WHERE r.session_id = ? OR r.runtime_id = ? OR r.agent_id = ?
                  ORDER BY CASE WHEN r.session_id = ? OR r.runtime_id = ? THEN 0 ELSE 1 END,
                           r.updated_at DESC,
                           r.runtime_id ASC
                  LIMIT 1`,
            args: [lookupSessionId, lookupSessionId, agentId, lookupSessionId, lookupSessionId],
          });
          const rtRow = rtRes.rows[0];
          if (typeof rtRow?.harness === "string" && rtRow.harness.trim()) {
            harness = rtRow.harness.trim();
          }
        } catch {
          // Ignore unavailable view.
        }
      }
      if (agentName || harness || cwd) {
        meta = { ...(agentName ? { agentName } : {}), ...(harness ? { harness } : {}), ...(cwd ? { cwd } : {}) };
      }
    } catch {
      meta = undefined;
    }
    if (metaCache.size >= 512) {
      const oldest = metaCache.keys().next().value;
      if (oldest !== undefined) metaCache.delete(oldest);
    }
    metaCache.set(key, { at: ts, meta });
    return meta;
  };
  const toolCallsDispatcher = new ToolCallsHookDispatcher({
    snapshot: () => registry.snapshot(),
    runner: rawRunner,
    ...(options.hotCache ? { hotCache: options.hotCache } : {}),
    now,
    resolveAgentMeta,
  });
  const receiptProcessor = new AfterReceiptProcessor(options.db, {
    execute: (request) => executeAfterReceipt(engine, request),
    mergeDaemon: options.mergeDaemon ?? createDaemonHookMetadataMerger({
      nexusHome: options.nexusHome,
    }),
    generation: () => registry.snapshot().generation,
    hasEnabledHooks: () =>
      registry.snapshot().hooks.some((hook) => hook.enabled && hook.event === "after_receipt"),
    now,
    ...(options.retryInitialDelayMs !== undefined ? { retryInitialDelayMs: options.retryInitialDelayMs } : {}),
    ...(options.retryMaxDelayMs !== undefined ? { retryMaxDelayMs: options.retryMaxDelayMs } : {}),
    ...(options.maxMergeAttempts !== undefined ? { maxMergeAttempts: options.maxMergeAttempts } : {}),
    ...(options.hotCache ? { hotCache: options.hotCache } : {}),
  });
  const verdictStore = options.verdictStore ?? new GatewayHookVerdictRepo(options.db);
  const service = new GatewayHookService(
    registry,
    signer,
    auditStore,
    engine,
    receiptProcessor,
    options.connection,
    options.agentOutput ? new AgentEventHook(options.agentOutput) : undefined,
    options.blockingGate,
    verdictStore,
    toolCallsDispatcher,
    options.db,
    options.ownerLockPath,
    options.recorderOwnsAgentHook ?? (await recorderOwnsAgentHook(options.nexusHome)),
    options.resolveConnection,
    options.toolCallsAttachRetryMs,
  );
  try {
    await service.start();
    return service;
  } catch (error) {
    await service.close().catch(() => undefined);
    throw error;
  }
}

class AttestedHookRunner implements HookRunner {
  constructor(
    private readonly runner: HookRunner,
    private readonly store: HookAuditStore,
    private readonly signer: HookSigner,
    private readonly now: () => number,
  ) {}

  async run(hook: HookManifest, invocation: Parameters<HookRunner["run"]>[1]): Promise<unknown> {
    let existing: HookExecutionRecord | undefined;
    try {
      existing = await this.store.execution(invocation.invocationId);
    } catch (error) {
      warnHookAuditFailure("lookup execution", invocation.invocationId, error);
    }
    if (existing) {
      requireInvocationMatch(existing, hook, invocation);
      if (existing.outcome === "completed") {
        if (!("result" in existing) || !isHookExecutedBy(existing.executedBy)) {
          throw new Error(`completed hook invocation ${invocation.invocationId} is incomplete`);
        }
        return hookRunnerExecution(existing.result, existing.executedBy);
      }
      if (existing.outcome === "running") {
        throw new Error(
          `hook invocation ${invocation.invocationId} has an ambiguous interrupted execution`,
        );
      }
    }
    const startedAt = this.now();
    let artifactDigest: string;
    try {
      artifactDigest = await digestHookArtifact(hook);
    } catch (error) {
      const completedAt = this.now();
      const executedBy = this.signer.attest({
        invocationId: invocation.invocationId,
        hook,
        event: invocation.event,
        artifactDigest: "unavailable",
        startedAt,
        completedAt,
        outcome: failureOutcome(hook),
      });
      await recordExecutionBestEffort(this.store, {
        invocationId: invocation.invocationId,
        evaluationId: evaluationId(invocation),
        hookId: hook.id,
        event: invocation.event,
        artifactDigest: "unavailable",
        startedAt,
        completedAt,
        outcome: failureOutcome(hook),
        executedBy,
      });
      throw new HookRunnerFailure(errorMessage(error), executedBy, error);
    }

    try {
      await this.store.startExecution({
        invocationId: invocation.invocationId,
        evaluationId: evaluationId(invocation),
        hookId: hook.id,
        event: invocation.event,
        artifactDigest,
        startedAt,
      });
    } catch (error) {
      if (isHookAuditIntegrityError(error)) throw error;
      warnHookAuditFailure("start execution", invocation.invocationId, error);
    }

    let output: unknown;
    try {
      output = await this.runner.run(hook, invocation);
    } catch (error) {
      const completedAt = this.now();
      const executedBy = this.signer.attest({
        invocationId: invocation.invocationId,
        hook,
        event: invocation.event,
        artifactDigest,
        startedAt,
        completedAt,
        outcome: failureOutcome(hook),
      });
      await recordExecutionBestEffort(this.store, {
        invocationId: invocation.invocationId,
        evaluationId: evaluationId(invocation),
        hookId: hook.id,
        event: invocation.event,
        artifactDigest,
        startedAt,
        completedAt,
        outcome: failureOutcome(hook),
        executedBy,
      });
      throw new HookRunnerFailure(errorMessage(error), executedBy, error);
    }

    const completedAt = this.now();
    const executedBy = this.signer.attest({
      invocationId: invocation.invocationId,
      hook,
      event: invocation.event,
      artifactDigest,
      startedAt,
      completedAt,
      outcome: "completed",
    });
    await recordExecutionBestEffort(this.store, {
      invocationId: invocation.invocationId,
      evaluationId: evaluationId(invocation),
      hookId: hook.id,
      event: invocation.event,
      artifactDigest,
      startedAt,
      completedAt,
      outcome: "completed",
      executedBy,
      result: output,
    });
    return hookRunnerExecution(output, executedBy);
  }
}

function auditObserver(store: HookAuditStore): HookPipelineObserver {
  return {
    async begin(input) {
      let record: HookEvaluationRecord;
      try {
        record = await store.beginEvaluation({
          evaluationId: input.context.evaluationId,
          messageId: input.context.messageId,
          event: input.event,
          registryGeneration: input.generation,
          originalMessage: input.originalMessage,
          startedAt: input.startedAt,
        });
      } catch (error) {
        if (isHookAuditIntegrityError(error)) throw error;
        warnHookAuditFailure("begin evaluation", input.context.evaluationId, error);
        return undefined;
      }
      const checkpoint = {
        context: {
          evaluationId: record.evaluationId,
          messageId: record.messageId,
        },
        generation: record.registryGeneration,
      };
      if (record.state !== "completed") return checkpoint;
      if (!("completedResult" in record)) {
        throw new Error(`completed hook evaluation ${record.evaluationId} has no stored result`);
      }
      return { ...checkpoint, completedOutput: record.completedResult };
    },
    async complete(context, completedAt, output) {
      try {
        await store.completeEvaluation(context.evaluationId, completedAt, output);
      } catch (error) {
        warnHookAuditFailure("complete evaluation", context.evaluationId, error);
      }
    },
    async fail(context, completedAt) {
      try {
        await store.failEvaluation(context.evaluationId, completedAt);
      } catch (error) {
        warnHookAuditFailure("fail evaluation", context.evaluationId, error);
      }
    },
  };
}

async function recordExecutionBestEffort(
  store: HookAuditStore,
  input: HookExecutionInput,
): Promise<void> {
  try {
    await store.recordExecution(input);
  } catch (error) {
    if (isHookAuditIntegrityError(error)) throw error;
    warnHookAuditFailure("record execution", input.invocationId, error);
  }
}

function isHookAuditIntegrityError(error: unknown): boolean {
  if (!(error instanceof Error)) return false;
  return (
    error.message.startsWith("hook evaluation ID collision for ") ||
    error.message.startsWith("hook invocation ID collision for ") ||
    /^hook invocation .+ is already /.test(error.message)
  );
}

function warnHookAuditFailure(operation: string, id: string, error: unknown): void {
  process.stderr.write(
    `[gateway:hooks] audit ${operation} failed for ${id}: ${errorMessage(error)}\n`,
  );
}

function executeAfterReceipt(engine: HookEngine, request: HookAfterReceiptRequest) {
  return engine.run(createAfterReceiptAdapter(), request, {
    evaluationId: request.invocationId,
    messageId: request.receipt.messageId,
  });
}

function evaluationId(invocation: { evaluationId?: unknown; invocationId: string }): string {
  return typeof invocation.evaluationId === "string"
    ? invocation.evaluationId
    : invocation.invocationId;
}

function hookView(hook: HookManifest, includePrivate: boolean): Record<string, unknown> {
  if (includePrivate) return structuredClone(hook) as unknown as Record<string, unknown>;
  return {
    version: hook.version,
    id: hook.id,
    event: hook.event,
    order: hook.order,
    timeoutMs: hook.timeoutMs,
    onFailure: hook.onFailure,
    enabled: hook.enabled,
    handler: { kind: hook.handler.kind },
  };
}

function isHookExecutedBy(value: unknown): value is HookExecutedBy {
  return isPlainObject(value) && typeof value.invocationId === "string";
}

function normalizedLimit(limit: number): number {
  return Number.isSafeInteger(limit) && limit > 0 ? Math.min(limit, 500) : 100;
}

function publicRegistryErrors(errors: readonly string[]): string[] {
  return errors.length === 0 ? [] : [`${errors.length} hook manifest error(s)`];
}

function publicReceiptView(receipt: HookReceiptRecord) {
  return {
    messageId: receipt.messageId,
    invocationId: receipt.invocationId,
    state: receipt.state,
    claimedAt: receipt.claimedAt,
    attempts: receipt.attempts,
  };
}

function failureOutcome(hook: HookManifest): "continued_failure" | "failed" {
  return hook.onFailure === "continue" ? "continued_failure" : "failed";
}

function requireInvocationMatch(
  execution: HookExecutionRecord,
  hook: HookManifest,
  invocation: Parameters<HookRunner["run"]>[1],
): void {
  if (
    execution.evaluationId !== evaluationId(invocation) ||
    execution.hookId !== hook.id ||
    execution.event !== invocation.event
  ) {
    throw new Error(`hook invocation ID collision for ${invocation.invocationId}`);
  }
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

function resolveNexusHome(env: NodeJS.ProcessEnv = process.env): string {
  return env.NEXUS_HOME?.trim() || join(homedir(), ".nexus");
}

let processService: Promise<GatewayHookService> | undefined;
let recorderAgentHookReleased = false;

export function startGatewayHookService(): Promise<GatewayHookService> {
  if (!processService) {
    const pending = startProcessHookService().catch((error) => {
      if (processService === pending) processService = undefined;
      throw error;
    });
    processService = pending;
  }
  return processService;
}

export async function getActiveGatewayHookService(): Promise<GatewayHookService | undefined> {
  if (!processService) return undefined;
  try {
    return await processService;
  } catch {
    return undefined;
  }
}

/** Notify the active Gateway hook service that Gateway recording has yielded to read-only and
 * released its ownership probe / writer registration on `agent.output`. */
export async function releaseGatewayRecorderAgentHookOwnership(): Promise<void> {
  recorderAgentHookReleased = true;
  const target = processService;
  if (!target) return;
  try {
    const active = await target;
    if (processService !== target || !recorderAgentHookReleased) return;
    active.releaseRecorderAgentHookOwnership();
  } catch {
    // Hook service failed to start; nothing to release.
  }
}

export async function stopGatewayHookService(): Promise<void> {
  const pending = processService;
  processService = undefined;
  recorderAgentHookReleased = false;
  setGatewayHookDiagnostics(undefined);
  setGatewayBlockingGateStatus(undefined);
  setGatewayBeforeSendEvaluator(undefined);
  await (await pending)?.close();
}

/** Both production launchers use this idempotent helper before releasing the pruning barrier. */
export async function startGatewayOutboundFanout(
  service: GatewayHookService,
  store: HotCacheStore,
  options: { db?: Client; fanout?: SessionFanoutHub; env?: NodeJS.ProcessEnv } = {},
): Promise<void> {
  await service.startOutboundFanout({
    db: options.db ?? await getGatewayStore(),
    store,
    fanout: options.fanout ?? sessionFanout,
    ...(options.env ? { env: options.env } : {}),
  });
}

async function startProcessHookService(): Promise<GatewayHookService> {
  if (process.env.NEXUS_OUTBOUND_HOOKS !== undefined) sessionFanout.requireOutboundGate();
  const resolveConnection = (): GatewayHookConnection | undefined => {
    const live = sharedDaemonPushConnector() as DaemonPushConnection | undefined;
    return live?.registerHooks || live?.registerAgentHook
      ? (live as GatewayHookConnection)
      : undefined;
  };
  const connection = resolveConnection();
  const agentOutput = agentHookConfig();
  const hotCache = getGatewayHotCache();
  const db = await getGatewayStore();
  const nexusHome = resolveNexusHome();
  const service = await createGatewayHookService({
    db,
    nexusHome,
    ...(hotCache ? { hotCache } : {}),
    ...(agentOutput ? { agentOutput } : {}),
    ...(connection ? { connection } : {}),
    resolveConnection,
    recorderOwnsAgentHook: !recorderAgentHookReleased && (await recorderOwnsAgentHook(nexusHome)),
  });
  try {
    if (process.env.NEXUS_OUTBOUND_HOOKS !== undefined && !hotCache) {
      sessionFanout.requireOutboundGate();
      throw new Error("outbound_gate_hotcache_unavailable");
    }
    if (hotCache) await startGatewayOutboundFanout(service, hotCache, { db });
    setGatewayHookDiagnostics(service, () => service.status());
    setGatewayBeforeSendEvaluator((message, evalId, options) =>
      service.evaluateBeforeSend(message, evalId, options),
    );
    return service;
  } catch (error) {
    await service.close().catch(() => undefined);
    throw error;
  }
}
