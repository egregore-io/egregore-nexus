// Daemon-owned command ingress.
//
// Production gateway producers submit over the daemon's boot-scoped local IPC
// endpoint. A direct Client can be injected only by focused unit tests exercising
// the legacy row/receipt algorithms without opening the canonical store.
import { randomUUID } from "node:crypto";
import { storedClientKey } from "@server/identity/clientKeyHandle";
import { isDeepStrictEqual } from "node:util";

import type { Client } from "@libsql/client";

import { GatewayError } from "@server/api/http";
import {
  callDaemonCommand,
  callDaemonEnqueue,
  DaemonIpcError,
  readDaemonBootId,
  type DaemonIpcCaller,
  type DaemonIpcCallOptions,
  type DaemonIpcCommandOptions,
  type DeviceCallerAuthority,
} from "@server/daemon/ipc";
import type {
  CommandIntentSender,
  GatewayCallerIdentity,
} from "@server/api/http";
import { Kind, Locality, Tier } from "@shared/types";
import { hasOperatorAuthority } from "../permissions/authorize";
import { dottedEntityKind } from "@server/identity/entityKind";
import { beginIngress, settleIngress, type GatewayIngressRow } from "@server/store/repos/ingress";
import {
  gatewayPushEvents,
  type AgentLifecycleAction,
  type AgentLifecyclePhase,
} from "@server/agui/pushEventsBus.mjs";
import { currentTraceId, sanitizeTraceId } from "@server/logging/nexusLogsDb";

export const COMMAND_KINDS = {
  messagePostSend: "message.post.send",
  metadataSet: "metadata.set",
  notificationNotify: "notification.notify",
  notificationSend: "notification.send",
  inboxConsume: "inbox.consume",
  inboxAck: "inbox.ack",
  inboxAckThreads: "inbox.ack_threads",
  identityRegister: "identity.register",
  identityRename: "identity.rename",
  presenceStatus: "presence.status",
  presenceHeartbeat: "presence.heartbeat",
  topicSubscribe: "topic.subscribe",
  topicUnsubscribe: "topic.unsubscribe",
  threadCreate: "thread.create",
  threadJoin: "thread.join",
  threadLeave: "thread.leave",
  threadArchive: "thread.archive",
  threadDelete: "thread.delete",
  threadRename: "thread.rename",
  threadAddMember: "thread.add_member",
  threadRemoveMember: "thread.remove_member",
  harnessPrompt: "harness.prompt",
  harnessSteer: "harness.steer",
  harnessInterrupt: "harness.interrupt",
  harnessCompact: "harness.compact",
  harnessModel: "harness.model",
  harnessClear: "harness.clear",
  harnessSlashCommand: "harness.slash_command",
  harnessWarm: "harness.warm",
  harnessSwitchMode: "harness.switch_mode",
  harnessRevive: "harness.revive",
  harnessRecover: "harness.recover",
  harnessRemove: "harness.remove",
  harnessRestart: "harness.restart",
  harnessStop: "harness.stop",
  adminSpawn: "admin.spawn",
  adminRemove: "admin.remove",
  adminEvict: "admin.evict",
  adminDelete: "admin.delete",
  adminAssignRole: "admin.assign_role",
  adminAssignProject: "admin.assign_project",
  adminGrantTier: "admin.grant_tier",
  adminChannel: "admin.channel",
  adminRoute: "admin.route",
  adminMonitor: "admin.monitor",
  agentGrantAccess: "agent.grant_access",
  agentRevokeAccess: "agent.revoke_access",
  agentTransferOwner: "agent.transfer_owner",
  agentCredentialCreate: "agent.credential.create",
  agentCredentialRevoke: "agent.credential.revoke",
  sourceRegister: "source.register",
  sourceEnable: "source.enable",
  sourceDisable: "source.disable",
  sourceRotate: "source.rotate",
  sourceRemove: "source.remove",
  sourcePush: "source.push",
  mcpHubGrant: "mcp_hub.grant",
  mcpHubRevoke: "mcp_hub.revoke",
  mcpHubReset: "mcp_hub.reset",
  mcpHubList: "mcp_hub.list",
  mcpHubEffective: "mcp_hub.effective",
  mcpHubAudit: "mcp_hub.audit",
  mcpHubGlobal: "mcp_hub.global",
  mcpHubSetGlobal: "mcp_hub.set_global",
  mcpHubMigrateAuthority: "mcp_hub.migrate_authority",
} as const;

type DbProvider = Client | (() => Client | Promise<Client>);

export interface CommandIngressOptions {
  /** Explicit direct-store unit-test seam; production must leave this unset. */
  db?: DbProvider;
  /** Gateway-local idempotency journal around daemon IPC. */
  ingressDb?: DbProvider;
  /** Bounded wait for the daemon worker to complete the row. */
  timeoutMs?: number;
  /** Poll cadence while waiting for `done` or `error`. */
  pollIntervalMs?: number;
  /** Test seam for deterministic command ids. */
  genCommandId?: () => string;
  /** Test seam for deterministic timeouts. */
  now?: () => number;
  /** Test seam that avoids real timers in direct unit tests. */
  sleep?: (ms: number) => Promise<void>;
  /** Return this result instead of timing out when the command is in the named status. */
  timeoutResultsByStatus?: Record<string, unknown>;
  /** Nexus home containing the daemon's boot-scoped IPC manifest. */
  nexusHome?: string;
  /** Test seam for a held daemon command call. Production uses `callDaemonCommand`. */
  daemonCommand?: (
    kind: string,
    params: unknown,
    caller: DaemonIpcCaller,
    options: DaemonIpcCommandOptions,
  ) => Promise<unknown>;
  /** Test seam for a durable-acceptance daemon call. Production uses `callDaemonEnqueue`. */
  daemonEnqueue?: (
    kind: string,
    params: unknown,
    caller: DaemonIpcCaller,
    options: DaemonIpcCommandOptions,
  ) => Promise<unknown>;
  /** Test seam for the daemon boot epoch used by human-principal rebinding. */
  daemonBootId?: (options?: DaemonIpcCallOptions) => Promise<string>;
}

interface CommandPollRow {
  status: string;
  revision: number;
  resultJson?: string;
  errorJson?: string;
}

/** Stable receipt returned as soon as a command row exists durably. */
export interface CommandEnqueueReceipt {
  commandId: string;
  status: string;
  createdAt: number;
  revision: number;
  sessionId?: string;
  seq: number;
}

interface CommandCallerRow {
  project: string;
  name: string;
  sessionId?: string;
  agentId?: string;
  runtimeId?: string;
  clientKey?: string;
  kind: Kind;
  locality: Locality;
  access?: string;
  principalId?: string;
  tier: string;
  deviceAuthority?: DeviceCallerAuthority;
}

const DEFAULT_TIMEOUT_MS = 10_000;
const SPAWN_TIMEOUT_MS = 120_000;
const DEFAULT_POLL_INTERVAL_MS = 100;

interface HumanDaemonBinding {
  bootId: string;
  sessionId: string;
}

const humanDaemonBindings = new Map<string, HumanDaemonBinding>();
const pendingHumanRebinds = new Map<string, Promise<HumanDaemonBinding>>();

/** Build a generic command sender backed by `command_intents`. */
export function createCommandIngressSubmitter(
  opts: CommandIngressOptions = {},
): CommandIntentSender {
  return {
    submit: (kind, req, caller, submitOpts) =>
      submitCommandIntent(kind, req, caller, opts, submitOpts?.idempotencyKey),
    enqueue: (kind, req, caller, enqueueOpts) =>
      enqueueCommandIntent(
        kind,
        req,
        caller,
        opts,
        enqueueOpts?.idempotencyKey,
        enqueueOpts?.retryFailed,
      ),
  };
}

/** Operator runtime lifecycle kinds (POST /agents/:id/lifecycle); one shared idempotency domain. */
export const LIFECYCLE_COMMAND_KINDS: ReadonlySet<string> = new Set([
  COMMAND_KINDS.harnessStop, COMMAND_KINDS.harnessRestart, COMMAND_KINDS.harnessRevive,
  COMMAND_KINDS.harnessRecover,
]);

/** Non-message operator actions that share one action/trace ID end-to-end. */
export const NON_MESSAGE_ACTION_KINDS: ReadonlySet<string> = new Set([
  COMMAND_KINDS.harnessInterrupt,
  COMMAND_KINDS.harnessStop,
  COMMAND_KINDS.harnessSteer,
  COMMAND_KINDS.harnessCompact,
  COMMAND_KINDS.harnessModel,
  COMMAND_KINDS.harnessSwitchMode,
  COMMAND_KINDS.harnessClear,
  COMMAND_KINDS.harnessSlashCommand,
]);

function withActionTraceId(kind: string, req: unknown): unknown {
  if (!NON_MESSAGE_ACTION_KINDS.has(kind)) return req;
  if (!req || typeof req !== "object" || Array.isArray(req)) return req;
  const record = req as Record<string, unknown>;
  const existing =
    sanitizeTraceId(typeof record.actionId === "string" ? record.actionId : undefined) ??
    sanitizeTraceId(typeof record.traceId === "string" ? record.traceId : undefined) ??
    sanitizeTraceId(currentTraceId());
  if (!existing) return req;
  if (record.actionId === existing && record.traceId === existing) return req;
  return {
    ...record,
    actionId: existing,
    traceId: existing,
  };
}

/** Operator lifecycle (session stop, restart, resume, recover) needs operator authority: an explicit
 *  human admin or (T-1296) a privileged agent; an absent kind is never authority. */
export function assertLifecycleOperator(
  caller: GatewayCallerIdentity | undefined,
): asserts caller is GatewayCallerIdentity {
  if (!caller) throw new GatewayError(401, "agent lifecycle requires an authenticated operator");
  if (!hasOperatorAuthority(caller)) {
    throw new GatewayError(403, "agent lifecycle requires a human admin operator or a privileged agent");
  }
}

/**
 * Submit one daemon command intent and return the daemon-written result.
 *
 * Callers must pass an explicit Principal. Local zero-login is represented by
 * `localOperatorCaller()` in the local web facet, not by a hidden fallback here.
 */
export async function submitCommandIntent<T = unknown>(
  kind: string,
  req: unknown,
  caller?: GatewayCallerIdentity,
  opts: CommandIngressOptions = {},
  idempotencyKey?: string,
): Promise<T> {
  const timeoutMs = opts.timeoutMs ?? (kind === COMMAND_KINDS.adminSpawn ? SPAWN_TIMEOUT_MS : DEFAULT_TIMEOUT_MS);
  req = withActionTraceId(kind, req);
  const lifecycleAction = lifecycleActionForCommand(kind, req);
  const currentCaller = await ensureHumanCallerForDaemonBoot(kind, caller, opts);
  const commandCaller = callerRow(currentCaller);
  const invoke = opts.daemonCommand ?? callDaemonCommand;
  const commandId = opts.genCommandId?.() ?? `cmd_${randomUUID()}`;
  emitLifecycleStart(lifecycleAction, commandId, req);
  if (opts.ingressDb && idempotencyKey) {
    try {
      const result = await submitThroughGatewayIngress<T>({
        db: await resolveDb(opts.ingressDb),
        kind,
        req,
        caller: commandCaller,
        idempotencyKey,
        commandId,
        now: opts.now ?? Date.now,
        invoke: (stableCommandId) => invoke(kind, req, daemonCaller(commandCaller), {
          commandId: stableCommandId,
          idempotencyKey,
          ...(opts.nexusHome ? { nexusHome: opts.nexusHome } : {}),
          timeoutMs,
        }) as Promise<T>,
      });
      emitLifecycleOutcome(lifecycleAction, commandId, req, result);
      return result;
    } catch (error) {
      emitLifecycleFailure(lifecycleAction, commandId, req, error);
      throw error;
    }
  }
  try {
    const result = await invoke(kind, req, daemonCaller(commandCaller), {
      commandId,
      ...(idempotencyKey ? { idempotencyKey } : {}),
      ...(opts.nexusHome ? { nexusHome: opts.nexusHome } : {}),
      timeoutMs,
    }) as T;
    emitLifecycleOutcome(lifecycleAction, commandId, req, result);
    return result;
  } catch (error) {
    emitLifecycleFailure(lifecycleAction, commandId, req, error);
    throw gatewayIpcError(error);
  }
}

/**
 * Persist one command intent and return its stable row identity without waiting for execution.
 * Retry-prone callers pass `idempotencyKey`; a replay returns the original command id and current
 * status instead of inserting a client-side shadow queue row.
 */
export async function enqueueCommandIntent(
  kind: string,
  req: unknown,
  caller?: GatewayCallerIdentity,
  opts: CommandIngressOptions = {},
  idempotencyKey?: string,
  retryFailed?: boolean,
): Promise<CommandEnqueueReceipt> {
  const lifecycleAction = lifecycleActionForCommand(kind, req);
  req = withActionTraceId(kind, req);
  const now = opts.now ?? Date.now;
  const commandId = opts.genCommandId?.() ?? `cmd_${randomUUID()}`;
  const currentCaller = await ensureHumanCallerForDaemonBoot(kind, caller, opts);
  const commandCaller = callerRow(currentCaller);
  const invoke = opts.daemonEnqueue ?? callDaemonEnqueue;
  if (opts.ingressDb && idempotencyKey) {
    try {
      const receipt = await submitThroughGatewayIngress<CommandEnqueueReceipt>({
        db: await resolveDb(opts.ingressDb),
        kind,
        req,
        caller: commandCaller,
        idempotencyKey,
        commandId,
        now,
        retryFailed,
        invoke: (stableCommandId) => invoke(kind, req, daemonCaller(commandCaller), {
          commandId: stableCommandId,
          idempotencyKey,
          ...(retryFailed ? { retryFailed: true } : {}),
          ...(opts.nexusHome ? { nexusHome: opts.nexusHome } : {}),
          timeoutMs: opts.timeoutMs ?? DEFAULT_TIMEOUT_MS,
        }) as Promise<CommandEnqueueReceipt>,
      });
      emitLifecycleQueued(lifecycleAction, receipt.commandId, req, receipt.sessionId);
      return receipt;
    } catch (error) {
      emitLifecycleFailure(lifecycleAction, commandId, req, error);
      throw error;
    }
  }
  try {
    const receipt = await invoke(kind, req, daemonCaller(commandCaller), {
      commandId,
      ...(idempotencyKey ? { idempotencyKey } : {}),
      ...(retryFailed ? { retryFailed: true } : {}),
      ...(opts.nexusHome ? { nexusHome: opts.nexusHome } : {}),
      timeoutMs: opts.timeoutMs ?? DEFAULT_TIMEOUT_MS,
    }) as CommandEnqueueReceipt;
    emitLifecycleQueued(lifecycleAction, receipt.commandId, req, receipt.sessionId);
    return receipt;
  } catch (error) {
    emitLifecycleFailure(lifecycleAction, commandId, req, error);
    throw gatewayIpcError(error);
  }
}

async function ensureHumanCallerForDaemonBoot(
  commandKind: string,
  caller: GatewayCallerIdentity | undefined,
  opts: CommandIngressOptions,
  signal?: AbortSignal,
): Promise<GatewayCallerIdentity | undefined> {
  signal?.throwIfAborted();
  if (caller?.devicePrincipal) {
    if (caller.clientKey || caller.agentId || caller.tier === Tier.Admin) {
      throw new GatewayError(403, "device principal cannot carry clientKey, agentId, or admin tier");
    }
    return caller;
  }
  if (
    opts.db ||
    commandKind === COMMAND_KINDS.identityRegister ||
    caller?.credentialFacet !== "human"
  ) {
    return caller;
  }
  if (!caller.clientKey) {
    throw new GatewayError(401, "human command caller is missing its stable client key");
  }

  let bootId: string;
  try {
    bootId = await (opts.daemonBootId ?? readDaemonBootId)(
      { ...(opts.nexusHome ? { nexusHome: opts.nexusHome } : {}), ...(signal ? { signal } : {}) },
    );
  } catch (error) {
    throw gatewayIpcError(error);
  }
  signal?.throwIfAborted();
  const bindingKey = `${opts.nexusHome ?? "<default>"}:${caller.clientKey}`;
  const cached = humanDaemonBindings.get(bindingKey);
  const binding = cached?.bootId === bootId
    ? cached
    : signal
      // Channel-scoped cancellation must not cancel a shared REST rebind or
      // inherit its uncancellable wait. Core identity registration is keyed by
      // the same existing stable client key; no agent prompt is submitted here.
      ? await registerHumanCaller(bootId, caller, opts, signal)
      : await rebindHumanCaller(bindingKey, bootId, caller, opts);
  signal?.throwIfAborted();
  if (signal) humanDaemonBindings.set(bindingKey, binding);

  const reboundCaller = {
    ...caller,
    sessionId: binding.sessionId,
    runtimeId: binding.sessionId,
  };
  delete reboundCaller.agentId;
  return reboundCaller;
}

/** Reuse the existing authenticated human binding without inventing operator authority.
 * Query callers do not create a command-intent for the queried operation.
 */
export async function daemonQueryCaller(
  caller: GatewayCallerIdentity,
  options: CommandIngressOptions = {},
  signal?: AbortSignal,
): Promise<DaemonIpcCaller> {
  return daemonCaller(callerRow(await ensureHumanCallerForDaemonBoot("agent.acp", caller, options, signal)));
}

async function rebindHumanCaller(
  bindingKey: string,
  bootId: string,
  caller: GatewayCallerIdentity,
  opts: CommandIngressOptions,
): Promise<HumanDaemonBinding> {
  const pendingKey = `${bindingKey}:${bootId}`;
  const existing = pendingHumanRebinds.get(pendingKey);
  if (existing) return existing;

  const pending = registerHumanCaller(bootId, caller, opts);
  pendingHumanRebinds.set(pendingKey, pending);
  try {
    const binding = await pending;
    humanDaemonBindings.set(bindingKey, binding);
    return binding;
  } finally {
    pendingHumanRebinds.delete(pendingKey);
  }
}

async function registerHumanCaller(
  bootId: string,
  caller: GatewayCallerIdentity,
  opts: CommandIngressOptions,
  signal?: AbortSignal,
): Promise<HumanDaemonBinding> {
  signal?.throwIfAborted();
  const invoke = opts.daemonCommand ?? callDaemonCommand;
  const clientKey = caller.clientKey as string;
  try {
    const response = await invoke(
      COMMAND_KINDS.identityRegister,
      {
        name: caller.name,
        harness: "other",
        harnessSessionId: `hs_${clientKey}`,
        project: caller.project,
        clientKey,
        tier: caller.tier ?? Tier.Admin,
        kind: Kind.Human,
        locality: caller.locality ?? Locality.Local,
        ...(caller.access ? { access: caller.access } : {}),
      },
      daemonCaller(callerRow(caller)),
      {
        commandId: `cmd_${randomUUID()}`,
        ...(opts.nexusHome ? { nexusHome: opts.nexusHome } : {}),
        timeoutMs: opts.timeoutMs ?? DEFAULT_TIMEOUT_MS,
        ...(signal ? { signal } : {}),
      },
    ) as { sessionId?: unknown };
    signal?.throwIfAborted();
    if (typeof response?.sessionId !== "string" || !response.sessionId) {
      throw new GatewayError(502, "daemon human rebind returned no sessionId");
    }
    return {
      bootId,
      sessionId: response.sessionId,
    };
  } catch (error) {
    throw gatewayIpcError(error);
  }
}

interface GatewayIngressSubmission<T> {
  db: Client;
  kind: string;
  req: unknown;
  caller: CommandCallerRow;
  idempotencyKey: string;
  commandId: string;
  now: () => number;
  retryFailed?: boolean;
  invoke: (commandId: string) => Promise<T>;
}

async function submitThroughGatewayIngress<T>(input: GatewayIngressSubmission<T>): Promise<T> {
  const key = ingressScope(input);
  const begun = await beginIngress(input.db, {
    idempotencyKey: key,
    commandId: input.commandId,
    request: {
      kind: input.kind,
      params: input.req,
      caller: gatewayCallerEvidence(input.caller),
    },
    callerPrincipalId: input.caller.principalId,
    now: input.now(),
  });
  if (!begun.created) {
    if (LIFECYCLE_COMMAND_KINDS.has(input.kind) || input.retryFailed) {
      const previous = begun.row.request as { kind?: unknown; params?: unknown } | null;
      if (previous?.kind !== input.kind || !isDeepStrictEqual(previous.params, input.req)) {
        throw new GatewayError(
          409,
          input.retryFailed
            ? "clientMessageId is already bound to a different prompt request"
            : "Idempotency-Key is already bound to a different lifecycle request",
        );
      }
    }
    if (!input.retryFailed) {
      if (begun.row.status === "accepted") return begun.row.result as T;
      if (begun.row.status === "rejected") throwIngressError(begun.row);
    }
  }
  const commandId = begun.row.commandId ?? input.commandId;
  try {
    const result = await input.invoke(commandId);
    await settleIngress(input.db, key, {
      commandId,
      status: "accepted",
      result,
      now: input.now(),
    });
    return result;
  } catch (error) {
    const mapped = gatewayIpcError(error);
    if (isTerminalDaemonRejection(error)) {
      await settleIngress(input.db, key, {
        commandId,
        status: "rejected",
        error: ingressError(mapped),
        now: input.now(),
      });
    }
    throw mapped;
  }
}

function ingressScope(input: GatewayIngressSubmission<unknown>): string {
  const principal = input.caller.principalId ?? input.caller.clientKey ?? input.caller.sessionId ??
    input.caller.agentId ?? input.caller.name;
  // Lifecycle actions share one key domain so a reused key cannot accept a different action.
  const domain = LIFECYCLE_COMMAND_KINDS.has(input.kind) ? "harness.lifecycle" : input.kind;
  return `${domain}:${principal}:${input.idempotencyKey}`;
}

function gatewayCallerEvidence(caller: CommandCallerRow): Record<string, unknown> {
  return {
    name: caller.name,
    project: caller.project,
    kind: dottedEntityKind(caller.locality, caller.kind),
    ...(caller.access ? { access: caller.access } : {}),
    ...(caller.principalId ? { principalId: caller.principalId } : {}),
    ...(caller.sessionId ? { sessionId: caller.sessionId } : {}),
    ...(caller.agentId ? { agentId: caller.agentId } : {}),
  };
}

function isTerminalDaemonRejection(error: unknown): boolean {
  return error instanceof DaemonIpcError && error.code !== undefined;
}

function ingressError(error: unknown): { code: number; message: string; details?: unknown } {
  if (error instanceof GatewayError) {
    return { code: error.code, message: error.message, ...(error.details === undefined ? {} : { details: error.details }) };
  }
  return { code: 502, message: error instanceof Error ? error.message : String(error) };
}

function throwIngressError(row: GatewayIngressRow): never {
  const error = row.error as { code?: unknown; message?: unknown; details?: unknown } | undefined;
  throw new GatewayError(
    typeof error?.code === "number" ? error.code : 502,
    typeof error?.message === "string" ? error.message : "daemon command was rejected",
    error?.details,
  );
}

async function resolveDb(db: DbProvider): Promise<Client> {
  return typeof db === "function" ? db() : db;
}

function callerRow(caller: GatewayCallerIdentity | undefined): CommandCallerRow {
  if (!caller) {
    throw new GatewayError(401, "command intent requires an explicit Principal");
  }
  if (caller.devicePrincipal) {
    const dp = caller.devicePrincipal;
    return {
      project: caller.project,
      name: caller.name.trim() || dp.deviceId,
      sessionId: dp.sessionId,
      runtimeId: dp.sessionId,
      kind: Kind.Human,
      locality: Locality.External,
      access: "device",
      principalId: `device:${dp.deviceId}`,
      tier: Tier.Agent,
      deviceAuthority: {
        deviceId: dp.deviceId,
        sessionId: dp.sessionId,
        keyEpoch: dp.keyEpoch,
        policyRevision: dp.policyRevision,
        grantRevision: dp.grantRevision,
      },
    };
  }
  return {
    project: caller.project,
    name: caller.name,
    sessionId: caller.sessionId,
    agentId: caller.agentId,
    runtimeId: caller.runtimeId ?? caller.sessionId,
    clientKey: caller.clientKey,
    kind: caller.kind ?? Kind.Human,
    locality: caller.locality ?? Locality.Local,
    access:
      caller.access === "peer" && caller.peerLinkMode === "owner"
        ? "peer:owner"
        : caller.access,
    principalId: caller.principalId,
    tier: caller.tier ?? Tier.Admin,
  };
}

function daemonCaller(caller: CommandCallerRow): DaemonIpcCaller {
  return {
    name: caller.name,
    project: caller.project,
    ...(caller.sessionId ? { sessionId: caller.sessionId } : {}),
    ...(caller.agentId ? { agentId: caller.agentId } : {}),
    ...(caller.runtimeId ? { runtimeId: caller.runtimeId } : {}),
    ...(caller.clientKey ? { clientKey: caller.clientKey } : {}),
    kind: caller.kind as DaemonIpcCaller["kind"],
    locality: caller.locality,
    ...(caller.access ? { access: caller.access } : {}),
    ...(caller.principalId ? { principalId: caller.principalId } : {}),
    tier: caller.tier as DaemonIpcCaller["tier"],
    ...(caller.deviceAuthority ? { deviceAuthority: caller.deviceAuthority } : {}),
  };
}

function gatewayIpcError(error: unknown): unknown {
  if (!(error instanceof DaemonIpcError)) return error;
  const status = error.code === undefined
    ? 503
    : error.code === -32602
    ? 400
    : error.code === -32001
      ? 401
    : error.code === -32003
      ? 404
      : error.code === -32004
        ? 403
        : error.code === -32006
          ? 409
          : error.code === -32010
          ? 429
          : error.code === -32012
            ? 409
            : error.code === -32014
              ? 412
              : error.code === -32015
                ? 403
                : 502;
  return new GatewayError(status, error.message, error.data);
}

function asRecord(value: unknown): Record<string, unknown> | undefined {
  return value && typeof value === "object" && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : undefined;
}

function nonEmptyString(value: unknown): string | undefined {
  return typeof value === "string" && value.trim() ? value.trim() : undefined;
}

function lifecycleActionForCommand(kind: string, req: unknown): AgentLifecycleAction | undefined {
  const record = asRecord(req);
  switch (kind) {
    case COMMAND_KINDS.adminSpawn:
    case "admin.start":
    case "agent.start":
      return "start";
    case COMMAND_KINDS.adminRemove:
      return record?.kill === true ? "kill" : "stop";
    case "admin.stop":
    case "agent.stop":
    case COMMAND_KINDS.harnessStop:
      return "stop";
    case "admin.restart":
    case "agent.restart":
    case COMMAND_KINDS.harnessRestart:
      return "restart";
    case "admin.kill":
    case "agent.kill":
      return "kill";
    case COMMAND_KINDS.adminEvict:
      return "evict";
    case COMMAND_KINDS.adminDelete:
      return "delete";
    default:
      return undefined;
  }
}

function lifecycleTargets(req: unknown, result?: unknown, receiptSessionId?: string) {
  const reqRec = asRecord(req);
  const resRec = asRecord(result);
  const name = nonEmptyString(resRec?.name) ?? nonEmptyString(reqRec?.name);
  const sessionId =
    nonEmptyString(resRec?.sessionId) ??
    nonEmptyString(receiptSessionId) ??
    nonEmptyString(reqRec?.expectedSessionId) ??
    nonEmptyString(reqRec?.sessionId) ??
    null;
  const agentId =
    nonEmptyString(resRec?.agentId) ??
    nonEmptyString(reqRec?.agentId) ??
    gatewayPushEvents.resolveAgentId({ sessionId: sessionId ?? undefined, name });
  return { agentId, sessionId, name };
}

function emitLifecycleQueued(
  action: AgentLifecycleAction | undefined,
  commandId: string,
  req: unknown,
  receiptSessionId?: string,
): void {
  if (!action) return;
  const { agentId, sessionId, name } = lifecycleTargets(req, undefined, receiptSessionId);
  gatewayPushEvents.rememberLifecycleCommand({ commandId, agentId, sessionId, name, action });
  if (!agentId) return;
  gatewayPushEvents.emitAgentLifecycle({
    commandId,
    agentId,
    sessionId,
    action,
    phase: "queued",
  });
}

function emitLifecycleStart(
  action: AgentLifecycleAction | undefined,
  commandId: string,
  req: unknown,
): void {
  if (!action) return;
  const { agentId, sessionId, name } = lifecycleTargets(req);
  gatewayPushEvents.rememberLifecycleCommand({ commandId, agentId, sessionId, name, action });
  if (!agentId) return;
  gatewayPushEvents.emitAgentLifecycle({
    commandId,
    agentId,
    sessionId,
    action,
    phase: action === "start" || action === "restart" ? "starting" : "stopping",
  });
}

function emitLifecycleOutcome(
  action: AgentLifecycleAction | undefined,
  commandId: string,
  req: unknown,
  result: unknown,
): void {
  if (!action) return;
  const { agentId, sessionId, name } = lifecycleTargets(req, result);
  if (!agentId) return;
  gatewayPushEvents.rememberLifecycleCommand({ commandId, agentId, sessionId, name, action });
  const resRec = asRecord(result);
  const status = nonEmptyString(resRec?.status);
  if (status === "not_found") {
    gatewayPushEvents.emitAgentLifecycle({
      commandId,
      agentId,
      sessionId,
      action,
      phase: "failed",
      error: "agent not found",
    });
    return;
  }
  const runtimeId = nonEmptyString(resRec?.runtimeId);
  const startedAt = typeof resRec?.startedAt === "number" && Number.isFinite(resRec.startedAt) && resRec.startedAt > 0
    ? resRec.startedAt
    : undefined;
  const incarnation = runtimeId && startedAt !== undefined ? { id: runtimeId, startedAt } : null;
  let phase: AgentLifecyclePhase;
  if (action === "start" || action === "restart") {
    phase = status === "ready" ? "ready" : "spawning";
  } else if (action === "evict" || action === "delete") {
    phase = "completed";
  } else {
    phase = "stopped";
  }
  gatewayPushEvents.emitAgentLifecycle({
    commandId,
    agentId,
    sessionId,
    action,
    phase,
    detail: status ?? action,
    incarnation,
    incarnationRevision: null,
  });
}

function emitLifecycleFailure(
  action: AgentLifecycleAction | undefined,
  commandId: string,
  req: unknown,
  error: unknown,
): void {
  if (!action) return;
  const { agentId, sessionId } = lifecycleTargets(req);
  if (!agentId) return;
  const message = error instanceof Error ? error.message : String(error);
  gatewayPushEvents.emitAgentLifecycle({
    commandId,
    agentId,
    sessionId,
    action,
    phase: "failed",
    error: message,
  });
}
