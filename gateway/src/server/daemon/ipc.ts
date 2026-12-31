import { randomUUID, timingSafeEqual } from "node:crypto";
import { readFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import net from "node:net";
import type { GatewayCallerIdentity } from "../api/http";
import { ACP_SEAM_OPEN_FIELD, connectAcpChannel, type AcpChannelSelector, type DaemonAcpChannel } from "../acp/daemonChannel";
import { currentTraceId, emitGatewayLog, mintTraceId } from "../logging/nexusLogsDb";
import { connectLocalIpcSocket } from "./pipeConnect";

const PROTOCOL_VERSION = 1;
const MAX_FRAME_BYTES = 16 * 1024 * 1024;
const DEFAULT_TIMEOUT_MS = 10_000;
const ENDPOINT_MANIFEST = "daemon-ipc-endpoint.json";

export type DaemonCallerKind = "agent" | "human" | "system" | "app" | "notification";
export type DaemonCallerLocality = "local" | "external" | "trusted";
export type DaemonCallerTier = "agent" | "admin" | "system";

export interface DeviceCallerAuthority {
  deviceId: string;
  sessionId: string;
  keyEpoch: number;
  policyRevision: number;
  grantRevision: number;
  operationId?: string;
}

export interface DaemonIpcCaller {
  name?: string;
  project: string;
  sessionId?: string;
  agentId?: string;
  runtimeId?: string;
  clientKey?: string;
  kind: DaemonCallerKind;
  locality?: DaemonCallerLocality;
  access?: string;
  principalId?: string;
  tier: DaemonCallerTier;
  deviceAuthority?: DeviceCallerAuthority;
}

/** T-1234: session id of the Gateway's own service principal on daemon IPC. */
export const GATEWAY_SERVICE_SESSION_ID = "gateway-service";

/**
 * T-1234: the Gateway's own principal for its background daemon calls (projection reads, device
 * authority sync, hook metadata merge, delivery settlement, caller resolution). It is an app, not
 * a human: the daemon admits it only for Gateway-internal methods and it never passes an operator
 * check. Request-driven calls carry the request's caller instead (see api/daemonQueryCaller.ts).
 */
export const GATEWAY_SERVICE_IPC_CALLER: DaemonIpcCaller = Object.freeze({
  name: "Nexus Gateway",
  project: "default",
  sessionId: GATEWAY_SERVICE_SESSION_ID,
  runtimeId: GATEWAY_SERVICE_SESSION_ID,
  kind: "app",
  locality: "local",
  access: "gateway",
  principalId: "gateway",
  tier: "admin",
}) as DaemonIpcCaller;

export type DaemonIpcCall =
  | {
      mode: "command";
      commandId: string;
      kind: string;
      params: unknown;
      idempotencyKey?: string;
    }
  | {
      mode: "enqueue";
      commandId: string;
      kind: string;
      params: unknown;
      idempotencyKey?: string;
      retryFailed?: boolean;
    }
  | {
      mode: "query";
      method: string;
      params: unknown;
    };

export interface DaemonIpcRequest {
  version: number;
  token: string;
  requestId: string;
  caller?: DaemonIpcCaller;
  call: DaemonIpcCall;
}

export interface DaemonIpcErrorBody {
  code: number;
  message: string;
  data?: unknown;
}

interface DaemonIpcResponse {
  version: number;
  requestId: string;
  result?: unknown;
  error?: DaemonIpcErrorBody;
}

interface DaemonIpcEndpoint {
  version: number;
  path: string;
  token: string;
  daemonBootId: string;
  createdAt: number;
}

export interface DaemonIpcCallOptions {
  nexusHome?: string;
  requestId?: string;
  timeoutMs?: number;
  signal?: AbortSignal;
}

export interface DaemonIpcCommandOptions extends DaemonIpcCallOptions {
  commandId?: string;
  idempotencyKey?: string;
  retryFailed?: boolean;
}

export interface ResolvedLocalCaller {
  agentId?: string | null;
  name: string;
  project: string;
  sessionId: string;
  kind: DaemonCallerKind;
  senderKind?: string;
  locality: DaemonCallerLocality;
  tier: DaemonCallerTier;
  identityTier?: string | null;
  tierVersion?: number;
  keyId?: string | null;
  scopes?: string[] | null;
}

export type ResolvedDaemonReplyTarget =
  | {
      kind: "dm";
      toName: string;
      toAgentId?: string;
      messageId?: string;
    }
  | {
      kind: "post";
      thread: string;
      threadId?: string;
      messageId?: string;
    };

const daemonOperatorTokenCache = new Map<string, { daemonBootId: string; token: string }>();

function safeTokenEqual(expectedToken: string, actualToken: string): boolean {
  const expected = Buffer.from(expectedToken, "utf8");
  const actual = Buffer.from(actualToken, "utf8");
  if (expected.length === 0 || expected.length !== actual.length) return false;
  return timingSafeEqual(expected, actual);
}

/** Verify a local HTTP request's daemon IPC boot token in constant time. */
export async function verifyDaemonIpcToken(
  presentedToken: string,
  options: { nexusHome?: string; signal?: AbortSignal } = {},
): Promise<boolean> {
  const clean = presentedToken.trim();
  if (!clean) return false;
  try {
    const nexusHome = options.nexusHome ?? resolveNexusHome();
    const endpoint = await readEndpoint(nexusHome, options.signal);
    return safeTokenEqual(endpoint.token, clean);
  } catch {
    return false;
  }
}

/** Verify a loopback CLI/admin `nx_op_...` token against the daemon's authoritative `local.operator.token`. */
export async function verifyDaemonOperatorToken(
  presentedToken: string,
  options: DaemonIpcCallOptions = {},
): Promise<boolean> {
  const clean = presentedToken.trim();
  if (!clean) return false;
  const nexusHome = options.nexusHome ?? resolveNexusHome();
  try {
    const endpoint = await readEndpoint(nexusHome, options.signal);
    const cached = daemonOperatorTokenCache.get(nexusHome);
    if (
      cached &&
      cached.daemonBootId === endpoint.daemonBootId &&
      safeTokenEqual(cached.token, clean)
    ) {
      return true;
    }
    const res = await callDaemonQuery<{ token?: unknown; daemonBootId?: unknown }>(
      "local.operator.token",
      {},
      GATEWAY_SERVICE_IPC_CALLER,
      options,
    );
    const liveToken = typeof res?.token === "string" ? res.token.trim() : "";
    if (!liveToken) return false;
    const liveBootId =
      typeof res?.daemonBootId === "string" && res.daemonBootId.trim()
        ? res.daemonBootId.trim()
        : endpoint.daemonBootId;
    daemonOperatorTokenCache.set(nexusHome, { daemonBootId: liveBootId, token: liveToken });
    return safeTokenEqual(liveToken, clean);
  } catch {
    return false;
  }
}

/** Verified system program Gateway bootstrap token payload returned by daemon IPC. */
export interface VerifiedDaemonProgramToken {
  valid: true;
  agentId: string;
  name: string;
  kind: "system";
  tier: "system";
  sessionId: string;
  mintId: string;
  delegationScope: string | null;
  daemonBootId: string;
  operatorSessionUnlocked: boolean;
  operatorLoginEpoch: string | null;
  enforceOperatorLoginProof?: boolean;
  contentChanged: boolean;
  registrationMode: "manual" | "auto";
  origin?: string | null;
  expiresAt: number;
  childNames: string[];
}

export interface VerifiedDaemonSystemSessionStatus {
  active: boolean;
  delegationScope: string | null;
  operatorSessionUnlocked: boolean;
  operatorLoginEpoch: string | null;
  enforceOperatorLoginProof?: boolean;
  contentChanged: boolean;
  registrationMode: "manual" | "auto";
  childNames: string[];
}

/** Query live active/delegation status for a `Kind.System` caller via `local.system.sessionStatus`. */
export async function queryDaemonSystemSessionStatus(
  agentId: string,
  sessionId: string,
  options: DaemonIpcCallOptions = {},
): Promise<VerifiedDaemonSystemSessionStatus | null> {
  try {
    const res = await callDaemonQuery<Record<string, unknown>>(
      "local.system.sessionStatus",
      { agentId, sessionId },
      GATEWAY_SERVICE_IPC_CALLER,
      options,
    );
    if (!res || typeof res.active !== "boolean") return null;
    if (!res.active) {
      return {
        active: false,
        delegationScope: null,
        operatorSessionUnlocked: false,
        operatorLoginEpoch: null,
        contentChanged: false,
        registrationMode: "auto",
        childNames: [],
      };
    }
    return {
      active: true,
      delegationScope: typeof res.delegationScope === "string" ? res.delegationScope : null,
      operatorSessionUnlocked: res.operatorSessionUnlocked === true,
      operatorLoginEpoch: typeof res.operatorLoginEpoch === "string" ? res.operatorLoginEpoch : null,
      enforceOperatorLoginProof: res.enforceOperatorLoginProof === true,
      contentChanged: res.contentChanged === true,
      registrationMode: res.registrationMode === "auto" ? "auto" : "manual",
      childNames: Array.isArray(res.childNames)
        ? res.childNames.filter((x): x is string => typeof x === "string")
        : [],
    };
  } catch {
    return null;
  }
}

/** Verify a `nx_sys_...` program bootstrap bearer live against `local.system.verifyGatewayToken`. */
export async function verifyDaemonProgramToken(
  presentedToken: string,
  origin?: string,
  options: DaemonIpcCallOptions = {},
): Promise<VerifiedDaemonProgramToken | null> {
  const clean = presentedToken.trim();
  if (!clean.startsWith("nx_sys_")) return null;
  try {
    const res = await callDaemonQuery<Record<string, unknown>>(
      "local.system.verifyGatewayToken",
      { token: clean, ...(origin ? { origin } : {}) },
      GATEWAY_SERVICE_IPC_CALLER,
      options,
    );
    if (!res || res.valid !== true || typeof res.agentId !== "string" || typeof res.name !== "string") {
      return null;
    }
    return {
      valid: true,
      agentId: res.agentId,
      name: res.name,
      kind: "system",
      tier: "system",
      sessionId: typeof res.sessionId === "string" ? res.sessionId : "",
      mintId: typeof res.mintId === "string" ? res.mintId : "",
      delegationScope: typeof res.delegationScope === "string" ? res.delegationScope : null,
      daemonBootId: typeof res.daemonBootId === "string" ? res.daemonBootId : "",
      operatorSessionUnlocked: res.operatorSessionUnlocked === true,
      operatorLoginEpoch: typeof res.operatorLoginEpoch === "string" ? res.operatorLoginEpoch : null,
      enforceOperatorLoginProof: res.enforceOperatorLoginProof === true,
      contentChanged: res.contentChanged === true,
      registrationMode: res.registrationMode === "auto" ? "auto" : "manual",
      origin: typeof res.origin === "string" ? res.origin : null,
      expiresAt: typeof res.expiresAt === "number" ? res.expiresAt : 0,
      childNames: Array.isArray(res.childNames)
        ? res.childNames.filter((x): x is string => typeof x === "string")
        : [],
    };
  } catch {
    return null;
  }
}

/** Resolve a local agent's registered `clientKey` authoritatively via the daemon. */
export async function resolveLocalCallerByClientKey(
  clientKey: string,
  options: DaemonIpcCallOptions = {},
): Promise<ResolvedLocalCaller | null> {
  const clean = clientKey.trim();
  if (!clean) return null;
  try {
    const resolved = await callDaemonQuery<ResolvedLocalCaller>(
      "local.caller.resolve",
      { clientKey: clean },
      GATEWAY_SERVICE_IPC_CALLER,
      options,
    );
    if (!resolved || typeof resolved.name !== "string" || !resolved.name.trim()) {
      return null;
    }
    return resolved;
  } catch {
    return null;
  }
}

/**
 * Resolve the authenticated caller's authoritative implicit `reply` target from the daemon's
 * `reply_contexts` / `last_inbound` cursor via `local.reply.target`.
 */
export async function resolveDaemonReplyTarget(
  caller: GatewayCallerIdentity,
  options: DaemonIpcCallOptions = {},
): Promise<ResolvedDaemonReplyTarget | null> {
  const delegatedCaller = toDaemonIpcCaller(caller);
  let raw: unknown;
  try {
    raw = await callDaemonQuery<unknown>(
      "local.reply.target",
      { caller: delegatedCaller },
      {
        name: "operator",
        project: delegatedCaller.project,
        sessionId: "local-operator",
        runtimeId: "local-operator",
        kind: "human",
        locality: "local",
        tier: "admin",
      },
      options,
    );
  } catch (error) {
    if (error instanceof DaemonIpcError && error.code === -32003) {
      return null;
    }
    throw error;
  }
  return parseResolvedDaemonReplyTarget(raw);
}

function toDaemonIpcCaller(caller: GatewayCallerIdentity): DaemonIpcCaller {
  const project = caller.project.trim() || "default";
  if (caller.devicePrincipal) {
    const dp = caller.devicePrincipal;
    const name = caller.name.trim() || dp.deviceId;
    return {
      name,
      project,
      sessionId: dp.sessionId,
      runtimeId: dp.sessionId,
      kind: "human",
      locality: "external",
      access: "device",
      principalId: `device:${dp.deviceId}`,
      tier: "agent",
      deviceAuthority: {
        deviceId: dp.deviceId,
        sessionId: dp.sessionId,
        keyEpoch: dp.keyEpoch,
        policyRevision: dp.policyRevision,
        grantRevision: dp.grantRevision,
      },
    };
  }
  const name = caller.name.trim();
  const sessionId = nonEmptyString(caller.sessionId);
  const runtimeId = nonEmptyString(caller.runtimeId);
  const agentId = nonEmptyString(caller.agentId);
  const clientKey = nonEmptyString(caller.clientKey);
  const access =
    caller.access === "peer" && caller.peerLinkMode === "owner"
      ? "peer:owner"
      : nonEmptyString(caller.access);
  const principalId = nonEmptyString(caller.principalId);
  return {
    ...(name ? { name } : {}),
    project,
    ...(sessionId ? { sessionId } : {}),
    ...(agentId ? { agentId } : {}),
    ...(runtimeId ? { runtimeId } : {}),
    ...(clientKey ? { clientKey } : {}),
    kind: caller.kind ?? "human",
    locality: caller.locality ?? "local",
    ...(access ? { access } : {}),
    ...(principalId ? { principalId } : {}),
    tier: caller.tier ?? "agent",
  };
}

function parseResolvedDaemonReplyTarget(value: unknown): ResolvedDaemonReplyTarget | null {
  const unwrapped =
    isRecord(value) && "target" in value ? value.target : value;
  if (unwrapped === null || unwrapped === undefined) {
    return null;
  }
  if (!isRecord(unwrapped)) {
    throw new DaemonIpcError("daemon returned a non-object reply target");
  }
  const messageId = nonEmptyString(unwrapped.messageId);
  if (unwrapped.kind === "dm") {
    const toName = nonEmptyString(unwrapped.toName);
    const toAgentId = nonEmptyString(unwrapped.toAgentId);
    if (!toName) {
      throw new DaemonIpcError("daemon reply target DM is missing toName");
    }
    return {
      kind: "dm",
      toName,
      ...(toAgentId ? { toAgentId } : {}),
      ...(messageId ? { messageId } : {}),
    };
  }
  if (unwrapped.kind === "post") {
    const thread = nonEmptyString(unwrapped.thread);
    const threadId = nonEmptyString(unwrapped.threadId);
    if (!thread) {
      throw new DaemonIpcError("daemon reply target post is missing thread");
    }
    return {
      kind: "post",
      thread,
      ...(threadId ? { threadId } : {}),
      ...(messageId ? { messageId } : {}),
    };
  }
  throw new DaemonIpcError("daemon returned an unsupported reply target kind");
}

function nonEmptyString(value: unknown): string | undefined {
  return typeof value === "string" && value.trim().length > 0 ? value.trim() : undefined;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

/** Return the boot epoch advertised by the daemon's current local IPC endpoint. */
export async function readDaemonBootId(options: DaemonIpcCallOptions = {}): Promise<string> {
  const nexusHome = options.nexusHome ?? resolveNexusHome();
  options.signal?.throwIfAborted();
  const endpoint = await readEndpoint(nexusHome, options.signal);
  if (typeof endpoint.daemonBootId !== "string" || !endpoint.daemonBootId) {
    throw new DaemonIpcError("daemon IPC endpoint manifest is missing daemonBootId");
  }
  return endpoint.daemonBootId;
}

/** Dedicated live channel, not the one-response command exchange or a retrying consumer. */
export async function openDaemonAcpChannel(
  target: AcpChannelSelector,
  caller: DaemonIpcCaller,
  options: DaemonIpcCallOptions & { intent?: "initial-launch-authentication"; contextDescriptor?: boolean; backpressureTimeoutMs?: number } = {},
): Promise<DaemonAcpChannel> {
  if (options.intent !== undefined && options.intent !== "initial-launch-authentication") throw new TypeError("invalid ACP channel intent");
  // Initial-launch channels have no descriptor seam; never request one there.
  if (options.contextDescriptor && options.intent !== undefined) throw new TypeError("ACP descriptor seam is not available for initial launch");
  options.signal?.throwIfAborted();
  const endpoint = await readEndpoint(options.nexusHome ?? resolveNexusHome(), options.signal);
  options.signal?.throwIfAborted();
  const traceId = currentTraceId();
  const request: DaemonIpcRequest = {
    version: PROTOCOL_VERSION, token: endpoint.token,
    requestId: options.requestId ?? (traceId ? `${traceId}:${randomUUID().slice(0, 8)}` : `acp_${randomUUID()}`), caller,
    call: { mode: "query", method: "agent.acp.channel.open", params: { protocolVersion: 1, ...target, access: "control", ...(options.intent === undefined ? {} : { intent: options.intent }),
      ...(options.contextDescriptor ? { [ACP_SEAM_OPEN_FIELD]: true } : {}) } },
  };
  return connectAcpChannel(endpoint.path, request, target, options.timeoutMs ?? DEFAULT_TIMEOUT_MS, options.signal, options.backpressureTimeoutMs);
}

export class DaemonIpcError extends Error {
  readonly code?: number;
  readonly data?: unknown;

  constructor(message: string, code?: number, data?: unknown) {
    super(message);
    this.name = "DaemonIpcError";
    this.code = code;
    this.data = data;
  }
}

export function resolveNexusHome(
  env: NodeJS.ProcessEnv = process.env,
  homeDir = os.homedir(),
): string {
  const configured = env.NEXUS_HOME?.trim();
  return configured || path.join(homeDir, ".nexus");
}

export async function callDaemonCommand<T = unknown>(
  kind: string,
  params: unknown,
  caller: DaemonIpcCaller,
  options: DaemonIpcCommandOptions = {},
): Promise<T> {
  const commandId = options.commandId ?? `cmd_${randomUUID()}`;
  return callDaemon<T>({
    mode: "command",
    commandId,
    kind,
    params,
    ...(options.idempotencyKey
      ? { idempotencyKey: options.idempotencyKey }
      : {}),
  }, caller, options);
}

export async function callDaemonEnqueue<T = unknown>(
  kind: string,
  params: unknown,
  caller: DaemonIpcCaller,
  options: DaemonIpcCommandOptions = {},
): Promise<T> {
  const commandId = options.commandId ?? `cmd_${randomUUID()}`;
  return callDaemon<T>({
    mode: "enqueue",
    commandId,
    kind,
    params,
    ...(options.idempotencyKey
      ? { idempotencyKey: options.idempotencyKey }
      : {}),
    ...(options.retryFailed ? { retryFailed: true } : {}),
  }, caller, options);
}

export async function callDaemonQuery<T = unknown>(
  method: string,
  params: unknown,
  caller: DaemonIpcCaller,
  options: DaemonIpcCallOptions = {},
): Promise<T> {
  return callDaemon<T>({ mode: "query", method, params }, caller, options);
}

async function callDaemon<T>(
  call: DaemonIpcCall,
  caller: DaemonIpcCaller,
  options: DaemonIpcCallOptions,
): Promise<T> {
  options.signal?.throwIfAborted();
  const startedAt = Date.now();
  const nexusHome = options.nexusHome ?? resolveNexusHome();
  const endpoint = await readEndpoint(nexusHome, options.signal);
  const traceId = currentTraceId() ?? mintTraceId();
  const requestId = options.requestId ?? `${traceId}:${randomUUID().slice(0, 8)}`;
  const operation = call.mode === "query" ? call.method : call.kind;
  try {
    const response = await exchange(endpoint, {
      version: PROTOCOL_VERSION,
      token: endpoint.token,
      requestId,
      caller,
      call,
    }, options.timeoutMs ?? DEFAULT_TIMEOUT_MS, options.signal);
    if (response.version !== PROTOCOL_VERSION) {
      throw new DaemonIpcError(
        `unsupported daemon IPC response version ${response.version}; expected ${PROTOCOL_VERSION}`,
      );
    }
    if (response.requestId !== requestId) {
      throw new DaemonIpcError(
        `daemon IPC response id mismatch: expected ${requestId}, received ${response.requestId}`,
      );
    }
    if (response.error) {
      throw new DaemonIpcError(
        response.error.message,
        response.error.code,
        response.error.data,
      );
    }
    recordGatewayIpcSuccess(
      call.mode,
      operation,
      Date.now() - startedAt,
      traceId,
      caller,
      nexusHome,
    );
    return response.result as T;
  } catch (err) {
    emitGatewayLog(
      {
        level: "error",
        event: "gateway.ipc.call",
        summary: `daemon IPC ${call.mode}:${operation} failed`,
        outcome: "fail",
        trace_id: traceId,
        duration_ms: Date.now() - startedAt,
        agent: caller.name,
        session_id: caller.sessionId,
        error: {
          kind: err instanceof Error ? err.name : "DaemonIpcError",
          message: err instanceof Error ? err.message : String(err),
        },
        data: { mode: call.mode, operation },
      },
      { nexusHome },
    );
    throw err;
  }
}

async function readEndpoint(nexusHome: string, signal?: AbortSignal): Promise<DaemonIpcEndpoint> {
  const manifest = path.join(nexusHome, ENDPOINT_MANIFEST);
  let raw: string;
  try {
    raw = await readFile(manifest, { encoding: "utf8", signal });
  } catch (error) {
    throw new DaemonIpcError(
      `Nexus daemon IPC endpoint is unavailable; start the daemon (${errorMessage(error)})`,
    );
  }
  let endpoint: DaemonIpcEndpoint;
  try {
    endpoint = JSON.parse(raw) as DaemonIpcEndpoint;
  } catch (error) {
    throw new DaemonIpcError(`invalid daemon IPC endpoint manifest: ${errorMessage(error)}`);
  }
  if (
    endpoint.version !== PROTOCOL_VERSION ||
    typeof endpoint.path !== "string" ||
    !endpoint.path ||
    typeof endpoint.token !== "string" ||
    !endpoint.token
  ) {
    throw new DaemonIpcError(
      `unsupported or incomplete daemon IPC endpoint manifest at ${manifest}`,
    );
  }
  return endpoint;
}

async function exchange(
  endpoint: DaemonIpcEndpoint,
  request: DaemonIpcRequest,
  timeoutMs: number,
  signal?: AbortSignal,
): Promise<DaemonIpcResponse> {
  signal?.throwIfAborted();
  const payload = Buffer.from(JSON.stringify(request), "utf8");
  if (payload.length > MAX_FRAME_BYTES) {
    throw new DaemonIpcError(`daemon IPC request frame too large: ${payload.length}`);
  }
  const frame = Buffer.allocUnsafe(payload.length + 4);
  frame.writeUInt32BE(payload.length, 0);
  payload.copy(frame, 4);

  let socket: net.Socket;
  try {
    socket = await connectLocalIpcSocket(endpoint.path, { timeoutMs, signal });
  } catch (error) {
    if (signal?.aborted) {
      throw new DaemonIpcError("daemon IPC request cancelled; mutation outcome may be unknown");
    }
    if ((error as NodeJS.ErrnoException)?.code === "ETIMEDOUT") {
      throw new DaemonIpcError(`daemon IPC request timed out after ${timeoutMs}ms: ${request.requestId}`);
    }
    throw new DaemonIpcError(`daemon IPC connection failed: ${errorMessage(error)}`);
  }

  return new Promise<DaemonIpcResponse>((resolve, reject) => {
    let settled = false;
    let pending = Buffer.alloc(0);
    const finish = (
      error?: Error,
      response?: DaemonIpcResponse,
    ) => {
      if (settled) return;
      settled = true;
      signal?.removeEventListener("abort", abort);
      socket.destroy();
      if (error) reject(error);
      else resolve(response as DaemonIpcResponse);
    };
    const abort = () => finish(new DaemonIpcError("daemon IPC request cancelled; mutation outcome may be unknown"));
    signal?.addEventListener("abort", abort, { once: true });
    if (signal?.aborted) { abort(); return; }
    socket.setTimeout(timeoutMs, () => {
      finish(new DaemonIpcError(
        `daemon IPC request timed out after ${timeoutMs}ms: ${request.requestId}`,
      ));
    });
    socket.once("error", (error) => {
      finish(new DaemonIpcError(`daemon IPC connection failed: ${error.message}`));
    });
    socket.on("data", (chunk) => {
      pending = Buffer.concat([pending, chunk]);
      if (pending.length < 4) return;
      const length = pending.readUInt32BE(0);
      if (length > MAX_FRAME_BYTES) {
        finish(new DaemonIpcError(`daemon IPC response frame too large: ${length}`));
        return;
      }
      if (pending.length < length + 4) return;
      try {
        finish(undefined, JSON.parse(
          pending.subarray(4, length + 4).toString("utf8"),
        ) as DaemonIpcResponse);
      } catch (error) {
        finish(new DaemonIpcError(
          `invalid daemon IPC response JSON: ${errorMessage(error)}`,
        ));
      }
    });
    socket.once("end", () => {
      if (!settled) {
        finish(new DaemonIpcError("daemon IPC response ended before one complete frame"));
      }
    });
    socket.write(frame);
  });
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

const GATEWAY_IPC_SLOW_CALL_THRESHOLD_MS = 250;
const GATEWAY_IPC_SUMMARY_FLUSH_INTERVAL_MS = 60_000;
const GATEWAY_IPC_SUMMARY_FLUSH_CALLS = 500;
const GATEWAY_IPC_SUMMARY_MAX_OPS = 64;

export function isRoutineGatewayIpcSuccess(
  mode: string,
  operation: string,
  durationMs: number,
): boolean {
  return (
    mode === "query" &&
    durationMs < GATEWAY_IPC_SLOW_CALL_THRESHOLD_MS &&
    (operation === "plugin.db.query" || operation === "plugin.db.execute")
  );
}

export interface GatewayIpcSummaryFlush {
  totalCalls: number;
  windowSecs: number;
  operations: string;
}

export class GatewayIpcSummaryCounter {
  private windowStartedMs: number;
  private totalCalls = 0;
  private byOp = new Map<string, { count: number; maxDurationMs: number }>();

  constructor(nowMs: number = Date.now()) {
    this.windowStartedMs = nowMs;
  }

  record(
    operation: string,
    durationMs: number,
    nowMs: number = Date.now(),
  ): GatewayIpcSummaryFlush | null {
    this.totalCalls += 1;
    const key =
      this.byOp.has(operation) || this.byOp.size < GATEWAY_IPC_SUMMARY_MAX_OPS
        ? operation
        : "_other";
    const entry = this.byOp.get(key) ?? { count: 0, maxDurationMs: 0 };
    entry.count += 1;
    if (durationMs > entry.maxDurationMs) {
      entry.maxDurationMs = durationMs;
    }
    this.byOp.set(key, entry);

    const elapsedMs = Math.max(0, nowMs - this.windowStartedMs);
    if (
      this.totalCalls >= GATEWAY_IPC_SUMMARY_FLUSH_CALLS ||
      elapsedMs >= GATEWAY_IPC_SUMMARY_FLUSH_INTERVAL_MS
    ) {
      const totalCalls = this.totalCalls;
      const windowSecs = Math.floor(elapsedMs / 1000);
      const parts = Array.from(this.byOp.entries())
        .sort(([a], [b]) => a.localeCompare(b))
        .map(([op, st]) => `${op}=${st.count} (max=${st.maxDurationMs}ms)`);
      this.totalCalls = 0;
      this.byOp.clear();
      this.windowStartedMs = nowMs;
      return {
        totalCalls,
        windowSecs,
        operations: parts.join(", "),
      };
    }
    return null;
  }
}

const gatewayIpcSummaryCounter = new GatewayIpcSummaryCounter();

function recordGatewayIpcSuccess(
  mode: string,
  operation: string,
  durationMs: number,
  traceId: string,
  caller: DaemonIpcCaller,
  nexusHome: string,
): void {
  if (isRoutineGatewayIpcSuccess(mode, operation, durationMs)) {
    const flush = gatewayIpcSummaryCounter.record(operation, durationMs);
    if (flush) {
      emitGatewayLog(
        {
          level: "info",
          event: "gateway.ipc.summary",
          summary: "Gateway IPC routine query summary",
          outcome: "ok",
          data: {
            total_calls: flush.totalCalls,
            window_secs: flush.windowSecs,
            operations: flush.operations,
          },
        },
        { nexusHome },
      );
    }
    return;
  }
  emitGatewayLog(
    {
      level: "info",
      event: "gateway.ipc.call",
      summary: `daemon IPC ${mode}:${operation} ok`,
      outcome: "ok",
      trace_id: traceId,
      duration_ms: durationMs,
      agent: caller.name,
      session_id: caller.sessionId,
      data: { mode, operation },
    },
    { nexusHome },
  );
}
