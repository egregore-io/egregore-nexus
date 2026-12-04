import { spawn, type ChildProcessWithoutNullStreams } from "node:child_process";
import { performance } from "node:perf_hooks";

import type {
  HotCacheAppendNotice,
  HotCacheEventRow,
  HotCacheStore,
} from "../recording/hotCacheSqlite";
import {
  buildSecretFreeDiffSummary,
  InMemoryHookVerdictRepo,
  sanitizeVerdictReason,
  sha256Hex,
  type HookVerdictAction,
  type HookVerdictStore,
  type NewHookVerdictRecord,
} from "../store/repos/hookVerdicts";
import {
  sanitizeStatusErrorClass,
  type SafeStatusErrorClass,
} from "../store/storageErrors";

export const BLOCKING_OUTBOUND_HOOK_PROTOCOL = "nexus.blocking-outbound/v1";
export const DEFAULT_BLOCKING_HOOK_TIMEOUT_MS = 2_000;
export const MAX_BLOCKING_HOOK_TIMEOUT_MS = 30_000;
export const DEFAULT_MAX_PAYLOAD_BYTES = 8 * 1024 * 1024;
export const DEFAULT_MAX_STDERR_BYTES = 64 * 1024;
export const DEFAULT_KILL_GRACE_MS = 50;

const SAFE_ID_RE = /^[A-Za-z0-9._:-]{1,128}$/;
const MINIMAL_STRIPPED_ENV_KEYS = ["PATH", "LANG", "LC_ALL", "LC_CTYPE", "TZ"] as const;
const WINDOWS_STRIPPED_ENV_KEYS = ["SystemRoot", "SYSTEMROOT", "ComSpec", "COMSPEC", "PATHEXT"] as const;

export type BlockingTimeoutPolicy = "block" | "allow";

/**
 * Fail-closed per-hook subscription ACL.
 * Any missing or empty allowlist fails closed (denies delivery to the hook).
 */
export interface HookSubscriptionAcl {
  /** Allowlisted agent IDs, or "*" for all agents. Empty array fails closed. */
  agents: readonly string[] | "*";
  /** Optional allowlisted session IDs, or "*" (default when omitted). Empty array fails closed. */
  sessions?: readonly string[] | "*";
  /** Allowlisted event kinds (e.g. ["text", "tool_call"]), or "*". Empty array fails closed. */
  eventKinds: readonly string[] | "*";
}

export interface BlockingEventIdentity {
  agentId: string | null;
  sessionId: string | null;
  identityMismatch: boolean;
}

export interface BlockingHookRequest {
  protocol: typeof BLOCKING_OUTBOUND_HOOK_PROTOCOL;
  hookId: string;
  laneKey: string;
  agentId: string | null;
  sessionId: string | null;
  seq: number;
  eventKind: string;
  invocationId: string;
  createdMs: number;
  payload: unknown;
}

export interface BlockingHookVerdict {
  verdict: HookVerdictAction;
  payload?: unknown;
  reason?: string;
}

export interface BlockingHookHandler {
  evaluate(
    request: BlockingHookRequest,
    options: { timeoutMs: number; signal: AbortSignal },
  ): Promise<unknown>;
}

export interface BlockingHookRegistration {
  id: string;
  /** Deterministic execution order (ascending, tie-broken by id). Default: 0. */
  order?: number;
  /** Required bounded per-hook timeout in ms. */
  timeoutMs: number;
  /** Fail-closed default: "block". Explicit opt-in "allow" permits fail-open. */
  onTimeout?: BlockingTimeoutPolicy;
  /** Required per-hook subscription ACL (default-deny / fail-closed). */
  acl: HookSubscriptionAcl;
  /** Out-of-process runner or handler evaluating this blocking hook. */
  handler: BlockingHookHandler;
  /** Whether this hook is active. Default: true. */
  enabled?: boolean;
}

export interface OutboundDeliverEvent {
  epoch: string;
  chunkId: string;
  seq: number;
  laneKey: string;
  agentId: string | null;
  sessionId: string | null;
  eventKind: string;
  invocationId: string;
  createdMs: number;
  /** Payload to deliver to outbound clients (either original raw or modified). */
  payload: unknown;
  /** True if at least one blocking hook modified the outbound payload. */
  modified: boolean;
  /** Ordered list of hook IDs that modified the outbound payload. */
  modifiedBy: readonly string[];
  /** SHA-256 hex digest of the verbatim raw Hot Cache payload bytes. */
  rawSha256: string;
  /** SHA-256 hex digest of the delivered payload bytes. */
  deliveredSha256: string;
}

export interface OutboundHookBlockedNotice {
  /** Durable raw evidence for transport metadata; never reconstruct from a volatile map. */
  originalPayload?: unknown;
  type: "hook_blocked";
  laneKey: string;
  agentId: string | null;
  sessionId: string | null;
  seq: number;
  invocationId: string;
  hookId: string;
  reason: string;
  timedOut: boolean;
  createdMs: number;
}

export interface BlockingGateStatus {
  status: "ok" | "degraded";
  registeredHooks: number;
  activeLanes: number;
  pendingEvents: number;
  pendingVerdictWrites: number;
  totals: {
    allowed: number;
    modified: number;
    blocked: number;
    timedOut: number;
    errored: number;
    aclSkipped: number;
  };
  lastError: SafeStatusErrorClass | null;
}

export interface BlockingOutboundGateOptions {
  store: HotCacheStore;
  /** Consumer ID registered on HotCacheStore. Default: "outbound-blocking-gate". */
  consumerId?: string;
  /** Optional lane selector when sharing one process-wide HotCacheStore with sibling consumers. */
  lanes?: (laneKey: string) => boolean;
  /** Ordered blocking hook registrations evaluated per matching lane event. */
  hooks: readonly BlockingHookRegistration[];
  /** Durable verdict store (typically GatewayHookVerdictRepo backed by gateway.db). */
  verdictStore?: HookVerdictStore;
  /** Optional overall chain timeout cap per event in ms. */
  chainTimeoutMs?: number;
  /** Maximum serialized outbound payload bytes accepted from modify verdicts. Default: 8 MiB. */
  maxPayloadBytes?: number;
  /** Called when an event is allowed or modified and ready for outbound client delivery. */
  onDeliver: (event: OutboundDeliverEvent) => void | Promise<void>;
  /** Called when a blocking hook (or fail-closed fault) suppresses outbound delivery. */
  onBlocked?: (notice: OutboundHookBlockedNotice) => void | Promise<void>;
  /** Optional wall-clock ms provider. Default: Date.now. */
  nowMs?: () => number;
}

export type BlockingHookExecErrorKind =
  | "spawn"
  | "timeout"
  | "aborted"
  | "stdout_limit"
  | "stderr_limit"
  | "non_zero_exit"
  | "invalid_output";

export class BlockingHookExecError extends Error {
  readonly kind: BlockingHookExecErrorKind;
  readonly exitCode?: number;
  readonly signal?: NodeJS.Signals;

  constructor(
    kind: BlockingHookExecErrorKind,
    message: string,
    details: { exitCode?: number; signal?: NodeJS.Signals } = {},
  ) {
    super(message);
    this.name = "BlockingHookExecError";
    this.kind = kind;
    this.exitCode = details.exitCode;
    this.signal = details.signal;
  }
}

export interface OutOfProcessBlockingHookOptions {
  /** Executable path (never invoked through a shell). */
  command: string;
  /** Optional argument vector. */
  args?: readonly string[];
  /** Optional working directory. */
  cwd?: string;
  /**
   * Explicit environment variable names allowed to be copied from `sourceEnv`.
   * Parent process secrets are NEVER inherited by default.
   */
  passEnv?: readonly string[];
  /** Explicit static environment variables injected into the child process. */
  env?: Readonly<Record<string, string>>;
  /** Source environment for minimal OS keys + `passEnv`. Default: process.env. */
  sourceEnv?: NodeJS.ProcessEnv;
  /** Maximum stdout bytes accepted from the hook. Default: 8 MiB. */
  maxStdoutBytes?: number;
  /** Maximum stderr bytes captured before terminating the hook. Default: 64 KiB. */
  maxStderrBytes?: number;
  /** Grace window between SIGTERM and SIGKILL on timeout/abort. Default: 50 ms. */
  killGraceMs?: number;
  /** Platform override for testing. Default: process.platform. */
  platform?: NodeJS.Platform;
}

/**
 * Construct a strictly stripped environment for an out-of-process blocking hook.
 * Only minimal execution keys (`PATH`, locale, `TZ`), explicitly named `passEnv`
 * keys, explicit static `env` entries, and non-secret hook metadata are included.
 */
export function buildStrippedHookEnv(options: {
  hookId: string;
  sourceEnv?: NodeJS.ProcessEnv;
  passEnv?: readonly string[];
  extraEnv?: Readonly<Record<string, string>>;
  platform?: NodeJS.Platform;
}): NodeJS.ProcessEnv {
  const source = options.sourceEnv ?? process.env;
  const platform = options.platform ?? process.platform;
  const env: NodeJS.ProcessEnv = {};

  const copyKey = (key: string): void => {
    const val = source[key];
    if (val !== undefined) env[key] = val;
  };

  for (const key of MINIMAL_STRIPPED_ENV_KEYS) copyKey(key);
  if (platform === "win32") {
    for (const key of WINDOWS_STRIPPED_ENV_KEYS) copyKey(key);
  }
  if (options.passEnv) {
    for (const key of options.passEnv) {
      if (typeof key === "string" && key.length > 0) copyKey(key);
    }
  }
  if (options.extraEnv) {
    for (const [key, val] of Object.entries(options.extraEnv)) {
      if (typeof key === "string" && key.length > 0 && typeof val === "string") {
        env[key] = val;
      }
    }
  }
  env.NEXUS_HOOK_PROTOCOL = BLOCKING_OUTBOUND_HOOK_PROTOCOL;
  env.NEXUS_HOOK_ID = options.hookId;
  env.NEXUS_HOOK_MODE = "blocking_outbound";
  return env;
}

/**
 * Out-of-process blocking hook runner with stripped environment, `shell: false`,
 * dedicated POSIX process group cleanup (`-pid`), bounded stdio, and strict timeout.
 */
export class OutOfProcessBlockingHookRunner implements BlockingHookHandler {
  private readonly command: string;
  private readonly args: readonly string[];
  private readonly cwd?: string;
  private readonly passEnv: readonly string[];
  private readonly extraEnv?: Readonly<Record<string, string>>;
  private readonly sourceEnv?: NodeJS.ProcessEnv;
  private readonly maxStdoutBytes: number;
  private readonly maxStderrBytes: number;
  private readonly killGraceMs: number;
  private readonly platform: NodeJS.Platform;

  constructor(options: OutOfProcessBlockingHookOptions) {
    if (typeof options.command !== "string" || options.command.trim().length === 0) {
      throw new Error("out-of-process blocking hook requires a non-empty command");
    }
    this.command = options.command;
    this.args = [...(options.args ?? [])];
    this.cwd = options.cwd;
    this.passEnv = [...(options.passEnv ?? [])];
    this.extraEnv = options.env ? { ...options.env } : undefined;
    this.sourceEnv = options.sourceEnv;
    this.maxStdoutBytes = positiveInt(options.maxStdoutBytes ?? DEFAULT_MAX_PAYLOAD_BYTES, "maxStdoutBytes");
    this.maxStderrBytes = positiveInt(options.maxStderrBytes ?? DEFAULT_MAX_STDERR_BYTES, "maxStderrBytes");
    this.killGraceMs = nonNegativeInt(options.killGraceMs ?? DEFAULT_KILL_GRACE_MS, "killGraceMs");
    this.platform = options.platform ?? process.platform;
  }

  async evaluate(
    request: BlockingHookRequest,
    options: { timeoutMs: number; signal: AbortSignal },
  ): Promise<unknown> {
    if (options.signal.aborted) {
      throw new BlockingHookExecError("aborted", `hook ${request.hookId} aborted before spawn`);
    }
    const serialized = `${JSON.stringify(request)}\n`;
    const env = buildStrippedHookEnv({
      hookId: request.hookId,
      sourceEnv: this.sourceEnv,
      passEnv: this.passEnv,
      extraEnv: this.extraEnv,
      platform: this.platform,
    });

    return await new Promise<unknown>((resolve, reject) => {
      let child: ChildProcessWithoutNullStreams;
      try {
        child = spawn(this.command, [...this.args], {
          ...(this.cwd ? { cwd: this.cwd } : {}),
          detached: this.platform !== "win32",
          env,
          shell: false,
          stdio: ["pipe", "pipe", "pipe"],
          windowsHide: true,
        });
      } catch {
        reject(new BlockingHookExecError("spawn", `hook ${request.hookId} spawn failed`));
        return;
      }

      const stdoutChunks: Buffer[] = [];
      let stdoutBytes = 0;
      let stderrBytes = 0;
      let terminalError: BlockingHookExecError | undefined;
      let settled = false;
      let hardKillTimer: ReturnType<typeof setTimeout> | undefined;

      const finish = (err?: BlockingHookExecError, value?: unknown): void => {
        if (settled) return;
        settled = true;
        clearTimeout(timeoutTimer);
        // Parent close does not prove that its owned process group is empty.
        // Keep an armed escalation alive even after the direct child closes.
        options.signal.removeEventListener("abort", onAbort);
        if (err) reject(err);
        else resolve(value);
      };

      const terminate = (error: BlockingHookExecError): void => {
        if (terminalError) return;
        terminalError = error;
        signalProcessGroup(child, "SIGTERM", this.platform);
        hardKillTimer = setTimeout(() => {
          signalProcessGroup(child, "SIGKILL", this.platform);
        }, this.killGraceMs);
        // Keep cleanup owned until SIGKILL has handled TERM-ignoring descendants.
      };

      const onAbort = (): void => {
        terminate(new BlockingHookExecError("aborted", `hook ${request.hookId} aborted`));
      };
      options.signal.addEventListener("abort", onAbort, { once: true });

      const timeoutTimer = setTimeout(() => {
        terminate(
          new BlockingHookExecError(
            "timeout",
            `hook ${request.hookId} exceeded ${options.timeoutMs}ms timeout`,
          ),
        );
      }, Math.max(1, Math.trunc(options.timeoutMs)));
      timeoutTimer.unref?.();

      child.stdout.on("data", (chunk: Buffer) => {
        const nextBytes = stdoutBytes + chunk.length;
        if (stdoutBytes < this.maxStdoutBytes) {
          stdoutChunks.push(chunk.subarray(0, this.maxStdoutBytes - stdoutBytes));
        }
        stdoutBytes = nextBytes;
        if (stdoutBytes > this.maxStdoutBytes) {
          terminate(
            new BlockingHookExecError(
              "stdout_limit",
              `hook ${request.hookId} stdout exceeded ${this.maxStdoutBytes} bytes`,
            ),
          );
        }
      });

      child.stderr.on("data", (chunk: Buffer) => {
        stderrBytes += chunk.length;
        if (stderrBytes > this.maxStderrBytes) {
          terminate(
            new BlockingHookExecError(
              "stderr_limit",
              `hook ${request.hookId} stderr exceeded ${this.maxStderrBytes} bytes`,
            ),
          );
        }
      });

      child.stdin.on("error", () => undefined);
      child.on("error", () => {
        if (!terminalError) {
          terminalError = new BlockingHookExecError("spawn", `hook ${request.hookId} process error`);
        }
      });

      child.on("close", (exitCode, signal) => {
        if (terminalError) {
          finish(terminalError);
          return;
        }
        if (exitCode !== 0) {
          finish(
            new BlockingHookExecError(
              "non_zero_exit",
              `hook ${request.hookId} exited non-zero`,
              {
                ...(exitCode !== null ? { exitCode } : {}),
                ...(signal ? { signal } : {}),
              },
            ),
          );
          return;
        }
        try {
          const text = Buffer.concat(stdoutChunks).toString("utf8").trim();
          const parsed: unknown = JSON.parse(text);
          if (!isPlainObject(parsed)) {
            throw new Error("verdict must be a JSON object");
          }
          finish(undefined, parsed);
        } catch {
          finish(
            new BlockingHookExecError(
              "invalid_output",
              `hook ${request.hookId} emitted invalid JSON output`,
            ),
          );
        }
      });

      child.stdin.end(serialized);
    });
  }
}

/**
 * Extract `{ agentId, sessionId }` from a Hot Cache `laneKey` and cross-check
 * against `payload.binding` if present. Any disagreement flags `identityMismatch`.
 */
export function resolveEventIdentity(laneKey: string, payload: unknown): BlockingEventIdentity {
  let laneAgent: string | null = null;
  let laneSession: string | null = null;
  const rawLaneSpec = laneKey.startsWith("gate:") ? laneKey.slice("gate:".length) : laneKey;

  try {
    const parsed: unknown = JSON.parse(rawLaneSpec);
    if (Array.isArray(parsed)) {
      if (parsed.length === 2 && typeof parsed[0] === "string" && typeof parsed[1] === "string") {
        laneAgent = parsed[0].trim() || null;
        laneSession = parsed[1].trim() || null;
      } else if (
        parsed.length === 3
        && typeof parsed[0] === "string"
        && typeof parsed[1] === "string"
        && typeof parsed[2] === "string"
      ) {
        laneAgent = parsed[1].trim() || null;
        laneSession = parsed[2].trim() || null;
      }
    }
  } catch {
    // Non-JSON laneKey; fall through to binding inspection.
  }

  let bindingAgent: string | null = null;
  let bindingSession: string | null = null;
  if (isPlainObject(payload) && isPlainObject(payload.binding)) {
    if (typeof payload.binding.agentId === "string" && payload.binding.agentId.trim().length > 0) {
      bindingAgent = payload.binding.agentId.trim();
    }
    if (typeof payload.binding.sessionId === "string" && payload.binding.sessionId.trim().length > 0) {
      bindingSession = payload.binding.sessionId.trim();
    }
  }

  const identityMismatch = Boolean(
    (laneAgent && bindingAgent && laneAgent !== bindingAgent)
    || (laneSession && bindingSession && laneSession !== bindingSession),
  );

  return {
    agentId: laneAgent ?? bindingAgent,
    sessionId: laneSession ?? bindingSession,
    identityMismatch,
  };
}

/**
 * Fail-closed per-hook subscription ACL evaluator.
 * - Missing ACL or empty allowlist arrays ALWAYS return false.
 * - Specific agent/session allowlists NEVER match when event identity is absent.
 */
export function matchesSubscriptionAcl(
  acl: HookSubscriptionAcl | undefined | null,
  target: { agentId: string | null; sessionId: string | null; eventKind: string },
): boolean {
  if (!acl) return false;

  if (acl.agents === "*") {
    // Wildcard agent access explicitly granted.
  } else if (Array.isArray(acl.agents) && acl.agents.length > 0) {
    if (!target.agentId || !acl.agents.includes(target.agentId)) return false;
  } else {
    return false;
  }

  if (acl.sessions === undefined || acl.sessions === "*") {
    // All sessions for matched agent(s).
  } else if (Array.isArray(acl.sessions) && acl.sessions.length > 0) {
    if (!target.sessionId || !acl.sessions.includes(target.sessionId)) return false;
  } else {
    return false;
  }

  if (acl.eventKinds === "*") {
    return true;
  }
  if (Array.isArray(acl.eventKinds) && acl.eventKinds.length > 0) {
    return Boolean(target.eventKind && acl.eventKinds.includes(target.eventKind));
  }
  return false;
}

interface ValidatedModify {
  ok: true;
  verdict: HookVerdictAction;
  payload?: unknown;
  payloadBytes?: Buffer;
  reason: string | null;
}

interface InvalidVerdict {
  ok: false;
  reason: string;
}

function validateHookVerdict(
  rawVerdict: unknown,
  originalRawPayload: unknown,
  maxPayloadBytes: number,
): ValidatedModify | InvalidVerdict {
  if (!isPlainObject(rawVerdict)) {
    return { ok: false, reason: "malformed_verdict" };
  }
  const action = rawVerdict.verdict;
  if (action !== "allow" && action !== "block" && action !== "modify") {
    return { ok: false, reason: "malformed_verdict" };
  }
  const reason = sanitizeVerdictReason(rawVerdict.reason, null);
  if (action !== "modify") {
    return { ok: true, verdict: action, reason };
  }

  if (!Object.prototype.hasOwnProperty.call(rawVerdict, "payload") || rawVerdict.payload === undefined) {
    return { ok: false, reason: "malformed_verdict" };
  }
  const candidate = rawVerdict.payload;
  if (isPlainObject(originalRawPayload)) {
    if (!isPlainObject(candidate)) {
      return { ok: false, reason: "malformed_verdict" };
    }
    // Preserve envelope identity fields so modify hooks cannot spoof another agent/session/invocation.
    if (
      typeof originalRawPayload.protocol === "string"
      && candidate.protocol !== originalRawPayload.protocol
    ) {
      return { ok: false, reason: "modify_identity_violation" };
    }
    if (
      typeof originalRawPayload.invocationId === "string"
      && candidate.invocationId !== originalRawPayload.invocationId
    ) {
      return { ok: false, reason: "modify_identity_violation" };
    }
    if (isPlainObject(originalRawPayload.binding)) {
      if (!isPlainObject(candidate.binding)) {
        return { ok: false, reason: "modify_identity_violation" };
      }
      if (
        typeof originalRawPayload.binding.agentId === "string"
        && candidate.binding.agentId !== originalRawPayload.binding.agentId
      ) {
        return { ok: false, reason: "modify_identity_violation" };
      }
      if (
        typeof originalRawPayload.binding.sessionId === "string"
        && candidate.binding.sessionId !== originalRawPayload.binding.sessionId
      ) {
        return { ok: false, reason: "modify_identity_violation" };
      }
    }
  }

  if (isPlainObject(originalRawPayload) && isPlainObject(originalRawPayload.frame)) {
    const originalFrame = originalRawPayload.frame;
    const changedFrame = isPlainObject(candidate) && candidate.frame;
    if (!isPlainObject(changedFrame) ||
        ["lane", "epoch", "id", "cursor"].some(key => changedFrame[key] !== originalFrame[key]) ||
        (isPlainObject(originalFrame.event) &&
          (!isPlainObject(changedFrame.event) || changedFrame.event.sessionId !== originalFrame.event.sessionId))) {
      return { ok: false, reason: "modify_identity_violation" };
    }
  }

  let encoded: string;
  try {
    encoded = JSON.stringify(candidate);
  } catch {
    return { ok: false, reason: "malformed_verdict" };
  }
  if (typeof encoded !== "string") {
    return { ok: false, reason: "malformed_verdict" };
  }
  const payloadBytes = Buffer.from(encoded, "utf8");
  if (payloadBytes.length > maxPayloadBytes) {
    return { ok: false, reason: "payload_too_large" };
  }
  return {
    ok: true,
    verdict: "modify",
    payload: JSON.parse(encoded),
    payloadBytes,
    reason,
  };
}

/** Only immutable transport coordinates travel with a block notice, never raw content. */
function blockedTransportEvidence(row: HotCacheEventRow): unknown {
  try {
    const payload = JSON.parse(row.payload.toString("utf8"));
    const frame = payload?.frame;
    if (!isPlainObject(frame) || !isPlainObject(frame.event)) return null;
    return { frame: { lane: frame.lane, epoch: frame.epoch, id: frame.id, cursor: frame.cursor,
      event: { sessionId: frame.event.sessionId } } };
  } catch { return null; }
}

interface PendingLaneItem {
  chunkId: string;
  seq: number;
}

interface LaneQueueState {
  items: PendingLaneItem[];
  pumping: Promise<void> | undefined;
}

/**
 * Per-lane `blocking: true` outbound hook gate backed by HotCacheStore's `<1 ms`
 * EventEmitter bell and read-only SQLite chunk handles.
 *
 * Guarantees:
 * - Lane isolation: a slow/hanging hook on Lane A ONLY holds Lane A outbound;
 *   unrelated lanes and all `blocking: false` consumers proceed unblocked.
 * - Forensic integrity: raw payloads remain verbatim in Hot Cache SQLite; `modify`
 *   verdicts forward transformed payloads to outbound delivery and persist
 *   attributed secret-free diffs + SHA-256 digests in `gateway.db` (`hook_verdicts`).
 * - Fail-closed default: timeout, crash, malformed verdict, or envelope identity
 *   tampering defaults to `"block"` unless the hook explicitly sets `onTimeout: "allow"`.
 */
export class BlockingOutboundGate {
  private readonly store: HotCacheStore;
  private readonly consumerId: string;
  private readonly laneFilter?: (laneKey: string) => boolean;
  private readonly hooks: readonly (BlockingHookRegistration & {
    order: number;
    onTimeout: BlockingTimeoutPolicy;
    enabled: boolean;
  })[];
  private readonly verdictStore: HookVerdictStore;
  private readonly chainTimeoutMs: number;
  private readonly maxPayloadBytes: number;
  private readonly onDeliver: BlockingOutboundGateOptions["onDeliver"];
  private readonly onBlocked?: BlockingOutboundGateOptions["onBlocked"];
  private readonly nowMs: () => number;

  private readonly laneQueues = new Map<string, LaneQueueState>();
  private readonly activeAbortControllers = new Set<AbortController>();
  private readonly onAppendBound: (notice: HotCacheAppendNotice) => void;

  private started = false;
  private closed = false;
  private highestScheduledSeq = 0;
  private highestCompletedSeq = 0;
  private highestCompletedChunkId = "";
  private pendingEvents = 0;
  private pendingVerdictWrites = 0;
  private cursorUncertain = false;
  private readonly retryWaiters = new Set<() => void>();
  private readonly readyDeliveries = new Map<number, () => Promise<void>>();
  private lastError: SafeStatusErrorClass | null = null;
  private totals = {
    allowed: 0,
    modified: 0,
    blocked: 0,
    timedOut: 0,
    errored: 0,
    aclSkipped: 0,
  };

  constructor(options: BlockingOutboundGateOptions) {
    this.store = options.store;
    this.consumerId = options.consumerId ?? "outbound-blocking-gate";
    this.laneFilter = options.lanes;
    if (!SAFE_ID_RE.test(this.consumerId)) {
      throw new Error("invalid blocking gate consumerId");
    }
    this.verdictStore = options.verdictStore ?? new InMemoryHookVerdictRepo();
    this.maxPayloadBytes = positiveInt(
      options.maxPayloadBytes ?? DEFAULT_MAX_PAYLOAD_BYTES,
      "maxPayloadBytes",
    );
    this.onDeliver = options.onDeliver;
    this.onBlocked = options.onBlocked;
    this.nowMs = options.nowMs ?? Date.now;

    const seenIds = new Set<string>();
    const normalizedHooks = options.hooks.map((hook) => {
      if (!SAFE_ID_RE.test(hook.id)) {
        throw new Error(`invalid blocking hook id: ${String(hook.id)}`);
      }
      if (seenIds.has(hook.id)) {
        throw new Error(`duplicate blocking hook id: ${hook.id}`);
      }
      seenIds.add(hook.id);
      if (
        !Number.isSafeInteger(hook.timeoutMs)
        || hook.timeoutMs < 1
        || hook.timeoutMs > MAX_BLOCKING_HOOK_TIMEOUT_MS
      ) {
        throw new Error(`invalid blocking hook timeoutMs for ${hook.id}`);
      }
      const onTimeout: BlockingTimeoutPolicy = hook.onTimeout ?? "block";
      if (onTimeout !== "block" && onTimeout !== "allow") {
        throw new Error(`invalid blocking hook onTimeout for ${hook.id}`);
      }
      return {
        ...hook,
        order: hook.order ?? 0,
        onTimeout,
        enabled: hook.enabled ?? true,
      };
    });
    normalizedHooks.sort((a, b) => (a.order - b.order) || a.id.localeCompare(b.id));
    this.hooks = normalizedHooks;

    const sumHookTimeouts = normalizedHooks
      .filter(h => h.enabled)
      .reduce((sum, h) => sum + h.timeoutMs, 0);
    const defaultChainTimeout = Math.min(
      MAX_BLOCKING_HOOK_TIMEOUT_MS,
      Math.max(DEFAULT_BLOCKING_HOOK_TIMEOUT_MS, sumHookTimeouts || DEFAULT_BLOCKING_HOOK_TIMEOUT_MS),
    );
    this.chainTimeoutMs = positiveInt(
      options.chainTimeoutMs ?? defaultChainTimeout,
      "chainTimeoutMs",
    );

    this.onAppendBound = (notice: HotCacheAppendNotice) => {
      if (this.closed) return;
      if (this.laneFilter && !this.laneFilter(notice.laneKey)) {
        if (notice.seq > this.highestScheduledSeq) {
          this.highestScheduledSeq = notice.seq;
        }
        if (notice.seq > this.highestCompletedSeq) {
          this.highestCompletedSeq = notice.seq;
          this.highestCompletedChunkId = notice.chunkId;
        }
        if (this.pendingEvents === 0) {
          void this.advanceContiguousCursor();
        }
        return;
      }
      this.enqueueRef(notice.laneKey, notice.chunkId, notice.seq);
    };
  }

  /** Register blocking consumer on HotCacheStore, recover any persisted backlog, then attach `<1 ms` append bell. */
  async start(): Promise<void> {
    if (this.started || this.closed) return;
    this.started = true;
    const health = await this.store.registerConsumer({
      id: this.consumerId,
      blocking: true,
      timeoutMs: this.chainTimeoutMs,
      onTimeout: "block",
      ...(this.laneFilter ? { lanes: this.laneFilter } : {}),
    });
    this.highestCompletedSeq = health.lastSeq;
    this.highestScheduledSeq = health.lastSeq;
    this.highestCompletedChunkId = health.chunkId;

    // Recover persisted backlog synchronously BEFORE attaching the live append listener
    // so live arrivals can never bump highestScheduledSeq ahead of unread backlog rows.
    let cursor = health.lastSeq;
    let skippedNonMatching = false;
    while (!this.closed) {
      const backlog = this.store.readAfter({ afterSeq: cursor, limit: 500 });
      if (backlog.length === 0) break;
      for (const row of backlog) {
        if (this.laneFilter && !this.laneFilter(row.laneKey)) {
          if (row.seq > this.highestScheduledSeq) this.highestScheduledSeq = row.seq;
          if (row.seq > this.highestCompletedSeq) {
            this.highestCompletedSeq = row.seq;
            this.highestCompletedChunkId = row.chunkId;
          }
          skippedNonMatching = true;
        } else {
          this.enqueueRef(row.laneKey, row.chunkId, row.seq);
        }
        if (row.seq > cursor) cursor = row.seq;
      }
      if (backlog.length < 500) break;
    }

    this.store.on("append", this.onAppendBound);
    if (skippedNonMatching && this.pendingEvents === 0) {
      await this.advanceContiguousCursor();
    }
  }

  /** Read-only sanitized health and verdict totals for status endpoints. */
  status(): BlockingGateStatus {
    return {
      status: this.lastError ? "degraded" : "ok",
      registeredHooks: this.hooks.filter(h => h.enabled).length,
      activeLanes: this.laneQueues.size,
      pendingEvents: this.pendingEvents,
      pendingVerdictWrites: this.pendingVerdictWrites,
      totals: { ...this.totals },
      lastError: this.lastError,
    };
  }

  /** Wait until all currently queued lane events and async verdict writes settle. */
  async drain(): Promise<void> {
    while (true) {
      const activePumps: Promise<void>[] = [];
      for (const state of this.laneQueues.values()) {
        if (state.pumping) activePumps.push(state.pumping);
      }
      if (activePumps.length === 0) break;
      await Promise.allSettled(activePumps);
    }
    await this.advanceContiguousCursor();
    try {
      await this.store.flushPersistence();
      this.cursorUncertain = false;
    } catch (error) {
      this.cursorUncertain = true;
      throw error;
    }
  }

  /** Stop intake, abort all in-flight hooks (reaping child process groups), and flush verdict writes. */
  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    this.store.off("append", this.onAppendBound);
    for (const controller of [...this.activeAbortControllers]) {
      controller.abort();
    }
    for (const wake of [...this.retryWaiters]) wake();
    try {
      await this.drain();
    } finally {
      if (!this.store.isClosed) this.store.unregisterConsumer(this.consumerId, {
        retainPersistedFloor: this.pendingEvents > 0 || this.cursorUncertain,
      });
    }
  }

  private enqueueRef(laneKey: string, chunkId: string, seq: number): void {
    if (seq <= this.highestScheduledSeq) return;
    this.highestScheduledSeq = seq;
    let state = this.laneQueues.get(laneKey);
    if (!state) {
      state = { items: [], pumping: undefined };
      this.laneQueues.set(laneKey, state);
    }
    state.items.push({ chunkId, seq });
    this.pendingEvents += 1;
    this.scheduleLanePump(laneKey, state);
  }

  private scheduleLanePump(laneKey: string, state: LaneQueueState): void {
    if (state.pumping || state.items.length === 0) return;
    state.pumping = Promise.resolve()
      .then(() => this.pumpLane(laneKey, state))
      .finally(() => {
        state.pumping = undefined;
        if (!this.closed && state.items.length > 0) {
          this.scheduleLanePump(laneKey, state);
        } else if (state.items.length === 0) {
          this.laneQueues.delete(laneKey);
        }
      });
  }

  private async pumpLane(laneKey: string, state: LaneQueueState): Promise<void> {
    while (!this.closed && state.items.length > 0) {
      const item = state.items[0]!;
      let completed = false;
      try {
        const rowMap = this.store.readRowsBySeq([item]);
        const row = rowMap.get(item.seq);
        if (row) {
          completed = await this.processRow(row);
        } else {
          completed = true; // Rolled off under 1 GiB Hot Cache hard cap
        }
      } catch (error) {
        this.lastError = sanitizeStatusErrorClass(error, "hook_processing_error");
        // Keep this row and its durable floor; siblings have independent pumps.
      }
      if (!completed && this.closed) {
        // Leave aborted in-flight item unacknowledged so restart replays from durable cursor.
        return;
      }
      if (!completed) {
        await this.waitForRetry();
        continue;
      }
      this.readyDeliveries.delete(item.seq);
      state.items.shift();
      this.pendingEvents = Math.max(0, this.pendingEvents - 1);
      if (item.seq > this.highestCompletedSeq) {
        this.highestCompletedSeq = item.seq;
        this.highestCompletedChunkId = item.chunkId;
      }
      await this.advanceContiguousCursor();
    }
  }

  private async advanceContiguousCursor(): Promise<void> {
    if (this.store.isClosed || !this.store.consumerHealth(this.consumerId)) return;
    let minPendingSeq = Infinity;
    let minPendingChunk = this.highestCompletedChunkId;
    for (const lane of this.laneQueues.values()) {
      const head = lane.items[0];
      if (head && head.seq < minPendingSeq) {
        minPendingSeq = head.seq;
        minPendingChunk = head.chunkId;
      }
    }
    const watermarkSeq = Number.isFinite(minPendingSeq)
      ? Math.max(0, minPendingSeq - 1)
      : this.highestCompletedSeq;
    const watermarkChunk = Number.isFinite(minPendingSeq)
      ? minPendingChunk
      : this.highestCompletedChunkId;
    if (watermarkSeq > 0 && watermarkChunk) {
      try {
        await this.store.advanceCursor(this.consumerId, watermarkChunk, watermarkSeq);
        this.cursorUncertain = false;
      } catch (error) {
        this.cursorUncertain = true;
        this.lastError = sanitizeStatusErrorClass(error, "hook_processing_error");
      }
    }
  }

  private async waitForRetry(): Promise<void> {
    if (this.closed) return;
    await new Promise<void>(resolve => {
      const wake = () => { clearTimeout(timer); this.retryWaiters.delete(wake); resolve(); };
      const timer = setTimeout(wake, 50);
      this.retryWaiters.add(wake);
    });
  }

  private async deliverOnce(row: HotCacheEventRow, deliver: () => void | Promise<void>): Promise<void> {
    const pending = async () => { await deliver(); };
    this.readyDeliveries.set(row.seq, pending);
    await pending();
  }

  private async processRow(row: HotCacheEventRow): Promise<boolean> {
    const retryDelivery = this.readyDeliveries.get(row.seq);
    if (retryDelivery) { await retryDelivery(); return true; }
    const rawBuffer = row.payload;
    const rawSha256 = sha256Hex(rawBuffer);

    let rawPayload: unknown;
    try {
      rawPayload = JSON.parse(rawBuffer.toString("utf8"));
    } catch {
      rawPayload = rawBuffer.toString("utf8");
    }

    const identity = resolveEventIdentity(row.laneKey, rawPayload);
    const enabledHooks = this.hooks.filter(h => h.enabled);

    // Fail closed if laneKey and envelope binding disagree while blocking hooks are active.
    if (identity.identityMismatch && enabledHooks.length > 0) {
      this.totals.blocked += 1;
      const now = this.nowMs();
      await this.queueVerdictWrite({
        laneKey: row.laneKey,
        seq: row.seq,
        invocationId: row.invocationId,
        hookId: "gate.identity",
        verdict: "block",
        reason: "lane_identity_mismatch",
        timedOut: false,
        durationMs: 0,
        rawSha256,
        modifiedSha256: null,
        diffSummary: null,
        createdMs: now,
      });
      await this.deliverOnce(row, () => this.emitBlocked({
        originalPayload: blockedTransportEvidence(row),
        type: "hook_blocked",
        laneKey: row.laneKey,
        agentId: identity.agentId,
        sessionId: identity.sessionId,
        seq: row.seq,
        invocationId: row.invocationId,
        hookId: "gate.identity",
        reason: "lane_identity_mismatch",
        timedOut: false,
        createdMs: now,
      }));
      return true;
    }

    const matchingHooks = enabledHooks.filter((hook) => {
      const matched = matchesSubscriptionAcl(hook.acl, {
        agentId: identity.agentId,
        sessionId: identity.sessionId,
        eventKind: row.eventKind,
      });
      if (!matched) this.totals.aclSkipped += 1;
      return matched;
    });

    if (matchingHooks.length === 0) {
      await this.deliverOnce(row, () => this.onDeliver({
        epoch: row.epoch,
        chunkId: row.chunkId,
        seq: row.seq,
        laneKey: row.laneKey,
        agentId: identity.agentId,
        sessionId: identity.sessionId,
        eventKind: row.eventKind,
        invocationId: row.invocationId,
        createdMs: row.createdMs,
        payload: rawPayload,
        modified: false,
        modifiedBy: [],
        rawSha256,
        deliveredSha256: rawSha256,
      }));
      return true;
    }

    let currentPayload = rawPayload;
    let currentBytes = rawBuffer;
    let currentSha256 = rawSha256;
    const modifiedBy: string[] = [];
    const chainDeadline = performance.now() + this.chainTimeoutMs;

    for (const hook of matchingHooks) {
      if (this.closed) return false;
      const remainingChainMs = Math.floor(chainDeadline - performance.now());
      const hookStart = performance.now();

      if (remainingChainMs <= 0) {
        const applied = await this.handleHookFault({
          row,
          identity,
          hook,
          rawSha256,
          timedOut: true,
          reason: "chain_timeout",
          durationMs: 0,
        });
        if (applied === "block") return true;
        continue;
      }

      const effectiveTimeoutMs = Math.max(1, Math.min(hook.timeoutMs, remainingChainMs));
      const controller = new AbortController();
      this.activeAbortControllers.add(controller);

      let rawResult: unknown;
      let fault: { timedOut: boolean; reason: string } | undefined;
      try {
        const request: BlockingHookRequest = {
          protocol: BLOCKING_OUTBOUND_HOOK_PROTOCOL,
          hookId: hook.id,
          laneKey: row.laneKey,
          agentId: identity.agentId,
          sessionId: identity.sessionId,
          seq: row.seq,
          eventKind: row.eventKind,
          invocationId: row.invocationId,
          createdMs: row.createdMs,
          payload: structuredClone(currentPayload),
        };
        rawResult = await evaluateWithTimeout(
          hook.handler,
          request,
          effectiveTimeoutMs,
          controller,
        );
      } catch (error) {
        if (this.closed && controller.signal.aborted) return false;
        fault = classifyHookFailure(error);
      } finally {
        this.activeAbortControllers.delete(controller);
      }

      const durationMs = Math.max(0, Math.round(performance.now() - hookStart));
      if (fault) {
        const applied = await this.handleHookFault({
          row,
          identity,
          hook,
          rawSha256,
          timedOut: fault.timedOut,
          reason: fault.reason,
          durationMs,
        });
        if (applied === "block") return true;
        continue;
      }

      const validated = validateHookVerdict(rawResult, rawPayload, this.maxPayloadBytes);
      if (!validated.ok) {
        const applied = await this.handleHookFault({
          row,
          identity,
          hook,
          rawSha256,
          timedOut: false,
          reason: validated.reason,
          durationMs,
        });
        if (applied === "block") return true;
        continue;
      }

      const now = this.nowMs();
      if (validated.verdict === "allow") {
        this.totals.allowed += 1;
        await this.queueVerdictWrite({
          laneKey: row.laneKey,
          seq: row.seq,
          invocationId: row.invocationId,
          hookId: hook.id,
          verdict: "allow",
          reason: validated.reason,
          timedOut: false,
          durationMs,
          rawSha256,
          modifiedSha256: null,
          diffSummary: null,
          createdMs: now,
        });
        continue;
      }

      if (validated.verdict === "block") {
        this.totals.blocked += 1;
        const blockReason = validated.reason ?? "policy_blocked";
        await this.queueVerdictWrite({
          laneKey: row.laneKey,
          seq: row.seq,
          invocationId: row.invocationId,
          hookId: hook.id,
          verdict: "block",
          reason: blockReason,
          timedOut: false,
          durationMs,
          rawSha256,
          modifiedSha256: null,
          diffSummary: null,
          createdMs: now,
        });
        await this.deliverOnce(row, () => this.emitBlocked({
          originalPayload: blockedTransportEvidence(row),
          type: "hook_blocked",
          laneKey: row.laneKey,
          agentId: identity.agentId,
          sessionId: identity.sessionId,
          seq: row.seq,
          invocationId: row.invocationId,
          hookId: hook.id,
          reason: blockReason,
          timedOut: false,
          createdMs: now,
        }));
        return true;
      }

      // verdict === "modify": raw payload in Hot Cache stays verbatim; record attributed secret-free diff.
      const nextBytes = validated.payloadBytes!;
      const nextSha256 = sha256Hex(nextBytes);
      const diffSummary = buildSecretFreeDiffSummary(
        currentPayload,
        validated.payload,
        hook.id,
        currentBytes.length,
        nextBytes.length,
      );
      currentPayload = validated.payload;
      currentBytes = nextBytes;
      currentSha256 = nextSha256;
      modifiedBy.push(hook.id);
      this.totals.modified += 1;
      await this.queueVerdictWrite({
        laneKey: row.laneKey,
        seq: row.seq,
        invocationId: row.invocationId,
        hookId: hook.id,
        verdict: "modify",
        reason: validated.reason,
        timedOut: false,
        durationMs,
        rawSha256,
        modifiedSha256: nextSha256,
        diffSummary,
        createdMs: now,
      });
    }

    await this.deliverOnce(row, () => this.onDeliver({
      epoch: row.epoch,
      chunkId: row.chunkId,
      seq: row.seq,
      laneKey: row.laneKey,
      agentId: identity.agentId,
      sessionId: identity.sessionId,
      eventKind: row.eventKind,
      invocationId: row.invocationId,
      createdMs: row.createdMs,
      payload: currentPayload,
      modified: modifiedBy.length > 0,
      modifiedBy,
      rawSha256,
      deliveredSha256: currentSha256,
    }));
    return true;
  }

  private async handleHookFault(input: {
    row: HotCacheEventRow;
    identity: BlockingEventIdentity;
    hook: BlockingHookRegistration & { onTimeout: BlockingTimeoutPolicy };
    rawSha256: string;
    timedOut: boolean;
    reason: string;
    durationMs: number;
  }): Promise<"block" | "allow"> {
    if (input.timedOut) this.totals.timedOut += 1;
    else this.totals.errored += 1;

    const action: BlockingTimeoutPolicy = input.hook.onTimeout;
    const now = this.nowMs();
    const safeReason = sanitizeVerdictReason(input.reason, "hook_error")!;

    if (action === "block") {
      this.totals.blocked += 1;
      await this.queueVerdictWrite({
        laneKey: input.row.laneKey,
        seq: input.row.seq,
        invocationId: input.row.invocationId,
        hookId: input.hook.id,
        verdict: "block",
        reason: safeReason,
        timedOut: input.timedOut,
        durationMs: input.durationMs,
        rawSha256: input.rawSha256,
        modifiedSha256: null,
        diffSummary: null,
        createdMs: now,
      });
      await this.deliverOnce(input.row, () => this.emitBlocked({
        originalPayload: blockedTransportEvidence(input.row),
        type: "hook_blocked",
        laneKey: input.row.laneKey,
        agentId: input.identity.agentId,
        sessionId: input.identity.sessionId,
        seq: input.row.seq,
        invocationId: input.row.invocationId,
        hookId: input.hook.id,
        reason: safeReason,
        timedOut: input.timedOut,
        createdMs: now,
      }));
      return "block";
    }

    // Explicit opt-in fail-open ("allow")
    this.totals.allowed += 1;
    await this.queueVerdictWrite({
      laneKey: input.row.laneKey,
      seq: input.row.seq,
      invocationId: input.row.invocationId,
      hookId: input.hook.id,
      verdict: "allow",
      reason: input.timedOut ? "timeout_fail_open" : "error_fail_open",
      timedOut: input.timedOut,
      durationMs: input.durationMs,
      rawSha256: input.rawSha256,
      modifiedSha256: null,
      diffSummary: null,
      createdMs: now,
    });
    return "allow";
  }

  private async emitBlocked(notice: OutboundHookBlockedNotice): Promise<void> {
    if (!this.onBlocked) return;
    await this.onBlocked(notice);
  }

  /** Async durable ownership gates this lane's completion, never raw intake or sibling pumps. */
  private async queueVerdictWrite(record: NewHookVerdictRecord): Promise<void> {
    this.pendingVerdictWrites += 1;
    try {
      while (!this.closed) {
        try {
          await this.verdictStore.recordVerdict(record);
          return;
        } catch (error) {
          this.lastError = sanitizeStatusErrorClass(error, "hook_processing_error");
          await this.waitForRetry();
        }
      }
      throw new Error("hook_gate_closed_before_audit_commit");
    } finally {
      this.pendingVerdictWrites = Math.max(0, this.pendingVerdictWrites - 1);
    }
  }

}

async function evaluateWithTimeout(
  handler: BlockingHookHandler,
  request: BlockingHookRequest,
  timeoutMs: number,
  controller: AbortController,
): Promise<unknown> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  let timedOut = false;
  const evalPromise = handler.evaluate(request, { timeoutMs, signal: controller.signal });
  // Prevent unhandled rejection if timeout/abort settles the race before child cleanup exits.
  evalPromise.catch(() => undefined);
  try {
    return await Promise.race([
      evalPromise,
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => {
          timedOut = true;
          controller.abort();
          reject(
            new BlockingHookExecError(
              "timeout",
              `hook ${request.hookId} exceeded ${timeoutMs}ms timeout`,
            ),
          );
        }, timeoutMs);
        timer.unref?.();
      }),
    ]);
  } catch (error) {
    if (timedOut) {
      throw new BlockingHookExecError(
        "timeout",
        `hook ${request.hookId} exceeded ${timeoutMs}ms timeout`,
      );
    }
    throw error;
  } finally {
    if (timer) clearTimeout(timer);
  }
}

function classifyHookFailure(error: unknown): { timedOut: boolean; reason: string } {
  if (error instanceof BlockingHookExecError) {
    switch (error.kind) {
      case "timeout":
        return { timedOut: true, reason: "hook_timeout" };
      case "spawn":
        return { timedOut: false, reason: "hook_spawn_error" };
      case "non_zero_exit":
        return { timedOut: false, reason: "hook_crashed" };
      case "stdout_limit":
        return { timedOut: false, reason: "hook_stdout_limit" };
      case "stderr_limit":
        return { timedOut: false, reason: "hook_stderr_limit" };
      case "invalid_output":
        return { timedOut: false, reason: "malformed_verdict" };
      case "aborted":
        return { timedOut: false, reason: "hook_aborted" };
    }
  }
  return { timedOut: false, reason: "hook_crashed" };
}

function signalProcessGroup(
  child: ChildProcessWithoutNullStreams,
  signal: NodeJS.Signals,
  platform: NodeJS.Platform,
): void {
  const pid = child.pid;
  if (!pid) return;
  if (platform === "win32") {
    try {
      spawn("taskkill", ["/PID", String(pid), "/T", "/F"], {
        detached: false,
        stdio: "ignore",
        windowsHide: true,
      }).unref();
    } catch {
      child.kill(signal);
    }
    return;
  }
  try {
    process.kill(-pid, signal);
  } catch {
    try {
      child.kill(signal);
    } catch {
      // Already exited.
    }
  }
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  if (!value || typeof value !== "object" || Array.isArray(value)) return false;
  const proto = Object.getPrototypeOf(value);
  return proto === Object.prototype || proto === null;
}

function positiveInt(value: number, field: string): number {
  if (!Number.isSafeInteger(value) || value < 1) {
    throw new Error(`${field} must be a positive integer`);
  }
  return value;
}

function nonNegativeInt(value: number, field: string): number {
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new Error(`${field} must be a non-negative integer`);
  }
  return value;
}
