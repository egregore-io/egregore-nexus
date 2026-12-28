import { randomUUID } from "node:crypto";
import type { GatewayCallerIdentity } from "@server/api/http";
import { daemonQueryCaller } from "@server/command/ingress";
import type { DaemonIpcCaller } from "@server/daemon/ipc";
import { openDaemonAcpChannel } from "@server/daemon/ipc";
import {
  AcpChannelError,
  type AcpChannelSelector,
  type DaemonAcpChannel,
} from "./daemonChannel";

const INIT_ID = "gw-acp-init";
const PROMPT_ID = "gw-acp-prompt";
const PRIMARY_SESSION_ID = "primary";
const RECEPTION_METHOD = "_nexus/session/reception";
const DEFAULT_OVER_THE_WIRE_TIMEOUT_MS = 15_000;
const RPC_METHOD_NOT_FOUND = -32601;
const RPC_UNAUTHORIZED = -32001;
const RPC_FORBIDDEN = -32003;

export type OpenAcpChannelFn = (
  target: AcpChannelSelector,
  caller: DaemonIpcCaller,
  options?: { timeoutMs?: number; requestId?: string },
) => Promise<DaemonAcpChannel>;

export interface OverTheWireAcpPromptResult {
  commandId: string;
  sessionId: string;
  runtimeId: string;
  state: "completed" | "queued";
  admission: "submitted" | "native_queued" | "written";
}

export class OverTheWireAcpRefusedError extends Error {
  constructor(
    readonly status: number,
    readonly code: string,
    message: string,
  ) {
    super(message);
    this.name = "OverTheWireAcpRefusedError";
  }
}

/**
 * Matches the Slice 1 `RoutingTurnExec::bound_acp_port` exemption: headed Codex
 * (`CodexAppServerTransport`) and headed OpenCode (`OpenCodePluginBridge`) stay on
 * their structured non-PTY transports until their ACP bridges emit admission-level
 * `_nexus/session/reception` (tracked on T-1919). Returning `true` ensures phone and
 * relay sends never 501 or cut off live Codex/OpenCode sessions.
 */
export function isStructuredTransportExemption(
  descriptor: { harness?: string | null; mode?: string | null } | undefined,
): boolean {
  if (!descriptor) return false;
  const mode = (descriptor.mode ?? "").trim().toLowerCase();
  const harness = (descriptor.harness ?? "").trim().toLowerCase();
  return mode === "headed" && (harness === "codex" || harness === "opencode");
}

/**
 * True when the prompt entered Gateway over the wire (remote peer or external/trusted
 * tunnel/phone caller) rather than a same-machine `locality === "local"` call (including
 * local passkey sessions).
 */
export function isOverTheWirePromptCaller(
  caller: GatewayCallerIdentity | null,
  hasPeerAuth: boolean,
): boolean {
  if (hasPeerAuth) return true;
  if (!caller) return false;
  if (caller.locality === "external" || caller.locality === "trusted") return true;
  if (caller.access === "peer") return true;
  return false;
}

function extractErrorReason(errorObj: unknown): string {
  if (!errorObj || typeof errorObj !== "object") return "ACP prompt failed";
  const rec = errorObj as Record<string, unknown>;
  const data = rec.data;
  if (data && typeof data === "object") {
    const reason = (data as Record<string, unknown>).reason;
    if (typeof reason === "string" && reason.trim()) return reason.trim();
  }
  if (typeof rec.message === "string" && rec.message.trim()) return rec.message.trim();
  return "ACP prompt failed";
}

async function receiveBounded(
  channel: DaemonAcpChannel,
  deadlineMs: number,
): Promise<string | null> {
  const remaining = deadlineMs - Date.now();
  if (remaining <= 0) {
    throw new OverTheWireAcpRefusedError(504, "acp_timeout", "timed out waiting for ACP prompt receipt");
  }
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([
      channel.receive(),
      new Promise<never>((_resolve, reject) => {
        timer = setTimeout(() => {
          reject(
            new OverTheWireAcpRefusedError(
              504,
              "acp_timeout",
              "timed out waiting for ACP prompt receipt",
            ),
          );
        }, remaining);
        timer.unref?.();
      }),
    ]);
  } finally {
    if (timer !== undefined) clearTimeout(timer);
  }
}

/**
 * Route an over-the-wire prompt through `acp_channel::open` (`RoutedAcpSessionPort`).
 * Owners without an ACP adapter are refused fail-closed (`501 acp_unsupported`) with
 * zero fallback to legacy `harness.prompt` command intents.
 */
export async function dispatchOverTheWirePromptViaAcp(params: {
  target: AcpChannelSelector;
  caller: GatewayCallerIdentity;
  text: string;
  clientMessageId?: string;
  openChannel?: OpenAcpChannelFn;
  timeoutMs?: number;
  nexusHome?: string;
}): Promise<OverTheWireAcpPromptResult> {
  const timeoutMs = params.timeoutMs ?? DEFAULT_OVER_THE_WIRE_TIMEOUT_MS;
  const deadlineMs = Date.now() + timeoutMs;
  const opener = params.openChannel ?? openDaemonAcpChannel;
  // Omit conversationId on open unless explicitly provided so Core ACKs with
  // target.conversationId === null pass validateAck.
  const openTarget: AcpChannelSelector = {
    agentId: params.target.agentId,
    runtimeId: params.target.runtimeId,
    sessionId: params.target.sessionId,
    ...(params.target.conversationId !== undefined
      ? { conversationId: params.target.conversationId }
      : {}),
  };
  const ipcCaller = params.openChannel
    ? {
        agentId: params.caller.agentId,
        session: params.caller.sessionId ?? openTarget.sessionId,
        name: params.caller.name || "operator",
        kind: params.caller.kind ?? (params.caller.agentId ? ("agent" as const) : ("human" as const)),
        project: params.caller.project ?? "",
        tier: params.caller.tier ?? ("agent" as const),
        locality: params.caller.locality ?? ("external" as const),
        access: params.caller.access,
        principalId: params.caller.principalId,
      }
    : await daemonQueryCaller(params.caller, { nexusHome: params.nexusHome });

  let channel: DaemonAcpChannel;
  try {
    channel = await opener(openTarget, ipcCaller, {
      timeoutMs,
      requestId: params.clientMessageId ? `acp_${params.clientMessageId}` : undefined,
    });
  } catch (err) {
    if (err instanceof AcpChannelError) {
      if (err.code === "unavailable") {
        throw new OverTheWireAcpRefusedError(
          503,
          "acp_unavailable",
          "daemon ACP channel is unavailable",
        );
      }
      if (err.code === "invalid_ack" && err.rpcErrorCode === RPC_METHOD_NOT_FOUND) {
        throw new OverTheWireAcpRefusedError(
          501,
          "acp_unsupported",
          "session owner does not support ACP; fallback is disabled",
        );
      }
      if (
        err.code === "invalid_ack" &&
        (err.rpcErrorCode === RPC_UNAUTHORIZED || err.rpcErrorCode === RPC_FORBIDDEN)
      ) {
        throw new OverTheWireAcpRefusedError(
          403,
          "acp_forbidden",
          "caller is not authorized for ACP channel control",
        );
      }
      throw new OverTheWireAcpRefusedError(502, `acp_${err.code}`, err.message);
    }
    const msg = err instanceof Error ? err.message : String(err);
    throw new OverTheWireAcpRefusedError(502, "acp_open_failed", msg);
  }

  try {
    await channel.send(
      JSON.stringify({
        jsonrpc: "2.0",
        id: INIT_ID,
        method: "initialize",
        params: { protocolVersion: 1 },
      }),
    );

    // Wait for initialize response (bounded by deadlineMs).
    while (true) {
      const raw = await receiveBounded(channel, deadlineMs);
      if (raw === null) {
        throw new OverTheWireAcpRefusedError(502, "acp_closed", "ACP channel closed during initialize");
      }
      const msg = JSON.parse(raw) as Record<string, unknown>;
      if (msg.id === INIT_ID && ("result" in msg || "error" in msg)) {
        if ("error" in msg) {
          throw new OverTheWireAcpRefusedError(502, "acp_init_failed", extractErrorReason(msg.error));
        }
        break;
      }
    }

    const promptSessionId = channel.profile.target.conversationId ?? PRIMARY_SESSION_ID;
    await channel.send(
      JSON.stringify({
        jsonrpc: "2.0",
        id: PROMPT_ID,
        method: "session/prompt",
        params: {
          sessionId: promptSessionId,
          prompt: [{ type: "text", text: params.text }],
          ...(params.clientMessageId
            ? { _meta: { nexus: { clientMessageId: params.clientMessageId } } }
            : {}),
        },
      }),
    );

    while (true) {
      const raw = await receiveBounded(channel, deadlineMs);
      if (raw === null) {
        throw new OverTheWireAcpRefusedError(502, "acp_closed", "ACP channel closed before prompt receipt");
      }
      const msg = JSON.parse(raw) as Record<string, unknown>;

      if (msg.method === RECEPTION_METHOD && msg.params && typeof msg.params === "object") {
        const rec = msg.params as Record<string, unknown>;
        if (rec.requestId === PROMPT_ID) {
          if (rec.stage === "api_accepted") {
            return {
              commandId: params.clientMessageId || `acp_${randomUUID()}`,
              sessionId: openTarget.sessionId,
              runtimeId: openTarget.runtimeId,
              state: "completed",
              admission: "submitted",
            };
          }
          if (rec.stage === "terminal_received") {
            if (rec.admission === "native_queued") {
              return {
                commandId: params.clientMessageId || `acp_${randomUUID()}`,
                sessionId: openTarget.sessionId,
                runtimeId: openTarget.runtimeId,
                state: "queued",
                admission: "native_queued",
              };
            }
            if (rec.admission === "written") {
              return {
                commandId: params.clientMessageId || `acp_${randomUUID()}`,
                sessionId: openTarget.sessionId,
                runtimeId: openTarget.runtimeId,
                state: "queued",
                admission: "written",
              };
            }
          }
        }
        continue;
      }

      // Native ACP / structured backends without _nexus/session/reception confirm prompt
      // acceptance on first session/update; return immediately instead of holding the HTTP
      // POST open for the full multi-minute LLM turn.
      if (msg.method === "session/update" && channel.profile.backend === "native-acp") {
        return {
          commandId: params.clientMessageId || `acp_${randomUUID()}`,
          sessionId: openTarget.sessionId,
          runtimeId: openTarget.runtimeId,
          state: "completed",
          admission: "submitted",
        };
      }

      if (msg.id === PROMPT_ID && ("result" in msg || "error" in msg)) {
        if ("error" in msg) {
          throw new OverTheWireAcpRefusedError(502, "acp_prompt_failed", extractErrorReason(msg.error));
        }
        return {
          commandId: params.clientMessageId || `acp_${randomUUID()}`,
          sessionId: openTarget.sessionId,
          runtimeId: openTarget.runtimeId,
          state: "completed",
          admission: "submitted",
        };
      }
    }
  } finally {
    await channel.close().catch(() => undefined);
  }
}
