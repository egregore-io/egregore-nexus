/**
 * Thin AG-UI session-lane <-> ACP channel translator (Slice B2b).
 *
 * Opt-in via `NEXUS_AGUI_ACP_BRIDGE=1` (or explicit `deps.acpLaneBridge`).
 * Routes AG-UI session-lane queue mutations and `send_now` onto the exact same
 * authenticated Core ACP channel path as `/api/v1/agents/{id}/acp`, using
 * short-lived open -> RPC -> close calls so single-owner attachments are never
 * held idle across a browser tab's lifetime, and failing closed without
 * silent downgrade on authority or transport errors.
 */
import { daemonQueryCaller } from "../command/ingress";
import { openDaemonAcpChannel } from "../daemon/ipc";
import {
  AcpAuthorityError,
  sameAcpPrincipal,
  type AcpAuthorityOperation,
  type AcpChannelAuthority,
  type makeAcpAuthorizer,
} from "../acp/authority";
import {
  AcpChannelError,
  type AcpChannelSelector,
  type DaemonAcpChannel,
} from "../acp/daemonChannel";
import { parseAcpWire } from "../acp/wire";

export const AGUI_ACP_BRIDGE_ENV = "NEXUS_AGUI_ACP_BRIDGE";
export const ACP_PRIMARY_SESSION_ID = "primary";
export const ACP_QUEUE_SNAPSHOT_METHOD = "_nexus/session/queue/snapshot";
export const ACP_QUEUE_MUTATE_METHOD = "_nexus/session/queue/mutate";
export const ACP_SEND_QUEUED_NOW_METHOD = "_nexus/session/send_queued_now";

const DEFAULT_TIMEOUT_MS = 15_000;
const MAX_SKIPPED_INBOUND_FRAMES = 128;

export interface AguiBoundSessionTarget {
  name?: string;
  agentId?: string;
  expectedSessionId?: string;
}

export interface AguiQueueMutationPayload {
  action: "cancel" | "edit" | "reorder" | "redirect_now";
  clientMutationId: string;
  commandId?: string;
  expectedRevision?: number;
  text?: string;
  commandIds?: string[];
  expectedRevisions?: Array<{ commandId: string; revision: number }>;
}

export interface AguiAcpLaneBridgeOptions {
  authorize: ReturnType<typeof makeAcpAuthorizer>;
  open?(
    target: AcpChannelSelector,
    authority: AcpChannelAuthority,
    signal: AbortSignal,
  ): Promise<DaemonAcpChannel>;
  nexusHome?: string;
  timeoutMs?: number;
}

export interface AguiAcpLaneBridge {
  snapshotQueue(
    request: Request,
    target: AguiBoundSessionTarget,
    signal?: AbortSignal,
  ): Promise<Response>;
  mutateQueue(
    request: Request,
    target: AguiBoundSessionTarget,
    payload: AguiQueueMutationPayload,
    signal?: AbortSignal,
  ): Promise<Response>;
  sendQueuedNow(
    request: Request,
    target: AguiBoundSessionTarget,
    signal?: AbortSignal,
  ): Promise<Response>;
  close(): Promise<void>;
}

export function aguiAcpBridgeEnabled(env: NodeJS.ProcessEnv = process.env): boolean {
  const raw = env[AGUI_ACP_BRIDGE_ENV]?.trim().toLowerCase();
  return raw === "1" || raw === "true";
}

/** Pure AG-UI -> ACP frame codecs (no product/queue policy). */
export function aguiInputToAcpPrompt(id: string | number, text: string) {
  return {
    jsonrpc: "2.0" as const,
    id,
    method: "session/prompt" as const,
    params: {
      sessionId: ACP_PRIMARY_SESSION_ID,
      prompt: [{ type: "text" as const, text }],
    },
  };
}

export function aguiInterruptToAcpCancel() {
  return {
    jsonrpc: "2.0" as const,
    method: "session/cancel" as const,
    params: {
      sessionId: ACP_PRIMARY_SESSION_ID,
    },
  };
}

export function aguiQueueSnapshotToAcp(id: string | number) {
  return {
    jsonrpc: "2.0" as const,
    id,
    method: ACP_QUEUE_SNAPSHOT_METHOD,
    params: {
      sessionId: ACP_PRIMARY_SESSION_ID,
    },
  };
}

export function aguiQueueMutationToAcp(
  id: string | number,
  payload: AguiQueueMutationPayload,
) {
  // Never forward foreign selector fields (`agentId`, `expectedSessionId`, `name`);
  // Core pins target identity strictly from the authenticated channel's `Authority`.
  return {
    jsonrpc: "2.0" as const,
    id,
    method: ACP_QUEUE_MUTATE_METHOD,
    params: {
      sessionId: ACP_PRIMARY_SESSION_ID,
      action: payload.action,
      clientMutationId: payload.clientMutationId,
      ...(payload.commandId !== undefined ? { commandId: payload.commandId } : {}),
      ...(payload.expectedRevision !== undefined
        ? { expectedRevision: payload.expectedRevision }
        : {}),
      ...(payload.text !== undefined ? { text: payload.text } : {}),
      ...(payload.commandIds !== undefined ? { commandIds: payload.commandIds } : {}),
      ...(payload.expectedRevisions !== undefined
        ? { expectedRevisions: payload.expectedRevisions }
        : {}),
    },
  };
}

export function aguiSendNowToAcp(id: string | number) {
  return {
    jsonrpc: "2.0" as const,
    id,
    method: ACP_SEND_QUEUED_NOW_METHOD,
    params: {
      sessionId: ACP_PRIMARY_SESSION_ID,
    },
  };
}

export function acpErrorCodeToHttpStatus(code: number, method: string): number {
  if (code === -32602 || code === -32601) return 400;
  if (code === -32001) return 403;
  if (code === -32003) return 404;
  if (code === -32000 && method === ACP_QUEUE_MUTATE_METHOD) return 409;
  return 502;
}

function jsonResponse(body: unknown, status: number): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "content-type": "application/json" },
  });
}

function sameBinding(
  left: { agentId: string; runtimeId: string; sessionId: string },
  right: { agentId: string; runtimeId: string; sessionId: string },
): boolean {
  return (
    left.agentId === right.agentId &&
    left.runtimeId === right.runtimeId &&
    left.sessionId === right.sessionId
  );
}

function isObjectRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function cancellable<T>(promise: Promise<T>, signal: AbortSignal): Promise<T> {
  if (signal.aborted) {
    void promise.catch(() => undefined);
    return Promise.reject(new AcpChannelError("aborted"));
  }
  return new Promise<T>((resolve, reject) => {
    const onAbort = () => reject(new AcpChannelError("aborted"));
    signal.addEventListener("abort", onAbort, { once: true });
    promise.then(
      (value) => {
        signal.removeEventListener("abort", onAbort);
        resolve(value);
      },
      (error) => {
        signal.removeEventListener("abort", onAbort);
        reject(error);
      },
    );
  });
}

export function createAguiAcpLaneBridge(options: AguiAcpLaneBridgeOptions): AguiAcpLaneBridge {
  const timeoutMs =
    Number.isSafeInteger(options.timeoutMs) && (options.timeoutMs ?? 0) > 0
      ? options.timeoutMs!
      : DEFAULT_TIMEOUT_MS;
  const openChannel: NonNullable<AguiAcpLaneBridgeOptions["open"]> =
    options.open ??
    (async (target, authority, signal) => {
      const caller = await daemonQueryCaller(
        authority.caller,
        { nexusHome: options.nexusHome },
        signal,
      );
      signal.throwIfAborted();
      return openDaemonAcpChannel(target, caller, {
        nexusHome: options.nexusHome,
        signal,
      });
    });

  const active = new Set<AbortController>();
  const tasks = new Set<Promise<unknown>>();
  // Retains ownership of every raw acquisition and late channel-close cleanup
  // independently of bounded caller responses so `close()` never resolves early.
  const ownedCleanup = new Set<Promise<void>>();
  let closed = false;
  let closing: Promise<void> | undefined;
  let failedClose = false;
  let seq = 0;

  function trackCleanup(promise: Promise<void>): Promise<void> {
    const tracked = promise.catch(() => {
      failedClose = true;
    });
    ownedCleanup.add(tracked);
    void tracked.finally(() => {
      ownedCleanup.delete(tracked);
    });
    return tracked;
  }

  async function callRpc(
    request: Request,
    target: AguiBoundSessionTarget,
    operation: AcpAuthorityOperation,
    frame: { jsonrpc: "2.0"; id: string | number; method: string; params: Record<string, unknown> },
    requireAdvertised: boolean,
    outerSignal?: AbortSignal,
  ): Promise<
    | { ok: true; result: unknown; sessionId: string }
    | { ok: false; status: number; body: Record<string, unknown> }
  > {
    if (closed) {
      return { ok: false, status: 503, body: { error: "ACP lane bridge is shutting down" } };
    }
    const agentId = typeof target.agentId === "string" ? target.agentId.trim() : "";
    const sessionId =
      typeof target.expectedSessionId === "string" ? target.expectedSessionId.trim() : "";
    if (!agentId || !sessionId) {
      return {
        ok: false,
        status: 400,
        body: { error: "ACP bridge requires an exact bound agentId and expectedSessionId" },
      };
    }

    const abort = new AbortController();
    active.add(abort);
    const onOuterAbort = () => abort.abort();
    if (outerSignal?.aborted) abort.abort();
    else outerSignal?.addEventListener("abort", onOuterAbort, { once: true });
    const timer = setTimeout(() => abort.abort(), timeoutMs);

    let backend: DaemonAcpChannel | undefined;
    let acquired: DaemonAcpChannel | undefined;
    let backendClose: Promise<void> | undefined;
    const closeBackend = (channel?: DaemonAcpChannel): Promise<void> => {
      const targetChannel = channel ?? backend ?? acquired;
      if (!targetChannel) return Promise.resolve();
      backend = targetChannel;
      return (backendClose ??= trackCleanup(targetChannel.close()));
    };
    const onAbortCloseBackend = () => {
      void closeBackend();
    };
    abort.signal.addEventListener("abort", onAbortCloseBackend, { once: true });

    const run = (async (): Promise<
      | { ok: true; result: unknown; sessionId: string }
      | { ok: false; status: number; body: Record<string, unknown> }
    > => {
      try {
        abort.signal.throwIfAborted();
        const connectAuth = await cancellable(
          options.authorize(request, { agentId, sessionId }, "connect", abort.signal),
          abort.signal,
        );
        const opAuth = await cancellable(
          options.authorize(request, connectAuth.binding, operation, abort.signal),
          abort.signal,
        );
        if (
          !sameAcpPrincipal(connectAuth.caller, opAuth.caller) ||
          !sameBinding(connectAuth.binding, opAuth.binding)
        ) {
          throw new AcpAuthorityError(403);
        }

        const rawOpen = openChannel(opAuth.binding, opAuth, abort.signal);
        // Track the raw acquisition and any late channel close in `ownedCleanup`
        // independently of the bounded caller response.
        trackCleanup(
          rawOpen.then(
            async (channel) => {
              acquired = channel;
              if (abort.signal.aborted) {
                await closeBackend(channel);
              }
            },
            () => undefined,
          ),
        );
        const openedChannel = await cancellable(rawOpen, abort.signal);
        if (abort.signal.aborted) {
          await closeBackend(openedChannel);
          throw new AcpChannelError("aborted");
        }
        backend = openedChannel;
        if (!sameBinding(backend.profile.target, opAuth.binding)) {
          return {
            ok: false,
            status: 502,
            body: { error: "ACP channel target binding mismatch" },
          };
        }
        if (requireAdvertised && !backend.profile.sendMethods.includes(frame.method)) {
          return {
            ok: false,
            status: 400,
            body: { error: `${frame.method} is not supported by this session's ACP attachment` },
          };
        }

        // Re-verify caller and binding after acquiring the attachment, before sending.
        const preSendAuth = await cancellable(
          options.authorize(request, opAuth.binding, operation, abort.signal),
          abort.signal,
        );
        if (
          !sameAcpPrincipal(opAuth.caller, preSendAuth.caller) ||
          !sameBinding(opAuth.binding, preSendAuth.binding)
        ) {
          throw new AcpAuthorityError(403);
        }

        const wire = JSON.stringify(frame);
        const expectedIdKey = parseAcpWire(wire).idKey;
        await cancellable(backend.send(wire), abort.signal);

        let skipped = 0;
        for (;;) {
          const raw = await cancellable(backend.receive(), abort.signal);
          abort.signal.throwIfAborted();
          if (raw === null) {
            return {
              ok: false,
              status: 502,
              body: { error: "ACP channel closed before answering request" },
            };
          }
          const parsed = parseAcpWire(raw);
          // Ignore asynchronous notifications and unrelated server->client callbacks;
          // never answer or settle callbacks on a one-shot control call.
          if (parsed.kind !== "response") {
            skipped += 1;
            if (skipped > MAX_SKIPPED_INBOUND_FRAMES) {
              return {
                ok: false,
                status: 502,
                body: { error: "ACP channel exceeded inbound frame limit before response" },
              };
            }
            continue;
          }
          if (parsed.idKey !== expectedIdKey) {
            return {
              ok: false,
              status: 502,
              body: { error: "ACP channel returned an uncorrelated response id" },
            };
          }

          // Re-verify read authority before disclosing Core's reply back to the caller.
          const postRecvAuth = await cancellable(
            options.authorize(request, opAuth.binding, "read", abort.signal),
            abort.signal,
          );
          if (
            !sameAcpPrincipal(opAuth.caller, postRecvAuth.caller) ||
            !sameBinding(opAuth.binding, postRecvAuth.binding)
          ) {
            throw new AcpAuthorityError(403);
          }

          const decoded = JSON.parse(raw) as Record<string, unknown>;
          if (isObjectRecord(decoded.error)) {
            const code =
              typeof decoded.error.code === "number" ? decoded.error.code : -32603;
            const message =
              typeof decoded.error.message === "string" && decoded.error.message.trim()
                ? decoded.error.message
                : "ACP request failed";
            const status = acpErrorCodeToHttpStatus(code, frame.method);
            const data = isObjectRecord(decoded.error.data) ? decoded.error.data : undefined;
            return {
              ok: false,
              status,
              body: {
                ...(data ?? {}),
                error:
                  typeof data?.error === "string" && data.error.trim()
                    ? data.error
                    : message,
              },
            };
          }
          return { ok: true, result: decoded.result, sessionId };
        }
      } catch (error) {
        if (error instanceof AcpAuthorityError) {
          return { ok: false, status: error.status, body: { error: error.message } };
        }
        if (error instanceof AcpChannelError) {
          const status = error.code === "timeout" || error.code === "aborted" ? (closed ? 503 : 504) : 503;
          return { ok: false, status, body: { error: error.message } };
        }
        if (abort.signal.aborted) {
          return {
            ok: false,
            status: closed ? 503 : 504,
            body: { error: closed ? "ACP lane bridge closed" : "ACP request timed out" },
          };
        }
        return {
          ok: false,
          status: 502,
          body: { error: error instanceof Error ? error.message : String(error) },
        };
      } finally {
        clearTimeout(timer);
        abort.signal.removeEventListener("abort", onAbortCloseBackend);
        outerSignal?.removeEventListener("abort", onOuterAbort);
        active.delete(abort);
        await closeBackend();
      }
    })();

    tasks.add(run);
    try {
      return await run;
    } finally {
      tasks.delete(run);
    }
  }

  return {
    async snapshotQueue(request, target, signal) {
      const id = `agui-qsnap-${++seq}`;
      const reply = await callRpc(
        request,
        target,
        "read",
        aguiQueueSnapshotToAcp(id),
        false,
        signal,
      );
      if (!reply.ok) return jsonResponse(reply.body, reply.status);
      if (!isObjectRecord(reply.result) || reply.result.sessionId !== reply.sessionId) {
        return jsonResponse(
          { error: "ACP queue snapshot returned an incomplete or mismatched session" },
          502,
        );
      }
      return jsonResponse(reply.result, 200);
    },

    async mutateQueue(request, target, payload, signal) {
      const id = `agui-qmut-${++seq}`;
      const reply = await callRpc(
        request,
        target,
        "prompt",
        aguiQueueMutationToAcp(id, payload),
        false,
        signal,
      );
      if (!reply.ok) return jsonResponse(reply.body, reply.status);
      if (!isObjectRecord(reply.result) || reply.result.sessionId !== reply.sessionId) {
        return jsonResponse(
          { error: "ACP queue mutation returned an incomplete or mismatched session" },
          502,
        );
      }
      return jsonResponse(reply.result, 200);
    },

    async sendQueuedNow(request, target, signal) {
      const id = `agui-sendnow-${++seq}`;
      const reply = await callRpc(
        request,
        target,
        "operator-control", // T-1234: an operator control, never prompt authority
        aguiSendNowToAcp(id),
        true,
        signal,
      );
      if (!reply.ok) return jsonResponse(reply.body, reply.status);
      if (
        !isObjectRecord(reply.result) ||
        (reply.result.outcome !== "sent" && reply.result.outcome !== "not_sent")
      ) {
        return jsonResponse(
          { error: "ACP send_queued_now returned an incomplete or unrecognized outcome" },
          502,
        );
      }
      const outcome = reply.result.outcome;
      const reason =
        typeof reply.result.reason === "string" && reply.result.reason.trim()
          ? reply.result.reason
          : undefined;
      return jsonResponse(
        {
          ok: true,
          result: {
            sent: outcome === "sent",
            outcome,
            sessionId: reply.sessionId,
            ...(reason ? { reason } : {}),
          },
        },
        200,
      );
    },

    close() {
      return (closing ??= (async () => {
        closed = true;
        for (const abort of active) abort.abort();
        active.clear();
        while (tasks.size > 0 || ownedCleanup.size > 0) {
          await Promise.allSettled([...tasks, ...ownedCleanup]);
        }
        if (failedClose) {
          throw new Error("ACP lane bridge shutdown failed");
        }
      })());
    },
  };
}
