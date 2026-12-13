// `POST /api/conversation/send_now` — send an agent's natively queued input now (T-539).
// The daemon's `send_now` RPC presses the harness's own send-now key (Claude chat:sendNow, agy Alt+M) only while a native
// queue entry is visible on the exact session and answers `{ sent, sessionId }` (`sent: false` = nothing queued, a no-op).
// The web deployment must be in local operator mode. A verified browser identity supplies the
// project, while the daemon admits the native key only through its local operator IPC principal.
import { isOperatorControlCaller, isPrivilegedAgent } from "@server/permissions/authorize";
import { daemonIpcCallerFor } from "@server/api/daemonQueryCaller";
import { isLocalOperatorWebAuthMode, webAuthModeFromEnv } from "@server/auth/webAuthMode";
import { callDaemonQuery, type DaemonIpcCaller } from "@server/daemon/ipc";
import {
  authorizedProject,
  exactSessionError,
  gatewayCaller,
  type ConversationQueueDeps,
} from "@server/command/sessionQueue";

const SEND_NOW_TIMEOUT_MS = 15_000;

function json(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "content-type": "application/json" },
  });
}

export interface SendNowDeps extends ConversationQueueDeps {
  sendNow?: (
    params: Record<string, string>,
    caller: DaemonIpcCaller,
  ) => Promise<{ sent?: unknown; sessionId?: unknown }>;
}

export async function handleConversationSendNowPost(
  request: Request,
  deps: SendNowDeps = {},
): Promise<Response> {
  if (request.method !== "POST") {
    return new Response(JSON.stringify({ error: "method not allowed" }), {
      status: 405,
      headers: { "content-type": "application/json", allow: "POST" },
    });
  }
  let body: { name?: string; agentId?: string; expectedSessionId?: string };
  try {
    body = (await request.json()) as typeof body;
  } catch {
    return json({ error: "body must be JSON" }, 400);
  }
  const selectorError = exactSessionError(body);
  if (selectorError) return json({ error: selectorError }, 400);
  const name = body.name ?? body.agentId;
  if (!name) return json({ error: "name is required" }, 400);
  const auth = await authorizedProject(request, deps);
  if (auth instanceof Response) return auth;
  if (!isLocalOperatorWebAuthMode(webAuthModeFromEnv(deps.env ?? process.env))) {
    return json({ error: "send_now requires local operator mode" }, 403);
  }
  // T-1234: send_now presses a harness control. Only a human operator may press it: an agent,
  // script or paired device is refused here instead of being relabelled as the local operator.
  if (!isOperatorControlCaller(auth.caller)) {
    return json({ error: "send_now is an operator control: only a human operator may press it" }, 403);
  }
  // In local-operator mode a local human is the operator; the daemon gets that human's own name.
  // T-1296: a privileged agent is never relabelled as the operator. The daemon gets the agent's
  // own registered identity and checks its admin tier from the registered session.
  const caller: DaemonIpcCaller = isPrivilegedAgent(auth.caller)
    ? await daemonIpcCallerFor(auth.caller)
    : {
        ...gatewayCaller,
        name: auth.caller.name || "operator",
        project: auth.project,
      };
  const params: Record<string, string> = { name };
  if (body.agentId) params.agentId = body.agentId;
  if (body.expectedSessionId) params.expectedSessionId = body.expectedSessionId;
  try {
    const result = deps.sendNow
      ? await deps.sendNow(params, caller)
      : await callDaemonQuery<{ sent?: unknown; sessionId?: unknown }>(
          "send_now",
          params,
          caller,
          {
            timeoutMs: SEND_NOW_TIMEOUT_MS,
            ...(deps.nexusHome ? { nexusHome: deps.nexusHome } : {}),
          },
        );
    const sessionId = result?.sessionId;
    if (typeof result?.sent !== "boolean" || typeof sessionId !== "string" || !sessionId) {
      return json({ error: "send_now returned an incomplete result" }, 502);
    }
    if (body.expectedSessionId && sessionId !== body.expectedSessionId) {
      return json({ error: "send_now resolved a different session than expected" }, 502);
    }
    return json({ ok: true, result: { sent: result.sent, sessionId } }, 200);
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    return json({ error: message }, 502);
  }
}
