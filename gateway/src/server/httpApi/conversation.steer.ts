// `POST /api/conversation/steer` — explicit same-turn Codex steering.
//
// Unlike `harness.prompt`, this command does not join the normal boundary queue. The daemon may
// inject it into the active native Codex turn or issue a separate fresh turn when that turn has
// just ended. The route waits for the daemon's final result; a merely claimed command is never
// reported as accepted.
import type { Client } from "@libsql/client";

import {
  COMMAND_KINDS,
  submitCommandIntent,
  type CommandIngressOptions,
} from "@server/command/ingress";
import { GatewayError } from "@server/api/http";
import { getConversationStore } from "@server/conversation/store";
import { resolveGatewayCaller } from "@server/auth/requestIdentity";
import { deviceScopeFailureResponse } from "@server/devices/auth";
import type { SteerResponse } from "@shared/types";
import {
  exactSessionError,
  exactSessionResultError,
} from "@server/command/sessionQueue";
import {
  webAuthModeFromEnv,
} from "@server/auth/webAuthMode";
import { parseQualifiedRemoteAddress } from "@server/peer/protocol";

// Stable Nexus application error for an active-turn operation that raced with completion.
const ACTIVE_TURN_REQUIRED = -32006;
// Interrupt-and-send adapters may need to settle the active provider turn before they can
// confirm that the replacement input was accepted. Give that bounded control operation its
// own deadline instead of reporting the generic 10-second IPC timeout just before completion.
const STEER_COMMAND_TIMEOUT_MS = 30_000;

function json(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "content-type": "application/json" },
  });
}

function agentCommandTarget(id: string): { name: string; agentId?: string } {
  return { name: id };
}

function getWriteDbLazy(): Promise<Client> {
  return getConversationStore();
}

export interface ConversationSteerDeps {
  env?: NodeJS.ProcessEnv;
  now?: () => number;
  getWriteDb?: () => Promise<Client>;
  canonicalDb?: () => Client | Promise<Client>;
  commandIngress?: CommandIngressOptions;
}

function statusForError(err: unknown): number {
  if (err instanceof GatewayError && err.code === ACTIVE_TURN_REQUIRED) {
    return 409;
  }
  if (err instanceof GatewayError && err.code >= 400 && err.code <= 599) {
    return err.code;
  }
  return 502;
}

export async function handleConversationSteerPost(
  request: Request,
  deps: ConversationSteerDeps = {},
): Promise<Response> {
  let body: {
    name?: string;
    agentId?: string;
    expectedSessionId?: string;
    node?: unknown;
    text?: string;
    clientMessageId?: string;
    delivery?: unknown;
    modelSelection?: unknown;
  };
  try {
    body = (await request.json()) as typeof body;
  } catch {
    return json({ error: "body must be JSON" }, 400);
  }

  const selectorError = exactSessionError(body);
  if (selectorError) return json({ error: selectorError }, 400);
  if (
    body.node !== undefined ||
    (typeof body.name === "string" && Boolean(parseQualifiedRemoteAddress(body.name)))
  ) {
    return json({ error: "steer is not supported on remote peer sessions" }, 501);
  }
  for (const option of ["delivery", "modelSelection"] as const) {
    if (body[option] != null)
      return json({ error: `${option} is not supported by this steer endpoint` }, 400);
  }
  const targetName = body.name ?? body.agentId;
  if (!targetName || !body.text) return json({ error: "name and text are required" }, 400);
  const target = {
    ...agentCommandTarget(targetName),
    ...(body.agentId ? { agentId: body.agentId } : {}),
    ...(body.expectedSessionId
      ? { expectedSessionId: body.expectedSessionId }
      : {}),
  };

  const mode = webAuthModeFromEnv(deps.env ?? process.env);
  const getWriteDb = deps.getWriteDb ?? getWriteDbLazy;
  const resolvedIdentity = await resolveGatewayCaller(
    request,
    {
      authMode: mode,
      now: deps.now,
      db: getWriteDb,
      canonicalDb: deps.canonicalDb,
    },
    { rejectInvalidExplicit: false, requireIdentity: false },
  );
  if ("rejection" in resolvedIdentity) return resolvedIdentity.rejection;
  const identity = resolvedIdentity.caller;
  if (!identity) return json({ error: "not logged in" }, 401);
  if (identity.devicePrincipal) {
    return json(
      { error: { code: "direct_harness_input_forbidden", message: "direct harness steer is forbidden for owner devices" } },
      403,
    );
  }
  const scopeDenied = deviceScopeFailureResponse(identity, "operate");
  if (scopeDenied) return scopeDenied;

  try {
    const result = await submitCommandIntent<SteerResponse>(
      COMMAND_KINDS.harnessSteer,
      {
        ...target,
        text: body.text,
        ...(body.clientMessageId ? { clientMessageId: body.clientMessageId } : {}),
      },
      identity,
      {
        ...deps.commandIngress,
        timeoutMs: deps.commandIngress?.timeoutMs ?? STEER_COMMAND_TIMEOUT_MS,
      },
      body.clientMessageId,
    );
    const resultError = exactSessionResultError(body.expectedSessionId, result);
    if (resultError) return json({ error: resultError }, 502);
    return json({ ok: true, result }, 201);
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    return json({ error: message }, statusForError(err));
  }
}
