// `POST /api/conversation/prompt` — the DIRECT operator→agent session send.
// Durably enqueues a daemon-owned `harness.prompt` command intent, which injects
// the text straight into the agent's ACP/headed session (NO bus, no router, no
// "operator must be a member"). The HTTP receipt confirms durable acceptance;
// turn execution and the reply continue over the agent-session observe lane
// (`/api/agui/observe?session=...`).
import { randomUUID } from "node:crypto";
import type { Client } from "@libsql/client";

import {
  COMMAND_KINDS,
  enqueueCommandIntent,
  type CommandIngressOptions,
} from "@server/command/ingress";
import { QUEUE_MODEL_SWITCH } from "@server/acp/session";
import {
  dispatchOverTheWirePromptViaAcp,
  isOverTheWirePromptCaller,
  isStructuredTransportExemption,
  OverTheWireAcpRefusedError,
  type OpenAcpChannelFn,
} from "@server/acp/overTheWirePrompt";
import { gatewayPushEvents } from "@server/agui/pushEventsBus.mjs";
import { resolveGatewayCaller } from "@server/auth/requestIdentity";
import { browserMutationCsrfFailure } from "@server/auth/browserMutationAuth.mjs";
import { deviceScopeFailureResponse } from "@server/devices/auth";
import {
  canonicalAgentSessionTarget,
  canonicalSessionRuntimeId,
  usesLegacyModelPrompt,
} from "@server/read/canonical";
import { getGatewayStore } from "@server/store/client";
import { isModelSwitchText } from "@shared/modelSwitch";
import { dispatchApi } from "./v1/$";
import { GatewayError } from "@server/api/http";
import { getConversationStore } from "@server/conversation/store";
import { currentHuman } from "@server/identity/human";
import { parseCookies } from "@server/http/cookies";
import {
  isLocalOperatorCaller,
  localOperatorCaller,
  isLocalOperatorWebAuthMode,
  webAuthModeFromEnv,
} from "@server/auth/webAuthMode";
import { Tier, type HookExecutedBy, type HookMessage } from "@shared/types";
import {
  gatewayBeforeSendEvaluator,
  type BeforeSendEvaluator,
} from "@server/hooks/diagnostics";
import { isPlainObject } from "@server/hooks/merge";
import {
  handleConversationQueueGet,
  handleConversationQueuePost,
  exactSessionError,
  exactSessionResultError,
} from "@server/command/sessionQueue";
import type { PeerLinkManager } from "@server/peer/manager";
import { parseQualifiedRemoteAddress } from "@server/peer/protocol";
import { gatewayPeerLinkManager } from "@server/peer/registry";
import { isPeerAuthorizedForAgent } from "@server/peer/store";
import {
  authorizeOriginRemoteSessionCaller,
  proxyRemoteSessionPrompt,
  resolveRemoteSessionTarget,
  type PeerHomeAuthorizedContext,
} from "@server/peer/sessionProxy";

/**
 * Hook IDs excluded from synchronous prompt `before_send` evaluation.
 * Voice cleanup runs asynchronously in the composer via `POST /api/v1/voice/cleanup`
 * when dictation stops so prompt Send reaches the daemon in milliseconds.
 */
export const PROMPT_EXCLUDED_BEFORE_SEND_HOOK_IDS: readonly string[] = Object.freeze([
  "voice-cleanup",
]);

function json(body: unknown, status = 200, extraHeaders: Record<string, string> = {}): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "content-type": "application/json", ...extraHeaders },
  });
}

function agentCommandTarget(id: string): { name: string; agentId?: string } {
  return { name: id };
}

function getWriteDbLazy(): Promise<Client> {
  return getConversationStore();
}

interface ConversationPromptDeps {
  env?: NodeJS.ProcessEnv;
  now?: () => number;
  getWriteDb?: () => Promise<Client>;
  commandIngress?: CommandIngressOptions;
  canonicalDb?: () => Client | Promise<Client>;
  dispatchAcp?: (request: Request) => Promise<Response>;
  peerLinks?: () => PeerLinkManager | undefined;
  /** Verified home-side delegated peer caller context; NEVER local-operator. */
  peerAuth?: PeerHomeAuthorizedContext;
  /** Optional verifier for daemon-minted `nx_op_...` operator tokens. */
  verifyLocalOperatorToken?: (token: string) => Promise<boolean>;
  /** Optional `before_send` hook evaluator for prompt ingress (defaults to active GatewayHookService). */
  evaluateBeforeSend?: BeforeSendEvaluator;
  /** Optional ACP channel opener for over-the-wire prompts (defaults to `openDaemonAcpChannel`). */
  openAcpChannel?: OpenAcpChannelFn;
}

/** Submit a typed switch with the same credentials, scope, ACL and exact binding as the picker. */
async function submitModelSwitch(
  request: Request, text: string, target: { name?: string; agentId?: string; expectedSessionId?: string; node?: string },
  deps: ConversationPromptDeps,
): Promise<Response | undefined> {
  if (
    target.node !== undefined ||
    Boolean(typeof target.name === "string" && target.name && parseQualifiedRemoteAddress(target.name))
  ) {
    return undefined;
  }
  const authMode = webAuthModeFromEnv(deps.env ?? process.env);
  const csrf = browserMutationCsrfFailure(request, { enforce: !isLocalOperatorWebAuthMode(authMode) });
  if (csrf) return csrf;
    const identity = await resolveGatewayCaller(
    request,
    {
      authMode,
      now: deps.now,
      db: deps.getWriteDb ?? getWriteDbLazy,
      canonicalDb: deps.canonicalDb,
      verifyLocalOperatorToken: deps.verifyLocalOperatorToken,
    },
    { requireIdentity: true, rejectInvalidExplicit: true },
  );
  if ("rejection" in identity) return identity.rejection;
    const caller = identity.caller!;
    if (caller.devicePrincipal) {
      return json(
        { error: { code: "direct_harness_input_forbidden", message: "direct harness prompt is forbidden for owner devices" } },
        403,
      );
    }
    const scopeDenied = deviceScopeFailureResponse(caller, "operate");
    if (scopeDenied) return scopeDenied;

  let { agentId, expectedSessionId: sessionId } = target;
  try {
    const db = await (deps.canonicalDb ?? getGatewayStore)();
    if (!sessionId) {
      // A legacy name selects a single canonical identity. Freeze that binding for authorization.
      const binding = await canonicalAgentSessionTarget(db, { name: target.name, agentId });
      if (!binding?.sessionId) return json({ error: "model switch requires an existing session" }, 404);
      agentId = binding.owner.agentId;
      sessionId = binding.sessionId;
    }
    if (!agentId) return json({ error: "/model requires a bound agent" }, 400);
    if (await usesLegacyModelPrompt(db, agentId, sessionId)) return undefined;
  } catch {
    return json({ error: "unable to resolve a unique model switch target" }, 409);
  }
  const words = text.split(/\p{White_Space}+/u).filter(Boolean);
  if (words.length !== 2 || !words[1]) return json({ error: "expected /model <modelId>" }, 400);
  const url = new URL(request.url);
  url.pathname = `/api/v1/sessions/${encodeURIComponent(sessionId)}/acp`;
  url.search = new URLSearchParams({ agentId }).toString();
  const dispatch = deps.dispatchAcp ?? dispatchApi;
  const response = await dispatch(new Request(url, {
    method: "POST", headers: request.headers, signal: request.signal,
    body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: QUEUE_MODEL_SWITCH,
      params: { sessionId, modelId: words[1] } }),
  }));
  if (!response.ok) return response;
  const rpc = await response.json();
  if (rpc.error) {
    const status = rpc.error.code === -32001 ? 403 : rpc.error.code === -32003 ? 404 :
      [-32601, -32602].includes(rpc.error.code) ? 400 : 502;
    return json({ error: rpc.error }, status);
  }
  if (response.headers.get("x-nexus-session-id") !== sessionId || rpc.result?.modelSwitch?.requested?.modelId !== words[1]) {
    return json({ error: "model switch acknowledgement unavailable; outcome is unconfirmed" }, 502);
  }
  gatewayPushEvents.invalidateSessionModel({
    agentId,
    sessionId,
    runtimeId: response.headers.get("x-nexus-runtime-id"),
  });
  return json({ ok: true, sessionId, modelSwitch: rpc.result.modelSwitch });
}

function statusForError(err: unknown): number {
  if (err instanceof GatewayError && err.code >= 400 && err.code <= 599) {
    return err.code;
  }
  return 502;
}

export async function handleConversationPromptPost(
  request: Request,
  deps: ConversationPromptDeps = {},
): Promise<Response> {
  let body: {
    name?: string;
    agentId?: string;
    expectedSessionId?: string;
    expectedRuntimeId?: string;
    node?: string;
    text?: string;
    clientMessageId?: string;
    retry?: unknown;
    metadata?: unknown;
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
  // Never discard an explicit model selection or delivery policy and enqueue a different
  // operation on the user's behalf.
  for (const option of ["delivery", "modelSelection"] as const) {
    if (body[option] != null) {
      return json({ error: `${option} is not supported by this prompt endpoint` }, 400);
    }
  }
  if (body.retry !== undefined && typeof body.retry !== "boolean") {
    return json({ error: "retry must be a boolean" }, 400);
  }
  if (body.retry === true && (!body.clientMessageId || !body.clientMessageId.trim())) {
    return json({ error: "retry requires clientMessageId" }, 400);
  }
  if (body.metadata !== undefined && !isPlainObject(body.metadata)) {
    return json({ error: "metadata must be a JSON object" }, 400);
  }
  const promptMetadata: Record<string, unknown> = isPlainObject(body.metadata)
    ? body.metadata
    : {};
  const targetName = body.name ?? body.agentId;
  if (!targetName || !body.text) return json({ error: "name and text are required" }, 400);
  let promptText = body.text;
  let executedBy: readonly HookExecutedBy[] = [];
  const hasRemoteHint =
    body.node !== undefined ||
    Boolean(typeof body.name === "string" && body.name && parseQualifiedRemoteAddress(body.name));
  if (!deps.peerAuth && !hasRemoteHint && isModelSwitchText(body.text)) {
    const control = await submitModelSwitch(request, body.text, body, deps);
    if (control) return control;
  }
  const target = {
    ...agentCommandTarget(targetName),
    ...(body.agentId ? { agentId: body.agentId } : {}),
    ...(body.expectedSessionId
      ? { expectedSessionId: body.expectedSessionId }
      : {}),
  };

  let identity: ReturnType<typeof localOperatorCaller> | null;
  let observedRuntimeId: string | undefined;
  if (deps.peerAuth) {
    if (
      deps.peerAuth.operation !== "session.prompt" ||
      isLocalOperatorCaller(deps.peerAuth.caller) ||
      deps.peerAuth.caller.tier === Tier.Admin ||
      body.agentId !== deps.peerAuth.target.agentId ||
      body.expectedSessionId !== deps.peerAuth.target.sessionId ||
      body.expectedRuntimeId !== deps.peerAuth.target.runtimeId
    ) {
      return json({ error: "peer prompt authorization mismatch" }, 403);
    }
    const homeDb = await Promise.resolve()
      .then(() => (deps.canonicalDb ?? getGatewayStore)())
      .catch(() => undefined);
    if (!homeDb) {
      return json({ error: "home canonical store unavailable for peer prompt verification" }, 503);
    }
    const stillAllowed = await isPeerAuthorizedForAgent(homeDb, {
      peerNode: deps.peerAuth.peerNode,
      agentId: deps.peerAuth.target.agentId,
      capability: "session.prompt",
      expectedGeneration: deps.peerAuth.linkGeneration,
    }).catch(() => false);
    if (!stillAllowed) {
      return json({ error: "peer prompt grant is no longer active" }, 403);
    }
    const liveRuntimeId = await canonicalSessionRuntimeId(
      homeDb,
      deps.peerAuth.target.agentId,
      deps.peerAuth.target.sessionId,
    ).catch(() => undefined);
    if (!liveRuntimeId || liveRuntimeId !== deps.peerAuth.target.runtimeId) {
      return json({ error: "active home runtime changed before prompt dispatch" }, 409);
    }
    observedRuntimeId = liveRuntimeId;
    identity = deps.peerAuth.caller;
  } else {
    const mode = webAuthModeFromEnv(deps.env ?? process.env);
    const getWriteDb = deps.getWriteDb ?? getWriteDbLazy;
    const resolvedIdentity = await resolveGatewayCaller(
      request,
      {
        authMode: mode,
        now: deps.now,
        db: getWriteDb,
        canonicalDb: deps.canonicalDb,
        verifyLocalOperatorToken: deps.verifyLocalOperatorToken,
      },
      { rejectInvalidExplicit: false, requireIdentity: false },
    );
    if ("rejection" in resolvedIdentity) return resolvedIdentity.rejection;
    identity = resolvedIdentity.caller ?? null;

    if (!identity) {
      return json({ error: "not logged in" }, 401);
    }
    if (identity.devicePrincipal) {
      return json(
        { error: { code: "direct_harness_input_forbidden", message: "direct harness prompt is forbidden for owner devices" } },
        403,
      );
    }
    const scopeDenied = deviceScopeFailureResponse(identity, "message");
    if (scopeDenied) return scopeDenied;

    const evaluator = deps.evaluateBeforeSend ?? gatewayBeforeSendEvaluator();
    if (evaluator) {
      const hookMessage: HookMessage = {
        sender: {
          name: identity.name || "operator",
          ...(identity.agentId ? { agentId: identity.agentId } : {}),
        },
        target: {
          verb: "dm",
          name: targetName,
          ...(body.agentId ? { agentId: body.agentId } : {}),
        },
        body: promptText,
        mention: [],
        metadata: promptMetadata,
      };
      // Voice cleanup runs in the composer via POST /api/v1/voice/cleanup when dictation stops,
      // not synchronously inside prompt Send. Keep all other before_send hooks active.
      const outcome = await evaluator(hookMessage, `he_prompt_${randomUUID()}`, {
        excludeHookIds: PROMPT_EXCLUDED_BEFORE_SEND_HOOK_IDS,
      });
      if (outcome.action === "reject") {
        return json({ error: "prompt rejected by hook" }, 403);
      }
      promptText = outcome.message.body;
      executedBy = outcome.executedBy;
    }

    const db = await Promise.resolve()
      .then(() => (deps.canonicalDb ?? getGatewayStore)())
      .catch(() => undefined);
    if (!db && hasRemoteHint) {
      return json({ error: "agent directory unavailable for remote target" }, 503);
    }
    if (db) {
      const remoteLookup = await resolveRemoteSessionTarget(db, {
        node: body.node,
        name: body.name,
        agentId: body.agentId,
        sessionId: body.expectedSessionId,
      }).catch(() =>
        hasRemoteHint
          ? {
              notFound: `remote agent not found${body.node !== undefined ? ` on node ${body.node}` : ""}`,
            }
          : null,
      );
      if (remoteLookup) {
        if ("notFound" in remoteLookup) {
          return json({ error: remoteLookup.notFound }, 404);
        }
        const peerManager = deps.peerLinks?.() ?? gatewayPeerLinkManager();
        if (!peerManager) {
          return json({ error: "peer link manager is unavailable" }, 503);
        }
        const originAuth = authorizeOriginRemoteSessionCaller(
          identity,
          peerManager.localNodeName,
          "session.prompt",
        );
        if (!originAuth.ok) {
          return json({ error: originAuth.message }, originAuth.status);
        }
        return proxyRemoteSessionPrompt(
          peerManager,
          remoteLookup.target,
          originAuth.peerCaller,
          {
            text: promptText,
            clientMessageId: body.clientMessageId,
          },
        );
      }
    }
  }

  // T-1919 Slice 2 (Route 2 — over-the-wire): remote peer, phone/owner, and tunneled
  // prompts route strictly through `acp_channel::open` -> `RoutedAcpSessionPort`, refusing
  // non-ACP owners with zero fallback to `harness.prompt` command intents — EXCEPT headed
  // Codex and headed OpenCode (matching Slice 1's structured non-PTY exemption so phone/relay
  // sends never cut off live Codex/OpenCode sessions pending admission-level reception).
  const useOverTheWireAcp =
    isOverTheWirePromptCaller(identity, Boolean(deps.peerAuth)) &&
    (Boolean(deps.openAcpChannel) || !deps.commandIngress);
  if (useOverTheWireAcp && identity) {
    let acpTarget:
      | { agentId: string; runtimeId: string; sessionId: string }
      | undefined;
    let runtimeDescriptor: { harness?: string | null; mode?: string | null } | undefined;
    const db = await Promise.resolve()
      .then(() => (deps.canonicalDb ?? getGatewayStore)())
      .catch(() => undefined);
    if (deps.peerAuth) {
      acpTarget = {
        agentId: deps.peerAuth.target.agentId,
        runtimeId: observedRuntimeId ?? deps.peerAuth.target.runtimeId,
        sessionId: deps.peerAuth.target.sessionId,
      };
    } else if (db) {
      const binding = await canonicalAgentSessionTarget(db, {
        name: body.name,
        agentId: body.agentId,
      }).catch(() => undefined);
      if (binding?.sessionId) {
        if (body.expectedSessionId && binding.sessionId !== body.expectedSessionId) {
          return json({ error: "expectedSessionId does not match active session" }, 409);
        }
        const runtimeId = await canonicalSessionRuntimeId(
          db,
          binding.owner.agentId,
          binding.sessionId,
        ).catch(() => undefined);
        if (!runtimeId) {
          return json({ error: "session has no active runtime for ACP dispatch" }, 409);
        }
        acpTarget = {
          agentId: binding.owner.agentId,
          runtimeId,
          sessionId: binding.sessionId,
        };
      }
    }
    if (db && acpTarget) {
      const descRes = await db
        .execute({
          sql: `SELECT harness, mode FROM core_shared_runtime_status_v1
                WHERE runtime_id = ? AND agent_id = ? AND status != 'stopped'
                LIMIT 1`,
          args: [acpTarget.runtimeId, acpTarget.agentId],
        })
        .catch(() => undefined);
      const row = descRes?.rows?.[0];
      if (row) {
        runtimeDescriptor = {
          harness: row.harness != null ? String(row.harness) : null,
          mode: row.mode != null ? String(row.mode) : null,
        };
      }
    }
    if (!isStructuredTransportExemption(runtimeDescriptor)) {
      if (!acpTarget) {
        return json({ error: "session not found for over-the-wire ACP dispatch" }, 404);
      }
      try {
        const acpReceipt = await dispatchOverTheWirePromptViaAcp({
          target: acpTarget,
          caller: identity,
          text: promptText,
          clientMessageId: body.clientMessageId,
          openChannel: deps.openAcpChannel,
        });
        const observedHeaders: Record<string, string> = {
          "x-nexus-agent-id": acpTarget.agentId,
          "x-nexus-session-id": acpReceipt.sessionId,
          "x-nexus-runtime-id": acpReceipt.runtimeId,
        };
        return json(
          {
            ok: true,
            receipt: {
              commandId: acpReceipt.commandId,
              ...(body.clientMessageId ? { clientMessageId: body.clientMessageId } : {}),
              sessionId: acpReceipt.sessionId,
              runtimeId: acpReceipt.runtimeId,
              state: acpReceipt.state,
              admission: acpReceipt.admission,
              transport: "acp_channel",
              ...(executedBy.length > 0 ? { executedBy: [...executedBy] } : {}),
            },
          },
          201,
          observedHeaders,
        );
      } catch (err) {
        if (err instanceof OverTheWireAcpRefusedError) {
          return json({ error: err.message, code: err.code }, err.status);
        }
        const message = err instanceof Error ? err.message : String(err);
        return json({ error: message }, 502);
      }
    }
  }

  try {
    const queued = await enqueueCommandIntent(
      COMMAND_KINDS.harnessPrompt,
      {
        ...target,
        ...(observedRuntimeId ? { expectedRuntimeId: observedRuntimeId } : {}),
        text: promptText,
        ...(body.clientMessageId ? { clientMessageId: body.clientMessageId } : {}),
      },
      identity ?? undefined,
      deps.commandIngress,
      body.clientMessageId,
      body.retry === true,
    );
    const resultError = exactSessionResultError(body.expectedSessionId, queued);
    if (resultError) return json({ error: resultError }, 502);
    const observedHeaders: Record<string, string> = {};
    if (body.agentId) observedHeaders["x-nexus-agent-id"] = body.agentId;
    const confirmedSessionId = queued.sessionId ?? body.expectedSessionId;
    if (confirmedSessionId) observedHeaders["x-nexus-session-id"] = confirmedSessionId;
    if (observedRuntimeId) observedHeaders["x-nexus-runtime-id"] = observedRuntimeId;
    return json({
      ok: true,
      receipt: {
        commandId: queued.commandId,
        ...(body.clientMessageId ? { clientMessageId: body.clientMessageId } : {}),
        ...(queued.sessionId ? { sessionId: queued.sessionId } : {}),
        ...(observedRuntimeId ? { runtimeId: observedRuntimeId } : {}),
        state: queueState(queued.status),
        revision: queued.revision,
        seq: queued.seq,
        ...(executedBy.length > 0 ? { executedBy: [...executedBy] } : {}),
      },
    }, 201, observedHeaders);
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    return json({ error: message }, statusForError(err));
  }
}

/** Dispatches the session queue/prompt edge for the API-only Gateway. */
export async function handleConversationPromptRequest(request: Request): Promise<Response> {
  switch (request.method) {
    case "GET": return handleConversationQueueGet(request);
    case "POST": return handleConversationPromptPost(request);
    case "PATCH": return handleConversationQueuePost(request);
    default: return json({ error: "method not allowed" }, 405);
  }
}

function queueState(status: string): string {
  switch (status) {
    case "pending": return "queued";
    case "claimed": return "claimed";
    case "done": return "completed";
    case "error": return "failed";
    case "cancelled": return "cancelled";
    default: return "failed";
  }
}
