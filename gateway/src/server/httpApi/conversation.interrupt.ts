// `POST /api/conversation/interrupt` — stop the active agent-session turn without
// injecting replacement input. The daemon command is durable and caller-bound;
// completion is projected back to the session WebSocket as `command.receipt`.
import type { Client } from "@libsql/client";

import {
  COMMAND_KINDS,
  submitCommandIntent,
  type CommandIngressOptions,
} from "@server/command/ingress";
import { GatewayError } from "@server/api/http";
import { getConversationStore } from "@server/conversation/store";
import { resolveGatewayCaller } from "@server/auth/requestIdentity";
import {
  checkDeviceOperateGrant,
  deviceScopeFailureResponse,
  isDeviceResourceAllowed,
} from "@server/devices/auth";
import {
  createDaemonDeviceAuthoritySync,
  type DeviceAuthoritySync,
} from "@server/devices/coreSync";
import {
  DeviceStoreError,
  reconcilePendingCoreDeviceAuthoritySync,
} from "@server/devices/store";
import { Tier, type InterruptResponse } from "@shared/types";
import {
  exactSessionError,
  exactSessionResultError,
} from "@server/command/sessionQueue";
import {
  isLocalOperatorCaller,
  localOperatorCaller,
  webAuthModeFromEnv,
} from "@server/auth/webAuthMode";
import { canonicalSessionRuntimeId } from "@server/read/canonical";
import { getGatewayStore } from "@server/store/client";
import type { PeerLinkManager } from "@server/peer/manager";
import { parseQualifiedRemoteAddress } from "@server/peer/protocol";
import { gatewayPeerLinkManager } from "@server/peer/registry";
import { isPeerAuthorizedForAgent } from "@server/peer/store";
import {
  authorizeOriginRemoteSessionCaller,
  proxyRemoteSessionInterrupt,
  resolveRemoteSessionTarget,
  type PeerHomeAuthorizedContext,
} from "@server/peer/sessionProxy";

function json(body: unknown, status = 200, extraHeaders: Record<string, string> = {}): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "content-type": "application/json", ...extraHeaders },
  });
}

export interface ConversationInterruptDeps {
  env?: NodeJS.ProcessEnv;
  now?: () => number;
  getWriteDb?: () => Promise<Client>;
  commandIngress?: CommandIngressOptions;
  canonicalDb?: () => Client | Promise<Client>;
  peerLinks?: () => PeerLinkManager | undefined;
  /** Verified home-side delegated peer caller context; NEVER local-operator. */
  peerAuth?: PeerHomeAuthorizedContext;
  /** Optional Core device-authority sync client for pending reduction reconciliation. */
  syncDeviceAuthority?: DeviceAuthoritySync;
  /** Optional verifier for daemon-minted `nx_op_...` operator tokens. */
  verifyLocalOperatorToken?: (token: string) => Promise<boolean>;
}

function statusForError(err: unknown): number {
  if (err instanceof GatewayError && err.code >= 400 && err.code <= 599) return err.code;
  return 502;
}

export async function handleConversationInterruptPost(
  request: Request,
  deps: ConversationInterruptDeps = {},
): Promise<Response> {
  let body: {
    name?: string;
    agentId?: string;
    expectedSessionId?: string;
    expectedRuntimeId?: string;
    node?: string;
    clientMessageId?: string;
  };
  try {
    body = (await request.json()) as typeof body;
  } catch {
    return json({ error: "body must be JSON" }, 400);
  }
  const selectorError = exactSessionError(body);
  if (selectorError) return json({ error: selectorError }, 400);
  const targetName = body.name ?? body.agentId;
  if (!targetName) return json({ error: "name is required" }, 400);

  let identity: ReturnType<typeof localOperatorCaller> | null;
  let observedRuntimeId: string | undefined;
  if (deps.peerAuth) {
    if (
      deps.peerAuth.operation !== "session.interrupt" ||
      isLocalOperatorCaller(deps.peerAuth.caller) ||
      deps.peerAuth.caller.tier === Tier.Admin ||
      body.agentId !== deps.peerAuth.target.agentId ||
      body.expectedSessionId !== deps.peerAuth.target.sessionId ||
      body.expectedRuntimeId !== deps.peerAuth.target.runtimeId
    ) {
      return json({ error: "peer interrupt authorization mismatch" }, 403);
    }
    const homeDb = await Promise.resolve()
      .then(() => (deps.canonicalDb ?? getGatewayStore)())
      .catch(() => undefined);
    if (!homeDb) {
      return json({ error: "home canonical store unavailable for peer interrupt verification" }, 503);
    }
    const stillAllowed = await isPeerAuthorizedForAgent(homeDb, {
      peerNode: deps.peerAuth.peerNode,
      agentId: deps.peerAuth.target.agentId,
      capability: "session.interrupt",
      expectedGeneration: deps.peerAuth.linkGeneration,
    }).catch(() => false);
    if (!stillAllowed) {
      return json({ error: "peer interrupt grant is no longer active" }, 403);
    }
    const liveRuntimeId = await canonicalSessionRuntimeId(
      homeDb,
      deps.peerAuth.target.agentId,
      deps.peerAuth.target.sessionId,
    ).catch(() => undefined);
    if (!liveRuntimeId || liveRuntimeId !== deps.peerAuth.target.runtimeId) {
      return json({ error: "active home runtime changed before interrupt dispatch" }, 409);
    }
    observedRuntimeId = liveRuntimeId;
    identity = deps.peerAuth.caller;
  } else {
    const mode = webAuthModeFromEnv(deps.env ?? process.env);
    const getWriteDb = deps.getWriteDb ?? getConversationStore;
    const resolvedIdentity = await resolveGatewayCaller(
      request,
      {
        authMode: mode,
        now: deps.now,
        db: getWriteDb,
        canonicalDb: deps.canonicalDb,
        verifyLocalOperatorToken: deps.verifyLocalOperatorToken,
      },
      { rejectInvalidExplicit: false, requireIdentity: true },
    );
    if ("rejection" in resolvedIdentity) return resolvedIdentity.rejection;
    identity = resolvedIdentity.caller ?? null;
    if (!identity) return json({ error: "not logged in" }, 401);
    if (identity.devicePrincipal) {
      const opCheck = checkDeviceOperateGrant(
        identity.devicePrincipal,
        "stop",
        (deps.now ?? Date.now)(),
      );
      if (!opCheck.ok) {
        return json({ error: { code: opCheck.code, message: opCheck.message } }, 403);
      }
      let targetAgentId = body.agentId?.trim();
      const lookupDb = await Promise.resolve()
        .then(() => (deps.canonicalDb ?? getGatewayStore)())
        .catch(() => undefined)
        ?? (await getWriteDb().catch(() => undefined));
      if (!targetAgentId && lookupDb) {
        const res = await lookupDb.execute({
          sql: "SELECT agent_id FROM identities_directory_v1 WHERE agent_id = ? OR name = ? LIMIT 1",
          args: [targetName, targetName],
        }).catch(() => null);
        const found = res?.rows[0]?.agent_id;
        if (typeof found === "string" && found.trim()) targetAgentId = found.trim();
      }
      if (!targetAgentId || !isDeviceResourceAllowed(identity.devicePrincipal, "agent", targetAgentId)) {
        return json(
          { error: { code: "resource_not_granted", message: "agent resource is not granted to owner device" } },
          403,
        );
      }
      if (lookupDb) {
        const sync =
          deps.syncDeviceAuthority ??
          (deps.commandIngress?.daemonCommand || deps.commandIngress?.daemonEnqueue
            ? undefined
            : createDaemonDeviceAuthoritySync({
                ...(deps.commandIngress?.nexusHome
                  ? { nexusHome: deps.commandIngress.nexusHome }
                  : {}),
              }));
        try {
          await reconcilePendingCoreDeviceAuthoritySync(lookupDb, sync);
        } catch (error) {
          if (error instanceof DeviceStoreError) {
            return json({ error: { code: error.code, message: error.message } }, error.status);
          }
          return json(
            { error: { code: "device_authority_sync_failed", message: "daemon device authority sync failed" } },
            503,
          );
        }
      }
    }
    const scopeDenied = deviceScopeFailureResponse(identity, "operate");
    if (scopeDenied) return scopeDenied;

    const hasRemoteHint =
      body.node !== undefined ||
      Boolean(typeof body.name === "string" && body.name && parseQualifiedRemoteAddress(body.name));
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
          "session.interrupt",
        );
        if (!originAuth.ok) {
          return json({ error: originAuth.message }, originAuth.status);
        }
        return proxyRemoteSessionInterrupt(
          peerManager,
          remoteLookup.target,
          originAuth.peerCaller,
          { clientMessageId: body.clientMessageId },
        );
      }
    }
  }

  try {
    const result = await submitCommandIntent<InterruptResponse>(
      COMMAND_KINDS.harnessInterrupt,
      {
        name: targetName,
        ...(body.agentId ? { agentId: body.agentId } : {}),
        ...(body.expectedSessionId
          ? { expectedSessionId: body.expectedSessionId }
          : {}),
        ...(observedRuntimeId ? { expectedRuntimeId: observedRuntimeId } : {}),
        ...(body.clientMessageId ? { clientMessageId: body.clientMessageId } : {}),
      },
      identity,
      deps.commandIngress,
      body.clientMessageId,
    );
    const resultError = exactSessionResultError(body.expectedSessionId, result);
    if (resultError) return json({ error: resultError }, 502);
    const observedHeaders: Record<string, string> = {};
    if (body.agentId) observedHeaders["x-nexus-agent-id"] = body.agentId;
    const confirmedSessionId = result.sessionId ?? body.expectedSessionId;
    if (confirmedSessionId) observedHeaders["x-nexus-session-id"] = confirmedSessionId;
    if (observedRuntimeId) observedHeaders["x-nexus-runtime-id"] = observedRuntimeId;
    return json({ ok: true, result }, 201, observedHeaders);
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    return json({ error: message }, statusForError(err));
  }
}
