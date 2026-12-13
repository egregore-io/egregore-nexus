// `POST /api/conversation/compact` — trigger NATIVE context compaction on an
// agent's session. Enqueues a daemon-owned `harness.compact` command intent:
// codex app-server sessions run `thread/compact/start`; headed PTY sessions get
// the typed `/compact`; transports without a compaction verb return an explicit
// error (never a fake "delivered"). Progress/result render on the observe lane.
import type { Client } from "@libsql/client";

import { COMMAND_KINDS, submitCommandIntent } from "@server/command/ingress";
import { GatewayError } from "@server/api/http";
import { createConversationStore } from "@server/conversation/store";
import { currentHuman } from "@server/identity/human";
import { parseCookies } from "@server/http/cookies";
import type { CompactResponse } from "@shared/types";
import {
  exactSessionError,
  exactSessionResultError,
} from "@server/command/sessionQueue";
import { resolveGatewayCaller } from "@server/auth/requestIdentity";
import { webAuthModeFromEnv } from "@server/auth/webAuthMode";
import { getGatewayStore } from "@server/store/client";
import { gatewayPeerLinkManager } from "@server/peer/registry";
import type { PeerLinkManager } from "@server/peer/manager";
import {
  authorizeOriginRemoteSessionCaller,
  proxyRemoteSessionCompact,
  resolveRemoteSessionTarget,
  type PeerHomeAuthorizedContext,
} from "@server/peer/sessionProxy";
import { parseQualifiedRemoteAddress } from "@server/peer/protocol";

export interface ConversationCompactDeps {
  env?: NodeJS.ProcessEnv;
  now?: () => number;
  getWriteDb?: () => Promise<Client>;
  canonicalDb?: () => Client | Promise<Client>;
  peerLinks?: () => PeerLinkManager | undefined;
  peerAuth?: PeerHomeAuthorizedContext;
  /** Optional verifier for daemon-minted `nx_op_...` operator tokens (as prompt/steer/interrupt). */
  verifyLocalOperatorToken?: (token: string) => Promise<boolean>;
}

// Native compaction may wait for an active turn to settle and then perform model-backed
// summarization. Keep the generic IPC deadline short, but give this explicitly long-running
// operation the same bounded window its WebSocket command surface advertises.
const COMPACT_COMMAND_TIMEOUT_MS = 120_000;

function json(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "content-type": "application/json" },
  });
}

function agentCommandTarget(id: string): { name: string; agentId?: string } {
  return { name: id };
}

let writeDbPromise: Promise<Client> | undefined;
function getWriteDbLazy(): Promise<Client> {
  if (!writeDbPromise) {
    writeDbPromise = createConversationStore();
    writeDbPromise.catch(() => {
      writeDbPromise = undefined;
    });
  }
  return writeDbPromise;
}

function statusForError(err: unknown): number {
  if (err instanceof GatewayError && err.code >= 400 && err.code <= 599) {
    return err.code;
  }
  return 502;
}

export async function handleConversationCompactPost(
  request: Request,
  deps: ConversationCompactDeps = {},
): Promise<Response> {
  let body: {
    name?: string;
    agentId?: string;
    expectedSessionId?: string;
    node?: unknown;
    clientMessageId?: string;
  };
  try {
    body = (await request.json()) as typeof body;
  } catch {
    return json({ error: "body must be JSON" }, 400);
  }
  const selectorError = exactSessionError(body);
  if (selectorError) return json({ error: selectorError }, 400);
  if (body.node !== undefined && (typeof body.node !== "string" || !body.node.trim())) {
    return json({ error: "invalid node selector" }, 400);
  }
  const hasRemoteHint =
    body.node !== undefined ||
    (typeof body.name === "string" && Boolean(parseQualifiedRemoteAddress(body.name)));
  const targetName = body.name ?? body.agentId;
  if (!targetName) return json({ error: "name is required" }, 400);
  const target = {
    ...agentCommandTarget(targetName),
    ...(body.agentId ? { agentId: body.agentId } : {}),
    ...(body.expectedSessionId
      ? { expectedSessionId: body.expectedSessionId }
      : {}),
  };

  let identity;
  if (deps.peerAuth) {
    if (deps.peerAuth.linkMode !== "owner" || deps.peerAuth.operation !== "session.control") {
      return json({ error: "compact is restricted to owner links" }, 403);
    }
    identity = deps.peerAuth.caller;
  } else {
    const mode = webAuthModeFromEnv(deps.env ?? process.env);
    const resolved = await resolveGatewayCaller(
      request,
      {
        authMode: mode,
        now: deps.now,
        db: deps.getWriteDb ?? getWriteDbLazy,
        canonicalDb: deps.canonicalDb,
        verifyLocalOperatorToken: deps.verifyLocalOperatorToken,
      },
      { rejectInvalidExplicit: true, requireIdentity: true },
    );
    if ("rejection" in resolved) return resolved.rejection;
    identity = resolved.caller ?? null;
    if (!identity) return json({ error: "not logged in" }, 401);
    if (identity.devicePrincipal) {
      return json(
        { error: { code: "device_command_not_allowed", message: "harness.compact is not permitted for owner devices" } },
        403,
      );
    }

    if (hasRemoteHint) {
      const db = await Promise.resolve()
        .then(() => (deps.canonicalDb ?? getGatewayStore)())
        .catch(() => undefined);
      if (!db) {
        return json({ error: "agent directory unavailable for remote target" }, 503);
      }
      const remoteLookup = await resolveRemoteSessionTarget(db, {
        node: typeof body.node === "string" ? body.node : undefined,
        name: body.name,
        agentId: body.agentId,
        sessionId: body.expectedSessionId,
      }).catch(() => ({
        notFound: `remote agent not found${body.node !== undefined ? ` on node ${String(body.node)}` : ""}`,
      }));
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
          "session.control",
        );
        if (!originAuth.ok) {
          return json({ error: originAuth.message }, originAuth.status);
        }
        return proxyRemoteSessionCompact(peerManager, remoteLookup.target, originAuth.peerCaller, {
          clientMessageId: body.clientMessageId,
        });
      }
    }
  }

  try {
    const result = await submitCommandIntent<CompactResponse>(
      COMMAND_KINDS.harnessCompact,
      {
        ...target,
        ...(body.clientMessageId ? { clientMessageId: body.clientMessageId } : {}),
      },
      identity ?? undefined,
      { timeoutMs: COMPACT_COMMAND_TIMEOUT_MS },
      body.clientMessageId,
    );
    const resultError = exactSessionResultError(body.expectedSessionId, result);
    if (resultError) return json({ error: resultError }, 502);
    const headers: Record<string, string> = { "content-type": "application/json" };
    if (deps.peerAuth) {
      headers["x-nexus-agent-id"] = deps.peerAuth.target.agentId;
      headers["x-nexus-session-id"] = deps.peerAuth.target.sessionId;
      headers["x-nexus-runtime-id"] = deps.peerAuth.target.runtimeId;
    }
    return new Response(JSON.stringify({ ok: true, result }), { status: 201, headers });
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    return json({ error: message }, statusForError(err));
  }
}
