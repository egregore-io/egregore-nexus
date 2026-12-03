// The public-API handlers — each a THIN translator. A handler is EXACTLY one of:
//   • a command-ingress write → `deps.commands.submit(...)`,
//   • a Message Post write → `deps.messagePost.send(...)` when injected,
//   • a read               → a read-view query over the lazily-resolved handle
//     (`await deps.db()` — built only when a read actually runs).
// Message-bearing reads also call the narrow `humanReads` receipt seam, when
// injected, so human browser sessions can drain their own delivery queue without
// putting writes in `server/read`. Path params (`:name`, `:id`) arrive in
// `ctx.params`; the request body is validated with the matching Zod schema (→ 400
// on malformed).
//
// Command-ingress params are contract-shaped: if a Zod schema stops matching the
// DTO the daemon expects, this file fails to compile instead of silently
// drifting from the wire contract.
import { createHmac, timingSafeEqual } from "node:crypto";
import type { Client } from "@libsql/client";
import { boundAcpGrants } from "@server/acp/authority";
import { isLocalOperatorCaller } from "@server/auth/webAuthMode";
import type { ResolvedRemoteMember } from "@server/peer/busBridge";
import { PeerLinkError } from "@server/peer/manager";
import { isValidNodeName } from "@server/peer/protocol";
import { emptyPeerRelayStats } from "@server/peer/relay";
import { gatewayPeerBusBridge, gatewayPeerLinkManager, gatewayPeerRelay } from "@server/peer/registry";
import {
  authorizeOriginRemoteSessionCaller,
  proxyRemoteSessionHitlStatus,
  resolveRemoteSessionTarget,
} from "@server/peer/sessionProxy";
import {
  createPeerRelayMember,
  getPeerLink,
  listPeerLinks,
  listPeerRelayMembers,
  listPeerSharedThreads,
  listProjectedRemoteAgents,
  revokePeerRelayMember,
} from "@server/peer/store";
import type { ApiDeps, GatewayCallerIdentity, Handler } from "./http";
import { extractPreconditionDetails, ok, fail, parseBody, GatewayError } from "./http";
import {
  notifySchema,
  notifySendSchema,
  sendSchema,
  spawnSchema,
  agentCredentialCreateSchema,
  grantTierSchema,
  agentAccessGrantSchema,
  agentOwnerTransferSchema,
  renameSchema,
  createThreadSchema,
  addThreadMemberSchema,
  statusSchema,
  subscribeSchema,
  consumeSchema,
  ackSchema,
  ackThreadsSchema,
  registerSchema,
  channelSchema,
  routeForwardSchema,
  monitorSchema,
  transportSecretSchema,
  routeRuleSchema,
  sourceRegisterSchema,
  sourcePushSchema,
  metadataSchema,
  renameThreadSchema,
  agentMemorySettingsSchema,
  peerLinkUpsertSchema,
  peerInviteCreateSchema,
  peerInvitePreviewSchema,
  peerInviteInspectSchema,
  peerInviteAcceptSchema,
  peerGrantUpsertSchema,
  peerSharedThreadSchema,
  peerRelayMemberCreateSchema,
} from "./schemas";
import {
  listThreads,
  threadHistory,
  dmHistory,
  listMembers,
  searchMessages,
  listTopics,
  listNotifications,
  listRoutingRules,
  listProjects,
  threadHeader,
  threadMembersFor,
  listSources,
  sourceByName,
  sourceSecretByName,
  agentShow,
  agentRuntimesFor,
  listRuntimes,
} from "@server/read/queries";
import { messageById } from "@server/messagePost/readView";
import {
  entityMetadata,
  type MetadataEntityKind,
} from "@server/read/metadata";
import { COMMAND_KINDS } from "@server/command/ingress";
import {
  canonicalAgentAccessGrantsByAgentId,
  canonicalDmChangeKeys,
  canonicalDmHistory,
  canonicalAgentRuntimesFor,
  canonicalAgentSessionTarget,
  canonicalAgentShow,
  canonicalHistory,
  canonicalMembers,
  canonicalMetadata,
  canonicalMessageById,
  canonicalNotifications,
  canonicalProjects,
  canonicalRoutingRules,
  canonicalRuntimes,
  canonicalSearch,
  canonicalSessionRuntimeId,
  canonicalThreadHistory,
  canonicalThreadHeader,
  canonicalThreadMembers,
  canonicalThreads,
  canonicalTopics,
  formatMetadataEtag,
  parseIfMatchRevision,
  upsertCanonicalAgentMetadata,
} from "@server/read/canonical";
import { longPollCanonicalPage } from "@server/messagePost/longPoll";
import { DaemonIpcError, type ResolvedDaemonReplyTarget } from "@server/daemon/ipc";
import { reconcileGatewayProjectionMembers } from "@server/projection/service";
import { gatewayChangeBus } from "@server/store/changeBus";
import {
  Kind,
  Locality,
  Tier,
  type Ack,
  type NotifySendRequest,
  type RuntimeSubagentSummary,
  type SendRequest,
} from "@shared/types";
import { dottedEntityKind } from "@server/identity/entityKind";
import {
  removeTransportSecret,
  setTransportSecret,
} from "@server/transport/secrets";
import { canObserveAgentSession } from "../../routes/api/agui.observe";

/** Maximum time an authorized read may wait for its best-effort human delivery receipt. */
const HUMAN_READ_RECEIPT_TIMEOUT_MS = 250;

// Small helpers for query parsing (flat string map → typed-ish values).
function intParam(v: string | undefined): number | undefined {
  if (v === undefined || v === "") return undefined;
  const n = Number(v);
  return Number.isFinite(n) ? n : undefined;
}
function boolParam(v: string | undefined): boolean | undefined {
  if (v === undefined) return undefined;
  return v === "true" || v === "1";
}

function requireCommands(deps: Parameters<Handler>[0]["deps"]) {
  if (!deps.commands) {
    throw new GatewayError(500, "command ingress is not configured");
  }
  return deps.commands;
}

function requireHooks(deps: ApiDeps) {
  if (!deps.hooks) throw new GatewayError(503, "message hook service is unavailable");
  return deps.hooks;
}

// ════════════════════════════════════════════════════════════════════════════
// READS (GET → read-view over the lazily-resolved read handle). The read DB is
// obtained on demand via `await deps.db()` — so a read route is the ONLY thing
// that ever constructs it. Never call rpc; never write.
// ════════════════════════════════════════════════════════════════════════════

export const getThreads: Handler = async ({ deps }) =>
  ok(deps.canonicalDb
    ? await canonicalThreads(await deps.canonicalDb())
    : await listThreads(await deps.db()));

export const getThreadHistory: Handler = async ({ deps, params, req }) => {
  if (deps.canonicalDb) {
    const db = await deps.canonicalDb();
    const read = () => canonicalThreadHistory(db, params.name!, {
      limit: intParam(req.query.limit) ?? 50,
      before: req.query.before,
      after: req.query.after,
    });
    const page = await longPollCanonicalPage({
      key: `thread-name:${params.name!}`,
      after: req.query.after,
      waitMs: intParam(req.query.waitMs) ?? 0,
      bus: gatewayChangeBus,
      read,
    });
    return withHumanReadReceipt(deps, req, page.rows);
  }
  return withHumanReadReceipt(
    deps, req, await threadHistory(await deps.db(), {
      thread: params.name!,
      limit: intParam(req.query.limit),
      before: intParam(req.query.before),
      after: intParam(req.query.after),
      afterRowid: intParam(req.query.afterRowid),
    }),
  );
};

export const getHooks: Handler = async ({ deps, req }) =>
  ok(await requireHooks(deps).list(req.caller?.tier === Tier.Admin));

export const getHookPublicKey: Handler = async ({ deps }) =>
  ok(await requireHooks(deps).publicKey());

export const getHookAudit: Handler = async ({ deps, req }) =>
  ok(await requireHooks(deps).audit(
    intParam(req.query.limit) ?? 100,
    req.caller?.tier === Tier.Admin,
  ));

export const getDmHistory: Handler = async ({ deps, params, req }) => {
  const caller = req.caller;
  if (!caller) return fail(401, "not logged in", "unauthorized");
  if (deps.canonicalDb) {
    const db = await deps.canonicalDb();
    const read = () => canonicalDmHistory(db, params.name!, caller.name, {
      limit: intParam(req.query.limit) ?? 50,
      before: req.query.before,
      after: req.query.after,
    });
    const keys = await canonicalDmChangeKeys(db, params.name!);
    const page = await longPollCanonicalPage({
      keys,
      after: req.query.after,
      waitMs: intParam(req.query.waitMs) ?? 0,
      bus: gatewayChangeBus,
      read,
    });
    return withHumanReadReceipt(deps, req, page.rows);
  }
  return withHumanReadReceipt(
    deps, req, await dmHistory(await deps.db(), {
      with: params.name!,
      me: caller.name,
      project: req.query.project ?? caller.project,
      limit: intParam(req.query.limit),
      before: intParam(req.query.before),
      after: intParam(req.query.after),
      afterRowid: intParam(req.query.afterRowid),
    }),
  );
};

async function loadSubagentsByRuntimeId(
  deps: ApiDeps,
): Promise<Record<string, RuntimeSubagentSummary[]> | undefined> {
  if (!deps.fetchRuntimeSubagents) return undefined;
  try {
    return await deps.fetchRuntimeSubagents();
  } catch {
    return {};
  }
}

export const getMembers: Handler = async ({ deps, req }) =>
  ok(
    deps.canonicalDb ? await canonicalMembers(await deps.canonicalDb(), {
      includeOffline: boolParam(req.query.includeOffline) ?? false,
      project: req.query.project,
      subagentsByRuntimeId: await loadSubagentsByRuntimeId(deps),
    }) : await listMembers(await deps.db(), {
      includeOffline: boolParam(req.query.includeOffline) ?? false,
      project: req.query.project,
    }),
  );

export const getSearch: Handler = async ({ deps, req }) => {
  const query = req.query.q ?? req.query.query ?? "";
  const caller = req.query.me ?? req.caller?.name;
  return ok(
    deps.canonicalDb ? await canonicalSearch(await deps.canonicalDb(), {
      query,
      mode: req.query.mode ?? (req.query.semantic ? "semantic" : req.query.hybrid ? "hybrid" : "fts"),
      thread: req.query.thread,
      topic: req.query.topic,
      with: req.query.with,
      since: intParam(req.query.since),
      caller,
      limit: intParam(req.query.limit) ?? 50,
    }) : await searchMessages(await deps.db(), {
      query,
      mode: req.query.mode ?? (req.query.semantic ? "semantic" : req.query.hybrid ? "hybrid" : "fts"),
      thread: req.query.thread,
      topic: req.query.topic,
      with: req.query.with,
      since: intParam(req.query.since),
      project: req.query.project ?? req.caller?.project,
      caller: req.caller?.name,
      limit: intParam(req.query.limit),
    }),
  );
};

export const getHistory: Handler = async ({ deps, req }) => {
  if (!deps.canonicalDb) return fail(503, "Gateway canonical history is unavailable");
  return ok(await canonicalHistory(await deps.canonicalDb(), {
    caller: req.query.me ?? req.caller?.name,
    thread: req.query.thread,
    with: req.query.with,
    topic: req.query.topic,
    limit: intParam(req.query.limit) ?? 50,
    before: intParam(req.query.before),
  }));
};

export const getTopics: Handler = async ({ deps }) =>
  ok(deps.canonicalDb
    ? await canonicalTopics(await deps.canonicalDb())
    : await listTopics(await deps.db()));

export const getNotifications: Handler = async ({ deps, req }) =>
  ok(deps.canonicalDb
    ? await canonicalNotifications(await deps.canonicalDb(), {
      limit: intParam(req.query.limit) ?? 100,
      before: intParam(req.query.before),
    })
    : await listNotifications(await deps.db(), {
      limit: intParam(req.query.limit),
      before: intParam(req.query.before),
    }));

export const getRoutingRules: Handler = async ({ deps }) =>
  ok(deps.canonicalDb
    ? await canonicalRoutingRules(await deps.canonicalDb())
    : await listRoutingRules(await deps.db()));

export const getProjects: Handler = async ({ deps }) =>
  ok(deps.canonicalDb
    ? await canonicalProjects(await deps.canonicalDb())
    : await listProjects(await deps.db()));

export const getWhoami: Handler = async ({ req }) => {
  const caller = req.caller;
  if (!caller) return fail(401, "not logged in", "unauthorized");
  const kind = caller.kind ?? Kind.Human;
  const locality = caller.locality ?? Locality.Local;
  return ok({
    name: caller.name,
    ...(caller.agentId ? { agentId: caller.agentId } : {}),
    sessionId: caller.sessionId ?? "",
    kind,
    locality,
    entityKind: dottedEntityKind(locality, kind),
    ...(caller.access ? { access: caller.access } : {}),
    ...(caller.principalId ? { principalId: caller.principalId } : {}),
    tier: caller.tier ?? Tier.Agent,
    project: caller.project,
    presence: "online",
  });
};

// ════════════════════════════════════════════════════════════════════════════
// WRITES / OPS. Public REST writes enqueue daemon command intents. Handlers
// never write canonical tables directly.
// ════════════════════════════════════════════════════════════════════════════

// --- notifications / messages ---

export const postNotify: Handler = async ({ deps, ...rest }) => {
  // Preserve the public API's field-level 400 for malformed JSON shapes. Signature verification
  // still happens before command ingress or any durable write.
  parseBody({ deps, ...rest }, notifySchema);
  const secret = deps.notifyHmacSecret?.trim();
  if (!secret) {
    return fail(503, "notification HMAC secret is not configured", "service_unavailable");
  }
  const timestamp = rest.req.headers["x-nexus-timestamp"]?.trim();
  const signature = rest.req.headers["x-nexus-signature"]?.trim().toLowerCase();
  const rawBody = rest.req.rawBody;
  if (!timestamp || !/^\d+$/.test(timestamp) || !rawBody || !signature) {
    return fail(401, "missing or invalid notification signature");
  }
  const timestampMs = Number(timestamp);
  if (!Number.isSafeInteger(timestampMs) || timestampMs < 1_000_000_000_000) {
    return fail(401, "notification timestamp must be Unix milliseconds");
  }
  const now = deps.now ?? Date.now;
  if (Math.abs(now() - timestampMs) > 300_000) {
    return fail(401, "notification timestamp is outside the freshness window");
  }
  if (!/^sha256=[0-9a-f]{64}$/.test(signature)) {
    return fail(401, "invalid notification signature");
  }
  const expected = "sha256=" + createHmac("sha256", secret)
    .update(`${timestamp}.${rawBody}`)
    .digest("hex");
  const expectedBytes = Buffer.from(expected, "utf8");
  const signatureBytes = Buffer.from(signature, "utf8");
  if (
    expectedBytes.length !== signatureBytes.length ||
    !timingSafeEqual(expectedBytes, signatureBytes)
  ) {
    return fail(401, "invalid notification signature");
  }
  let signedBody: unknown;
  try {
    signedBody = JSON.parse(rawBody) as unknown;
  } catch {
    return fail(400, "signed notification body is not valid JSON");
  }
  const body = parseBody(
    { deps, ...rest, req: { ...rest.req, body: signedBody } },
    notifySchema,
  );
  const digest = signature.slice("sha256=".length);
  return ok(
    await requireCommands(deps).submit(
      COMMAND_KINDS.notificationNotify,
      { rawBody, timestamp, signature },
      signedNotificationCaller(body.source),
      { idempotencyKey: `notify:${timestamp}:${digest}` },
    ),
    201,
  );
};

export const postNotification: Handler = async ({ deps, ...rest }) => {
  if (!rest.req.caller) return fail(401, "not logged in", "unauthorized");
  const body = parseBody({ deps, ...rest }, notifySendSchema) as NotifySendRequest;
  const opts = body.idempotencyKey
    ? { idempotencyKey: body.idempotencyKey }
    : undefined;
  const ack = await requireCommands(deps).submit<Ack>(
    COMMAND_KINDS.notificationSend,
    body,
    rest.req.caller,
    opts,
  );
  return ok({ messageId: ack.messageId }, 201);
};

function signedNotificationCaller(source: string): GatewayCallerIdentity {
  return {
    id: `notification:${source}`,
    name: source,
    project: "default",
    kind: Kind.Notification,
    tier: Tier.Agent,
    credentialFacet: "source",
    scopes: ["source:push"],
    sessionId: `notification:${source}`,
    runtimeId: `notification:${source}`,
  };
}

interface ReplyParentRow {
  kind: string;
  fromName?: string;
  fromAgentId?: string;
  toName?: string;
  toAgentId?: string;
  threadId?: string;
}

function mapReplyParentRow(row: Record<string, unknown> | undefined): ReplyParentRow | undefined {
  if (!row) return undefined;
  const kind = typeof row.kind === "string" ? row.kind.trim() : "";
  if (!kind) return undefined;
  const opt = (value: unknown): string | undefined =>
    typeof value === "string" && value.trim().length > 0 ? value.trim() : undefined;
  return {
    kind,
    fromName: opt(row.from_name),
    fromAgentId: opt(row.from_agent_id),
    toName: opt(row.to_name),
    toAgentId: opt(row.to_agent_id),
    threadId: opt(row.thread_id),
  };
}

async function lookupReplyParentById(
  db: Client,
  messageId: string,
): Promise<ReplyParentRow | undefined> {
  const res = await db.execute({
    sql: `SELECT kind, from_name, from_agent_id, to_name, to_agent_id, thread_id
          FROM bus_messages
          WHERE message_id = ?
          LIMIT 1`,
    args: [messageId],
  });
  return mapReplyParentRow(res.rows[0] as Record<string, unknown> | undefined);
}

function isDmParticipant(parent: ReplyParentRow, caller: GatewayCallerIdentity): {
  allowed: boolean;
  matchesRecipient: boolean;
} {
  const callerAgentId = caller.agentId?.trim() || undefined;
  const callerName = caller.name.trim();
  const matchesRecipient = callerAgentId
    ? parent.toAgentId === callerAgentId
    : !parent.toAgentId && parent.toName === callerName;
  const matchesSender = callerAgentId
    ? parent.fromAgentId === callerAgentId
    : !parent.fromAgentId && parent.fromName === callerName;
  if (isLocalOperatorCaller(caller)) {
    return { allowed: true, matchesRecipient: matchesRecipient || !matchesSender };
  }
  return { allowed: matchesRecipient || matchesSender, matchesRecipient };
}

async function lookupThreadNameById(db: Client, threadId: string): Promise<string | undefined> {
  const res = await db.execute({
    sql: "SELECT name FROM threads WHERE thread_id = ? AND archived_at IS NULL LIMIT 1",
    args: [threadId],
  });
  const raw = res.rows[0]?.name;
  return typeof raw === "string" && raw.trim().length > 0 ? raw.trim() : undefined;
}

export const postMessage: Handler = async ({ deps, ...rest }) => {
  if (!rest.req.caller) return fail(401, "not logged in", "unauthorized");
  const body = parseBody({ deps, ...rest }, sendSchema);
  const idempotencyKey = messagePostIdempotencyKey(rest.req);
  const idempotencyOpts = idempotencyKey ? { idempotencyKey } : undefined;
  const requestBody = idempotencyKey && !body.idempotencyKey
    ? { ...body, idempotencyKey }
    : body;
  const peerBus = deps.peerBus?.() ?? gatewayPeerBusBridge();
  let effectiveRequestBody: SendRequest = requestBody as SendRequest;
  let mirrorThreadName: string | undefined =
    effectiveRequestBody.to.verb === "post" ? effectiveRequestBody.to.thread : undefined;
  let pinnedThreadId: string | undefined;

  if (requestBody.to.verb === "reply") {
    const explicitMessageId =
      typeof requestBody.to.messageId === "string" && requestBody.to.messageId.trim()
        ? requestBody.to.messageId.trim()
        : undefined;
    if (!explicitMessageId) {
      if (deps.resolveReplyTarget) {
        let resolved: ResolvedDaemonReplyTarget | null;
        try {
          resolved = await deps.resolveReplyTarget(rest.req.caller);
        } catch (error) {
          if (error instanceof DaemonIpcError) {
            if (error.code === -32001) {
              return fail(401, error.message, "unauthorized");
            }
            if (error.code === -32602) {
              return fail(400, error.message, "bad_request");
            }
          }
          return fail(
            503,
            error instanceof Error && error.message
              ? error.message
              : "daemon reply target resolver is unavailable",
            "service_unavailable",
          );
        }
        if (!resolved) {
          return fail(404, "no conversation to reply to", "not_found");
        }
        if (resolved.kind === "dm") {
          effectiveRequestBody = {
            ...effectiveRequestBody,
            to: {
              verb: "dm",
              name: resolved.toName,
              ...(resolved.toAgentId ? { agentId: resolved.toAgentId } : {}),
            },
          };
        } else {
          mirrorThreadName = resolved.thread;
          pinnedThreadId = resolved.threadId;
          effectiveRequestBody = {
            ...effectiveRequestBody,
            to: { verb: "post", thread: resolved.thread },
          };
        }
      } else if (peerBus) {
        return fail(
          503,
          "authoritative reply target resolver is unavailable",
          "service_unavailable",
        );
      }
    } else {
      if (!deps.canonicalDb) {
        return fail(
          400,
          "cannot resolve reply parent message without canonical message store",
          "bad_request",
        );
      }
      const db = await deps.canonicalDb();
      const parent = await lookupReplyParentById(db, explicitMessageId);
      if (!parent) {
        return fail(404, `reply parent message not found: ${explicitMessageId}`, "not_found");
      }
      if (parent.kind === "dm") {
        const participant = isDmParticipant(parent, rest.req.caller);
        if (!participant.allowed) {
          return fail(403, "cannot reply to a private DM you are not a participant of", "forbidden");
        }
        const peerName = participant.matchesRecipient ? parent.fromName : parent.toName;
        const peerAgentId = participant.matchesRecipient ? parent.fromAgentId : parent.toAgentId;
        if (!peerName && !peerAgentId) {
          return fail(
            400,
            `reply parent DM has no concrete recipient: ${explicitMessageId}`,
            "bad_request",
          );
        }
        effectiveRequestBody = {
          ...effectiveRequestBody,
          to: {
            verb: "dm",
            ...(peerName ? { name: peerName } : {}),
            ...(peerAgentId ? { agentId: peerAgentId } : {}),
          },
        };
      } else if (parent.kind === "thread") {
        const threadName = parent.threadId
          ? await lookupThreadNameById(db, parent.threadId)
          : parent.toName;
        if (!threadName) {
          return fail(
            404,
            `reply parent thread not found: ${parent.threadId ?? explicitMessageId}`,
            "not_found",
          );
        }
        mirrorThreadName = threadName;
        pinnedThreadId = parent.threadId;
        effectiveRequestBody = {
          ...effectiveRequestBody,
          to: { verb: "post", thread: threadName },
        };
      } else {
        return fail(400, `cannot reply to message kind '${parent.kind}'`, "bad_request");
      }
    }
  }

  // Route DMs addressed to a projected remote agent (`name@node`, remote `agentId`, or
  // owner-link operator `owner@node`) across the authenticated Gateway peer link (fail-closed
  // 503 when unreachable).
  let sharedThreadTarget: { localThreadId: string; peers: Record<string, string> } | undefined;
  if (mirrorThreadName && peerBus) {
    try {
      sharedThreadTarget = await peerBus.assertSharedThreadReachable(mirrorThreadName);
    } catch (error) {
      if (error instanceof PeerLinkError) {
        return fail(error.status, error.message, error.code);
      }
      throw error;
    }
    if (
      pinnedThreadId &&
      sharedThreadTarget &&
      sharedThreadTarget.localThreadId !== pinnedThreadId
    ) {
      return fail(
        409,
        `reply parent thread ${pinnedThreadId} does not match active shared thread ${mirrorThreadName} (${sharedThreadTarget.localThreadId})`,
        "thread_identity_mismatch",
      );
    }
  }
  if (effectiveRequestBody.to.verb === "dm" && peerBus) {
    try {
      const remoteAck = await peerBus.trySendRemoteDm(
        effectiveRequestBody,
        rest.req.caller,
        idempotencyKey,
      );
      if (remoteAck) {
        return ok({ messageId: remoteAck.messageId }, 201);
      }
    } catch (error) {
      if (error instanceof PeerLinkError) {
        return fail(error.status, error.message, error.code);
      }
      throw error;
    }
  }
  // Stamp authoritative exact peer-share target evidence at admission time for every REST
  // thread post/reply (including known-empty `{ originThreadId: "", peers: {} }` for unshared
  // threads). `sendSchema` strips unknown fields, so callers cannot spoof `metadata.peerTargets`.
  const resolvedExpectedThreadId = sharedThreadTarget?.localThreadId ?? pinnedThreadId;
  const sendPayload =
    mirrorThreadName !== undefined
      ? ({
          ...effectiveRequestBody,
          ...(resolvedExpectedThreadId ? { expectedThreadId: resolvedExpectedThreadId } : {}),
          metadata: {
            peerTargets: sharedThreadTarget
              ? {
                  originThreadId: sharedThreadTarget.localThreadId,
                  peers: sharedThreadTarget.peers,
                }
              : {
                  originThreadId: "",
                  peers: {},
                },
          },
        } as SendRequest)
      : effectiveRequestBody;
  // `to` is the SendTarget union; the parsed shape is the contract SendRequest.
  const ack = deps.messagePost
    ? await deps.messagePost.send(
      sendPayload,
      rest.req.caller,
      idempotencyOpts,
    )
    : await requireCommands(deps).submit<Ack>(
      COMMAND_KINDS.messagePostSend,
      sendPayload,
      rest.req.caller,
      idempotencyOpts,
    );
  // Only REST posts/replies proven for an active shared thread at admission time mirror across the peer link.
  if (mirrorThreadName && sharedThreadTarget && peerBus) {
    try {
      await peerBus.mirrorSharedThreadPostSync({
        messageId: ack.messageId,
        threadName: mirrorThreadName,
        expectedThreadId: sharedThreadTarget.localThreadId,
        expectedPeers: sharedThreadTarget.peers,
        caller: rest.req.caller,
        summary: effectiveRequestBody.summary,
        body: effectiveRequestBody.body,
        mention: effectiveRequestBody.mention,
      });
    } catch (error) {
      if (error instanceof PeerLinkError) {
        return fail(error.status, error.message, error.code);
      }
      throw error;
    }
  }
  return ok({ messageId: ack.messageId }, 201);
};

function messagePostIdempotencyKey(req: { headers: Record<string, string | undefined>; body?: unknown }): string | undefined {
  const header = req.headers["idempotency-key"]?.trim();
  if (header) return header;
  if (req.body && typeof req.body === "object") {
    const key = (req.body as { idempotencyKey?: unknown }).idempotencyKey;
    if (typeof key === "string" && key.trim()) return key.trim();
  }
  return undefined;
}

export const getMessage: Handler = async ({ deps, params, req }) => {
  const message = deps.canonicalDb
    ? await canonicalMessageById(
      await deps.canonicalDb(),
      params.id!,
      req.query.me ?? req.caller?.name,
    )
    : await messageById(await deps.db(), params.id!, req.caller?.project);
  if (!message) return fail(404, `message not found: ${params.id}`);
  await markHumanReadMessages(deps, req, [message.id]);
  return ok(message);
};

async function withHumanReadReceipt<T extends { messageId: string }>(
  deps: ApiDeps,
  req: Parameters<Handler>[0]["req"],
  rows: T[],
) {
  await markHumanReadMessages(
    deps,
    req,
    rows.map((row) => row.messageId),
  );
  return ok(rows);
}

async function markHumanReadMessages(
  deps: ApiDeps,
  req: Parameters<Handler>[0]["req"],
  messageIds: readonly string[],
) {
  const sessionId = req.caller?.sessionId;
  if (!sessionId || !deps.humanReads || messageIds.length === 0) return;
  let timeout: ReturnType<typeof setTimeout> | undefined;
  try {
    await Promise.race([
      deps.humanReads.markDelivered(sessionId, messageIds),
      new Promise<void>((resolve) => {
        timeout = setTimeout(resolve, HUMAN_READ_RECEIPT_TIMEOUT_MS);
      }),
    ]);
  } catch {
    // Receipt writes are best-effort: a DB lock or transient gateway write
    // failure must not make the already-authorized message read disappear from
    // the human UI. The next successful read can mark the same ids delivered.
  } finally {
    if (timeout) clearTimeout(timeout);
  }
}

interface DaemonAgentMetadataResponse {
  entity?: string;
  id?: string;
  agentId?: string;
  metadata?: unknown;
  revision?: number;
  etag?: string;
}

function isPlainJsonObject(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function findHeaderCaseInsensitive(
  headers: Record<string, string | undefined>,
  name: string,
): string | undefined {
  const target = name.toLowerCase();
  for (const [key, value] of Object.entries(headers)) {
    if (key.toLowerCase() === target && value !== undefined) {
      return value;
    }
  }
  return undefined;
}

async function getMetadata(
  deps: Parameters<Handler>[0]["deps"],
  req: Parameters<Handler>[0]["req"],
  entity: MetadataEntityKind,
  id: string,
) {
  if (entity === "agent" && deps.canonicalDb) {
    const canonicalDb = await deps.canonicalDb();
    const row = await canonicalMetadata(canonicalDb, "agent", id);
    if (row && (row.hasAuthoritativeRow || !deps.daemonQuery)) {
      const revision = row.revision ?? 0;
      const etag = row.etag ?? formatMetadataEtag(revision);
      return ok(
        {
          entity: "agent",
          id: row.id,
          ...(row.agentId ? { agentId: row.agentId } : {}),
          metadata: row.metadata,
          revision,
          etag,
        },
        200,
        { ETag: etag },
      );
    }
    if (deps.daemonQuery) {
      try {
        const fetched = await deps.daemonQuery<DaemonAgentMetadataResponse>(
          "metadata.get",
          { entity: "agent", id },
          req.caller,
        );
        const revision =
          typeof fetched?.revision === "number" && Number.isInteger(fetched.revision)
            ? fetched.revision
            : 0;
        const etag =
          typeof fetched?.etag === "string" && fetched.etag.length > 0
            ? fetched.etag
            : formatMetadataEtag(revision);
        const agentId = typeof fetched?.agentId === "string" ? fetched.agentId : row?.agentId;
        const metadata = isPlainJsonObject(fetched?.metadata) ? fetched.metadata : {};
        if (agentId) {
          await upsertCanonicalAgentMetadata(
            canonicalDb,
            agentId,
            metadata,
            revision,
            (deps.now ?? Date.now)(),
          );
        }
        return ok(
          {
            entity: "agent",
            id: typeof fetched?.id === "string" ? fetched.id : id,
            ...(agentId ? { agentId } : {}),
            metadata,
            revision,
            etag,
          },
          200,
          { ETag: etag },
        );
      } catch (error) {
        const ipcCode =
          error && typeof error === "object" && "code" in error
            ? (error as { code?: unknown }).code
            : undefined;
        if (ipcCode === -32003 || ipcCode === 404) {
          return fail(404, `agent metadata target not found: ${id}`);
        }
        if (ipcCode === -32602 || ipcCode === 400) {
          const message = error instanceof Error ? error.message : "invalid agent metadata target";
          return fail(400, message, "invalid_params");
        }
        if (row) {
          const revision = row.revision ?? 0;
          const etag = row.etag ?? formatMetadataEtag(revision);
          return ok(
            {
              entity: "agent",
              id: row.id,
              ...(row.agentId ? { agentId: row.agentId } : {}),
              metadata: row.metadata,
              revision,
              etag,
            },
            200,
            { ETag: etag },
          );
        }
        return ipcCode === 503
          ? fail(503, "daemon metadata query is unavailable", "service_unavailable")
          : fail(502, "daemon metadata query failed", "bad_gateway");
      }
    }
    if (!row && !deps.daemonQuery) {
      return fail(503, "daemon metadata query is unavailable", "service_unavailable");
    }
    return fail(404, `agent metadata target not found: ${id}`);
  }
  const row = deps.canonicalDb
    ? await canonicalMetadata(await deps.canonicalDb(), entity, id)
    : await entityMetadata(await deps.db(), entity, id, req.caller?.project);
  return row ? ok(row) : fail(404, `${entity} metadata target not found: ${id}`);
}

async function patchMetadata(
  ctx: Parameters<Handler>[0],
  entity: MetadataEntityKind,
  id: string,
) {
  if (!ctx.req.caller) return fail(401, "not logged in", "unauthorized");
  const body = parseBody(ctx, metadataSchema);
  if (entity !== "agent") {
    return ok(
      await requireCommands(ctx.deps).submit(
        COMMAND_KINDS.metadataSet,
        { entity, id, metadata: body.metadata },
        ctx.req.caller,
      ),
    );
  }
  if (!isPlainJsonObject(body.metadata)) {
    return fail(400, "agent metadata patch must be a plain JSON object", "invalid_params");
  }
  const ifMatchRaw = findHeaderCaseInsensitive(ctx.req.headers, "if-match");
  let ifMatchRevision: number | undefined;
  if (ifMatchRaw !== undefined) {
    const parsed = parseIfMatchRevision(ifMatchRaw);
    if (parsed === null) {
      return fail(400, "invalid If-Match header; expected integer revision ETag", "invalid_params");
    }
    ifMatchRevision = parsed;
  }
  if (
    body.expectedRevision !== undefined
    && body.expected_revision !== undefined
    && body.expectedRevision !== body.expected_revision
  ) {
    return fail(
      400,
      "conflicting expectedRevision and expected_revision values",
      "invalid_params",
    );
  }
  const bodyExpectedRevision = body.expectedRevision ?? body.expected_revision;
  if (
    ifMatchRevision !== undefined
    && bodyExpectedRevision !== undefined
    && ifMatchRevision !== bodyExpectedRevision
  ) {
    return fail(
      400,
      "If-Match header does not match expectedRevision",
      "invalid_params",
    );
  }
  const expectedRevision = ifMatchRevision ?? bodyExpectedRevision;
  try {
    const result = await requireCommands(ctx.deps).submit<DaemonAgentMetadataResponse>(
      COMMAND_KINDS.metadataSet,
      {
        entity,
        id,
        metadata: body.metadata,
        ...(expectedRevision !== undefined ? { expectedRevision } : {}),
        ...(body.replace !== undefined ? { replace: body.replace } : {}),
      },
      ctx.req.caller,
    );
    const revision =
      typeof result?.revision === "number" && Number.isInteger(result.revision)
        ? result.revision
        : 0;
    const etag =
      typeof result?.etag === "string" && result.etag.length > 0
        ? result.etag
        : formatMetadataEtag(revision);
    const metadata = isPlainJsonObject(result?.metadata) ? result.metadata : body.metadata;
    if (ctx.deps.canonicalDb && typeof result?.agentId === "string") {
      await upsertCanonicalAgentMetadata(
        await ctx.deps.canonicalDb(),
        result.agentId,
        metadata,
        revision,
        (ctx.deps.now ?? Date.now)(),
      );
    }
    return ok(
      {
        entity: "agent",
        id: typeof result?.id === "string" ? result.id : id,
        ...(typeof result?.agentId === "string" ? { agentId: result.agentId } : {}),
        metadata,
        revision,
        etag,
      },
      200,
      { ETag: etag },
    );
  } catch (error) {
    if (error instanceof GatewayError && (error.code === 412 || error.code === -32014)) {
      const info = extractPreconditionDetails(error.details);
      const etag = info?.etag;
      return fail(
        412,
        error.message,
        "precondition_failed",
        {
          ...(info?.currentRevision !== undefined ? { currentRevision: info.currentRevision } : {}),
          ...(etag ? { etag } : {}),
        },
        etag ? { ETag: etag } : undefined,
      );
    }
    throw error;
  }
}

export const getMessageMetadata: Handler = async ({ deps, params, req }) =>
  getMetadata(deps, req, "message", params.id!);

export const getSessionMetadata: Handler = async ({ deps, params, req }) =>
  getMetadata(deps, req, "session", params.id!);

export const getThreadMetadata: Handler = async ({ deps, params, req }) =>
  getMetadata(deps, req, "thread", params.name!);

export const getAgentMetadata: Handler = async ({ deps, params, req }) =>
  getMetadata(deps, req, "agent", params.id!);

export const patchMessageMetadata: Handler = async (ctx) =>
  patchMetadata(ctx, "message", ctx.params.id!);

export const patchSessionMetadata: Handler = async (ctx) =>
  patchMetadata(ctx, "session", ctx.params.id!);

export const patchThreadMetadata: Handler = async (ctx) =>
  patchMetadata(ctx, "thread", ctx.params.name!);

export const patchAgentMetadata: Handler = async (ctx) =>
  patchMetadata(ctx, "agent", ctx.params.id!);

// --- agents (admin spawn/remove; presentation labels use opaque metadata) ---

export const getAgent: Handler = async ({ deps, params, req }) => {
  const row = deps.canonicalDb ? await canonicalAgentShow(await deps.canonicalDb(), params.id!, {
    includeStopped: boolParam(req.query.includeStopped) ?? true,
    subagentsByRuntimeId: await loadSubagentsByRuntimeId(deps),
  }) : await agentShow(await deps.db(), params.id!, {
    includeStopped: boolParam(req.query.includeStopped) ?? true,
  });
  return row ? ok(row) : fail(404, `agent not found: ${params.id!}`);
};

export const getAgentRuntimes: Handler = async ({ deps, params, req }) => {
  const row = deps.canonicalDb ? await canonicalAgentRuntimesFor(await deps.canonicalDb(), params.id!, {
    includeStopped: boolParam(req.query.includeStopped) ?? false,
    subagentsByRuntimeId: await loadSubagentsByRuntimeId(deps),
  }) : await agentRuntimesFor(await deps.db(), {
    id: params.id!,
    includeStopped: boolParam(req.query.includeStopped) ?? false,
  });
  return row ? ok(row) : fail(404, `agent not found: ${params.id!}`);
};

export const getRuntimes: Handler = async ({ deps, req }) => {
  const id = req.query.agentId ?? req.query.agent ?? req.query.name;
  // No target query = the fleet view: every runtime across all agents.
  if (!id) {
    const runtimes = deps.canonicalDb ? await canonicalRuntimes(await deps.canonicalDb(), {
      project: req.query.project,
      includeStopped: boolParam(req.query.includeStopped) ?? false,
      subagentsByRuntimeId: await loadSubagentsByRuntimeId(deps),
    }) : await listRuntimes(await deps.db(), {
      project: req.query.project,
      includeStopped: boolParam(req.query.includeStopped) ?? false,
    });
    return ok({ runtimes });
  }
  const row = deps.canonicalDb ? await canonicalAgentRuntimesFor(await deps.canonicalDb(), id, {
    includeStopped: boolParam(req.query.includeStopped) ?? false,
    subagentsByRuntimeId: await loadSubagentsByRuntimeId(deps),
  }) : await agentRuntimesFor(await deps.db(), {
    id,
    includeStopped: boolParam(req.query.includeStopped) ?? false,
  });
  return row ? ok(row) : fail(404, `agent not found: ${id}`);
};

export const postAgent: Handler = async ({ deps, ...rest }) => {
  const body = parseBody({ deps, ...rest }, spawnSchema);
  return ok(
    await requireCommands(deps).submit(
      COMMAND_KINDS.adminSpawn,
      body,
      rest.req.caller,
    ),
    201,
  );
};

function agentCommandTarget(id: string): { name: string; agentId?: string } {
  return id.startsWith("a_") ? { name: id, agentId: id } : { name: id };
}

export const deleteAgent: Handler = async ({ deps, params, req }) => {
  const id = params.id!;
  const target = agentCommandTarget(id);
  // Three distinct lifecycle ops via query flag:
  //   ?delete=1 → purge everywhere (daemon store + the web console's own Turso conversation)
  //   ?evict=1  → leave every thread (session + process kept)
  //   default / ?kill=1 → kill the process (kill=1) or detach (kill=0); record kept, resumable
  const commands = requireCommands(deps);
  if (boolParam(req.query.delete)) {
    let result: unknown;
    try {
      result = await commands.submit(
        COMMAND_KINDS.adminDelete,
        target,
        req.caller,
      );
    } catch (error) {
      if (
        (error instanceof GatewayError && (error.code === 404 || error.code === -32003))
        || (error instanceof DaemonIpcError && error.code === -32003)
      ) {
        void reconcileGatewayProjectionMembers().catch(() => undefined);
      }
      throw error;
    }
    try {
      const { getConversationStore, deleteConversation } = await import("@server/conversation/store");
      await deleteConversation(await getConversationStore(), `dm:${id}`);
    } catch {
      /* daemon purge already done; the console-store purge is best-effort */
    }
    return ok(result);
  }
  if (boolParam(req.query.evict)) {
    return ok(
      await commands.submit(
        COMMAND_KINDS.adminEvict,
        target,
        req.caller,
      ),
    );
  }
  const kill = boolParam(req.query.kill) ?? false;
  return ok(
    await commands.submit(
      COMMAND_KINDS.adminRemove,
      { ...target, kill },
      req.caller,
    ),
  );
};

export const postAgentTier: Handler = async ({ deps, params, ...rest }) => {
  const { tier } = parseBody({ deps, params, ...rest }, grantTierSchema);
  const target = agentCommandTarget(params.id!);
  return ok(
    await requireCommands(deps).submit(
      COMMAND_KINDS.adminGrantTier,
      { ...target, tier },
      rest.req.caller,
    ),
  );
};

export const postAgentAccess: Handler = async ({ deps, params, ...rest }) => {
  const body = parseBody({ deps, params, ...rest }, agentAccessGrantSchema);
  const target = agentCommandTarget(params.id!);
  const principal =
    body.principal.startsWith("a_") ? { principalAgentId: body.principal } : {};
  return ok(
    await requireCommands(deps).submit(
      COMMAND_KINDS.agentGrantAccess,
      { ...target, ...body, ...principal },
      rest.req.caller,
    ),
  );
};

export const deleteAgentAccess: Handler = async ({ deps, params, req }) => {
  const target = agentCommandTarget(params.id!);
  const principal = params.principal!;
  const principalTarget = principal.startsWith("a_") ? { principalAgentId: principal } : {};
  return ok(
    await requireCommands(deps).submit(
      COMMAND_KINDS.agentRevokeAccess,
      {
        ...target,
        principal,
        ...principalTarget,
        project: req.query.project,
      },
      req.caller,
    ),
  );
};

export const postAgentOwner: Handler = async ({ deps, params, ...rest }) => {
  const body = parseBody({ deps, params, ...rest }, agentOwnerTransferSchema);
  const target = agentCommandTarget(params.id!);
  const owner = body.owner.startsWith("a_") ? { ownerAgentId: body.owner } : {};
  return ok(
    await requireCommands(deps).submit(
      COMMAND_KINDS.agentTransferOwner,
      { ...target, ...body, ...owner },
      rest.req.caller,
    ),
  );
};

export const postAgentCredential: Handler = async ({ deps, params, ...rest }) => {
  const body = parseBody({ deps, params, ...rest }, agentCredentialCreateSchema);
  const target = agentCommandTarget(params.id!);
  return ok(
    await requireCommands(deps).submit(
      COMMAND_KINDS.agentCredentialCreate,
      {
        ...target,
        ...body,
        scopes: body.scopes?.length ? body.scopes : ["runtime:register"],
      },
      rest.req.caller,
    ),
    201,
  );
};

export const deleteAgentCredential: Handler = async ({ deps, params, req }) =>
  ok(
    await requireCommands(deps).submit(
      COMMAND_KINDS.agentCredentialRevoke,
      { credentialId: params.credentialId! },
      req.caller,
    ),
  );

// --- threads ---

export const postThread: Handler = async ({ deps, ...rest }) => {
  const body = parseBody({ deps, ...rest }, createThreadSchema);
  const peerBus = deps.peerBus?.() ?? gatewayPeerBusBridge();
  const remoteMembers: ResolvedRemoteMember[] = [];
  let normalizedMembers = body.members;
  if (peerBus && body.members && body.members.length > 0) {
    try {
      const resolvedList: string[] = [];
      for (const member of body.members) {
        const remote = await peerBus.resolveRemoteMember(member);
        if (remote) {
          if (!remote.linkExists) {
            return fail(404, `unknown peer node: ${remote.node}`, "not_found");
          }
          peerBus.assertPeerReachable(remote.node);
          remoteMembers.push(remote);
          resolvedList.push(remote.qualifiedName);
        } else {
          resolvedList.push(member);
        }
      }
      normalizedMembers = resolvedList;
    } catch (error) {
      if (error instanceof PeerLinkError) {
        return fail(error.status, error.message, error.code);
      }
      throw error;
    }
  }
  const result = await requireCommands(deps).submit<null>(
    COMMAND_KINDS.threadCreate,
    normalizedMembers ? { ...body, members: normalizedMembers } : body,
    rest.req.caller,
  );
  if (peerBus && remoteMembers.length > 0) {
    const synced: typeof remoteMembers = [];
    try {
      for (const remote of remoteMembers) {
        await peerBus.syncRemoteThreadMember("add", body.name, remote, rest.req.caller?.name);
        synced.push(remote);
      }
    } catch (error) {
      // Remove unsynced remote members locally so origin membership does not silently diverge.
      for (const remote of remoteMembers) {
        if (!synced.includes(remote)) {
          await requireCommands(deps)
            .submit<null>(
              COMMAND_KINDS.threadRemoveMember,
              { name: body.name, member: remote.qualifiedName },
              rest.req.caller,
            )
            .catch(() => undefined);
        }
      }
      if (error instanceof PeerLinkError) {
        return fail(error.status, error.message, error.code);
      }
      throw error;
    }
  }
  return ok(result, 201);
};

export const postThreadJoin: Handler = async ({ deps, params, req }) =>
  ok(
    await requireCommands(deps).submit<null>(
      COMMAND_KINDS.threadJoin,
      { name: params.name! },
      req.caller,
    ),
  );

export const postThreadLeave: Handler = async ({ deps, params, req }) =>
  ok(
    await requireCommands(deps).submit<null>(
      COMMAND_KINDS.threadLeave,
      { name: params.name! },
      req.caller,
    ),
  );

export const postThreadArchive: Handler = async ({ deps, params, req }) =>
  ok(
    await requireCommands(deps).submit<null>(
      COMMAND_KINDS.threadArchive,
      { name: params.name! },
      req.caller,
    ),
  );

const EXPECTED_THREAD_ID_RE = /^[\x21-\x7e]{1,128}$/;

export const deleteThread: Handler = async ({ deps, params, req }) => {
  const hasExpectedThreadId = Object.prototype.hasOwnProperty.call(
    req.query,
    "expectedThreadId",
  );
  let expectedThreadId: string | undefined;
  if (hasExpectedThreadId) {
    const raw = req.query.expectedThreadId;
    if (typeof raw !== "string" || !EXPECTED_THREAD_ID_RE.test(raw)) {
      return fail(400, "invalid expectedThreadId");
    }
    expectedThreadId = raw;
  }
  return ok(
    await requireCommands(deps).submit<null>(
      COMMAND_KINDS.threadDelete,
      expectedThreadId === undefined
        ? { name: params.name! }
        : { name: params.name!, expectedThreadId },
      req.caller,
    ),
  );
};

export const patchThread: Handler = async ({ deps, params, ...rest }) => {
  const { name: newName } = parseBody({ deps, params, ...rest }, renameThreadSchema);
  return ok(
    await requireCommands(deps).submit(
      COMMAND_KINDS.threadRename,
      { name: params.name!, newName },
      rest.req.caller,
    ),
  );
};

export const getThreadMembers: Handler = async ({ deps, params }) => {
  const row = deps.canonicalDb
    ? await canonicalThreadMembers(await deps.canonicalDb(), params.name!)
    : await threadMembersFor(await deps.db(), { thread: params.name! });
  return row ? ok(row) : fail(404, `thread not found: ${params.name!}`);
};

export const getThreadHeader: Handler = async ({ deps, params }) => {
  const row = deps.canonicalDb
    ? await canonicalThreadHeader(await deps.canonicalDb(), params.name!)
    : await threadHeader(await deps.db(), { thread: params.name! });
  return row ? ok(row) : fail(404, `thread not found: ${params.name!}`);
};

export const postThreadMember: Handler = async ({ deps, params, ...rest }) => {
  const { member } = parseBody({ deps, params, ...rest }, addThreadMemberSchema);
  const peerBus = deps.peerBus?.() ?? gatewayPeerBusBridge();
  if (peerBus) {
    try {
      const remote = await peerBus.resolveRemoteMember(member);
      if (remote) {
        if (!remote.linkExists) {
          return fail(404, `unknown peer node: ${remote.node}`, "not_found");
        }
        peerBus.assertPeerReachable(remote.node);
        // Check prior local membership so compensation only undoes a change this request actually
        // made; never turn a DB read failure into assumed absence.
        const beforeThread = deps.canonicalDb
          ? await canonicalThreadMembers(await deps.canonicalDb(), params.name!).catch(() => null)
          : null;
        const alreadyMember = beforeThread ? beforeThread.members.includes(remote.qualifiedName) : null;
        // Authorize and durably admit local membership FIRST before triggering remote side effects.
        const admitted = await requireCommands(deps).submit<null>(
          COMMAND_KINDS.threadAddMember,
          { name: params.name!, member: remote.qualifiedName },
          rest.req.caller,
        );
        try {
          await peerBus.syncRemoteThreadMember("add", params.name!, remote, rest.req.caller?.name);
        } catch (syncError) {
          if (alreadyMember === false) {
            // Compensate locally ONLY when prior membership was positively observed as absent.
            await requireCommands(deps)
              .submit<null>(
                COMMAND_KINDS.threadRemoveMember,
                { name: params.name!, member: remote.qualifiedName },
                rest.req.caller,
              )
              .catch(() => undefined);
          }
          throw syncError;
        }
        return ok(admitted, 201);
      }
    } catch (error) {
      if (error instanceof PeerLinkError) {
        return fail(error.status, error.message, error.code);
      }
      throw error;
    }
  }
  return ok(
    await requireCommands(deps).submit<null>(
      COMMAND_KINDS.threadAddMember,
      { name: params.name!, member },
      rest.req.caller,
    ),
    201,
  );
};

export const deleteThreadMember: Handler = async ({ deps, params, req }) => {
  const peerBus = deps.peerBus?.() ?? gatewayPeerBusBridge();
  if (peerBus) {
    try {
      const remote = await peerBus.resolveRemoteMember(params.member!);
      if (remote) {
        if (remote.linkExists && (await peerBus.isThreadSharedWithPeer(params.name!, remote.node))) {
          peerBus.assertPeerReachable(remote.node);
        }
        // Check prior local membership so compensation only restores a member this request
        // positively removed; never turn a DB read failure into assumed membership.
        const beforeThread = deps.canonicalDb
          ? await canonicalThreadMembers(await deps.canonicalDb(), params.name!).catch(() => null)
          : null;
        const wasMember = beforeThread ? beforeThread.members.includes(remote.qualifiedName) : null;
        // Authorize and durably admit local removal FIRST before triggering remote side effects.
        const removed = await requireCommands(deps).submit<null>(
          COMMAND_KINDS.threadRemoveMember,
          { name: params.name!, member: remote.qualifiedName },
          req.caller,
        );
        try {
          await peerBus.syncRemoteThreadMember("remove", params.name!, remote, req.caller?.name);
        } catch (syncError) {
          if (wasMember === true) {
            // Compensate locally ONLY when prior membership was positively observed as present.
            await requireCommands(deps)
              .submit<null>(
                COMMAND_KINDS.threadAddMember,
                { name: params.name!, member: remote.qualifiedName },
                req.caller,
              )
              .catch(() => undefined);
          }
          throw syncError;
        }
        return ok(removed);
      }
    } catch (error) {
      if (error instanceof PeerLinkError) {
        return fail(error.status, error.message, error.code);
      }
      throw error;
    }
  }
  return ok(
    await requireCommands(deps).submit<null>(
      COMMAND_KINDS.threadRemoveMember,
      { name: params.name!, member: params.member! },
      req.caller,
    ),
  );
};

// --- topics / pubsub ---

export const postTopicSubscribe: Handler = async ({ deps, params, ...rest }) => {
  const { group } = parseBody({ deps, params, ...rest }, subscribeSchema);
  return ok(
    await requireCommands(deps).submit(
      COMMAND_KINDS.topicSubscribe,
      { topic: params.name!, group },
      rest.req.caller,
    ),
  );
};

export const postTopicUnsubscribe: Handler = async ({ deps, params, req }) =>
  ok(
    await requireCommands(deps).submit(
      COMMAND_KINDS.topicUnsubscribe,
      { topic: params.name! },
      req.caller,
    ),
  );

// --- presence / lifecycle ---

export const postStatus: Handler = async ({ deps, ...rest }) => {
  const body = parseBody({ deps, ...rest }, statusSchema);
  return ok(
    await requireCommands(deps).submit(
      COMMAND_KINDS.presenceStatus,
      body,
      rest.req.caller,
    ),
  );
};

export const postHeartbeat: Handler = async ({ deps, req }) =>
  // HeartbeatRequest is an empty body; the registry expects the empty object.
  ok(
    await requireCommands(deps).submit(
      COMMAND_KINDS.presenceHeartbeat,
      {},
      req.caller,
    ),
  );

// --- inbox (consume / ack) ---

export const postConsume: Handler = async ({ deps, ...rest }) => {
  const body = parseBody({ deps, ...rest }, consumeSchema);
  return ok(
    await requireCommands(deps).submit(
      COMMAND_KINDS.inboxConsume,
      body,
      rest.req.caller,
    ),
  );
};

export const postAck: Handler = async ({ deps, ...rest }) => {
  const body = parseBody({ deps, ...rest }, ackSchema);
  return ok(
    await requireCommands(deps).submit(
      COMMAND_KINDS.inboxAck,
      body,
      rest.req.caller,
    ),
  );
};

export const postAckThreads: Handler = async ({ deps, ...rest }) => {
  const body = parseBody({ deps, ...rest }, ackThreadsSchema);
  return ok(
    await requireCommands(deps).submit(
      COMMAND_KINDS.inboxAckThreads,
      body,
      rest.req.caller,
    ),
  );
};

// --- registration ---

export const postRegister: Handler = async ({ deps, ...rest }) => {
  const body = parseBody({ deps, ...rest }, registerSchema);
  return ok(
    await requireCommands(deps).submit(
      COMMAND_KINDS.identityRegister,
      body,
      rest.req.caller,
    ),
    201,
  );
};

export const postRename: Handler = async ({ deps, ...rest }) => {
  const body = parseBody({ deps, ...rest }, renameSchema);
  return ok(
    await requireCommands(deps).submit(
      COMMAND_KINDS.identityRename,
      body,
      rest.req.caller,
    ),
  );
};

// --- routing rules (standing rule) ---

export const postRoutingRule: Handler = async ({ deps, ...rest }) => {
  parseBody({ deps, ...rest }, routeRuleSchema);
  return fail(
    501,
    "standing routing rules are not wired to command ingress yet",
    "not_implemented",
  );
};

// --- admin (channel / route / monitor) ---

export const postAdminChannel: Handler = async ({ deps, ...rest }) => {
  const body = parseBody({ deps, ...rest }, channelSchema);
  return ok(
    await requireCommands(deps).submit(
      COMMAND_KINDS.adminChannel,
      body,
      rest.req.caller,
    ),
  );
};

export const postAdminRoute: Handler = async ({ deps, ...rest }) => {
  const body = parseBody({ deps, ...rest }, routeForwardSchema);
  return ok(
    await requireCommands(deps).submit(
      COMMAND_KINDS.adminRoute,
      body,
      rest.req.caller,
    ),
  );
};

export const postAdminMonitor: Handler = async ({ deps, ...rest }) => {
  const body = parseBody({ deps, ...rest }, monitorSchema);
  return ok(
    await requireCommands(deps).submit(
      COMMAND_KINDS.adminMonitor,
      body,
      rest.req.caller,
    ),
  );
};

export const postTransportSecret: Handler = async ({ deps, ...rest }) => {
  if (!deps.canonicalDb) throw new GatewayError(503, "canonical Gateway store is unavailable");
  const body = parseBody({ deps, ...rest }, transportSecretSchema);
  return ok(await setTransportSecret(await deps.canonicalDb(), body.key, body.value));
};

export const deleteTransportSecret: Handler = async ({ deps, params }) => {
  if (!deps.canonicalDb) throw new GatewayError(503, "canonical Gateway store is unavailable");
  return ok(await removeTransportSecret(await deps.canonicalDb(), params.key ?? ""));
};

function mapDaemonQueryError(err: unknown): GatewayError {
  if (err instanceof GatewayError) return err;
  const code =
    typeof err === "object" &&
    err !== null &&
    "code" in err &&
    typeof (err as { code?: unknown }).code === "number"
      ? (err as { code: number }).code
      : 503;
  const message = err instanceof Error ? err.message : "daemon query failed";
  return new GatewayError(code, message);
}

export const getAdminAgentMemory: Handler = async ({ deps }) => {
  if (!deps.daemonQuery) {
    throw new GatewayError(503, "daemon IPC query is unavailable");
  }
  try {
    return ok(await deps.daemonQuery("local.settings.agentMemory.get", {}));
  } catch (err) {
    throw mapDaemonQueryError(err);
  }
};

export const putAdminAgentMemory: Handler = async ({ deps, ...rest }) => {
  if (!deps.daemonQuery) {
    throw new GatewayError(503, "daemon IPC query is unavailable");
  }
  const body = parseBody({ deps, ...rest }, agentMemorySettingsSchema);
  try {
    return ok(await deps.daemonQuery("local.settings.agentMemory.set", body));
  } catch (err) {
    throw mapDaemonQueryError(err);
  }
};

// --- notification source management ---

export const getSources: Handler = async ({ deps }) =>
  ok(deps.sourceRegistry
    ? await deps.sourceRegistry.list()
    : await listSources(await deps.db()));

export const postSource: Handler = async ({ deps, ...rest }) => {
  const body = parseBody({ deps, ...rest }, sourceRegisterSchema);
  return ok(
    await requireCommands(deps).submit(
      COMMAND_KINDS.sourceRegister,
      body,
      rest.req.caller,
    ),
    201,
  );
};

export const getSource: Handler = async ({ deps, params }) => {
  const source = deps.sourceRegistry
    ? await deps.sourceRegistry.show(params.name!)
    : await sourceByName(await deps.db(), params.name!);
  return source ? ok(source) : fail(404, `source not found: ${params.name!}`);
};

export const postSourceEnable: Handler = async ({ deps, params, req }) =>
  ok(
    await requireCommands(deps).submit(
      COMMAND_KINDS.sourceEnable,
      { name: params.name! },
      req.caller,
    ),
  );

export const postSourceDisable: Handler = async ({ deps, params, req }) =>
  ok(
    await requireCommands(deps).submit(
      COMMAND_KINDS.sourceDisable,
      { name: params.name! },
      req.caller,
    ),
  );

export const postSourceRotate: Handler = async ({ deps, params, req }) =>
  ok(
    await requireCommands(deps).submit(
      COMMAND_KINDS.sourceRotate,
      { name: params.name! },
      req.caller,
    ),
  );

export const deleteSource: Handler = async ({ deps, params, req }) =>
  ok(
    await requireCommands(deps).submit(
      COMMAND_KINDS.sourceRemove,
      { name: params.name! },
      req.caller,
    ),
  );

// --- notification sources (signed push) ---

/**
 * POST /sources/:name/push
 *
 * Authenticated push from an external source. The gateway (not the daemon) owns
 * HMAC verification: it reads the source's plaintext token from the daemon-owned
 * store projection, then verifies the producer's signature itself. Only on a
 * valid, fresh signature does it enqueue a `source.push` command intent.
 *
 * Wire contract (producer does):
 *   raw = json.dumps({summary, body, meta})
 *   sig = hmac_sha256(TOKEN, f"{ts}.{raw}").hexdigest()
 *   POST with X-Nexus-Timestamp: ts, X-Nexus-Signature: sha256=<sig>
 *   Content-Type: application/json, request body = raw
 */
export const postSourcePush: Handler = async ({ deps, params, req }) => {
  const name = params.name!;
  const topic = req.query.topic;
  const tsHeader = req.headers["x-nexus-timestamp"];
  const sigHeader = req.headers["x-nexus-signature"];
  const rawBody = req.rawBody;

  // 1. Freshness check: timestamp must be present, numeric, and within 5 minutes.
  if (!tsHeader || !/^\d+$/.test(tsHeader)) {
    return fail(401, "missing or invalid X-Nexus-Timestamp");
  }
  const ts = parseInt(tsHeader, 10);
  // Public v0.1 uses Unix milliseconds, matching Nexus store/event timestamps. Accept legacy
  // second stamps during the compatibility window, but never rewrite the signed value.
  const timestampMs = ts < 1_000_000_000_000 ? ts * 1000 : ts;
  if (Math.abs(Date.now() - timestampMs) > 300_000) {
    return fail(401, "timestamp out of window (replay rejected)");
  }

  // 2. Fetch the source token from the read store before any signature work.
  const source = deps.sourceRegistry
    ? await deps.sourceRegistry.secret(name)
    : await sourceSecretByName(await deps.db(), name);
  if (!source) return fail(404, "source not found");
  if (!source.enabled) return fail(403, "source disabled");
  const token = source.token;

  // 3. HMAC verification (gateway-side; constant-time compare).
  if (!sigHeader || !rawBody) {
    return fail(401, "missing signature or body");
  }
  const expected = "sha256=" + createHmac("sha256", token).update(`${ts}.${rawBody}`).digest("hex");
  // timingSafeEqual requires equal-length Buffers; mismatched length is also a failure.
  const eBuf = Buffer.from(expected, "utf8");
  const sBuf = Buffer.from(sigHeader, "utf8");
  const signatureOk = eBuf.length === sBuf.length && timingSafeEqual(eBuf, sBuf);
  if (!signatureOk) {
    return fail(401, "invalid signature");
  }

  // 4. Parse + validate the raw body with Zod (after signature is confirmed valid).
  let parsed: { summary?: string; body: string; meta?: unknown };
  try {
    const jsonBody = JSON.parse(rawBody) as unknown;
    const result = sourcePushSchema.safeParse(jsonBody);
    if (!result.success) {
      return fail(400, "invalid push body");
    }
    parsed = result.data;
  } catch {
    return fail(400, "push body is not valid JSON");
  }

  // 5. Enqueue the daemon source.push command.
  return ok(
    await requireCommands(deps).submit(
      COMMAND_KINDS.sourcePush,
      {
        source: name,
        topic: topic || undefined,
        summary: parsed.summary,
        body: parsed.body,
        meta: parsed.meta,
      },
      sourcePushCaller(name),
      {
        idempotencyKey: `source-push:${name}:${tsHeader}:${sigHeader}`,
      },
    ),
    201,
  );
};

function sourcePushCaller(name: string): GatewayCallerIdentity {
  return {
    id: `source:${name}`,
    name,
    project: "default",
    kind: Kind.Notification,
    tier: Tier.Agent,
    credentialFacet: "source",
    scopes: ["source:push"],
    sessionId: `source:${name}`,
    runtimeId: `source:${name}`,
  };
}

// --- peer links (two-node Gateway federation) ---

export const getLinks: Handler = async ({ deps }) => {
  const manager = deps.peerLinks?.() ?? gatewayPeerLinkManager();
  if (manager) {
    const links = await manager.listLinks();
    return ok({
      node: manager.localNodeName,
      ownerName: manager.localOwnerName,
      fingerprint: manager.localFingerprint,
      links: links.map((link) => ({
        ...link,
        inUse: manager.getActiveSessionPresence({ node: link.node }),
      })),
    });
  }
  if (!deps.canonicalDb) {
    return fail(503, "Gateway peer link store is unavailable", "service_unavailable");
  }
  const db = await deps.canonicalDb();
  return ok({ links: await listPeerLinks(db) });
};

export const getLinkDetail: Handler = async ({ deps, params }) => {
  const manager = deps.peerLinks?.() ?? gatewayPeerLinkManager();
  if (!manager) {
    return fail(503, "Gateway peer link manager is unavailable", "service_unavailable");
  }
  const node = params.node?.trim().toLowerCase() ?? "";
  if (!node) return fail(400, "peer node name is required", "bad_request");
  const db = deps.canonicalDb ? await deps.canonicalDb() : await deps.db();
  const link = await getPeerLink(db, node);
  if (!link) return fail(404, `peer link not found: ${node}`, "not_found");
  const [grants, sharedThreads, remoteAgents] = await Promise.all([
    manager.listGrants(node),
    listPeerSharedThreads(db, node),
    listProjectedRemoteAgents(db, { node }),
  ]);
  return ok({
    link,
    grants,
    sharedThreads,
    remoteAgents,
    inUse: manager.getActiveSessionPresence({ node }),
  });
};

export const postLinkApprove: Handler = async ({ deps, params }) => {
  const manager = deps.peerLinks?.() ?? gatewayPeerLinkManager();
  if (!manager) {
    return fail(503, "Gateway peer link manager is unavailable", "service_unavailable");
  }
  const node = params.node?.trim().toLowerCase() ?? "";
  if (!node) return fail(400, "peer node name is required", "bad_request");
  try {
    const link = await manager.approveLink(node);
    return ok({ ok: true, link });
  } catch (error) {
    if (error instanceof PeerLinkError) {
      return fail(error.status, error.message, error.code);
    }
    throw error;
  }
};

export const postLinkRefuse: Handler = async ({ deps, params }) => {
  const manager = deps.peerLinks?.() ?? gatewayPeerLinkManager();
  if (!manager) {
    return fail(503, "Gateway peer link manager is unavailable", "service_unavailable");
  }
  const node = params.node?.trim().toLowerCase() ?? "";
  if (!node) return fail(400, "peer node name is required", "bad_request");
  try {
    const link = await manager.refuseLink(node);
    return ok({ ok: true, link });
  } catch (error) {
    if (error instanceof PeerLinkError) {
      return fail(error.status, error.message, error.code);
    }
    throw error;
  }
};

export const postPeerInvitePreview: Handler = async ({ deps, ...rest }) => {
  const body = parseBody({ deps, ...rest }, peerInviteInspectSchema);
  const manager = deps.peerLinks?.() ?? gatewayPeerLinkManager();
  if (!manager) {
    return fail(503, "Gateway peer link manager is unavailable", "service_unavailable");
  }
  const inspected = await manager.inspectInviteToken(body.token);
  if (inspected.status === "invalid") {
    return fail(400, "peer invite is invalid", "invite_malformed");
  }
  return ok(inspected);
};

export const postLinkAcceptPreview: Handler = async ({ deps, ...rest }) => {
  const body = parseBody({ deps, ...rest }, peerInvitePreviewSchema);
  const manager = deps.peerLinks?.() ?? gatewayPeerLinkManager();
  if (!manager) {
    return fail(503, "Gateway peer link manager is unavailable", "service_unavailable");
  }
  try {
    const preview = await manager.previewInvite(body);
    return ok(preview);
  } catch (error) {
    if (error instanceof PeerLinkError) {
      return fail(error.status, error.message, error.code);
    }
    throw error;
  }
};

export const postLink: Handler = async ({ deps, ...rest }) => {
  const body = parseBody({ deps, ...rest }, peerLinkUpsertSchema);
  const manager = deps.peerLinks?.() ?? gatewayPeerLinkManager();
  if (!manager) {
    return fail(503, "Gateway peer link manager is unavailable", "service_unavailable");
  }
  try {
    const mode = body.mode ?? "owner";
    if (body.url) {
      const result = await manager.addOutboundLink(body.node, body.url, body.token!, mode);
      return ok({ ...result, localNode: manager.localNodeName }, 201);
    }
    const result = await manager.createInboundLink(body.node, body.token, mode);
    return ok({ ...result, localNode: manager.localNodeName }, 201);
  } catch (error) {
    if (error instanceof PeerLinkError) {
      return fail(error.status, error.message, error.code);
    }
    throw error;
  }
};

export const getLinkInvites: Handler = async ({ deps }) => {
  const manager = deps.peerLinks?.() ?? gatewayPeerLinkManager();
  if (!manager) {
    return fail(503, "Gateway peer link manager is unavailable", "service_unavailable");
  }
  return ok({ node: manager.localNodeName, invites: await manager.listInvites() });
};

export const postLinkInvite: Handler = async ({ deps, ...rest }) => {
  const body = parseBody({ deps, ...rest }, peerInviteCreateSchema);
  const manager = deps.peerLinks?.() ?? gatewayPeerLinkManager();
  if (!manager) {
    return fail(503, "Gateway peer link manager is unavailable", "service_unavailable");
  }
  try {
    const result = await manager.createInvite({
      ...body,
      ownerName: body.ownerName,
    });
    return ok({ ...result, localNode: manager.localNodeName }, 201);
  } catch (error) {
    if (error instanceof PeerLinkError) {
      return fail(error.status, error.message, error.code);
    }
    throw error;
  }
};

export const deleteLinkInvite: Handler = async ({ deps, params }) => {
  const manager = deps.peerLinks?.() ?? gatewayPeerLinkManager();
  if (!manager) {
    return fail(503, "Gateway peer link manager is unavailable", "service_unavailable");
  }
  const inviteId = params.inviteId?.trim() ?? "";
  if (!inviteId) return fail(400, "inviteId is required", "bad_request");
  const revoked = await manager.revokeInvite(inviteId);
  if (!revoked) return fail(404, `peer invite not found or already used: ${inviteId}`, "not_found");
  return ok({ ok: true, inviteId });
};

export const postLinkAccept: Handler = async ({ deps, ...rest }) => {
  const body = parseBody({ deps, ...rest }, peerInviteAcceptSchema);
  const manager = deps.peerLinks?.() ?? gatewayPeerLinkManager();
  if (!manager) {
    return fail(503, "Gateway peer link manager is unavailable", "service_unavailable");
  }
  try {
    const result = await manager.acceptInvite(body);
    return ok({ ...result, localNode: manager.localNodeName }, 201);
  } catch (error) {
    if (error instanceof PeerLinkError) {
      return fail(error.status, error.message, error.code);
    }
    throw error;
  }
};

export const getLinkGrants: Handler = async ({ deps, params }) => {
  const manager = deps.peerLinks?.() ?? gatewayPeerLinkManager();
  if (!manager) {
    return fail(503, "Gateway peer link manager is unavailable", "service_unavailable");
  }
  const node = params.node?.trim().toLowerCase() ?? "";
  if (!node) return fail(400, "peer node name is required", "bad_request");
  return ok({ node, grants: await manager.listGrants(node) });
};

export const postLinkGrant: Handler = async ({ deps, params, ...rest }) => {
  const body = parseBody({ deps, params, ...rest }, peerGrantUpsertSchema);
  const manager = deps.peerLinks?.() ?? gatewayPeerLinkManager();
  if (!manager) {
    return fail(503, "Gateway peer link manager is unavailable", "service_unavailable");
  }
  const node = params.node?.trim().toLowerCase() ?? "";
  try {
    const grant = await manager.grantPeerAccess(node, body.subjectKind, body.subjectId, body.capabilities);
    return ok({ grant }, 201);
  } catch (error) {
    if (error instanceof PeerLinkError) {
      return fail(error.status, error.message, error.code);
    }
    throw error;
  }
};

export const deleteLinkGrant: Handler = async ({ deps, params }) => {
  const manager = deps.peerLinks?.() ?? gatewayPeerLinkManager();
  if (!manager) {
    return fail(503, "Gateway peer link manager is unavailable", "service_unavailable");
  }
  const node = params.node?.trim().toLowerCase() ?? "";
  const subjectKind = params.subjectKind === "thread" ? "thread" : params.subjectKind === "agent" ? "agent" : null;
  const subjectId = params.subjectId?.trim() ?? "";
  if (!node || !subjectKind || !subjectId) {
    return fail(400, "node, subjectKind (agent|thread), and subjectId are required", "bad_request");
  }
  const revoked = await manager.revokePeerAccess(node, subjectKind, subjectId);
  if (!revoked) return fail(404, `peer grant not found: ${node}/${subjectKind}/${subjectId}`, "not_found");
  return ok({ ok: true, node, subjectKind, subjectId });
};

export const deleteLinkGrantsAll: Handler = async ({ deps, params }) => {
  const manager = deps.peerLinks?.() ?? gatewayPeerLinkManager();
  if (!manager) {
    return fail(503, "Gateway peer link manager is unavailable", "service_unavailable");
  }
  const node = params.node?.trim().toLowerCase() ?? "";
  if (!node) return fail(400, "peer node name is required", "bad_request");
  try {
    const revokedCount = await manager.revokeAllPeerAccess(node);
    return ok({ ok: true, node, revokedCount });
  } catch (error) {
    if (error instanceof PeerLinkError) {
      return fail(error.status, error.message, error.code);
    }
    throw error;
  }
};

export const getSessionPresence: Handler = async ({ deps, params, req }) => {
  const manager = deps.peerLinks?.() ?? gatewayPeerLinkManager();
  const sessionId = params.id?.trim() ?? "";
  const agentId = req.query.agentId?.trim() || undefined;
  if (!sessionId) return fail(400, "sessionId is required", "bad_request");
  if (!manager) {
    return ok({ sessionId, inUse: [], lastPrompter: null });
  }
  const inUse = manager.getActiveSessionPresence({ sessionId, ...(agentId ? { agentId } : {}) });
  const lastPrompter = agentId ? manager.getLastPrompter(agentId, sessionId) ?? null : null;
  return ok({ sessionId, inUse, lastPrompter });
};

export const getSessionHitlStatus: Handler = async ({ deps, params, req }) => {
  const manager = deps.peerLinks?.() ?? gatewayPeerLinkManager();
  const sessionId = params.id?.trim() ?? "";
  const agentId = req.query.agentId?.trim() || undefined;
  const hasNodeParam = Object.prototype.hasOwnProperty.call(req.query, "node");
  const node = hasNodeParam ? (req.query.node ?? "") : undefined;
  if (!sessionId) return fail(400, "sessionId is required", "bad_request");
  const db = deps.canonicalDb ? await deps.canonicalDb() : undefined;
  if (hasNodeParam && (!db || !manager)) {
    return fail(503, "remote session directory is unavailable", "service_unavailable");
  }
  if (hasNodeParam && !isValidNodeName((node ?? "").trim().toLowerCase())) {
    return fail(400, "invalid node parameter", "bad_request");
  }
  if (manager && db) {
    const resolved = await resolveRemoteSessionTarget(db, { sessionId, agentId, node });
    if (resolved && "notFound" in resolved) {
      return fail(404, resolved.notFound, "not_found");
    }
    if (resolved && "target" in resolved) {
      const authz = authorizeOriginRemoteSessionCaller(
        req.caller,
        manager.localNodeName,
        "session.read",
      );
      if (!authz.ok) {
        return fail(authz.status, authz.message, authz.code);
      }
      const res = await proxyRemoteSessionHitlStatus(manager, resolved.target, authz.peerCaller);
      const body = await res.json().catch(() => null);
      if (!res.ok) {
        const err = (body as { error?: { code?: string; message?: string } } | null)?.error;
        return fail(res.status, err?.message ?? "remote hitl status failed", err?.code ?? "peer_error");
      }
      return ok(body);
    }
  }
  if (!db) {
    return fail(503, "agent directory is unavailable", "service_unavailable");
  }
  if (!req.caller) {
    return fail(401, "not logged in", "unauthorized");
  }
  const target = await canonicalAgentSessionTarget(db, {
    sessionId,
    ...(agentId ? { agentId, exact: true } : {}),
  }).catch(() => undefined);
  if (!target?.sessionId || target.sessionId !== sessionId) {
    return fail(404, "agent session not found", "not_found");
  }
  const grants = await canonicalAgentAccessGrantsByAgentId(db, target.owner.agentId).catch(() => []);
  const permitted = boundAcpGrants(grants, req.caller, false);
  if (!canObserveAgentSession(target.owner, req.caller, permitted)) {
    return fail(403, "agent session access required", "forbidden");
  }
  const observedRuntimeId = await canonicalSessionRuntimeId(
    db,
    target.owner.agentId,
    sessionId,
  ).catch(() => undefined);
  const runtimeId = observedRuntimeId ?? target.runtimeId ?? sessionId;
  const hookDecisions = deps.hookDecisions;
  if (!hookDecisions) {
    return fail(503, "hook decisions service is unavailable", "hitl_status_unavailable");
  }
  let listed: Array<Record<string, unknown>>;
  try {
    const raw = await hookDecisions.list(sessionId);
    if (!Array.isArray(raw)) {
      return fail(503, "hook decisions returned invalid payload", "hitl_status_unavailable");
    }
    listed = raw as Array<Record<string, unknown>>;
  } catch (error) {
    return fail(
      503,
      error instanceof Error ? error.message : "hook decisions service is unavailable",
      "hitl_status_unavailable",
    );
  }
  const pendingCount = listed.filter((item) => {
    if (!item || typeof item !== "object") return false;
    const rec = item as Record<string, unknown>;
    if (rec.sessionId !== sessionId) return false;
    if (rec.runtimeId !== runtimeId) return false;
    if (rec.agentId !== undefined && rec.agentId !== target.owner.agentId) return false;
    return true;
  }).length;
  return ok({
    state: pendingCount > 0 ? "waiting_on_owner" : "idle",
    ownerName: manager?.localOwnerName ?? "operator",
    pendingCount,
    updatedAt: Date.now(),
  });
};

export const deleteLink: Handler = async ({ deps, params }) => {
  const manager = deps.peerLinks?.() ?? gatewayPeerLinkManager();
  if (!manager) {
    return fail(503, "Gateway peer link manager is unavailable", "service_unavailable");
  }
  const node = params.node?.trim().toLowerCase() ?? "";
  if (!node) return fail(400, "peer node name is required", "bad_request");
  const removed = await manager.removeLink(node);
  if (!removed) return fail(404, `peer link not found: ${node}`, "not_found");
  return ok({ ok: true, node });
};

export const getLinkThreads: Handler = async ({ deps, params }) => {
  const peerBus = deps.peerBus?.() ?? gatewayPeerBusBridge();
  if (!peerBus) {
    return fail(503, "Gateway peer bus bridge is unavailable", "service_unavailable");
  }
  try {
    return ok(await peerBus.listSharedThreads(params.node ?? ""));
  } catch (error) {
    if (error instanceof PeerLinkError) {
      return fail(error.status, error.message, error.code);
    }
    throw error;
  }
};

export const postLinkThread: Handler = async ({ deps, params, ...rest }) => {
  const { thread } = parseBody({ deps, params, ...rest }, peerSharedThreadSchema);
  const peerBus = deps.peerBus?.() ?? gatewayPeerBusBridge();
  if (!peerBus) {
    return fail(503, "Gateway peer bus bridge is unavailable", "service_unavailable");
  }
  try {
    return ok(await peerBus.shareThread(params.node ?? "", thread, rest.req.caller?.name), 201);
  } catch (error) {
    if (error instanceof PeerLinkError) {
      return fail(error.status, error.message, error.code);
    }
    throw error;
  }
};

export const deleteLinkThread: Handler = async ({ deps, params }) => {
  const peerBus = deps.peerBus?.() ?? gatewayPeerBusBridge();
  if (!peerBus) {
    return fail(503, "Gateway peer bus bridge is unavailable", "service_unavailable");
  }
  try {
    return ok(await peerBus.unshareThread(params.node ?? "", params.thread ?? ""));
  } catch (error) {
    if (error instanceof PeerLinkError) {
      return fail(error.status, error.message, error.code);
    }
    throw error;
  }
};

// --- peer relay (opt-in byte-splice relay for NATed peer links) ---

export const postRelayMember: Handler = async ({ deps, ...rest }) => {
  const body = parseBody({ deps, ...rest }, peerRelayMemberCreateSchema);
  const relay = deps.peerRelay?.() ?? gatewayPeerRelay();
  if (relay) {
    return ok(await relay.createMember(body.label), 201);
  }
  if (!deps.canonicalDb) {
    return fail(503, "Gateway peer relay store is unavailable", "service_unavailable");
  }
  const db = await deps.canonicalDb();
  return ok(await createPeerRelayMember(db, { label: body.label, now: deps.now?.() }), 201);
};

export const getRelayMembers: Handler = async ({ deps }) => {
  const relay = deps.peerRelay?.() ?? gatewayPeerRelay();
  if (relay) {
    return ok({ members: await relay.listMembers() });
  }
  if (!deps.canonicalDb) {
    return fail(503, "Gateway peer relay store is unavailable", "service_unavailable");
  }
  const db = await deps.canonicalDb();
  return ok({ members: await listPeerRelayMembers(db) });
};

export const deleteRelayMember: Handler = async ({ deps, params }) => {
  const memberId = params.id?.trim() ?? "";
  if (!memberId) return fail(400, "relay member id is required", "bad_request");
  const relay = deps.peerRelay?.() ?? gatewayPeerRelay();
  let member;
  if (relay) {
    member = await relay.revokeMember(memberId);
  } else if (deps.canonicalDb) {
    const db = await deps.canonicalDb();
    member = await revokePeerRelayMember(db, memberId, deps.now?.());
  } else {
    return fail(503, "Gateway peer relay store is unavailable", "service_unavailable");
  }
  if (!member) {
    return fail(404, `relay member not found: ${memberId}`, "not_found");
  }
  return ok({ ok: true, member });
};

export const getRelayStatus: Handler = async ({ deps }) => {
  const relay = deps.peerRelay?.() ?? gatewayPeerRelay();
  return ok(relay ? relay.getStats() : emptyPeerRelayStats(false));
};
