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
import { createHmac, randomBytes, timingSafeEqual } from "node:crypto";
import type { RecoverRequest, RecoverySnapshot } from "@shared/types";
import { gatewayPushEvents } from "@server/agui/pushEventsBus.mjs";
import type { Client } from "@libsql/client";
import { boundAcpGrants } from "@server/acp/authority";
import { isLocalOperatorCaller } from "@server/auth/webAuthMode";
import { isPrivilegedAgent } from "@server/permissions/authorize";
import { isDeviceResourceAllowed, isOwnerPasskeyCaller } from "@server/devices/auth";
import {
  defaultAdminMemoryTracker,
  type AgentMemorySettingsLike,
  type MemoryAgentState,
  type MemoryRosterEntry,
} from "./adminMemoryUsage";
import {
  parseActivityBucketSize,
  querySingleAgentActivityHistory,
  resolveCanonicalAgentId,
} from "./agentActivityHistory";
import {
  parseProxyActivityBucket,
  queryAdminProxyActivity,
  resolveEffectiveProxyPolicy,
} from "./adminProxy";
import {
  markNotificationsRead,
  matchesDeviceNotificationScope,
  queryNotificationFeed,
  resolveDeviceNotificationScope,
  type NotificationFeedKind,
} from "@server/read/notificationsFeed";
import {
  extractPeerStamp,
  type PeerDmRouteWitness,
  type PeerMessageStamp,
  type ResolvedRemoteMember,
} from "@server/peer/busBridge";
import { PeerLinkError, resolveLocalNodeName } from "@server/peer/manager";
import { isValidNodeName, parseQualifiedRemoteAddress } from "@server/peer/protocol";
import { emptyPeerRelayStats } from "@server/peer/relay";
import { reachesLinkedThread, sendTargetForRoute } from "./identities";
import { gatewayPeerBusBridge, gatewayPeerLinkManager, gatewayPeerRelay } from "@server/peer/registry";
import { gatewayTunnelRelay } from "@server/remote/registry";
import { emptyTunnelRelayStats } from "@server/remote/tunnelRelay";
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
import type { ApiDeps, ApiResponse, GatewayCallerIdentity, Handler, HandlerCtx } from "./http";
import { extractPreconditionDetails, ok, fail, parseBody, GatewayError, ValidationError } from "./http";
import {
  McpHubUnavailableError,
  hubIdentityFor,
  hubOriginFor,
  mcpHubUnavailableResponse,
  type McpHubClient,
} from "@server/mcp/hubClient";
import { MCP_PROVIDE_SCOPE, principalHasMcpScope, principalHasScope, principalMeetsTier } from "@server/auth/principal";
import {
  AGENT_ACL_AUDIT_METADATA_KEY,
  MCP_ROLE_METADATA_KEY,
  isLocalOperator,
  normalizeRoleId,
  recordMcpDenial,
} from "@server/mcp/acl";
import { extractLegacyGatewayMcpAclGrants } from "@server/mcp/aclMigration";
import { isHubToolName } from "@server/mcp/http";
import { PROVIDER_ID_PATTERN } from "@server/mcp/hubClient";
import {
  notifySchema,
  notifySendSchema,
  routeSendSchema,
  sendSchema,
  spawnSchema,
  agentCredentialCreateSchema,
  applyLaunchConfigSchema,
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
  AGENT_MEMORY_ID_RE,
  agentMemorySettingsSchema,
  agentMemoryAgentOverrideSchema,
  peerLinkUpsertSchema,
  peerLinkModeSchema,
  peerLinkRenameSchema,
  peerLinkVisibilitySchema,
  peerInviteCreateSchema,
  peerInvitePreviewSchema,
  peerInviteInspectSchema,
  peerInviteAcceptSchema,
  peerSharedThreadSchema,
  peerLinkRelayUpdateSchema,
  peerRelayMemberCreateSchema,
  mcpGrantResetSchema,
  mcpGrantSetSchema,
  mcpGrantSetGlobalSchema,
  mcpGrantMigrateAuthoritySchema,
  agentLifecycleSchema,
  agentLifecycleStatusQuerySchema,
  recoverySnapshotSchema,
  lifecycleExactIdSchema,
  systemIdentityEnsureSchema,
  identityPolicyPatchSchema,
  notificationsReadBodySchema,
} from "./schemas";
import {
  issueScriptCredential,
  latestScriptBinding,
  revokeScriptCredentials,
} from "@server/identity/script";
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
import { assertLifecycleOperator, COMMAND_KINDS } from "@server/command/ingress";
import {
  canonicalAgentAccessGrantsByAgentId,
  canonicalDmChangeKeys,
  canonicalDmHistory,
  canonicalOwnerIdentity,
  canonicalAgentRuntimesFor,
  canonicalAgentSessionTarget,
  canonicalAgentShow,
  canonicalDmRecency,
  canonicalHistory,
  canonicalMembers,
  canonicalMetadata,
  canonicalMessageById,
  lookupLocalMessageRowById,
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
} from "@server/read/canonical";
import { longPollCanonicalPage } from "@server/messagePost/longPoll";
import { DaemonIpcError, type ResolvedDaemonReplyTarget } from "@server/daemon/ipc";
import { reconcileGatewayProjectionMembers } from "@server/projection/service";
import { gatewayChangeBus } from "@server/store/changeBus";
import { publishMcpHubChange } from "@server/stream/memberEvents";
import {
  Kind,
  Locality,
  Tier,
  type Ack,
  type NotifySendRequest,
  type RestartRequest,
  type ReviveRequest,
  type RuntimeSubagentSummary,
  type StopRequest,
  type SendRequest,
} from "@shared/types";
import { dottedEntityKind } from "@server/identity/entityKind";
import {
  listTransportSecretKeys,
  removeTransportSecret,
  setTransportSecret,
} from "@server/transport/secrets";
import { canObserveAgentSession } from "../httpApi/agui.observe";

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

async function resolveRawSqlClient(deps: ApiDeps): Promise<{ execute: Client["execute"] } | undefined> {
  if (deps.canonicalDb) {
    return await deps.canonicalDb();
  }
  const readDb = (await deps.db()) as { $client?: { execute?: Client["execute"] } };
  if (readDb?.$client?.execute) {
    return readDb.$client as { execute: Client["execute"] };
  }
  return undefined;
}

async function resolveDeviceAgentId(deps: ApiDeps, agentIdOrName: string): Promise<string | undefined> {
  const client = await resolveRawSqlClient(deps);
  if (!client) return undefined;
  const clean = agentIdOrName.trim();
  if (!clean) return undefined;
  try {
    const res = await client.execute({
      sql: "SELECT agent_id FROM identities_directory_v1 WHERE agent_id = ? OR name = ? LIMIT 1",
      args: [clean, clean],
    });
    const found = res.rows[0]?.agent_id;
    if (typeof found === "string" && found.trim()) return found.trim();
  } catch {
    // Fallback below if identities view is absent in minimal test fixtures.
  }
  return undefined;
}

async function resolveDeviceThreadId(deps: ApiDeps, threadIdOrName: string): Promise<string | undefined> {
  const client = await resolveRawSqlClient(deps);
  if (!client) return undefined;
  const clean = threadIdOrName.trim();
  if (!clean) return undefined;
  try {
    const res = await client.execute({
      sql: "SELECT thread_id FROM core_shared_threads_v1 WHERE (thread_id = ? OR name = ?) AND archived_at IS NULL LIMIT 1",
      args: [clean, clean],
    });
    const found = res.rows[0]?.thread_id;
    if (typeof found === "string" && found.trim()) return found.trim();
  } catch {
    // Fail closed if thread cannot be resolved.
  }
  return undefined;
}

async function resolveDeviceSessionAgentId(deps: ApiDeps, sessionId: string): Promise<string | undefined> {
  const client = await resolveRawSqlClient(deps);
  if (!client) return undefined;
  const clean = sessionId.trim();
  if (!clean) return undefined;
  try {
    const res = await client.execute({
      sql: `SELECT r.agent_id
            FROM core_shared_runtime_status_v1 r
            LEFT JOIN identities_directory_v1 d ON d.agent_id = r.agent_id
            WHERE COALESCE(
                    r.session_id,
                    CASE WHEN lower(COALESCE(r.status, 'stopped')) NOT IN ('stopped', 'offline')
                         THEN d.active_session_id
                         ELSE NULL END
                  ) = ?
               OR r.runtime_id = ?
            LIMIT 1`,
      args: [clean, clean],
    });
    const found = res.rows[0]?.agent_id;
    if (typeof found === "string" && found.trim()) return found.trim();
  } catch {
    // Fail closed if session agent cannot be resolved.
  }
  return undefined;
}

export const getThreads: Handler = async ({ deps, req }) => {
  const rows = deps.canonicalDb
    ? await canonicalThreads(await deps.canonicalDb())
    : await listThreads(await deps.db());
  const dp = req.caller?.devicePrincipal;
  if (!dp) return ok(rows);
  return ok(
    rows.filter((row) => Boolean(row.threadId) && isDeviceResourceAllowed(dp, "thread", row.threadId!)),
  );
};

async function resolveHistoryCallerContext(
  db: Client,
  caller: GatewayCallerIdentity | undefined,
): Promise<{ isHumanOwner: boolean; callerAgentId?: string }> {
  if (!caller) return { isHumanOwner: false };
  const isHumanOwner =
    caller.kind === Kind.Human
    && (caller.locality === Locality.Local || isOwnerPasskeyCaller(caller))
    && !caller.agentId
    && !caller.devicePrincipal
    && !caller.clientKey;
  const callerAgentId = caller.agentId
    ?? (isHumanOwner ? (await canonicalOwnerIdentity(db))?.agentId : undefined);
  return { isHumanOwner, callerAgentId };
}

export const getThreadHistory: Handler = async ({ deps, params, req }) => {
  const dp = req.caller?.devicePrincipal;
  if (dp) {
    const threadId = await resolveDeviceThreadId(deps, params.name!);
    if (!threadId || !isDeviceResourceAllowed(dp, "thread", threadId)) {
      return fail(403, "thread resource is not granted to owner device", "resource_not_granted");
    }
  }
  if (deps.canonicalDb) {
    const db = await deps.canonicalDb();
    const { callerAgentId } = await resolveHistoryCallerContext(db, req.caller);
    const read = () => canonicalThreadHistory(db, params.name!, {
      limit: intParam(req.query.limit) ?? 50,
      before: req.query.before,
      after: req.query.after,
      ...(callerAgentId ? { callerAgentId } : {}),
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
  if (caller.devicePrincipal) {
    const agentId = await resolveDeviceAgentId(deps, params.name!);
    if (!agentId || !isDeviceResourceAllowed(caller.devicePrincipal, "agent", agentId)) {
      return fail(403, "agent resource is not granted to owner device", "resource_not_granted");
    }
  }
  if (deps.canonicalDb) {
    const db = await deps.canonicalDb();
    const { isHumanOwner, callerAgentId } = await resolveHistoryCallerContext(db, caller);
    const includeOperatorFailureNotices = isHumanOwner;
    const read = () => canonicalDmHistory(db, params.name!, caller.name, {
      limit: intParam(req.query.limit) ?? 50,
      before: req.query.before,
      after: req.query.after,
      includeOperatorFailureNotices,
      ...(callerAgentId ? { callerAgentId } : {}),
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
    // A failed observation differs from a successful empty registry.
    return undefined;
  }
}

async function waitIfBootstrapping(deps: ApiDeps): Promise<void> {
  if (deps.nowStore?.bootstrapping && !deps.nowStore.hydrated) {
    await deps.nowStore.waitUntilHydrated(2_000);
  }
}

export const getMembers: Handler = async ({ deps, req }) => {
  await waitIfBootstrapping(deps);
  const rows = deps.canonicalDb
    ? await canonicalMembers(await deps.canonicalDb(), {
      includeOffline: boolParam(req.query.includeOffline) ?? false,
      project: req.query.project,
      subagentsByRuntimeId: await loadSubagentsByRuntimeId(deps),
      nowStore: deps.nowStore,
    })
    : await listMembers(await deps.db(), {
      includeOffline: boolParam(req.query.includeOffline) ?? false,
      project: req.query.project,
    });
  const dp = req.caller?.devicePrincipal;
  if (!dp) return ok(rows);
  return ok(
    rows.filter((row) => Boolean(row.agentId) && isDeviceResourceAllowed(dp, "agent", row.agentId!)),
  );
};

/**
 * The name a read runs as. `?me=` may only name the authenticated caller, except for a local
 * human operator (human, local, Admin tier, no agentId), who may read as anyone; any other
 * principal naming someone else is refused, so `me` can never be used to impersonate.
 */
export function readerName(req: Parameters<Handler>[0]["req"]): string | undefined {
  const me = req.query.me?.trim() || undefined;
  const caller = req.caller;
  if (!me || me === caller?.name) return caller?.name ?? me;
  const localHumanOperator = !!caller
    && (caller.kind ?? Kind.Human) === Kind.Human
    && ((caller.locality ?? Locality.Local) === Locality.Local || isOwnerPasskeyCaller(caller))
    && caller.tier === Tier.Admin
    && caller.agentId === undefined;
  if (!localHumanOperator) {
    throw new GatewayError(403, "me may only name the authenticated caller");
  }
  return me;
}

async function resolveCallerDurableIdentityId(
  db: Client,
  caller: GatewayCallerIdentity | undefined,
): Promise<string | undefined> {
  if (!caller) return undefined;
  if (caller.agentId) return caller.agentId;
  const isHumanOwner =
    caller.kind === Kind.Human
    && (caller.locality === Locality.Local || isOwnerPasskeyCaller(caller))
    && !caller.devicePrincipal
    && !caller.clientKey;
  return isHumanOwner ? (await canonicalOwnerIdentity(db))?.agentId : undefined;
}

export const getSearch: Handler = async ({ deps, req }) => {
  const query = req.query.q ?? req.query.query ?? "";
  const caller = readerName(req);
  if (deps.canonicalDb) {
    const db = await deps.canonicalDb();
    const callerAgentId = !req.query.me?.trim() || req.query.me.trim() === req.caller?.name
      ? await resolveCallerDurableIdentityId(db, req.caller)
      : undefined;
    return ok(await canonicalSearch(db, {
      query,
      mode: req.query.mode ?? (req.query.semantic ? "semantic" : req.query.hybrid ? "hybrid" : "fts"),
      thread: req.query.thread,
      topic: req.query.topic,
      with: req.query.with,
      since: intParam(req.query.since),
      caller,
      ...(callerAgentId ? { callerAgentId } : {}),
      limit: intParam(req.query.limit) ?? 50,
    }));
  }
  return ok(await searchMessages(await deps.db(), {
    query,
    mode: req.query.mode ?? (req.query.semantic ? "semantic" : req.query.hybrid ? "hybrid" : "fts"),
    thread: req.query.thread,
    topic: req.query.topic,
    with: req.query.with,
    since: intParam(req.query.since),
    project: req.query.project ?? req.caller?.project,
    caller,
    limit: intParam(req.query.limit),
  }));
};

export const getDmRecency: Handler = async ({ deps, req }) => {
  if (!deps.canonicalDb) return fail(503, "Gateway canonical history is unavailable");
  const name = readerName(req);
  if (!req.caller || !name) return fail(403, "Authenticated reader required");
  const db = await deps.canonicalDb();
  const id = name === req.caller.name ? await resolveCallerDurableIdentityId(db, req.caller) : undefined;
  return ok(await canonicalDmRecency(db, name, id));
};

export const getHistory: Handler = async ({ deps, req }) => {
  if (!deps.canonicalDb) return fail(503, "Gateway canonical history is unavailable");
  const db = await deps.canonicalDb();
  const caller = readerName(req);
  const callerAgentId = !req.query.me?.trim() || req.query.me.trim() === req.caller?.name
    ? await resolveCallerDurableIdentityId(db, req.caller)
    : undefined;
  return ok(await canonicalHistory(db, {
    caller,
    ...(callerAgentId ? { callerAgentId } : {}),
    thread: req.query.thread,
    with: req.query.with,
    topic: req.query.topic,
    limit: intParam(req.query.limit) ?? 50,
    before: intParam(req.query.before),
    beforeId: req.query.beforeId?.trim() || undefined,
    since: intParam(req.query.since),
    until: intParam(req.query.until),
  }));
};

export const getTopics: Handler = async ({ deps }) =>
  ok(deps.canonicalDb
    ? await canonicalTopics(await deps.canonicalDb())
    : await listTopics(await deps.db()));

export const getNotifications: Handler = async ({ deps, req }) => {
  const dp = req.caller?.devicePrincipal;
  const requestedLimit = intParam(req.query.limit);
  // When a paired device filters by allowed resources, scan a wider page so its
  // own notifications are not hidden behind unrelated agents' entries.
  const scanLimit = dp ? 200 : (requestedLimit ?? 100);
  const rows = deps.canonicalDb
    ? await canonicalNotifications(await deps.canonicalDb(), {
      limit: scanLimit,
      before: intParam(req.query.before),
    })
    : await listNotifications(await deps.db(), {
      limit: dp ? 200 : requestedLimit,
      before: intParam(req.query.before),
    });
  if (!dp) return ok(rows);
  const client = await resolveRawSqlClient(deps);
  if (!client || (dp.resources.agentIds.length === 0 && dp.resources.threadIds.length === 0)) {
    return ok([]);
  }
  const scope = await resolveDeviceNotificationScope(client, dp, isDeviceResourceAllowed);
  const filtered = rows.filter((row) =>
    matchesDeviceNotificationScope(
      {
        agentId: "agentId" in row && typeof row.agentId === "string" ? row.agentId : null,
        threadId: "threadId" in row && typeof row.threadId === "string" ? row.threadId : null,
        routedTo: row.routedTo,
      },
      scope,
    ),
  );
  const cap = requestedLimit !== undefined ? Math.max(1, Math.min(200, requestedLimit)) : 100;
  return ok(filtered.slice(-cap));
};

export const getNotificationsFeed: Handler = async ({ deps, req }) => {
  const client = await resolveRawSqlClient(deps);
  if (!client) {
    return fail(503, "canonical notification store is unavailable", "service_unavailable");
  }
  const rawKind = req.query.kind?.trim();
  let kind: NotificationFeedKind | undefined;
  if (rawKind) {
    if (rawKind !== "notification" && rawKind !== "delivery_failure") {
      return fail(400, "kind must be 'notification' or 'delivery_failure'");
    }
    kind = rawKind;
  }
  const rawNeeds = req.query.needsAttention?.trim().toLowerCase();
  let needsAttention: boolean | undefined;
  if (rawNeeds) {
    if (rawNeeds === "true" || rawNeeds === "1") needsAttention = true;
    else if (rawNeeds === "false" || rawNeeds === "0") needsAttention = false;
    else return fail(400, "needsAttention must be a boolean");
  }
  const dp = req.caller?.devicePrincipal;
  const deviceScope = dp
    ? await resolveDeviceNotificationScope(client, dp, isDeviceResourceAllowed)
    : undefined;
  const feed = await queryNotificationFeed(client, {
    limit: intParam(req.query.limit),
    before: intParam(req.query.before),
    agentId: req.query.agentId?.trim() || undefined,
    source: req.query.source?.trim() || undefined,
    kind,
    needsAttention,
    deviceScope,
  });
  return ok(feed);
};

export const postNotificationsRead: Handler = async ({ deps, req }) => {
  const parsed = notificationsReadBodySchema.safeParse(req.body);
  if (!parsed.success) {
    return fail(400, parsed.error.issues[0]?.message ?? "invalid notifications read request");
  }
  const client = await resolveRawSqlClient(deps);
  if (!client) {
    return fail(503, "canonical notification store is unavailable", "service_unavailable");
  }
  const dp = req.caller?.devicePrincipal;
  const deviceScope = dp
    ? await resolveDeviceNotificationScope(client, dp, isDeviceResourceAllowed)
    : undefined;
  const result = await markNotificationsRead(client, parsed.data.ids, { deviceScope });
  if (!result.ok) {
    return fail(result.status, result.message, result.code);
  }
  gatewayChangeBus.publish("notifications");
  return ok(result);
};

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
  const role = isOwnerPasskeyCaller(caller)
    ? "owner"
    : caller.devicePrincipal
      ? "device"
      : undefined;
  return ok({
    name: caller.name,
    ...(caller.agentId ? { agentId: caller.agentId } : {}),
    sessionId: caller.sessionId ?? "",
    kind,
    locality,
    entityKind: dottedEntityKind(locality, kind),
    ...(caller.access ? { access: caller.access } : {}),
    ...(role ? { role } : {}),
    ...(caller.ownerSession?.ownerName ? { ownerName: caller.ownerSession.ownerName } : {}),
    ...(caller.principalId ? { principalId: caller.principalId } : {}),
    ...(caller.devicePrincipal
      ? {
          devicePrincipal: {
            deviceId: caller.devicePrincipal.deviceId,
            sessionId: caller.devicePrincipal.sessionId,
            keyEpoch: caller.devicePrincipal.keyEpoch,
            policyRevision: caller.devicePrincipal.policyRevision,
            grantRevision: caller.devicePrincipal.grantRevision,
            scopes: [...caller.devicePrincipal.scopes],
            resources: caller.devicePrincipal.resources,
            operateExpiresAt: caller.devicePrincipal.operateExpiresAt,
          },
        }
      : {}),
    tier: caller.tier ?? Tier.Agent,
    project: caller.project,
    presence: "online",
    // Exact authenticated grants; absent legacy grants are []. Never inferred from tier.
    scopes: [...(caller.scopes ?? [])],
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
  peerStamp?: PeerMessageStamp;
}

function parseJsonObject(raw: unknown): Record<string, unknown> | undefined {
  if (typeof raw !== "string" || !raw.trim()) return undefined;
  try {
    const parsed = JSON.parse(raw) as unknown;
    return parsed && typeof parsed === "object" && !Array.isArray(parsed)
      ? (parsed as Record<string, unknown>)
      : undefined;
  } catch {
    return undefined;
  }
}

function mapReplyParentRow(row: Record<string, unknown> | undefined): ReplyParentRow | undefined {
  if (!row) return undefined;
  const kind = typeof row.kind === "string" ? row.kind.trim() : "";
  if (!kind) return undefined;
  const opt = (value: unknown): string | undefined =>
    typeof value === "string" && value.trim().length > 0 ? value.trim() : undefined;
  const metaPeer = extractPeerStamp(parseJsonObject(row.metadata_json));
  const provPeer = extractPeerStamp(parseJsonObject(row.provenance_json));
  const peerStamp = metaPeer ?? provPeer ?? undefined;
  return {
    kind,
    fromName: opt(row.from_name),
    fromAgentId: opt(row.from_agent_id),
    toName: opt(row.to_name),
    toAgentId: opt(row.to_agent_id),
    threadId: opt(row.thread_id),
    ...(peerStamp ? { peerStamp } : {}),
  };
}

function replyPeerWitnessForParent(
  parent: ReplyParentRow,
  matchesRecipient: boolean,
): PeerDmRouteWitness | undefined {
  const stamp = parent.peerStamp;
  if (!stamp) return undefined;
  if (matchesRecipient) {
    if (!stamp.originLinkId && !stamp.originNodeId && !stamp.originNode) return undefined;
    return {
      ...(stamp.originLinkId ? { linkId: stamp.originLinkId } : {}),
      ...(stamp.originNodeId ? { nodeId: stamp.originNodeId } : {}),
      ...(stamp.originNode ? { originNode: stamp.originNode } : {}),
    };
  }
  if (!stamp.peerLinkId && !stamp.peerNodeId) return undefined;
  return {
    ...(stamp.peerLinkId ? { linkId: stamp.peerLinkId } : {}),
    ...(stamp.peerNodeId ? { nodeId: stamp.peerNodeId } : {}),
  };
}

async function lookupReplyParentById(
  db: Client,
  messageId: string,
): Promise<ReplyParentRow | undefined> {
  const res = await db.execute({
    sql: `SELECT kind, from_name, from_agent_id, to_name, to_agent_id, thread_id,
                 provenance_json, metadata_json
          FROM core_shared_thread_messages_v1
          WHERE message_id = ?
          LIMIT 1`,
    args: [messageId],
  });
  if (res.rows[0]) {
    return mapReplyParentRow(res.rows[0] as Record<string, unknown>);
  }
  const peerRes = await db.execute({
    sql: `SELECT kind, from_name, from_agent_id, to_name, to_agent_id, thread_id,
                 provenance_json, metadata_json
          FROM gateway_peer_messages
          WHERE message_id = ?
          LIMIT 1`,
    args: [messageId],
  });
  if (peerRes.rows[0]) {
    return mapReplyParentRow(peerRes.rows[0] as Record<string, unknown>);
  }
  const localRow = await lookupLocalMessageRowById(db, messageId);
  return mapReplyParentRow(localRow as Record<string, unknown> | undefined);
}

function isDmParticipant(
  parent: ReplyParentRow,
  caller: GatewayCallerIdentity,
  durableCallerAgentId?: string,
): {
  allowed: boolean;
  matchesRecipient: boolean;
} {
  const directAgentId = caller.agentId?.trim() || undefined;
  const resolvedDurableId = !directAgentId ? durableCallerAgentId?.trim() || undefined : undefined;
  const callerName = caller.name.trim();
  const matchesRecipient = directAgentId
    ? parent.toAgentId === directAgentId
    : resolvedDurableId
      ? parent.toAgentId === resolvedDurableId || (!parent.toAgentId && parent.toName === callerName)
      : !parent.toAgentId && parent.toName === callerName;
  const matchesSender = directAgentId
    ? parent.fromAgentId === directAgentId
    : resolvedDurableId
      ? parent.fromAgentId === resolvedDurableId || (!parent.fromAgentId && parent.fromName === callerName)
      : !parent.fromAgentId && parent.fromName === callerName;
  if (isLocalOperatorCaller(caller)) {
    return { allowed: true, matchesRecipient: matchesRecipient || !matchesSender };
  }
  return { allowed: matchesRecipient || matchesSender, matchesRecipient };
}

async function lookupThreadNameById(db: Client, threadId: string): Promise<string | undefined> {
  const res = await db.execute({
    sql: "SELECT name FROM core_shared_threads_v1 WHERE thread_id = ? AND archived_at IS NULL LIMIT 1",
    args: [threadId],
  });
  const raw = res.rows[0]?.name;
  return typeof raw === "string" && raw.trim().length > 0 ? raw.trim() : undefined;
}

export const postMessage: Handler = async ({ deps, ...rest }) => {
  if (!rest.req.caller) return fail(401, "not logged in", "unauthorized");
  const isRoute = (rest.req.body as { to?: { verb?: unknown } } | undefined)?.to?.verb === "route";
  const parsed = isRoute
    ? parseBody({ deps, ...rest }, routeSendSchema)
    : parseBody({ deps, ...rest }, sendSchema);
  const routed = parsed.to.verb === "route" ? await sendTargetForRoute(deps, parsed.to, rest.req.caller) : undefined;
  if (routed && "group" in routed) {
    if (parsed.metadata || parsed.summary || parsed.mention || parsed.autoReply || parsed.clientMessageId || parsed.expectedThreadId) {
      return fail(400, "a group takes only a body and an idempotencyKey", "bad_request");
    }
    const key = messagePostIdempotencyKey(rest.req);
    const ack = await requireCommands(deps).submit<Ack>(
      COMMAND_KINDS.notificationSend,
      { target: { kind: "group", group: routed.group }, body: parsed.body, ...(key ? { idempotencyKey: key } : {}) },
      rest.req.caller,
      key ? { idempotencyKey: key } : undefined,
    );
    return ok({ messageId: ack.messageId }, 201);
  }
  if (routed && parsed.expectedThreadId) {
    return fail(400, "expectedThreadId is part of the route", "bad_request");
  }
  const body = {
    ...parsed,
    to: routed ? routed.to : (parsed.to as Exclude<typeof parsed.to, { verb: "route" }>),
    ...(routed?.expectedThreadId ? { expectedThreadId: routed.expectedThreadId } : {}),
  };
  const idempotencyKey = messagePostIdempotencyKey(rest.req);
  const idempotencyOpts = idempotencyKey ? { idempotencyKey } : undefined;
  const requestBody = idempotencyKey && !body.idempotencyKey
    ? { ...body, idempotencyKey }
    : body;
  const peerBus = deps.peerBus?.() ?? gatewayPeerBusBridge();
  const {
    expectedThreadId: rawExpectedThreadId,
    clientMessageId,
    answers: claimedAnswers,
    originProof,
    ...requestBodyBase
  } = requestBody;
  let answers = claimedAnswers;
  let effectiveRequestBody: SendRequest = requestBodyBase as SendRequest;
  let mirrorThreadName: string | undefined =
    effectiveRequestBody.to.verb === "post" ? effectiveRequestBody.to.thread : undefined;
  let pinnedThreadId: string | undefined;
  let replyPeerWitness: PeerDmRouteWitness | undefined;
  if (clientMessageId !== undefined && effectiveRequestBody.to.verb !== "post") {
    return fail(400, "clientMessageId is only valid for thread posts", "bad_request");
  }
  if (rawExpectedThreadId !== undefined) {
    if (effectiveRequestBody.to.verb !== "post") {
      return fail(400, "expectedThreadId is only valid for thread posts", "bad_request");
    }
    const trimmed = rawExpectedThreadId.trim();
    if (!trimmed) {
      return fail(400, "expectedThreadId must be a non-empty string", "bad_request");
    }
    pinnedThreadId = trimmed;
  }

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
        answers = resolved.messageId ? [resolved.messageId] : undefined;
        if (resolved.kind === "dm") {
          if (resolved.messageId && deps.canonicalDb) {
            const db = await deps.canonicalDb();
            const parent = await lookupReplyParentById(db, resolved.messageId);
            if (parent && parent.kind === "dm") {
              const durableCallerId = await resolveCallerDurableIdentityId(db, rest.req.caller);
              const participant = isDmParticipant(parent, rest.req.caller, durableCallerId);
              replyPeerWitness = replyPeerWitnessForParent(parent, participant.matchesRecipient);
            }
          }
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
      answers = [explicitMessageId];
      if (parent.kind === "dm") {
        const durableCallerId = await resolveCallerDurableIdentityId(db, rest.req.caller);
        const participant = isDmParticipant(parent, rest.req.caller, durableCallerId);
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
        replyPeerWitness = replyPeerWitnessForParent(parent, participant.matchesRecipient);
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
  if (mirrorThreadName && pinnedThreadId && deps.canonicalDb) {
    const activeThreadName = await lookupThreadNameById(await deps.canonicalDb(), pinnedThreadId);
    if (!activeThreadName || activeThreadName !== mirrorThreadName) {
      return fail(
        409,
        `thread ${mirrorThreadName} projection is missing or does not match expectedThreadId ${pinnedThreadId}`,
        "thread_identity_mismatch",
      );
    }
  }
  // A route to a linked computer never becomes a local send: without the link it is refused.
  const linked = routed?.linked;
  if (linked && !peerBus) return fail(503, "the link to this computer is unavailable", "peer_unreachable");
  if (linked?.threadId && !(await reachesLinkedThread(deps, linked, sharedThreadTarget?.peers))) {
    return fail(409, "the thread is no longer shared with this computer", "thread_not_shared");
  }
  if (linked) replyPeerWitness = { linkId: linked.linkId, nodeId: linked.nodeId };
  if (effectiveRequestBody.to.verb === "dm" && peerBus && (!routed || linked)) {
    try {
      const remoteAck = await peerBus.trySendRemoteDm(
        effectiveRequestBody,
        rest.req.caller,
        idempotencyKey,
        replyPeerWitness ? { peerWitness: replyPeerWitness } : undefined,
      );
      if (remoteAck) {
        return ok(
          {
            messageId: remoteAck.messageId,
            ...(remoteAck.queued
              ? {
                  queued: true,
                  deliveryStatus: remoteAck.deliveryStatus,
                  waitingReason: remoteAck.waitingReason,
                }
              : {}),
          },
          201,
        );
      }
      if (linked) return fail(503, "the link did not take the message", "peer_unreachable");
    } catch (error) {
      if (error instanceof PeerLinkError) {
        return fail(error.status, error.message, error.code);
      }
      throw error;
    }
  }
  // Stamp authoritative exact peer-share target evidence at admission time for every REST
  // thread post/reply (including known-empty `{ originThreadId: "", peers: {} }` for unshared
  // threads). `sendMetadataSchema` is `.strict()` and daemon-owned keys are stamped last, so
  // callers cannot spoof `metadata.peerTargets` or `metadata.clientMessageId`.
  const resolvedExpectedThreadId = sharedThreadTarget?.localThreadId ?? pinnedThreadId;
  const routedPayload =
    mirrorThreadName !== undefined
      ? ({
          ...effectiveRequestBody,
          ...(resolvedExpectedThreadId ? { expectedThreadId: resolvedExpectedThreadId } : {}),
          metadata: {
            ...(effectiveRequestBody.metadata ?? {}),
            ...(clientMessageId === undefined ? {} : { clientMessageId }),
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
  const sendPayload = {
    ...routedPayload,
    ...(answers?.length ? { answers } : {}),
    ...(originProof ? { originProof } : {}),
  } as SendRequest;
  if (rest.req.caller.devicePrincipal) {
    const dp = rest.req.caller.devicePrincipal;
    if (!isDeviceResourceAllowed(dp, "project", rest.req.caller.project)) {
      return fail(403, "project resource is not granted to owner device", "resource_not_granted");
    }
    if (effectiveRequestBody.to.verb === "dm") {
      const explicitAgentId =
        typeof effectiveRequestBody.to.agentId === "string" && effectiveRequestBody.to.agentId.trim()
          ? effectiveRequestBody.to.agentId.trim()
          : undefined;
      const targetName =
        typeof effectiveRequestBody.to.name === "string" && effectiveRequestBody.to.name.trim()
          ? effectiveRequestBody.to.name.trim()
          : undefined;
      const agentId = explicitAgentId ?? (targetName ? await resolveDeviceAgentId(deps, targetName) : undefined);
      if (!agentId || !isDeviceResourceAllowed(dp, "agent", agentId)) {
        return fail(403, "agent resource is not granted to owner device", "resource_not_granted");
      }
    } else if (effectiveRequestBody.to.verb === "post") {
      const threadId = pinnedThreadId ?? (await resolveDeviceThreadId(deps, effectiveRequestBody.to.thread));
      if (!threadId || !isDeviceResourceAllowed(dp, "thread", threadId)) {
        return fail(403, "thread resource is not granted to owner device", "resource_not_granted");
      }
    } else {
      return fail(403, "owner devices may only send DMs or thread posts", "device_command_not_allowed");
    }
  }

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
        ...(effectiveRequestBody.autoReply ? { autoReply: true } : {}),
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
  if (req.caller?.devicePrincipal) {
    const dp = req.caller.devicePrincipal;
    const client = await resolveRawSqlClient(deps);
    if (!client) {
      return fail(403, "message resource is not granted to owner device", "resource_not_granted");
    }
    const rowRes = await client.execute({
      sql: "SELECT kind, thread_id, to_agent_id, from_agent_id FROM core_shared_thread_messages_v1 WHERE message_id = ? LIMIT 1",
      args: [params.id!],
    }).catch(() => null);
    const msgRow = rowRes?.rows[0];
    if (!msgRow) {
      return fail(404, `message not found: ${params.id}`);
    }
    const threadId = typeof msgRow.thread_id === "string" ? msgRow.thread_id : undefined;
    const toAgentId = typeof msgRow.to_agent_id === "string" ? msgRow.to_agent_id : undefined;
    const fromAgentId = typeof msgRow.from_agent_id === "string" ? msgRow.from_agent_id : undefined;
    const allowed =
      (threadId && isDeviceResourceAllowed(dp, "thread", threadId)) ||
      (toAgentId && isDeviceResourceAllowed(dp, "agent", toAgentId)) ||
      (fromAgentId && isDeviceResourceAllowed(dp, "agent", fromAgentId));
    if (!allowed) {
      return fail(403, "message resource is not granted to owner device", "resource_not_granted");
    }
  }
  const message = deps.canonicalDb
    ? await (async () => {
      const db = await deps.canonicalDb!();
      const caller = readerName(req);
      const callerAgentId = !req.query.me?.trim() || req.query.me.trim() === req.caller?.name
        ? await resolveCallerDurableIdentityId(db, req.caller)
        : undefined;
      return canonicalMessageById(db, params.id!, caller, callerAgentId);
    })()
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

// ── protected agent metadata keys ─────────────────────────────────────────────
// `role` drives MCP ACL `role:` subjects, so only a local operator may change it;
// `nexusAclAudit` is the daemon's own audit trail and nobody may change it through PATCH.
// The daemon enforces both atomically with the write (authoritative). This early check only
// gives a clear 403 before ingress; when the current document is unknown it refuses a merge
// that names a protected key it may not change and leaves a replace to the daemon.

function jsonEqual(a: unknown, b: unknown): boolean {
  if (a === b) return true;
  if (a === null || b === null || typeof a !== "object" || typeof b !== "object") return false;
  if (Array.isArray(a) !== Array.isArray(b)) return false;
  if (Array.isArray(a)) {
    const other = b as unknown[];
    return a.length === other.length && a.every((value, index) => jsonEqual(value, other[index]));
  }
  const left = a as Record<string, unknown>;
  const right = b as Record<string, unknown>;
  const keys = Object.keys(left);
  if (keys.length !== Object.keys(right).length) return false;
  return keys.every((key) => Object.prototype.hasOwnProperty.call(right, key) && jsonEqual(left[key], right[key]));
}

/** RFC 7396 merge patch, matching the daemon's json_merge_patch. */
function jsonMergePatch(target: unknown, patch: unknown): unknown {
  if (!isPlainJsonObject(patch)) return patch;
  const out: Record<string, unknown> = isPlainJsonObject(target) ? { ...target } : {};
  for (const [key, value] of Object.entries(patch)) {
    if (value === null) delete out[key];
    else out[key] = jsonMergePatch(out[key], value);
  }
  return out;
}

async function currentAgentMetadataForGuard(
  ctx: Parameters<Handler>[0],
  id: string,
): Promise<Record<string, unknown> | undefined> {
  try {
    if (ctx.deps.canonicalDb) {
      const row = await canonicalMetadata(await ctx.deps.canonicalDb(), "agent", id);
      if (row?.hasAuthoritativeRow && isPlainJsonObject(row.metadata)) return row.metadata;
    }
    if (ctx.deps.daemonQuery) {
      const fetched = await ctx.deps.daemonQuery<DaemonAgentMetadataResponse>(
        "metadata.get",
        { entity: "agent", id },
        ctx.req.caller,
      );
      if (isPlainJsonObject(fetched?.metadata)) return fetched.metadata;
    }
  } catch {
    // Unknown current document: fall through to the conservative rule; the daemon decides.
  }
  return undefined;
}

async function protectedAgentMetadataFailure(
  ctx: Parameters<Handler>[0],
  id: string,
  metadata: Record<string, unknown>,
  replace: boolean,
): Promise<ApiResponse | undefined> {
  // T-1296: a privileged agent has operator authority over the operator-only role key.
  const operator = isLocalOperator(ctx.req.caller) || isPrivilegedAgent(ctx.req.caller);
  const protectedKeys = operator ? [AGENT_ACL_AUDIT_METADATA_KEY] : [MCP_ROLE_METADATA_KEY, AGENT_ACL_AUDIT_METADATA_KEY];
  const named = protectedKeys.filter((key) => Object.prototype.hasOwnProperty.call(metadata, key));
  if (!replace && named.length === 0) return undefined;
  const current = await currentAgentMetadataForGuard(ctx, id);
  let changed: string | undefined;
  if (current) {
    const next = replace ? metadata : jsonMergePatch(current, metadata) as Record<string, unknown>;
    changed = protectedKeys.find((key) => !jsonEqual(current[key], next[key]));
  } else if (!replace) {
    changed = named[0];
  }
  if (!changed) return undefined;
  return fail(
    403,
    changed === MCP_ROLE_METADATA_KEY
      ? `agent metadata key \`${MCP_ROLE_METADATA_KEY}\` is operator-only: only a local operator can set, change or clear an agent's role`
      : `agent metadata key \`${AGENT_ACL_AUDIT_METADATA_KEY}\` is daemon-owned and cannot be written or removed through PATCH`,
    "forbidden",
  );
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
  const protectedFailure = await protectedAgentMetadataFailure(ctx, id, body.metadata, body.replace === true);
  if (protectedFailure) return protectedFailure;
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
    if (error instanceof GatewayError && (error.code === 403 || error.code === -32015)) {
      return fail(403, error.message, "forbidden");
    }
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
  const dp = req.caller?.devicePrincipal;
  if (dp) {
    const agentId = await resolveDeviceAgentId(deps, params.id!);
    if (!agentId || !isDeviceResourceAllowed(dp, "agent", agentId)) {
      return fail(403, "agent resource is not granted to owner device", "resource_not_granted");
    }
  }
  await waitIfBootstrapping(deps);
  const row = deps.canonicalDb ? await canonicalAgentShow(await deps.canonicalDb(), params.id!, {
    includeStopped: boolParam(req.query.includeStopped) ?? true,
    subagentsByRuntimeId: await loadSubagentsByRuntimeId(deps),
    nowStore: deps.nowStore,
  }) : await agentShow(await deps.db(), params.id!, {
    includeStopped: boolParam(req.query.includeStopped) ?? true,
  });
  return row ? ok(row) : fail(404, `agent not found: ${params.id!}`);
};

export const getAgentRuntimes: Handler = async ({ deps, params, req }) => {
  const dp = req.caller?.devicePrincipal;
  if (dp) {
    const agentId = await resolveDeviceAgentId(deps, params.id!);
    if (!agentId || !isDeviceResourceAllowed(dp, "agent", agentId)) {
      return fail(403, "agent resource is not granted to owner device", "resource_not_granted");
    }
  }
  await waitIfBootstrapping(deps);
  const row = deps.canonicalDb ? await canonicalAgentRuntimesFor(await deps.canonicalDb(), params.id!, {
    includeStopped: boolParam(req.query.includeStopped) ?? false,
    subagentsByRuntimeId: await loadSubagentsByRuntimeId(deps),
    nowStore: deps.nowStore,
  }) : await agentRuntimesFor(await deps.db(), {
    id: params.id!,
    includeStopped: boolParam(req.query.includeStopped) ?? false,
  });
  return row ? ok(row) : fail(404, `agent not found: ${params.id!}`);
};

export const getRuntimes: Handler = async ({ deps, req }) => {
  await waitIfBootstrapping(deps);
  const dp = req.caller?.devicePrincipal;
  const id = req.query.agentId ?? req.query.agent ?? req.query.name;
  // No target query = the fleet view: every runtime across all agents.
  if (!id) {
    const runtimes = deps.canonicalDb ? await canonicalRuntimes(await deps.canonicalDb(), {
      project: req.query.project,
      includeStopped: boolParam(req.query.includeStopped) ?? false,
      subagentsByRuntimeId: await loadSubagentsByRuntimeId(deps),
      nowStore: deps.nowStore,
    }) : await listRuntimes(await deps.db(), {
      project: req.query.project,
      includeStopped: boolParam(req.query.includeStopped) ?? false,
    });
    if (dp) {
      return ok({
        runtimes: runtimes.filter((r) => Boolean(r.agentId) && isDeviceResourceAllowed(dp, "agent", r.agentId)),
      });
    }
    return ok({ runtimes });
  }
  if (dp) {
    const agentId = await resolveDeviceAgentId(deps, id);
    if (!agentId || !isDeviceResourceAllowed(dp, "agent", agentId)) {
      return fail(403, "agent resource is not granted to owner device", "resource_not_granted");
    }
  }
  const row = deps.canonicalDb ? await canonicalAgentRuntimesFor(await deps.canonicalDb(), id, {
    includeStopped: boolParam(req.query.includeStopped) ?? false,
    subagentsByRuntimeId: await loadSubagentsByRuntimeId(deps),
    nowStore: deps.nowStore,
  }) : await agentRuntimesFor(await deps.db(), {
    id,
    includeStopped: boolParam(req.query.includeStopped) ?? false,
  });
  return row ? ok(row) : fail(404, `agent not found: ${id}`);
};

export const getAgentActivityHistory: Handler = async ({ deps, req, params }) => {
  await waitIfBootstrapping(deps);
  const rawTarget = (params.id ?? req.query.agentId ?? req.query.agent ?? req.query.name)?.trim() || "";
  if (!rawTarget) {
    return fail(400, "agentId is required");
  }

  const bucket = parseActivityBucketSize(req.query.bucket);
  if (!bucket) {
    return fail(400, `invalid bucket size: ${req.query.bucket} (expected 5m, 1h, or 4h)`);
  }
  const buckets = intParam(req.query.buckets);

  // Resolve target agent from nowStore or canonical identities; unknown agent -> 404.
  let resolvedAgentId: string | null = null;
  if (deps.nowStore) {
    const member = deps.nowStore.getMembers({ includeOffline: true }).find(
      (m) =>
        m.kind === "agent" &&
        (m.agentId === rawTarget || m.name.toLowerCase() === rawTarget.toLowerCase()),
    );
    if (member?.agentId) resolvedAgentId = member.agentId;
  }
  if (!resolvedAgentId && deps.canonicalDb) {
    resolvedAgentId = await resolveCanonicalAgentId(await deps.canonicalDb(), rawTarget);
  }
  if (!resolvedAgentId) {
    return fail(404, `agent not found: ${rawTarget}`);
  }

  const dp = req.caller?.devicePrincipal;
  if (dp && !isDeviceResourceAllowed(dp, "agent", resolvedAgentId)) {
    return fail(403, "agent resource is not granted to owner device", "resource_not_granted");
  }

  if (!deps.canonicalDb) {
    const nowMs = deps.now ? deps.now() : Date.now();
    const b = Math.max(1, Math.min(168, buckets ?? 42));
    const bucketMs = bucket === "5m" ? 300_000 : bucket === "4h" ? 14_400_000 : 3_600_000;
    const fromMs = nowMs - bucketMs * b;
    return ok({
      agentId: resolvedAgentId,
      bucket,
      end: new Date(nowMs).toISOString(),
      points: Array.from({ length: b }, (_, i) => ({
        start: new Date(fromMs + i * bucketMs).toISOString(),
        count: 0,
      })),
    });
  }

  const store = await deps.canonicalDb();
  const result = await querySingleAgentActivityHistory(store, {
    agentId: resolvedAgentId,
    bucket,
    buckets,
    nowMs: deps.now ? deps.now() : Date.now(),
  });
  return ok(result);
};

export const getRecentSubagents: Handler = async ({ deps, req }) => {
  await waitIfBootstrapping(deps);
  const dp = req.caller?.devicePrincipal;
  const rawAgent = (req.query.agentId ?? req.query.agent ?? req.query.name)?.trim() || undefined;
  const runtimeId = req.query.runtimeId?.trim() || undefined;
  const rawLimit = intParam(req.query.limit);
  const limit = rawLimit !== undefined ? Math.max(1, Math.min(200, rawLimit)) : 50;

  let resolvedAgentId = rawAgent;
  if (rawAgent && !rawAgent.startsWith("a_")) {
    const resolved = await resolveDeviceAgentId(deps, rawAgent);
    if (resolved) resolvedAgentId = resolved;
  }

  if (dp && resolvedAgentId && !isDeviceResourceAllowed(dp, "agent", resolvedAgentId)) {
    return fail(403, "agent resource is not granted to owner device", "resource_not_granted");
  }

  let items: import("./http").RecentSubagentSummary[] = [];
  if (deps.fetchRecentSubagents) {
    try {
      items = await deps.fetchRecentSubagents({
        agentId: resolvedAgentId,
        runtimeId,
        limit: dp && !resolvedAgentId ? 200 : limit,
      });
    } catch {
      items = [];
    }
  }

  // Enrich with durable agent display name when known in nowStore or canonical identities.
  const nameByAgentId = new Map<string, string>();
  if (deps.nowStore) {
    for (const m of deps.nowStore.getMembers({ includeOffline: true })) {
      if (m.agentId && m.name) nameByAgentId.set(m.agentId, m.name);
    }
  } else if (deps.canonicalDb) {
    try {
      const store = await deps.canonicalDb();
      const res = await store.execute("SELECT agent_id, name FROM identities_directory_v1 WHERE agent_id IS NOT NULL");
      for (const r of res.rows) {
        const aid = typeof r.agent_id === "string" ? r.agent_id : "";
        const nm = typeof r.name === "string" ? r.name : "";
        if (aid && nm) nameByAgentId.set(aid, nm);
      }
    } catch {
      // Best-effort name enrichment only.
    }
  }

  let enriched = items.map((item) => {
    const agentName = item.agentName ?? (item.agentId ? nameByAgentId.get(item.agentId) : undefined);
    return agentName ? { ...item, agentName } : item;
  });

  if (dp) {
    enriched = enriched.filter(
      (item) => Boolean(item.agentId) && isDeviceResourceAllowed(dp, "agent", item.agentId!),
    );
  }

  return ok({
    subagents: enriched.slice(0, limit),
    count: Math.min(enriched.length, limit),
  });
};

export const getSessionSubagents: Handler = async ({ deps, req, params }) => {
  await waitIfBootstrapping(deps);
  const sessionId = params.id?.trim() || "";
  if (!sessionId) {
    return fail(400, "sessionId is required");
  }
  const rawState = (req.query.state ?? "finished").trim().toLowerCase();
  if (rawState !== "finished" && rawState !== "running" && rawState !== "all") {
    return fail(400, `invalid state filter: ${req.query.state} (expected finished, running, or all)`);
  }
  const rawLimit = intParam(req.query.limit);
  const limit = rawLimit !== undefined ? Math.max(1, Math.min(200, rawLimit)) : 20;

  let runtimeId: string | undefined;
  let agentId: string | undefined;
  let harness: string | undefined;

  if (deps.nowStore) {
    const member = deps.nowStore
      .getMembers({ includeOffline: true })
      .find((m) => m.sessionId === sessionId);
    const runtimes = deps.nowStore.getRuntimes({ includeStopped: true });
    const rt =
      runtimes.find((r) => r.runtimeId === sessionId) ??
      (member?.agentId ? runtimes.find((r) => r.agentId === member.agentId) : undefined);
    if (rt) {
      runtimeId = rt.runtimeId;
      agentId = rt.agentId;
      harness = rt.harness ?? undefined;
    }
  }
  if (!runtimeId && deps.canonicalDb) {
    try {
      const store = await deps.canonicalDb();
      const res = await store.execute({
        sql: `SELECT r.runtime_id, r.agent_id, r.harness
              FROM core_shared_runtime_status_v1 r
              LEFT JOIN identities_directory_v1 d ON d.agent_id = r.agent_id
              WHERE (
                COALESCE(
                  r.session_id,
                  CASE WHEN lower(COALESCE(r.status, 'stopped')) NOT IN ('stopped', 'offline')
                       THEN d.active_session_id
                       ELSE NULL END
                ) = ?
                OR r.runtime_id = ?
              )
              ORDER BY r.updated_at DESC
              LIMIT 1`,
        args: [sessionId, sessionId],
      });
      const row = res.rows[0];
      if (row) {
        runtimeId = typeof row.runtime_id === "string" ? row.runtime_id : undefined;
        agentId = typeof row.agent_id === "string" ? row.agent_id : undefined;
        harness = typeof row.harness === "string" ? row.harness : undefined;
      }
    } catch {
      // Fall through to 404 if session cannot be resolved.
    }
  }

  if (!runtimeId) {
    return fail(404, `session not found: ${sessionId}`);
  }

  const dp = req.caller?.devicePrincipal;
  if (dp && (!agentId || !isDeviceResourceAllowed(dp, "agent", agentId))) {
    return fail(403, "agent resource is not granted to owner device", "resource_not_granted");
  }

  const items: Array<Record<string, unknown>> = [];

  if (rawState === "running" || rawState === "all") {
    const liveMap = await loadSubagentsByRuntimeId(deps);
    const liveList = liveMap?.[runtimeId] ?? [];
    for (const s of liveList) {
      items.push({
        id: s.id,
        parentSessionId: sessionId,
        title: s.task ?? s.who,
        ...(s.task && s.who && s.who !== s.task ? { summary: s.who } : {}),
        state: "running",
        ...(harness ? { harness } : {}),
        startedAt: s.startedAt > 0 ? new Date(s.startedAt).toISOString() : null,
        finishedAt: null,
        who: s.who,
        kind: s.kind,
        ...(s.model ? { model: s.model } : {}),
        runtimeId,
        ...(agentId ? { agentId } : {}),
        live: true,
      });
    }
  }

  if (rawState === "finished" || rawState === "all") {
    let finished: import("./http").RecentSubagentSummary[] = [];
    if (deps.fetchRecentSubagents) {
      try {
        finished = await deps.fetchRecentSubagents({ runtimeId, limit });
      } catch {
        finished = [];
      }
    }
    for (const f of finished) {
      items.push({
        id: f.id,
        parentSessionId: sessionId,
        title: f.task ?? f.who,
        ...(f.task && f.who && f.who !== f.task ? { summary: f.who } : {}),
        state: f.status === "completed" ? "done" : "cancelled",
        ...(harness ? { harness } : {}),
        startedAt: f.startedAt > 0 ? new Date(f.startedAt).toISOString() : null,
        finishedAt: f.finishedAt > 0 ? new Date(f.finishedAt).toISOString() : null,
        who: f.who,
        kind: f.kind,
        ...(f.model ? { model: f.model } : {}),
        runtimeId: f.runtimeId,
        ...(f.agentId ?? agentId ? { agentId: f.agentId ?? agentId } : {}),
        durationMs: f.durationMs,
        live: false,
      });
    }
  }

  const bounded = items.slice(0, limit);
  return ok({
    sessionId,
    subagents: bounded,
    count: bounded.length,
  });
};

export const postAgent: Handler = async ({ deps, ...rest }) => {
  const body = parseBody({ deps, ...rest }, spawnSchema);
  if (body.launchConfig !== undefined && rest.req.caller?.devicePrincipal) {
    return fail(403, "launchConfig is restricted to owner operator launches");
  }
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

// --- operator runtime lifecycle (POST/GET /agents/:id/lifecycle) ---

const LIFECYCLE_KIND_BY_ACTION = {
  stop: COMMAND_KINDS.harnessStop,
  restart: COMMAND_KINDS.harnessRestart,
  resume: COMMAND_KINDS.harnessRevive,
  recover: COMMAND_KINDS.harnessRecover,
} as const;
type LifecycleAction = keyof typeof LIFECYCLE_KIND_BY_ACTION;
const LIFECYCLE_ACTION_BY_KIND: Record<string, LifecycleAction> = Object.fromEntries(
  Object.entries(LIFECYCLE_KIND_BY_ACTION).map(([action, kind]) => [kind, action as LifecycleAction]),
);
/** Daemon error reasons forwarded as typed lifecycle reasons; anything else is omitted. */
const LIFECYCLE_REASONS = new Set([
  "busy", "draft_present", "subagents", "approval_pending", "not_running", "wait_timed_out",
  "external_holder", "external_holder_ambiguous",
]);

function deriveLifecycleFailureReason(error: Record<string, unknown> | undefined): {
  reason?: string;
  detail?: string;
} {
  if (!error) return {};
  const rawMessage = typeof error.message === "string" ? error.message.trim() : "";
  const detail = rawMessage ? rawMessage.slice(0, 300) : undefined;
  if (typeof error.reason === "string" && LIFECYCLE_REASONS.has(error.reason)) {
    return { reason: error.reason, ...(detail ? { detail } : {}) };
  }
  const lower = rawMessage.toLowerCase();
  if (lower.includes("ambiguous external holder")) {
    return { reason: "external_holder_ambiguous", ...(detail ? { detail } : {}) };
  }
  if (lower.includes("external holder") || lower.includes("open in another")) {
    return { reason: "external_holder", ...(detail ? { detail } : {}) };
  }
  return detail ? { detail } : {};
}

/** True when `sessionId` is a (live or retained) runtime of exactly `agentId`. */
async function lifecycleTargetOwned(deps: ApiDeps, agentId: string, sessionId: string): Promise<boolean> {
  const row = deps.canonicalDb
    ? await canonicalAgentRuntimesFor(await deps.canonicalDb(), agentId, { includeStopped: true })
    : await agentRuntimesFor(await deps.db(), { id: agentId, includeStopped: true });
  // A projected remote agent is never a local lifecycle target (T-1084 forwards those).
  return row?.agentId === agentId && row.runtimes.some((r) => !r.remote && r.runtimeId === sessionId);
}

function lifecycleIdempotencyKey(raw: string | undefined): string | undefined {
  if (raw === undefined) return undefined;
  if (!lifecycleExactIdSchema.safeParse(raw).success) {
    throw new GatewayError(400, "Idempotency-Key must be nonempty, at most 256 characters and contain no controls");
  }
  return raw;
}

export const postAgentLifecycle: Handler = async (ctx) => {
  assertLifecycleOperator(ctx.req.caller);
  const agentId = ctx.params.id!;
  const idempotencyKey = lifecycleIdempotencyKey(ctx.req.headers["idempotency-key"]);
  const body = parseBody(ctx, agentLifecycleSchema);
  if (
    (body.action === "resume" || body.action === "restart") &&
    body.launchConfig !== undefined &&
    ctx.req.caller?.devicePrincipal
  ) {
    return fail(403, "launchConfig is restricted to owner operator launches");
  }
  if (!(await lifecycleTargetOwned(ctx.deps, agentId, body.sessionId))) {
    return fail(404, `session ${body.sessionId} is not a runtime of agent ${agentId}`, "not_found");
  }
  const commands = requireCommands(ctx.deps);
  if (!commands.enqueue) return fail(503, "durable lifecycle command ingress unavailable");
  const request: StopRequest | RestartRequest | ReviveRequest | RecoverRequest = body.action === "recover"
    ? { sessionId: body.sessionId, expectedRevision: body.expectedRevision }
    : (body.action === "resume" || body.action === "restart") && body.launchConfig !== undefined
      ? { sessionId: body.sessionId, launchConfig: body.launchConfig }
      : { sessionId: body.sessionId };
  const receipt = await commands.enqueue(
    LIFECYCLE_KIND_BY_ACTION[body.action],
    request,
    ctx.req.caller,
    idempotencyKey === undefined ? {} : { idempotencyKey },
  );
  if (body.action === "restart" || body.action === "resume" || body.action === "recover") {
    const tracker = ctx.deps.memoryTracker ?? defaultAdminMemoryTracker;
    tracker.recordRestart({
      agentId,
      atMs: ctx.deps.now ? ctx.deps.now() : Date.now(),
      trigger: "manual",
      reason: "user",
      actor: ctx.req.caller?.name ?? null,
    });
  }
  watchLifecycleSettlement(ctx.deps, ctx.req.caller, receipt.commandId, agentId, body.sessionId, body.action);
  return ok({ ...receipt, sessionId: body.sessionId }, 202);
};

export const putAgentLaunchConfig: Handler = async (ctx) => {
  assertLifecycleOperator(ctx.req.caller);
  const agentId = ctx.params.id!;
  const body = parseBody(ctx, applyLaunchConfigSchema);
  if (ctx.req.caller?.devicePrincipal) {
    return fail(403, "launchConfig is restricted to owner operator sessions");
  }
  if (!(await lifecycleTargetOwned(ctx.deps, agentId, body.sessionId))) {
    return fail(404, `session ${body.sessionId} is not a runtime of agent ${agentId}`, "not_found");
  }
  if (!ctx.deps.daemonQuery) {
    throw new GatewayError(503, "daemon IPC query is unavailable");
  }
  const params = body.launchConfig
    ? { sessionId: body.sessionId, launchConfig: body.launchConfig }
    : { sessionId: body.sessionId };
  try {
    return ok(await ctx.deps.daemonQuery("applyLaunchConfig", params, ctx.req.caller));
  } catch (err) {
    throw mapDaemonQueryError(err);
  }
};

/** Push action names for the operator lifecycle actions (resume has no push action of its own). */
const LIFECYCLE_PUSH_ACTION = { stop: "stop", restart: "restart", resume: "start", recover: "start" } as const;
const LIFECYCLE_SETTLE_WATCH_MS = 10 * 60_000;
const LIFECYCLE_SETTLE_MAX_INTERVAL_MS = 2_000;
const watchedLifecycleCommands = new Set<string>();

/**
 * Lens reads a lifecycle command's status once after submit, then re-reads only when an
 * `agent.lifecycle` frame is pushed (T-1161, no polling). A command can settle with no runtime
 * presence change (Resume of an already-live runtime), so the route pushes one frame for its own
 * command when it settles, read through the same `local.lifecycle.status` query as GET status.
 */
function watchLifecycleSettlement(
  deps: ApiDeps,
  caller: GatewayCallerIdentity | undefined,
  commandId: string,
  agentId: string,
  sessionId: string,
  action: LifecycleAction,
): void {
  // T-1234 (2c): the watch reads as the operator who submitted the command, never as a stand-in.
  if (!deps.daemonQuery || !caller || watchedLifecycleCommands.has(commandId)) return;
  watchedLifecycleCommands.add(commandId);
  const deadline = Date.now() + LIFECYCLE_SETTLE_WATCH_MS;
  let delay = 100;
  const schedule = () => {
    const timer = setTimeout(() => { void tick(); }, delay);
    (timer as { unref?: () => void }).unref?.();
  };
  const tick = async () => {
    let command: LifecycleCommandRow | null | undefined;
    try {
      command = (await deps.daemonQuery!<{ command: LifecycleCommandRow | null }>(
        "local.lifecycle.status",
        { commandId },
        caller,
      ))?.command;
    } catch {
      command = undefined; // transient daemon/IPC failure: retry until the deadline
    }
    if (command === null || (command && command.sessionId !== sessionId)) {
      watchedLifecycleCommands.delete(commandId);
      return;
    }
    const status = command ? String(command.status ?? "") : "";
    const settled = status === "done" || status === "error" || status.startsWith("cancel");
    if (settled) {
      watchedLifecycleCommands.delete(commandId);
      gatewayPushEvents.emitAgentLifecycle({
        commandId,
        agentId,
        sessionId,
        action: LIFECYCLE_PUSH_ACTION[action],
        phase: status === "error" ? "failed" : action === "stop" ? "stopped" : "completed",
        detail: status,
      });
      return;
    }
    if (Date.now() >= deadline) {
      watchedLifecycleCommands.delete(commandId);
      return;
    }
    delay = Math.min(delay * 2, LIFECYCLE_SETTLE_MAX_INTERVAL_MS);
    schedule();
  };
  schedule();
}

/** Row shape returned by the daemon `local.lifecycle.status` query (T-795). */
type LifecycleCommandRow = {
  commandId: string;
  kind: string;
  status: string;
  sessionId: unknown;
  error: unknown;
  revision: number;
};

function lifecyclePhase(action: LifecycleAction, status: string): string {
  switch (status) {
    case "pending": return "queued";
    case "claimed": return action === "resume" || action === "recover" ? "resuming" : "stopping";
    case "done": return action === "stop" ? "stopped" : "resumed";
    case "error": return "failed";
    default: return status.startsWith("cancel") ? "cancelled" : "unknown";
  }
}

// ── System identities (T-898): operator-only thin proxies to the daemon `local.system.*` queries ──

// Mirrors the daemon's canonical-name rule (system_identities.rs storage_name/validate_name):
// a name of up to 128 characters, or an absolute path of up to 4096 bytes (a default script
// name), with no surrounding whitespace and no control characters.
const SYSTEM_IDENTITY_NAME_MAX_CHARS = 128;
const SYSTEM_IDENTITY_PATH_MAX_BYTES = 4096;

function parseSystemIdentityName(raw: string | undefined): string {
  const name = raw ?? "";
  // eslint-disable-next-line no-control-regex
  if (name.trim() === "" || name.trim() !== name || /[\u0000-\u001f\u007f-\u009f]/.test(name)) {
    throw new GatewayError(400, "system identity name must be non-empty, have no surrounding whitespace and contain no control characters");
  }
  const absolutePath = name.startsWith("/") && Buffer.byteLength(name, "utf8") <= SYSTEM_IDENTITY_PATH_MAX_BYTES;
  if ([...name].length > SYSTEM_IDENTITY_NAME_MAX_CHARS && !absolutePath) {
    throw new GatewayError(400, `system identity name exceeds ${SYSTEM_IDENTITY_NAME_MAX_CHARS} characters`);
  }
  return name;
}

function assertSystemIdentityOperator(
  caller: GatewayCallerIdentity | undefined,
  allowPrivilegedAgent = false,
): asserts caller is GatewayCallerIdentity {
  assertLifecycleOperator(caller);
  // T-1296: a privileged agent may list, show, revoke and restore system identities (the daemon
  // checks it from its registered session). `ensure` mints a credential and stays operator-only.
  if (allowPrivilegedAgent && isPrivilegedAgent(caller)) return;
  // The daemon requires its own local-operator proof, so an admin that is not the verified
  // local operator can never reach these routes.
  if (!isLocalOperatorCaller(caller)) {
    throw new GatewayError(403, "system identities require the local operator");
  }
}

async function systemIdentityQuery(
  { deps, req }: Pick<HandlerCtx, "deps" | "req">,
  method: string,
  params: Record<string, unknown>,
  name?: string,
) {
  assertSystemIdentityOperator(req.caller, true);
  if (name !== undefined) parseSystemIdentityName(name);
  if (!deps.daemonQuery) throw new GatewayError(503, "daemon IPC query is unavailable");
  try {
    return ok(await deps.daemonQuery(method, params, req.caller));
  } catch (err) {
    const mapped = mapDaemonQueryError(err);
    // The daemon's NOT_FOUND (-32003) is a missing identity name: surface it as 404, not 502.
    throw mapped.code === -32003 ? new GatewayError(404, mapped.message) : mapped;
  }
}

export const listSystemIdentities: Handler = (ctx) =>
  systemIdentityQuery(ctx, "local.system.list", {});

export const getIdentityAudit: Handler = async (ctx) => {
  assertSystemIdentityOperator(ctx.req.caller, false);
  if (!ctx.deps.daemonQuery) throw new GatewayError(503, "daemon IPC query is unavailable");
  const rawLimit = ctx.req.query.limit;
  let limit = 100;
  if (rawLimit !== undefined) {
    if (!/^\d+$/.test(rawLimit)) {
      throw new GatewayError(400, "limit must be a positive integer");
    }
    const parsed = Number(rawLimit);
    if (!Number.isSafeInteger(parsed) || parsed < 1 || parsed > 512) {
      throw new GatewayError(400, "limit must be between 1 and 512");
    }
    limit = parsed;
  }
  try {
    return ok(await ctx.deps.daemonQuery("local.auth.identity_audit", { limit }, ctx.req.caller));
  } catch (err) {
    throw mapDaemonQueryError(err);
  }
};

export const getIdentityPolicy: Handler = async (ctx) => {
  assertSystemIdentityOperator(ctx.req.caller, false);
  if (!ctx.deps.daemonQuery) throw new GatewayError(503, "daemon IPC query is unavailable");
  try {
    return ok(await ctx.deps.daemonQuery("local.auth.identity_policy.get", {}, ctx.req.caller));
  } catch (err) {
    throw mapDaemonQueryError(err);
  }
};

export const putIdentityPolicy: Handler = async (ctx) => {
  assertSystemIdentityOperator(ctx.req.caller, false);
  const body = parseBody(ctx, identityPolicyPatchSchema);
  if (!ctx.deps.daemonQuery) throw new GatewayError(503, "daemon IPC query is unavailable");
  try {
    return ok(await ctx.deps.daemonQuery("local.auth.identity_policy.set", body, ctx.req.caller));
  } catch (err) {
    throw mapDaemonQueryError(err);
  }
};

export const getSystemIdentity: Handler = (ctx) =>
  systemIdentityQuery(ctx, "local.system.show", { name: ctx.params.name ?? "" }, ctx.params.name);

export const revokeSystemIdentity: Handler = async (ctx) => {
  // The daemon revokes its own credentials; the Gateway revokes the script credentials it issued.
  // Check the credentials store first so a revoke never half-applies.
  assertSystemIdentityOperator(ctx.req.caller, true);
  const credentialDb = requireCredentialDb(ctx.deps);
  const res = await systemIdentityQuery(
    ctx, "local.system.revoke", { name: ctx.params.name ?? "" }, ctx.params.name,
  );
  const agentId = (res.body as { agentId?: unknown } | undefined)?.agentId;
  if (typeof agentId !== "string" || !agentId) {
    throw new GatewayError(502, "daemon revoke returned no agentId");
  }
  await revokeScriptCredentials(await credentialDb(), agentId, nowMs(ctx.deps));
  return res;
};

/**
 * Create or refresh a system identity and hand its script one Gateway `script` credential. The
 * daemon runtime credential that `local.system.ensure` returns is spent here to register the
 * identity's daemon session and is never returned.
 */
export const ensureSystemIdentity: Handler = async (ctx) => {
  const { deps, req } = ctx;
  assertSystemIdentityOperator(req.caller);
  const name = parseSystemIdentityName(ctx.params.name);
  const body = parseBody(ctx, systemIdentityEnsureSchema);
  const credentialDb = requireCredentialDb(deps);
  if (!deps.daemonQuery) throw new GatewayError(503, "daemon IPC query is unavailable");
  let ensured: { agentId?: unknown; name?: unknown; credential?: unknown };
  try {
    ensured = await deps.daemonQuery("local.system.ensure", { name, fingerprint: body.fingerprint }, req.caller);
  } catch (err) {
    const mapped = mapDaemonQueryError(err);
    throw mapped.code === -32003 ? new GatewayError(404, mapped.message) : mapped;
  }
  const agentId = typeof ensured?.agentId === "string" ? ensured.agentId : "";
  const displayName = typeof ensured?.name === "string" ? ensured.name : name;
  if (!agentId) throw new GatewayError(502, "daemon ensure returned no agentId");
  const db = await credentialDb();
  const now = nowMs(deps);
  let binding: { sessionId: string; clientKey: string } | null;
  if (typeof ensured.credential === "string" && ensured.credential) {
    // Re-register the identity's existing daemon session when there is one (the daemon resumes it
    // by client key); a new key would collide with that still-registered session's name.
    const previous = await latestScriptBinding(db, agentId, now, { includeRevoked: true });
    const clientKey = previous?.clientKey ?? `ck_${randomBytes(24).toString("base64url")}`;
    const registered = await requireCommands(deps).submit(
      COMMAND_KINDS.identityRegister,
      {
        agentId,
        name: displayName,
        harness: "other",
        harnessSessionId: `hs_${clientKey}`,
        project: req.caller.project,
        clientKey,
        runtimeCredential: ensured.credential,
        tier: Tier.System,
        // The daemon grants tier system only to an app registration that proves the identity's
        // runtime credential (nexus-identity register); kind agent is refused.
        kind: Kind.App,
      },
      req.caller,
    ) as { sessionId?: unknown };
    if (typeof registered?.sessionId !== "string" || !registered.sessionId) {
      throw new GatewayError(502, "daemon registration returned no sessionId");
    }
    binding = { sessionId: registered.sessionId, clientKey };
  } else {
    binding = await latestScriptBinding(db, agentId, now);
  }
  if (!binding) {
    throw new GatewayError(
      409,
      "system identity already has a daemon credential the Gateway did not issue; revoke and restore it, then ensure again",
    );
  }
  const issued = await issueScriptCredential(
    db,
    { agentId, name: displayName, project: req.caller.project, ...binding },
    { now },
  );
  return ok({ agentId, name: displayName, token: issued.token }, 201);
};

function requireCredentialDb(deps: ApiDeps): NonNullable<ApiDeps["credentialDb"]> {
  if (!deps.credentialDb) throw new GatewayError(503, "the Gateway credential store is unavailable");
  return deps.credentialDb;
}

function nowMs(deps: ApiDeps): number {
  return (deps.now ?? Date.now)();
}

export const restoreSystemIdentity: Handler = (ctx) =>
  systemIdentityQuery(ctx, "local.system.restore", { name: ctx.params.name ?? "" }, ctx.params.name);

export const getAgentLifecycleStatus: Handler = async ({ deps, params, req }) => {
  assertLifecycleOperator(req.caller);
  const query = agentLifecycleStatusQuerySchema.safeParse(req.query);
  if (!query.success) return fail(400, "lifecycle status requires one exact sessionId query");
  const agentId = params.id!;
  const commandId = params.commandId!;
  const { sessionId } = query.data;
  // command_intents is daemon-owned. `local.store.read` is refused under split store authority
  // (every production daemon), so read the exact lifecycle command through its dedicated query.
  if (!deps.daemonQuery) throw new GatewayError(503, "daemon IPC query is unavailable");
  let fetched: { command: LifecycleCommandRow | null };
  try {
    fetched = await deps.daemonQuery<{ command: LifecycleCommandRow | null }>(
      "local.lifecycle.status",
      { commandId },
      req.caller,
    );
  } catch (err) {
    throw mapDaemonQueryError(err);
  }
  const row = fetched?.command ?? undefined;
  const action = row ? LIFECYCLE_ACTION_BY_KIND[String(row.kind)] : undefined;
  if (
    !row || !action
    || row.sessionId !== sessionId
    || !(await lifecycleTargetOwned(deps, agentId, sessionId))
  ) {
    return fail(404, `lifecycle command not found: ${commandId}`, "not_found");
  }
  const status = String(row.status ?? "");
  const error = status === "error" && row.error && typeof row.error === "object"
    ? row.error as Record<string, unknown>
    : undefined;
  const { reason, detail } = deriveLifecycleFailureReason(error);
  return ok({
    commandId,
    agentId,
    sessionId,
    action,
    phase: lifecyclePhase(action, status),
    ...(reason ? { reason } : {}),
    ...(detail ? { detail } : {}),
    revision: Number(row.revision ?? 1),
  });
};

/** One exact, node-local observation for an explicitly authenticated operator policy. */
export const getAgentRecoverySnapshot: Handler = async ({ deps, params, req }) => {
  assertLifecycleOperator(req.caller);
  const query = agentLifecycleStatusQuerySchema.safeParse(req.query);
  if (!query.success) return fail(400, "recovery snapshot requires one exact sessionId query");
  const agentId = params.id!;
  const { sessionId } = query.data;
  if (!(await lifecycleTargetOwned(deps, agentId, sessionId))) {
    return fail(404, "recovery runtime not found", "not_found");
  }
  if (!deps.daemonQuery) throw new GatewayError(503, "daemon IPC query is unavailable");
  let raw: unknown;
  try {
    raw = await deps.daemonQuery("recoverySnapshot", { sessionId }, req.caller);
  } catch (error) {
    throw mapDaemonQueryError(error);
  }
  const parsed = recoverySnapshotSchema.safeParse(raw);
  if (!parsed.success || parsed.data.agentId !== agentId || parsed.data.sessionId !== sessionId) {
    return fail(502, "daemon returned invalid recovery evidence", "bad_gateway");
  }
  const snapshot: RecoverySnapshot = parsed.data;
  return ok(snapshot);
};

export const deleteAgent: Handler = async ({ deps, params, req }) => {
  const id = params.id!;
  const target = agentCommandTarget(id);
  // Three distinct lifecycle ops via query flag:
  //   ?delete=1 → purge everywhere (daemon store + the web console's own Turso conversation)
  //   ?evict=1  → leave every thread (session + process kept)
  //   default / ?kill=1 → kill the process (kill=1) or detach (kill=0); record kept, resumable
  const commands = requireCommands(deps);
  // T-1296 exclusion: agent delete and remove are reserved to the human operator. An agent
  // caller (a privileged admin-tier agent included) may evict but never delete or remove.
  if (!boolParam(req.query.evict) && (req.caller?.kind === Kind.Agent || isPrivilegedAgent(req.caller))) {
    throw new GatewayError(403, "agent delete and remove are reserved to the human operator");
  }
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

export const getThreadMembers: Handler = async ({ deps, params, req }) => {
  const dp = req.caller?.devicePrincipal;
  if (dp) {
    const threadId = await resolveDeviceThreadId(deps, params.name!);
    if (!threadId || !isDeviceResourceAllowed(dp, "thread", threadId)) {
      return fail(403, "thread resource is not granted to owner device", "resource_not_granted");
    }
  }
  const row = deps.canonicalDb
    ? await canonicalThreadMembers(await deps.canonicalDb(), params.name!)
    : await threadMembersFor(await deps.db(), { thread: params.name! });
  return row ? ok(row) : fail(404, `thread not found: ${params.name!}`);
};

export const getThreadHeader: Handler = async ({ deps, params, req }) => {
  const dp = req.caller?.devicePrincipal;
  if (dp) {
    const threadId = await resolveDeviceThreadId(deps, params.name!);
    if (!threadId || !isDeviceResourceAllowed(dp, "thread", threadId)) {
      return fail(403, "thread resource is not granted to owner device", "resource_not_granted");
    }
  }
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

export const getDlqList: Handler = async ({ deps, req }) => {
  const target = req.query.for?.trim() || undefined;
  const since = req.query.since?.trim() || undefined;
  const limitRaw = req.query.limit?.trim();
  const limit = limitRaw ? Number(limitRaw) : undefined;
  if (limit !== undefined && (!Number.isInteger(limit) || limit < 1 || limit > 500)) {
    throw new ValidationError("limit must be an integer between 1 and 500");
  }
  return ok(
    await requireCommands(deps).submit(
      "admin.dlq.list",
      {
        ...(target ? { for: target } : {}),
        ...(since ? { since } : {}),
        ...(limit !== undefined ? { limit } : {}),
      },
      req.caller,
    ),
  );
};

export const postDlqRetry: Handler = async ({ deps, req, params }) => {
  const inFlightId = params.inFlightId?.trim();
  if (!inFlightId) {
    throw new ValidationError("inFlightId is required");
  }
  return ok(
    await requireCommands(deps).submit(
      "admin.dlq.requeue",
      { inFlightId },
      req.caller,
    ),
  );
};

export const deleteDlqDismiss: Handler = async ({ deps, req, params }) => {
  const inFlightId = params.inFlightId?.trim();
  if (!inFlightId) {
    throw new ValidationError("inFlightId is required");
  }
  return ok(
    await requireCommands(deps).submit(
      "admin.dlq.purge",
      { inFlightId, yes: true },
      req.caller,
    ),
  );
};

export const postCatalogRefresh: Handler = async ({ deps, req }) => {
  const body = (req.body ?? {}) as Record<string, unknown>;
  const harness =
    typeof body.harness === "string" && body.harness.trim()
      ? body.harness.trim().toLowerCase()
      : "claude";
  const account =
    typeof body.account === "string" && body.account.trim()
      ? body.account.trim()
      : undefined;
  return ok(
    await requireCommands(deps).submit(
      "admin.catalog.refresh",
      { harness, ...(account ? { account } : {}) },
      req.caller,
    ),
  );
};

export const getHarnessesAvailability: Handler = async ({ deps, req }) => {
  return ok(
    await requireCommands(deps).submit(
      "harness.availability",
      {},
      req.caller,
    ),
  );
};

export const getHarnessModels: Handler = async ({ deps, req, params }) => {
  const kind = params.kind?.trim();
  if (!kind) {
    throw new ValidationError("harness kind is required");
  }
  const refreshRaw = req.query.refresh?.trim().toLowerCase();
  const refresh = refreshRaw === "1" || refreshRaw === "true";
  return ok(
    await requireCommands(deps).submit(
      "harness.models",
      { kind, ...(refresh ? { refresh: true } : {}) },
      req.caller,
    ),
  );
};

export const getSessionIdleStatus: Handler = async ({ deps, req, params }) => {
  const sessionId = params.sessionId?.trim();
  if (!sessionId) {
    throw new ValidationError("sessionId is required");
  }
  const settleRaw = req.query.settleMs?.trim();
  const settleMs = settleRaw ? Number(settleRaw) : 0;
  if (!Number.isInteger(settleMs) || settleMs < 0) {
    throw new ValidationError("settleMs must be a non-negative integer");
  }
  return ok(
    await requireCommands(deps).submit(
      "session.idle_status",
      { sessionId, settleMs },
      req.caller,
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

function secretReferenceLabel(key: string): string {
  const raw = key.replace(/^secret:\/\//, "").replace(/[_-]+/g, " ").trim();
  if (!raw) return key;
  return raw.charAt(0).toUpperCase() + raw.slice(1);
}

/**
 * T-1530: Secrets vault inventory (names/refs only — NEVER values, lengths,
 * hashes, or previews).
 */
export const getAdminSecrets: Handler = async ({ deps, req }) => {
  if (!deps.canonicalDb) throw new GatewayError(503, "canonical Gateway store is unavailable");
  if (req.caller?.devicePrincipal || req.caller?.access === "peer") {
    return fail(403, "admin authority required");
  }
  const keys = await listTransportSecretKeys(await deps.canonicalDb());
  const secrets = keys.map((key) => ({
    ref: key.startsWith("secret://") ? key : `secret://${key}`,
    label: secretReferenceLabel(key),
    linked: true,
    usedBy: [{ kind: "transport" as const, label: "Transport" }],
    agents: [] as Array<{ agentId: string; name: string; project: string | null }>,
  }));
  return ok({ secrets });
};

/**
 * T-1529: Observed proxy activity (bucketed request/error counts + active
 * session routes, strictly body-free and credential-free).
 */
export const getAdminProxyActivity: Handler = async ({ deps, req }) => {
  await waitIfBootstrapping(deps);
  if (req.caller?.devicePrincipal || req.caller?.access === "peer") {
    return fail(403, "admin authority required");
  }
  const bucket = parseProxyActivityBucket(req.query.bucket);
  if (!bucket) {
    return fail(400, "bucket must be 5m, 30m, or 1h");
  }
  const windowHours = intParam(req.query.windowHours);
  const rawAgent = (req.query.agentId ?? req.query.agent ?? req.query.name)?.trim() || undefined;
  let filterAgentId = rawAgent;
  if (rawAgent && !rawAgent.startsWith("a_")) {
    const resolved = await resolveDeviceAgentId(deps, rawAgent);
    if (resolved) filterAgentId = resolved;
  }

  const members = deps.nowStore
    ? deps.nowStore.getMembers({ includeOffline: true }).map((m) => ({
        agentId: m.agentId ?? null,
        sessionId: m.sessionId ?? null,
        name: m.name ?? null,
        remote: Boolean(m.remote),
      }))
    : [];
  const runtimes = deps.nowStore
    ? deps.nowStore.getRuntimes({ includeStopped: true }).map((rt) => ({
        runtimeId: rt.runtimeId ?? null,
        agentId: rt.agentId ?? null,
        name: members.find((m) => m.agentId && m.agentId === rt.agentId)?.name ?? null,
        harness: rt.harness ?? null,
        active: rt.active,
        stoppedAt: rt.stoppedAt ?? null,
        startedAt: rt.startedAt ?? null,
        remote: Boolean(rt.remote),
      }))
    : [];

  return ok(
    await queryAdminProxyActivity({
      nexusHome: deps.proxyNexusHome,
      windowHours,
      bucket,
      agentId: filterAgentId,
      nowMs: deps.now ? deps.now() : Date.now(),
      runtimes,
      members,
    }),
  );
};

/**
 * T-1529: Read-only effective model-traffic proxy routing and interception policy.
 */
export const getAdminProxyPolicy: Handler = async ({ deps, req }) => {
  if (req.caller?.devicePrincipal || req.caller?.access === "peer") {
    return fail(403, "admin authority required");
  }
  return ok(
    resolveEffectiveProxyPolicy({
      nexusHome: deps.proxyNexusHome,
      env: deps.proxyEnv,
    }),
  );
};

/** HTTP and socket subscriptions share this handler. Only the destination resolves a name. */
export function consumerOperation(operation: string): Handler {
  return async ({ req, deps }) => {
    const caller = req.caller;
    if (!caller) throw new GatewayError(401, "bus caller required");
    if (caller.devicePrincipal || caller.access === "peer") {
      throw new GatewayError(403, "consumer authority required");
    }
    if (!req.body || typeof req.body !== "object" || Array.isArray(req.body)) {
      throw new ValidationError("bus request requires a JSON object");
    }
    let body = req.body as Record<string, unknown>;
    if (["origin", "from", "caller", "targetAgentId"].some(field => Object.hasOwn(body, field))) {
      throw new ValidationError("transport identity is not an application field");
    }
    const links = deps.peerLinks?.() ?? gatewayPeerLinkManager();
    const localNode = links?.localNodeName ?? resolveLocalNodeName();
    const routeField = operation === "send" && body.to != null ? "to"
      : operation === "receive" || operation === "send" ? "channel" : undefined;
    const address = routeField && body[routeField];
    if (operation === "send" && body.to != null && body.channel != null) {
      throw new ValidationError("choose one destination");
    }
    let remote: string | undefined;
    if (routeField && typeof address === "string" && address.includes("@")) {
      const target = parseQualifiedRemoteAddress(address);
      if (!target || address !== address.trim()) throw new ValidationError("invalid qualified destination");
      body = { ...body, [routeField]: target.name };
      if (target.node !== localNode) remote = target.node;
    }
    const status =
      operation === "receive" &&
      (body.channel === "sys.agent.status" || body.channel === "sys.permissions");
    if (remote && routeField === "channel" && !status && String(body.channel).startsWith("sys.")) {
      throw new GatewayError(403, "channel is not exported");
    }
    let result: unknown;
    if (remote) {
      if (!links) throw new GatewayError(503, "peer transport unavailable");
      try {
        result = await links.callRpc(remote, "bus." + operation, {
          from: caller.name, kind: caller.kind, body,
        });
      } catch (err) {
        if (err instanceof PeerLinkError) throw new GatewayError(err.status, err.message);
        throw new GatewayError(503, "peer transport unavailable");
      }
    } else {
      if (!deps.daemonQuery) throw new GatewayError(503, "daemon IPC query is unavailable");
      try {
        result = await deps.daemonQuery("bus." + operation, body, caller);
      } catch (error) {
        throw mapDaemonQueryError(error);
      }
    }
    if (status) {
      const page = result as { deliveries: { key: string; expiresAt: number }[] };
      if (!Array.isArray(page?.deliveries)) throw new GatewayError(502, "invalid status response");
      const now = Date.now();
      const deliveries = page.deliveries
        .filter(row => typeof row.key === "string" && row.expiresAt > now
          && deps.nowStore?.canObserveTopicPayloadSync(caller, "now.agent.status", {
            agentId: row.key, remote: Boolean(remote),
          }))
        .map(row => ({ ...row, origin: "nexus@" + (remote ?? localNode) }));
      return ok({ ...page, deliveries });
    }
    return ok(result);
  };
}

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

function parseAgentMemoryId(raw: string | undefined): string {
  if (!raw || !AGENT_MEMORY_ID_RE.test(raw)) {
    throw new ValidationError(
      `invalid agentId ${JSON.stringify(raw ?? "")}: must match ^[a-zA-Z0-9_-]{1,256}$`,
    );
  }
  return raw;
}

export const getAdminMemoryUsage: Handler = async ({ deps, req }) => {
  await waitIfBootstrapping(deps);
  if (req.caller?.devicePrincipal || req.caller?.access === "peer") {
    return fail(403, "admin authority required");
  }
  const nowMs = deps.now ? deps.now() : Date.now();
  const windowHours = intParam(req.query.windowHours);
  const rawAgent = (req.query.agentId ?? req.query.agent ?? req.query.name)?.trim() || undefined;
  let filterAgentId = rawAgent;
  if (rawAgent && !rawAgent.startsWith("a_")) {
    const resolved = await resolveDeviceAgentId(deps, rawAgent);
    if (resolved) filterAgentId = resolved;
  }

  let settings: AgentMemorySettingsLike | null = null;
  if (deps.daemonQuery) {
    try {
      settings = (await deps.daemonQuery(
        "local.settings.agentMemory.get",
        {},
        req.caller,
      )) as AgentMemorySettingsLike;
    } catch {
      settings = null;
    }
  }

  let liveBytesByAgent: Record<string, number> = {};
  if (deps.fetchAgentMemoryBytes) {
    try {
      liveBytesByAgent = (await deps.fetchAgentMemoryBytes()) ?? {};
    } catch {
      liveBytesByAgent = {};
    }
  }

  const roster: MemoryRosterEntry[] = [];
  const seen = new Set<string>();
  if (deps.nowStore) {
    for (const m of deps.nowStore.getMembers({ includeOffline: true })) {
      if (m.remote || !m.agentId || m.kind !== "agent") continue;
      seen.add(m.agentId);
      const presence = (m.presence ?? "").toLowerCase();
      const state: MemoryAgentState =
        presence === "busy" ? "running" : presence === "online" ? "idle" : "stopped";
      const bytes = liveBytesByAgent[m.agentId];
      roster.push({
        agentId: m.agentId,
        name: m.name || m.agentId,
        harness: m.agent ?? null,
        state,
        currentBytes: typeof bytes === "number" ? bytes : null,
      });
    }
  } else if (deps.canonicalDb) {
    try {
      const store = await deps.canonicalDb();
      const res = await store.execute(
        `SELECT d.agent_id, d.name, d.tier, m.metadata_json, r.harness, r.status
         FROM identities_directory_v1 d
         LEFT JOIN identities_metadata_v1 m ON m.agent_id = d.agent_id
         LEFT JOIN core_shared_runtime_status_v1 r ON r.agent_id = d.agent_id
         WHERE d.agent_id IS NOT NULL`,
      );
      for (const row of res.rows) {
        let metaRole = "";
        if (typeof row.metadata_json === "string") {
          try {
            const parsed = JSON.parse(row.metadata_json) as Record<string, unknown>;
            if (typeof parsed.role === "string") metaRole = parsed.role.trim().toLowerCase();
            else if (typeof parsed.kind === "string") metaRole = parsed.kind.trim().toLowerCase();
          } catch {
            // Ignore malformed metadata JSON on best-effort memory roster.
          }
        }
        const tierRole = typeof row.tier === "string" ? row.tier.trim().toLowerCase() : "";
        if (metaRole === "human" || tierRole === "human") continue;
        const aid = typeof row.agent_id === "string" ? row.agent_id.trim() : "";
        if (!aid || seen.has(aid)) continue;
        seen.add(aid);
        const st = typeof row.status === "string" ? row.status.trim().toLowerCase() : "";
        const state: MemoryAgentState =
          st === "busy" ? "running" : st === "online" ? "idle" : "stopped";
        const bytes = liveBytesByAgent[aid];
        roster.push({
          agentId: aid,
          name: (typeof row.name === "string" && row.name.trim()) || aid,
          harness: typeof row.harness === "string" ? row.harness : null,
          state,
          currentBytes: typeof bytes === "number" ? bytes : null,
        });
      }
    } catch {
      // Best-effort roster fallback.
    }
  }

  const tracker = deps.memoryTracker ?? defaultAdminMemoryTracker;
  return ok(
    tracker.snapshot({
      nowMs,
      windowHours,
      agentId: filterAgentId,
      roster,
      settings,
    }),
  );
};

export const getAdminAgentMemory: Handler = async ({ deps, req }) => {
  if (!deps.daemonQuery) {
    throw new GatewayError(503, "daemon IPC query is unavailable");
  }
  try {
    return ok(await deps.daemonQuery("local.settings.agentMemory.get", {}, req.caller));
  } catch (err) {
    throw mapDaemonQueryError(err);
  }
};

export const putAdminAgentMemory: Handler = async ({ deps, req, ...rest }) => {
  if (!deps.daemonQuery) {
    throw new GatewayError(503, "daemon IPC query is unavailable");
  }
  const body = parseBody({ deps, req, ...rest }, agentMemorySettingsSchema);
  try {
    return ok(await deps.daemonQuery("local.settings.agentMemory.set", body, req.caller));
  } catch (err) {
    throw mapDaemonQueryError(err);
  }
};

export const getAdminAgentMemoryAgent: Handler = async ({ deps, req, params }) => {
  if (!deps.daemonQuery) {
    throw new GatewayError(503, "daemon IPC query is unavailable");
  }
  const agentId = parseAgentMemoryId(params.agentId);
  try {
    return ok(await deps.daemonQuery("local.settings.agentMemory.getAgent", { agentId }, req.caller));
  } catch (err) {
    throw mapDaemonQueryError(err);
  }
};

export const putAdminAgentMemoryAgent: Handler = async ({ deps, req, params, ...rest }) => {
  if (!deps.daemonQuery) {
    throw new GatewayError(503, "daemon IPC query is unavailable");
  }
  const agentId = parseAgentMemoryId(params.agentId);
  const body = parseBody({ deps, req, params, ...rest }, agentMemoryAgentOverrideSchema);
  try {
    return ok(
      await deps.daemonQuery("local.settings.agentMemory.setAgent", {
        agentId,
        ...body,
      }, req.caller),
    );
  } catch (err) {
    throw mapDaemonQueryError(err);
  }
};

export const deleteAdminAgentMemoryAgent: Handler = async ({ deps, req, params }) => {
  if (!deps.daemonQuery) {
    throw new GatewayError(503, "daemon IPC query is unavailable");
  }
  const agentId = parseAgentMemoryId(params.agentId);
  try {
    return ok(await deps.daemonQuery("local.settings.agentMemory.deleteAgent", { agentId }, req.caller));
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
    let nodeId: string | undefined;
    let nodeIdError: string | undefined;
    try {
      nodeId = manager.localNodeId;
    } catch (error) {
      if (error instanceof PeerLinkError && error.code === "node_identity_unavailable") {
        nodeIdError = error.message;
      } else {
        throw error;
      }
    }
    return ok({
      node: manager.localNodeName,
      ...(nodeId !== undefined ? { nodeId } : {}),
      ...(nodeIdError !== undefined ? { nodeIdError } : {}),
      ownerName: manager.localOwnerName,
      fingerprint: manager.localFingerprint,
      ...(manager.localNexusVersion ? { localNexusVersion: manager.localNexusVersion } : {}),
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
  if (!deps.canonicalDb) {
    return fail(503, "Gateway peer link store is unavailable", "service_unavailable");
  }
  const db = await deps.canonicalDb();
  const link = await getPeerLink(db, node);
  if (!link) return fail(404, `peer link not found: ${node}`, "not_found");
  const [sharedThreads, remoteAgents] = await Promise.all([
    listPeerSharedThreads(db, node),
    listProjectedRemoteAgents(db, { node }),
  ]);
  return ok({
    link,
    ...(manager.localNexusVersion ? { localNexusVersion: manager.localNexusVersion } : {}),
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
      return fail(error.status, error.message, error.code, error.extra);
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
      return fail(error.status, error.message, error.code, error.extra);
    }
    throw error;
  }
};

export const postLinkRename: Handler = async ({ deps, params, ...rest }) => {
  const body = parseBody({ deps, params, ...rest }, peerLinkRenameSchema);
  const manager = deps.peerLinks?.() ?? gatewayPeerLinkManager();
  if (!manager) {
    return fail(503, "Gateway peer link manager is unavailable", "service_unavailable");
  }
  const node = params.node?.trim().toLowerCase() ?? "";
  if (!node) return fail(400, "peer node name is required", "bad_request");
  try {
    const link = await manager.renameLink(node, body.label);
    return ok({ ok: true, from: node, to: link.node, link });
  } catch (error) {
    if (error instanceof PeerLinkError) {
      return fail(error.status, error.message, error.code, error.extra);
    }
    throw error;
  }
};

export const postLinkMode: Handler = async ({ deps, params, ...rest }) => {
  const body = parseBody({ deps, params, ...rest }, peerLinkModeSchema);
  const manager = deps.peerLinks?.() ?? gatewayPeerLinkManager();
  if (!manager) {
    return fail(503, "Gateway peer link manager is unavailable", "service_unavailable");
  }
  const node = params.node?.trim().toLowerCase() ?? "";
  if (!node) return fail(400, "peer node name is required", "bad_request");
  try {
    const result = await manager.setLinkMode(node, body.mode);
    return ok({ ok: true, ...result });
  } catch (error) {
    if (error instanceof PeerLinkError) {
      return fail(error.status, error.message, error.code, error.extra);
    }
    throw error;
  }
};

export const postLinkVisibility: Handler = async ({ deps, params, ...rest }) => {
  const body = parseBody({ deps, params, ...rest }, peerLinkVisibilitySchema);
  const manager = deps.peerLinks?.() ?? gatewayPeerLinkManager();
  if (!manager) {
    return fail(503, "Gateway peer link manager is unavailable", "service_unavailable");
  }
  const node = params.node?.trim().toLowerCase() ?? "";
  if (!node) return fail(400, "peer node name is required", "bad_request");
  try {
    if (body.visibility !== undefined) {
      const link = await manager.setVisibility(node, body.visibility);
      return ok({ ok: true, link });
    }
    const { link, change } = await manager.changeVisibility(node, { add: body.add, remove: body.remove });
    return ok({ ok: true, link, change });
  } catch (error) {
    if (error instanceof PeerLinkError) {
      return fail(error.status, error.message, error.code, error.extra);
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
  try {
    const inspected = await manager.inspectInviteToken(body.token, body.linkProtocolVersion);
    if (inspected.status === "invalid") {
      return fail(400, "peer invite is invalid", "invite_malformed");
    }
    return ok(inspected);
  } catch (error) {
    if (error instanceof PeerLinkError) {
      return fail(error.status, error.message, error.code, error.extra);
    }
    throw error;
  }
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
      return fail(error.status, error.message, error.code, error.extra);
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
      const result = await manager.addOutboundLink(body.node, body.url, body.token!, mode, {
        ...(body.label ? { label: body.label } : {}),
      });
      return ok({ ...result, localNode: manager.localNodeName }, 201);
    }
    const result = await manager.createInboundLink(body.node, body.token, mode, {
      ...(body.label ? { label: body.label } : {}),
    });
    return ok({ ...result, localNode: manager.localNodeName }, 201);
  } catch (error) {
    if (error instanceof PeerLinkError) {
      return fail(error.status, error.message, error.code, error.extra);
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
      return fail(error.status, error.message, error.code, error.extra);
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
      return fail(error.status, error.message, error.code, error.extra);
    }
    throw error;
  }
};

export const getSessionPresence: Handler = async ({ deps, params, req }) => {
  const manager = deps.peerLinks?.() ?? gatewayPeerLinkManager();
  const sessionId = params.id?.trim() ?? "";
  const agentId = req.query.agentId?.trim() || undefined;
  if (!sessionId) return fail(400, "sessionId is required", "bad_request");
  if (req.caller?.devicePrincipal) {
    const resolvedAgentId = agentId ?? (await resolveDeviceSessionAgentId(deps, sessionId));
    if (!resolvedAgentId || !isDeviceResourceAllowed(req.caller.devicePrincipal, "agent", resolvedAgentId)) {
      return fail(403, "agent resource is not granted to owner device", "resource_not_granted");
    }
  }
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
  if (req.caller.devicePrincipal) {
    if (!isDeviceResourceAllowed(req.caller.devicePrincipal, "agent", target.owner.agentId)) {
      return fail(403, "agent resource is not granted to owner device", "resource_not_granted");
    }
  } else {
    const grants = await canonicalAgentAccessGrantsByAgentId(db, target.owner.agentId).catch(() => []);
    const permitted = boundAcpGrants(grants, req.caller, false);
    if (!canObserveAgentSession(target.owner, req.caller, permitted)) {
      return fail(403, "agent session access required", "forbidden");
    }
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

export const getLinkRelay: Handler = async ({ deps }) => {
  const manager = deps.peerLinks?.() ?? gatewayPeerLinkManager();
  if (!manager) {
    return fail(503, "Gateway peer link manager is unavailable", "service_unavailable");
  }
  return ok(await manager.getRelayConfig());
};

export const putLinkRelay: Handler = async ({ deps, ...rest }) => {
  const body = parseBody({ deps, ...rest }, peerLinkRelayUpdateSchema);
  const manager = deps.peerLinks?.() ?? gatewayPeerLinkManager();
  if (!manager) {
    return fail(503, "Gateway peer link manager is unavailable", "service_unavailable");
  }
  try {
    return ok(await manager.updateRelayConfig(body));
  } catch (error) {
    if (error instanceof PeerLinkError) {
      return fail(error.status, error.message, error.code, error.extra);
    }
    throw error;
  }
};

export const deleteLink: Handler = async ({ deps, params, req }) => {
  const manager = deps.peerLinks?.() ?? gatewayPeerLinkManager();
  if (!manager) {
    return fail(503, "Gateway peer link manager is unavailable", "service_unavailable");
  }
  const node = params.node?.trim().toLowerCase() ?? "";
  if (!node) return fail(400, "peer node name is required", "bad_request");
  const result = await manager.removeLinkDetailed(node, {
    actorKind: "local_admin",
    actorId: req.caller?.name ?? "local-operator",
  });
  if (!result.removed) return fail(404, `peer link not found: ${node}`, "not_found");
  return ok({
    ok: true,
    node: result.node,
    linkId: result.linkId,
    remoteNodeId: result.remoteNodeId ?? null,
    notified: result.notified,
    tombstoned: result.tombstoned,
  });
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
      return fail(error.status, error.message, error.code, error.extra);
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
      return fail(error.status, error.message, error.code, error.extra);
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
      return fail(error.status, error.message, error.code, error.extra);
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
  const tunnelRelay = deps.tunnelRelay?.() ?? gatewayTunnelRelay();
  tunnelRelay?.revokeMember?.(memberId);
  return ok({ ok: true, member });
};

export const getRelayStatus: Handler = async ({ deps }) => {
  const peerRelay = deps.peerRelay?.() ?? gatewayPeerRelay();
  const tunnelRelay = deps.tunnelRelay?.() ?? gatewayTunnelRelay();
  const peerStats = peerRelay ? peerRelay.getStats() : emptyPeerRelayStats(false);
  const tunnelStats = tunnelRelay ? tunnelRelay.getStats() : emptyTunnelRelayStats(false);
  return ok({
    ...peerStats,
    tunnel: tunnelStats,
    requestsPerMinute: tunnelStats.requestsPerMinute,
    activeTunnels: tunnelStats.activeTunnels,
    bytesIn: tunnelStats.bytesIn,
    bytesOut: tunnelStats.bytesOut + peerStats.totalBytesForwarded,
    refusedCount: tunnelStats.refusedCount,
    failedCount:
      tunnelStats.failedCount +
      peerStats.abnormalCloses +
      peerStats.totalDialerTimeouts +
      peerStats.totalSocketErrors,
  });
};

// ── MCP hub provider registry proxy (`/mcp/providers`) ───────────────────────
// Thin translators over `deps.mcpHub`, which binds each provider to the Principal that
// registered it and keeps hub/provider tokens server-side. Order: credential cap (mcp:provide)
// → Hub grant authority (local operators/privileged agents or live Hub `grants.check`) → hub;
// per-provider ownership is enforced by the client. Refusals are recorded in the denial log.
type McpHubCall = (hub: McpHubClient, caller: GatewayCallerIdentity) => Promise<ApiResponse>;

async function withMcpHub(ctx: HandlerCtx, providerId: unknown, call: McpHubCall): Promise<ApiResponse> {
  const caller = ctx.req.caller;
  if (!caller) return fail(401, "missing or invalid Principal");
  const resource = typeof providerId === "string" ? providerId.slice(0, 64) : "";
  if (!principalHasMcpScope(caller, MCP_PROVIDE_SCOPE)) {
    await recordMcpDenial(ctx.deps.mcpAcl, caller, resource, "provide", "scope");
    return fail(403, `missing required scope: ${MCP_PROVIDE_SCOPE}`, "forbidden");
  }
  if (typeof providerId !== "string" || !PROVIDER_ID_PATTERN.test(providerId)) {
    return fail(400, "provider id must match ^[a-z][a-z0-9_]{0,31}$");
  }
  if (!ctx.deps.mcpHub) return fail(503, "MCP hub is not configured or not running", "mcp_hub_unavailable");

  if (!isLocalOperator(caller) && !isPrivilegedAgent(caller)) {
    const identity = hubIdentityFor(caller);
    const origin = hubOriginFor(caller);
    let decision: { allowed: boolean };
    try {
      decision = await ctx.deps.mcpHub.checkToolGrant(identity.agentId, providerId, "*", origin);
    } catch (err) {
      if (err instanceof McpHubUnavailableError) return mcpHubUnavailableResponse(err);
      return fail(503, "MCP hub grant check is unavailable", "mcp_hub_unavailable");
    }
    if (!decision.allowed) {
      await recordMcpDenial(ctx.deps.mcpAcl, caller, providerId, "provide", "acl", null);
      return fail(403, `not allowed to provide '${providerId}'`, "forbidden");
    }
  }

  let res: ApiResponse;
  try {
    res = await call(ctx.deps.mcpHub, caller);
  } catch (err) {
    if (err instanceof McpHubUnavailableError) return mcpHubUnavailableResponse(err);
    throw err;
  }
  // 403 (another Principal's provider) and 409 provider_conflict are ownership refusals.
  const code = (res.body as { error?: { code?: unknown } } | null)?.error?.code;
  if (res.status === 403 || (res.status === 409 && code === "provider_conflict")) {
    await recordMcpDenial(ctx.deps.mcpAcl, caller, providerId, "provide", "owner");
  }
  return res;
}

function bodyProviderId(body: unknown): unknown {
  return body && typeof body === "object" && !Array.isArray(body)
    ? (body as Record<string, unknown>).providerId
    : undefined;
}

export const postMcpProvider: Handler = (ctx) =>
  withMcpHub(ctx, bodyProviderId(ctx.req.body), (hub, caller) => hub.registerProvider(caller, ctx.req.body));

export const postMcpProviderHeartbeat: Handler = (ctx) =>
  withMcpHub(ctx, ctx.params.id, (hub, caller) => hub.heartbeat(caller, ctx.params.id!, ctx.req.body));

export const putMcpProviderCatalog: Handler = (ctx) =>
  withMcpHub(ctx, ctx.params.id, (hub, caller) => hub.updateCatalog(caller, ctx.params.id!, ctx.req.body));

export const deleteMcpProvider: Handler = (ctx) =>
  withMcpHub(ctx, ctx.params.id, (hub, caller) => hub.unregister(caller, ctx.params.id!, ctx.req.query));

export const postMcpProviderPoll: Handler = (ctx) =>
  withMcpHub(ctx, ctx.params.id, (hub, caller) => hub.poll(caller, ctx.params.id!, ctx.req.body, ctx.req.query));

export const postMcpProviderResult: Handler = (ctx) =>
  withMcpHub(ctx, ctx.params.id, (hub, caller) =>
    hub.submitResult(caller, ctx.params.id!, ctx.params.requestId!, ctx.req.body));

// ── MCP access-control list (`/mcp/acl`) ─────────────────────────────────────
// Local operators only (local locality + Admin tier + admin:*): a remote Admin Principal must
// not be able to edit the ACL and authorize itself. Route policy enforces the same at the edge;
// this check is authoritative and keeps the pure router safe on its own.
const MCP_ACL_LIST_DEFAULT_LIMIT = 50;
const MCP_ACL_LIST_MAX_LIMIT = 500;
/** Preview work bound: agents × concrete resources evaluated. */
export const MCP_ACL_PREVIEW_MAX_PAIRS = 20_000;
const MCP_ACL_PREVIEW_MAX_AGENTS = 2_000;

function mcpAclOperatorFailure(caller: GatewayCallerIdentity | undefined): ApiResponse | undefined {
  if (!caller) return fail(401, "missing or invalid Principal");
  if (!principalMeetsTier(caller, Tier.Admin) || !principalHasScope(caller, "admin:*")) {
    return fail(403, "requires admin tier and admin:* scope", "forbidden");
  }
  if ((caller.locality ?? Locality.Local) !== Locality.Local) {
    return fail(403, "requires a local operator", "forbidden");
  }
  // Same operator notion as the metadata.role guard: a local human or (T-1296) a privileged agent,
  // never another agent. A privileged agent already holds operator authority.
  if (!isLocalOperator(caller) && !isPrivilegedAgent(caller)) {
    return fail(403, "requires a local human operator or a privileged agent", "forbidden");
  }
  return undefined;
}

function mcpAclUnavailable(): ApiResponse {
  return fail(503, "MCP access control audit store is not configured", "mcp_acl_unavailable");
}

function mcpAclRetired(): ApiResponse {
  return fail(
    410,
    "Gateway MCP ACL is retired; Nexus MCP Hub (/api/v1/mcp/grants) is the sole grant authority",
    "mcp_acl_retired",
  );
}

function listLimit(raw: string | undefined): number | ApiResponse {
  if (raw === undefined) return MCP_ACL_LIST_DEFAULT_LIMIT;
  if (!/^[0-9]{1,4}$/.test(raw) || Number(raw) < 1 || Number(raw) > MCP_ACL_LIST_MAX_LIMIT) {
    return fail(400, `limit must be an integer from 1 to ${MCP_ACL_LIST_MAX_LIMIT}`);
  }
  return Number(raw);
}

export const getMcpAcl: Handler = async (ctx) => {
  const denied = mcpAclOperatorFailure(ctx.req.caller);
  if (denied) return denied;
  return mcpAclRetired();
};

export const putMcpAcl: Handler = async (ctx) => {
  const denied = mcpAclOperatorFailure(ctx.req.caller);
  if (denied) return denied;
  return mcpAclRetired();
};

export const getMcpAclAudit: Handler = async (ctx) => {
  const denied = mcpAclOperatorFailure(ctx.req.caller);
  if (denied) return denied;
  if (!ctx.deps.mcpAcl) return mcpAclUnavailable();
  const limit = listLimit(ctx.req.query.limit);
  if (typeof limit !== "number") return limit;
  const includeDoc = ctx.req.query.includeDoc === "true";
  const rows = await ctx.deps.mcpAcl.audit(limit);
  return ok({
    entries: rows.map((row) => ({
      revision: row.revision,
      actor: row.actor,
      at: row.at,
      changes: row.changes,
      ...(includeDoc ? { acl: row.acl } : {}),
    })),
  });
};

export const getMcpAclDenials: Handler = async (ctx) => {
  const denied = mcpAclOperatorFailure(ctx.req.caller);
  if (denied) return denied;
  if (!ctx.deps.mcpAcl) return mcpAclUnavailable();
  const limit = listLimit(ctx.req.query.limit);
  if (typeof limit !== "number") return limit;
  const subject = ctx.req.query.subject;
  if (subject !== undefined && (!subject || subject.length > 300)) return fail(400, "subject must be 1-300 characters");
  return ok({ entries: await ctx.deps.mcpAcl.denials({ limit, ...(subject ? { subject } : {}) }) });
};

/** Hub tool names (hub-local `<provider>__<tool>` only), or undefined when the hub is unusable. */
async function currentHubTools(ctx: HandlerCtx): Promise<string[] | undefined> {
  if (!ctx.deps.mcpHub || !ctx.req.caller) return undefined;
  try {
    return (await ctx.deps.mcpHub.listTools(ctx.req.caller))
      .map((tool) => tool.name)
      .filter((name) => isHubToolName(name));
  } catch {
    return undefined;
  }
}

export const getMcpAclEffective: Handler = async (ctx) => {
  const denied = mcpAclOperatorFailure(ctx.req.caller);
  if (denied) return denied;
  return mcpAclRetired();
};

export const postMcpAclPreview: Handler = async (ctx) => {
  const denied = mcpAclOperatorFailure(ctx.req.caller);
  if (denied) return denied;
  return mcpAclRetired();
};

// ── Nexus-owned MCP Hub grants (`/mcp/grants`, T-921) ────────────────────────
// Thin local-human-operator-only pass-through to Nexus daemon; Gateway and Lens
// hold zero grant storage or evaluation logic.

export const getMcpGrants: Handler = async (ctx) => {
  const denied = mcpAclOperatorFailure(ctx.req.caller);
  if (denied) return denied;
  const agent = ctx.req.query.agent?.trim();
  const provider = ctx.req.query.provider?.trim();
  return ok(
    await requireCommands(ctx.deps).submit(
      COMMAND_KINDS.mcpHubList,
      {
        ...(agent ? { agent } : {}),
        ...(provider ? { provider } : {}),
      },
      ctx.req.caller,
    ),
  );
};

export const postMcpGrant: Handler = async (ctx) => {
  const denied = mcpAclOperatorFailure(ctx.req.caller);
  if (denied) return denied;
  const body = parseBody(ctx, mcpGrantSetSchema);
  const res = await requireCommands(ctx.deps).submit(
    COMMAND_KINDS.mcpHubGrant,
    body,
    ctx.req.caller,
  );
  if ((res as { changed?: unknown } | null)?.changed === true) {
    const rev = (res as { revision?: unknown } | null)?.revision;
    publishMcpHubChange("grants", typeof rev === "number" ? rev : undefined, gatewayChangeBus);
  }
  return ok(res);
};

export const postMcpRevoke: Handler = async (ctx) => {
  const denied = mcpAclOperatorFailure(ctx.req.caller);
  if (denied) return denied;
  const body = parseBody(ctx, mcpGrantSetSchema);
  const res = await requireCommands(ctx.deps).submit(
    COMMAND_KINDS.mcpHubRevoke,
    body,
    ctx.req.caller,
  );
  if ((res as { changed?: unknown } | null)?.changed === true) {
    const rev = (res as { revision?: unknown } | null)?.revision;
    publishMcpHubChange("grants", typeof rev === "number" ? rev : undefined, gatewayChangeBus);
  }
  return ok(res);
};

export const postMcpGrantReset: Handler = async (ctx) => {
  const denied = mcpAclOperatorFailure(ctx.req.caller);
  if (denied) return denied;
  const body = parseBody(ctx, mcpGrantResetSchema);
  const res = await requireCommands(ctx.deps).submit(
    COMMAND_KINDS.mcpHubReset,
    body,
    ctx.req.caller,
  );
  const removed = (res as { removedCount?: unknown } | null)?.removedCount;
  if (typeof removed === "number" && removed > 0) {
    const rev = (res as { revision?: unknown } | null)?.revision;
    publishMcpHubChange("grants", typeof rev === "number" ? rev : undefined, gatewayChangeBus);
  }
  return ok(res);
};

export const getMcpGrantEffective: Handler = async (ctx) => {
  const denied = mcpAclOperatorFailure(ctx.req.caller);
  if (denied) return denied;
  const agent = ctx.req.query.agent?.trim();
  if (!agent) return fail(400, "agent query parameter is required");
  return ok(
    await requireCommands(ctx.deps).submit(
      COMMAND_KINDS.mcpHubEffective,
      { agent },
      ctx.req.caller,
    ),
  );
};

export const getMcpGrantAudit: Handler = async (ctx) => {
  const denied = mcpAclOperatorFailure(ctx.req.caller);
  if (denied) return denied;
  let limit: number | undefined;
  if (ctx.req.query.limit !== undefined) {
    const raw = ctx.req.query.limit;
    if (!/^[0-9]{1,3}$/.test(raw) || Number(raw) < 1 || Number(raw) > 200) {
      return fail(400, "limit must be an integer from 1 to 200");
    }
    limit = Number(raw);
  }
  return ok(
    await requireCommands(ctx.deps).submit(
      COMMAND_KINDS.mcpHubAudit,
      { ...(limit !== undefined ? { limit } : {}) },
      ctx.req.caller,
    ),
  );
};

export const getMcpGrantGlobal: Handler = async (ctx) => {
  const denied = mcpAclOperatorFailure(ctx.req.caller);
  if (denied) return denied;
  return ok(
    await requireCommands(ctx.deps).submit(
      COMMAND_KINDS.mcpHubGlobal,
      {},
      ctx.req.caller,
    ),
  );
};

export const postMcpGrantGlobal: Handler = async (ctx) => {
  const denied = mcpAclOperatorFailure(ctx.req.caller);
  if (denied) return denied;
  const body = parseBody(ctx, mcpGrantSetGlobalSchema);
  const res = await requireCommands(ctx.deps).submit(
    COMMAND_KINDS.mcpHubSetGlobal,
    body,
    ctx.req.caller,
  );
  if ((res as { changed?: unknown } | null)?.changed === true) {
    const rev = (res as { revision?: unknown } | null)?.revision;
    publishMcpHubChange("grants", typeof rev === "number" ? rev : undefined, gatewayChangeBus);
  }
  return ok(res);
};

export const postMcpGrantMigrateAuthority: Handler = async (ctx) => {
  const denied = mcpAclOperatorFailure(ctx.req.caller);
  if (denied) return denied;
  const body = ctx.req.body === undefined ? {} : parseBody(ctx, mcpGrantMigrateAuthoritySchema);
  const hubToolNames = await currentHubTools(ctx);
  const legacyAclGrants = await extractLegacyGatewayMcpAclGrants({
    db: ctx.deps.canonicalDb ?? (async () => (await ctx.deps.db()).$client),
    knownAgents: ctx.deps.mcpAcl
      ? () => ctx.deps.mcpAcl!.knownAgents(MCP_ACL_PREVIEW_MAX_AGENTS)
      : undefined,
    hubToolNames,
  });
  const mergedExternalGrants = [
    ...(body.externalGrants ?? []),
    ...legacyAclGrants,
  ];
  const res = await requireCommands(ctx.deps).submit(
    COMMAND_KINDS.mcpHubMigrateAuthority,
    {
      ...body,
      externalGrants: mergedExternalGrants,
    },
    ctx.req.caller,
  );
  const imported = (res as { importedCount?: unknown } | null)?.importedCount;
  if (typeof imported === "number" && imported > 0) {
    const rev = (res as { revision?: unknown } | null)?.revision;
    publishMcpHubChange("grants", typeof rev === "number" ? rev : undefined, gatewayChangeBus);
  }
  return ok(res);
};
