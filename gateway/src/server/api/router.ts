// The public HTTP API router — framework-agnostic + dependency-injected.
//
// `handle(req, deps)` is the router-backed public API in one pure function: it matches
// `req.method` + `req.path` against a DECLARATIVE route table, requires a resolved
// gateway Principal for protected routes, runs the matched handler (which validates + dispatches to
// command ingress or a `@server/read` query), and maps any failure to an HTTP
// status with a leak-free body. `req` is the plain `ApiRequest` shape (NOT the
// framework `Request`) and `deps = { db, commands }` where `db` is a LAZY getter
// (built only when a read handler runs), so tests inject a seeded read-view
// getter and command spies and drive this directly.
//
// The router holds NO business logic and never writes the DB — those invariants
// live in the handlers (each a thin translator). This file only routes, guards,
// and maps errors.
import type { ApiRequest, ApiResponse, ApiDeps, Handler, HandlerCtx } from "./http";
import { extractPreconditionDetails, fail, GatewayError, ok, ValidationError } from "./http";
import * as h from "./handlers";
import * as accountsH from "./accountsHandlers";
import * as pluginsH from "./pluginsHandlers";
import * as jobsH from "./jobsHandlers";
import * as lensStoreH from "./lensStoreHandlers";
import { LENS_STORE_OPEN } from "./lensStoreOpen";
import * as identities from "./identities";
import * as ownerProfile from "./ownerProfile";
import * as im from "./imHandlers";
import * as voiceH from "./voiceHandlers";
import {
  ACCOUNT_REMOVAL_ERROR_CODES,
  createPluginAccountsProvider,
  type AccountRemovalErrorCode,
} from "@server/accounts/provider";
import { ACP_CONFIG_METHODS, ACP_READ_METHODS } from "../acp/session";
import { COMMAND_KINDS } from "@server/command/ingress";
import { HOOK_EVENTS } from "@server/hooks/events";
import { DaemonIpcError } from "@server/daemon/ipc";
import { GatewayPluginDbError } from "@server/store/pluginDbClient";
import { sanitizeStatusErrorClass } from "@server/store/storageErrors";
import { canonicalSessionEventsCapability, canonicalSessionEventsOperation, sessionStreamSecuritySchemes } from "../stream/sessionStreamContract";

export type { ApiRequest, ApiResponse, ApiDeps, ReadDbGetter } from "./http";

// ── route table ───────────────────────────────────────────────────────────────
interface Route {
  method: string;
  /** Path pattern under `/api/v1`, with `:param` segments (e.g. `/threads/:name/history`). */
  pattern: string;
  handler: Handler;
  /** Edge auth required? Defaults to true; `false` for health and signed HMAC ingress. */
  auth?: boolean;
  /** Registry projection metadata for capabilities/openapi. */
  projection: RouteProjection;
}

class StoreProbeTimeoutError extends Error {
  constructor() {
    super("store probe timed out");
    this.name = "StoreProbeTimeoutError";
  }
}

function isStoreBusyError(err: unknown): boolean {
  if (err instanceof StoreProbeTimeoutError) return true;
  if (err instanceof GatewayPluginDbError) {
    return (
      err.kind === "rate_limited"
      || err.kind === "timeout"
      || err.kind === "resource_exhausted"
    );
  }
  return false;
}

// Share the underlying readiness read while storage is busy. A timed-out HTTP
// request cannot cancel SQLite, so keep that read until it actually settles.
type CanonicalStoreGetter = NonNullable<ApiDeps["canonicalDb"]>;
const storeProbes = new WeakMap<CanonicalStoreGetter, Promise<unknown>>();
async function probeCanonicalStore(getStore: CanonicalStoreGetter) {
  let probe = storeProbes.get(getStore);
  if (!probe) {
    probe = Promise.resolve().then(getStore).then(db => db.execute("SELECT 1"))
      .finally(() => storeProbes.delete(getStore));
    probe.catch(() => {});
    storeProbes.set(getStore, probe);
  }
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    await Promise.race([probe, new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new StoreProbeTimeoutError()), 250);
    })]);
  } finally { clearTimeout(timer); }
}

const PREFIX = "/api/v1";

interface RouteProjection {
  transport?: "custom-websocket";
  read?: string;
  command?: string;
  commands?: string[];
  credential?: string;
  status?: number;
}

export interface RestCapabilityRoute extends RouteProjection {
  method: string;
  path: string;
  auth: boolean;
}

type ProjectedRoute = Omit<Route, "handler">;

// Declarative: one row per endpoint. READS -> read-view (GET); WRITES/OPS ->
// command ingress (POST/DELETE).
// Breadth is cheap here: adding a daemon capability is one row + one thin
// handler. Order matters only for overlap; patterns are
// disjoint by design (static segments distinguish e.g. `/agents/:id` from
// `/agents/:id/metadata`, longest-static wins via specificity sort below).
const lensStoreOrClosed = (handler: Handler): Handler =>
  LENS_STORE_OPEN ? handler : async () => fail(404, "not available", "not_available");

const ROUTES: Route[] = [
  ...["register", "send", "receive", "ack", "nack", "create", "subscribe", "dlq"].map(operation => ({
    method: "POST", pattern: "/bus/" + operation,
    projection: { command: "bus." + operation }, handler: h.consumerOperation(operation),
  })),
  // T-1866 / T-1858: local-operator-only zero-restart plugin lifecycle surface
  { method: "GET", pattern: "/plugins", projection: { read: "plugins.list" }, handler: pluginsH.listPlugins },
  { method: "POST", pattern: "/plugins/:id/enable", projection: { command: "plugins.enable" }, handler: pluginsH.enablePlugin },
  { method: "POST", pattern: "/plugins/:id/disable", projection: { command: "plugins.disable" }, handler: pluginsH.disablePlugin },
  { method: "POST", pattern: "/plugins/:id/upgrade", projection: { command: "plugins.upgrade" }, handler: pluginsH.upgradePlugin },
  { method: "POST", pattern: "/plugins/:id/remove", projection: { command: "plugins.remove" }, handler: pluginsH.removePlugin },
  // Scheduled reminder jobs in Nexus core
  { method: "GET", pattern: "/jobs", projection: { read: "jobs.list" }, handler: jobsH.listJobs },
  { method: "POST", pattern: "/jobs", projection: { command: "jobs.create" }, handler: jobsH.createJob },
  { method: "GET", pattern: "/jobs/:id", projection: { read: "jobs.get" }, handler: jobsH.getJob },
  { method: "PATCH", pattern: "/jobs/:id", projection: { command: "jobs.update" }, handler: jobsH.updateJob },
  { method: "DELETE", pattern: "/jobs/:id", projection: { command: "jobs.delete" }, handler: jobsH.deleteJob },
  { method: "POST", pattern: "/jobs/:id/pause", projection: { command: "jobs.pause" }, handler: jobsH.pauseJob },
  { method: "POST", pattern: "/jobs/:id/resume", projection: { command: "jobs.resume" }, handler: jobsH.resumeJob },
  { method: "POST", pattern: "/jobs/:id/run", projection: { command: "jobs.runNow" }, handler: jobsH.runJobNow },
  { method: "GET", pattern: "/jobs/:id/runs", projection: { read: "jobs.runs" }, handler: jobsH.listJobRuns },
  // First-class routed Lens store (SQL-free, DB-agnostic, caller-authenticated)
  { method: "POST", pattern: "/lens/store/read", projection: { read: "lens.store.read" }, handler: lensStoreOrClosed(lensStoreH.readLensStore) },
  { method: "POST", pattern: "/lens/store/batch", projection: { command: "lens.store.batch" }, handler: lensStoreOrClosed(lensStoreH.batchLensStore) },
  { method: "GET", pattern: "/lens/store/receipts/:mutationId", projection: { read: "lens.store.receipt" }, handler: lensStoreOrClosed(lensStoreH.getLensReceipt) },
  { method: "GET", pattern: "/lens/store/changes", projection: { read: "lens.store.changes" }, handler: lensStoreOrClosed(lensStoreH.getLensChanges) },
  // T-1310 §9.3 + T-1811: neutral provider-agnostic accounts, sign-in & identity attachment surface
  { method: "GET", pattern: "/accounts", projection: { read: "accounts.list" }, handler: accountsH.listAccounts },
  { method: "GET", pattern: "/accounts/login/harnesses", projection: { read: "accounts.login.harnesses" }, handler: accountsH.listLoginHarnesses },
  { method: "POST", pattern: "/accounts/login/start", projection: { command: "accounts.login.start" }, handler: accountsH.startAccountLogin },
  { method: "GET", pattern: "/accounts/login/:loginId", projection: { read: "accounts.login.status" }, handler: accountsH.getAccountLoginStatus },
  { method: "POST", pattern: "/accounts/login/:loginId/cancel", projection: { command: "accounts.login.cancel" }, handler: accountsH.cancelAccountLogin },
  { method: "GET", pattern: "/accounts/opencode/keys", projection: { read: "accounts.opencode.keys.list" }, handler: accountsH.listOpenCodeKeys },
  { method: "POST", pattern: "/accounts/opencode/keys/check", projection: { command: "accounts.opencode.keys.check" }, handler: accountsH.checkOpenCodeKey },
  { method: "PUT", pattern: "/accounts/opencode/keys/:providerId", projection: { command: "accounts.opencode.keys.set" }, handler: accountsH.saveOpenCodeKey },
  { method: "DELETE", pattern: "/accounts/opencode/keys/:providerId", projection: { command: "accounts.opencode.keys.delete" }, handler: accountsH.removeOpenCodeKey },
  { method: "GET", pattern: "/accounts/:id/removal", projection: { read: "accounts.removal" }, handler: accountsH.getAccountRemoval },
  { method: "DELETE", pattern: "/accounts/:id", projection: { command: "accounts.remove" }, handler: accountsH.removeAccount },
  { method: "GET", pattern: "/accounts/:id", projection: { read: "accounts.get" }, handler: accountsH.getAccount },
  { method: "PATCH", pattern: "/accounts/:id/label", projection: { command: "accounts.rename" }, handler: accountsH.renameAccountLabel },
  { method: "PATCH", pattern: "/accounts/:id/proxy", projection: { command: "accounts.setProxy" }, handler: accountsH.setAccountProxy },
  { method: "POST", pattern: "/accounts/:id/pause", projection: { command: "accounts.pause" }, handler: accountsH.pauseAccount },
  { method: "POST", pattern: "/accounts/:id/resume", projection: { command: "accounts.resume" }, handler: accountsH.resumeAccount },
  { method: "POST", pattern: "/accounts/:id/refresh-usage", projection: { command: "accounts.refreshUsage" }, handler: accountsH.refreshAccountUsage },
  { method: "GET", pattern: "/identities/:agentId/proxy", projection: { read: "identities.proxy.get" }, handler: accountsH.getIdentityProxy },
  { method: "PATCH", pattern: "/identities/:agentId/proxy", projection: { command: "identities.proxy.set" }, handler: accountsH.setIdentityProxy },
  { method: "POST", pattern: "/identities/:agentId/accounts/attach", projection: { command: "identities.accounts.attach" }, handler: accountsH.attachIdentityAccount },
  { method: "DELETE", pattern: "/identities/:agentId/accounts/:harness", projection: { command: "identities.accounts.detach" }, handler: accountsH.detachIdentityAccount },
  { method: "GET", pattern: "/health/live", auth: false, projection: { read: "health.live" },
    handler: async () => ok({ status: "ok" }) },
  // health (unauthenticated probe)
  // Health exercises the canonical Gateway store. Legacy fixtures may still inject the old read
  // view, but production must not make daemon presentation reads part of Gateway readiness.
  { method: "GET", pattern: "/health", auth: false, projection: { read: "health" }, handler: async ({ deps }) => {
      try {
        if (deps.canonicalDb) {
          await probeCanonicalStore(deps.canonicalDb);
        } else {
          const db = await deps.db();
          await (db as { $client: { execute(sql: string): Promise<unknown> } }).$client.execute("SELECT 1");
        }
        const projection = sanitizeProjectionStatus(deps.projectionStatus?.());
        const hooks = sanitizeHookStatus(deps.hookStatus?.());
        const storageDiagnostics = sanitizeStorageDiagnostics(deps.storageStatus?.());
        return {
          status: 200,
          body: {
            status: "ok",
            store: deps.canonicalDb ? "gateway" : "legacy",
            permissionsVersion: 1,
            ...(projection ? { projection } : {}),
            ...(hooks ? { hooks } : {}),
            ...(storageDiagnostics ? storageDiagnostics : {}),
          },
        };
      } catch (e) {
        if (isStoreBusyError(e)) {
          return {
            status: 503,
            body: {
              status: "degraded",
              store: "busy",
              detail: "backpressure",
            },
          };
        }
        return {
          status: 503,
          body: {
            status: "degraded",
            store: "unreachable",
            detail: sanitizeStatusErrorClass(e, "store_unavailable"),
          },
        };
      }
    } },
  { method: "GET", pattern: "/projection/status", auth: false, projection: { read: "projection.status" }, handler: async ({ deps }) => {
      const live = sanitizeProjectionStatus(deps.projectionStatus?.());
      const storageDiagnostics = sanitizeStorageDiagnostics(deps.storageStatus?.());
      const base = live ?? {
        status: "ok" as const,
        lastError: null,
        since: null,
        throughSeq: null,
        daemonEpoch: null,
        consecutiveFailures: 0,
      };
      return ok(storageDiagnostics ? { ...base, ...storageDiagnostics } : base);
    } },
  { method: "GET", pattern: "/hooks/status", auth: false, projection: { read: "hooks.status" }, handler: async ({ deps }) => {
      const live = sanitizeHookStatus(deps.hookStatus?.());
      if (live) return ok(live);
      return ok({
        status: "ok" as const,
        lastError: null,
        since: null,
        consecutiveFailures: 0,
        pendingReceipts: 0,
        abandonedReceipts: 0,
      });
    } },
  { method: "GET", pattern: "/capabilities", projection: { read: "rest.capabilities" }, handler: getCapabilities },
  { method: "GET", pattern: "/openapi", projection: { read: "rest.openapi" }, handler: getOpenApi },

  // ── reads (read-view) ──
  { method: "GET", pattern: "/threads", projection: { read: "thread.list" }, handler: h.getThreads },
  { method: "GET", pattern: "/threads/:name/header", projection: { read: "thread.header" }, handler: h.getThreadHeader },
  { method: "GET", pattern: "/threads/:name/history", projection: { read: "thread.history" }, handler: h.getThreadHistory },
  { method: "GET", pattern: "/threads/:name/members", projection: { read: "thread.members" }, handler: h.getThreadMembers },
  { method: "GET", pattern: "/dms/recency", projection: { read: "history" }, handler: h.getDmRecency },
  { method: "GET", pattern: "/dms/:name/history", projection: { read: "dm.history" }, handler: h.getDmHistory },
  { method: "GET", pattern: "/history", projection: { read: "history" }, handler: h.getHistory },
  { method: "GET", pattern: "/members", projection: { read: "member.list" }, handler: h.getMembers },
  { method: "GET", pattern: "/search", projection: { read: "search.messages" }, handler: h.getSearch },
  { method: "GET", pattern: "/topics", projection: { read: "topic.list" }, handler: h.getTopics },
  { method: "GET", pattern: "/notifications", projection: { read: "notification.list" }, handler: h.getNotifications },
  { method: "GET", pattern: "/notifications/feed", projection: { read: "notification.feed" }, handler: h.getNotificationsFeed },
  { method: "GET", pattern: "/routing-rules", projection: { read: "routing_rules.list" }, handler: h.getRoutingRules },
  { method: "GET", pattern: "/projects", projection: { read: "project.list" }, handler: h.getProjects },
  { method: "GET", pattern: "/identities", projection: { read: "identities.list" }, handler: identities.getIdentities },
  { method: "GET", pattern: "/identities/resolve", projection: { read: "identities.resolve" }, handler: identities.resolveIdentity },
  { method: "GET", pattern: "/owner/profile", projection: { read: "owner.profile.get" }, handler: ownerProfile.getOwnerProfile },
  { method: "PATCH", pattern: "/owner/profile", projection: { command: "owner.profile.update" }, handler: ownerProfile.patchOwnerProfile },
  { method: "GET", pattern: "/whoami", projection: { read: "identity.whoami" }, handler: h.getWhoami },
  { method: "GET", pattern: "/messages/:id/metadata", projection: { read: "metadata.get" }, handler: h.getMessageMetadata },
  { method: "GET", pattern: "/messages/:id", projection: { read: "message.get" }, handler: h.getMessage },
  { method: "GET", pattern: "/sessions/:id/metadata", projection: { read: "metadata.get" }, handler: h.getSessionMetadata },
  { method: "GET", pattern: "/threads/:name/metadata", projection: { read: "metadata.get" }, handler: h.getThreadMetadata },
  { method: "GET", pattern: "/agents/:id/activity", projection: { read: "agent.activity_history" }, handler: h.getAgentActivityHistory },
  { method: "GET", pattern: "/agents/:id/metadata", projection: { read: "metadata.get" }, handler: h.getAgentMetadata },
  { method: "GET", pattern: "/agents/:id", projection: { read: "agent.show" }, handler: h.getAgent },
  { method: "GET", pattern: "/agents/:id/lifecycle/:commandId", projection: { read: "agent.lifecycle.status" }, handler: h.getAgentLifecycleStatus },
  { method: "GET", pattern: "/system-identities", projection: { read: "local.system.list" }, handler: h.listSystemIdentities },
  { method: "GET", pattern: "/system-identities/:name", projection: { read: "local.system.show" }, handler: h.getSystemIdentity },
  { method: "POST", pattern: "/system-identities/:name/revoke", projection: { command: "local.system.revoke" }, handler: h.revokeSystemIdentity },
  { method: "POST", pattern: "/system-identities/:name/restore", projection: { command: "local.system.restore" }, handler: h.restoreSystemIdentity },
  { method: "POST", pattern: "/system-identities/:name/ensure", projection: { command: "local.system.ensure", status: 201 }, handler: h.ensureSystemIdentity },
  { method: "GET", pattern: "/auth/identity-audit", projection: { read: "local.auth.identity_audit" }, handler: h.getIdentityAudit },
  { method: "GET", pattern: "/auth/identity-policy", projection: { read: "local.auth.identity_policy.get" }, handler: h.getIdentityPolicy },
  { method: "PUT", pattern: "/auth/identity-policy", projection: { command: "local.auth.identity_policy.set" }, handler: h.putIdentityPolicy },
  { method: "GET", pattern: "/agents/:id/recovery", projection: { read: "recoverySnapshot" }, handler: h.getAgentRecoverySnapshot },
  { method: "GET", pattern: "/agents/:id/runtimes", projection: { read: "agent.runtimes" }, handler: h.getAgentRuntimes },
  { method: "GET", pattern: "/runtimes", projection: { read: "agent.runtimes" }, handler: h.getRuntimes },
  { method: "GET", pattern: "/subagents/recent", projection: { read: "subagents.recent" }, handler: h.getRecentSubagents },
  { method: "GET", pattern: "/sessions/:id/subagents", projection: { read: "subagents.recent" }, handler: h.getSessionSubagents },
  { method: "GET", pattern: "/hooks", projection: { read: "hooks.list" }, handler: h.getHooks },
  { method: "GET", pattern: "/hooks/public-key", projection: { read: "hooks.publicKey" }, handler: h.getHookPublicKey },
  { method: "GET", pattern: "/hooks/audit", projection: { read: "hooks.audit" }, handler: h.getHookAudit },

  // ── writes / ops (command ingress) ──
  { method: "POST", pattern: "/notify", auth: false, projection: { command: COMMAND_KINDS.notificationNotify }, handler: h.postNotify },
  { method: "POST", pattern: "/notifications", projection: { command: COMMAND_KINDS.notificationSend, status: 201 }, handler: h.postNotification },
  { method: "POST", pattern: "/notifications/read", projection: { command: "notification.mark_read" }, handler: h.postNotificationsRead },
  { method: "POST", pattern: "/messages", projection: { command: COMMAND_KINDS.messagePostSend }, handler: h.postMessage },
  { method: "PATCH", pattern: "/messages/:id/metadata", projection: { command: COMMAND_KINDS.metadataSet }, handler: h.patchMessageMetadata },
  { method: "PATCH", pattern: "/sessions/:id/metadata", projection: { command: COMMAND_KINDS.metadataSet }, handler: h.patchSessionMetadata },
  { method: "PATCH", pattern: "/threads/:name/metadata", projection: { command: COMMAND_KINDS.metadataSet }, handler: h.patchThreadMetadata },
  { method: "PATCH", pattern: "/agents/:id/metadata", projection: { command: COMMAND_KINDS.metadataSet }, handler: h.patchAgentMetadata },

  { method: "POST", pattern: "/agents", projection: { command: COMMAND_KINDS.adminSpawn, status: 201 }, handler: h.postAgent },
  { method: "POST", pattern: "/agents/:id/lifecycle", projection: { commands: [COMMAND_KINDS.harnessStop, COMMAND_KINDS.harnessRestart, COMMAND_KINDS.harnessRevive, COMMAND_KINDS.harnessRecover], status: 202 }, handler: h.postAgentLifecycle },
  { method: "PUT", pattern: "/agents/:id/launch-config", projection: { command: "applyLaunchConfig" }, handler: h.putAgentLaunchConfig },
  { method: "POST", pattern: "/agents/:id/credentials", projection: { command: COMMAND_KINDS.agentCredentialCreate, status: 201 }, handler: h.postAgentCredential },
  { method: "DELETE", pattern: "/agents/:id/credentials/:credentialId", projection: { command: COMMAND_KINDS.agentCredentialRevoke }, handler: h.deleteAgentCredential },
  { method: "DELETE", pattern: "/agents/:id", projection: { commands: [COMMAND_KINDS.adminRemove, COMMAND_KINDS.adminEvict, COMMAND_KINDS.adminDelete] }, handler: h.deleteAgent },
  { method: "POST", pattern: "/agents/:id/tier", projection: { command: COMMAND_KINDS.adminGrantTier }, handler: h.postAgentTier },
  { method: "POST", pattern: "/agents/:id/access", projection: { command: COMMAND_KINDS.agentGrantAccess }, handler: h.postAgentAccess },
  { method: "DELETE", pattern: "/agents/:id/access/:principal", projection: { command: COMMAND_KINDS.agentRevokeAccess }, handler: h.deleteAgentAccess },
  { method: "POST", pattern: "/agents/:id/owner", projection: { command: COMMAND_KINDS.agentTransferOwner }, handler: h.postAgentOwner },

  { method: "POST", pattern: "/threads", projection: { command: COMMAND_KINDS.threadCreate, status: 201 }, handler: h.postThread },
  { method: "POST", pattern: "/threads/:name/join", projection: { command: COMMAND_KINDS.threadJoin }, handler: h.postThreadJoin },
  { method: "POST", pattern: "/threads/:name/leave", projection: { command: COMMAND_KINDS.threadLeave }, handler: h.postThreadLeave },
  { method: "POST", pattern: "/threads/:name/archive", projection: { command: COMMAND_KINDS.threadArchive }, handler: h.postThreadArchive },
  { method: "PATCH", pattern: "/threads/:name", projection: { command: COMMAND_KINDS.threadRename }, handler: h.patchThread },
  { method: "DELETE", pattern: "/threads/:name", projection: { command: COMMAND_KINDS.threadDelete }, handler: h.deleteThread },
  { method: "POST", pattern: "/threads/:name/members", projection: { command: COMMAND_KINDS.threadAddMember, status: 201 }, handler: h.postThreadMember },
  { method: "DELETE", pattern: "/threads/:name/members/:member", projection: { command: COMMAND_KINDS.threadRemoveMember }, handler: h.deleteThreadMember },

  { method: "POST", pattern: "/topics/:name/subscribe", projection: { command: COMMAND_KINDS.topicSubscribe }, handler: h.postTopicSubscribe },
  { method: "POST", pattern: "/topics/:name/unsubscribe", projection: { command: COMMAND_KINDS.topicUnsubscribe }, handler: h.postTopicUnsubscribe },

  { method: "POST", pattern: "/status", projection: { command: COMMAND_KINDS.presenceStatus }, handler: h.postStatus },
  { method: "POST", pattern: "/heartbeat", projection: { command: COMMAND_KINDS.presenceHeartbeat }, handler: h.postHeartbeat },

  { method: "POST", pattern: "/inbox/consume", projection: { command: COMMAND_KINDS.inboxConsume }, handler: h.postConsume },
  { method: "POST", pattern: "/inbox/ack", projection: { command: COMMAND_KINDS.inboxAck }, handler: h.postAck },
  { method: "POST", pattern: "/inbox/ack-threads", projection: { command: COMMAND_KINDS.inboxAckThreads }, handler: h.postAckThreads },

  { method: "POST", pattern: "/register", projection: { command: COMMAND_KINDS.identityRegister, status: 201 }, handler: h.postRegister },
  { method: "POST", pattern: "/rename", projection: { command: COMMAND_KINDS.identityRename }, handler: h.postRename },
  { method: "POST", pattern: "/routing-rules", projection: { status: 501 }, handler: h.postRoutingRule },

  { method: "POST", pattern: "/admin/channel", projection: { command: COMMAND_KINDS.adminChannel }, handler: h.postAdminChannel },
  { method: "POST", pattern: "/voice/cleanup", projection: { command: "voice.cleanup" }, handler: voiceH.postVoiceCleanup },
  { method: "GET", pattern: "/dlq", projection: { read: "admin.dlq.list" }, handler: h.getDlqList },
  { method: "POST", pattern: "/dlq/:inFlightId/retry", projection: { command: "admin.dlq.requeue" }, handler: h.postDlqRetry },
  { method: "DELETE", pattern: "/dlq/:inFlightId", projection: { command: "admin.dlq.purge" }, handler: h.deleteDlqDismiss },
  { method: "POST", pattern: "/catalog/refresh", projection: { command: "admin.catalog.refresh" }, handler: h.postCatalogRefresh },
  { method: "GET", pattern: "/sessions/:sessionId/idle-status", projection: { read: "session.idle_status" }, handler: h.getSessionIdleStatus },
  { method: "GET", pattern: "/harnesses/availability", projection: { read: "harness.availability" }, handler: h.getHarnessesAvailability },
  { method: "GET", pattern: "/harnesses/:kind/models", projection: { read: "harness.models" }, handler: h.getHarnessModels },
  { method: "POST", pattern: "/admin/route", projection: { command: COMMAND_KINDS.adminRoute }, handler: h.postAdminRoute },
  { method: "POST", pattern: "/admin/monitor", projection: { command: COMMAND_KINDS.adminMonitor }, handler: h.postAdminMonitor },
  { method: "GET", pattern: "/admin/secrets", projection: { read: "gateway.admin.secrets.list" }, handler: h.getAdminSecrets },
  { method: "GET", pattern: "/admin/proxy/activity", projection: { read: "gateway.admin.proxy.activity" }, handler: h.getAdminProxyActivity },
  { method: "GET", pattern: "/admin/proxy/policy", projection: { read: "gateway.admin.proxy.policy" }, handler: h.getAdminProxyPolicy },
  { method: "POST", pattern: "/admin/transport/secrets", projection: { command: "gateway.transport.secret.set" }, handler: h.postTransportSecret },
  { method: "DELETE", pattern: "/admin/transport/secrets/:key", projection: { command: "gateway.transport.secret.rm" }, handler: h.deleteTransportSecret },
  // ── IM messaging core (local human operator only; tokens from user env/config, no SecretStore in 1.0) ──
  { method: "GET", pattern: "/admin/im/accounts", projection: { read: "gateway.im.accounts" }, handler: im.getImAccounts },
  { method: "POST", pattern: "/admin/im/accounts", projection: { command: "gateway.im.account.add", status: 201 }, handler: im.postImAccount },
  { method: "PATCH", pattern: "/admin/im/accounts/:id", projection: { command: "gateway.im.account.config" }, handler: im.patchImAccount },
  { method: "DELETE", pattern: "/admin/im/accounts/:id", projection: { command: "gateway.im.account.rm" }, handler: im.deleteImAccountHandler },
  { method: "POST", pattern: "/admin/im/accounts/:id/enable", projection: { command: "gateway.im.account.enable" }, handler: im.postImAccountEnable },
  { method: "POST", pattern: "/admin/im/accounts/:id/disable", projection: { command: "gateway.im.account.disable" }, handler: im.postImAccountDisable },
  { method: "GET", pattern: "/admin/im/accounts/:id/rooms", projection: { read: "gateway.im.account.rooms" }, handler: im.getImAccountRooms },
  { method: "GET", pattern: "/admin/im/accounts/:id/rooms/:room/members", projection: { read: "gateway.im.account.members" }, handler: im.getImAccountRoomMembers },
  { method: "GET", pattern: "/admin/im/rooms", projection: { read: "gateway.im.rooms" }, handler: im.getImRooms },
  { method: "POST", pattern: "/admin/im/rooms", projection: { command: "gateway.im.room.map", status: 201 }, handler: im.postImRoom },
  { method: "DELETE", pattern: "/admin/im/rooms/:provider/:room", projection: { command: "gateway.im.room.unmap" }, handler: im.deleteImRoom },
  { method: "GET", pattern: "/admin/im/links", projection: { read: "gateway.im.links" }, handler: im.getImLinks },
  { method: "POST", pattern: "/admin/im/links", projection: { command: "gateway.im.link.add", status: 201 }, handler: im.postImLink },
  { method: "DELETE", pattern: "/admin/im/links/:provider/:user", projection: { command: "gateway.im.link.rm" }, handler: im.deleteImLink },
  { method: "GET", pattern: "/admin/im/policy", projection: { read: "gateway.im.policy" }, handler: im.getImPolicy },
  { method: "POST", pattern: "/admin/im/policy", projection: { command: "gateway.im.policy.add", status: 201 }, handler: im.postImPolicy },
  { method: "DELETE", pattern: "/admin/im/policy/:id", projection: { command: "gateway.im.policy.rm" }, handler: im.deleteImPolicy },
  { method: "GET", pattern: "/admin/memory", projection: { read: "gateway.admin.memory.usage" }, handler: h.getAdminMemoryUsage },
  { method: "GET", pattern: "/admin/settings/agent-memory", projection: { read: "local.settings.agentMemory.get" }, handler: h.getAdminAgentMemory },
  { method: "PUT", pattern: "/admin/settings/agent-memory", projection: { command: "local.settings.agentMemory.set" }, handler: h.putAdminAgentMemory },
  { method: "GET", pattern: "/admin/settings/agent-memory/agents/:agentId", projection: { read: "local.settings.agentMemory.getAgent" }, handler: h.getAdminAgentMemoryAgent },
  { method: "PUT", pattern: "/admin/settings/agent-memory/agents/:agentId", projection: { command: "local.settings.agentMemory.setAgent" }, handler: h.putAdminAgentMemoryAgent },
  { method: "DELETE", pattern: "/admin/settings/agent-memory/agents/:agentId", projection: { command: "local.settings.agentMemory.deleteAgent" }, handler: h.deleteAdminAgentMemoryAgent },

  // ── peer links (two-node Gateway federation) ──
  { method: "POST", pattern: "/peer/invite-preview", auth: false, projection: { read: "peer.invite.inspect" }, handler: h.postPeerInvitePreview },
  { method: "GET", pattern: "/links", projection: { read: "peer.link.list" }, handler: h.getLinks },
  { method: "POST", pattern: "/links", projection: { command: "gateway.peer.link.upsert", status: 201 }, handler: h.postLink },
  { method: "GET", pattern: "/links/invites", projection: { read: "peer.link.invites.list" }, handler: h.getLinkInvites },
  { method: "POST", pattern: "/links/invites", projection: { command: "gateway.peer.invite.create", status: 201 }, handler: h.postLinkInvite },
  { method: "DELETE", pattern: "/links/invites/:inviteId", projection: { command: "gateway.peer.invite.revoke" }, handler: h.deleteLinkInvite },
  { method: "GET", pattern: "/links/relay", projection: { read: "peer.link.relay.get" }, handler: h.getLinkRelay },
  { method: "PUT", pattern: "/links/relay", projection: { command: "gateway.peer.relay.configure" }, handler: h.putLinkRelay },
  { method: "POST", pattern: "/links/accept/preview", projection: { read: "peer.invite.preview" }, handler: h.postLinkAcceptPreview },
  { method: "POST", pattern: "/links/accept", projection: { command: "gateway.peer.invite.accept", status: 201 }, handler: h.postLinkAccept },
  { method: "GET", pattern: "/links/:node", projection: { read: "peer.link.detail" }, handler: h.getLinkDetail },
  { method: "POST", pattern: "/links/:node/approve", projection: { command: "gateway.peer.link.approve" }, handler: h.postLinkApprove },
  { method: "POST", pattern: "/links/:node/refuse", projection: { command: "gateway.peer.link.refuse" }, handler: h.postLinkRefuse },
  { method: "POST", pattern: "/links/:node/rename", projection: { command: "gateway.peer.link.rename" }, handler: h.postLinkRename },
  { method: "POST", pattern: "/links/:node/mode", projection: { command: "gateway.peer.link.mode" }, handler: h.postLinkMode },
  { method: "POST", pattern: "/links/:node/visibility", projection: { command: "gateway.peer.link.visibility" }, handler: h.postLinkVisibility },
  { method: "DELETE", pattern: "/links/:node", projection: { command: "gateway.peer.link.remove" }, handler: h.deleteLink },
  { method: "GET", pattern: "/links/:node/threads", projection: { read: "peer.link.threads.list" }, handler: h.getLinkThreads },
  { method: "POST", pattern: "/links/:node/threads", projection: { command: "gateway.peer.link.thread.share", status: 201 }, handler: h.postLinkThread },
  { method: "DELETE", pattern: "/links/:node/threads/:thread", projection: { command: "gateway.peer.link.thread.unshare" }, handler: h.deleteLinkThread },
  { method: "GET", pattern: "/agent-sessions/:id/presence", projection: { read: "peer.session.presence" }, handler: h.getSessionPresence },
  { method: "GET", pattern: "/sessions/:id/presence", projection: { read: "peer.session.presence" }, handler: h.getSessionPresence },
  { method: "GET", pattern: "/sessions/:id/hitl-status", projection: { read: "peer.session.hitlStatus" }, handler: h.getSessionHitlStatus },

  // ── peer relay (opt-in byte-splice relay for NATed peer links) ──
  { method: "GET", pattern: "/relay/members", projection: { read: "peer.relay.members.list" }, handler: h.getRelayMembers },
  { method: "POST", pattern: "/relay/members", projection: { command: "gateway.peer.relay.member.create", status: 201 }, handler: h.postRelayMember },
  { method: "DELETE", pattern: "/relay/members/:id", projection: { command: "gateway.peer.relay.member.revoke" }, handler: h.deleteRelayMember },
  { method: "GET", pattern: "/relay/status", projection: { read: "peer.relay.status" }, handler: h.getRelayStatus },

  // ── notification sources ──
  { method: "GET", pattern: "/sources", projection: { read: "source.list" }, handler: h.getSources },
  { method: "POST", pattern: "/sources", projection: { command: COMMAND_KINDS.sourceRegister, status: 201 }, handler: h.postSource },
  { method: "GET", pattern: "/sources/:name", projection: { read: "source.show" }, handler: h.getSource },
  { method: "POST", pattern: "/sources/:name/enable", projection: { command: COMMAND_KINDS.sourceEnable }, handler: h.postSourceEnable },
  { method: "POST", pattern: "/sources/:name/disable", projection: { command: COMMAND_KINDS.sourceDisable }, handler: h.postSourceDisable },
  { method: "POST", pattern: "/sources/:name/rotate", projection: { command: COMMAND_KINDS.sourceRotate }, handler: h.postSourceRotate },
  { method: "DELETE", pattern: "/sources/:name", projection: { command: COMMAND_KINDS.sourceRemove }, handler: h.deleteSource },
  { method: "POST", pattern: "/sources/:name/push", auth: false, projection: { command: COMMAND_KINDS.sourcePush }, handler: h.postSourcePush },

  // ── MCP hub provider registry (Gateway proxy; provider bound to the registering Principal) ──
  { method: "POST", pattern: "/mcp/providers", projection: { command: "gateway.mcp.provider.register" }, handler: h.postMcpProvider },
  { method: "POST", pattern: "/mcp/providers/:id/heartbeat", projection: { command: "gateway.mcp.provider.heartbeat" }, handler: h.postMcpProviderHeartbeat },
  { method: "PUT", pattern: "/mcp/providers/:id/catalog", projection: { command: "gateway.mcp.provider.catalog" }, handler: h.putMcpProviderCatalog },
  { method: "DELETE", pattern: "/mcp/providers/:id", projection: { command: "gateway.mcp.provider.unregister", status: 204 }, handler: h.deleteMcpProvider },
  { method: "POST", pattern: "/mcp/providers/:id/invocations/poll", projection: { command: "gateway.mcp.provider.poll" }, handler: h.postMcpProviderPoll },
  { method: "POST", pattern: "/mcp/providers/:id/invocations/:requestId/result", projection: { command: "gateway.mcp.provider.result" }, handler: h.postMcpProviderResult },

  // ── MCP access-control list (operators: Admin tier + admin:*) ──
  { method: "GET", pattern: "/mcp/acl", projection: { read: "gateway.mcp.acl.get" }, handler: h.getMcpAcl },
  { method: "PUT", pattern: "/mcp/acl", projection: { command: "gateway.mcp.acl.set" }, handler: h.putMcpAcl },
  { method: "GET", pattern: "/mcp/acl/effective", projection: { read: "gateway.mcp.acl.effective" }, handler: h.getMcpAclEffective },
  { method: "POST", pattern: "/mcp/acl/preview", projection: { read: "gateway.mcp.acl.preview" }, handler: h.postMcpAclPreview },
  { method: "GET", pattern: "/mcp/acl/audit", projection: { read: "gateway.mcp.acl.audit" }, handler: h.getMcpAclAudit },
  { method: "GET", pattern: "/mcp/acl/denials", projection: { read: "gateway.mcp.acl.denials" }, handler: h.getMcpAclDenials },

  // ── Nexus-owned MCP Hub grants (local human operators only; Nexus daemon owns policy) ──
  { method: "GET", pattern: "/mcp/grants", projection: { command: COMMAND_KINDS.mcpHubList }, handler: h.getMcpGrants },
  { method: "POST", pattern: "/mcp/grants/grant", projection: { command: COMMAND_KINDS.mcpHubGrant }, handler: h.postMcpGrant },
  { method: "POST", pattern: "/mcp/grants/revoke", projection: { command: COMMAND_KINDS.mcpHubRevoke }, handler: h.postMcpRevoke },
  { method: "POST", pattern: "/mcp/grants/reset", projection: { command: COMMAND_KINDS.mcpHubReset }, handler: h.postMcpGrantReset },
  { method: "GET", pattern: "/mcp/grants/effective", projection: { command: COMMAND_KINDS.mcpHubEffective }, handler: h.getMcpGrantEffective },
  { method: "GET", pattern: "/mcp/grants/audit", projection: { command: COMMAND_KINDS.mcpHubAudit }, handler: h.getMcpGrantAudit },
  { method: "GET", pattern: "/mcp/grants/global", projection: { command: COMMAND_KINDS.mcpHubGlobal }, handler: h.getMcpGrantGlobal },
  { method: "POST", pattern: "/mcp/grants/global", projection: { command: COMMAND_KINDS.mcpHubSetGlobal }, handler: h.postMcpGrantGlobal },
  { method: "POST", pattern: "/mcp/grants/migrate-authority", projection: { command: COMMAND_KINDS.mcpHubMigrateAuthority }, handler: h.postMcpGrantMigrateAuthority },
];

// Edge-owned credential and stream routes are handled in the TanStack catch-all before the
// pure router. They still belong to `/api/v1` discovery, so keep their projection
// beside the router table instead of in a stale handlers-local list.
const EDGE_ROUTES: ProjectedRoute[] = [
  { method: "GET", pattern: "/peer/ws", auth: false, projection: { read: "peer.link.channel", transport: "custom-websocket", status: 101 } },
  { method: "GET", pattern: "/peer/relay", auth: false, projection: { read: "peer.relay.channel", transport: "custom-websocket", status: 101 } },
  { method: "GET", pattern: "/agents/:agentId/acp", projection: { read: "agent.acp.channel", transport: "custom-websocket", status: 101 } },
  { method: "GET", pattern: "/agent-sessions/:sessionId/events", projection: { read: "agent.session.events" } },
  { method: "GET", pattern: "/members/events", projection: { read: "member.events" } },
  { method: "GET", pattern: "/sessions/:sessionId/config", projection: { read: "agent.acp.state" } },
  { method: "GET", pattern: "/sessions/:sessionId/models", projection: { read: "agent.acp.models" } },
  { method: "POST", pattern: "/sessions/:sessionId/acp", projection: { read: "agent.acp.state", commands: [...ACP_CONFIG_METHODS] } },
  { method: "GET", pattern: "/permissions", projection: { read: "permissions.list" } },
  { method: "GET", pattern: "/agents/:agentId/permissions/auto-approve", projection: { read: "permissions.autoApprove.get" } },
  { method: "PUT", pattern: "/agents/:agentId/permissions/auto-approve", projection: { command: "permissions.autoApprove.set" } },
  { method: "GET", pattern: "/sessions/:sessionId/acp-requests", projection: { read: "agent.acp.requests" } },
  { method: "POST", pattern: "/sessions/:sessionId/acp-requests/:requestId/respond", projection: { command: "agent.acp.request.respond" } },
  { method: "POST", pattern: "/auth/tokens", projection: { credential: "auth.token.issue", status: 201 } },
  { method: "POST", pattern: "/auth/tokens/refresh", auth: false, projection: { credential: "auth.token.refresh", status: 201 } },
  { method: "DELETE", pattern: "/auth/tokens/:tokenId", projection: { credential: "auth.token.revoke" } },
  { method: "GET", pattern: "/devices", projection: { read: "devices.list" } },
  { method: "POST", pattern: "/devices/owner/challenge", projection: { credential: "devices.owner.challenge" } },
  { method: "POST", pattern: "/devices/owner/register", projection: { command: "devices.owner.register", status: 201 } },
  { method: "POST", pattern: "/devices/enrollments", projection: { command: "devices.enrollment.issue", status: 201 } },
  { method: "POST", pattern: "/devices/enrollments/:id/approve", projection: { command: "devices.enrollment.approve" } },
  { method: "POST", pattern: "/devices/enrollments/:id/refuse", projection: { command: "devices.enrollment.refuse" } },
  { method: "PUT", pattern: "/devices/:deviceId/grants", projection: { command: "devices.grants.update" } },
  { method: "POST", pattern: "/devices/:deviceId/revoke", projection: { command: "devices.revoke" } },
  { method: "GET", pattern: "/device-auth/info", auth: false, projection: { read: "deviceAuth.info" } },
  { method: "POST", pattern: "/device-auth/enroll/claim", auth: false, projection: { credential: "deviceAuth.enroll.claim", status: 202 } },
  { method: "POST", pattern: "/device-auth/enroll/status", auth: false, projection: { read: "deviceAuth.enroll.status" } },
  { method: "POST", pattern: "/device-auth/challenge", auth: false, projection: { credential: "deviceAuth.challenge" } },
  { method: "POST", pattern: "/device-auth/verify", auth: false, projection: { credential: "deviceAuth.verify" } },
  { method: "POST", pattern: "/device-auth/android/exchange", auth: false, projection: { credential: "deviceAuth.android.exchange", status: 204 } },
  { method: "POST", pattern: "/device-auth/logout", auth: false, projection: { credential: "deviceAuth.logout" } },
  { method: "GET", pattern: "/admin/settings/remote-access", projection: { read: "local.settings.remoteAccess.get" } },
  { method: "PUT", pattern: "/admin/settings/remote-access", projection: { command: "local.settings.remoteAccess.set" } },
];

/** Project the registered REST routes into the public capabilities/openapi contract. */
export function restCapabilityRoutes(): RestCapabilityRoute[] {
  const open = ROUTES.filter((route) => LENS_STORE_OPEN || !route.pattern.startsWith("/lens/store/"));
  return [...open, ...EDGE_ROUTES].map((route) => ({
    method: route.method,
    path: restPath(route.pattern),
    auth: route.auth !== false,
    ...route.projection,
  }));
}

function restPath(pattern: string): string {
  return `${PREFIX}${pattern}`.replace(/:([A-Za-z0-9_]+)/g, "{$1}");
}

async function getCapabilities({ deps }: HandlerCtx) {
  const [sendNow, agentAvatar] = await Promise.all([
    deps.sendNowAvailable?.().catch(() => false).then((v) => v === true) ?? Promise.resolve(false),
    deps.agentAvatarAvailable?.().catch(() => false).then((v) => v === true) ?? Promise.resolve(false),
  ]);
  return ok({
    version: 1,
    features: { sendNow, agentAvatar, returnWhenStarting: true },
    principle: "REST is a projection of the daemon command/read spine",
    protocol: {
      gateway: "0.1.6",
      surfaces: {
        eventsLane: { version: 1, replay: "afterSeq-ring" },
        sessionLane: { version: 1, replay: "cursor" },
        canonicalSessionEvents: canonicalSessionEventsCapability,
        harnessModels: { version: 1, launchModelEffort: true },
        liveTextPreview: {
          version: 1,
          queryParam: "preview",
          offsetUnit: "code_points",
          events: ["nexus.text_preview", "nexus.text_preview_clear"],
        },
        acpSessionConfig: { version: 1, protocol: "acp-jsonrpc", transport: "bound-http", readExtension: "_nexus/session/state",
          methods: [...ACP_READ_METHODS, ...ACP_CONFIG_METHODS],
          scope: { read: "agent:read", write: "agent:configure" }, perSessionNegotiation: true, configOnly: true },
        acpSessionChannel: { version: 1, protocol: "acp-jsonrpc", transport: "custom-websocket",
          path: "/api/v1/agents/{agentId}/acp", bindingQuery: "expectedSessionId", replay: false,
          controllerOnly: true, methods: "per-session-profile", maxFrameBytes: 16777216,
          scope: { connect: ["agent:read", "message:send", "agent:configure"] },
          limitations: ["existing native primary conversation only", "not a standardized ACP WebSocket transport", "no non-owning observer attachment"] },
        threadDmRead: { version: 1, replay: "durable-cursor" },
        notify: { version: 1, idempotency: true },
        hooks: { version: 1, events: [...HOOK_EVENTS] },
        transports: { version: 1, providers: [...(deps.transportStates?.() ?? [])] },
        permissions: {
          version: 1,
          module: "permissions",
          authorize: true,
          minNexusVersion: "8.3.4",
        },
        accountsProvider: (deps.accountsProvider ?? createPluginAccountsProvider()).capability(),
      },
    },
    routes: restCapabilityRoutes(),
  });
}

async function getOpenApi() {
  return ok({
    openapi: "3.1.0",
    info: { title: "Nexus REST API", version: "1" },
    paths: openApiPaths(restCapabilityRoutes()),
    components: { securitySchemes: sessionStreamSecuritySchemes },
  });
}

function openApiPaths(routes: RestCapabilityRoute[]) {
  const paths: Record<string, Record<string, unknown>> = {};
  for (const route of routes) {
    paths[route.path] ??= {};
    paths[route.path]![route.method.toLowerCase()] = {
      operationId: operationIdFor(route),
      responses: {
        [route.status ?? 200]: { description: route.status === 501 ? "Not implemented" : "OK" },
      },
    };
  }
  paths[canonicalSessionEventsCapability.path]!.get = canonicalSessionEventsOperation;
  paths["/api/v1/agents/{agentId}/acp"]!.get = {
    operationId: "agent_acp_channel", "x-nexus-transport": "custom-websocket",
    description: "Authenticated WebSocket upgrade carrying raw ACP JSON-RPC text frames; not a REST response or standardized ACP WebSocket transport.",
    parameters: [{ name: "agentId", in: "path", required: true, schema: { type: "string" } },
      { name: "expectedSessionId", in: "query", required: true, schema: { type: "string" } }],
    responses: { 101: { description: "Live exact-session controller channel" }, 400: { description: "Invalid selector" },
      401: { description: "Identity required" }, 403: { description: "Scope, origin, CSRF or control denied" },
      404: { description: "Exact target not found" }, 409: { description: "Binding changed" }, 503: { description: "Backend unavailable or unsupported" } },
  };
  return paths;
}

function operationIdFor(route: RestCapabilityRoute): string {
  const source =
    route.command ??
    route.commands?.join(".") ??
    route.read ??
    route.credential ??
    route.path;
  return source
    .replace(/[^a-zA-Z0-9]+/g, "_")
    .replace(/^_+|_+$/g, "");
}

// Pre-split patterns once; sort so more-specific (more static segments) routes win
// when two patterns could match the same path.
interface CompiledRoute extends Route {
  segments: string[];
  staticCount: number;
}
const COMPILED: CompiledRoute[] = ROUTES.map((r) => {
  const segments = r.pattern.split("/").filter(Boolean);
  const staticCount = segments.filter((s) => !s.startsWith(":")).length;
  return { ...r, segments, staticCount };
}).sort((a, b) => b.staticCount - a.staticCount);

// ── matching ───────────────────────────────────────────────────────────────────
function stripPrefix(path: string): string | null {
  // Normalize trailing slash and ensure the path is under /api/v1.
  const clean = path.replace(/\/+$/, "") || "/";
  if (clean === PREFIX) return "/";
  if (!clean.startsWith(`${PREFIX}/`)) return null;
  return clean.slice(PREFIX.length);
}

function matchPath(
  segments: string[],
  pathSegments: string[],
): Record<string, string> | null {
  if (segments.length !== pathSegments.length) return null;
  const params: Record<string, string> = {};
  for (let i = 0; i < segments.length; i++) {
    const pat = segments[i]!;
    const seg = pathSegments[i]!;
    if (pat.startsWith(":")) {
      params[pat.slice(1)] = decodeURIComponent(seg);
    } else if (pat !== seg) {
      return null;
    }
  }
  return params;
}

// ── auth (verified gateway Principal at the edge) ───────────────────────────────
function authorized(req: ApiRequest): boolean {
  return Boolean(req.caller);
}

// ── error → status mapping ──────────────────────────────────────────────────────
/**
 * Map a command/gateway error `code` to an HTTP status. Command workers can
 * surface JSON-RPC-style negative codes from daemon dispatch, while gateway
 * validation/transport failures use ordinary HTTP status codes.
 */
function statusForGatewayCode(code: number): number {
  // Gateway surfaced an HTTP status directly.
  if (code >= 400 && code <= 599) return code;
  switch (code) {
    case -32700: // parse error
    case -32600: // invalid request
    case -32602: // invalid params
      return 400;
    case -32601: // method not found
      return 404;
    case -32603: // internal error
      return 500;
    default:
      // App-defined JSON-RPC error space (e.g. unauthorized/forbidden/notfound):
      // map a few conventional ranges, else treat as a server-side failure.
      if (code === -32001) return 401;
      if (code === -32002) return 403;
      if (code === -32004) return 404;
      if (code === -32012) return 409;
      if (code === -32014) return 412;
      if (code === -32015) return 403;
      return 502; // a daemon-reported failure we don't recognize → bad gateway
  }
}

// ── the entry point ──────────────────────────────────────────────────────────────
/**
 * Resolve one request to a response. Pure + injectable: all I/O goes through
 * `deps.commands` (writes) or `deps.db()`
 * (reads, resolved lazily so non-read routes never touch the read DB).
 */
export async function handle(req: ApiRequest, deps: ApiDeps): Promise<ApiResponse> {
  const rel = stripPrefix(req.path);
  if (rel === null) return fail(404, `no route for ${req.path}`);
  // Never collapse empty segments: "/a//b" is not an alias of "/a/b" (see canonicalApiPath).
  const pathSegments = rel === "/" ? [] : rel.slice(1).split("/");
  if (pathSegments.includes("")) return fail(404, `no route for ${req.path}`);

  const method = req.method.toUpperCase();
  let methodMismatch = false;

  for (const route of COMPILED) {
    const params = matchPath(route.segments, pathSegments);
    if (params === null) continue;
    if (route.method !== method) {
      methodMismatch = true;
      continue;
    }

    // Edge auth (default on; health opts out).
    if (route.auth !== false && !authorized(req)) {
      return fail(401, "missing or invalid Principal");
    }

    try {
      return await route.handler({ req, deps, params });
    } catch (e) {
      return mapError(e);
    }
  }

  // A path matched but not the method → 405; otherwise no route → 404.
  if (methodMismatch) return fail(405, `method ${method} not allowed on ${req.path}`);
  return fail(404, `no route for ${method} ${req.path}`);
}

/** Translate a thrown error into a leak-free HTTP response. */
function mapError(e: unknown): ApiResponse {
  if (e instanceof ValidationError) {
    return fail(400, e.message);
  }
  if (e instanceof GatewayError) {
    const status = statusForGatewayCode(e.code);
    if (status === 412) {
      const info = extractPreconditionDetails(e.details);
      const etag = info?.etag;
      return fail(
        412,
        e.message,
        "precondition_failed",
        {
          ...(info?.currentRevision !== undefined ? { currentRevision: info.currentRevision } : {}),
          ...(etag ? { etag } : {}),
        },
        etag ? { ETag: etag } : undefined,
      );
    }
    if (status === 409 && e.details && typeof e.details === "object" && !Array.isArray(e.details)) {
      const details = e.details as { errorCode?: unknown; agents?: unknown };
      if (
        typeof details.errorCode === "string" &&
        (ACCOUNT_REMOVAL_ERROR_CODES as readonly string[]).includes(details.errorCode)
      ) {
        const extra = Array.isArray(details.agents) ? { agents: details.agents } : undefined;
        return fail(409, e.message, details.errorCode as AccountRemovalErrorCode, extra);
      }
    }
    if (status === 409 && e.message.startsWith("opencode_not_installed: ")) {
      return fail(
        409,
        e.message.slice("opencode_not_installed: ".length),
        "opencode_not_installed",
      );
    }
    if (status === 400) {
      if (e.message.startsWith("model_refused: ")) {
        return fail(400, e.message.slice("model_refused: ".length), "model_refused");
      }
      if (e.message.startsWith("effort_unsupported: ")) {
        return fail(400, e.message.slice("effort_unsupported: ".length), "effort_unsupported");
      }
    }
    const providerLimitReset = extractProviderLimitReset(e.message);
    if (providerLimitReset) {
      const remainingMs = providerLimitReset.resetUnixMs - Date.now();
      const headers = remainingMs > 0
        ? { "Retry-After": String(Math.max(1, Math.ceil(remainingMs / 1000))) }
        : undefined;
      return fail(status, e.message, undefined, providerLimitReset, headers);
    }
    const providerAuth = extractProviderAuthReason(e.message);
    if (providerAuth) {
      return fail(status, e.message, providerAuth.code, {
        authReason: providerAuth.authReason,
        userMessage: providerAuth.userMessage,
      });
    }
    // Pass the command/gateway user-facing message through; never a stack.
    return fail(status, e.message);
  }
  if (e instanceof GatewayPluginDbError) {
    if (
      e.kind === "rate_limited"
      || e.kind === "resource_exhausted"
      || e.kind === "timeout"
      || e.kind === "transport"
    ) {
      return fail(503, "storage temporarily busy", "service_unavailable");
    }
  }
  if (e instanceof DaemonIpcError) {
    if (e.code === undefined || e.code === -32000) {
      return fail(503, "daemon temporarily unavailable", "service_unavailable");
    }
  }
  // Unknown/unexpected → 500 with a generic message (no internals, no stack).
  return fail(500, "internal error");
}

function extractProviderLimitReset(
  message: string,
): { resetUnixMs: number; resetAt: string } | null {
  const match = /\bprovider limit for [^\n]+;\s*reset_at_ms=(\d+)\b/.exec(message);
  if (!match) return null;
  const resetUnixMs = Number(match[1]);
  if (!Number.isSafeInteger(resetUnixMs) || resetUnixMs <= 0) return null;
  const date = new Date(resetUnixMs);
  if (Number.isNaN(date.getTime())) return null;
  return { resetUnixMs, resetAt: date.toISOString() };
}

function extractProviderAuthReason(
  message: string,
): {
  code: "provider_key_expired" | "provider_no_credit" | "provider_invalid_key";
  authReason: "expired" | "no_credit" | "invalid_key";
  userMessage: string;
} | null {
  const match = /\(([^()\n]+);\s*auth_reason=(expired|no_credit|invalid_key)\)/.exec(message);
  if (!match) return null;
  const userMessage = (match[1] ?? "").trim();
  const authReason = match[2] as "expired" | "no_credit" | "invalid_key";
  if (!userMessage) return null;
  const code =
    authReason === "expired"
      ? "provider_key_expired"
      : authReason === "no_credit"
        ? "provider_no_credit"
        : "provider_invalid_key";
  return { code, authReason, userMessage };
}

function sanitizeNumber(value: unknown, fallback = 0): number {
  return typeof value === "number" && Number.isFinite(value) ? value : fallback;
}

function sanitizeNullableNumber(value: unknown): number | null {
  return typeof value === "number" && Number.isFinite(value) ? value : null;
}

function sanitizeAutoVacuum(value: unknown): "none" | "full" | "incremental" {
  if (value === "incremental" || value === "full" || value === "none") {
    return value;
  }
  return "none";
}

function sanitizeStorageDiagnostics(
  raw: ReturnType<NonNullable<ApiDeps["storageStatus"]>>,
) {
  if (!raw || !raw.storage || !raw.retention) return undefined;
  return {
    storage: {
      dbBytes: sanitizeNumber(raw.storage.dbBytes, 0),
      freelistBytes: sanitizeNumber(raw.storage.freelistBytes, 0),
      autoVacuum: sanitizeAutoVacuum(raw.storage.autoVacuum),
      reclaimNeedsVacuum: Boolean(raw.storage.reclaimNeedsVacuum),
    },
    retention: {
      oldestEventAt: sanitizeNullableNumber(raw.retention.oldestEventAt),
      retentionDays: sanitizeNumber(raw.retention.retentionDays, 7),
      maxRows: sanitizeNumber(raw.retention.maxRows, 100_000),
      maxBytes: sanitizeNumber(raw.retention.maxBytes, 256 * 1024 * 1024),
      lastPrunedAt: sanitizeNullableNumber(raw.retention.lastPrunedAt),
      prunedRowsTotal: sanitizeNumber(raw.retention.prunedRowsTotal, 0),
      reclaimedPagesTotal: sanitizeNumber(raw.retention.reclaimedPagesTotal, 0),
      lastPruneError:
        raw.retention.lastPruneError === null || raw.retention.lastPruneError === undefined
          ? null
          : sanitizeStatusErrorClass(raw.retention.lastPruneError, "projection_error"),
    },
  };
}

function sanitizeProjectionStatus(
  raw: ReturnType<NonNullable<ApiDeps["projectionStatus"]>>,
) {
  if (!raw) return undefined;
  return {
    status: raw.status === "degraded" ? ("degraded" as const) : ("ok" as const),
    lastError:
      raw.lastError === null
        ? null
        : sanitizeStatusErrorClass(raw.lastError, "projection_error"),
    since: typeof raw.since === "number" ? raw.since : null,
    throughSeq: typeof raw.throughSeq === "number" ? raw.throughSeq : null,
    daemonEpoch: typeof raw.daemonEpoch === "string" ? raw.daemonEpoch : null,
    consecutiveFailures:
      typeof raw.consecutiveFailures === "number" ? raw.consecutiveFailures : 0,
  };
}

function sanitizeHookStatus(
  raw: ReturnType<NonNullable<ApiDeps["hookStatus"]>>,
) {
  if (!raw) return undefined;
  const gate = raw.blockingGate;
  const sanitizedGate = gate
    ? {
        status: gate.status === "degraded" ? ("degraded" as const) : ("ok" as const),
        registeredHooks: typeof gate.registeredHooks === "number" ? gate.registeredHooks : 0,
        activeLanes: typeof gate.activeLanes === "number" ? gate.activeLanes : 0,
        pendingEvents: typeof gate.pendingEvents === "number" ? gate.pendingEvents : 0,
        pendingVerdictWrites:
          typeof gate.pendingVerdictWrites === "number" ? gate.pendingVerdictWrites : 0,
        totals: {
          allowed: typeof gate.totals?.allowed === "number" ? gate.totals.allowed : 0,
          modified: typeof gate.totals?.modified === "number" ? gate.totals.modified : 0,
          blocked: typeof gate.totals?.blocked === "number" ? gate.totals.blocked : 0,
          timedOut: typeof gate.totals?.timedOut === "number" ? gate.totals.timedOut : 0,
          errored: typeof gate.totals?.errored === "number" ? gate.totals.errored : 0,
          aclSkipped: typeof gate.totals?.aclSkipped === "number" ? gate.totals.aclSkipped : 0,
        },
        lastError:
          gate.lastError === null
            ? null
            : sanitizeStatusErrorClass(gate.lastError, "hook_processing_error"),
      }
    : undefined;
  return {
    status:
      raw.status === "degraded" || sanitizedGate?.status === "degraded"
        ? ("degraded" as const)
        : ("ok" as const),
    lastError:
      raw.lastError === null
        ? null
        : sanitizeStatusErrorClass(raw.lastError, "hook_receipt_error"),
    since: typeof raw.since === "number" ? raw.since : null,
    consecutiveFailures:
      typeof raw.consecutiveFailures === "number" ? raw.consecutiveFailures : 0,
    pendingReceipts:
      typeof raw.pendingReceipts === "number" ? raw.pendingReceipts : 0,
    abandonedReceipts:
      typeof raw.abandonedReceipts === "number" ? raw.abandonedReceipts : 0,
    ...(sanitizedGate ? { blockingGate: sanitizedGate } : {}),
  };
}
