/**
 * T-1868 Slice 2b: Typed read-only Gateway repository over declared `nexus.db` shared views.
 *
 * Replaces legacy reads of duplicated `gateway.db` tables (`bus_messages`, `delivery_outcomes`,
 * `threads`, `thread_members`, `topics`, `topic_subscriptions`, `runtime_descriptors`,
 * `identities`, `agent_metadata`, `subject_bindings`, `mcp_acl*`) with bounded `plugin.db.query`
 * reads through `GatewayPluginDbClient` (zero direct `nexus.db` opens, zero copies).
 */

import type { DaemonIpcCallOptions } from "../daemon/ipc";
import {
  DEFAULT_MAX_QUERY_ROWS,
  GatewayPluginDbClient,
  GatewayPluginDbError,
} from "./pluginDbClient";

export interface CoreSharedSessionRow {
  session_id: string;
  agent_id: string;
  project: string | null;
  name: string | null;
  harness: string | null;
  cwd: string | null;
  presence: string | null;
  active: number;
  started_at: number | null;
  stopped_at: number | null;
}

export interface CoreSharedRuntimeStatusRow {
  runtime_id: string;
  session_id: string | null;
  agent_id: string;
  harness: string | null;
  mode: string;
  backend: string | null;
  status: string;
  started_at: number | null;
  updated_at: number | null;
  account_ref: string | null;
  model_report_revision: number;
  supervision_revision: number;
}

export interface CoreSharedThreadRow {
  thread_id: string;
  name: string;
  project: string | null;
  archived_at: number | null;
  created_at: number;
  updated_at: number;
}

export interface CoreSharedThreadMemberRow {
  thread_id: string;
  agent_id: string;
  session_name: string | null;
  joined_at: number;
  left_at: number | null;
}

export interface CoreSharedThreadMessageRow {
  message_id: string;
  kind: string;
  from_name: string | null;
  from_agent_id: string | null;
  to_name: string | null;
  to_agent_id: string | null;
  thread_id: string | null;
  topic: string | null;
  summary: string | null;
  body: string;
  provenance_json: string | null;
  created_at: number;
  metadata_json: string | null;
  mention_json: string | null;
  project: string | null;
}

export interface CoreSharedDeliveryRow {
  message_id: string;
  recipient_agent_id: string;
  recipient_runtime_id: string | null;
  state: string;
  error_json: string | null;
  attempt: number;
  created_at: number;
  updated_at: number;
}

export interface CoreSharedDeliveryReceiptRow {
  message_id: string;
  recipient_agent_id: string;
  delivered_at: number | null;
  stage: string;
  settled_at: number | null;
}

export interface CoreSharedTopicRow {
  topic: string;
  project: string | null;
  owner: string | null;
  created_at: number;
  updated_at: number;
}

export interface CoreSharedTopicSubscriptionRow {
  topic: string;
  agent_id: string;
  group_name: string | null;
  cursor: string;
  created_at: number;
  updated_at: number;
}

export interface IdentitiesDirectoryRow {
  agent_id: string;
  name: string;
  tier: string;
  status: string;
  active_session_id: string | null;
  updated_at: string;
}

export interface IdentitiesMetadataRow {
  agent_id: string;
  metadata_json: string;
  revision: number;
  updated_at: number;
}

export interface IdentitiesSubjectBindingRow {
  provider: string;
  external_user_id: string;
  principal_id: string;
  display_name: string | null;
  created_at: number;
}

export interface IdentitiesMcpAclRow {
  id: number;
  revision: number;
  doc_json: string;
  updated_at: number;
  updated_by: string;
}

export interface IdentitiesMcpAclAuditRow {
  id: number;
  revision: number;
  actor: string;
  at: number;
  doc_json: string;
  changes_json: string;
}

export interface IdentitiesMcpAccessDenialRow {
  id: number;
  at: number;
  subject: string;
  resource: string;
  action: string;
  reason: string;
  decided_by_json: string | null;
}

export interface AccountsReferenceRow {
  account_id: string;
  harness: string;
  label: string | null;
  is_default: number;
  source_kind: string;
  profile_summary_json: string | null;
  updated_at: string;
}

export interface AccountsBindingRow {
  agent_id: string;
  account_id: string;
  mode: string;
  updated_at: string;
}

export interface ProxyRouteRow {
  agent_id: string;
  harness: string;
  account_ref: string | null;
  upstream_url: string;
  mode: string;
  updated_at: string;
}

function clampLimit(limit?: number): number {
  const raw = limit ?? DEFAULT_MAX_QUERY_ROWS;
  if (!Number.isFinite(raw) || raw < 1) return 1;
  return Math.min(Math.floor(raw), 10_000);
}

function assertExactPrincipalId(value: string): string {
  if (
    typeof value !== "string" ||
    value.length === 0 ||
    value.trim() !== value ||
    /[\s\u0000-\u001f\u007f]/.test(value)
  ) {
    throw new GatewayPluginDbError(
      "invalid",
      "principal_id must be non-empty without padding, whitespace, or control characters",
    );
  }
  return value;
}

export class GatewaySharedViewsReader {
  constructor(private readonly client: GatewayPluginDbClient) {}

  async listSessions(opts?: DaemonIpcCallOptions & { limit?: number }) {
    const limit = clampLimit(opts?.limit);
    return this.client.queryObjects<CoreSharedSessionRow>(
      "SELECT session_id, agent_id, project, name, harness, cwd, presence, active, started_at, stopped_at " +
        "FROM core_shared_sessions_v1 ORDER BY started_at DESC, session_id ASC LIMIT ?",
      [limit],
      { ...opts, maxRows: limit },
    );
  }

  async listRuntimeStatus(opts?: DaemonIpcCallOptions & { agentId?: string; limit?: number }) {
    const limit = clampLimit(opts?.limit);
    // Preserve authoritative session identity via `identities_directory_v1` (including when
    // `runtime_id != active_session_id`) while keeping `core_shared_runtime_status_v1` core-only.
    const selectClause =
      "SELECT r.runtime_id, " +
      "COALESCE(r.session_id, CASE WHEN r.status != 'stopped' THEN d.active_session_id ELSE NULL END) AS session_id, " +
      "r.agent_id, r.harness, r.mode, r.backend, r.status, r.started_at, r.updated_at, " +
      "r.account_ref, r.model_report_revision, r.supervision_revision " +
      "FROM core_shared_runtime_status_v1 r " +
      "LEFT JOIN identities_directory_v1 d ON d.agent_id = r.agent_id ";
    if (opts?.agentId) {
      return this.client.queryObjects<CoreSharedRuntimeStatusRow>(
        `${selectClause}WHERE r.agent_id = ? ORDER BY r.updated_at DESC, r.runtime_id ASC LIMIT ?`,
        [opts.agentId, limit],
        { ...opts, maxRows: limit },
      );
    }
    return this.client.queryObjects<CoreSharedRuntimeStatusRow>(
      `${selectClause}ORDER BY r.updated_at DESC, r.runtime_id ASC LIMIT ?`,
      [limit],
      { ...opts, maxRows: limit },
    );
  }

  async listThreads(opts?: DaemonIpcCallOptions & { project?: string; limit?: number }) {
    const limit = clampLimit(opts?.limit);
    if (opts?.project) {
      return this.client.queryObjects<CoreSharedThreadRow>(
        "SELECT thread_id, name, project, archived_at, created_at, updated_at " +
          "FROM core_shared_threads_v1 WHERE project = ? ORDER BY updated_at DESC, thread_id ASC LIMIT ?",
        [opts.project, limit],
        { ...opts, maxRows: limit },
      );
    }
    return this.client.queryObjects<CoreSharedThreadRow>(
      "SELECT thread_id, name, project, archived_at, created_at, updated_at " +
        "FROM core_shared_threads_v1 ORDER BY updated_at DESC, thread_id ASC LIMIT ?",
      [limit],
      { ...opts, maxRows: limit },
    );
  }

  async listThreadMembers(
    threadId: string,
    opts?: DaemonIpcCallOptions & { includeDeparted?: boolean; limit?: number },
  ) {
    const limit = clampLimit(opts?.limit);
    const whereClause = opts?.includeDeparted
      ? "WHERE thread_id = ?"
      : "WHERE thread_id = ? AND left_at IS NULL";
    return this.client.queryObjects<CoreSharedThreadMemberRow>(
      `SELECT thread_id, agent_id, session_name, joined_at, left_at ` +
        `FROM core_shared_thread_members_v1 ${whereClause} ORDER BY joined_at ASC, agent_id ASC LIMIT ?`,
      [threadId, limit],
      { ...opts, maxRows: limit },
    );
  }

  /**
   * Keyset-paginated thread message read over `core_shared_thread_messages_v1`.
   * Uses composite `(created_at, message_id)` cursor so messages sharing the same
   * millisecond timestamp are never skipped across pages.
   */
  async listThreadMessages(
    threadId: string,
    opts?: DaemonIpcCallOptions & {
      afterCursor?: { createdAt: number; messageId: string };
      limit?: number;
    },
  ) {
    const limit = clampLimit(opts?.limit);
    if (opts?.afterCursor !== undefined) {
      return this.client.queryObjects<CoreSharedThreadMessageRow>(
        "SELECT message_id, kind, from_name, from_agent_id, to_name, to_agent_id, thread_id, topic, " +
          "summary, body, provenance_json, created_at, metadata_json, mention_json, project " +
          "FROM core_shared_thread_messages_v1 " +
          "WHERE thread_id = ? AND (created_at > ? OR (created_at = ? AND message_id > ?)) " +
          "ORDER BY created_at ASC, message_id ASC LIMIT ?",
        [
          threadId,
          opts.afterCursor.createdAt,
          opts.afterCursor.createdAt,
          opts.afterCursor.messageId,
          limit,
        ],
        { ...opts, maxRows: limit },
      );
    }
    return this.client.queryObjects<CoreSharedThreadMessageRow>(
      "SELECT message_id, kind, from_name, from_agent_id, to_name, to_agent_id, thread_id, topic, " +
        "summary, body, provenance_json, created_at, metadata_json, mention_json, project " +
        "FROM core_shared_thread_messages_v1 WHERE thread_id = ? " +
        "ORDER BY created_at ASC, message_id ASC LIMIT ?",
      [threadId, limit],
      { ...opts, maxRows: limit },
    );
  }

  async listDeliveryObligations(
    opts?: DaemonIpcCallOptions & {
      messageId?: string;
      recipientAgentId?: string;
      limit?: number;
    },
  ) {
    const limit = clampLimit(opts?.limit);
    if (opts?.messageId && opts?.recipientAgentId) {
      return this.client.queryObjects<CoreSharedDeliveryRow>(
        "SELECT message_id, recipient_agent_id, recipient_runtime_id, state, error_json, attempt, created_at, updated_at " +
          "FROM core_shared_delivery_v1 WHERE message_id = ? AND recipient_agent_id = ? " +
          "ORDER BY created_at ASC, message_id ASC LIMIT ?",
        [opts.messageId, opts.recipientAgentId, limit],
        { ...opts, maxRows: limit },
      );
    }
    if (opts?.messageId) {
      return this.client.queryObjects<CoreSharedDeliveryRow>(
        "SELECT message_id, recipient_agent_id, recipient_runtime_id, state, error_json, attempt, created_at, updated_at " +
          "FROM core_shared_delivery_v1 WHERE message_id = ? " +
          "ORDER BY recipient_agent_id ASC LIMIT ?",
        [opts.messageId, limit],
        { ...opts, maxRows: limit },
      );
    }
    if (opts?.recipientAgentId) {
      return this.client.queryObjects<CoreSharedDeliveryRow>(
        "SELECT message_id, recipient_agent_id, recipient_runtime_id, state, error_json, attempt, created_at, updated_at " +
          "FROM core_shared_delivery_v1 WHERE recipient_agent_id = ? " +
          "ORDER BY updated_at DESC, message_id ASC LIMIT ?",
        [opts.recipientAgentId, limit],
        { ...opts, maxRows: limit },
      );
    }
    return this.client.queryObjects<CoreSharedDeliveryRow>(
      "SELECT message_id, recipient_agent_id, recipient_runtime_id, state, error_json, attempt, created_at, updated_at " +
        "FROM core_shared_delivery_v1 ORDER BY updated_at DESC, message_id ASC LIMIT ?",
      [limit],
      { ...opts, maxRows: limit },
    );
  }

  async listDeliveryReceipts(
    messageId: string,
    opts?: DaemonIpcCallOptions & { limit?: number },
  ) {
    const limit = clampLimit(opts?.limit);
    return this.client.queryObjects<CoreSharedDeliveryReceiptRow>(
      "SELECT message_id, recipient_agent_id, delivered_at, stage, settled_at " +
        "FROM core_shared_delivery_receipts_v1 WHERE message_id = ? " +
        "ORDER BY recipient_agent_id ASC LIMIT ?",
      [messageId, limit],
      { ...opts, maxRows: limit },
    );
  }

  async listTopics(opts?: DaemonIpcCallOptions & { limit?: number }) {
    const limit = clampLimit(opts?.limit);
    return this.client.queryObjects<CoreSharedTopicRow>(
      "SELECT topic, project, owner, created_at, updated_at " +
        "FROM core_shared_topics_v1 ORDER BY updated_at DESC, topic ASC LIMIT ?",
      [limit],
      { ...opts, maxRows: limit },
    );
  }

  async listTopicSubscriptions(
    topic: string,
    opts?: DaemonIpcCallOptions & { limit?: number },
  ) {
    const limit = clampLimit(opts?.limit);
    return this.client.queryObjects<CoreSharedTopicSubscriptionRow>(
      "SELECT topic, agent_id, group_name, cursor, created_at, updated_at " +
        "FROM core_shared_topic_subscriptions_v1 WHERE topic = ? " +
        "ORDER BY created_at ASC, agent_id ASC LIMIT ?",
      [topic, limit],
      { ...opts, maxRows: limit },
    );
  }

  async listIdentityDirectory(opts?: DaemonIpcCallOptions & { limit?: number }) {
    const limit = clampLimit(opts?.limit);
    return this.client.queryObjects<IdentitiesDirectoryRow>(
      "SELECT agent_id, name, tier, status, active_session_id, updated_at " +
        "FROM identities_directory_v1 ORDER BY agent_id ASC LIMIT ?",
      [limit],
      { ...opts, maxRows: limit },
    );
  }

  async getAgentMetadata(agentId: string, opts?: DaemonIpcCallOptions) {
    const res = await this.client.queryObjects<IdentitiesMetadataRow>(
      "SELECT agent_id, metadata_json, revision, updated_at " +
        "FROM identities_metadata_v1 WHERE agent_id = ? LIMIT 1",
      [agentId],
      { ...opts, maxRows: 1 },
    );
    return res.rows[0] ?? null;
  }

  /**
   * Principal-scoped read of `identities_subject_bindings_v1`: rejects padded, empty, or
   * cross-principal reads fail-closed (matches Slice 1c exact-principal invariant).
   */
  async listSubjectBindingsForPrincipal(
    callerPrincipalId: string,
    targetPrincipalId: string,
    opts?: DaemonIpcCallOptions & { limit?: number },
  ) {
    const caller = assertExactPrincipalId(callerPrincipalId);
    const target = assertExactPrincipalId(targetPrincipalId);
    if (caller !== target) {
      throw new GatewayPluginDbError(
        "authorizer_denied",
        "cross-principal read of identities_subject_bindings_v1 is forbidden",
      );
    }
    const limit = clampLimit(opts?.limit);
    return this.client.queryObjects<IdentitiesSubjectBindingRow>(
      "SELECT provider, external_user_id, principal_id, display_name, created_at " +
        "FROM identities_subject_bindings_v1 WHERE principal_id = ? " +
        "ORDER BY created_at ASC, provider ASC, external_user_id ASC LIMIT ?",
      [target, limit],
      { ...opts, maxRows: limit },
    );
  }

  async getMcpAcl(opts?: DaemonIpcCallOptions) {
    const res = await this.client.queryObjects<IdentitiesMcpAclRow>(
      "SELECT id, revision, doc_json, updated_at, updated_by " +
        "FROM identities_mcp_acl_v1 WHERE id = 1 LIMIT 1",
      [],
      { ...opts, maxRows: 1 },
    );
    return res.rows[0] ?? null;
  }

  async listMcpAclAudit(opts?: DaemonIpcCallOptions & { limit?: number }) {
    const limit = clampLimit(opts?.limit);
    return this.client.queryObjects<IdentitiesMcpAclAuditRow>(
      "SELECT id, revision, actor, at, doc_json, changes_json " +
        "FROM identities_mcp_acl_audit_v1 ORDER BY id DESC LIMIT ?",
      [limit],
      { ...opts, maxRows: limit },
    );
  }

  async listMcpAccessDenials(
    opts?: DaemonIpcCallOptions & { subject?: string; limit?: number },
  ) {
    const limit = clampLimit(opts?.limit);
    if (opts?.subject) {
      return this.client.queryObjects<IdentitiesMcpAccessDenialRow>(
        "SELECT id, at, subject, resource, action, reason, decided_by_json " +
          "FROM identities_mcp_access_denials_v1 WHERE subject = ? ORDER BY id DESC LIMIT ?",
        [opts.subject, limit],
        { ...opts, maxRows: limit },
      );
    }
    return this.client.queryObjects<IdentitiesMcpAccessDenialRow>(
      "SELECT id, at, subject, resource, action, reason, decided_by_json " +
        "FROM identities_mcp_access_denials_v1 ORDER BY id DESC LIMIT ?",
      [limit],
      { ...opts, maxRows: limit },
    );
  }

  async listAccountReferences(opts?: DaemonIpcCallOptions & { limit?: number }) {
    const limit = clampLimit(opts?.limit);
    return this.client.queryObjects<AccountsReferenceRow>(
      "SELECT account_id, harness, label, is_default, source_kind, profile_summary_json, updated_at " +
        "FROM accounts_references_v1 ORDER BY account_id ASC LIMIT ?",
      [limit],
      { ...opts, maxRows: limit },
    );
  }

  async listAccountBindings(opts?: DaemonIpcCallOptions & { limit?: number }) {
    const limit = clampLimit(opts?.limit);
    return this.client.queryObjects<AccountsBindingRow>(
      "SELECT agent_id, account_id, mode, updated_at " +
        "FROM accounts_bindings_v1 ORDER BY agent_id ASC, account_id ASC LIMIT ?",
      [limit],
      { ...opts, maxRows: limit },
    );
  }

  async listProxyRoutes(opts?: DaemonIpcCallOptions & { limit?: number }) {
    const limit = clampLimit(opts?.limit);
    return this.client.queryObjects<ProxyRouteRow>(
      "SELECT agent_id, harness, account_ref, upstream_url, mode, updated_at " +
        "FROM proxy_routes_v1 ORDER BY agent_id ASC, harness ASC LIMIT ?",
      [limit],
      { ...opts, maxRows: limit },
    );
  }
}
