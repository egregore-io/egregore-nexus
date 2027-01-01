/**
 * Test-only schema bootstrap for Gateway storage cutover tests (T-1868).
 *
 * Installs:
 * 1. All 43 declared Gateway-owned durable `gateway_*` tables from
 *    `durableSchema.ts` + `durableExtendedSchema.ts`.
 * 2. Read-only shared views (`core_shared_*_v1`, `identities_*_v1`,
 *    `accounts_*_v1`, `proxy_routes_v1`) backed by test fixture tables with
 *    exact column parity against `core/crates/nexus-store/src/daemon_store.rs`,
 *    `core/migrations/0005_core_thread_messages.sql`, and
 *    `gateway/src/server/store/sharedViewsReader.ts`.
 *
 * Tests using this bootstrap pass both today and after legacy `migrations.ts`
 * is retired.
 */

import type { Client } from "@libsql/client";
import { GATEWAY_DURABLE_SCHEMA_STATEMENTS } from "../../store/durableSchema";
import { GATEWAY_EXTENDED_DURABLE_SCHEMA_STATEMENTS } from "../../store/durableExtendedSchema";
import {
  bindLocalMessagesPageReader,
  type LocalMessageIpcRow,
  type LocalMessagesPageParams,
} from "../canonical";

const SHARED_VIEW_FIXTURE_STATEMENTS: readonly string[] = [
  `CREATE TABLE IF NOT EXISTS _fixture_core_shared_sessions (
    session_id TEXT PRIMARY KEY,
    agent_id TEXT NOT NULL,
    project TEXT,
    name TEXT,
    harness TEXT,
    cwd TEXT,
    presence TEXT,
    active BIGINT NOT NULL DEFAULT 1,
    started_at BIGINT,
    stopped_at BIGINT
  )`,
  `CREATE VIEW IF NOT EXISTS core_shared_sessions_v1 AS
   SELECT session_id, agent_id, project, name, harness, cwd, presence, active, started_at, stopped_at
   FROM _fixture_core_shared_sessions`,

  `CREATE TABLE IF NOT EXISTS _fixture_core_shared_runtime_status (
    runtime_id TEXT PRIMARY KEY,
    session_id TEXT,
    agent_id TEXT NOT NULL,
    harness TEXT,
    mode TEXT NOT NULL DEFAULT 'pty',
    backend TEXT,
    status TEXT NOT NULL DEFAULT 'stopped',
    started_at BIGINT,
    updated_at BIGINT,
    account_ref TEXT,
    account_login_handle TEXT,
    account_login_name TEXT,
    model_report_revision BIGINT NOT NULL DEFAULT 0,
    model_report_json TEXT,
    supervision_revision BIGINT NOT NULL DEFAULT 0,
    supervision_report_json TEXT
  )`,
  `CREATE VIEW IF NOT EXISTS core_shared_runtime_status_v1 AS
   SELECT runtime_id, session_id, agent_id, harness, mode, backend, status,
          started_at, updated_at, account_ref, account_login_handle, account_login_name,
          model_report_revision, model_report_json,
          supervision_revision, supervision_report_json
   FROM _fixture_core_shared_runtime_status`,

  `CREATE TABLE IF NOT EXISTS _fixture_core_shared_threads (
    thread_id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    project TEXT,
    archived_at BIGINT,
    created_at BIGINT NOT NULL,
    updated_at BIGINT NOT NULL
  )`,
  `CREATE VIEW IF NOT EXISTS core_shared_threads_v1 AS
   SELECT thread_id, name, project, archived_at, created_at, updated_at
   FROM _fixture_core_shared_threads`,

  `CREATE TABLE IF NOT EXISTS _fixture_core_shared_thread_members (
    thread_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    session_name TEXT,
    joined_at BIGINT NOT NULL,
    left_at BIGINT,
    PRIMARY KEY (thread_id, agent_id)
  )`,
  `CREATE VIEW IF NOT EXISTS core_shared_thread_members_v1 AS
   SELECT thread_id, agent_id, session_name, joined_at, left_at
   FROM _fixture_core_shared_thread_members`,

  `CREATE TABLE IF NOT EXISTS _fixture_core_shared_thread_messages (
    message_id TEXT PRIMARY KEY NOT NULL,
    kind TEXT NOT NULL CHECK(kind = 'thread'),
    from_name TEXT,
    from_agent_id TEXT,
    to_name TEXT,
    to_agent_id TEXT,
    thread_id TEXT NOT NULL CHECK(length(thread_id) > 0),
    topic TEXT,
    summary TEXT,
    body TEXT NOT NULL,
    provenance_json TEXT NOT NULL DEFAULT '{}',
    created_at BIGINT NOT NULL,
    metadata_json TEXT NOT NULL DEFAULT '{}',
    mention_json TEXT NOT NULL DEFAULT '[]',
    project TEXT
  )`,
  `CREATE VIEW IF NOT EXISTS core_shared_thread_messages_v1 AS
   SELECT message_id, kind, from_name, from_agent_id, to_name, to_agent_id,
          thread_id, topic, summary, body, provenance_json, created_at,
          metadata_json, mention_json, project
   FROM _fixture_core_shared_thread_messages`,

  `CREATE TABLE IF NOT EXISTS _fixture_core_shared_delivery (
    message_id TEXT NOT NULL,
    recipient_agent_id TEXT NOT NULL,
    recipient_runtime_id TEXT,
    state TEXT NOT NULL,
    error_json TEXT,
    attempt BIGINT NOT NULL DEFAULT 1,
    created_at BIGINT NOT NULL,
    updated_at BIGINT NOT NULL,
    PRIMARY KEY (message_id, recipient_agent_id)
  )`,
  `CREATE VIEW IF NOT EXISTS core_shared_delivery_v1 AS
   SELECT message_id, recipient_agent_id, recipient_runtime_id, state, error_json, attempt, created_at, updated_at
   FROM _fixture_core_shared_delivery`,

  `CREATE TABLE IF NOT EXISTS _fixture_core_shared_delivery_receipts (
    message_id TEXT NOT NULL,
    recipient_agent_id TEXT NOT NULL,
    delivered_at BIGINT,
    stage TEXT NOT NULL,
    settled_at BIGINT,
    PRIMARY KEY (message_id, recipient_agent_id)
  )`,
  `CREATE VIEW IF NOT EXISTS core_shared_delivery_receipts_v1 AS
   SELECT message_id, recipient_agent_id, delivered_at, stage, settled_at
   FROM _fixture_core_shared_delivery_receipts`,

  `CREATE TABLE IF NOT EXISTS _fixture_core_shared_topics (
    topic TEXT PRIMARY KEY,
    project TEXT,
    owner TEXT,
    created_at BIGINT NOT NULL,
    updated_at BIGINT NOT NULL
  )`,
  `CREATE VIEW IF NOT EXISTS core_shared_topics_v1 AS
   SELECT topic, project, owner, created_at, updated_at
   FROM _fixture_core_shared_topics`,

  `CREATE TABLE IF NOT EXISTS _fixture_core_shared_topic_subscriptions (
    topic TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    group_name TEXT,
    cursor TEXT NOT NULL DEFAULT '0',
    created_at BIGINT NOT NULL,
    updated_at BIGINT NOT NULL,
    PRIMARY KEY (topic, agent_id)
  )`,
  `CREATE VIEW IF NOT EXISTS core_shared_topic_subscriptions_v1 AS
   SELECT topic, agent_id, group_name, cursor, created_at, updated_at
   FROM _fixture_core_shared_topic_subscriptions`,

  `CREATE TABLE IF NOT EXISTS _fixture_identities_directory (
    agent_id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    tier TEXT NOT NULL DEFAULT 'agent',
    status TEXT NOT NULL DEFAULT 'active',
    active_session_id TEXT,
    updated_at TEXT NOT NULL DEFAULT '0'
  )`,
  `CREATE VIEW IF NOT EXISTS identities_directory_v1 AS
   SELECT agent_id, name, tier, status, active_session_id, updated_at
   FROM _fixture_identities_directory`,

  `CREATE TABLE IF NOT EXISTS _fixture_identities_metadata (
    agent_id TEXT PRIMARY KEY,
    metadata_json TEXT NOT NULL DEFAULT '{}',
    revision BIGINT NOT NULL DEFAULT 0,
    updated_at BIGINT NOT NULL DEFAULT 0
  )`,
  `CREATE VIEW IF NOT EXISTS identities_metadata_v1 AS
   SELECT agent_id, metadata_json, revision, updated_at
   FROM _fixture_identities_metadata`,

  `CREATE TABLE IF NOT EXISTS _fixture_identities_subject_bindings (
    provider TEXT NOT NULL,
    external_user_id TEXT NOT NULL,
    principal_id TEXT NOT NULL,
    display_name TEXT,
    created_at BIGINT NOT NULL,
    PRIMARY KEY (provider, external_user_id)
  )`,
  `CREATE VIEW IF NOT EXISTS identities_subject_bindings_v1 AS
   SELECT provider, external_user_id, principal_id, display_name, created_at
   FROM _fixture_identities_subject_bindings`,

  `CREATE TABLE IF NOT EXISTS _fixture_identities_mcp_acl (
    id BIGINT PRIMARY KEY,
    revision BIGINT NOT NULL,
    doc_json TEXT NOT NULL,
    updated_at BIGINT NOT NULL,
    updated_by TEXT NOT NULL
  )`,
  `CREATE VIEW IF NOT EXISTS identities_mcp_acl_v1 AS
   SELECT id, revision, doc_json, updated_at, updated_by
   FROM _fixture_identities_mcp_acl`,

  `CREATE TABLE IF NOT EXISTS _fixture_identities_mcp_acl_audit (
    id BIGINT PRIMARY KEY,
    revision BIGINT NOT NULL,
    actor TEXT NOT NULL,
    at BIGINT NOT NULL,
    doc_json TEXT NOT NULL,
    changes_json TEXT NOT NULL
  )`,
  `CREATE VIEW IF NOT EXISTS identities_mcp_acl_audit_v1 AS
   SELECT id, revision, actor, at, doc_json, changes_json
   FROM _fixture_identities_mcp_acl_audit`,

  `CREATE TABLE IF NOT EXISTS _fixture_identities_mcp_access_denials (
    id BIGINT PRIMARY KEY,
    at BIGINT NOT NULL,
    subject TEXT NOT NULL,
    resource TEXT NOT NULL,
    action TEXT NOT NULL,
    reason TEXT NOT NULL,
    decided_by_json TEXT
  )`,
  `CREATE VIEW IF NOT EXISTS identities_mcp_access_denials_v1 AS
   SELECT id, at, subject, resource, action, reason, decided_by_json
   FROM _fixture_identities_mcp_access_denials`,

  `CREATE TABLE IF NOT EXISTS _fixture_accounts_references (
    account_id TEXT PRIMARY KEY,
    harness TEXT NOT NULL,
    label TEXT,
    is_default BIGINT NOT NULL DEFAULT 0,
    source_kind TEXT NOT NULL DEFAULT 'local',
    profile_summary_json TEXT,
    updated_at TEXT NOT NULL DEFAULT '0'
  )`,
  `CREATE VIEW IF NOT EXISTS accounts_references_v1 AS
   SELECT account_id, harness, label, is_default, source_kind, profile_summary_json, updated_at
   FROM _fixture_accounts_references`,

  `CREATE TABLE IF NOT EXISTS _fixture_accounts_bindings (
    agent_id TEXT PRIMARY KEY,
    account_id TEXT NOT NULL,
    mode TEXT NOT NULL DEFAULT 'default',
    updated_at TEXT NOT NULL DEFAULT '0'
  )`,
  `CREATE VIEW IF NOT EXISTS accounts_bindings_v1 AS
   SELECT agent_id, account_id, mode, updated_at
   FROM _fixture_accounts_bindings`,

  `CREATE TABLE IF NOT EXISTS _fixture_proxy_routes (
    agent_id TEXT PRIMARY KEY,
    harness TEXT NOT NULL,
    account_ref TEXT,
    upstream_url TEXT NOT NULL,
    mode TEXT NOT NULL DEFAULT 'default',
    updated_at TEXT NOT NULL DEFAULT '0'
  )`,
  `CREATE VIEW IF NOT EXISTS proxy_routes_v1 AS
   SELECT agent_id, harness, account_ref, upstream_url, mode, updated_at
   FROM _fixture_proxy_routes`,
];

const localMessageFixtureStore = new WeakMap<object, Map<string, LocalMessageIpcRow>>();

function ensureLocalMessageFixtureStore(db: Client): Map<string, LocalMessageIpcRow> {
  let store = localMessageFixtureStore.get(db);
  if (!store) {
    store = new Map();
    localMessageFixtureStore.set(db, store);
    bindLocalMessagesPageReader(db, async (params: LocalMessagesPageParams) => {
      const limit = Math.max(1, Math.min(500, params.limit ?? 50));
      let items = [...store!.values()];
      if (params.messageId) {
        items = items.filter((r) => r.messageId === params.messageId);
      }
      if (params.kind) {
        items = items.filter((r) => r.kind === params.kind);
      }
      if (params.topic) {
        items = items.filter((r) => r.topic === params.topic);
      }
      if (params.threadId) {
        items = items.filter((r) => r.threadId === params.threadId);
      }
      if (params.project) {
        items = items.filter((r) => r.project === params.project);
      }
      if (params.participant) {
        const p = params.participant;
        items = items.filter(
          (r) => r.fromAgentId === p || r.toAgentId === p || r.fromName === p || r.toName === p,
        );
      }
      if (params.peer) {
        const peer = params.peer;
        items = items.filter(
          (r) => r.fromAgentId === peer || r.toAgentId === peer || r.fromName === peer || r.toName === peer,
        );
      }
      if (params.beforeCreatedAt !== undefined) {
        const ts = params.beforeCreatedAt;
        const mid = params.beforeMessageId;
        items = items.filter((r) =>
          mid ? r.createdAt < ts || (r.createdAt === ts && r.messageId < mid) : r.createdAt < ts,
        );
      }
      if (params.afterCreatedAt !== undefined) {
        const ts = params.afterCreatedAt;
        const mid = params.afterMessageId;
        items = items.filter((r) =>
          mid ? r.createdAt > ts || (r.createdAt === ts && r.messageId > mid) : r.createdAt > ts,
        );
      }
      if (params.ascending) {
        items.sort((a, b) => (a.createdAt - b.createdAt) || (a.messageId < b.messageId ? -1 : a.messageId > b.messageId ? 1 : 0));
      } else {
        items.sort((a, b) => (b.createdAt - a.createdAt) || (b.messageId < a.messageId ? -1 : b.messageId > a.messageId ? 1 : 0));
      }
      return items.slice(0, limit);
    });
  }
  return store;
}

export async function bootstrapGatewayCutoverTestDb(db: Client): Promise<void> {
  await db.batch(
    [
      ...GATEWAY_DURABLE_SCHEMA_STATEMENTS,
      ...GATEWAY_EXTENDED_DURABLE_SCHEMA_STATEMENTS,
      ...SHARED_VIEW_FIXTURE_STATEMENTS,
    ],
    "write",
  );
  ensureLocalMessageFixtureStore(db);
}

export async function seedSharedIdentity(
  db: Client,
  row: {
    agentId: string;
    name: string;
    tier?: string;
    status?: string;
    activeSessionId?: string | null;
    updatedAt?: number | string;
    metadata?: Record<string, unknown>;
    metadataRevision?: number;
    seedMetadataRow?: boolean;
  },
): Promise<void> {
  const updatedAt = row.updatedAt ?? 1;
  await db.execute({
    sql: `INSERT INTO _fixture_identities_directory
          (agent_id, name, tier, status, active_session_id, updated_at)
          VALUES (?, ?, ?, ?, ?, ?)
          ON CONFLICT(agent_id) DO UPDATE SET
            name = excluded.name,
            tier = excluded.tier,
            status = excluded.status,
            active_session_id = excluded.active_session_id,
            updated_at = excluded.updated_at`,
    args: [
      row.agentId,
      row.name,
      row.tier ?? "agent",
      row.status ?? "active",
      row.activeSessionId ?? null,
      String(updatedAt),
    ],
  });
  if (row.seedMetadataRow ?? row.metadata !== undefined) {
    const rev = row.metadataRevision ?? 1;
    const ts = typeof updatedAt === "number" ? updatedAt : Number(updatedAt) || 1;
    await db.execute({
      sql: `INSERT INTO _fixture_identities_metadata
            (agent_id, metadata_json, revision, updated_at)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(agent_id) DO UPDATE SET
              metadata_json = excluded.metadata_json,
              revision = excluded.revision,
              updated_at = excluded.updated_at`,
      args: [row.agentId, JSON.stringify(row.metadata ?? {}), rev, ts],
    });
  }
}

export async function seedSharedRuntime(
  db: Client,
  row: {
    runtimeId: string;
    agentId: string;
    sessionId?: string | null;
    harness?: string | null;
    mode?: string;
    backend?: string | null;
    cwd?: string | null;
    status?: string;
    startedAt?: number | null;
    updatedAt?: number;
    accountRef?: string | null;
    accountLoginHandle?: string | null;
    accountLoginName?: string | null;
    modelReportRevision?: number;
    modelReportJson?: string | null;
    supervisionRevision?: number;
    supervisionReportJson?: string | null;
    project?: string | null;
    name?: string | null;
  },
): Promise<void> {
  const status = row.status ?? "online";
  const active = status !== "stopped" && status !== "offline" ? 1 : 0;
  const updatedAt = row.updatedAt ?? 1;
  await db.execute({
    sql: `INSERT INTO _fixture_core_shared_runtime_status
          (runtime_id, session_id, agent_id, harness, mode, backend, status,
           started_at, updated_at, account_ref, account_login_handle, account_login_name,
           model_report_revision, model_report_json,
           supervision_revision, supervision_report_json)
          VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
          ON CONFLICT(runtime_id) DO UPDATE SET
            session_id = excluded.session_id,
            agent_id = excluded.agent_id,
            harness = excluded.harness,
            mode = excluded.mode,
            backend = excluded.backend,
            status = excluded.status,
            started_at = excluded.started_at,
            updated_at = excluded.updated_at,
            account_ref = excluded.account_ref,
            account_login_handle = excluded.account_login_handle,
            account_login_name = excluded.account_login_name,
            model_report_revision = excluded.model_report_revision,
            model_report_json = excluded.model_report_json,
            supervision_revision = excluded.supervision_revision,
            supervision_report_json = excluded.supervision_report_json`,
    args: [
      row.runtimeId,
      row.sessionId ?? null,
      row.agentId,
      row.harness ?? null,
      row.mode ?? "pty",
      row.backend ?? null,
      status,
      row.startedAt ?? null,
      updatedAt,
      row.accountRef ?? null,
      row.accountLoginHandle ?? null,
      row.accountLoginName ?? null,
      row.modelReportRevision ?? 0,
      row.modelReportJson ?? null,
      row.supervisionRevision ?? 0,
      row.supervisionReportJson ?? null,
    ],
  });
  await db.execute({
    sql: `INSERT INTO _fixture_core_shared_sessions
          (session_id, agent_id, project, name, harness, cwd, presence, active, started_at, stopped_at)
          VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
          ON CONFLICT(session_id) DO UPDATE SET
            agent_id = excluded.agent_id,
            project = excluded.project,
            name = excluded.name,
            harness = excluded.harness,
            cwd = excluded.cwd,
            presence = excluded.presence,
            active = excluded.active,
            started_at = excluded.started_at,
            stopped_at = excluded.stopped_at`,
    args: [
      row.runtimeId,
      row.agentId,
      row.project ?? "default",
      row.name ?? null,
      row.harness ?? null,
      row.cwd ?? null,
      status,
      active,
      row.startedAt ?? null,
      active ? null : updatedAt,
    ],
  });
}

export async function seedSharedThread(
  db: Client,
  row: {
    threadId: string;
    name: string;
    project?: string | null;
    archivedAt?: number | null;
    createdAt?: number;
    updatedAt?: number;
  },
): Promise<void> {
  await db.execute({
    sql: `INSERT INTO _fixture_core_shared_threads
          (thread_id, name, project, archived_at, created_at, updated_at)
          VALUES (?, ?, ?, ?, ?, ?)
          ON CONFLICT(thread_id) DO UPDATE SET
            name = excluded.name,
            project = excluded.project,
            archived_at = excluded.archived_at,
            updated_at = excluded.updated_at`,
    args: [
      row.threadId,
      row.name,
      row.project ?? "default",
      row.archivedAt ?? null,
      row.createdAt ?? 1,
      row.updatedAt ?? row.createdAt ?? 1,
    ],
  });
}

export async function seedSharedThreadMember(
  db: Client,
  row: {
    threadId: string;
    agentId: string;
    sessionName?: string | null;
    joinedAt?: number;
    leftAt?: number | null;
  },
): Promise<void> {
  await db.execute({
    sql: `INSERT INTO _fixture_core_shared_thread_members
          (thread_id, agent_id, session_name, joined_at, left_at)
          VALUES (?, ?, ?, ?, ?)
          ON CONFLICT(thread_id, agent_id) DO UPDATE SET
            session_name = excluded.session_name,
            joined_at = excluded.joined_at,
            left_at = excluded.left_at`,
    args: [row.threadId, row.agentId, row.sessionName ?? null, row.joinedAt ?? 1, row.leftAt ?? null],
  });
}

export async function seedSharedMessage(
  db: Client,
  row: {
    messageId: string;
    kind: string;
    fromName?: string | null;
    fromAgentId?: string | null;
    toName?: string | null;
    toAgentId?: string | null;
    threadId?: string | null;
    topic?: string | null;
    summary?: string | null;
    body: string;
    provenanceJson?: string;
    metadataJson?: string;
    mentionJson?: string | null;
    project?: string | null;
    createdAt: number;
  },
): Promise<void> {
  if (row.kind !== "thread") {
    const store = ensureLocalMessageFixtureStore(db);
    store.set(row.messageId, {
      messageId: row.messageId,
      kind: row.kind,
      fromName: row.fromName ?? null,
      fromAgentId: row.fromAgentId ?? null,
      toName: row.toName ?? null,
      toAgentId: row.toAgentId ?? null,
      threadId: row.threadId ?? null,
      topic: row.topic ?? null,
      summary: row.summary ?? null,
      body: row.body,
      provenanceJson: row.provenanceJson ?? "{}",
      createdAt: row.createdAt,
      metadataJson: row.metadataJson ?? "{}",
      mentionJson: row.mentionJson ?? "[]",
      project: row.project ?? "default",
    });
    return;
  }
  await db.execute({
    sql: `INSERT INTO _fixture_core_shared_thread_messages
          (message_id, kind, from_name, from_agent_id, to_name, to_agent_id,
           thread_id, topic, summary, body, provenance_json, created_at,
           metadata_json, mention_json, project)
          VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
          ON CONFLICT(message_id) DO UPDATE SET
            provenance_json = excluded.provenance_json,
            metadata_json = excluded.metadata_json,
            body = excluded.body`,
    args: [
      row.messageId,
      row.kind,
      row.fromName ?? null,
      row.fromAgentId ?? null,
      row.toName ?? null,
      row.toAgentId ?? null,
      row.threadId ?? "",
      row.topic ?? null,
      row.summary ?? null,
      row.body,
      row.provenanceJson ?? "{}",
      row.createdAt,
      row.metadataJson ?? "{}",
      row.mentionJson ?? "[]",
      row.project ?? "default",
    ],
  });
}

export async function seedSharedDelivery(
  db: Client,
  row: {
    messageId: string;
    recipientAgentId: string;
    recipientRuntimeId?: string | null;
    state: string;
    attempt?: number;
    createdAt?: number;
    updatedAt?: number;
  },
): Promise<void> {
  await db.execute({
    sql: `INSERT INTO _fixture_core_shared_delivery
          (message_id, recipient_agent_id, recipient_runtime_id, state, attempt, created_at, updated_at)
          VALUES (?, ?, ?, ?, ?, ?, ?)
          ON CONFLICT(message_id, recipient_agent_id) DO UPDATE SET
            recipient_runtime_id = excluded.recipient_runtime_id,
            state = excluded.state,
            attempt = excluded.attempt,
            updated_at = excluded.updated_at`,
    args: [
      row.messageId,
      row.recipientAgentId,
      row.recipientRuntimeId ?? null,
      row.state,
      row.attempt ?? 1,
      row.createdAt ?? 1,
      row.updatedAt ?? row.createdAt ?? 1,
    ],
  });
}

export async function seedSharedTopic(
  db: Client,
  row: { topic: string; project?: string | null; owner?: string | null; createdAt?: number; updatedAt?: number },
): Promise<void> {
  await db.execute({
    sql: `INSERT INTO _fixture_core_shared_topics
          (topic, project, owner, created_at, updated_at)
          VALUES (?, ?, ?, ?, ?)
          ON CONFLICT(topic) DO UPDATE SET
            project = excluded.project,
            owner = excluded.owner,
            updated_at = excluded.updated_at`,
    args: [
      row.topic,
      row.project ?? "default",
      row.owner ?? null,
      row.createdAt ?? 1,
      row.updatedAt ?? row.createdAt ?? 1,
    ],
  });
}

export async function seedSharedTopicSubscription(
  db: Client,
  row: {
    topic: string;
    agentId: string;
    groupName?: string | null;
    cursor?: string;
    createdAt?: number;
    updatedAt?: number;
  },
): Promise<void> {
  await db.execute({
    sql: `INSERT INTO _fixture_core_shared_topic_subscriptions
          (topic, agent_id, group_name, cursor, created_at, updated_at)
          VALUES (?, ?, ?, ?, ?, ?)
          ON CONFLICT(topic, agent_id) DO UPDATE SET
            group_name = excluded.group_name,
            cursor = excluded.cursor,
            updated_at = excluded.updated_at`,
    args: [
      row.topic,
      row.agentId,
      row.groupName ?? null,
      row.cursor ?? "0",
      row.createdAt ?? 1,
      row.updatedAt ?? row.createdAt ?? 1,
    ],
  });
}

export async function seedGatewayNotification(
  db: Client,
  row: {
    notificationId: string;
    messageId: string;
    source?: string | null;
    targetJson: string;
    summary?: string | null;
    body: string;
    createdAt: number;
  },
): Promise<void> {
  await db.execute({
    sql: `INSERT INTO gateway_notifications
          (notification_id, message_id, source, target_json, summary, body, created_at)
          VALUES (?, ?, ?, ?, ?, ?, ?)
          ON CONFLICT(notification_id) DO NOTHING`,
    args: [
      row.notificationId,
      row.messageId,
      row.source ?? null,
      row.targetJson,
      row.summary ?? null,
      row.body,
      row.createdAt,
    ],
  });
}
