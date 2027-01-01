/**
 * Test-only schema bootstrapper for T-1868 Path A domain cutover tests.
 *
 * Applies all 43 declared portable `gateway_*` durable tables (`durableSchema.ts` +
 * `durableExtendedSchema.ts`) and creates read-only `*_v1` shared-view stubs backed by
 * whatever seed tables exist in the in-memory test DB (or standalone tables when running
 * without legacy `migrateGatewayStore`).
 */
import type { Client } from "@libsql/client";

import {
  bindLocalMessagesPageReader,
  type LocalMessageIpcRow,
  type LocalMessagesPageParams,
} from "../../read/canonical";
import { GATEWAY_DURABLE_SCHEMA_STATEMENTS } from "../durableSchema";
import { GATEWAY_EXTENDED_DURABLE_SCHEMA_STATEMENTS } from "../durableExtendedSchema";

const durableLocalMessages = new WeakMap<object, Map<string, LocalMessageIpcRow>>();

export function ensureDurableLocalMessageStore(db: Client): Map<string, LocalMessageIpcRow> {
  let store = durableLocalMessages.get(db);
  if (!store) {
    store = new Map();
    durableLocalMessages.set(db, store);
    bindLocalMessagesPageReader(db, async (params: LocalMessagesPageParams) => {
      const limit = Math.max(1, Math.min(500, params.limit ?? 50));
      let items = [...store!.values()];
      if (params.messageId) items = items.filter((r) => r.messageId === params.messageId);
      if (params.kind) items = items.filter((r) => r.kind === params.kind);
      if (params.topic) items = items.filter((r) => r.topic === params.topic);
      if (params.threadId) items = items.filter((r) => r.threadId === params.threadId);
      if (params.project) items = items.filter((r) => r.project === params.project);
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

export function listTestLocalMessages(db: Client): LocalMessageIpcRow[] {
  return [...ensureDurableLocalMessageStore(db).values()];
}

export function deleteTestLocalMessage(db: Client, messageId: string): boolean {
  return ensureDurableLocalMessageStore(db).delete(messageId);
}

async function tableExists(db: Client, name: string): Promise<boolean> {
  const res = await db.execute({
    sql: "SELECT 1 FROM sqlite_master WHERE type IN ('table', 'view') AND name = ? LIMIT 1",
    args: [name],
  });
  return res.rows.length > 0;
}

export async function applyGatewayDurableTestSchema(db: Client): Promise<void> {
  const ddl = [
    ...GATEWAY_DURABLE_SCHEMA_STATEMENTS,
    ...GATEWAY_EXTENDED_DURABLE_SCHEMA_STATEMENTS,
  ];
  if (typeof db.batch === "function") {
    await db.batch(ddl, "write");
  } else {
    for (const sql of ddl) {
      await db.execute(sql);
    }
  }

  // Declared core_shared_*_v1 & identities_*_v1 read-only view stubs for isolated `:memory:` tests.
  if (await tableExists(db, "bus_messages")) {
    await db.execute(`
      CREATE VIEW IF NOT EXISTS core_shared_thread_messages_v1 AS
      SELECT
        message_id, kind, from_name, from_agent_id, to_name, to_agent_id,
        thread_id, topic, summary, body, provenance_json, created_at,
        metadata_json, NULL AS mention_json, NULL AS project
      FROM bus_messages
    `);
  } else {
    await db.execute(`
      CREATE TABLE IF NOT EXISTS core_shared_thread_messages_v1 (
        message_id TEXT PRIMARY KEY, kind TEXT, from_name TEXT, from_agent_id TEXT,
        to_name TEXT, to_agent_id TEXT, thread_id TEXT, topic TEXT,
        summary TEXT, body TEXT, provenance_json TEXT, created_at BIGINT,
        metadata_json TEXT, mention_json TEXT, project TEXT
      )
    `);
  }

  if (await tableExists(db, "threads")) {
    await db.execute(`
      CREATE VIEW IF NOT EXISTS core_shared_threads_v1 AS
      SELECT thread_id, name, NULL AS project, archived_at, created_at, updated_at
      FROM threads
    `);
  } else {
    await db.execute(`
      CREATE TABLE IF NOT EXISTS core_shared_threads_v1 (
        thread_id TEXT PRIMARY KEY, name TEXT, project TEXT,
        archived_at BIGINT, created_at BIGINT, updated_at BIGINT
      )
    `);
  }

  await db.execute(`
    CREATE TABLE IF NOT EXISTS core_shared_thread_members_v1 (
      thread_id TEXT NOT NULL, agent_id TEXT NOT NULL, session_name TEXT,
      joined_at BIGINT NOT NULL DEFAULT 0, left_at BIGINT,
      PRIMARY KEY (thread_id, agent_id)
    )
  `);
  await db.execute(`
    CREATE TABLE IF NOT EXISTS core_shared_topics_v1 (
      topic TEXT PRIMARY KEY, project TEXT, owner TEXT,
      created_at BIGINT NOT NULL DEFAULT 0, updated_at BIGINT NOT NULL DEFAULT 0
    )
  `);
  await db.execute(`
    CREATE TABLE IF NOT EXISTS core_shared_topic_subscriptions_v1 (
      topic TEXT NOT NULL, agent_id TEXT NOT NULL, group_name TEXT,
      cursor TEXT NOT NULL DEFAULT '0',
      created_at BIGINT NOT NULL DEFAULT 0, updated_at BIGINT NOT NULL DEFAULT 0,
      PRIMARY KEY (topic, agent_id)
    )
  `);
  await db.execute(`
    CREATE TABLE IF NOT EXISTS identities_subject_bindings_v1 (
      provider TEXT NOT NULL, external_user_id TEXT NOT NULL,
      principal_id TEXT NOT NULL, display_name TEXT,
      created_at BIGINT NOT NULL DEFAULT 0,
      PRIMARY KEY (provider, external_user_id)
    )
  `);
  await db.execute(`
    CREATE TABLE IF NOT EXISTS accounts_references_v1 (
      account_id TEXT PRIMARY KEY, harness TEXT NOT NULL, label TEXT,
      is_default BIGINT NOT NULL DEFAULT 0, source_kind TEXT NOT NULL DEFAULT 'local',
      profile_summary_json TEXT, updated_at TEXT NOT NULL DEFAULT '0'
    )
  `);
  await db.execute(`
    CREATE TABLE IF NOT EXISTS accounts_bindings_v1 (
      agent_id TEXT PRIMARY KEY, account_id TEXT NOT NULL,
      mode TEXT NOT NULL DEFAULT 'default', updated_at TEXT NOT NULL DEFAULT '0'
    )
  `);
  await db.execute(`
    CREATE TABLE IF NOT EXISTS proxy_routes_v1 (
      agent_id TEXT PRIMARY KEY, harness TEXT NOT NULL, account_ref TEXT,
      upstream_url TEXT NOT NULL, mode TEXT NOT NULL DEFAULT 'default',
      updated_at TEXT NOT NULL DEFAULT '0'
    )
  `);

  if (await tableExists(db, "delivery_outcomes")) {
    await db.execute(`
      CREATE VIEW IF NOT EXISTS core_shared_delivery_v1 AS
      SELECT
        message_id,
        recipient_agent_id,
        NULL AS recipient_runtime_id,
        state,
        error_json,
        CASE
          WHEN last_event_id LIKE 'delivery:%:%:%' THEN
            CAST(substr(
              substr(last_event_id, instr(last_event_id, ':') + 1),
              instr(substr(last_event_id, instr(last_event_id, ':') + 1), ':') + 1,
              instr(
                substr(
                  substr(last_event_id, instr(last_event_id, ':') + 1),
                  instr(substr(last_event_id, instr(last_event_id, ':') + 1), ':') + 1
                ),
                ':'
              ) - 1
            ) AS INTEGER)
          WHEN error_json LIKE '%"target_dead"%' OR error_json LIKE '%"target_unreachable"%' THEN 0
          ELSE -1
        END AS attempt,
        settled_at AS created_at,
        settled_at AS updated_at
      FROM delivery_outcomes
    `);
    await db.execute(`
      CREATE VIEW IF NOT EXISTS core_shared_delivery_receipts_v1 AS
      SELECT
        message_id, recipient_agent_id, settled_at AS delivered_at,
        state AS stage, settled_at
      FROM delivery_outcomes
    `);
  } else {
    await db.execute(`
      CREATE TABLE IF NOT EXISTS core_shared_delivery_v1 (
        message_id TEXT, recipient_agent_id TEXT, recipient_runtime_id TEXT,
        state TEXT, error_json TEXT, attempt BIGINT, created_at BIGINT, updated_at BIGINT
      )
    `);
    await db.execute(`
      CREATE TABLE IF NOT EXISTS core_shared_delivery_receipts_v1 (
        message_id TEXT, recipient_agent_id TEXT, delivered_at BIGINT,
        stage TEXT, settled_at BIGINT
      )
    `);
  }

  if (await tableExists(db, "identities")) {
    await db.execute(`
      CREATE VIEW IF NOT EXISTS identities_directory_v1 AS
      SELECT agent_id, name, tier, 'online' AS status, NULL AS active_session_id, updated_at
      FROM identities
    `);
    await db.execute(`
      CREATE VIEW IF NOT EXISTS identities_metadata_v1 AS
      SELECT agent_id, metadata_json, 1 AS revision, updated_at
      FROM identities
    `);
  } else {
    await db.execute(`
      CREATE TABLE IF NOT EXISTS identities_directory_v1 (
        agent_id TEXT PRIMARY KEY, name TEXT, tier TEXT, status TEXT,
        active_session_id TEXT, updated_at BIGINT
      )
    `);
    await db.execute(`
      CREATE TABLE IF NOT EXISTS identities_metadata_v1 (
        agent_id TEXT PRIMARY KEY, metadata_json TEXT, revision BIGINT, updated_at BIGINT
      )
    `);
  }

  if (await tableExists(db, "runtime_descriptors")) {
    await db.execute(`
      CREATE VIEW IF NOT EXISTS core_shared_runtime_status_v1 AS
      SELECT
        runtime_id, session_id, agent_id, harness, mode, backend, status,
        started_at, updated_at, NULL AS account_ref, NULL AS account_login_handle, NULL AS account_login_name,
        model_report_revision, 0 AS supervision_revision,
        model_report_json, supervision_report_json
      FROM runtime_descriptors
    `);
    await db.execute(`
      CREATE VIEW IF NOT EXISTS core_shared_sessions_v1 AS
      SELECT
        COALESCE(session_id, runtime_id) AS session_id, agent_id, NULL AS project,
        NULL AS name, harness, cwd, status AS presence,
        CASE WHEN status != 'stopped' THEN 1 ELSE 0 END AS active,
        started_at, CASE WHEN status = 'stopped' THEN updated_at ELSE NULL END AS stopped_at
      FROM runtime_descriptors
    `);
  } else {
    await db.execute(`
      CREATE TABLE IF NOT EXISTS core_shared_runtime_status_v1 (
        runtime_id TEXT PRIMARY KEY, session_id TEXT, agent_id TEXT, harness TEXT,
        mode TEXT, backend TEXT, status TEXT, started_at BIGINT, updated_at BIGINT,
        account_ref TEXT, account_login_handle TEXT, account_login_name TEXT, model_report_revision BIGINT,
        supervision_revision BIGINT, model_report_json TEXT, supervision_report_json TEXT
      )
    `);
    await db.execute(`
      CREATE TABLE IF NOT EXISTS core_shared_sessions_v1 (
        session_id TEXT PRIMARY KEY, agent_id TEXT, project TEXT, name TEXT,
        harness TEXT, cwd TEXT, presence TEXT, active BIGINT,
        started_at BIGINT, stopped_at BIGINT
      )
    `);
  }
  ensureDurableLocalMessageStore(db);
}

/**
 * Seed an agent identity into today's declared `identities_directory_v1` and
 * `identities_metadata_v1` tables.
 */
export async function seedTestIdentity(
  db: Client,
  row: {
    agentId: string;
    name: string;
    owner?: string | null;
    role?: string | null;
    tier?: string;
    status?: string;
    activeSessionId?: string | null;
    metadataJson?: string | null;
    metadata?: Record<string, unknown>;
    revision?: number;
    updatedAt?: number;
  },
): Promise<void> {
  const updatedAt = row.updatedAt ?? 1;
  let metaObj: Record<string, unknown> | null = null;
  if (row.metadataJson !== undefined && row.metadataJson !== null) {
    try {
      const parsed = JSON.parse(row.metadataJson);
      if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
        metaObj = { ...(parsed as Record<string, unknown>) };
      }
    } catch {
      metaObj = null;
    }
  } else if (row.metadata !== undefined) {
    metaObj = { ...row.metadata };
  }
  if (row.owner !== undefined && row.owner !== null) {
    metaObj = { ...(metaObj ?? {}), owner: row.owner };
  }
  if (row.role !== undefined && row.role !== null) {
    metaObj = { ...(metaObj ?? {}), role: row.role };
  }
  const metaJson =
    metaObj !== null
      ? JSON.stringify(metaObj)
      : row.metadataJson !== undefined
        ? row.metadataJson
        : null;
  await db.execute({
    sql: `INSERT INTO identities_directory_v1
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
      row.status ?? "online",
      row.activeSessionId ?? null,
      updatedAt,
    ],
  });
  if (metaJson !== null) {
    await db.execute({
      sql: `INSERT INTO identities_metadata_v1
              (agent_id, metadata_json, revision, updated_at)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(agent_id) DO UPDATE SET
              metadata_json = excluded.metadata_json,
              revision = excluded.revision,
              updated_at = excluded.updated_at`,
      args: [row.agentId, metaJson, row.revision ?? 1, updatedAt],
    });
  }
}

/**
 * Seed a runtime into today's declared `core_shared_runtime_status_v1` and
 * `core_shared_sessions_v1` tables.
 */
export async function seedTestRuntime(
  db: Client,
  row: {
    runtimeId: string;
    agentId: string;
    sessionId?: string | null;
    harness?: string | null;
    mode?: string;
    backend?: string | null;
    status?: string;
    cwd?: string | null;
    startedAt?: number | null;
    updatedAt?: number;
    accountRef?: string | null;
    accountLoginHandle?: string | null;
    accountLoginName?: string | null;
    modelReportRevision?: number;
    supervisionRevision?: number;
    modelReportJson?: string | null;
    supervisionReportJson?: string | null;
    project?: string | null;
    name?: string | null;
  },
): Promise<void> {
  const status = row.status ?? "online";
  const active = status !== "stopped" && status !== "offline" ? 1 : 0;
  const updatedAt = row.updatedAt ?? 1;
  const startedAt = row.startedAt ?? updatedAt;
  await db.execute({
    sql: `INSERT INTO core_shared_runtime_status_v1
            (runtime_id, session_id, agent_id, harness, mode, backend, status,
             started_at, updated_at, account_ref, account_login_handle, account_login_name,
             model_report_revision, supervision_revision,
             model_report_json, supervision_report_json)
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
            supervision_revision = excluded.supervision_revision,
            model_report_json = excluded.model_report_json,
            supervision_report_json = excluded.supervision_report_json`,
    args: [
      row.runtimeId,
      row.sessionId ?? null,
      row.agentId,
      row.harness ?? null,
      row.mode ?? "pty",
      row.backend ?? null,
      status,
      startedAt,
      updatedAt,
      row.accountRef ?? null,
      row.accountLoginHandle ?? null,
      row.accountLoginName ?? null,
      row.modelReportRevision ?? 0,
      row.supervisionRevision ?? 0,
      row.modelReportJson ?? null,
      row.supervisionReportJson ?? null,
    ],
  });
  await db.execute({
    sql: `INSERT INTO core_shared_sessions_v1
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
      row.sessionId ?? row.runtimeId,
      row.agentId,
      row.project ?? null,
      row.name ?? null,
      row.harness ?? null,
      row.cwd ?? null,
      status,
      active,
      startedAt,
      active ? null : updatedAt,
    ],
  });
}

export async function seedTestThread(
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
  const createdAt = row.createdAt ?? 1;
  await db.execute({
    sql: `INSERT INTO core_shared_threads_v1
            (thread_id, name, project, archived_at, created_at, updated_at)
          VALUES (?, ?, ?, ?, ?, ?)
          ON CONFLICT(thread_id) DO UPDATE SET
            name = excluded.name,
            project = excluded.project,
            archived_at = excluded.archived_at,
            updated_at = excluded.updated_at`,
    args: [row.threadId, row.name, row.project ?? "default", row.archivedAt ?? null, createdAt, row.updatedAt ?? createdAt],
  });
}

export async function seedTestThreadMember(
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
    sql: `INSERT INTO core_shared_thread_members_v1
            (thread_id, agent_id, session_name, joined_at, left_at)
          VALUES (?, ?, ?, ?, ?)
          ON CONFLICT(thread_id, agent_id) DO UPDATE SET
            session_name = excluded.session_name,
            joined_at = excluded.joined_at,
            left_at = excluded.left_at`,
    args: [row.threadId, row.agentId, row.sessionName ?? null, row.joinedAt ?? 1, row.leftAt ?? null],
  });
}

export async function seedTestMessage(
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
    const store = ensureDurableLocalMessageStore(db);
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
    sql: `INSERT INTO core_shared_thread_messages_v1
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

/**
 * Mirrors a simulated daemon projection event into today's shared test tables
 * (`core_shared_*_v1`, `identities_*_v1`, and the per-DB local DM fixture store)
 * so integration tests that simulate Core commits via `applyCanonicalProjection`
 * populate the same authoritative read surfaces that Core provides in production.
 */
export async function mirrorTestProjectionEvent(
  db: Client,
  event: { kind: string; occurredAt?: number; payload: unknown },
): Promise<void> {
  const p = (event.payload && typeof event.payload === "object"
    ? event.payload
    : {}) as Record<string, unknown>;
  const now = event.occurredAt ?? Date.now();
  switch (event.kind) {
    case "thread.declared": {
      const threadId = String(p.threadId ?? "");
      if (p.deleted === true) {
        await db.execute({ sql: "DELETE FROM core_shared_threads_v1 WHERE thread_id = ?", args: [threadId] });
        await db.execute({ sql: "DELETE FROM core_shared_thread_members_v1 WHERE thread_id = ?", args: [threadId] });
      } else {
        await seedTestThread(db, {
          threadId,
          name: String(p.name ?? ""),
          project: typeof p.project === "string" ? p.project : "default",
          archivedAt: typeof p.archivedAt === "number" ? p.archivedAt : null,
          createdAt: typeof p.createdAt === "number" ? p.createdAt : now,
          updatedAt: now,
        });
      }
      return;
    }
    case "thread.membership.changed": {
      const threadId = String(p.threadId ?? "");
      await db.execute({ sql: "DELETE FROM core_shared_thread_members_v1 WHERE thread_id = ?", args: [threadId] });
      if (Array.isArray(p.members)) {
        for (const raw of p.members) {
          if (typeof raw === "string") {
            await seedTestThreadMember(db, { threadId, agentId: raw, sessionName: raw, joinedAt: now });
          } else if (raw && typeof raw === "object") {
            const m = raw as Record<string, unknown>;
            const agentId = String(m.agentId ?? m.name ?? "");
            const sessionName = typeof m.name === "string" ? m.name : agentId;
            await seedTestThreadMember(db, { threadId, agentId, sessionName, joinedAt: now });
          }
        }
      }
      return;
    }
    case "message.accepted": {
      const scope = String(p.scope ?? "dm");
      await seedTestMessage(db, {
        messageId: String(p.messageId ?? ""),
        kind: scope,
        fromName: typeof p.fromName === "string" ? p.fromName : null,
        fromAgentId: typeof p.fromAgentId === "string" ? p.fromAgentId : null,
        toName: typeof p.toName === "string" ? p.toName : null,
        toAgentId: typeof p.toAgentId === "string" ? p.toAgentId : null,
        threadId: typeof p.threadId === "string" ? p.threadId : null,
        topic: typeof p.topic === "string" ? p.topic : null,
        summary: typeof p.summary === "string" ? p.summary : null,
        body: String(p.body ?? ""),
        provenanceJson: JSON.stringify(p.provenance ?? {}),
        metadataJson: JSON.stringify(p.metadata ?? {}),
        mentionJson: JSON.stringify(p.mention ?? []),
        createdAt: typeof p.createdAt === "number" ? p.createdAt : now,
      });
      return;
    }
    case "identity.upserted": {
      const baseMeta =
        p.metadata && typeof p.metadata === "object" && !Array.isArray(p.metadata)
          ? { ...(p.metadata as Record<string, unknown>) }
          : {};
      if (typeof p.kind === "string" && baseMeta.kind === undefined) baseMeta.kind = p.kind;
      if (typeof p.project === "string" && baseMeta.project === undefined) baseMeta.project = p.project;
      if (typeof p.defaultHarness === "string" && baseMeta.defaultHarness === undefined) baseMeta.defaultHarness = p.defaultHarness;
      if (typeof p.disabledAt === "number" && baseMeta.disabledAt === undefined) baseMeta.disabledAt = p.disabledAt;
      await seedTestIdentity(db, {
        agentId: String(p.agentId ?? ""),
        name: String(p.name ?? ""),
        owner: typeof p.owner === "string" ? p.owner : null,
        role: typeof p.role === "string" ? p.role : null,
        tier: typeof p.tier === "string" ? p.tier : "agent",
        metadata: baseMeta,
        updatedAt: now,
      });
      return;
    }
    case "identity.removed": {
      const agentId = String(p.agentId ?? "");
      await db.execute({ sql: "DELETE FROM identities_directory_v1 WHERE agent_id = ?", args: [agentId] });
      await db.execute({ sql: "DELETE FROM identities_metadata_v1 WHERE agent_id = ?", args: [agentId] });
      await db.execute({ sql: "DELETE FROM core_shared_runtime_status_v1 WHERE agent_id = ?", args: [agentId] });
      await db.execute({ sql: "DELETE FROM core_shared_sessions_v1 WHERE agent_id = ?", args: [agentId] });
      return;
    }
    case "runtime.upserted": {
      await seedTestRuntime(db, {
        runtimeId: String(p.runtimeId ?? ""),
        agentId: String(p.agentId ?? ""),
        sessionId: typeof p.sessionId === "string" ? p.sessionId : null,
        harness: typeof p.harness === "string" ? p.harness : null,
        mode: typeof p.mode === "string" ? p.mode : "pty",
        backend: typeof p.backend === "string" ? p.backend : (typeof p.transport === "string" ? p.transport : null),
        status: typeof p.status === "string" ? p.status : (typeof p.presence === "string" ? p.presence : "online"),
        cwd: typeof p.cwd === "string" ? p.cwd : null,
        startedAt: typeof p.startedAt === "number" ? p.startedAt : now,
        updatedAt: now,
      });
      return;
    }
    case "presence.changed": {
      const runtimeId = String(p.runtimeId ?? "");
      const presence = String(p.presence ?? "online");
      await db.execute({
        sql: "UPDATE core_shared_runtime_status_v1 SET status = ?, updated_at = ? WHERE runtime_id = ?",
        args: [presence, now, runtimeId],
      });
      await db.execute({
        sql: "UPDATE core_shared_sessions_v1 SET presence = ? WHERE session_id IN (SELECT COALESCE(session_id, runtime_id) FROM core_shared_runtime_status_v1 WHERE runtime_id = ?)",
        args: [presence, runtimeId],
      });
      return;
    }
    case "runtime.stopped": {
      const runtimeId = String(p.runtimeId ?? "");
      await db.execute({
        sql: "UPDATE core_shared_runtime_status_v1 SET status = 'stopped', updated_at = ? WHERE runtime_id = ?",
        args: [now, runtimeId],
      });
      await db.execute({
        sql: "UPDATE core_shared_sessions_v1 SET presence = 'stopped', active = 0, stopped_at = ? WHERE session_id IN (SELECT COALESCE(session_id, runtime_id) FROM core_shared_runtime_status_v1 WHERE runtime_id = ?)",
        args: [now, runtimeId],
      });
      return;
    }
    default:
      return;
  }
}
