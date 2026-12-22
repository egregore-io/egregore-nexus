-- T-1868. Persistent core state. No FK into transient delivery or routing.
CREATE TABLE IF NOT EXISTS core_thread_messages (
  message_id TEXT PRIMARY KEY NOT NULL,
  kind TEXT NOT NULL CHECK(kind='thread'),
  from_name TEXT, from_agent_id TEXT, to_name TEXT, to_agent_id TEXT,
  thread_id TEXT NOT NULL CHECK(length(thread_id)>0),
  topic TEXT, summary TEXT, body TEXT NOT NULL,
  provenance_json TEXT NOT NULL, created_at BIGINT NOT NULL,
  metadata_json TEXT NOT NULL DEFAULT '{}', mention_json TEXT NOT NULL DEFAULT '[]',
  project TEXT, sender_session_id TEXT, idempotency_key TEXT
);
CREATE INDEX IF NOT EXISTS idx_core_thread_messages_page
  ON core_thread_messages(thread_id, created_at, message_id);
CREATE VIEW IF NOT EXISTS core_shared_thread_messages_v1 AS
SELECT message_id, kind, from_name, from_agent_id, to_name, to_agent_id,
       thread_id, topic, summary, body, provenance_json, created_at,
       metadata_json, mention_json, project
FROM core_thread_messages;

CREATE TABLE IF NOT EXISTS core_delivery_receipts (
  message_id TEXT NOT NULL, recipient_agent_id TEXT NOT NULL,
  delivered_at BIGINT, stage TEXT NOT NULL, settled_at BIGINT,
  inbox_applied_at BIGINT,
  PRIMARY KEY(message_id, recipient_agent_id)
);
CREATE VIEW IF NOT EXISTS core_shared_delivery_receipts_v1 AS
SELECT message_id, recipient_agent_id, delivered_at, stage, settled_at
FROM core_delivery_receipts;
CREATE INDEX IF NOT EXISTS idx_core_thread_retention
  ON core_thread_messages(created_at, message_id);
CREATE INDEX IF NOT EXISTS idx_core_receipt_retention
  ON core_delivery_receipts(settled_at, message_id, recipient_agent_id);

-- Provenance is kept separately so an import never modifies a matching owner row.
CREATE TABLE IF NOT EXISTS core_history_imports (
  migration_id TEXT NOT NULL, dataset TEXT NOT NULL, message_id TEXT NOT NULL,
  recipient_key TEXT NOT NULL, row_digest TEXT NOT NULL, inserted BIGINT NOT NULL,
  PRIMARY KEY(migration_id, dataset, message_id, recipient_key)
);

-- Durable, replayable inbox confirmations. Never retire proof before plugin commit.
CREATE INDEX IF NOT EXISTS idx_core_receipt_inbox_pending
  ON core_delivery_receipts(message_id, recipient_agent_id)
  WHERE delivered_at IS NOT NULL AND inbox_applied_at IS NULL;

-- Durable, idempotent mapping for runtime-only delivery outbox rows so a crash after
-- deleting delivery_obligations and before retiring history_outbox never writes a second
-- receipt under the raw runtime_id on replay.
CREATE TABLE IF NOT EXISTS core_delivery_receipt_resolutions (
  message_id TEXT NOT NULL,
  runtime_id TEXT NOT NULL,
  recipient_agent_id TEXT NOT NULL,
  resolved_at BIGINT NOT NULL,
  PRIMARY KEY(message_id, runtime_id)
);

-- Core-only durable history for non-thread kinds (dm, topic, notification) in nexus.db.
-- Same 17 columns as core_thread_messages with nullable thread_id; served via local.messages.page.
CREATE TABLE IF NOT EXISTS core_non_thread_messages (
  message_id TEXT PRIMARY KEY NOT NULL,
  kind TEXT NOT NULL CHECK(kind != 'thread'),
  from_name TEXT, from_agent_id TEXT, to_name TEXT, to_agent_id TEXT,
  thread_id TEXT,
  topic TEXT, summary TEXT, body TEXT NOT NULL,
  provenance_json TEXT NOT NULL, created_at BIGINT NOT NULL,
  metadata_json TEXT NOT NULL DEFAULT '{}', mention_json TEXT NOT NULL DEFAULT '[]',
  project TEXT, sender_session_id TEXT, idempotency_key TEXT
);
CREATE INDEX IF NOT EXISTS idx_core_non_thread_retention
  ON core_non_thread_messages(created_at, message_id);
CREATE INDEX IF NOT EXISTS idx_core_non_thread_from_agent
  ON core_non_thread_messages(kind, from_agent_id, created_at, message_id);
CREATE INDEX IF NOT EXISTS idx_core_non_thread_to_agent
  ON core_non_thread_messages(kind, to_agent_id, created_at, message_id);
CREATE INDEX IF NOT EXISTS idx_core_non_thread_from_name
  ON core_non_thread_messages(kind, from_name, created_at, message_id);
CREATE INDEX IF NOT EXISTS idx_core_non_thread_to_name
  ON core_non_thread_messages(kind, to_name, created_at, message_id);
CREATE INDEX IF NOT EXISTS idx_core_non_thread_topic
  ON core_non_thread_messages(kind, topic, created_at, message_id);
