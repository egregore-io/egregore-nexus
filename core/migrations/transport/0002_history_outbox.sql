-- Transport-only SQLite outbox. Save evidence in the same commit as admission
-- or delivery, even if the rich rows are retired before the durable writer runs.
CREATE TABLE IF NOT EXISTS history_outbox (
  seq INTEGER PRIMARY KEY AUTOINCREMENT,
  message_id TEXT NOT NULL,
  recipient TEXT,
  runtime_id TEXT,
  payload TEXT,
  settled_at BIGINT
);
-- Quarantined outbox rows whose recipient was unresolved or ambiguous. Holds transport
-- cleanup strictly for the quarantined message_id without blocking subsequent valid rows.
CREATE TABLE IF NOT EXISTS history_outbox_quarantine (
  seq INTEGER PRIMARY KEY,
  message_id TEXT NOT NULL,
  recipient TEXT,
  runtime_id TEXT,
  settled_at BIGINT,
  reason TEXT NOT NULL,
  quarantined_at BIGINT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_history_outbox_quarantine_message
  ON history_outbox_quarantine(message_id);
CREATE TRIGGER IF NOT EXISTS history_on_thread_insert AFTER INSERT ON messages
WHEN NEW.kind='thread' AND NEW.thread_id IS NOT NULL
BEGIN
  INSERT INTO history_outbox(message_id,payload)
  VALUES(NEW.message_id,json_array(
    NEW.message_id, NEW.kind, NEW.from_name, NEW.from_agent_id, NEW.to_name,
    NEW.to_agent_id, NEW.thread_id, NEW.topic, NEW.summary, NEW.body,
    COALESCE(NEW.provenance,'{}'), NEW.created_at, COALESCE(NEW.metadata_json,'{}'),
    COALESCE(NEW.mention_json,'[]'), NEW.project, NEW.sender_session_id, NEW.idempotency_key));
END;
CREATE TRIGGER IF NOT EXISTS history_on_non_thread_insert AFTER INSERT ON messages
WHEN NEW.kind != 'thread'
BEGIN
  INSERT INTO history_outbox(message_id,payload)
  VALUES(NEW.message_id,json_array(
    NEW.message_id, NEW.kind, NEW.from_name, NEW.from_agent_id, NEW.to_name,
    NEW.to_agent_id, NEW.thread_id, NEW.topic, NEW.summary, NEW.body,
    COALESCE(NEW.provenance,'{}'), NEW.created_at, COALESCE(NEW.metadata_json,'{}'),
    COALESCE(NEW.mention_json,'[]'), NEW.project, NEW.sender_session_id, NEW.idempotency_key));
END;
CREATE TRIGGER IF NOT EXISTS history_on_delivery AFTER UPDATE OF state ON in_flight
WHEN NEW.state IN ('delivered','acked') AND OLD.state NOT IN ('delivered','acked')
BEGIN
  INSERT INTO history_outbox(message_id,recipient,runtime_id,settled_at)
  VALUES(NEW.message_id,NEW.recipient_agent_id, NEW.recipient_session,
         COALESCE(NEW.delivered_at,NEW.acked_at));
END;
