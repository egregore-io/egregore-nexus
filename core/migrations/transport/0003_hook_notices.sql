-- Which messages a message answers. Goes away with the message.
CREATE TABLE IF NOT EXISTS message_answers (
  message_id TEXT PRIMARY KEY NOT NULL,
  answers_json TEXT NOT NULL
);
CREATE TRIGGER IF NOT EXISTS message_answers_go_with_message AFTER DELETE ON messages
BEGIN
  DELETE FROM message_answers WHERE message_id = OLD.message_id;
END;

-- What plugins are still to be told, in order. Written in the transaction that accepts what the
-- notice is about. Nothing outside refers to these tables, so a hook with much more traffic can
-- keep the same tables in a file of its own.
CREATE TABLE IF NOT EXISTS hook_notices (
  seq INTEGER PRIMARY KEY AUTOINCREMENT,
  hook TEXT NOT NULL,
  payload TEXT NOT NULL
);
-- One row per listener that does not have the notice yet.
CREATE TABLE IF NOT EXISTS hook_notices_due (
  listener TEXT NOT NULL,
  seq INTEGER NOT NULL,
  PRIMARY KEY (listener, seq)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS idx_hook_notices_due_seq ON hook_notices_due(seq);
CREATE TRIGGER IF NOT EXISTS hook_notice_goes_with_last_listener AFTER DELETE ON hook_notices_due
WHEN NOT EXISTS (SELECT 1 FROM hook_notices_due WHERE seq = OLD.seq)
BEGIN
  DELETE FROM hook_notices WHERE seq = OLD.seq;
END;
