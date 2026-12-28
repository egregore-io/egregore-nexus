-- Durable per-conversation and per-helper monotonic step numbering.
-- Stored in persistent nexus.db so numbers survive restarts and transport.db rebuilds.
-- Helper streams use their own (session_id, helper_id) counter row so helper steps never
-- interleave into the main conversation's sequence.

CREATE TABLE IF NOT EXISTS conversation_step_counters (
    session_id TEXT NOT NULL,
    helper_id TEXT NOT NULL DEFAULT '',
    next_number INTEGER NOT NULL DEFAULT 1000000000,
    PRIMARY KEY (session_id, helper_id)
);

CREATE TABLE IF NOT EXISTS conversation_steps (
    session_id TEXT NOT NULL,
    helper_id TEXT NOT NULL DEFAULT '',
    step_number INTEGER NOT NULL,
    step_id TEXT NOT NULL,
    turn_id TEXT,
    parent_turn_id TEXT,
    dedup_key TEXT,
    kind TEXT NOT NULL,
    source TEXT NOT NULL,
    occurred_at_ms INTEGER NOT NULL,
    assigned_at_ms INTEGER NOT NULL,
    payload_json TEXT,
    PRIMARY KEY (session_id, helper_id, step_number),
    UNIQUE (step_id)
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_conversation_steps_dedup
    ON conversation_steps (session_id, helper_id, dedup_key)
    WHERE dedup_key IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_conversation_steps_session_helper
    ON conversation_steps (session_id, helper_id, step_number);
