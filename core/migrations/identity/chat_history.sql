-- Continuity history, separate from the short-lived session projections.
CREATE TABLE IF NOT EXISTS chat_turn_owners (
    position INTEGER PRIMARY KEY AUTOINCREMENT,
    session_id TEXT NOT NULL,
    helper_id TEXT NOT NULL,
    turn_id TEXT NOT NULL,
    owner TEXT NOT NULL CHECK(owner IN ('sqlite','pact')),
    segment TEXT NOT NULL,
    producer TEXT,
    client TEXT,
    started INTEGER NOT NULL,
    finished INTEGER,
    incomplete INTEGER NOT NULL DEFAULT 0,
    UNIQUE(session_id, helper_id, turn_id)
);
CREATE INDEX IF NOT EXISTS chat_by_session ON chat_turn_owners(session_id, position);
CREATE INDEX IF NOT EXISTS chat_by_segment ON chat_turn_owners(session_id, segment, position);
CREATE INDEX IF NOT EXISTS chat_open ON chat_turn_owners(session_id,helper_id) WHERE finished IS NULL;
CREATE TABLE IF NOT EXISTS chat_plain_pieces (
    turn_position INTEGER NOT NULL REFERENCES chat_turn_owners(position) ON DELETE CASCADE,
    seq INTEGER NOT NULL,
    kind TEXT NOT NULL,
    data TEXT NOT NULL,
    created INTEGER NOT NULL,
    PRIMARY KEY(turn_position,seq)
) WITHOUT ROWID;

-- Keep routing and branch identifiers for both writers, never PACT content.
CREATE TABLE IF NOT EXISTS chat_tool_owners (
    session_id TEXT NOT NULL,
    helper_id TEXT NOT NULL,
    tool_id TEXT NOT NULL,
    turn_position INTEGER NOT NULL REFERENCES chat_turn_owners(position) ON DELETE CASCADE,
    PRIMARY KEY(session_id,helper_id,tool_id)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS chat_prompt_links (
    turn_position INTEGER NOT NULL REFERENCES chat_turn_owners(position) ON DELETE CASCADE,
    relation TEXT NOT NULL CHECK(relation IN ('client','parent','supersedes')),
    identifier TEXT NOT NULL,
    PRIMARY KEY(turn_position,relation,identifier)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS chat_link_target ON chat_prompt_links(identifier,relation,turn_position);
CREATE VIEW IF NOT EXISTS chat_active_turns AS
SELECT t.* FROM chat_turn_owners t WHERE t.finished IS NOT NULL AND NOT EXISTS (
    SELECT 1 FROM chat_prompt_links old
    JOIN chat_prompt_links replacement ON replacement.identifier=old.identifier
      AND replacement.turn_position>old.turn_position
      AND ((old.relation='client' AND replacement.relation='supersedes')
        OR (old.relation='parent' AND replacement.relation='parent'))
    JOIN chat_turn_owners newer ON newer.position=replacement.turn_position
    WHERE old.turn_position=t.position AND newer.finished IS NOT NULL
      AND newer.session_id=t.session_id AND newer.helper_id=t.helper_id
);
