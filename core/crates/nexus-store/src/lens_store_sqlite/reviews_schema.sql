-- Reviews of files: PDF, picture, HTML and mock-up pages. Apply after the
-- Threads tables, in the same Lens database and the same writer transaction.
-- A review belongs to one file identity and uses its storage subject
-- ("file:<file_id>"), so its rows, its threads and its notes share one revision.
-- The bytes of a version are never here. A row names them by their SHA-256.

-- What Lens last saw of the file on the computer that holds it.
CREATE TABLE IF NOT EXISTS review_files (
    file_id TEXT PRIMARY KEY NOT NULL REFERENCES file_identities(file_id),
    disk_sha256 TEXT NOT NULL CHECK (length(disk_sha256) = 64 AND disk_sha256 NOT GLOB '*[^0-9a-f]*'),
    disk_stamp TEXT NOT NULL CHECK (length(disk_stamp) BETWEEN 1 AND 256),
    -- Pin numbers up to this one were given out in a former store, also to pins that are not here.
    former_mark_numbers INTEGER NOT NULL DEFAULT 0 CHECK (typeof(former_mark_numbers) = 'integer' AND former_mark_numbers >= 0),
    updated_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS review_versions (
    file_id TEXT NOT NULL REFERENCES review_files(file_id),
    version_number INTEGER NOT NULL CHECK (typeof(version_number) = 'integer' AND version_number >= 1),
    -- Names the version with its text edits; the content alone when it has none.
    fingerprint TEXT NOT NULL CHECK (length(fingerprint) = 64 AND fingerprint NOT GLOB '*[^0-9a-f]*'),
    content_sha256 TEXT NOT NULL CHECK (length(content_sha256) = 64 AND content_sha256 NOT GLOB '*[^0-9a-f]*'),
    byte_size INTEGER NOT NULL CHECK (typeof(byte_size) = 'integer' AND byte_size BETWEEN 0 AND 52428800),
    mime_type TEXT NOT NULL CHECK (length(mime_type) BETWEEN 3 AND 127),
    -- 'local_cas': a file named by its hash in Lens's own review folder.
    storage_kind TEXT NOT NULL CHECK (storage_kind IN ('local_cas')),
    blob_ref TEXT NOT NULL CHECK (length(blob_ref) BETWEEN 1 AND 512),
    -- The first version whose text edits still count here. Itself: no earlier ones do.
    edits_from INTEGER NOT NULL CHECK (edits_from BETWEEN 1 AND version_number),
    author_label TEXT NOT NULL CHECK (length(author_label) BETWEEN 1 AND 120),
    kind TEXT NOT NULL CHECK (kind IN
        ('initial', 'manual', 'ai_accepted', 'auto_before_send', 'restore', 'return')),
    summary TEXT NOT NULL DEFAULT '' CHECK (length(summary) <= 500),
    merged_count INTEGER NOT NULL DEFAULT 1 CHECK (merged_count >= 1),
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    CHECK (storage_kind <> 'local_cas' OR blob_ref = content_sha256),
    PRIMARY KEY (file_id, version_number)
);

-- Whether a stored file is still pointed to (cleaning), and by which versions.
CREATE INDEX IF NOT EXISTS idx_review_versions_content ON review_versions (content_sha256);

CREATE TRIGGER IF NOT EXISTS trg_review_versions_next
    BEFORE INSERT ON review_versions
    WHEN NEW.version_number <> 1 + coalesce(
        (SELECT max(version_number) FROM review_versions WHERE file_id = NEW.file_id), 0)
    BEGIN
        SELECT RAISE(ABORT, 'a review version is added after the newest one');
    END;

-- Only text that one version changed. The edits of a version are its own rows
-- and those of the versions from edits_from on; the newest row of a key counts.
CREATE TABLE IF NOT EXISTS review_text_edits (
    file_id TEXT NOT NULL,
    version_number INTEGER NOT NULL,
    ordinal INTEGER NOT NULL CHECK (ordinal BETWEEN 0 AND 511),
    text_key TEXT NOT NULL CHECK (length(text_key) BETWEEN 1 AND 2048),
    page INTEGER NOT NULL CHECK (page BETWEEN 1 AND 100000),
    before_text TEXT NOT NULL CHECK (length(before_text) <= 16000),
    after_text TEXT NOT NULL CHECK (length(after_text) <= 16000),
    anchor_json TEXT NOT NULL,
    PRIMARY KEY (file_id, version_number, ordinal),
    UNIQUE (file_id, version_number, text_key),
    FOREIGN KEY (file_id, version_number) REFERENCES review_versions(file_id, version_number)
);

CREATE TRIGGER IF NOT EXISTS trg_review_text_edits_frozen
    BEFORE UPDATE ON review_text_edits
    BEGIN
        SELECT RAISE(ABORT, 'the text edits of a review version are frozen');
    END;

CREATE TRIGGER IF NOT EXISTS trg_review_text_edits_kept
    BEFORE DELETE ON review_text_edits
    BEGIN
        SELECT RAISE(ABORT, 'the text edits of a review version are kept');
    END;

-- A pinned note. Its place on the page is in the thread's subject and never changes.
CREATE TABLE IF NOT EXISTS review_marks (
    thread_id TEXT PRIMARY KEY NOT NULL REFERENCES comment_threads(id),
    file_id TEXT NOT NULL REFERENCES review_files(file_id),
    mark_number INTEGER NOT NULL CHECK (mark_number >= 1),
    version_number INTEGER NOT NULL,
    kept_version INTEGER,
    -- An agent answered this note with that version, for that comment.
    addressed_version INTEGER,
    addressed_entry INTEGER CHECK (addressed_entry IS NULL OR addressed_entry >= 1),
    -- Comments up to this one went out before the note was kept or reopened.
    repeat_through_entry INTEGER NOT NULL DEFAULT 0 CHECK (repeat_through_entry >= 0),
    -- The comment whose answer was not taken because the file had changed: it can be sent again.
    resend_entry INTEGER CHECK (resend_entry IS NULL OR resend_entry >= 1),
    hidden INTEGER NOT NULL DEFAULT 0 CHECK (hidden IN (0, 1)),
    UNIQUE (file_id, mark_number),
    UNIQUE (thread_id, file_id),
    FOREIGN KEY (file_id, version_number) REFERENCES review_versions(file_id, version_number),
    FOREIGN KEY (file_id, kept_version) REFERENCES review_versions(file_id, version_number),
    FOREIGN KEY (file_id, addressed_version) REFERENCES review_versions(file_id, version_number),
    CHECK (addressed_entry IS NULL OR addressed_version IS NOT NULL)
);

CREATE TRIGGER IF NOT EXISTS trg_review_marks_place
    BEFORE UPDATE ON review_marks
    WHEN OLD.hidden = 1 OR NEW.thread_id IS NOT OLD.thread_id OR NEW.file_id IS NOT OLD.file_id
        OR NEW.mark_number IS NOT OLD.mark_number OR NEW.version_number IS NOT OLD.version_number
        OR NEW.repeat_through_entry < OLD.repeat_through_entry
    BEGIN
        SELECT RAISE(ABORT, 'a review mark keeps its place, and a removed one stays removed');
    END;

-- Which version a comment was sent about. Fixed at the first Send, in an ordinary
-- discussion of the file by the very write that addresses the comment.
CREATE TABLE IF NOT EXISTS review_sends (
    thread_id TEXT NOT NULL REFERENCES comment_threads(id),
    entry_number INTEGER NOT NULL CHECK (entry_number >= 1),
    file_id TEXT NOT NULL,
    version_number INTEGER NOT NULL,
    content_sha256 TEXT NOT NULL CHECK (length(content_sha256) = 64),
    PRIMARY KEY (thread_id, entry_number),
    FOREIGN KEY (file_id, version_number) REFERENCES review_versions(file_id, version_number)
);

CREATE INDEX IF NOT EXISTS idx_review_sends_version ON review_sends (file_id, version_number);

CREATE TRIGGER IF NOT EXISTS trg_review_sends_place
    BEFORE INSERT ON review_sends
    WHEN NOT EXISTS (SELECT 1 FROM review_versions v WHERE v.file_id = NEW.file_id
            AND v.version_number = NEW.version_number AND v.content_sha256 = NEW.content_sha256)
        OR NOT EXISTS (SELECT 1 FROM comment_threads t WHERE t.id = NEW.thread_id AND t.subject_key = NEW.file_id
            AND (t.subject_kind = 'file' OR EXISTS (SELECT 1 FROM review_marks m
                WHERE m.thread_id = NEW.thread_id AND m.file_id = NEW.file_id)))
        OR EXISTS (SELECT 1 FROM comment_threads t WHERE t.id = NEW.thread_id AND t.subject_kind = 'file'
            AND NOT EXISTS (SELECT 1 FROM comment_entries e
                WHERE e.thread_id = t.id AND e.number = NEW.entry_number))
        OR EXISTS (SELECT 1 FROM comment_threads t
            JOIN comment_entries e ON e.thread_id = t.id AND e.number = NEW.entry_number
            JOIN comment_entry_recipients r ON r.entry_id = e.id
            WHERE t.id = NEW.thread_id AND t.subject_kind = 'file')
    BEGIN
        SELECT RAISE(ABORT, 'a send is about a version of its own file and is bound before it goes out');
    END;

CREATE TRIGGER IF NOT EXISTS trg_review_sends_frozen
    BEFORE UPDATE ON review_sends
    BEGIN
        SELECT RAISE(ABORT, 'a send stays bound to its version');
    END;

CREATE TRIGGER IF NOT EXISTS trg_review_sends_kept
    BEFORE DELETE ON review_sends
    BEGIN
        SELECT RAISE(ABORT, 'what was sent is kept');
    END;

-- An agent's returned file, so that the same return twice is one version.
CREATE TABLE IF NOT EXISTS review_returns (
    file_id TEXT NOT NULL,
    version_number INTEGER NOT NULL,
    base_version INTEGER NOT NULL CHECK (base_version < version_number),
    -- The proven sender, never a name.
    agent_source TEXT NOT NULL CHECK (length(agent_source) > 0),
    agent_id TEXT NOT NULL CHECK (length(agent_id) > 0),
    PRIMARY KEY (file_id, version_number),
    FOREIGN KEY (file_id, version_number) REFERENCES review_versions(file_id, version_number),
    FOREIGN KEY (file_id, base_version) REFERENCES review_versions(file_id, version_number)
);

CREATE TRIGGER IF NOT EXISTS trg_review_returns_frozen
    BEFORE UPDATE ON review_returns
    BEGIN
        SELECT RAISE(ABORT, 'who returned a version is fixed');
    END;

-- What became of one message with an answer in it. Coming again whole it gets the same
-- result; anything else under its ID is refused.
CREATE TABLE IF NOT EXISTS review_answers (
    message_provider TEXT NOT NULL CHECK (length(message_provider) > 0),
    message_id TEXT NOT NULL CHECK (length(message_id) > 0),
    file_id TEXT NOT NULL REFERENCES review_files(file_id),
    thread_id TEXT NOT NULL REFERENCES comment_threads(id),
    entry_number INTEGER NOT NULL CHECK (entry_number >= 1),
    agent_source TEXT NOT NULL,
    agent_provider TEXT NOT NULL,
    agent_integration TEXT NOT NULL,
    agent_kind TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    -- Words, base version, asked entry, and what the sender said of its file or its suggestions.
    content_sha256 TEXT NOT NULL CHECK (length(content_sha256) = 64),
    -- The bytes as they really came.
    returned_sha256 TEXT CHECK (returned_sha256 IS NULL OR length(returned_sha256) = 64),
    returned_size INTEGER CHECK ((returned_size IS NULL) = (returned_sha256 IS NULL)),
    reply_entry_id TEXT NOT NULL REFERENCES comment_entries(id),
    version_number INTEGER,
    not_taken TEXT,
    created_at REAL NOT NULL,
    PRIMARY KEY (message_provider, message_id),
    FOREIGN KEY (file_id, version_number) REFERENCES review_versions(file_id, version_number)
);

CREATE TRIGGER IF NOT EXISTS trg_review_answers_frozen
    BEFORE UPDATE ON review_answers
    BEGIN
        SELECT RAISE(ABORT, 'what became of a message is fixed');
    END;

CREATE TRIGGER IF NOT EXISTS trg_review_answers_kept
    BEFORE DELETE ON review_answers
    BEGIN
        SELECT RAISE(ABORT, 'what became of a message is kept');
    END;

CREATE TABLE IF NOT EXISTS review_suggestions (
    id TEXT PRIMARY KEY NOT NULL,
    file_id TEXT NOT NULL REFERENCES review_files(file_id),
    thread_id TEXT REFERENCES comment_threads(id),
    author_label TEXT NOT NULL CHECK (length(author_label) BETWEEN 1 AND 120),
    summary TEXT NOT NULL DEFAULT '' CHECK (length(summary) <= 1000),
    base_sha256 TEXT NOT NULL CHECK (length(base_sha256) = 64),
    kind TEXT NOT NULL CHECK (kind IN
        ('text_replace', 'text_insert', 'highlight', 'whiteout', 'form_value', 'note', 'pdf_patch')),
    page INTEGER NOT NULL CHECK (page BETWEEN 1 AND 100000),
    rect_json TEXT,
    before_text TEXT NOT NULL DEFAULT '' CHECK (length(before_text) <= 16000),
    after_text TEXT NOT NULL DEFAULT '' CHECK (length(after_text) <= 16000),
    anchor_key TEXT NOT NULL DEFAULT '' CHECK (length(anchor_key) <= 2048),
    -- Details, with the page excerpts of a returned PDF (20 pages, 4,000 characters
    -- before and after). The returned PDF itself is a review version, named by its number and hash.
    payload_json TEXT NOT NULL DEFAULT '{}' CHECK (length(CAST(payload_json AS BLOB)) <= 524288),
    status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'accepted', 'rejected')),
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_review_suggestions_file ON review_suggestions (file_id, status, created_at);
CREATE INDEX IF NOT EXISTS idx_review_suggestions_base ON review_suggestions (file_id, base_sha256);

-- Only its status changes. A list can therefore leave the details out and read them once.
CREATE TRIGGER IF NOT EXISTS trg_review_suggestions_status_only
    BEFORE UPDATE ON review_suggestions
    WHEN NEW.id IS NOT OLD.id OR NEW.file_id IS NOT OLD.file_id OR NEW.thread_id IS NOT OLD.thread_id
        OR NEW.author_label IS NOT OLD.author_label OR NEW.summary IS NOT OLD.summary OR NEW.base_sha256 IS NOT OLD.base_sha256
        OR NEW.kind IS NOT OLD.kind OR NEW.page IS NOT OLD.page OR NEW.rect_json IS NOT OLD.rect_json
        OR NEW.before_text IS NOT OLD.before_text OR NEW.after_text IS NOT OLD.after_text OR NEW.anchor_key IS NOT OLD.anchor_key
        OR NEW.payload_json IS NOT OLD.payload_json OR NEW.created_at IS NOT OLD.created_at
    BEGIN
        SELECT RAISE(ABORT, 'a suggestion only changes its status');
    END;

-- A version changes in two ways only: a quick save joins the save before it while
-- nothing points at that one, or its unchanged bytes move to another store.
CREATE TRIGGER IF NOT EXISTS trg_review_versions_change
    BEFORE UPDATE ON review_versions
    WHEN NEW.file_id IS NOT OLD.file_id OR NEW.version_number IS NOT OLD.version_number
        OR NEW.kind IS NOT OLD.kind OR NEW.author_label IS NOT OLD.author_label
        OR NEW.created_at IS NOT OLD.created_at OR NEW.mime_type IS NOT OLD.mime_type
        OR NEW.edits_from IS NOT OLD.edits_from
        OR (NEW.content_sha256 IS OLD.content_sha256 AND NEW.merged_count IS OLD.merged_count
            AND (NEW.byte_size IS NOT OLD.byte_size OR NEW.fingerprint IS NOT OLD.fingerprint))
        OR (NEW.merged_count IS NOT OLD.merged_count OR NEW.content_sha256 IS NOT OLD.content_sha256)
            AND (NEW.merged_count <> OLD.merged_count + 1 OR OLD.kind <> 'manual'
                OR EXISTS (SELECT 1 FROM review_versions v
                    WHERE v.file_id = OLD.file_id AND v.version_number > OLD.version_number)
                OR EXISTS (SELECT 1 FROM review_text_edits e
                    WHERE e.file_id = OLD.file_id AND e.version_number = OLD.version_number)
                OR EXISTS (SELECT 1 FROM review_marks m WHERE m.file_id = OLD.file_id
                    AND OLD.version_number IN (m.version_number, m.kept_version, m.addressed_version))
                OR EXISTS (SELECT 1 FROM review_sends s
                    WHERE s.file_id = OLD.file_id AND s.version_number = OLD.version_number)
                OR EXISTS (SELECT 1 FROM review_suggestions g
                    WHERE g.file_id = OLD.file_id AND g.base_sha256 = OLD.content_sha256))
    BEGIN
        SELECT RAISE(ABORT, 'a review version that something points at does not change');
    END;

CREATE TRIGGER IF NOT EXISTS trg_review_versions_kept
    BEFORE DELETE ON review_versions
    BEGIN
        SELECT RAISE(ABORT, 'review versions are kept');
    END;
