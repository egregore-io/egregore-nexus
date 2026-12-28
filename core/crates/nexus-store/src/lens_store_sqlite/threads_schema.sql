-- Apply in one Lens database writer transaction. No local history import.
CREATE TABLE IF NOT EXISTS ref_counters (
        name TEXT PRIMARY KEY,
        value INTEGER NOT NULL CHECK (value >= 0)
    );

CREATE TABLE IF NOT EXISTS comment_threads (
            id TEXT PRIMARY KEY,
            ref_number INTEGER NOT NULL UNIQUE,
            subject_kind TEXT NOT NULL,
            subject_version INTEGER NOT NULL CHECK (subject_version >= 1),
            subject_key TEXT NOT NULL,
            subject_json TEXT NOT NULL,
            project_id TEXT,
            title TEXT,
            state TEXT NOT NULL DEFAULT 'open' CHECK (state IN ('open', 'closed')),
            created_at REAL NOT NULL,
            closed_at REAL,
            CHECK ((state = 'closed') = (closed_at IS NOT NULL))
        );

CREATE INDEX IF NOT EXISTS idx_comment_threads_subject
        ON comment_threads (subject_kind, subject_key, ref_number);

CREATE INDEX IF NOT EXISTS idx_comment_threads_project
        ON comment_threads (project_id, ref_number);

CREATE TABLE IF NOT EXISTS comment_thread_recipients (
            id TEXT PRIMARY KEY,
            thread_id TEXT NOT NULL,
            project_id TEXT NOT NULL,
            kind TEXT NOT NULL,
            source TEXT NOT NULL,
            target_id TEXT NOT NULL,
            added_at REAL NOT NULL,
            removed_at REAL
        );

CREATE UNIQUE INDEX IF NOT EXISTS uq_comment_thread_recipients_active
        ON comment_thread_recipients (thread_id, project_id, kind, source, target_id)
        WHERE removed_at IS NULL;

CREATE INDEX IF NOT EXISTS idx_comment_thread_recipients_thread
        ON comment_thread_recipients (thread_id, added_at);

CREATE TRIGGER IF NOT EXISTS trg_comment_thread_recipients_tombstone_only
        BEFORE UPDATE ON comment_thread_recipients
        WHEN OLD.removed_at IS NOT NULL OR NEW.removed_at IS NULL
            OR NEW.id IS NOT OLD.id OR NEW.thread_id IS NOT OLD.thread_id
            OR NEW.project_id IS NOT OLD.project_id OR NEW.kind IS NOT OLD.kind
            OR NEW.source IS NOT OLD.source OR NEW.target_id IS NOT OLD.target_id
            OR NEW.added_at IS NOT OLD.added_at
        BEGIN
            SELECT RAISE(ABORT, 'comment thread recipients change only by tombstone');
        END;

CREATE TABLE IF NOT EXISTS comment_entries (
            id TEXT PRIMARY KEY,
            address TEXT NOT NULL UNIQUE,
            thread_id TEXT NOT NULL,
            number INTEGER NOT NULL CHECK (number >= 1),
            kind TEXT NOT NULL CHECK (kind IN ('note', 'ask', 'reply', 'system')),
            author_type TEXT NOT NULL CHECK (author_type IN ('user', 'agent')),
            author_id TEXT NOT NULL,
            author_label TEXT NOT NULL,
            source TEXT NOT NULL CHECK (source IN ('local_user', 'relay', 'local_reply_door')),
            relay_provider_id TEXT,
            relay_message_id TEXT,
            body TEXT NOT NULL,
            created_at REAL NOT NULL,
            metadata_json TEXT,
            reply_to_entry_id TEXT,
            reply_capability_id TEXT,
            CHECK (source <> 'local_user' OR author_type = 'user'),
            CHECK (source <> 'relay'
                OR (relay_provider_id IS NOT NULL AND relay_message_id IS NOT NULL)),
            CHECK (source = 'relay'
                OR (relay_provider_id IS NULL AND relay_message_id IS NULL)),
            CHECK (source <> 'local_reply_door' OR (kind = 'reply' AND author_type = 'agent'
                AND reply_to_entry_id IS NOT NULL AND reply_capability_id IS NOT NULL)),
            CHECK (source = 'local_reply_door'
                OR (reply_to_entry_id IS NULL AND reply_capability_id IS NULL)),
            UNIQUE (thread_id, number)
        );

CREATE UNIQUE INDEX IF NOT EXISTS uq_comment_entries_relay
        ON comment_entries (relay_provider_id, relay_message_id)
        WHERE relay_message_id IS NOT NULL;

CREATE UNIQUE INDEX IF NOT EXISTS uq_comment_entries_reply_capability
        ON comment_entries (reply_capability_id)
        WHERE reply_capability_id IS NOT NULL;

CREATE TRIGGER IF NOT EXISTS trg_comment_entries_append_only
        BEFORE UPDATE ON comment_entries
        BEGIN
            SELECT RAISE(ABORT, 'comments are append-only');
        END;

-- Ordered references and a display snapshot. The attachment service owns the files.
CREATE TABLE IF NOT EXISTS comment_entry_attachments (
            entry_id TEXT NOT NULL REFERENCES comment_entries(id) ON DELETE CASCADE,
            number INTEGER NOT NULL CHECK (typeof(number) = 'integer' AND number >= 1),
            attachment_id TEXT NOT NULL,
            name TEXT NOT NULL,
            type TEXT NOT NULL,
            size INTEGER NOT NULL CHECK (typeof(size) = 'integer' AND size >= 0),
            PRIMARY KEY (entry_id, number)
        );

CREATE TRIGGER IF NOT EXISTS trg_comment_entry_attachments_frozen
        BEFORE UPDATE ON comment_entry_attachments
        BEGIN
            SELECT RAISE(ABORT, 'a comment attachment is frozen');
        END;

CREATE TABLE IF NOT EXISTS comment_entry_recipients (
            id TEXT PRIMARY KEY,
            entry_id TEXT NOT NULL,
            origin TEXT NOT NULL,
            thread_recipient_id TEXT,
            mention_ordinal INTEGER,
            link_id TEXT,
            project_id TEXT NOT NULL,
            kind TEXT NOT NULL,
            source TEXT NOT NULL,
            target_id TEXT NOT NULL,
            label TEXT,
            agent_id TEXT,
            session_id TEXT,
            admitted_at REAL NOT NULL,
            admission_version INTEGER,
            CHECK (origin IN ('thread', 'mention')),
            CHECK ((origin = 'thread') = (thread_recipient_id IS NOT NULL)),
            CHECK ((origin = 'mention') = (mention_ordinal IS NOT NULL)),
            CHECK (admission_version IS NULL OR admission_version = 2),
            CHECK (admission_version IS NULL OR label IS NOT NULL),
            CHECK (origin <> 'mention' OR (link_id IS NOT NULL AND admission_version = 2)),
            CHECK (admission_version IS NOT NULL OR (origin = 'thread' AND label IS NULL
                AND link_id IS NULL AND mention_ordinal IS NULL)),
            UNIQUE (entry_id, project_id, kind, source, target_id)
        );

CREATE TRIGGER IF NOT EXISTS trg_comment_entry_recipients_frozen
        BEFORE UPDATE ON comment_entry_recipients
        BEGIN
            SELECT RAISE(ABORT, 'a comment recipient snapshot is frozen');
        END;

CREATE TABLE IF NOT EXISTS comment_entry_receipts (
            id TEXT PRIMARY KEY,
            entry_recipient_id TEXT NOT NULL,
            number INTEGER NOT NULL CHECK (number >= 1),
            state TEXT NOT NULL
                CHECK (state IN ('not_sent', 'accepted_by_bus', 'failed', 'unknown')),
            provider_id TEXT,
            message_id TEXT,
            detail TEXT NOT NULL DEFAULT '',
            recorded_at REAL NOT NULL,
            CHECK (state <> 'accepted_by_bus'
                OR (provider_id IS NOT NULL AND message_id IS NOT NULL)),
            CHECK (state <> 'not_sent' OR message_id IS NULL),
            UNIQUE (entry_recipient_id, number)
        );

CREATE INDEX IF NOT EXISTS idx_comment_entry_receipts_message
        ON comment_entry_receipts (provider_id, message_id)
        WHERE message_id IS NOT NULL;

CREATE TRIGGER IF NOT EXISTS trg_comment_entry_receipts_append_only
        BEFORE UPDATE ON comment_entry_receipts
        BEGIN
            SELECT RAISE(ABORT, 'comment receipts are append-only');
        END;

CREATE TABLE IF NOT EXISTS comment_entry_admissions (
            entry_id TEXT PRIMARY KEY,
            admission_version INTEGER NOT NULL CHECK (admission_version = 2),
            thread_id TEXT NOT NULL,
            store_identity_id TEXT NOT NULL,
            authority_kind TEXT NOT NULL,
            authority_account_uid INTEGER NOT NULL,
            authority_ref TEXT,
            request_digest TEXT NOT NULL,
            recipient_count INTEGER NOT NULL CHECK (recipient_count BETWEEN 1 AND 32),
            admitted_at_ms INTEGER NOT NULL,
            CHECK (authority_kind <> 'host_local_user' OR authority_ref IS NULL)
        );

CREATE TRIGGER IF NOT EXISTS trg_comment_entry_admissions_frozen
        BEFORE UPDATE ON comment_entry_admissions
        BEGIN
            SELECT RAISE(ABORT, 'a comment admission is frozen');
        END;

CREATE TABLE IF NOT EXISTS comment_reply_capabilities (
            id TEXT PRIMARY KEY,
            request_id TEXT NOT NULL UNIQUE,
            entry_recipient_id TEXT NOT NULL UNIQUE,
            entry_id TEXT NOT NULL,
            thread_id TEXT NOT NULL,
            store_identity_id TEXT NOT NULL,
            profile_binding TEXT NOT NULL,
            authority_kind TEXT NOT NULL,
            authority_account_uid INTEGER NOT NULL,
            authority_ref TEXT,
            project_id TEXT NOT NULL,
            kind TEXT NOT NULL,
            source TEXT NOT NULL,
            target_id TEXT NOT NULL,
            link_id TEXT,
            label TEXT NOT NULL,
            digest TEXT NOT NULL UNIQUE,
            issued_at_ms INTEGER NOT NULL,
            expires_at_ms INTEGER NOT NULL CHECK (expires_at_ms = issued_at_ms + 86400000),
            state TEXT NOT NULL CHECK (state IN ('issued', 'consumed', 'revoked')),
            state_at_ms INTEGER,
            revoked_reason TEXT,
            reply_entry_id TEXT UNIQUE,
            submission_digest TEXT,
            CHECK (revoked_reason IS NULL OR revoked_reason IN
                ('thread_closed', 'cancelled', 'target_deleted', 'access_revoked',
                 'recipient_removed')),
            CHECK (authority_kind <> 'host_local_user' OR authority_ref IS NULL),
            CHECK (state <> 'issued' OR (state_at_ms IS NULL AND revoked_reason IS NULL
                AND reply_entry_id IS NULL AND submission_digest IS NULL)),
            CHECK (state <> 'consumed' OR (state_at_ms IS NOT NULL AND revoked_reason IS NULL
                AND reply_entry_id IS NOT NULL AND submission_digest IS NOT NULL)),
            CHECK (state <> 'revoked' OR (state_at_ms IS NOT NULL AND revoked_reason IS NOT NULL
                AND reply_entry_id IS NULL AND submission_digest IS NULL)),
            CHECK (state_at_ms IS NULL OR state_at_ms >= issued_at_ms)
        );

CREATE INDEX IF NOT EXISTS idx_comment_reply_capabilities_thread_state
        ON comment_reply_capabilities (thread_id, state);

CREATE INDEX IF NOT EXISTS idx_comment_reply_capabilities_target
        ON comment_reply_capabilities (project_id, kind, source, target_id, state);

CREATE INDEX IF NOT EXISTS idx_comment_reply_capabilities_link
        ON comment_reply_capabilities (link_id);

CREATE INDEX IF NOT EXISTS idx_comment_reply_capabilities_authority
        ON comment_reply_capabilities (authority_ref);

CREATE TRIGGER IF NOT EXISTS trg_comment_reply_capabilities_transition
        BEFORE UPDATE ON comment_reply_capabilities
        WHEN OLD.state <> 'issued' OR NEW.state NOT IN ('consumed', 'revoked')
            OR NEW.id IS NOT OLD.id
            OR NEW.request_id IS NOT OLD.request_id
            OR NEW.entry_recipient_id IS NOT OLD.entry_recipient_id
            OR NEW.entry_id IS NOT OLD.entry_id
            OR NEW.thread_id IS NOT OLD.thread_id
            OR NEW.store_identity_id IS NOT OLD.store_identity_id
            OR NEW.profile_binding IS NOT OLD.profile_binding
            OR NEW.authority_kind IS NOT OLD.authority_kind
            OR NEW.authority_account_uid IS NOT OLD.authority_account_uid
            OR NEW.authority_ref IS NOT OLD.authority_ref
            OR NEW.project_id IS NOT OLD.project_id
            OR NEW.kind IS NOT OLD.kind
            OR NEW.source IS NOT OLD.source
            OR NEW.target_id IS NOT OLD.target_id
            OR NEW.link_id IS NOT OLD.link_id
            OR NEW.label IS NOT OLD.label
            OR NEW.digest IS NOT OLD.digest
            OR NEW.issued_at_ms IS NOT OLD.issued_at_ms
            OR NEW.expires_at_ms IS NOT OLD.expires_at_ms
        BEGIN
            SELECT RAISE(ABORT, 'reply capabilities change only from issued to consumed or revoked');
        END;

CREATE TABLE IF NOT EXISTS lens_store_identity (
            singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
            id TEXT NOT NULL,
            created_at_ms INTEGER NOT NULL
        );

CREATE TRIGGER IF NOT EXISTS trg_lens_store_identity_immutable
        BEFORE UPDATE ON lens_store_identity
        BEGIN
            SELECT RAISE(ABORT, 'the store identity never changes');
        END;

CREATE TRIGGER IF NOT EXISTS trg_lens_store_identity_permanent
        BEFORE DELETE ON lens_store_identity
        BEGIN
            SELECT RAISE(ABORT, 'the store identity is never deleted');
        END;

-- Files supplies the current host spelling and normalized lookup location.
-- A detached identity and its discussions survive reuse of the old location.
CREATE TABLE IF NOT EXISTS file_identities (
            file_id TEXT PRIMARY KEY NOT NULL CHECK (
                length(CAST(file_id AS BLOB)) = 37 AND length(file_id) = 37 AND substr(file_id, 1, 5) = 'file_'
                AND substr(file_id, 6) NOT GLOB '*[^0-9a-f]*'
            ),
            project_id TEXT CHECK (project_id IS NULL OR length(project_id) > 0),
            path TEXT,
            location TEXT,
            revision INTEGER NOT NULL CHECK (typeof(revision) = 'integer' AND revision >= 1),
            CHECK ((path IS NULL AND location IS NULL) OR
                (path IS NOT NULL AND location IS NOT NULL AND length(path) > 0 AND length(location) > 0))
        );

CREATE UNIQUE INDEX IF NOT EXISTS idx_file_identities_location
        ON file_identities (coalesce(project_id, ''), location);

-- Distinct scoped locations may coexist, but an unscoped identity must be
-- the sole occupant until adopted. Index the location-first guard separately.
CREATE INDEX IF NOT EXISTS idx_file_identities_lookup ON file_identities (location, project_id);

-- Refresh the three original guards atomically on stores opened before adoption.
DROP TRIGGER IF EXISTS trg_file_identity_new;
DROP TRIGGER IF EXISTS trg_file_identity_revision;
DROP TRIGGER IF EXISTS trg_file_identity_immutable;

-- An unqualified upsert uses INSERT OR REPLACE. It may not replace either
-- the existing identity or another file occupying the target location.
CREATE TRIGGER IF NOT EXISTS trg_file_identity_new_v2
        BEFORE INSERT ON file_identities
        WHEN NEW.revision <> 1 OR NEW.location IS NULL
            OR EXISTS (SELECT 1 FROM file_identities WHERE file_id = NEW.file_id)
            OR EXISTS (SELECT 1 FROM file_identities
                WHERE location = NEW.location
                    AND (project_id IS NULL OR NEW.project_id IS NULL OR project_id = NEW.project_id))
        BEGIN
            SELECT RAISE(ABORT, 'expected a new file identity and available location');
        END;

CREATE TRIGGER IF NOT EXISTS trg_file_identity_location
        BEFORE UPDATE ON file_identities
        WHEN NEW.location IS NOT NULL AND EXISTS (
            SELECT 1 FROM file_identities
            WHERE location = NEW.location AND file_id <> OLD.file_id
                AND (project_id IS NULL OR NEW.project_id IS NULL))
        BEGIN
            SELECT RAISE(ABORT, 'an unscoped file cannot share a location with another identity');
        END;

CREATE TRIGGER IF NOT EXISTS trg_file_identity_revision_v2
        BEFORE UPDATE ON file_identities
        WHEN NEW.revision <> OLD.revision +
            (NEW.path IS NOT OLD.path OR NEW.location IS NOT OLD.location OR NEW.project_id IS NOT OLD.project_id)
        BEGIN
            SELECT RAISE(ABORT, 'advance the revision once for each file relocation or adoption');
        END;

CREATE TRIGGER IF NOT EXISTS trg_file_identity_immutable_v2
        BEFORE UPDATE ON file_identities
        WHEN NEW.file_id IS NOT OLD.file_id
            OR (NEW.project_id IS NOT OLD.project_id AND (
                OLD.project_id IS NOT NULL OR OLD.location IS NULL
                OR NEW.location IS NOT OLD.location OR NEW.path IS NOT OLD.path))
        BEGIN
            SELECT RAISE(ABORT, 'only an attached unscoped file can be adopted in place');
        END;

CREATE TRIGGER IF NOT EXISTS trg_file_identity_permanent
        BEFORE DELETE ON file_identities
        BEGIN
            SELECT RAISE(ABORT, 'detach a file identity instead of deleting it');
        END;

CREATE TABLE IF NOT EXISTS file_comment_anchors (
            thread_id TEXT PRIMARY KEY,
            file_id TEXT NOT NULL REFERENCES file_identities(file_id),
            start_line INTEGER NOT NULL CHECK (start_line >= 1),
            end_line INTEGER NOT NULL CHECK (end_line >= start_line),
            state TEXT NOT NULL CHECK (state IN ('placed', 'edited', 'drifted')),
            change_id TEXT,
            updated_at REAL NOT NULL,
            drift_line INTEGER
        );

CREATE INDEX IF NOT EXISTS idx_file_comment_anchors_file ON file_comment_anchors (file_id);


CREATE TABLE IF NOT EXISTS file_comment_baselines (
            file_id TEXT PRIMARY KEY NOT NULL REFERENCES file_identities(file_id),
            content_hash TEXT NOT NULL,
            content TEXT NOT NULL,
            size INTEGER NOT NULL CHECK (size >= 0),
            mtime_ns INTEGER,
            observed_at REAL NOT NULL
        );

CREATE TABLE IF NOT EXISTS file_change_log (
            id TEXT PRIMARY KEY,
            ref_number INTEGER NOT NULL UNIQUE,
            file_id TEXT NOT NULL REFERENCES file_identities(file_id),
            changed_at REAL NOT NULL,
            recorded_at REAL NOT NULL,
            author TEXT,
            before_hash TEXT NOT NULL,
            after_hash TEXT NOT NULL,
            added INTEGER NOT NULL CHECK (added >= 0),
            removed INTEGER NOT NULL CHECK (removed >= 0),
            diff TEXT NOT NULL,
            truncated INTEGER NOT NULL CHECK (truncated IN (0, 1)),
            moved_json TEXT NOT NULL DEFAULT '[]'
        );

CREATE INDEX IF NOT EXISTS idx_file_change_log_file ON file_change_log (file_id, ref_number);

CREATE TABLE IF NOT EXISTS file_owners (
            file_id TEXT PRIMARY KEY NOT NULL REFERENCES file_identities(file_id),
            owner_kind TEXT NOT NULL CHECK (owner_kind IN ('agent', 'human', 'none')),
            owner_id TEXT NOT NULL,
            owner_label TEXT NOT NULL,
            project_id TEXT,
            recipient_kind TEXT,
            recipient_source TEXT,
            recipient_target_id TEXT,
            updated_at REAL NOT NULL
        );

CREATE TABLE IF NOT EXISTS comment_delivery_batches (
            id TEXT PRIMARY KEY,
            path TEXT NOT NULL,
            idempotency_key TEXT NOT NULL UNIQUE,
            project_id TEXT NOT NULL,
            recipient_kind TEXT NOT NULL,
            recipient_source TEXT NOT NULL,
            recipient_target_id TEXT NOT NULL,
            recipient_label TEXT NOT NULL,
            message_body TEXT NOT NULL,
            state TEXT NOT NULL CHECK (state IN ('pending', 'accepted_by_bus', 'failed', 'unknown')),
            provider_id TEXT,
            message_id TEXT,
            detail TEXT NOT NULL DEFAULT '',
            created_at REAL NOT NULL,
            updated_at REAL NOT NULL
        );

CREATE TABLE IF NOT EXISTS comment_delivery_batch_members (
            batch_id TEXT NOT NULL REFERENCES comment_delivery_batches(id) ON DELETE CASCADE,
            ordinal INTEGER NOT NULL CHECK (ordinal >= 0),
            entry_recipient_id TEXT NOT NULL,
            thread_id TEXT NOT NULL,
            entry_id TEXT NOT NULL,
            PRIMARY KEY (batch_id, ordinal),
            UNIQUE (batch_id, entry_recipient_id)
        );

CREATE INDEX IF NOT EXISTS idx_comment_delivery_batch_members_snapshot ON comment_delivery_batch_members (entry_recipient_id);

CREATE INDEX IF NOT EXISTS idx_comment_delivery_batches_path ON comment_delivery_batches (path, state);

CREATE TABLE IF NOT EXISTS comment_dispatch_claims (
            entry_recipient_id TEXT PRIMARY KEY,
            dispatch_key TEXT NOT NULL,
            batch_id TEXT REFERENCES comment_delivery_batches(id) ON DELETE CASCADE,
            created_at REAL NOT NULL,
            updated_at REAL NOT NULL
        );

CREATE TABLE IF NOT EXISTS comment_file_owner_envelopes (
            entry_recipient_id TEXT NOT NULL PRIMARY KEY,
            message_body TEXT NOT NULL CHECK (typeof(message_body) = 'text' AND length(message_body) > 0)
        );

CREATE TRIGGER IF NOT EXISTS trg_comment_file_owner_envelopes_frozen
        BEFORE UPDATE ON comment_file_owner_envelopes
        BEGIN
            SELECT RAISE(ABORT, 'a file owner delivery envelope is frozen');
        END;

CREATE TABLE IF NOT EXISTS comment_superseded_snapshots (
            entry_recipient_id TEXT NOT NULL PRIMARY KEY,
            entry_id TEXT NOT NULL,
            dispatch_key TEXT NOT NULL,
            superseded_at REAL NOT NULL
        );

CREATE INDEX IF NOT EXISTS idx_comment_superseded_snapshots_entry ON comment_superseded_snapshots (entry_id);

CREATE TABLE IF NOT EXISTS comment_thread_closures (
            thread_id TEXT PRIMARY KEY,
            subject_kind TEXT NOT NULL,
            subject_key TEXT NOT NULL,
            subject_ref TEXT,
            reason TEXT NOT NULL,
            cause TEXT NOT NULL CHECK (cause IN ('subject', 'catch_up')),
            closed_at REAL NOT NULL
        );

CREATE TABLE IF NOT EXISTS comment_lifecycle_catch_up (
            id INTEGER PRIMARY KEY CHECK (id = 1),
            ran_at REAL NOT NULL,
            closed_count INTEGER NOT NULL CHECK (closed_count >= 0)
        );
