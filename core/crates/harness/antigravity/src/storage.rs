//! Antigravity-owned runtime state persisted in the shared Nexus store.
//!
//! Generic identity and active runtime rows live in `nexus-store`'s shared tables. This module
//! owns the Antigravity-specific sidecar state needed to revive or adopt a headed native bridge
//! (`--conversation <id>`, `transcript_full.jsonl` path, tmux coordinates, and byte cursors)
//! without inferring them from process-local memory.

use std::path::{Path, PathBuf};

use libsql::params;
use nexus_common::{now, NexusError};
use nexus_contracts::SessionId;
use nexus_store::repos::IdentitySessions;
use nexus_store::Store;

/// Runtime metadata written when a headed Antigravity native bridge is launched.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AntigravityRuntimeLaunch {
    pub runtime_id: SessionId,
    pub bridge_dir: PathBuf,
    pub antigravity_session_id: Option<String>,
    pub launch_cwd: PathBuf,
    pub transcript_path: Option<PathBuf>,
    pub bridge_pid: Option<u32>,
    pub add_dirs: Vec<String>,
    pub execution_mode: Option<String>,
}

/// Persisted launch workspace (`--add-dir`) and execution settings (`--mode`) surviving restarts.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AntigravityLaunchSettings {
    pub add_dirs: Vec<String>,
    pub execution_mode: Option<String>,
}

/// Maximum number of retired root conversation IDs retained per runtime.
pub const MAX_RETIRED_ROOTS: usize = 64;

/// Append `conv_id` to `retired` if not already present, evicting the oldest entry past
/// [`MAX_RETIRED_ROOTS`].
pub fn record_retired_root(retired: &mut Vec<String>, conv_id: &str) {
    if retired.iter().any(|existing| existing == conv_id) {
        return;
    }
    retired.push(conv_id.to_owned());
    if retired.len() > MAX_RETIRED_ROOTS {
        let excess = retired.len() - MAX_RETIRED_ROOTS;
        retired.drain(..excess);
    }
}

/// One row from `antigravity_runtime_state`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AntigravityRuntimeState {
    pub runtime_id: SessionId,
    pub bridge_dir: Option<PathBuf>,
    pub antigravity_session_id: Option<String>,
    pub transcript_path: Option<PathBuf>,
    pub launch_cwd: Option<PathBuf>,
    pub tmux_socket: Option<String>,
    pub tmux_session: Option<String>,
    pub bridge_pid: Option<i64>,
    pub hook_cursor: i64,
    pub transcript_cursor: i64,
    pub add_dirs: Vec<String>,
    pub execution_mode: Option<String>,
    pub hook_file_id: Option<String>,
    pub transcript_file_id: Option<String>,
    pub active_turn_id: Option<String>,
    /// Normalized prompt text of `active_turn_id` retained across polls so delayed transcript
    /// turns with explicit `USER_INPUT` only correlate when prompt evidence matches.
    pub active_turn_prompt: Option<String>,
    /// Canonical SHA-256 hex digest of the trimmed full prompt when `active_turn_id` started from
    /// a compacted (>256 KiB) hook record whose display `lastUserInput` was truncated.
    pub active_turn_prompt_sha256: Option<String>,
    /// Explicit origin persisted at launch/adoption time so fresh multi-poll transcript discovery
    /// always starts at byte 0 while external resume / restart adoption starts at EOF.
    pub resumed_origin: Option<bool>,
    /// Root conversation IDs already rotated away from; late hooks from a retired root must never
    /// rotate the runtime back to it.
    pub retired_roots: Vec<String>,
    pub created_at: i64,
    pub updated_at: i64,
}

impl AntigravityRuntimeState {
    /// Return `transcript_path` ONLY when both `antigravity_session_id` and `transcript_path`
    /// validate as an owned, non-symlink regular file under the default Antigravity brain root.
    pub fn validated_transcript_path(&self) -> Option<PathBuf> {
        let conv_id = self.antigravity_session_id.as_deref()?;
        let path = self.transcript_path.as_deref()?;
        crate::native::bridge::validate_transcript_path_for_default_brain(conv_id, path)
    }
}

/// Repo for the Antigravity sidecar state table.
pub struct AntigravityRuntimeStateRepo<'a> {
    store: &'a Store,
}

impl<'a> AntigravityRuntimeStateRepo<'a> {
    /// Create a repo over the shared Nexus store.
    pub fn new(store: &'a Store) -> Self {
        Self { store }
    }

    /// Create the Antigravity-owned sidecar table if this store predates it.
    pub async fn ensure_schema(&self) -> Result<(), NexusError> {
        self.store
            .conn
            .execute(
                "CREATE TABLE IF NOT EXISTS antigravity_runtime_state (
                    runtime_id TEXT PRIMARY KEY,
                    bridge_dir TEXT,
                    antigravity_session_id TEXT,
                    transcript_path TEXT,
                    launch_cwd TEXT,
                    tmux_socket TEXT,
                    tmux_session TEXT,
                    bridge_pid INTEGER,
                    hook_cursor INTEGER NOT NULL DEFAULT 0,
                    transcript_cursor INTEGER NOT NULL DEFAULT 0,
                    add_dirs_json TEXT,
                    execution_mode TEXT,
                    hook_file_id TEXT,
                    transcript_file_id TEXT,
                    active_turn_id TEXT,
                    active_turn_prompt TEXT,
                    active_turn_prompt_sha256 TEXT,
                    resumed_origin INTEGER,
                    retired_roots_json TEXT,
                    created_at INTEGER NOT NULL,
                    updated_at INTEGER NOT NULL
                )",
                (),
            )
            .await
            .map_err(store_err)?;
        for ddl in [
            "ALTER TABLE antigravity_runtime_state ADD COLUMN add_dirs_json TEXT",
            "ALTER TABLE antigravity_runtime_state ADD COLUMN execution_mode TEXT",
            "ALTER TABLE antigravity_runtime_state ADD COLUMN hook_file_id TEXT",
            "ALTER TABLE antigravity_runtime_state ADD COLUMN transcript_file_id TEXT",
            "ALTER TABLE antigravity_runtime_state ADD COLUMN active_turn_id TEXT",
            "ALTER TABLE antigravity_runtime_state ADD COLUMN active_turn_prompt TEXT",
            "ALTER TABLE antigravity_runtime_state ADD COLUMN active_turn_prompt_sha256 TEXT",
            "ALTER TABLE antigravity_runtime_state ADD COLUMN resumed_origin INTEGER",
            "ALTER TABLE antigravity_runtime_state ADD COLUMN retired_roots_json TEXT",
        ] {
            if let Err(err) = self.store.conn.execute(ddl, ()).await {
                if !err.to_string().contains("duplicate column name") {
                    return Err(store_err(err));
                }
            }
        }
        Ok(())
    }

    /// Insert or refresh launch metadata. Existing tmux, cursor, and workspace/mode fields survive
    /// so a re-launch does not erase revive progress. When a launch already carries an explicit
    /// `--conversation` id, persist it immediately as that Nexus runtime's opaque provider resume hint.
    pub async fn upsert_launch(&self, launch: AntigravityRuntimeLaunch) -> Result<(), NexusError> {
        self.ensure_schema().await?;
        let ts = now();
        let add_dirs_json = (!launch.add_dirs.is_empty())
            .then(|| serde_json::to_string(&launch.add_dirs))
            .transpose()
            .map_err(|e| NexusError::Store(format!("serialize add_dirs: {e}")))?;
        let execution_mode = launch
            .execution_mode
            .as_deref()
            .map(str::trim)
            .filter(|m| !m.is_empty())
            .map(str::to_string);
        // Persist launch settings atomically alongside bridge files BEFORE acknowledging the
        // launch row so split-authority restarts can faithfully reconstruct `--add-dir` and
        // `--mode` and durable write/read errors never fail open.
        if !launch.add_dirs.is_empty() || execution_mode.is_some() {
            let mut merged = read_launch_settings_file(&launch.bridge_dir)?.unwrap_or_default();
            if !launch.add_dirs.is_empty() {
                merged.add_dirs = launch.add_dirs.clone();
            }
            if execution_mode.is_some() {
                merged.execution_mode = execution_mode.clone();
            }
            write_launch_settings_file(&launch.bridge_dir, &merged)?;
        }
        let resumed_origin = if launch.antigravity_session_id.is_some() {
            1i64
        } else {
            0i64
        };
        self.store
            .conn
            .execute(
                "INSERT INTO antigravity_runtime_state (
                    runtime_id, bridge_dir, antigravity_session_id, transcript_path, launch_cwd,
                    tmux_socket, tmux_session, bridge_pid, hook_cursor, transcript_cursor,
                    add_dirs_json, execution_mode, resumed_origin, created_at, updated_at
                ) VALUES (?1, ?2, NULL, ?3, ?4, NULL, NULL, ?5, 0, 0, ?6, ?7, ?8, ?9, ?9)
                ON CONFLICT(runtime_id) DO UPDATE SET
                    bridge_dir = excluded.bridge_dir,
                    transcript_path = COALESCE(excluded.transcript_path, transcript_path),
                    launch_cwd = excluded.launch_cwd,
                    bridge_pid = COALESCE(excluded.bridge_pid, bridge_pid),
                    add_dirs_json = COALESCE(excluded.add_dirs_json, add_dirs_json),
                    execution_mode = COALESCE(excluded.execution_mode, execution_mode),
                    resumed_origin = CASE
                        WHEN excluded.resumed_origin = 1 THEN 1
                        ELSE COALESCE(resumed_origin, excluded.resumed_origin)
                    END,
                    updated_at = excluded.updated_at",
                params![
                    launch.runtime_id.0.clone(),
                    path_to_text(&launch.bridge_dir),
                    launch.transcript_path.as_deref().map(path_to_text),
                    path_to_text(&launch.launch_cwd),
                    launch.bridge_pid.map(i64::from),
                    add_dirs_json,
                    execution_mode,
                    resumed_origin,
                    ts,
                ],
            )
            .await
            .map_err(store_err)?;
        if let Some(conv_id) = launch.antigravity_session_id.as_deref() {
            self.set_session(&launch.runtime_id, conv_id, launch.transcript_path.clone())
                .await?;
        }
        Ok(())
    }

    /// Persist Antigravity process pid owned by the sidecar.
    pub async fn set_process_detail(
        &self,
        runtime_id: &SessionId,
        bridge_pid: Option<u32>,
    ) -> Result<(), NexusError> {
        self.ensure_schema().await?;
        let rows = self
            .store
            .conn
            .execute(
                "UPDATE antigravity_runtime_state
                 SET bridge_pid = COALESCE(?2, bridge_pid),
                     updated_at = ?3
                 WHERE runtime_id = ?1",
                params![runtime_id.0.clone(), bridge_pid.map(i64::from), now()],
            )
            .await
            .map_err(store_err)?;
        require_updated_row(rows, runtime_id)?;
        Ok(())
    }

    /// Persist the Antigravity `conversationId` and, when known, its `transcriptPath`.
    ///
    /// Refuses invalid `conversationId` values and refuses overwriting an already-bound root
    /// `antigravity_session_id` with a different conversation id (preventing subagent hooks from
    /// hijacking the parent runtime's resume key or transcript binding).
    pub async fn set_session(
        &self,
        runtime_id: &SessionId,
        antigravity_session_id: &str,
        transcript_path: Option<PathBuf>,
    ) -> Result<(), NexusError> {
        if !crate::native::bridge::validate_conversation_id(antigravity_session_id) {
            return Err(NexusError::Invalid(format!(
                "invalid Antigravity conversationId: {antigravity_session_id:?}"
            )));
        }
        self.ensure_schema().await?;
        let Some(existing) = self.find_by_runtime_id(runtime_id).await? else {
            return Err(NexusError::Store(format!(
                "antigravity_runtime_state row missing for runtime {}",
                runtime_id.0
            )));
        };
        if let Some(bound) = existing.antigravity_session_id.as_deref() {
            if bound != antigravity_session_id {
                return Err(NexusError::Invalid(format!(
                    "refusing to overwrite pinned Antigravity conversationId {bound:?} with {antigravity_session_id:?} for runtime {}",
                    runtime_id.0
                )));
            }
        }
        if self.store.has_split_authority() {
            let updated = IdentitySessions::new(self.store)
                .set_native_resume_key(&runtime_id.0, antigravity_session_id)
                .await?;
            if !updated {
                return Err(NexusError::Store(format!(
                    "resurrection capsule missing for runtime {} when recording Antigravity resume key",
                    runtime_id.0
                )));
            }
        }
        let rows = self
            .store
            .conn
            .execute(
                "UPDATE antigravity_runtime_state
                 SET antigravity_session_id = ?2,
                     transcript_path = COALESCE(?3, transcript_path),
                     updated_at = ?4
                 WHERE runtime_id = ?1
                   AND (antigravity_session_id IS NULL OR antigravity_session_id = ?2)",
                params![
                    runtime_id.0.clone(),
                    antigravity_session_id,
                    transcript_path.as_deref().map(path_to_text),
                    now(),
                ],
            )
            .await
            .map_err(store_err)?;
        require_updated_row(rows, runtime_id)?;
        Ok(())
    }

    /// Atomically bind `(antigravity_session_id, transcript_path, transcript_cursor)` in one
    /// update. Refuses invalid `conversationId` values and refuses overwriting an already-pinned
    /// root `antigravity_session_id` with a different conversation id.
    pub async fn bind_session_transcript_and_cursor(
        &self,
        runtime_id: &SessionId,
        antigravity_session_id: &str,
        transcript_path: Option<PathBuf>,
        transcript_cursor: i64,
    ) -> Result<(), NexusError> {
        self.write_session_transcript_and_cursor(
            runtime_id,
            antigravity_session_id,
            transcript_path,
            transcript_cursor,
            false,
            &[],
        )
        .await
    }

    /// Explicitly rotate a pinned Antigravity runtime to a new verified root `conversationId`,
    /// updating the stored resume key, resetting `transcript_file_id` and active-turn columns,
    /// recording the rotated-away root in `retired_roots`, and keeping
    /// `bind_session_transcript_and_cursor` strictly single-bind for non-rotating paths.
    pub async fn rotate_session_transcript_and_cursor(
        &self,
        runtime_id: &SessionId,
        antigravity_session_id: &str,
        transcript_path: Option<PathBuf>,
        transcript_cursor: i64,
    ) -> Result<(), NexusError> {
        self.rotate_session_transcript_and_cursor_with_retired(
            runtime_id,
            antigravity_session_id,
            transcript_path,
            transcript_cursor,
            &[],
        )
        .await
    }

    /// Like [`rotate_session_transcript_and_cursor`](Self::rotate_session_transcript_and_cursor),
    /// also recording any intermediate roots retired within the same hook batch.
    pub async fn rotate_session_transcript_and_cursor_with_retired(
        &self,
        runtime_id: &SessionId,
        antigravity_session_id: &str,
        transcript_path: Option<PathBuf>,
        transcript_cursor: i64,
        extra_retired: &[String],
    ) -> Result<(), NexusError> {
        self.write_session_transcript_and_cursor(
            runtime_id,
            antigravity_session_id,
            transcript_path,
            transcript_cursor,
            true,
            extra_retired,
        )
        .await
    }

    async fn write_session_transcript_and_cursor(
        &self,
        runtime_id: &SessionId,
        antigravity_session_id: &str,
        transcript_path: Option<PathBuf>,
        transcript_cursor: i64,
        allow_rotate: bool,
        extra_retired: &[String],
    ) -> Result<(), NexusError> {
        if !crate::native::bridge::validate_conversation_id(antigravity_session_id) {
            return Err(NexusError::Invalid(format!(
                "invalid Antigravity conversationId: {antigravity_session_id:?}"
            )));
        }
        self.ensure_schema().await?;
        let Some(existing) = self.find_by_runtime_id(runtime_id).await? else {
            return Err(NexusError::Store(format!(
                "antigravity_runtime_state row missing for runtime {}",
                runtime_id.0
            )));
        };
        if !allow_rotate {
            if let Some(bound) = existing.antigravity_session_id.as_deref() {
                if bound != antigravity_session_id {
                    return Err(NexusError::Invalid(format!(
                        "refusing to overwrite pinned Antigravity conversationId {bound:?} with {antigravity_session_id:?} for runtime {}",
                        runtime_id.0
                    )));
                }
            }
        } else if existing
            .retired_roots
            .iter()
            .any(|retired| retired == antigravity_session_id)
        {
            return Err(NexusError::Invalid(format!(
                "refusing to rotate back to retired Antigravity conversationId {antigravity_session_id:?} for runtime {}",
                runtime_id.0
            )));
        }
        if self.store.has_split_authority() {
            let updated = IdentitySessions::new(self.store)
                .set_native_resume_key(&runtime_id.0, antigravity_session_id)
                .await?;
            if !updated {
                return Err(NexusError::Store(format!(
                    "resurrection capsule missing for runtime {} when recording Antigravity resume key",
                    runtime_id.0
                )));
            }
        }
        let rows = if allow_rotate {
            let mut next_retired = existing.retired_roots;
            if let Some(prev) = existing.antigravity_session_id.as_deref() {
                if prev != antigravity_session_id {
                    record_retired_root(&mut next_retired, prev);
                }
            }
            for retired in extra_retired {
                if retired != antigravity_session_id {
                    record_retired_root(&mut next_retired, retired);
                }
            }
            let retired_json = serde_json::to_string(&next_retired)
                .map_err(|e| NexusError::Store(e.to_string()))?;
            self.store
                .conn
                .execute(
                    "UPDATE antigravity_runtime_state
                     SET antigravity_session_id = ?2,
                         transcript_path = ?3,
                         transcript_cursor = ?4,
                         transcript_file_id = NULL,
                         active_turn_id = NULL,
                         active_turn_prompt = NULL,
                         active_turn_prompt_sha256 = NULL,
                         resumed_origin = 0,
                         retired_roots_json = ?6,
                         updated_at = ?5
                     WHERE runtime_id = ?1",
                    params![
                        runtime_id.0.clone(),
                        antigravity_session_id,
                        transcript_path.as_deref().map(path_to_text),
                        transcript_cursor.max(0),
                        now(),
                        retired_json,
                    ],
                )
                .await
                .map_err(store_err)?
        } else {
            self.store
                .conn
                .execute(
                    "UPDATE antigravity_runtime_state
                     SET antigravity_session_id = ?2,
                         transcript_path = ?3,
                         transcript_cursor = ?4,
                         updated_at = ?5
                     WHERE runtime_id = ?1
                       AND (antigravity_session_id IS NULL OR antigravity_session_id = ?2)",
                    params![
                        runtime_id.0.clone(),
                        antigravity_session_id,
                        transcript_path.as_deref().map(path_to_text),
                        transcript_cursor.max(0),
                        now(),
                    ],
                )
                .await
                .map_err(store_err)?
        };
        require_updated_row(rows, runtime_id)?;
        Ok(())
    }

    /// Persist the transcript path and set its cursor to the supplied byte offset.
    pub async fn set_transcript_path_and_cursor(
        &self,
        runtime_id: &SessionId,
        transcript_path: PathBuf,
        transcript_cursor: i64,
    ) -> Result<(), NexusError> {
        self.ensure_schema().await?;
        let rows = self
            .store
            .conn
            .execute(
                "UPDATE antigravity_runtime_state
                 SET transcript_path = ?2,
                     transcript_cursor = ?3,
                     updated_at = ?4
                 WHERE runtime_id = ?1",
                params![
                    runtime_id.0.clone(),
                    path_to_text(&transcript_path),
                    transcript_cursor.max(0),
                    now(),
                ],
            )
            .await
            .map_err(store_err)?;
        require_updated_row(rows, runtime_id)?;
        Ok(())
    }

    /// Persist the tmux attachment target for the headed Antigravity TUI side.
    pub async fn set_tmux(
        &self,
        runtime_id: &SessionId,
        tmux_socket: Option<&str>,
        tmux_session: &str,
    ) -> Result<(), NexusError> {
        self.ensure_schema().await?;
        let rows = self
            .store
            .conn
            .execute(
                "UPDATE antigravity_runtime_state
                 SET tmux_socket = ?2, tmux_session = ?3, updated_at = ?4
                 WHERE runtime_id = ?1",
                params![runtime_id.0.clone(), tmux_socket, tmux_session, now()],
            )
            .await
            .map_err(store_err)?;
        require_updated_row(rows, runtime_id)?;
        Ok(())
    }

    /// Persist hook and transcript byte cursors monotonically (lower values are ignored).
    pub async fn set_cursors(
        &self,
        runtime_id: &SessionId,
        hook_cursor: Option<i64>,
        transcript_cursor: Option<i64>,
    ) -> Result<(), NexusError> {
        self.set_cursors_with_tracking(
            runtime_id,
            hook_cursor,
            false,
            None,
            transcript_cursor,
            false,
            None,
            None,
            None,
            None,
        )
        .await
    }

    /// Persist hook/transcript cursors, file identities, and optional active turn correlation.
    ///
    /// When `reset_hook` / `reset_transcript` is `true` (explicit file truncation or inode
    /// replacement), the corresponding cursor is set directly to the supplied offset instead of
    /// clamping via `MAX`; otherwise cursor updates remain strictly monotonic. Always fails if
    /// the runtime state row is missing (`rows_affected == 0`).
    #[allow(clippy::too_many_arguments)]
    pub async fn set_cursors_with_tracking(
        &self,
        runtime_id: &SessionId,
        hook_cursor: Option<i64>,
        reset_hook: bool,
        hook_file_id: Option<&str>,
        transcript_cursor: Option<i64>,
        reset_transcript: bool,
        transcript_file_id: Option<&str>,
        active_turn_id: Option<Option<&str>>,
        active_turn_prompt: Option<Option<&str>>,
        active_turn_prompt_sha256: Option<Option<&str>>,
    ) -> Result<(), NexusError> {
        self.ensure_schema().await?;
        let update_active_turn = if active_turn_id.is_some() { 1i64 } else { 0i64 };
        let active_turn_val = active_turn_id.flatten();
        let update_active_prompt = if active_turn_prompt.is_some()
            || (update_active_turn == 1 && active_turn_val.is_none())
        {
            1i64
        } else {
            0i64
        };
        let active_prompt_val = if active_turn_val.is_none() && update_active_turn == 1 {
            None
        } else {
            active_turn_prompt
                .flatten()
                .map(str::trim)
                .filter(|p| !p.is_empty())
        };
        let update_active_prompt_sha256 = if active_turn_prompt_sha256.is_some()
            || (update_active_turn == 1 && active_turn_val.is_none())
        {
            1i64
        } else {
            0i64
        };
        let active_prompt_sha256_val = if active_turn_val.is_none() && update_active_turn == 1 {
            None
        } else {
            active_turn_prompt_sha256
                .flatten()
                .filter(|s| crate::native::transcript::is_valid_sha256_hex(s))
        };
        let rows = self
            .store
            .conn
            .execute(
                "UPDATE antigravity_runtime_state
                 SET hook_cursor = CASE
                         WHEN ?2 IS NULL THEN hook_cursor
                         WHEN ?3 = 1 THEN ?2
                         WHEN ?2 > hook_cursor THEN ?2
                         ELSE hook_cursor
                     END,
                     hook_file_id = COALESCE(?4, hook_file_id),
                     transcript_cursor = CASE
                         WHEN ?5 IS NULL THEN transcript_cursor
                         WHEN ?6 = 1 THEN ?5
                         WHEN ?5 > transcript_cursor THEN ?5
                         ELSE transcript_cursor
                     END,
                     transcript_file_id = COALESCE(?7, transcript_file_id),
                     active_turn_id = CASE
                         WHEN ?8 = 1 THEN ?9
                         ELSE active_turn_id
                     END,
                     active_turn_prompt = CASE
                         WHEN ?10 = 1 THEN ?11
                         ELSE active_turn_prompt
                     END,
                     active_turn_prompt_sha256 = CASE
                         WHEN ?12 = 1 THEN ?13
                         ELSE active_turn_prompt_sha256
                     END,
                     updated_at = ?14
                 WHERE runtime_id = ?1",
                params![
                    runtime_id.0.clone(),
                    hook_cursor.map(|c| c.max(0)),
                    if reset_hook { 1i64 } else { 0i64 },
                    hook_file_id,
                    transcript_cursor.map(|c| c.max(0)),
                    if reset_transcript { 1i64 } else { 0i64 },
                    transcript_file_id,
                    update_active_turn,
                    active_turn_val,
                    update_active_prompt,
                    active_prompt_val,
                    update_active_prompt_sha256,
                    active_prompt_sha256_val,
                    now(),
                ],
            )
            .await
            .map_err(store_err)?;
        require_updated_row(rows, runtime_id)?;
        Ok(())
    }

    /// Ensure the sidecar row exists before enabling forwarding after a daemon restart, using the
    /// default Antigravity brain root under `$HOME/.gemini/antigravity-cli/brain`.
    pub async fn ensure_adopted_baseline_default(
        &self,
        runtime_id: &SessionId,
        paths: &crate::native::bridge::AntigravityNativeBridgePaths,
        launch_cwd: Option<&Path>,
        known_session_id: Option<&str>,
    ) -> Result<AntigravityRuntimeState, NexusError> {
        let brain_root = crate::native::bridge::default_brain_root();
        self.ensure_adopted_baseline(
            runtime_id,
            paths,
            launch_cwd,
            known_session_id,
            brain_root.as_deref(),
        )
        .await
    }

    /// Ensure the sidecar row exists with pre-adoption source identities and EOF cursors BEFORE
    /// enabling forwarding after a daemon restart.
    ///
    /// - If a sidecar row already exists (e.g. fresh launch or single-store mode), returns it
    ///   unchanged so live or Turn 1 cursors are never skipped.
    /// - If the volatile in-memory row was wiped on daemon restart, recovers the pinned root
    ///   `conversationId` and validated `transcript_path` from `known_session_id` / existing
    ///   `hooks.jsonl`, seeds BOTH `hook_cursor` and `transcript_cursor` to current file EOFs, and
    ///   persists the sidecar row atomically so zero historical events replay.
    pub async fn ensure_adopted_baseline(
        &self,
        runtime_id: &SessionId,
        paths: &crate::native::bridge::AntigravityNativeBridgePaths,
        launch_cwd: Option<&Path>,
        known_session_id: Option<&str>,
        brain_root: Option<&Path>,
    ) -> Result<AntigravityRuntimeState, NexusError> {
        self.ensure_schema().await?;
        if let Some(existing) = self.find_by_runtime_id(runtime_id).await? {
            return Ok(existing);
        }

        let hook_eof = regular_file_len(&paths.hook_log_path);
        let (recovered_session, recovered_path) = recover_source_from_hook_log(
            &paths.hook_log_path,
            known_session_id.filter(|id| crate::native::bridge::validate_conversation_id(id)),
            brain_root,
        );
        let transcript_path = recovered_path.or_else(|| {
            let conv = recovered_session.as_deref()?;
            let root = brain_root?;
            let candidate = root
                .join(conv)
                .join(".system_generated")
                .join("logs")
                .join("transcript_full.jsonl");
            crate::native::bridge::validate_transcript_path_under_brain_root(root, conv, &candidate)
                .filter(|p| std::fs::symlink_metadata(p).is_ok_and(|m| m.file_type().is_file()))
        });
        let transcript_eof = transcript_path.as_deref().map_or(0, regular_file_len);
        let persisted_settings = read_launch_settings_file(&paths.bridge_dir)?.unwrap_or_default();
        let add_dirs_json = (!persisted_settings.add_dirs.is_empty())
            .then(|| serde_json::to_string(&persisted_settings.add_dirs))
            .transpose()
            .map_err(|e| NexusError::Store(format!("serialize add_dirs: {e}")))?;
        let ts = now();

        self.store
            .conn
            .execute(
                "INSERT INTO antigravity_runtime_state (
                    runtime_id, bridge_dir, antigravity_session_id, transcript_path, launch_cwd,
                    tmux_socket, tmux_session, bridge_pid, hook_cursor, transcript_cursor,
                    add_dirs_json, execution_mode, resumed_origin, created_at, updated_at
                ) VALUES (?1, ?2, ?3, ?4, ?5, NULL, NULL, NULL, ?6, ?7, ?8, ?9, 1, ?10, ?10)
                ON CONFLICT(runtime_id) DO NOTHING",
                params![
                    runtime_id.0.clone(),
                    path_to_text(&paths.bridge_dir),
                    recovered_session.clone(),
                    transcript_path.as_deref().map(path_to_text),
                    launch_cwd.map(path_to_text),
                    hook_eof,
                    transcript_eof,
                    add_dirs_json,
                    persisted_settings.execution_mode,
                    ts,
                ],
            )
            .await
            .map_err(store_err)?;

        self.find_by_runtime_id(runtime_id).await?.ok_or_else(|| {
            NexusError::Store(format!(
                "antigravity_runtime_state row missing after adoption baseline for runtime {}",
                runtime_id.0
            ))
        })
    }

    /// Advance an existing sidecar row's hook and transcript cursors to current file EOF before
    /// re-attaching a headed native forwarder after a headless phase, preventing replay of turns
    /// that were already emitted over ACP while headless.
    pub async fn advance_cursors_to_eof_for_mode_switch(
        &self,
        runtime_id: &SessionId,
        paths: &crate::native::bridge::AntigravityNativeBridgePaths,
        known_session_id: &str,
        brain_root: Option<&Path>,
    ) -> Result<bool, NexusError> {
        self.ensure_schema().await?;
        let Some(existing) = self.find_by_runtime_id(runtime_id).await? else {
            return Ok(false);
        };
        let hook_eof = regular_file_len(&paths.hook_log_path);
        let transcript_path = existing
            .transcript_path
            .clone()
            .filter(|p| std::fs::symlink_metadata(p).is_ok_and(|m| m.file_type().is_file()))
            .or_else(|| {
                let (_, recovered) = recover_source_from_hook_log(
                    &paths.hook_log_path,
                    Some(known_session_id)
                        .filter(|id| crate::native::bridge::validate_conversation_id(id)),
                    brain_root,
                );
                recovered.filter(|p| {
                    std::fs::symlink_metadata(p).is_ok_and(|m| m.file_type().is_file())
                })
            })
            .or_else(|| {
                let root = brain_root?;
                let candidate = root
                    .join(known_session_id)
                    .join(".system_generated")
                    .join("logs")
                    .join("transcript_full.jsonl");
                crate::native::bridge::validate_transcript_path_under_brain_root(
                    root,
                    known_session_id,
                    &candidate,
                )
                .filter(|p| std::fs::symlink_metadata(p).is_ok_and(|m| m.file_type().is_file()))
            });
        let transcript_eof = transcript_path.as_deref().map(regular_file_len);
        if let (Some(path), Some(eof)) = (transcript_path.as_ref(), transcript_eof) {
            if existing.transcript_path.is_none() {
                self.set_transcript_path_and_cursor(runtime_id, path.clone(), eof)
                    .await?;
            }
        }
        self.set_cursors_with_tracking(
            runtime_id,
            Some(hook_eof),
            false,
            None,
            transcript_eof,
            false,
            None,
            Some(None),
            Some(None),
            Some(None),
        )
        .await?;
        self.store
            .conn
            .execute(
                "UPDATE antigravity_runtime_state
                 SET resumed_origin = 1, updated_at = ?2
                 WHERE runtime_id = ?1",
                params![runtime_id.0.clone(), now()],
            )
            .await
            .map_err(store_err)?;
        Ok(true)
    }

    /// Load persisted `(antigravity_session_id, add_dirs, execution_mode)` for revival, falling
    /// back to `<state_dir>/antigravity-sessions/<runtime_id>/bridge/launch_settings.json` when
    /// the volatile sidecar row was reset on daemon restart.
    pub async fn find_revive_spec(
        &self,
        runtime_id: &SessionId,
        fallback_state_dir: Option<&Path>,
    ) -> Result<(Option<String>, Vec<String>, Option<String>), NexusError> {
        let state = self.find_by_runtime_id(runtime_id).await?;
        let mut session_id = state
            .as_ref()
            .and_then(|s| s.antigravity_session_id.clone());
        let mut add_dirs = state
            .as_ref()
            .map(|s| s.add_dirs.clone())
            .unwrap_or_default();
        let mut execution_mode = state.as_ref().and_then(|s| s.execution_mode.clone());
        let bridge_dir = state
            .as_ref()
            .and_then(|s| s.bridge_dir.clone())
            .or_else(|| {
                fallback_state_dir.map(|root| {
                    crate::native::bridge::AntigravityNativeBridgePaths::new(root, runtime_id)
                        .bridge_dir
                })
            });
        if let Some(dir) = bridge_dir.as_deref() {
            if add_dirs.is_empty() || execution_mode.is_none() {
                if let Some(settings) = read_launch_settings_file(dir)? {
                    if add_dirs.is_empty() {
                        add_dirs = settings.add_dirs;
                    }
                    if execution_mode.is_none() {
                        execution_mode = settings.execution_mode;
                    }
                }
            }
            if session_id.is_none() {
                let (recovered, _) =
                    recover_source_from_hook_log(&dir.join("hooks.jsonl"), None, None);
                session_id = recovered;
            }
        }
        Ok((session_id, add_dirs, execution_mode))
    }

    /// Persist an updated Antigravity execution/approval mode (e.g. `"auto"`, `"plan"`,
    /// `"accept-edits"`, `"default"`) in both `antigravity_runtime_state` and the bridge
    /// `launch_settings.json` file so headless <-> headed switches preserve live mode changes.
    pub async fn set_execution_mode(
        &self,
        runtime_id: &SessionId,
        execution_mode: &str,
        fallback_state_dir: Option<&Path>,
    ) -> Result<(), NexusError> {
        let mode = execution_mode.trim();
        if mode.is_empty() {
            return Ok(());
        }
        self.ensure_schema().await?;
        let existing = self.find_by_runtime_id(runtime_id).await?;
        let bridge_dir = existing
            .as_ref()
            .and_then(|s| s.bridge_dir.clone())
            .or_else(|| {
                fallback_state_dir.map(|root| {
                    crate::native::bridge::AntigravityNativeBridgePaths::new(root, runtime_id)
                        .bridge_dir
                })
            });
        if let Some(dir) = bridge_dir.as_deref() {
            if dir.exists() {
                let mut merged = read_launch_settings_file(dir)?.unwrap_or_default();
                merged.execution_mode = Some(mode.to_string());
                write_launch_settings_file(dir, &merged)?;
            }
        }
        let ts = now();
        self.store
            .conn
            .execute(
                "INSERT INTO antigravity_runtime_state (
                    runtime_id, execution_mode, hook_cursor, transcript_cursor, created_at, updated_at
                ) VALUES (?1, ?2, 0, 0, ?3, ?3)
                ON CONFLICT(runtime_id) DO UPDATE SET
                    execution_mode = excluded.execution_mode,
                    updated_at = excluded.updated_at",
                params![runtime_id.0.clone(), mode, ts],
            )
            .await
            .map_err(store_err)?;
        Ok(())
    }

    /// Load the Antigravity sidecar state for one Nexus runtime id.
    pub async fn find_by_runtime_id(
        &self,
        runtime_id: &SessionId,
    ) -> Result<Option<AntigravityRuntimeState>, NexusError> {
        self.ensure_schema().await?;
        let mut rows = self
            .store
            .conn
            .query(
                "SELECT runtime_id, bridge_dir, antigravity_session_id, transcript_path,
                    launch_cwd, tmux_socket, tmux_session, bridge_pid, hook_cursor,
                    transcript_cursor, add_dirs_json, execution_mode,
                    hook_file_id, transcript_file_id, active_turn_id, active_turn_prompt,
                    active_turn_prompt_sha256, resumed_origin, created_at, updated_at,
                    retired_roots_json
                 FROM antigravity_runtime_state
                 WHERE runtime_id = ?1",
                params![runtime_id.0.clone()],
            )
            .await
            .map_err(store_err)?;
        let Some(row) = rows.next().await.map_err(store_err)? else {
            return Ok(None);
        };
        Ok(Some(row_to_state(&row)?))
    }

    /// Delete the Antigravity sidecar state for a runtime id.
    pub async fn delete(&self, runtime_id: &SessionId) -> Result<(), NexusError> {
        self.ensure_schema().await?;
        self.store
            .conn
            .execute(
                "DELETE FROM antigravity_runtime_state WHERE runtime_id = ?1",
                params![runtime_id.0.clone()],
            )
            .await
            .map_err(store_err)?;
        Ok(())
    }
}

fn row_to_state(row: &libsql::Row) -> Result<AntigravityRuntimeState, NexusError> {
    let add_dirs = get_opt_text(row, 10)?
        .and_then(|raw| serde_json::from_str::<Vec<String>>(&raw).ok())
        .unwrap_or_default();
    let retired_roots = get_opt_text(row, 20)?
        .and_then(|raw| serde_json::from_str::<Vec<String>>(&raw).ok())
        .unwrap_or_default();
    Ok(AntigravityRuntimeState {
        runtime_id: SessionId(get_text(row, 0)?),
        bridge_dir: get_opt_text(row, 1)?.map(PathBuf::from),
        antigravity_session_id: get_opt_text(row, 2)?,
        transcript_path: get_opt_text(row, 3)?.map(PathBuf::from),
        launch_cwd: get_opt_text(row, 4)?.map(PathBuf::from),
        tmux_socket: get_opt_text(row, 5)?,
        tmux_session: get_opt_text(row, 6)?,
        bridge_pid: get_opt_int(row, 7)?,
        hook_cursor: get_opt_int(row, 8)?.unwrap_or(0),
        transcript_cursor: get_opt_int(row, 9)?.unwrap_or(0),
        add_dirs,
        execution_mode: get_opt_text(row, 11)?,
        hook_file_id: get_opt_text(row, 12)?,
        transcript_file_id: get_opt_text(row, 13)?,
        active_turn_id: get_opt_text(row, 14)?,
        active_turn_prompt: get_opt_text(row, 15)?,
        active_turn_prompt_sha256: get_opt_text(row, 16)?,
        resumed_origin: get_opt_int(row, 17)?.map(|v| v != 0),
        retired_roots,
        created_at: get_opt_int(row, 18)?.unwrap_or(0),
        updated_at: get_opt_int(row, 19)?.unwrap_or(0),
    })
}

const LAUNCH_SETTINGS_FILE: &str = "launch_settings.json";

fn read_launch_settings_file(
    bridge_dir: &Path,
) -> Result<Option<AntigravityLaunchSettings>, NexusError> {
    use std::io::Read;
    let path = bridge_dir.join(LAUNCH_SETTINGS_FILE);
    match std::fs::symlink_metadata(&path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.file_type().is_file() {
                return Err(NexusError::Store(format!(
                    "refusing symlink or non-regular launch settings at {}",
                    path.display()
                )));
            }
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) => {
            return Err(NexusError::Store(format!(
                "stat launch settings {}: {err}",
                path.display()
            )));
        }
    }
    let mut opts = std::fs::OpenOptions::new();
    opts.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.custom_flags(libc::O_NOFOLLOW);
    }
    let mut file = opts.open(&path).map_err(|err| {
        NexusError::Store(format!("open launch settings {}: {err}", path.display()))
    })?;
    const MAX_LAUNCH_SETTINGS_BYTES: u64 = 1024 * 1024;
    let meta = file.metadata().map_err(|err| {
        NexusError::Store(format!("stat launch settings {}: {err}", path.display()))
    })?;
    if !meta.file_type().is_file() {
        return Err(NexusError::Store(format!(
            "invalid launch settings {}: not a regular file",
            path.display()
        )));
    }
    if meta.len() > MAX_LAUNCH_SETTINGS_BYTES {
        return Err(NexusError::Store(format!(
            "launch settings {} exceeds {} byte limit",
            path.display(),
            MAX_LAUNCH_SETTINGS_BYTES
        )));
    }
    let mut bytes = Vec::with_capacity(meta.len().min(MAX_LAUNCH_SETTINGS_BYTES) as usize);
    (&mut file)
        .take(MAX_LAUNCH_SETTINGS_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|err| {
            NexusError::Store(format!("read launch settings {}: {err}", path.display()))
        })?;
    if (bytes.len() as u64) > MAX_LAUNCH_SETTINGS_BYTES {
        return Err(NexusError::Store(format!(
            "launch settings {} exceeds {} byte limit",
            path.display(),
            MAX_LAUNCH_SETTINGS_BYTES
        )));
    }
    let value: serde_json::Value = serde_json::from_slice(&bytes).map_err(|err| {
        NexusError::Store(format!("parse launch settings {}: {err}", path.display()))
    })?;
    let obj = value.as_object().ok_or_else(|| {
        NexusError::Store(format!(
            "invalid launch settings {}: expected JSON object",
            path.display()
        ))
    })?;
    let add_dirs = match obj.get("add_dirs") {
        None | Some(serde_json::Value::Null) => Vec::new(),
        Some(serde_json::Value::Array(arr)) => {
            let mut dirs = Vec::with_capacity(arr.len());
            for item in arr {
                let s = item.as_str().ok_or_else(|| {
                    NexusError::Store(format!(
                        "invalid launch settings {}: add_dirs entries must be strings",
                        path.display()
                    ))
                })?;
                dirs.push(s.to_string());
            }
            dirs
        }
        Some(_) => {
            return Err(NexusError::Store(format!(
                "invalid launch settings {}: add_dirs must be an array",
                path.display()
            )));
        }
    };
    let execution_mode = match obj.get("execution_mode") {
        None | Some(serde_json::Value::Null) => None,
        Some(serde_json::Value::String(raw)) => {
            let trimmed = raw.trim();
            (!trimmed.is_empty()).then(|| trimmed.to_string())
        }
        Some(_) => {
            return Err(NexusError::Store(format!(
                "invalid launch settings {}: execution_mode must be a string or null",
                path.display()
            )));
        }
    };
    Ok(Some(AntigravityLaunchSettings {
        add_dirs,
        execution_mode,
    }))
}

fn write_launch_settings_file(
    bridge_dir: &Path,
    settings: &AntigravityLaunchSettings,
) -> Result<(), NexusError> {
    let payload = serde_json::json!({
        "add_dirs": settings.add_dirs,
        "execution_mode": settings.execution_mode,
    });
    let bytes = serde_json::to_vec_pretty(&payload)
        .map_err(|err| NexusError::Store(format!("serialize launch settings: {err}")))?;
    let path = bridge_dir.join(LAUNCH_SETTINGS_FILE);
    crate::native::bridge::write_file_atomic_no_symlink(&path, &bytes, 0o600).map_err(|err| {
        NexusError::Store(format!("persist launch settings {}: {err}", path.display()))
    })
}

fn path_to_text(path: &Path) -> String {
    path.to_string_lossy().into_owned()
}

fn get_text(row: &libsql::Row, idx: i32) -> Result<String, NexusError> {
    row.get::<String>(idx).map_err(store_err)
}

fn get_opt_text(row: &libsql::Row, idx: i32) -> Result<Option<String>, NexusError> {
    row.get::<Option<String>>(idx).map_err(store_err)
}

fn get_opt_int(row: &libsql::Row, idx: i32) -> Result<Option<i64>, NexusError> {
    row.get::<Option<i64>>(idx).map_err(store_err)
}

fn store_err(e: libsql::Error) -> NexusError {
    NexusError::Store(e.to_string())
}

fn require_updated_row(rows_affected: u64, runtime_id: &SessionId) -> Result<(), NexusError> {
    if rows_affected == 0 {
        return Err(NexusError::Store(format!(
            "antigravity_runtime_state row missing for runtime {}",
            runtime_id.0
        )));
    }
    Ok(())
}

fn regular_file_len(path: &Path) -> i64 {
    match std::fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_file() => i64::try_from(meta.len()).unwrap_or(i64::MAX),
        _ => 0,
    }
}

const HOOK_RECOVER_CHUNK_BYTES: usize = 64 * 1024;
const MAX_HOOK_RECOVER_PENDING_BYTES: usize = 4 * 1024 * 1024;
const MAX_HOOK_RECOVER_SCAN_BYTES: u64 = 16 * 1024 * 1024;

fn open_regular_hook_log(path: &Path) -> std::io::Result<(std::fs::File, u64)> {
    let mut opts = std::fs::OpenOptions::new();
    opts.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.custom_flags(libc::O_NOFOLLOW);
    }
    let file = opts.open(path)?;
    let meta = file.metadata()?;
    if !meta.file_type().is_file() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "hook log is not a regular file",
        ));
    }
    Ok((file, meta.len()))
}

#[allow(clippy::too_many_arguments)]
fn scan_hook_log_window(
    file: &mut std::fs::File,
    start_offset: u64,
    max_bytes: u64,
    mut skip_partial_head: bool,
    stop_after_pinned: bool,
    pinned: &mut Option<String>,
    brain_root: Option<&Path>,
    transcript_path: &mut Option<PathBuf>,
) -> std::io::Result<()> {
    use std::io::{Read, Seek, SeekFrom};

    if max_bytes == 0 {
        return Ok(());
    }
    file.seek(SeekFrom::Start(start_offset))?;
    let mut pending: Vec<u8> = Vec::new();
    let mut pending_base = start_offset;
    let mut scanned: u64 = 0;
    let mut chunk = [0u8; HOOK_RECOVER_CHUNK_BYTES];

    loop {
        let remaining = max_bytes.saturating_sub(scanned);
        let to_read = (chunk.len() as u64).min(remaining) as usize;
        let read = if to_read == 0 {
            0
        } else {
            file.read(&mut chunk[..to_read])?
        };
        let at_limit_or_eof = read == 0;
        if read > 0 {
            scanned = scanned.saturating_add(read as u64);
            pending.extend_from_slice(&chunk[..read]);
        }

        if skip_partial_head {
            if let Some(nl) = pending.iter().position(|&b| b == b'\n') {
                pending.drain(..=nl);
                pending_base += (nl + 1) as u64;
                skip_partial_head = false;
            } else {
                pending_base += pending.len() as u64;
                pending.clear();
                if at_limit_or_eof {
                    break;
                }
                continue;
            }
        }

        let mut consumed = 0usize;
        let mut subslice_base = 0usize;
        let mut stream =
            serde_json::Deserializer::from_slice(&pending).into_iter::<serde_json::Value>();
        let mut done = false;
        while let Some(item) = stream.next() {
            let value = match item {
                Ok(v) => {
                    consumed = subslice_base + stream.byte_offset();
                    v
                }
                Err(err) if err.is_eof() => break,
                Err(_) => {
                    if let Some(nl) = pending[consumed..].iter().position(|&b| b == b'\n') {
                        consumed += nl + 1;
                        subslice_base = consumed;
                        stream = serde_json::Deserializer::from_slice(&pending[subslice_base..])
                            .into_iter::<serde_json::Value>();
                        continue;
                    }
                    if at_limit_or_eof || pending.len() >= MAX_HOOK_RECOVER_PENDING_BYTES {
                        done = true;
                    }
                    break;
                }
            };
            let offset = pending_base + consumed as u64;
            let record = crate::native::transcript::parse_hook_record(&value, offset);
            if !record.valid {
                continue;
            }
            let Some(conv_id) = record.conversation_id else {
                continue;
            };
            if let Some(root) = pinned.as_deref() {
                if conv_id != root {
                    continue;
                }
            } else {
                *pinned = Some(conv_id.clone());
            }
            if let (Some(root_dir), Some(raw_path)) =
                (brain_root, record.transcript_path.as_deref())
            {
                if let Some(valid_path) =
                    crate::native::bridge::validate_transcript_path_under_brain_root(
                        root_dir,
                        &conv_id,
                        Path::new(raw_path),
                    )
                {
                    *transcript_path = Some(valid_path);
                }
            }
            if stop_after_pinned && pinned.is_some() {
                done = true;
                break;
            }
        }

        if consumed > 0 {
            pending.drain(..consumed);
            pending_base += consumed as u64;
        }
        if done || at_limit_or_eof || pending.len() > MAX_HOOK_RECOVER_PENDING_BYTES {
            break;
        }
    }
    Ok(())
}

fn recover_source_from_hook_log(
    hook_path: &Path,
    known_session_id: Option<&str>,
    brain_root: Option<&Path>,
) -> (Option<String>, Option<PathBuf>) {
    use std::io::{Read, Seek, SeekFrom};

    let mut pinned = known_session_id.map(str::to_string);
    let mut transcript_path = None;
    if brain_root.is_none() && pinned.is_some() {
        return (pinned, None);
    }
    let Ok((mut file, file_len)) = open_regular_hook_log(hook_path) else {
        return (pinned, None);
    };
    if file_len == 0 {
        return (pinned, None);
    }

    if brain_root.is_none() {
        let _ = scan_hook_log_window(
            &mut file,
            0,
            file_len.min(MAX_HOOK_RECOVER_PENDING_BYTES as u64),
            false,
            true,
            &mut pinned,
            None,
            &mut transcript_path,
        );
        return (pinned, None);
    }

    if file_len <= MAX_HOOK_RECOVER_SCAN_BYTES {
        let _ = scan_hook_log_window(
            &mut file,
            0,
            file_len,
            false,
            false,
            &mut pinned,
            brain_root,
            &mut transcript_path,
        );
        return (pinned, transcript_path);
    }

    // Large hook log (> 16 MiB): establish the authoritative root conversation id (and any
    // initial SessionStart transcript path) from the bounded head prefix first so a tail-window
    // subagent hook cannot hijack `pinned`, then stream the last 16 MiB for any newer validated
    // transcript path belonging to that same pinned root.
    if pinned.is_none() || transcript_path.is_none() {
        let _ = scan_hook_log_window(
            &mut file,
            0,
            MAX_HOOK_RECOVER_PENDING_BYTES as u64,
            false,
            true,
            &mut pinned,
            brain_root,
            &mut transcript_path,
        );
    }
    if pinned.is_none() {
        return (None, None);
    }

    let tail_start = file_len - MAX_HOOK_RECOVER_SCAN_BYTES;
    let skip_partial_head = if tail_start > 0 {
        let mut prev = [0u8; 1];
        file.seek(SeekFrom::Start(tail_start - 1)).is_err()
            || file.read(&mut prev).map(|n| n == 0 || prev[0] != b'\n').unwrap_or(true)
    } else {
        false
    };
    let _ = scan_hook_log_window(
        &mut file,
        tail_start,
        MAX_HOOK_RECOVER_SCAN_BYTES,
        skip_partial_head,
        false,
        &mut pinned,
        brain_root,
        &mut transcript_path,
    );
    (pinned, transcript_path)
}
