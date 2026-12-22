//! T-1865 Slice 1: Workspace-vs-process working directory resolution, canonical symlink-aware
//! Nexus-storage guard, fail-loud resume verification, API/WS projection sanitization, and
//! monotonic generation-fenced internal mechanical-file cleanup.
//!
//! Core invariants (Session association spec v3):
//! - **Workspace directory (`workspace_cwd: Option<String>`):** User-picked folder (or `None`
//!   when omitted). Strictly distinct from an explicitly chosen `$HOME` (`Some(<canonical_home>)`).
//! - **Process working directory (`process_cwd: PathBuf`):** OS spawn directory. Equals
//!   `workspace_cwd` when picked, or a neutral non-Nexus fallback (`$HOME` or system temp) when
//!   omitted. Never persisted as a fake workspace and never shown as a folder chip.
//! - **Nexus-storage guard:** Any path whose canonical target lies inside `nexus_home` (including
//!   symlink aliases pointing into `nexus_home` or legacy `agents/`/`sessions/` folders) is
//!   rejected loudly on new launches and sanitized to `None` on API/WS projections.
//! - **Fail-loud resume:** When a session's persisted `workspace_cwd` `X` was deleted or became
//!   inaccessible, resume fails loudly and NEVER silently falls back to `$HOME`.
//! - **Generation-fenced internal mechanical-file cleanup:** Monotonic per-session generation
//!   leases guarantee overlapping exit cleanup from an older generation can never delete active
//!   mechanical files of a newer generation.

use std::collections::{HashMap, HashSet};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

use nexus_contracts::{codes, ContractError};
use serde::{Deserialize, Serialize};

/// Canonical rejection reasons emitted on `session.cwd.rejected`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkspaceCwdRejectReason {
    NexusStoragePath,
    NotAbsolute,
    NotFound,
    NotDirectory,
    ResumeWorkspaceInaccessible,
    ResumeWorkspaceConflict,
}

impl WorkspaceCwdRejectReason {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::NexusStoragePath => "nexus_storage_path",
            Self::NotAbsolute => "not_absolute",
            Self::NotFound => "not_found",
            Self::NotDirectory => "not_directory",
            Self::ResumeWorkspaceInaccessible => "resume_workspace_inaccessible",
            Self::ResumeWorkspaceConflict => "resume_workspace_conflict",
        }
    }
}

/// Structured error returned when a launch or resume workspace path fails validation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkspaceCwdError {
    pub reason: WorkspaceCwdRejectReason,
    pub requested: String,
    pub message: String,
}

impl WorkspaceCwdError {
    pub fn to_contract_error(&self) -> ContractError {
        ContractError {
            code: codes::INVALID_PARAMS,
            message: self.message.clone(),
        }
    }
}

impl std::fmt::Display for WorkspaceCwdError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for WorkspaceCwdError {}

/// Separated user-facing workspace directory (nullable) and OS process spawn directory (non-null).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedLaunchCwd {
    /// Persisted user-picked workspace (`None` when omitted; `Some(home)` when `$HOME` was picked).
    pub workspace_cwd: Option<String>,
    /// OS working directory passed to `Command::current_dir`. Never lies inside Nexus storage.
    pub process_cwd: PathBuf,
    pub is_resume: bool,
}

/// Expand a leading `~` or `~/...` against `home_dir` (falling back to `$HOME` / `dirs::home_dir`).
pub fn expand_tilde(raw: &str, home_dir: Option<&Path>) -> PathBuf {
    let trimmed = raw.trim();
    if trimmed == "~" || trimmed.starts_with("~/") || trimmed.starts_with("~\\") {
        let resolved_home = home_dir
            .map(Path::to_path_buf)
            .or_else(default_user_home_dir);
        if let Some(home) = resolved_home {
            if trimmed == "~" {
                return home;
            }
            return home.join(&trimmed[2..]);
        }
    }
    PathBuf::from(trimmed)
}

fn default_user_home_dir() -> Option<PathBuf> {
    std::env::var_os("HOME")
        .filter(|v| !v.is_empty())
        .or_else(|| std::env::var_os("USERPROFILE").filter(|v| !v.is_empty()))
        .map(PathBuf::from)
}

fn normalize_lexical(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            other => out.push(other.as_os_str()),
        }
    }
    out
}

fn canonical_or_normalized(path: &Path) -> PathBuf {
    std::fs::canonicalize(path).unwrap_or_else(|_| normalize_lexical(path))
}

/// Return `true` when `path` (or its canonical symlink target) equals or lies inside `nexus_home`.
pub fn is_inside_nexus_storage(path: &Path, nexus_home: &Path) -> bool {
    let target = canonical_or_normalized(path);
    let nexus_root = canonical_or_normalized(nexus_home);
    if target == nexus_root || target.starts_with(&nexus_root) {
        return true;
    }
    // Also check lexical containment in case a symlink parent does not exist yet.
    let lex_target = normalize_lexical(path);
    let lex_nexus = normalize_lexical(nexus_home);
    lex_target == lex_nexus || lex_target.starts_with(&lex_nexus)
}

/// Resolve the neutral non-Nexus OS spawn directory used when the user did not pick a workspace.
/// Never persisted as `workspace_cwd` and never shown in the Lens composer folder chip.
pub fn neutral_fallback_process_cwd(nexus_home: &Path, home_dir: Option<&Path>) -> PathBuf {
    let candidate_home = home_dir
        .map(Path::to_path_buf)
        .or_else(default_user_home_dir);
    if let Some(home) = candidate_home {
        if let Ok(canon) = std::fs::canonicalize(&home) {
            if canon.is_dir() && !is_inside_nexus_storage(&canon, nexus_home) {
                return canon;
            }
        }
    }
    let tmp = std::env::temp_dir();
    if let Ok(canon) = std::fs::canonicalize(&tmp) {
        if canon.is_dir() && !is_inside_nexus_storage(&canon, nexus_home) {
            return canon;
        }
    }
    PathBuf::from("/")
}

/// Validate and resolve a new-launch workspace path according to the T-1865 v3 path gate.
#[allow(clippy::too_many_arguments)]
pub fn resolve_new_launch_cwd(
    requested_cwd: Option<&str>,
    nexus_home: &Path,
    home_dir: Option<&Path>,
    session_id: &str,
    agent_id: &str,
    harness: &str,
    mode: &str,
    enforced: bool,
) -> Result<ResolvedLaunchCwd, WorkspaceCwdError> {
    let trimmed = requested_cwd.map(str::trim).filter(|s| !s.is_empty());
    let Some(raw) = trimmed else {
        let process_cwd = neutral_fallback_process_cwd(nexus_home, home_dir);
        tracing::info!(
            target: "nexus::session",
            event = "session.cwd.resolved",
            session_id = %session_id,
            agent_id = %agent_id,
            harness = %harness,
            mode = %mode,
            workspace_cwd = Option::<&str>::None,
            process_cwd = %process_cwd.display(),
            is_resume = false,
            enforced = enforced,
            "launch working directory resolved without explicit workspace"
        );
        return Ok(ResolvedLaunchCwd {
            workspace_cwd: None,
            process_cwd,
            is_resume: false,
        });
    };

    let expanded = expand_tilde(raw, home_dir);
    if !expanded.is_absolute() {
        return Err(reject_workspace_cwd(
            agent_id,
            harness,
            raw,
            WorkspaceCwdRejectReason::NotAbsolute,
            format!("workspace directory '{raw}' must be an absolute path"),
            enforced,
        ));
    }

    let meta = match std::fs::metadata(&expanded) {
        Ok(m) => m,
        Err(_) => {
            return Err(reject_workspace_cwd(
                agent_id,
                harness,
                raw,
                WorkspaceCwdRejectReason::NotFound,
                format!("workspace directory '{raw}' does not exist"),
                enforced,
            ));
        }
    };
    if !meta.is_dir() {
        return Err(reject_workspace_cwd(
            agent_id,
            harness,
            raw,
            WorkspaceCwdRejectReason::NotDirectory,
            format!("workspace path '{raw}' is not a directory"),
            enforced,
        ));
    }
    if std::fs::read_dir(&expanded).is_err() {
        return Err(reject_workspace_cwd(
            agent_id,
            harness,
            raw,
            WorkspaceCwdRejectReason::NotDirectory,
            format!("workspace directory '{raw}' is not readable"),
            enforced,
        ));
    }

    let canonical = std::fs::canonicalize(&expanded).map_err(|_| {
        reject_workspace_cwd(
            agent_id,
            harness,
            raw,
            WorkspaceCwdRejectReason::NotFound,
            format!("workspace directory '{raw}' could not be canonicalized"),
            enforced,
        )
    })?;

    if is_inside_nexus_storage(&canonical, nexus_home) {
        return Err(reject_workspace_cwd(
            agent_id,
            harness,
            raw,
            WorkspaceCwdRejectReason::NexusStoragePath,
            format!(
                "workspace directory '{raw}' resolves inside Nexus internal storage ('{}'); pick a workspace folder outside Nexus storage",
                nexus_home.display()
            ),
            enforced,
        ));
    }

    let canonical_str = canonical.to_string_lossy().into_owned();
    tracing::info!(
        target: "nexus::session",
        event = "session.cwd.resolved",
        session_id = %session_id,
        agent_id = %agent_id,
        harness = %harness,
        mode = %mode,
        workspace_cwd = Some(canonical_str.as_str()),
        process_cwd = %canonical_str,
        is_resume = false,
        enforced = enforced,
        "launch working directory resolved"
    );
    Ok(ResolvedLaunchCwd {
        workspace_cwd: Some(canonical_str),
        process_cwd: canonical,
        is_resume: false,
    })
}

/// Validate and resolve a resume/revive workspace path.
///
/// - When `persisted_workspace_cwd` is `None`, resume is valid and uses the neutral non-Nexus
///   fallback (never failing on missing folder).
/// - When `persisted_workspace_cwd` is `Some(X)`, `X` MUST still exist and be a readable
///   directory; if deleted or unreadable, fails loudly and NEVER silently falls back to `$HOME`.
/// - If `requested_override` is supplied and differs from `persisted_workspace_cwd`, logs
///   `session.cwd.resume_verified` (`outcome = "conflict_rejected"`) and rejects the conflict.
#[allow(clippy::too_many_arguments)]
pub fn resolve_resume_cwd(
    persisted_workspace_cwd: Option<&str>,
    requested_override: Option<&str>,
    nexus_home: &Path,
    home_dir: Option<&Path>,
    session_id: &str,
    agent_id: &str,
    harness: &str,
    mode: &str,
    enforced: bool,
) -> Result<ResolvedLaunchCwd, WorkspaceCwdError> {
    let persisted = persisted_workspace_cwd
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let override_req = requested_override.map(str::trim).filter(|s| !s.is_empty());

    let Some(saved) = persisted else {
        if let Some(ov) = override_req {
            tracing::warn!(
                target: "nexus::session",
                event = "session.cwd.resume_verified",
                session_id = %session_id,
                agent_id = %agent_id,
                harness = %harness,
                mode = %mode,
                workspace_cwd = Option::<&str>::None,
                requested_override = Some(ov),
                outcome = "conflict_rejected",
                enforced = enforced,
                "resume requested conflicting workspace override for workspace-less session"
            );
            return Err(WorkspaceCwdError {
                reason: WorkspaceCwdRejectReason::ResumeWorkspaceConflict,
                requested: ov.to_string(),
                message: format!(
                    "cannot override workspace directory to '{ov}' while resuming a session launched without a workspace"
                ),
            });
        }
        let process_cwd = neutral_fallback_process_cwd(nexus_home, home_dir);
        tracing::info!(
            target: "nexus::session",
            event = "session.cwd.resume_verified",
            session_id = %session_id,
            agent_id = %agent_id,
            harness = %harness,
            mode = %mode,
            workspace_cwd = Option::<&str>::None,
            requested_override = Option::<&str>::None,
            outcome = "preserved",
            enforced = enforced,
            "resume working directory verified (no workspace picked)"
        );
        return Ok(ResolvedLaunchCwd {
            workspace_cwd: None,
            process_cwd,
            is_resume: true,
        });
    };

    let expanded = expand_tilde(saved, home_dir);
    let canonical = match std::fs::canonicalize(&expanded) {
        Ok(c) if c.is_dir() && std::fs::read_dir(&c).is_ok() => c,
        _ => {
            tracing::warn!(
                target: "nexus::session",
                event = "session.cwd.rejected",
                session_id = %session_id,
                agent_id = %agent_id,
                harness = %harness,
                requested_cwd = %saved,
                reason = WorkspaceCwdRejectReason::ResumeWorkspaceInaccessible.as_str(),
                enforced = enforced,
                "resume refused because persisted workspace directory is missing or inaccessible"
            );
            return Err(WorkspaceCwdError {
                reason: WorkspaceCwdRejectReason::ResumeWorkspaceInaccessible,
                requested: saved.to_string(),
                message: format!(
                    "persisted workspace directory '{saved}' is missing or inaccessible; cannot resume without silently falling back to home"
                ),
            });
        }
    };

    if let Some(ov) = override_req {
        let ov_canon = canonical_or_normalized(&expand_tilde(ov, home_dir));
        if ov_canon != canonical {
            tracing::warn!(
                target: "nexus::session",
                event = "session.cwd.resume_verified",
                session_id = %session_id,
                agent_id = %agent_id,
                harness = %harness,
                mode = %mode,
                workspace_cwd = Some(canonical.to_string_lossy().as_ref()),
                requested_override = Some(ov),
                outcome = "conflict_rejected",
                enforced = enforced,
                "resume requested conflicting workspace override"
            );
            return Err(WorkspaceCwdError {
                reason: WorkspaceCwdRejectReason::ResumeWorkspaceConflict,
                requested: ov.to_string(),
                message: format!(
                    "resume workspace override '{ov}' conflicts with persisted workspace '{}'",
                    canonical.display()
                ),
            });
        }
    }

    let canonical_str = canonical.to_string_lossy().into_owned();
    tracing::info!(
        target: "nexus::session",
        event = "session.cwd.resume_verified",
        session_id = %session_id,
        agent_id = %agent_id,
        harness = %harness,
        mode = %mode,
        workspace_cwd = Some(canonical_str.as_str()),
        requested_override = override_req,
        outcome = "preserved",
        enforced = enforced,
        "resume working directory verified"
    );
    Ok(ResolvedLaunchCwd {
        workspace_cwd: Some(canonical_str),
        process_cwd: canonical,
        is_resume: true,
    })
}

/// Sanitize a stored `cwd` before projecting it to Gateway/Lens API or WebSocket frames.
///
/// Any path lying inside `nexus_home` (including legacy `~/.nexus/agents/.../sessions/...` dirs)
/// is stripped to `None` so an internal session id can never render in the Lens folder chip.
pub fn sanitize_projected_cwd(raw_cwd: Option<&str>, nexus_home: &Path) -> Option<String> {
    let trimmed = raw_cwd.map(str::trim).filter(|s| !s.is_empty())?;
    let expanded = expand_tilde(trimmed, None);
    if is_inside_nexus_storage(&expanded, nexus_home) {
        return None;
    }
    Some(trimmed.to_string())
}

fn reject_workspace_cwd(
    agent_id: &str,
    harness: &str,
    requested: &str,
    reason: WorkspaceCwdRejectReason,
    message: String,
    enforced: bool,
) -> WorkspaceCwdError {
    tracing::warn!(
        target: "nexus::session",
        event = if enforced { "session.cwd.rejected" } else { "session.cwd.would_reject" },
        agent_id = %agent_id,
        harness = %harness,
        requested_cwd = %requested,
        reason = reason.as_str(),
        enforced = enforced,
        "workspace directory validation rejected launch path"
    );
    WorkspaceCwdError {
        reason,
        requested: requested.to_string(),
        message,
    }
}

/// One generation-fenced internal mechanical-file directory lease (T-1865 Slice 1).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InternalStorageLease {
    pub session_id: String,
    pub kind: String,
    pub generation: u64,
    pub dir: PathBuf,
}

/// Monotonic generation-fenced registry for internal mechanical harness files
/// (`<nexus_home>/runtime/<kind>/<session_id>/gen-<generation>`).
///
/// Guarantees that overlapping exit cleanup from an older generation during a restart/revive race
/// can NEVER delete or corrupt active mechanical files belonging to a newer generation, and removes
/// the parent `<session_id>` directory only when zero live generations remain.
#[derive(Debug)]
pub struct InternalStorageFence {
    root: PathBuf,
    next_gen: AtomicU64,
    live: Mutex<HashMap<(String, String), HashSet<u64>>>,
}

impl InternalStorageFence {
    pub fn new(nexus_home: &Path) -> Self {
        Self {
            root: nexus_home.join("runtime"),
            next_gen: AtomicU64::new(1),
            live: Mutex::new(HashMap::new()),
        }
    }

    /// Acquire a new monotonic generation directory for `(session_id, kind)`.
    pub fn acquire(&self, session_id: &str, kind: &str) -> std::io::Result<InternalStorageLease> {
        let generation = self.next_gen.fetch_add(1, Ordering::AcqRel);
        let dir = self
            .root
            .join(sanitize_segment(kind))
            .join(sanitize_segment(session_id))
            .join(format!("gen-{generation}"));
        std::fs::create_dir_all(&dir)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700));
        }
        {
            let mut guard = self.live.lock().unwrap_or_else(|e| e.into_inner());
            guard
                .entry((session_id.to_string(), kind.to_string()))
                .or_default()
                .insert(generation);
        }
        Ok(InternalStorageLease {
            session_id: session_id.to_string(),
            kind: kind.to_string(),
            generation,
            dir,
        })
    }

    /// Release `lease`, removing ONLY its own generation directory and removing the parent
    /// session directory strictly when zero live generations remain.
    pub fn release_and_cleanup(&self, lease: &InternalStorageLease) -> std::io::Result<()> {
        let _ = std::fs::remove_dir_all(&lease.dir);
        let zero_remaining = {
            let mut guard = self.live.lock().unwrap_or_else(|e| e.into_inner());
            let key = (lease.session_id.clone(), lease.kind.clone());
            if let Some(set) = guard.get_mut(&key) {
                set.remove(&lease.generation);
                if set.is_empty() {
                    guard.remove(&key);
                    true
                } else {
                    false
                }
            } else {
                true
            }
        };
        if zero_remaining {
            if let Some(parent) = lease.dir.parent() {
                let _ = std::fs::remove_dir(parent);
            }
        }
        Ok(())
    }

    pub fn live_generation_count(&self, session_id: &str, kind: &str) -> usize {
        let guard = self.live.lock().unwrap_or_else(|e| e.into_inner());
        guard
            .get(&(session_id.to_string(), kind.to_string()))
            .map_or(0, HashSet::len)
    }
}

fn sanitize_segment(raw: &str) -> String {
    let cleaned: String = raw
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.') {
                c
            } else {
                '_'
            }
        })
        .collect();
    if cleaned.is_empty() || cleaned == "." || cleaned == ".." {
        "unknown".to_string()
    } else {
        cleaned
    }
}

// ---------------------------------------------------------------------------
// T-1865 Slice 5: Idempotent boot migration + safe Claude transcript adoption
// ---------------------------------------------------------------------------

/// Durable `daemon_state` key recording completion and lossless rollback snapshot for the one-time
/// T-1865 legacy workspace `cwd` migration.
pub const WORKSPACE_CWD_MIGRATION_STATE_KEY: &str = "t1865.workspace_cwd_migration.v1";

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkspaceCwdMigrationAction {
    PromotedAgyAddDir,
    ScrubbedInternalFallback,
    DeferredClaudeTranscriptPreserved,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkspaceCwdMigrationEntry {
    pub runtime_id: String,
    pub agent_id: String,
    pub harness: String,
    pub old_cwd: String,
    pub new_cwd: Option<String>,
    pub action: WorkspaceCwdMigrationAction,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkspaceCwdMigrationReport {
    pub already_migrated: bool,
    pub promoted: usize,
    pub scrubbed: usize,
    pub deferred: usize,
    pub unchanged_real_workspace: usize,
    pub entries: Vec<WorkspaceCwdMigrationEntry>,
}

/// Outcome of a safe, non-destructive Claude legacy transcript adoption.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClaudeTranscriptAdoptionOutcome {
    /// Copied source transcript bytes atomically to destination (source preserved intact).
    Copied,
    /// Destination already existed with byte-identical content (idempotent no-op).
    AlreadyPresentIdentical,
}

/// Non-destructively adopt a legacy Claude transcript JSONL into a new workspace slug directory.
///
/// Safety invariants:
/// - Rejects symlinked source or destination paths (`InvalidInput`).
/// - Refuses to overwrite an existing destination with divergent content (`AlreadyExists`).
/// - Writes to a sibling temporary file + atomic rename, and NEVER deletes `source_jsonl`.
pub fn adopt_claude_legacy_transcript_safely(
    source_jsonl: &Path,
    dest_jsonl: &Path,
) -> std::io::Result<ClaudeTranscriptAdoptionOutcome> {
    let src_meta = std::fs::symlink_metadata(source_jsonl)?;
    if src_meta.file_type().is_symlink() || !src_meta.file_type().is_file() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "refusing to adopt non-regular or symlinked Claude transcript source",
        ));
    }
    let src_bytes = std::fs::read(source_jsonl)?;

    if let Ok(dst_meta) = std::fs::symlink_metadata(dest_jsonl) {
        if dst_meta.file_type().is_symlink() || !dst_meta.file_type().is_file() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "refusing to adopt Claude transcript into symlinked or non-regular destination",
            ));
        }
        let dst_bytes = std::fs::read(dest_jsonl)?;
        if dst_bytes == src_bytes {
            return Ok(ClaudeTranscriptAdoptionOutcome::AlreadyPresentIdentical);
        }
        return Err(std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            "destination Claude transcript already exists with divergent content",
        ));
    }

    let parent = dest_jsonl.parent().ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "destination Claude transcript has no parent directory",
        )
    })?;
    std::fs::create_dir_all(parent)?;
    let pid = std::process::id();
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let tmp = parent.join(format!(".t1865-adopt-{pid}-{nanos}.tmp"));
    let write_res = (|| -> std::io::Result<()> {
        let mut opts = std::fs::OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let mut f = opts.open(&tmp)?;
        use std::io::Write;
        f.write_all(&src_bytes)?;
        f.sync_all()?;
        Ok(())
    })();
    if let Err(err) = write_res {
        let _ = std::fs::remove_file(&tmp);
        return Err(err);
    }
    if let Err(err) = std::fs::rename(&tmp, dest_jsonl) {
        let _ = std::fs::remove_file(&tmp);
        return Err(err);
    }
    Ok(ClaudeTranscriptAdoptionOutcome::Copied)
}

/// Claude's deterministic project-directory slug for a working directory path (`/` and `.` -> `-`).
pub fn claude_project_slug(cwd: &str) -> String {
    cwd.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' {
                c
            } else {
                '-'
            }
        })
        .collect()
}

fn claude_legacy_transcript_exists(
    old_cwd: &str,
    resume_id: Option<&str>,
    home_dir: Option<&Path>,
) -> bool {
    let Some(resume_id) = resume_id.map(str::trim).filter(|s| !s.is_empty()) else {
        return false;
    };
    let Some(home) = home_dir.map(PathBuf::from).or_else(default_user_home_dir) else {
        return false;
    };
    let slug = claude_project_slug(old_cwd);
    let candidate = home
        .join(".claude")
        .join("projects")
        .join(slug)
        .join(format!("{resume_id}.jsonl"));
    candidate.is_file()
}

/// One-time idempotent startup migration for T-1865 Slice 5.
///
/// - Promotes legacy `agy`/`antigravity` runtimes whose `cwd` points into Nexus internal storage
///   to their first external `--add-dir` workspace from `antigravity_runtime_state`.
/// - Preserves legacy `claude` runtimes whose transcript JSONL still lives under the legacy
///   `<home>/.claude/projects/<slug(old_cwd)>/<resume_id>.jsonl` so `--resume` never breaks
///   (API/WS projections still sanitize Nexus-storage `cwd`s to `null`).
/// - Scrubs legacy Nexus-internal fallback `cwd`s to `NULL` for harnesses that resume by native
///   session/thread ID (`codex`, `opencode`, unattached `agy`/`claude`).
/// - Leaves all real non-Nexus workspace `cwd`s, conversations, recordings, and native resume
///   bindings 100% untouched, and records a lossless rollback audit snapshot in `daemon_state`.
pub async fn migrate_legacy_workspace_cwds(
    store: &nexus_store::Store,
    nexus_home: &Path,
    home_dir: Option<&Path>,
) -> Result<WorkspaceCwdMigrationReport, nexus_common::NexusError> {
    // Fast idempotency check.
    let marker_check = store
        .identity_conn()
        .query(
            "SELECT value FROM daemon_state WHERE key = ?1 LIMIT 1",
            libsql::params![WORKSPACE_CWD_MIGRATION_STATE_KEY],
        )
        .await;
    if let Ok(mut rows) = marker_check {
        if rows.next().await.ok().flatten().is_some() {
            return Ok(WorkspaceCwdMigrationReport {
                already_migrated: true,
                ..Default::default()
            });
        }
    }

    // Collect candidate rows from `agent_runtimes`.
    let mut rt_rows = store
        .identity_conn()
        .query(
            "SELECT runtime_id, agent_id, harness, cwd FROM agent_runtimes ORDER BY runtime_id ASC",
            (),
        )
        .await
        .map_err(|e| nexus_common::NexusError::Store(format!("t1865 migration scan runtimes: {e}")))?;

    struct Candidate {
        runtime_id: String,
        agent_id: String,
        harness: String,
        cwd: Option<String>,
    }
    let mut candidates = Vec::new();
    while let Some(row) = rt_rows
        .next()
        .await
        .map_err(|e| nexus_common::NexusError::Store(format!("t1865 migration row: {e}")))?
    {
        let runtime_id: String = row.get(0).unwrap_or_default();
        let agent_id: String = row.get(1).unwrap_or_default();
        let harness: String = row.get(2).unwrap_or_default();
        let cwd: Option<String> = row.get(3).ok();
        candidates.push(Candidate {
            runtime_id,
            agent_id,
            harness,
            cwd,
        });
    }

    // Optional `antigravity_runtime_state` lookup (lives on `store.conn()` in split-store mode;
    // also check `identity_conn()` for single-DB fixtures).
    let mut agy_add_dirs: std::collections::HashMap<String, Vec<String>> =
        std::collections::HashMap::new();
    let id_conn = store.identity_conn();
    for conn in [&store.conn, &id_conn] {
        if let Ok(mut rows) = conn
            .query(
                "SELECT runtime_id, add_dirs_json FROM antigravity_runtime_state WHERE add_dirs_json IS NOT NULL",
                (),
            )
            .await
        {
            while let Ok(Some(row)) = rows.next().await {
                if let (Ok(rid), Ok(json_str)) = (row.get::<String>(0), row.get::<String>(1)) {
                    if let Ok(dirs) = serde_json::from_str::<Vec<String>>(json_str.as_str()) {
                        agy_add_dirs.entry(rid).or_insert(dirs);
                    }
                }
            }
        }
    }

    // Optional `sessions.harness_session_id` + `claude_runtime_state.claude_session_id` lookup
    // for Claude legacy transcript preservation.
    let mut session_resume_ids: std::collections::HashMap<String, String> =
        std::collections::HashMap::new();
    for (conn, sql) in [
        (
            &store.conn,
            "SELECT session_id, harness_session_id FROM sessions WHERE harness_session_id IS NOT NULL",
        ),
        (
            &store.conn,
            "SELECT runtime_id, claude_session_id FROM claude_runtime_state WHERE claude_session_id IS NOT NULL",
        ),
    ] {
        if let Ok(mut rows) = conn.query(sql, ()).await {
            while let Ok(Some(row)) = rows.next().await {
                if let (Ok(sid), Ok(hid)) = (row.get::<String>(0), row.get::<String>(1)) {
                    if !hid.trim().is_empty() {
                        session_resume_ids.entry(sid).or_insert(hid);
                    }
                }
            }
        }
    }

    let mut report = WorkspaceCwdMigrationReport::default();
    let mut db_updates: Vec<(String, Option<String>)> = Vec::new();

    for cand in candidates {
        let Some(raw_cwd) = cand.cwd.as_deref().map(str::trim).filter(|s| !s.is_empty()) else {
            continue;
        };
        let expanded = expand_tilde(raw_cwd, home_dir);
        if !is_inside_nexus_storage(&expanded, nexus_home) {
            report.unchanged_real_workspace += 1;
            continue;
        }

        let harness_lower = cand.harness.to_ascii_lowercase();
        if harness_lower == "agy" || harness_lower == "antigravity" {
            let promoted = agy_add_dirs
                .get(&cand.runtime_id)
                .and_then(|dirs| {
                    dirs.iter().find_map(|d| {
                        let trimmed = d.trim();
                        if trimmed.is_empty() {
                            return None;
                        }
                        let exp = expand_tilde(trimmed, home_dir);
                        if is_inside_nexus_storage(&exp, nexus_home) {
                            None
                        } else {
                            Some(trimmed.to_string())
                        }
                    })
                });
            if let Some(ws) = promoted {
                report.promoted += 1;
                db_updates.push((cand.runtime_id.clone(), Some(ws.clone())));
                report.entries.push(WorkspaceCwdMigrationEntry {
                    runtime_id: cand.runtime_id,
                    agent_id: cand.agent_id,
                    harness: cand.harness,
                    old_cwd: raw_cwd.to_string(),
                    new_cwd: Some(ws),
                    action: WorkspaceCwdMigrationAction::PromotedAgyAddDir,
                });
            } else {
                report.scrubbed += 1;
                db_updates.push((cand.runtime_id.clone(), None));
                report.entries.push(WorkspaceCwdMigrationEntry {
                    runtime_id: cand.runtime_id,
                    agent_id: cand.agent_id,
                    harness: cand.harness,
                    old_cwd: raw_cwd.to_string(),
                    new_cwd: None,
                    action: WorkspaceCwdMigrationAction::ScrubbedInternalFallback,
                });
            }
        } else if harness_lower == "claude"
            && claude_legacy_transcript_exists(
                raw_cwd,
                session_resume_ids.get(&cand.runtime_id).map(String::as_str),
                home_dir,
            )
        {
            report.deferred += 1;
            report.entries.push(WorkspaceCwdMigrationEntry {
                runtime_id: cand.runtime_id,
                agent_id: cand.agent_id,
                harness: cand.harness,
                old_cwd: raw_cwd.to_string(),
                new_cwd: Some(raw_cwd.to_string()),
                action: WorkspaceCwdMigrationAction::DeferredClaudeTranscriptPreserved,
            });
        } else {
            report.scrubbed += 1;
            db_updates.push((cand.runtime_id.clone(), None));
            report.entries.push(WorkspaceCwdMigrationEntry {
                runtime_id: cand.runtime_id,
                agent_id: cand.agent_id,
                harness: cand.harness,
                old_cwd: raw_cwd.to_string(),
                new_cwd: None,
                action: WorkspaceCwdMigrationAction::ScrubbedInternalFallback,
            });
        }
    }

    let snapshot_json = serde_json::to_string(&report)
        .map_err(|e| nexus_common::NexusError::Store(format!("serialize t1865 migration snapshot: {e}")))?;
    let now_ms = nexus_common::now();

    // Atomic commit on identity store (re-checking marker inside transaction for concurrency safety).
    let txn = store
        .begin_identity_write_txn("t1865_workspace_cwd_migration")
        .await
        .map_err(|e| nexus_common::NexusError::Store(format!("t1865 migration begin txn: {e}")))?;
    let mut existing = txn
        .query(
            "SELECT 1 FROM daemon_state WHERE key = ?1 LIMIT 1",
            libsql::params![WORKSPACE_CWD_MIGRATION_STATE_KEY],
        )
        .await
        .map_err(|e| nexus_common::NexusError::Store(format!("t1865 migration marker check: {e}")))?;
    if existing
        .next()
        .await
        .map_err(|e| nexus_common::NexusError::Store(format!("t1865 migration marker row: {e}")))?
        .is_some()
    {
        return Ok(WorkspaceCwdMigrationReport {
            already_migrated: true,
            ..Default::default()
        });
    }
    drop(existing);

    for (runtime_id, new_cwd) in &db_updates {
        txn.execute(
            "UPDATE agent_runtimes SET cwd = ?1 WHERE runtime_id = ?2",
            libsql::params![new_cwd.clone(), runtime_id.clone()],
        )
        .await
        .map_err(|e| nexus_common::NexusError::Store(format!("t1865 migration update runtime: {e}")))?;
    }
    txn.execute(
        "INSERT INTO daemon_state (key, value, updated_at) VALUES (?1, ?2, ?3)",
        libsql::params![WORKSPACE_CWD_MIGRATION_STATE_KEY, snapshot_json, now_ms],
    )
    .await
    .map_err(|e| nexus_common::NexusError::Store(format!("t1865 migration write marker: {e}")))?;
    txn.commit()
        .await
        .map_err(|e| nexus_common::NexusError::Store(format!("t1865 migration commit: {e}")))?;

    // Best-effort mirror to compatibility `sessions.cwd` table.
    for (runtime_id, new_cwd) in &db_updates {
        let _ = store
            .conn
            .execute(
                "UPDATE sessions SET cwd = ?1 WHERE session_id = ?2",
                libsql::params![new_cwd.clone(), runtime_id.clone()],
            )
            .await;
    }

    tracing::info!(
        target: "nexus::boot",
        event = "session.cwd.legacy_migration",
        promoted = report.promoted,
        scrubbed = report.scrubbed,
        deferred = report.deferred,
        unchanged_real_workspace = report.unchanged_real_workspace,
        "T-1865 legacy workspace cwd migration complete"
    );

    Ok(report)
}
