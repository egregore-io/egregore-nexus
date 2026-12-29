//! Codex-specific `nexus-bus` skill + SessionStart hook bootstrap (T-1865 Slice 4).
//!
//! All mechanical bootstrap files live strictly in Nexus internal storage under
//! `<nexus_home>/runtime/shared/codex-bus/` — NEVER inside the user's workspace directory `cwd`.
//! `launch_hooks_for_cwd(_cwd)` adds only Nexus's launch-specific absolute hook pointing to the
//! internal-storage bootstrap script; project hooks remain in their original provider-managed
//! layer. Bootstrap operations honor the `NEXUS_SKIP_AGENT_*` env flags.
//!
//! `SKILL_MD` is sourced from `skill.md` alongside this file so the markdown stays in one place
//! and is never duplicated in a Rust string literal.

use std::io::Write;
use std::path::{Path, PathBuf};

/// The `nexus-bus` `SKILL.md` content (frontmatter + body). Loaded at compile time from the
/// adjacent `skill.md`.
pub const SKILL_MD: &str = include_str!("skill.md");

/// Shared Nexus internal-storage root holding the Codex `nexus-bus` skill, bus wrapper, and
/// SessionStart bootstrap helper (never written into user workspaces).
pub fn shared_codex_bus_dir() -> PathBuf {
    nexus_common::resolve_nexus_home()
        .join("runtime")
        .join("shared")
        .join("codex-bus")
}

/// Shared Nexus internal-storage skills root for Codex.
pub fn shared_skills_dir() -> PathBuf {
    shared_codex_bus_dir().join(".codex").join("skills")
}

/// Shared Nexus internal-storage bus wrapper path for Codex.
pub fn shared_bus_launcher_path() -> PathBuf {
    shared_codex_bus_dir().join("bus")
}

/// Shared Nexus internal-storage SessionStart bootstrap helper path for Codex.
pub fn shared_bootstrap_script_path() -> PathBuf {
    shared_codex_bus_dir().join("bootstrap-register.sh")
}

const MERGED_SKILLS_MANIFEST: &str = ".nexus-merged-skills.json";

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum ManagedSkillEntry {
    /// Unix symlink whose exact target path must still match before pruning.
    Link { target: String },
    /// Copied directory or file whose relative-path SHA-256 map must still match before pruning.
    Copy {
        files: std::collections::BTreeMap<String, String>,
    },
}

fn is_safe_skill_entry_name(name: &str) -> bool {
    !name.is_empty()
        && name != "."
        && name != ".."
        && name != MERGED_SKILLS_MANIFEST
        && name != ".nexus-launch-skills.json"
        && !name.contains('/')
        && !name.contains('\\')
}

fn read_merged_skills_manifest(
    path: &Path,
) -> std::collections::BTreeMap<String, ManagedSkillEntry> {
    let Ok(meta) = std::fs::symlink_metadata(path) else {
        return std::collections::BTreeMap::new();
    };
    if meta.file_type().is_symlink() || !meta.is_file() {
        return std::collections::BTreeMap::new();
    }
    let Ok(raw) = std::fs::read_to_string(path) else {
        return std::collections::BTreeMap::new();
    };
    // Unknown or legacy name-only manifests fail safe by preserving existing entries.
    serde_json::from_str::<std::collections::BTreeMap<String, ManagedSkillEntry>>(&raw)
        .unwrap_or_default()
}

fn remove_entry_no_follow(path: &Path) {
    let Ok(meta) = std::fs::symlink_metadata(path) else {
        return;
    };
    if meta.file_type().is_symlink() || meta.is_file() {
        let _ = std::fs::remove_file(path);
    } else if meta.is_dir() {
        let _ = std::fs::remove_dir_all(path);
    }
}

fn digest_dir_no_symlink(
    root: &Path,
    prefix: &str,
    out: &mut std::collections::BTreeMap<String, String>,
) -> std::io::Result<()> {
    for entry in std::fs::read_dir(root)? {
        let entry = entry?;
        let path = entry.path();
        let meta = std::fs::symlink_metadata(&path)?;
        if meta.file_type().is_symlink() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "symlink found inside copied skill directory",
            ));
        }
        let name = entry.file_name().to_string_lossy().into_owned();
        let rel = if prefix.is_empty() {
            name
        } else {
            format!("{prefix}/{name}")
        };
        if meta.is_dir() {
            digest_dir_no_symlink(&path, &rel, out)?;
        } else if meta.is_file() {
            let bytes = std::fs::read(&path)?;
            out.insert(rel, nexus_common::sha256_hex(&bytes));
        } else {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "non-regular entry found inside copied skill directory",
            ));
        }
    }
    Ok(())
}

fn digest_entry_no_symlink(
    path: &Path,
) -> Option<std::collections::BTreeMap<String, String>> {
    let meta = std::fs::symlink_metadata(path).ok()?;
    if meta.file_type().is_symlink() {
        return None;
    }
    let mut files = std::collections::BTreeMap::new();
    if meta.is_file() {
        let bytes = std::fs::read(path).ok()?;
        files.insert(String::new(), nexus_common::sha256_hex(&bytes));
        return Some(files);
    }
    if meta.is_dir() {
        digest_dir_no_symlink(path, "", &mut files).ok()?;
        return Some(files);
    }
    None
}

/// Remove a previously managed entry only when it is still the exact unchanged copy or link.
fn managed_entry_still_matches(dst: &Path, recorded: &ManagedSkillEntry) -> bool {
    let Ok(meta) = std::fs::symlink_metadata(dst) else {
        return false;
    };
    match recorded {
        ManagedSkillEntry::Link { target } => {
            meta.file_type().is_symlink()
                && std::fs::read_link(dst)
                    .is_ok_and(|cur| cur.to_string_lossy().as_ref() == target.as_str())
        }
        ManagedSkillEntry::Copy { files } => {
            !meta.file_type().is_symlink()
                && digest_entry_no_symlink(dst).is_some_and(|cur| &cur == files)
        }
    }
}

fn prune_unchanged_managed_entries(
    skills_dst: &Path,
    previous: std::collections::BTreeMap<String, ManagedSkillEntry>,
) {
    for (old, recorded) in previous {
        if !is_safe_skill_entry_name(&old) {
            continue;
        }
        let dst = skills_dst.join(&old);
        if managed_entry_still_matches(&dst, &recorded) {
            remove_entry_no_follow(&dst);
        }
    }
}

fn write_merged_skills_manifest(
    manifest_path: &Path,
    managed: &std::collections::BTreeMap<String, ManagedSkillEntry>,
) -> std::io::Result<()> {
    if managed.is_empty() {
        remove_entry_no_follow(manifest_path);
    } else {
        let body = serde_json::to_string(managed)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
        nexus_common::write_private_file_atomic(manifest_path, &body)?;
    }
    Ok(())
}

#[cfg_attr(unix, allow(dead_code))]
fn copy_dir_no_symlink(src: &Path, dst: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(dst)?;
    for entry in std::fs::read_dir(src)? {
        let entry = entry?;
        let src_path = entry.path();
        let meta = std::fs::symlink_metadata(&src_path)?;
        if meta.file_type().is_symlink() {
            continue;
        }
        let dst_path = dst.join(entry.file_name());
        if meta.is_dir() {
            copy_dir_no_symlink(&src_path, &dst_path)?;
        } else if meta.is_file() {
            let _ = std::fs::copy(&src_path, &dst_path)?;
        }
    }
    Ok(())
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum MergeMode {
    Copy,
    #[cfg(unix)]
    Link,
}

fn install_skill_entry(
    src_path: &Path,
    dst: &Path,
    mode: MergeMode,
) -> Option<ManagedSkillEntry> {
    let meta = std::fs::symlink_metadata(src_path).ok()?;
    match mode {
        MergeMode::Copy => {
            if meta.file_type().is_symlink() {
                return None;
            }
            let ok = if meta.is_dir() {
                copy_dir_no_symlink(src_path, dst).is_ok()
            } else if meta.is_file() {
                std::fs::copy(src_path, dst).is_ok()
            } else {
                false
            };
            if !ok {
                return None;
            }
            digest_entry_no_symlink(dst).map(|files| ManagedSkillEntry::Copy { files })
        }
        #[cfg(unix)]
        MergeMode::Link => {
            std::os::unix::fs::symlink(src_path, dst).ok()?;
            Some(ManagedSkillEntry::Link {
                target: src_path.to_string_lossy().into_owned(),
            })
        }
    }
}

/// Single skill-merge engine used for user, shared (`nexus-bus`), and extra sources in both
/// copy and link modes. There is no overwrite flag: an entry in `skills/` is removed only when
/// `.nexus-merged-skills.json` records that we created it AND its current link target or complete
/// file-tree SHA-256 map still matches verbatim. Any other colliding entry stays untouched and
/// our colliding skill is skipped with one warning log line.
fn merge_codex_home_skills_impl(
    synthetic_codex_home: &Path,
    real_codex_home: Option<&Path>,
    extra_skill_dirs: &[&Path],
    mode: MergeMode,
) -> std::io::Result<()> {
    let skills_dst = synthetic_codex_home.join("skills");
    if let Ok(meta) = std::fs::symlink_metadata(&skills_dst) {
        if meta.file_type().is_symlink() {
            std::fs::remove_file(&skills_dst)?;
        }
    }
    std::fs::create_dir_all(&skills_dst)?;

    let manifest_path = skills_dst.join(MERGED_SKILLS_MANIFEST);
    let previous = read_merged_skills_manifest(&manifest_path);
    prune_unchanged_managed_entries(&skills_dst, previous);

    let shared = shared_skills_dir();
    let user_skills = real_codex_home.map(|h| h.join("skills"));
    let mut sources: Vec<(&str, &Path)> = Vec::with_capacity(2 + extra_skill_dirs.len());
    if let Some(ref user_dir) = user_skills {
        sources.push(("user", user_dir.as_path()));
    }
    sources.push(("shared", shared.as_path()));
    for extra in extra_skill_dirs {
        sources.push(("extra", *extra));
    }

    let mut managed = std::collections::BTreeMap::new();
    for (source_kind, src_root) in sources {
        if !src_root.is_dir() {
            continue;
        }
        let Ok(entries) = std::fs::read_dir(src_root) else {
            continue;
        };
        for entry in entries.flatten() {
            let name_os = entry.file_name();
            let Some(name) = name_os.to_str() else {
                continue;
            };
            if !is_safe_skill_entry_name(name) {
                continue;
            }
            let dst = skills_dst.join(&name_os);
            if std::fs::symlink_metadata(&dst).is_ok() {
                tracing::warn!(
                    skill = %name,
                    source = %source_kind,
                    path = %dst.display(),
                    "skipping Codex skill because an existing entry occupies that path"
                );
                continue;
            }
            if let Some(recorded) = install_skill_entry(&entry.path(), &dst, mode) {
                managed.insert(name.to_string(), recorded);
            }
        }
    }

    write_merged_skills_manifest(&manifest_path, &managed)
}

/// Copy-based skill merge used on Windows (and directly unit-tested on all platforms).
#[cfg_attr(unix, allow(dead_code))]
pub fn merge_codex_home_skills_copy(
    synthetic_codex_home: &Path,
    real_codex_home: Option<&Path>,
    extra_skill_dirs: &[&Path],
) -> std::io::Result<()> {
    merge_codex_home_skills_impl(
        synthetic_codex_home,
        real_codex_home,
        extra_skill_dirs,
        MergeMode::Copy,
    )
}

/// Build a real `skills/` directory inside `synthetic_codex_home` merging user, shared
/// (`nexus-bus`), and per-session `extra_skill_dirs` with exact fingerprint protection.
pub fn merge_codex_home_skills(
    synthetic_codex_home: &Path,
    real_codex_home: Option<&Path>,
    extra_skill_dirs: &[&Path],
) -> std::io::Result<()> {
    #[cfg(not(unix))]
    let mode = MergeMode::Copy;
    #[cfg(unix)]
    let mode = MergeMode::Link;
    merge_codex_home_skills_impl(synthetic_codex_home, real_codex_home, extra_skill_dirs, mode)
}

/// Prepare an idempotent synthetic `CODEX_HOME` directory linking non-skill state (`sessions`,
/// `auth.json`, `config.toml`, `AGENTS.md`, `instructions.md`, `rules`, `prompts`) from
/// `real_codex_home` while merging user + Nexus `nexus-bus` + managed `launchConfig.skills` into
/// `session_codex_home/skills/`.
pub fn prepare_synthetic_codex_home(
    session_codex_home: &Path,
    real_codex_home: Option<&Path>,
    extra_skill_dirs: &[&Path],
) -> std::io::Result<()> {
    std::fs::create_dir_all(session_codex_home)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(
            session_codex_home,
            std::fs::Permissions::from_mode(0o700),
        );
        if let Some(real_home) = real_codex_home {
            for shared in [
                "sessions",
                "auth.json",
                "config.toml",
                "AGENTS.md",
                "instructions.md",
                "rules",
                "prompts",
            ] {
                let src = real_home.join(shared);
                let dst = session_codex_home.join(shared);
                if src.exists() && std::fs::symlink_metadata(&dst).is_err() {
                    let _ = std::os::unix::fs::symlink(&src, &dst);
                }
            }
        }
    }
    merge_codex_home_skills(session_codex_home, real_codex_home, extra_skill_dirs)
}

/// Reconcile `auth.json` inside an unattached pass-through `codex-home-proxied` directory.
///
/// - Never leaves a stale `nx_proxy_placeholder_*` file behind.
/// - On Unix, symlinks host `auth.json` when present and removes any dangling symlink or copied
///   file when the host has logged out.
/// - On non-Unix, atomically refreshes the copied `auth.json` when present and removes it when
///   the host has logged out so stale credentials never linger.
pub fn reconcile_unattached_auth_json(
    real_codex_home: Option<&Path>,
    auth_path: &Path,
) -> Result<(), String> {
    let src_auth = real_codex_home
        .filter(|real| auth_path.parent().is_none_or(|p| *real != p))
        .map(|real| real.join("auth.json"))
        .filter(|src| src.exists());

    let Some(src_auth) = src_auth else {
        if std::fs::symlink_metadata(auth_path).is_ok() {
            std::fs::remove_file(auth_path).map_err(|e| {
                format!(
                    "remove stale auth.json in unattached proxied CODEX_HOME {}: {e}",
                    auth_path.display()
                )
            })?;
        }
        return Ok(());
    };

    #[cfg(unix)]
    {
        if let Ok(meta) = std::fs::symlink_metadata(auth_path) {
            if meta.file_type().is_symlink() {
                if std::fs::read_link(auth_path).ok().as_deref() == Some(src_auth.as_path()) {
                    return Ok(());
                }
            }
            std::fs::remove_file(auth_path).map_err(|e| {
                format!(
                    "remove outdated auth.json in unattached proxied CODEX_HOME {}: {e}",
                    auth_path.display()
                )
            })?;
        }
        std::os::unix::fs::symlink(&src_auth, auth_path).map_err(|e| {
            format!(
                "symlink host auth.json into unattached proxied CODEX_HOME {}: {e}",
                auth_path.display()
            )
        })?;
    }
    #[cfg(not(unix))]
    {
        reconcile_unattached_auth_file_copy(&src_auth, auth_path)?;
    }
    Ok(())
}

/// Atomically copy `src_auth` into `auth_path` (or remove `auth_path` if `src_auth` is missing)
/// so non-Unix unattached pass-through homes stay synchronized across logins and logouts.
pub fn reconcile_unattached_auth_file_copy(
    src_auth: &Path,
    auth_path: &Path,
) -> Result<(), String> {
    if !src_auth.exists() {
        if std::fs::symlink_metadata(auth_path).is_ok() {
            std::fs::remove_file(auth_path).map_err(|e| {
                format!(
                    "remove stale auth.json copy in proxied CODEX_HOME {}: {e}",
                    auth_path.display()
                )
            })?;
        }
        return Ok(());
    }
    let parent = auth_path.parent().unwrap_or_else(|| Path::new("."));
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let tmp_path = parent.join(format!(".auth.json.tmp.{}.{stamp}", std::process::id()));
    let bytes = std::fs::read(src_auth)
        .map_err(|e| format!("read host auth.json {}: {e}", src_auth.display()))?;
    {
        use std::io::Write as _;
        let mut opts = std::fs::OpenOptions::new();
        opts.create_new(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt as _;
            opts.mode(0o600);
        }
        let mut file = opts
            .open(&tmp_path)
            .map_err(|e| format!("create temp auth.json copy {}: {e}", tmp_path.display()))?;
        file.write_all(&bytes).map_err(|e| {
            let _ = std::fs::remove_file(&tmp_path);
            format!("write temp auth.json copy: {e}")
        })?;
        file.sync_all().map_err(|e| {
            let _ = std::fs::remove_file(&tmp_path);
            format!("sync temp auth.json copy: {e}")
        })?;
    }
    std::fs::rename(&tmp_path, auth_path).map_err(|e| {
        let _ = std::fs::remove_file(&tmp_path);
        format!(
            "atomic install auth.json copy {}: {e}",
            auth_path.display()
        )
    })?;
    Ok(())
}

/// Returns `true` iff `path` is a legacy T-1865 Slice 4 second-layer synthetic `CODEX_HOME`
/// (`<nexus_home>/runtime/codex-sessions/...` or `<nexus_home>/runtime/shared/codex-bus/codex-home`).
pub fn is_legacy_synthetic_codex_home(path: &Path, nexus_home: &Path) -> bool {
    let legacy_sessions = nexus_home.join("runtime").join("codex-sessions");
    let legacy_shared = nexus_home
        .join("runtime")
        .join("shared")
        .join("codex-bus")
        .join("codex-home");
    path.starts_with(&legacy_sessions) || path == legacy_shared
}

/// Returns `true` iff `path` is a Nexus-managed isolated `CODEX_HOME` (`<nexus_home>/codex-sessions/...`
/// or `<nexus_home>/accounts/...`) where Nexus is permitted to materialize `skills/` in-place.
///
/// Hard rule: NEVER returns `true` for host `~/.codex` or any non-Nexus-managed directory.
pub fn is_nexus_managed_codex_home(path: &Path, nexus_home: &Path) -> bool {
    if is_legacy_synthetic_codex_home(path, nexus_home) {
        return false;
    }
    let managed_sessions = nexus_home.join("codex-sessions");
    let managed_accounts = nexus_home.join("accounts");
    path.starts_with(&managed_sessions) || path.starts_with(&managed_accounts)
}

/// Result of resolving the single canonical `CODEX_HOME` for a Codex launch (one home per session).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedCodexHome {
    /// The sole `CODEX_HOME` directory this Codex launch will use.
    pub codex_home: PathBuf,
    /// Optional source home (e.g. host `~/.codex`) from which `state_*.sqlite` should be
    /// snapshotted via WAL-safe `VACUUM INTO` when absent or incomplete in `codex_home`.
    pub state_source_home: Option<PathBuf>,
}

/// Resolve and prepare **one** `CODEX_HOME` per Codex session across all launch paths
/// (headless/headed × proxy ON/OFF):
///
/// 1. If `candidate_codex_home` points at a legacy synthetic wrapper (`<nexus_home>/runtime/codex-sessions/...`),
///    redirect away from it (preferring `<nexus_home>/codex-sessions/<sid>/codex-home-proxied` if present)
///    without deleting the old directory on disk.
/// 2. If `candidate_codex_home` is already a Nexus-managed isolated home (`<nexus_home>/codex-sessions/...`
///    or `<nexus_home>/accounts/...`), materialize `skills/` **in-place** in that single home — never
///    wrapping it in a second directory.
/// 3. Otherwise (unset, host `~/.codex`, or external non-Nexus path), NEVER write into host `~/.codex`;
///    create one session home at `<nexus_home>/codex-sessions/<sid>/codex-home` (or `shared/codex-home`),
///    symlink shared non-skill state, merge `skills/`, and return `state_source_home` so the caller
///    snapshots `state_*.sqlite` read-only via `VACUUM INTO`.
pub fn resolve_and_prepare_single_codex_home(
    nexus_home: &Path,
    session_id_segment: Option<&str>,
    candidate_codex_home: Option<&Path>,
    host_codex_home: Option<&Path>,
    extra_skill_dirs: &[&Path],
) -> std::io::Result<ResolvedCodexHome> {
    let redirected_candidate: Option<PathBuf> = match candidate_codex_home {
        Some(cand) if is_legacy_synthetic_codex_home(cand, nexus_home) => {
            session_id_segment
                .map(|sid| {
                    nexus_home
                        .join("codex-sessions")
                        .join(sid)
                        .join("codex-home-proxied")
                })
                .filter(|p| p.is_dir())
        }
        Some(cand) if !cand.as_os_str().is_empty() => Some(cand.to_path_buf()),
        _ => None,
    };

    if let Some(managed) = redirected_candidate
        .as_deref()
        .filter(|p| is_nexus_managed_codex_home(p, nexus_home))
    {
        std::fs::create_dir_all(managed)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(managed, std::fs::Permissions::from_mode(0o700));
        }
        let skill_base = host_codex_home.filter(|h| *h != managed);
        merge_codex_home_skills(managed, skill_base, extra_skill_dirs)?;
        let state_source_home = host_codex_home
            .filter(|h| *h != managed && h.is_dir())
            .map(Path::to_path_buf);
        return Ok(ResolvedCodexHome {
            codex_home: managed.to_path_buf(),
            state_source_home,
        });
    }

    // Never write skills or any other files into host `~/.codex` (or any non-Nexus-managed dir).
    let session_codex_home = match session_id_segment {
        Some(sid) if !sid.trim().is_empty() => nexus_home
            .join("codex-sessions")
            .join(sid)
            .join("codex-home"),
        _ => nexus_home
            .join("codex-sessions")
            .join("shared")
            .join("codex-home"),
    };
    let source_home = redirected_candidate
        .as_deref()
        .filter(|p| p.is_dir() && *p != session_codex_home.as_path())
        .or_else(|| host_codex_home.filter(|p| p.is_dir() && *p != session_codex_home.as_path()));
    prepare_synthetic_codex_home(&session_codex_home, source_home, extra_skill_dirs)?;
    Ok(ResolvedCodexHome {
        codex_home: session_codex_home,
        state_source_home: source_home.map(Path::to_path_buf),
    })
}

/// Install shared Nexus bootstrap files for Codex in Nexus internal storage (NEVER writing into
/// `_cwd`).
///
/// Respects the same env-flag escape hatches:
/// - `NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL=1` → skip everything
/// - `NEXUS_SKIP_AGENT_SKILL_INSTALL=1`     → skip the skill/bus wrapper but still write script
/// - `NEXUS_SKIP_AGENT_HOOK_INSTALL=1`      → skip hook script but still write skill/bus wrapper
pub fn install(_cwd: &str) {
    if env_flag("NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL") {
        return;
    }

    if !env_flag("NEXUS_SKIP_AGENT_SKILL_INSTALL") {
        install_skill(&shared_skills_dir());
        write_bus_launcher();
    }

    if env_flag("NEXUS_SKIP_AGENT_HOOK_INSTALL") {
        return;
    }

    write_script();
}

/// Install only the model-facing bus skill for a daemon-owned Codex app-server runtime in Nexus
/// internal storage (NEVER writing into `_cwd`).
///
/// The daemon has already registered these runtimes before attaching a TUI. Adding a project
/// SessionStart hook would duplicate registration and force a fresh TUI through Codex's hook-review
/// screen, so the native app-server path deliberately uses this narrower installer.
pub fn install_skill_only(_cwd: &str) {
    if env_flag("NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL") || env_flag("NEXUS_SKIP_AGENT_SKILL_INSTALL")
    {
        return;
    }
    install_skill(&shared_skills_dir());
    write_bus_launcher();
}

// ── helpers ──────────────────────────────────────────────────────────────────

fn env_flag(name: &str) -> bool {
    std::env::var(name).ok().as_deref() == Some("1")
}

/// Install the `nexus-bus` skill under `<skills_dir>/nexus-bus/SKILL.md`. Idempotent, best-effort.
fn install_skill(skills_dir: &Path) {
    let dir = skills_dir.join("nexus-bus");
    let _ = std::fs::create_dir_all(&dir);
    let _ = std::fs::write(dir.join("SKILL.md"), SKILL_MD);
}

/// Install a model-facing command in Nexus internal storage with no shell-variable quoting at the
/// call site.
fn write_bus_launcher() {
    let path = shared_bus_launcher_path();
    if let Some(dir) = path.parent() {
        let _ = std::fs::create_dir_all(dir);
    }
    let _ = std::fs::write(&path, BUS_LAUNCHER_SH);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if let Ok(meta) = std::fs::metadata(&path) {
            let mut perms = meta.permissions();
            perms.set_mode(0o755);
            let _ = std::fs::set_permissions(&path, perms);
        }
    }
}

fn write_script() {
    let path = shared_bootstrap_script_path();
    if let Some(dir) = path.parent() {
        let _ = std::fs::create_dir_all(dir);
    }
    let _ = std::fs::write(&path, BOOTSTRAP_REGISTER_SH);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if let Ok(meta) = std::fs::metadata(&path) {
            let mut perms = meta.permissions();
            perms.set_mode(0o755);
            let _ = std::fs::set_permissions(&path, perms);
        }
    }
}

/// Session-only Nexus registration hook pointing to the shared internal-storage bootstrap script.
///
/// Uses an absolute, shell-quoted path to `<nexus_home>/runtime/shared/codex-bus/bootstrap-register.sh`
/// guarded with `[ ! -x ... ] || ...` so Codex never hits exit 127 and never requires writing files
/// into user workspaces. Existing project hooks are discovered by Codex separately and must not be
/// copied into the session layer, which would run them twice.
pub fn launch_hooks_for_cwd(_cwd: &str) -> Option<serde_json::Value> {
    if env_flag("NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL") || env_flag("NEXUS_SKIP_AGENT_HOOK_INSTALL") {
        return None;
    }
    let script_path = absolute_shared_bootstrap_script_path();
    let quoted = shell_single_quote(&script_path.to_string_lossy());
    let command = format!("[ ! -x {quoted} ] || {quoted}");
    Some(
        serde_json::json!({
        "hooks": {
          "SessionStart": [
            {
              "matcher": "startup|resume",
              "hooks": [
                {
                  "type": "command",
                  "command": command,
                  "statusMessage": "Registering Nexus session"
                }
              ]
            }
          ]
        }
          })["hooks"]
            .clone(),
    )
}

/// Remove Nexus's legacy relative `./.nexus/bootstrap-register.sh` `SessionStart` hook from a
/// global `<codex_home>/hooks.json` file if present, preserving all other hooks verbatim.
///
/// Returns `true` if a legacy Nexus entry was pruned and the file atomically rewritten, `false`
/// if the file was missing, invalid JSON, or contained no matching legacy entry.
pub fn prune_legacy_global_nexus_session_start_hook(codex_home: &Path) -> bool {
    let hooks_path = codex_home.join("hooks.json");
    let Ok(meta) = std::fs::symlink_metadata(&hooks_path) else {
        return false;
    };
    if !meta.file_type().is_file() {
        return false;
    }
    #[cfg(unix)]
    let (raw, orig_mode) = {
        use std::io::Read;
        use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
        let Ok(mut file) = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW)
            .open(&hooks_path)
        else {
            return false;
        };
        let Ok(fd_meta) = file.metadata() else {
            return false;
        };
        if !fd_meta.file_type().is_file() {
            return false;
        }
        let orig_mode = fd_meta.permissions().mode() & 0o7777;
        let mut buf = String::new();
        if file.read_to_string(&mut buf).is_err() {
            return false;
        }
        (buf, orig_mode)
    };
    #[cfg(not(unix))]
    let raw = {
        let Ok(buf) = std::fs::read_to_string(&hooks_path) else {
            return false;
        };
        buf
    };
    let Ok(mut root) = serde_json::from_str::<serde_json::Value>(&raw) else {
        return false;
    };
    let Some(hooks_obj) = root
        .get_mut("hooks")
        .and_then(serde_json::Value::as_object_mut)
    else {
        return false;
    };
    let Some(session_start) = hooks_obj
        .get_mut("SessionStart")
        .and_then(serde_json::Value::as_array_mut)
    else {
        return false;
    };

    let mut changed = false;
    let mut kept_groups = Vec::with_capacity(session_start.len());
    for mut group in std::mem::take(session_start) {
        let mut group_pruned = false;
        if let Some(group_hooks) = group
            .get_mut("hooks")
            .and_then(serde_json::Value::as_array_mut)
        {
            let before = group_hooks.len();
            group_hooks.retain(|item| !is_legacy_nexus_session_start_hook(item));
            if group_hooks.len() != before {
                group_pruned = true;
                changed = true;
            }
            if group_pruned && group_hooks.is_empty() {
                continue;
            }
        }
        kept_groups.push(group);
    }

    if !changed {
        return false;
    }

    *session_start = kept_groups;
    if session_start.is_empty() {
        hooks_obj.remove("SessionStart");
    }

    let Ok(mut rendered) = serde_json::to_string_pretty(&root) else {
        return false;
    };
    rendered.push('\n');
    write_file_atomic(
        &hooks_path,
        rendered.as_bytes(),
        #[cfg(unix)]
        orig_mode,
    )
    .is_ok()
}

fn absolute_shared_bootstrap_script_path() -> PathBuf {
    let script = shared_bootstrap_script_path();
    std::fs::canonicalize(&script).unwrap_or(script)
}

fn shell_single_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\"'\"'"))
}

fn is_legacy_nexus_session_start_hook(item: &serde_json::Value) -> bool {
    let Some(obj) = item.as_object() else {
        return false;
    };
    let is_command = obj.get("type").and_then(serde_json::Value::as_str) == Some("command");
    let is_legacy_script = obj.get("command").and_then(serde_json::Value::as_str)
        == Some("./.nexus/bootstrap-register.sh");
    let status_ok = match obj.get("statusMessage").and_then(serde_json::Value::as_str) {
        Some(msg) => msg == "Registering Nexus session",
        None => !obj.contains_key("statusMessage"),
    };
    is_command && is_legacy_script && status_ok
}

fn write_file_atomic(
    target: &Path,
    bytes: &[u8],
    #[cfg(unix)] orig_mode: u32,
) -> std::io::Result<()> {
    let parent = target.parent().ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "target path has no parent",
        )
    })?;
    let pid = std::process::id();
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    for attempt in 0..16u32 {
        let tmp_path = parent.join(format!(".hooks.json.tmp.{pid}.{nanos}.{attempt}"));
        let mut opts = std::fs::OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        match opts.open(&tmp_path) {
            Ok(mut file) => {
                let write_res = (|| -> std::io::Result<()> {
                    file.write_all(bytes)?;
                    file.sync_all()?;
                    #[cfg(unix)]
                    {
                        use std::os::unix::fs::PermissionsExt;
                        file.set_permissions(std::fs::Permissions::from_mode(orig_mode))?;
                    }
                    Ok(())
                })();
                drop(file);
                if let Err(err) = write_res {
                    let _ = std::fs::remove_file(&tmp_path);
                    return Err(err);
                }
                if let Err(err) = std::fs::rename(&tmp_path, target) {
                    let _ = std::fs::remove_file(&tmp_path);
                    return Err(err);
                }
                return Ok(());
            }
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(err) => return Err(err),
        }
    }
    Err(std::io::Error::new(
        std::io::ErrorKind::AlreadyExists,
        "failed to allocate temporary hooks.json file",
    ))
}

const BOOTSTRAP_REGISTER_SH: &str = r#"#!/usr/bin/env bash
set -u

if [ -z "${NEXUS_NAME:-}" ] || [ -z "${NEXUS_CLIENT_KEY:-}" ]; then
  echo "Nexus bootstrap skipped: NEXUS_NAME or NEXUS_CLIENT_KEY is missing" >&2
  exit 0
fi

NEXUS_CLI=${NEXUS_CLI:-nexus}
"$NEXUS_CLI" register \
  --name "$NEXUS_NAME" \
  --agent "${NEXUS_AGENT:-other}" \
  --project "${NEXUS_PROJECT:-default}" \
  --client-key "$NEXUS_CLIENT_KEY" >/dev/null
"#;

const BUS_LAUNCHER_SH: &str = r#"#!/usr/bin/env bash
set -euo pipefail

case "${1:-}" in
  listen)
    printf '%s\n' 'error: listen is not available to agents; inbound Nexus messages are pushed automatically' >&2
    exit 64
    ;;
esac

exec "${NEXUS_CLI:-nexus}" "$@"
"#;
