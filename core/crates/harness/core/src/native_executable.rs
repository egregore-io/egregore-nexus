//! Provider-owned native executable resolution.
//!
//! Every harness resolves the user's installed CLI from explicit user configuration or
//! launch-context `PATH` — never bundled copies, pinned versions, or hard-coded vendor paths.

use std::ffi::{OsStr, OsString};
use std::path::{Path, PathBuf};

use crate::{native_harness_program, NativeProcessPlatform};

/// Explicit executable override environment variables for Claude (in precedence order).
pub const CLAUDE_BIN_ENV_VARS: &[&str] = &["NEXUS_CLAUDE_BIN", "CLAUDE_CODE_EXECUTABLE"];
/// Explicit executable override environment variables for Codex (in precedence order).
pub const CODEX_BIN_ENV_VARS: &[&str] = &["NEXUS_CODEX_BIN", "CODEX_PATH"];
/// Explicit executable override environment variables for OpenCode.
pub const OPENCODE_BIN_ENV_VARS: &[&str] = &["NEXUS_OPENCODE_BIN"];
/// Explicit executable override environment variables for Antigravity (`agy`).
pub const AGY_BIN_ENV_VARS: &[&str] = &["NEXUS_AGY_BIN", "NEXUS_ANTIGRAVITY_BIN"];
/// Explicit executable override environment variables for Hermes.
pub const HERMES_BIN_ENV_VARS: &[&str] = &["NEXUS_HERMES_BIN"];

/// Return the explicit binary override environment variable names (in precedence order) for a
/// built-in harness token.
pub fn harness_bin_env_vars(harness: &str) -> &'static [&'static str] {
    match harness {
        "claude" => CLAUDE_BIN_ENV_VARS,
        "codex" => CODEX_BIN_ENV_VARS,
        "opencode" => OPENCODE_BIN_ENV_VARS,
        "agy" => AGY_BIN_ENV_VARS,
        "hermes" => HERMES_BIN_ENV_VARS,
        _ => &[],
    }
}

/// Return the OS-native executable names to search on `PATH` for an installed ACP adapter
/// binary (for example `claude-agent-acp` or `codex-acp`).
pub fn native_acp_adapter_names(base: &str, platform: NativeProcessPlatform) -> Vec<String> {
    match platform {
        NativeProcessPlatform::Unix => vec![base.to_string()],
        NativeProcessPlatform::Windows => vec![format!("{base}.exe"), format!("{base}.cmd")],
    }
}

/// Look up the first non-empty trimmed value across `keys` (checking launch-context `env` first,
/// then the current process environment). Empty or whitespace-only values are ignored as unset.
pub fn first_non_empty_env_in_context<'a>(
    env: &[(String, String)],
    keys: &[&'a str],
) -> Option<(&'a str, String)> {
    for &key in keys {
        if let Some(value) = env
            .iter()
            .rev()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.trim())
            .filter(|v| !v.is_empty())
        {
            return Some((key, value.to_string()));
        }
    }
    for &key in keys {
        if let Ok(value) = std::env::var(key) {
            let trimmed = value.trim();
            if !trimmed.is_empty() {
                return Some((key, trimmed.to_string()));
            }
        }
    }
    None
}

/// Parse an explicit `NEXUS_<HARNESS>_ACP_CMD` (+ optional `_ARGS`) override from `env` or the
/// current process environment. Empty or whitespace-only command values are ignored as unset.
pub fn resolve_acp_cmd_override(
    cmd_env_key: &str,
    args_env_key: &str,
    default_args: &[&str],
    env: &[(String, String)],
) -> Option<(String, Vec<String>)> {
    let (_, program) = first_non_empty_env_in_context(env, &[cmd_env_key])?;
    let args = env
        .iter()
        .rev()
        .find(|(k, _)| k == args_env_key)
        .map(|(_, v)| v.clone())
        .or_else(|| std::env::var(args_env_key).ok())
        .map(|s| s.split_whitespace().map(str::to_string).collect())
        .unwrap_or_else(|| default_args.iter().map(|s| (*s).to_string()).collect());
    Some((program, args))
}

/// Return whether `path` is an existing regular file with execute permission (on Unix).
pub fn is_executable_file(path: &Path) -> bool {
    let Ok(meta) = std::fs::metadata(path) else {
        return false;
    };
    if !meta.is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        meta.permissions().mode() & 0o111 != 0
    }
    #[cfg(not(unix))]
    {
        true
    }
}

fn canonical_absolute_executable(path: PathBuf) -> PathBuf {
    std::fs::canonicalize(&path).unwrap_or(path)
}

/// Explicit host home and per-user application roots used for program look-up.
///
/// Production callers use [`HostUserRoots::from_process_env()`] so program look-up always
/// considers the daemon's real user folders even when launch `env` overrides `PATH` or sets an
/// isolated account `HOME`. Tests pass an explicit [`HostUserRoots`] value (or
/// [`HostUserRoots::empty()`]) to isolate from the host machine without special-casing
/// production environment rules.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HostUserRoots {
    pub home: Option<PathBuf>,
    pub user_profile: Option<PathBuf>,
    pub app_data: Option<PathBuf>,
    pub local_app_data: Option<PathBuf>,
    pub scoop: Option<PathBuf>,
    pub scoop_global: Option<PathBuf>,
    pub chocolatey_install: Option<PathBuf>,
    pub program_data: Option<PathBuf>,
}

impl HostUserRoots {
    /// Empty roots for tests that want to isolate program look-up from the host machine.
    pub fn empty() -> Self {
        Self::default()
    }

    /// Capture the current process's real home and per-user application folders.
    pub fn from_process_env() -> Self {
        let non_empty = |key: &str| {
            std::env::var_os(key)
                .filter(|v| !v.is_empty())
                .map(PathBuf::from)
        };
        let user_profile = non_empty("USERPROFILE").or_else(|| {
            let mut drive = std::env::var_os("HOMEDRIVE").filter(|v| !v.is_empty())?;
            let path = std::env::var_os("HOMEPATH").filter(|v| !v.is_empty())?;
            drive.push(path);
            Some(PathBuf::from(drive))
        });
        let program_data = non_empty("ProgramData")
            .or_else(|| non_empty("ALLUSERSPROFILE"))
            .or_else(|| cfg!(windows).then(|| PathBuf::from(r"C:\ProgramData")));
        Self {
            home: non_empty("HOME"),
            user_profile,
            app_data: non_empty("APPDATA"),
            local_app_data: non_empty("LOCALAPPDATA"),
            scoop: non_empty("SCOOP"),
            scoop_global: non_empty("SCOOP_GLOBAL"),
            chocolatey_install: non_empty("ChocolateyInstall"),
            program_data,
        }
    }

    fn from_launch_env_for(env: &[(String, String)], is_windows: bool) -> Self {
        let lookup = |key: &str| {
            env.iter()
                .rev()
                .find(|(k, _)| {
                    if is_windows {
                        k.eq_ignore_ascii_case(key)
                    } else {
                        k == key
                    }
                })
                .map(|(_, v)| v.as_str())
                .filter(|v| !v.is_empty())
                .map(PathBuf::from)
        };
        let user_profile = lookup("USERPROFILE").or_else(|| {
            let mut drive = lookup("HOMEDRIVE")?.into_os_string();
            let path = lookup("HOMEPATH")?.into_os_string();
            drive.push(path);
            Some(PathBuf::from(drive))
        });
        let program_data = lookup("ProgramData").or_else(|| lookup("ALLUSERSPROFILE"));
        Self {
            home: lookup("HOME"),
            user_profile,
            app_data: lookup("APPDATA"),
            local_app_data: lookup("LOCALAPPDATA"),
            scoop: lookup("SCOOP"),
            scoop_global: lookup("SCOOP_GLOBAL"),
            chocolatey_install: lookup("ChocolateyInstall"),
            program_data,
        }
    }
}

fn push_unique_dir(dirs: &mut Vec<PathBuf>, dir: PathBuf) {
    if !dirs.contains(&dir) {
        dirs.push(dir);
    }
}

fn push_windows_package_manager_bin_dirs(
    roots: &HostUserRoots,
    homes: &[PathBuf],
    dirs: &mut Vec<PathBuf>,
) {
    if let Some(scoop) = roots.scoop.as_ref() {
        push_unique_dir(dirs, scoop.join("shims"));
    }
    for home in homes {
        push_unique_dir(dirs, home.join("scoop").join("shims"));
    }
    if let Some(scoop_global) = roots.scoop_global.as_ref() {
        push_unique_dir(dirs, scoop_global.join("shims"));
    }
    if let Some(choco) = roots.chocolatey_install.as_ref() {
        push_unique_dir(dirs, choco.join("bin"));
    }
    if let Some(program_data) = roots.program_data.as_ref() {
        push_unique_dir(dirs, program_data.join("chocolatey").join("bin"));
        push_unique_dir(dirs, program_data.join("scoop").join("shims"));
    }
}

fn push_user_harness_bin_dirs(
    harness: &str,
    roots: &HostUserRoots,
    is_windows: bool,
    dirs: &mut Vec<PathBuf>,
) {
    let mut homes = Vec::new();
    if is_windows {
        if let Some(profile) = roots.user_profile.as_ref() {
            push_unique_dir(&mut homes, profile.clone());
        }
    }
    if let Some(home) = roots.home.as_ref() {
        push_unique_dir(&mut homes, home.clone());
    }

    match harness.trim().to_ascii_lowercase().as_str() {
        "opencode" => {
            for home in &homes {
                push_unique_dir(dirs, home.join(".opencode").join("bin"));
                push_unique_dir(dirs, home.join(".local").join("bin"));
                push_unique_dir(dirs, home.join(".bun").join("bin"));
            }
            if is_windows {
                if let Some(app_data) = roots.app_data.as_ref() {
                    push_unique_dir(dirs, app_data.join("npm"));
                }
                if let Some(local_app_data) = roots.local_app_data.as_ref() {
                    push_unique_dir(dirs, local_app_data.join("Programs").join("opencode"));
                }
                push_windows_package_manager_bin_dirs(roots, &homes, dirs);
            }
        }
        "claude" | "claude-code" => {
            for home in &homes {
                push_unique_dir(dirs, home.join(".local").join("bin"));
            }
            if is_windows {
                if let Some(app_data) = roots.app_data.as_ref() {
                    push_unique_dir(dirs, app_data.join("npm"));
                }
                if let Some(local_app_data) = roots.local_app_data.as_ref() {
                    push_unique_dir(dirs, local_app_data.join("Programs").join("claude-code"));
                }
                push_windows_package_manager_bin_dirs(roots, &homes, dirs);
            }
        }
        "codex" => {
            for home in &homes {
                push_unique_dir(dirs, home.join(".local").join("bin"));
                push_unique_dir(dirs, home.join(".cargo").join("bin"));
            }
            if is_windows {
                if let Some(app_data) = roots.app_data.as_ref() {
                    push_unique_dir(dirs, app_data.join("npm"));
                }
                if let Some(local_app_data) = roots.local_app_data.as_ref() {
                    push_unique_dir(dirs, local_app_data.join("Programs").join("codex"));
                }
                push_windows_package_manager_bin_dirs(roots, &homes, dirs);
            }
        }
        "agy" | "antigravity" => {
            for home in &homes {
                push_unique_dir(dirs, home.join(".local").join("bin"));
            }
            if is_windows {
                if let Some(app_data) = roots.app_data.as_ref() {
                    push_unique_dir(dirs, app_data.join("npm"));
                }
                if let Some(local_app_data) = roots.local_app_data.as_ref() {
                    push_unique_dir(dirs, local_app_data.join("agy").join("bin"));
                    push_unique_dir(dirs, local_app_data.join("Programs").join("Antigravity"));
                }
                push_windows_package_manager_bin_dirs(roots, &homes, dirs);
            }
        }
        "hermes" => {
            for home in &homes {
                push_unique_dir(dirs, home.join(".local").join("bin"));
                push_unique_dir(dirs, home.join(".hermes").join("bin"));
            }
            if is_windows {
                if let Some(app_data) = roots.app_data.as_ref() {
                    push_unique_dir(dirs, app_data.join("npm"));
                }
                push_windows_package_manager_bin_dirs(roots, &homes, dirs);
            }
        }
        _ => {}
    }
}

/// Standard per-user vendor installation directories checked after `PATH` so newly installed
/// programs are discovered immediately without restarting the daemon or editing shell profiles.
///
/// Always includes the daemon's own `host_roots` first, then any distinct home/user folders named
/// in launch `env` (for example, an attached account's isolated home), so an isolated account home
/// can never hide a program installed in the user's real home.
pub fn standard_user_harness_bin_dirs_with_roots(
    harness: &str,
    env: &[(String, String)],
    host_roots: &HostUserRoots,
    is_windows: bool,
) -> Vec<PathBuf> {
    let mut dirs = Vec::new();
    push_user_harness_bin_dirs(harness, host_roots, is_windows, &mut dirs);
    let launch_roots = HostUserRoots::from_launch_env_for(env, is_windows);
    push_user_harness_bin_dirs(harness, &launch_roots, is_windows, &mut dirs);
    dirs
}

/// Standard per-user vendor installation directories using the current process's real user roots
/// plus any distinct home/user folders present in `env`.
pub fn standard_user_harness_bin_dirs(harness: &str, env: &[(String, String)]) -> Vec<PathBuf> {
    standard_user_harness_bin_dirs_with_roots(
        harness,
        env,
        &HostUserRoots::from_process_env(),
        cfg!(windows),
    )
}

fn path_env_in_context(env: &[(String, String)]) -> Option<OsString> {
    env.iter()
        .rev()
        .find(|(k, _)| {
            if cfg!(windows) {
                k.eq_ignore_ascii_case("PATH")
            } else {
                k == "PATH"
            }
        })
        .map(|(_, v)| OsString::from(v))
        .or_else(|| std::env::var_os("PATH"))
}

/// Expand launch-context `PATH` entries strictly left-to-right into resolved search directories.
///
/// - An explicitly empty `PATH` (`""`) yields no search directories (matching POSIX `execvp` and
///   Windows `SearchPath` semantics).
/// - On Unix (POSIX `PATH`), an empty `:`-delimited component (leading `:...`, trailing `...:`,
///   or doubled `::` inside a non-empty `PATH`) denotes the launch `cwd` (falling back to
///   `std::env::current_dir()` only when `cwd` is `None`).
/// - On Windows, empty `;`-delimited components are skipped.
/// - Non-empty relative entries resolve against launch `cwd` (or `current_dir()` when `cwd` is
///   `None`).
fn contextual_path_dirs(path_var: &OsStr, cwd: Option<&Path>) -> Vec<PathBuf> {
    if path_var.is_empty() {
        return Vec::new();
    }
    let base_cwd = cwd
        .map(PathBuf::from)
        .or_else(|| std::env::current_dir().ok());
    let mut dirs = Vec::new();
    for dir in std::env::split_paths(path_var) {
        if dir.as_os_str().is_empty() {
            #[cfg(unix)]
            if let Some(base) = base_cwd.as_ref() {
                dirs.push(base.clone());
            }
            continue;
        }
        if dir.is_absolute() {
            dirs.push(dir);
        } else if let Some(base) = base_cwd.as_ref() {
            dirs.push(base.join(dir));
        }
    }
    dirs
}

/// If any explicit binary override env var in `override_env_keys` is set (non-empty), validate
/// that it is an absolute path to an existing executable file and return its canonical path.
///
/// Relative, bare, missing, or non-executable overrides fail closed rather than silently falling
/// back to `PATH`. Returns `Ok(None)` when no override is configured.
pub fn resolve_explicit_override_in_context(
    display_label: &str,
    override_env_keys: &[&str],
    env: &[(String, String)],
) -> Result<Option<PathBuf>, String> {
    let Some((key, explicit_raw)) = first_non_empty_env_in_context(env, override_env_keys) else {
        return Ok(None);
    };
    let candidate = PathBuf::from(&explicit_raw);
    if !candidate.is_absolute() {
        return Err(format!(
            "{key} must be an absolute executable path (got {explicit_raw:?}); refusing ambiguous relative override for {display_label}"
        ));
    }
    if !is_executable_file(&candidate) {
        return Err(format!(
            "{key} points to non-existent or non-executable file {}",
            candidate.display()
        ));
    }
    Ok(Some(canonical_absolute_executable(candidate)))
}

fn missing_executable_message(
    display_label: &str,
    candidate_names: &[&str],
    override_env_keys: &[&str],
    path_unset: bool,
) -> String {
    let binary = candidate_names.first().copied().unwrap_or(display_label);
    let install_hint = match (display_label, binary) {
        ("claude", "claude" | "claude.exe") => {
            "install Claude Code with `npm install -g @anthropic-ai/claude-code` (Node.js 22+) and ensure `claude` is on PATH".into()
        }
        _ => format!("install `{binary}` on PATH"),
    };
    let override_hint = if override_env_keys.is_empty() {
        String::new()
    } else {
        format!(
            " or set an absolute path via {}",
            override_env_keys.join(" / ")
        )
    };
    if path_unset {
        format!(
            "{display_label} executable `{binary}` could not be resolved because PATH is unset; {install_hint}{override_hint}"
        )
    } else {
        format!(
            "{display_label} executable `{binary}` was not found on PATH; {install_hint}{override_hint}"
        )
    }
}

/// Resolve one stable, canonical absolute executable path in the intended launch context
/// (`cwd` + `env`).
///
/// Precedence:
/// 1. Explicit non-empty env override from `override_env_keys` (launch `env` first, then process
///    environment). Must be an absolute executable file; never falls back to `PATH` when invalid.
/// 2. Strict left-to-right scan of launch-context `PATH` (resolving relative `PATH` entries — and
///    on Unix, empty POSIX `:`-delimited components inside a non-empty `PATH` — against `cwd`,
///    falling back to `std::env::current_dir()` only when `cwd` is `None`), checking
///    `candidate_names` in order within each directory.
/// 3. Actionable fail-closed error naming the binary, override env vars, and `PATH` install hint.
pub fn resolve_executable_in_context(
    display_label: &str,
    candidate_names: &[&str],
    override_env_keys: &[&str],
    cwd: Option<&Path>,
    env: &[(String, String)],
) -> Result<PathBuf, String> {
    resolve_executable_in_context_with_roots(
        display_label,
        candidate_names,
        override_env_keys,
        cwd,
        env,
        &HostUserRoots::from_process_env(),
    )
}

/// Same as [`resolve_executable_in_context`] with explicit [`HostUserRoots`] for test isolation.
pub fn resolve_executable_in_context_with_roots(
    display_label: &str,
    candidate_names: &[&str],
    override_env_keys: &[&str],
    cwd: Option<&Path>,
    env: &[(String, String)],
    host_roots: &HostUserRoots,
) -> Result<PathBuf, String> {
    if let Some(explicit) =
        resolve_explicit_override_in_context(display_label, override_env_keys, env)?
    {
        return Ok(explicit);
    }

    let Some(path_var) = path_env_in_context(env) else {
        return Err(missing_executable_message(
            display_label,
            candidate_names,
            override_env_keys,
            true,
        ));
    };
    let mut search_dirs = contextual_path_dirs(&path_var, cwd);
    if !path_var.is_empty() {
        for user_dir in
            standard_user_harness_bin_dirs_with_roots(display_label, env, host_roots, cfg!(windows))
        {
            if !search_dirs.contains(&user_dir) {
                search_dirs.push(user_dir);
            }
        }
    }
    for abs_dir in search_dirs {
        for name in candidate_names {
            let candidate = abs_dir.join(name);
            if candidate.is_absolute() && is_executable_file(&candidate) {
                return Ok(canonical_absolute_executable(candidate));
            }
        }
    }

    Err(missing_executable_message(
        display_label,
        candidate_names,
        override_env_keys,
        false,
    ))
}

/// Return the ordered executable filename candidates for a built-in harness token on `platform`.
///
/// On Unix this is always the single native binary name. On Windows, `claude` and `agy` prefer a
/// native `.exe` and fall back to npm's `.cmd` shim when installed globally via npm.
pub fn native_harness_program_candidates(
    harness: &str,
    platform: NativeProcessPlatform,
) -> Vec<&'static str> {
    match (harness, platform) {
        ("claude", NativeProcessPlatform::Windows) => vec!["claude.exe", "claude.cmd"],
        ("agy", NativeProcessPlatform::Windows) => vec!["agy.exe", "agy.cmd"],
        _ => native_harness_program(harness, platform)
            .into_iter()
            .collect(),
    }
}

/// Return whether `path` has a Windows batch shim extension (`.cmd` or `.bat`, case-insensitive).
pub fn is_windows_batch_shim(path: &Path) -> bool {
    path.extension()
        .and_then(|ext| ext.to_str())
        .is_some_and(|ext| ext.eq_ignore_ascii_case("cmd") || ext.eq_ignore_ascii_case("bat"))
}

const MAX_WINDOWS_SHIM_BYTES: u64 = 16 * 1024;

fn strip_dp0_prefix(token: &str) -> Option<&str> {
    let lower = token.to_ascii_lowercase();
    for prefix in ["%~dp0\\", "%~dp0/", "%dp0%\\", "%dp0%/"] {
        if lower.starts_with(prefix) {
            return Some(&token[prefix.len()..]);
        }
    }
    None
}

fn is_node_binary_token(token: &str) -> bool {
    let Some(name) = token.trim().rsplit(['/', '\\']).next() else {
        return true;
    };
    name.is_empty()
        || name.eq_ignore_ascii_case("node")
        || name.eq_ignore_ascii_case("node.exe")
        || name.eq_ignore_ascii_case("nodejs")
        || name.eq_ignore_ascii_case("nodejs.exe")
}

fn collect_windows_cmd_tokens(content: &str) -> Vec<&str> {
    let mut tokens = Vec::new();
    let bytes = content.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= bytes.len() {
            break;
        }
        if bytes[i] == b'"' {
            i += 1;
            let start = i;
            while i < bytes.len() && bytes[i] != b'"' {
                i += 1;
            }
            if i > start {
                tokens.push(&content[start..i]);
            }
            if i < bytes.len() {
                i += 1;
            }
        } else {
            let start = i;
            while i < bytes.len() && !bytes[i].is_ascii_whitespace() {
                i += 1;
            }
            if i > start {
                tokens.push(&content[start..i]);
            }
        }
    }
    tokens
}

/// Unwrap a Windows npm `.cmd`/`.bat` shim to its referenced relative `node_modules` target
/// file when present on disk.
pub fn unwrap_npm_cmd_shim_target(shim_path: &Path) -> Option<PathBuf> {
    let meta = std::fs::metadata(shim_path).ok()?;
    if !meta.is_file() || meta.len() > MAX_WINDOWS_SHIM_BYTES {
        return None;
    }
    let shim_dir = shim_path.parent()?;
    let content = std::fs::read_to_string(shim_path).ok()?;
    for token in collect_windows_cmd_tokens(&content) {
        let rel = if let Some(after) = strip_dp0_prefix(token) {
            after
        } else {
            let lower = token.to_ascii_lowercase();
            if lower.starts_with("node_modules/") || lower.starts_with("node_modules\\") {
                token
            } else if lower.starts_with("./node_modules/")
                || lower.starts_with(".\\node_modules\\")
                || lower.starts_with("./node_modules\\")
                || lower.starts_with(".\\node_modules/")
            {
                &token[2..]
            } else {
                continue;
            }
        };
        let cleaned = rel.trim();
        if cleaned.is_empty() || cleaned.contains('%') || is_node_binary_token(cleaned) {
            continue;
        }
        let mut candidate = shim_dir.to_path_buf();
        let mut pushed = false;
        for seg in cleaned.split(['/', '\\']) {
            match seg {
                "" | "." => {}
                ".." => {
                    candidate.push("..");
                    pushed = true;
                }
                other => {
                    candidate.push(other);
                    pushed = true;
                }
            }
        }
        if pushed && candidate.is_file() {
            return Some(candidate);
        }
    }
    None
}

fn resolve_node_exe_for_shim(
    shim_dir: &Path,
    cwd: Option<&Path>,
    env: &[(String, String)],
) -> Option<PathBuf> {
    let local_node = shim_dir.join("node.exe");
    if local_node.is_file() {
        return Some(canonical_absolute_executable(local_node));
    }
    resolve_executable_in_context("node", &["node.exe", "node"], &[], cwd, env).ok()
}

fn has_unsafe_cmd_chars(value: &str) -> bool {
    value.chars().any(|c| {
        matches!(
            c,
            '\0' | '\r' | '\n' | '%' | '!' | '"' | '&' | '|' | '<' | '>' | '^'
        )
    })
}

/// Platform-safe launch plan produced by [`resolve_windows_cmd_launch_spec`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WindowsCommandLaunch {
    /// Direct process execution (no shell): used on Unix, for `.exe` binaries, and for
    /// unwrapped npm `.cmd` shims (`node.exe <script.js> ...`).
    Direct { program: String, args: Vec<String> },
    /// Strictly validated `cmd.exe /d /s /c` fallback for non-npm `.cmd`/`.bat` shims.
    /// `raw_command_line` MUST be passed via `CommandExt::raw_arg` on Windows so MSVCRT does
    /// not backslash-escape the outer/inner quotes.
    CmdExe {
        comspec: String,
        raw_command_line: String,
    },
}

/// Build a `std::process::Command` from a [`WindowsCommandLaunch`], using `CommandExt::raw_arg`
/// on Windows for `CmdExe` so `cmd.exe /d /s /c` receives unescaped quotes.
pub fn build_std_command(spec: &WindowsCommandLaunch) -> std::process::Command {
    match spec {
        WindowsCommandLaunch::Direct { program, args } => {
            let mut cmd = std::process::Command::new(program);
            cmd.args(args);
            cmd
        }
        WindowsCommandLaunch::CmdExe {
            comspec,
            raw_command_line,
        } => {
            let mut cmd = std::process::Command::new(comspec);
            cmd.args(["/d", "/s", "/c"]);
            #[cfg(windows)]
            {
                use std::os::windows::process::CommandExt as _;
                cmd.raw_arg(raw_command_line);
            }
            #[cfg(not(windows))]
            {
                cmd.arg(raw_command_line);
            }
            cmd
        }
    }
}

fn build_safe_cmd_exe_fallback(
    program: &str,
    args: &[String],
    env: &[(String, String)],
) -> Result<WindowsCommandLaunch, String> {
    if has_unsafe_cmd_chars(program) {
        return Err(format!(
            "refusing to launch Windows batch shim with unsafe shell characters in program path: {program:?}"
        ));
    }
    for arg in args {
        if has_unsafe_cmd_chars(arg) {
            return Err(
                "refusing to launch Windows batch shim with unsafe shell characters (NUL/CR/LF/%/!/\"/&/|/</>/^) in argument"
                    .to_string(),
            );
        }
    }
    let comspec = env
        .iter()
        .rev()
        .find(|(k, _)| k.eq_ignore_ascii_case("COMSPEC"))
        .map(|(_, v)| v.trim().to_string())
        .filter(|v| !v.is_empty())
        .or_else(|| {
            std::env::var("COMSPEC")
                .ok()
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty())
        })
        .unwrap_or_else(|| "cmd.exe".to_string());

    let mut command_line = String::from("\"\"");
    command_line.push_str(program);
    command_line.push('"');
    for arg in args {
        command_line.push_str(" \"");
        command_line.push_str(arg);
        command_line.push('"');
    }
    command_line.push('"');
    Ok(WindowsCommandLaunch::CmdExe {
        comspec,
        raw_command_line: command_line,
    })
}

/// Prepare a [`WindowsCommandLaunch`] for spawning on `windows`, unwrapping npm `.cmd`/`.bat`
/// shims directly into `node.exe <script>` (or a direct `.exe` target) to avoid `cmd.exe` shell
/// parsing altogether, and falling back to strictly-validated `cmd.exe /d /s /c` (with
/// `raw_arg` on Windows) only for non-npm batch shims.
///
/// On Unix (`windows == false`) or for non-`.cmd`/`.bat` executables, returns `Direct` unchanged.
pub fn resolve_windows_cmd_launch_spec(
    program: &str,
    args: &[String],
    cwd: Option<&Path>,
    env: &[(String, String)],
    windows: bool,
) -> Result<WindowsCommandLaunch, String> {
    let path = Path::new(program);
    if !windows || !is_windows_batch_shim(path) {
        return Ok(WindowsCommandLaunch::Direct {
            program: program.to_string(),
            args: args.to_vec(),
        });
    }
    if let Some(target) = unwrap_npm_cmd_shim_target(path) {
        let ext = target
            .extension()
            .and_then(|e| e.to_str())
            .unwrap_or_default()
            .to_ascii_lowercase();
        if ext == "exe" {
            return Ok(WindowsCommandLaunch::Direct {
                program: target.to_string_lossy().into_owned(),
                args: args.to_vec(),
            });
        }
        if matches!(ext.as_str(), "js" | "mjs" | "cjs") {
            let shim_dir = path.parent().unwrap_or_else(|| Path::new("."));
            if let Some(node_exe) = resolve_node_exe_for_shim(shim_dir, cwd, env) {
                let mut unwrapped_args = Vec::with_capacity(args.len() + 1);
                unwrapped_args.push(target.to_string_lossy().into_owned());
                unwrapped_args.extend(args.iter().cloned());
                return Ok(WindowsCommandLaunch::Direct {
                    program: node_exe.to_string_lossy().into_owned(),
                    args: unwrapped_args,
                });
            }
        }
    }
    build_safe_cmd_exe_fallback(program, args, env)
}

/// Convenience wrapper returning `(program, args)` for callers that only need argv inspection.
/// Spawn callers should prefer [`resolve_windows_cmd_launch_spec`] + [`build_std_command`] so
/// `CmdExe` uses `CommandExt::raw_arg` on Windows.
pub fn resolve_windows_cmd_launch(
    program: &str,
    args: &[String],
    cwd: Option<&Path>,
    env: &[(String, String)],
    windows: bool,
) -> Result<(String, Vec<String>), String> {
    match resolve_windows_cmd_launch_spec(program, args, cwd, env, windows)? {
        WindowsCommandLaunch::Direct { program, args } => Ok((program, args)),
        WindowsCommandLaunch::CmdExe {
            comspec,
            raw_command_line,
        } => Ok((
            comspec,
            vec!["/d".into(), "/s".into(), "/c".into(), raw_command_line],
        )),
    }
}

/// Resolve the user's installed executable for a built-in harness token (`claude`, `codex`,
/// `opencode`, `agy`, `hermes`) in the intended launch context (`cwd` + `env`).
pub fn resolve_harness_executable_in_context(
    harness: &str,
    cwd: Option<&Path>,
    env: &[(String, String)],
) -> Result<PathBuf, String> {
    resolve_harness_executable_in_context_with_roots(
        harness,
        cwd,
        env,
        &HostUserRoots::from_process_env(),
    )
}

/// Same as [`resolve_harness_executable_in_context`] with explicit [`HostUserRoots`] for test
/// isolation. Dispatches `"opencode"` through [`resolve_opencode_executable_in_context_with_roots`]
/// so availability probing and launch share one resolver for every built-in harness.
pub fn resolve_harness_executable_in_context_with_roots(
    harness: &str,
    cwd: Option<&Path>,
    env: &[(String, String)],
    host_roots: &HostUserRoots,
) -> Result<PathBuf, String> {
    if harness.eq_ignore_ascii_case("opencode") {
        return resolve_opencode_executable_in_context_with_roots(cwd, env, host_roots)
            .map(PathBuf::from);
    }
    let candidates = native_harness_program_candidates(harness, NativeProcessPlatform::current());
    if candidates.is_empty() {
        return Err(format!(
            "harness `{harness}` has no built-in native executable"
        ));
    }
    let overrides = harness_bin_env_vars(harness);
    resolve_executable_in_context_with_roots(harness, &candidates, overrides, cwd, env, host_roots)
}

/// Native OpenCode package target selected for the host OS and architecture.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpenCodeNativeTarget {
    LinuxX64,
    LinuxArm64,
    MacX64,
    MacArm64,
    WindowsX64,
    WindowsArm64,
}

impl OpenCodeNativeTarget {
    /// Target for the currently compiled Nexus binary.
    pub fn current() -> Result<Self, &'static str> {
        match (std::env::consts::OS, std::env::consts::ARCH) {
            ("linux", "x86_64") => Ok(Self::LinuxX64),
            ("linux", "aarch64") => Ok(Self::LinuxArm64),
            ("macos", "x86_64") => Ok(Self::MacX64),
            ("macos", "aarch64") => Ok(Self::MacArm64),
            ("windows", "x86_64") => Ok(Self::WindowsX64),
            ("windows", "aarch64") => Ok(Self::WindowsArm64),
            _ => Err("OpenCode native executable resolution does not support this OS/architecture"),
        }
    }

    /// Provider package suffix for this target.
    pub const fn package_suffix(self) -> &'static str {
        match self {
            Self::LinuxX64 => "linux-x64",
            Self::LinuxArm64 => "linux-arm64",
            Self::MacX64 => "darwin-x64",
            Self::MacArm64 => "darwin-arm64",
            Self::WindowsX64 => "windows-x64",
            Self::WindowsArm64 => "windows-arm64",
        }
    }

    const fn executable_name(self) -> &'static str {
        match self {
            Self::WindowsX64 | Self::WindowsArm64 => "opencode.exe",
            _ => "opencode",
        }
    }

    const fn is_windows(self) -> bool {
        matches!(self, Self::WindowsX64 | Self::WindowsArm64)
    }

    const fn os_label(self) -> &'static str {
        match self {
            Self::LinuxX64 | Self::LinuxArm64 => "Linux",
            Self::MacX64 | Self::MacArm64 => "macOS",
            Self::WindowsX64 | Self::WindowsArm64 => "Windows",
        }
    }

    fn package_names(self) -> [String; 2] {
        let base = format!("opencode-{}", self.package_suffix());
        let baseline = format!("{base}-baseline");
        match self {
            Self::LinuxX64 | Self::MacX64 | Self::WindowsX64 => [baseline, base],
            _ => [base, baseline],
        }
    }

    fn scoped_cli_package_names(self) -> [String; 2] {
        let base = format!("cli-{}", self.package_suffix());
        let baseline = format!("{base}-baseline");
        match self {
            Self::LinuxX64 | Self::MacX64 | Self::WindowsX64 => [baseline, base],
            _ => [base, baseline],
        }
    }
}

/// Resolve the current host's native OpenCode executable.
pub fn resolve_opencode_executable(
    override_program: Option<&str>,
    path_env: Option<&str>,
) -> Result<String, String> {
    let target = OpenCodeNativeTarget::current().map_err(str::to_string)?;
    resolve_opencode_executable_for(override_program, path_env, target)
}

/// Resolve the current host's native OpenCode executable in launch context (`cwd` + `env`).
///
/// Precedence:
/// 1. Explicit non-empty `NEXUS_OPENCODE_BIN` in `env` or process environment (must be an
///    absolute, executable, host-native file; relative or invalid overrides fail closed).
/// 2. Strict left-to-right scan of launch-context `PATH` (resolving relative `PATH` entries — and
///    on Unix, empty POSIX `:`-delimited components inside a non-empty `PATH` — against `cwd`),
///    checking direct `opencode` (`opencode.exe` on Windows) BEFORE npm package candidates within
///    each `PATH` directory.
pub fn resolve_opencode_executable_in_context(
    cwd: Option<&Path>,
    env: &[(String, String)],
) -> Result<String, String> {
    resolve_opencode_executable_in_context_with_roots(cwd, env, &HostUserRoots::from_process_env())
}

/// Same as [`resolve_opencode_executable_in_context`] with explicit [`HostUserRoots`] for test
/// isolation.
pub fn resolve_opencode_executable_in_context_with_roots(
    cwd: Option<&Path>,
    env: &[(String, String)],
    host_roots: &HostUserRoots,
) -> Result<String, String> {
    let target = OpenCodeNativeTarget::current().map_err(str::to_string)?;
    if let Some(explicit) =
        resolve_explicit_override_in_context("OpenCode", OPENCODE_BIN_ENV_VARS, env)?
    {
        if target.is_windows() && !has_exe_suffix(&explicit) {
            return Err(format!(
                "NEXUS_OPENCODE_BIN '{}' must point to a native Windows opencode.exe executable",
                explicit.display()
            ));
        }
        if is_foreign_executable(&explicit, target) {
            return Err(format!(
                "NEXUS_OPENCODE_BIN '{}' is not a {} executable; point it at the \
                 native OpenCode binary for this host",
                explicit.display(),
                target.os_label()
            ));
        }
        return Ok(explicit.to_string_lossy().into_owned());
    }

    let Some(path_var) = path_env_in_context(env) else {
        return Err(not_found_message(target, None));
    };
    let mut search_dirs = contextual_path_dirs(&path_var, cwd);
    if !path_var.is_empty() {
        for user_dir in
            standard_user_harness_bin_dirs_with_roots("opencode", env, host_roots, cfg!(windows))
        {
            if !search_dirs.contains(&user_dir) {
                search_dirs.push(user_dir);
            }
        }
    }
    let mut foreign = None;
    for abs_dir in search_dirs {
        let direct = abs_dir.join(target.executable_name());
        for candidate in std::iter::once(direct).chain(package_candidates_for_dir(&abs_dir, target))
        {
            if !candidate.is_absolute() || !is_executable_file(&candidate) {
                continue;
            }
            if is_foreign_executable(&candidate, target) {
                foreign.get_or_insert(candidate);
                continue;
            }
            return Ok(canonical_absolute_executable(candidate)
                .to_string_lossy()
                .into_owned());
        }
    }

    let mut message = not_found_message(target, None);
    if let Some(foreign) = foreign {
        message.push_str(&format!(
            " (skipped {} because it is not a {} executable)",
            foreign.display(),
            target.os_label()
        ));
    }
    Err(message)
}

/// Resolve a native OpenCode executable for an explicit target.
///
/// This target-explicit form keeps the platform package contract testable from any development
/// host. `PATH` directories are scanned strictly left-to-right, checking the direct executable
/// in each `PATH` directory BEFORE npm package-internal binaries in that same directory so a
/// later npm package never shadows an earlier direct `opencode` binary on user `PATH`.
/// Windows deliberately ignores npm `.cmd` shims because the supervised process must be the
/// provider's native `opencode.exe`.
pub fn resolve_opencode_executable_for(
    override_program: Option<&str>,
    path_env: Option<&str>,
    target: OpenCodeNativeTarget,
) -> Result<String, String> {
    if let Some(program) = override_program
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        if let Some(resolved) = resolve_override(program, path_env, target) {
            if is_foreign_executable(Path::new(&resolved), target) {
                return Err(format!(
                    "NEXUS_OPENCODE_BIN '{resolved}' is not a {} executable; point it at the \
                     native OpenCode binary for this host",
                    target.os_label()
                ));
            }
            return Ok(resolved);
        }
        return Err(not_found_message(target, Some(program)));
    }

    let path_dirs: Vec<PathBuf> = path_env
        .into_iter()
        .flat_map(std::env::split_paths)
        .collect();
    let mut foreign = None;
    for dir in &path_dirs {
        if dir.as_os_str().is_empty() {
            continue;
        }
        let direct = dir.join(target.executable_name());
        for candidate in std::iter::once(direct).chain(package_candidates_for_dir(dir, target)) {
            if !candidate.is_file() {
                continue;
            }
            // WSL appends the Windows PATH, so `%APPDATA%\npm\node_modules\opencode-ai` is visible
            // from Linux with the same staged filename as a Linux install. A PE cannot serve a
            // Linux plugin, so skip it and keep looking rather than launch it through interop.
            if is_foreign_executable(&candidate, target) {
                foreign.get_or_insert(candidate);
                continue;
            }
            return Ok(candidate.to_string_lossy().into_owned());
        }
    }

    let mut message = not_found_message(target, None);
    if let Some(foreign) = foreign {
        message.push_str(&format!(
            " (skipped {} because it is not a {} executable)",
            foreign.display(),
            target.os_label()
        ));
    }
    Err(message)
}

/// Whether the file's header identifies it as an executable for a different operating system
/// than `target`. Only known-foreign formats are rejected; anything unrecognised is left to the
/// spawn to judge, so provider fixtures and future formats keep resolving.
fn is_foreign_executable(path: &Path, target: OpenCodeNativeTarget) -> bool {
    let mut magic = [0u8; 4];
    let Ok(mut file) = std::fs::File::open(path) else {
        return false;
    };
    let Ok(read) = std::io::Read::read(&mut file, &mut magic) else {
        return false;
    };
    let magic = &magic[..read];
    let is_pe = magic.starts_with(b"MZ");
    let is_elf = magic.starts_with(b"\x7fELF");
    let is_mach_o = matches!(
        magic,
        [0xfe, 0xed, 0xfa, 0xce]
            | [0xfe, 0xed, 0xfa, 0xcf]
            | [0xce, 0xfa, 0xed, 0xfe]
            | [0xcf, 0xfa, 0xed, 0xfe]
            | [0xca, 0xfe, 0xba, 0xbe]
    );
    if target.is_windows() {
        is_elf || is_mach_o
    } else {
        is_pe
    }
}

fn resolve_override(
    program: &str,
    path_env: Option<&str>,
    target: OpenCodeNativeTarget,
) -> Option<String> {
    let path = Path::new(program);
    if path.is_absolute() || program.contains('/') || program.contains('\\') {
        if path.is_file() && (!target.is_windows() || has_exe_suffix(path)) {
            return Some(path.to_string_lossy().into_owned());
        }
        return None;
    }

    let executable = if target.is_windows() {
        program
            .strip_suffix(".exe")
            .map(|stem| format!("{stem}.exe"))
            .unwrap_or_else(|| format!("{program}.exe"))
    } else {
        program.to_string()
    };
    path_env
        .into_iter()
        .flat_map(std::env::split_paths)
        .map(|dir| dir.join(&executable))
        .find(|candidate| candidate.is_file())
        .map(|candidate| candidate.to_string_lossy().into_owned())
}

fn package_candidates_for_dir(dir: &Path, target: OpenCodeNativeTarget) -> Vec<PathBuf> {
    let package_names = target.package_names();
    let scoped_cli_names = target.scoped_cli_package_names();
    let mut module_roots = vec![dir.join("node_modules")];
    if let Some(parent) = dir.parent() {
        module_roots.push(parent.join("lib").join("node_modules"));
        module_roots.push(parent.join("node_modules"));
    }

    let mut candidates = Vec::new();
    for modules in module_roots {
        // Current `@opencode/cli` package stages the host-native executable directly under
        // `node_modules/@opencode/cli/bin/opencode[.exe]` (or its scoped platform optional
        // dependency). Check it before legacy `opencode-ai` so newer installs take precedence.
        let scoped_root = modules.join("@opencode");
        let scoped_cli = scoped_root.join("cli");
        candidates.push(scoped_cli.join("bin").join(target.executable_name()));
        for scoped_pkg in &scoped_cli_names {
            candidates.push(
                scoped_root
                    .join(scoped_pkg)
                    .join("bin")
                    .join(target.executable_name()),
            );
            candidates.push(
                scoped_cli
                    .join("node_modules")
                    .join("@opencode")
                    .join(scoped_pkg)
                    .join("bin")
                    .join(target.executable_name()),
            );
        }
        for package in &package_names {
            candidates.push(
                scoped_cli
                    .join("node_modules")
                    .join(package)
                    .join("bin")
                    .join(target.executable_name()),
            );
        }

        // Legacy `opencode-ai` postinstall stages the host package binary under this stable
        // cross-platform filename or inside its platform optional dependency.
        candidates.push(modules.join("opencode-ai").join("bin").join("opencode.exe"));
        for package in &package_names {
            candidates.push(
                modules
                    .join(package)
                    .join("bin")
                    .join(target.executable_name()),
            );
            candidates.push(
                modules
                    .join("opencode-ai")
                    .join("node_modules")
                    .join(package)
                    .join("bin")
                    .join(target.executable_name()),
            );
        }
    }
    candidates
}

fn has_exe_suffix(path: &Path) -> bool {
    path.extension()
        .and_then(|extension| extension.to_str())
        .is_some_and(|extension| extension.eq_ignore_ascii_case("exe"))
}

fn not_found_message(target: OpenCodeNativeTarget, requested: Option<&str>) -> String {
    let requested = requested
        .map(|value| format!(" '{value}'"))
        .unwrap_or_default();
    if target.is_windows() {
        format!(
            "native Windows OpenCode executable{requested} was not found; install @opencode/cli (or opencode-ai) or set NEXUS_OPENCODE_BIN to opencode.exe"
        )
    } else {
        format!(
            "OpenCode executable{requested} was not found on PATH; install @opencode/cli (or opencode-ai) or set NEXUS_OPENCODE_BIN"
        )
    }
}

#[cfg(test)]
mod windows_cmd_tests {
    use super::*;

    #[test]
    fn candidates_include_cmd_fallback_for_claude_and_agy_on_windows_only() {
        assert_eq!(
            native_harness_program_candidates("claude", NativeProcessPlatform::Windows),
            vec!["claude.exe", "claude.cmd"]
        );
        assert_eq!(
            native_harness_program_candidates("agy", NativeProcessPlatform::Windows),
            vec!["agy.exe", "agy.cmd"]
        );
        assert_eq!(
            native_harness_program_candidates("claude", NativeProcessPlatform::Unix),
            vec!["claude"]
        );
        assert_eq!(
            native_harness_program_candidates("agy", NativeProcessPlatform::Unix),
            vec!["agy"]
        );
        assert_eq!(
            native_harness_program_candidates("codex", NativeProcessPlatform::Windows),
            vec!["codex.exe"]
        );
    }

    #[test]
    fn npm_cmd_shim_unwraps_directly_to_node_exe_without_shell() {
        let dir = std::env::temp_dir().join(format!("nexus-cmd-shim-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let cli_dir = dir
            .join("node_modules")
            .join("@anthropic-ai")
            .join("claude-code");
        std::fs::create_dir_all(&cli_dir).unwrap();
        let cli_js = cli_dir.join("cli.js");
        std::fs::write(&cli_js, "console.log('ok');\n").unwrap();
        let node_exe = dir.join("node.exe");
        std::fs::write(&node_exe, "fake-node").unwrap();
        let shim = dir.join("claude.cmd");
        std::fs::write(
            &shim,
            "@ECHO off\r\n\"%~dp0\\node.exe\" \"%~dp0\\node_modules\\@anthropic-ai\\claude-code\\cli.js\" %*\r\n",
        )
        .unwrap();

        let args = vec!["--version".to_string(), "a & calc %TEMP%".to_string()];
        let (prog, resolved_args) =
            resolve_windows_cmd_launch(&shim.to_string_lossy(), &args, None, &[], true)
                .expect("npm shim must unwrap directly to node.exe");
        assert!(prog.ends_with("node.exe"), "prog={prog}");
        assert_eq!(resolved_args.len(), 3);
        assert!(resolved_args[0].ends_with("cli.js"));
        assert_eq!(resolved_args[1], "--version");
        assert_eq!(resolved_args[2], "a & calc %TEMP%");

        // On Unix (windows=false), launch is left untouched.
        let (unix_prog, unix_args) =
            resolve_windows_cmd_launch(&shim.to_string_lossy(), &args, None, &[], false).unwrap();
        assert_eq!(unix_prog, shim.to_string_lossy());
        assert_eq!(unix_args, args);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn non_npm_cmd_fallback_quotes_safely_and_refuses_shell_injection() {
        let env = vec![(
            "COMSPEC".to_string(),
            r"C:\Windows\System32\cmd.exe".to_string(),
        )];
        let (prog, args) = resolve_windows_cmd_launch(
            r"C:\Tools\agy.cmd",
            &[
                "acp".to_string(),
                "--cwd".to_string(),
                r"C:\My Projects\demo".to_string(),
            ],
            None,
            &env,
            true,
        )
        .expect("clean args must succeed");
        assert_eq!(prog, r"C:\Windows\System32\cmd.exe");
        assert_eq!(
            args,
            vec![
                "/d",
                "/s",
                "/c",
                r#"""C:\Tools\agy.cmd" "acp" "--cwd" "C:\My Projects\demo"""#,
            ]
        );

        for bad in [
            "foo\nbar",
            "foo\rbar",
            "foo\0bar",
            "%USERPROFILE%",
            "!SECRET!",
            "a\"b",
            "a & calc",
            "a | calc",
            "a > out",
            "a < in",
            "a ^ b",
        ] {
            let err = resolve_windows_cmd_launch_spec(
                r"C:\Tools\agy.cmd",
                &[bad.to_string()],
                None,
                &env,
                true,
            )
            .expect_err("unsafe cmd.exe metacharacter must be refused");
            assert!(err.contains("unsafe shell characters"), "err={err}");
        }
    }

    #[test]
    fn opencode_discovery_prefers_scoped_opencode_cli_over_legacy_opencode_ai() {
        let dir =
            std::env::temp_dir().join(format!("nexus-opencode-scoped-cli-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);

        // Windows npm global layout: `%APPDATA%\npm` on PATH with `opencode.cmd` shim and
        // native PE binary under `node_modules\@opencode\cli\bin\opencode.exe`.
        let win_npm = dir.join("win-npm");
        std::fs::create_dir_all(&win_npm).unwrap();
        std::fs::write(win_npm.join("opencode.cmd"), "@ECHO off\r\n").unwrap();
        let legacy_exe = win_npm
            .join("node_modules")
            .join("opencode-ai")
            .join("bin")
            .join("opencode.exe");
        std::fs::create_dir_all(legacy_exe.parent().unwrap()).unwrap();
        std::fs::write(&legacy_exe, b"MZlegacy").unwrap();
        let scoped_exe = win_npm
            .join("node_modules")
            .join("@opencode")
            .join("cli")
            .join("bin")
            .join("opencode.exe");
        std::fs::create_dir_all(scoped_exe.parent().unwrap()).unwrap();
        std::fs::write(&scoped_exe, b"MZscoped").unwrap();

        let resolved = resolve_opencode_executable_for(
            None,
            Some(win_npm.to_str().unwrap()),
            OpenCodeNativeTarget::WindowsX64,
        )
        .expect("must resolve @opencode/cli/bin/opencode.exe on Windows");
        assert_eq!(PathBuf::from(resolved), scoped_exe);

        // Scoped platform optional dependency fallback when `cli/bin/opencode.exe` is absent.
        std::fs::remove_file(&scoped_exe).unwrap();
        let opt_exe = win_npm
            .join("node_modules")
            .join("@opencode")
            .join("cli-windows-x64")
            .join("bin")
            .join("opencode.exe");
        std::fs::create_dir_all(opt_exe.parent().unwrap()).unwrap();
        std::fs::write(&opt_exe, b"MZopt").unwrap();
        let resolved_opt = resolve_opencode_executable_for(
            None,
            Some(win_npm.to_str().unwrap()),
            OpenCodeNativeTarget::WindowsX64,
        )
        .expect("must resolve @opencode/cli-windows-x64/bin/opencode.exe");
        assert_eq!(PathBuf::from(resolved_opt), opt_exe);

        // Direct `opencode.exe` on PATH still takes precedence over npm packages in the same dir.
        let direct_exe = win_npm.join("opencode.exe");
        std::fs::write(&direct_exe, b"MZdirect").unwrap();
        let resolved_direct = resolve_opencode_executable_for(
            None,
            Some(win_npm.to_str().unwrap()),
            OpenCodeNativeTarget::WindowsX64,
        )
        .expect("direct opencode.exe must win");
        assert_eq!(PathBuf::from(resolved_direct), direct_exe);

        // Linux global npm layout: `<prefix>/bin` on PATH -> `<prefix>/lib/node_modules/@opencode/cli/bin/opencode`.
        let linux_bin = dir.join("linux-prefix").join("bin");
        let linux_scoped = dir
            .join("linux-prefix")
            .join("lib")
            .join("node_modules")
            .join("@opencode")
            .join("cli")
            .join("bin")
            .join("opencode");
        std::fs::create_dir_all(&linux_bin).unwrap();
        std::fs::create_dir_all(linux_scoped.parent().unwrap()).unwrap();
        std::fs::write(&linux_scoped, b"\x7fELFscoped").unwrap();
        let resolved_linux = resolve_opencode_executable_for(
            None,
            Some(linux_bin.to_str().unwrap()),
            OpenCodeNativeTarget::LinuxX64,
        )
        .expect("must resolve @opencode/cli/bin/opencode on Linux");
        assert_eq!(PathBuf::from(resolved_linux), linux_scoped);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn resolves_newly_installed_per_user_harness_bins_with_path_only_env_and_isolated_account_home()
    {
        let dir =
            std::env::temp_dir().join(format!("nexus-user-bin-discovery-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let fake_path = dir.join("empty-path");
        std::fs::create_dir_all(&fake_path).unwrap();
        let host_home = dir.join("host-home");
        let isolated_account_home = dir.join("isolated-account-home");
        std::fs::create_dir_all(&host_home).unwrap();
        std::fs::create_dir_all(&isolated_account_home).unwrap();

        let host_roots = HostUserRoots {
            home: Some(host_home.clone()),
            user_profile: Some(host_home.clone()),
            ..HostUserRoots::empty()
        };
        // Mirrors real daemon launches where `with_nexus_cli_path` supplies `PATH` without `HOME`.
        let path_only_env = vec![("PATH".to_string(), fake_path.to_string_lossy().into_owned())];
        // Mirrors an attached-account launch that overrides `HOME`/`USERPROFILE` to an isolated folder.
        let isolated_env = vec![
            ("PATH".to_string(), fake_path.to_string_lossy().into_owned()),
            (
                "HOME".to_string(),
                isolated_account_home.to_string_lossy().into_owned(),
            ),
            (
                "USERPROFILE".to_string(),
                isolated_account_home.to_string_lossy().into_owned(),
            ),
        ];

        for harness in ["claude", "codex", "agy", "opencode", "hermes"] {
            assert!(
                resolve_harness_executable_in_context_with_roots(
                    harness,
                    None,
                    &path_only_env,
                    &host_roots
                )
                .is_err(),
                "{harness} must not resolve before installation"
            );
        }

        // Simulate installers dropping binaries into standard vendor per-user locations after boot.
        let exe_suffix = if cfg!(windows) { ".exe" } else { "" };
        let install_targets = [
            ("opencode", host_home.join(".opencode").join("bin")),
            ("claude", host_home.join(".local").join("bin")),
            ("codex", host_home.join(".cargo").join("bin")),
            ("agy", host_home.join(".local").join("bin")),
            ("hermes", host_home.join(".hermes").join("bin")),
        ];
        for (harness, bin_dir) in &install_targets {
            std::fs::create_dir_all(bin_dir).unwrap();
            let bin = bin_dir.join(format!("{harness}{exe_suffix}"));
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                std::fs::write(&bin, "#!/bin/sh\nexit 0\n").unwrap();
                std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o755)).unwrap();
            }
            #[cfg(windows)]
            {
                let mut pe = vec![0u8; 0x100];
                pe[0] = b'M';
                pe[1] = b'Z';
                pe[0x3c..0x40].copy_from_slice(&0x80u32.to_le_bytes());
                pe[0x80..0x84].copy_from_slice(b"PE\0\0");
                std::fs::write(&bin, &pe).unwrap();
            }
        }

        for (harness, _) in &install_targets {
            let resolved_path_only = resolve_harness_executable_in_context_with_roots(
                harness,
                None,
                &path_only_env,
                &host_roots,
            )
            .unwrap_or_else(|e| {
                panic!("{harness} should resolve with PATH-only launch env via host roots: {e}")
            });
            assert!(
                resolved_path_only
                    .to_string_lossy()
                    .ends_with(&format!("{harness}{exe_suffix}")),
                "unexpected path for {harness}: {}",
                resolved_path_only.display()
            );

            // Isolated account HOME must still find the program in the user's real home.
            let resolved_isolated = resolve_harness_executable_in_context_with_roots(
                harness,
                None,
                &isolated_env,
                &host_roots,
            )
            .unwrap_or_else(|e| {
                panic!("{harness} should still resolve from host home under isolated account HOME: {e}")
            });
            assert_eq!(resolved_isolated, resolved_path_only);

            // Explicitly empty PATH still fails closed even when host roots contain binaries.
            let empty_path_env = vec![("PATH".to_string(), String::new())];
            assert!(
                resolve_harness_executable_in_context_with_roots(
                    harness,
                    None,
                    &empty_path_env,
                    &host_roots
                )
                .is_err(),
                "{harness} must fail closed when PATH is empty"
            );
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn windows_standard_user_harness_bin_dirs_include_host_and_isolated_roots() {
        let host_roots = HostUserRoots {
            home: None,
            user_profile: Some(PathBuf::from(r"C:\Users\user")),
            app_data: Some(PathBuf::from(r"C:\Users\user\AppData\Roaming")),
            local_app_data: Some(PathBuf::from(r"C:\Users\user\AppData\Local")),
            scoop: Some(PathBuf::from(r"D:\Scoop")),
            scoop_global: Some(PathBuf::from(r"D:\GlobalScoop")),
            chocolatey_install: Some(PathBuf::from(r"D:\Chocolatey")),
            program_data: Some(PathBuf::from(r"C:\ProgramData")),
        };
        let isolated_env = vec![
            ("PATH".to_string(), r"C:\Windows\System32".to_string()),
            (
                "USERPROFILE".to_string(),
                r"C:\Users\user\.nexus\accounts\acc_1".to_string(),
            ),
        ];

        let opencode_dirs =
            standard_user_harness_bin_dirs_with_roots("opencode", &isolated_env, &host_roots, true);
        assert!(opencode_dirs.contains(
            &PathBuf::from(r"C:\Users\user")
                .join(".opencode")
                .join("bin")
        ));
        assert!(
            opencode_dirs.contains(&PathBuf::from(r"C:\Users\user\AppData\Roaming").join("npm"))
        );
        assert!(opencode_dirs.contains(
            &PathBuf::from(r"C:\Users\user\AppData\Local")
                .join("Programs")
                .join("opencode")
        ));
        assert!(
            opencode_dirs.contains(&PathBuf::from(r"C:\Users\user").join("scoop").join("shims"))
        );
        assert!(opencode_dirs.contains(&PathBuf::from(r"D:\Scoop").join("shims")));
        assert!(opencode_dirs.contains(&PathBuf::from(r"D:\GlobalScoop").join("shims")));
        assert!(opencode_dirs.contains(&PathBuf::from(r"D:\Chocolatey").join("bin")));
        assert!(opencode_dirs.contains(
            &PathBuf::from(r"C:\ProgramData")
                .join("chocolatey")
                .join("bin")
        ));
        assert!(
            opencode_dirs.contains(&PathBuf::from(r"C:\ProgramData").join("scoop").join("shims"))
        );
        assert!(opencode_dirs.contains(
            &PathBuf::from(r"C:\Users\user\.nexus\accounts\acc_1")
                .join(".opencode")
                .join("bin")
        ));

        // Unix hosts must not include Windows Scoop/Chocolatey directories.
        let unix_dirs = standard_user_harness_bin_dirs_with_roots(
            "opencode",
            &isolated_env,
            &host_roots,
            false,
        );
        assert!(!unix_dirs.iter().any(|dir| {
            let text = dir.to_string_lossy();
            text.contains("scoop") || text.contains("chocolatey") || text.contains("Chocolatey")
        }));

        // Empty host roots stay completely isolated when launch env sets no package-manager dirs.
        let empty_dirs = standard_user_harness_bin_dirs_with_roots(
            "opencode",
            &[],
            &HostUserRoots::empty(),
            true,
        );
        assert!(empty_dirs.is_empty());

        let agy_dirs =
            standard_user_harness_bin_dirs_with_roots("agy", &isolated_env, &host_roots, true);
        assert!(agy_dirs.contains(
            &PathBuf::from(r"C:\Users\user\AppData\Local")
                .join("agy")
                .join("bin")
        ));
        assert!(agy_dirs.contains(
            &PathBuf::from(r"C:\Users\user\AppData\Local")
                .join("Programs")
                .join("Antigravity")
        ));
        assert!(agy_dirs.contains(&PathBuf::from(r"C:\Users\user\AppData\Roaming").join("npm")));
        assert!(agy_dirs.contains(&PathBuf::from(r"C:\Users\user").join("scoop").join("shims")));
        assert!(agy_dirs.contains(
            &PathBuf::from(r"C:\ProgramData")
                .join("chocolatey")
                .join("bin")
        ));

        let codex_dirs =
            standard_user_harness_bin_dirs_with_roots("codex", &isolated_env, &host_roots, true);
        assert!(codex_dirs.contains(&PathBuf::from(r"C:\Users\user\AppData\Roaming").join("npm")));
        assert!(codex_dirs.contains(&PathBuf::from(r"C:\Users\user").join(".cargo").join("bin")));
        assert!(codex_dirs.contains(&PathBuf::from(r"C:\Users\user").join("scoop").join("shims")));
        assert!(codex_dirs.contains(
            &PathBuf::from(r"C:\ProgramData")
                .join("chocolatey")
                .join("bin")
        ));
    }
}
