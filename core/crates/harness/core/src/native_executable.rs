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
    for abs_dir in contextual_path_dirs(&path_var, cwd) {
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

/// Resolve the user's installed executable for a built-in harness token (`claude`, `codex`,
/// `opencode`, `agy`, `hermes`) in the intended launch context (`cwd` + `env`).
pub fn resolve_harness_executable_in_context(
    harness: &str,
    cwd: Option<&Path>,
    env: &[(String, String)],
) -> Result<PathBuf, String> {
    let program = native_harness_program(harness, NativeProcessPlatform::current())
        .ok_or_else(|| format!("harness `{harness}` has no built-in native executable"))?;
    let overrides = harness_bin_env_vars(harness);
    resolve_executable_in_context(harness, &[program], overrides, cwd, env)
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
    let mut foreign = None;
    for abs_dir in contextual_path_dirs(&path_var, cwd) {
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
    let mut module_roots = vec![dir.join("node_modules")];
    if let Some(parent) = dir.parent() {
        module_roots.push(parent.join("lib").join("node_modules"));
        module_roots.push(parent.join("node_modules"));
    }

    let mut candidates = Vec::new();
    for modules in module_roots {
        // opencode-ai's postinstall selects and verifies the host package, then stages that
        // native executable under this stable cross-platform filename.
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
            "native Windows OpenCode executable{requested} was not found; install opencode-ai or set NEXUS_OPENCODE_BIN to opencode.exe"
        )
    } else {
        format!(
            "OpenCode executable{requested} was not found on PATH; install opencode-ai or set NEXUS_OPENCODE_BIN"
        )
    }
}
