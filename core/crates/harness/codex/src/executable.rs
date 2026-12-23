//! Native Codex executable resolution for headed app-server and headless ACP sessions.
//!
//! Precedence for default `"codex"` / `"codex.exe"` requests:
//! 1. Explicit non-empty `NEXUS_CODEX_BIN` or `CODEX_PATH` in launch `env` or process environment
//!    (must be an absolute executable file; relative or missing overrides fail closed without
//!    falling back to `PATH`).
//! 2. Strict left-to-right scan of launch-context `PATH` (resolving relative `PATH` entries
//!    against launch `cwd`) for native `codex` / `codex.exe`.
//! 3. On Windows only, when `codex.exe` is not directly on `PATH` (for example, npm exposes only
//!    `codex.cmd`), fall back to arch-aware `@openai/codex` managed package directories.

use std::path::{Path, PathBuf};

use nexus_harness_core::{
    native_harness_program, resolve_executable_in_context_with_roots,
    resolve_explicit_override_in_context, HostUserRoots, NativeProcessPlatform,
    CODEX_BIN_ENV_VARS,
};

/// Return the relative `@openai/codex` native Windows binary subpaths for a target architecture
/// (`"aarch64"` vs `"x86_64"`).
///
/// Kept target-parameterized (not `#[cfg(windows)]`-only) so both x64 and ARM64 Windows package
/// layouts remain unit-testable from any development host.
pub fn windows_codex_package_subpaths(target_arch: &str) -> [PathBuf; 2] {
    let (pkg_name, triple) = if target_arch == "aarch64" {
        ("codex-win32-arm64", "aarch64-pc-windows-msvc")
    } else {
        ("codex-win32-x64", "x86_64-pc-windows-msvc")
    };
    let relative = Path::new("vendor").join(triple).join("bin").join("codex.exe");
    [
        Path::new("node_modules")
            .join("@openai")
            .join(pkg_name)
            .join(&relative),
        relative,
    ]
}

#[cfg(windows)]
fn find_native_windows_codex(
    roots: impl IntoIterator<Item = PathBuf>,
    target_arch: &str,
) -> Option<PathBuf> {
    let subpaths = windows_codex_package_subpaths(target_arch);
    roots.into_iter().find_map(|root| {
        subpaths
            .iter()
            .map(|subpath| root.join(subpath))
            .find(|candidate| candidate.is_file())
    })
}

fn is_default_codex_token(requested: &str) -> bool {
    requested.eq_ignore_ascii_case("codex") || requested.eq_ignore_ascii_case("codex.exe")
}

/// Resolve the Codex CLI program in the intended launch context (`cwd` + `env`).
///
/// Explicit non-default program paths passed directly by callers (such as hermetic test stand-ins)
/// remain authoritative verbatim. Default `"codex"` / `"codex.exe"` requests resolve
/// `NEXUS_CODEX_BIN` / `CODEX_PATH` first, then launch-context `PATH`, and only on Windows fall
/// back to arch-aware `@openai/codex` package locations when `codex.exe` is absent from `PATH`.
pub fn resolve_codex_executable_in_context(
    requested: &str,
    cwd: Option<&Path>,
    env: &[(String, String)],
) -> Result<String, String> {
    resolve_codex_executable_in_context_with_roots(
        requested,
        cwd,
        env,
        &HostUserRoots::from_process_env(),
    )
}

/// Same as [`resolve_codex_executable_in_context`] with explicit [`HostUserRoots`] for test
/// isolation.
pub fn resolve_codex_executable_in_context_with_roots(
    requested: &str,
    cwd: Option<&Path>,
    env: &[(String, String)],
    host_roots: &HostUserRoots,
) -> Result<String, String> {
    if !is_default_codex_token(requested) {
        return Ok(requested.to_string());
    }

    if let Some(explicit) =
        resolve_explicit_override_in_context("Codex", CODEX_BIN_ENV_VARS, env)?
    {
        return Ok(explicit.to_string_lossy().into_owned());
    }

    let native_program =
        native_harness_program("codex", NativeProcessPlatform::current()).unwrap_or("codex");
    match resolve_executable_in_context_with_roots(
        "Codex",
        &[native_program],
        &[],
        cwd,
        env,
        host_roots,
    ) {
        Ok(resolved) => Ok(resolved.to_string_lossy().into_owned()),
        Err(path_err) => {
            #[cfg(windows)]
            {
                let path_var = env
                    .iter()
                    .rev()
                    .find(|(k, _)| k.eq_ignore_ascii_case("PATH"))
                    .map(|(_, v)| std::ffi::OsString::from(v))
                    .or_else(|| std::env::var_os("PATH"));
                if path_var.as_deref().is_some_and(|v| v.is_empty()) {
                    return Err(path_err);
                }
                let base_cwd = cwd
                    .map(PathBuf::from)
                    .or_else(|| std::env::current_dir().ok());
                let path_dirs: Vec<PathBuf> = path_var
                    .map(|value| {
                        std::env::split_paths(&value)
                            .filter(|d| !d.as_os_str().is_empty())
                            .map(|dir| {
                                if dir.is_absolute() {
                                    dir
                                } else if let Some(base) = base_cwd.as_ref() {
                                    base.join(dir)
                                } else {
                                    dir
                                }
                            })
                            .collect()
                    })
                    .unwrap_or_default();

                let mut package_roots = Vec::new();
                if let Some(root) = env
                    .iter()
                    .rev()
                    .find(|(k, _)| k == "CODEX_MANAGED_PACKAGE_ROOT")
                    .map(|(_, v)| std::ffi::OsString::from(v))
                    .or_else(|| std::env::var_os("CODEX_MANAGED_PACKAGE_ROOT"))
                {
                    package_roots.push(PathBuf::from(root));
                }
                for dir in &path_dirs {
                    package_roots.push(dir.join("node_modules").join("@openai").join("codex"));
                    if let Some(parent) = dir.parent() {
                        package_roots.push(
                            parent.join("node_modules").join("@openai").join("codex"),
                        );
                    }
                }
                if let Some(app_data) = host_roots.app_data.as_ref() {
                    package_roots.push(
                        app_data
                            .join("npm")
                            .join("node_modules")
                            .join("@openai")
                            .join("codex"),
                    );
                }
                if let Some(app_data) = env
                    .iter()
                    .rev()
                    .find(|(k, _)| k.eq_ignore_ascii_case("APPDATA"))
                    .map(|(_, v)| v.as_str())
                    .filter(|v| !v.is_empty())
                {
                    let candidate = PathBuf::from(app_data)
                        .join("npm")
                        .join("node_modules")
                        .join("@openai")
                        .join("codex");
                    if !package_roots.contains(&candidate) {
                        package_roots.push(candidate);
                    }
                }

                if let Some(found) =
                    find_native_windows_codex(package_roots, std::env::consts::ARCH)
                {
                    return Ok(found.to_string_lossy().into_owned());
                }
                Err(format!(
                    "native Windows codex.exe was not found on PATH or in @openai/codex packages; \
                     install @openai/codex or set NEXUS_CODEX_BIN / CODEX_PATH ({path_err})"
                ))
            }
            #[cfg(not(windows))]
            {
                let _ = path_err;
                Err(
                    "Codex executable `codex` was not found on PATH; install Codex on PATH or set an absolute path via NEXUS_CODEX_BIN / CODEX_PATH"
                        .to_string(),
                )
            }
        }
    }
}

/// Resolve the headed Codex program to a native executable for the current platform using the
/// current process environment.
pub fn resolve_codex_executable(requested: &str) -> Result<String, String> {
    resolve_codex_executable_in_context(requested, None, &[])
}
