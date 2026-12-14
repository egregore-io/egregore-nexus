//! Seam 1 (T-1333): neutral CLI subcommand pass-through (`nexus <name> ...` -> `nexus-<name>`).
//!
//! Built-in subcommands can never be shadowed. External subcommands are resolved in order:
//! 1. Sibling directory of the running `nexus` executable.
//! 2. `$NEXUS_HOME/bin`.
//! 3. Absolute directories in `PATH` (empty and relative entries such as `.` are ignored).
//!
//! Every candidate binary and its parent directory are verified before execution (no symlinks on
//! the binary or `$NEXUS_HOME/bin`, regular executable file, owned by current user or root, and
//! not group- or world-writable).

use std::ffi::OsStr;
use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode, Stdio};

use clap::CommandFactory;

use crate::cli::Cli;

/// Error returned when an external `nexus-<name>` binary exists but fails safety checks or exec.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExternalSubcommandError {
    UnsafePath { path: PathBuf, reason: String },
    SpawnFailed { path: PathBuf, reason: String },
}

impl fmt::Display for ExternalSubcommandError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnsafePath { path, reason } => {
                write!(
                    f,
                    "refusing to execute external subcommand {}: {}",
                    path.display(),
                    reason
                )
            }
            Self::SpawnFailed { path, reason } => {
                write!(
                    f,
                    "failed to execute external subcommand {}: {}",
                    path.display(),
                    reason
                )
            }
        }
    }
}

impl std::error::Error for ExternalSubcommandError {}

/// Validate an external subcommand token strictly against `^[a-z0-9][a-z0-9-]{0,31}$`.
pub fn is_valid_external_subcommand_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    if bytes.is_empty() || bytes.len() > 32 {
        return false;
    }
    if !(bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit()) {
        return false;
    }
    bytes[1..]
        .iter()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-')
}

/// Return true if `name` matches any built-in `nexus` subcommand or alias.
pub fn is_builtin_subcommand(name: &str) -> bool {
    if matches!(name, "daemon" | "mux-host" | "help") {
        return true;
    }
    let cmd = Cli::command();
    for sub in cmd.get_subcommands() {
        if sub.get_name() == name || sub.get_all_aliases().any(|alias| alias == name) {
            return true;
        }
    }
    false
}

fn external_binary_name(subcommand: &str) -> String {
    #[cfg(windows)]
    {
        format!("nexus-{subcommand}.exe")
    }
    #[cfg(not(windows))]
    {
        format!("nexus-{subcommand}")
    }
}

#[cfg(unix)]
fn check_dir_safe(dir: &Path, refuse_symlink: bool) -> Result<(), String> {
    use std::os::unix::fs::MetadataExt;

    let meta = if refuse_symlink {
        let sym = fs::symlink_metadata(dir)
            .map_err(|err| format!("stat parent dir {}: {err}", dir.display()))?;
        if sym.file_type().is_symlink() {
            return Err(format!("parent directory {} is a symlink", dir.display()));
        }
        sym
    } else {
        fs::metadata(dir).map_err(|err| format!("stat parent dir {}: {err}", dir.display()))?
    };
    if !meta.is_dir() {
        return Err(format!("parent path {} is not a directory", dir.display()));
    }
    let me = unsafe { libc::geteuid() };
    let uid = meta.uid();
    if uid != me && uid != 0 {
        return Err(format!(
            "parent directory {} is owned by unexpected uid {uid}",
            dir.display()
        ));
    }
    let mode = meta.mode() & 0o7777;
    if (mode & 0o022) != 0 {
        return Err(format!(
            "parent directory {} is group- or world-writable (mode {:04o})",
            dir.display(),
            mode
        ));
    }
    Ok(())
}

#[cfg(not(unix))]
fn check_dir_safe(dir: &Path, refuse_symlink: bool) -> Result<(), String> {
    let meta = if refuse_symlink {
        let sym = fs::symlink_metadata(dir)
            .map_err(|err| format!("stat parent dir {}: {err}", dir.display()))?;
        if sym.file_type().is_symlink() {
            return Err(format!("parent directory {} is a symlink", dir.display()));
        }
        sym
    } else {
        fs::metadata(dir).map_err(|err| format!("stat parent dir {}: {err}", dir.display()))?
    };
    if !meta.is_dir() {
        return Err(format!("parent path {} is not a directory", dir.display()));
    }
    Ok(())
}

#[cfg(unix)]
fn check_binary_safe(candidate: &Path) -> Result<(), String> {
    use std::os::unix::fs::MetadataExt;

    let meta = fs::symlink_metadata(candidate)
        .map_err(|err| format!("lstat {}: {err}", candidate.display()))?;
    if meta.file_type().is_symlink() {
        return Err("symlinks are refused for external subcommands".into());
    }
    if !meta.file_type().is_file() {
        return Err("target is not a regular file".into());
    }
    let me = unsafe { libc::geteuid() };
    let uid = meta.uid();
    if uid != me && uid != 0 {
        return Err(format!("binary is owned by unexpected uid {uid}"));
    }
    let mode = meta.mode() & 0o7777;
    if (mode & 0o022) != 0 {
        return Err(format!(
            "binary is group- or world-writable (mode {:04o})",
            mode
        ));
    }
    if (mode & 0o111) == 0 {
        return Err(format!("binary is not executable (mode {:04o})", mode));
    }
    Ok(())
}

#[cfg(not(unix))]
fn check_binary_safe(candidate: &Path) -> Result<(), String> {
    let meta = fs::symlink_metadata(candidate)
        .map_err(|err| format!("lstat {}: {err}", candidate.display()))?;
    if meta.file_type().is_symlink() {
        return Err("symlinks are refused for external subcommands".into());
    }
    if !meta.file_type().is_file() {
        return Err("target is not a regular file".into());
    }
    Ok(())
}

/// Resolve `nexus-<name>` across (1) `sibling_dir`, (2) `$NEXUS_HOME/bin`, (3) absolute `PATH`
/// entries. Returns `Ok(None)` when `name` is built-in, invalid, or no matching binary exists.
/// Returns `Err(...)` if a matching file exists in a search directory but fails safety checks.
pub fn resolve_external_subcommand(
    name: &str,
    sibling_dir: Option<&Path>,
    nexus_home: &Path,
    path_env: Option<&OsStr>,
) -> Result<Option<PathBuf>, ExternalSubcommandError> {
    if !is_valid_external_subcommand_name(name) || is_builtin_subcommand(name) {
        return Ok(None);
    }

    let bin_name = external_binary_name(name);
    let mut search_dirs: Vec<(PathBuf, bool)> = Vec::new();
    if let Some(dir) = sibling_dir {
        if dir.is_absolute() {
            search_dirs.push((dir.to_path_buf(), false));
        }
    }
    let home_bin = nexus_home.join("bin");
    if home_bin.is_absolute() {
        search_dirs.push((home_bin, true));
    }
    if let Some(raw_path) = path_env {
        for dir in std::env::split_paths(raw_path) {
            if dir.as_os_str().is_empty() || !dir.is_absolute() {
                continue;
            }
            if !search_dirs.iter().any(|(existing, _)| existing == &dir) {
                search_dirs.push((dir, false));
            }
        }
    }

    for (dir, refuse_dir_symlink) in search_dirs {
        let candidate = dir.join(&bin_name);
        match fs::symlink_metadata(&candidate) {
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
            Err(err) if err.kind() == std::io::ErrorKind::NotADirectory => continue,
            Err(err) => {
                return Err(ExternalSubcommandError::UnsafePath {
                    path: candidate,
                    reason: format!("cannot inspect candidate: {err}"),
                });
            }
            Ok(_) => {
                check_dir_safe(&dir, refuse_dir_symlink).map_err(|reason| {
                    ExternalSubcommandError::UnsafePath {
                        path: candidate.clone(),
                        reason,
                    }
                })?;
                check_binary_safe(&candidate).map_err(|reason| {
                    ExternalSubcommandError::UnsafePath {
                        path: candidate.clone(),
                        reason,
                    }
                })?;
                return Ok(Some(candidate));
            }
        }
    }

    Ok(None)
}

/// Execute a resolved external subcommand binary, preserving stdio, caller env, and exit code,
/// and exporting `NEXUS_HOME` + `NEXUS_BIN`.
pub fn exec_external_subcommand(
    binary: &Path,
    trailing_args: &[String],
    nexus_home: &Path,
    nexus_bin: &Path,
) -> Result<ExitCode, ExternalSubcommandError> {
    let status = Command::new(binary)
        .args(trailing_args)
        .env("NEXUS_HOME", nexus_home)
        .env("NEXUS_BIN", nexus_bin)
        .stdin(Stdio::inherit())
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .status()
        .map_err(|err| ExternalSubcommandError::SpawnFailed {
            path: binary.to_path_buf(),
            reason: err.to_string(),
        })?;

    if let Some(code) = status.code() {
        return Ok(ExitCode::from((code & 0xff) as u8));
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        if let Some(sig) = status.signal() {
            return Ok(ExitCode::from(((128 + sig) & 0xff) as u8));
        }
    }
    Ok(ExitCode::from(1))
}

/// Top-level entry hook invoked by `main.rs` before `Cli::parse()`.
/// Returns `None` when `args` should continue to normal built-in clap parsing.
pub fn try_run_external_subcommand(args: &[String]) -> Option<ExitCode> {
    let subcommand = args.get(1)?.as_str();
    if subcommand.starts_with('-')
        || !is_valid_external_subcommand_name(subcommand)
        || is_builtin_subcommand(subcommand)
    {
        return None;
    }

    let nexus_home = nexus_common::resolve_nexus_home();
    let current_exe = std::env::current_exe().ok();
    let sibling_dir = current_exe.as_deref().and_then(Path::parent);
    let path_env = std::env::var_os("PATH");

    match resolve_external_subcommand(subcommand, sibling_dir, &nexus_home, path_env.as_deref()) {
        Ok(None) => {
            if let Some(plugin_id) =
                crate::cli::plugin_registry::disabled_plugin_for_subcommand(&nexus_home, subcommand)
            {
                eprintln!(
                    "plugin '{plugin_id}' is disabled; run 'nexus plugins enable {plugin_id}'"
                );
                return Some(ExitCode::from(1));
            }
            None
        }
        Err(err) => {
            eprintln!("error: {err}");
            Some(ExitCode::from(1))
        }
        Ok(Some(binary)) => {
            let nexus_bin = current_exe.unwrap_or_else(|| PathBuf::from("nexus"));
            match exec_external_subcommand(&binary, &args[2..], &nexus_home, &nexus_bin) {
                Ok(code) => Some(code),
                Err(err) => {
                    eprintln!("error: {err}");
                    Some(ExitCode::from(1))
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::OsString;
    #[cfg(unix)]
    use std::os::unix::fs::{PermissionsExt, symlink};

    #[cfg(unix)]
    fn write_exec_script(dir: &Path, name: &str, body: &str, mode: u32) -> PathBuf {
        let path = dir.join(name);
        fs::write(&path, body).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(mode)).unwrap();
        path
    }

    #[test]
    fn validates_subcommand_name_regex() {
        assert!(is_valid_external_subcommand_name("identities"));
        assert!(is_valid_external_subcommand_name("a"));
        assert!(is_valid_external_subcommand_name("0-abc-9"));
        assert!(!is_valid_external_subcommand_name(""));
        assert!(!is_valid_external_subcommand_name("-identities"));
        assert!(!is_valid_external_subcommand_name("Identities"));
        assert!(!is_valid_external_subcommand_name("foo_bar"));
        assert!(!is_valid_external_subcommand_name("../evil"));
        assert!(!is_valid_external_subcommand_name(&"a".repeat(33)));
    }

    #[test]
    fn builtin_subcommands_cannot_be_shadowed() {
        for builtin in ["daemon", "mux-host", "help", "launch", "whoami", "msg", "bus", "members"] {
            assert!(is_builtin_subcommand(builtin), "{builtin} must be built-in");
        }
        assert!(!is_builtin_subcommand("identities"));
    }

    #[cfg(unix)]
    #[test]
    fn resolution_order_sibling_then_home_bin_then_absolute_path() {
        let tmp = tempfile::tempdir().unwrap();
        fs::set_permissions(tmp.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let sib = tmp.path().join("sib");
        let home = tmp.path().join("home");
        let home_bin = home.join("bin");
        let path_dir = tmp.path().join("pathdir");
        for d in [&sib, &home, &home_bin, &path_dir] {
            fs::create_dir_all(d).unwrap();
            fs::set_permissions(d, fs::Permissions::from_mode(0o700)).unwrap();
        }

        let in_path = write_exec_script(&path_dir, "nexus-identities", "#!/bin/sh\nexit 0\n", 0o700);
        let found = resolve_external_subcommand(
            "identities",
            Some(&sib),
            &home,
            Some(path_dir.as_os_str()),
        )
        .unwrap();
        assert_eq!(found, Some(in_path));

        let in_home = write_exec_script(&home_bin, "nexus-identities", "#!/bin/sh\nexit 0\n", 0o700);
        let found = resolve_external_subcommand(
            "identities",
            Some(&sib),
            &home,
            Some(path_dir.as_os_str()),
        )
        .unwrap();
        assert_eq!(found, Some(in_home));

        let in_sib = write_exec_script(&sib, "nexus-identities", "#!/bin/sh\nexit 0\n", 0o700);
        let found = resolve_external_subcommand(
            "identities",
            Some(&sib),
            &home,
            Some(path_dir.as_os_str()),
        )
        .unwrap();
        assert_eq!(found, Some(in_sib));
    }

    #[cfg(unix)]
    #[test]
    fn rejects_relative_path_symlinks_and_writable_binaries_or_dirs() {
        let tmp = tempfile::tempdir().unwrap();
        fs::set_permissions(tmp.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let home = tmp.path().join("home");
        let home_bin = home.join("bin");
        fs::create_dir_all(&home_bin).unwrap();
        fs::set_permissions(&home_bin, fs::Permissions::from_mode(0o700)).unwrap();

        // Relative PATH entries ('.' and empty) must be ignored.
        let rel_path = OsString::from(".:relative/bin:");
        assert_eq!(
            resolve_external_subcommand("identities", None, &home, Some(&rel_path)).unwrap(),
            None
        );

        // Symlinked binary in $NEXUS_HOME/bin is refused (fail closed).
        let target = write_exec_script(tmp.path(), "real-bin", "#!/bin/sh\nexit 0\n", 0o700);
        let link = home_bin.join("nexus-identities");
        symlink(&target, &link).unwrap();
        let err = resolve_external_subcommand("identities", None, &home, None).unwrap_err();
        assert!(err.to_string().contains("symlink"));
        fs::remove_file(&link).unwrap();

        // Group/world-writable binary is refused.
        let writable = write_exec_script(&home_bin, "nexus-identities", "#!/bin/sh\nexit 0\n", 0o777);
        let err = resolve_external_subcommand("identities", None, &home, None).unwrap_err();
        assert!(err.to_string().contains("writable"));
        fs::set_permissions(&writable, fs::Permissions::from_mode(0o700)).unwrap();

        // Group/world-writable parent directory is refused.
        fs::set_permissions(&home_bin, fs::Permissions::from_mode(0o777)).unwrap();
        let err = resolve_external_subcommand("identities", None, &home, None).unwrap_err();
        assert!(err.to_string().contains("parent directory"));
        fs::set_permissions(&home_bin, fs::Permissions::from_mode(0o700)).unwrap();

        // Built-in command is never resolved even if a matching nexus-launch binary exists.
        write_exec_script(&home_bin, "nexus-launch", "#!/bin/sh\nexit 0\n", 0o700);
        assert_eq!(
            resolve_external_subcommand("launch", None, &home, None).unwrap(),
            None
        );
    }

    #[cfg(unix)]
    #[test]
    fn exec_propagates_args_env_and_exit_code() {
        let tmp = tempfile::tempdir().unwrap();
        fs::set_permissions(tmp.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let out_file = tmp.path().join("captured.txt");
        let script = format!(
            "#!/bin/sh\nprintf '%s|%s|%s|%s\\n' \"$NEXUS_HOME\" \"$NEXUS_BIN\" \"$1\" \"$2\" > \"{}\"\nexit 42\n",
            out_file.display()
        );
        let bin = write_exec_script(tmp.path(), "nexus-identities", &script, 0o700);
        let home = tmp.path().join("my-home");
        let nexus_bin = tmp.path().join("nexus");
        let code = exec_external_subcommand(
            &bin,
            &["show".into(), "--json".into()],
            &home,
            &nexus_bin,
        )
        .unwrap();
        assert_eq!(code, ExitCode::from(42));
        let captured = fs::read_to_string(&out_file).unwrap();
        assert_eq!(
            captured.trim(),
            format!("{}|{}|show|--json", home.display(), nexus_bin.display())
        );
    }
}
