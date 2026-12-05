//! Check that a brand-new login shell, and the installed daemon service, can resolve `nexus`.
//!
//! The npm installer adds its command directory to shell profiles when it can, but npm hides
//! install-script output and some shells or profiles are skipped. This module re-checks from the
//! CLI: it asks the user's login shell (with a clean environment) to resolve `nexus` and `node`,
//! and offers the exact profile line. It never edits a profile without an explicit yes.

use std::fs::{self, OpenOptions};
use std::io::{self, IsTerminal, Read, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

/// Trailing marker shared with the npm installer so both write the same idempotent line.
pub const MARKER: &str = " # Egregore Nexus npm PATH";
const PROBE_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_PROFILE_BYTES: u64 = 1024 * 1024;
const STATE_FILE: &str = "login-path.json";

/// Shell families with distinct startup files.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShellKind {
    Bash,
    Zsh,
    Fish,
    Posix,
}

impl ShellKind {
    pub fn of(shell: &Path) -> Self {
        match shell.file_name().and_then(|name| name.to_str()) {
            Some("bash") => Self::Bash,
            Some("zsh") => Self::Zsh,
            Some("fish") => Self::Fish,
            _ => Self::Posix,
        }
    }
}

/// Startup files a new terminal or SSH login of this shell reads; the line goes in each.
/// Fish is configured with `fish_add_path`, never by editing its files.
pub fn profile_files(kind: ShellKind, home: &Path) -> Vec<PathBuf> {
    match kind {
        ShellKind::Bash => vec![home.join(".bashrc"), home.join(bash_login_profile(home))],
        ShellKind::Zsh => vec![home.join(".zshrc"), home.join(".zprofile")],
        ShellKind::Posix => vec![home.join(".profile")],
        ShellKind::Fish => Vec::new(),
    }
}

/// Bash reads only the first of these that exists for a login shell.
fn bash_login_profile(home: &Path) -> &'static str {
    [".bash_profile", ".bash_login"]
        .into_iter()
        .find(|name| fs::symlink_metadata(home.join(name)).is_ok())
        .unwrap_or(".profile")
}

/// The exact, idempotent profile line. `None` when a directory cannot be written safely.
pub fn path_line(bin: &Path, node_bin: Option<&Path>) -> Option<String> {
    let bin = safe_dir(bin)?;
    let quoted = shell_quote(bin);
    let node = node_bin
        .filter(|node| *node != Path::new(bin))
        .and_then(safe_dir)
        .map(|node| {
            format!(
                "; if ! command -v node >/dev/null 2>&1; then export PATH=\"${{PATH:+$PATH:}}\"{}; fi",
                shell_quote(node)
            )
        })
        .unwrap_or_default();
    Some(format!(
        "case \":${{PATH-}}:\" in *:{quoted}:*) ;; *) export PATH={quoted}\"${{PATH:+:$PATH}}\";; esac{node}{MARKER}"
    ))
}

/// The Fish equivalent, shown as guidance only.
pub fn fish_command(bin: &Path) -> String {
    format!(
        "fish_add_path --universal {}",
        shell_quote(&bin.to_string_lossy())
    )
}

fn safe_dir(path: &Path) -> Option<&str> {
    let text = path.to_str()?;
    (path.is_absolute() && !text.contains([':', '\r', '\n'])).then_some(text)
}

fn shell_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\"'\"'"))
}

/// Where the user runs `nexus` from: npm's command directory for npm installs, else the binary's.
pub fn command_dir() -> Option<PathBuf> {
    if let Some(dir) = npm_command_dir() {
        return Some(dir);
    }
    std::env::current_exe()
        .ok()?
        .parent()
        .map(Path::to_path_buf)
}

/// npm links `<prefix>/bin/nexus` to `<prefix>/lib/node_modules/<pkg>/bin/nexus.mjs`.
fn npm_command_dir() -> Option<PathBuf> {
    let launcher = PathBuf::from(std::env::var_os("NEXUS_LAUNCHER_PATH")?);
    let package = std::env::var("NEXUS_MANAGED_PACKAGE").ok()?;
    let root = PathBuf::from(std::env::var_os("NEXUS_MANAGED_PACKAGE_ROOT")?);
    let mut modules = root.as_path();
    for _ in package.split('/') {
        modules = modules.parent()?;
    }
    if modules.file_name()? != "node_modules" {
        return None;
    }
    let lib = modules.parent()?;
    let prefix = if lib.file_name()? == "lib" {
        lib.parent()?
    } else {
        lib
    };
    let bin = prefix.join("bin");
    let linked = fs::canonicalize(bin.join("nexus")).ok()?;
    (linked == fs::canonicalize(&launcher).ok()?).then_some(bin)
}

/// The node used by the npm launcher, when it lives outside the command directory.
pub fn node_dir() -> Option<PathBuf> {
    let node = PathBuf::from(std::env::var_os("NEXUS_NODE_PATH")?);
    node.parent().map(Path::to_path_buf)
}

/// The user's login shell: `$SHELL`, else the password database.
pub fn login_shell() -> Option<PathBuf> {
    if let Some(shell) = std::env::var_os("SHELL").filter(|s| !s.is_empty()) {
        return Some(PathBuf::from(shell));
    }
    #[cfg(unix)]
    {
        // SAFETY: getpwuid returns a pointer into static storage or null; we copy immediately.
        unsafe {
            let entry = libc::getpwuid(libc::geteuid());
            if !entry.is_null() && !(*entry).pw_shell.is_null() {
                let shell = std::ffi::CStr::from_ptr((*entry).pw_shell);
                if !shell.to_bytes().is_empty() {
                    use std::os::unix::ffi::OsStrExt;
                    return Some(PathBuf::from(std::ffi::OsStr::from_bytes(shell.to_bytes())));
                }
            }
        }
    }
    None
}

/// What a fresh login shell resolves.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Probe {
    Resolved {
        nexus: Option<PathBuf>,
        node: Option<PathBuf>,
    },
    Inconclusive(String),
}

/// Start `shell` as a new interactive login shell with only a login-like environment, as SSH or a
/// new terminal would, and ask it where `nexus` and `node` are.
pub async fn probe_login_shell(shell: &Path, home: &Path) -> Probe {
    let mut command = tokio::process::Command::new(shell);
    command
        .args(["-l", "-i", "-c", "command -v nexus; command -v node"])
        .env_clear()
        .env("HOME", home)
        .env("SHELL", shell)
        .env("TERM", "dumb")
        .current_dir(home)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true);
    for key in ["USER", "LOGNAME", "LANG", "LC_ALL", "TMPDIR"] {
        if let Some(value) = std::env::var_os(key) {
            command.env(key, value);
        }
    }
    match tokio::time::timeout(PROBE_TIMEOUT, command.output()).await {
        Err(_) => Probe::Inconclusive(format!(
            "{} did not finish within {}s",
            shell.display(),
            PROBE_TIMEOUT.as_secs()
        )),
        Ok(Err(error)) => {
            Probe::Inconclusive(format!("could not start {}: {error}", shell.display()))
        }
        Ok(Ok(output)) => parse_probe(&String::from_utf8_lossy(&output.stdout)),
    }
}

/// Profiles may print banners; only absolute paths ending in the names asked for count.
pub fn parse_probe(stdout: &str) -> Probe {
    let found = |name: &str| {
        stdout
            .lines()
            .map(str::trim)
            .filter(|line| line.starts_with('/'))
            .map(PathBuf::from)
            .find(|path| path.file_name().is_some_and(|file| file == name))
    };
    Probe::Resolved {
        nexus: found("nexus"),
        node: found("node"),
    }
}

/// Append `line` unless already present. Refuses symlinks, hard links, other owners, group- or
/// world-writable files and oversized files. Returns whether the file changed.
pub fn append_line(path: &Path, line: &str) -> io::Result<bool> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, OpenOptionsExt};

        let refuse = |why: &str| {
            Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!("left {} unchanged: {why}", path.display()),
            ))
        };
        let mut file = OpenOptions::new()
            .read(true)
            .append(true)
            .create(true)
            .mode(0o644)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(path)
            .map_err(|error| {
                if error.raw_os_error() == Some(libc::ELOOP) {
                    io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        format!("left {} unchanged: it is a symlink", path.display()),
                    )
                } else {
                    error
                }
            })?;
        let meta = file.metadata()?;
        // SAFETY: geteuid has no preconditions.
        let uid = unsafe { libc::geteuid() };
        if !meta.is_file() {
            return refuse("not a regular file");
        }
        if meta.uid() != uid {
            return refuse("owned by another account");
        }
        if meta.nlink() != 1 {
            return refuse("it has other hard links");
        }
        if meta.mode() & 0o022 != 0 {
            return refuse("it is group- or world-writable");
        }
        if meta.len() > MAX_PROFILE_BYTES {
            return refuse("it is larger than 1 MiB");
        }
        let mut content = String::new();
        file.read_to_string(&mut content)?;
        if content.lines().any(|existing| existing == line) {
            return Ok(false);
        }
        file.write_all(format!("\n{line}\n").as_bytes())?;
        file.sync_all()?;
        Ok(true)
    }
    #[cfg(not(unix))]
    {
        let _ = (path, line);
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "shell profiles are not edited on this platform",
        ))
    }
}

/// What a fresh login shell is missing and how to fix it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LoginPathCheck {
    pub shell: PathBuf,
    pub kind: ShellKind,
    pub command_dir: PathBuf,
    pub nexus: Option<PathBuf>,
    pub node_missing: bool,
    pub profiles: Vec<PathBuf>,
    pub line: Option<String>,
}

impl LoginPathCheck {
    pub fn ok(&self) -> bool {
        self.nexus.is_some() && !self.node_missing
    }

    /// One-line doctor finding, or `None` when a fresh login shell works.
    pub fn finding(&self, home: &Path) -> Option<String> {
        if self.ok() {
            return None;
        }
        let missing = match (self.nexus.is_none(), self.node_missing) {
            (true, true) => "`nexus` or `node`",
            (true, false) => "`nexus`",
            _ => "`node` (needed by the npm `nexus` launcher)",
        };
        let fix = match (&self.line, self.kind) {
            (_, ShellKind::Fish) => format!("run: {}", fish_command(&self.command_dir)),
            (Some(line), _) => format!(
                "add to {}: {line}",
                self.profiles
                    .iter()
                    .map(|p| display_home(p, home))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            (None, _) => format!(
                "add {} to PATH in your shell profile",
                self.command_dir.display()
            ),
        };
        Some(format!(
            "a new {} login shell does not resolve {missing}; {fix}",
            self.shell.display()
        ))
    }
}

fn display_home(path: &Path, home: &Path) -> String {
    match path.strip_prefix(home) {
        Ok(rest) => format!("~/{}", rest.display()),
        Err(_) => path.display().to_string(),
    }
}

/// Evaluate a probe against the install's command directory.
pub fn evaluate(
    shell: &Path,
    home: &Path,
    command_dir: &Path,
    node_dir: Option<&Path>,
    nexus: Option<PathBuf>,
    node: Option<PathBuf>,
) -> LoginPathCheck {
    let kind = ShellKind::of(shell);
    // Only the npm launcher needs node; it is recorded only for npm installs.
    let node_missing = node_dir.is_some() && node.is_none();
    LoginPathCheck {
        shell: shell.to_path_buf(),
        kind,
        command_dir: command_dir.to_path_buf(),
        nexus,
        node_missing,
        profiles: profile_files(kind, home),
        line: path_line(command_dir, node_dir),
    }
}

/// Run the full check for this user and install. `Err` carries an inconclusive reason.
pub async fn check(home: &Path) -> Result<LoginPathCheck, String> {
    let shell = login_shell().ok_or("no login shell is configured for this user")?;
    let dir = command_dir().ok_or("cannot determine the nexus command directory")?;
    match probe_login_shell(&shell, home).await {
        Probe::Inconclusive(reason) => Err(reason),
        Probe::Resolved { nexus, node } => Ok(evaluate(
            &shell,
            home,
            &dir,
            node_dir().as_deref(),
            nexus,
            node,
        )),
    }
}

/// `PATH` from a daemon systemd unit (`Environment="PATH=..."`).
pub fn systemd_unit_path(unit: &str) -> Option<String> {
    unit.lines().find_map(|line| {
        let value = line.trim().strip_prefix("Environment=")?;
        let value = value.strip_prefix('"').and_then(|v| v.strip_suffix('"'));
        let value = value?.strip_prefix("PATH=")?;
        Some(
            value
                .replace("%%", "%")
                .replace("\\\"", "\"")
                .replace("\\\\", "\\"),
        )
    })
}

/// `PATH` from a launchd plist's EnvironmentVariables.
pub fn launchd_plist_path(plist: &str) -> Option<String> {
    let after = plist.split("<key>PATH</key>").nth(1)?;
    let value = after.trim_start().strip_prefix("<string>")?;
    let value = &value[..value.find("</string>")?];
    Some(
        value
            .replace("&lt;", "<")
            .replace("&gt;", ">")
            .replace("&quot;", "\"")
            .replace("&apos;", "'")
            .replace("&amp;", "&"),
    )
}

/// Findings for the service's PATH: harnesses it launches call `nexus`, and npm tools need `node`.
pub fn service_path_findings(
    definition: &Path,
    path: Option<&str>,
    needs_node: bool,
) -> Vec<String> {
    let Some(path) = path else {
        return vec![format!(
            "daemon service {} sets no PATH; reinstall it with `nexus daemon install` from a terminal where `nexus` works",
            definition.display()
        )];
    };
    let mut wanted = vec!["nexus"];
    if needs_node {
        wanted.push("node");
    }
    wanted
        .into_iter()
        .filter(|bin| {
            !std::env::split_paths(path).any(|dir| is_executable(&dir.join(bin)))
        })
        .map(|bin| {
            format!(
                "daemon service PATH in {} does not resolve `{bin}`; rerun `nexus daemon install` from a terminal where `{bin}` works",
                definition.display()
            )
        })
        .collect()
}

/// A regular file the service could execute (following symlinks, as `execvp` does). The daemon
/// is a per-user service (systemd `--user` unit or LaunchAgent), so it runs as this user: ask
/// the kernel whether the effective user may execute the file, without running it. A mode
/// check alone would accept, say, an owned 0641 file whose only execute bit is for others.
fn is_executable(path: &Path) -> bool {
    let Ok(meta) = fs::metadata(path) else {
        return false;
    };
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        let Ok(c_path) = std::ffi::CString::new(path.as_os_str().as_bytes()) else {
            return false;
        };
        // SAFETY: `c_path` is a valid NUL-terminated string that outlives the call.
        let allowed = unsafe {
            libc::faccessat(
                libc::AT_FDCWD,
                c_path.as_ptr(),
                libc::X_OK,
                libc::AT_EACCESS,
            )
        } == 0;
        meta.is_file() && allowed
    }
    #[cfg(not(unix))]
    {
        meta.is_file()
    }
}

/// The user's home directory for login shells and profiles: `$HOME`, else the password
/// database. Never `NEXUS_HOME`, which only holds Nexus state.
pub fn user_home() -> Option<PathBuf> {
    if let Some(home) = std::env::var_os("HOME").filter(|h| !h.is_empty()) {
        return Some(PathBuf::from(home));
    }
    #[cfg(unix)]
    {
        // SAFETY: getpwuid returns a pointer into static storage or null; we copy immediately.
        unsafe {
            let entry = libc::getpwuid(libc::geteuid());
            if !entry.is_null() && !(*entry).pw_dir.is_null() {
                use std::os::unix::ffi::OsStrExt;
                let dir = std::ffi::CStr::from_ptr((*entry).pw_dir);
                if !dir.to_bytes().is_empty() {
                    return Some(PathBuf::from(std::ffi::OsStr::from_bytes(dir.to_bytes())));
                }
            }
        }
    }
    None
}

/// First-run offer: once per command directory, on an interactive operator terminal only.
/// `nexus_home` stores the decision; the probe and any profile edit use the user's home.
pub async fn maybe_offer(nexus_home: &Path, args: &[String]) -> Result<(), String> {
    let terminal =
        io::stdin().is_terminal() && io::stdout().is_terminal() && io::stderr().is_terminal();
    if !cfg!(unix) || !offer_allowed(args, terminal, crate::first_run::setup_disabled()) {
        return Ok(());
    }
    if crate::daemon::lifecycle::ensure_operator_supervision().is_err() {
        return Ok(());
    }
    let (Some(dir), Some(home)) = (command_dir(), user_home()) else {
        return Ok(());
    };
    if remembered(nexus_home, &dir) {
        return Ok(());
    }
    let outcome = match check(&home).await {
        // Not recorded: an inconclusive probe is retried on the next interactive command.
        Err(_) => return Ok(()),
        Ok(check) if check.ok() => "ok",
        Ok(check) => offer(&home, &check)?,
    };
    remember(nexus_home, &dir, outcome).map_err(|e| format!("record PATH check: {e}"))
}

/// Pure gate for the first-run offer.
pub fn offer_allowed(args: &[String], terminal: bool, disabled: bool) -> bool {
    terminal
        && !disabled
        && !args.iter().any(|arg| {
            matches!(
                arg.as_str(),
                "--help" | "-h" | "--version" | "-V" | "--json" | "--quiet" | "-q" | "help"
            )
        })
        && !matches!(
            args.first().map(String::as_str),
            Some("daemon" | "update" | "mcp" | "mcp-proxy")
        )
}

fn offer(home: &Path, check: &LoginPathCheck) -> Result<&'static str, String> {
    eprintln!(
        "Nexus: a new {} login shell (for example a new SSH session) cannot find {}.",
        check.shell.display(),
        if check.nexus.is_none() {
            "`nexus`"
        } else {
            "`node`, which the npm `nexus` launcher needs"
        }
    );
    eprintln!("  Command directory: {}", check.command_dir.display());
    let Some(line) = check
        .line
        .as_deref()
        .filter(|_| check.kind != ShellKind::Fish)
    else {
        if check.kind == ShellKind::Fish {
            eprintln!("  Run: {}", fish_command(&check.command_dir));
        } else {
            eprintln!("  Add that directory to PATH in your shell profile.");
        }
        return Ok("manual");
    };
    let names = check
        .profiles
        .iter()
        .map(|p| display_home(p, home))
        .collect::<Vec<_>>()
        .join(" and ");
    eprintln!("  Line for {names}:");
    eprintln!("    {line}");
    eprint!("Add this line to {names} now? [y/N] ");
    io::stderr().flush().map_err(|e| e.to_string())?;
    let mut answer = String::new();
    if io::stdin()
        .read_line(&mut answer)
        .map_err(|e| e.to_string())?
        == 0
    {
        return Ok("declined");
    }
    if !matches!(answer.trim().to_ascii_lowercase().as_str(), "y" | "yes") {
        eprintln!(
            "Left your profiles unchanged. `nexus daemon doctor` reports this until it is fixed."
        );
        return Ok("declined");
    }
    let mut failed = false;
    for profile in &check.profiles {
        match append_line(profile, line) {
            Ok(true) => eprintln!("Added to {}.", display_home(profile, home)),
            Ok(false) => eprintln!("{} already has it.", display_home(profile, home)),
            Err(error) => {
                failed = true;
                eprintln!("{error}");
            }
        }
    }
    if failed {
        eprintln!("Add the line above by hand to the profiles left unchanged.");
        return Ok("partial");
    }
    eprintln!("Open a new terminal or SSH session to use it.");
    Ok("added")
}

const MAX_STATE_BYTES: u64 = 64 * 1024;

/// Decisions keyed by command directory, so checking B never forgets A.
fn read_decisions(nexus_home: &Path) -> serde_json::Map<String, serde_json::Value> {
    let Ok(file) = fs::File::open(nexus_home.join(STATE_FILE)) else {
        return serde_json::Map::new();
    };
    let mut bytes = Vec::new();
    if file
        .take(MAX_STATE_BYTES + 1)
        .read_to_end(&mut bytes)
        .is_err()
        || bytes.len() as u64 > MAX_STATE_BYTES
    {
        return serde_json::Map::new();
    }
    match serde_json::from_slice::<serde_json::Value>(&bytes) {
        Ok(serde_json::Value::Object(mut value)) if value.get("version") == Some(&2.into()) => {
            match value.remove("decisions") {
                Some(serde_json::Value::Object(decisions)) => decisions,
                _ => serde_json::Map::new(),
            }
        }
        _ => serde_json::Map::new(),
    }
}

/// Whether a decision for `dir` is stored.
pub fn remembered(nexus_home: &Path, dir: &Path) -> bool {
    read_decisions(nexus_home).contains_key(dir.to_string_lossy().as_ref())
}

/// Store the outcome for `dir`, keeping every other directory's decision.
pub fn remember(nexus_home: &Path, dir: &Path, outcome: &str) -> io::Result<()> {
    fs::create_dir_all(nexus_home)?;
    let mut decisions = read_decisions(nexus_home);
    decisions.insert(dir.to_string_lossy().into_owned(), outcome.into());
    let body = serde_json::json!({ "version": 2, "decisions": decisions });
    let tmp = nexus_home.join(format!("{STATE_FILE}.{}.tmp", std::process::id()));
    let result = (|| {
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(&tmp)?;
        writeln!(file, "{body}")?;
        file.sync_all()?;
        fs::rename(&tmp, nexus_home.join(STATE_FILE))
    })();
    if result.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    result
}
