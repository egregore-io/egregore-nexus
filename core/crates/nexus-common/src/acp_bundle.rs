//! Match the installed runtime's ACP bridge to the user's CLI. Never search
//! a project directory, download a bridge, or switch CLI after a failed probe.
use std::{
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};

use semver::Version;
use serde::Deserialize;
use tokio::{io::AsyncReadExt, process::Command};

pub const MANIFEST: &str = include_str!("acp-manifest.json");

#[derive(Deserialize)]
struct Rule {
    min: Option<String>,
    before: Option<String>,
    bridge: Option<String>,
}

fn rule(harness: &str) -> Result<Rule, String> {
    serde_json::from_str::<std::collections::HashMap<String, Rule>>(MANIFEST)
        .expect("checked-in ACP manifest")
        .remove(harness)
        .ok_or_else(|| format!("no ACP compatibility information for {harness}"))
}

// The platform and desktop layout is <runtime>/bin/nexus. The npm facade's
// compatibility copy lives beside acp/ under native/<target>/ instead.
fn root() -> Result<Option<PathBuf>, String> {
    let exe = std::env::current_exe()
        .and_then(|p| p.canonicalize())
        .map_err(|e| e.to_string())?;
    let bin = exe.parent().ok_or("missing runtime directory")?;
    let base = if bin.ends_with("bin") {
        bin.parent()
    } else if bin.parent().is_some_and(|p| p.ends_with("native")) {
        Some(bin)
    } else {
        None
    };
    let Some(dir) = base.map(|p| p.join("acp")) else {
        return Ok(None);
    };
    if !dir.try_exists().map_err(|e| e.to_string())? {
        return Ok(None);
    }
    let path = dir.join("manifest.json");
    let contents = std::fs::read_to_string(&path)
        .map_err(|e| format!("cannot read {}: {e}", path.display()))?;
    if contents.replace("\r\n", "\n") != MANIFEST.replace("\r\n", "\n") {
        return Err(format!(
            "{} does not match the running Nexus binary; reinstall this runtime",
            path.display()
        ));
    }
    Ok(Some(dir))
}

/// Only called after a configured bridge and the user's PATH have been considered.
pub fn bridge(harness: &str) -> Result<Option<PathBuf>, String> {
    let Some(dir) = root()? else { return Ok(None) };
    let name = rule(harness)?
        .bridge
        .ok_or("native ACP has no external bridge")?;
    let program = dir.join("bin").join(format!("{name}.mjs"));
    if !program.is_file() {
        return Err(format!(
            "missing bundled {name}: {}; reinstall this runtime",
            program.display()
        ));
    }
    Ok(Some(program))
}

/// Only accept a version line, not a semver in a warning or dependency banner.
pub fn validate_version(harness: &str, output: &str) -> Result<(), String> {
    let range = rule(harness)?;
    let mut candidates = output.lines().filter_map(|line| {
        let mut words = line.split_whitespace().peekable();
        if words.peek()?.eq_ignore_ascii_case(harness)
            || words
                .peek()?
                .eq_ignore_ascii_case(&format!("{harness}-cli"))
        {
            words.next();
            if words
                .peek()
                .is_some_and(|s| s.eq_ignore_ascii_case("agent"))
            {
                words.next();
            }
        }
        let text = words.next()?;
        Version::parse(text.strip_prefix('v').unwrap_or(text)).ok()
    });
    let version = candidates.next();
    let single_version = candidates.next().is_none();
    match (range.min.as_deref(), range.before.as_deref()) {
        (Some(min_raw), Some(before_raw)) => {
            let min = Version::parse(min_raw).expect("valid ACP minimum");
            let before = Version::parse(before_raw).expect("valid ACP upper bound");
            if version
                .as_ref()
                .is_some_and(|v| v.pre.is_empty() && v >= &min && v < &before)
                && single_version
            {
                return Ok(());
            }
            let observed = version.map_or_else(|| "unknown".into(), |v| v.to_string());
            Err(format!("{harness} CLI version {observed} is not supported by this runtime; expected a stable version >={min} and <{before}. Select a compatible installed CLI or provide your own ACP adapter."))
        }
        _ => {
            if version.is_some() && single_version {
                return Ok(());
            }
            let observed = version.map_or_else(|| "unknown".into(), |v| v.to_string());
            Err(format!(
                "cannot parse reported {harness} CLI version ({observed})"
            ))
        }
    }
}

// A wrapper may return before a descendant closes its pipes. Keep the group
// alive in the guard until *both* the wait and the pipe reads have finished.
#[cfg(unix)]
struct ProbeGroup(Option<u32>);

#[cfg(unix)]
impl Drop for ProbeGroup {
    fn drop(&mut self) {
        if let Some(pid) = self.0 {
            // SAFETY: the child leads a new process group. Cancellation and
            // timeout must not leave its helper processes behind.
            unsafe {
                libc::kill(-(pid as i32), libc::SIGKILL);
            }
        }
    }
}

/// Timeout for `<harness> --version` compatibility checks before ACP launch.
/// Cold starts on Windows (such as first-run AV scans of large CLI binaries)
/// can exceed 5 seconds.
pub const VERSION_CHECK_TIMEOUT: Duration = Duration::from_secs(20);

/// Probe with the same cwd, executable and scrubbed environment used at spawn.
/// Source checkouts without a runtime bundle do not impose its version policy.
pub async fn check_native(harness: &str, cmd: Command) -> Result<(), String> {
    if root()?.is_none() {
        return Ok(());
    }
    check_native_command_with_timeout(harness, cmd, VERSION_CHECK_TIMEOUT).await
}

/// Run a `<harness> --version` probe with an explicit timeout.
///
/// Spawn failures and out-of-range versions still fail closed, while a probe
/// timeout is treated as "binary found, version not known yet" so slow cold
/// starts (e.g., Windows Defender first-scan) do not block launch.
pub async fn check_native_command_with_timeout(
    harness: &str,
    mut cmd: Command,
    timeout: Duration,
) -> Result<(), String> {
    cmd.arg("--version")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    #[cfg(unix)]
    cmd.process_group(0);
    let mut child = cmd
        .spawn()
        .map_err(|e| format!("cannot check {harness} CLI version: {e}"))?;
    #[cfg(unix)]
    let mut group = ProbeGroup(child.id());
    let mut stdout = child.stdout.take().unwrap().take(8193);
    let mut stderr = child.stderr.take().unwrap().take(8193);
    let mut out = vec![];
    let mut err = vec![];
    let probe = tokio::time::timeout(timeout, async {
        tokio::try_join!(
            stdout.read_to_end(&mut out),
            stderr.read_to_end(&mut err),
            child.wait()
        )
    })
    .await;
    let Ok(result) = probe else {
        let _ = child.kill().await;
        tracing::warn!(
            harness,
            timeout_ms = timeout.as_millis() as u64,
            "CLI --version check timed out; binary found with unknown version, continuing"
        );
        return Ok(());
    };
    let (_, _, status) = result.map_err(|e| format!("cannot check {harness} CLI version: {e}"))?;
    if !status.success() || out.len() > 8192 || err.len() > 8192 {
        return Err(format!(
            "cannot determine installed {harness} CLI version (--version: {status})"
        ));
    }
    #[cfg(unix)]
    {
        group.0 = None;
    }
    let data = if out.iter().all(u8::is_ascii_whitespace) {
        err
    } else {
        out
    };
    validate_version(harness, &String::from_utf8_lossy(&data))
}

/// Identify the exact script selected from this executable's release tree.
pub fn selected(harness: &str, args: &[String]) -> Result<bool, String> {
    let [arg] = args else { return Ok(false) };
    if !arg.ends_with(".mjs") {
        return Ok(false);
    }
    Ok(bridge(harness)?.as_deref() == Some(Path::new(arg)))
}
