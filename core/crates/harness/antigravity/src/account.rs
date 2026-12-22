//! Per-agent Antigravity (`agy`) account verification. Never infer the active account from old
//! logs or a conversation id, and never read vendor login/token files.

use std::{path::Path, process::Stdio, time::Duration};
use tokio::{io::AsyncReadExt, process::Command};

// Only an unambiguous, printable email can go into a user-visible error.
fn email(value: &str) -> Option<&str> {
    let (user, domain) = value.split_once('@')?;
    (value.len() <= 254
        && !user.is_empty()
        && user
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._+-".contains(&b))
        && domain.contains('.')
        && domain.split('.').all(|label| {
            !label.is_empty()
                && label
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        }))
    .then_some(value)
}

fn status_email(output: &[u8]) -> Option<&str> {
    let status = std::str::from_utf8(output).ok()?.trim();
    let signed_in = status.strip_prefix("Signed in as ")?;
    let identity = signed_in.strip_suffix('.').unwrap_or(signed_in);
    // agy can append the provider in parentheses. Never accept a second assertion.
    let account = match identity.split_once(" (") {
        Some((account, provider)) => {
            let provider = provider.strip_suffix(')')?;
            if provider.is_empty() || provider.contains(['@', '(', ')', '\r', '\n']) {
                return None;
            }
            account
        }
        None => identity,
    };
    email(account)
}

/// Probe the active `agy` CLI sign-in handle under the given launch environment (T-1927).
///
/// Runs `agy login --status` bounded to 5s and 4 KiB output with `NEXUS_*` and ambient API-key
/// variables scrubbed. Returns `Some(email)` strictly from live CLI output, or `None` when
/// unsigned, unparseable, or unavailable. Never falls back to any configured/expected handle.
pub async fn probe_account_login(
    program: &str,
    cwd: Option<&Path>,
    env: &[(String, String)],
    remove: &[String],
) -> Option<String> {
    let mut cmd = Command::new(program);
    cmd.args(["login", "--status"])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    if let Some(dir) = cwd {
        cmd.current_dir(dir);
    }
    for (key, _) in std::env::vars_os() {
        if nexus_agent::adapter::engine::should_scrub_inherited_env(&key) {
            cmd.env_remove(key);
        }
    }
    for key in crate::STRIPPED_AMBIENT_API_KEYS {
        cmd.env_remove(key);
    }
    for key in remove {
        cmd.env_remove(key);
    }
    for (key, value) in env {
        if !key.starts_with("NEXUS_") {
            cmd.env(key, value);
        }
    }
    cmd.env("AGY_CLI_DISABLE_AUTO_UPDATE", "1");
    let mut child = cmd.spawn().ok()?;
    let mut stdout = child.stdout.take()?.take(4097);
    let mut stderr = child.stderr.take()?.take(4097);
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let probe = async {
        tokio::try_join!(
            stdout.read_to_end(&mut out),
            stderr.read_to_end(&mut err),
            child.wait()
        )
    };
    match tokio::time::timeout(Duration::from_secs(5), probe).await {
        Ok(Ok((0..=4096, 0..=4096, status))) if status.success() => {}
        _ => {
            let _ = child.kill().await;
            return None;
        }
    }
    match (out.is_empty(), err.is_empty()) {
        (false, true) => status_email(&out).map(str::to_string),
        (true, false) => status_email(&err).map(str::to_string),
        _ => None,
    }
}

/// Verify the active `agy` CLI sign-in matches the per-agent `expected_account` handle resolved
/// from neutral `account_bindings` (T-1310). Returns `Ok(())` without probing when no expected
/// account is configured.
///
/// The probe gets the resolved executable and account profile env (e.g. isolated `HOME`) with all
/// `NEXUS_*` and ambient API-key variables scrubbed, bounded to 5s and 4 KiB output.
pub async fn check_account(
    program: &str,
    cwd: Option<&Path>,
    env: &[(String, String)],
    remove: &[String],
    expected_account: Option<&str>,
) -> Result<(), String> {
    let Some(raw_expected) = expected_account else {
        return Ok(());
    };
    let expected = email(raw_expected.trim())
        .ok_or_else(|| "expected account must be a single email address".to_string())?;
    let unknown =
        || format!("agy login --status could not confirm {expected}: sign in as {expected}");
    let actual = probe_account_login(program, cwd, env, remove)
        .await
        .ok_or_else(unknown)?;
    if !actual.eq_ignore_ascii_case(expected) {
        return Err(format!(
            "agy is signed in as {actual}, expected {expected}: sign in as {expected}"
        ));
    }
    Ok(())
}
