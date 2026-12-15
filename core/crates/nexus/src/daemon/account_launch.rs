//! Neutral per-agent launch account resolution & pre-launch verification (T-1310 §6 & §7 Seam 2).
//!
//! Implements the two-branch launch rule:
//! 1. Stock Nexus (no enabled `accounts.provider` plugin AND no `account_bindings` row for
//!    `(agent_id, harness)`): launches normally with host env.
//! 2. Active enforcement (an `accounts.provider` plugin is enabled OR an `account_bindings` row
//!    exists): fails closed on missing/unhealthy status, validates & applies allowlisted env
//!    overrides (preserving `GIT_CONFIG_GLOBAL` and `SSH_AUTH_SOCK` on isolated `HOME`), scrubs
//!    ambient API keys, and verifies the attached account's expected handle via bounded vendor CLI.

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use nexus_common::NexusError;
use nexus_store::repos::{
    canonical_harness_name, validate_account_env_rules, AccountBindingStatus, AccountBindings,
    AccountProfileMode,
};
use nexus_store::Store;
use tokio::io::AsyncReadExt;
use tokio::process::Command;

use crate::cli::plugin_registry::{
    get_plugin, has_enabled_accounts_provider, PluginState, PLUGIN_REGISTRY_FILENAME,
};

/// Ambient subscription-incompatible API key env vars scrubbed on subscription account launches.
pub const AMBIENT_API_KEY_SCRUBS: &[&str] = &[
    "ANTHROPIC_API_KEY",
    "OPENAI_API_KEY",
    "GEMINI_API_KEY",
    "GOOGLE_API_KEY",
    "GOOGLE_GENAI_USE_VERTEXAI",
];

/// Launch-time account projection resolved from `account_bindings`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ResolvedLaunchAccount {
    pub account_ref: Option<String>,
    pub expected_handle: Option<String>,
    pub env_overrides: Vec<(String, String)>,
    pub env_unset: Vec<String>,
}

/// Resolve the launch-time account binding for `(agent_id, harness)`.
pub async fn resolve_launch_account_binding(
    store: &Store,
    nexus_home: &Path,
    agent_id: &str,
    harness: &str,
) -> Result<ResolvedLaunchAccount, NexusError> {
    let Ok(canonical_harness) = canonical_harness_name(harness) else {
        // Harnesses outside the 5 supported subscription harnesses (e.g. "other", "pi") pass through.
        return Ok(ResolvedLaunchAccount::default());
    };

    let binding = AccountBindings::new(store)
        .get_one(agent_id, canonical_harness)
        .await?;
    let provider_enabled = has_enabled_accounts_provider(nexus_home);

    // Branch 1: Stock Nexus without any accounts.provider plugin and no binding row.
    let Some(row) = binding else {
        if !provider_enabled {
            return Ok(ResolvedLaunchAccount::default());
        }
        tracing::warn!(
            target: nexus_common::STRUCTURED_EVENT_TARGET,
            event = "agent.launch.account_selected",
            outcome = "fail",
            agent_id = agent_id,
            harness = canonical_harness,
            "agent has no attached account while accounts provider is enabled"
        );
        return Err(NexusError::Invalid(format!(
            "agent '{agent_id}' has no attached {canonical_harness} account; run 'nexus identities attach-account {agent_id} <account>' or 'nexus accounts onboard'"
        )));
    };

    // Reconcile against live plugin registry on disk so offline `nexus plugins disable` /
    // `nexus plugins remove` (when the daemon was stopped) never fail open or block stock launches.
    let reg_path = nexus_home.join("plugins").join(PLUGIN_REGISTRY_FILENAME);
    if reg_path.exists() {
        match get_plugin(nexus_home, &row.provider_id) {
            Ok(Some(rec)) if rec.state != PluginState::Enabled => {
                return Err(NexusError::Invalid(format!(
                    "accounts provider '{}' is disabled for agent '{agent_id}'; run 'nexus plugins enable {}'",
                    row.provider_id, row.provider_id
                )));
            }
            Ok(None) if !provider_enabled => {
                let _ = AccountBindings::new(store)
                    .clear_provider(&row.provider_id)
                    .await;
                return Ok(ResolvedLaunchAccount::default());
            }
            Ok(None) => {
                return Err(NexusError::Invalid(format!(
                    "accounts provider '{}' was removed for agent '{agent_id}'; attach an active account with 'nexus identities attach-account {agent_id} <account> --replace'",
                    row.provider_id
                )));
            }
            Ok(Some(_)) => {}
            Err(err) => {
                return Err(NexusError::Invalid(format!(
                    "cannot verify accounts provider '{}' state for agent '{agent_id}': {}",
                    row.provider_id, err.message
                )));
            }
        }
    }

    // Branch 2: Active enforcement — fail closed on any non-active status.
    match row.status {
        AccountBindingStatus::Active => {}
        AccountBindingStatus::PendingSignin => {
            return Err(NexusError::Invalid(format!(
                "attached {canonical_harness} account '{}' for agent '{agent_id}' is pending_signin; run 'nexus accounts signin {}'",
                row.account_id, row.account_id
            )));
        }
        AccountBindingStatus::Disabled => {
            return Err(NexusError::Invalid(format!(
                "attached {canonical_harness} account '{}' for agent '{agent_id}' is disabled; run 'nexus accounts resume {}'",
                row.account_id, row.account_id
            )));
        }
        AccountBindingStatus::Archived => {
            return Err(NexusError::Invalid(format!(
                "attached {canonical_harness} account '{}' for agent '{agent_id}' is archived; attach an active account with 'nexus identities attach-account {agent_id} <account> --replace'",
                row.account_id
            )));
        }
        AccountBindingStatus::MissingLocal => {
            return Err(NexusError::Invalid(format!(
                "attached {canonical_harness} account '{}' for agent '{agent_id}' is missing_local on this host; sync and sign in or run 'nexus identities attach-account {agent_id} <account> --replace'",
                row.account_id
            )));
        }
        AccountBindingStatus::ProviderDisabled => {
            return Err(NexusError::Invalid(format!(
                "accounts provider '{}' is disabled for agent '{agent_id}'; run 'nexus plugins enable {}'",
                row.provider_id, row.provider_id
            )));
        }
    }

    // Re-validate env rules at launch time so tampered DB rows cannot escape $NEXUS_HOME/.
    let (clean_overrides, mut clean_unset) = validate_account_env_rules(
        row.profile_mode,
        &row.env_overrides,
        &row.env_unset,
        nexus_home,
    )?;

    for api_key in AMBIENT_API_KEY_SCRUBS {
        if !clean_unset.iter().any(|k| k == api_key) {
            clean_unset.push((*api_key).to_string());
        }
    }

    let mut env_overrides: Vec<(String, String)> = clean_overrides.into_iter().collect();

    // Isolated `agy` HOME preservation (§6 & §7 Seam 2): when overriding HOME, preserve
    // GIT_CONFIG_GLOBAL (falling back to <original_HOME>/.gitconfig if present) and SSH_AUTH_SOCK.
    if row.profile_mode == AccountProfileMode::Isolated
        && env_overrides.iter().any(|(k, _)| k == "HOME")
    {
        preserve_host_git_and_ssh_env(&mut env_overrides);
    }

    let env_keys: Vec<&str> = env_overrides.iter().map(|(k, _)| k.as_str()).collect();
    tracing::info!(
        target: nexus_common::STRUCTURED_EVENT_TARGET,
        event = "agent.launch.account_selected",
        outcome = "ok",
        agent_id = agent_id,
        harness = canonical_harness,
        account_ref = %row.account_id,
        provider_id = %row.provider_id,
        expected_handle = row.expected_handle.as_deref().unwrap_or(""),
        env_override_keys = ?env_keys,
        "resolved launch account binding for harness"
    );

    Ok(ResolvedLaunchAccount {
        account_ref: Some(row.account_id),
        expected_handle: row.expected_handle,
        env_overrides,
        env_unset: clean_unset,
    })
}

fn preserve_host_git_and_ssh_env(env_overrides: &mut Vec<(String, String)>) {
    if !env_overrides.iter().any(|(k, _)| k == "GIT_CONFIG_GLOBAL") {
        if let Ok(existing) = std::env::var("GIT_CONFIG_GLOBAL") {
            if !existing.trim().is_empty() {
                env_overrides.push(("GIT_CONFIG_GLOBAL".into(), existing));
            }
        } else if let Ok(orig_home) = std::env::var("HOME") {
            let candidate = PathBuf::from(&orig_home).join(".gitconfig");
            if candidate.is_file() {
                env_overrides.push((
                    "GIT_CONFIG_GLOBAL".into(),
                    candidate.to_string_lossy().into_owned(),
                ));
            }
        }
    }
    if !env_overrides.iter().any(|(k, _)| k == "SSH_AUTH_SOCK") {
        if let Ok(sock) = std::env::var("SSH_AUTH_SOCK") {
            if !sock.trim().is_empty() {
                env_overrides.push(("SSH_AUTH_SOCK".into(), sock));
            }
        }
    }
}

/// Apply resolved account env overrides & unsets onto a harness launch env list.
/// Ambient/prior keys in `env` that conflict with `env_overrides` or `env_unset` are replaced.
pub fn apply_resolved_account_env(
    env: &mut Vec<(String, String)>,
    env_remove: &mut Vec<String>,
    resolved: &ResolvedLaunchAccount,
) {
    for key in &resolved.env_unset {
        env.retain(|(k, _)| k != key);
        if !env_remove.iter().any(|k| k == key) {
            env_remove.push(key.clone());
        }
    }
    for (key, value) in &resolved.env_overrides {
        env.retain(|(k, _)| k != key);
        env_remove.retain(|k| k != key);
        env.push((key.clone(), value.clone()));
    }
}

/// Bounded, scrubbed pre-launch account verification for supported harnesses.
pub async fn verify_harness_account_prelaunch(
    harness: &str,
    program: &str,
    cwd: Option<&Path>,
    env: &[(String, String)],
    remove: &[String],
    expected_handle: Option<&str>,
) -> Result<(), String> {
    let Some(raw_expected) = expected_handle else {
        return Ok(());
    };
    let canonical = canonical_harness_name(harness).map_err(|e| e.to_string())?;
    if canonical == "antigravity" {
        return nexus_harness_antigravity::check_account(
            program,
            cwd,
            env,
            remove,
            Some(raw_expected),
        )
        .await;
    }
    let expected = raw_expected.trim();
    if expected.is_empty() {
        return Err(format!("{canonical} expected account must not be empty"));
    }

    let status_args: &[&str] = match canonical {
        "claude" => &["auth", "status"],
        "codex" => &["login", "status"],
        "opencode" => &["auth", "status"],
        "hermes" => &["status"],
        _ => return Ok(()),
    };

    let unknown = || {
        format!("{canonical} status probe could not confirm {expected}: sign in as {expected}")
    };
    let mut cmd = Command::new(program);
    cmd.args(status_args)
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
    for key in AMBIENT_API_KEY_SCRUBS {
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

    let mut child = cmd.spawn().map_err(|_| unknown())?;
    let mut stdout = child.stdout.take().ok_or_else(unknown)?.take(4097);
    let mut stderr = child.stderr.take().ok_or_else(unknown)?.take(4097);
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
            return Err(unknown());
        }
    }
    let combined = format!(
        "{}\n{}",
        String::from_utf8_lossy(&out),
        String::from_utf8_lossy(&err)
    );
    if !combined.to_ascii_lowercase().contains(&expected.to_ascii_lowercase()) {
        return Err(format!(
            "{canonical} is not signed in as {expected}: sign in as {expected}"
        ));
    }
    Ok(())
}

/// Best-effort lookup of the active `account_ref` for `(agent_id, harness)` for proxy/telemetry tagging.
pub async fn lookup_account_ref(store: &Store, agent_id: &str, harness: &str) -> Option<String> {
    let canonical = canonical_harness_name(harness).ok()?;
    AccountBindings::new(store)
        .get_one(agent_id, canonical)
        .await
        .ok()
        .flatten()
        .map(|row| row.account_id)
}
