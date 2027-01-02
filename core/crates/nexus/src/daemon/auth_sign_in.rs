//! Unified harness sign-in detection, Needs-you forwarding, and auto-clear (T-1712).
//!
//! Recognizes auth-required states across all supported harnesses (`claude`, `codex`, `agy`,
//! `opencode`, `hermes`; headed and headless) from proxy 401/auth errors, ACP auth-required
//! errors, harness stderr/screen notices, and account probe failures:
//! - Marks the session `Presence::NeedsSetup` (avoiding crash/retry loops).
//! - Extracts safe sign-in URLs (HTTPS only, rejecting raw credential/secret query params) and
//!   device codes when offered, otherwise supplies the exact per-harness sign-in command.
//! - Forwards a deduped Needs-you `action` item (`action_kind = "sign_in"`) via `lens-cli` (when
//!   available) and emits a structured `WsEvent::AgentUpdate` so desktop & phone see it.
//! - Automatically clears the Needs-you item and transitions `needs_setup -> online` once the
//!   account verifies or the session resumes authenticated traffic.

use std::collections::HashMap;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use nexus_contracts::ports::{EventSink, InjectError, PortResult};
use nexus_contracts::{AgentUpdateKind, SessionId, WsEvent};
use nexus_store::repos::Sessions;
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::daemon::AppState;

const FORWARD_TIMEOUT: Duration = Duration::from_secs(10);

/// Structured sign-in requirement detected for a harness/session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SignInRequirement {
    pub harness: String,
    pub session_id: SessionId,
    pub agent_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_name: Option<String>,
    pub account_ref: Option<String>,
    pub reason: String,
    pub sign_in_url: Option<String>,
    pub device_code: Option<String>,
    pub command: String,
    pub dedupe_key: String,
}

static ACTIVE_SIGN_IN: OnceLock<Mutex<HashMap<String, SignInRequirement>>> = OnceLock::new();

fn active_map() -> &'static Mutex<HashMap<String, SignInRequirement>> {
    ACTIVE_SIGN_IN.get_or_init(|| Mutex::new(HashMap::new()))
}

pub(crate) fn canonical_sign_in_harness(harness: &str) -> String {
    match harness.trim().to_ascii_lowercase().as_str() {
        "antigravity" | "google" | "google.cloudcode" => "agy".to_string(),
        "claude-code" | "anthropic" => "claude".to_string(),
        "openai" => "codex".to_string(),
        other => other.to_string(),
    }
}

fn canonical_harness(harness: &str) -> String {
    canonical_sign_in_harness(harness)
}

/// Canonical Lens sign-in deep-link URL for a harness/account when the upstream error or
/// harness output does not include an explicit vendor `https://` OAuth URL.
pub fn lens_account_sign_in_url(harness: &str, account_ref: Option<&str>) -> String {
    let h = canonical_sign_in_harness(harness);
    if let Some(acc) = account_ref.map(str::trim).filter(|s| !s.is_empty()) {
        format!("lens://settings/accounts?action=sign_in&harness={h}&accountId={acc}")
    } else {
        format!("lens://settings/accounts?action=sign_in&harness={h}")
    }
}

/// Validate that `url` matches Lens's exact internal account sign-in deep-link allowlist:
/// `lens://settings/accounts?action=sign_in&harness=<agy|claude|codex|opencode|hermes>&accountId=acc_<26-char ULID>`
/// with no extra query parameters, encoding, trailing slash, or fragment.
pub fn is_valid_lens_account_sign_in_url(url: &str) -> bool {
    let Some(rest) = url.strip_prefix("lens://settings/accounts?action=sign_in&harness=") else {
        return false;
    };
    let Some((harness, account_id)) = rest.split_once("&accountId=") else {
        return false;
    };
    if !matches!(harness, "agy" | "claude" | "codex" | "opencode" | "hermes") {
        return false;
    }
    let Some(ulid) = account_id.strip_prefix("acc_") else {
        return false;
    };
    let bytes = ulid.as_bytes();
    if bytes.len() != 26 || !(b'0'..=b'7').contains(&bytes[0]) {
        return false;
    }
    bytes.iter().all(|b| {
        matches!(
            b,
            b'0'..=b'9' | b'A'..=b'H' | b'J'..=b'K' | b'M'..=b'N' | b'P'..=b'T' | b'V'..=b'Z'
        )
    })
}

fn is_raw_account_id(value: &str) -> bool {
    value.trim().starts_with("acc_")
}

/// Canonical per-harness sign-in command (retained only for diagnostics; Lens sign-in cards
/// surface `sign_in_url` / `device_code` and never ask the operator to run a CLI command).
pub fn default_sign_in_command(harness: &str) -> &'static str {
    match harness.trim().to_ascii_lowercase().as_str() {
        "claude" | "claude-code" => "claude login",
        "codex" => "codex login",
        "agy" | "antigravity" => "agy login",
        "opencode" => "opencode auth login",
        "hermes" => "hermes login",
        "pi" => "pi login",
        _ => "nexus accounts login",
    }
}

/// Build the stable dedupe key used by Lens Needs-you (`T-1638`, aligned with T-1736) so all
/// sessions sharing `(harness, account_id)` map to a single account card
/// `sign-in:<harness>:<account_id>` instead of spamming duplicates.
pub fn sign_in_dedupe_key(harness: &str, account_ref: Option<&str>, session_id: &SessionId) -> String {
    let h = canonical_sign_in_harness(harness);
    let scope = account_ref
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(session_id.0.as_str());
    format!("sign-in:{h}:{scope}")
}

/// Extract a safe `https://` sign-in URL from harness output, refusing any URL that carries raw
/// credentials or secret query parameters (`access_token=`, `refresh_token=`, `api_key=`, etc.).
pub fn extract_safe_sign_in_url(text: &str) -> Option<String> {
    for token in text.split_whitespace() {
        let trimmed = token.trim_matches(|c: char| {
            matches!(
                c,
                '(' | ')' | '[' | ']' | '<' | '>' | '"' | '\'' | ',' | ';' | '.' | '│' | '┃' | '║'
            )
        });
        if !trimmed.starts_with("https://") || trimmed.len() <= "https://a.b".len() {
            continue;
        }
        if trimmed.len() > 2048 || trimmed.chars().any(|c| c.is_control()) {
            continue;
        }
        let lower = trimmed.to_ascii_lowercase();
        let forbidden = [
            "access_token=",
            "refresh_token=",
            "id_token=",
            "api_key=",
            "apikey=",
            "client_secret=",
            "password=",
            "secret=",
        ];
        if forbidden.iter().any(|pat| lower.contains(pat)) {
            continue;
        }
        return Some(trimmed.to_string());
    }
    None
}

/// Extract an OAuth device / user code (e.g. `ABCD-1234`, `WXYZ-9876`) from harness output.
pub fn extract_device_code(text: &str) -> Option<String> {
    let lower = text.to_ascii_lowercase();
    let has_code_context = [
        "code",
        "enter",
        "device",
        "verify",
        "activation",
        "one-time",
    ]
    .iter()
    .any(|kw| lower.contains(kw));
    if !has_code_context {
        return None;
    }
    for token in text.split_whitespace() {
        let cleaned = token.trim_matches(|c: char| {
            matches!(
                c,
                '(' | ')' | '[' | ']' | '<' | '>' | '"' | '\'' | ',' | ';' | '.' | ':' | '`'
            )
        });
        // Typical OAuth device codes: 4-5 uppercase alphanumerics, hyphen, 4-5 uppercase alphanumerics.
        if let Some((left, right)) = cleaned.split_once('-') {
            let valid_part = |p: &str| {
                (4..=5).contains(&p.len())
                    && p.bytes().all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
            };
            if valid_part(left) && valid_part(right) && !left.chars().all(|c| c.is_ascii_digit()) {
                return Some(cleaned.to_string());
            }
        }
    }
    None
}

/// Strict mid-session PTY screen detector for blocking sign-in / OAuth dialogs.
///
/// Unlike [`detect_sign_in_required`] (used on explicit HTTP 401 / structured auth errors /
/// confirmed setup screens), this runs when a headed terminal has no confirmed idle prompt — which
/// includes normal active streaming turns. It therefore refuses screens that resemble code, diffs,
/// or test/tool output, and requires BOTH a blocking interactive sign-in prompt cue AND structural
/// confirmation (a real extracted OAuth URL, device code, or interactive login menu cue).
pub fn detect_blocking_pty_sign_in_screen(
    harness: &str,
    session_id: &SessionId,
    agent_id: Option<&str>,
    account_ref: Option<&str>,
    screen_contents: &str,
) -> Option<SignInRequirement> {
    let lower = screen_contents.to_ascii_lowercase();

    // Reject frames that look like active code, diffs, compiler output, or test logs.
    const STREAMING_CODE_OR_DIFF_MARKERS: &[&str] = &[
        "diff --git ",
        "@@ -",
        "pub fn ",
        "fn detect_",
        "assert!(",
        "assert_eq!(",
        "test result:",
        "cargo test",
        "error[e",
        "traceback (most recent call last)",
        "+++ b/",
        "--- a/",
    ];
    if STREAMING_CODE_OR_DIFF_MARKERS
        .iter()
        .any(|marker| lower.contains(marker))
    {
        return None;
    }

    // Require an explicit interactive blocking-dialog cue (never bare substrings like
    // "login required", "authentication required", "unauthenticated", or "enter api key").
    const INTERACTIVE_MENU_CUES: &[&str] = &[
        "select login method",
        "claude account with subscription",
        "paste code here if prompted",
        "browser didn't open",
        "press enter to open",
        "waiting for authentication",
        "please run /login",
        "oauth token revoked",
        "oauth token has been revoked",
        "token has been revoked",
        "oauth token expired",
        "run /login",
    ];
    const URL_OR_CODE_DIALOG_CUES: &[&str] = &[
        "open this url in your browser",
        "enter this one-time code",
        "sign in with google",
        "authenticate with google",
        "sign in with chatgpt",
        "sign in to continue",
        "log in to continue",
    ];

    let has_menu_cue = INTERACTIVE_MENU_CUES
        .iter()
        .any(|cue| lower.contains(cue));
    let has_dialog_cue = URL_OR_CODE_DIALOG_CUES
        .iter()
        .any(|cue| lower.contains(cue));

    let extracted_url = extract_safe_sign_in_url(screen_contents);
    let device_code = extract_device_code(screen_contents);

    let confirmed_blocking_dialog =
        has_menu_cue || (has_dialog_cue && (extracted_url.is_some() || device_code.is_some()));
    if !confirmed_blocking_dialog {
        return None;
    }

    let sign_in_url =
        extracted_url.or_else(|| Some(lens_account_sign_in_url(harness, account_ref)));
    let dedupe_key = sign_in_dedupe_key(harness, account_ref, session_id);
    let reason = format_sign_in_reason(None, harness, account_ref);
    Some(SignInRequirement {
        harness: harness.to_string(),
        session_id: session_id.clone(),
        agent_id: agent_id.map(str::to_string),
        agent_name: None,
        account_ref: account_ref.map(str::to_string),
        sign_in_url,
        device_code,
        command: String::new(),
        reason,
        dedupe_key,
    })
}

/// Detect whether a harness output, ACP error, proxy HTTP status, or exit status indicates that
/// the harness needs the operator to sign in.
pub fn detect_sign_in_required(
    harness: &str,
    session_id: &SessionId,
    agent_id: Option<&str>,
    account_ref: Option<&str>,
    text: Option<&str>,
    http_status: Option<u16>,
    error_kind: Option<&str>,
) -> Option<SignInRequirement> {
    let is_http_auth = http_status == Some(401)
        || error_kind
            .map(|k| k.eq_ignore_ascii_case("auth"))
            .unwrap_or(false);
    let body = text.unwrap_or("");
    let lower = body.to_ascii_lowercase();

    let text_matches = [
        "please run /login",
        "oauth token revoked",
        "oauth token has been revoked",
        "token has been revoked",
        "run /login",
        "/login to",
        "please run `claude login`",
        "claude login",
        "codex login",
        "agy login",
        "opencode auth",
        "hermes login",
        "hermes setup",
        "pi login",
        "connect a provider",
        "select a provider",
        "select login method",
        "claude account with subscription",
        "browser didn't open",
        "paste code here if prompted",
        "open this url in your browser",
        "sign in with google",
        "authenticate with google",
        "waiting for authentication",
        "sign in with chatgpt",
        "enter this one-time code",
        "accounts.google.com/o/oauth2",
        "oauth2/v2/auth",
        "claude.ai/oauth/authorize",
        "console.anthropic.com/oauth/authorize",
        "auth.openai.com/oauth/authorize",
        "auth.openai.com/codex/device",
        "enter api key",
        "login required",
        "authentication required",
        "authentication_required",
        "authentication_error",
        "auth_required",
        "not logged in",
        "please sign in",
        "sign in to continue",
        "sign in with",
        "log in to continue",
        "session expired",
        "oauth token expired",
        "oauth token revoked",
        "oauth token has been revoked",
        "token revoked",
        "token has been revoked",
        "token was revoked",
        "access token revoked",
        "refresh token revoked",
        "refresh token expired",
        "refresh token invalid",
        "failed to refresh token",
        "invalid_grant",
        "invalid grant",
        "invalid_token",
        "invalid bearer token",
        "token expired",
        "re-authenticate",
        "unauthenticated",
        "invalid api key",
        "key has expired",
        "key expired",
        "account has no credit",
        "key is invalid",
        "auth_reason=expired",
        "auth_reason=no_credit",
        "auth_reason=invalid_key",
        "401 unauthorized",
        "http 401",
    ]
    .iter()
    .any(|pat| lower.contains(pat));

    if !is_http_auth && !text_matches {
        return None;
    }

    let sign_in_url = extract_safe_sign_in_url(body)
        .or_else(|| Some(lens_account_sign_in_url(harness, account_ref)));
    let device_code = extract_device_code(body);
    // T-1915: never ask the operator to run a terminal CLI command (`claude login`, etc.);
    // always surface the Lens sign-in URL (or vendor OAuth URL / device code).
    let command = String::new();
    let dedupe_key = sign_in_dedupe_key(harness, account_ref, session_id);
    let reason = nexus_agent::adapter::provider_limit::classify_clear_auth_reason(body)
        .and_then(|clear| {
            nexus_contracts::HarnessId::new(canonical_sign_in_harness(harness))
                .ok()
                .map(|hid| clear.user_message(&hid))
        })
        .unwrap_or_else(|| format_sign_in_reason(None, harness, account_ref));

    Some(SignInRequirement {
        harness: harness.to_string(),
        session_id: session_id.clone(),
        agent_id: agent_id.map(str::to_string),
        agent_name: None,
        account_ref: account_ref.map(str::to_string),
        reason,
        sign_in_url,
        device_code,
        command,
        dedupe_key,
    })
}

/// Format a concise human-readable sign-in reason.
///
/// Uses the human-friendly account label (`"<Label> (<harness>) needs sign-in"`) and never
/// surfaces a raw `acc_...` identifier in the reason text.
pub fn format_sign_in_reason(
    agent_name: Option<&str>,
    harness: &str,
    account_label: Option<&str>,
) -> String {
    let label = account_label
        .map(str::trim)
        .filter(|s| !s.is_empty() && !is_raw_account_id(s));
    let name = agent_name.map(str::trim).filter(|s| !s.is_empty());
    match (label, name) {
        (Some(l), _) => format!("{l} ({harness}) needs sign-in"),
        (None, Some(n)) => format!("{n} ({harness}) needs sign-in"),
        (None, None) => format!("{harness} account needs sign-in"),
    }
}

/// Build the `lens-cli attention request` argv for a sign-in requirement (never includes raw secrets).
pub fn build_attention_request_args(req: &SignInRequirement) -> Vec<String> {
    let single_agent: Vec<String> = req
        .agent_name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| vec![s.to_string()])
        .unwrap_or_default();
    let single_session: Vec<String> = if req.session_id.0.trim().is_empty() {
        Vec::new()
    } else {
        vec![req.session_id.0.clone()]
    };
    build_account_attention_request_args(req, None, &single_agent, &single_session)
}

/// Build the `lens-cli attention request` argv for an account sign-in requirement with an explicit
/// account label, affected agents/sessions, system attribution, and allowlisted sign-in URL.
pub fn build_account_attention_request_args(
    req: &SignInRequirement,
    account_label: Option<&str>,
    affected_agents: &[String],
    affected_sessions: &[String],
) -> Vec<String> {
    let clean_label = account_label
        .map(str::trim)
        .filter(|s| !s.is_empty() && !is_raw_account_id(s));

    let mut detail_parts = Vec::new();
    if affected_agents.len() > 1 {
        detail_parts.push(format!("Agents: {}", affected_agents.join(", ")));
    } else if let Some(name) = affected_agents
        .first()
        .map(String::as_str)
        .or_else(|| req.agent_name.as_deref().map(str::trim).filter(|s| !s.is_empty()))
    {
        detail_parts.push(format!("Agent: {name}"));
    }
    if let Some(label) = clean_label {
        detail_parts.push(format!("Account: {label}"));
    }
    if let Some(code) = &req.device_code {
        detail_parts.push(format!("Device code: {code}"));
    }
    if detail_parts.is_empty() {
        detail_parts.push("Open the sign-in link in Lens Accounts".to_string());
    }
    let detail = detail_parts.join(" · ");

    let card_reason = if clean_label.is_some() {
        format_sign_in_reason(None, &req.harness, clean_label)
    } else if affected_agents.len() > 1 {
        format_sign_in_reason(Some(&affected_agents.join(", ")), &req.harness, None)
    } else {
        format_sign_in_reason(req.agent_name.as_deref(), &req.harness, None)
    };

    let metadata = json!({
        "requesterKind": "system",
        "source": "nexus",
        "harness": req.harness,
        "accountId": req.account_ref,
        "accountRef": req.account_ref,
        "accountLabel": clean_label,
        "agentName": req.agent_name,
        "agentId": req.agent_id,
        "affectedAgents": affected_agents,
        "affectedSessions": affected_sessions,
        "deviceCode": req.device_code,
        "sessionId": req.session_id.0,
    })
    .to_string();

    let mut args = vec![
        "attention".to_string(),
        "request".to_string(),
        "--type".to_string(),
        "action".to_string(),
        "--action-kind".to_string(),
        "sign_in".to_string(),
        "--reason".to_string(),
        card_reason,
        "--detail".to_string(),
        detail,
        "--dedupe-key".to_string(),
        req.dedupe_key.clone(),
        "--metadata".to_string(),
        metadata,
        "--who".to_string(),
        "nexus".to_string(),
    ];
    if !req.session_id.0.trim().is_empty() {
        args.push("--session-id".to_string());
        args.push(req.session_id.0.clone());
    }
    if !req.command.trim().is_empty() {
        args.push("--command".to_string());
        args.push(req.command.clone());
    }
    if let Some(url) = req.sign_in_url.as_deref().map(str::trim).filter(|u| {
        u.starts_with("https://")
            || u.starts_with("http://")
            || is_valid_lens_account_sign_in_url(u)
    }) {
        args.push("--sign-in-url".to_string());
        args.push(url.to_string());
    }
    args
}

/// Build the `lens-cli attention resolve` argv for auto-clearing a sign-in item.
pub fn build_attention_resolve_args(dedupe_key: &str, reason: &str) -> Vec<String> {
    vec![
        "attention".to_string(),
        "resolve".to_string(),
        "--dedupe-key".to_string(),
        dedupe_key.to_string(),
        "--reason".to_string(),
        reason.to_string(),
    ]
}

fn resolve_lens_cli_binary() -> Option<PathBuf> {
    if let Ok(raw) = std::env::var("NEXUS_LENS_CLI_BIN") {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            let candidate = PathBuf::from(trimmed);
            if candidate.is_file() {
                return Some(candidate);
            }
        }
    }
    let local_bin = PathBuf::from(nexus_common::config::expand_tilde("~/.local/bin/lens-cli"));
    if local_bin.is_file() {
        return Some(local_bin);
    }
    if let Some(path_os) = std::env::var_os("PATH") {
        for dir in std::env::split_paths(&path_os) {
            let candidate = dir.join("lens-cli");
            if candidate.is_file() {
                return Some(candidate);
            }
        }
    }
    None
}

fn resolve_active_lens_data_home() -> Option<PathBuf> {
    if let Ok(raw) = std::env::var("LENS_DATA_HOME") {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            return Some(PathBuf::from(trimmed));
        }
    }
    let candidates: Vec<PathBuf> = [
        "~/.local/share/egregore-lens",
        "~/.local/state/lens-projects-dev",
    ]
    .into_iter()
    .map(|raw| PathBuf::from(nexus_common::config::expand_tilde(raw)))
    .collect();
    // Prefer a live, connectable Unix socket so a stale dead socket in one data home never
    // shadows the running Lens instance in another (T-1915 r2 polish).
    #[cfg(unix)]
    for candidate in &candidates {
        let sock = candidate.join("comment-reply").join("reply.sock");
        if std::os::unix::net::UnixStream::connect(&sock).is_ok() {
            return Some(candidate.clone());
        }
    }
    for candidate in &candidates {
        if candidate.join("comment-reply").join("reply.sock").exists() {
            return Some(candidate.clone());
        }
    }
    None
}

fn spawn_lens_cli_attention(args: Vec<String>) {
    let Some(lens_cli) = resolve_lens_cli_binary() else {
        return;
    };
    let lens_data_home = resolve_active_lens_data_home();
    tokio::spawn(async move {
        let mut cmd = tokio::process::Command::new(&lens_cli);
        cmd.args(&args)
            .env("LENS_WHO", "nexus")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        if let Some(data_home) = lens_data_home {
            cmd.env("LENS_DATA_HOME", data_home);
        }
        match tokio::time::timeout(FORWARD_TIMEOUT, cmd.output()).await {
            Ok(Ok(out)) if out.status.success() => {}
            Ok(Ok(out)) => {
                let stderr = String::from_utf8_lossy(&out.stderr);
                tracing::warn!(
                    target: "nexus::auth",
                    event = "harness.auth.attention_forward_failed",
                    exit_code = ?out.status.code(),
                    stderr = %stderr.trim(),
                    "lens-cli attention forwarding returned non-zero status"
                );
            }
            Ok(Err(err)) => {
                tracing::warn!(
                    target: "nexus::auth",
                    event = "harness.auth.attention_forward_failed",
                    error = %err,
                    "failed to spawn lens-cli for sign-in attention forwarding"
                );
            }
            Err(_) => {
                tracing::warn!(
                    target: "nexus::auth",
                    event = "harness.auth.attention_forward_timeout",
                    "lens-cli attention forwarding timed out"
                );
            }
        }
    });
}

/// Map a harness label to its canonical provider name for provider-recovery holds.
fn harness_to_provider(harness: &str) -> &str {
    match harness.trim().to_ascii_lowercase().as_str() {
        "claude" | "claude-code" => "anthropic",
        "codex" => "openai",
        "agy" | "antigravity" => "google",
        _ => harness.trim(),
    }
}

/// Re-queue the session's active user prompt back to `pending` (preserving original `created_at`
/// for the 1h DLQ clock and `clientMessageId` for zero duplicates) and hold it in
/// `provider_recovery_holds` until sign-in completes (event-driven, zero timer).
async fn requeue_prompt_for_sign_in(
    state: &AppState,
    req: &SignInRequirement,
    client_message_id: Option<&str>,
) -> Option<nexus_store::repos::RequeuedProviderPrompt> {
    let sid = req.session_id.0.as_str();
    let Some(cid) = client_message_id.map(str::trim).filter(|s| !s.is_empty()) else {
        tracing::info!(
            target: "nexus::auth",
            event = "harness.auth.prompt_requeue_skipped",
            reason = "uncorrelated_missing_client_message_id",
            session_id = %req.session_id,
            agent_id = req.agent_id.as_deref().unwrap_or(""),
            "skipped auth sign-in prompt requeue: no client_message_id correlation"
        );
        return None;
    };
    if state
        .delivery_confirmation
        .is_delivery_confirmed_or_in_context(sid, cid)
    {
        tracing::info!(
            target: "nexus::auth",
            event = "harness.auth.prompt_requeue_skipped",
            reason = "already_confirmed_in_context",
            session_id = %req.session_id,
            agent_id = req.agent_id.as_deref().unwrap_or(""),
            client_message_id = cid,
            "skipped auth sign-in prompt requeue: prompt delivery already confirmed in context"
        );
        return None;
    }
    let provider = Some(harness_to_provider(&req.harness).to_string());
    let ts = nexus_common::now();
    let had_existing_hold = state.provider_recovery_hold_for_session(sid).is_some();
    state.hold_prompt_for_provider_recovery(
        sid.to_string(),
        crate::daemon::app::ProviderRecoveryHold {
            provider: provider.clone(),
            account_ref: req.account_ref.clone(),
            scope_account_only: true,
            command_id: None,
            client_message_id: Some(cid.to_string()),
            held_at_ms: ts,
            reason: req.reason.clone(),
        },
    );
    match nexus_store::repos::CommandIntents::new(&state.store)
        .requeue_prompt_after_provider_error(sid, req.agent_id.as_deref(), Some(cid), ts)
        .await
    {
        Ok(Some(requeued)) => {
            state.hold_prompt_for_provider_recovery(
                sid.to_string(),
                crate::daemon::app::ProviderRecoveryHold {
                    provider,
                    account_ref: req.account_ref.clone(),
                    scope_account_only: true,
                    command_id: Some(requeued.command_id.clone()),
                    client_message_id: requeued.client_message_id.clone(),
                    held_at_ms: ts,
                    reason: req.reason.clone(),
                },
            );
            tracing::info!(
                target: "nexus::auth",
                event = "harness.auth.prompt_requeued",
                outcome = "ok",
                session_id = %req.session_id,
                agent_id = req.agent_id.as_deref().unwrap_or(""),
                command_id = %requeued.command_id,
                client_message_id = requeued.client_message_id.as_deref().unwrap_or(""),
                already_pending = requeued.already_pending,
                "returned user prompt to pending delivery queue until operator sign-in"
            );
            Some(requeued)
        }
        Ok(None) => {
            if !had_existing_hold {
                state.cancel_provider_recovery_hold(sid);
            }
            tracing::info!(
                target: "nexus::auth",
                event = "harness.auth.prompt_requeue_skipped",
                reason = "no_unconfirmed_matching_prompt",
                session_id = %req.session_id,
                agent_id = req.agent_id.as_deref().unwrap_or(""),
                client_message_id = cid,
                "skipped auth sign-in prompt requeue: no unconfirmed matching prompt found"
            );
            None
        }
        Err(err) => {
            if !had_existing_hold {
                state.cancel_provider_recovery_hold(sid);
            }
            tracing::warn!(
                target: "nexus::auth",
                session_id = %req.session_id,
                error = %err,
                "failed to requeue user prompt after auth sign-in failure"
            );
            None
        }
    }
}

/// Mark the session `needs_setup`, log a structured `needs_attention` event, broadcast
/// `WsEvent::AgentUpdate`, forward a deduped Needs-you `sign_in` item to Lens/phone,
/// and return the user's interrupted prompt to `pending` so it auto-redelivers once signed in.
/// Returns `true` if this was a newly raised or updated sign-in requirement.
pub async fn report_sign_in_required(state: &AppState, req: SignInRequirement) -> bool {
    report_sign_in_required_for_message(state, req, None)
        .await
        .0
}

/// Same as [`report_sign_in_required`], also correlating an optional `client_message_id` and
/// returning the requeued `command_intents` record (if any) so proxy/direct callers can surface
/// queue status alongside the Needs-you sign-in card.
pub async fn report_sign_in_required_for_message(
    state: &AppState,
    req: SignInRequirement,
    client_message_id: Option<&str>,
) -> (bool, Option<nexus_store::repos::RequeuedProviderPrompt>) {
    report_sign_in_required_with_account_label(state, req, None, client_message_id).await
}

async fn report_sign_in_required_with_account_label(
    state: &AppState,
    mut req: SignInRequirement,
    explicit_account_label: Option<&str>,
    client_message_id: Option<&str>,
) -> (bool, Option<nexus_store::repos::RequeuedProviderPrompt>) {
    req.harness = canonical_sign_in_harness(&req.harness);
    let mut account_label: Option<String> = explicit_account_label
        .map(str::trim)
        .filter(|s| !s.is_empty() && !is_raw_account_id(s))
        .map(str::to_string);

    if !req.session_id.0.trim().is_empty() {
        if req.agent_name.is_none() || req.agent_id.is_none() {
            if let Ok(Some(row)) = Sessions::new(&state.store)
                .find_by_session_id(&req.session_id)
                .await
            {
                if req.agent_name.is_none() {
                    if let Some(name) = row.name.as_deref().map(str::trim).filter(|s| !s.is_empty())
                    {
                        req.agent_name = Some(name.to_string());
                    }
                }
                if req.agent_id.is_none() {
                    req.agent_id = row.agent_id.filter(|s| !s.trim().is_empty());
                }
            }
        }
        if let Ok(Some(rt)) = nexus_store::repos::AgentRuntimes::new(&state.store)
            .find_by_runtime_id(&req.session_id.0)
            .await
        {
            if req.agent_id.is_none() && !rt.agent_id.trim().is_empty() {
                req.agent_id = Some(rt.agent_id.clone());
            }
            if account_label.is_none() {
                if let Some(handle) = rt
                    .account_login_handle
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty() && !is_raw_account_id(s))
                {
                    account_label = Some(handle.to_string());
                }
            }
        }
    }

    // Always canonicalize `req.account_ref` to the bound `account_id` (aligned with T-1736's
    // `sign-in:<harness>:<account_id>` single-card-per-account key), preserving any email/handle
    // as `account_label` for display.
    if let Some(aid) = req.agent_id.as_deref() {
        if let Ok(canonical_h) = nexus_store::repos::canonical_harness_name(&req.harness) {
            if let Ok(Some(binding)) = nexus_store::repos::AccountBindings::new(&state.store)
                .get_one(aid, canonical_h)
                .await
            {
                if account_label.is_none() {
                    if let Some(expected) = binding
                        .expected_handle
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    {
                        account_label = Some(expected.to_string());
                    } else if let Some(prev_ref) = req
                        .account_ref
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty() && *s != binding.account_id)
                    {
                        account_label = Some(prev_ref.to_string());
                    }
                }
                req.account_ref = Some(binding.account_id);
            }
        }
        if req.agent_name.is_none() {
            if let Ok(Some(agent)) = nexus_store::repos::Agents::new(&state.store)
                .find_by_id(aid)
                .await
            {
                if let Some(name) = agent.name.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                    req.agent_name = Some(name.to_string());
                }
            }
        }
    }

    let display_account = account_label.as_deref();
    req.dedupe_key = sign_in_dedupe_key(&req.harness, req.account_ref.as_deref(), &req.session_id);
    if req
        .sign_in_url
        .as_deref()
        .is_some_and(|u| u.starts_with("lens://settings/accounts?"))
    {
        req.sign_in_url = Some(lens_account_sign_in_url(
            &req.harness,
            req.account_ref.as_deref(),
        ));
    }
    if nexus_agent::adapter::provider_limit::classify_clear_auth_reason(&req.reason).is_none() {
        req.reason = format_sign_in_reason(req.agent_name.as_deref(), &req.harness, display_account);
    }

    // Always requeue the interrupted user prompt (even if sign-in card is already open for this
    // session) so subsequent sends while revoked are never dropped.
    let requeued = requeue_prompt_for_sign_in(state, &req, client_message_id).await;

    let (changed, affected_agents, affected_sessions) = {
        let mut guard = active_map().lock().unwrap();
        let changed = match guard.get(&req.session_id.0) {
            Some(existing) if existing == &req => false,
            _ => {
                guard.insert(req.session_id.0.clone(), req.clone());
                true
            }
        };
        let mut agents = std::collections::BTreeSet::new();
        let mut sessions = std::collections::BTreeSet::new();
        for (sid, entry) in guard.iter() {
            if entry.dedupe_key == req.dedupe_key {
                if !sid.trim().is_empty() {
                    sessions.insert(sid.clone());
                }
                if let Some(name) = entry
                    .agent_name
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    agents.insert(name.to_string());
                }
            }
        }
        (
            changed,
            agents.into_iter().collect::<Vec<_>>(),
            sessions.into_iter().collect::<Vec<_>>(),
        )
    };
    if !changed {
        return (false, requeued);
    }

    if let Err(err) = state.presence.set_needs_setup(&req.session_id).await {
        tracing::warn!(
            target: "nexus::auth",
            session_id = %req.session_id,
            harness = %req.harness,
            error = %err,
            "failed to mark session needs_setup for sign-in requirement"
        );
    }

    tracing::warn!(
        target: "nexus::auth",
        event = "harness.auth.sign_in_required",
        outcome = "fail",
        needs_attention = true,
        harness = %req.harness,
        session_id = %req.session_id,
        agent_id = req.agent_id.as_deref().unwrap_or(""),
        agent_name = req.agent_name.as_deref().unwrap_or(""),
        account_ref = req.account_ref.as_deref().unwrap_or(""),
        dedupe_key = %req.dedupe_key,
        has_sign_in_url = req.sign_in_url.is_some(),
        has_device_code = req.device_code.is_some(),
        requeued = requeued.is_some(),
        "harness requires operator sign-in"
    );

    let _ = state
        .ws
        .emit(WsEvent::AgentUpdate {
            session_id: req.session_id.clone(),
            kind: AgentUpdateKind::DeliveryStatus,
            data: json!({
                "kind": "sign_in_required",
                "state": "needs_sign_in",
                "requesterKind": "system",
                "source": "nexus",
                "harness": req.harness,
                "agentName": req.agent_name,
                "agentId": req.agent_id,
                "accountId": req.account_ref,
                "accountRef": req.account_ref,
                "accountLabel": account_label,
                "affectedAgents": affected_agents,
                "reason": req.reason,
                "signInUrl": req.sign_in_url,
                "deviceCode": req.device_code,
                "command": req.command,
                "dedupeKey": req.dedupe_key,
                "requeued": requeued.is_some(),
                "requeuedCommandId": requeued.as_ref().map(|r| r.command_id.as_str()),
                "ts": nexus_common::now(),
            }),
        })
        .await;

    spawn_lens_cli_attention(build_account_attention_request_args(
        &req,
        account_label.as_deref(),
        &affected_agents,
        &affected_sessions,
    ));
    (true, requeued)
}

/// Clear an active sign-in requirement for `session_id` (for example after authenticated traffic
/// resumes or the sign-in screen clears), transitioning `needs_setup -> online` and resolving the
/// Needs-you item idempotently.
pub async fn clear_sign_in_if_active(state: &AppState, session_id: &SessionId, resolution: &str) -> bool {
    // T-1915 v2 C4: When sign-in resolves for an account, clear ALL waiting sessions that share
    // the same account dedupe_key so every waiting agent resumes automatically.
    let cleared_entries: Vec<(SessionId, SignInRequirement)> = {
        let mut guard = active_map().lock().unwrap();
        let Some(prev) = guard.remove(&session_id.0) else {
            return false;
        };
        let target_key = prev.dedupe_key.clone();
        let sibling_keys: Vec<String> = guard
            .iter()
            .filter(|(_, req)| req.dedupe_key == target_key)
            .map(|(k, _)| k.clone())
            .collect();
        let mut out = vec![(session_id.clone(), prev)];
        for sk in sibling_keys {
            if let Some(req) = guard.remove(&sk) {
                out.push((SessionId(sk), req));
            }
        }
        out
    };

    for (sid, prev) in &cleared_entries {
        if let Err(err) = state.presence.clear_needs_setup(sid).await {
            tracing::warn!(
                target: "nexus::auth",
                session_id = %sid,
                harness = %prev.harness,
                error = %err,
                "failed to clear needs_setup after sign-in verification"
            );
        }
        state.resume_session_after_sign_in_cleared(sid).await;

        // T-1939: Release any provider-recovery prompt holds for this session/account so queued
        // user messages re-deliver automatically the instant the operator completes sign-in (zero timer).
        let released = state.release_provider_recovery_holds(
            Some(&sid.0),
            Some(harness_to_provider(&prev.harness)),
            prev.account_ref.as_deref(),
        );
        if !released.is_empty() {
            tracing::info!(
                target: "nexus::auth",
                event = "harness.auth.queued_prompts_released",
                outcome = "ok",
                session_id = %sid,
                harness = %prev.harness,
                released_sessions = released.len(),
                "released queued prompts for auto-redelivery after sign-in"
            );
        }

        tracing::info!(
            target: "nexus::auth",
            event = "harness.auth.sign_in_resolved",
            outcome = "ok",
            harness = %prev.harness,
            session_id = %sid,
            agent_id = prev.agent_id.as_deref().unwrap_or(""),
            account_ref = prev.account_ref.as_deref().unwrap_or(""),
            dedupe_key = %prev.dedupe_key,
            resolution = resolution,
            "harness sign-in requirement resolved"
        );

            let _ = state
            .ws
            .emit(WsEvent::AgentUpdate {
                session_id: sid.clone(),
                kind: AgentUpdateKind::DeliveryStatus,
                data: json!({
                    "kind": "sign_in_cleared",
                    "state": "online",
                    "harness": prev.harness,
                    "agentName": prev.agent_name,
                    "agentId": prev.agent_id,
                    "accountRef": prev.account_ref,
                    "dedupeKey": prev.dedupe_key,
                    "resolution": resolution,
                    "ts": nexus_common::now(),
                }),
            })
            .await;
    }

    if let Some((_, first)) = cleared_entries.first() {
        spawn_lens_cli_attention(build_attention_resolve_args(&first.dedupe_key, resolution));
    }
    true
}

async fn known_agent_session_ids(
    store: &nexus_store::Store,
    agent_id: &str,
) -> std::collections::HashSet<String> {
    let mut ids = std::collections::HashSet::new();
    let mut collect = |mut rows: libsql::Rows| async move {
        let mut out = Vec::new();
        while let Ok(Some(row)) = rows.next().await {
            if let Ok(id) = row.get::<String>(0) {
                if !id.is_empty() {
                    out.push(id);
                }
            }
        }
        out
    };

    if let Ok(rows) = store
        .conn
        .query(
            "SELECT session_id FROM sessions WHERE agent_id = ?1",
            libsql::params![agent_id],
        )
        .await
    {
        ids.extend(collect(rows).await);
    }
    for sql in [
        "SELECT runtime_id FROM agent_runtimes WHERE agent_id = ?1",
        "SELECT runtime_id FROM identity_sessions WHERE agent_id = ?1",
        "SELECT active_session_id FROM session_bindings WHERE agent_id = ?1 AND active_session_id IS NOT NULL",
    ] {
        if let Ok(rows) = store
            .identity_conn()
            .query(sql, libsql::params![agent_id])
            .await
        {
            ids.extend(collect(rows).await);
        }
    }
    ids
}

async fn agent_has_waiting_work(
    store: &nexus_store::Store,
    agent_id: &str,
    agent_name: Option<&str>,
) -> bool {
    if let Ok(mut rows) = store
        .conn
        .query(
            "SELECT 1 FROM in_flight \
             WHERE (recipient_agent_id = ?1 \
                    OR recipient_session IN (SELECT session_id FROM sessions WHERE agent_id = ?1)) \
               AND state IN ('pending', 'notified', 'injecting', 'error') \
             LIMIT 1",
            libsql::params![agent_id],
        )
        .await
    {
        if matches!(rows.next().await, Ok(Some(_))) {
            return true;
        }
    }

    if let Ok(mut rows) = store
        .identity_conn()
        .query(
            "SELECT 1 FROM delivery_obligations \
             WHERE recipient_agent_id = ?1 \
               AND state IN ('pending', 'notified', 'injecting', 'error') \
             LIMIT 1",
            libsql::params![agent_id],
        )
        .await
    {
        if matches!(rows.next().await, Ok(Some(_))) {
            return true;
        }
    }

    if let Ok(mut rows) = store
        .identity_conn()
        .query(
            "SELECT 1 FROM command_intents \
             WHERE status IN ('pending', 'claimed') \
               AND kind IN ('harness.prompt', 'harness.steer', 'harness.launch', 'harness.revive', 'admin.spawn') \
               AND json_valid(request_json) \
               AND (json_extract(request_json, '$.agentId') = ?1 \
                    OR (?2 IS NOT NULL AND json_extract(request_json, '$.agentId') IS NULL \
                        AND json_extract(request_json, '$.name') = ?2)) \
             LIMIT 1",
            libsql::params![agent_id, agent_name],
        )
        .await
    {
        if matches!(rows.next().await, Ok(Some(_))) {
            return true;
        }
    }

    let session_ids = known_agent_session_ids(store, agent_id).await;
    if session_ids.is_empty() {
        return false;
    }

    if let Ok(mut rows) = store
        .conn
        .query(
            "SELECT DISTINCT recipient_session FROM in_flight \
             WHERE recipient_session IS NOT NULL \
               AND state IN ('pending', 'notified', 'injecting', 'error')",
            (),
        )
        .await
    {
        while let Ok(Some(row)) = rows.next().await {
            if let Ok(sid) = row.get::<String>(0) {
                if session_ids.contains(&sid) {
                    return true;
                }
            }
        }
    }

    if let Ok(mut rows) = store
        .identity_conn()
        .query(
            "SELECT json_extract(request_json, '$.sessionId'), \
                    json_extract(request_json, '$.expectedSessionId') \
             FROM command_intents \
             WHERE status IN ('pending', 'claimed') \
               AND kind IN ('harness.prompt', 'harness.steer', 'harness.launch', 'harness.revive', 'admin.spawn') \
               AND json_valid(request_json)",
            (),
        )
        .await
    {
        while let Ok(Some(row)) = rows.next().await {
            for col in [0, 1] {
                if let Ok(Some(sid)) = row.get::<Option<String>>(col) {
                    if session_ids.contains(&sid) {
                        return true;
                    }
                }
            }
        }
    }

    false
}

/// Apply an account-level auth probe failure across all bound sessions for `(harness, account_id)`.
///
/// Raises a Needs-you sign-in card only when a running agent, or a message/launch waiting for a
/// bound agent, is actually stopped by this account; otherwise the account stays quietly marked in
/// Accounts with zero Needs-you card. When one or more bound sessions are live, marks them
/// `needs_setup`, emits `WsEvent::AgentUpdate`, and forwards one deduped system-attributed
/// Needs-you `sign_in` card naming the account label and harness.
pub async fn report_sign_in_for_account(
    state: &AppState,
    harness: &str,
    account_id: &str,
    account_label: Option<&str>,
    probe_reason: Option<&str>,
    sign_in_url: Option<String>,
    device_code: Option<String>,
) -> Vec<String> {
    let canonical = canonical_harness(harness);
    let account_id = account_id.trim();
    if account_id.is_empty() {
        return Vec::new();
    }
    let resolved_url = sign_in_url
        .as_deref()
        .and_then(extract_safe_sign_in_url)
        .or_else(|| Some(lens_account_sign_in_url(&canonical, Some(account_id))));
    let resolved_code = device_code.or_else(|| probe_reason.and_then(extract_device_code));

    let matching_bindings: Vec<nexus_store::repos::AccountBindingRow> =
        match nexus_store::repos::AccountBindings::new(&state.store)
            .list(Some(account_id))
            .await
        {
            Ok(bindings) => bindings
                .into_iter()
                .filter(|b| canonical_harness(&b.harness) == canonical)
                .collect(),
            Err(_) => Vec::new(),
        };

    // Never raise a Needs-you card when no agent is attached to this account.
    if matching_bindings.is_empty() {
        return Vec::new();
    }

    let resolved_label = account_label
        .map(str::trim)
        .filter(|s| !s.is_empty() && !is_raw_account_id(s))
        .map(str::to_string)
        .or_else(|| {
            matching_bindings.iter().find_map(|b| {
                b.expected_handle
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty() && !is_raw_account_id(s))
                    .map(str::to_string)
            })
        });

    let mut affected = Vec::new();
    let runtimes = nexus_store::repos::AgentRuntimes::new(&state.store);
    for binding in &matching_bindings {
        if let Ok(Some(rt)) = runtimes.active_for_agent(&binding.agent_id).await {
            let sid = SessionId(rt.runtime_id.clone());
            let req = SignInRequirement {
                harness: canonical.clone(),
                session_id: sid.clone(),
                agent_id: Some(binding.agent_id.clone()),
                agent_name: None,
                account_ref: Some(account_id.to_string()),
                reason: format_sign_in_reason(None, &canonical, resolved_label.as_deref()),
                sign_in_url: resolved_url.clone(),
                device_code: resolved_code.clone(),
                command: String::new(),
                dedupe_key: sign_in_dedupe_key(&canonical, Some(account_id), &sid),
            };
            let _ = report_sign_in_required_with_account_label(
                state,
                req,
                resolved_label.as_deref(),
                None,
            )
            .await;
            affected.push(rt.runtime_id);
        }
    }

    if affected.is_empty() {
        let agents_repo = nexus_store::repos::Agents::new(&state.store);
        let mut blocked_agents = Vec::new();
        let mut any_waiting = false;
        for binding in &matching_bindings {
            let agent_name = agents_repo
                .find_by_id(&binding.agent_id)
                .await
                .ok()
                .flatten()
                .and_then(|agent| {
                    agent
                        .name
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string)
                });
            if agent_has_waiting_work(&state.store, &binding.agent_id, agent_name.as_deref()).await {
                any_waiting = true;
                if let Some(name) = agent_name {
                    blocked_agents.push(name);
                }
            }
        }
        // Only raise a Needs-you card when a running agent or waiting work is actually blocked
        // by this account; idle stopped agents leave the account quietly marked in Accounts.
        if !any_waiting {
            return affected;
        }
        blocked_agents.sort();
        blocked_agents.dedup();
        let placeholder_sid = SessionId(String::new());
        let dedupe_key = sign_in_dedupe_key(&canonical, Some(account_id), &placeholder_sid);
        let fallback_req = SignInRequirement {
            harness: canonical.clone(),
            session_id: placeholder_sid,
            agent_id: None,
            agent_name: None,
            account_ref: Some(account_id.to_string()),
            reason: format_sign_in_reason(None, &canonical, resolved_label.as_deref()),
            sign_in_url: resolved_url,
            device_code: resolved_code,
            command: String::new(),
            dedupe_key,
        };
        spawn_lens_cli_attention(build_account_attention_request_args(
            &fallback_req,
            resolved_label.as_deref(),
            &blocked_agents,
            &[],
        ));
    }
    affected
}

/// Auto-clear an account-scoped Needs-you sign-in requirement after `nexus accounts verify`
/// succeeds (T-1736), clearing `needs_setup`, resuming every waiting session bound to
/// `(harness, account_id)` (`ProviderLimited -> Idle` + bell ring + retry-hold clear), and
/// resolving the deduped Needs-you card idempotently.
pub async fn clear_sign_in_for_account(
    state: &AppState,
    harness: &str,
    account_id: &str,
    resolution: &str,
) -> Vec<String> {
    let canonical = canonical_harness(harness);
    let account_id = account_id.trim();
    if account_id.is_empty() {
        return Vec::new();
    }
    let target_key = sign_in_dedupe_key(&canonical, Some(account_id), &SessionId(String::new()));

    // 1. Drain any sessions tracked in `active_map()` under this account's dedupe key.
    let mut cleared_sessions: std::collections::BTreeMap<String, Option<SignInRequirement>> = {
        let mut guard = active_map().lock().unwrap();
        let matching_keys: Vec<String> = guard
            .iter()
            .filter(|(_, req)| req.dedupe_key == target_key)
            .map(|(k, _)| k.clone())
            .collect();
        let mut out = std::collections::BTreeMap::new();
        for key in matching_keys {
            if let Some(req) = guard.remove(&key) {
                out.insert(key, Some(req));
            }
        }
        out
    };

    // 2. Also discover live runtimes bound to `account_id` in `AccountBindings` (handles
    //    sessions that were in `needs_setup` or `ProviderLimited` across daemon restarts).
    if let Ok(bindings) = nexus_store::repos::AccountBindings::new(&state.store)
        .list(Some(account_id))
        .await
    {
        let runtimes = nexus_store::repos::AgentRuntimes::new(&state.store);
        for binding in bindings {
            if canonical_harness(&binding.harness) != canonical {
                continue;
            }
            if let Ok(Some(rt)) = runtimes.active_for_agent(&binding.agent_id).await {
                cleared_sessions.entry(rt.runtime_id).or_insert(None);
            }
        }
    }

    let mut resumed = Vec::new();
    for (sid_str, prev) in cleared_sessions {
        let sid = SessionId(sid_str.clone());
        let cleared_durable = match state.presence.clear_needs_setup(&sid).await {
            Ok(changed) => changed,
            Err(err) => {
                tracing::warn!(
                    target: "nexus::auth",
                    session_id = %sid,
                    harness = %canonical,
                    error = %err,
                    "failed to clear needs_setup after account verification"
                );
                false
            }
        };
        let was_tracked = prev.is_some();
        state.resume_session_after_sign_in_cleared(&sid).await;
        if was_tracked || cleared_durable {
            let agent_name = prev.as_ref().and_then(|p| p.agent_name.clone());
            let agent_id = prev.as_ref().and_then(|p| p.agent_id.clone());
            tracing::info!(
                target: "nexus::auth",
                event = "harness.auth.sign_in_resolved",
                outcome = "ok",
                harness = %canonical,
                session_id = %sid,
                agent_id = agent_id.as_deref().unwrap_or(""),
                account_ref = account_id,
                dedupe_key = %target_key,
                resolution = resolution,
                "harness sign-in requirement resolved by account verification"
            );
            let _ = state
                .ws
                .emit(WsEvent::AgentUpdate {
                    session_id: sid.clone(),
                    kind: AgentUpdateKind::DeliveryStatus,
                    data: json!({
                        "kind": "sign_in_cleared",
                        "state": "online",
                        "harness": &canonical,
                        "agentName": agent_name,
                        "agentId": agent_id,
                        "accountRef": account_id,
                        "dedupeKey": target_key,
                        "resolution": resolution,
                        "ts": nexus_common::now(),
                    }),
                })
                .await;
        }
        resumed.push(sid_str);
    }

    spawn_lens_cli_attention(build_attention_resolve_args(&target_key, resolution));
    resumed
}

/// Extract optional `(harness_hint, error_text)` from a turn `InjectError` for sign-in detection
/// (T-1738). Returns `None` for non-auth deferral/rate-limit variants.
pub fn extract_inject_error_sign_in_info(err: &InjectError) -> Option<(Option<String>, String)> {
    match err {
        InjectError::OperatorAction(action) => Some((
            Some(action.harness.as_str().to_string()),
            action.reason.clone(),
        )),
        InjectError::ProviderError(pe) => {
            Some((Some(pe.harness.as_str().to_string()), pe.reason.clone()))
        }
        InjectError::Contract(ce) => Some((None, ce.message.clone())),
        InjectError::OperatorActionHold { reason, .. } => Some((None, reason.clone())),
        _ => None,
    }
}

/// Observe the outcome of an ACP/headed turn execution (`inject_turn_observed`):
/// - `Ok(())` clears any active sign-in requirement for `session_id`.
/// - `Err(err)` checks for auth/sign-in errors and raises Needs-you + `Presence::NeedsSetup`.
pub async fn observe_turn_result(
    state: &AppState,
    session_id: &SessionId,
    result: &Result<(), InjectError>,
) -> bool {
    match result {
        Ok(()) => clear_sign_in_if_active(state, session_id, "Headless turn accepted").await,
        Err(err) => {
            let Some((harness_hint, text)) = extract_inject_error_sign_in_info(err) else {
                return false;
            };
            report_from_session_text(state, session_id, harness_hint.as_deref(), None, &text).await
        }
    }
}

/// Observe the outcome of a direct `prompt()` call for headless sign-in errors and recovery.
pub async fn observe_prompt_result(
    state: &AppState,
    session_id: &SessionId,
    result: &PortResult<()>,
) -> bool {
    match result {
        Ok(()) => clear_sign_in_if_active(state, session_id, "Headless prompt accepted").await,
        Err(err) => report_from_session_text(state, session_id, None, None, &err.message).await,
    }
}

/// Inspect a single headless harness stderr line and raise Needs-you if it indicates sign-in is
/// required (T-1738). Fast-paths out with zero DB queries for ordinary non-auth stderr lines.
pub async fn handle_harness_stderr_line(
    state: &AppState,
    harness: &str,
    agent_id: Option<&str>,
    session_id: &SessionId,
    line: &str,
) -> bool {
    if detect_sign_in_required(harness, session_id, agent_id, None, Some(line), None, None)
        .is_none()
    {
        return false;
    }
    report_from_session_text(state, session_id, Some(harness), agent_id, line).await
}

async fn report_from_session_text(
    state: &AppState,
    session_id: &SessionId,
    harness_hint: Option<&str>,
    agent_id_hint: Option<&str>,
    text: &str,
) -> bool {
    // Fast-path before hitting the store when the text does not match any sign-in pattern.
    let probe_harness = harness_hint.unwrap_or("unknown");
    if detect_sign_in_required(
        probe_harness,
        session_id,
        agent_id_hint,
        None,
        Some(text),
        None,
        None,
    )
    .is_none()
    {
        return false;
    }

    let row = Sessions::new(&state.store)
        .find_by_session_id(session_id)
        .await
        .ok()
        .flatten();
    let harness = harness_hint
        .map(str::to_string)
        .or_else(|| row.as_ref().and_then(|r| r.agent.clone()))
        .unwrap_or_else(|| "unknown".to_string());
    let agent_id = agent_id_hint.map(str::to_string);
    let account_ref = if let Some(aid) = agent_id.as_deref() {
        crate::daemon::account_launch::lookup_account_ref(&state.store, aid, &harness).await
    } else {
        None
    };

    let Some(req) = detect_sign_in_required(
        &harness,
        session_id,
        agent_id.as_deref(),
        account_ref.as_deref(),
        Some(text),
        None,
        None,
    ) else {
        return false;
    };
    report_sign_in_required(state, req).await
}

struct DaemonTurnSignInHook {
    state: AppState,
}

#[async_trait::async_trait]
impl crate::daemon::routing_turn_exec::TurnSignInHook for DaemonTurnSignInHook {
    async fn on_turn_result(&self, session: &SessionId, result: &Result<(), InjectError>) {
        let _ = observe_turn_result(&self.state, session, result).await;
    }

    async fn on_prompt_result(&self, session: &SessionId, result: &PortResult<()>) {
        let _ = observe_prompt_result(&self.state, session, result).await;
    }
}

/// Inspect a terminal `TurnEnd` event payload for post-acceptance sign-in failures (only when
/// `outcome == "error"` and the message text itself matches sign-in detection — never from
/// `reason == "native_error"` alone) or clear an active sign-in wait on normal completion.
pub async fn handle_turn_end_event(
    state: &AppState,
    session_id: &SessionId,
    agent_id: Option<&str>,
    data: &serde_json::Value,
) -> bool {
    let outcome = data
        .get("outcome")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    let status = data
        .get("status")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    let reason = data
        .get("reason")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    if outcome == "error" {
        let Some(message) = data
            .get("message")
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            return false;
        };
        return report_from_session_text(state, session_id, None, agent_id, message).await;
    }
    let interrupted = matches!(
        outcome.as_str(),
        "interrupted" | "cancelled" | "canceled" | "aborted" | "stopped"
    ) || matches!(
        status.as_str(),
        "interrupted" | "cancelled" | "canceled" | "aborted" | "stopped"
    ) || matches!(
        reason.as_str(),
        "interrupted" | "cancelled" | "canceled" | "aborted" | "stopped"
    );
    if !interrupted {
        return clear_sign_in_if_active(state, session_id, "Turn completed").await;
    }
    false
}

/// Wire daemon-level headless sign-in detection onto `RoutingTurnExecutor`, `WsSink` terminal
/// `TurnEnd` events, and `nexus-agent` `drain_stderr`.
pub(crate) fn install_headless_sign_in_observers(
    state: &AppState,
    turn_hook_slot: &Arc<OnceLock<Arc<dyn crate::daemon::routing_turn_exec::TurnSignInHook>>>,
) {
    let _ = turn_hook_slot.set(Arc::new(DaemonTurnSignInHook {
        state: state.clone(),
    }));
    let turn_end_state = state.clone();
    let pending_errors: Arc<Mutex<HashMap<String, usize>>> = Arc::new(Mutex::new(HashMap::new()));
    let turn_end_tx: Arc<
        Mutex<
            Option<
                tokio::sync::mpsc::UnboundedSender<(
                    SessionId,
                    Option<String>,
                    serde_json::Value,
                    bool,
                )>,
            >,
        >,
    > = Arc::new(Mutex::new(None));
    state.ws.attach_turn_end_sign_in_observer(Arc::new(
        move |session_id: &SessionId, agent_id: Option<&str>, data: &serde_json::Value| {
            let outcome = data
                .get("outcome")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("")
                .trim()
                .to_ascii_lowercase();
            let is_error = outcome == "error";
            if is_error
                && data
                    .get("message")
                    .and_then(serde_json::Value::as_str)
                    .map(str::trim)
                    .unwrap_or("")
                    .is_empty()
            {
                return;
            }
            if !is_error {
                let has_active = active_map()
                    .lock()
                    .ok()
                    .is_some_and(|map| map.contains_key(&session_id.0));
                let has_pending_error = pending_errors
                    .lock()
                    .ok()
                    .is_some_and(|map| map.get(&session_id.0).copied().unwrap_or(0) > 0);
                if !has_active && !has_pending_error {
                    return;
                }
            } else if let Ok(mut pending) = pending_errors.lock() {
                *pending.entry(session_id.0.clone()).or_insert(0) += 1;
            }

            let tx = {
                let mut guard = match turn_end_tx.lock() {
                    Ok(g) => g,
                    Err(e) => e.into_inner(),
                };
                if let Some(existing) = guard.as_ref().filter(|t| !t.is_closed()) {
                    existing.clone()
                } else {
                    let Ok(handle) = tokio::runtime::Handle::try_current() else {
                        if is_error {
                            if let Ok(mut pending) = pending_errors.lock() {
                                if let Some(count) = pending.get_mut(&session_id.0) {
                                    *count = count.saturating_sub(1);
                                    if *count == 0 {
                                        pending.remove(&session_id.0);
                                    }
                                }
                            }
                        }
                        return;
                    };
                    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<(
                        SessionId,
                        Option<String>,
                        serde_json::Value,
                        bool,
                    )>();
                    let st = turn_end_state.clone();
                    let worker_pending = pending_errors.clone();
                    handle.spawn(async move {
                        while let Some((sid, aid, payload, was_error)) = rx.recv().await {
                            let _ = handle_turn_end_event(&st, &sid, aid.as_deref(), &payload).await;
                            if was_error {
                                if let Ok(mut pending) = worker_pending.lock() {
                                    if let Some(count) = pending.get_mut(&sid.0) {
                                        *count = count.saturating_sub(1);
                                        if *count == 0 {
                                            pending.remove(&sid.0);
                                        }
                                    }
                                }
                            }
                        }
                    });
                    *guard = Some(tx.clone());
                    tx
                }
            };
            if tx
                .send((
                    session_id.clone(),
                    agent_id.map(str::to_string),
                    data.clone(),
                    is_error,
                ))
                .is_err()
                && is_error
            {
                if let Ok(mut pending) = pending_errors.lock() {
                    if let Some(count) = pending.get_mut(&session_id.0) {
                        *count = count.saturating_sub(1);
                        if *count == 0 {
                            pending.remove(&session_id.0);
                        }
                    }
                }
            }
        },
    ));
    let stderr_state = state.clone();
    nexus_agent::adapter::set_harness_stderr_observer(Some(Arc::new(
        move |harness: &str, agent_id: Option<&str>, session_id: Option<&str>, line: &str| {
            let Some(raw_sid) = session_id.filter(|s| !s.trim().is_empty()) else {
                return;
            };
            let sid = SessionId(raw_sid.to_string());
            // Fast-path synchronously so non-auth stderr lines never allocate or spawn a task.
            if detect_sign_in_required(harness, &sid, agent_id, None, Some(line), None, None)
                .is_none()
            {
                return;
            }
            let Ok(handle) = tokio::runtime::Handle::try_current() else {
                return;
            };
            let st = stderr_state.clone();
            let h = harness.to_string();
            let aid = agent_id.map(str::to_string);
            let ln = line.to_string();
            handle.spawn(async move {
                let _ = handle_harness_stderr_line(&st, &h, aid.as_deref(), &sid, &ln).await;
            });
        },
    )));
}
