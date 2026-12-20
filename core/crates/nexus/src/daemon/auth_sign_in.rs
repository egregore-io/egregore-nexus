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

/// Canonical Lens sign-in deep-link URL for a harness/account when the upstream error or
/// harness output does not include an explicit vendor `https://` OAuth URL (T-1915).
pub fn lens_account_sign_in_url(harness: &str, account_ref: Option<&str>) -> String {
    let raw = harness.trim().to_ascii_lowercase();
    let h = match raw.as_str() {
        "antigravity" => "agy",
        "claude-code" => "claude",
        other => other,
    };
    if let Some(acc) = account_ref.map(str::trim).filter(|s| !s.is_empty()) {
        format!("lens://settings/accounts?action=sign_in&harness={h}&accountId={acc}")
    } else {
        format!("lens://settings/accounts?action=sign_in&harness={h}")
    }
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

/// Build the stable dedupe key used by Lens Needs-you (`T-1638`) so repeated 401s or 500ms
/// screen polls update one item instead of spamming duplicates.
pub fn sign_in_dedupe_key(harness: &str, account_ref: Option<&str>, session_id: &SessionId) -> String {
    let raw = harness.trim().to_ascii_lowercase();
    let h = match raw.as_str() {
        "antigravity" => "agy",
        "claude-code" => "claude",
        other => other,
    };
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
                '(' | ')' | '[' | ']' | '<' | '>' | '"' | '\'' | ',' | ';' | '.'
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
        "enter api key",
        "login required",
        "authentication required",
        "authentication_required",
        "auth_required",
        "not logged in",
        "please sign in",
        "sign in to continue",
        "sign in with",
        "log in to continue",
        "session expired",
        "oauth token expired",
        "token expired",
        "re-authenticate",
        "unauthenticated",
        "invalid api key",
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

    let reason = if let Some(acc) = account_ref.filter(|s| !s.trim().is_empty()) {
        format!("{harness} ({acc}) needs sign-in")
    } else {
        format!("{harness} needs sign-in")
    };

    Some(SignInRequirement {
        harness: harness.to_string(),
        session_id: session_id.clone(),
        agent_id: agent_id.map(str::to_string),
        account_ref: account_ref.map(str::to_string),
        reason,
        sign_in_url,
        device_code,
        command,
        dedupe_key,
    })
}

/// Build the `lens-cli attention request` argv for a sign-in requirement (never includes raw secrets).
pub fn build_attention_request_args(req: &SignInRequirement) -> Vec<String> {
    let mut detail_parts = Vec::new();
    if let Some(acc) = &req.account_ref {
        detail_parts.push(format!("Account: {acc}"));
    }
    if let Some(code) = &req.device_code {
        detail_parts.push(format!("Device code: {code}"));
    }
    if detail_parts.is_empty() {
        detail_parts.push("Open the sign-in link in Lens Accounts".to_string());
    }
    let detail = detail_parts.join(" · ");

    let metadata = json!({
        "harness": req.harness,
        "accountRef": req.account_ref,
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
        req.reason.clone(),
        "--detail".to_string(),
        detail,
        "--dedupe-key".to_string(),
        req.dedupe_key.clone(),
        "--session-id".to_string(),
        req.session_id.0.clone(),
        "--metadata".to_string(),
        metadata,
    ];
    if !req.command.trim().is_empty() {
        args.push("--command".to_string());
        args.push(req.command.clone());
    }
    if let Some(url) = &req.sign_in_url {
        args.push("--sign-in-url".to_string());
        args.push(url.clone());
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
            .env("LENS_WHO", "nexus-daemon")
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

/// Mark the session `needs_setup`, log a structured `needs_attention` event, broadcast
/// `WsEvent::AgentUpdate`, and forward a deduped Needs-you `sign_in` item to Lens/phone.
/// Returns `true` if this was a newly raised or updated sign-in requirement.
pub async fn report_sign_in_required(state: &AppState, req: SignInRequirement) -> bool {
    let changed = {
        let mut guard = active_map().lock().unwrap();
        match guard.get(&req.session_id.0) {
            Some(existing) if existing == &req => false,
            _ => {
                guard.insert(req.session_id.0.clone(), req.clone());
                true
            }
        }
    };
    if !changed {
        return false;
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
        account_ref = req.account_ref.as_deref().unwrap_or(""),
        dedupe_key = %req.dedupe_key,
        has_sign_in_url = req.sign_in_url.is_some(),
        has_device_code = req.device_code.is_some(),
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
                "harness": req.harness,
                "accountRef": req.account_ref,
                "reason": req.reason,
                "signInUrl": req.sign_in_url,
                "deviceCode": req.device_code,
                "command": req.command,
                "dedupeKey": req.dedupe_key,
                "ts": nexus_common::now(),
            }),
        })
        .await;

    spawn_lens_cli_attention(build_attention_request_args(&req));
    true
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

/// Wire daemon-level headless sign-in detection onto `RoutingTurnExecutor` and `nexus-agent`
/// `drain_stderr` (T-1738).
pub(crate) fn install_headless_sign_in_observers(
    state: &AppState,
    turn_hook_slot: &Arc<OnceLock<Arc<dyn crate::daemon::routing_turn_exec::TurnSignInHook>>>,
) {
    let _ = turn_hook_slot.set(Arc::new(DaemonTurnSignInHook {
        state: state.clone(),
    }));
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
