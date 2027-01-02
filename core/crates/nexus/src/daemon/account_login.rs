//! Operator-initiated vendor CLI account sign-in supervisor inside Nexus Core.
//!
//! Security invariants:
//! - Vendor sign-in only: spawns each harness's own CLI login command inside its isolated account
//!   profile env (`envOverrides` / `envUnset` from `accounts.prepareLogin` remain strictly in
//!   daemon memory and are NEVER returned over IPC or emitted in live events).
//! - Browser capture uses a private `0700` temp shim directory so the vendor CLI never
//!   double-opens a browser and Core returns only a strictly allowlisted `https://` URL (with zero
//!   embedded credentials or secret query parameters) for Lens to open in the operator's browser.
//! - Raw CLI stdout/stderr is never returned verbatim or logged; errors are redacted.
//! - Abandoned newly staged `pending_signin` accounts are purged via `accounts.abortPendingLogin`
//!   on cancel/failure/expiry; existing accounts being re-signed are never deleted.

use std::collections::{HashMap, HashSet};
use std::fs::{self, OpenOptions};
use std::io::Write as _;
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use nexus_common::now;
use regex::Regex;
use serde::Serialize;
use serde_json::{json, Value};
use tokio::io::AsyncReadExt;
use tokio::process::Command;
use tokio::sync::{watch, Notify};
use tokio::task::JoinHandle;
use url::{Host, Url};

use crate::daemon::accounts_bridge::{
    abort_pending_login_via_provider, accounts_provider_cli_subcommand,
    accounts_provider_db_token, complete_login_via_provider, get_account_via_provider,
    list_accounts_via_provider, prepare_login_via_provider, scrub_sensitive_fields,
    validate_safe_id, AccountsBridgeError, PreparedLoginData,
};
use crate::daemon::plugin_manager::PluginManager;
use crate::daemon::core_events::CoreEventHub;
use crate::daemon::AppState;

const DEFAULT_LOGIN_TTL_MS: i64 = 15 * 60 * 1000;
const DEFAULT_CAPTURE_TIMEOUT_MS: u64 = 12_000;
const TERMINAL_RETENTION_MS: i64 = 10 * 60 * 1000;
const MAX_PENDING_SESSIONS: usize = 8;
const MAX_OUTPUT_BUFFER_BYTES: usize = 32 * 1024;

const FORBIDDEN_URL_PATTERNS: &[&str] = &[
    "access_token=",
    "refresh_token=",
    "id_token=",
    "api_key=",
    "apikey=",
    "client_secret=",
    "password=",
    "passwd=",
    "secret=",
    "authorization=",
    "bearer=",
    "bearer ",
    "token=",
    "code_verifier=",
    "sk-",
    "eyj",
    "aiza",
    "ghp_",
    "gho_",
    "ghu_",
    "ghs_",
    "ghr_",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum LoginHarness {
    Claude,
    Codex,
    Antigravity,
    Opencode,
    Hermes,
}

impl LoginHarness {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Claude => "claude",
            Self::Codex => "codex",
            Self::Antigravity => "antigravity",
            Self::Opencode => "opencode",
            Self::Hermes => "hermes",
        }
    }

    fn label(self) -> &'static str {
        match self {
            Self::Claude => "Claude",
            Self::Codex => "Codex",
            Self::Antigravity => "Antigravity",
            Self::Opencode => "OpenCode",
            Self::Hermes => "Hermes",
        }
    }

    fn bin_env(self) -> &'static str {
        match self {
            Self::Claude => "NEXUS_ACCOUNTS_CLAUDE_BIN",
            Self::Codex => "NEXUS_ACCOUNTS_CODEX_BIN",
            Self::Antigravity => "NEXUS_ACCOUNTS_AGY_BIN",
            Self::Opencode => "NEXUS_ACCOUNTS_OPENCODE_BIN",
            Self::Hermes => "NEXUS_ACCOUNTS_HERMES_BIN",
        }
    }

    fn default_bin(self) -> &'static str {
        match self {
            Self::Claude => "claude",
            Self::Codex => "codex",
            Self::Antigravity => "agy",
            Self::Opencode => "opencode",
            Self::Hermes => "hermes",
        }
    }

    fn modes(self) -> &'static [LoginMode] {
        match self {
            Self::Claude => &[LoginMode::Browser],
            Self::Codex => &[LoginMode::Browser, LoginMode::DeviceCode],
            Self::Antigravity => &[LoginMode::Browser],
            Self::Opencode => &[LoginMode::DeviceCode, LoginMode::Terminal],
            Self::Hermes => &[LoginMode::Terminal],
        }
    }

    fn default_mode(self) -> LoginMode {
        match self {
            Self::Claude | Self::Codex | Self::Antigravity => LoginMode::Browser,
            Self::Opencode => LoginMode::DeviceCode,
            Self::Hermes => LoginMode::Terminal,
        }
    }
}

const HARNESS_CATALOG: &[LoginHarness] = &[
    LoginHarness::Claude,
    LoginHarness::Codex,
    LoginHarness::Antigravity,
    LoginHarness::Opencode,
    LoginHarness::Hermes,
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum LoginMode {
    Browser,
    DeviceCode,
    Terminal,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum LoginState {
    Pending,
    Succeeded,
    Failed,
    Expired,
    Cancelled,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct LoginHarnessDescriptor {
    pub(crate) harness: LoginHarness,
    pub(crate) label: &'static str,
    pub(crate) modes: Vec<LoginMode>,
    pub(crate) default_mode: LoginMode,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct LoginSessionSnapshot {
    pub(crate) login_id: String,
    pub(crate) state: LoginState,
    pub(crate) harness: LoginHarness,
    pub(crate) mode: LoginMode,
    pub(crate) account_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) account_label: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) expected_handle: Option<Option<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) account: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) user_code: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) argv: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) command_display: Option<String>,
    pub(crate) expires_at: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) error: Option<String>,
}

pub(crate) struct StartLoginRequest {
    pub(crate) harness: LoginHarness,
    pub(crate) label: Option<String>,
    pub(crate) account_id: Option<String>,
    pub(crate) proxy_url: Option<Option<String>>,
    pub(crate) prefer_device_code: bool,
}

pub(crate) fn canonical_login_harness(raw: &str) -> Option<LoginHarness> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "claude" | "claude-code" => Some(LoginHarness::Claude),
        "codex" => Some(LoginHarness::Codex),
        "antigravity" | "agy" => Some(LoginHarness::Antigravity),
        "opencode" => Some(LoginHarness::Opencode),
        "hermes" => Some(LoginHarness::Hermes),
        _ => None,
    }
}

pub(crate) fn validate_login_id(raw: &str) -> Result<String, AccountsBridgeError> {
    static LOGIN_ID_RE: OnceLock<Regex> = OnceLock::new();
    let re = LOGIN_ID_RE.get_or_init(|| Regex::new(r"^login_[A-Za-z0-9_-]{8,64}$").unwrap());
    let trimmed = raw.trim();
    if !re.is_match(trimmed) {
        return Err(AccountsBridgeError::invalid_params("invalid loginId"));
    }
    Ok(trimmed.to_string())
}

/// Syntactic-only validation for an optional outbound CLI proxy URL.
/// Permits `http://`, `https://`, `socks5://`, `socks5h://` with non-empty host and optional port;
/// refuses embedded `user:pass@` credentials so proxy secrets are never stored or logged.
pub(crate) fn validate_proxy_url(raw: &str) -> Result<String, AccountsBridgeError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 512 {
        return Err(AccountsBridgeError::invalid_params(
            "proxyUrl must be 1..=512 characters",
        ));
    }
    if trimmed
        .chars()
        .any(|c| c.is_control() || c.is_whitespace())
    {
        return Err(AccountsBridgeError::invalid_params(
            "proxyUrl must not contain whitespace or control characters",
        ));
    }
    let Some(sep) = trimmed.find("://") else {
        return Err(AccountsBridgeError::invalid_params(
            "proxyUrl must include scheme (http://, https://, socks5://, or socks5h://)",
        ));
    };
    if sep == 0 {
        return Err(AccountsBridgeError::invalid_params(
            "proxyUrl must include scheme (http://, https://, socks5://, or socks5h://)",
        ));
    }
    let scheme = trimmed[..sep].to_ascii_lowercase();
    if !matches!(scheme.as_str(), "http" | "https" | "socks5" | "socks5h") {
        return Err(AccountsBridgeError::invalid_params(format!(
            "unsupported proxyUrl scheme '{}' (expected http, https, socks5, or socks5h)",
            &trimmed[..sep]
        )));
    }
    let rest = &trimmed[sep + 3..];
    if rest.contains(['?', '#', '\\']) {
        return Err(AccountsBridgeError::invalid_params(
            "proxyUrl must not contain path, query, fragment, or backslash characters",
        ));
    }
    let authority = rest.strip_suffix('/').unwrap_or(rest);
    if authority.is_empty() || authority.contains('/') {
        return Err(AccountsBridgeError::invalid_params(
            "proxyUrl must be scheme://host[:port] with no path",
        ));
    }
    if authority.contains('@') {
        return Err(AccountsBridgeError::invalid_params(
            "proxyUrl must not embed credentials (user:pass@)",
        ));
    }
    let (host, port_str, is_ipv6) = if let Some(inner) = authority.strip_prefix('[') {
        let Some(close_idx) = inner.find(']') else {
            return Err(AccountsBridgeError::invalid_params(
                "proxyUrl has invalid IPv6 host",
            ));
        };
        if close_idx == 0 {
            return Err(AccountsBridgeError::invalid_params(
                "proxyUrl has invalid IPv6 host",
            ));
        }
        let h = &inner[..close_idx];
        let tail = &inner[close_idx + 1..];
        let p = if tail.is_empty() {
            None
        } else if let Some(p) = tail.strip_prefix(':') {
            Some(p)
        } else {
            return Err(AccountsBridgeError::invalid_params(
                "proxyUrl has invalid characters after IPv6 host",
            ));
        };
        (h, p, true)
    } else if let Some(last_colon) = authority.rfind(':') {
        let h = &authority[..last_colon];
        if h.contains(':') {
            return Err(AccountsBridgeError::invalid_params(
                "proxyUrl IPv6 hosts must be wrapped in brackets",
            ));
        }
        (h, Some(&authority[last_colon + 1..]), false)
    } else {
        (authority, None, false)
    };
    if host.is_empty() {
        return Err(AccountsBridgeError::invalid_params(
            "proxyUrl host must not be empty",
        ));
    }
    let valid_host = if is_ipv6 {
        host.parse::<std::net::Ipv6Addr>().is_ok()
    } else {
        !host.starts_with('.')
            && !host.ends_with('.')
            && !host.contains("..")
            && host
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'-')
    };
    if !valid_host {
        return Err(AccountsBridgeError::invalid_params(
            "proxyUrl contains an invalid host",
        ));
    }
    if let Some(port_s) = port_str {
        if port_s.is_empty() || !port_s.bytes().all(|b| b.is_ascii_digit()) {
            return Err(AccountsBridgeError::invalid_params(format!(
                "proxyUrl has invalid port '{port_s}'"
            )));
        }
        let port: u32 = port_s.parse().unwrap_or(0);
        if port == 0 || port > 65535 {
            return Err(AccountsBridgeError::invalid_params(
                "proxyUrl port must be between 1 and 65535",
            ));
        }
    }
    Ok(format!("{scheme}://{authority}"))
}

pub(crate) fn strip_ansi_escape_codes(text: &str) -> String {
    static ANSI_RE: OnceLock<Regex> = OnceLock::new();
    let re = ANSI_RE.get_or_init(|| {
        Regex::new(r"\x1b(?:\[[0-9;?]*[ -/]*[@-~]|\][^\x07\x1b]*(?:\x07|\x1b\\))").unwrap()
    });
    re.replace_all(text, "").into_owned()
}

fn percent_decode_once(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            let h1 = (bytes[i + 1] as char).to_digit(16);
            let h2 = (bytes[i + 2] as char).to_digit(16);
            if let (Some(a), Some(b)) = (h1, h2) {
                out.push(((a << 4) | b) as u8);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn is_rfc3986_url_char(b: u8) -> bool {
    b.is_ascii_alphanumeric()
        || matches!(
            b,
            b'-' | b'.'
                | b'_'
                | b'~'
                | b':'
                | b'/'
                | b'?'
                | b'#'
                | b'['
                | b']'
                | b'@'
                | b'!'
                | b'$'
                | b'&'
                | b'\''
                | b'('
                | b')'
                | b'*'
                | b'+'
                | b','
                | b';'
                | b'='
                | b'%'
        )
}

fn is_forbidden_signin_host(host: &str) -> bool {
    let lower = host.trim_end_matches('.').to_ascii_lowercase();
    if lower.is_empty()
        || lower.starts_with('[')
        || lower.ends_with(']')
        || !lower.contains('.')
        || lower.contains("..")
        || lower.starts_with('.')
        || lower.starts_with('-')
        || lower.ends_with('-')
    {
        return true;
    }
    if !lower
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'-')
    {
        return true;
    }
    if lower.parse::<IpAddr>().is_ok() {
        return true;
    }
    if lower == "localhost"
        || lower.ends_with(".localhost")
        || lower.ends_with(".local")
        || lower.ends_with(".internal")
        || lower.ends_with(".home.arpa")
    {
        return true;
    }
    // Reject decimal/octal/hex integer-only IPv4 shorthands (e.g. 2130706433 or 0x7f.1).
    let labels: Vec<&str> = lower.split('.').collect();
    if labels.iter().all(|lbl| {
        !lbl.is_empty()
            && (lbl.bytes().all(|b| b.is_ascii_digit())
                || lbl
                    .strip_prefix("0x")
                    .is_some_and(|hex_part| !hex_part.is_empty() && hex_part.bytes().all(|b| b.is_ascii_hexdigit())))
    }) {
        return true;
    }
    false
}

fn is_url_wrapper_char(c: char) -> bool {
    matches!(
        c,
        '(' | ')' | '[' | ']' | '<' | '>' | '"' | '\'' | ',' | ';' | '.'
    )
}

fn trim_sign_in_url_token(raw: &str) -> &str {
    let mut s = raw;
    loop {
        let before = s;
        if let Some(rest) = s.strip_prefix(r#"\""#).or_else(|| s.strip_prefix("^\"")) {
            s = rest;
        } else if let Some(first) = s.chars().next() {
            if is_url_wrapper_char(first) {
                s = &s[first.len_utf8()..];
            }
        }
        if let Some(rest) = s.strip_suffix(r#"\""#).or_else(|| s.strip_suffix("^\"")) {
            s = rest;
        } else if let Some(last) = s.chars().next_back() {
            if is_url_wrapper_char(last) {
                s = &s[..s.len() - last.len_utf8()];
            }
        }
        if s == before {
            break;
        }
    }
    s
}

fn normalize_cmd_url_escapes(raw: &str) -> String {
    // cmd can quote any character, even a hex digit inside %HH. Require evidence
    // of shell quoting so an isolated caret in ordinary text remains invalid.
    let escaped = raw.as_bytes().windows(2).any(|pair| {
        (pair[0] == b'^' && pair[1].is_ascii_punctuation()) || pair == b"%^"
    });
    let bytes = raw.as_bytes();
    let mut caret_clean = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if escaped && bytes[i] == b'^' && i + 1 < bytes.len() {
            // Two cmd layers encode ^& as ^^^&. A literal ^^ still decodes
            // to a caret, which the URL character check rejects.
            i += if bytes[i..].starts_with(b"^^^") && i + 3 < bytes.len() {
                3
            } else {
                1
            };
        }
        caret_clean.push(bytes[i]);
        i += 1;
    }
    // Pass 2: collapse cmd.exe doubled percent escapes (%%HH where HH are ASCII hex digits -> %HH).
    let mut out = Vec::with_capacity(caret_clean.len());
    let mut j = 0;
    while j < caret_clean.len() {
        if caret_clean[j] == b'%'
            && j + 3 < caret_clean.len()
            && caret_clean[j + 1] == b'%'
            && caret_clean[j + 2].is_ascii_hexdigit()
            && caret_clean[j + 3].is_ascii_hexdigit()
        {
            out.push(b'%');
            out.push(caret_clean[j + 2]);
            out.push(caret_clean[j + 3]);
            j += 4;
            continue;
        }
        out.push(caret_clean[j]);
        j += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn has_explicit_default_port(raw: &str, scheme: &str) -> bool {
    let Some(after_scheme) = raw.split_once("://").map(|(_, rest)| rest) else {
        return false;
    };
    let authority = after_scheme.split(['/', '?', '#']).next().unwrap_or("");
    let expected = match scheme {
        "http" => ":80",
        "https" => ":443",
        _ => return false,
    };
    authority.ends_with(expected)
}

fn is_loopback_callback_url(raw: &str) -> bool {
    let Ok(parsed) = Url::parse(raw) else {
        return false;
    };
    let scheme = parsed.scheme();
    if scheme != "http" && scheme != "https" {
        return false;
    }
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return false;
    }
    let has_valid_port = match parsed.port() {
        Some(0) => false,
        Some(_) => true,
        None => has_explicit_default_port(raw, scheme),
    };
    if !has_valid_port {
        return false;
    }
    match parsed.host() {
        Some(Host::Domain(d)) => d.eq_ignore_ascii_case("localhost"),
        Some(Host::Ipv4(addr)) => addr == std::net::Ipv4Addr::LOCALHOST,
        Some(Host::Ipv6(addr)) => addr == std::net::Ipv6Addr::LOCALHOST,
        None => false,
    }
}

fn has_localhost_redirect_uri(parsed: &Url) -> bool {
    let mut found_redirect_uri = false;
    for (key, val) in parsed.query_pairs() {
        if key == "redirect_uri" {
            found_redirect_uri = true;
            if !is_loopback_callback_url(&val) {
                return false;
            }
        }
    }
    found_redirect_uri
}

pub(crate) fn extract_safe_sign_in_url(text: &str) -> Option<String> {
    extract_safe_sign_in_url_inner(text, None)
}

pub(crate) fn extract_safe_sign_in_url_for_harness(
    text: &str,
    harness: LoginHarness,
) -> Option<String> {
    extract_safe_sign_in_url_inner(text, Some(harness))
}

fn extract_safe_sign_in_url_inner(text: &str, harness: Option<LoginHarness>) -> Option<String> {
    let plain = strip_ansi_escape_codes(text);
    for raw in plain.split_whitespace() {
        let trimmed = trim_sign_in_url_token(raw);
        let normalized = normalize_cmd_url_escapes(trimmed);
        let cleaned = normalized.as_str();
        if !cleaned.starts_with("https://") || cleaned.len() <= "https://a.b".len() {
            continue;
        }
        if cleaned.len() > 2048
            || cleaned.contains('\\')
            || !cleaned.bytes().all(is_rfc3986_url_char)
        {
            continue;
        }
        let decoded1 = percent_decode_once(cleaned);
        let decoded2 = percent_decode_once(&decoded1);
        let lower_raw = cleaned.to_ascii_lowercase();
        let lower_dec1 = decoded1.to_ascii_lowercase();
        let lower_dec2 = decoded2.to_ascii_lowercase();
        if FORBIDDEN_URL_PATTERNS.iter().any(|pat| {
            lower_raw.contains(pat) || lower_dec1.contains(pat) || lower_dec2.contains(pat)
        }) {
            continue;
        }
        let Ok(parsed) = Url::parse(cleaned) else {
            continue;
        };
        if parsed.scheme() != "https"
            || !parsed.username().is_empty()
            || parsed.password().is_some()
            || parsed.port() == Some(0)
        {
            continue;
        }
        let Some(host) = parsed.host_str() else {
            continue;
        };
        if is_forbidden_signin_host(host) {
            continue;
        }
        if harness == Some(LoginHarness::Claude) && !has_localhost_redirect_uri(&parsed) {
            continue;
        }
        return Some(cleaned.to_string());
    }
    None
}

pub(crate) fn extract_device_code(text: &str) -> Option<String> {
    static QUERY_CODE_RE: OnceLock<Regex> = OnceLock::new();
    static BODY_CODE_RE: OnceLock<Regex> = OnceLock::new();
    let plain = strip_ansi_escape_codes(text);
    let qre = QUERY_CODE_RE
        .get_or_init(|| Regex::new(r"(?i)[?&]user_code=([A-Z0-9]{4,5}-[A-Z0-9]{4,5})\b").unwrap());
    if let Some(caps) = qre.captures(&plain) {
        if let Some(m) = caps.get(1) {
            let candidate = m.as_str().to_ascii_uppercase();
            if candidate.bytes().any(|b| b.is_ascii_uppercase()) {
                return Some(candidate);
            }
        }
    }
    let lower = plain.to_ascii_lowercase();
    let has_context = [
        "code",
        "enter",
        "device",
        "verify",
        "activation",
        "one-time",
    ]
    .iter()
    .any(|w| lower.contains(w));
    if !has_context {
        return None;
    }
    let bre = BODY_CODE_RE.get_or_init(|| Regex::new(r"\b[A-Z0-9]{4,5}-[A-Z0-9]{4,5}\b").unwrap());
    for m in bre.find_iter(&plain) {
        let candidate = m.as_str();
        if candidate.bytes().any(|b| b.is_ascii_uppercase()) {
            return Some(candidate.to_string());
        }
    }
    None
}

/// Redact credentials, tokens, API keys, URL userinfo, secret query params, and JSON-embedded
/// secrets from arbitrary text, stripping ANSI escapes and ASCII control characters.
/// Preserves empty input as `""` (suitable for non-login RPCs and JSON string leaves).
pub(crate) fn redact_secrets_in_text(raw: &str) -> String {
    static BEARER_RE: OnceLock<Regex> = OnceLock::new();
    static BASIC_RE: OnceLock<Regex> = OnceLock::new();
    static SK_RE: OnceLock<Regex> = OnceLock::new();
    static AIZA_RE: OnceLock<Regex> = OnceLock::new();
    static GH_RE: OnceLock<Regex> = OnceLock::new();
    static JWT_RE: OnceLock<Regex> = OnceLock::new();
    static URL_USERINFO_RE: OnceLock<Regex> = OnceLock::new();
    static QUERY_SECRET_RE: OnceLock<Regex> = OnceLock::new();
    static JSON_SECRET_RE: OnceLock<Regex> = OnceLock::new();

    if raw.is_empty() {
        return String::new();
    }
    let stripped = strip_ansi_escape_codes(raw);
    let no_ctrl: String = stripped
        .chars()
        .filter_map(|c| {
            if c == '\n' || c == '\r' || c == '\t' {
                Some(' ')
            } else if c.is_control() {
                None
            } else {
                Some(c)
            }
        })
        .collect();
    let s1 = BEARER_RE
        .get_or_init(|| Regex::new(r"(?i)\bBearer\s+[A-Za-z0-9._\-+/=]{8,}").unwrap())
        .replace_all(&no_ctrl, "Bearer [REDACTED]");
    let s2 = BASIC_RE
        .get_or_init(|| Regex::new(r"(?i)\bBasic\s+[A-Za-z0-9._\-+/=]{8,}").unwrap())
        .replace_all(&s1, "Basic [REDACTED]");
    let s3 = SK_RE
        .get_or_init(|| {
            Regex::new(
                r"(?i)\bsk-(?:(?:ant|proj|live|test|svcacct|admin|or-v1)-)?[A-Za-z0-9_\-]{8,}",
            )
            .unwrap()
        })
        .replace_all(&s2, "[REDACTED]");
    let s4 = AIZA_RE
        .get_or_init(|| Regex::new(r"\bAIza[0-9A-Za-z_\-]{20,}").unwrap())
        .replace_all(&s3, "[REDACTED]");
    let s5 = GH_RE
        .get_or_init(|| Regex::new(r"\bgh[pousr]_[A-Za-z0-9]{20,}").unwrap())
        .replace_all(&s4, "[REDACTED]");
    let s6 = JWT_RE
        .get_or_init(|| {
            Regex::new(r"\beyJ[A-Za-z0-9_\-]{10,}\.[A-Za-z0-9_\-]{10,}\.[A-Za-z0-9_\-]{6,}")
                .unwrap()
        })
        .replace_all(&s5, "[REDACTED]");
    let s7 = URL_USERINFO_RE
        .get_or_init(|| Regex::new(r"(?i)([a-z][a-z0-9+.\-]*://)[^\s/@:]+:[^\s/@]+@").unwrap())
        .replace_all(&s6, "${1}[REDACTED]@");
    let s8 = QUERY_SECRET_RE
        .get_or_init(|| {
            Regex::new(r"(?i)([?&](?:access_token|refresh_token|id_token|api_key|apikey|client_secret|password|passwd|secret|token|code_verifier)=)[^&\s]+").unwrap()
        })
        .replace_all(&s7, "${1}[REDACTED]");
    let s9 = JSON_SECRET_RE
        .get_or_init(|| {
            Regex::new(r#"(?i)("(?:access_?token|refresh_?token|id_?token|api_?key|client_?secret|password|passwd|secret|token|authorization|cookie|private_?key)"\s*:\s*)"[^"]+""#).unwrap()
        })
        .replace_all(&s8, r#"${1}"[REDACTED]""#);
    s9.into_owned()
}

pub(crate) fn sanitize_login_error(raw: &str) -> String {
    static WS_RE: OnceLock<Regex> = OnceLock::new();
    let redacted = redact_secrets_in_text(raw);
    let collapsed = WS_RE
        .get_or_init(|| Regex::new(r"\s+").unwrap())
        .replace_all(&redacted, " ")
        .trim()
        .to_string();
    if collapsed.is_empty() {
        return "sign-in failed".to_string();
    }
    if collapsed.chars().count() > 240 {
        let prefix: String = collapsed.chars().take(237).collect();
        format!("{prefix}...")
    } else {
        collapsed
    }
}

pub(crate) fn describe_sign_in_end(
    harness: LoginHarness,
    output: &str,
    exit_code: Option<i32>,
) -> String {
    static EMAIL_RE: OnceLock<Regex> = OnceLock::new();
    let label = harness.label();
    let plain = strip_ansi_escape_codes(output);
    let reported = plain
        .lines()
        .map(str::trim)
        .filter(|line| {
            let lower = line.to_ascii_lowercase();
            lower.starts_with("error") || lower.starts_with("failed")
        })
        .next_back();
    if let Some(line) = reported {
        let lower = line.to_ascii_lowercase();
        if lower.contains("access_denied") {
            return format!(
                "The {label} sign-in was declined in the browser. Start the sign-in again."
            );
        }
        if lower.contains("timed out")
            || lower.contains("timeout")
            || lower.contains("deadline exceeded")
        {
            return format!("{label} stopped waiting for the browser. Start the sign-in again.");
        }
        let cleaned = line
            .strip_prefix("Error:")
            .or_else(|| line.strip_prefix("error:"))
            .or_else(|| line.strip_prefix("ERROR:"))
            .unwrap_or(line)
            .trim();
        let no_email = EMAIL_RE
            .get_or_init(|| Regex::new(r"\S+@\S+").unwrap())
            .replace_all(cleaned, "[address]");
        return sanitize_login_error(&format!(
            "The {label} sign-in ended before it was complete: {no_email}. Start the sign-in again."
        ));
    }
    let detail = match exit_code {
        Some(code) => format!("the program ended with code {code}"),
        None => "the program was stopped".to_string(),
    };
    format!("The {label} sign-in ended before it was complete: {detail}. Start the sign-in again.")
}

fn is_executable_file_for_platform(path: &Path, windows: bool) -> bool {
    let Ok(meta) = fs::metadata(path) else {
        return false;
    };
    if !meta.is_file() {
        return false;
    }
    if windows {
        return true;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        (meta.permissions().mode() & 0o111) != 0
    }
    #[cfg(not(unix))]
    {
        true
    }
}

fn find_env_var<'a>(source_env: &'a [(String, String)], wanted: &str, windows: bool) -> Option<&'a str> {
    source_env
        .iter()
        .rev()
        .find(|(k, _)| {
            if windows {
                k.eq_ignore_ascii_case(wanted)
            } else {
                k == wanted
            }
        })
        .map(|(_, v)| v.as_str())
}

fn resolve_on_path_in(
    bin_name: &str,
    source_env: &[(String, String)],
    windows: bool,
) -> Option<PathBuf> {
    let path_sep = if windows { ';' } else { ':' };
    let path_env = find_env_var(source_env, "PATH", windows).unwrap_or("");
    let mut dirs: Vec<PathBuf> = path_env
        .split(path_sep)
        .map(|s| if windows { s.trim().trim_matches('"') } else { s })
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
        .collect();
    if let Some(home) = find_env_var(source_env, "HOME", windows)
        .filter(|v| !v.is_empty())
        .or_else(|| find_env_var(source_env, "USERPROFILE", windows).filter(|v| !v.is_empty()))
    {
        let home_path = PathBuf::from(home);
        dirs.push(home_path.join(".local").join("bin"));
        dirs.push(home_path.join(".bun").join("bin"));
    }
    if windows {
        if let Some(appdata) = find_env_var(source_env, "APPDATA", true).filter(|v| !v.is_empty()) {
            dirs.push(PathBuf::from(appdata).join("npm"));
        }
    }
    let mut seen = HashSet::new();
    for dir in dirs {
        let dedupe_key = if windows {
            dir.to_string_lossy().to_ascii_lowercase()
        } else {
            dir.to_string_lossy().into_owned()
        };
        if !seen.insert(dedupe_key) {
            continue;
        }
        if windows {
            for ext in ["exe", "cmd", "bat"] {
                let with_ext = dir.join(format!("{bin_name}.{ext}"));
                if is_executable_file_for_platform(&with_ext, true) {
                    return Some(with_ext);
                }
            }
        }
        let full = dir.join(bin_name);
        if is_executable_file_for_platform(&full, windows) {
            return Some(full);
        }
    }
    None
}

pub(crate) fn resolve_harness_binary_in(
    harness: LoginHarness,
    source_env: &[(String, String)],
    windows: bool,
) -> Option<PathBuf> {
    if let Some(override_bin) = find_env_var(source_env, harness.bin_env(), windows) {
        let trimmed = override_bin.trim();
        if !trimmed.is_empty() {
            let candidate = PathBuf::from(trimmed);
            if candidate.is_absolute() {
                return is_executable_file_for_platform(&candidate, windows).then_some(candidate);
            }
            return resolve_on_path_in(trimmed, source_env, windows);
        }
    }
    resolve_on_path_in(harness.default_bin(), source_env, windows)
}

pub(crate) fn resolved_claude_bin_for_env(
    source_env: &[(String, String)],
    windows: bool,
) -> Option<String> {
    if let Some(explicit) = find_env_var(source_env, "NEXUS_ACCOUNTS_CLAUDE_BIN", windows) {
        let trimmed = explicit.trim();
        if !trimmed.is_empty() {
            return Some(trimmed.to_string());
        }
    }
    resolve_harness_binary_in(LoginHarness::Claude, source_env, windows)
        .map(|p| p.to_string_lossy().into_owned())
}

pub(crate) fn resolve_harness_binary(harness: LoginHarness) -> Option<PathBuf> {
    let source_env: Vec<(String, String)> = std::env::vars().collect();
    resolve_harness_binary_in(harness, &source_env, cfg!(windows))
}

pub(crate) async fn discover_registered_login_harnesses(
    state: &AppState,
) -> Vec<LoginHarnessDescriptor> {
    let installed: Vec<LoginHarness> = HARNESS_CATALOG
        .iter()
        .copied()
        .filter(|h| resolve_harness_binary(*h).is_some())
        .collect();
    if installed.is_empty() {
        return Vec::new();
    }

    let mut registered = HashSet::new();

    if let Ok(raw) = std::env::var("NEXUS_REGISTERED_HARNESSES") {
        for part in raw.split(',') {
            if let Some(h) = canonical_login_harness(part) {
                registered.insert(h);
            }
        }
    }

    if let Ok(mut rows) = state
        .store
        .identity_conn()
        .query(
            "SELECT DISTINCT harness FROM agent_runtimes WHERE harness IS NOT NULL AND harness != ''",
            (),
        )
        .await
    {
        while let Ok(Some(row)) = rows.next().await {
            if let Ok(raw) = row.get::<String>(0) {
                if let Some(h) = canonical_login_harness(&raw) {
                    registered.insert(h);
                }
            }
        }
    }

    let plugin_token = accounts_provider_db_token(Some(&state.plugin_manager));
    if let Ok((accounts, _, _)) =
        list_accounts_via_provider(Path::new(state.nexus_home()), plugin_token.as_deref()).await
    {
        for acc in accounts {
            let active = acc.get("status").and_then(Value::as_str) == Some("active");
            if active {
                if let Some(h) = acc
                    .get("harness")
                    .and_then(Value::as_str)
                    .and_then(canonical_login_harness)
                {
                    registered.insert(h);
                }
            }
        }
    }

    let visible: Vec<LoginHarness> = if !registered.is_empty() {
        installed
            .into_iter()
            .filter(|h| registered.contains(h))
            .collect()
    } else {
        installed
    };

    visible
        .into_iter()
        .map(|h| LoginHarnessDescriptor {
            harness: h,
            label: h.label(),
            modes: h.modes().to_vec(),
            default_mode: h.default_mode(),
        })
        .collect()
}

fn format_iso_utc(epoch_ms: i64) -> String {
    chrono::DateTime::from_timestamp_millis(epoch_ms)
        .unwrap_or_else(chrono::Utc::now)
        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

fn capture_timeout_from_env() -> Duration {
    if let Ok(raw) = std::env::var("NEXUS_LOGIN_CAPTURE_TIMEOUT_MS") {
        if let Ok(ms) = raw.trim().parse::<u64>() {
            return Duration::from_millis(ms.clamp(500, 30_000));
        }
    }
    Duration::from_millis(DEFAULT_CAPTURE_TIMEOUT_MS)
}

fn login_ttl_ms_from_env() -> i64 {
    if let Ok(raw) = std::env::var("NEXUS_LOGIN_TTL_MS") {
        if let Ok(ms) = raw.trim().parse::<i64>() {
            return ms.clamp(1_000, DEFAULT_LOGIN_TTL_MS);
        }
    }
    DEFAULT_LOGIN_TTL_MS
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LoginLifecycle {
    Starting,
    Pending,
    Completing,
    Succeeded,
    Failed,
    Expired,
    Cancelled,
}

impl LoginLifecycle {
    fn is_active(self) -> bool {
        matches!(self, Self::Starting | Self::Pending | Self::Completing)
    }

    fn to_public_state(self) -> LoginState {
        match self {
            Self::Starting | Self::Pending | Self::Completing => LoginState::Pending,
            Self::Succeeded => LoginState::Succeeded,
            Self::Failed => LoginState::Failed,
            Self::Expired => LoginState::Expired,
            Self::Cancelled => LoginState::Cancelled,
        }
    }
}

struct InternalLoginSession {
    login_id: String,
    harness: LoginHarness,
    mode: LoginMode,
    account_id: String,
    created: bool,
    initial_auth_revision: u64,
    lifecycle: LoginLifecycle,
    account_label: Option<String>,
    expected_handle: Option<Option<String>>,
    account: Option<Value>,
    url: Option<String>,
    user_code: Option<String>,
    argv: Option<Vec<String>>,
    command_display: Option<String>,
    expires_at_ms: i64,
    expires_at: String,
    finished_at_ms: Option<i64>,
    error: Option<String>,
    child_pid: Option<u32>,
    shim_dir: Option<PathBuf>,
    cancel_tx: watch::Sender<bool>,
    monitor_task: Option<JoinHandle<()>>,
}

impl InternalLoginSession {
    fn to_snapshot(&self) -> LoginSessionSnapshot {
        LoginSessionSnapshot {
            login_id: self.login_id.clone(),
            state: self.lifecycle.to_public_state(),
            harness: self.harness,
            mode: self.mode,
            account_id: self.account_id.clone(),
            account_label: self.account_label.clone(),
            expected_handle: self.expected_handle.clone(),
            account: self.account.clone(),
            url: self.url.clone(),
            user_code: self.user_code.clone(),
            argv: self.argv.clone(),
            command_display: self.command_display.clone(),
            expires_at: self.expires_at.clone(),
            error: self.error.clone(),
        }
    }
}

/// RAII reservation guard ensuring an in-flight `Starting` slot is removed if `start()` errors or
/// its future is dropped before completing registration.
struct StartReservationGuard {
    sessions: Arc<Mutex<HashMap<String, InternalLoginSession>>>,
    login_id: String,
    armed: bool,
}

impl StartReservationGuard {
    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for StartReservationGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let mut guard = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(sess) = guard.get(&self.login_id) {
            if sess.lifecycle == LoginLifecycle::Starting {
                guard.remove(&self.login_id);
            }
        }
    }
}

/// RAII guard for an actively capturing child process and its shim directory so dropping `start()`
/// mid-capture never orphans the child or leaks temp shim files.
struct CaptureProcessGuard {
    child: Option<tokio::process::Child>,
    child_pid: Option<u32>,
    shim_dir: Option<PathBuf>,
}

impl CaptureProcessGuard {
    fn disarm(&mut self) -> (Option<tokio::process::Child>, Option<u32>, Option<PathBuf>) {
        (self.child.take(), self.child_pid.take(), self.shim_dir.take())
    }
}

impl Drop for CaptureProcessGuard {
    fn drop(&mut self) {
        if let Some(pid) = self.child_pid.take() {
            send_signal_to_pid_group(pid, true);
        }
        if let Some(mut child) = self.child.take() {
            let _ = child.start_kill();
        }
        if let Some(dir) = self.shim_dir.take() {
            let _ = fs::remove_dir_all(&dir);
        }
    }
}

#[derive(Debug)]
enum CaptureFailure {
    PortBusy,
    Error(AccountsBridgeError),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RemovalBlockReason {
    SigningIn,
    AlreadyRemoving,
}

/// RAII per-account removal guard preventing concurrent `accounts.login.start` and
/// `accounts.remove` races for the same `account_id`.
pub(crate) struct AccountRemovalGuard {
    removing: Arc<Mutex<HashSet<String>>>,
    account_id: String,
}

impl Drop for AccountRemovalGuard {
    fn drop(&mut self) {
        let mut guard = self.removing.lock().unwrap_or_else(|e| e.into_inner());
        guard.remove(&self.account_id);
    }
}

pub struct AccountLoginManager {
    sessions: Arc<Mutex<HashMap<String, InternalLoginSession>>>,
    removing_accounts: Arc<Mutex<HashSet<String>>>,
    core_events: Arc<CoreEventHub>,
}

impl Drop for AccountLoginManager {
    fn drop(&mut self) {
        let mut guard = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        for (_, session) in guard.drain() {
            let _ = session.cancel_tx.send(true);
            if let Some(pid) = session.child_pid {
                send_signal_to_pid_group(pid, true);
            }
            if let Some(task) = session.monitor_task {
                task.abort();
            }
            if let Some(dir) = session.shim_dir {
                let _ = fs::remove_dir_all(&dir);
            }
        }
    }
}

impl AccountLoginManager {
    pub fn new(core_events: Arc<CoreEventHub>) -> Self {
        Self {
            sessions: Arc::new(Mutex::new(HashMap::new())),
            removing_accounts: Arc::new(Mutex::new(HashSet::new())),
            core_events,
        }
    }

    pub(crate) fn is_signing_in(&self, account_id: &str) -> bool {
        self.prune_expired_terminal_sessions();
        let current_ms = now();
        let guard = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        Self::is_signing_in_locked(&guard, account_id, current_ms)
    }

    fn is_signing_in_locked(
        guard: &HashMap<String, InternalLoginSession>,
        account_id: &str,
        current_ms: i64,
    ) -> bool {
        guard.values().any(|s| {
            s.account_id == account_id
                && match s.lifecycle {
                    LoginLifecycle::Starting | LoginLifecycle::Completing => true,
                    LoginLifecycle::Pending => current_ms < s.expires_at_ms,
                    _ => false,
                }
        })
    }

    /// Atomically claim exclusive removal rights for `account_id` while no sign-in is active.
    pub(crate) fn try_begin_removal(
        &self,
        account_id: &str,
    ) -> Result<AccountRemovalGuard, RemovalBlockReason> {
        self.prune_expired_terminal_sessions();
        let current_ms = now();
        let sessions_guard = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        if Self::is_signing_in_locked(&sessions_guard, account_id, current_ms) {
            return Err(RemovalBlockReason::SigningIn);
        }
        let mut removing_guard = self
            .removing_accounts
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if !removing_guard.insert(account_id.to_string()) {
            return Err(RemovalBlockReason::AlreadyRemoving);
        }
        Ok(AccountRemovalGuard {
            removing: Arc::clone(&self.removing_accounts),
            account_id: account_id.to_string(),
        })
    }

    pub(crate) async fn start(
        &self,
        nexus_home: &Path,
        plugin_manager: Option<&Arc<PluginManager>>,
        req: StartLoginRequest,
    ) -> Result<LoginSessionSnapshot, AccountsBridgeError> {
        self.prune_expired_terminal_sessions();

        let bin_path = resolve_harness_binary(req.harness).ok_or_else(|| {
            AccountsBridgeError::invalid_params(format!(
                "{} CLI is not installed on this node",
                req.harness.as_str()
            ))
        })?;

        // Check Hermes CLI subcommand BEFORE staging a new pending_signin account.
        let hermes_cli_sub = if req.harness == LoginHarness::Hermes {
            Some(accounts_provider_cli_subcommand(nexus_home).ok_or_else(|| {
                AccountsBridgeError::unavailable(
                    "enabled accounts provider does not declare a valid CLI subcommand for terminal sign-in",
                )
            })?)
        } else {
            None
        };

        // Cancel any prior pending login targeting the same existing accountId.
        if let Some(ref target_id) = req.account_id {
            let existing_ids: Vec<String> = {
                let guard = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
                guard
                    .values()
                    .filter(|s| s.lifecycle == LoginLifecycle::Pending && s.account_id == *target_id)
                    .map(|s| s.login_id.clone())
                    .collect()
            };
            for old_id in existing_ids {
                let _ = self.cancel(nexus_home, plugin_manager, &old_id).await;
            }
        }

        let mut rand_bytes = [0u8; 12];
        crate::daemon::daemon_ipc::fill_csprng_bytes(&mut rand_bytes);
        let login_id = format!("login_{}", hex::encode(rand_bytes));
        let ttl_ms = login_ttl_ms_from_env();
        let expires_at_ms = now().saturating_add(ttl_ms);
        let expires_at = format_iso_utc(expires_at_ms);

        // Atomically reserve a `Starting` slot under the lock BEFORE calling `prepareLogin`
        // so concurrent starts cannot exceed `MAX_PENDING_SESSIONS` or race on the same account.
        let (cancel_tx, _cancel_rx) = watch::channel(false);
        {
            let mut guard = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
            let removing_guard = self
                .removing_accounts
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let active_count = guard.values().filter(|s| s.lifecycle.is_active()).count();
            if active_count >= MAX_PENDING_SESSIONS {
                return Err(AccountsBridgeError::unavailable(
                    "too many concurrent account sign-in flows in progress",
                ));
            }
            if let Some(ref target_id) = req.account_id {
                if removing_guard.contains(target_id) {
                    return Err(AccountsBridgeError::unavailable(
                        "account removal is currently in progress",
                    ));
                }
                if guard
                    .values()
                    .any(|s| s.lifecycle.is_active() && s.account_id == *target_id)
                {
                    return Err(AccountsBridgeError::unavailable(
                        "a sign-in for this account is already in progress",
                    ));
                }
            }
            guard.insert(
                login_id.clone(),
                InternalLoginSession {
                    login_id: login_id.clone(),
                    harness: req.harness,
                    mode: req.harness.default_mode(),
                    account_id: req.account_id.clone().unwrap_or_default(),
                    created: false,
                    initial_auth_revision: 0,
                    lifecycle: LoginLifecycle::Starting,
                    account_label: req.label.clone(),
                    expected_handle: None,
                    account: None,
                    url: None,
                    user_code: None,
                    argv: None,
                    command_display: None,
                    expires_at_ms,
                    expires_at: expires_at.clone(),
                    finished_at_ms: None,
                    error: None,
                    child_pid: None,
                    shim_dir: None,
                    cancel_tx,
                    monitor_task: None,
                },
            );
        }
        let mut reservation = StartReservationGuard {
            sessions: Arc::clone(&self.sessions),
            login_id: login_id.clone(),
            armed: true,
        };

        let plugin_token = accounts_provider_db_token(plugin_manager);
        let mut prepared = prepare_login_via_provider(
            nexus_home,
            plugin_token.as_deref(),
            req.harness.as_str(),
            req.label.as_deref(),
            req.account_id.as_deref(),
            req.proxy_url.as_ref().map(|o| o.as_deref()),
        )
        .await?;

        let safe_account_id = match validate_safe_id(&prepared.account_id, "accountId") {
            Ok(id) => id,
            Err(err) => {
                if prepared.created {
                    let _ = abort_pending_login_via_provider(
                        nexus_home,
                        plugin_token.as_deref(),
                        &prepared.account_id,
                    )
                    .await;
                }
                return Err(err);
            }
        };
        prepared.account_id = safe_account_id.clone();

        // Record the resolved `account_id` in the `Starting` reservation immediately so
        // `is_signing_in(&safe_account_id)` blocks `accounts.remove` throughout capture.
        let blocked_by_removal = {
            let mut guard = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
            let removing_guard = self
                .removing_accounts
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if removing_guard.contains(&safe_account_id) {
                true
            } else {
                if let Some(slot) = guard.get_mut(&login_id) {
                    slot.account_id = safe_account_id.clone();
                    slot.created = prepared.created;
                    slot.initial_auth_revision = prepared.auth_revision;
                    slot.account_label = Some(prepared.account_label.clone());
                    slot.expected_handle = Some(prepared.expected_handle.clone());
                }
                false
            }
        };
        if blocked_by_removal {
            if prepared.created {
                let _ = abort_pending_login_via_provider(
                    nexus_home,
                    plugin_token.as_deref(),
                    &safe_account_id,
                )
                .await;
            }
            return Err(AccountsBridgeError::unavailable(
                "account removal is currently in progress",
            ));
        }

        if let Some(cli_sub) = hermes_cli_sub {
            let argv = vec![
                "nexus".to_string(),
                cli_sub,
                "signin".to_string(),
                safe_account_id.clone(),
            ];
            let command_display = argv.join(" ");
            let (cancel_tx, cancel_rx) = watch::channel(false);
            let session = InternalLoginSession {
                login_id: login_id.clone(),
                harness: req.harness,
                mode: LoginMode::Terminal,
                account_id: safe_account_id,
                created: prepared.created,
                initial_auth_revision: prepared.auth_revision,
                lifecycle: LoginLifecycle::Pending,
                account_label: Some(prepared.account_label.clone()),
                expected_handle: Some(prepared.expected_handle.clone()),
                account: None,
                url: None,
                user_code: None,
                argv: Some(argv),
                command_display: Some(command_display),
                expires_at_ms,
                expires_at,
                finished_at_ms: None,
                error: None,
                child_pid: None,
                shim_dir: None,
                cancel_tx,
                monitor_task: None,
            };
            let snap = session.to_snapshot();
            {
                let mut guard = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
                guard.insert(login_id.clone(), session);
            }
            reservation.disarm();
            self.arm_terminal_ttl_watcher(
                nexus_home.to_path_buf(),
                plugin_manager.cloned(),
                login_id.clone(),
                ttl_ms,
                cancel_rx,
            );
            self.publish_login_event("login_started", &snap);
            return Ok(snap);
        }

        let want_device_code = req.harness == LoginHarness::Opencode
            || (req.harness == LoginHarness::Codex && req.prefer_device_code);

        let launched = Box::pin(self.launch_vendor_flow_with_fallback(
            nexus_home,
            plugin_manager,
            &login_id,
            req.harness,
            &bin_path,
            &prepared,
            want_device_code,
            expires_at_ms,
            &expires_at,
        ))
        .await;

        match launched {
            Ok(snap) => {
                reservation.disarm();
                self.publish_login_event(
                    if snap.state == LoginState::Succeeded {
                        "login_succeeded"
                    } else {
                        "login_started"
                    },
                    &snap,
                );
                Ok(snap)
            }
            Err(err) => {
                if prepared.created {
                    let _ = abort_pending_login_via_provider(
                        nexus_home,
                        plugin_token.as_deref(),
                        &prepared.account_id,
                    )
                    .await;
                }
                Err(err)
            }
        }
    }

    pub(crate) async fn get_status(
        &self,
        nexus_home: &Path,
        plugin_manager: Option<&Arc<PluginManager>>,
        login_id: &str,
    ) -> Result<LoginSessionSnapshot, AccountsBridgeError> {
        self.prune_expired_terminal_sessions();

        let (needs_expire, terminal_check) = {
            let guard = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
            let Some(session) = guard.get(login_id) else {
                return Err(AccountsBridgeError::not_found(format!(
                    "login session '{login_id}' not found"
                )));
            };
            if session.lifecycle == LoginLifecycle::Pending && now() >= session.expires_at_ms {
                (true, None)
            } else if session.lifecycle == LoginLifecycle::Pending
                && session.mode == LoginMode::Terminal
            {
                (
                    false,
                    Some((
                        session.account_id.clone(),
                        session.created,
                        session.initial_auth_revision,
                    )),
                )
            } else {
                return Ok(session.to_snapshot());
            }
        };

        if needs_expire {
            self.expire_session(nexus_home, plugin_manager, login_id)
                .await;
        } else if let Some((account_id, created, initial_rev)) = terminal_check {
            let plugin_token = accounts_provider_db_token(plugin_manager);
            if let Ok(detail) =
                get_account_via_provider(nexus_home, plugin_token.as_deref(), &account_id).await
            {
                let is_active = detail.get("status").and_then(Value::as_str) == Some("active");
                let rev = detail
                    .get("authRevision")
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                if is_active && (created || rev > initial_rev) {
                    let updated_snap = {
                        let mut guard = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
                        if let Some(session) = guard.get_mut(login_id) {
                            if session.lifecycle == LoginLifecycle::Pending {
                                session.lifecycle = LoginLifecycle::Succeeded;
                                session.account_label = detail
                                    .get("label")
                                    .and_then(Value::as_str)
                                    .map(str::to_string)
                                    .or_else(|| session.account_label.clone());
                                session.expected_handle = Some(
                                    detail
                                        .get("expectedHandle")
                                        .and_then(Value::as_str)
                                        .map(str::to_string),
                                );
                                session.account = Some(detail);
                                session.finished_at_ms = Some(now());
                                let _ = session.cancel_tx.send(true);
                                Some(session.to_snapshot())
                            } else {
                                None
                            }
                        } else {
                            None
                        }
                    };
                    if let Some(snap) = updated_snap {
                        self.publish_login_event("login_succeeded", &snap);
                        return Ok(snap);
                    }
                }
            }
        }

        let guard = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        guard
            .get(login_id)
            .map(InternalLoginSession::to_snapshot)
            .ok_or_else(|| {
                AccountsBridgeError::not_found(format!("login session '{login_id}' not found"))
            })
    }

    pub(crate) async fn cancel(
        &self,
        nexus_home: &Path,
        plugin_manager: Option<&Arc<PluginManager>>,
        login_id: &str,
    ) -> Result<LoginSessionSnapshot, AccountsBridgeError> {
        let (snap, transitioned, abort_account_id) = {
            let mut guard = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
            let Some(session) = guard.get_mut(login_id) else {
                return Err(AccountsBridgeError::not_found(format!(
                    "login session '{login_id}' not found"
                )));
            };
            if session.lifecycle == LoginLifecycle::Pending {
                session.lifecycle = LoginLifecycle::Cancelled;
                session.error = Some("The sign-in was cancelled.".to_string());
                session.finished_at_ms = Some(now());
                let _ = session.cancel_tx.send(true);
                let abort_id = session.created.then(|| session.account_id.clone());
                (session.to_snapshot(), true, abort_id)
            } else {
                (session.to_snapshot(), false, None)
            }
        };

        if transitioned {
            if let Some(account_id) = abort_account_id {
                let plugin_token = accounts_provider_db_token(plugin_manager);
                let _ = abort_pending_login_via_provider(
                    nexus_home,
                    plugin_token.as_deref(),
                    &account_id,
                )
                .await;
            }
            self.publish_login_event("login_cancelled", &snap);
        }
        Ok(snap)
    }

    async fn expire_session(
        &self,
        nexus_home: &Path,
        plugin_manager: Option<&Arc<PluginManager>>,
        login_id: &str,
    ) {
        let (snap, abort_account_id) = {
            let mut guard = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
            let Some(session) = guard.get_mut(login_id) else {
                return;
            };
            if session.lifecycle != LoginLifecycle::Pending {
                return;
            }
            session.lifecycle = LoginLifecycle::Expired;
            session.error =
                Some("The sign-in was not finished in time. Start the sign-in again.".to_string());
            session.finished_at_ms = Some(now());
            let _ = session.cancel_tx.send(true);
            let abort_id = session.created.then(|| session.account_id.clone());
            (session.to_snapshot(), abort_id)
        };
        if let Some(account_id) = abort_account_id {
            let plugin_token = accounts_provider_db_token(plugin_manager);
            let _ =
                abort_pending_login_via_provider(nexus_home, plugin_token.as_deref(), &account_id)
                    .await;
        }
        self.publish_login_event("login_expired", &snap);
    }

    fn arm_terminal_ttl_watcher(
        &self,
        nexus_home: PathBuf,
        plugin_manager: Option<Arc<PluginManager>>,
        login_id: String,
        ttl_ms: i64,
        mut cancel_rx: watch::Receiver<bool>,
    ) {
        let sessions = Arc::clone(&self.sessions);
        let core_events = Arc::clone(&self.core_events);
        let login_id_bg = login_id.clone();
        let task = tokio::spawn(async move {
            let delay = Duration::from_millis(ttl_ms.max(50) as u64);
            let cancelled = async {
                if *cancel_rx.borrow() {
                    return;
                }
                let _ = cancel_rx.changed().await;
            };
            tokio::select! {
                _ = cancelled => return,
                _ = tokio::time::sleep(delay) => {}
            }
            let (snap, abort_id) = {
                let mut guard = sessions.lock().unwrap_or_else(|e| e.into_inner());
                let Some(session) = guard.get_mut(&login_id_bg) else {
                    return;
                };
                if session.lifecycle != LoginLifecycle::Pending {
                    return;
                }
                session.lifecycle = LoginLifecycle::Expired;
                session.error = Some(
                    "The sign-in was not finished in time. Start the sign-in again.".to_string(),
                );
                session.finished_at_ms = Some(now());
                let abort_id = session.created.then(|| session.account_id.clone());
                (session.to_snapshot(), abort_id)
            };
            if let Some(account_id) = abort_id {
                let plugin_token = accounts_provider_db_token(plugin_manager.as_ref());
                let _ = abort_pending_login_via_provider(
                    &nexus_home,
                    plugin_token.as_deref(),
                    &account_id,
                )
                .await;
            }
            emit_login_event(&core_events, "login_expired", &snap);
        });
        let mut guard = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(session) = guard.get_mut(&login_id) {
            session.monitor_task = Some(task);
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn launch_vendor_flow_with_fallback(
        &self,
        nexus_home: &Path,
        plugin_manager: Option<&Arc<PluginManager>>,
        login_id: &str,
        harness: LoginHarness,
        bin_path: &Path,
        prepared: &PreparedLoginData,
        want_device_code: bool,
        expires_at_ms: i64,
        expires_at: &str,
    ) -> Result<LoginSessionSnapshot, AccountsBridgeError> {
        if harness == LoginHarness::Codex && !want_device_code {
            match Box::pin(self.spawn_and_capture_vendor_flow(
                nexus_home,
                plugin_manager,
                login_id,
                harness,
                bin_path,
                &["login"],
                LoginMode::Browser,
                prepared,
                expires_at_ms,
                expires_at,
            ))
            .await
            {
                Ok(snap) => return Ok(snap),
                Err(CaptureFailure::PortBusy) => {
                    return Box::pin(self.spawn_and_capture_vendor_flow(
                        nexus_home,
                        plugin_manager,
                        login_id,
                        harness,
                        bin_path,
                        &["login", "--device-auth"],
                        LoginMode::DeviceCode,
                        prepared,
                        expires_at_ms,
                        expires_at,
                    ))
                    .await
                    .map_err(|f| match f {
                        CaptureFailure::PortBusy => AccountsBridgeError::unavailable(
                            "Codex sign-in could not bind its callback port",
                        ),
                        CaptureFailure::Error(e) => e,
                    });
                }
                Err(CaptureFailure::Error(err)) => return Err(err),
            }
        }

        let args: &[&str] = match harness {
            LoginHarness::Claude => &["auth", "login"],
            LoginHarness::Codex => &["login", "--device-auth"],
            LoginHarness::Opencode => &[
                "auth",
                "login",
                "opencode",
                "--method",
                "device",
                "--standalone",
            ],
            LoginHarness::Antigravity | LoginHarness::Hermes => &["login"],
        };
        let mode = if want_device_code {
            LoginMode::DeviceCode
        } else {
            LoginMode::Browser
        };
        Box::pin(self.spawn_and_capture_vendor_flow(
            nexus_home,
            plugin_manager,
            login_id,
            harness,
            bin_path,
            args,
            mode,
            prepared,
            expires_at_ms,
            expires_at,
        ))
        .await
        .map_err(|f| match f {
            CaptureFailure::PortBusy => AccountsBridgeError::unavailable(format!(
                "{} sign-in callback port is already in use",
                harness.label()
            )),
            CaptureFailure::Error(e) => e,
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn spawn_and_capture_vendor_flow(
        &self,
        nexus_home: &Path,
        plugin_manager: Option<&Arc<PluginManager>>,
        login_id: &str,
        harness: LoginHarness,
        bin_path: &Path,
        args: &[&str],
        mode: LoginMode,
        prepared: &PreparedLoginData,
        expires_at_ms: i64,
        expires_at: &str,
    ) -> Result<LoginSessionSnapshot, CaptureFailure> {
        let shim_dir = create_browser_capture_shim().map_err(CaptureFailure::Error)?;
        let captured_url_file = shim_dir.join("captured-url.txt");
        let capture_script = if cfg!(windows) {
            shim_dir.join("capture-browser.cmd")
        } else {
            shim_dir.join("capture-browser.sh")
        };

        let child_env =
            match build_scrubbed_login_env(harness, prepared, &shim_dir, &capture_script) {
                Ok(env) => env,
                Err(err) => {
                    let _ = fs::remove_dir_all(&shim_dir);
                    return Err(CaptureFailure::Error(err));
                }
            };

        let mut cmd = Command::new(bin_path);
        cmd.args(args)
            .env_clear()
            .envs(&child_env)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        #[cfg(unix)]
        {
            cmd.process_group(0);
        }

        let mut child = match cmd.spawn() {
            Ok(c) => c,
            Err(err) => {
                let _ = fs::remove_dir_all(&shim_dir);
                return Err(CaptureFailure::Error(AccountsBridgeError::unavailable(
                    sanitize_login_error(&format!(
                        "failed launching {} login: {err}",
                        harness.as_str()
                    )),
                )));
            }
        };
        let child_pid = child.id();

        let output_buf = Arc::new(Mutex::new(String::new()));
        let output_notify = Arc::new(Notify::new());

        if let Some(stdout) = child.stdout.take() {
            spawn_output_reader(stdout, Arc::clone(&output_buf), Arc::clone(&output_notify));
        }
        if let Some(stderr) = child.stderr.take() {
            spawn_output_reader(stderr, Arc::clone(&output_buf), Arc::clone(&output_notify));
        }

        let mut capture_guard = CaptureProcessGuard {
            child: Some(child),
            child_pid,
            shim_dir: Some(shim_dir.clone()),
        };

        let capture_deadline = tokio::time::Instant::now() + capture_timeout_from_env();
        let mut captured_url: Option<String> = None;
        let mut captured_code: Option<String> = None;
        let mut early_exit: Option<std::process::ExitStatus> = None;

        loop {
            let mut rejected_browser_address = false;
            if captured_url.is_none() {
                if let Ok(raw_file) = fs::read_to_string(&captured_url_file) {
                    if raw_file.ends_with('\n') {
                        captured_url = extract_safe_sign_in_url_for_harness(&raw_file, harness);
                        rejected_browser_address = harness == LoginHarness::Claude
                            && captured_url.is_none()
                            && raw_file.contains("https://");
                    }
                }
            }
            {
                let buf = output_buf.lock().unwrap_or_else(|e| e.into_inner());
                if captured_url.is_none() {
                    if let Some(last_nl) = buf.rfind('\n') {
                        captured_url =
                            extract_safe_sign_in_url_for_harness(&buf[..=last_nl], harness);
                    }
                }
                if mode == LoginMode::DeviceCode && captured_code.is_none() {
                    captured_code = extract_device_code(&buf)
                        .or_else(|| captured_url.as_deref().and_then(extract_device_code));
                }
            }

            let ready = match mode {
                LoginMode::DeviceCode => captured_url.is_some() && captured_code.is_some(),
                LoginMode::Browser | LoginMode::Terminal => captured_url.is_some(),
            };
            if ready {
                break;
            }

            // A manual link on stdout can precede the browser handoff. Only a
            // complete address from the helper establishes a rejected handoff.
            if rejected_browser_address {
                return Err(CaptureFailure::Error(AccountsBridgeError::unavailable(
                    "Nexus received Claude’s sign-in address but could not verify it. Update Claude Code, then try again.",
                )));
            }

            if let Some(ref mut c) = capture_guard.child {
                if let Ok(Some(status)) = c.try_wait() {
                    tokio::time::sleep(Duration::from_millis(30)).await;
                    if captured_url.is_none() {
                        if let Ok(raw_file) = fs::read_to_string(&captured_url_file) {
                            captured_url = extract_safe_sign_in_url_for_harness(&raw_file, harness);
                        }
                    }
                    {
                        let buf = output_buf.lock().unwrap_or_else(|e| e.into_inner());
                        if captured_url.is_none() {
                            captured_url = extract_safe_sign_in_url_for_harness(&buf, harness);
                        }
                        if mode == LoginMode::DeviceCode && captured_code.is_none() {
                            captured_code = extract_device_code(&buf)
                                .or_else(|| captured_url.as_deref().and_then(extract_device_code));
                        }
                    }
                    early_exit = Some(status);
                    break;
                }
            }

            let now_inst = tokio::time::Instant::now();
            if now_inst >= capture_deadline {
                let raw_captured = fs::read_to_string(&captured_url_file).unwrap_or_default();
                let saw_non_local_claude_url = harness == LoginHarness::Claude
                    && (extract_safe_sign_in_url(&raw_captured).is_some()
                        || extract_safe_sign_in_url(
                            &output_buf.lock().unwrap_or_else(|e| e.into_inner()),
                        )
                        .is_some());
                if let Some(pid) = capture_guard.child_pid {
                    send_signal_to_pid_group(pid, true);
                }
                if let Some(mut c) = capture_guard.child.take() {
                    let _ = c.kill().await;
                    let _ = c.wait().await;
                }
                capture_guard.child_pid = None;
                if let Some(dir) = capture_guard.shim_dir.take() {
                    let _ = fs::remove_dir_all(&dir);
                }
                let secs = capture_timeout_from_env().as_secs();
                let detail = if mode == LoginMode::DeviceCode {
                    format!(
                        "{} login did not emit a device sign-in URL and code within {secs}s",
                        harness.as_str()
                    )
                } else if harness == LoginHarness::Claude && saw_non_local_claude_url {
                    format!(
                        "Claude sign-in did not open a local callback address within {secs}s (only a manual paste-code link was shown). Start the sign-in again."
                    )
                } else if harness == LoginHarness::Claude {
                    format!(
                        "Claude sign-in did not provide a local callback address within {secs}s. Start the sign-in again."
                    )
                } else {
                    format!(
                        "{} login did not emit a sign-in URL within {secs}s",
                        harness.as_str()
                    )
                };
                return Err(CaptureFailure::Error(AccountsBridgeError::unavailable(
                    detail,
                )));
            }

            let step = Duration::from_millis(50).min(capture_deadline - now_inst);
            tokio::select! {
                _ = output_notify.notified() => {}
                _ = tokio::time::sleep(step) => {}
            }
        }

        let (child_opt, child_pid, shim_dir_opt) = capture_guard.disarm();
        let shim_dir = shim_dir_opt.unwrap_or(shim_dir);

        if let Some(status) = early_exit {
            let _ = fs::remove_dir_all(&shim_dir);
            if status.success() {
                let plugin_token = accounts_provider_db_token(plugin_manager);
                let account = complete_login_via_provider(
                    nexus_home,
                    plugin_token.as_deref(),
                    &prepared.account_id,
                )
                    .await
                    .map_err(CaptureFailure::Error)?;
                let (cancel_tx, _cancel_rx) = watch::channel(false);
                let session = InternalLoginSession {
                    login_id: login_id.to_string(),
                    harness,
                    mode,
                    account_id: prepared.account_id.clone(),
                    created: prepared.created,
                    initial_auth_revision: prepared.auth_revision,
                    lifecycle: LoginLifecycle::Succeeded,
                    account_label: account
                        .get("label")
                        .and_then(Value::as_str)
                        .map(str::to_string)
                        .or_else(|| Some(prepared.account_label.clone())),
                    expected_handle: Some(
                        account
                            .get("expectedHandle")
                            .and_then(Value::as_str)
                            .map(str::to_string),
                    ),
                    account: Some(account),
                    url: captured_url,
                    user_code: captured_code,
                    argv: None,
                    command_display: None,
                    expires_at_ms,
                    expires_at: expires_at.to_string(),
                    finished_at_ms: Some(now()),
                    error: None,
                    child_pid: None,
                    shim_dir: None,
                    cancel_tx,
                    monitor_task: None,
                };
                let snap = session.to_snapshot();
                let mut guard = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
                guard.insert(login_id.to_string(), session);
                return Ok(snap);
            }
            let buf_text = output_buf.lock().unwrap_or_else(|e| e.into_inner()).clone();
            if harness == LoginHarness::Codex && mode == LoginMode::Browser {
                let lower = buf_text.to_ascii_lowercase();
                if lower.contains("1455")
                    || lower.contains("address already in use")
                    || lower.contains("eaddrinuse")
                    || lower.contains("bind")
                {
                    return Err(CaptureFailure::PortBusy);
                }
            }
            return Err(CaptureFailure::Error(AccountsBridgeError::unavailable(
                describe_sign_in_end(harness, &buf_text, status.code()),
            )));
        }

        let mut child = child_opt.ok_or_else(|| {
            let _ = fs::remove_dir_all(&shim_dir);
            CaptureFailure::Error(AccountsBridgeError::unavailable(
                "sign-in child process handle unavailable",
            ))
        })?;

        let (cancel_tx, mut cancel_rx) = watch::channel(false);
        let session = InternalLoginSession {
            login_id: login_id.to_string(),
            harness,
            mode,
            account_id: prepared.account_id.clone(),
            created: prepared.created,
            initial_auth_revision: prepared.auth_revision,
            lifecycle: LoginLifecycle::Pending,
            account_label: Some(prepared.account_label.clone()),
            expected_handle: Some(prepared.expected_handle.clone()),
            account: None,
            url: captured_url,
            user_code: captured_code,
            argv: None,
            command_display: None,
            expires_at_ms,
            expires_at: expires_at.to_string(),
            finished_at_ms: None,
            error: None,
            child_pid,
            shim_dir: Some(shim_dir.clone()),
            cancel_tx,
            monitor_task: None,
        };
        let snap = session.to_snapshot();
        {
            let mut guard = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
            guard.insert(login_id.to_string(), session);
        }

        // Background task supervises the running login CLI until completion, failure, TTL, or cancel.
        // All child termination (`SIGTERM -> 500ms -> SIGKILL -> reap`) happens strictly here while
        // the `Child` handle is still owned (never after reaping), preventing PID-reuse kills.
        let sessions_bg = Arc::clone(&self.sessions);
        let core_events_bg = Arc::clone(&self.core_events);
        let nexus_home_bg = nexus_home.to_path_buf();
        let plugin_manager_bg = plugin_manager.cloned();
        let login_id_bg = login_id.to_string();
        let account_id_bg = prepared.account_id.clone();
        let created_bg = prepared.created;
        let ttl_wait_ms = (expires_at_ms - now()).max(50) as u64;

        let monitor_task = tokio::spawn(async move {
            let wait_cancelled = async {
                if *cancel_rx.borrow() {
                    return;
                }
                let _ = cancel_rx.changed().await;
            };
            let outcome = tokio::select! {
                _ = wait_cancelled => {
                    terminate_and_reap_child(&mut child, child_pid).await;
                    let _ = fs::remove_dir_all(&shim_dir);
                    let mut guard = sessions_bg.lock().unwrap_or_else(|e| e.into_inner());
                    if let Some(s) = guard.get_mut(&login_id_bg) {
                        s.child_pid = None;
                        s.shim_dir = None;
                    }
                    None
                }
                _ = tokio::time::sleep(Duration::from_millis(ttl_wait_ms)) => {
                    terminate_and_reap_child(&mut child, child_pid).await;
                    let _ = fs::remove_dir_all(&shim_dir);
                    Some(MonitorOutcome::Expired)
                }
                waited = child.wait() => {
                    {
                        let mut guard = sessions_bg.lock().unwrap_or_else(|e| e.into_inner());
                        if let Some(s) = guard.get_mut(&login_id_bg) {
                            s.child_pid = None;
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(30)).await;
                    let _ = fs::remove_dir_all(&shim_dir);
                    match waited {
                        Ok(status) if status.success() => Some(MonitorOutcome::ExitedOk),
                        Ok(status) => {
                            let buf = output_buf.lock().unwrap_or_else(|e| e.into_inner()).clone();
                            Some(MonitorOutcome::ExitedFail(describe_sign_in_end(
                                harness,
                                &buf,
                                status.code(),
                            )))
                        }
                        Err(err) => Some(MonitorOutcome::ExitedFail(sanitize_login_error(
                            &format!("sign-in process error: {err}"),
                        ))),
                    }
                }
            };

            let Some(outcome) = outcome else {
                return;
            };

            match outcome {
                MonitorOutcome::Expired => {
                    let updated = {
                        let mut guard = sessions_bg.lock().unwrap_or_else(|e| e.into_inner());
                        if let Some(s) = guard.get_mut(&login_id_bg) {
                            if s.lifecycle == LoginLifecycle::Pending {
                                s.lifecycle = LoginLifecycle::Expired;
                                s.error = Some(
                                    "The sign-in was not finished in time. Start the sign-in again."
                                        .to_string(),
                                );
                                s.finished_at_ms = Some(now());
                                s.child_pid = None;
                                s.shim_dir = None;
                                Some(s.to_snapshot())
                            } else {
                                None
                            }
                        } else {
                            None
                        }
                    };
                    if let Some(snap) = updated {
                        if created_bg {
                            let plugin_token =
                                accounts_provider_db_token(plugin_manager_bg.as_ref());
                            let _ = abort_pending_login_via_provider(
                                &nexus_home_bg,
                                plugin_token.as_deref(),
                                &account_id_bg,
                            )
                            .await;
                        }
                        emit_login_event(&core_events_bg, "login_expired", &snap);
                    }
                }
                MonitorOutcome::ExitedOk => {
                    // Atomically claim `Pending -> Completing` so `cancel()` / `expire_session()`
                    // cannot race with `complete_login_via_provider`.
                    let claimed = {
                        let mut guard = sessions_bg.lock().unwrap_or_else(|e| e.into_inner());
                        if let Some(s) = guard.get_mut(&login_id_bg) {
                            if s.lifecycle == LoginLifecycle::Pending {
                                s.lifecycle = LoginLifecycle::Completing;
                                s.child_pid = None;
                                s.shim_dir = None;
                                true
                            } else {
                                false
                            }
                        } else {
                            false
                        }
                    };
                    if !claimed {
                        return;
                    }
                    let plugin_token = accounts_provider_db_token(plugin_manager_bg.as_ref());
                    match complete_login_via_provider(
                        &nexus_home_bg,
                        plugin_token.as_deref(),
                        &account_id_bg,
                    )
                    .await
                    {
                        Ok(account) => {
                            let updated = {
                                let mut guard =
                                    sessions_bg.lock().unwrap_or_else(|e| e.into_inner());
                                if let Some(s) = guard.get_mut(&login_id_bg) {
                                    if s.lifecycle == LoginLifecycle::Completing {
                                        s.lifecycle = LoginLifecycle::Succeeded;
                                        s.account_label = account
                                            .get("label")
                                            .and_then(Value::as_str)
                                            .map(str::to_string)
                                            .or_else(|| s.account_label.clone());
                                        s.expected_handle = Some(
                                            account
                                                .get("expectedHandle")
                                                .and_then(Value::as_str)
                                                .map(str::to_string),
                                        );
                                        s.account = Some(account);
                                        s.finished_at_ms = Some(now());
                                        Some(s.to_snapshot())
                                    } else {
                                        None
                                    }
                                } else {
                                    None
                                }
                            };
                            if let Some(snap) = updated {
                                emit_login_event(&core_events_bg, "login_succeeded", &snap);
                            }
                        }
                        Err(err) => {
                            let reason = err
                                .message
                                .strip_prefix("probe failed: ")
                                .unwrap_or(&err.message)
                                .to_string();
                            let updated = {
                                let mut guard =
                                    sessions_bg.lock().unwrap_or_else(|e| e.into_inner());
                                if let Some(s) = guard.get_mut(&login_id_bg) {
                                    if s.lifecycle == LoginLifecycle::Completing {
                                        s.lifecycle = LoginLifecycle::Failed;
                                        s.error = Some(sanitize_login_error(&reason));
                                        s.finished_at_ms = Some(now());
                                        Some(s.to_snapshot())
                                    } else {
                                        None
                                    }
                                } else {
                                    None
                                }
                            };
                            if let Some(snap) = updated {
                                if created_bg {
                                    let plugin_token =
                                        accounts_provider_db_token(plugin_manager_bg.as_ref());
                                    let _ = abort_pending_login_via_provider(
                                        &nexus_home_bg,
                                        plugin_token.as_deref(),
                                        &account_id_bg,
                                    )
                                    .await;
                                }
                                emit_login_event(&core_events_bg, "login_failed", &snap);
                            }
                        }
                    }
                }
                MonitorOutcome::ExitedFail(reason) => {
                    let updated = {
                        let mut guard = sessions_bg.lock().unwrap_or_else(|e| e.into_inner());
                        if let Some(s) = guard.get_mut(&login_id_bg) {
                            if s.lifecycle == LoginLifecycle::Pending {
                                s.lifecycle = LoginLifecycle::Failed;
                                s.error = Some(sanitize_login_error(&reason));
                                s.finished_at_ms = Some(now());
                                s.child_pid = None;
                                s.shim_dir = None;
                                Some(s.to_snapshot())
                            } else {
                                None
                            }
                        } else {
                            None
                        }
                    };
                    if let Some(snap) = updated {
                        if created_bg {
                            let plugin_token =
                                accounts_provider_db_token(plugin_manager_bg.as_ref());
                            let _ = abort_pending_login_via_provider(
                                &nexus_home_bg,
                                plugin_token.as_deref(),
                                &account_id_bg,
                            )
                            .await;
                        }
                        emit_login_event(&core_events_bg, "login_failed", &snap);
                    }
                }
            }
        });

        let mut guard = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(session) = guard.get_mut(login_id) {
            session.monitor_task = Some(monitor_task);
        }

        Ok(snap)
    }

    fn prune_expired_terminal_sessions(&self) {
        let current = now();
        let mut guard = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        guard.retain(|_, s| {
            s.lifecycle.is_active()
                || s.finished_at_ms
                    .is_none_or(|fin| current.saturating_sub(fin) <= TERMINAL_RETENTION_MS)
        });
    }

    fn publish_login_event(&self, reason: &str, snap: &LoginSessionSnapshot) {
        emit_login_event(&self.core_events, reason, snap);
    }
}

enum MonitorOutcome {
    Expired,
    ExitedOk,
    ExitedFail(String),
}

fn emit_login_event(core_events: &CoreEventHub, reason: &str, snap: &LoginSessionSnapshot) {
    let mut payload = json!({
        "reason": reason,
        "accountId": snap.account_id,
        "loginId": snap.login_id,
        "harness": snap.harness,
        "loginState": snap.state,
    });
    scrub_sensitive_fields(&mut payload);
    core_events.publish_accounts_changed(payload, now());
}

fn spawn_output_reader<R>(mut reader: R, buf: Arc<Mutex<String>>, notify: Arc<Notify>)
where
    R: tokio::io::AsyncRead + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        let mut chunk = [0u8; 2048];
        loop {
            match reader.read(&mut chunk).await {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    let piece = String::from_utf8_lossy(&chunk[..n]);
                    {
                        let mut guard = buf.lock().unwrap_or_else(|e| e.into_inner());
                        if guard.len() < MAX_OUTPUT_BUFFER_BYTES {
                            for ch in piece.chars() {
                                if guard.len() + ch.len_utf8() > MAX_OUTPUT_BUFFER_BYTES {
                                    break;
                                }
                                guard.push(ch);
                            }
                        }
                    }
                    notify.notify_waiters();
                }
            }
        }
        notify.notify_waiters();
    });
}

struct ShimDirCleanup(Option<PathBuf>);
impl Drop for ShimDirCleanup {
    fn drop(&mut self) {
        if let Some(dir) = self.0.take() {
            let _ = fs::remove_dir_all(&dir);
        }
    }
}

fn write_private_executable_file(path: &Path, content: &str) -> Result<(), AccountsBridgeError> {
    let mut opts = OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        opts.mode(0o700);
    }
    let mut file = opts
        .open(path)
        .map_err(|_| AccountsBridgeError::unavailable("failed creating browser capture script"))?;
    file.write_all(content.as_bytes())
        .map_err(|_| AccountsBridgeError::unavailable("failed writing browser capture script"))?;
    Ok(())
}

pub(crate) fn windows_browser_capture_cmd_script() -> &'static str {
    "@echo off\r\nsetlocal DisableDelayedExpansion\r\nset \"OUT=%~dp0captured-url.txt\"\r\nsetlocal EnableDelayedExpansion\r\nset \"LINE=!CMDCMDLINE!\"\r\nif defined LINE if not \"!LINE:https://=!\"==\"!LINE!\" goto got_cmd\r\nendlocal\r\n:loop\r\nif \"%~1\"==\"\" goto done\r\nset \"ARG=%~1\"\r\nsetlocal EnableDelayedExpansion\r\n>> \"!OUT!\" echo(!ARG!\r\nendlocal\r\nshift\r\ngoto loop\r\n:got_cmd\r\nset \"LINE=!LINE:^&=&!\"\r\n>> \"!OUT!\" echo(!LINE!\r\nendlocal\r\n:done\r\nexit /b 0\r\n"
}

fn create_browser_capture_shim() -> Result<PathBuf, AccountsBridgeError> {
    let mut rand_bytes = [0u8; 12];
    crate::daemon::daemon_ipc::fill_csprng_bytes(&mut rand_bytes);
    let dir = std::env::temp_dir().join(format!("nexus-login-shim-{}", hex::encode(rand_bytes)));
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt as _;
        builder.mode(0o700);
    }
    builder
        .create(&dir)
        .map_err(|_| AccountsBridgeError::unavailable("failed creating browser capture shim"))?;
    let mut cleanup = ShimDirCleanup(Some(dir.clone()));

    #[cfg(unix)]
    {
        let capture_script = dir.join("capture-browser.sh");
        let script_body = "#!/bin/sh\ndir=$(dirname \"$0\")\nprintf '%s\\n' \"$@\" > \"$dir/captured-url.txt\"\nexit 0\n";
        write_private_executable_file(&capture_script, script_body)?;
        for alias in ["xdg-open", "open"] {
            let alias_path = dir.join(alias);
            let alias_body =
                "#!/bin/sh\ndir=$(dirname \"$0\")\nexec \"$dir/capture-browser.sh\" \"$@\"\n";
            write_private_executable_file(&alias_path, alias_body)?;
        }
    }

    #[cfg(windows)]
    {
        let capture_cmd = dir.join("capture-browser.cmd");
        write_private_executable_file(&capture_cmd, windows_browser_capture_cmd_script())?;
    }

    cleanup.0 = None;
    Ok(dir)
}

fn is_protected_unset_key(key: &str) -> bool {
    matches!(
        key.to_ascii_uppercase().as_str(),
        "PATH"
            | "HOME"
            | "USERPROFILE"
            | "BROWSER"
            | "SYSTEMROOT"
            | "COMSPEC"
            | "PATHEXT"
            | "TEMP"
            | "TMP"
            | "WINDIR"
            | "AGY_CLI_DISABLE_AUTO_UPDATE"
    )
}

fn is_forbidden_override_env_key(key: &str) -> bool {
    let upper = key.to_ascii_uppercase();
    if upper.is_empty()
        || upper.starts_with("NEXUS_")
        || upper.starts_with("LD_")
        || upper.starts_with("DYLD_")
        || upper.starts_with("PYTHON")
        || upper.starts_with("PERL")
        || upper.starts_with("RUBY")
        || upper.starts_with("GIT_CONFIG_")
        || upper.starts_with("SSL_CERT_")
        || upper.ends_with("_PROXY")
    {
        return true;
    }
    matches!(
        upper.as_str(),
        "PATH"
            | "BROWSER"
            | "COMSPEC"
            | "PATHEXT"
            | "SYSTEMROOT"
            | "WINDIR"
            | "TEMP"
            | "TMP"
            | "AGY_CLI_DISABLE_AUTO_UPDATE"
            | "NODE_OPTIONS"
            | "NODE_EXTRA_CA_CERTS"
            | "BASH_ENV"
            | "ENV"
            | "IFS"
            | "SHELLOPTS"
            | "PS4"
            | "CURL_CA_BUNDLE"
            | "REQUESTS_CA_BUNDLE"
            | "NO_PROXY"
            | "SSH_AUTH_SOCK"
            | "GIT_SSH_COMMAND"
            | "EDITOR"
            | "VISUAL"
            | "PAGER"
            | "PROMPT_COMMAND"
            | "ZDOTDIR"
            | "FPATH"
            | "CDPATH"
            | "TMPDIR"
    )
}

fn build_scrubbed_login_env(
    harness: LoginHarness,
    prepared: &PreparedLoginData,
    shim_dir: &Path,
    capture_script: &Path,
) -> Result<HashMap<String, String>, AccountsBridgeError> {
    let validated_proxy = match prepared.proxy_url.as_deref().map(str::trim) {
        None | Some("") => None,
        Some(raw) => Some(validate_proxy_url(raw)?),
    };

    let mut env = HashMap::new();
    let path_sep = if cfg!(windows) { ";" } else { ":" };
    let base_path = std::env::var("PATH")
        .or_else(|_| std::env::var("Path"))
        .unwrap_or_else(|_| {
            if cfg!(windows) {
                String::new()
            } else {
                "/usr/local/bin:/usr/bin:/bin".to_string()
            }
        });
    let full_path = if base_path.is_empty() {
        shim_dir.to_string_lossy().into_owned()
    } else {
        format!("{}{path_sep}{base_path}", shim_dir.to_string_lossy())
    };
    env.insert("PATH".to_string(), full_path);
    env.insert("HOME".to_string(), prepared.host_home.clone());
    env.insert(
        "BROWSER".to_string(),
        capture_script.to_string_lossy().into_owned(),
    );
    env.insert("AGY_CLI_DISABLE_AUTO_UPDATE".to_string(), "1".to_string());

    #[cfg(windows)]
    {
        for key in [
            "SystemRoot",
            "SYSTEMROOT",
            "ComSpec",
            "COMSPEC",
            "PATHEXT",
            "TEMP",
            "TMP",
            "USERPROFILE",
            "APPDATA",
            "LOCALAPPDATA",
            "HOMEDRIVE",
            "HOMEPATH",
            "ProgramData",
            "PROGRAMDATA",
            "WINDIR",
            "OS",
            "NUMBER_OF_PROCESSORS",
            "PROCESSOR_ARCHITECTURE",
            "SSL_CERT_FILE",
            "SSL_CERT_DIR",
        ] {
            if let Ok(val) = std::env::var(key) {
                if !val.is_empty() {
                    env.insert(key.to_string(), val);
                }
            }
        }
        env.entry("USERPROFILE".to_string())
            .or_insert_with(|| prepared.host_home.clone());
    }

    for key in [
        "XDG_DATA_HOME",
        "XDG_CONFIG_HOME",
        "XDG_CACHE_HOME",
        "XDG_STATE_HOME",
        "DISPLAY",
        "WAYLAND_DISPLAY",
    ] {
        if let Ok(val) = std::env::var(key) {
            if !val.is_empty() {
                env.insert(key.to_string(), val);
            }
        }
    }

    if let Ok(git_cfg) = std::env::var("GIT_CONFIG_GLOBAL") {
        if !git_cfg.is_empty() {
            env.insert("GIT_CONFIG_GLOBAL".to_string(), git_cfg);
        }
    } else {
        let host_git = Path::new(&prepared.host_home).join(".gitconfig");
        if host_git.is_file() {
            env.insert(
                "GIT_CONFIG_GLOBAL".to_string(),
                host_git.to_string_lossy().into_owned(),
            );
        }
    }

    if harness == LoginHarness::Antigravity
        && !env.contains_key("DISPLAY")
        && !env.contains_key("WAYLAND_DISPLAY")
    {
        env.insert("DISPLAY".to_string(), ":0".to_string());
    }

    for key in &prepared.env_unset {
        if !is_protected_unset_key(key) {
            env.remove(key);
        }
    }
    for (k, v) in &prepared.env_overrides {
        if !is_forbidden_override_env_key(k) {
            env.insert(k.clone(), v.clone());
        }
    }

    for key in [
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "ALL_PROXY",
        "NO_PROXY",
        "http_proxy",
        "https_proxy",
        "all_proxy",
        "no_proxy",
    ] {
        env.remove(key);
    }

    if let Some(ref proxy) = validated_proxy {
        env.insert("HTTPS_PROXY".to_string(), proxy.clone());
        env.insert("HTTP_PROXY".to_string(), proxy.clone());
        env.insert("ALL_PROXY".to_string(), proxy.clone());
        env.insert("https_proxy".to_string(), proxy.clone());
        env.insert("http_proxy".to_string(), proxy.clone());
        env.insert("all_proxy".to_string(), proxy.clone());
        let existing_no_proxy = std::env::var("NO_PROXY")
            .or_else(|_| std::env::var("no_proxy"))
            .unwrap_or_default();
        let mut parts: Vec<String> = existing_no_proxy
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();
        for loopback in ["127.0.0.1", "localhost", "::1"] {
            if !parts.iter().any(|p| p.eq_ignore_ascii_case(loopback)) {
                parts.push(loopback.to_string());
            }
        }
        let no_proxy = parts.join(",");
        env.insert("NO_PROXY".to_string(), no_proxy.clone());
        env.insert("no_proxy".to_string(), no_proxy);
    }

    Ok(env)
}

fn send_signal_to_pid_group(pid: u32, force_kill: bool) {
    #[cfg(unix)]
    {
        if pid > 1 && pid <= i32::MAX as u32 {
            let pgid = -(pid as i32);
            let sig = if force_kill {
                libc::SIGKILL
            } else {
                libc::SIGTERM
            };
            unsafe {
                let _ = libc::kill(pgid, sig);
            }
        }
    }
    #[cfg(windows)]
    {
        let _ = force_kill;
        if pid > 1 {
            let _ = std::process::Command::new("taskkill")
                .args(["/PID", &pid.to_string(), "/T", "/F"])
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn();
        }
    }
}

async fn terminate_and_reap_child(child: &mut tokio::process::Child, pid: Option<u32>) {
    if let Some(p) = pid {
        send_signal_to_pid_group(p, false);
    }
    if tokio::time::timeout(Duration::from_millis(500), child.wait())
        .await
        .is_ok()
    {
        return;
    }
    if let Some(p) = pid {
        send_signal_to_pid_group(p, true);
    }
    let _ = child.kill().await;
    let _ = child.wait().await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    #[test]
    fn claude_url_filter_requires_localhost_redirect_uri_and_strips_extra_quotes() {
        let paste_code_url = "https://claude.ai/oauth/authorize?code=true&client_id=abc&redirect_uri=https%3A%2F%2Fplatform.claude.com%2Foauth%2Fcode%2Fcallback&state=st1";
        let localhost_url = "https://claude.ai/oauth/authorize?code=true&client_id=abc&redirect_uri=http%3A%2F%2Flocalhost%3A54321%2Fcallback&state=st2";
        let loopback_numeric_url = "https://claude.ai/oauth/authorize?code=true&redirect_uri=http%3A%2F%2F127.0.0.1%3A54321%2Fcallback&state=st3";
        let loopback_bracketed_url = "https://claude.ai/oauth/authorize?code=true&redirect_uri=http%3A%2F%2F%5B%3A%3A1%5D%3A54321%2Fcallback&state=st4";
        let evil_host_url = "https://claude.ai/oauth/authorize?redirect_uri=http%3A%2F%2Flocalhost.evil.test%2Fcallback";
        let userinfo_url = "https://claude.ai/oauth/authorize?redirect_uri=http%3A%2F%2Flocalhost%40evil.test%2Fcallback";
        let polluted_url = "https://claude.ai/oauth/authorize?redirect_uri=http%3A%2F%2Flocalhost%3A54321%2Fcallback&redirect_uri=https%3A%2F%2Fplatform.claude.com%2Foauth%2Fcode%2Fcallback";
        let missing_redirect_url = "https://claude.ai/oauth/authorize?code=true&state=no_redirect";

        assert_eq!(
            extract_safe_sign_in_url_for_harness(paste_code_url, LoginHarness::Claude),
            None
        );
        assert_eq!(
            extract_safe_sign_in_url_for_harness(missing_redirect_url, LoginHarness::Claude),
            None
        );
        assert_eq!(
            extract_safe_sign_in_url_for_harness(evil_host_url, LoginHarness::Claude),
            None
        );
        assert_eq!(
            extract_safe_sign_in_url_for_harness(userinfo_url, LoginHarness::Claude),
            None
        );
        assert_eq!(
            extract_safe_sign_in_url_for_harness(polluted_url, LoginHarness::Claude),
            None
        );

        // Combined output with paste-code URL first must skip it and return the localhost callback URL.
        let combined = format!("Visit {paste_code_url}\n{localhost_url}\n");
        assert_eq!(
            extract_safe_sign_in_url_for_harness(&combined, LoginHarness::Claude).as_deref(),
            Some(localhost_url)
        );
        assert_eq!(
            extract_safe_sign_in_url_for_harness(loopback_numeric_url, LoginHarness::Claude)
                .as_deref(),
            Some(loopback_numeric_url)
        );
        assert_eq!(
            extract_safe_sign_in_url_for_harness(loopback_bracketed_url, LoginHarness::Claude)
                .as_deref(),
            Some(loopback_bracketed_url)
        );

        // Shared table of cmd/shell address cases: plain, quoted, escaped quotes, cmd caret &
        // percent escapes, '&' query parameters, and leading spaces before the address.
        let canonical = "https://claude.ai/oauth/authorize?code=true&client_id=abc&redirect_uri=http%3A%2F%2Flocalhost%3A54321%2Fcallback&state=s1%2Bs2";
        let shared_cases: &[(&str, String)] = &[
            ("plain", canonical.to_string()),
            ("cmd_nested_ampersands", canonical.replace('&', "^^^&")),
            ("cmd_quoted_letters", canonical.replace("code=", "co^de^=")),
            (
                "cmd_escaped_query_and_split_percent_codes",
                "https://claude.ai/oauth/authorize^?code^=true^&client_id^=abc^&redirect_uri^=http^%^3A^%^2F^%^2Flocalhost%^3A54321%^2Fcallback^&state^=s1^%^2Bs2".to_string(),
            ),
            ("quoted", format!("\"{canonical}\"")),
            ("double_quoted", format!("\"\"{canonical}\"\"")),
            ("single_quoted", format!("'{canonical}'")),
            ("escaped_quotes_bare", format!("\\\"{canonical}\\\"")),
            ("escaped_quotes_wrapped", format!("\"\\\"{canonical}\\\"\"")),
            (
                "escaped_quotes_asymmetric_cmd",
                format!("\"\"\\\"{canonical}\\\"\"\"\""),
            ),
            (
                "escaped_quotes_double",
                format!("\\\"\\\"{canonical}\\\"\\\""),
            ),
            ("caret_quoted", format!("^\"{canonical}^\"")),
            (
                "cmd_caret_ampersand",
                "https://claude.ai/oauth/authorize?code=true^&client_id=abc^&redirect_uri=http%3A%2F%2Flocalhost%3A54321%2Fcallback^&state=s1%2Bs2".to_string(),
            ),
            (
                "cmd_doubled_percent",
                "https://claude.ai/oauth/authorize?code=true&client_id=abc&redirect_uri=http%%3A%%2F%%2Flocalhost%%3A54321%%2Fcallback&state=s1%%2Bs2".to_string(),
            ),
            (
                "cmd_caret_percent",
                "https://claude.ai/oauth/authorize?code=true^&client_id=abc^&redirect_uri=http^%3A^%2F^%2Flocalhost^%3A54321^%2Fcallback^&state=s1^%2Bs2".to_string(),
            ),
            (
                "cmd_escaped_quotes_caret_and_percent",
                "\"\\\"https://claude.ai/oauth/authorize?code=true^&client_id=abc^&redirect_uri=http%%3A%%2F%%2Flocalhost%%3A54321%%2Fcallback^&state=s1%%2Bs2\\\"\"".to_string(),
            ),
            (
                "cmd_line_with_ampersands",
                format!(
                    "C:\\Windows\\system32\\cmd.exe /d /s /c \"\"C:\\Temp\\capture-browser.cmd\" \"{canonical}\"\""
                ),
            ),
            (
                "cmd_line_with_escaped_quotes",
                format!(
                    "C:\\Windows\\system32\\cmd.exe /d /s /c \"\"C:\\Temp\\capture-browser.cmd\" \"\\\"{canonical}\\\"\"\""
                ),
            ),
            ("space_before_plain", format!("   {canonical}")),
            ("space_before_in_quotes", format!("\" {canonical}\"")),
            (
                "space_before_in_escaped_quotes",
                format!("\"\\\" {canonical}\\\"\""),
            ),
            ("space_after_prefix", format!("Visit:  \" {canonical} \"")),
        ];
        for (name, sample) in shared_cases {
            assert_eq!(
                extract_safe_sign_in_url_for_harness(sample, LoginHarness::Claude).as_deref(),
                Some(canonical),
                "case '{name}' failed for input: {sample}"
            );
        }

        // Malicious backslashes, unknown caret escapes, and secrets hidden behind cmd escapes
        // must still be rejected.
        for rejected in [
            "https://login.example/auth^?redirect_uri^=http%3A%2F%2Flocalhost%3A54321%2Fcallback^&x^=a^^b",
            "https://login.loc^alhost/auth^?redirect_uri^=http^%^3A^%^2F^%^2Flocalhost%^3A54321%^2Fcallback",
            "https://login.example/auth^?redirect_uri^=http^%^3A^%^2F^%^2Flocalhost%^3A54321%^2Fcallback^&access_to^ken^=secret123",
            "https://login.example/auth^?redirect_uri^=http^%^3A^%^2F^%^2Flocalhost.evil.test%^3A54321%^2Fcallback",
            "https://claude.ai/oauth/authorize?redirect_uri=http%3A%2F%2Flocalhost%3A54321%2Fcallback&x=a\\b",
            "https://claude.ai/oauth/authorize?redirect_uri=http%3A%2F%2Flocalhost%3A54321%2Fcallback&x=a^b",
            "https://claude.ai/oauth/authorize?redirect_uri=http%3A%2F%2Flocalhost%3A54321%2Fcallback^&access_token^=secret123",
            "https://claude.ai/oauth/authorize?redirect_uri=http%3A%2F%2Flocalhost%3A54321%2Fcallback&access_token%%3Dsecret123",
        ] {
            assert_eq!(
                extract_safe_sign_in_url_for_harness(rejected, LoginHarness::Claude),
                None,
                "must reject unsafe URL: {rejected}"
            );
        }

        // Real URL parser edge cases: fragment-only, percent-encoded parameter names,
        // portless loopback, port 0, and non-127.0.0.1 addresses.
        let fragment_only_url = "https://claude.ai/oauth/authorize?code=true#redirect_uri=http%3A%2F%2Flocalhost%3A54321%2Fcallback";
        let local_plus_foreign_encoded_key = "https://claude.ai/oauth/authorize?redirect_uri=http%3A%2F%2Flocalhost%3A54321%2Fcallback&redirect%5Furi=https%3A%2F%2Fplatform.claude.com%2Foauth%2Fcode%2Fcallback";
        let valid_encoded_key = "https://claude.ai/oauth/authorize?code=true&redirect%5Furi=http%3A%2F%2Flocalhost%3A54321%2Fcallback";
        let portless_localhost = "https://claude.ai/oauth/authorize?redirect_uri=http%3A%2F%2Flocalhost%2Fcallback";
        let port_zero_localhost = "https://claude.ai/oauth/authorize?redirect_uri=http%3A%2F%2Flocalhost%3A0%2Fcallback";
        let non_standard_loopback = "https://claude.ai/oauth/authorize?redirect_uri=http%3A%2F%2F127.0.0.2%3A54321%2Fcallback";
        assert_eq!(
            extract_safe_sign_in_url_for_harness(fragment_only_url, LoginHarness::Claude),
            None
        );
        assert_eq!(
            extract_safe_sign_in_url_for_harness(
                local_plus_foreign_encoded_key,
                LoginHarness::Claude
            ),
            None
        );
        assert_eq!(
            extract_safe_sign_in_url_for_harness(valid_encoded_key, LoginHarness::Claude)
                .as_deref(),
            Some(valid_encoded_key)
        );
        assert_eq!(
            extract_safe_sign_in_url_for_harness(portless_localhost, LoginHarness::Claude),
            None
        );
        assert_eq!(
            extract_safe_sign_in_url_for_harness(port_zero_localhost, LoginHarness::Claude),
            None
        );
        assert_eq!(
            extract_safe_sign_in_url_for_harness(non_standard_loopback, LoginHarness::Claude),
            None
        );

        // Non-Claude harnesses keep accepting device/browser URLs without a localhost redirect_uri.
        assert_eq!(
            extract_safe_sign_in_url_for_harness(
                "https://auth.openai.com/codex/device",
                LoginHarness::Codex
            )
            .as_deref(),
            Some("https://auth.openai.com/codex/device")
        );
    }

    #[test]
    fn windows_capture_cmd_uses_delayed_cmdcmdline_before_arg_loop() {
        let script = windows_browser_capture_cmd_script();
        assert!(script.contains("setlocal DisableDelayedExpansion"));
        assert!(script.contains("set \"OUT=%~dp0captured-url.txt\""));
        assert!(script.contains("set \"LINE=!CMDCMDLINE!\""));
        assert!(script.contains("set \"LINE=!LINE:^&=&!\""));
        assert!(script.contains(">> \"!OUT!\" echo(!LINE!"));
    }

    #[test]
    fn windows_resolution_finds_claude_cmd_on_path_and_local_bin() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path_bin = dir.path().join("npm-bin");
        fs::create_dir_all(&path_bin).expect("mkdir npm-bin");
        let claude_cmd = path_bin.join("claude.cmd");
        fs::write(&claude_cmd, "@echo off\r\n").expect("write claude.cmd");

        let env_path_only = vec![(
            "PATH".to_string(),
            path_bin.to_string_lossy().into_owned(),
        )];
        assert_eq!(
            resolve_harness_binary_in(LoginHarness::Claude, &env_path_only, true),
            Some(claude_cmd.clone())
        );
        assert_eq!(
            resolved_claude_bin_for_env(&env_path_only, true),
            Some(claude_cmd.to_string_lossy().into_owned())
        );

        // Also resolves %USERPROFILE%\.local\bin\claude.cmd when PATH is empty.
        let home_dir = dir.path().join("profile");
        let local_bin = home_dir.join(".local").join("bin");
        fs::create_dir_all(&local_bin).expect("mkdir .local/bin");
        let local_claude_cmd = local_bin.join("claude.cmd");
        fs::write(&local_claude_cmd, "@echo off\r\n").expect("write local claude.cmd");

        let env_profile = vec![(
            "USERPROFILE".to_string(),
            home_dir.to_string_lossy().into_owned(),
        )];
        assert_eq!(
            resolve_harness_binary_in(LoginHarness::Claude, &env_profile, true),
            Some(local_claude_cmd.clone())
        );
        assert_eq!(
            resolved_claude_bin_for_env(&env_profile, true),
            Some(local_claude_cmd.to_string_lossy().into_owned())
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn claude_capture_skips_paste_code_stdout_and_waits_for_localhost_browser_url() {
        use std::os::unix::fs::PermissionsExt as _;

        let dir = tempfile::tempdir().expect("tempdir");
        let fake_claude = dir.path().join("fake-claude");
        let paste_code_url = "https://claude.ai/oauth/authorize?code=true&redirect_uri=https%3A%2F%2Fplatform.claude.com%2Foauth%2Fcode%2Fcallback&state=paste";
        let localhost_url = "https://claude.ai/oauth/authorize?code=true&redirect_uri=http%3A%2F%2Flocalhost%3A54321%2Fcallback&state=local";
        fs::write(
            &fake_claude,
            format!(
                "#!/bin/sh\necho 'Browser did not open? Use: {paste_code_url}'\nsleep 0.1\n\"$BROWSER\" '\"{localhost_url}\"'\nsleep 30\n"
            ),
        )
        .expect("write fake claude");
        fs::set_permissions(&fake_claude, fs::Permissions::from_mode(0o755)).expect("chmod");

        let manager = AccountLoginManager::new(Arc::new(CoreEventHub::new()));
        let prepared = PreparedLoginData {
            account_id: "acc_test".to_string(),
            account_label: "Work".to_string(),
            expected_handle: None,
            proxy_url: None,
            auth_revision: 1,
            created: true,
            env_overrides: BTreeMap::new(),
            env_unset: Vec::new(),
            host_home: dir.path().to_string_lossy().into_owned(),
        };
        let expires_at_ms = now() + 60_000;
        let expires_at = format_iso_utc(expires_at_ms);

        let snap = manager
            .spawn_and_capture_vendor_flow(
                dir.path(),
                None,
                "login_claude_localhost",
                LoginHarness::Claude,
                &fake_claude,
                &["auth", "login"],
                LoginMode::Browser,
                &prepared,
                expires_at_ms,
                &expires_at,
            )
            .await
            .expect("must capture localhost callback URL rather than paste-code URL");

        assert_eq!(snap.url.as_deref(), Some(localhost_url));
        let _ = manager.cancel(dir.path(), None, "login_claude_localhost").await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn claude_capture_reports_clear_error_when_only_paste_code_url_is_emitted() {
        use std::os::unix::fs::PermissionsExt as _;

        let dir = tempfile::tempdir().expect("tempdir");
        let fake_claude = dir.path().join("fake-claude-paste-only");
        let paste_code_url = "https://claude.ai/oauth/authorize?code=true&redirect_uri=https%3A%2F%2Fplatform.claude.com%2Foauth%2Fcode%2Fcallback&state=paste";
        fs::write(
            &fake_claude,
            format!("#!/bin/sh\necho 'Paste code URL: {paste_code_url}'\nsleep 30\n"),
        )
        .expect("write fake claude");
        fs::set_permissions(&fake_claude, fs::Permissions::from_mode(0o755)).expect("chmod");

        let prev_timeout = std::env::var("NEXUS_LOGIN_CAPTURE_TIMEOUT_MS").ok();
        std::env::set_var("NEXUS_LOGIN_CAPTURE_TIMEOUT_MS", "600");

        let manager = AccountLoginManager::new(Arc::new(CoreEventHub::new()));
        let prepared = PreparedLoginData {
            account_id: "acc_test_paste".to_string(),
            account_label: "Work".to_string(),
            expected_handle: None,
            proxy_url: None,
            auth_revision: 1,
            created: true,
            env_overrides: BTreeMap::new(),
            env_unset: Vec::new(),
            host_home: dir.path().to_string_lossy().into_owned(),
        };
        let expires_at_ms = now() + 60_000;
        let expires_at = format_iso_utc(expires_at_ms);

        let result = manager
            .spawn_and_capture_vendor_flow(
                dir.path(),
                None,
                "login_claude_paste_only",
                LoginHarness::Claude,
                &fake_claude,
                &["auth", "login"],
                LoginMode::Browser,
                &prepared,
                expires_at_ms,
                &expires_at,
            )
            .await;

        // The manual link appears first even if the browser helper later receives
        // a link with an invalid return address. Never echo either link in errors.
        fs::write(
            &fake_claude,
            format!(
                "#!/bin/sh\necho 'Paste code URL: {paste_code_url}'\n\"$BROWSER\" 'https://login.example/auth?redirect_uri=http%3A%2F%2Fremote.example%3A4567%2Freturn&state=private'\nsleep 30\n"
            ),
        )
        .expect("write fake Claude browser handoff");
        let rejected = manager
            .spawn_and_capture_vendor_flow(
                dir.path(),
                None,
                "login_claude_rejected",
                LoginHarness::Claude,
                &fake_claude,
                &["auth", "login"],
                LoginMode::Browser,
                &prepared,
                expires_at_ms,
                &expires_at,
            )
            .await;

        match prev_timeout {
            Some(v) => std::env::set_var("NEXUS_LOGIN_CAPTURE_TIMEOUT_MS", v),
            None => std::env::remove_var("NEXUS_LOGIN_CAPTURE_TIMEOUT_MS"),
        }

        let Err(CaptureFailure::Error(rejection)) = rejected else {
            panic!("expected the browser handoff to be refused");
        };
        assert!(rejection.message.contains("could not verify"));
        assert!(!rejection.message.contains("paste-code"));
        assert!(!rejection.message.contains("https://"));
        assert!(!rejection.message.contains("private"));

        let err = match result {
            Err(CaptureFailure::Error(e)) => e,
            other => panic!("expected CaptureFailure::Error, got {:?}", other.is_ok()),
        };
        assert!(
            err.message.contains("local callback address")
                && err.message.contains("paste-code"),
            "unexpected error message: {}",
            err.message
        );
    }
}
