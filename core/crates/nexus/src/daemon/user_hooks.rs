//! Core-owned loader and bounded subprocess runner for user-defined hook files
//! (`$NEXUS_HOME/hooks/*.toml`).
//!
//! Keeps existing user hook files unchanged (same directory, TOML v1 schema, `[match]` filter,
//! `nexus.hooks/v1` stdin/stdout JSON protocol, stripped environment, bounded output, and
//! `on_failure = "reject" | "continue"` semantics) while running directly inside Nexus Core even
//! when the Gateway is switched off.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use nexus_contracts::{
    codes, AutoReplyHookPort, BeforeAutoReplyAction, ContractError, DeliveryTiming, HookAction,
    HookAfterReceiptRequest, HookAfterReceiptResult, HookBeforeAutoReplyRequest,
    HookBeforeAutoReplyResult, HookBeforeSendRequest, HookBeforeSendResult, HookExecutedBy,
    HookMessage, PortResult,
};
use serde::Deserialize;
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::Command;
use tokio::sync::Semaphore;

use crate::daemon::pre_send_hooks::PreSendHookParticipant;

pub(crate) const HOOK_PROTOCOL: &str = "nexus.hooks/v1";
const DEFAULT_TIMEOUT_MS: u64 = 1_000;
const MAX_TIMEOUT_MS: u64 = 30_000;
const MAX_STDOUT_BYTES: usize = 4 * 1024 * 1024;
const MAX_STDERR_BYTES: usize = 64 * 1024;
const DEFAULT_MAX_CONCURRENT: usize = 4;

const BASE_ENV_KEYS: &[&str] = &["PATH", "HOME", "LANG", "LANGUAGE", "LC_ALL", "LC_CTYPE"];
const WINDOWS_ENV_KEYS: &[&str] = &["SystemRoot", "SYSTEMROOT", "ComSpec", "COMSPEC", "PATHEXT"];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HookFailurePolicy {
    Continue,
    Reject,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) struct HookMatchFilter {
    pub metadata_origin: Vec<String>,
    pub metadata_bool_true: Vec<String>,
}

#[derive(Debug, Clone)]
pub(crate) struct UserHookHandler {
    pub entry: PathBuf,
    pub entrypoint: String,
    pub run: Vec<String>,
    pub pass_env: Vec<String>,
}

#[derive(Debug, Clone)]
pub(crate) struct UserHookManifest {
    pub id: String,
    pub event: String,
    pub order: i32,
    pub timeout_ms: u64,
    pub on_failure: HookFailurePolicy,
    pub enabled: bool,
    pub manifest_path: PathBuf,
    pub artifact_digest: String,
    pub match_filter: Option<HookMatchFilter>,
    pub handler: UserHookHandler,
}

#[derive(Debug, Deserialize)]
struct RawHookManifest {
    version: u32,
    id: String,
    event: String,
    #[serde(default)]
    order: i32,
    #[serde(default = "default_timeout_ms")]
    timeout_ms: u64,
    #[serde(default = "default_on_failure")]
    on_failure: String,
    #[serde(default = "default_true")]
    enabled: bool,
    #[serde(default, rename = "match")]
    match_filter: Option<RawMatchFilter>,
    handler: RawHandler,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawMatchFilter {
    #[serde(default)]
    metadata_origin: Vec<String>,
    #[serde(default)]
    metadata_bool_true: Vec<String>,
}

#[derive(Debug, Deserialize)]
struct RawHandler {
    kind: String,
    entry: String,
    #[serde(default = "default_entrypoint")]
    entrypoint: String,
    run: Vec<String>,
    #[serde(default)]
    pass_env: Vec<String>,
}

fn default_timeout_ms() -> u64 {
    DEFAULT_TIMEOUT_MS
}
fn default_on_failure() -> String {
    "continue".into()
}
fn default_true() -> bool {
    true
}
fn default_entrypoint() -> String {
    "main".into()
}

fn valid_hook_id(id: &str) -> bool {
    let bytes = id.as_bytes();
    if bytes.is_empty() || bytes.len() > 64 {
        return false;
    }
    let first = bytes[0];
    if !(first.is_ascii_lowercase() || first.is_ascii_digit()) {
        return false;
    }
    bytes
        .iter()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'_' | b'-'))
}

fn valid_env_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    if bytes.is_empty() {
        return false;
    }
    (bytes[0].is_ascii_alphabetic() || bytes[0] == b'_')
        && bytes
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || *b == b'_')
}

fn valid_entrypoint(name: &str) -> bool {
    let bytes = name.as_bytes();
    if bytes.is_empty() || bytes.len() > 128 {
        return false;
    }
    (bytes[0].is_ascii_alphabetic() || bytes[0] == b'_')
        && bytes
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b':' | b'-'))
}

fn merge_json_object(target: &mut Map<String, Value>, patch: &Map<String, Value>) {
    for (k, v) in patch {
        match (target.get_mut(k), v) {
            (Some(Value::Object(existing)), Value::Object(incoming)) => {
                merge_json_object(existing, incoming);
            }
            _ => {
                target.insert(k.clone(), v.clone());
            }
        }
    }
}

/// Load and validate one `$NEXUS_HOME/hooks/*.toml` manifest.
pub(crate) fn load_user_hook_manifest(path: &Path) -> Result<UserHookManifest, String> {
    let meta = std::fs::symlink_metadata(path)
        .map_err(|e| format!("{}: cannot stat manifest: {e}", path.display()))?;
    if !meta.file_type().is_file() {
        return Err(format!(
            "{}: manifest must be a regular file",
            path.display()
        ));
    }
    let content = std::fs::read_to_string(path)
        .map_err(|e| format!("{}: cannot read manifest: {e}", path.display()))?;
    let raw: RawHookManifest =
        toml::from_str(&content).map_err(|e| format!("{}: invalid TOML: {e}", path.display()))?;
    if raw.version != 1 {
        return Err(format!("{}: version must be 1", path.display()));
    }
    if !valid_hook_id(&raw.id) {
        return Err(format!("{}: invalid hook id {:?}", path.display(), raw.id));
    }
    if !matches!(
        raw.event.as_str(),
        "before_send" | "before_auto_reply" | "after_receipt" | "tool_calls"
    ) {
        return Err(format!(
            "{}: unsupported hook event {:?}",
            path.display(),
            raw.event
        ));
    }
    if raw.timeout_ms < 1 || raw.timeout_ms > MAX_TIMEOUT_MS {
        return Err(format!(
            "{}: timeout_ms must be between 1 and {MAX_TIMEOUT_MS}",
            path.display()
        ));
    }
    let on_failure = match raw.on_failure.as_str() {
        "continue" => HookFailurePolicy::Continue,
        "reject" => {
            if matches!(raw.event.as_str(), "after_receipt" | "tool_calls") {
                return Err(format!(
                    "{}: on_failure=reject is valid only for before_send or before_auto_reply",
                    path.display()
                ));
            }
            HookFailurePolicy::Reject
        }
        other => {
            return Err(format!(
                "{}: invalid on_failure {other:?}; expected continue or reject",
                path.display()
            ))
        }
    };
    if raw.handler.kind != "local" {
        return Err(format!("{}: handler.kind must be local", path.display()));
    }
    if !valid_entrypoint(&raw.handler.entrypoint) {
        return Err(format!(
            "{}: handler.entrypoint {:?} is invalid",
            path.display(),
            raw.handler.entrypoint
        ));
    }
    if raw.handler.run.is_empty() {
        return Err(format!("{}: handler.run must not be empty", path.display()));
    }
    for env_name in &raw.handler.pass_env {
        if !valid_env_name(env_name) {
            return Err(format!(
                "{}: handler.pass_env contains invalid name {env_name:?}",
                path.display()
            ));
        }
    }
    let base_dir = path.parent().unwrap_or_else(|| Path::new("."));
    let entry_path = base_dir.join(&raw.handler.entry);
    let entry_meta = std::fs::symlink_metadata(&entry_path).map_err(|e| {
        format!(
            "{}: handler.entry {} missing: {e}",
            path.display(),
            entry_path.display()
        )
    })?;
    if !entry_meta.file_type().is_file() {
        return Err(format!(
            "{}: handler.entry {} must be a regular file",
            path.display(),
            entry_path.display()
        ));
    }
    let entry_bytes = std::fs::read(&entry_path)
        .map_err(|e| format!("{}: cannot read handler.entry: {e}", path.display()))?;
    let mut hasher = Sha256::new();
    hasher.update(&entry_bytes);
    let artifact_digest = format!("sha256:{:x}", hasher.finalize());

    let entry_str = entry_path.to_string_lossy().into_owned();
    let run = raw
        .handler
        .run
        .into_iter()
        .map(|arg| arg.replace("{entry}", &entry_str))
        .collect();

    let explicit_match = match raw.match_filter {
        Some(m) => {
            if m.metadata_origin.is_empty() && m.metadata_bool_true.is_empty() {
                return Err(format!(
                    "{}: [match] must specify at least one predicate",
                    path.display()
                ));
            }
            Some(HookMatchFilter {
                metadata_origin: m.metadata_origin,
                metadata_bool_true: m.metadata_bool_true,
            })
        }
        None => None,
    };
    let match_filter = explicit_match.or_else(|| {
        if raw.id == "voice-cleanup"
            && raw.event == "before_send"
            && raw.handler.entrypoint == "voiceCleanupBeforeSend"
        {
            Some(HookMatchFilter {
                metadata_origin: vec!["voice".into()],
                metadata_bool_true: vec!["voiceOrigin".into()],
            })
        } else {
            None
        }
    });

    Ok(UserHookManifest {
        id: raw.id,
        event: raw.event,
        order: raw.order,
        timeout_ms: raw.timeout_ms,
        on_failure,
        enabled: raw.enabled,
        manifest_path: path.to_path_buf(),
        artifact_digest,
        match_filter,
        handler: UserHookHandler {
            entry: entry_path,
            entrypoint: raw.handler.entrypoint,
            run,
            pass_env: raw.handler.pass_env,
        },
    })
}

/// Load all valid `*.toml` user hook manifests from `hooks_dirs` in priority order, deduplicating
/// by hook `id` (earlier directory wins) and sorting deterministically by `(order, id)`.
/// Invalid manifests are logged and returned in `errors` without hiding valid ones.
pub(crate) fn load_user_hooks_dirs(hooks_dirs: &[PathBuf]) -> (Vec<UserHookManifest>, Vec<String>) {
    let mut hooks = Vec::new();
    let mut errors = Vec::new();
    let mut seen_ids = std::collections::HashSet::new();
    for hooks_dir in hooks_dirs {
        let Ok(entries) = std::fs::read_dir(hooks_dir) else {
            continue;
        };
        let mut paths: Vec<PathBuf> = entries
            .filter_map(|e| e.ok().map(|entry| entry.path()))
            .filter(|p| p.extension().and_then(|ext| ext.to_str()) == Some("toml"))
            .collect();
        paths.sort();
        for path in paths {
            match load_user_hook_manifest(&path) {
                Ok(manifest) => {
                    if seen_ids.insert(manifest.id.clone()) {
                        hooks.push(manifest);
                    }
                }
                Err(err) => {
                    tracing::warn!(error = %err, "skipping invalid user hook manifest");
                    errors.push(err);
                }
            }
        }
    }
    hooks.sort_by(|a, b| a.order.cmp(&b.order).then_with(|| a.id.cmp(&b.id)));
    (hooks, errors)
}

/// Default directories scanned for user hook manifests under `nexus_home`:
/// 1. `$NEXUS_HOME/gateway/hooks.d` (existing Gateway hook location, unchanged)
/// 2. `$NEXUS_HOME/hooks` (Core-level user hooks location)
pub(crate) fn default_user_hook_dirs(nexus_home: &Path) -> Vec<PathBuf> {
    vec![
        nexus_home.join("gateway").join("hooks.d"),
        nexus_home.join("hooks"),
    ]
}

pub(crate) fn hook_matches_message(manifest: &UserHookManifest, message: &HookMessage) -> bool {
    let Some(filter) = &manifest.match_filter else {
        return true;
    };
    let origin_matched = !filter.metadata_origin.is_empty() && {
        let origin = message
            .metadata
            .get("origin")
            .and_then(Value::as_str)
            .unwrap_or_default();
        filter
            .metadata_origin
            .iter()
            .any(|allowed| allowed == origin)
    };
    let bool_matched = !filter.metadata_bool_true.is_empty()
        && filter
            .metadata_bool_true
            .iter()
            .any(|key| message.metadata.get(key).and_then(Value::as_bool) == Some(true));
    origin_matched || bool_matched
}

/// Platform-resolved subprocess command for a user hook.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ResolvedHookCommand {
    pub program: String,
    pub args: Vec<String>,
    /// On Windows `.cmd`/`.bat` shims, passed via `CommandExt::raw_arg` after `/d /s /c` so
    /// Rust's `Command::args` never escapes embedded `"` into `\"`.
    pub raw_windows_cmd_arg: Option<String>,
    pub hide_window: bool,
}

fn contains_control_chars(value: &str) -> bool {
    value.bytes().any(|b| matches!(b, 0 | b'\r' | b'\n'))
}

fn contains_windows_cmd_metachars(value: &str) -> bool {
    value
        .bytes()
        .any(|b| matches!(b, b'"' | b'^' | b'%' | b'!' | b'<' | b'>' | b'(' | b')'))
}

/// Resolve how a hook's `handler.run` argv is launched on Unix vs Windows.
///
/// - On Unix: invokes `run[0]` directly with `run[1..]` (no shell).
/// - On Windows:
///   - Rejects NUL/CR/LF control characters in any argument.
///   - Direct executables (`.exe`, `.com`, or extensionless binaries) launch directly with
///     `CREATE_NO_WINDOW` (`hide_window = true`) and no shell.
///   - Batch shims (`.cmd`, `.bat`) launch via `%ComSpec%` (fallback `cmd.exe`) with `/d /s /c`
///     plus `raw_windows_cmd_arg` (passed via `CommandExt::raw_arg`) and reject `cmd.exe`
///     metacharacters (`" ^ % ! < > ( )`).
pub(crate) fn resolve_hook_command(
    run: &[String],
    is_windows: bool,
    comspec: Option<&str>,
) -> Result<ResolvedHookCommand, String> {
    let Some((first, rest)) = run.split_first() else {
        return Err("hook command is empty".into());
    };
    if first.trim().is_empty() {
        return Err("hook command executable is blank".into());
    }
    for arg in run {
        if contains_control_chars(arg) {
            return Err("hook command contains forbidden control characters".into());
        }
    }
    if !is_windows {
        return Ok(ResolvedHookCommand {
            program: first.clone(),
            args: rest.to_vec(),
            raw_windows_cmd_arg: None,
            hide_window: false,
        });
    }
    let lower = first.to_ascii_lowercase();
    if lower.ends_with(".cmd") || lower.ends_with(".bat") {
        let shell = comspec
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("cmd.exe")
            .to_string();
        let mut cmdline_parts = Vec::with_capacity(run.len());
        for arg in run {
            if contains_windows_cmd_metachars(arg) {
                return Err(
                    "windows batch hook argument contains forbidden cmd.exe metacharacters".into(),
                );
            }
            if arg.contains(' ') || arg.contains('\t') || arg.contains('&') || arg.contains('|') {
                cmdline_parts.push(format!("\"{arg}\""));
            } else {
                cmdline_parts.push(arg.clone());
            }
        }
        let command_str = format!("\"{}\"", cmdline_parts.join(" "));
        Ok(ResolvedHookCommand {
            program: shell,
            args: vec!["/d".into(), "/s".into(), "/c".into()],
            raw_windows_cmd_arg: Some(command_str),
            hide_window: true,
        })
    } else {
        Ok(ResolvedHookCommand {
            program: first.clone(),
            args: rest.to_vec(),
            raw_windows_cmd_arg: None,
            hide_window: true,
        })
    }
}

fn build_hook_env(
    manifest: &UserHookManifest,
    invocation_id: &str,
    is_windows: bool,
) -> BTreeMap<String, String> {
    let mut env = BTreeMap::new();
    for key in BASE_ENV_KEYS {
        if let Ok(val) = std::env::var(key) {
            env.insert((*key).to_string(), val);
        }
    }
    if is_windows {
        for key in WINDOWS_ENV_KEYS {
            if let Ok(val) = std::env::var(key) {
                env.insert((*key).to_string(), val);
            }
        }
    }
    for key in &manifest.handler.pass_env {
        if let Ok(val) = std::env::var(key) {
            env.insert(key.clone(), val);
        }
    }
    env.insert("NEXUS_HOOK_PROTOCOL".into(), HOOK_PROTOCOL.into());
    env.insert("NEXUS_HOOK_ID".into(), manifest.id.clone());
    env.insert("NEXUS_HOOK_EVENT".into(), manifest.event.clone());
    env.insert("NEXUS_HOOK_INVOCATION_ID".into(), invocation_id.into());
    env.insert(
        "NEXUS_HOOK_ENTRYPOINT".into(),
        manifest.handler.entrypoint.clone(),
    );
    env.insert(
        "NEXUS_HOOK_MANIFEST".into(),
        manifest.manifest_path.to_string_lossy().into_owned(),
    );
    env
}

/// Bounded local subprocess runner for user hooks.
pub(crate) struct UserHookRunner {
    semaphore: Arc<Semaphore>,
}

impl Default for UserHookRunner {
    fn default() -> Self {
        Self {
            semaphore: Arc::new(Semaphore::new(DEFAULT_MAX_CONCURRENT)),
        }
    }
}

impl UserHookRunner {
    pub(crate) async fn execute(
        &self,
        manifest: &UserHookManifest,
        invocation_id: &str,
        invocation: &Value,
    ) -> Result<Map<String, Value>, String> {
        let _permit = self
            .semaphore
            .acquire()
            .await
            .map_err(|_| "hook runner semaphore closed".to_string())?;
        let is_windows = cfg!(windows);
        let comspec = std::env::var("ComSpec").ok();
        let resolved = resolve_hook_command(&manifest.handler.run, is_windows, comspec.as_deref())?;
        let serialized = serde_json::to_vec(invocation)
            .map_err(|e| format!("failed to serialize hook invocation: {e}"))?;

        let mut cmd = Command::new(&resolved.program);
        cmd.args(&resolved.args)
            .current_dir(
                manifest
                    .manifest_path
                    .parent()
                    .unwrap_or_else(|| Path::new(".")),
            )
            .env_clear()
            .envs(build_hook_env(manifest, invocation_id, is_windows))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);

        #[cfg(windows)]
        {
            use std::os::windows::process::CommandExt;
            if let Some(raw) = &resolved.raw_windows_cmd_arg {
                cmd.raw_arg(raw);
            }
            if resolved.hide_window {
                const CREATE_NO_WINDOW: u32 = 0x0800_0000;
                cmd.creation_flags(CREATE_NO_WINDOW);
            }
        }

        let mut child = cmd
            .spawn()
            .map_err(|e| format!("hook {} failed to spawn: {e}", manifest.id))?;

        let stdin_pipe = child.stdin.take();
        let mut stdout_pipe = child
            .stdout
            .take()
            .ok_or_else(|| format!("hook {} missing stdout pipe", manifest.id))?;
        let mut stderr_pipe = child
            .stderr
            .take()
            .ok_or_else(|| format!("hook {} missing stderr pipe", manifest.id))?;

        let timeout = Duration::from_millis(manifest.timeout_ms);
        let run_future = async {
            let stdin_task = async {
                if let Some(mut stdin) = stdin_pipe {
                    let _ = stdin.write_all(&serialized).await;
                    let _ = stdin.shutdown().await;
                }
            };
            let stdout_task = async {
                let mut buf = Vec::new();
                let mut chunk = [0u8; 4096];
                loop {
                    let n = stdout_pipe
                        .read(&mut chunk)
                        .await
                        .map_err(|e| format!("stdout read failed: {e}"))?;
                    if n == 0 {
                        break;
                    }
                    if buf.len() + n > MAX_STDOUT_BYTES {
                        return Err(format!(
                            "hook {} stdout exceeded {MAX_STDOUT_BYTES} bytes",
                            manifest.id
                        ));
                    }
                    buf.extend_from_slice(&chunk[..n]);
                }
                Ok::<Vec<u8>, String>(buf)
            };
            let stderr_task = async {
                let mut buf = Vec::new();
                let mut chunk = [0u8; 4096];
                loop {
                    let n = stderr_pipe
                        .read(&mut chunk)
                        .await
                        .map_err(|e| format!("stderr read failed: {e}"))?;
                    if n == 0 {
                        break;
                    }
                    if buf.len() + n > MAX_STDERR_BYTES {
                        return Err(format!(
                            "hook {} stderr exceeded {MAX_STDERR_BYTES} bytes",
                            manifest.id
                        ));
                    }
                    buf.extend_from_slice(&chunk[..n]);
                }
                Ok::<Vec<u8>, String>(buf)
            };

            let ((), stdout_res, stderr_res, status_res) =
                tokio::join!(stdin_task, stdout_task, stderr_task, child.wait());
            let status =
                status_res.map_err(|e| format!("hook {} wait failed: {e}", manifest.id))?;
            let stdout = stdout_res?;
            let stderr = stderr_res?;
            if !status.success() {
                let err_tail = String::from_utf8_lossy(&stderr);
                return Err(format!(
                    "hook {} exited with {} ({})",
                    manifest.id,
                    status,
                    err_tail.trim()
                ));
            }
            let parsed: Value = serde_json::from_slice(&stdout).map_err(|e| {
                format!("hook {} did not emit a valid JSON object: {e}", manifest.id)
            })?;
            parsed
                .as_object()
                .cloned()
                .ok_or_else(|| format!("hook {} output must be a JSON object", manifest.id))
        };

        match tokio::time::timeout(timeout, run_future).await {
            Ok(res) => res,
            Err(_) => {
                let _ = child.kill().await;
                Err(format!(
                    "hook {} exceeded its {}ms timeout",
                    manifest.id, manifest.timeout_ms
                ))
            }
        }
    }
}

/// Adapts one enabled `before_send` [`UserHookManifest`] into a Core [`PreSendHookParticipant`].
pub(crate) struct UserHookPreSendParticipant {
    manifest: UserHookManifest,
    runner: Arc<UserHookRunner>,
}

impl UserHookPreSendParticipant {
    pub(crate) fn new(manifest: UserHookManifest, runner: Arc<UserHookRunner>) -> Self {
        Self { manifest, runner }
    }
}

#[async_trait]
impl PreSendHookParticipant for UserHookPreSendParticipant {
    fn id(&self) -> &str {
        &self.manifest.id
    }

    fn order(&self) -> i32 {
        self.manifest.order
    }

    fn timeout(&self) -> Duration {
        Duration::from_millis(self.manifest.timeout_ms)
    }

    fn may_refuse(&self) -> bool {
        self.manifest.on_failure == HookFailurePolicy::Reject
    }

    async fn before_send(
        &self,
        mut request: HookBeforeSendRequest,
    ) -> PortResult<HookBeforeSendResult> {
        if !hook_matches_message(&self.manifest, &request.message) {
            return Ok(HookBeforeSendResult {
                evaluation_id: request.evaluation_id,
                action: HookAction::Continue,
                message: request.message,
                timing: None,
                executed_by: Vec::new(),
            });
        }
        let invocation_id = format!("{}:{}", request.evaluation_id, self.manifest.id);
        let invocation = json!({
            "protocol": HOOK_PROTOCOL,
            "invocationId": invocation_id,
            "event": "before_send",
            "handler": {
                "hookId": self.manifest.id,
                "entrypoint": self.manifest.handler.entrypoint,
                "runtime": "local",
            },
            "executedBy": [],
            "message": request.message,
        });
        let output = match self
            .runner
            .execute(&self.manifest, &invocation_id, &invocation)
            .await
        {
            Ok(out) => out,
            Err(err) => {
                return Err(ContractError {
                    code: if self.may_refuse() {
                        codes::HOOK_GATEWAY_UNAVAILABLE
                    } else {
                        codes::INTERNAL_ERROR
                    },
                    message: err,
                });
            }
        };

        let action = match output.get("action").and_then(Value::as_str) {
            None | Some("continue") => HookAction::Continue,
            Some("reject") => HookAction::Reject,
            Some(other) => {
                return Err(ContractError {
                    code: codes::INTERNAL_ERROR,
                    message: format!(
                        "hook {} returned invalid action {other:?}",
                        self.manifest.id
                    ),
                });
            }
        };

        let mut mutated = false;
        if let Some(patch) = output.get("message").and_then(Value::as_object) {
            if let Some(body) = patch.get("body").and_then(Value::as_str) {
                if body != request.message.body {
                    request.message.body = body.to_string();
                    mutated = true;
                }
            }
            if let Some(summary_val) = patch.get("summary") {
                let next_summary = if summary_val.is_null() {
                    None
                } else {
                    summary_val.as_str().map(str::to_string)
                };
                if next_summary != request.message.summary {
                    request.message.summary = next_summary;
                    mutated = true;
                }
            }
            if let Some(mentions) = patch.get("mention").and_then(Value::as_array) {
                request.message.mention = mentions
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_string)
                    .collect();
                mutated = true;
            }
        }
        if let Some(meta_patch) = output.get("metadata").and_then(Value::as_object) {
            if meta_patch.contains_key("_nexus") {
                return Err(ContractError {
                    code: codes::INVALID_PARAMS,
                    message: "user hook cannot write reserved metadata._nexus".into(),
                });
            }
            merge_json_object(&mut request.message.metadata, meta_patch);
        }
        let timing = output
            .get("timing")
            .and_then(Value::as_str)
            .and_then(DeliveryTiming::from_str);

        let outcome = if action == HookAction::Reject {
            "rejected"
        } else if mutated {
            "mutated"
        } else {
            "continued"
        };

        Ok(HookBeforeSendResult {
            evaluation_id: request.evaluation_id,
            action,
            message: request.message,
            timing,
            executed_by: vec![HookExecutedBy {
                hook_id: self.manifest.id.clone(),
                entrypoint: self.manifest.handler.entrypoint.clone(),
                runtime: "local".into(),
                artifact_digest: self.manifest.artifact_digest.clone(),
                invocation_id,
                outcome: outcome.into(),
                attestation: json!({ "owner": "core" }),
            }],
        })
    }
}

/// Core-owned `before_auto_reply` runner for `$NEXUS_HOME/hooks/*.toml`.
pub(crate) struct UserAutoReplyHookPort {
    hooks: Vec<UserHookManifest>,
    runner: Arc<UserHookRunner>,
}

impl UserAutoReplyHookPort {
    pub(crate) fn new(hooks: Vec<UserHookManifest>, runner: Arc<UserHookRunner>) -> Self {
        Self { hooks, runner }
    }
}

#[async_trait]
impl AutoReplyHookPort for UserAutoReplyHookPort {
    async fn before_auto_reply(
        &self,
        request: HookBeforeAutoReplyRequest,
    ) -> PortResult<HookBeforeAutoReplyResult> {
        let mut current_text = request.draft_text.clone();
        let mut executed_by = Vec::new();
        for manifest in &self.hooks {
            if !manifest.enabled || manifest.event != "before_auto_reply" {
                continue;
            }
            let invocation_id = format!("{}:{}", request.evaluation_id, manifest.id);
            let invocation = json!({
                "protocol": HOOK_PROTOCOL,
                "invocationId": invocation_id,
                "event": "before_auto_reply",
                "handler": {
                    "hookId": manifest.id,
                    "entrypoint": manifest.handler.entrypoint,
                    "runtime": "local",
                },
                "executedBy": executed_by,
                "agentId": request.agent_id,
                "sessionId": request.session_id,
                "origin": request.origin,
                "scope": request.scope,
                "target": request.target,
                "draftText": current_text,
                "triggeringMessageIds": request.triggering_message_ids,
            });
            match self
                .runner
                .execute(manifest, &invocation_id, &invocation)
                .await
            {
                Ok(output) => {
                    let has_text = output.get("text").and_then(Value::as_str).is_some();
                    let action = match output.get("action") {
                        None => {
                            if has_text {
                                "rewrite"
                            } else {
                                "allow"
                            }
                        }
                        Some(val) => match val.as_str() {
                            Some("allow") => "allow",
                            Some("veto") => "veto",
                            Some("rewrite") => "rewrite",
                            other => {
                                let err = format!(
                                    "hook {} returned invalid before_auto_reply action {other:?}",
                                    manifest.id
                                );
                                if manifest.on_failure == HookFailurePolicy::Reject {
                                    return Err(ContractError {
                                        code: codes::HOOK_GATEWAY_UNAVAILABLE,
                                        message: err,
                                    });
                                }
                                continue;
                            }
                        },
                    };
                    executed_by.push(HookExecutedBy {
                        hook_id: manifest.id.clone(),
                        entrypoint: manifest.handler.entrypoint.clone(),
                        runtime: "local".into(),
                        artifact_digest: manifest.artifact_digest.clone(),
                        invocation_id,
                        outcome: action.into(),
                        attestation: json!({ "owner": "core" }),
                    });
                    match action {
                        "veto" => {
                            return Ok(HookBeforeAutoReplyResult {
                                evaluation_id: request.evaluation_id,
                                action: BeforeAutoReplyAction::Veto,
                                text: None,
                                executed_by,
                            });
                        }
                        "rewrite" => {
                            let Some(t) = output.get("text").and_then(Value::as_str) else {
                                let err = format!(
                                    "hook {} returned rewrite without string text",
                                    manifest.id
                                );
                                if manifest.on_failure == HookFailurePolicy::Reject {
                                    return Err(ContractError {
                                        code: codes::HOOK_GATEWAY_UNAVAILABLE,
                                        message: err,
                                    });
                                }
                                continue;
                            };
                            current_text = t.to_string();
                            if current_text.trim().is_empty() {
                                return Ok(HookBeforeAutoReplyResult {
                                    evaluation_id: request.evaluation_id,
                                    action: BeforeAutoReplyAction::Veto,
                                    text: None,
                                    executed_by,
                                });
                            }
                        }
                        _ => {}
                    }
                }
                Err(err) => {
                    if manifest.on_failure == HookFailurePolicy::Reject {
                        return Err(ContractError {
                            code: codes::HOOK_GATEWAY_UNAVAILABLE,
                            message: err,
                        });
                    }
                }
            }
        }
        let action = if current_text != request.draft_text {
            BeforeAutoReplyAction::Rewrite
        } else {
            BeforeAutoReplyAction::Allow
        };
        Ok(HookBeforeAutoReplyResult {
            evaluation_id: request.evaluation_id,
            action,
            text: (action == BeforeAutoReplyAction::Rewrite).then_some(current_text),
            executed_by,
        })
    }
}

/// Core-owned `after_receipt` runner matching Gateway's `createAfterReceiptAdapter` wire shape.
#[allow(dead_code)]
pub(crate) struct UserAfterReceiptRunner {
    hooks: Vec<UserHookManifest>,
    runner: Arc<UserHookRunner>,
}

#[allow(dead_code)]
impl UserAfterReceiptRunner {
    pub(crate) fn new(hooks: Vec<UserHookManifest>, runner: Arc<UserHookRunner>) -> Self {
        Self { hooks, runner }
    }

    pub(crate) async fn run_after_receipt(
        &self,
        request: &HookAfterReceiptRequest,
    ) -> HookAfterReceiptResult {
        let mut merged_metadata = Map::new();
        let mut executed_by = request.executed_by.clone();
        for manifest in &self.hooks {
            if !manifest.enabled || manifest.event != "after_receipt" {
                continue;
            }
            if !hook_matches_message(manifest, &request.message) {
                continue;
            }
            let invocation_id = format!("{}:{}", request.invocation_id, manifest.id);
            let invocation = json!({
                "protocol": HOOK_PROTOCOL,
                "invocationId": invocation_id,
                "event": "after_receipt",
                "handler": {
                    "hookId": manifest.id,
                    "entrypoint": manifest.handler.entrypoint,
                    "runtime": "local",
                },
                "executedBy": executed_by,
                "message": request.message,
                "receipt": request.receipt,
            });
            match self
                .runner
                .execute(manifest, &invocation_id, &invocation)
                .await
            {
                Ok(output) => {
                    let mut outcome = "continued";
                    if let Some(meta_patch) = output.get("metadata").and_then(Value::as_object) {
                        if !meta_patch.contains_key("_nexus") {
                            merge_json_object(&mut merged_metadata, meta_patch);
                            if !meta_patch.is_empty() {
                                outcome = "mutated";
                            }
                        }
                    }
                    executed_by.push(HookExecutedBy {
                        hook_id: manifest.id.clone(),
                        entrypoint: manifest.handler.entrypoint.clone(),
                        runtime: "local".into(),
                        artifact_digest: manifest.artifact_digest.clone(),
                        invocation_id,
                        outcome: outcome.into(),
                        attestation: json!({ "owner": "core" }),
                    });
                }
                Err(error) => {
                    tracing::warn!(
                        hook_id = %manifest.id,
                        error = %error,
                        "after_receipt user hook failed; continuing"
                    );
                }
            }
        }
        HookAfterReceiptResult {
            invocation_id: request.invocation_id.clone(),
            metadata: (!merged_metadata.is_empty()).then_some(merged_metadata),
            executed_by,
        }
    }
}

/// Build Core-owned `before_send` participants + `before_auto_reply` port from `hooks_dirs`.
/// Any enabled hook whose event Core does not execute yet (such as `after_receipt` or
/// `tool_calls`) is explicitly logged at startup and left to Gateway, never dropped in silence.
pub(crate) fn load_core_user_hook_ports(
    hooks_dirs: &[PathBuf],
) -> (
    Vec<Arc<dyn PreSendHookParticipant>>,
    Arc<dyn AutoReplyHookPort>,
) {
    let (manifests, _errors) = load_user_hooks_dirs(hooks_dirs);
    for manifest in manifests
        .iter()
        .filter(|m| m.enabled && matches!(m.event.as_str(), "after_receipt" | "tool_calls"))
    {
        tracing::info!(
            hook_id = %manifest.id,
            event = %manifest.event,
            "user hook event left to Gateway; Core does not execute it yet"
        );
    }
    let runner = Arc::new(UserHookRunner::default());
    let pre_send: Vec<Arc<dyn PreSendHookParticipant>> = manifests
        .iter()
        .filter(|m| m.enabled && m.event == "before_send")
        .cloned()
        .map(|m| {
            Arc::new(UserHookPreSendParticipant::new(m, runner.clone()))
                as Arc<dyn PreSendHookParticipant>
        })
        .collect();
    let auto_reply: Arc<dyn AutoReplyHookPort> = Arc::new(UserAutoReplyHookPort::new(
        manifests
            .into_iter()
            .filter(|m| m.enabled && m.event == "before_auto_reply")
            .collect(),
        runner,
    ));
    (pre_send, auto_reply)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::daemon::pre_send_hooks::CoreMessageHookPort;
    use nexus_contracts::{
        EventSink, HookSender, MessageCheckStatus, MessageHookPort, SendTarget, WsEvent,
    };
    use std::sync::Mutex;

    #[derive(Default)]
    struct RecordingEvents(Mutex<Vec<WsEvent>>);

    #[async_trait]
    impl EventSink for RecordingEvents {
        async fn emit(&self, event: WsEvent) {
            self.0.lock().unwrap().push(event);
        }
    }

    #[test]
    fn windows_hook_command_resolution_handles_exe_cmd_and_rejects_control_chars() {
        let exe = resolve_hook_command(
            &[
                "C:\\Program Files\\nodejs\\node.exe".into(),
                "C:\\hooks\\run.js".into(),
            ],
            true,
            Some("C:\\Windows\\System32\\cmd.exe"),
        )
        .unwrap();
        assert_eq!(exe.program, "C:\\Program Files\\nodejs\\node.exe");
        assert_eq!(exe.args, vec!["C:\\hooks\\run.js"]);
        assert!(exe.hide_window);

        let cmd = resolve_hook_command(
            &[
                "C:\\tools\\my hook.cmd".into(),
                "C:\\hooks dir\\run.js".into(),
            ],
            true,
            Some("C:\\Windows\\System32\\cmd.exe"),
        )
        .unwrap();
        assert_eq!(cmd.program, "C:\\Windows\\System32\\cmd.exe");
        assert_eq!(cmd.args, vec!["/d", "/s", "/c"]);
        let raw = cmd.raw_windows_cmd_arg.expect("raw cmd arg for .cmd");
        assert!(raw.contains("\"C:\\tools\\my hook.cmd\""));
        assert!(raw.contains("\"C:\\hooks dir\\run.js\""));
        assert!(cmd.hide_window);

        assert!(
            resolve_hook_command(&["hook.cmd".into(), "bad\narg".into()], true, None,).is_err()
        );
        assert!(resolve_hook_command(&["hook.cmd".into(), "%TEMP%".into()], true, None,).is_err());

        let unix =
            resolve_hook_command(&["python3".into(), "/tmp/hook.py".into()], false, None).unwrap();
        assert_eq!(unix.program, "python3");
        assert_eq!(unix.args, vec!["/tmp/hook.py"]);
        assert!(!unix.hide_window);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn core_runs_user_hook_files_without_gateway_and_enforces_fail_closed_refusal() {
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("clean.py");
        std::fs::write(
            &script,
            r#"import json, sys
data = json.load(sys.stdin)
body = data["message"]["body"]
if "BLOCK" in body:
    print(json.dumps({"action": "reject"}))
else:
    print(json.dumps({"action": "continue", "message": {"body": body.replace("um ", "")}, "metadata": {"cleaned": True}}))
"#,
        )
        .unwrap();
        std::fs::write(
            dir.path().join("01-clean.toml"),
            r#"version = 1
id = "voice-clean"
event = "before_send"
order = 10
timeout_ms = 2000
on_failure = "reject"

[handler]
kind = "local"
entry = "clean.py"
entrypoint = "main"
run = ["python3", "{entry}"]
"#,
        )
        .unwrap();

        let (participants, _auto) = load_core_user_hook_ports(&[dir.path().to_path_buf()]);
        assert_eq!(participants.len(), 1);
        let events = Arc::new(RecordingEvents::default());
        let port = CoreMessageHookPort::with_participants(
            participants,
            Duration::from_secs(5),
            events.clone(),
        );

        let req = |id: &str, body: &str| HookBeforeSendRequest {
            evaluation_id: id.into(),
            message: HookMessage {
                sender: HookSender {
                    agent_id: None,
                    name: "owner".into(),
                },
                target: SendTarget::Dm {
                    name: Some("alpha".into()),
                    agent_id: None,
                },
                body: body.into(),
                summary: None,
                mention: Vec::new(),
                metadata: Map::new(),
                answers: Vec::new(),
            },
        };

        // 1. Mutation works with no Gateway running.
        let res = port.before_send(req("ev_1", "um hello")).await.unwrap();
        assert_eq!(res.action, HookAction::Continue);
        assert_eq!(res.message.body, "hello");
        assert_eq!(res.message.metadata.get("cleaned"), Some(&json!(true)));
        assert_eq!(res.executed_by[0].hook_id, "voice-clean");
        assert!(events.0.lock().unwrap().iter().any(|e| matches!(
            e,
            WsEvent::MessageCheck {
                evaluation_id,
                status: MessageCheckStatus::Changed,
                changed_by,
                ..
            } if evaluation_id == "ev_1" && changed_by == &vec!["voice-clean".to_string()]
        )));

        // 2. Explicit reject works with no Gateway running.
        let rej = port
            .before_send(req("ev_2", "please BLOCK this"))
            .await
            .unwrap();
        assert_eq!(rej.action, HookAction::Reject);

        // 3. Slow/dead refusing hook (on_failure = "reject") refuses instead of passing through.
        let slow_script = dir.path().join("slow.py");
        std::fs::write(&slow_script, "import time; time.sleep(2)\n").unwrap();
        std::fs::write(
            dir.path().join("02-slow-refuse.toml"),
            r#"version = 1
id = "slow-guard"
event = "before_send"
order = 20
timeout_ms = 50
on_failure = "reject"

[handler]
kind = "local"
entry = "slow.py"
run = ["python3", "{entry}"]
"#,
        )
        .unwrap();
        let (participants2, _) = load_core_user_hook_ports(&[dir.path().to_path_buf()]);
        let port2 = CoreMessageHookPort::with_participants(
            participants2,
            Duration::from_secs(2),
            Arc::new(RecordingEvents::default()),
        );
        let err = port2
            .before_send(req("ev_3", "must refuse on timeout"))
            .await
            .expect_err("slow refusing hook must refuse");
        assert_eq!(err.code, codes::HOOK_GATEWAY_UNAVAILABLE);
    }

    #[test]
    fn default_user_hook_dirs_reads_gateway_hooks_d_and_core_hooks() {
        let home = tempfile::tempdir().unwrap();
        let gw_dir = home.path().join("gateway").join("hooks.d");
        let core_dir = home.path().join("hooks");
        std::fs::create_dir_all(&gw_dir).unwrap();
        std::fs::create_dir_all(&core_dir).unwrap();
        std::fs::write(gw_dir.join("a.py"), "print('{}')").unwrap();
        std::fs::write(core_dir.join("b.py"), "print('{}')").unwrap();
        std::fs::write(
            gw_dir.join("01-gw.toml"),
            "version = 1\nid = \"gw-hook\"\nevent = \"before_send\"\norder = 10\n[handler]\nkind = \"local\"\nentry = \"a.py\"\nrun = [\"python3\", \"{entry}\"]\n",
        )
        .unwrap();
        std::fs::write(
            core_dir.join("02-core.toml"),
            "version = 1\nid = \"core-hook\"\nevent = \"before_send\"\norder = 20\n[handler]\nkind = \"local\"\nentry = \"b.py\"\nrun = [\"python3\", \"{entry}\"]\n",
        )
        .unwrap();
        let dirs = default_user_hook_dirs(home.path());
        let (manifests, errors) = load_user_hooks_dirs(&dirs);
        assert!(errors.is_empty(), "{errors:?}");
        let ids: Vec<&str> = manifests.iter().map(|m| m.id.as_str()).collect();
        assert_eq!(ids, vec!["gw-hook", "core-hook"]);
    }

    #[test]
    fn match_filter_uses_or_semantics_and_applies_legacy_voice_cleanup_default() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("voice.py"), "print('{}')").unwrap();
        let legacy_path = dir.path().join("voice.toml");
        std::fs::write(
            &legacy_path,
            "version = 1\nid = \"voice-cleanup\"\nevent = \"before_send\"\n[handler]\nkind = \"local\"\nentry = \"voice.py\"\nentrypoint = \"voiceCleanupBeforeSend\"\nrun = [\"python3\", \"{entry}\"]\n",
        )
        .unwrap();
        let manifest = load_user_hook_manifest(&legacy_path).unwrap();
        let mk = |meta: Map<String, Value>| HookMessage {
            sender: HookSender {
                agent_id: None,
                name: "owner".into(),
            },
            target: SendTarget::Dm {
                name: Some("alpha".into()),
                agent_id: None,
            },
            body: "hi".into(),
            summary: None,
            mention: Vec::new(),
            metadata: meta,
            answers: Vec::new(),
        };
        assert!(!hook_matches_message(&manifest, &mk(Map::new())));
        let mut only_origin = Map::new();
        only_origin.insert("origin".into(), json!("voice"));
        assert!(hook_matches_message(&manifest, &mk(only_origin)));
        let mut only_bool = Map::new();
        only_bool.insert("voiceOrigin".into(), json!(true));
        assert!(hook_matches_message(&manifest, &mk(only_bool)));

        let empty_match = dir.path().join("bad.toml");
        std::fs::write(
            &empty_match,
            "version = 1\nid = \"bad\"\nevent = \"before_send\"\n[match]\n[handler]\nkind = \"local\"\nentry = \"voice.py\"\nrun = [\"python3\", \"{entry}\"]\n",
        )
        .unwrap();
        assert!(load_user_hook_manifest(&empty_match).is_err());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn before_auto_reply_matches_gateway_top_level_wire_shape_and_action_rules() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("ar.py"),
            r#"import json, sys
d = json.load(sys.stdin)
assert "draftText" in d and "request" not in d
if d["draftText"] == "implicit":
    print(json.dumps({"text": "rewritten"}))
elif d["draftText"] == "blank":
    print(json.dumps({"action": "rewrite", "text": "   "}))
elif d["draftText"] == "bad":
    print(json.dumps({"action": "bogus"}))
else:
    print(json.dumps({"action": "allow"}))
"#,
        )
        .unwrap();
        std::fs::write(
            dir.path().join("01-ar.toml"),
            "version = 1\nid = \"ar-guard\"\nevent = \"before_auto_reply\"\non_failure = \"reject\"\n[handler]\nkind = \"local\"\nentry = \"ar.py\"\nrun = [\"python3\", \"{entry}\"]\n",
        )
        .unwrap();
        let (_, auto_reply) = load_core_user_hook_ports(&[dir.path().to_path_buf()]);
        let mk_req = |draft: &str| HookBeforeAutoReplyRequest {
            evaluation_id: "ar_1".into(),
            agent_id: None,
            session_id: nexus_contracts::SessionId("s_1".into()),
            origin: nexus_contracts::HookAutoReplyOrigin {
                name: "owner".into(),
                agent_id: None,
                kind: None,
                thread: None,
                thread_id: None,
            },
            scope: nexus_contracts::Scope::Dm,
            target: SendTarget::Dm {
                name: Some("owner".into()),
                agent_id: None,
            },
            draft_text: draft.into(),
            triggering_message_ids: Vec::new(),
        };

        let rw = auto_reply
            .before_auto_reply(mk_req("implicit"))
            .await
            .unwrap();
        assert_eq!(rw.action, BeforeAutoReplyAction::Rewrite);
        assert_eq!(rw.text.as_deref(), Some("rewritten"));

        let blank = auto_reply.before_auto_reply(mk_req("blank")).await.unwrap();
        assert_eq!(blank.action, BeforeAutoReplyAction::Veto);

        let err = auto_reply
            .before_auto_reply(mk_req("bad"))
            .await
            .unwrap_err();
        assert_eq!(err.code, codes::HOOK_GATEWAY_UNAVAILABLE);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn examples_and_gateway_fixtures_parity_across_before_send_before_auto_reply_and_after_receipt(
    ) {
        let repo_root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .parent()
            .unwrap()
            .parent()
            .unwrap();

        // 1. Load real examples/hooks manifests (voice-cleanup, action-board-attribution, tool_calls).
        let voice_manifest = load_user_hook_manifest(
            &repo_root.join("examples/hooks/voice-cleanup/voice-cleanup.toml"),
        )
        .expect("voice-cleanup example manifest must load cleanly in Core");
        assert_eq!(voice_manifest.id, "voice-cleanup");
        assert_eq!(voice_manifest.event, "before_send");
        let plain_msg = HookMessage {
            sender: HookSender {
                agent_id: None,
                name: "owner".into(),
            },
            target: SendTarget::Dm {
                name: Some("alpha".into()),
                agent_id: None,
            },
            body: "plain".into(),
            summary: None,
            mention: Vec::new(),
            metadata: Map::new(),
            answers: Vec::new(),
        };
        assert!(!hook_matches_message(&voice_manifest, &plain_msg));
        let mut voice_msg = plain_msg.clone();
        voice_msg.metadata.insert("origin".into(), json!("voice"));
        assert!(hook_matches_message(&voice_manifest, &voice_msg));

        let attr_manifest = load_user_hook_manifest(
            &repo_root
                .join("examples/hooks/action-board-attribution/action-board-attribution.toml"),
        )
        .expect("action-board-attribution after_receipt manifest must load cleanly in Core");
        assert_eq!(attr_manifest.id, "action-board-attribution");
        assert_eq!(attr_manifest.event, "after_receipt");

        // 2. Execute Gateway's own test fixture (echo-hook.py) through Core before_send.
        let dir = tempfile::tempdir().unwrap();
        let echo_src = repo_root.join("gateway/src/server/hooks/test-fixtures/echo-hook.py");
        std::fs::copy(&echo_src, dir.path().join("echo-hook.py")).unwrap();
        std::fs::write(
            dir.path().join("01-echo.toml"),
            "version = 1\nid = \"echo-py\"\nevent = \"before_send\"\norder = 10\ntimeout_ms = 2000\n[handler]\nkind = \"local\"\nentry = \"echo-hook.py\"\nrun = [\"python3\", \"{entry}\"]\npass_env = [\"HOOK_ALLOWED\"]\n",
        )
        .unwrap();
        let (participants, _) = load_core_user_hook_ports(&[dir.path().to_path_buf()]);
        let port = CoreMessageHookPort::with_participants(
            participants,
            Duration::from_secs(2),
            Arc::new(RecordingEvents::default()),
        );
        let res = port
            .before_send(HookBeforeSendRequest {
                evaluation_id: "ev_echo".into(),
                message: plain_msg.clone(),
            })
            .await
            .unwrap();
        assert_eq!(res.action, HookAction::Continue);
        assert_eq!(res.message.metadata.get("runtime"), Some(&json!("python")));
        assert_eq!(res.message.metadata.get("body"), Some(&json!("plain")));
        assert_eq!(
            res.message.metadata.get("invocationId"),
            Some(&json!("ev_echo:echo-py"))
        );

        // 3. Execute after_receipt hook via Core UserAfterReceiptRunner with Gateway wire shape.
        let ar_script = dir.path().join("after.py");
        std::fs::write(
            &ar_script,
            r#"import json, sys
inv = json.load(sys.stdin)
assert inv["event"] == "after_receipt"
assert inv["receipt"]["messageId"] == "m_rcpt_1"
print(json.dumps({"metadata": {"attributed": {"ticket": "T-1"}}}))
"#,
        )
        .unwrap();
        let ar_manifest_path = dir.path().join("02-after.toml");
        std::fs::write(
            &ar_manifest_path,
            "version = 1\nid = \"after-py\"\nevent = \"after_receipt\"\norder = 20\n[handler]\nkind = \"local\"\nentry = \"after.py\"\nrun = [\"python3\", \"{entry}\"]\n",
        )
        .unwrap();
        let ar_manifest = load_user_hook_manifest(&ar_manifest_path).unwrap();
        let ar_runner =
            UserAfterReceiptRunner::new(vec![ar_manifest], Arc::new(UserHookRunner::default()));
        let ar_res = ar_runner
            .run_after_receipt(&HookAfterReceiptRequest {
                invocation_id: "inv_ar_1".into(),
                message: plain_msg,
                receipt: nexus_contracts::Ack {
                    message_id: nexus_contracts::MessageId("m_rcpt_1".into()),
                    fanout: Some(1),
                },
                executed_by: Vec::new(),
            })
            .await;
        assert_eq!(
            ar_res.metadata.as_ref().and_then(|m| m.get("attributed")),
            Some(&json!({ "ticket": "T-1" }))
        );
    }
}
