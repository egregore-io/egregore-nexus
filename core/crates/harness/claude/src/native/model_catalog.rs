//! Live model and effort catalog discovery from the installed Claude Code CLI,
//! plus checked terminal slash-command staging/confirmation helpers.
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashSet;
use std::path::PathBuf;
use std::process::Stdio;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};

pub const SOURCE: &str = "claude.cli.initialize";
pub const PROBE_TIMEOUT: Duration = Duration::from_secs(12);
pub const MAX_PROBE_STDOUT_BYTES: usize = 512 * 1024;

const MAX_OPTIONS: usize = 256;
const MAX_EFFORTS: usize = 32;
const INIT_REQUEST_ID: &str = "1";
const INIT_REQUEST: &[u8] =
    b"{\"type\":\"control_request\",\"request_id\":\"1\",\"request\":{\"subtype\":\"initialize\"}}\n";
const PROBE_SETTINGS_JSON: &str = r#"{"disableAllHooks":true}"#;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum EffortAvailability {
    Available,
    Unsupported,
    Unavailable,
}

impl EffortAvailability {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Available => "available",
            Self::Unsupported => "unsupported",
            Self::Unavailable => "unavailable",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelOption {
    pub model_id: String,
    pub name: String,
    pub description: Option<String>,
    pub resolved_model_id: Option<String>,
    pub alias: bool,
    pub efforts: Vec<String>,
    pub effort_availability: EffortAvailability,
}

impl ModelOption {
    /// Display labels derived from this discovered catalog entry for matching
    /// Claude's native `"Switch model?"` confirmation dialog.
    pub fn confirmation_hints(&self) -> Vec<String> {
        let mut hints = Vec::with_capacity(3);
        hints.push(self.name.clone());
        if self.model_id != self.name {
            hints.push(self.model_id.clone());
        }
        if let Some(resolved) = &self.resolved_model_id {
            if !hints.iter().any(|h| h == resolved) {
                hints.push(resolved.clone());
            }
        }
        hints
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelCatalog {
    pub options: Vec<ModelOption>,
    pub effort_availability: EffortAvailability,
    pub effort_reason: Option<String>,
}

impl ModelCatalog {
    pub fn find(&self, model_id: &str) -> Option<&ModelOption> {
        self.options.iter().find(|opt| opt.model_id == model_id)
    }

    /// Resolve the picker `choiceId` for a live reported `active_model_id`:
    /// 1. Explicit confirmed choice if it still matches `active_model_id`
    /// 2. Exact `modelId` match
    /// 3. Explicit non-`"default"` `resolvedModelId` match
    /// 4. `"default"` `resolvedModelId` fallback
    pub fn resolve_choice_id(
        &self,
        active_model_id: &str,
        explicit_choice_id: Option<&str>,
    ) -> Option<String> {
        if let Some(choice) = explicit_choice_id {
            if let Some(opt) = self.find(choice) {
                if opt.model_id == active_model_id
                    || opt.resolved_model_id.as_deref() == Some(active_model_id)
                {
                    return Some(opt.model_id.clone());
                }
            }
        }
        if let Some(opt) = self
            .options
            .iter()
            .find(|opt| opt.model_id == active_model_id)
        {
            return Some(opt.model_id.clone());
        }
        if let Some(opt) = self.options.iter().find(|opt| {
            opt.model_id != "default" && opt.resolved_model_id.as_deref() == Some(active_model_id)
        }) {
            return Some(opt.model_id.clone());
        }
        if let Some(opt) = self.options.iter().find(|opt| {
            opt.model_id == "default" && opt.resolved_model_id.as_deref() == Some(active_model_id)
        }) {
            return Some(opt.model_id.clone());
        }
        None
    }

    pub fn json(&self) -> Value {
        let options: Vec<Value> = self
            .options
            .iter()
            .map(|opt| {
                let mut obj = json!({
                    "modelId": opt.model_id,
                    "name": opt.name,
                    "efforts": opt.efforts,
                    "effortAvailability": opt.effort_availability.as_str(),
                });
                if opt.alias {
                    obj["alias"] = json!(true);
                }
                if let Some(desc) = &opt.description {
                    obj["description"] = json!(desc);
                }
                if let Some(resolved) = &opt.resolved_model_id {
                    obj["resolvedModelId"] = json!(resolved);
                }
                obj
            })
            .collect();
        let mut catalog = json!({
            "source": SOURCE,
            "options": options,
            "effortAvailability": self.effort_availability.as_str(),
            "globalDefaultRisk": true,
            "note": "Discovered from the installed Claude Code CLI initialize handshake. /model may also update the user's global default."
        });
        if let Some(reason) = &self.effort_reason {
            catalog["effortReason"] = json!(reason);
        }
        catalog
    }

    /// Parse the NDJSON stream emitted by Claude's non-LLM `stream-json` `initialize` handshake.
    pub fn parse_initialize_stream(stdout: &str) -> Option<Self> {
        if stdout.len() > MAX_PROBE_STDOUT_BYTES {
            return None;
        }
        for line in stdout.lines() {
            match parse_initialize_line(line) {
                LineParse::Found(catalog) => return Some(catalog),
                LineParse::Failed => return None,
                LineParse::Ignore => continue,
            }
        }
        None
    }
}

/// Launch context (`cwd` + `env`) used to probe the installed Claude binary for
/// the exact model and effort catalog available to that runtime.
#[derive(Clone, Debug, Default)]
pub struct ClaudeProbeContext {
    pub cwd: Option<PathBuf>,
    pub env: Vec<(String, String)>,
}

/// Probe the installed Claude Code CLI via its non-LLM `stream-json` `initialize`
/// control handshake. Fails closed (`None`) on timeout, process error, or malformed output.
pub async fn discover(ctx: &ClaudeProbeContext) -> Option<ModelCatalog> {
    discover_with_timeout(ctx, PROBE_TIMEOUT).await
}

fn is_scrubbed_probe_env_key(key: &str) -> bool {
    key.as_bytes()
        .get(..6)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"NEXUS_"))
        || key.eq_ignore_ascii_case("CLAUDE_CODE_EFFORT_LEVEL")
        || key.eq_ignore_ascii_case("CLAUDE_CODE_SESSION_ID")
}

/// Same as [`discover`] with an explicit wall-clock timeout (primarily for hermetic tests).
pub async fn discover_with_timeout(
    ctx: &ClaudeProbeContext,
    timeout: Duration,
) -> Option<ModelCatalog> {
    let executable =
        crate::resolve_claude_code_executable_in_context(ctx.cwd.as_deref(), &ctx.env).ok()?;
    let probe_args: Vec<String> = [
        "--print",
        "--verbose",
        "--input-format",
        "stream-json",
        "--output-format",
        "stream-json",
        "--no-session-persistence",
        "--disable-slash-commands",
        "--strict-mcp-config",
        "--settings",
        PROBE_SETTINGS_JSON,
    ]
    .into_iter()
    .map(String::from)
    .collect();
    let launch_spec = nexus_harness_core::resolve_windows_cmd_launch_spec(
        &executable.to_string_lossy(),
        &probe_args,
        ctx.cwd.as_deref(),
        &ctx.env,
        cfg!(windows),
    )
    .ok()?;
    let mut command =
        tokio::process::Command::from(nexus_harness_core::build_std_command(&launch_spec));
    command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(false);
    #[cfg(unix)]
    command.process_group(0);
    #[cfg(windows)]
    command.creation_flags(0x0800_0000);
    if let Some(cwd) = ctx.cwd.as_deref().filter(|path| path.is_dir()) {
        command.current_dir(cwd);
    }
    for (key, _) in std::env::vars_os() {
        let key_str = key.to_string_lossy();
        if is_scrubbed_probe_env_key(&key_str) {
            command.env_remove(&key);
        }
    }
    command.env_remove("CLAUDE_CODE_EFFORT_LEVEL");
    command.env_remove("CLAUDE_CODE_SESSION_ID");
    for (key, value) in &ctx.env {
        if !is_scrubbed_probe_env_key(key) {
            command.env(key, value);
        }
    }

    let mut child = command.spawn().ok()?;
    let stdin = child.stdin.take()?;
    let stdout = child.stdout.take()?;
    // Arm cancellation-safe process-group cleanup BEFORE the first `.await`.
    let guard = ProbeChildGuard::new(child);

    let outcome = tokio::time::timeout(timeout, read_initialize_response(stdin, stdout)).await;
    // Pipes were dropped when `read_initialize_response` ended or timed out; now terminate
    // the isolated process group and reap the root child before returning.
    guard.finish().await;
    outcome.ok().flatten()
}

async fn read_initialize_response(
    mut stdin: tokio::process::ChildStdin,
    stdout: tokio::process::ChildStdout,
) -> Option<ModelCatalog> {
    if stdin.write_all(INIT_REQUEST).await.is_err() {
        return None;
    }
    if stdin.flush().await.is_err() {
        return None;
    }
    let mut reader = BufReader::new(stdout.take((MAX_PROBE_STDOUT_BYTES as u64) + 1));
    let mut line = String::new();
    let mut total_bytes: usize = 0;
    loop {
        line.clear();
        let read = reader.read_line(&mut line).await.ok()?;
        if read == 0 {
            return None;
        }
        total_bytes = total_bytes.saturating_add(read);
        if total_bytes > MAX_PROBE_STDOUT_BYTES {
            return None;
        }
        match parse_initialize_line(&line) {
            LineParse::Found(catalog) => return Some(catalog),
            LineParse::Failed => return None,
            LineParse::Ignore => continue,
        }
    }
}

#[cfg(unix)]
fn kill_process_group_sigkill(pgid: u32) {
    let Ok(pgid_i32) = libc::pid_t::try_from(pgid) else {
        return;
    };
    let self_pgrp = unsafe { libc::getpgrp() };
    if pgid_i32 > 1 && pgid_i32 != self_pgrp {
        // SAFETY: child was spawned in its own process group (`process_group(0)`), and `pgid`
        // is only signaled while the root child handle remains unreaped (pinning the group
        // generation against PID reuse).
        unsafe {
            let _ = libc::kill(-pgid_i32, libc::SIGKILL);
        }
    }
}

#[cfg(unix)]
fn reap_detached_probe_pid(pid: Option<u32>) {
    let Some(pid) = pid.and_then(|p| libc::pid_t::try_from(p).ok()) else {
        return;
    };
    let _ = std::thread::Builder::new()
        .name("claude-model-probe-reaper".into())
        .spawn(move || {
            let mut status: libc::c_int = 0;
            loop {
                // SAFETY: Reaps the owned probe child so cancellation never leaves a zombie.
                let rc = unsafe { libc::waitpid(pid, &mut status, 0) };
                if rc >= 0 {
                    break;
                }
                let err = std::io::Error::last_os_error();
                if err.raw_os_error() != Some(libc::EINTR) {
                    break;
                }
            }
        });
}

struct ProbeChildGuard {
    child: Option<tokio::process::Child>,
    #[cfg(unix)]
    pgid: Option<u32>,
}

impl ProbeChildGuard {
    fn new(child: tokio::process::Child) -> Self {
        #[cfg(unix)]
        let pgid = child.id();
        Self {
            child: Some(child),
            #[cfg(unix)]
            pgid,
        }
    }

    async fn finish(mut self) {
        #[cfg(unix)]
        let pgid = self.pgid.take();
        #[cfg(unix)]
        if let Some(pgid) = pgid {
            kill_process_group_sigkill(pgid);
        }
        if let Some(mut child) = self.child.take() {
            let _ = child.start_kill();
            if tokio::time::timeout(Duration::from_secs(2), child.wait())
                .await
                .is_err()
            {
                handoff_child_reap(
                    child,
                    #[cfg(unix)]
                    pgid,
                );
            }
        }
    }
}

impl Drop for ProbeChildGuard {
    fn drop(&mut self) {
        let Some(child) = self.child.take() else {
            return;
        };
        #[cfg(unix)]
        let pgid = self.pgid.take();
        handoff_child_reap(
            child,
            #[cfg(unix)]
            pgid,
        );
    }
}

fn handoff_child_reap(mut child: tokio::process::Child, #[cfg(unix)] pgid: Option<u32>) {
    #[cfg(unix)]
    if let Some(pgid) = pgid {
        kill_process_group_sigkill(pgid);
    }
    let _ = child.start_kill();
    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        handle.spawn(async move {
            #[cfg(unix)]
            if let Some(pgid) = pgid {
                kill_process_group_sigkill(pgid);
            }
            let _ = child.start_kill();
            let _ = child.wait().await;
        });
    } else {
        #[cfg(unix)]
        {
            let pid = child.id();
            drop(child);
            reap_detached_probe_pid(pid);
        }
        #[cfg(not(unix))]
        {
            drop(child);
        }
    }
}

enum LineParse {
    Ignore,
    Found(ModelCatalog),
    Failed,
}

fn parse_initialize_line(line: &str) -> LineParse {
    let trimmed = line.trim();
    if trimmed.is_empty() {
        return LineParse::Ignore;
    }
    let Ok(value) = serde_json::from_str::<Value>(trimmed) else {
        return LineParse::Ignore;
    };
    if value.get("type").and_then(Value::as_str) != Some("control_response") {
        return LineParse::Ignore;
    }
    let envelope = match value.get("response") {
        Some(resp) if resp.is_object() && resp.get("subtype").is_some() => resp,
        _ => &value,
    };
    let req_id = envelope
        .get("request_id")
        .and_then(Value::as_str)
        .or_else(|| value.get("request_id").and_then(Value::as_str));
    if req_id != Some(INIT_REQUEST_ID) {
        return LineParse::Ignore;
    }
    match envelope.get("subtype").and_then(Value::as_str) {
        Some("success") => {}
        _ => return LineParse::Failed,
    }
    let payload = envelope
        .get("response")
        .filter(|v| v.is_object())
        .unwrap_or(envelope);
    let Some(models) = payload.get("models").and_then(Value::as_array) else {
        return LineParse::Failed;
    };
    match parse_models_array(models) {
        Some(catalog) => LineParse::Found(catalog),
        None => LineParse::Failed,
    }
}

fn parse_models_array(models: &[Value]) -> Option<ModelCatalog> {
    if models.is_empty() || models.len() > MAX_OPTIONS {
        return None;
    }
    let mut seen_ids = HashSet::new();
    let mut options = Vec::with_capacity(models.len());
    let mut saw_effort_metadata = false;

    for entry in models {
        let obj = entry.as_object()?;
        let value = obj.get("value").and_then(Value::as_str)?;
        if !is_valid_token(value) || !seen_ids.insert(value.to_owned()) {
            return None;
        }
        let name = match obj.get("displayName") {
            Some(Value::String(s)) => {
                let trimmed = s.trim();
                if trimmed.is_empty() {
                    value.to_owned()
                } else if trimmed.len() <= 512 && !trimmed.chars().any(char::is_control) {
                    trimmed.to_owned()
                } else {
                    return None;
                }
            }
            None | Some(Value::Null) => value.to_owned(),
            _ => return None,
        };
        let description = match obj.get("description") {
            Some(Value::String(s)) => {
                let trimmed = s.trim();
                if trimmed.is_empty() {
                    None
                } else if trimmed.len() <= 1024 && !trimmed.chars().any(char::is_control) {
                    Some(trimmed.to_owned())
                } else {
                    return None;
                }
            }
            None | Some(Value::Null) => None,
            _ => return None,
        };
        let resolved_model_id = match obj.get("resolvedModel") {
            Some(Value::String(s)) => {
                let trimmed = s.trim();
                if trimmed.is_empty() {
                    None
                } else if is_valid_token(trimmed) {
                    Some(trimmed.to_owned())
                } else {
                    return None;
                }
            }
            None | Some(Value::Null) => None,
            _ => return None,
        };
        let supports_effort = match obj.get("supportsEffort") {
            Some(Value::Bool(b)) => {
                saw_effort_metadata = true;
                Some(*b)
            }
            None | Some(Value::Null) => None,
            _ => return None,
        };
        let raw_efforts = match obj.get("supportedEffortLevels") {
            Some(Value::Array(arr)) => {
                saw_effort_metadata = true;
                if arr.len() > MAX_EFFORTS {
                    return None;
                }
                let mut list = Vec::with_capacity(arr.len());
                let mut seen_efforts = HashSet::new();
                for item in arr {
                    let level = item.as_str()?;
                    if !is_valid_token(level) {
                        return None;
                    }
                    if seen_efforts.insert(level.to_owned()) {
                        list.push(level.to_owned());
                    }
                }
                list
            }
            None | Some(Value::Null) => Vec::new(),
            _ => return None,
        };

        let (efforts, effort_availability) = if supports_effort == Some(false) {
            (Vec::new(), EffortAvailability::Unsupported)
        } else if !raw_efforts.is_empty() {
            (raw_efforts, EffortAvailability::Available)
        } else if supports_effort == Some(true) {
            // Never emit enumerated levels alongside "unavailable".
            (Vec::new(), EffortAvailability::Unavailable)
        } else {
            (Vec::new(), EffortAvailability::Unsupported)
        };
        let alias = value == "default"
            || resolved_model_id
                .as_deref()
                .is_some_and(|resolved| resolved != value);

        options.push(ModelOption {
            model_id: value.to_owned(),
            name,
            description,
            resolved_model_id,
            alias,
            efforts,
            effort_availability,
        });
    }

    let any_available = options.iter().any(|opt| {
        opt.effort_availability == EffortAvailability::Available && !opt.efforts.is_empty()
    });
    let any_unavailable = options
        .iter()
        .any(|opt| opt.effort_availability == EffortAvailability::Unavailable);
    let (effort_availability, effort_reason) = if any_available {
        (EffortAvailability::Available, None)
    } else if !saw_effort_metadata {
        (
            EffortAvailability::Unavailable,
            Some("native_effort_metadata_unavailable".to_owned()),
        )
    } else if any_unavailable {
        (
            EffortAvailability::Unavailable,
            Some("native_effort_levels_unavailable".to_owned()),
        )
    } else {
        (EffortAvailability::Available, None)
    };

    Some(ModelCatalog {
        options,
        effort_availability,
        effort_reason,
    })
}

pub(crate) fn is_valid_token(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 1024
        && !value
            .chars()
            .any(|ch| ch.is_control() || ch.is_whitespace())
}

/// The command submission and its native confirmation each get a distinct,
/// checked write. A composer retry must never select a dialog option.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SlashCommandStep {
    Stage,
    Submit,
    /// Take the staged command back out of the composer while it holds nothing else.
    Retract,
    Confirm,
    CancelConfirmation,
    CancelPicker,
}

impl SlashCommandStep {
    pub fn write_if_matching(
        self,
        screen: &str,
        command: &str,
        write: impl FnOnce(&[u8]) -> Result<(), String>,
    ) -> Result<bool, String> {
        self.write_if_matching_with_hints(screen, command, &[], write)
    }

    pub fn write_if_matching_with_hints(
        self,
        screen: &str,
        command: &str,
        hints: &[String],
        write: impl FnOnce(&[u8]) -> Result<(), String>,
    ) -> Result<bool, String> {
        let draft = crate::native::input_recovery::live_composer_single_line_draft(screen);
        self.write_if_matching_with_draft(screen, draft, command, hints, write)
    }

    /// Checked slash-command step driven by the canonical redraw-tolerant composer draft
    /// (from `TuiSubmitStrategy::Claude.inspect_composer_draft` or `live_composer_single_line_draft`).
    pub fn write_if_matching_with_draft(
        self,
        screen: &str,
        inspected_draft: Option<&str>,
        command: &str,
        hints: &[String],
        write: impl FnOnce(&[u8]) -> Result<(), String>,
    ) -> Result<bool, String> {
        let inspected_draft = inspected_draft.map(without_prompt_gutter);
        let composer = || {
            !has_switch_dialog(screen)
                && !has_model_picker(screen)
                && crate::native::input_recovery::blocking_dialog(screen).is_none()
                && !has_dialog_hint_at_or_below_bottom_border(screen)
        };
        let bytes = match self {
            Self::Stage if composer() && inspected_draft == Some("") => command.as_bytes(),
            Self::Submit if composer() && inspected_draft == Some(command) => b"\r",
            Self::Retract if composer() && inspected_draft == Some(command) => b"\x15",
            Self::Confirm if confirmation_matches(screen, command, hints) => b"\r",
            Self::CancelConfirmation if confirmation_dialog_present(screen) => b"\x1b",
            Self::CancelPicker
                if command.strip_prefix("/model ").is_some_and(is_valid_token)
                    && has_model_picker(screen) =>
            {
                b"\x1b"
            }
            _ => return Ok(false),
        };
        write(bytes)?;
        Ok(true)
    }
}

/// Claude separates its `❯` from the draft with a no-break space. Draft inspection keeps that
/// cell because operator drafts are restored verbatim, but it is not part of a typed command.
fn without_prompt_gutter(draft: &str) -> &str {
    draft.strip_prefix('\u{a0}').unwrap_or(draft)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ConfirmationDialogKind {
    Model,
    Effort,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ParsedConfirmationDialog<'a> {
    kind: ConfirmationDialogKind,
    displayed: &'a str,
    yes_selected: bool,
}

fn confirmation_dialog_present(screen: &str) -> bool {
    parse_confirmation_dialog(screen).is_some()
}

fn strip_option_selector(line: &str) -> (bool, &str) {
    if let Some(rest) = line.strip_prefix('❯').or_else(|| line.strip_prefix('>')) {
        (true, rest.trim_start())
    } else {
        (false, line)
    }
}

fn parse_confirmation_dialog(screen: &str) -> Option<ParsedConfirmationDialog<'_>> {
    let lines: Vec<&str> = screen
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect();
    let title_idx = lines
        .iter()
        .rposition(|line| matches!(*line, "Switch model?" | "Change effort level?"))?;
    let kind = match lines[title_idx] {
        "Switch model?" => ConfirmationDialogKind::Model,
        "Change effort level?" => ConfirmationDialogKind::Effort,
        _ => return None,
    };
    let tail = &lines[title_idx + 1..];
    // Must be near the bottom of the screen so old scrollback cannot match.
    if tail.len() < 2 || tail.len() > 14 {
        return None;
    }

    // Recognise by title plus the two options, tolerating border, body-wrapping, and footer
    // changes while refusing unrelated dialogs or trailing prompts.
    let (yes_idx, yes_selected, displayed) =
        tail.iter().enumerate().take(9).find_map(|(idx, line)| {
            let (selected, stripped) = strip_option_selector(line);
            let displayed = stripped.strip_prefix("1. Yes, switch to ")?.trim();
            if displayed.is_empty() || displayed.chars().any(char::is_control) {
                return None;
            }
            Some((idx, selected, displayed))
        })?;

    let no_idx = ((yes_idx + 1)..=(yes_idx + 2).min(tail.len() - 1)).find(|&idx| {
        let (_, stripped) = strip_option_selector(tail[idx]);
        stripped == "2. No, go back"
    })?;

    let after_no = &tail[no_idx + 1..];
    if after_no.len() > 3 {
        return None;
    }
    if after_no.iter().any(|line| {
        let lower = line.to_ascii_lowercase();
        line.ends_with('?')
            || line.starts_with('❯')
            || line.starts_with("> ")
            || line.starts_with("────────")
            || lower.contains("enter to approve")
            || lower.contains("permission")
            || lower.contains("sign in to claude")
    }) {
        return None;
    }

    Some(ParsedConfirmationDialog {
        kind,
        displayed,
        yes_selected,
    })
}

fn confirmation_matches(screen: &str, command: &str, hints: &[String]) -> bool {
    if let Some(model_id) = command.strip_prefix("/model ") {
        model_confirmation_matches(screen, model_id, hints)
    } else if let Some(effort) = command.strip_prefix("/effort ") {
        effort_confirmation_matches(screen, effort)
    } else {
        false
    }
}

fn model_confirmation_matches(screen: &str, model_id: &str, hints: &[String]) -> bool {
    if !is_valid_token(model_id) {
        return false;
    }
    let Some(dialog) = parse_confirmation_dialog(screen) else {
        return false;
    };
    dialog.kind == ConfirmationDialogKind::Model
        && dialog.yes_selected
        && (displayed_matches_label(dialog.displayed, model_id)
            || hints
                .iter()
                .any(|hint| displayed_matches_label(dialog.displayed, hint)))
}

fn effort_confirmation_matches(screen: &str, effort: &str) -> bool {
    if !is_valid_token(effort) {
        return false;
    }
    let Some(dialog) = parse_confirmation_dialog(screen) else {
        return false;
    };
    dialog.kind == ConfirmationDialogKind::Effort
        && dialog.yes_selected
        && dialog.displayed.eq_ignore_ascii_case(effort)
}

fn displayed_matches_label(displayed: &str, label: &str) -> bool {
    let label = label.trim();
    if label.is_empty() {
        return false;
    }
    if displayed.eq_ignore_ascii_case(label) {
        return true;
    }
    // Match `<label> <numeric version>` (e.g. `sonnet` -> `Sonnet 5.5` or `Opus` -> `Opus 4.6`).
    if displayed.len() > label.len()
        && displayed
            .get(..label.len())
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case(label))
        && displayed
            .get(label.len()..)
            .and_then(|suffix| suffix.strip_prefix(' '))
            .is_some_and(is_numeric_version)
    {
        return true;
    }
    // Match hyphenated Claude model IDs (e.g. `claude-opus-4-6` -> `Opus 4.6`,
    // `claude-sonnet-4-5-20250929` -> `Sonnet 4.5`).
    if let Some(rest) = label.strip_prefix("claude-") {
        let parts: Vec<&str> = rest.split('-').collect();
        if let Some((family, tail)) = parts.split_first() {
            if !family.is_empty() && !tail.is_empty() {
                let numeric_parts: Vec<&str> = tail
                    .iter()
                    .copied()
                    .take_while(|part| {
                        !part.is_empty()
                            && part.len() <= 4
                            && part.bytes().all(|b| b.is_ascii_digit())
                    })
                    .collect();
                if !numeric_parts.is_empty() {
                    let expected = format!("{family} {}", numeric_parts.join("."));
                    if displayed.eq_ignore_ascii_case(&expected) {
                        return true;
                    }
                }
            }
        }
    }
    false
}

fn is_numeric_version(version: &str) -> bool {
    !version.is_empty()
        && version
            .split('.')
            .all(|part| !part.is_empty() && part.bytes().all(|byte| byte.is_ascii_digit()))
}

fn has_switch_dialog(screen: &str) -> bool {
    screen
        .lines()
        .rev()
        .filter(|line| !line.trim().is_empty())
        .take(12)
        .any(|line| matches!(line.trim(), "Switch model?" | "Change effort level?"))
}

fn is_model_picker_footer_hint(hint: &str) -> bool {
    let lower = hint.to_ascii_lowercase();
    lower.contains("s to use this session only")
        && lower.contains("enter to save")
        && lower.contains("esc to cancel")
}

fn has_dialog_hint_at_or_below_bottom_border(screen: &str) -> bool {
    let lines: Vec<&str> = screen.lines().collect();
    let Some(bottom) = lines
        .iter()
        .rposition(|line| line.trim_start().starts_with("────────"))
    else {
        return false;
    };
    let inline_footer = lines[bottom].trim().trim_start_matches('─').trim();
    if !inline_footer.is_empty() && crate::native::input_recovery::has_dialog_hint(inline_footer) {
        return true;
    }
    lines[bottom + 1..]
        .iter()
        .any(|line| crate::native::input_recovery::has_dialog_hint(line))
}

fn has_model_picker(screen: &str) -> bool {
    let lines: Vec<_> = screen
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect();
    let Some(title) = lines.iter().rposition(|line| *line == "Select model") else {
        return false;
    };
    let body = &lines[title + 1..];
    body.last()
        .is_some_and(|hint| is_model_picker_footer_hint(hint))
        && body.join(" ").starts_with(
            "Your pick is the default for new sessions. For other models, use --model. ",
        )
        && body.iter().any(|line| {
            let stripped = line.trim_start_matches(['❯', ' ']);
            stripped.starts_with("1.  Default (recommended)")
                || stripped.starts_with("1. Default (recommended)")
                || line.contains("1.  Default (recommended)")
                || line.contains("1. Default (recommended)")
        })
}

/// A positive native confirmation or an empty, editable composer. Other layouts stay unknown.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CommandSurface {
    Confirmation,
    ModelPicker,
    EmptyComposer,
    Other,
}

pub fn command_surface(screen: &str) -> CommandSurface {
    let draft = crate::native::input_recovery::live_composer_single_line_draft(screen);
    command_surface_with_draft(screen, draft)
}

/// Classify the Claude terminal surface using the canonical redraw-tolerant composer draft
/// (from `TuiSubmitStrategy::Claude.inspect_composer_draft` or `live_composer_single_line_draft`).
pub fn command_surface_with_draft(screen: &str, inspected_draft: Option<&str>) -> CommandSurface {
    if has_switch_dialog(screen) {
        CommandSurface::Confirmation
    } else if has_model_picker(screen) {
        CommandSurface::ModelPicker
    } else if inspected_draft.map(without_prompt_gutter) == Some("")
        && crate::native::input_recovery::blocking_dialog(screen).is_none()
        && !has_dialog_hint_at_or_below_bottom_border(screen)
    {
        CommandSurface::EmptyComposer
    } else {
        CommandSurface::Other
    }
}
